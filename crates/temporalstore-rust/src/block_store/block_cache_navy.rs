// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::os::unix::ffi::OsStrExt;
#[cfg(any(test, feature = "navy-recovery"))]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::{ptr::NonNull, sync::{Arc, RwLock}};
#[cfg(any(test, feature = "navy-recovery"))]
use std::{collections::BTreeMap, sync::Mutex};
#[cfg(any(test, feature = "navy-recovery"))]
use std::sync::{atomic::{AtomicBool, Ordering}, RwLockReadGuard, RwLockWriteGuard};

use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW};
use matrixcache::{CacheError, SsdBlockStore, StringViewBuffer};

/// Stop admitting durable block reads before waiting for those already in progress.
#[cfg(any(test, feature = "navy-recovery"))]
#[derive(Debug, Default)]
pub(super) struct NavyRecoveryGate {
    closing: AtomicBool,
    active: RwLock<()>,
}

#[cfg(any(test, feature = "navy-recovery"))]
impl NavyRecoveryGate {
    pub(super) fn admit(&self) -> Option<RwLockReadGuard<'_, ()>> {
        if self.closing.load(Ordering::Acquire) {
            return None;
        }
        let guard = self.active.try_read().ok()?;
        if self.closing.load(Ordering::Acquire) {
            return None;
        }
        Some(guard)
    }

    pub(super) fn close(&self) -> Option<RwLockWriteGuard<'_, ()>> {
        if self.closing.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(self.active.write().expect("Navy recovery admission poisoned"))
    }
}

type Handle = *mut c_void;
type Key = *const c_char;
type GetOwned = unsafe extern "C" fn(Handle, Key, usize, *mut NavyOwnedValue) -> c_int;
type GetOwnedBatch = unsafe extern "C" fn(Handle, *const NavyRead, usize, *mut NavyOwnedValue) -> c_int;
type OpenLayout = unsafe extern "C" fn(Key, u64, bool, u32, u32, *mut c_char, usize) -> Handle;
type OpenReinsertion =
    unsafe extern "C" fn(Key, u64, bool, u32, u32, u8, *mut c_char, usize) -> Handle;
type ReleaseOwned = unsafe extern "C" fn(Handle);

#[repr(C)]
struct NavyOwnedValue {
    owner: Handle,
    data: *const u8,
    size: usize,
}

impl Default for NavyOwnedValue {
    fn default() -> Self {
        Self { owner: std::ptr::null_mut(), data: std::ptr::null(), size: 0 }
    }
}

struct OwnedNavyBuffer {
    owner: NonNull<c_void>,
    data: NonNull<u8>,
    size: usize,
    release: ReleaseOwned,
    _library: Arc<Library>,
}

// The bridge transfers a standalone, immutable Buffer. Its allocation is
// released once, by its owner, and is independent of the open cache device.
unsafe impl Send for OwnedNavyBuffer {}

impl AsRef<[u8]> for OwnedNavyBuffer {
    fn as_ref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.data.as_ptr(), self.size) }
    }
}

impl Drop for OwnedNavyBuffer {
    fn drop(&mut self) {
        unsafe { (self.release)(self.owner.as_ptr()) };
    }
}

type CopyBatchValue = unsafe extern "C" fn(*mut c_void, usize, *const u8, usize);

#[repr(C)]
struct NavyRead {
    key: Key,
    key_size: usize,
}

type CopyValue = unsafe extern "C" fn(*mut c_void, *const u8, usize);
type ReadBatch =
    unsafe extern "C" fn(Handle, *const NavyRead, usize, *mut c_void, CopyBatchValue) -> c_int;
type WriteBatch = unsafe extern "C" fn(Handle, *const NavyWrite, usize) -> c_int;

#[repr(C)]
struct NavyWrite {
    key: Key,
    key_size: usize,
    value: *const u8,
    size: usize,
}

enum NativeKey<'a> {
    Original(&'a [u8]),
    Compact([u8; 64], usize),
    Escaped(Vec<u8>),
}

impl NativeKey<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Original(bytes) => bytes,
            Self::Compact(bytes, len) => &bytes[..*len],
            Self::Escaped(bytes) => bytes,
        }
    }
}

#[derive(Debug)]
pub(super) struct NavyStore {
    handle: NonNull<c_void>,
    compact_keys: bool,
    close: unsafe extern "C" fn(Handle),
    get: unsafe extern "C" fn(Handle, Key, usize, *mut c_void, CopyValue) -> c_int,
    get_batch: Option<ReadBatch>,
    get_owned: Option<(GetOwned, ReleaseOwned)>,
    get_owned_batch: Option<(GetOwnedBatch, ReleaseOwned)>,
    put: unsafe extern "C" fn(Handle, Key, usize, *const u8, usize) -> c_int,
    put_batch: Option<WriteBatch>,
    remove: unsafe extern "C" fn(Handle, Key, usize) -> c_int,
    reset: unsafe extern "C" fn(Handle) -> c_int,
    flush: unsafe extern "C" fn(Handle) -> c_int,
    demotions: Option<RwLock<StagedDemotions>>,
    device_bytes: Option<unsafe extern "C" fn(Handle, *mut f64, *mut f64) -> bool>,
    #[cfg(any(test, feature = "navy-recovery"))]
    persist: Option<unsafe extern "C" fn(Handle) -> c_int>,
    #[cfg(any(test, feature = "navy-recovery"))]
    device_path: std::path::PathBuf,
    #[cfg(any(test, feature = "navy-recovery"))]
    device_identity: (u64, u64),
    _library: Arc<Library>,
}

#[derive(Debug, Default)]
struct StagedDemotions {
    entries: Vec<(String, Vec<u8>)>,
    bytes: usize,
}

impl StagedDemotions {
    fn value(&self, key: &str) -> Option<&[u8]> {
        self.entries.iter().rev().find(|(name, _)| name == key)
            .map(|(_, value)| value.as_slice())
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }
}

// Navy supports concurrent operations. The handle and library outlive every call.
unsafe impl Send for NavyStore {}
unsafe impl Sync for NavyStore {}

const DEFAULT_REGION_BYTES: u32 = 4 << 20;

fn configured_reinsertion_hits() -> Result<u8, String> {
    const ENV: &str = "TS_BLOCK_CACHE_NAVY_REINSERTION_HITS";
    let invalid = || format!("{ENV} must be an integer from 0 to 255");
    match std::env::var(ENV) {
        Ok(value) => value.parse().map_err(|_| invalid()),
        Err(std::env::VarError::NotPresent) => Ok(0),
        Err(std::env::VarError::NotUnicode(_)) => Err(invalid()),
    }
}

pub(super) fn configured_region_bytes() -> Result<u32, String> {
    match std::env::var("TS_BLOCK_CACHE_NAVY_REGION_BYTES") {
        Ok(value) => match value.as_str() {
            "1048576" => Ok(1 << 20),
            "2097152" => Ok(2 << 20),
            "4194304" => Ok(DEFAULT_REGION_BYTES),
            _ => Err("TS_BLOCK_CACHE_NAVY_REGION_BYTES must be 1048576, 2097152 or 4194304".into()),
        },
        Err(std::env::VarError::NotPresent) => Ok(DEFAULT_REGION_BYTES),
        Err(error) => Err(format!("TS_BLOCK_CACHE_NAVY_REGION_BYTES: {error}")),
    }
}

pub(super) fn validate_io_alignment(device: &Path) -> Result<u32, String> {
    use std::os::unix::fs::{FileExt, OpenOptionsExt};

    let Some(value) = std::env::var_os("TS_BLOCK_CACHE_NAVY_IO_ALIGNMENT") else {
        return Ok(4096);
    };
    let alignment = match value.to_str() {
        Some("512") => 512,
        Some("1024") => 1024,
        Some("2048") => 2048,
        Some("4096") => return Ok(4096),
        _ => return Err("TS_BLOCK_CACHE_NAVY_IO_ALIGNMENT must be 512, 1024, 2048 or 4096".into()),
    };
    let directory = device.parent().ok_or("Navy device has no cache directory")?;
    #[repr(align(4096))]
    struct Aligned([u8; 4096]);
    let probe = || -> std::io::Result<()> {
        let scratch = tempfile::NamedTempFile::new_in(directory)?;
        let file = std::fs::OpenOptions::new().read(true).write(true)
            .custom_flags(rustix::fs::OFlags::DIRECT.bits() as i32)
            .open(scratch.path())?;
        let mut buffer = Aligned([0x5a; 4096]);
        let size = alignment as usize;
        if file.write_at(&buffer.0[..size], alignment.into())? != size {
            return Err(std::io::Error::other("short direct write"));
        }
        buffer.0[..size].fill(0);
        if file.read_at(&mut buffer.0[..size], alignment.into())? != size
            || buffer.0[..size].iter().any(|&byte| byte != 0x5a)
        {
            return Err(std::io::Error::other("direct read did not return the probe data"));
        }
        Ok(())
    };
    probe().map_err(|error| format!("Cache directory does not support {alignment}-byte Navy direct I/O: {error}"))?;
    Ok(alignment)
}

impl NavyStore {
    fn wrap_owned_value(
        &self,
        output: NavyOwnedValue,
        release: ReleaseOwned,
    ) -> Result<Option<bytes::Bytes>, CacheError> {
        let Some(owner) = NonNull::new(output.owner) else {
            return Ok(None);
        };
        let buffer = OwnedNavyBuffer {
            owner,
            data: NonNull::new(output.data.cast_mut()).unwrap_or_else(NonNull::dangling),
            size: output.size,
            release,
            _library: Arc::clone(&self._library),
        };
        if output.size > isize::MAX as usize || (output.size != 0 && output.data.is_null()) {
            return Err(CacheError::InvalidConfig("invalid Navy read buffer".into()));
        }
        Ok(Some(bytes::Bytes::from_owner(buffer)))
    }

    fn visit_native_value(
        &self, key: &str, visit: &mut dyn FnMut(&[u8]) -> Result<(), CacheError>,
    ) -> Result<(), CacheError> {
        struct Context<'a> {
            visit: &'a mut dyn FnMut(&[u8]) -> Result<(), CacheError>,
            result: Option<Result<(), CacheError>>,
        }
        unsafe extern "C" fn lend(context: *mut c_void, value: *const u8, len: usize) {
            // The native bridge calls inline while it owns the Navy buffer.
            let context = unsafe { &mut *context.cast::<Context<'_>>() };
            let bytes = if len == 0 { &[] } else { unsafe { std::slice::from_raw_parts(value, len) } };
            context.result = Some((context.visit)(bytes));
        }
        let mut context = Context { visit, result: None };
        let native_key = self.native_key(key);
        let key = native_key.bytes();
        let status = unsafe {
            (self.get)(
                self.handle.as_ptr(), key.as_ptr().cast(), key.len(),
                (&mut context as *mut Context<'_>).cast(), lend,
            )
        };
        Self::result(status, "read")?;
        context.result.unwrap_or_else(|| {
            Err(CacheError::InvalidConfig("Navy bridge did not visit its value".into()))
        })
    }

    pub(super) fn open(file: &Path, capacity: usize, bridge: &Path) -> Result<Self, String> {
        let alignment = validate_io_alignment(file)?;
        let region_bytes = configured_region_bytes()?;
        let library = Self::load_bridge(bridge)?;
        let hits = configured_reinsertion_hits()?;
        let mut store = Self::open_file(file, capacity, library, true, alignment, region_bytes, hits)?;
        store.compact_keys = crate::env_flag::env_bool("TS_BLOCK_CACHE_NAVY_COMPACT_KEYS", false);
        Ok(store)
    }

    fn load_bridge(bridge: &Path) -> Result<Arc<Library>, String> {
        if !bridge.is_absolute() {
            return Err("TS_BLOCK_CACHE_CACHELIB_LIBRARY must be an absolute path".into());
        }
        unsafe { Library::open(Some(bridge), RTLD_NOW | RTLD_LOCAL) }
            .map(Arc::new)
            .map_err(|error| format!("could not load Navy bridge {}: {error}", bridge.display()))
    }

    fn open_file(
        file: &Path, capacity: usize, library: Arc<Library>, fresh: bool, alignment: u32, region_bytes: u32,
        reinsertion_hits: u8,
    ) -> Result<Self, String> {
        #[cfg(any(test, feature = "navy-recovery"))]
        let device_path = file.to_path_buf();
        let file = CString::new(file.as_os_str().as_bytes()).map_err(|error| error.to_string())?;
        macro_rules! symbol {
            ($name:literal) => {{
                let name = concat!("ts_navy_v1_", $name, "\0");
                *unsafe { library.get(name.as_bytes()) }
                    .map_err(|error| format!("Navy bridge symbol {name:?}: {error}"))?
            }};
        }
        let close: unsafe extern "C" fn(Handle) = symbol!("close");
        let get = symbol!("get");
        let get_owned = unsafe { library.get::<GetOwned>(b"ts_navy_v1_get_owned\0") }.ok()
            .zip(unsafe { library.get::<ReleaseOwned>(b"ts_navy_v1_release_owned\0") }.ok())
            .map(|(get, release)| (*get, *release));
        let get_owned_batch = unsafe { library.get::<GetOwnedBatch>(b"ts_navy_v1_get_batch_owned\0") }.ok()
            .zip(unsafe { library.get::<ReleaseOwned>(b"ts_navy_v1_release_owned\0") }.ok())
            .map(|(get, release)| (*get, *release));
        let get_batch = unsafe { library.get::<ReadBatch>(b"ts_navy_v1_get_batch\0") }.ok().map(|symbol| *symbol);
        let put = symbol!("put");
        let put_batch = unsafe { library.get::<WriteBatch>(b"ts_navy_v1_put_batch\0") }.ok().map(|symbol| *symbol);
        let remove = symbol!("remove");
        let reset = symbol!("reset");
        let flush = symbol!("flush");
        let device_bytes = unsafe { library.get(b"ts_navy_v1_device_bytes\0") }
            .ok()
            .map(|symbol| *symbol);
        #[cfg(any(test, feature = "navy-recovery"))]
        let persist = unsafe { library.get(b"ts_navy_v1_persist\0") }
            .ok()
            .map(|symbol| *symbol);
        let mut error = [0; 1024];
        let handle = if reinsertion_hits != 0 {
            let open: OpenReinsertion = symbol!("open_reinsertion");
            unsafe {
                open(file.as_ptr(), capacity as u64, fresh, alignment, region_bytes,
                     reinsertion_hits, error.as_mut_ptr(), error.len())
            }
        } else if region_bytes != DEFAULT_REGION_BYTES {
            let open: OpenLayout = symbol!("open_layout");
            unsafe { open(file.as_ptr(), capacity as u64, fresh, alignment, region_bytes, error.as_mut_ptr(), error.len()) }
        } else if alignment == 4096 {
            let open: unsafe extern "C" fn(Key, u64, bool, *mut c_char, usize) -> Handle = symbol!("open");
            unsafe { open(file.as_ptr(), capacity as u64, fresh, error.as_mut_ptr(), error.len()) }
        } else {
            let open: unsafe extern "C" fn(Key, u64, bool, u32, *mut c_char, usize) -> Handle =
                symbol!("open_aligned");
            unsafe { open(file.as_ptr(), capacity as u64, fresh, alignment, error.as_mut_ptr(), error.len()) }
        };
        let handle = NonNull::new(handle).ok_or_else(|| {
            let reason = unsafe { CStr::from_ptr(error.as_ptr()) }.to_string_lossy();
            format!("could not open Navy: {reason}")
        })?;
        #[cfg(any(test, feature = "navy-recovery"))]
        let device_identity = match std::fs::symlink_metadata(&device_path) {
            Ok(metadata) if metadata.is_file() => (metadata.dev(), metadata.ino()),
            _ => {
                unsafe { close(handle.as_ptr()) };
                return Err("Navy recovery requires a regular device file".into());
            }
        };
        Ok(Self {
            handle,
            compact_keys: false,
            close,
            get,
            get_batch,
            get_owned,
            get_owned_batch,
            put,
            put_batch,
            remove,
            reset,
            flush,
            demotions: None,
            device_bytes,
            #[cfg(any(test, feature = "navy-recovery"))]
            persist,
            #[cfg(any(test, feature = "navy-recovery"))]
            device_path,
            #[cfg(any(test, feature = "navy-recovery"))]
            device_identity,
            _library: library,
        })
    }

    pub(super) fn stage_demotions(&mut self) -> Result<(), CacheError> {
        if self.put_batch.is_none() {
            return Err(CacheError::InvalidConfig("Navy demotion staging requires native batch writes".into()));
        }
        self.demotions = Some(RwLock::default());
        Ok(())
    }

    fn read_demotions(&self) -> Option<std::sync::RwLockReadGuard<'_, StagedDemotions>> {
        self.demotions.as_ref().map(|staged| staged.read().expect("Navy demotions poisoned"))
    }

    fn write_demotions(&self) -> Option<std::sync::RwLockWriteGuard<'_, StagedDemotions>> {
        self.demotions.as_ref().map(|staged| staged.write().expect("Navy demotions poisoned"))
    }

    fn drain_demotions(&self, staged: &mut StagedDemotions) -> Result<(), CacheError> {
        // A partial native write may have landed a prefix. Keep the entire
        // ordered buffer visible so retry can safely replay it.
        self.put_batch_with_progress(&staged.entries, |_, _| {})?;
        staged.clear();
        Ok(())
    }

    fn result(status: c_int, operation: &str) -> Result<(), CacheError> {
        match status {
            0 => Ok(()),
            1 => Err(CacheError::NotFound),
            2 => Err(CacheError::CapacityExceeded),
            3 => Err(CacheError::CorruptBlock("Navy checksum mismatch".into())),
            _ => Err(std::io::Error::other(format!("Navy {operation} failed")).into()),
        }
    }

    fn native_key<'a>(&self, key: &'a str) -> NativeKey<'a> {
        if !self.compact_keys {
            return NativeKey::Original(key.as_bytes());
        }
        // Escape native keys starting with NUL. Compact slab keys start with NUL, 1.
        if key.starts_with('\0') {
            let mut escaped = Vec::with_capacity(key.len() + 1);
            escaped.push(0);
            escaped.extend_from_slice(key.as_bytes());
            return NativeKey::Escaped(escaped);
        }
        let Some(hex) = key.strip_prefix("v1\t0\t")
            .and_then(|key| key.strip_suffix("\t736c61622d626c6f636b\t\t0"))
            .filter(|hex| !hex.is_empty() && hex.len() % 2 == 0 && hex.len() <= 124)
        else {
            return NativeKey::Original(key.as_bytes());
        };
        fn nibble(byte: u8) -> Option<u8> {
            match byte {
                b'0'..=b'9' => Some(byte - b'0'),
                b'a'..=b'f' => Some(byte - b'a' + 10),
                _ => None,
            }
        }
        let mut bytes = [0; 64];
        bytes[1] = 1;
        for (slot, pair) in bytes[2..].iter_mut().zip(hex.as_bytes().chunks_exact(2)) {
            let (Some(high), Some(low)) = (nibble(pair[0]), nibble(pair[1])) else {
                return NativeKey::Original(key.as_bytes());
            };
            *slot = high << 4 | low;
        }
        NativeKey::Compact(bytes, 2 + hex.len() / 2)
    }

    fn put_value(&self, key: &str, value: &[u8]) -> Result<(), CacheError> {
        let native_key = self.native_key(key);
        let key = native_key.bytes();
        Self::result(
            unsafe {
                (self.put)(
                    self.handle.as_ptr(), key.as_ptr().cast(), key.len(), value.as_ptr(), value.len(),
                )
            },
            "write",
        )
    }

    fn put_batch_with_progress(
        &self,
        entries: &[(String, Vec<u8>)],
        mut finished: impl FnMut(&[(String, Vec<u8>)], bool),
    ) -> Result<(), CacheError> {
        const WINDOW: usize = 32;
        let batch_capacity = if self.put_batch.is_some() { WINDOW.min(entries.len()) } else { 0 };
        let mut seen = std::collections::HashSet::with_capacity(batch_capacity);
        let mut writes = Vec::with_capacity(batch_capacity);
        for window in entries.chunks(WINDOW) {
            seen.clear();
            if let Some(write_batch) = self.put_batch.filter(|_| {
                window.iter().all(|(key, _)| seen.insert(key.as_str()))
            }) {
                let native_keys: [NativeKey<'_>; WINDOW] = std::array::from_fn(|index| {
                    self.native_key(window.get(index).map_or("", |(key, _)| key.as_str()))
                });
                writes.extend(window.iter().zip(&native_keys).map(|((_, value), key)| NavyWrite {
                    key: key.bytes().as_ptr().cast(),
                    key_size: key.bytes().len(),
                    value: value.as_ptr(),
                    size: value.len(),
                }));
                // The native call drains accepted writes even when another write fails.
                let result = Self::result(
                    unsafe { write_batch(self.handle.as_ptr(), writes.as_ptr(), writes.len()) },
                    "batch write",
                );
                finished(window, result.is_ok());
                result?;
                writes.clear();
            } else {
                for entry in window {
                    self.put_value(&entry.0, &entry.1)?;
                    finished(std::slice::from_ref(entry), true);
                }
            }
        }
        Ok(())
    }

    pub(super) fn supports_batch_writes(&self) -> bool {
        self.put_batch.is_some()
    }

    pub(super) fn device_bytes(&self) -> Option<(f64, f64)> {
        let poll = self.device_bytes?;
        let (mut read, mut written) = (0.0, 0.0);
        unsafe { poll(self.handle.as_ptr(), &mut read, &mut written) }.then_some((read, written))
    }

    #[cfg(any(test, feature = "navy-recovery"))]
    fn persist_before_close(&mut self) -> Result<(), CacheError> {
        let persist = self.persist.ok_or_else(|| {
            CacheError::InvalidConfig("Navy bridge does not expose persistence".into())
        })?;
        Self::result(unsafe { persist(self.handle.as_ptr()) }, "persist")
    }

    #[cfg(any(test, feature = "navy-recovery"))]
    pub(super) fn persist_with_key_manifest(
        mut self,
        lease: &NavyRecoveryDirectory,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), CacheError> {
        use std::io::Write;

        let directory = &lease.path;
        if self.device_path.parent() != Some(directory.as_path()) {
            return Err(CacheError::InvalidConfig("Navy device is outside the leased directory".into()));
        }
        let device = std::fs::OpenOptions::new().write(true).open(&self.device_path)?;
        let metadata = device.metadata()?;
        if (metadata.dev(), metadata.ino()) != self.device_identity {
            return Err(CacheError::InvalidConfig("Navy device was replaced before shutdown".into()));
        }
        if let Some(mut staged) = self.write_demotions() {
            self.drain_demotions(&mut staged)?;
        }
        self.persist_before_close()?;
        let marker_version = if self.compact_keys { 3_u32 } else { 2_u32 };
        // The marker can only outlive a handle that has stopped accepting writes.
        drop(self);
        device.sync_all()?;
        let stamp = device_stamp(&device.metadata()?);
        let mut staging = tempfile::NamedTempFile::new_in(directory)?;
        staging.write_all(&encode_clean_marker(marker_version, namespace, stamp, keys))?;
        staging.flush()?;
        staging.as_file().sync_all()?;
        staging.persist_noclobber(directory.join("navy.clean-keys")).map_err(|error| error.error)?;
        std::fs::File::open(directory)?.sync_all()?;
        Ok(())
    }
}

#[cfg(any(test, feature = "navy-recovery"))]
type NavyDeviceStamp = (u64, u64, u64, i64, i64, i64, i64);

#[cfg(any(test, feature = "navy-recovery"))]
fn device_stamp(metadata: &std::fs::Metadata) -> NavyDeviceStamp {
    (
        metadata.dev(), metadata.ino(), metadata.len(),
        metadata.mtime(), metadata.mtime_nsec(), metadata.ctime(), metadata.ctime_nsec(),
    )
}

/// The device's identity, as the clean-shutdown record stores it.
#[cfg(any(test, feature = "navy-recovery"))]
#[derive(Clone, PartialEq, ::prost::Message)]
struct NavyDeviceStampWire {
    #[prost(uint64, tag = "1")]
    dev: u64,
    #[prost(uint64, tag = "2")]
    ino: u64,
    #[prost(uint64, tag = "3")]
    len: u64,
    #[prost(int64, tag = "4")]
    mtime: i64,
    #[prost(int64, tag = "5")]
    mtime_nsec: i64,
    #[prost(int64, tag = "6")]
    ctime: i64,
    #[prost(int64, tag = "7")]
    ctime_nsec: i64,
}

/// The clean-shutdown record: which marker version wrote it, the namespace and device it belongs
/// to, and the keys the device held. It has no other shape: no JSON form, and no byte in front of
/// it to say which of two shapes follows. Field numbers are fixed by what is stored on disk and
/// must not be renumbered or reused.
#[cfg(any(test, feature = "navy-recovery"))]
#[derive(Clone, PartialEq, ::prost::Message)]
struct NavyCleanMarker {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(string, tag = "2")]
    namespace: String,
    #[prost(message, optional, tag = "3")]
    device: Option<NavyDeviceStampWire>,
    #[prost(string, repeated, tag = "4")]
    keys: Vec<String>,
}

#[cfg(any(test, feature = "navy-recovery"))]
fn encode_clean_marker(
    version: u32,
    namespace: &str,
    stamp: NavyDeviceStamp,
    keys: &[String],
) -> Vec<u8> {
    use prost::Message as _;
    let (dev, ino, len, mtime, mtime_nsec, ctime, ctime_nsec) = stamp;
    let mut bytes = NavyCleanMarker {
        version,
        namespace: namespace.to_owned(),
        device: Some(NavyDeviceStampWire { dev, ino, len, mtime, mtime_nsec, ctime, ctime_nsec }),
        keys: Vec::new(),
    }
    .encode_to_vec();
    // The keys are nearly all of a large record, so they are appended to the encoded buffer rather
    // than cloned into the message first. Protobuf fields concatenate, and this is the same bytes
    // the message would have encoded.
    prost::encoding::string::encode_repeated(4, keys, &mut bytes);
    bytes
}

/// `None` for anything that does not decode as a marker with a device stamp: a damaged or foreign
/// file is a missing marker, never a partial one.
#[cfg(any(test, feature = "navy-recovery"))]
fn decode_clean_marker(bytes: &[u8]) -> Option<(u32, String, NavyDeviceStamp, Vec<String>)> {
    use prost::Message as _;
    let marker = NavyCleanMarker::decode(bytes).ok()?;
    let device = marker.device?;
    let stamp = (
        device.dev,
        device.ino,
        device.len,
        device.mtime,
        device.mtime_nsec,
        device.ctime,
        device.ctime_nsec,
    );
    Some((marker.version, marker.namespace, stamp, marker.keys))
}

#[cfg(test)]
mod clean_marker_tests {
    use super::*;

    fn stamp() -> NavyDeviceStamp {
        (7, 11, 4096, -3, 999_999_999, 1_700_000_000, 5)
    }

    #[test]
    fn a_marker_round_trips_with_every_field_and_every_key() {
        let keys: Vec<String> = (0..1000).map(|n| format!("key-{n}-\u{e9}")).collect();
        let bytes = encode_clean_marker(3, "tier-a", stamp(), &keys);
        assert_eq!(
            decode_clean_marker(&bytes),
            Some((3, "tier-a".to_string(), stamp(), keys))
        );
    }

    #[test]
    fn a_marker_with_no_keys_is_still_a_marker() {
        let bytes = encode_clean_marker(2, "ns", stamp(), &[]);
        assert_eq!(decode_clean_marker(&bytes), Some((2, "ns".to_string(), stamp(), Vec::new())));
    }

    #[test]
    fn the_appended_keys_are_the_bytes_the_message_would_have_encoded() {
        use prost::Message as _;
        let keys = vec!["a".to_string(), "bb".to_string()];
        let whole = NavyCleanMarker {
            version: 3,
            namespace: "ns".into(),
            device: Some(NavyDeviceStampWire {
                dev: 7,
                ino: 11,
                len: 4096,
                mtime: -3,
                mtime_nsec: 999_999_999,
                ctime: 1_700_000_000,
                ctime_nsec: 5,
            }),
            keys: keys.clone(),
        }
        .encode_to_vec();
        assert_eq!(encode_clean_marker(3, "ns", stamp(), &keys), whole);
    }

    #[test]
    fn the_stored_bytes_are_not_json_and_a_json_marker_is_not_read() {
        let bytes = encode_clean_marker(3, "ns", stamp(), &["k".to_string()]);
        assert!(serde_json::from_slice::<serde_json::Value>(&bytes).is_err());
        let json = br#"[3,"ns",[7,11,4096,-3,999999999,1700000000,5],["k"]]"#;
        assert_eq!(decode_clean_marker(json), None);
    }

    #[test]
    fn a_marker_without_a_device_stamp_is_not_a_marker() {
        use prost::Message as _;
        let bytes = NavyCleanMarker {
            version: 3,
            namespace: "ns".into(),
            device: None,
            keys: vec!["k".into()],
        }
        .encode_to_vec();
        assert_eq!(decode_clean_marker(&bytes), None);
    }
}

/// Hold this lease until the native cache has closed.
#[cfg(any(test, feature = "navy-recovery"))]
#[derive(Debug)]
pub(super) struct NavyRecoveryDirectory {
    path: std::path::PathBuf,
    _lock: std::fs::File,
}

#[cfg(any(test, feature = "navy-recovery"))]
impl NavyRecoveryDirectory {
    pub(super) fn acquire(path: &Path) -> std::io::Result<Self> {
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.join("navy.recovery-lock"))?;
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive)?;
        Ok(Self { path: path.to_owned(), _lock: lock })
    }
}

#[cfg(any(test, feature = "navy-recovery"))]
struct CleanNavyManifest {
    keys: Vec<String>,
    compact_keys: bool,
}

/// Consume the prior clean-shutdown record before opening the cache for writes.
#[cfg(any(test, feature = "navy-recovery"))]
fn take_clean_key_manifest(
    lease: &NavyRecoveryDirectory,
    namespace: &str,
    device_path: &Path,
) -> Result<Option<CleanNavyManifest>, CacheError> {
    use std::io::Read;
    let directory = &lease.path;
    let path = directory.join("navy.clean-keys");
    let file = match std::fs::File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    std::fs::remove_file(path)?;
    std::fs::File::open(directory)?.sync_all()?;
    const MAX_MARKER_BYTES: u64 = 64 << 20;
    if file.metadata()?.len() > MAX_MARKER_BYTES {
        return Ok(None);
    }
    let mut input = Vec::new();
    file.take(MAX_MARKER_BYTES + 1).read_to_end(&mut input)?;
    if input.len() as u64 > MAX_MARKER_BYTES {
        return Ok(None);
    }
    let Some((version @ (2 | 3), stored_namespace, stamp, keys)) = decode_clean_marker(&input)
    else {
        return Ok(None);
    };
    if stored_namespace != namespace || device_path.parent() != Some(directory.as_path()) {
        return Ok(None);
    }
    let Ok(metadata) = std::fs::symlink_metadata(device_path) else {
        return Ok(None);
    };
    Ok((metadata.is_file() && device_stamp(&metadata) == stamp).then_some(CleanNavyManifest {
        keys,
        compact_keys: version == 3,
    }))
}

#[cfg(any(test, feature = "navy-recovery"))]
#[derive(Debug)]
struct RecoveryKeys {
    capacity: usize,
    next: u64,
    recovered_before: u64,
    by_key: BTreeMap<Arc<str>, u64>,
    by_age: BTreeMap<u64, Arc<str>>,
}

#[cfg(any(test, feature = "navy-recovery"))]
impl RecoveryKeys {
    fn new(capacity: usize) -> Self {
        Self { capacity, next: 0, recovered_before: 0, by_key: BTreeMap::new(), by_age: BTreeMap::new() }
    }

    fn was_recovered(&self, key: &str) -> bool {
        self.by_key.get(key).is_some_and(|age| *age < self.recovered_before)
    }

    fn remember(&mut self, key: &str) {
        // The native prototype uses Navy's default maximum key size.
        if self.capacity == 0 || key.len() > 255 {
            return;
        }
        let shared = match self.by_key.remove_entry(key) {
            Some((shared, age)) => {
                self.by_age.remove(&age);
                shared
            }
            None => {
                if self.by_age.len() == self.capacity {
                    let (_, oldest) = self.by_age.pop_first().expect("full recovery inventory");
                    self.by_key.remove(oldest.as_ref());
                }
                Arc::from(key)
            }
        };
        self.by_key.insert(Arc::clone(&shared), self.next);
        self.by_age.insert(self.next, shared);
        self.next += 1;
    }

    fn remove(&mut self, key: &str) {
        if let Some(age) = self.by_key.remove(key) {
            self.by_age.remove(&age);
        }
    }

    fn clear(&mut self) {
        self.by_key.clear();
        self.by_age.clear();
        self.next = 0;
        self.recovered_before = 0;
    }
}

#[cfg(test)]
#[test]
fn recovery_inventory_excludes_replaced_removed_and_reset_keys() {
    let mut keys = RecoveryKeys::new(3);
    keys.remember("preserved");
    keys.remember("replaced");
    keys.remember("removed");
    keys.recovered_before = keys.next;
    assert!(keys.was_recovered("preserved"));
    assert!(keys.was_recovered("replaced"));
    assert!(keys.was_recovered("removed"));

    keys.remember("replaced");
    keys.remove("removed");
    keys.remember("new");
    assert!(keys.was_recovered("preserved"));
    assert!(!keys.was_recovered("replaced"));
    assert!(!keys.was_recovered("removed"));
    assert!(!keys.was_recovered("new"));

    keys.clear();
    keys.remember("preserved");
    assert!(!keys.was_recovered("preserved"));
}

/// A leased device and its recovery inventory. Field order keeps the lease
/// until after the native handle closes, including on ordinary drop.
#[cfg(any(test, feature = "navy-recovery"))]
#[derive(Debug)]
pub(super) struct RecoverableNavy {
    store: RwLock<Option<NavyStore>>,
    lease: NavyRecoveryDirectory,
    namespace: String,
    keys: Mutex<RecoveryKeys>,
}

#[cfg(any(test, feature = "navy-recovery"))]
impl RecoverableNavy {
    pub(super) fn stage_demotions(&mut self) -> Result<(), CacheError> {
        self.store.get_mut().expect("Navy recovery store poisoned")
            .as_mut().ok_or(CacheError::Stopped)?.stage_demotions()
    }

    pub(super) fn has_recovered_inventory(&self) -> bool {
        let keys = self.keys.lock().expect("Navy recovery keys poisoned");
        keys.by_age.first_key_value().is_some_and(|(age, _)| *age < keys.recovered_before)
    }

    pub(super) fn supports_batch_writes(&self) -> bool {
        self.with_store(|store| Ok(store.supports_batch_writes())).unwrap_or(false)
    }

    /// The flag reports that the existing device was opened with an inventory.
    /// The index recovery worker still verifies which entries Navy retained.
    pub(super) fn open(
        device: &Path,
        capacity: usize,
        bridge: &Path,
        namespace: &str,
    ) -> Result<(Self, bool), CacheError> {
        Self::open_with_key_limit(device, capacity, bridge, namespace, (capacity / 4096).max(1))
    }

    pub(super) fn open_with_key_limit(
        device: &Path,
        capacity: usize,
        bridge: &Path,
        namespace: &str,
        key_limit: usize,
    ) -> Result<(Self, bool), CacheError> {
        let hits = configured_reinsertion_hits().map_err(CacheError::InvalidConfig)?;
        // Caps both the in-memory inventory and the maximum escaped marker size.
        let key_limit = key_limit.min(32768);
        let directory = device.parent().ok_or_else(|| {
            CacheError::InvalidConfig("Navy device has no recovery directory".into())
        })?;
        let lease = NavyRecoveryDirectory::acquire(directory)?;
        let alignment = validate_io_alignment(device).map_err(CacheError::InvalidConfig)?;
        let alternate_namespace;
        let namespace = if alignment == 4096 {
            namespace
        } else {
            alternate_namespace = format!("{namespace}:io{alignment}");
            &alternate_namespace
        };
        let region_bytes = configured_region_bytes().map_err(CacheError::InvalidConfig)?;
        let region_namespace;
        let namespace = if region_bytes == DEFAULT_REGION_BYTES {
            namespace
        } else {
            region_namespace = format!("{namespace}:region{region_bytes}");
            &region_namespace
        };
        // Check required recovery capabilities before consuming the clean marker.
        let library = NavyStore::load_bridge(bridge).map_err(CacheError::InvalidConfig)?;
        if unsafe { library.get::<unsafe extern "C" fn(Handle) -> c_int>(b"ts_navy_v1_persist\0") }.is_err() {
            return Err(CacheError::InvalidConfig("Navy recovery needs a bridge with persistence support".into()));
        }
        if hits != 0
            && unsafe { library.get::<OpenReinsertion>(b"ts_navy_v1_open_reinsertion\0") }.is_err()
        {
            return Err(CacheError::InvalidConfig(
                "Navy hit-based reinsertion needs a bridge with reinsertion support".into(),
            ));
        }
        if hits == 0 && region_bytes != DEFAULT_REGION_BYTES
            && unsafe { library.get::<OpenLayout>(b"ts_navy_v1_open_layout\0") }.is_err()
        {
            return Err(CacheError::InvalidConfig("Custom Navy regions need a bridge with layout support".into()));
        }
        let manifest = take_clean_key_manifest(&lease, namespace, device)?;
        let reopened = manifest.and_then(|manifest| {
            let mut store = NavyStore::open_file(device, capacity, Arc::clone(&library), false, alignment, region_bytes, hits).ok()?;
            store.compact_keys = manifest.compact_keys;
            Some((store, manifest.keys))
        });
        let (store, keys, recovered) = match reopened {
            Some((store, keys)) => (store, keys, true),
            None => {
                let mut store = NavyStore::open_file(device, capacity, library, true, alignment, region_bytes, hits)
                    .map_err(std::io::Error::other)?;
                store.compact_keys = crate::env_flag::env_bool("TS_BLOCK_CACHE_NAVY_COMPACT_KEYS", false);
                (store, Vec::new(), false)
            }
        };
        let mut inventory = RecoveryKeys::new(key_limit);
        for key in keys {
            inventory.remember(&key);
        }
        inventory.recovered_before = inventory.next;
        Ok((Self {
            store: RwLock::new(Some(store)),
            lease,
            namespace: namespace.to_owned(),
            keys: Mutex::new(inventory),
        }, recovered))
    }

    fn with_store<T>(&self, operation: impl FnOnce(&NavyStore) -> Result<T, CacheError>) -> Result<T, CacheError> {
        let store = self.store.read().expect("Navy recovery store poisoned");
        operation(store.as_ref().ok_or(CacheError::Stopped)?)
    }

    pub(super) fn device_bytes(&self) -> Option<(f64, f64)> {
        self.store.read().ok()?.as_ref()?.device_bytes()
    }

    pub(super) fn shutdown(&self) -> Result<(), CacheError> {
        let keys = self.keys.lock().expect("Navy recovery keys poisoned");
        let store = self.store.write().expect("Navy recovery store poisoned").take()
            .ok_or(CacheError::Stopped)?;
        let keys: Vec<_> = keys.by_age.values().map(|key| key.to_string()).collect();
        store.persist_with_key_manifest(&self.lease, &self.namespace, &keys)
    }
}

#[cfg(any(test, feature = "navy-recovery"))]
impl SsdBlockStore for RecoverableNavy {
    fn get(&self, key: &str) -> Result<Vec<u8>, CacheError> {
        self.with_store(|store| store.get(key))
    }

    fn try_get_bytes(&self, key: &str) -> Result<Option<bytes::Bytes>, CacheError> {
        self.with_store(|store| store.try_get_bytes(key))
    }

    fn try_get_bytes_batch(&self, keys: &[&str]) -> Result<Option<Vec<Option<bytes::Bytes>>>, CacheError> {
        let all_recovered = {
            let inventory = self.keys.lock().expect("Navy recovery keys poisoned");
            keys.iter().all(|key| inventory.was_recovered(key))
        };
        if !all_recovered {
            return Ok(None);
        }
        self.with_store(|store| store.try_get_bytes_batch(keys))
    }

    fn visit_value(
        &self, key: &str, visit: &mut dyn FnMut(&[u8]) -> Result<(), CacheError>,
    ) -> Result<(), CacheError> {
        self.with_store(|store| store.visit_value(key, visit))
    }

    fn probe(&self, key: &str) -> Result<(), CacheError> {
        self.with_store(|store| store.probe(key))
    }

    fn get_batch(&self, keys: &[&str]) -> Result<Vec<Option<Vec<u8>>>, CacheError> {
        let mut results = vec![None; keys.len()];
        self.visit_values(keys, &mut |position, bytes| {
            results[position] = Some(bytes.to_vec());
            Ok(())
        })?;
        Ok(results)
    }

    fn supports_borrowed_batches(&self) -> bool {
        true
    }

    fn visit_values(
        &self, keys: &[&str],
        visit: &mut dyn FnMut(usize, &[u8]) -> Result<(), CacheError>,
    ) -> Result<(), CacheError> {
        const WINDOW: usize = 32;
        for (window_number, window) in keys.chunks(WINDOW).enumerate() {
            let base = window_number * WINDOW;
            let mut recovered = [false; WINDOW];
            {
                let inventory = self.keys.lock().expect("Navy recovery keys poisoned");
                for (flag, key) in recovered.iter_mut().zip(window) {
                    *flag = inventory.was_recovered(key);
                }
            }
            // This is a scheduling hint. A concurrent replacement can
            // change the residence of a key without changing how it is read.
            self.with_store(|store| {
                let mut first = 0;
                for run in recovered[..window.len()].chunk_by(|left, right| left == right) {
                    let end = first + run.len();
                    let offset = base + first;
                    let mut visit_run = |position, bytes: &[u8]| visit(offset + position, bytes);
                    if run[0] && (run.len() > 1 || keys.len() == 1) {
                        store.visit_values(&window[first..end], &mut visit_run)?;
                    } else {
                        NavyStore::visit_point_reads(&window[first..end], &mut visit_run,
                            |key, visit| store.visit_value(key, visit))?;
                    }
                    first = end;
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn put(&self, key: &str, value: Vec<u8>) -> Result<(), CacheError> {
        let mut keys = self.keys.lock().expect("Navy recovery keys poisoned");
        self.with_store(|store| store.put(key, value))?;
        keys.remember(key);
        Ok(())
    }

    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> Result<(), CacheError> {
        let mut keys = self.keys.lock().expect("Navy recovery keys poisoned");
        self.with_store(|store| {
            if let Some(mut staged) = store.write_demotions() {
                store.drain_demotions(&mut staged)?;
            }
            store.put_batch_with_progress(&entries, |window, complete| {
                for (key, value) in window {
                    // An aggregate error does not identify accepted writes.
                    // Re-read the uncertain window and preserve prior inventory.
                    if complete || store.get(key).is_ok_and(|stored| stored == *value) {
                        keys.remember(key);
                    }
                }
            })
        })
    }

    fn delete(&self, key: &str) -> Result<(), CacheError> {
        let mut keys = self.keys.lock().expect("Navy recovery keys poisoned");
        self.with_store(|store| store.delete(key))?;
        keys.remove(key);
        Ok(())
    }

    fn reset(&self) -> Result<(), CacheError> {
        let mut keys = self.keys.lock().expect("Navy recovery keys poisoned");
        self.with_store(SsdBlockStore::reset)?;
        keys.clear();
        Ok(())
    }

    fn flush(&self) -> Result<(), CacheError> {
        self.with_store(SsdBlockStore::flush)
    }

    fn visit(&self, visitor: &mut dyn FnMut(&str, StringViewBuffer) -> bool) -> Result<(), CacheError> {
        let keys: Vec<_> = self.keys.lock().expect("Navy recovery keys poisoned")
            .by_age.values().cloned().collect();
        const WINDOW: usize = 32;
        for window in keys.chunks(WINDOW) {
            let mut names = [""; WINDOW];
            for (name, key) in names.iter_mut().zip(window) {
                *name = key.as_ref();
            }
            let mut prefetched = self.with_store(|store| {
                if window.len() > 1 && store.get_batch.is_some() {
                    return store.get_batch(&names[..window.len()]).map(Some);
                }
                Ok(None)
            }).ok().flatten().map(Vec::into_iter);
            for &key in &names[..window.len()] {
                let block = match prefetched.as_mut() {
                    Some(values) => values.next().expect("a result for every Navy key"),
                    // Replay a failed batch in order so a later error cannot hide an
                    // earlier visitor stop. Older native bridges also use this path.
                    None => match self.get(key) {
                        Ok(block) => Some(block),
                        Err(CacheError::NotFound) => None,
                        Err(error) => return Err(error),
                    },
                };
                if let Some(block) = block {
                    if !visitor(key, StringViewBuffer::from_cache_block(key, &block)?) {
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    }
}

impl SsdBlockStore for NavyStore {
    fn try_get_bytes(&self, key: &str) -> Result<Option<bytes::Bytes>, CacheError> {
        let Some((get, release)) = self.get_owned else {
            return Ok(None);
        };
        let staged = self.read_demotions();
        if staged.as_ref().is_some_and(|staged| staged.value(key).is_some()) {
            return Ok(None);
        }

        let native_key = self.native_key(key);
        let key = native_key.bytes();
        let mut output = NavyOwnedValue::default();
        let status = unsafe {
            get(self.handle.as_ptr(), key.as_ptr().cast(), key.len(), &mut output)
        };
        let value = self.wrap_owned_value(output, release);
        Self::result(status, "get_owned")?;
        Ok(Some(value?.ok_or_else(|| CacheError::InvalidConfig("missing Navy read buffer".into()))?))
    }

    fn try_get_bytes_batch(&self, keys: &[&str]) -> Result<Option<Vec<Option<bytes::Bytes>>>, CacheError> {
        let Some((get, release)) = self.get_owned_batch else {
            return Ok(None);
        };
        let staged = self.read_demotions();
        if staged.as_ref().is_some_and(|staged| keys.iter().any(|key| staged.value(key).is_some())) {
            return Ok(None);
        }

        const WINDOW: usize = 32;
        let mut values = Vec::with_capacity(keys.len());
        for keys in keys.chunks(WINDOW) {
            let native_keys: [NativeKey<'_>; WINDOW] = std::array::from_fn(|index| {
                self.native_key(keys.get(index).copied().unwrap_or(""))
            });
            let requests: [NavyRead; WINDOW] = std::array::from_fn(|index| {
                let key = native_keys[index].bytes();
                NavyRead { key: key.as_ptr().cast(), key_size: key.len() }
            });
            let mut outputs: [NavyOwnedValue; WINDOW] = std::array::from_fn(|_| NavyOwnedValue::default());
            let status = unsafe {
                get(self.handle.as_ptr(), requests.as_ptr(), keys.len(), outputs.as_mut_ptr())
            };
            let mut invalid = None;
            for output in outputs.into_iter().take(keys.len()) {
                match self.wrap_owned_value(output, release) {
                    Ok(value) => values.push(value),
                    Err(error) => { invalid = Some(error); }
                }
            }
            // Consume every transferred buffer before reporting a partial failure.
            Self::result(status, "get_batch_owned")?;
            if let Some(error) = invalid {
                return Err(error);
            }
        }
        Ok(Some(values))
    }

    fn visit_value(
        &self, key: &str, visit: &mut dyn FnMut(&[u8]) -> Result<(), CacheError>,
    ) -> Result<(), CacheError> {
        let staged = self.read_demotions();
        if let Some(value) = staged.as_ref().and_then(|staged| staged.value(key)) {
            return visit(value);
        }
        self.visit_native_value(key, visit)
    }

    fn probe(&self, key: &str) -> Result<(), CacheError> {
        let staged = self.read_demotions();
        if staged.as_ref().is_some_and(|staged| staged.value(key).is_some()) {
            return Ok(());
        }
        let native_key = self.native_key(key);
        let key = native_key.bytes();
        unsafe extern "C" fn discard(_: *mut c_void, _: *const u8, _: usize) {}

        // Use the full Navy lookup so a hash alias cannot certify a retained copy.
        let status = unsafe {
            (self.get)(
                self.handle.as_ptr(),
                key.as_ptr().cast(),
                key.len(),
                std::ptr::null_mut(),
                discard,
            )
        };
        Self::result(status, "probe")
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, CacheError> {
        let staged = self.read_demotions();
        if let Some(value) = staged.as_ref().and_then(|staged| staged.value(key)) {
            return Ok(value.to_vec());
        }
        self.get_native(key)
    }

    fn get_batch(&self, keys: &[&str]) -> Result<Vec<Option<Vec<u8>>>, CacheError> {
        let mut values = vec![None; keys.len()];
        self.visit_values(keys, &mut |position, bytes| {
            values[position] = Some(bytes.to_vec());
            Ok(())
        })?;
        Ok(values)
    }

    fn supports_borrowed_batches(&self) -> bool {
        true
    }

    fn visit_values(
        &self, keys: &[&str],
        visit: &mut dyn FnMut(usize, &[u8]) -> Result<(), CacheError>,
    ) -> Result<(), CacheError> {
        let staged = self.read_demotions();
        const WINDOW: usize = 32;
        for (window_number, window) in keys.chunks(WINDOW).enumerate() {
            let base = window_number * WINDOW;
            let mut native_keys = [""; WINDOW];
            let mut positions = [0; WINDOW];
            let mut count = 0;
            for (position, &key) in window.iter().enumerate() {
                if let Some(value) = staged.as_ref().and_then(|staged| staged.value(key)) {
                    visit(base + position, value)?;
                } else {
                    native_keys[count] = key;
                    positions[count] = base + position;
                    count += 1;
                }
            }
            self.visit_native_window(&native_keys[..count], &mut |position, bytes| {
                visit(positions[position], bytes)
            })?;
        }
        Ok(())
    }

    fn put(&self, key: &str, value: Vec<u8>) -> Result<(), CacheError> {
        const MAX_ENTRIES: usize = 32;
        const MAX_BYTES: usize = 256 << 10;
        if let Some(mut staged) = self.write_demotions() {
            let bytes = key.len().saturating_add(value.capacity());
            if staged.entries.len() == MAX_ENTRIES || bytes > MAX_BYTES - staged.bytes {
                self.drain_demotions(&mut staged)?;
            }
            if bytes <= MAX_BYTES {
                staged.entries.push((key.to_owned(), value));
                staged.bytes += bytes;
                return Ok(());
            }
            return self.put_value(key, &value);
        }
        self.put_value(key, &value)
    }

    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> Result<(), CacheError> {
        let mut staged = self.write_demotions();
        if let Some(staged) = staged.as_mut() {
            self.drain_demotions(staged)?;
        }
        self.put_batch_with_progress(&entries, |_, _| {})
    }

    fn delete(&self, key: &str) -> Result<(), CacheError> {
        let mut staged = self.write_demotions();
        if let Some(staged) = staged.as_mut() {
            self.drain_demotions(staged)?;
        }
        let native_key = self.native_key(key);
        let key = native_key.bytes();
        let status = unsafe { (self.remove)(self.handle.as_ptr(), key.as_ptr().cast(), key.len()) };
        match Self::result(status, "delete") {
            Err(CacheError::NotFound) => Ok(()),
            result => result,
        }
    }

    fn reset(&self) -> Result<(), CacheError> {
        let mut staged = self.write_demotions();
        Self::result(unsafe { (self.reset)(self.handle.as_ptr()) }, "reset")?;
        if let Some(staged) = staged.as_mut() {
            staged.clear();
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), CacheError> {
        let mut staged = self.write_demotions();
        if let Some(staged) = staged.as_mut() {
            self.drain_demotions(staged)?;
        }
        Self::result(unsafe { (self.flush)(self.handle.as_ptr()) }, "flush")
    }

    fn visit(&self, _: &mut dyn FnMut(&str, StringViewBuffer) -> bool) -> Result<(), CacheError> {
        Err(CacheError::InvalidConfig(
            "TemporalStore's Navy block cache is rebuilt on restart".into(),
        ))
    }
}

impl NavyStore {
    fn get_native(&self, key: &str) -> Result<Vec<u8>, CacheError> {
        unsafe extern "C" fn copy(context: *mut c_void, bytes: *const u8, len: usize) {
            let output = unsafe { &mut *context.cast::<Vec<u8>>() };
            if len != 0 {
                output.extend_from_slice(unsafe { std::slice::from_raw_parts(bytes, len) });
            }
        }
        let native_key = self.native_key(key);
        let key = native_key.bytes();
        let mut value = Vec::new();
        let status = unsafe {
            (self.get)(
                self.handle.as_ptr(),
                key.as_ptr().cast(),
                key.len(),
                (&mut value as *mut Vec<u8>).cast(),
                copy,
            )
        };
        Self::result(status, "read")?;
        Ok(value)
    }

    fn visit_point_reads(
        keys: &[&str],
        visit: &mut dyn FnMut(usize, &[u8]) -> Result<(), CacheError>,
        mut read: impl FnMut(&str, &mut dyn FnMut(&[u8]) -> Result<(), CacheError>) -> Result<(), CacheError>,
    ) -> Result<(), CacheError> {
        for (position, key) in keys.iter().enumerate() {
            let mut visited = false;
            match read(key, &mut |bytes| {
                visited = true;
                visit(position, bytes)
            }) {
                Err(CacheError::NotFound) if !visited => {}
                result => result?,
            }
        }
        Ok(())
    }

    fn visit_native_window(
        &self, keys: &[&str],
        visit: &mut dyn FnMut(usize, &[u8]) -> Result<(), CacheError>,
    ) -> Result<(), CacheError> {
        if keys.is_empty() {
            return Ok(());
        }
        let Some(read_batch) = self.get_batch else {
            return Self::visit_point_reads(keys, visit, |key, visit| self.visit_native_value(key, visit));
        };
        struct Context<'a> {
            visit: &'a mut dyn FnMut(usize, &[u8]) -> Result<(), CacheError>,
            error: Option<CacheError>,
            positions: usize,
        }
        unsafe extern "C" fn lend(
            context: *mut c_void,
            index: usize,
            bytes: *const u8,
            len: usize,
        ) {
            // The bridge borrows each completed native buffer until this returns.
            let context = unsafe { &mut *context.cast::<Context<'_>>() };
            if context.error.is_none() {
                let result = if index < context.positions {
                    let value = if len == 0 { &[] } else { unsafe { std::slice::from_raw_parts(bytes, len) } };
                    (context.visit)(index, value)
                } else {
                    Err(CacheError::InvalidConfig("Navy bridge visited an out-of-range batch position".into()))
                };
                context.error = result.err();
            }
        }
        let mut requests: [NavyRead; 32] = std::array::from_fn(|_| NavyRead {
            key: std::ptr::null(), key_size: 0,
        });
        let native_keys: [NativeKey<'_>; 32] = std::array::from_fn(|index| {
            self.native_key(keys.get(index).copied().unwrap_or(""))
        });
        for (request, key) in requests.iter_mut().zip(&native_keys).take(keys.len()) {
            let key = key.bytes();
            *request = NavyRead { key: key.as_ptr().cast(), key_size: key.len() };
        }
        let mut context = Context { visit, error: None, positions: keys.len() };
        let status = unsafe {
            read_batch(
                self.handle.as_ptr(), requests.as_ptr(), keys.len(),
                (&mut context as *mut Context<'_>).cast(), lend,
            )
        };
        Self::result(status, "batch read")?;
        context.error.map_or(Ok(()), Err)
    }

}

impl Drop for NavyStore {
    fn drop(&mut self) {
        unsafe { (self.close)(self.handle.as_ptr()) };
    }
}

#[cfg(test)]
#[test]
#[ignore = "requires the native Navy bridge"]
fn staged_navy_batch_preserves_positions_and_shadows_native_values() {
    let dir = tempfile::tempdir().unwrap();
    let bridge = std::env::var_os("TS_BLOCK_CACHE_CACHELIB_LIBRARY").unwrap();
    let mut store = NavyStore::open(&dir.path().join("navy.cache"), 128 << 20, Path::new(&bridge))
        .unwrap();
    store.stage_demotions().unwrap();
    store.put("shadowed", vec![1]).unwrap();
    store.put("native", vec![2]).unwrap();
    store.flush().unwrap();
    store.put("shadowed", vec![3]).unwrap();
    store.put("staged", vec![4]).unwrap();

    let values = store.get_batch(&["native", "shadowed", "missing", "staged", "shadowed"])
        .unwrap();
    assert_eq!(values, [Some(vec![2]), Some(vec![3]), None, Some(vec![4]), Some(vec![3])]);
    let error = store.visit_values(&["native"], &mut |_, _| Err(CacheError::NotFound));
    assert!(matches!(error, Err(CacheError::NotFound)));
}
