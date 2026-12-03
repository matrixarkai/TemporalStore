// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::Arc;

use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW};

use super::BlockCacheConfig;

type Handle = *mut c_void;
type Key = *const c_char;
type CopyRecord = unsafe extern "C" fn(*mut c_void, *const u8, usize);

#[derive(Debug)]
pub(super) struct CacheLib {
    handle: NonNull<c_void>,
    close: unsafe extern "C" fn(Handle),
    get: unsafe extern "C" fn(Handle, Key, usize, *mut c_void, CopyRecord) -> c_int,
    contains: unsafe extern "C" fn(Handle, Key, usize) -> bool,
    put: unsafe extern "C" fn(Handle, Key, usize, *const u8, usize),
    remove: unsafe extern "C" fn(Handle, Key, usize),
    memory_used: unsafe extern "C" fn(Handle) -> usize,
    device_writes: unsafe extern "C" fn(Handle) -> u64,
    #[cfg(test)]
    flush_nvm: Option<unsafe extern "C" fn(Handle) -> bool>,
    #[cfg(test)]
    device_bytes: Option<unsafe extern "C" fn(Handle, *mut f64, *mut f64) -> bool>,
    _library: Library,
    _dir: tempfile::TempDir,
}

// The bridge uses CacheLib's thread-safe allocator and immutable pool ID.
// Rust keeps the handle and its library alive for all calls and drops them once.
unsafe impl Send for CacheLib {}
unsafe impl Sync for CacheLib {}

impl CacheLib {
    pub(super) fn open(
        config: &BlockCacheConfig,
        library_path: &Path,
        dir: tempfile::TempDir,
    ) -> Result<Self, String> {
        let file = dir.path().join("navy.cache");
        let alignment = if config.ssd_bytes == 0 {
            4096
        } else {
            super::navy::validate_io_alignment(&file)?
        };
        let file = CString::new(file.as_os_str().as_bytes()).map_err(|error| error.to_string())?;
        let library = unsafe { Library::open(Some(library_path), RTLD_NOW | RTLD_LOCAL) }.map_err(
            |error| {
                format!(
                    "could not load CacheLib bridge {}: {error}",
                    library_path.display()
                )
            },
        )?;
        // Resolve every symbol before allocating the cache. The versioned names
        // and signatures are defined in integrations/cachelib/bridge.cpp.
        macro_rules! symbol {
            ($name:literal) => {{
                let name = concat!("ts_cachelib_v1_", $name, "\0");
                *unsafe { library.get(name.as_bytes()) }
                    .map_err(|error| format!("CacheLib bridge symbol {name:?}: {error}"))?
            }};
        }
        let close = symbol!("close");
        let get = symbol!("get");
        let contains = symbol!("contains");
        let put = symbol!("put");
        let remove = symbol!("remove");
        let memory_used = symbol!("memory_used");
        let device_writes = symbol!("device_writes");
        #[cfg(test)]
        let flush_nvm = unsafe { library.get(b"ts_cachelib_v1_flush_nvm\0") }
            .ok()
            .map(|symbol| *symbol);
        #[cfg(test)]
        let device_bytes = unsafe { library.get(b"ts_cachelib_v1_device_bytes\0") }
            .ok()
            .map(|symbol| *symbol);
        let mut error = [0; 1024];
        let handle = if alignment == 4096 {
            let open: unsafe extern "C" fn(usize, usize, Key, *mut c_char, usize) -> Handle =
                symbol!("open");
            unsafe {
                open(config.memory_bytes, config.ssd_bytes, file.as_ptr(), error.as_mut_ptr(), error.len())
            }
        } else {
            let open: unsafe extern "C" fn(usize, usize, Key, u32, *mut c_char, usize) -> Handle =
                symbol!("open_aligned");
            unsafe {
                open(config.memory_bytes, config.ssd_bytes, file.as_ptr(), alignment, error.as_mut_ptr(), error.len())
            }
        };
        let handle = NonNull::new(handle).ok_or_else(|| {
            // The bridge writes a NUL-terminated error message on failure.
            let reason = unsafe { CStr::from_ptr(error.as_ptr()) }.to_string_lossy();
            format!("could not open CacheLib: {reason}")
        })?;
        Ok(Self {
            handle,
            close,
            get,
            contains,
            put,
            remove,
            memory_used,
            device_writes,
            #[cfg(test)]
            flush_nvm,
            #[cfg(test)]
            device_bytes,
            _library: library,
            _dir: dir,
        })
    }

    pub(super) fn get(&self, key: &str) -> Option<(Arc<[u8]>, bool)> {
        unsafe extern "C" fn copy(context: *mut c_void, bytes: *const u8, len: usize) {
            // CacheLib holds the item throughout this callback, which runs inline
            // and once per hit. Copy before the native handle is released.
            let output = unsafe { &mut *context.cast::<Option<Arc<[u8]>>>() };
            *output = Some(Arc::from(unsafe { std::slice::from_raw_parts(bytes, len) }));
        }
        let mut record: Option<Arc<[u8]>> = None;
        let tier = unsafe {
            (self.get)(
                self.handle.as_ptr(),
                key.as_ptr().cast(),
                key.len(),
                (&mut record as *mut Option<Arc<[u8]>>).cast(),
                copy,
            )
        };
        record.map(|record| (record, tier == 2))
    }

    pub(super) fn contains(&self, key: &str) -> bool {
        unsafe { (self.contains)(self.handle.as_ptr(), key.as_ptr().cast(), key.len()) }
    }

    pub(super) fn put(&self, key: &str, value: &[u8]) {
        unsafe {
            (self.put)(
                self.handle.as_ptr(),
                key.as_ptr().cast(),
                key.len(),
                value.as_ptr(),
                value.len(),
            )
        }
    }

    pub(super) fn remove(&self, key: &str) {
        unsafe { (self.remove)(self.handle.as_ptr(), key.as_ptr().cast(), key.len()) };
    }

    pub(super) fn memory_used(&self) -> usize {
        unsafe { (self.memory_used)(self.handle.as_ptr()) }
    }

    pub(super) fn device_writes(&self) -> u64 {
        unsafe { (self.device_writes)(self.handle.as_ptr()) }
    }

    #[cfg(test)]
    pub(super) fn flush_nvm(&self) -> Result<(), &'static str> {
        let flush = self.flush_nvm.ok_or("CacheLib bridge does not expose flush_nvm")?;
        if unsafe { flush(self.handle.as_ptr()) } {
            Ok(())
        } else {
            Err("CacheLib could not drain its pending SSD operations")
        }
    }

    #[cfg(test)]
    pub(super) fn device_bytes(&self) -> Option<(f64, f64)> {
        let poll = self.device_bytes?;
        let (mut read, mut written) = (0.0, 0.0);
        unsafe { poll(self.handle.as_ptr(), &mut read, &mut written) }.then_some((read, written))
    }
}

impl Drop for CacheLib {
    fn drop(&mut self) {
        unsafe { (self.close)(self.handle.as_ptr()) };
    }
}
