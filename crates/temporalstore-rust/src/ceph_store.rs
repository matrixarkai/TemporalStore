// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Optional native RADOS storage. Requires librados.so.2 and an existing pool.
//! The cluster handle is shared; mutable I/O contexts belong to individual operations.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_long, c_void};
use std::ptr;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use libloading::Library;
use temporalstore_snapshot::object_store::{AppendBlobReceipt, ObjectStore, ObjectStoreError};

type Handle = *mut c_void;
type Callback = Option<unsafe extern "C" fn(Handle, Handle)>;
const ATTEMPTS: usize = 8;

macro_rules! rados_api {
    ($($name:ident: $ty:ty),+ $(,)?) => {
        struct Api { $($name: $ty,)+ _library: Library }
        impl Api {
            unsafe fn load() -> Result<Self, ObjectStoreError> {
                let library = Library::new("librados.so.2").map_err(native_load_error)?;
                Ok(Self {
                    $($name: *library.get::<$ty>(concat!(stringify!($name), "\0").as_bytes())
                        .map_err(native_load_error)?,)+
                    _library: library,
                })
            }
        }
    }
}

rados_api! {
    rados_create2: unsafe extern "C" fn(*mut Handle, *const c_char, *const c_char, u64) -> c_int,
    rados_conf_read_file: unsafe extern "C" fn(Handle, *const c_char) -> c_int,
    rados_connect: unsafe extern "C" fn(Handle) -> c_int,
    rados_shutdown: unsafe extern "C" fn(Handle),
    rados_ioctx_create: unsafe extern "C" fn(Handle, *const c_char, *mut Handle) -> c_int,
    rados_ioctx_destroy: unsafe extern "C" fn(Handle),
    rados_ioctx_set_namespace: unsafe extern "C" fn(Handle, *const c_char),
    rados_stat: unsafe extern "C" fn(Handle, *const c_char, *mut u64, *mut c_long) -> c_int,
    rados_get_last_version: unsafe extern "C" fn(Handle) -> u64,
    rados_create_read_op: unsafe extern "C" fn() -> Handle,
    rados_release_read_op: unsafe extern "C" fn(Handle),
    rados_read_op_assert_version: unsafe extern "C" fn(Handle, u64),
    rados_read_op_read: unsafe extern "C" fn(Handle, u64, usize, *mut c_char, *mut usize, *mut c_int),
    rados_read_op_operate: unsafe extern "C" fn(Handle, Handle, *const c_char, c_int) -> c_int,
    rados_create_write_op: unsafe extern "C" fn() -> Handle,
    rados_release_write_op: unsafe extern "C" fn(Handle),
    rados_write_op_assert_version: unsafe extern "C" fn(Handle, u64),
    rados_write_op_create: unsafe extern "C" fn(Handle, c_int, *const c_char),
    rados_write_op_write_full: unsafe extern "C" fn(Handle, *const c_char, usize),
    rados_write_op_append: unsafe extern "C" fn(Handle, *const c_char, usize),
    rados_write_op_remove: unsafe extern "C" fn(Handle),
    rados_aio_create_completion: unsafe extern "C" fn(Handle, Callback, Callback, *mut Handle) -> c_int,
    rados_aio_write_op_operate: unsafe extern "C" fn(Handle, Handle, Handle, *const c_char, *mut c_void, c_int) -> c_int,
    rados_aio_wait_for_safe: unsafe extern "C" fn(Handle) -> c_int,
    rados_aio_get_return_value: unsafe extern "C" fn(Handle) -> c_int,
    rados_aio_release: unsafe extern "C" fn(Handle),
    rados_nobjects_list_open: unsafe extern "C" fn(Handle, *mut Handle) -> c_int,
    rados_nobjects_list_next: unsafe extern "C" fn(Handle, *mut *const c_char, *mut *const c_char, *mut *const c_char) -> c_int,
    rados_nobjects_list_close: unsafe extern "C" fn(Handle),
}

fn native_load_error(error: libloading::Error) -> ObjectStoreError {
    ObjectStoreError::Io(std::io::Error::new(std::io::ErrorKind::Unsupported, error))
}

fn cstring(value: &str, empty: bool) -> Result<CString, ObjectStoreError> {
    if !empty && value.is_empty() {
        return Err(ObjectStoreError::InvalidKey("empty RADOS identifier".into()));
    }
    CString::new(value).map_err(|_| ObjectStoreError::InvalidKey("NUL in RADOS identifier".into()))
}

fn error(code: c_int, key: &str) -> ObjectStoreError {
    if code == -2 {
        ObjectStoreError::NotFound(key.into())
    } else {
        ObjectStoreError::Io(std::io::Error::from_raw_os_error(-code))
    }
}

fn checked(code: c_int, key: &str) -> Result<(), ObjectStoreError> {
    if code < 0 { Err(error(code, key)) } else { Ok(()) }
}

fn conflict(code: c_int) -> bool {
    matches!(code, -2 | -17 | -34 | -75)
}

fn condition(key: &str) -> ObjectStoreError {
    ObjectStoreError::ConditionFailed { key: key.into(), detail: "RADOS object precondition changed".into() }
}

fn nonnull(handle: Handle) -> Result<Handle, ObjectStoreError> {
    if handle.is_null() {
        Err(ObjectStoreError::Io(std::io::Error::from(std::io::ErrorKind::OutOfMemory)))
    } else { Ok(handle) }
}

/// Configuration uses Ceph's normal config/keyring files, never URI credentials.
#[derive(Clone)]
pub struct CephRadosOptions {
    pub cluster: String,
    pub client: String,
    pub config_file: String,
    pub pool: String,
    pub namespace: String,
}

struct Cluster {
    api: Api,
    handle: Handle,
    pool: CString,
    namespace: CString,
}

// librados supports sharing a connected cluster. Every operation creates and destroys its
// own ioctx, so namespace and last-version state are never shared between callers.
unsafe impl Send for Cluster {}
unsafe impl Sync for Cluster {}

impl Drop for Cluster {
    fn drop(&mut self) { unsafe { (self.api.rados_shutdown)(self.handle) } }
}

struct Io<'a> { cluster: &'a Cluster, handle: Handle }
impl Drop for Io<'_> {
    fn drop(&mut self) { unsafe { (self.cluster.api.rados_ioctx_destroy)(self.handle) } }
}
struct Op<'a> { api: &'a Api, handle: Handle, write: bool }
impl Drop for Op<'_> {
    fn drop(&mut self) { unsafe {
        if self.write { (self.api.rados_release_write_op)(self.handle) }
        else { (self.api.rados_release_read_op)(self.handle) }
    } }
}
struct Completion<'a> { api: &'a Api, handle: Handle }
impl Drop for Completion<'_> {
    fn drop(&mut self) { unsafe { (self.api.rados_aio_release)(self.handle) } }
}

impl Cluster {
    fn io(&self) -> Result<Io<'_>, ObjectStoreError> {
        let mut handle = ptr::null_mut();
        unsafe {
            checked((self.api.rados_ioctx_create)(self.handle, self.pool.as_ptr(), &mut handle), "pool")?;
            let io = Io { cluster: self, handle: nonnull(handle)? };
            (self.api.rados_ioctx_set_namespace)(handle, self.namespace.as_ptr());
            Ok(io)
        }
    }
}

impl Io<'_> {
    fn stat(&self, key: &CString) -> Result<(u64, u64), c_int> {
        let mut size = 0;
        let mut modified = 0;
        unsafe {
            let result = (self.cluster.api.rados_stat)(self.handle, key.as_ptr(), &mut size, &mut modified);
            if result < 0 { Err(result) }
            else {
                let version = (self.cluster.api.rados_get_last_version)(self.handle);
                if version == 0 { Err(-5) } else { Ok((size, version)) }
            }
        }
    }

    fn op(&self, write: bool) -> Result<Op<'_>, ObjectStoreError> {
        let api = &self.cluster.api;
        let handle = unsafe { if write { (api.rados_create_write_op)() } else { (api.rados_create_read_op)() } };
        Ok(Op { api, handle: nonnull(handle)?, write })
    }

    fn write(&self, op: &Op<'_>, key: &CString) -> Result<c_int, ObjectStoreError> {
        let api = &self.cluster.api;
        let mut handle = ptr::null_mut();
        unsafe {
            checked((api.rados_aio_create_completion)(ptr::null_mut(), None, None, &mut handle), "completion")?;
            let completion = Completion { api, handle: nonnull(handle)? };
            checked((api.rados_aio_write_op_operate)(op.handle, self.handle, completion.handle,
                key.as_ptr(), ptr::null_mut(), 0), "submit")?;
            // Do not acknowledge a memory-only completion. Buffers and the operation stay
            // alive until the exact completion reaches stable storage (or returns failure).
            checked((api.rados_aio_wait_for_safe)(completion.handle), "durability wait")?;
            Ok((api.rados_aio_get_return_value)(completion.handle))
        }
    }

    fn read(&self, key: &str, range: Option<(u64, u64)>) -> Result<(Bytes, u64), ObjectStoreError> {
        let oid = cstring(key, false)?;
        for _ in 0..ATTEMPTS {
            let (size, version) = self.stat(&oid).map_err(|code| error(code, key))?;
            let (offset, length) = range.unwrap_or((0, size));
            if offset.checked_add(length).filter(|end| *end <= size).is_none() {
                return Err(ObjectStoreError::InvalidKey("RADOS range exceeds object".into()));
            }
            let length = usize::try_from(length).map_err(|_| ObjectStoreError::InvalidKey("RADOS range too large".into()))?;
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(length).map_err(|_| ObjectStoreError::Io(std::io::ErrorKind::OutOfMemory.into()))?;
            bytes.resize(length, 0);
            let op = self.op(false)?;
            let mut read = 0;
            let mut result = 0;
            unsafe {
                (op.api.rados_read_op_assert_version)(op.handle, version);
                (op.api.rados_read_op_read)(op.handle, offset, length, bytes.as_mut_ptr().cast(), &mut read, &mut result);
                let code = (op.api.rados_read_op_operate)(op.handle, self.handle, oid.as_ptr(), 0);
                if conflict(code) { continue; }
                checked(code, key)?;
            }
            checked(result, key)?;
            if read != length {
                return Err(ObjectStoreError::Io(std::io::ErrorKind::UnexpectedEof.into()));
            }
            return Ok((Bytes::from(bytes), version));
        }
        Err(condition(key))
    }
}

#[derive(Clone)]
pub struct CephRadosStore { cluster: Arc<Cluster>, uri: String }

fn native_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        // Only blocking native work is dispatched here. Stream workers may be
        // waiting for it, so it cannot share their blocking pool.
        tokio::runtime::Builder::new_current_thread()
            .thread_name("ceph-native-io")
            .build()
            .expect("the native object dispatcher starts")
    })
}

async fn native_work<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ObjectStoreError> + Send + 'static,
) -> Result<T, ObjectStoreError> {
    native_runtime().spawn_blocking(work).await
        .map_err(|error| ObjectStoreError::Io(std::io::Error::other(error)))?
}

impl CephRadosStore {
    /// Connect to an existing pool. This does not provision or change cluster policy.
    pub fn connect(options: CephRadosOptions) -> Result<Self, ObjectStoreError> {
        let cluster_name = cstring(&options.cluster, false)?;
        let client = cstring(&options.client, false)?;
        let config = cstring(&options.config_file, false)?;
        let pool = cstring(&options.pool, false)?;
        let namespace = cstring(&options.namespace, true)?;
        if options.namespace == "\u{1}" {
            return Err(ObjectStoreError::InvalidKey("all-namespace selector is not a storage namespace".into()));
        }
        let api = unsafe { Api::load()? };
        let mut handle = ptr::null_mut();
        unsafe { checked((api.rados_create2)(&mut handle, cluster_name.as_ptr(), client.as_ptr(), 0), "cluster")?; }
        let cluster = Arc::new(Cluster { api, handle: nonnull(handle)?, pool, namespace });
        unsafe {
            checked((cluster.api.rados_conf_read_file)(handle, config.as_ptr()), "config")?;
            checked((cluster.api.rados_connect)(handle), "connect")?;
        }
        // Refuse a missing/inaccessible pool at construction, not on the first append.
        drop(cluster.io()?);
        let uri = format!("ceph://{}/{}/{}", hex::encode(options.cluster), hex::encode(options.pool), hex::encode(options.namespace));
        Ok(Self { cluster, uri })
    }

    async fn run<T: Send + 'static>(&self, work: impl FnOnce(Io<'_>) -> Result<T, ObjectStoreError> + Send + 'static) -> Result<T, ObjectStoreError> {
        let cluster = Arc::clone(&self.cluster);
        native_work(move || work(cluster.io()?)).await
    }
}

#[async_trait]
impl ObjectStore for CephRadosStore {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        let key = cstring(key, false)?;
        self.run(move |io| {
            let op = io.op(true)?;
            unsafe { (op.api.rados_write_op_write_full)(op.handle, bytes.as_ptr().cast(), bytes.len()); }
            checked(io.write(&op, &key)?, "put")
        }).await
    }

    async fn compare_and_swap(&self, key: &str, expected: Option<Bytes>, new: Bytes) -> Result<(), ObjectStoreError> {
        let key = key.to_owned();
        self.run(move |io| {
            let oid = cstring(&key, false)?;
            let op = io.op(true)?;
            if let Some(expected) = expected {
                let (current, version) = match io.read(&key, None) {
                    Err(ObjectStoreError::NotFound(_)) => return Err(condition(&key)),
                    other => other?,
                };
                if current != expected { return Err(condition(&key)); }
                unsafe { (op.api.rados_write_op_assert_version)(op.handle, version); }
            } else {
                unsafe { (op.api.rados_write_op_create)(op.handle, 1, ptr::null()); }
            }
            unsafe { (op.api.rados_write_op_write_full)(op.handle, new.as_ptr().cast(), new.len()); }
            let code = io.write(&op, &oid)?;
            if conflict(code) { Err(condition(&key)) } else { checked(code, &key) }
        }).await
    }

    async fn append_blob(&self, key: &str, bytes: Bytes) -> Result<AppendBlobReceipt, ObjectStoreError> {
        let key = key.to_owned();
        self.run(move |io| {
            let oid = cstring(&key, false)?;
            for _ in 0..ATTEMPTS {
                let observed = match io.stat(&oid) {
                    Ok(value) => Some(value),
                    Err(-2) => None,
                    Err(code) => return Err(error(code, &key)),
                };
                let start = observed.map_or(0, |value| value.0);
                let end = start.checked_add(bytes.len() as u64)
                    .ok_or_else(|| ObjectStoreError::InvalidKey("RADOS append overflow".into()))?;
                let op = io.op(true)?;
                unsafe {
                    if let Some((_, version)) = observed { (op.api.rados_write_op_assert_version)(op.handle, version); }
                    else { (op.api.rados_write_op_create)(op.handle, 1, ptr::null()); }
                    (op.api.rados_write_op_append)(op.handle, bytes.as_ptr().cast(), bytes.len());
                }
                let code = io.write(&op, &oid)?;
                if conflict(code) { continue; }
                checked(code, &key)?;
                return Ok(AppendBlobReceipt { key, start_offset: start, end_offset: end,
                    bytes_written: bytes.len() as u64, object_length: end,
                    physical_slab_count: 0, first_physical_offset: None });
            }
            Err(condition(&key))
        }).await
    }

    async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> {
        let key = key.to_owned();
        self.run(move |io| io.read(&key, None).map(|value| value.0)).await
    }

    async fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Bytes, ObjectStoreError> {
        let key = key.to_owned();
        self.run(move |io| io.read(&key, Some((offset, length))).map(|value| value.0)).await
    }

    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> {
        let key = cstring(key, false)?;
        self.run(move |io| {
            let op = io.op(true)?;
            unsafe { (op.api.rados_write_op_remove)(op.handle); }
            match io.write(&op, &key)? { -2 => Ok(()), code => checked(code, "delete") }
        }).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> {
        let prefix = prefix.to_owned();
        cstring(&prefix, true)?;
        self.run(move |io| {
            struct Listing<'a> { api: &'a Api, handle: Handle }
            impl Drop for Listing<'_> {
                fn drop(&mut self) { unsafe { (self.api.rados_nobjects_list_close)(self.handle) } }
            }
            let mut handle = ptr::null_mut();
            unsafe { checked((io.cluster.api.rados_nobjects_list_open)(io.handle, &mut handle), "list")?; }
            let listing = Listing { api: &io.cluster.api, handle: nonnull(handle)? };
            let mut keys = Vec::new();
            loop {
                let mut name = ptr::null();
                let code = unsafe { (listing.api.rados_nobjects_list_next)(listing.handle, &mut name, ptr::null_mut(), ptr::null_mut()) };
                if code == -2 { break; }
                checked(code, "list")?;
                if name.is_null() { return Err(ObjectStoreError::InvalidKey("missing RADOS list name".into())); }
                let name = unsafe { CStr::from_ptr(name) }.to_str()
                    .map_err(|_| ObjectStoreError::InvalidKey("non-UTF8 RADOS key".into()))?;
                if name.starts_with(&prefix) { keys.push(name.to_owned()); }
            }
            keys.sort();
            keys.dedup();
            Ok(keys)
        }).await
    }

    fn uri(&self, key: &str) -> String { format!("{}/{}", self.uri, hex::encode(key)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_dispatch_progresses_while_the_callers_only_blocking_worker_waits() {
        use std::time::Duration;
        let caller = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1).max_blocking_threads(1).enable_all().build().unwrap();
        let handle = caller.handle().clone();
        let waiting = caller.spawn_blocking(move || {
            let (send, receive) = std::sync::mpsc::sync_channel(1);
            handle.spawn(async move {
                let result = native_work(|| Ok(17usize)).await;
                let _ = send.send(result);
            });
            receive.recv_timeout(Duration::from_secs(5))
        });
        let value = caller.block_on(waiting).unwrap()
            .expect("native work must finish before the sole caller worker is released").unwrap();
        assert_eq!(value, 17);
    }

    #[test]
    fn native_dispatch_keeps_a_peer_operation_independent_of_parked_work() {
        use std::time::Duration;
        struct Release(std::sync::mpsc::Sender<()>);
        impl Drop for Release {
            fn drop(&mut self) { let _ = self.0.send(()); }
        }
        let caller = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1).max_blocking_threads(1).enable_all().build().unwrap();
        let (entered_send, entered_receive) = std::sync::mpsc::sync_channel(1);
        let (release_send, release_receive) = std::sync::mpsc::channel();
        let release = Release(release_send);
        let parked = caller.spawn(async move {
            native_work(move || {
                entered_send.send(()).unwrap();
                release_receive.recv_timeout(Duration::from_secs(15))
                    .expect("release the actual parked native operation");
                Ok(())
            }).await
        });
        entered_receive.recv_timeout(Duration::from_secs(5)).unwrap();
        let peer = caller.block_on(async {
            tokio::time::timeout(Duration::from_secs(3), native_work(|| Ok(23usize))).await
        }).expect("the peer must finish while the first native operation is still parked").unwrap();
        assert_eq!(peer, 23);
        drop(release);
        caller.block_on(parked).unwrap().unwrap();
    }

    #[test]
    fn invalid_identifiers_refuse_before_native_connection() {
        assert!(cstring("", false).is_err());
        assert!(cstring("a\0b", false).is_err());
        assert!(cstring("", true).is_ok());
        assert!(cstring("tenant/shard-1", false).is_ok());
        for (pool, namespace) in [("", "test"), ("pool", "\u{1}"), ("pool\0bad", "test")] {
            let result = CephRadosStore::connect(CephRadosOptions {
                cluster: "ceph".into(), client: "client.test".into(),
                config_file: "/unused/ceph.conf".into(), pool: pool.into(), namespace: namespace.into(),
            });
            assert!(matches!(result, Err(ObjectStoreError::InvalidKey(_))));
        }
    }

    #[test]
    fn only_definite_version_conflicts_allow_append_retry() {
        for code in [-2, -17, -34, -75] { assert!(conflict(code)); }
        for code in [-5, -13, -28, -110] { assert!(!conflict(code)); }
        assert!(matches!(error(-2, "key"), ObjectStoreError::NotFound(_)));
        assert!(matches!(error(-110, "key"), ObjectStoreError::Io(_)));
    }

    #[test]
    fn shared_adapter_reuses_durable_log_recovery_and_fence_checks() {
        use crate::durable_log::{DurableLogs, LogFence, LogOptions};
        use temporalstore_snapshot::object_store::FileObjectStore;
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileObjectStore::new(dir.path().to_path_buf()));
        let logs = DurableLogs::with_shared_object_store(store.clone(), "tenant/");
        logs.set_fence(&LogFence::default(), "owner", b"one").unwrap();
        let fence = LogFence { name: "owner".into(), data: b"one".to_vec() };
        let writer = logs.open_log(&fence, "wal/", LogOptions::default()).unwrap();
        let id = writer.append_durable(b"common framing").unwrap();
        writer.close().unwrap();
        drop(writer);
        drop(logs);
        let logs = DurableLogs::with_shared_object_store(store, "tenant/");
        let writer = logs.open_log(&fence, "wal/", LogOptions::default()).unwrap();
        assert_eq!(writer.read_record(id).unwrap(), b"common framing");
        logs.set_fence(&fence, "owner", b"two").unwrap();
        assert!(logs.set_fence(&fence, "owner", b"stale").is_err());
        assert!(logs.open_log(&fence, "other/", LogOptions::default()).is_err());
        drop(writer);
    }
}
