// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::NonNull;

use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW};
use matrixcache::{CacheError, SsdBlockStore, StringViewBuffer};

type Handle = *mut c_void;
type Key = *const c_char;
type CopyValue = unsafe extern "C" fn(*mut c_void, *const u8, usize);

#[derive(Debug)]
pub(super) struct NavyStore {
    handle: NonNull<c_void>,
    close: unsafe extern "C" fn(Handle),
    get: unsafe extern "C" fn(Handle, Key, usize, *mut c_void, CopyValue) -> c_int,
    put: unsafe extern "C" fn(Handle, Key, usize, *const u8, usize) -> c_int,
    remove: unsafe extern "C" fn(Handle, Key, usize) -> c_int,
    reset: unsafe extern "C" fn(Handle) -> c_int,
    flush: unsafe extern "C" fn(Handle) -> c_int,
    _library: Library,
}

// Navy supports concurrent operations. The handle and library outlive every call.
unsafe impl Send for NavyStore {}
unsafe impl Sync for NavyStore {}

impl NavyStore {
    pub(super) fn open(file: &Path, capacity: usize, bridge: &Path) -> Result<Self, String> {
        if !bridge.is_absolute() {
            return Err("TS_BLOCK_CACHE_CACHELIB_LIBRARY must be an absolute path".into());
        }
        let file = CString::new(file.as_os_str().as_bytes()).map_err(|error| error.to_string())?;
        let library = unsafe { Library::open(Some(bridge), RTLD_NOW | RTLD_LOCAL) }
            .map_err(|error| format!("could not load Navy bridge {}: {error}", bridge.display()))?;
        macro_rules! symbol {
            ($name:literal) => {{
                let name = concat!("ts_navy_v1_", $name, "\0");
                *unsafe { library.get(name.as_bytes()) }
                    .map_err(|error| format!("Navy bridge symbol {name:?}: {error}"))?
            }};
        }
        let open: unsafe extern "C" fn(Key, u64, bool, *mut c_char, usize) -> Handle =
            symbol!("open");
        let close = symbol!("close");
        let get = symbol!("get");
        let put = symbol!("put");
        let remove = symbol!("remove");
        let reset = symbol!("reset");
        let flush = symbol!("flush");
        let mut error = [0; 1024];
        let handle = unsafe {
            open(
                file.as_ptr(),
                capacity as u64,
                true,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        let handle = NonNull::new(handle).ok_or_else(|| {
            let reason = unsafe { CStr::from_ptr(error.as_ptr()) }.to_string_lossy();
            format!("could not open Navy: {reason}")
        })?;
        Ok(Self {
            handle,
            close,
            get,
            put,
            remove,
            reset,
            flush,
            _library: library,
        })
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
}

impl SsdBlockStore for NavyStore {
    fn get(&self, key: &str) -> Result<Vec<u8>, CacheError> {
        unsafe extern "C" fn copy(context: *mut c_void, bytes: *const u8, len: usize) {
            let output = unsafe { &mut *context.cast::<Vec<u8>>() };
            if len != 0 {
                output.extend_from_slice(unsafe { std::slice::from_raw_parts(bytes, len) });
            }
        }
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

    fn put(&self, key: &str, value: Vec<u8>) -> Result<(), CacheError> {
        let status = unsafe {
            (self.put)(
                self.handle.as_ptr(),
                key.as_ptr().cast(),
                key.len(),
                value.as_ptr(),
                value.len(),
            )
        };
        Self::result(status, "write")
    }

    fn delete(&self, key: &str) -> Result<(), CacheError> {
        let status = unsafe { (self.remove)(self.handle.as_ptr(), key.as_ptr().cast(), key.len()) };
        match Self::result(status, "delete") {
            Err(CacheError::NotFound) => Ok(()),
            result => result,
        }
    }

    fn reset(&self) -> Result<(), CacheError> {
        Self::result(unsafe { (self.reset)(self.handle.as_ptr()) }, "reset")
    }

    fn flush(&self) -> Result<(), CacheError> {
        Self::result(unsafe { (self.flush)(self.handle.as_ptr()) }, "flush")
    }

    fn visit(&self, _: &mut dyn FnMut(&str, StringViewBuffer) -> bool) -> Result<(), CacheError> {
        Err(CacheError::InvalidConfig(
            "TemporalStore's Navy block cache is rebuilt on restart".into(),
        ))
    }
}

impl Drop for NavyStore {
    fn drop(&mut self) {
        unsafe { (self.close)(self.handle.as_ptr()) };
    }
}
