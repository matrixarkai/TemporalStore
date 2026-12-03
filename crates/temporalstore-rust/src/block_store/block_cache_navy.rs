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

#[derive(Debug)]
pub(super) struct NavyStore {
    handle: NonNull<c_void>,
    close: unsafe extern "C" fn(Handle),
    get: unsafe extern "C" fn(Handle, Key, usize, *mut c_void, CopyValue) -> c_int,
    get_batch: Option<ReadBatch>,
    put: unsafe extern "C" fn(Handle, Key, usize, *const u8, usize) -> c_int,
    put_batch: Option<WriteBatch>,
    remove: unsafe extern "C" fn(Handle, Key, usize) -> c_int,
    reset: unsafe extern "C" fn(Handle) -> c_int,
    flush: unsafe extern "C" fn(Handle) -> c_int,
    #[cfg(test)]
    device_bytes: Option<unsafe extern "C" fn(Handle, *mut f64, *mut f64) -> bool>,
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
        let get_batch = unsafe { library.get::<ReadBatch>(b"ts_navy_v1_get_batch\0") }.ok().map(|symbol| *symbol);
        let put = symbol!("put");
        let put_batch = unsafe { library.get::<WriteBatch>(b"ts_navy_v1_put_batch\0") }.ok().map(|symbol| *symbol);
        let remove = symbol!("remove");
        let reset = symbol!("reset");
        let flush = symbol!("flush");
        #[cfg(test)]
        let device_bytes = unsafe { library.get(b"ts_navy_v1_device_bytes\0") }
            .ok()
            .map(|symbol| *symbol);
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
            get_batch,
            put,
            put_batch,
            remove,
            reset,
            flush,
            #[cfg(test)]
            device_bytes,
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

    pub(super) fn supports_batch_writes(&self) -> bool {
        self.put_batch.is_some()
    }

    #[cfg(test)]
    pub(super) fn device_bytes(&self) -> Option<(f64, f64)> {
        let poll = self.device_bytes?;
        let (mut read, mut written) = (0.0, 0.0);
        unsafe { poll(self.handle.as_ptr(), &mut read, &mut written) }.then_some((read, written))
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

    fn get_batch(&self, keys: &[&str]) -> Result<Vec<Option<Vec<u8>>>, CacheError> {
        let Some(read_batch) = self.get_batch else {
            return keys.iter().map(|key| match self.get(key) {
                Ok(value) => Ok(Some(value)),
                Err(CacheError::NotFound) => Ok(None),
                Err(error) => Err(error),
            }).collect();
        };
        const WINDOW: usize = 32;
        unsafe extern "C" fn copy(
            context: *mut c_void,
            index: usize,
            bytes: *const u8,
            len: usize,
        ) {
            let output = unsafe { &mut *context.cast::<Vec<Option<Vec<u8>>>>() };
            let value = if len == 0 {
                Vec::new()
            } else {
                unsafe { std::slice::from_raw_parts(bytes, len) }.to_vec()
            };
            output[index] = Some(value);
        }
        let mut result = Vec::with_capacity(keys.len());
        let mut reads = Vec::with_capacity(WINDOW);
        for window in keys.chunks(WINDOW) {
            reads.extend(window.iter().map(|key| NavyRead {
                key: key.as_ptr().cast(),
                key_size: key.len(),
            }));
            let mut output: Vec<Option<Vec<u8>>> = vec![None; window.len()];
            // Native jobs are drained before copying results back into this window.
            let status = unsafe {
                read_batch(
                    self.handle.as_ptr(),
                    reads.as_ptr(),
                    reads.len(),
                    (&mut output as *mut Vec<Option<Vec<u8>>>).cast(),
                    copy,
                )
            };
            Self::result(status, "batch read")?;
            result.extend(output);
            reads.clear();
        }
        Ok(result)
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

    fn put_batch(&self, entries: Vec<(String, Vec<u8>)>) -> Result<(), CacheError> {
        let Some(write_batch) = self.put_batch else {
            return entries.into_iter().try_for_each(|(key, value)| self.put(&key, value));
        };
        const WINDOW: usize = 32;
        let mut seen = std::collections::HashSet::with_capacity(WINDOW);
        let mut writes = Vec::with_capacity(WINDOW);
        for window in entries.chunks(WINDOW) {
            seen.clear();
            if !window.iter().all(|(key, _)| seen.insert(key.as_str())) {
                for (key, value) in window {
                    Self::result(
                        unsafe {
                            (self.put)(
                                self.handle.as_ptr(),
                                key.as_ptr().cast(),
                                key.len(),
                                value.as_ptr(),
                                value.len(),
                            )
                        },
                        "write",
                    )?;
                }
                continue;
            }
            writes.extend(window.iter().map(|(key, value)| NavyWrite {
                key: key.as_ptr().cast(),
                key_size: key.len(),
                value: value.as_ptr(),
                size: value.len(),
            }));
            // All entry buffers stay alive until the native call drains the window.
            Self::result(
                unsafe { write_batch(self.handle.as_ptr(), writes.as_ptr(), writes.len()) },
                "batch write",
            )?;
            writes.clear();
        }
        Ok(())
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
