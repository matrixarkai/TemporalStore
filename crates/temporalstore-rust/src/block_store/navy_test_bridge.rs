// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Local Navy ABI fixture for hosts without CacheLib. This is a correctness
//! fixture only. Native performance results require the configured bridge.
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::slice::from_raw_parts;
use std::sync::Mutex;

type Rows = HashMap<Vec<u8>, Vec<u8>>;
pub struct Device {
    file: Mutex<File>,
    rows: Mutex<Rows>,
}
#[repr(C)]
pub struct Key {
    ptr: *const u8,
    len: usize,
}
#[repr(C)]
pub struct Entry {
    key: Key,
    value: Key,
}

// All input buffers and callbacks belong to the calling bridge for the duration
// of the call. Only owned copies are kept after a write.
#[no_mangle]
pub unsafe extern "C" fn ts_navy_v1_open(
    path: *const c_char,
    _capacity: u64,
    fresh: bool,
    _error: *mut c_char,
    _len: usize,
) -> *mut Device {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::OsStr::from_bytes(CStr::from_ptr(path).to_bytes());
    let mut file = File::options()
        .read(true)
        .write(true)
        .create(fresh)
        .truncate(fresh)
        .open(path)
        .unwrap();
    let mut rows = Rows::new();
    if !fresh {
        let mut raw = Vec::new();
        file.read_to_end(&mut raw).unwrap();
        let mut input = raw.as_slice();
        let mut field = || {
            let mut len = [0; 8];
            input.read_exact(&mut len).unwrap();
            let (data, rest) = input.split_at(u64::from_le_bytes(len) as usize);
            input = rest;
            data.to_vec()
        };
        // Read the entry count independently of field lengths.
        let count = field();
        for _ in 0..u64::from_le_bytes(count.try_into().unwrap()) {
            rows.insert(field(), field());
        }
    }
    Box::into_raw(Box::new(Device {
        file: Mutex::new(file),
        rows: Mutex::new(rows),
    }))
}
#[no_mangle]
pub unsafe extern "C" fn ts_navy_v1_close(device: *mut Device) {
    drop(Box::from_raw(device))
}
#[no_mangle]
pub extern "C" fn ts_navy_v1_persist(d: &Device) -> i32 {
    let rows = d.rows.lock().unwrap();
    let mut file = d.file.lock().unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.set_len(0).unwrap();
    let mut write = |data: &[u8]| {
        file.write_all(&(data.len() as u64).to_le_bytes()).unwrap();
        file.write_all(data).unwrap();
    };
    write(&(rows.len() as u64).to_le_bytes());
    for (k, v) in rows.iter() {
        write(k);
        write(v);
    }
    file.sync_all().unwrap();
    0
}
#[no_mangle]
pub extern "C" fn ts_navy_v1_flush(_: &Device) -> i32 {
    0
}
#[no_mangle]
pub extern "C" fn ts_navy_v1_reset(d: &Device) -> i32 {
    d.rows.lock().unwrap().clear();
    0
}
#[no_mangle]
pub unsafe extern "C" fn ts_navy_v1_remove(d: &Device, k: *const u8, n: usize) -> i32 {
    d.rows.lock().unwrap().remove(from_raw_parts(k, n));
    0
}
#[no_mangle]
pub unsafe extern "C" fn ts_navy_v1_put(
    d: &Device,
    k: *const u8,
    n: usize,
    v: *const u8,
    len: usize,
) -> i32 {
    d.rows.lock().unwrap().insert(
        from_raw_parts(k, n).to_vec(),
        from_raw_parts(v, len).to_vec(),
    );
    0
}
#[no_mangle]
pub unsafe extern "C" fn ts_navy_v1_put_batch(d: &Device, items: *const Entry, n: usize) -> i32 {
    for e in from_raw_parts(items, n) {
        ts_navy_v1_put(d, e.key.ptr, e.key.len, e.value.ptr, e.value.len);
    }
    0
}
#[no_mangle]
pub unsafe extern "C" fn ts_navy_v1_get(
    d: &Device,
    k: *const u8,
    n: usize,
    ctx: *mut c_void,
    copy: extern "C" fn(*mut c_void, *const u8, usize),
) -> i32 {
    let value = d.rows.lock().unwrap().get(from_raw_parts(k, n)).cloned();
    if let Some(v) = value {
        copy(ctx, v.as_ptr(), v.len());
        0
    } else {
        1
    }
}
#[no_mangle]
pub unsafe extern "C" fn ts_navy_v1_get_batch(
    d: &Device,
    keys: *const Key,
    n: usize,
    ctx: *mut c_void,
    copy: extern "C" fn(*mut c_void, usize, *const u8, usize),
) -> i32 {
    for (i, k) in from_raw_parts(keys, n).iter().enumerate() {
        let value = d
            .rows
            .lock()
            .unwrap()
            .get(from_raw_parts(k.ptr, k.len))
            .cloned();
        if let Some(v) = value {
            copy(ctx, i, v.as_ptr(), v.len());
        }
    }
    0
}
