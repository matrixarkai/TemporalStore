// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};
use temporalstore_snapshot::object_store::{AppendBlobReceipt, ObjectStore, ObjectStoreError};

struct Observed {
    store: Arc<dyn ObjectStore>,
    armed: AtomicBool,
    requests: Mutex<Vec<(u64, u64)>>,
    short: bool,
}

#[async_trait::async_trait]
impl ObjectStore for Observed {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        self.store.put(key, bytes).await
    }
    async fn append_blob(&self, key: &str, bytes: Bytes) -> Result<AppendBlobReceipt, ObjectStoreError> {
        self.store.append_blob(key, bytes).await
    }
    async fn compare_and_swap(&self, key: &str, old: Option<Bytes>, new: Bytes) -> Result<(), ObjectStoreError> {
        self.store.compare_and_swap(key, old, new).await
    }
    async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> { self.store.get(key).await }
    async fn object_length(&self, key: &str) -> Result<u64, ObjectStoreError> {
        self.store.object_length(key).await
    }
    async fn get_range(&self, key: &str, at: u64, len: u64) -> Result<Bytes, ObjectStoreError> {
        let armed = self.armed.load(Ordering::SeqCst);
        if armed {
            self.requests.lock().unwrap().push((at, len));
            if len > WAL_BASE_HEADER_PROBE_BYTES as u64 {
                return Err(ObjectStoreError::Io(std::io::Error::other("header probe read-ahead")));
            }
        }
        self.store.get_range(key, at, if armed && self.short { len.min(7) } else { len }).await
    }
    async fn get_range_from(&self, key: &str, at: u64) -> Result<Option<Bytes>, ObjectStoreError> {
        self.store.get_range_from(key, at).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> { self.store.list(prefix).await }
    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> { self.store.delete(key).await }
    fn uri(&self, key: &str) -> String { self.store.uri(key) }
}

struct Served(PathBuf);
impl Drop for Served {
    fn drop(&mut self) { crate::served_storage::stop_serving_root(&self.0); }
}

fn check_header(short: bool, corrupt: bool) {
    check_probe(short, corrupt, false);
}

fn check_probe(short: bool, corrupt: bool, point: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("wal");
    let observed = Arc::new(Observed { store: crate::served_storage::tests::matrixobject(),
        armed: AtomicBool::new(false), requests: Mutex::new(Vec::new()), short });
    let store: Arc<dyn ObjectStore> = observed.clone();
    crate::served_storage::serve_root_from_object_store(&root, store, "header/").unwrap();
    let _served = Served(root.clone());
    crate::served_storage::create_dir_all(&root).unwrap();
    let path = root.join("piece.log");
    let mut header = crate::log_framing::encode_base_header(731);
    let header_len = header.len() as u64;
    if corrupt { header[7] ^= 1; }
    let mut file = crate::served_storage::open_append(&path).unwrap();
    file.write_all(&header).unwrap();
    file.write_all(&vec![0x5a; 2 << 20]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    observed.armed.store(true, Ordering::SeqCst);
    let result = if point {
        let mut file = crate::served_storage::open_read(&path).unwrap();
        file.seek(SeekFrom::Start(97)).unwrap();
        read_wal_base_from_file(&mut file)
    } else {
        read_wal_base(&path)
    };
    if corrupt { assert!(result.is_err()); }
    else { assert_eq!(result.unwrap(), (731, header_len)); }
    let requests = observed.requests.lock().unwrap();
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|(_, len)| *len <= WAL_BASE_HEADER_PROBE_BYTES as u64));
    if short {
        let mut left = WAL_BASE_HEADER_PROBE_BYTES as u64;
        let mut at = 0;
        for &(offset, length) in requests.iter() {
            assert_eq!((offset, length), (at, left));
            let n = left.min(7);
            at += n;
            left -= n;
        }
        assert_eq!(left, 0);
        assert!(requests.len() > 1);
    }
    else { assert_eq!(requests.as_slice(), &[(0, WAL_BASE_HEADER_PROBE_BYTES as u64)]); }
    drop(requests);
    assert_eq!(read_wal_base(&root.join("absent.log")).unwrap(), (0, 0));
}

#[test]
fn object_header_probe_does_not_fetch_record_payloads() { check_header(false, false); }
#[test]
fn object_header_probe_completes_short_reads() { check_header(true, false); }
#[test]
fn bounded_object_header_probe_still_refuses_bad_checksums() { check_header(false, true); }

#[test]
fn point_reader_bounds_the_open_descriptor_probe() {
    check_probe(false, false, true);
    check_probe(true, false, true);
    check_probe(true, true, true);
}

#[test]
fn served_point_record_reads_stop_before_the_unrelated_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("records");
    let observed = Arc::new(Observed {
        store: crate::served_storage::tests::matrixobject(),
        armed: AtomicBool::new(false),
        requests: Mutex::new(Vec::new()),
        short: true,
    });
    crate::served_storage::serve_root_from_object_store(&root, observed.clone(), "records/").unwrap();
    let _served = Served(root.clone());
    crate::served_storage::create_dir_all(&root).unwrap();
    let path = root.join("point.log");
    let mut writer = crate::served_storage::open_append(&path).unwrap();
    let first = crate::log_framing::encode_frame(&[17; 143]);
    let second = crate::log_framing::encode_frame(&[33; 413]);
    let mut data = vec![0u8; 73];
    data.extend_from_slice(&first);
    data.extend_from_slice(&second);
    data.resize(2 << 20, 0x5a);
    writer.write_all(&data).unwrap();
    writer.sync_all().unwrap();
    drop(writer);
    let mut file = crate::served_storage::open_read(&path).unwrap();
    observed.armed.store(true, Ordering::SeqCst);
    for (offset, expected) in [(73, &first), (73 + first.len() as u64, &second)] {
        observed.requests.lock().unwrap().clear();
        let record = read_point_record(&mut file, offset).unwrap().unwrap();
        assert_eq!(&record.bytes, expected);
        assert_eq!(record.physical_bytes, expected.len() as u64);
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests[0], (offset, 256));
        let end = offset + (expected.len() as u64).div_ceil(256) * 256;
        assert!(requests.iter().all(|&(at, len)| at >= offset && at + len <= end));
    }
}

#[test]
fn served_first_sequence_limits_ranges_and_accounts_for_short_reads() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("first");
    let observed = Arc::new(Observed {
        store: crate::served_storage::tests::matrixobject(),
        armed: AtomicBool::new(false),
        requests: Mutex::new(Vec::new()),
        short: true,
    });
    crate::served_storage::serve_root_from_object_store(&root, observed.clone(), "first/").unwrap();
    let _served = Served(root.clone());
    crate::served_storage::create_dir_all(&root).unwrap();
    let path = root.join("sealed.log");
    let mut data = crate::log_framing::encode_base_header(731);
    let header_len = data.len() as u64;
    let command = Command::StringSet { key: "first".into(), value: (0..=255).cycle().take(390).collect() };
    let record = WriteAheadLogRecord {
        shard_id: 1,
        sequence: 73,
        metadata: Some(WriteAheadLogRecordMetadata::single_command(&command)),
        command: Some(command),
        staged_blocks: Vec::new(),
        outcomes: Vec::new(),
    };
    data.extend(crate::log_framing::encode_frame(&encode_wal_payload(&record).unwrap()));
    let end = data.len() as u64;
    assert!(end > header_len + 256);
    data.resize(2 << 20, 0x5a);
    let mut writer = crate::served_storage::open_append(&path).unwrap();
    writer.write_all(&data).unwrap();
    writer.sync_all().unwrap();
    drop(writer);
    observed.armed.store(true, Ordering::SeqCst);
    let before = wal_piece_read_counts_on_this_thread();
    assert_eq!(first_wal_sequence_in(&path).unwrap(), Some(73));
    let after = wal_piece_read_counts_on_this_thread();
    let requests = observed.requests.lock().unwrap();
    assert!(requests.contains(&(header_len, 256)));
    // The served layer completes each WAL read through successive short ranges.
    let buffers = (end - header_len).div_ceil(256);
    let mut actual = requests.iter();
    for start in std::iter::once(0).chain((0..buffers).map(|i| header_len + i * 256)) {
        for offset in (0..256).step_by(7) {
            assert_eq!(actual.next(), Some(&(start + offset, 256 - offset)));
        }
    }
    assert!(actual.next().is_none());
    assert_eq!(after.1 - before.1, buffers + 1);
    assert_eq!(after.0 - before.0, (buffers + 1) * 256);
    assert_eq!(after.0 - before.0, requests.iter().map(|&(_, n)| n.min(7)).sum::<u64>());
}
