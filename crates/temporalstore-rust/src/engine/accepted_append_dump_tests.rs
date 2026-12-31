// SPDX-License-Identifier: Apache-2.0

use super::*;
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::{atomic::{AtomicBool, AtomicUsize, Ordering}, Mutex};
use temporalstore_snapshot::object_store::{
    AppendBlobReceipt, AppendRangeProof, FileObjectStore, ObjectStore,
    ObjectStoreError, ObservedAppendBlob,
};

struct ObservingStore {
    inner: Arc<FileObjectStore>,
    enabled: AtomicBool,
    verified: Arc<AtomicUsize>,
    written: Mutex<Vec<(String, u64, u64)>>,
}

struct OriginalRange {
    store: Arc<FileObjectStore>,
    key: String,
    start: u64,
    length: u64,
    checksum: u32,
    verified: Arc<AtomicUsize>,
}

#[async_trait]
impl AppendRangeProof for OriginalRange {
    async fn verify(&self, key: &str, offset: u64, length: u64) -> Result<bool, ObjectStoreError> {
        assert_eq!(key, self.key);
        assert!(length > 0 && offset >= self.start);
        assert!(offset.checked_add(length).is_some_and(|end| end <= self.start + self.length));
        self.verified.fetch_add(1, Ordering::SeqCst);
        let bytes = self.store.get_range(key, self.start, self.length).await?;
        if crate::checksum::crc32c(&bytes) != self.checksum {
            return Err(ObjectStoreError::Io(std::io::Error::other("original append bytes changed")));
        }
        Ok(true)
    }
}

#[async_trait]
impl ObjectStore for ObservingStore {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        self.inner.put(key, bytes).await
    }
    async fn append_blob(&self, key: &str, bytes: Bytes) -> Result<AppendBlobReceipt, ObjectStoreError> {
        self.inner.append_blob(key, bytes).await
    }
    async fn append_blob_with_proof(&self, key: &str, bytes: Bytes) -> Result<ObservedAppendBlob, ObjectStoreError> {
        let checksum = crate::checksum::crc32c(&bytes);
        let receipt = self.inner.append_blob(key, bytes).await?;
        self.written.lock().unwrap().push((key.to_owned(), receipt.start_offset, receipt.bytes_written));
        let proof = self.enabled.load(Ordering::SeqCst).then(|| Arc::new(OriginalRange {
            store: self.inner.clone(), key: key.to_owned(), start: receipt.start_offset,
            length: receipt.bytes_written, checksum, verified: self.verified.clone(),
        }) as Arc<dyn AppendRangeProof>);
        Ok(ObservedAppendBlob { receipt, proof })
    }
    async fn compare_and_swap(&self, key: &str, expected: Option<Bytes>, new: Bytes) -> Result<(), ObjectStoreError> {
        self.inner.compare_and_swap(key, expected, new).await
    }
    async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> { self.inner.get(key).await }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> { self.inner.list(prefix).await }
    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> { self.inner.delete(key).await }
    fn uri(&self, key: &str) -> String { self.inner.uri(key) }
}

struct Fixture {
    engine: Option<TemporalEngine>,
    store: Arc<ObservingStore>,
    root: tempfile::TempDir,
    wal_root: std::path::PathBuf,
}

impl Fixture {
    fn new(enabled: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let wal_root = root.path().join("indexes/wals");
        let store = Arc::new(ObservingStore {
            inner: Arc::new(FileObjectStore::new(root.path().join("objects"))),
            enabled: AtomicBool::new(enabled), verified: Arc::new(AtomicUsize::new(0)),
            written: Mutex::new(Vec::new()),
        });
        crate::served_storage::serve_root_from_object_store(&wal_root, store.clone(), "wal/").unwrap();
        let mut fixture = Self { engine: None, store, root, wal_root };
        fixture.open();
        assert!(fixture.engine().set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        fixture
    }

    fn engine(&self) -> &TemporalEngine { self.engine.as_ref().unwrap() }

    fn open(&mut self) {
        assert!(self.engine.is_none());
        let root = self.root.path();
        let engine = TemporalEngine::with_local_dirs(
            1 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"));
        engine.wal_store.disable_background_flush_for_test();
        engine.load_shard(1);
        self.engine = Some(engine);
    }

    fn write(&self, key: &str, value: u8) {
        assert!(self.engine().execute(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![value; 128] },
        }).status.ok);
    }

    fn prepare(&self) -> PreparedDumpWal<'static> {
        self.engine().wal_store.flush(1).unwrap();
        let (state, _) = self.engine().capture_shard_checkpoint(1).unwrap();
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&state);
        assert!(!entries.is_empty());
        assert!(entries.iter().all(|entry| entry.kind.as_str() == "string"
            && crate::wal_record::is_wal_resident(entry.address.block_slab_id())));
        let anchor = self.engine().wal_store.stats_without_rescan(1).last_sequence;
        self.engine().prepare_local_dump_wal_dependencies_scoped(
            1, anchor, &state, &entries, DumpWalSource::RecoveryCapture, None).unwrap()
    }

    fn read(&self, key: &str, value: u8) {
        let response = self.engine().execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: key.into() },
        });
        assert!(response.status.ok);
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![value; 128]) });
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        drop(self.engine.take());
        crate::served_storage::stop_serving_root(&self.wal_root);
    }
}

#[test]
fn accepted_string_binding_uses_fresh_original_evidence_after_a_later_write() {
    let f = Fixture::new(true);
    f.write("accepted", 7);
    let plan = f.prepare();
    match &plan.state {
        PreparedDumpWalState::Frames { originals: Some(originals), .. } => {
            assert_eq!(originals.len(), 1);
            assert!(originals[0].1.has_written_proof());
        }
        _ => panic!("actual engine append did not supply its original evidence"),
    }
    f.write("later", 9);
    f.engine().wal_store.flush(1).unwrap();
    take_outcomes_examined();
    let verified = plan.verify_record_bindings().unwrap().unwrap();
    assert_eq!(verified.verified_frames(), 1);
    assert_eq!(f.store.verified.load(Ordering::SeqCst), 1);
    assert_eq!(take_outcomes_examined(), 0, "accepted metadata must avoid outcome hydration");
    assert!(verified.floor().is_some());
    f.read("accepted", 7);
    f.read("later", 9);
}

#[test]
fn accepted_string_binding_refuses_changed_original_bytes_without_publication() {
    let f = Fixture::new(true);
    f.write("accepted", 7);
    let plan = f.prepare();
    let (key, start, length) = f.store.written.lock().unwrap().last().unwrap().clone();
    assert!(length > 16);
    let path = f.store.inner.object_path(&key).unwrap();
    let original = std::fs::read(&path).unwrap();
    let mut changed = original.clone();
    changed[(start + length / 2) as usize] ^= 1;
    std::fs::write(&path, changed).unwrap();
    let before = f.engine().index_log_store.dumped_wal_sequence(1).unwrap();
    let error = plan.verify_record_bindings().err().expect("changed accepted frame was trusted");
    assert_eq!(error.code, "slot_dump_invalid_wal_binding");
    assert_eq!(f.store.verified.load(Ordering::SeqCst), 1);
    assert_eq!(f.engine().index_log_store.dumped_wal_sequence(1).unwrap(), before);
    assert_eq!(f.engine().wal_resident_block_count(1), 1);
    std::fs::write(path, original).unwrap();
    assert_eq!(f.prepare().verify_record_bindings().unwrap().unwrap().verified_frames(), 1);
    f.read("accepted", 7);
}

#[test]
fn unavailable_first_append_does_not_decode_later_original_frames() {
    let f = Fixture::new(false);
    f.write("first", 7);
    f.engine().wal_store.flush(1).unwrap();
    f.store.enabled.store(true, Ordering::SeqCst);
    f.write("later", 9);
    let plan = f.prepare();
    match &plan.state {
        PreparedDumpWalState::Frames { originals: Some(originals), .. } => {
            assert_eq!(originals.len(), 2);
            assert_eq!(originals.iter().filter(|(_, original)| original.has_written_proof()).count(), 1);
        }
        _ => panic!("mixed real appends did not retain their independent receipts"),
    }
    take_outcomes_examined();
    let verified = plan.verify_record_bindings().unwrap().unwrap();
    assert_eq!(verified.verified_frames(), 2);
    assert_eq!(f.store.verified.load(Ordering::SeqCst), 1);
    assert_eq!(take_outcomes_examined(), 1, "only the unavailable frame needs outcome hydration");
    f.read("first", 7);
    f.read("later", 9);
}

#[test]
fn missing_evidence_and_reopened_owners_use_the_checked_frame_reader() {
    for enabled in [false, true] {
        let mut f = Fixture::new(enabled);
        f.write("accepted", 7);
        let plan = f.prepare();
        take_outcomes_examined();
        assert_eq!(plan.verify_record_bindings().unwrap().unwrap().verified_frames(), 1);
        assert_eq!(f.store.verified.load(Ordering::SeqCst), usize::from(enabled));
        let examined = take_outcomes_examined();
        assert_eq!(examined == 0, enabled);
        drop(f.engine.take());
        f.open();
        f.read("accepted", 7);
        let plan = f.prepare();
        match &plan.state {
            PreparedDumpWalState::Frames { originals, .. } => assert!(originals.is_none()),
            _ => panic!("reopened owner lost its WAL-resident dependency"),
        }
        let verified_before = f.store.verified.load(Ordering::SeqCst);
        take_outcomes_examined();
        assert_eq!(plan.verify_record_bindings().unwrap().unwrap().verified_frames(), 1);
        assert_eq!(f.store.verified.load(Ordering::SeqCst), verified_before);
        assert!(take_outcomes_examined() > 0);
    }
}

#[test]
fn many_small_original_ranges_use_the_checked_frame_reader() {
    let f = Fixture::new(true);
    for index in 0..65 { f.write(&format!("small-{index}"), index as u8); }
    let plan = f.prepare();
    match &plan.state {
        PreparedDumpWalState::Frames { originals: Some(originals), .. } => {
            assert_eq!(originals.len(), 65);
            assert!(originals.iter().all(|(_, original)| original.has_written_proof()));
            assert!(originals.iter().all(|(_, original)| !original.prefers_written_proof(originals.len())));
        }
        _ => panic!("real small appends must retain their original evidence"),
    }
    take_outcomes_examined();
    assert_eq!(plan.verify_record_bindings().unwrap().unwrap().verified_frames(), 65);
    assert_eq!(f.store.verified.load(Ordering::SeqCst), 0);
    assert!(take_outcomes_examined() > 0);
    for index in 0..65 { f.read(&format!("small-{index}"), index as u8); }
}

#[test]
fn the_bulk_small_range_reader_still_refuses_actual_frame_tampering() {
    let f = Fixture::new(true);
    for index in 0..65 { f.write(&format!("small-{index}"), index as u8); }
    let plan = f.prepare();
    let (key, start, length) = f.store.written.lock().unwrap().last().unwrap().clone();
    assert!(length > 16);
    let path = f.store.inner.object_path(&key).unwrap();
    let original = std::fs::read(&path).unwrap();
    let mut changed = original.clone();
    changed[(start + length / 2) as usize] ^= 1;
    std::fs::write(&path, changed).unwrap();
    let before = f.engine().index_log_store.dumped_wal_sequence(1).unwrap();
    let error = plan.verify_record_bindings().err().expect("changed small frame was trusted");
    assert_eq!(error.code, "slot_dump_invalid_wal_binding");
    assert_eq!(f.store.verified.load(Ordering::SeqCst), 0);
    assert_eq!(f.engine().index_log_store.dumped_wal_sequence(1).unwrap(), before);
    assert_eq!(f.engine().wal_resident_block_count(1), 65);
    std::fs::write(path, original).unwrap();
    assert_eq!(f.prepare().verify_record_bindings().unwrap().unwrap().verified_frames(), 65);
    for index in 0..65 { f.read(&format!("small-{index}"), index as u8); }
}

#[test]
fn mixed_bulk_capture_keeps_large_original_evidence_and_checks_small_frames() {
    let f = Fixture::new(true);
    for index in 0..65 { f.write(&format!("small-{index}"), index as u8); }
    let mut value = Vec::with_capacity(1 << 20);
    let mut state = 0x4f1bbcdc12345679u64;
    while value.len() < 1 << 20 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        value.extend_from_slice(&state.to_le_bytes());
    }
    assert!(f.engine().execute(ExecuteRequest {
        shard_id: 1, command: Command::StringSet { key: "large".into(), value: value.clone() },
    }).status.ok);
    let plan = f.prepare();
    match &plan.state {
        PreparedDumpWalState::Frames { originals: Some(originals), .. } => {
            assert_eq!(originals.len(), 66);
            assert!(originals.iter().all(|(_, original)| original.has_written_proof()));
            assert_eq!(originals.iter().filter(|(_, original)| original.prefers_written_proof(originals.len())).count(), 1);
        }
        _ => panic!("mixed accepted frames are missing"),
    }
    take_outcomes_examined();
    assert_eq!(plan.verify_record_bindings().unwrap().unwrap().verified_frames(), 66);
    assert_eq!(f.store.verified.load(Ordering::SeqCst), 1);
    assert!(take_outcomes_examined() > 0);
    for index in 0..65 { f.read(&format!("small-{index}"), index as u8); }
    let response = f.engine().execute(ExecuteRequest {
        shard_id: 1, command: Command::StringGet { key: "large".into() },
    });
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(value) });
}

include!("dump_shared_receipt_refusal_dec17.rs");

#[test]
fn one_unmapped_receipt_reads_only_its_own_frame() {
    let f = Fixture::new(true);
    for key in ["left", "middle", "right"] {
        f.write(key, 7);
        f.engine().wal_store.flush(1).unwrap();
    }
    for missing in [0, 1, 2] {
        let mut plan = f.prepare();
        let PreparedDumpWalState::Frames { originals: Some(rows), .. } = &mut plan.state else {
            panic!("expected three original receipts");
        };
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|(_, proof)| proof.has_written_proof()));
        rows[missing].1 = Arc::new(rows[missing].1.with_mismatched_offset());
        let before = f.store.verified.load(Ordering::SeqCst);
        take_outcomes_examined();
        let proof = plan.verify_record_bindings().unwrap().unwrap();
        assert_eq!(proof.verified_frames(), 3);
        assert_eq!(f.store.verified.load(Ordering::SeqCst) - before, 2);
        assert_eq!(take_outcomes_examined(), 1);
    }
}

#[test]
fn an_unmapped_corrupt_frame_still_fails_with_verified_neighbors() {
    let f = Fixture::new(true);
    f.write("first", 3);
    f.engine().wal_store.flush(1).unwrap();
    let (key, start, length) = f.store.written.lock().unwrap().last().unwrap().clone();
    f.write("last", 5);
    let mut plan = f.prepare();
    let PreparedDumpWalState::Frames { originals: Some(rows), .. } = &mut plan.state else {
        panic!("expected both receipts");
    };
    assert_eq!(rows.len(), 2);
    rows[0].1 = Arc::new(rows[0].1.with_mismatched_offset());
    let path = f.store.inner.object_path(&key).unwrap();
    let original = std::fs::read(&path).unwrap();
    let mut changed = original.clone();
    changed[(start + length / 2) as usize] ^= 1;
    std::fs::write(&path, changed).unwrap();
    let failure = plan.verify_record_bindings();
    std::fs::write(&path, original).unwrap();
    assert_eq!(failure.err().expect("missing rejection").code, "slot_dump_invalid_wal_binding");
    assert_eq!(f.store.verified.load(Ordering::SeqCst), 1);
    assert_eq!(f.prepare().verify_record_bindings().unwrap().unwrap().verified_frames(), 2);
}
