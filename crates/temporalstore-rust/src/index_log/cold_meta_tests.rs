// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::mpsc;
use std::time::Duration;

const SHARD: ShardId = 7;

struct Rolling(Option<u64>);
impl Rolling {
    fn set(bytes: u64) -> Self {
        Self(INDEX_SEGMENT_BYTES_OVERRIDE.with(|value| value.replace(Some(bytes))))
    }
}
impl Drop for Rolling {
    fn drop(&mut self) { INDEX_SEGMENT_BYTES_OVERRIDE.with(|value| value.set(self.0)); }
}

struct ResetHook;
impl Drop for ResetHook {
    fn drop(&mut self) { BEFORE_COLD_META_READ.with(|slot| { slot.borrow_mut().take(); }); }
}

fn append(store: &LocalIndexLogStore, shard: ShardId, key: &str, durable: bool) -> u64 {
    store.append_delta(shard, vec![IndexItem {
        kind: IndexItemKind::Block, routing_bucket: 1, block_ref_key: key.into(),
        object_key: key.into(), model_id: "string".into(), object_id: 1,
        entry: None, deleted: false,
    }], Vec::new(), Some(1), None, false, durable).unwrap()
}

fn seed(root: &Path) -> (MetaItem, usize) {
    let store = LocalIndexLogStore::new(root);
    store.set_dumped_wal_sequence(SHARD, 7, 3).unwrap();
    store.set_slabs(SHARD, Vec::new()).unwrap();
    for i in 0..16 { append(&store, SHARD, &format!("seed-{i}"), true); }
    let expected = store.meta_slot(SHARD).lock().unwrap().clone().unwrap();
    assert_eq!((expected.dumped_wal_sequence, expected.dumped_index_sequence), (7, 3));
    assert!(expected.slab_version > 0);
    let records = store.read_delta_records(SHARD, 0).unwrap().len();
    assert_eq!(records, 18);
    (expected, records)
}

fn cached(store: &LocalIndexLogStore) -> Option<MetaItem> {
    store.meta_slot(SHARD).lock().unwrap().clone()
}

#[test]
fn a_cold_meta_fold_keeps_its_descriptor_while_same_writer_rolls_and_peer_meta_progresses() {
    let _rolling = Rolling::set(0);
    let _group = group_write_in_test(false);
    let _flusher = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let (expected, records) = seed(dir.path());
    let store = LocalIndexLogStore::new(dir.path());
    assert!(cached(&store).is_none());
    let (start_tx, start_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let entered = Arc::new(AtomicBool::new(false));
    let progressed = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let peer = store.clone();
        let worker = scope.spawn(move || {
            start_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            let _rolling = Rolling::set(1);
            let same = append(&peer, SHARD, "late-same", true);
            let other = peer.set_dumped_wal_sequence(8, 11, 2).unwrap();
            let rolled = index_log_segment_paths(&peer.root.path, SHARD).len() > 1;
            let _ = done_tx.send((same, other, rolled));
        });
        let _reset = ResetHook;
        let observed = Arc::clone(&entered);
        let completed = Arc::clone(&progressed);
        let selected = store.clone();
        BEFORE_COLD_META_READ.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
            observed.store(true, AtomicOrdering::SeqCst);
            let stream = selected.stream(SHARD);
            assert!(stream.try_lock().is_ok(), "metadata decode retained the selected writer");
            let meta = selected.meta_slot(SHARD);
            assert!(matches!(meta.try_lock(), Err(std::sync::TryLockError::WouldBlock)),
                "Meta producers must stay serialized for this snapshot");
            start_tx.send(()).unwrap();
            completed.store(matches!(done_rx.recv_timeout(Duration::from_secs(3)),
                Ok((same, other, true)) if same == records as u64 + 1 && other == 1), AtomicOrdering::SeqCst);
        })));
        assert_eq!(store.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
        worker.join().unwrap();
    });
    assert!(entered.load(AtomicOrdering::SeqCst));
    assert!(progressed.load(AtomicOrdering::SeqCst), "the selected content writer or peer Meta waited for decoding");
    assert_eq!(cached(&store), Some(expected.clone()));
    {
        let _reset = ResetHook;
        BEFORE_COLD_META_READ.with(|slot| *slot.borrow_mut() = Some(Box::new(||
            panic!("a warm Meta cache must not decode the log"))));
        assert_eq!(store.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
    }
    assert_eq!(store.read_delta_records(SHARD, 0).unwrap().len(), records + 1);
    assert_eq!(store.dumped_wal_sequence(8).unwrap(), Some((11, 2)));
    store.set_slabs(SHARD, Vec::new()).unwrap();
    let updated = cached(&store).unwrap();
    assert_eq!(updated.slab_version, expected.slab_version + 1);
    assert_eq!((updated.dumped_wal_sequence, updated.dumped_index_sequence), (7, 3));
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(reopened.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
    assert_eq!(cached(&reopened), Some(updated));
    assert_eq!(reopened.read_delta_records(SHARD, 0).unwrap().len(), records + 2);
    assert_eq!(reopened.dumped_wal_sequence(8).unwrap(), Some((11, 2)));
}

#[test]
fn a_cold_meta_fold_refuses_partial_framing_without_caching_an_older_frontier() {
    let _rolling = Rolling::set(0);
    let _group = group_write_in_test(false);
    let _flusher = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let (expected, records) = seed(dir.path());
    let path = index_log_path(dir.path(), SHARD);
    let original = std::fs::read(&path).unwrap();
    // A real partial final frame is present in the descriptor's captured byte end.
    let mut damaged = original.clone();
    let frame = crate::log_framing::encode_record(b"unfinished metadata frame");
    damaged.extend_from_slice(&frame[..frame.len() / 2]);
    std::fs::write(&path, &damaged).unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let error = store.dumped_wal_sequence(SHARD).unwrap_err();
    assert!(matches!(&error, IndexLogError::Corruption(_) | IndexLogError::Io(_)), "{error:?}");
    assert!(cached(&store).is_none());
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
    drop(store);
    // A complete frame with an invalid typed payload must also refuse, rather
    // than caching the valid Meta which precedes it.
    let mut malformed = original.clone();
    malformed.extend_from_slice(&crate::log_framing::encode_record(b"{"));
    std::fs::write(&path, &malformed).unwrap();
    let malformed_store = LocalIndexLogStore::new(dir.path());
    assert!(malformed_store.dumped_wal_sequence(SHARD).is_err());
    assert!(cached(&malformed_store).is_none());
    assert_eq!(std::fs::read(&path).unwrap(), malformed);
    drop(malformed_store);
    // Undo only the fixture's damage, then require a completely fresh fold.
    std::fs::write(&path, &original).unwrap();
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(reopened.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
    assert_eq!(cached(&reopened), Some(expected));
    assert_eq!(reopened.read_delta_records(SHARD, 0).unwrap().len(), records);
}

#[test]
fn a_cold_meta_fold_propagates_real_queued_write_failure_before_same_queue_retry() {
    let _rolling = Rolling::set(0);
    let _group = group_write_in_test(false);
    let _flusher = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let (expected, records) = seed(dir.path());
    let store = LocalIndexLogStore::new(dir.path());
    let path = index_log_path(dir.path(), SHARD);
    let original = std::fs::read(&path).unwrap();
    let _group = group_write_in_test(true);
    let accepted = append(&store, SHARD, "queued-before-meta", false);
    assert_eq!(accepted, records as u64 + 1);
    assert_eq!(store.queued_records_for_test(SHARD), 1);
    assert!(cached(&store).is_none());
    fail_next_pending_index_write_for_test();
    assert!(store.dumped_wal_sequence(SHARD).is_err());
    assert!(cached(&store).is_none());
    assert_eq!(std::fs::read(&path).unwrap(), original);
    store.commit_queued(SHARD).unwrap();
    assert_eq!(store.queued_records_for_test(SHARD), 0);
    assert_eq!(store.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
    assert_eq!(cached(&store), Some(expected.clone()));
    assert_eq!(store.read_delta_records(SHARD, 0).unwrap().len(), records + 1);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(reopened.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
    assert_eq!(cached(&reopened), Some(expected));
    assert_eq!(reopened.read_delta_records(SHARD, 0).unwrap().len(), records + 1);
}

#[test]
fn a_failed_meta_append_rebuilds_the_cold_cache_before_carrying_forward_current_fields() {
    let _rolling = Rolling::set(0);
    let _group = group_write_in_test(false);
    let _flusher = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let (expected, _) = seed(dir.path());
    let store = LocalIndexLogStore::new(dir.path());
    // This actual producer initializes its cold cache, then fails its new physical write.
    FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(0)));
    let error = store.set_slabs(SHARD, Vec::new()).unwrap_err();
    assert!(error.to_string().contains("the write stopped part-way"), "{error:?}");
    assert!(cached(&store).is_none());
    assert_eq!(store.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
    assert_eq!(cached(&store), Some(expected.clone()));
    store.set_slabs(SHARD, Vec::new()).unwrap();
    let updated = cached(&store).unwrap();
    assert_eq!(updated.slab_version, expected.slab_version + 1);
    assert_eq!((updated.dumped_wal_sequence, updated.dumped_index_sequence), (7, 3));
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(reopened.dumped_wal_sequence(SHARD).unwrap(), Some((7, 3)));
    assert_eq!(cached(&reopened), Some(updated));
}
