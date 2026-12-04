// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::mpsc;
use std::time::Duration;

const SHARD: ShardId = 7;

struct Rolling(Option<u64>);

impl Rolling {
    fn disabled() -> Self {
        Self(INDEX_SEGMENT_BYTES_OVERRIDE.with(|value| value.replace(Some(0))))
    }
}

impl Drop for Rolling {
    fn drop(&mut self) {
        INDEX_SEGMENT_BYTES_OVERRIDE.with(|value| value.set(self.0));
    }
}

struct ResetHook;

impl Drop for ResetHook {
    fn drop(&mut self) {
        GATE_CAPTURED.with(|cell| cell.borrow_mut().take());
    }
}

fn append(store: &LocalIndexLogStore, shard: ShardId, key: &str) -> u64 {
    store.append_delta(shard, vec![IndexItem {
        kind: IndexItemKind::Block,
        routing_bucket: 1,
        block_ref_key: key.into(),
        object_key: key.into(),
        model_id: "string".into(),
        object_id: 1,
        entry: None,
        deleted: false,
    }], Vec::new(), Some(1), None, false, true).unwrap()
}

fn seed(root: &Path) -> LocalIndexLogStore {
    let store = LocalIndexLogStore::new(root);
    for index in 0..16 {
        assert_eq!(append(&store, SHARD, &format!("key-{index}")), index + 1);
    }
    store.stream(SHARD).lock().unwrap().active_gate_records_by_shard.remove(&SHARD);
    store
}

fn same_counts(left: IndexLogGateSummary, right: IndexLogGateSummary) {
    assert_eq!((left.records, left.removable_records, left.bytes, left.removable_bytes,
                left.pieces, left.pieces_named),
               (right.records, right.removable_records, right.bytes, right.removable_bytes,
                right.pieces, right.pieces_named));
}

#[test]
fn a_cold_gate_allows_same_shard_and_peer_appends_before_decoding_its_fixed_extent() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let path = index_log_path(dir.path(), SHARD);
    let before = std::fs::metadata(&path).unwrap().len();
    let (start_tx, start_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let peer = store.clone();
    let worker = std::thread::spawn(move || {
        start_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let same = append(&peer, SHARD, "late-same");
        let other = append(&peer, 8, "late-peer");
        done_tx.send((same, other)).unwrap();
    });
    let entered = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let reached = Arc::clone(&entered);
    let completed = Arc::clone(&finished);
    let _reset = ResetHook;
    GATE_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move || {
        reached.store(true, AtomicOrdering::SeqCst);
        start_tx.send(()).unwrap();
        completed.store(done_rx.recv_timeout(Duration::from_secs(3)).ok() == Some((17, 1)),
                        AtomicOrdering::SeqCst);
    })));
    let captured = store.gate_summary(SHARD, 9);
    worker.join().unwrap();
    assert!(entered.load(AtomicOrdering::SeqCst));
    assert!(finished.load(AtomicOrdering::SeqCst), "appends waited for gate decode");
    assert_eq!((captured.records, captured.removable_records), (16, 8));
    assert_eq!((captured.bytes, captured.bytes_decoded), (before, before));
    assert!(std::fs::metadata(&path).unwrap().len() > before);
    assert!(store.stream(SHARD).lock().unwrap().active_gate_records_by_shard.get(&SHARD).is_none(),
            "the old fixed extent overwrote the new tail's cache");
    let current = store.gate_summary(SHARD, 9);
    assert_eq!(current.records, 17);
    same_counts(current, store.gate_summary_walked(SHARD, 9));
    let expected = format!("{:?}", &store.read_delta_records(SHARD, 0).unwrap()).into_bytes();
    assert_eq!(store.read_delta_records(8, 0).unwrap().len(), 1);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(format!("{:?}", &reopened.read_delta_records(SHARD, 0).unwrap()).into_bytes(), expected);
    assert_eq!(reopened.read_delta_records(8, 0).unwrap().len(), 1);
}

#[test]
fn a_cold_gate_publishes_exact_warm_counts_without_advancing_the_mark() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let raw = std::fs::read(index_log_path(dir.path(), SHARD)).unwrap();
    let cold = store.gate_summary(SHARD, 10);
    assert_eq!((cold.records, cold.removable_records, cold.records_decoded), (16, 9, 16));
    assert_eq!(cold.bytes_decoded, raw.len() as u64);
    let warm = store.gate_summary(SHARD, 10);
    assert_eq!((warm.bytes_decoded, warm.records_decoded), (0, 0));
    same_counts(cold, warm);
    same_counts(warm, store.gate_summary_walked(SHARD, 10));
    assert_eq!(std::fs::read(index_log_path(dir.path(), SHARD)).unwrap(), raw);
    assert_eq!(store.stream(SHARD).lock().unwrap().truncated_before(SHARD), 0);
}

#[test]
fn an_invalidated_piece_epoch_prevents_a_same_file_gate_cache_adoption() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let captured = store.clone();
    let reached = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&reached);
    let _reset = ResetHook;
    GATE_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move || {
        let stream = captured.stream(SHARD);
        if let Ok(mut inner) = stream.try_lock() {
            inner.invalidate_active_piece();
            done.store(true, AtomicOrdering::SeqCst);
        };
    })));
    let gate = store.gate_summary(SHARD, 9);
    assert!(reached.load(AtomicOrdering::SeqCst));
    assert_eq!(gate.records, 16);
    assert!(store.stream(SHARD).lock().unwrap().active_gate_records_by_shard.get(&SHARD).is_none());
    same_counts(store.gate_summary(SHARD, 9), store.gate_summary_walked(SHARD, 9));
}

#[test]
fn a_roll_during_gate_decode_keeps_the_successor_cache_and_all_records() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let replacement = store.clone();
    let reached = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&reached);
    let _reset = ResetHook;
    GATE_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move || {
        let stream = replacement.stream(SHARD);
        if stream.try_lock().is_ok() {
            INDEX_SEGMENT_BYTES_OVERRIDE.with(|value| value.set(Some(1)));
            assert_eq!(append(&replacement, SHARD, "successor"), 17);
            done.store(true, AtomicOrdering::SeqCst);
        }
    })));
    let snapshot = store.gate_summary(SHARD, 9);
    assert!(reached.load(AtomicOrdering::SeqCst));
    assert_eq!(snapshot.records, 16);
    {
        let stream = store.stream(SHARD);
        let inner = stream.lock().unwrap();
        let cache = inner.active_gate_records_by_shard.get(&SHARD).expect("new active cache");
        assert_eq!(cache.records.len(), 1);
        assert_eq!(cache.records[0].0, 17);
    }
    let current = store.gate_summary(SHARD, 9);
    assert_eq!(current.records, 17);
    same_counts(current, store.gate_summary_walked(SHARD, 9));
    let expected = format!("{:?}", &store.read_delta_records(SHARD, 0).unwrap()).into_bytes();
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(format!("{:?}", &reopened.read_delta_records(SHARD, 0).unwrap()).into_bytes(), expected);
}

#[test]
fn an_invalid_complete_payload_cannot_become_a_warm_gate_cache_or_a_truncation_mark() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let path = index_log_path(dir.path(), SHARD);
    let raw = std::fs::read(&path).unwrap();
    let mut at = 0;
    let (last_at, length) = loop {
        let (consumed, payload) = crate::log_framing::next_frame(&raw[at..]).unwrap().unwrap();
        if at + consumed == raw.len() { break (at, payload.len()); }
        at += consumed;
    };
    let mut damaged = raw[..last_at].to_vec();
    damaged.extend(crate::log_framing::encode_record(&vec![b'!'; length]));
    assert_eq!(damaged.len(), raw.len());
    std::fs::write(&path, &damaged).unwrap();
    let gate = store.gate_summary(SHARD, 17);
    assert_eq!(gate.records, 16);
    assert_eq!(gate.removable_records, 15);
    {
        let stream = store.stream(SHARD);
        let mut inner = stream.lock().unwrap();
        assert!(inner.active_gate_records_by_shard.get(&SHARD).is_none());
        assert_eq!(inner.truncated_before(SHARD), 0);
    }
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
    assert!(store.read_delta_records(SHARD, 0).is_err());
    std::fs::write(&path, &raw).unwrap();
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(reopened.read_delta_records(SHARD, 0).unwrap().len(), 16);
}

#[test]
fn a_changed_truncation_mark_refuses_old_gate_cache_adoption() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let captured = store.clone();
    let reached = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&reached);
    let _reset = ResetHook;
    GATE_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move || {
        let stream = captured.stream(SHARD);
        if let Ok(mut inner) = stream.try_lock() {
            assert_eq!(inner.truncated_before(SHARD), 0);
            inner.truncate_before(SHARD, 4).unwrap();
            done.store(true, AtomicOrdering::SeqCst);
        };
    })));
    let snapshot = store.gate_summary(SHARD, 9);
    assert!(reached.load(AtomicOrdering::SeqCst));
    assert_eq!((snapshot.records, snapshot.removable_records), (16, 8));
    assert!(store.stream(SHARD).lock().unwrap().active_gate_records_by_shard.get(&SHARD).is_none());
    let current = store.gate_summary(SHARD, 9);
    assert_eq!((current.records, current.removable_records), (13, 5));
    same_counts(current, store.gate_summary_walked(SHARD, 9));
    let expected = format!("{:?}", &store.read_delta_records(SHARD, 0).unwrap()).into_bytes();
    assert_eq!(store.read_delta_records(SHARD, 0).unwrap().len(), 13);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(format!("{:?}", &reopened.read_delta_records(SHARD, 0).unwrap()).into_bytes(), expected);
}

#[test]
fn a_pending_append_fence_prevents_gate_cache_adoption_without_repairing_its_debt() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let path = index_log_path(dir.path(), SHARD);
    let raw = std::fs::read(&path).unwrap();
    #[cfg(not(unix))]
    let expected_before = format!("{:?}", &store.read_delta_records(SHARD, 0).unwrap()).into_bytes();
    let captured = store.clone();
    let reached = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&reached);
    let _reset = ResetHook;
    GATE_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move || {
        let stream = captured.stream(SHARD);
        if stream.try_lock().is_ok() {
            struct ResetFaults;
            impl Drop for ResetFaults {
                fn drop(&mut self) {
                    FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(None));
                    FAIL_INDEX_TAIL_TRUNCATE.with(|fault| fault.set(false));
                }
            }
            let _faults = ResetFaults;
            // Fail before the first byte, then fail the real rollback. The unchanged
            // extent/identity cannot hide a missing pending-fence adoption check.
            FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(0)));
            FAIL_INDEX_TAIL_TRUNCATE.with(|fault| fault.set(true));
            let error = captured.append_delta(SHARD, Vec::new(), Vec::new(), Some(1),
                None, false, true).unwrap_err().to_string();
            assert!(error.contains("injected: the write stopped part-way"), "{error}");
            assert!(error.contains("injected Index tail truncation failure"), "{error}");
            done.store(true, AtomicOrdering::SeqCst);
        };
    })));
    let snapshot = store.gate_summary(SHARD, 9);
    assert!(reached.load(AtomicOrdering::SeqCst));
    assert_eq!(snapshot.records, 16);
    {
        let stream = store.stream(SHARD);
        let inner = stream.lock().unwrap();
        assert!(inner.check_append_fence().is_err());
        assert!(inner.failed_append.is_some());
        assert!(inner.active_gate_records_by_shard.get(&SHARD).is_none());
    }
    assert_eq!(std::fs::read(&path).unwrap(), raw);
    #[cfg(unix)]
    let expected = {
        assert_eq!(append(&store, SHARD, "after-repair"), 17);
        assert!(store.stream(SHARD).lock().unwrap().failed_append.is_none());
        format!("{:?}", &store.read_delta_records(SHARD, 0).unwrap()).into_bytes()
    };
    #[cfg(not(unix))]
    let expected = {
        assert!(store.append_delta(SHARD, Vec::new(), Vec::new(), Some(1),
            None, false, true).is_err());
        assert!(store.stream(SHARD).lock().unwrap().failed_append.is_some());
        assert_eq!(std::fs::read(&path).unwrap(), raw);
        expected_before
    };
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(format!("{:?}", &reopened.read_delta_records(SHARD, 0).unwrap()).into_bytes(), expected);
}

#[test]
fn a_nested_cold_gate_does_not_reenter_a_borrowed_test_hook() {
    let _rolling = Rolling::disabled();
    let dir = tempfile::tempdir().unwrap();
    let store = seed(dir.path());
    let captured = store.clone();
    let reached = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&reached);
    let _reset = ResetHook;
    GATE_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move || {
        let nested = captured.gate_summary(SHARD, 9);
        assert_eq!((nested.records, nested.removable_records), (16, 8));
        assert!(nested.bytes_decoded > 0);
        done.store(true, AtomicOrdering::SeqCst);
    })));
    let snapshot = store.gate_summary(SHARD, 9);
    assert!(reached.load(AtomicOrdering::SeqCst));
    same_counts(snapshot, store.gate_summary_walked(SHARD, 9));
    assert_eq!(store.gate_summary(SHARD, 9).bytes_decoded, 0);
}
