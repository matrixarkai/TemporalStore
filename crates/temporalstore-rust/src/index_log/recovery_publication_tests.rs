// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::io::Write as _;

struct Reset;
impl Reset {
    fn new() -> Self { set_index_log_segment_bytes_for_test(Some(0)); take_recovery_metadata_adoptions_for_test(); Self }
}
impl Drop for Reset {
    fn drop(&mut self) {
        set_index_log_segment_bytes_for_test(None);
        BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| { slot.borrow_mut().take(); });
        BETWEEN_SWEEP_LOCKS.with(|slot| { slot.borrow_mut().take(); });
    }
}

fn seed(root: &Path) -> u64 {
    let store = LocalIndexLogStore::new(root);
    for wal in 1..=16 {
        store.append_delta(7, Vec::new(), Vec::new(), Some(wal), None, false, true).unwrap();
    }
    // These are metadata/cache unit records, not an engine publication or a
    // fabricated grant to destroy any model data. The engine control is separate.
    store.set_dumped_wal_sequence(7, 16, 16).unwrap()
}

#[test]
fn a_real_recovery_pass_seeds_the_next_metadata_queries_without_another_scan() {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let last = seed(root.path());
    let store = LocalIndexLogStore::new(root.path());
    assert!(!store.recovery_metadata_ready_for_test(7));
    let mut seen = Vec::new();
    assert!(store.recover_delta_records(7, |record| seen.push(record.sequence)).unwrap().is_none());
    assert_eq!(seen, (1..=last).collect::<Vec<_>>());
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    assert!(store.recovery_metadata_ready_for_test(7));
    let listings = probe::DIR_LISTINGS.load(AtomicOrdering::Relaxed);
    assert_eq!(store.last_sequence_unflushed(7), last);
    assert_eq!(store.dumped_wal_sequence(7).unwrap(), Some((16, 16)));
    let length = store.log_len_bytes_unflushed(7);
    assert!(length > 0);
    for floor in [1, 8, last + 1] {
        let fast = store.gate_summary(7, floor);
        assert_eq!(fast.records_decoded, 0);
        assert_eq!(fast.bytes_decoded, 0);
        assert_eq!(fast.records, last as usize);
        assert_eq!(fast.removable_records, floor.saturating_sub(1).min(last) as usize);
        assert_eq!(fast.bytes, length);
    }
    assert_eq!(probe::DIR_LISTINGS.load(AtomicOrdering::Relaxed), listings);
    let owner = store.handle(7);
    let inner = owner.writer.lock().unwrap();
    assert!(inner.active_span_by_shard.contains_key(&7));
    assert_eq!(inner.active_written_tip.as_ref().unwrap().2, last);
}

#[test]
fn periodic_metadata_queries_do_not_encode_or_drain_accepted_queued_records() {
    let _reset = Reset::new();
    let _group = group_write_in_test(true);
    let _flusher = flusher_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let last = seed(root.path());
    let store = LocalIndexLogStore::new(root.path());
    store.recover_delta_records(7, |_| {}).unwrap();
    let bytes = store.log_len_bytes_unflushed(7);
    let before = std::fs::read(index_log_path(root.path(), 7)).unwrap();
    assert_eq!(store.append_delta(7, Vec::new(), Vec::new(), Some(17), None, false, false).unwrap(), last + 1);
    let owner = store.handle(7);
    assert_eq!(owner.writer.lock().unwrap().queued.len(), 1);
    assert_eq!(store.last_sequence_unflushed(7), last + 1);
    assert_eq!(store.log_len_bytes_unflushed(7), bytes);
    let summary = store.gate_summary_unflushed(7, last + 2);
    assert_eq!(summary.records, last as usize);
    assert_eq!(summary.bytes, bytes);
    assert_eq!((summary.records_decoded, summary.bytes_decoded), (0, 0));
    assert_eq!(owner.writer.lock().unwrap().queued.len(), 1);
    assert_eq!(std::fs::read(index_log_path(root.path(), 7)).unwrap(), before);
    // Explicit diagnostic callers retain the original flush-and-measure contract.
    assert_eq!(store.gate_summary(7, last + 2).records, last as usize + 1);
    assert!(owner.writer.lock().unwrap().queued.is_empty());
    drop(owner);
    drop(store);
    let reopened = LocalIndexLogStore::new(root.path());
    let mut seen = Vec::new();
    reopened.recover_delta_records(7, |record| seen.push(record.sequence)).unwrap();
    assert_eq!(seen, (1..=last + 1).collect::<Vec<_>>());
}

#[test]
fn a_late_real_append_refuses_the_old_recovery_metadata_but_keeps_its_snapshot() {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let last = seed(root.path());
    let store = LocalIndexLogStore::new(root.path());
    let copy = store.clone();
    BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        assert!(copy.handle(7).writer.try_lock().is_ok());
        assert_eq!(copy.append_delta(7, Vec::new(), Vec::new(), Some(17), None, false, true).unwrap(), last + 1);
        assert_eq!(copy.append_delta(8, Vec::new(), Vec::new(), Some(1), None, false, true).unwrap(), 1);
    })));
    let mut seen = Vec::new();
    store.recover_delta_records(7, |record| seen.push(record.sequence)).unwrap();
    assert_eq!(seen, (1..=last).collect::<Vec<_>>());
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 0);
    assert!(!store.recovery_metadata_ready_for_test(7));
    assert_eq!(store.last_sequence_unflushed(7), last + 1);
    store.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    assert!(store.recovery_metadata_ready_for_test(7));
}

#[test]
fn a_roll_before_metadata_adoption_preserves_the_successor_writer_cache() {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let last = seed(root.path());
    let store = LocalIndexLogStore::new(root.path());
    let copy = store.clone();
    BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        set_index_log_segment_bytes_for_test(Some(1));
        assert_eq!(copy.append_delta(7, Vec::new(), Vec::new(), Some(17), None, false, true).unwrap(), last + 1);
        set_index_log_segment_bytes_for_test(Some(0));
    })));
    store.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 0);
    assert_eq!(store.last_sequence_unflushed(7), last + 1);
    assert!(store.piece_count(7) >= 2, "the actual producer must really seal the old inode");
    store.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    assert!(store.recovery_metadata_ready_for_test(7));
}

#[test]
fn explicit_metadata_writers_and_recovery_share_the_same_cache_order() {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let last = seed(root.path());
    let store = LocalIndexLogStore::new(root.path());
    let copy = store.clone();
    let next = MetaItem { version: 77, dumped_wal_sequence: 17,
        dumped_index_sequence: last, ..Default::default() };
    let expected = next.clone();
    BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        assert_eq!(copy.append_delta(7, Vec::new(), Vec::new(), None, Some(next), false, true).unwrap(), last + 1);
    })));
    store.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 0);
    assert_eq!(store.handle(7).meta.lock().unwrap().as_ref(), Some(&expected));
    let frames = probe::FOLD_FRAMES_READ.load(AtomicOrdering::Relaxed);
    assert_eq!(store.dumped_wal_sequence(7).unwrap(), Some((17, last)));
    assert_eq!(probe::FOLD_FRAMES_READ.load(AtomicOrdering::Relaxed), frames);
    store.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    assert_eq!(store.handle(7).meta.lock().unwrap().as_ref(), Some(&expected));
}

#[test]
fn recovery_during_an_actual_detached_sweep_cannot_publish_a_partial_inventory() {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let last = seed(root.path());
    let store = LocalIndexLogStore::new(root.path());
    let copy = store.clone();
    BETWEEN_SWEEP_LOCKS.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        assert!(copy.handle(7).writer.try_lock().is_ok());
        let mut seen = Vec::new();
        copy.recover_delta_records(7, |record| seen.push(record.sequence)).unwrap();
        assert_eq!(seen, (1..=last).collect::<Vec<_>>());
        assert_eq!(take_recovery_metadata_adoptions_for_test(), 0,
            "a scan starting after the sweep epoch still needs the in-flight namespace fence");
    })));
    assert_eq!(store.gc_before_sequence_limited(7, 1, 1).unwrap().records_removed, 0);
    assert!(BETWEEN_SWEEP_LOCKS.with(|slot| slot.borrow().is_none()));
    assert_eq!(store.handle(7).writer.lock().unwrap().recovery_mutations.load(AtomicOrdering::Acquire), 0);
    store.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
}

#[test]
fn incomplete_eof_and_real_rollback_debt_never_become_recovery_metadata() {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let last = seed(root.path());
    let store = LocalIndexLogStore::new(root.path());
    let path = index_log_path(root.path(), 7);
    let raw = std::fs::read(&path).unwrap();
    let frame = crate::log_framing::encode_record(b"{} ");
    let cut = (1..frame.len().min(32)).find(|cut| {
        matches!(crate::log_framing::read_frame(&mut std::io::Cursor::new(&frame[..*cut])), Ok(None))
    }).expect("actual framing must expose an incomplete EOF prefix");
    std::fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(&frame[..cut]).unwrap();
    let mut seen = Vec::new();
    store.recover_delta_records(7, |record| seen.push(record.sequence)).unwrap();
    assert_eq!(seen, (1..=last).collect::<Vec<_>>());
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 0);
    assert!(!store.recovery_metadata_ready_for_test(7));
    std::fs::write(&path, &raw).unwrap();
    let copy = store.clone();
    BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        copy.fail_active_validation_append_for_test(7, 17);
    })));
    store.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 0);
    assert_eq!(std::fs::read(&path).unwrap(), raw, "the zero-byte write still has actual rollback debt");
    assert!(store.handle(7).writer.lock().unwrap().failed_append.is_some());
    #[cfg(unix)]
    assert_eq!(store.append_delta(7, Vec::new(), Vec::new(), Some(17), None, false, true).unwrap(), last + 1);
    #[cfg(not(unix))]
    assert!(store.append_delta(7, Vec::new(), Vec::new(), Some(17), None, false, true).is_err());
    drop(store);
    let reopened = LocalIndexLogStore::new(root.path());
    reopened.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
}

fn empty_source_recovery(present: bool) {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let path = index_log_path(root.path(), 7);
    if present {
        std::fs::write(&path, b"").unwrap();
    }
    let store = LocalIndexLogStore::new(root.path());
    let mut seen = Vec::new();
    assert!(store.recover_delta_records(7, |record| seen.push(record.sequence)).unwrap().is_none());
    assert!(seen.is_empty());
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    let expected = present.then_some(0);
    {
        let handle = store.handle(7);
        let mut inner = handle.writer.lock().unwrap();
        assert_eq!(inner.last_sequence_by_shard.get(&7), Some(&0));
        assert_eq!(inner.active_len_by_shard.get(&7).map(|(_, len)| *len), expected);
        assert_eq!(active_piece_len(&mut inner, 7, &path), expected);
    }
    for _ in 0..3 {
        assert_eq!(store.last_sequence_unflushed(7), 0);
        assert_eq!(store.log_len_bytes_unflushed(7), 0);
        let gate = store.gate_summary_unflushed(7, 1);
        assert_eq!((gate.records, gate.bytes), (0, 0));
        match std::fs::metadata(&path) {
            Ok(meta) => {
                assert!(present, "metadata queries must not create an absent active file");
                assert_eq!(meta.len(), 0);
            }
            Err(error) => {
                assert!(!present);
                assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
            }
        }
    }
    assert_eq!(store.append_delta(7, Vec::new(), Vec::new(), Some(23), None, false, true).unwrap(), 1);
    let raw = std::fs::read(&path).unwrap();
    assert!(!raw.is_empty());
    assert_eq!(store.last_sequence_unflushed(7), 1);
    assert_eq!(store.log_len_bytes_unflushed(7), raw.len() as u64);
    drop(store);
    let reopened = LocalIndexLogStore::new(root.path());
    let mut recovered = Vec::new();
    reopened.recover_delta_records(7, |record| recovered.push((record.sequence, record.applied_wal_sequence))).unwrap();
    assert_eq!(recovered, vec![(1, Some(23))]);
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    assert!(reopened.recovery_metadata_ready_for_test(7));
    assert_eq!(std::fs::read(&path).unwrap(), raw);
    assert_eq!(reopened.log_len_bytes_unflushed(7), raw.len() as u64);
}

#[test]
fn absent_active_recovery_does_not_publish_a_present_file_length() {
    empty_source_recovery(false);
}

#[test]
fn real_empty_active_recovery_keeps_its_zero_length_and_first_append() {
    empty_source_recovery(true);
}

#[test]
fn a_real_append_before_absent_recovery_adoption_keeps_the_successor_metadata() {
    let _reset = Reset::new();
    let root = tempfile::tempdir().unwrap();
    let path = index_log_path(root.path(), 7);
    assert!(!path.exists());
    let store = LocalIndexLogStore::new(root.path());
    let copy = store.clone();
    BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        assert!(copy.handle(7).writer.try_lock().is_ok());
        assert_eq!(copy.append_delta(7, Vec::new(), Vec::new(), Some(23), None, false, true).unwrap(), 1);
    })));
    let mut snapshot = Vec::new();
    store.recover_delta_records(7, |record| snapshot.push(record.sequence)).unwrap();
    assert!(snapshot.is_empty(), "the fixed recovery snapshot preceded the real append");
    assert!(BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| slot.borrow().is_none()));
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 0);
    let raw = std::fs::read(&path).unwrap();
    assert!(!raw.is_empty());
    {
        let handle = store.handle(7);
        let inner = handle.writer.lock().unwrap();
        assert_eq!(inner.last_sequence_by_shard.get(&7), Some(&1));
        assert_eq!(inner.active_len_by_shard.get(&7).map(|(_, len)| *len), Some(raw.len() as u64));
    }
    assert_eq!(store.last_sequence_unflushed(7), 1);
    assert_eq!(store.log_len_bytes_unflushed(7), raw.len() as u64);
    let mut recovered = Vec::new();
    store.recover_delta_records(7, |record| recovered.push((record.sequence, record.applied_wal_sequence))).unwrap();
    assert_eq!(recovered, vec![(1, Some(23))]);
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    assert!(store.recovery_metadata_ready_for_test(7));
    drop(store);
    let reopened = LocalIndexLogStore::new(root.path());
    let mut recovered = Vec::new();
    reopened.recover_delta_records(7, |record| recovered.push((record.sequence, record.applied_wal_sequence))).unwrap();
    assert_eq!(recovered, vec![(1, Some(23))]);
    assert_eq!(std::fs::read(&path).unwrap(), raw);
}
