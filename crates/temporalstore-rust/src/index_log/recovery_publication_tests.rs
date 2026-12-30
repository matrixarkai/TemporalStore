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
fn matrixobject_roll_rejects_a_replaced_mount_even_with_a_cached_span() {
    use crate::served_storage::{serve_root_from_object_store, stop_serving_root};
    struct Mounted(PathBuf);
    impl Drop for Mounted {
        fn drop(&mut self) { stop_serving_root(&self.0); }
    }
    let _reset = Reset::new();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store(root, backend.clone(), "rotate/").unwrap();
    let _mount = Mounted(root.to_path_buf());
    seed(root);
    let old = storage::MaintenanceOwner::capture(root);
    let (path, length) = active_index_log(root, 7);
    let span = index_log_segment_span_of(&path).unwrap().unwrap();
    let bytes = crate::served_storage::read(&path).unwrap();
    let sealed = sealed_index_log_path(root, 7, span);
    set_index_log_segment_bytes_for_test(Some(1));
    serve_root_from_object_store(root, backend, "rotate/").unwrap();
    let current = storage::MaintenanceOwner::capture(root);
    for cached in [None, Some(span)] {
        let result = roll_index_log_segment_at(&old, root, 7, &path, length, cached, false);
        assert!(matches!(result, Err(IndexLogError::Io(ref error)) if error.kind() == std::io::ErrorKind::WouldBlock));
        assert!(roll_index_log_segment_at(&current, root, 7, &path, length + 1, cached, false).is_err());
        assert_eq!(crate::served_storage::read(&path).unwrap(), bytes);
        assert!(!storage::exists(&sealed));
    }
    set_index_log_segment_bytes_for_test(Some(length + 1));
    assert!(roll_index_log_segment_at(&current, root, 7, &path, length, Some(span), false).unwrap().is_none());
    assert!(roll_index_log_segment_at(&old, root, 7, &path, length, Some(span), true).is_err());
    assert!(roll_index_log_segment_at(&current, root, 7, &path, length, None, true).unwrap().is_some());
    assert_eq!(crate::served_storage::read(&sealed).unwrap(), bytes);
    assert!(!storage::exists(&path));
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

#[test]
fn matrixobject_remount_before_adoption_rejects_the_previous_index_stream() {
    use crate::served_storage::{serve_root_from_object_store, stop_serving_root};
    struct Mounted(PathBuf);
    impl Drop for Mounted {
        fn drop(&mut self) { stop_serving_root(&self.0); }
    }
    let _reset = Reset::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store(&path, backend.clone(), "adoption/").unwrap();
    let _mount = Mounted(path.clone());
    let last = seed(&path);
    let old = LocalIndexLogStore::new(&path);
    let target = path.clone();
    BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
        // Same persisted bytes, timestamps and file number, different writer.
        serve_root_from_object_store(&target, backend, "adoption/").unwrap();
    })));
    let mut seen = Vec::new();
    let result = old.recover_delta_records(7, |record| seen.push(record.sequence));
    assert!(BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| slot.borrow().is_none()));
    assert_eq!(seen, (1..=last).collect::<Vec<_>>());
    assert!(matches!(result, Err(IndexLogError::Io(ref error)) if error.kind() == std::io::ErrorKind::WouldBlock));
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 0);
    assert!(!old.recovery_metadata_ready_for_test(7));
    assert!(old.refresh_meta(7).is_err());
    assert!(old.commit_queued(7).is_err());
    let active = index_log_path(&path, 7);
    assert!(matches!(old.root.owner.open_index_source(&active),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock));
    let current = LocalIndexLogStore::new(&path);
    assert!(current.root.owner.open_index_source(&active).is_ok());
    current.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(take_recovery_metadata_adoptions_for_test(), 1);
    assert_eq!(current.dumped_wal_sequence(7).unwrap(), Some((16, 16)));
    assert_eq!(current.refresh_meta(7).unwrap(), last + 1);
    current.commit_queued(7).unwrap();
    let reopened = LocalIndexLogStore::new(&path);
    let mut actual = Vec::new();
    reopened.recover_delta_records(7, |record| actual.push(record.sequence)).unwrap();
    assert_eq!(actual, (1..=last + 1).collect::<Vec<_>>());
    assert_eq!(reopened.dumped_wal_sequence(7).unwrap(), Some((16, 16)));
}

#[test]
fn matrixobject_prepare_queue_cannot_flush_into_a_replacement_mount() {
    use crate::served_storage::{serve_root_from_object_store, stop_serving_root};
    use std::sync::mpsc::channel;
    use std::time::Duration;
    struct Mounted(PathBuf);
    impl Drop for Mounted {
        fn drop(&mut self) { stop_serving_root(&self.0); }
    }
    let _reset = Reset::new();
    let _group = group_write_in_test(true);
    let _flusher = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store(path, backend.clone(), "queued/").unwrap();
    let _mount = Mounted(path.to_path_buf());
    let last = seed(path);
    let old = LocalIndexLogStore::new(path);
    old.recover_delta_records(7, |_| {}).unwrap();
    assert_eq!(old.refresh_meta(7).unwrap(), last + 1);
    assert_eq!(old.handle(7).writer.lock().unwrap().queued.len(), 1);
    std::thread::scope(|scope| {
        let (arrived, ready) = channel();
        let (resume, release) = channel();
        let stream = old.clone();
        let worker = scope.spawn(move || {
            BEFORE_INDEX_BATCH_WRITE.with(|slot| *slot.borrow_mut() = Some((arrived, release)));
            stream.commit_queued(7)
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        serve_root_from_object_store(path, backend, "queued/").unwrap();
        resume.send(()).unwrap();
        assert!(worker.join().unwrap().is_err());
    });
    assert_eq!(old.handle(7).writer.lock().unwrap().stuck.len(), 1);
    drop(old);
    let current = LocalIndexLogStore::new(path);
    let mut seen = Vec::new();
    current.recover_delta_records(7, |record| seen.push(record.sequence)).unwrap();
    assert_eq!(seen, (1..=last).collect::<Vec<_>>());
    assert_eq!(current.refresh_meta(7).unwrap(), last + 1);
    current.commit_queued(7).unwrap();
}

#[test]
fn matrixobject_page_commit_reuse_requires_the_unchanged_writer_and_cut() {
    use crate::served_storage::{serve_root_from_object_store, stop_serving_root};
    struct Mounted(PathBuf);
    impl Drop for Mounted {
        fn drop(&mut self) { stop_serving_root(&self.0); }
    }
    let _reset = Reset::new();
    let _flusher = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store(&path, backend.clone(), "commit/").unwrap();
    let _mount = Mounted(path.clone());
    seed(&path);
    let log = LocalIndexLogStore::new(&path);
    log.recover_delta_records(7, |_| {}).unwrap();
    let mut proof = None;
    assert!(!log.commit_page_index(7, &mut proof).unwrap());
    assert!(log.commit_page_index(7, &mut proof).unwrap());
    assert!(proof.is_none());
    assert!(!log.commit_page_index(7, &mut proof).unwrap());
    let _queue = group_write_in_test(true);
    log.refresh_meta(7).unwrap();
    fail_next_pending_index_write_for_test();
    assert!(log.commit_page_index(7, &mut proof).is_err());
    assert!(proof.is_none());
    assert_eq!(log.retry_frames_for_test(7), 1);
    assert!(!log.commit_page_index(7, &mut proof).unwrap());
    assert_eq!(log.retry_frames_for_test(7), 0);
    assert!(proof.is_some());
    log.stream(7).lock().unwrap().invalidate_active_piece();
    assert!(!log.commit_page_index(7, &mut proof).unwrap());
    assert!(proof.is_some());
    // Replacing the active name with the same contents does not advance
    // the sequence, but the old handle's sync cannot vouch for the new file.
    let active = proof.as_ref().unwrap().path.clone();
    let bytes = crate::served_storage::read(&active).unwrap();
    let replacement = path.join("replacement");
    let mut file = storage::create(&replacement).unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_all().unwrap();
    drop(file);
    storage::rename(&replacement, &active).unwrap();
    assert!(matches!(log.commit_page_index(7, &mut proof),
        Err(IndexLogError::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock));
    assert!(proof.is_none());
    assert!(!log.commit_page_index(7, &mut proof).unwrap());
    assert!(proof.is_some());
    serve_root_from_object_store(&path, backend, "commit/").unwrap();
    assert!(log.commit_page_index(7, &mut proof).is_err());
    assert!(proof.is_none());
}
