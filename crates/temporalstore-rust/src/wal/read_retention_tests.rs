// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

#[test]
fn dump_retention_capture_keeps_old_record_roots_after_live_registration_moves() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let mut positions = Vec::new();
    for seed in 1..=4 {
        let (record, log_id) = store.append_batch_as_one_record_at(1, Vec::new(), vec![StagedBlock {
            object_id: seed, element_name: None, bytes: vec![seed as u8; 128].into(),
        }], false).unwrap();
        positions.push((record.sequence, log_id));
    }
    // An older durable bucket record, no longer represented by the live registration.
    store.adopt_manifest_floor(1, positions[0].0);
    store.replace_block_location(19, 1, positions[1].0, 1, 128, None);
    let original_growth = store.capture_dump_fence(1, positions[3].0).unwrap();
    let before = store.stats_without_rescan(1);
    let (capture, growth) = store.try_capture_dump_inputs(1, positions[3].0).unwrap();
    let growth = growth.expect("the captured cut covers the actual known tail");
    assert!(std::sync::Weak::ptr_eq(&growth.writer, &original_growth.writer));
    assert_eq!((growth.shard_id, growth.sequence, growth.appended_bytes, growth.seed_revision),
        (original_growth.shard_id, original_growth.sequence, original_growth.appended_bytes,
         original_growth.seed_revision));
    assert_eq!((growth.position.bytes, growth.position.objects),
        (original_growth.position.bytes, original_growth.position.objects));
    let after = store.stats_without_rescan(1);
    assert_eq!((after.reads, after.writes), (before.reads, before.writes));
    let (older, growth) = store.try_capture_dump_inputs(1, positions[2].0).unwrap();
    assert_eq!(older.floor(), Some(positions[0].0));
    assert!(growth.is_none(), "an earlier image must not credit the newer tail");
    drop(older);
    assert_eq!(capture.floor(), Some(positions[0].0));
    assert_eq!(capture.manifest_revision(), store.manifest_floor_revision(1));
    store.replace_block_location(19, 1, positions[2].0, 1, 128,
        Some((&store, positions[1].0, 1, 128)));
    store.adopt_manifest_floor(1, positions[2].0);
    assert_ne!(capture.manifest_revision(), store.manifest_floor_revision(1));
    store.replace_manifest_floor_if_current(1, store.manifest_floor_revision(1), None).unwrap();
    assert_eq!(store.registered_block_floor(19, 1), Some(positions[2].0));
    let retained = store.gc_before_sequence_unchecked(1, positions[2].0).unwrap();
    assert_eq!(retained.effective_retain_from_sequence, positions[0].0);
    assert!(store.read_frame_at_log_id(1, positions[0].1).unwrap().is_some());
    drop(capture);
    let released = store.gc_before_sequence_unchecked(1, positions[2].0).unwrap();
    assert_eq!(released.effective_retain_from_sequence, positions[2].0);
    assert!(store.read_frame_at_log_id(1, positions[0].1).unwrap().is_none());
    assert!(store.read_frame_at_log_id(1, positions[2].1).unwrap().is_some());
}

#[test]
fn dump_retention_capture_pins_unknown_and_refuses_missing_and_collecting_sources() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let before: BTreeSet<_> = std::fs::read_dir(dir.path()).unwrap()
        .map(|entry| entry.unwrap().file_name()).collect();
    assert_eq!(store.try_capture_dump_retention(9).unwrap_err(), DumpRetentionUnavailable::Unknown);
    assert_eq!(store.try_capture_dump_inputs(9, 0).unwrap_err(), DumpRetentionUnavailable::Unknown);
    assert!(store.existing_shard_writer(9).is_none());
    store.mark_block_retention_floor_unknown(1);
    let capture = store.try_capture_dump_retention(1).unwrap();
    let (inputs, _) = store.try_capture_dump_inputs(1, 0).unwrap();
    assert_eq!(capture.floor(), Some(0));
    assert_eq!(inputs.floor(), Some(0));
    assert!(store.shard_writer(1).lock_inner_raw().block_retention_floor_unknown.contains(&1));
    drop(capture);
    drop(inputs);
    let coordinator = store.group_commit_coordinator(1);
    assert!(coordinator.read_retention.lock().unwrap().slots.iter().all(Option::is_none));
    store.clear_block_retention_floor(1);
    let running = GcRunning::begin(Arc::clone(&coordinator)).unwrap();
    assert_eq!(store.try_capture_dump_retention(1).unwrap_err(), DumpRetentionUnavailable::Busy);
    assert_eq!(store.try_capture_dump_inputs(1, 0).unwrap_err(), DumpRetentionUnavailable::Busy);
    assert!(coordinator.read_retention.lock().unwrap().slots.iter().all(Option::is_none));
    drop(running);
    assert_eq!(store.try_capture_dump_retention(1).unwrap().floor(), None);
    let after: BTreeSet<_> = std::fs::read_dir(dir.path()).unwrap()
        .map(|entry| entry.unwrap().file_name()).collect();
    assert_eq!(after, before, "metadata capture created WAL files");
}

#[test]
fn unknown_dump_capture_keeps_original_frames_after_retention_becomes_known() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let mut positions = Vec::new();
    for seed in 1..=4 {
        let (record, log_id) = store.append_batch_as_one_record_at(1, Vec::new(), vec![StagedBlock {
            object_id: seed, element_name: None, bytes: vec![seed as u8; 128].into(),
        }], false).unwrap();
        positions.push((record.sequence, log_id));
    }
    store.mark_block_retention_floor_unknown(1);
    let before = store.stats_without_rescan(1);
    let (capture, _) = store.try_capture_dump_inputs(1, positions[3].0).unwrap();
    assert_eq!(capture.floor(), Some(0));
    let after = store.stats_without_rescan(1);
    assert_eq!((before.reads, before.writes), (after.reads, after.writes));
    store.clear_block_retention_floor(1);
    let held = store.gc_before_sequence_unchecked(1, positions[3].0).unwrap();
    assert_eq!(held.records_after, 4);
    for &(_, log_id) in &positions {
        assert!(store.read_frame_at_log_id(1, log_id).unwrap().is_some());
    }
    drop(capture);
    let reclaimed = store.gc_before_sequence_unchecked(1, positions[3].0).unwrap();
    assert_eq!(reclaimed.records_after, 1);
    assert!(store.read_frame_at_log_id(1, positions[0].1).unwrap().is_none());
    assert!(store.read_frame_at_log_id(1, positions[3].1).unwrap().is_some());
}

#[test]
fn dump_retention_capture_declines_busy_shard_locks_without_waiting_or_holding_a_peer() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    store.set_block_retention_floor(1, 5);
    let writer = store.shard_writer(1);
    let held = writer.lock_inner_raw();
    let (send, receive) = std::sync::mpsc::channel();
    let copy = store.clone();
    let worker = std::thread::spawn(move || {
        let capture = copy.try_capture_dump_inputs(1, 5);
        let peer = copy.append_batch_as_one_record_at(2, Vec::new(), vec![StagedBlock {
            object_id: 7, element_name: None, bytes: vec![7; 128].into(),
        }], false);
        let _ = send.send((capture, peer));
    });
    let before_release = receive.recv_timeout(std::time::Duration::from_secs(3));
    drop(held);
    worker.join().unwrap();
    let (capture, peer) = before_release.expect("capture or peer append waited for the selected file writer");
    assert_eq!(capture.unwrap_err(), DumpRetentionUnavailable::Busy);
    assert!(peer.is_ok());

    let coordinator = store.group_commit_coordinator(1);
    let held = coordinator.read_retention.lock().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let copy = store.clone();
    let worker = std::thread::spawn(move || {
        let _ = send.send(copy.try_capture_dump_inputs(1, 5));
    });
    let before_release = receive.recv_timeout(std::time::Duration::from_secs(3));
    let writer_free = writer.inner.try_lock().is_ok();
    drop(held);
    worker.join().unwrap();
    assert_eq!(before_release.expect("capture waited for a retention holder").unwrap_err(), DumpRetentionUnavailable::Busy);
    assert!(writer_free, "declined capture kept the file writer while waiting for retention");
}

#[test]
fn dump_retention_capture_includes_all_same_shard_scopes_and_owns_its_original_source() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let identity = store.weak_identity();
    store.set_block_retention_floor(1, 8);
    store.replace_block_location(19, 1, 5, 1, 64, None);
    store.replace_block_location(20, 1, 7, 1, 64, None);
    store.replace_block_location(21, 2, 1, 1, 64, None);
    let capture = store.try_capture_dump_retention(1).unwrap();
    assert_eq!(capture.floor(), Some(5));
    assert!(capture.matches(&store, 1));
    assert!(!capture.matches(&store, 2));
    let other_dir = tempfile::tempdir().unwrap();
    let other = LocalWriteAheadLogStore::new(other_dir.path());
    assert!(!capture.matches(&other, 1));
    store.adopt_manifest_floor(1, 3);
    let earlier = store.try_capture_dump_retention(1).unwrap();
    assert_eq!(earlier.floor(), Some(3));
    drop(earlier);
    let producer = store.retain_read_sequence(1, 2);
    let inherited = store.try_capture_dump_retention(1).unwrap();
    assert_eq!(inherited.floor(), Some(2), "the original in-flight source is older than live registrations");
    drop(producer);
    assert_eq!(store.block_retention_floor(1), Some(2), "capture lost the transferred source floor");
    drop(inherited);
    assert_eq!(store.block_retention_floor(1), Some(3), "dropping capture must release only its own lease");
    drop(store);
    assert!(identity.is_live(), "detached capture lost its original WAL owner");
    drop(capture);
    assert!(!identity.is_live());
}

#[test]
fn acquiring_and_releasing_a_read_lease_does_not_wait_for_wal_io() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let shard_writer = store.shard_writer(1);
    let held = shard_writer.lock_inner_raw();
    let (sender, receiver) = std::sync::mpsc::channel();
    let reader = store.clone();
    let started = Arc::new(std::sync::Barrier::new(2));
    let ready = started.clone();
    let thread = std::thread::spawn(move || {
        ready.wait();
        sender.send(reader.retain_read_sequence(1, 5)).unwrap();
    });
    started.wait();
    let mut lease = receiver
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    lease.retain_earlier(2);
    drop(lease);
    drop(held);
    thread.join().unwrap();
    assert_eq!(store.block_retention_floor(1), None);
}

#[test]
fn read_leases_scope_floors_and_reuse_slots_without_retaining_the_owner() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let identity = store.weak_identity();
    store.set_block_retention_floor(1, 20);
    let mut first = store.retain_read_sequence(1, 10);
    let second = store.retain_read_sequence(1, 5);
    let other = store.retain_read_sequence(2, 2);
    assert_eq!(store.block_retention_floor(1), Some(5));
    assert_eq!(store.block_retention_floor(2), Some(2));
    first.retain_earlier(3);
    first.retain_earlier(15);
    assert_eq!(store.block_retention_floor(1), Some(3));
    store.clear_block_retention_floor(1);
    drop(first);
    assert_eq!(store.block_retention_floor(1), Some(5));
    drop(second);
    assert_eq!(store.block_retention_floor(1), None);
    let coordinator = store.group_commit_coordinator(1);
    let count = coordinator.read_retention.lock().unwrap().slots.len();
    for _ in 0..100 {
        let lease = store.retain_read_sequence(1, 7);
        assert_eq!(store.block_retention_floor(1), Some(7));
        drop(lease);
    }
    assert_eq!(coordinator.read_retention.lock().unwrap().slots.len(), count);
    drop(coordinator);
    drop(store);
    assert!(!identity.is_live());
    drop(other);
}

#[test]
fn reclaim_preserves_a_leased_record_and_advances_after_release() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let mut positions = Vec::new();
    for seed in 1..=3 {
        let (record, log_id) = store
            .append_batch_as_one_record_at(
                1,
                Vec::new(),
                vec![StagedBlock {
                    object_id: seed,
                    element_name: None,
                    bytes: vec![seed as u8; 1024].into(),
                }],
                false,
            )
            .unwrap();
        positions.push((record.sequence, log_id));
    }
    let lease = store.retain_read_sequence(1, positions[0].0);
    let other_dir = tempfile::tempdir().unwrap();
    let other = LocalWriteAheadLogStore::new(other_dir.path());
    assert!(!lease.same_log(&other));
    assert_eq!(other.block_retention_floor(1), None);
    let held = store
        .gc_before_sequence_unchecked(1, positions[2].0)
        .unwrap();
    assert!(held.clamped_by_block_retention);
    assert_eq!(held.effective_retain_from_sequence, positions[0].0);
    assert!(store
        .read_frame_at_log_id(1, positions[0].1)
        .unwrap()
        .is_some());
    drop(lease);
    let released = store
        .gc_before_sequence_unchecked(1, positions[2].0)
        .unwrap();
    assert!(!released.clamped_by_block_retention);
    assert_eq!(released.effective_retain_from_sequence, positions[2].0);
    assert!(store
        .read_frame_at_log_id(1, positions[0].1)
        .unwrap()
        .is_none());
    assert!(store
        .read_frame_at_log_id(1, positions[2].1)
        .unwrap()
        .is_some());
}

#[test]
fn holding_one_shard_retention_does_not_hold_a_peer_lease_or_registration() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let held_coordinator = store.group_commit_coordinator(1);
    let held = held_coordinator.read_retention.lock().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let peer = store.clone();
    let worker = std::thread::spawn(move || {
        let mut lease = peer.retain_read_sequence(2, 8);
        lease.retain_earlier(6);
        peer.replace_block_location(19, 2, 7, 1, 64, None);
        let result = peer.registered_block_floor(19, 2);
        peer.remove_block_location(19, 2, 7, 1, 64);
        drop(lease);
        let _ = send.send(result);
    });
    let result = receive.recv_timeout(std::time::Duration::from_secs(5));
    drop(held);
    worker.join().unwrap();
    assert_eq!(result.unwrap(), Some(7));
    assert_eq!(store.block_retention_floor(2), None);
}

#[test]
fn failed_collection_plan_releases_only_its_shard_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("wal");
    std::fs::write(&root, b"not a directory").unwrap();
    let store = LocalWriteAheadLogStore::new(&root);
    let peer = GcRunning::begin(store.group_commit_coordinator(2)).unwrap();
    assert!(store.gc_before_sequence_unchecked(1, 2).is_err());
    std::fs::remove_file(&root).unwrap();
    let retry = store.gc_before_sequence_unchecked(1, 2).unwrap();
    assert!(!retry.skipped_raced);
    assert!(store.gc_before_sequence_unchecked(2, 2).unwrap().skipped_raced);
    drop(peer);
    assert!(!store.gc_before_sequence_unchecked(2, 2).unwrap().skipped_raced);
}
