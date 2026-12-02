// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

struct Buffered(Option<bool>);
impl Buffered {
    fn new() -> Self {
        Self(GROUP_WRITE_OVERRIDE.with(|mode| mode.replace(Some(true))))
    }
}
impl Drop for Buffered {
    fn drop(&mut self) {
        GROUP_WRITE_OVERRIDE.with(|mode| mode.set(self.0));
        set_torn_batch_write(-1);
        set_wal_segment_bytes_for_test(None);
        READY_AFTER_TAKE.with(|slot| *slot.borrow_mut() = None);
        READY_BEFORE_IDLE_SKIP.with(|slot| *slot.borrow_mut() = None);
    }
}

fn command(value: u64) -> Command {
    Command::StringSet {
        key: format!("ready-{value}"),
        value: value.to_le_bytes().to_vec(),
    }
}

fn buffer(store: &LocalWriteAheadLogStore, shard: ShardId, value: u64) -> u64 {
    store
        .append_for_group_commit(shard, command(value), vec![], vec![])
        .unwrap()
        .sequence
}

struct FlushThreshold(Option<usize>);
impl FlushThreshold {
    fn new(bytes: usize) -> Self {
        assert!(bytes > 0);
        set_wal_segment_bytes_for_test(Some(0));
        Self(GROUP_FLUSH_BYTES_OVERRIDE.with(|value| value.replace(Some(bytes))))
    }
}
impl Drop for FlushThreshold {
    fn drop(&mut self) {
        GROUP_FLUSH_BYTES_OVERRIDE.with(|value| value.set(self.0));
        SHARD_WRITER_PHASE.with(|slot| {
            let hook = slot.borrow_mut().take();
            drop(hook);
        });
    }
}

fn read_at(path: &std::path::Path, start: u64, len: usize) -> Vec<u8> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).unwrap();
    file.seek(SeekFrom::Start(start)).unwrap();
    let mut bytes = vec![0; len];
    file.read_exact(&mut bytes).unwrap();
    bytes
}

#[test]
fn a_torn_threshold_flush_keeps_its_admitted_receipt_but_not_a_durable_receipt() {
    let _buffered = Buffered::new();
    let _threshold = FlushThreshold::new(1);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    store.disable_background_flush_for_test();
    set_torn_batch_write(3);
    let (record, log_id) = store.append_for_group_commit_with_location(1, command(1), vec![], vec![]).unwrap();
    assert_eq!(record.sequence, 1);
    let owner = store.shard_writer(1);
    let (path, start, bytes, verified) = {
        let mut inner = owner.lock_inner_raw();
        let pending = &inner.pending_by_shard[&1];
        let start = pending.start;
        let bytes = pending.bytes.clone();
        assert!(bytes.len() > 3);
        assert_eq!(inner.pending_total, bytes.len());
        assert_eq!(inner.last_sequence_by_shard[&1], 1);
        assert_eq!(inner.stats.last_flushed_sequence, 0);
        let (base, header) = inner.base_by_shard[&1];
        assert_eq!(log_id, base + start - header);
        let verified = inner.verified_len_by_shard[&1];
        (active_wal_path(&mut inner, 1), start, bytes, verified)
    };
    let mut encoded = Vec::new();
    encode_buffered_record(&record, &mut encoded).unwrap();
    assert_eq!(bytes, encoded);
    assert_eq!(read_at(&path, start, 3), bytes[..3]);
    assert!(store.ready_contains_for_test(1));
    assert_eq!(owner.coordinator.state.lock().unwrap().durable_seq, 0);

    set_torn_batch_write(3);
    assert!(store.commit_barrier(1, record.sequence).is_err(), "explicit durability must still fail");
    set_torn_batch_write(3);
    assert!(store.append_for_group_commit_with_location(1, command(2), vec![], vec![]).is_err(),
        "another record must not grow a still-failing full buffer");
    {
        let inner = owner.lock_inner_raw();
        assert_eq!(inner.pending_by_shard[&1].start, start);
        assert_eq!(inner.pending_by_shard[&1].bytes, bytes);
        assert_eq!(inner.pending_total, bytes.len());
        assert_eq!(inner.last_sequence_by_shard[&1], 1);
        assert_eq!(inner.verified_len_by_shard[&1], verified);
        assert_eq!(inner.stats.last_flushed_sequence, 0);
        assert_eq!(inner.durable_sequence_by_shard.get(&1).copied().unwrap_or(0), 0);
    }
    assert_eq!(owner.coordinator.state.lock().unwrap().durable_seq, 0);
    assert!(store.ready_contains_for_test(1));
    set_torn_batch_write(-1);
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(read_at(&path, start, bytes.len()), bytes);
    assert_eq!(owner.lock_inner_raw().pending_total, 0);
    assert!(owner.coordinator.state.lock().unwrap().durable_seq >= 1);
    let (second, second_id) = store.append_for_group_commit_with_location(1, command(2), vec![], vec![]).unwrap();
    assert_eq!(second.sequence, 2);
    assert!(second_id > log_id);
    store.commit_barrier(1, 2).unwrap();
    assert!(!store.flusher_started.load(AtomicOrdering::Acquire));
    drop(owner);
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    let (rows, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(rows.iter().map(|(_, record)| record.sequence).collect::<Vec<_>>(), vec![1, 2]);
    assert_eq!(rows[0].0, log_id);
    assert_eq!(rows[1].0, second_id);
    assert_eq!(rows[0].1.command, Some(command(1)));
    assert_eq!(rows[1].1.command, Some(command(2)));
}

#[test]
fn threshold_failure_reporting_releases_the_selected_writer_before_peer_progress() {
    use std::sync::mpsc;
    use std::time::Duration;
    let _buffered = Buffered::new();
    let _threshold = FlushThreshold::new(1);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    store.disable_background_flush_for_test();
    let (arrived, waiting) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    std::thread::scope(|scope| {
        let worker_store = store.clone();
        let worker = scope.spawn(move || {
            let _buffered = Buffered::new();
            let _threshold = FlushThreshold::new(1);
            let check_store = worker_store.clone();
            SHARD_WRITER_PHASE.with(|slot| *slot.borrow_mut() = Some(("threshold_flush_error", Box::new(move || {
                let owner = check_store.shard_writer(1);
                assert!(owner.inner.try_lock().is_ok(), "error reporting held the writer");
                assert!(owner.coordinator.buffered_append.try_lock().is_ok());
                arrived.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(10)).expect("explicit release of error reporting");
            }))));
            set_torn_batch_write(3);
            worker_store.append_for_group_commit_with_location(1, command(1), vec![], vec![])
        });
        let entered = waiting.recv_timeout(Duration::from_secs(3));
        let peer = if entered.is_ok() {
            store.append_for_group_commit_with_location(2, command(20), vec![], vec![])
                .and_then(|(record, _)| store.commit_barrier(2, record.sequence).map(|_| record.sequence))
        } else { Err(std::io::Error::other("reporting hook was not reached").into()) };
        release.send(()).unwrap();
        let admitted = worker.join().unwrap().unwrap();
        entered.expect("actual threshold error must reach reporting");
        assert_eq!(admitted.0.sequence, 1);
        assert_eq!(peer.unwrap(), 1);
    });
    store.commit_barrier(1, 1).unwrap();
    assert!(!store.flusher_started.load(AtomicOrdering::Acquire));
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    for (shard, expected) in [(1, command(1)), (2, command(20))] {
        let (rows, truncated) = reopened.scan_decoded(shard, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1.command, Some(expected));
    }
}

#[test]
fn cold_unaccepted_and_unbuffered_appends_still_return_errors() {
    for buffered in [true, false] {
        let _mode = Buffered::new();
        let _threshold = FlushThreshold::new(1);
        GROUP_WRITE_OVERRIDE.with(|mode| mode.set(Some(buffered)));
        let dir = tempfile::tempdir().unwrap();
        let blocked = dir.path().join("not-a-directory");
        std::fs::write(&blocked, b"blocked").unwrap();
        let store = LocalWriteAheadLogStore::new(&blocked);
        store.disable_background_flush_for_test();
        assert!(store.append_for_group_commit_with_location(1, command(1), vec![], vec![]).is_err());
        assert_eq!(store.cached_last_sequence(1), 0);
        assert_eq!(store.shard_writer(1).lock_inner_raw().pending_total, 0);
        assert!(!store.ready_contains_for_test(1));
        assert_eq!(std::fs::read(&blocked).unwrap(), b"blocked");
    }
}

#[test]
fn a_cross_block_append_does_not_admit_past_a_failed_prior_drain() {
    let _buffered = Buffered::new();
    let _threshold = FlushThreshold::new(usize::MAX);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    store.disable_background_flush_for_test();
    buffer(&store, 1, 1);
    let owner = store.shard_writer(1);
    let before = owner.lock_inner_raw().pending_by_shard[&1].bytes.clone();
    assert!(!before.is_empty());
    let mut seed = 0x123456789abcdef0u64;
    let payload: Vec<_> = (0..WAL_BLOCK_BYTES * 2).map(|_| {
        seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed as u8
    }).collect();
    let large = Command::StringSet { key: "cross-block".into(), value: payload };
    let probe = WriteAheadLogRecord { shard_id: 1, sequence: 2,
        metadata: Some(WriteAheadLogRecordMetadata::single_command(&large)),
        command: Some(large.clone()), outcomes: vec![], staged_blocks: vec![] };
    let mut frame = Vec::new();
    encode_buffered_record(&probe, &mut frame).unwrap();
    assert!(frame.len() as u64 > WAL_BLOCK_BYTES);
    assert_eq!(owner.lock_inner_raw().block_mode_by_shard.get(&1), Some(&true));
    set_torn_batch_write(3);
    assert!(store.append_for_group_commit_with_location(1, large, vec![], vec![]).is_err());
    assert_eq!(owner.lock_inner_raw().pending_by_shard[&1].bytes, before);
    assert_eq!(owner.lock_inner_raw().last_sequence_by_shard[&1], 1);
    assert!(store.ready_contains_for_test(1));
    set_torn_batch_write(-1);
    store.commit_barrier(1, 1).unwrap();
    drop(owner);
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    let (rows, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.command, Some(command(1)));
}

#[test]
fn cold_observations_do_not_publish_or_enroll_writers_with_flusher_enabled() {
    let _buffered = Buffered::new();
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    store.append_with_sync(1, command(1), true).unwrap();
    assert!(store.flusher_started.load(AtomicOrdering::Acquire));
    let owners = store.inner.writers.load().len();
    for shard in 2..10_002 {
        assert_eq!(store.cached_last_sequence(shard), 0);
        assert_eq!(store.raw_stats(shard), WriteAheadLogStats::default());
        assert_eq!(store.block_retention_floor(shard), None);
    }
    assert_eq!(store.inner.writers.load().len(), owners);
    assert!(store.ready_ids_for_test().iter().all(|id| *id == 1));
}

#[test]
fn one_hot_writer_tick_visits_only_ready_work_not_idle_owners() {
    let _buffered = Buffered::new();
    set_wal_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    // Real existing owners without payloads must not become periodic work either.
    for shard in 2..1002 {
        store.set_block_retention_floor(shard, 1);
    }
    assert_eq!(buffer(&store, 1, 1), 1);
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(store.flush_ready_once(), 1); // bounded retirement of successful work
    assert_eq!(store.flush_ready_once(), 0);
    assert_eq!(store.inner.writers.load().len(), 1001);
    assert_eq!(store.info(1).unwrap().last_flushed_sequence, 1);
    assert_eq!(buffer(&store, 1, 2), 2);
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(store.flush_ready_once(), 0);
}

#[test]
fn ready_tick_requeues_busy_writer_and_coordinator_without_waiting() {
    let _buffered = Buffered::new();
    set_wal_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    buffer(&store, 1, 1);
    let owner = store.shard_writer(1);
    {
        let _held = owner.lock_inner_raw();
        assert_eq!(store.flush_ready_once(), 1);
    }
    assert!(store.ready_contains_for_test(1));
    {
        let _held = owner.coordinator.state.lock().unwrap();
        assert_eq!(store.flush_ready_once(), 1);
    }
    assert!(store.ready_contains_for_test(1));
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(store.info(1).unwrap().last_flushed_sequence, 1);
}

#[test]
fn failed_ready_drain_is_retried_without_another_append() {
    let _buffered = Buffered::new();
    set_wal_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    buffer(&store, 1, 1);
    let owner = store.shard_writer(1);
    let before = owner.lock_inner_raw().pending_total;
    assert!(before > 0);
    set_torn_batch_write(4);
    assert_eq!(store.flush_ready_once(), 1);
    set_torn_batch_write(-1);
    assert_eq!(owner.lock_inner_raw().pending_total, before);
    assert_eq!(store.raw_stats(1).last_flushed_sequence, 0);
    assert!(store.ready_contains_for_test(1));
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(owner.lock_inner_raw().pending_total, 0);
    assert_eq!(store.info(1).unwrap().last_flushed_sequence, 1);
    assert_eq!(store.scan(1, 0, u64::MAX, u64::MAX).unwrap().len(), 1);
}

#[test]
fn append_during_ready_dequeue_is_not_lost() {
    let _buffered = Buffered::new();
    set_wal_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    buffer(&store, 1, 1);
    let append = store.clone();
    READY_AFTER_TAKE.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            assert_eq!(buffer(&append, 1, 2), 2);
            assert_eq!(buffer(&append, 2, 3), 1);
        }))
    });
    assert_eq!(store.flush_ready_once(), 1);
    assert!(store.ready_contains_for_test(2));
    assert_eq!(store.flush_ready_once(), 2);
    assert_eq!(store.info(1).unwrap().last_flushed_sequence, 2);
    assert_eq!(store.info(2).unwrap().last_flushed_sequence, 1);
}

#[test]
fn append_after_idle_snapshot_keeps_its_new_enrollment() {
    let _buffered = Buffered::new();
    set_wal_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    buffer(&store, 1, 1);
    assert_eq!(store.flush_ready_once(), 1);
    let append = store.clone();
    READY_BEFORE_IDLE_SKIP.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            assert_eq!(buffer(&append, 1, 2), 2);
        }))
    });
    assert_eq!(store.flush_ready_once(), 1);
    assert!(store.ready_contains_for_test(1));
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(store.info(1).unwrap().last_flushed_sequence, 2);
}

#[test]
fn ready_callbacks_can_reenter_their_thread_local_slots() {
    let _buffered = Buffered::new();
    set_wal_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    buffer(&store, 1, 1);
    READY_AFTER_TAKE.with(|slot| *slot.borrow_mut() = Some(Box::new(|| {
        READY_AFTER_TAKE.with(|slot| assert!(slot.borrow().is_none()));
    })));
    assert_eq!(store.flush_ready_once(), 1);
    READY_BEFORE_IDLE_SKIP.with(|slot| *slot.borrow_mut() = Some(Box::new(|| {
        READY_BEFORE_IDLE_SKIP.with(|slot| assert!(slot.borrow().is_none()));
    })));
    assert_eq!(store.flush_ready_once(), 1);
    assert_eq!(store.flush_ready_once(), 0);
}
