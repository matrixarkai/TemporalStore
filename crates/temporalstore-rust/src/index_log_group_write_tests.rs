// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The delta records of concurrent writers reach the index log as one write per batch.
//!
//! # WHY THIS EXISTS
//!
//! Every set ran, under the engine's write guard, an `open`, a probe of the active piece, an
//! encode, a framing with a digest, a `write` and a `close` of this log, for a record nothing waits
//! on: under the single-barrier default the ack is the WAL barrier, and a delta tail lost in a
//! crash is rebuilt by WAL replay. Measured at 16 writers on the 100k-key fixture: 0.7-0.9 index
//! log writes per set, never batched, while the WAL beside it writes once per batch.
//!
//! A record nothing waits on is now numbered and queued, and the whole batch is written once. What
//! these tests pin is what makes that safe:
//!
//!   1. a record is QUEUED, not written, and it is numbered at once (the caller stamps the
//!      sequence into its bucket before anything is written);
//!   2. anything that reads the log finishes the queue first, in one write, in order;
//!   3. a record that asks to be durable is written after what is queued, so the log stays in
//!      sequence order;
//!   4. the last handle going away writes the tail, and the next store continues the numbering;
//!   5. a failed batch is written again whole, before anything newer, and never twice;
//!   6. many threads share writes and no record is lost, duplicated or reordered;
//!   7. with the switch off, a record is on disk when its append returns, as it always was;
//!   8. a queue nobody reads is written by the loop flusher.
//!
//! Test builds default the batched write OFF on the thread, so the tests written against
//! write-at-once keep meaning what they say; these turn it on.

use super::*;
use std::fs;

fn item(bucket: u32, key: &str) -> IndexItem {
    IndexItem {
        kind: IndexItemKind::Block,
        routing_bucket: bucket,
        block_ref_key: key.to_string(),
        object_key: key.into(),
        model_id: "m".to_string(),
        object_id: 1,
        entry: None,
        deleted: false,
    }
}

/// A delta record nothing waits on, the way the engine's single-command path appends one.
fn append(store: &LocalIndexLogStore, shard: ShardId, key: &str, wal: u64) -> u64 {
    store
        .append_delta(shard, vec![item(1, key)], Vec::new(), Some(wal), None, false, false)
        .expect("the append is accepted")
}

fn queued(store: &LocalIndexLogStore, shard: ShardId) -> usize {
    store.stream(shard).lock().unwrap().queued.len()
}

fn stuck(store: &LocalIndexLogStore, shard: ShardId) -> usize {
    store.stream(shard).lock().unwrap().stuck.len()
}

/// Physical writes made so far, read WITHOUT finishing the queue.
fn writes(store: &LocalIndexLogStore) -> u64 {
    store.aggregate_stats().writes
}

fn piece_len(dir: &Path, shard: ShardId) -> u64 {
    active_index_log(dir, shard).1
}

/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn a_record_nothing_waits_on_is_numbered_and_queued_not_written() {
    let _on = group_write_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let sequences: Vec<u64> = (0..40).map(|i| append(&store, 5, &format!("k{i}"), i + 1)).collect();
    assert_eq!((1..=40).collect::<Vec<u64>>(), sequences, "numbered at once, in order");
    assert_eq!(40, queued(&store, 5), "denominator: all forty are waiting");
    assert_eq!(0, writes(&store), "nothing has been written");
    assert_eq!(0, piece_len(dir.path(), 5), "and the piece is empty on disk");
}

/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn a_reader_finishes_the_queue_first_and_it_is_one_write_in_order() {
    let _on = group_write_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    for i in 0..40u64 {
        append(&store, 5, &format!("k{i}"), i + 1);
    }
    let records = store.read_delta_records(5, 0).expect("the log reads");
    assert_eq!(40, records.len(), "every record the appends returned a number for");
    let sequences: Vec<u64> = records.iter().map(|record| record.sequence).collect();
    assert_eq!((1..=40).collect::<Vec<u64>>(), sequences, "in the order they were numbered");
    let anchors: Vec<Option<u64>> = records.iter().map(|record| record.applied_wal_sequence).collect();
    assert_eq!((1..=40).map(Some).collect::<Vec<_>>(), anchors, "each carries its own anchor");
    assert_eq!(1, writes(&store), "forty records, ONE write");
    assert_eq!(0, queued(&store, 5));
    assert!(piece_len(dir.path(), 5) > 0);
}

/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn a_record_that_asks_to_be_durable_is_written_after_what_is_queued() {
    let _on = group_write_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    for i in 0..3u64 {
        append(&store, 7, &format!("q{i}"), i + 1);
    }
    let durable = store
        .append_delta(7, vec![item(1, "now")], Vec::new(), Some(4), None, false, true)
        .expect("the durable append is written");
    assert_eq!(4, durable, "numbered after the three that were queued");
    assert_eq!(0, queued(&store, 7), "the queue went first");
    let sequences: Vec<u64> = store
        .read_delta_records(7, 0)
        .unwrap()
        .iter()
        .map(|record| record.sequence)
        .collect();
    assert_eq!(vec![1, 2, 3, 4], sequences, "the log is in sequence order");
}

/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn dropping_the_store_writes_the_tail_and_the_next_store_continues_the_numbering() {
    let _on = group_write_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    {
        let store = LocalIndexLogStore::new(dir.path());
        for i in 0..5u64 {
            append(&store, 3, &format!("k{i}"), i + 1);
        }
        assert_eq!(5, queued(&store, 3), "denominator: nothing was written before the drop");
    }
    assert!(piece_len(dir.path(), 3) > 0, "the drop wrote the tail");
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(5, reopened.read_delta_records(3, 0).unwrap().len());
    assert_eq!(6, append(&reopened, 3, "next", 6), "the next record is number six");
}

/// A failed batch is written again, whole, before anything newer, and never twice.
///
/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn a_failed_batch_is_retried_whole_and_never_duplicated() {
    let _on = group_write_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    for i in 0..5u64 {
        append(&store, 9, &format!("k{i}"), i + 1);
    }
    FAIL_NEXT_FRAME_WRITE.with(|cell| cell.set(true));
    assert_eq!(0, store.log_len_bytes(9), "the write failed, so the piece is still empty");
    assert_eq!(1, stuck(&store, 9), "the batch is held, already encoded");
    assert_eq!(0, queued(&store, 9));
    // a newer record queued behind the held batch
    assert_eq!(6, append(&store, 9, "later", 6));
    let sequences: Vec<u64> = store
        .read_delta_records(9, 0)
        .unwrap()
        .iter()
        .map(|record| record.sequence)
        .collect();
    assert_eq!(vec![1, 2, 3, 4, 5, 6], sequences, "the held batch first, then the newer record, each once");
    assert_eq!(0, stuck(&store, 9));
}

/// A write that stops part-way is cut back, so the retry leaves no torn record in front of a whole one.
///
/// The injected failure writes the first 40 bytes of the batch and then fails: with the piece NOT
/// cut back, the retry would append the whole batch after those 40 bytes, and the log would hold a
/// torn frame followed by every record, which a reader refuses.
///
/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn a_write_that_stops_part_way_is_cut_back_so_the_retry_leaves_no_torn_record() {
    let _on = group_write_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    for i in 0..5u64 {
        append(&store, 6, &format!("k{i}"), i + 1);
    }
    FAIL_PARTIAL_FRAME_WRITE.with(|cell| cell.set(Some(40)));
    assert_eq!(0, store.log_len_bytes(6), "the piece was cut back to where the batch started");
    assert_eq!(1, stuck(&store, 6));
    let records = store.read_delta_records(6, 0).expect("the retried log reads whole");
    let sequences: Vec<u64> = records.iter().map(|record| record.sequence).collect();
    assert_eq!(vec![1, 2, 3, 4, 5], sequences, "each record once, none torn");
}

/// Many threads: no record is lost, duplicated or reordered, and they share writes.
///
/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn appenders_on_many_threads_share_writes_and_no_record_is_lost_or_reordered() {
    const THREADS: usize = 8;
    const PER: usize = 125;
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let mut handles = Vec::new();
    for t in 0..THREADS {
        let store = store.clone();
        handles.push(std::thread::spawn(move || {
            // the switch is per thread in test builds
            let _on = group_write_in_test(true);
            (0..PER)
                .map(|i| append(&store, 1, &format!("t{t}-{i}"), (t * PER + i + 1) as u64))
                .collect::<Vec<u64>>()
        }));
    }
    let mut all: Vec<u64> = handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
    all.sort_unstable();
    let total = (THREADS * PER) as u64;
    assert_eq!((1..=total).collect::<Vec<u64>>(), all, "every number handed out exactly once");

    let records = store.read_delta_records(1, 0).unwrap();
    assert_eq!(THREADS * PER, records.len(), "every record is in the log");
    let sequences: Vec<u64> = records.iter().map(|record| record.sequence).collect();
    assert_eq!((1..=total).collect::<Vec<u64>>(), sequences, "in sequence order on disk");
    let keys: std::collections::BTreeSet<String> =
        records.iter().map(|record| record.items[0].block_ref_key.clone()).collect();
    assert_eq!(THREADS * PER, keys.len(), "no record twice");
    assert!(
        writes(&store) < total,
        "{} records took {} writes: they were not batched",
        total,
        writes(&store)
    );
}

/// With the switch off, a record is on disk when its append returns.
///
/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn with_the_switch_off_every_record_is_written_at_once() {
    let _off = group_write_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    assert_eq!(1, append(&store, 2, "a", 1));
    assert_eq!(0, queued(&store, 2));
    assert_eq!(1, writes(&store));
    assert!(piece_len(dir.path(), 2) > 0, "on disk before the call returned");
    assert_eq!(2, append(&store, 2, "b", 2));
    assert_eq!(2, writes(&store), "one write per record, as it always was");
}

/// A queue nobody reads is written by the loop flusher thread.
///
/// Waits on a CONDITION, not a duration: the poll ends the moment the queue is empty, and the
/// deadline only bounds a failure.
///
/// rust-internal: exercises the index log's write path, no product behaviour
#[test]
fn a_queue_nobody_reads_is_written_by_the_loop_flusher() {
    let _on = group_write_in_test(true);
    let _flusher = flusher_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    for i in 0..10u64 {
        append(&store, 4, &format!("k{i}"), i + 1);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while queued(&store, 4) > 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(0, queued(&store, 4), "the flusher wrote the queue without being asked");
    assert!(piece_len(dir.path(), 4) > 0);
    assert!(writes(&store) >= 1);
    assert_eq!(10, store.read_delta_records(4, 0).unwrap().len());
}

fn store_with_pending_limit(path: &Path, limit: usize) -> LocalIndexLogStore {
    let mut store = LocalIndexLogStore::new(path);
    Arc::get_mut(&mut store.root).unwrap().pending_limit = limit;
    store
}

fn pending_count(root: &IndexLogRoot) -> usize {
    root.pending_records.load(AtomicOrdering::Relaxed)
}

#[test]
fn pending_budget_spans_failed_streams_and_an_in_flight_batch() {
    use std::sync::mpsc;
    use std::time::Duration;

    let _group = group_write_in_test(true);
    let _inactive = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let store = store_with_pending_limit(dir.path(), 6);
    for shard in 1..=3 {
        assert_eq!(append(&store, shard, "first", 1), 1);
        assert_eq!(append(&store, shard, "second", 2), 2);
    }
    for shard in 1..=2 {
        FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(40)));
        assert!(store.capture_checkpoint_relocations(shard, 0, |_| {}).is_err());
        assert_eq!(piece_len(dir.path(), shard), 0);
        assert_eq!(stuck(&store, shard), 1);
        assert_eq!(pending_count(&store.root), 6);
    }

    let (arrive, parked) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let writing = store.clone();
    let worker = std::thread::spawn(move || {
        BEFORE_PENDING_INDEX_ENCODE.with(|slot| *slot.borrow_mut() = Some((arrive, proceed)));
        FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(40)));
        writing.capture_checkpoint_relocations(3, 0, |_| {})
    });
    let at_batch = parked.recv_timeout(Duration::from_secs(5));
    let rejected = store.append_delta(4, vec![item(1, "peer")], Vec::new(), Some(1), None, false, false);
    let charged_while_encoding = pending_count(&store.root);
    let released = resume.send(());
    let failed = worker.join().unwrap();
    at_batch.unwrap();
    released.unwrap();
    assert!(rejected.is_err());
    assert_eq!(charged_while_encoding, 6);
    assert!(failed.is_err());
    assert_eq!(stuck(&store, 3), 1);
    assert_eq!(pending_count(&store.root), 6);
    assert!(store.append_delta(4, vec![item(1, "peer")], Vec::new(), Some(1), None, false, false).is_err());

    let sequences = |store: &LocalIndexLogStore, shard| {
        store.read_delta_records(shard, 0).unwrap().into_iter().map(|row| row.sequence)
            .collect::<Vec<_>>()
    };
    assert_eq!(sequences(&store, 1), [1, 2]);
    assert_eq!(pending_count(&store.root), 4);
    assert_eq!(append(&store, 4, "peer", 1), 1);
    assert_eq!(append(&store, 2, "third", 3), 3);
    FAIL_NEXT_FRAME_WRITE.with(|fault| fault.set(true));
    assert!(store.capture_checkpoint_relocations(2, 0, |_| {}).is_err());
    assert_eq!(queued(&store, 2), 1);
    assert_eq!(pending_count(&store.root), 6);
    assert_eq!(sequences(&store, 2), [1, 2, 3]);
    assert_eq!(pending_count(&store.root), 3);
    assert_eq!(sequences(&store, 3), [1, 2]);
    assert_eq!(sequences(&store, 4), [1]);
    assert_eq!(pending_count(&store.root), 0);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    for (shard, expected) in [(1, &[1, 2][..]), (2, &[1, 2, 3]), (3, &[1, 2]), (4, &[1])] {
        assert_eq!(sequences(&reopened, shard).as_slice(), expected);
    }
}

#[test]
fn pending_encode_discard_and_terminal_drop_release_exact_charges() {
    let _group = group_write_in_test(true);
    let _inactive = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let store = store_with_pending_limit(dir.path(), 2);
    let root = Arc::clone(&store.root);
    assert_eq!(append(&store, 1, "unencodable", 1), 1);
    assert_eq!(append(&store, 1, "retry", 2), 2);
    FAIL_PENDING_INDEX_ENCODE.with(|fault| fault.set(Some(1)));
    FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(40)));
    assert!(matches!(store.capture_checkpoint_relocations(1, 0, |_| {}), Err(IndexLogError::Encoding(_))));
    assert_eq!(pending_count(&root), 1, "only the encoded retry remains charged");
    assert_eq!(stuck(&store, 1), 1);
    assert_eq!(piece_len(dir.path(), 1), 0);
    assert_eq!(append(&store, 1, "behind retry", 3), 3);
    assert_eq!(pending_count(&root), 2);
    FAIL_NEXT_FRAME_WRITE.with(|fault| fault.set(true));
    drop(store);
    assert_eq!(pending_count(&root), 0, "terminal drop released both the retry and the fresh queue");
    let reopened = LocalIndexLogStore::new(dir.path());
    assert!(reopened.read_delta_records(1, 0).unwrap().is_empty());
}

#[test]
fn old_index_barrier_cannot_cover_a_ticket_registered_after_roll() {
    use std::sync::mpsc;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let start = |wal, fail| {
        let store = store.clone();
        let (before, parked) = mpsc::channel();
        let (resume, proceed) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            set_index_log_segment_bytes_for_test(Some(1));
            BEFORE_INDEX_APPEND_BARRIER.with(|slot| *slot.borrow_mut() = Some((before, proceed)));
            FAIL_INDEX_APPEND_BARRIER.with(|fault| fault.set(fail));
            store.append_delta(7, Vec::new(), Vec::new(), Some(wal), None, true, true)
        });
        (parked, resume, writer)
    };
    let timeout = Duration::from_secs(5);
    let (old_parked, old_resume, old) = start(1, false);
    old_parked.recv_timeout(timeout).unwrap();
    let (new_parked, new_resume, new) = start(2, true);
    new_parked.recv_timeout(timeout).unwrap();
    assert_eq!(store.piece_count(7), 2, "the new ticket belongs to the replacement");

    old_resume.send(()).unwrap();
    assert_eq!(old.join().unwrap().unwrap(), 1);
    new_resume.send(()).unwrap();
    let error = new.join().unwrap().expect_err("old file sync covered the replacement ticket");
    assert!(error.to_string().contains("injected Index append barrier failure"));
    assert_eq!(store.append_delta(7, Vec::new(), Vec::new(), Some(3), None, true, true).unwrap(), 3);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    let rows = reopened.read_delta_records(7, 0).unwrap();
    assert_eq!(rows.iter().map(|row| (row.sequence, row.applied_wal_sequence)).collect::<Vec<_>>(),
        [(1, Some(1)), (2, Some(2)), (3, Some(3))]);
}

#[cfg(unix)]
#[test]
fn failed_index_truncation_fences_ack_and_retries_only_the_original_file() {
    let _group = group_write_in_test(true);
    let _inactive = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let store = store_with_pending_limit(dir.path(), 2);
    let durable = |wal| store.append_delta(1, Vec::new(), Vec::new(), Some(wal), None, true, true);
    assert_eq!(durable(1).unwrap(), 1);
    let (path, whole) = active_index_log(dir.path(), 1);
    assert_eq!(append(&store, 1, "second", 2), 2);
    assert_eq!(append(&store, 1, "third", 3), 3);
    let fail_truncate = || FAIL_INDEX_TAIL_TRUNCATE.with(|fault| fault.set(true));
    FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(40)));
    fail_truncate();
    let error = store.capture_checkpoint_relocations(1, 0, |_| {})
        .err().expect("the write and its rollback must fail");
    assert!(error.to_string().contains("injected Index tail truncation failure"));
    let torn_len = path.metadata().unwrap().len();
    assert!(torn_len > whole);
    assert_eq!(pending_count(&store.root), 2);

    fail_truncate();
    assert!(durable(4).is_err(), "a new durable ticket must wait for repair");
    fail_truncate();
    assert!(store.read_delta_records(1, 0).is_err());
    fail_truncate();
    assert!(store.gc_before_sequence(1, 99).is_err());
    let scans = index_log_tail_scans();
    fail_truncate();
    assert_eq!(store.stats(1).last_sequence, 0);
    assert_eq!(index_log_tail_scans(), scans, "stats must not repair the uncertain suffix by scanning");
    assert_eq!(path.metadata().unwrap().len(), torn_len);
    assert_eq!(pending_count(&store.root), 2);
    assert!(store.append_delta(2, Vec::new(), Vec::new(), Some(1), None, true, false).is_err(),
        "the stuck target must retain its share of pending capacity");

    let saved = dir.path().join("held-index-file");
    fs::rename(&path, &saved).unwrap();
    fs::copy(&saved, &path).unwrap();
    let foreign = fs::read(&path).unwrap();
    assert!(durable(4).unwrap_err().to_string().contains("rollback file identity changed"));
    assert_eq!(fs::read(&path).unwrap(), foreign);
    fs::remove_file(&path).unwrap();
    fs::rename(&saved, &path).unwrap();

    assert_eq!(durable(4).unwrap(), 4);
    assert_eq!(pending_count(&store.root), 0);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    let rows = reopened.read_delta_records(1, 0).unwrap();
    assert_eq!(rows.iter().map(|row| (row.sequence, row.applied_wal_sequence)).collect::<Vec<_>>(),
        [(1, Some(1)), (2, Some(2)), (3, Some(3)), (4, Some(4))]);
}

/// Park a flush of shard 1 at its encode, append one more record to the SAME stream from another
/// thread, and say whether that append finished while the flush was parked. With `plant` the flush
/// keeps the stream lock through the encode, as every flush did before the encode moved out of it.
/// Either way every record must be on disk, in order, once the flush is released, and after a reopen.
fn a_writer_finishes_while_a_flush_is_parked_at_its_encode(plant: bool) -> bool {
    use std::sync::mpsc;
    use std::time::Duration;

    let _group = group_write_in_test(true);
    let _inactive = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    assert_eq!(append(&store, 1, "first", 1), 1);
    assert_eq!(append(&store, 1, "second", 2), 2);

    let (arrive, parked) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let flushing = store.clone();
    let worker = std::thread::spawn(move || {
        BEFORE_PENDING_INDEX_ENCODE.with(|slot| *slot.borrow_mut() = Some((arrive, proceed)));
        ENCODE_UNDER_THE_LOCK.with(|cell| cell.set(plant));
        flushing.capture_checkpoint_relocations(1, 0, |_| {})
    });
    parked.recv_timeout(Duration::from_secs(5)).expect("the flush reached its encode");

    let writing = store.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let _group = group_write_in_test(true);
        let _inactive = flusher_in_test(false);
        done_tx
            .send(writing.append_delta(1, vec![item(1, "third")], Vec::new(), Some(3), None, false, false))
            .ok()
    });
    let waited = if plant { Duration::from_secs(1) } else { Duration::from_secs(3) };
    let early = done_rx.recv_timeout(waited);
    let finished_early = early.is_ok();
    resume.send(()).unwrap();
    assert!(worker.join().unwrap().is_ok());
    writer.join().unwrap();
    let third = match early {
        Ok(result) => result,
        Err(_) => done_rx.recv().expect("the writer finishes once the flush is released"),
    };
    assert_eq!(third.expect("the append is accepted"), 3);

    let sequences = |store: &LocalIndexLogStore| {
        store.read_delta_records(1, 0).unwrap().into_iter().map(|row| row.sequence).collect::<Vec<_>>()
    };
    assert_eq!(sequences(&store), [1, 2, 3]);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(sequences(&reopened), [1, 2, 3], "after a reopen");
    finished_early
}

/// rust-internal: a writer to a stream is not held while another flush encodes its batch
#[test]
fn a_flush_encodes_without_the_stream_lock_so_a_writer_to_the_same_stream_is_not_held() {
    assert!(
        a_writer_finishes_while_a_flush_is_parked_at_its_encode(false),
        "a writer waited for a flush's encode"
    );
}

/// rust-internal: the instrument above can see a flush that encodes under the lock
#[test]
fn a_flush_that_encodes_under_the_lock_holds_a_writer_back() {
    assert!(
        !a_writer_finishes_while_a_flush_is_parked_at_its_encode(true),
        "the planted flush did not hold the lock; the held-lock test above proves nothing"
    );
}

/// What a writer and a reader of one stream see while a flush is parked just before its file write.
struct ParkedAtTheWrite {
    writer_finished_early: bool,
    reader_finished_early: bool,
}

/// Park a flush of shard 1 just before its file write, append one more record to the SAME stream
/// from a second thread, and read the stream from a third. With `plant` the flush keeps the stream
/// lock through the write, as every flush did before the write moved out of it. With `fail` the
/// write stops part-way and is cut back. Either way every record is on disk in order once the flush
/// is released, and after a reopen.
fn parked_at_the_write(plant: bool, fail: bool) -> ParkedAtTheWrite {
    use std::sync::mpsc;
    use std::time::Duration;

    let _group = group_write_in_test(true);
    let _inactive = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    assert_eq!(append(&store, 1, "first", 1), 1);
    assert_eq!(append(&store, 1, "second", 2), 2);

    let (arrive, parked) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let flushing = store.clone();
    let worker = std::thread::spawn(move || {
        BEFORE_INDEX_BATCH_WRITE.with(|slot| *slot.borrow_mut() = Some((arrive, proceed)));
        WRITE_UNDER_THE_LOCK.with(|cell| cell.set(plant));
        if fail {
            FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(40)));
        }
        flushing.capture_checkpoint_relocations(1, 0, |_| {})
    });
    parked.recv_timeout(Duration::from_secs(5)).expect("the flush reached its write");

    let writing = store.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let _group = group_write_in_test(true);
        let _inactive = flusher_in_test(false);
        done_tx
            .send(writing.append_delta(1, vec![item(1, "third")], Vec::new(), Some(3), None, false, false))
            .ok()
    });
    let reading = store.clone();
    let (read_tx, read_rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        read_tx
            .send(reading.read_delta_records(1, 0).map(|rows| rows.into_iter().map(|row| row.sequence).collect::<Vec<_>>()))
            .ok()
    });
    let waited = if plant { Duration::from_secs(1) } else { Duration::from_secs(3) };
    let early_write = done_rx.recv_timeout(waited);
    let early_read = read_rx.recv_timeout(Duration::from_millis(500));
    let outcome = ParkedAtTheWrite {
        writer_finished_early: early_write.is_ok(),
        reader_finished_early: early_read.is_ok(),
    };
    resume.send(()).unwrap();
    let flushed = worker.join().unwrap();
    assert_eq!(flushed.is_err(), fail, "only the planted write fault fails the flush");
    writer.join().unwrap();
    reader.join().unwrap();
    let third = match early_write {
        Ok(result) => result,
        Err(_) => done_rx.recv().expect("the writer finishes once the flush is released"),
    };
    assert_eq!(third.expect("the append is accepted"), 3);
    let seen = match early_read {
        Ok(rows) => rows,
        Err(_) => read_rx.recv().expect("the reader finishes once the flush is released"),
    };
    // A reader that arrived while a batch was in flight waited for it, then wrote what was queued:
    // it sees every record. A failed write was cut back and retried whole before anything newer.
    let seen = seen.expect("the read succeeds");
    if plant {
        // Which of the two blocked threads gets the lock first is not fixed here.
        assert!([vec![1, 2], vec![1, 2, 3]].contains(&seen), "{seen:?}");
    } else {
        assert_eq!(seen, [1, 2, 3]);
    }
    let sequences = |store: &LocalIndexLogStore| {
        store.read_delta_records(1, 0).unwrap().into_iter().map(|row| row.sequence).collect::<Vec<_>>()
    };
    assert_eq!(sequences(&store), [1, 2, 3]);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(sequences(&reopened), [1, 2, 3], "after a reopen");
    outcome
}

/// rust-internal: neither a writer nor the lock waits for a flush's file write; a reader waits for it
#[test]
fn a_flush_writes_without_the_stream_lock_and_a_reader_waits_for_the_batch_in_flight() {
    let seen = parked_at_the_write(false, false);
    assert!(seen.writer_finished_early, "a writer waited for a flush's file write");
    assert!(!seen.reader_finished_early, "a reader did not wait for the batch in flight");
}

/// rust-internal: the instrument above can see a flush that writes under the lock
#[test]
fn a_flush_that_writes_under_the_lock_holds_a_writer_back() {
    let seen = parked_at_the_write(true, false);
    assert!(!seen.writer_finished_early, "the planted flush did not hold the lock; the test above proves nothing");
}

/// rust-internal: a write that fails outside the lock is cut back and retried whole before a record
/// queued meanwhile
#[test]
fn a_write_that_fails_outside_the_lock_is_retried_whole_before_a_record_queued_meanwhile() {
    let seen = parked_at_the_write(false, true);
    assert!(seen.writer_finished_early, "a writer waited for a flush's file write");
}

fn disk_sequences(store: &LocalIndexLogStore) -> Vec<u64> {
    store.read_delta_records(1, 0).unwrap().into_iter().map(|row| row.sequence).collect()
}

/// rust-internal: a kill inside the unlocked write leaves a partial frame; the reader cuts it
#[test]
fn a_partial_frame_at_the_tail_after_a_kill_inside_the_write_is_cut_and_appends_continue() {
    let _group = group_write_in_test(true);
    let _inactive = flusher_in_test(false);
    // The bytes a third record would have written, from a twin store that wrote all three.
    let other = tempfile::tempdir().unwrap();
    let twin = LocalIndexLogStore::new(other.path());
    for (index, key) in ["first", "second", "third"].into_iter().enumerate() {
        append(&twin, 1, key, index as u64 + 1);
    }
    assert_eq!(disk_sequences(&twin), [1, 2, 3]);
    let twin_bytes = fs::read(active_index_log(other.path(), 1).0).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    append(&store, 1, "first", 1);
    append(&store, 1, "second", 2);
    assert_eq!(disk_sequences(&store), [1, 2]);
    let piece = active_index_log(dir.path(), 1).0;
    let whole = fs::metadata(&piece).unwrap().len() as usize;
    drop(store);

    // The write was killed part-way: half of the third frame reached the file, nothing cut it back.
    let third = &twin_bytes[whole..];
    assert!(third.len() > 8, "the third frame must be long enough to tear");
    let mut file = fs::OpenOptions::new().append(true).open(&piece).unwrap();
    file.write_all(&third[..third.len() / 2]).unwrap();
    drop(file);

    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(disk_sequences(&reopened), [1, 2], "the earlier records survive and the torn frame is cut");
    assert_eq!(append(&reopened, 1, "third", 3), 3, "numbering continues after the last whole record");
    assert_eq!(disk_sequences(&reopened), [1, 2, 3]);
    drop(reopened);
    let again = LocalIndexLogStore::new(dir.path());
    assert_eq!(disk_sequences(&again), [1, 2, 3], "a later append survives a reopen");
}

/// rust-internal: a commit that returns covers every record queued before it was called
#[test]
fn a_commit_returns_only_after_the_batch_in_flight_is_on_disk() {
    use std::sync::mpsc;
    use std::time::Duration;

    let _group = group_write_in_test(true);
    let _inactive = flusher_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    assert_eq!(append(&store, 1, "first", 1), 1);
    assert_eq!(append(&store, 1, "second", 2), 2);

    let (arrive, parked) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let flushing = store.clone();
    let worker = std::thread::spawn(move || {
        BEFORE_INDEX_BATCH_WRITE.with(|slot| *slot.borrow_mut() = Some((arrive, proceed)));
        flushing.capture_checkpoint_relocations(1, 0, |_| {})
    });
    parked.recv_timeout(Duration::from_secs(5)).expect("the flush reached its write");
    // A record queued while the first batch is in flight, then a commit that covers it.
    assert_eq!(append(&store, 1, "third", 3), 3);
    let committing = store.clone();
    let (done, finished) = mpsc::channel();
    let committer = std::thread::spawn(move || done.send(committing.commit_queued(1)).ok());
    assert!(
        finished.recv_timeout(Duration::from_millis(500)).is_err(),
        "a commit returned while the batch in flight was not on disk"
    );
    resume.send(()).unwrap();
    assert!(worker.join().unwrap().is_ok());
    committer.join().unwrap();
    finished
        .recv_timeout(Duration::from_secs(5))
        .expect("the commit returns once the batches are written")
        .expect("the commit succeeds");
    // Everything queued before the commit is in the file: a second store reads it from disk.
    let on_disk = LocalIndexLogStore::new(dir.path());
    assert_eq!(disk_sequences(&on_disk), [1, 2, 3]);
}
