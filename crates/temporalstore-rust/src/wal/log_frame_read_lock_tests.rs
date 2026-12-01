// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A LOG VALUE READ HOLDS THE SHARD LOCK FOR THE LOOKUP AND THE OPEN, NOT FOR THE READ.
//!
//! The hook `AFTER_LOG_FRAMES_OPENED` runs after the pieces are opened and the lock is released,
//! before any byte is read. Parked there, a read must let an append on the same shard finish, and
//! a roll followed by a collection pass that unlinks and rewrites pieces must not change what the
//! read returns.

use super::*;
use std::sync::mpsc;
use std::time::Duration;

const SHARD: ShardId = 1;

/// Puts this thread's piece size back however the test ends.
struct PieceSize;

impl Drop for PieceSize {
    fn drop(&mut self) {
        set_wal_segment_bytes_for_test(None);
    }
}

fn park_reads_with(hook: impl FnOnce() + 'static) {
    AFTER_LOG_FRAMES_OPENED.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

fn hook_ran() -> bool {
    AFTER_LOG_FRAMES_OPENED.with(|slot| slot.borrow().is_none())
}

fn put(store: &LocalWriteAheadLogStore, index: u64) -> (WriteAheadLogRecord, u64) {
    store
        .append_with_sync_staged(
            SHARD,
            Command::StringSet { key: format!("k-{index:05}"), value: vec![b'v'; 200] },
            false,
            Vec::new(),
        )
        .unwrap()
}

#[test]
fn an_append_finishes_while_a_batch_read_is_parked_between_its_open_and_its_read() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(LocalWriteAheadLogStore::new(root.path()));
    let written: Vec<_> = (0..20).map(|index| put(&store, index)).collect();
    store.flush(SHARD).unwrap();

    let appender = Arc::clone(&store);
    park_reads_with(move || {
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let report = appender.append_with_sync(
                SHARD,
                Command::StringSet { key: "during-read".into(), value: b"x".to_vec() },
                false,
            );
            let _ = done.send(report.is_ok());
        });
        // A read still holding the shard lock here would keep the append waiting forever.
        let appended = finished.recv_timeout(Duration::from_secs(20));
        assert_eq!(appended, Ok(true), "an append waited on a read parked after its open");
    });
    let ids: Vec<u64> = written.iter().map(|(_, id)| *id).collect();
    let frames = store.read_frames_at_log_ids(SHARD, &ids).unwrap();
    assert!(hook_ran(), "the read never reached the point between its open and its read");
    for ((record, id), frame) in written.iter().zip(frames) {
        let frame = frame.unwrap_or_else(|| panic!("no frame at log id {id}"));
        assert_eq!(&decode_wal_line(&frame).unwrap(), record, "wrong frame at log id {id}");
    }
}

#[test]
fn a_roll_and_a_collection_pass_between_the_open_and_the_read_do_not_change_the_answer() {
    let root = tempfile::tempdir().unwrap();
    let _size = PieceSize;
    set_wal_segment_bytes_for_test(Some(4 * 1024));
    let store = Arc::new(LocalWriteAheadLogStore::new(root.path()));
    let written: Vec<_> = (0..120).map(|index| put(&store, index)).collect();
    store.flush(SHARD).unwrap();
    let sealed_before = store.sealed_wal_pieces(SHARD).len();
    // NON-VACUITY: the ids span several sealed pieces and the active one.
    assert!(sealed_before >= 4, "only {sealed_before} sealed pieces; the roll size did not split the log");

    let mutator = Arc::clone(&store);
    let last = written.last().unwrap().0.sequence;
    park_reads_with(move || {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        // More appends roll the piece the newest ids sit in; the pass then unlinks every sealed
        // piece below the retain point and rewrites the active one over its own path.
        let mut newest = last;
        for index in 1_000..1_040 {
            newest = put(&mutator, index).0.sequence;
        }
        mutator.flush(SHARD).unwrap();
        mutator.gc_before_sequence_unchecked(SHARD, newest).unwrap();
    });
    let ids: Vec<u64> = written.iter().map(|(_, id)| *id).collect();
    let frames = store.read_frames_at_log_ids(SHARD, &ids).unwrap();
    assert!(hook_ran(), "the read never reached the point between its open and its read");
    // NON-VACUITY: the pass really removed what the read had open, so a read that reopened by
    // path afterwards would find nothing.
    let gone = store.read_frames_at_log_ids(SHARD, &ids[..1]).unwrap();
    assert!(gone[0].is_none(), "the collection pass left the oldest id readable; nothing was removed");
    for ((record, id), frame) in written.iter().zip(frames) {
        let frame = frame.unwrap_or_else(|| panic!("no frame at log id {id}"));
        assert_eq!(&decode_wal_line(&frame).unwrap(), record, "wrong frame at log id {id}");
    }

    // The single-id read parks at the same point and gives the same guarantee.
    let (record, id) = put(&store, 5_000);
    store.flush(SHARD).unwrap();
    let mutator = Arc::clone(&store);
    park_reads_with(move || {
        set_wal_segment_bytes_for_test(Some(4 * 1024));
        let mut newest = 0;
        for index in 6_000..6_040 {
            newest = put(&mutator, index).0.sequence;
        }
        mutator.flush(SHARD).unwrap();
        mutator.gc_before_sequence_unchecked(SHARD, newest).unwrap();
    });
    let frame = store.read_frame_at_log_id(SHARD, id).unwrap().expect("the parked single read lost its frame");
    assert!(hook_ran(), "the single read never reached the point between its open and its read");
    assert_eq!(decode_wal_line(&frame).unwrap(), record);
}

#[test]
fn an_append_finishes_while_a_range_read_is_parked_between_its_open_and_its_read() {
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(LocalWriteAheadLogStore::new(root.path()));
    let written: Vec<_> = (0..20).map(|index| put(&store, index)).collect();
    store.flush(SHARD).unwrap();
    let expected = store.read_range(SHARD, written[0].1, u64::MAX).unwrap();
    // NON-VACUITY: the range covers every record written.
    assert!(expected.len() as u64 >= 20 * 200, "the range read returned only {} bytes", expected.len());

    let appender = Arc::clone(&store);
    park_reads_with(move || {
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let report = appender.append_with_sync(
                SHARD,
                Command::StringSet { key: "during-range".into(), value: b"x".to_vec() },
                false,
            );
            let _ = done.send(report.is_ok());
        });
        let appended = finished.recv_timeout(Duration::from_secs(20));
        assert_eq!(appended, Ok(true), "an append waited on a range read parked after its open");
    });
    let got = store.read_range(SHARD, written[0].1, expected.len() as u64).unwrap();
    assert!(hook_ran(), "the range read never reached the point between its open and its read");
    assert_eq!(got, expected, "the parked range read returned different bytes");
}
