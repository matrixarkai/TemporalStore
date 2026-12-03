// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The readers honour the truncation floor, and a log with no floor reads as it always did.
//!
//! Nothing in the product raises a floor yet, so these tests write the floor file themselves and
//! open a fresh store over it: the floor is read when a shard's writer is made. A position reader
//! (`read_at_log_id`, `resolve_log_id`) and a sequence-addressed reader (`replay_start_after_sequence`
//! and every scan, which share one walk) must agree on the first live record, in the piece being
//! written and in a sealed piece.

use super::floor::{floor_path, raise_floor_unchecked, WalFloor, WAL_FLOOR_IGNORED_FOR_PLANT};
use super::*;

const SHARD: ShardId = 3;

struct SegmentPolicy(Option<u64>);

impl SegmentPolicy {
    fn set(threshold: u64) -> Self {
        Self(SEGMENT_BYTES_OVERRIDE.with(|value| value.replace(Some(threshold))))
    }
}

impl Drop for SegmentPolicy {
    fn drop(&mut self) {
        set_wal_segment_bytes_for_test(self.0);
    }
}

/// Clears the plant however the test ends.
struct Plant;

impl Plant {
    fn on() -> Self {
        WAL_FLOOR_IGNORED_FOR_PLANT.with(|plant| plant.set(true));
        Self
    }
}

impl Drop for Plant {
    fn drop(&mut self) {
        WAL_FLOOR_IGNORED_FOR_PLANT.with(|plant| plant.set(false));
    }
}

fn put(store: &LocalWriteAheadLogStore, index: usize) {
    store
        .append(
            SHARD,
            Command::StringSet { key: format!("key-{index}"), value: vec![b'v'; 64] },
        )
        .unwrap();
}

/// Every record the store holds: (log id, sequence).
fn records(store: &LocalWriteAheadLogStore) -> Vec<(u64, u64)> {
    store
        .scan(SHARD, 0, u64::MAX, u64::MAX)
        .unwrap()
        .iter()
        .map(|(log_id, line)| (*log_id, decode_wal_line(line).unwrap().sequence))
        .collect()
}

/// A log of `count` records, closed, so the floor can be written beside it and a new store opened.
fn closed_log(count: usize) -> (tempfile::TempDir, Vec<(u64, u64)>) {
    let dir = tempfile::tempdir().unwrap();
    let all = {
        let store = LocalWriteAheadLogStore::new(dir.path());
        for index in 0..count {
            put(&store, index);
        }
        records(&store)
    };
    (dir, all)
}

fn floor_at(record: (u64, u64)) -> WalFloor {
    WalFloor { log_id: record.0, first_sequence: record.1 }
}

#[test]
fn a_log_with_no_floor_reads_exactly_as_it_did() {
    let _policy = SegmentPolicy::set(0);
    let (dir, all) = closed_log(40);
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    assert!(!floor_path(dir.path(), SHARD).exists());
    assert_eq!(records(&reopened), all);
    assert_eq!(reopened.record_count(SHARD).unwrap(), all.len());
    for (log_id, _) in &all {
        assert!(reopened.resolve_log_id(SHARD, *log_id).unwrap().is_some());
        assert!(reopened.read_at_log_id(SHARD, *log_id, 4096).unwrap().is_some());
    }
}

#[test]
fn a_floor_hides_the_records_below_it_from_every_reader() {
    let _policy = SegmentPolicy::set(0);
    let (dir, all) = closed_log(40);
    let first_live = all[15];
    assert!(raise_floor_unchecked(dir.path(), SHARD, floor_at(first_live)).unwrap());
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    // A scan from the start, a count, and a windowed replay see the live records only.
    assert_eq!(records(&reopened), all[15..].to_vec());
    assert_eq!(reopened.record_count(SHARD).unwrap(), all.len() - 15);
    // A position reader below the floor is told the record is gone, as for a removed one.
    for (log_id, _) in &all[..15] {
        assert_eq!(reopened.resolve_log_id(SHARD, *log_id).unwrap(), None);
        assert_eq!(reopened.read_at_log_id(SHARD, *log_id, 4096).unwrap(), None);
        assert_eq!(reopened.read_frame_at_log_id(SHARD, *log_id).unwrap(), None);
    }
    // At and above the floor they still read.
    for (log_id, _) in &all[15..] {
        assert!(reopened.read_at_log_id(SHARD, *log_id, 4096).unwrap().is_some());
    }
    // A replay that holds nothing starts at the floor, not at the first byte of the file.
    let start = reopened.replay_start_after_sequence(SHARD, 0).unwrap();
    assert_eq!(start, ReplayPosition::at_record_start(first_live.0));
    // Appends continue past the hidden prefix and land after the live records.
    put(&reopened, 99);
    let after = records(&reopened);
    assert_eq!(after.len(), all.len() - 15 + 1);
    assert_eq!(after.first().copied(), Some(first_live));
}

#[test]
fn a_position_reader_and_a_sequence_reader_agree_on_the_first_live_record() {
    let _policy = SegmentPolicy::set(0);
    let (dir, all) = closed_log(30);
    let first_live = all[10];
    raise_floor_unchecked(dir.path(), SHARD, floor_at(first_live)).unwrap();
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    let by_scan = records(&reopened).first().copied().unwrap();
    let by_replay = reopened.replay_start_after_sequence(SHARD, 0).unwrap();
    assert_eq!(by_scan, first_live);
    assert_eq!(by_replay, ReplayPosition::at_record_start(first_live.0));
}

#[test]
fn a_floor_inside_a_sealed_piece_hides_the_same_records() {
    // Small pieces, so the floor falls in a sealed piece and the log spans several.
    let _policy = SegmentPolicy::set(4 * 1024);
    let (dir, all) = closed_log(120);
    assert!(wal_segment_paths(dir.path(), SHARD).len() > 1, "the log should span pieces");
    let first_live = all[30];
    raise_floor_unchecked(dir.path(), SHARD, floor_at(first_live)).unwrap();
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    assert_eq!(records(&reopened), all[30..].to_vec());
    assert_eq!(reopened.read_at_log_id(SHARD, all[29].0, 4096).unwrap(), None);
    assert!(reopened.read_at_log_id(SHARD, first_live.0, 4096).unwrap().is_some());
}

#[test]
fn a_lost_floor_makes_the_log_longer_and_never_shorter() {
    let _policy = SegmentPolicy::set(0);
    let (dir, all) = closed_log(40);
    raise_floor_unchecked(dir.path(), SHARD, floor_at(all[15])).unwrap();
    assert_eq!(records(&LocalWriteAheadLogStore::new(dir.path())), all[15..].to_vec());
    // The mark is lost (it is written without a barrier): every record is back, none is missing.
    std::fs::remove_file(floor_path(dir.path(), SHARD)).unwrap();
    assert_eq!(records(&LocalWriteAheadLogStore::new(dir.path())), all);
}

#[test]
fn a_reader_that_ignores_the_floor_sees_the_hidden_records_again() {
    let _policy = SegmentPolicy::set(0);
    let (dir, all) = closed_log(40);
    raise_floor_unchecked(dir.path(), SHARD, floor_at(all[15])).unwrap();
    let _plant = Plant::on();
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    // The planted fault: every reader ignores the floor, so the truncated records reappear. A
    // guard that requires them to stay hidden is red under it, and this requires exactly that.
    assert_eq!(records(&reopened), all);
    assert!(reopened.read_at_log_id(SHARD, all[0].0, 4096).unwrap().is_some());
}

#[test]
fn a_floor_inside_the_active_piece_hides_its_prefix_and_appends_continue() {
    // One piece (no rolling), so the floor falls inside the piece being written.
    let _policy = SegmentPolicy::set(0);
    let (dir, all) = closed_log(40);
    assert_eq!(wal_segment_paths(dir.path(), SHARD).len(), 1);
    let first_live = all[15];
    raise_floor_unchecked(dir.path(), SHARD, floor_at(first_live)).unwrap();
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    let before = reopened.info(SHARD).unwrap();
    // The record count and start are the floor's, and the length is the logical one: the hidden
    // prefix of the active piece is not counted.
    assert_eq!(before.records, all.len() - 15);
    assert_eq!(before.start_sequence, first_live.1);
    let physical = wal_all_segment_bytes(dir.path(), SHARD);
    assert!(before.length_bytes < physical, "the hidden prefix is subtracted");
    // Appends continue after the hidden prefix, and a reopen sees the same live records.
    put(&reopened, 100);
    put(&reopened, 101);
    let after = records(&reopened);
    assert_eq!(after.len(), all.len() - 15 + 2);
    assert_eq!(after.first().copied(), Some(first_live));
    drop(reopened);
    let again = LocalWriteAheadLogStore::new(dir.path());
    assert_eq!(records(&again), after);
    assert_eq!(again.info(SHARD).unwrap().start_sequence, first_live.1);
}

#[test]
fn the_batch_readers_agree_with_the_single_reader_about_a_hidden_record() {
    let _policy = SegmentPolicy::set(0);
    let (dir, all) = closed_log(30);
    raise_floor_unchecked(dir.path(), SHARD, floor_at(all[10])).unwrap();
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    let ids = all.iter().map(|(log_id, _)| *log_id).collect::<Vec<_>>();
    let batch = reopened.read_frames_at_log_ids(SHARD, &ids).unwrap();
    for (index, (log_id, _)) in all.iter().enumerate() {
        let single = reopened.read_frame_at_log_id(SHARD, *log_id).unwrap();
        assert_eq!(batch[index], single, "log id {log_id}");
        assert_eq!(single.is_none(), index < 10);
    }
}
