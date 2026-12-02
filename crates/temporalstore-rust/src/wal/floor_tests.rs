// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The WAL truncation floor: what it stores, what it clamps, and that a floor of none clamps
//! nothing. Stage A only -- nothing moves a shard's floor yet, so these pin the storage and the
//! clamps the readers will use, and the plant that shows a reader ignoring the floor is seen.

use super::floor::{
    floor_path, raise_floor, raise_floor_unchecked, read_floor, WalFloor, WAL_FLOOR_IGNORED_FOR_PLANT,
};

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

const FLOOR: WalFloor = WalFloor { log_id: 4_096, first_sequence: 41 };

#[test]
fn a_shard_with_no_floor_file_has_no_floor_and_clamps_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let floor = read_floor(dir.path(), 3);
    assert!(floor.is_none());
    assert_eq!(floor, WalFloor::NONE);
    // A floor of none is the identity for every reader: the log reads exactly as it did.
    for value in [0u64, 1, 41, 4_096, 1 << 40, u64::MAX] {
        assert_eq!(floor.clamp_log_id(value), value);
        assert_eq!(floor.clamp_sequence(value), value);
        assert!(!floor.hides_log_id(value));
        assert!(!floor.hides_sequence(value));
        assert_eq!(floor.hidden_prefix_bytes(value, 1_000), 0);
    }
}

#[test]
fn a_floor_round_trips_and_leaves_no_temp_file() {
    let dir = tempfile::tempdir().unwrap();
    assert!(raise_floor_unchecked(dir.path(), 3, FLOOR).unwrap());
    assert_eq!(read_floor(dir.path(), 3), FLOOR);
    assert!(floor_path(dir.path(), 3).exists());
    assert!(!dir.path().join("shard-3.wal.floor.tmp").exists());
    // Another shard is untouched.
    assert!(read_floor(dir.path(), 4).is_none());
}

#[test]
fn the_floor_never_moves_down() {
    let dir = tempfile::tempdir().unwrap();
    raise_floor_unchecked(dir.path(), 3, FLOOR).unwrap();
    let lower = WalFloor { log_id: 1_024, first_sequence: 11 };
    assert!(!raise_floor_unchecked(dir.path(), 3, lower).unwrap(), "a lower floor is not written");
    assert!(!raise_floor_unchecked(dir.path(), 3, FLOOR).unwrap(), "an equal floor is not written");
    assert_eq!(read_floor(dir.path(), 3), FLOOR);
    let higher = WalFloor { log_id: 8_192, first_sequence: 81 };
    assert!(raise_floor_unchecked(dir.path(), 3, higher).unwrap());
    assert_eq!(read_floor(dir.path(), 3), higher);
}

#[test]
fn a_floor_file_that_cannot_be_read_is_no_floor() {
    let dir = tempfile::tempdir().unwrap();
    for garbage in ["", "not a number", "12", "12 x", "12 34 56", "-1 5"] {
        std::fs::write(floor_path(dir.path(), 3), garbage).unwrap();
        // More records, never fewer: an unreadable mark hides nothing.
        assert!(read_floor(dir.path(), 3).is_none(), "{garbage:?}");
    }
    std::fs::write(floor_path(dir.path(), 3), [0xff, 0xfe, 0xfd]).unwrap();
    assert!(read_floor(dir.path(), 3).is_none());
}

#[test]
fn a_floor_clamps_a_position_reader_and_a_sequence_reader_to_the_same_record() {
    // A reader behind the floor starts at it; a reader ahead of it is untouched.
    assert_eq!(FLOOR.clamp_log_id(0), 4_096);
    assert_eq!(FLOOR.clamp_log_id(4_095), 4_096);
    assert_eq!(FLOOR.clamp_log_id(4_096), 4_096);
    assert_eq!(FLOOR.clamp_log_id(9_000), 9_000);
    assert_eq!(FLOOR.clamp_sequence(0), 41);
    assert_eq!(FLOOR.clamp_sequence(40), 41);
    assert_eq!(FLOOR.clamp_sequence(41), 41);
    assert_eq!(FLOOR.clamp_sequence(90), 90);
    // A reader below the floor is told it is behind the log: the answer a removed record gives.
    assert!(FLOOR.hides_log_id(4_095) && !FLOOR.hides_log_id(4_096));
    assert!(FLOOR.hides_sequence(40) && !FLOOR.hides_sequence(41));
}

#[test]
fn the_hidden_prefix_of_a_piece_is_what_the_floor_covers_of_it() {
    // A piece wholly at or above the floor: nothing hidden.
    assert_eq!(FLOOR.hidden_prefix_bytes(4_096, 500), 0);
    assert_eq!(FLOOR.hidden_prefix_bytes(8_000, 500), 0);
    // A piece the floor falls inside: the part below it.
    assert_eq!(FLOOR.hidden_prefix_bytes(4_000, 500), 96);
    // A piece wholly below the floor: all of it, and no more than it holds.
    assert_eq!(FLOOR.hidden_prefix_bytes(1_000, 500), 500);
}

#[test]
fn a_reader_that_ignores_the_floor_sees_the_hidden_record_again() {
    // The plant: with it on, every clamp and every hide is the identity. A guard that requires a
    // truncated record to stay hidden goes red, and this test requires exactly that.
    assert!(FLOOR.hides_log_id(100) && FLOOR.hides_sequence(5));
    let _plant = Plant::on();
    assert!(!FLOOR.hides_log_id(100), "the truncated record is visible again");
    assert!(!FLOOR.hides_sequence(5));
    assert_eq!(FLOOR.clamp_log_id(100), 100);
    assert_eq!(FLOOR.clamp_sequence(5), 5);
    assert_eq!(FLOOR.hidden_prefix_bytes(1_000, 500), 0);
}

#[test]
fn every_prefix_of_a_written_floor_reads_as_no_higher_a_floor() {
    // A rename without a data barrier can leave a truncated file. The format is plain decimal, so
    // every prefix of it parses to a floor that is lower or equal (more records), or to none.
    let dir = tempfile::tempdir().unwrap();
    let real = WalFloor { log_id: 123_456, first_sequence: 7_890 };
    let text = format!("{} {}", real.log_id, real.first_sequence);
    for cut in 0..=text.len() {
        std::fs::write(floor_path(dir.path(), 3), &text.as_bytes()[..cut]).unwrap();
        let read = read_floor(dir.path(), 3);
        assert!(
            read.log_id <= real.log_id && read.first_sequence <= real.first_sequence,
            "prefix {cut} read a higher floor: {read:?}"
        );
    }
}

#[test]
fn hiding_and_clamping_agree_below_the_floor() {
    for value in [0u64, 1, 40, 41, 4_095, 4_096, 9_000] {
        assert_eq!(FLOOR.hides_log_id(value), FLOOR.clamp_log_id(value) != value);
        assert_eq!(FLOOR.hides_sequence(value), FLOOR.clamp_sequence(value) != value);
    }
}

#[test]
fn a_raise_beyond_what_is_retained_or_dumped_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    // The floor's sequence (41) is above the retention floor (30): a record still needed would go.
    assert!(raise_floor(dir.path(), 3, FLOOR, 30, u64::MAX).is_err());
    // Or above what a dump reflects (through 39 -> 40 is the most that may go).
    assert!(raise_floor(dir.path(), 3, FLOOR, u64::MAX, 39).is_err());
    assert!(read_floor(dir.path(), 3).is_none());
    // Within both bounds it is written.
    assert!(raise_floor(dir.path(), 3, FLOOR, 41, 40).unwrap());
    // Halves that disagree (sequence falling while the position rises) are refused.
    let skewed = WalFloor { log_id: 8_192, first_sequence: 10 };
    assert!(raise_floor(dir.path(), 3, skewed, u64::MAX, u64::MAX).is_err());
    assert_eq!(read_floor(dir.path(), 3), FLOOR);
}

#[test]
fn a_stale_temp_file_is_removed_at_store_open_and_not_by_a_read() {
    let dir = tempfile::tempdir().unwrap();
    let temp = dir.path().join("shard-3.wal.floor.tmp");
    std::fs::write(&temp, "1 1").unwrap();
    // A read never touches it: a raise on another store may be between create and rename.
    assert!(read_floor(dir.path(), 3).is_none());
    assert!(temp.exists());
    super::floor::remove_stale_temp(dir.path(), 3);
    assert!(!temp.exists());
}

#[test]
fn a_higher_position_with_an_equal_sequence_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    raise_floor_unchecked(dir.path(), 3, FLOOR).unwrap();
    let same_sequence = WalFloor { log_id: FLOOR.log_id + 100, first_sequence: FLOOR.first_sequence };
    assert!(raise_floor_unchecked(dir.path(), 3, same_sequence).is_err());
    assert_eq!(read_floor(dir.path(), 3), FLOOR);
}
