// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE PERIODIC PASS DROPS ONLY WHOLE SEALED PIECES AND NEVER REWRITES THE ACTIVE ONE.
//!
//! `gc_whole_sealed_pieces_before_sequence` unlinks the covered sealed pieces oldest first,
//! stops at the first piece that still holds a record at or above the retain point and at the
//! per-pass piece cap, and leaves the active piece exactly as it is: no scan, no copy, no rename,
//! so the roll epoch does not move.
//!
//!   1. A capped pass drops at most the cap; the rest go on later passes, and nothing at or above
//!      the retain point is ever dropped.
//!   2. The active piece is untouched: same bytes, same epoch.
//!   3. Reopen after the passes: the log opens, and replay can start right after the retain point.
//!
//! Planted faults (each turns a test red): ignore the per-pass cap; fall through to the full pass
//! (which rewrites the active piece and moves the epoch).

use super::*;

const SHARD: ShardId = 7;

fn append(store: &LocalWriteAheadLogStore, index: u64) -> u64 {
    store
        .append_with_sync(
            SHARD,
            Command::StringSet { key: format!("w-{index:05}"), value: vec![b'v'; 256] },
            true,
        )
        .unwrap()
        .sequence
}

/// A log of many small sealed pieces plus an active one. Returns the store and the last sequence.
fn rolled_log(root: &std::path::Path) -> (LocalWriteAheadLogStore, u64) {
    // Small pieces so the records make many of them. 400 records made only 6 pieces at this roll
    // size (measured; the capped test needs 8), so the count is sized well over that.
    set_wal_segment_bytes_for_test(Some(4 * 1024));
    let store = LocalWriteAheadLogStore::new(root);
    let mut last = 0;
    for index in 0..2_000 {
        last = append(&store, index);
    }
    (store, last)
}

/// Every sequence the log can replay from the record AFTER `after`, in order.
fn replayed_from(store: &LocalWriteAheadLogStore, after: u64) -> Vec<u64> {
    let mut from = store.replay_start_after_sequence(SHARD, after).unwrap();
    let mut verify_tail = true;
    let mut sequences = Vec::new();
    loop {
        let (window, more, next) = store.scan_decoded_window(SHARD, from, 1 << 20, verify_tail).unwrap();
        verify_tail = false;
        sequences.extend(window.into_iter().map(|(_, record)| record.sequence));
        if !more {
            break;
        }
        from = next;
    }
    sequences
}

/// Nothing at or above the retain point was dropped: replay from just below it yields exactly
/// `retain..=last`, with no gap.
fn assert_every_record_from(store: &LocalWriteAheadLogStore, retain: u64, last: u64, when: &str) {
    let replayed = replayed_from(store, retain.saturating_sub(1));
    let expected: Vec<u64> = (retain..=last).collect();
    let tail = &replayed[replayed.len().saturating_sub(expected.len())..];
    assert_eq!(tail.first().copied(), Some(retain), "{when}: replay does not start at the retain point");
    assert_eq!(tail, &expected[..], "{when}: a record at or above the retain point is missing");
}

fn pieces(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    wal_segment_paths(root, SHARD).into_iter().filter(|path| path.exists()).collect()
}

fn active_bytes(root: &std::path::Path) -> u64 {
    std::fs::metadata(write_ahead_log_path(root, SHARD)).map(|meta| meta.len()).unwrap_or(0)
}

#[test]
fn a_capped_pass_drops_at_most_the_cap_and_later_passes_take_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let (store, last) = rolled_log(dir.path());
    let before = pieces(dir.path()).len();
    assert!(before >= 8, "the fixture made only {before} pieces");
    // Retain from the middle: about half the sealed pieces are wholly below it.
    let retain = last / 2;
    let anchor = DurableIndexAnchor::proven_durable_through(SHARD, last);
    set_wal_reclaim_max_segments_for_test(Some(2));
    let mut total = 0usize;
    let mut passes = 0;
    loop {
        passes += 1;
        assert!(passes < 1_000, "the passes never stopped dropping");
        let report = store.gc_whole_sealed_pieces_before_sequence(SHARD, retain, &anchor).unwrap();
        assert!(report.dropped_segments <= 2, "pass {passes} dropped {} pieces against a cap of 2", report.dropped_segments);
        assert_eq!(report.records_removed, 0, "a whole-pieces pass removed records from the active piece");
        if report.dropped_segments == 0 {
            break;
        }
        total += report.dropped_segments;
    }
    set_wal_reclaim_max_segments_for_test(None);
    assert!(total >= 2, "nothing was dropped, so the cap proves nothing (total {total})");
    assert!(passes > 2, "the cap of 2 was never reached, so later passes prove nothing ({passes} passes, {total} pieces)");
    assert_every_record_from(&store, retain, last, "after capped passes");
    assert!(pieces(dir.path()).len() < before);
    set_wal_segment_bytes_for_test(None);
}

#[test]
fn a_whole_pieces_pass_never_rewrites_the_active_piece() {
    let dir = tempfile::tempdir().unwrap();
    let (store, last) = rolled_log(dir.path());
    let anchor = DurableIndexAnchor::proven_durable_through(SHARD, last);
    let epoch_before = store.gc_epoch_for_test(SHARD);
    let active_before = active_bytes(dir.path());
    // Retain past EVERYTHING: the full pass would rewrite the active piece to almost nothing.
    let report = store.gc_whole_sealed_pieces_before_sequence(SHARD, last + 1, &anchor).unwrap();
    assert!(report.dropped_segments > 0, "no sealed piece was dropped: {report:?}");
    assert_eq!(store.gc_epoch_for_test(SHARD), epoch_before, "the active piece was rewritten (epoch moved)");
    assert_eq!(active_bytes(dir.path()), active_before, "the active piece changed size");
    assert_eq!(report.bytes_copied, 0, "a whole-pieces pass copied survivors");
    set_wal_segment_bytes_for_test(None);
}

#[test]
fn the_log_reopens_after_whole_pieces_passes() {
    let dir = tempfile::tempdir().unwrap();
    let (store, last) = rolled_log(dir.path());
    let retain = last / 2;
    let anchor = DurableIndexAnchor::proven_durable_through(SHARD, last);
    while store
        .gc_whole_sealed_pieces_before_sequence(SHARD, retain, &anchor)
        .unwrap()
        .dropped_segments
        > 0
    {}
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(dir.path());
    assert_every_record_from(&reopened, retain, last, "after a reopen");
    // The log keeps appending where it left off.
    let next = append(&reopened, 10_000);
    assert!(next > last, "a reopened log restarted its sequence: {next} <= {last}");
    set_wal_segment_bytes_for_test(None);
}

/// THE IDLE CHECK AGREES WITH THE PASS. For a sweep of retain points across the log,
/// `oldest_sealed_piece_is_covered` answers before a whole-sealed-pieces pass runs, and the pass
/// then drops at least one piece exactly when the answer was `true`. A check that said `false`
/// where the pass would drop would let the maintenance tick skip a round with work; one that said
/// `true` where it would not would run a pass for nothing. Each retain point gets a fresh log so
/// earlier passes do not change the question.
#[test]
fn the_covered_check_agrees_with_what_a_pass_drops() {
    let mut checked = (0, 0);
    for retain_step in [1u64, 2, 5, 17, 60, 140, 260, 399, 401] {
        let dir = tempfile::tempdir().unwrap();
        let (store, last) = rolled_log(dir.path());
        assert!(pieces(dir.path()).len() > 3, "CONTROL: the fixture must seal several pieces");
        let retain = retain_step.min(last + 1);
        let said = store.oldest_sealed_piece_is_covered(SHARD, retain);
        let anchor = DurableIndexAnchor::proven_durable_through(SHARD, last);
        let before = pieces(dir.path()).len();
        store.gc_whole_sealed_pieces_before_sequence(SHARD, retain, &anchor).unwrap();
        let dropped = pieces(dir.path()).len() < before;
        assert_eq!(said, dropped, "retain {retain}: the check said {said}, the pass dropped {dropped}");
        if said { checked.0 += 1 } else { checked.1 += 1 }
    }
    assert!(checked.0 > 0 && checked.1 > 0, "CONTROL: the sweep must cover both answers: {checked:?}");
    set_wal_segment_bytes_for_test(None);
}
