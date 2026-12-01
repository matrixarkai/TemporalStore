// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE SEALED PIECES OF A LOG, AS THE SPACE ACCOUNTING SEES THEM.
//!
//! `sealed_wal_pieces` lists each sealed piece's start, record range and size. The ranges must tile
//! the sealed records exactly -- each piece starts one past the previous piece's last record, so
//! none is missed and none is counted twice -- and the sizes plus the piece being written must be
//! the whole log. The
//! planted switch `TS_PLANT_SEALED_PIECE_ENDS_AT_ITS_FIRST` ends every piece at its own first record
//! and must turn this red.

use super::*;

const SHARD: ShardId = 9;

/// Puts the process-wide piece size back however the test ends.
struct PieceSize;

impl Drop for PieceSize {
    fn drop(&mut self) {
        set_wal_segment_bytes_for_test(None);
    }
}

#[test]
fn the_sealed_pieces_tile_the_sealed_records_and_their_sizes_sum_to_the_log() {
    let root = tempfile::tempdir().unwrap();
    let _size = PieceSize;
    set_wal_segment_bytes_for_test(Some(4 * 1024));
    let store = LocalWriteAheadLogStore::new(root.path());
    let mut last = 0;
    for index in 0..600u64 {
        last = store
            .append_with_sync(
                SHARD,
                Command::StringSet { key: format!("p-{index:05}"), value: vec![b'v'; 200] },
                false,
            )
            .unwrap()
            .sequence;
    }
    store.flush(SHARD).unwrap();
    let pieces = store.sealed_wal_pieces(SHARD);
    println!("{} sealed pieces over {last} records: {:?}", pieces.len(), pieces.iter().take(3).collect::<Vec<_>>());
    // NON-VACUITY: the records filled several pieces, so the tiling is checked across boundaries.
    assert!(pieces.len() >= 4, "only {} sealed pieces; the roll size did not split the log", pieces.len());

    assert_eq!(pieces[0].first_sequence, 1, "the first sealed piece does not start at the first record");
    for pair in pieces.windows(2) {
        assert!(pair[0].first_sequence <= pair[0].last_sequence, "a piece ends before it starts: {:?}", pair[0]);
        assert_eq!(pair[1].first_sequence, pair[0].last_sequence + 1,
            "the pieces do not tile the records: {:?} then {:?}", pair[0], pair[1]);
        assert!(pair[1].base > pair[0].base, "pieces out of order: {:?} then {:?}", pair[0], pair[1]);
    }
    let sealed_last = pieces.last().unwrap().last_sequence;
    assert!(sealed_last < last, "every record is in a sealed piece; the active piece should hold the newest");

    // The active piece holds the rest, starting right after the last sealed record.
    let active_first = first_wal_sequence_in(&write_ahead_log_path(root.path(), SHARD)).unwrap();
    assert_eq!(active_first, Some(sealed_last + 1), "the active piece does not start after the last sealed record");

    let sealed_bytes: u64 = pieces.iter().map(|piece| piece.bytes).sum();
    let active_bytes = std::fs::metadata(write_ahead_log_path(root.path(), SHARD)).unwrap().len();
    assert_eq!(sealed_bytes + active_bytes, wal_all_segment_bytes(root.path(), SHARD),
        "the sealed sizes plus the active piece are not the whole log");
}

/// A SEALED PIECE WITH NO LIVE VALUE GOES WHOLE, FROM THE FRONT, AND THE WALK STOPS AT THE FIRST
/// PIECE STILL IN USE.
///
/// The oldest piece holds no live value and the second holds one. Below a frontier past both, the
/// oldest goes and the second and everything after it stay; a frontier inside the oldest piece
/// takes nothing. The records left replay in order. The planted switch
/// `TS_PLANT_DEAD_PIECE_DROP_IGNORES_LIVE` drops the second piece too and must turn this red.
#[test]
fn a_sealed_piece_with_no_live_value_goes_and_the_first_piece_in_use_stops_the_walk() {
    const OWNER: usize = 1;
    let root = tempfile::tempdir().unwrap();
    let _size = PieceSize;
    set_wal_segment_bytes_for_test(Some(4 * 1024));
    let store = LocalWriteAheadLogStore::new(root.path());
    let mut last = 0;
    for index in 0..600u64 {
        last = store
            .append_with_sync(
                SHARD,
                Command::StringSet { key: format!("d-{index:05}"), value: vec![b'v'; 200] },
                false,
            )
            .unwrap()
            .sequence;
    }
    store.flush(SHARD).unwrap();
    let pieces = store.sealed_wal_pieces(SHARD);
    assert!(pieces.len() >= 4, "only {} sealed pieces", pieces.len());
    let (oldest, second) = (pieces[0], pieces[1]);
    store.replace_block_location(OWNER, SHARD, second.first_sequence, 1, 200, None);

    // A frontier inside the oldest piece takes nothing.
    let (none, _) = store.drop_sealed_pieces_with_no_live_value(SHARD, oldest.last_sequence).unwrap();
    assert_eq!(none, 0, "a piece reaching the frontier was dropped");

    let (dropped, freed) = store.drop_sealed_pieces_with_no_live_value(SHARD, last + 1).unwrap();
    let after = store.sealed_wal_pieces(SHARD);
    println!("dropped {dropped} piece(s), {freed} bytes; {} sealed pieces left", after.len());
    assert_eq!(dropped, 1, "expected only the oldest piece to go");
    assert_eq!(freed, oldest.bytes);
    assert_eq!(after.first().copied(), Some(second), "the piece in use did not stop the walk");
    assert_eq!(after.len(), pieces.len() - 1);

    // What is left still replays, from the second piece's first record to the last.
    let mut replayed = Vec::new();
    let mut from = store.replay_start_after_sequence(SHARD, 0).unwrap();
    let mut verify_tail = true;
    loop {
        let (window, more, next) = store.scan_decoded_window(SHARD, from, 1 << 20, verify_tail).unwrap();
        verify_tail = false;
        replayed.extend(window.into_iter().map(|(_, record)| record.sequence));
        if !more {
            break;
        }
        from = next;
    }
    assert_eq!(replayed, (second.first_sequence..=last).collect::<Vec<_>>());
}

/// EACH SEALED PIECE COUNTS THE LIVE VALUES REGISTERED AGAINST ITS RECORDS, and nothing else.
///
/// Values are registered on every record of the first half of the log, as a value that lives only
/// in the log is. Each piece's count must equal the registrations an independent model puts in its
/// record range; removing the registrations of the first piece must take that piece, and only that
/// piece, to 0. The planted switch `TS_PLANT_PIECE_LIVE_DROPS_LAST_RECORD` stops each range one
/// record short and must turn this red.
#[test]
fn each_sealed_piece_counts_the_live_values_registered_against_its_records() {
    const OWNER: usize = 1;
    const EXPECTED: usize = 1;
    let root = tempfile::tempdir().unwrap();
    let _size = PieceSize;
    set_wal_segment_bytes_for_test(Some(4 * 1024));
    let store = LocalWriteAheadLogStore::new(root.path());
    let mut sequences = Vec::new();
    for index in 0..600u64 {
        sequences.push(
            store
                .append_with_sync(
                    SHARD,
                    Command::StringSet { key: format!("p-{index:05}"), value: vec![b'v'; 200] },
                    false,
                )
                .unwrap()
                .sequence,
        );
    }
    store.flush(SHARD).unwrap();
    let registered: std::collections::BTreeSet<u64> =
        sequences[..sequences.len() / 2].iter().copied().collect();
    for sequence in &registered {
        store.replace_block_location(OWNER, SHARD, *sequence, EXPECTED, 200, None);
    }

    let model = |registered: &std::collections::BTreeSet<u64>, piece: &SealedWalPiece| {
        registered.range(piece.first_sequence..=piece.last_sequence).count() as u64
    };
    let counted = store.sealed_wal_piece_live_values(SHARD);
    assert!(counted.len() >= 4, "only {} sealed pieces; the roll size did not split the log", counted.len());
    // NON-VACUITY: some piece is fully registered and some holds none, so both ends are checked.
    assert!(
        counted.iter().any(|(piece, live)| *live > 0 && *live == piece.last_sequence - piece.first_sequence + 1),
        "no piece is fully registered; the boundary records are not exercised: {counted:?}",
    );
    assert!(counted.iter().any(|(_, live)| *live == 0), "every piece holds a registration: {counted:?}");
    for (piece, live) in &counted {
        assert_eq!(*live, model(&registered, piece), "piece {piece:?} counts the wrong live values");
    }

    // Moving out every value of the first piece takes it, and only it, to 0.
    let first = counted[0].0;
    let mut remaining = registered.clone();
    for sequence in registered.range(first.first_sequence..=first.last_sequence) {
        store.remove_block_location(OWNER, SHARD, *sequence, EXPECTED, 200);
        remaining.remove(sequence);
    }
    let after = store.sealed_wal_piece_live_values(SHARD);
    assert_eq!(after[0].1, 0, "the first piece still counts values after they all moved out");
    for (piece, live) in &after {
        assert_eq!(*live, model(&remaining, piece), "piece {piece:?} changed when another piece's values moved");
    }
}

/// THE SEALED BYTES ARE LISTED AGAIN WHEN THE LOG DIRECTORY CHANGES, AND NOT WHILE IT STANDS STILL.
///
/// `stats_without_rescan` runs on every maintenance tick. It keeps the sealed pieces' total from
/// its last listing for as long as the log directory's modification time is the one that total was
/// summed under. With that time set well into the past, a second call lists nothing and reports
/// what the full `stats` reports. A roll then changes the directory, and the next call must report
/// the new sealed bytes, again equal to `stats`. The plant reuses the cached total whatever the
/// directory's time says and must turn this red on the roll.
#[test]
fn the_sealed_bytes_are_listed_again_only_when_the_log_directory_changed() {
    let root = tempfile::tempdir().unwrap();
    let _size = PieceSize;
    set_wal_segment_bytes_for_test(Some(4 * 1024));
    let store = LocalWriteAheadLogStore::new(root.path());
    let append = |from: u64, to: u64| {
        for index in from..to {
            store
                .append_with_sync(
                    SHARD,
                    Command::StringSet { key: format!("c-{index:05}"), value: vec![b'v'; 200] },
                    false,
                )
                .unwrap();
        }
        store.flush(SHARD).unwrap();
    };
    let backdate = || {
        std::fs::File::open(root.path())
            .unwrap()
            .set_modified(SystemTime::now() - std::time::Duration::from_secs(60))
            .unwrap();
    };
    let listings = || WAL_SEGMENT_LISTINGS.with(std::cell::Cell::get);

    append(0, 200);
    let sealed_before = store.sealed_wal_pieces(SHARD).len();
    assert!(sealed_before >= 2, "only {sealed_before} sealed pieces; the roll size did not split the log");
    backdate();
    let filled = store.stats_without_rescan(SHARD);
    assert_eq!(filled.persistent_bytes, store.stats(SHARD).persistent_bytes,
        "the first call does not report what the full stats report");

    // A STEADY DIRECTORY IS NOT LISTED AGAIN.
    let before = listings();
    let steady = store.stats_without_rescan(SHARD);
    assert_eq!(listings() - before, 0, "a call over an unchanged directory listed the log's pieces");
    assert_eq!(steady.persistent_bytes, filled.persistent_bytes, "an unchanged log reported a different size");

    // A ROLL CHANGES THE DIRECTORY, AND THE NEXT CALL SEES THE NEW PIECES.
    append(200, 400);
    let sealed_after = store.sealed_wal_pieces(SHARD).len();
    assert!(sealed_after > sealed_before, "the second batch sealed no new piece ({sealed_before} -> {sealed_after})");
    let rolled = store.stats_without_rescan(SHARD);
    let full = store.stats(SHARD);
    assert!(full.persistent_bytes > filled.persistent_bytes, "CONTROL: the log did not grow across the roll");
    assert_eq!(rolled.persistent_bytes, full.persistent_bytes,
        "after a roll the cached sealed bytes were reused: {} reported, {} on disk",
        rolled.persistent_bytes, full.persistent_bytes);
}
