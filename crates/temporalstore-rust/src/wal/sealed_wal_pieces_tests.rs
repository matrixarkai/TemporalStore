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
