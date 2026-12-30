// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE OLDEST LOG PIECE MOVES ITS LIVE VALUES INTO SLABS, AND THEN GOES WHOLE.
//!
//! A string written once keeps its value in its log record, so the piece holding it is read for as
//! long as the key lives. Moving the piece's live values into slabs (written, then re-pointed under
//! the shard lock, as the dump's mover does) must:
//!
//!   1. take the piece's live count and live bytes to 0, while every other piece keeps its own;
//!   2. leave every key reading its value, before and after a restart;
//!   3. once the dumps record the new addresses, let the log drop the piece whole.
//!
//! The planted switch `TS_PLANT_RELOCATION_SKIPS_REPOINT` retires the registrations without
//! re-pointing the addresses. The floor then passes a piece the index still reads from, the piece
//! is dropped, and the restart must lose keys.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 600;
const LAST_BUCKET: u32 = 63;
const SEGMENT_BYTES: u64 = 8 * 1024;

fn key_at(item: usize) -> String {
    format!("relockey-{item:05}")
}

fn value_for(item: usize) -> Vec<u8> {
    format!("value-{item:05}-{}", "x".repeat(96)).into_bytes()
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "wal-reloc".to_string(),
        shard_uri: "local://wal-reloc/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn missing(engine: &TemporalEngine) -> Vec<usize> {
    engine.cache().invalidate_shard(1).unwrap();
    (0..KEYS)
        .filter(|item| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key_at(*item) },
            });
            !matches!(&response.response,
                CommandResponse::Bytes { value: Some(bytes) } if *bytes == value_for(*item))
        })
        .collect()
}

struct SegmentSize;

impl Drop for SegmentSize {
    fn drop(&mut self) {
        crate::wal::set_wal_segment_bytes_for_test(None);
    }
}

#[test]
fn the_oldest_wal_piece_moves_its_live_values_into_slabs_and_then_goes_whole() {
    let _on = crate::engine::value_once_in_test(true);
    let _size = SegmentSize;
    crate::wal::set_wal_segment_bytes_for_test(Some(SEGMENT_BYTES));
    let dir = tempfile::tempdir().unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let engine = &runtime.inner.engine;
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: key_at(item), value: value_for(item) },
        });
        assert!(response.status.ok, "write {item}: {:?}", response.status);
    }
    engine.write_ahead_log_store().flush(1).unwrap();

    // NON-VACUITY: the values are log-resident and the fill sealed several pieces, the oldest of
    // them holding live values.
    assert!(engine.synthetic_address_count_for_test(1) > 0, "values are not log-resident");
    let before = engine.write_ahead_log_store().sealed_wal_piece_live(1);
    assert!(before.len() >= 2, "the fill sealed {} pieces; the fixture needs several", before.len());
    let oldest = before[0];
    assert!(oldest.values > 0 && oldest.bytes > 0, "the oldest piece holds no live value: {oldest:?}");

    // 1. MOVE: the oldest piece goes to 0, and every other piece keeps what it had.
    let moved = engine.relocate_wal_piece_values(1, oldest.piece.first_sequence, oldest.piece.last_sequence);
    assert_eq!(moved as u64, oldest.values, "moved {moved} values of the {} the piece held", oldest.values);
    let after = engine.write_ahead_log_store().sealed_wal_piece_live(1);
    assert_eq!(after[0].piece, oldest.piece, "the oldest piece changed under the move");
    assert_eq!((after[0].values, after[0].bytes), (0, 0), "the oldest piece still holds live values: {:?}", after[0]);
    for (was, now) in before.iter().zip(&after).skip(1) {
        assert_eq!(was, now, "a piece the move did not touch changed");
    }

    // 2. READ while running.
    let gone = missing(engine);
    assert!(gone.is_empty(), "{} keys wrong or missing after the move, first {:?}", gone.len(), &gone[..gone.len().min(5)]);

    // 3. DUMP, then let the log drop what the floor has passed.
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        max_dump_buckets_per_round: (LAST_BUCKET as usize) + 1,
        ..StorageManagerOptions::default()
    };
    for _ in 0..4 {
        runtime.run_storage_manager_once(1, options.clone());
        engine.flush_shard_index(1);
    }
    let remaining = engine.write_ahead_log_store().sealed_wal_pieces(1);
    assert!(
        remaining.iter().all(|piece| piece.base != oldest.piece.base),
        "the oldest piece {:?} is still on disk after its values moved and the dumps ran; floor {:?}, dump {:?}, pieces {:?}",
        oldest.piece,
        engine.write_ahead_log_store().block_retention_floor(1),
        engine.storage_dump_wal_sequence(1),
        remaining.iter().map(|piece| piece.base).collect::<Vec<_>>(),
    );
    let gone = missing(engine);
    assert!(gone.is_empty(), "{} keys wrong or missing after the piece was dropped, first {:?}", gone.len(), &gone[..gone.len().min(5)]);

    // RESTART: every key reads its value.
    drop(runtime);
    let reopened = open(dir.path());
    let gone = missing(&reopened);
    assert!(gone.is_empty(), "{} keys wrong or missing after the restart, first {:?}", gone.len(), &gone[..gone.len().min(5)]);
}

/// THE PIECE'S MOVE IS A BOUNDED STEP. With a cap of one value, or of one byte (the step stops after
/// the value that reaches the byte cap), every step moves exactly one value, the steps together move
/// every live value the piece held, and only the last step reports the piece complete. Every key
/// still reads its value afterwards.
#[test]
fn the_oldest_wal_piece_moves_in_bounded_steps() {
    let _on = crate::engine::value_once_in_test(true);
    let _size = SegmentSize;
    crate::wal::set_wal_segment_bytes_for_test(Some(SEGMENT_BYTES));
    for (max_values, max_bytes) in [(1_usize, u64::MAX), (usize::MAX, 1_u64)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        for item in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: key_at(item), value: value_for(item) },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        let oldest = engine.write_ahead_log_store().sealed_wal_piece_live(1)[0];
        assert!(oldest.values >= 2, "CONTROL: the oldest piece holds {} live values; a split needs two", oldest.values);
        let mut steps = Vec::new();
        loop {
            let (moved, complete) = engine.relocate_wal_piece_values_bounded(
                1,
                oldest.piece.first_sequence,
                oldest.piece.last_sequence,
                max_values,
                max_bytes,
            );
            steps.push((moved, complete));
            if complete {
                break;
            }
            assert!(steps.len() as u64 <= oldest.values + 1, "the move never completed: {steps:?}");
        }
        assert!(steps.iter().all(|(moved, _)| *moved == 1), "a step moved other than one value: {steps:?}");
        assert_eq!(steps.len() as u64, oldest.values, "the steps did not move the piece's values: {steps:?}");
        let after = engine.write_ahead_log_store().sealed_wal_piece_live(1);
        let same = after.iter().find(|live| live.piece == oldest.piece).expect("the piece is still listed");
        assert_eq!((same.values, same.bytes), (0, 0), "values are still registered against the piece: {same:?}");
        let gone = missing(&engine);
        assert!(gone.is_empty(), "{} keys wrong or missing after the bounded move", gone.len());
    }
}

#[test]
fn matrixobject_wal_piece_selection_leaves_an_overwrite_in_its_new_record() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    struct Reset(SharedRoots);
    impl Drop for Reset {
        fn drop(&mut self) {
            stop_shared_roots(&self.0);
        }
    }
    let _on = crate::engine::value_once_in_test(true);
    let _size = SegmentSize;
    crate::wal::set_wal_segment_bytes_for_test(Some(SEGMENT_BYTES));
    let dir = tempfile::tempdir().unwrap();
    let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
    serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "piece-cut/").unwrap();
    let _reset = Reset(roots);
    let engine = open(dir.path());
    let wal = engine.write_ahead_log_store();
    let put = |item, value| {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: key_at(item), value },
        });
        assert!(response.status.ok, "{:?}", response.status);
    };
    for item in 0..KEYS {
        put(item, value_for(item));
    }
    wal.flush(1).unwrap();
    let oldest = wal.sealed_wal_piece_live(1)[0];
    assert!(oldest.values >= 2);
    let first = oldest.piece.first_sequence;
    let last = oldest.piece.last_sequence;
    for (count, bytes) in [(0, u64::MAX), (usize::MAX, 0)] {
        assert_eq!(engine.relocate_wal_piece_values_bounded(1, first, last, count, bytes), (0, false));
    }
    let replacement = vec![42; 112];
    let result = engine.move_piece_after_selection(1, first, last, 1, u64::MAX, || {
        put(0, replacement.clone());
        wal.flush(1).unwrap();
    });
    assert_eq!(result, (0, false));
    let suffix = wal.stats_without_rescan(1).last_sequence;
    assert!(suffix > last);
    assert_eq!(engine.relocate_wal_piece_values_bounded(1, suffix, suffix, 1, u64::MAX), (1, true));
    engine.cache().invalidate_shard(1).unwrap();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1, command: Command::StringGet { key: key_at(0) },
    });
    assert!(matches!(response.response, CommandResponse::Bytes { value: Some(bytes) } if bytes == replacement));
}

#[test]
fn matrixobject_piece_windows_bound_rows_and_reset_after_reopen() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    struct Reset(SharedRoots);
    impl Drop for Reset {
        fn drop(&mut self) { stop_shared_roots(&self.0); }
    }
    let _on = crate::engine::value_once_in_test(true);
    let _size = SegmentSize;
    crate::wal::set_wal_segment_bytes_for_test(Some(SEGMENT_BYTES));
    let dir = tempfile::tempdir().unwrap();
    let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
    serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "piece-window/").unwrap();
    let _reset = Reset(roots);
    let engine = open(dir.path());
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: key_at(item), value: value_for(item) },
        });
        assert!(response.status.ok);
    }
    let wal = engine.write_ahead_log_store();
    wal.flush(1).unwrap();
    let oldest = wal.sealed_wal_piece_live(1)[0];
    let first = oldest.piece.first_sequence;
    let last = oldest.piece.last_sequence;
    assert!(oldest.values > 1);
    let (_, examined, done, status) = engine.scan_wal_piece_strings(1, first, last, 7, 1);
    assert!(status.ok && !done);
    assert_eq!(examined, 7);
    drop(wal);
    drop(engine);
    let engine = open(dir.path());
    let mut total = 0;
    let mut examined_total = 0;
    for _ in 0..KEYS {
        let (moved, examined, done, status) = engine.scan_wal_piece_strings(1, first, last, 7, u64::MAX);
        assert!(status.ok && examined <= 7 && moved <= examined);
        total += moved;
        examined_total += examined;
        if done { break; }
        assert!(examined > 0);
    }
    assert_eq!(examined_total, KEYS);
    assert_eq!(total as u64, oldest.values);
    assert!(missing(&engine).is_empty());
}
