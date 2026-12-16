// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DUMP LEAVES A LOG-RESIDENT STRING IN THE LOG, AND EVERY KEY STILL REOPENS.
//!
//! A string is one value overwritten whole, so the dump writes no block for it: the image it
//! captures names the value's log address, and the value's registration keeps the log's retention
//! floor at its record. The log-piece relocation is what moves it into a slab. So the floor must
//! hold through a dump and a reclaim, and every key must read back after a reopen -- first while
//! the values are still in the log, then again after the relocation has moved them out and a
//! second dump and reclaim have freed the log behind them.
//!
//! The floor plant drives the unchecked reclaim primitive without registration, durable-image or
//! reader floors. Forgetting only registrations leaves the independent image protection intact.
//! This deliberately unsafe arm must lose keys or refuse reload; the normal planner must preserve
//! every key, or the oracle cannot distinguish protected reclamation from loss.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 48;

fn try_open(dir: &std::path::Path) -> Option<TemporalEngine> {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "strings-stay".to_string(),
        shard_uri: "local://strings-stay/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    response.status.ok.then_some(engine)
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    try_open(dir).expect("load shard 1")
}

fn key(item: usize) -> String {
    format!("stays-{item:03}")
}

/// Each key's latest value: written once, and the first half overwritten, so the log also holds
/// superseded records the reclaim may take.
fn value(item: usize, round: usize) -> Vec<u8> {
    format!("value-{item:03}-round-{round}-{}", "s".repeat(40 + item)).into_bytes()
}

fn latest(item: usize) -> Vec<u8> {
    value(item, usize::from(item < KEYS / 2))
}

fn write_all(engine: &TemporalEngine) {
    for round in 0..2 {
        for item in 0..KEYS {
            if round == 1 && item >= KEYS / 2 {
                continue;
            }
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: key(item), value: value(item, round) },
            });
            assert!(response.status.ok, "{}: {:?}", key(item), response.status);
        }
    }
}

/// The keys that do not read back their latest value; an error counts as lost.
fn lost(engine: &TemporalEngine) -> Vec<String> {
    (0..KEYS)
        .filter(|item| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key(*item) },
            });
            !matches!(response.response, CommandResponse::Bytes { value: Some(ref value) } if *value == latest(*item))
        })
        .map(key)
        .collect()
}

fn dump_and_reclaim(engine: &TemporalEngine) -> usize {
    let plant = crate::engine::block_in_wal::FLOOR_IGNORES_REGISTRATIONS.with(|cell| cell.replace(false));
    engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
    crate::engine::block_in_wal::FLOOR_IGNORES_REGISTRATIONS.with(|cell| cell.set(plant));
    if plant {
        // The fault discards every covering root. Keep the real tail-continuity rule,
        // but bypass the planner and durable-image clamp for this counterfactual only.
        struct RestoreHeldFloors;
        impl Drop for RestoreHeldFloors {
            fn drop(&mut self) {
                crate::wal::IGNORE_HELD_SOURCE_FLOORS_FOR_TEST.with(|cell| cell.set(false));
            }
        }
        let _restore = RestoreHeldFloors;
        assert!(!crate::wal::IGNORE_HELD_SOURCE_FLOORS_FOR_TEST.with(|cell| cell.replace(true)),
            "the floor-loss plant must not nest");
        return engine.wal_store.gc_before_sequence_unchecked(1, u64::MAX)
            .expect("the planted primitive must run").records_removed;
    }
    let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
    engine.apply_storage_wal_reclaim(plan).wal_records_removed
}

fn lost_after_reopen(dir: &std::path::Path) -> Vec<String> {
    match try_open(dir) {
        Some(engine) => lost(&engine),
        None => (0..KEYS).map(key).collect(),
    }
}

/// Writes, dumps and reclaims with the floor as built or planted, then reopens. Returns the keys the
/// reopen lost.
fn run(plant: bool) -> Vec<String> {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        write_all(&engine);
        let before = engine.block_store.stats().bytes_written;
        crate::engine::block_in_wal::FLOOR_IGNORES_REGISTRATIONS.with(|cell| cell.set(plant));
        let removed = dump_and_reclaim(&engine);
        crate::engine::block_in_wal::FLOOR_IGNORES_REGISTRATIONS.with(|cell| cell.set(false));
        if !plant {
            // THE DUMP WROTE NO STRING: every key is still log-resident and no block byte was written.
            assert_eq!(engine.wal_resident_block_count(1), KEYS, "the dump moved strings out of the log");
            assert_eq!(engine.block_store.stats().bytes_written, before, "the dump wrote a block for a string");
            assert!(lost(&engine).is_empty(), "a key does not read back before the reopen");
        } else {
            // NON-VACUITY: the planted floor let the reclaim take records a value still lives in.
            assert!(removed > 0, "the planted reclaim removed nothing, so the floor was never tested");
        }
    }
    lost_after_reopen(dir.path())
}

#[test]
fn a_dump_leaves_every_string_in_the_log_and_every_key_reopens() {
    let planted = run(true);
    assert!(!planted.is_empty(), "the plant lost no key, so this test cannot see the log floor");
    let lost = run(false);
    assert!(lost.is_empty(), "the reopen lost {} key(s) the dump left in the log: {lost:?}", lost.len());
}

struct SmallPieces;
impl SmallPieces {
    fn new() -> Self {
        crate::wal::set_wal_segment_bytes_for_test(Some(1024));
        SmallPieces
    }
}
impl Drop for SmallPieces {
    fn drop(&mut self) {
        crate::wal::set_wal_segment_bytes_for_test(None);
    }
}

/// THE SECOND DOOR: the reclaim also unlinks whole sealed pieces with no live value, below a floor
/// taken WITHOUT the registration term, so it relies on the piece's own live count. With the log cut
/// into small pieces, a dump that leaves every string in the log must leave every piece that holds
/// one, and every key reopens. The plant `DEAD_PIECE_DROP_IGNORES_LIVE` (this thread's form of
/// `TS_PLANT_DEAD_PIECE_DROP_IGNORES_LIVE`) reads every piece as dead and must lose keys.
#[test]
fn a_piece_holding_a_string_the_dump_left_is_not_dropped_as_dead() {
    let run = |plant: bool| {
        let _on = crate::engine::value_once_in_test(true);
        let _pieces = SmallPieces::new();
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = open(dir.path());
            write_all(&engine);
            // NON-VACUITY: the log really is in several sealed pieces.
            assert!(engine.wal_store.sealed_wal_pieces(1).len() >= 2, "the log did not roll into sealed pieces");
            dump_and_reclaim(&engine);
            assert!(engine.wal_store.sealed_wal_piece_live_values(1).iter().any(|(_, live)| *live > 0),
                "the isolated sealed-piece pass needs a piece with a live value");
            crate::wal::DEAD_PIECE_DROP_IGNORES_LIVE.with(|cell| cell.set(plant));
            // Isolate the sealed-piece live guard from the planner's independent
            // durable-image floor. Both arms use the same supplied frontier.
            let (dropped, _) = engine.wal_store
                .drop_sealed_pieces_with_no_live_value(1, u64::MAX)
                .expect("sealed-piece liveness pass must run");
            if plant {
                assert!(dropped > 0, "the planted sealed-piece pass removed nothing");
            }
            crate::wal::DEAD_PIECE_DROP_IGNORES_LIVE.with(|cell| cell.set(false));
            if !plant {
                assert_eq!(engine.wal_resident_block_count(1), KEYS, "the dump moved strings out of the log");
            }
        }
        lost_after_reopen(dir.path())
    };
    let planted = run(true);
    assert!(!planted.is_empty(), "the plant lost no key, so this test cannot see the dead-piece drop");
    let lost = run(false);
    assert!(lost.is_empty(), "the reopen lost {} key(s) in pieces dropped as dead: {lost:?}", lost.len());
}

/// The relocation is the mover: once it has moved the values a dump left in the log, a second dump
/// captures their slab addresses, the reclaim frees the log behind them, and every key reopens.
#[test]
fn the_log_piece_relocation_moves_what_the_dump_left_and_every_key_reopens() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        write_all(&engine);
        dump_and_reclaim(&engine);
        assert_eq!(engine.wal_resident_block_count(1), KEYS, "the dump moved strings out of the log");

        let moved = engine.relocate_wal_piece_values(1, 0, u64::MAX);
        assert_eq!(moved, KEYS, "the relocation should move every value the dump left");
        assert_eq!(engine.wal_resident_block_count(1), 0, "a value is still log-resident after the relocation");
        let removed = dump_and_reclaim(&engine);
        assert!(removed > 0, "after the relocation and a dump, the reclaim freed none of the log");
        assert!(lost(&engine).is_empty(), "a key does not read back before the reopen");
    }
    let reopened = open(dir.path());
    let lost = lost(&reopened);
    assert!(lost.is_empty(), "the reopen lost {} relocated key(s): {lost:?}", lost.len());
}
