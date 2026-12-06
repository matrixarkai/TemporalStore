// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A NON-COMPLETING CAPTURE RETAINS ITS LOG SOURCES; A COMPLETING DUMP WRITES PAGES.
//!
//! A portable capture writes no block for a string: the image it
//! captures names the value's log address, and the value's registration keeps the log's retention
//! floor at its record. The log-piece relocation is what moves it into a slab. So the floor must
//! hold through a dump and a reclaim, and every key must read back after a reopen -- first while
//! the values are still in the log, then again after the relocation has moved them out and a
//! second dump and reclaim have freed the log behind them.
//!
//! The plant `FLOOR_IGNORES_REGISTRATIONS` makes the reclaim floor forget the registrations, so the
//! reclaim may truncate the only copy of a value the dump left in the log; the reopen must then lose
//! keys, or this test cannot see the floor at all.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 48;

struct ResetPageSyncHook;
impl Drop for ResetPageSyncHook {
    fn drop(&mut self) {
        super::super::bucket_dump_manifest_methods::BEFORE_DUMP_STRING_PAGE_SYNC.with(|cell| {
            cell.borrow_mut().take();
        });
    }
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
        table_name: "strings-stay".to_string(),
        shard_uri: "local://strings-stay/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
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
    // Exercise retained-source safety independently of the completing Dump page-writing path.
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
    engine.apply_storage_wal_reclaim(plan).wal_records_removed
}

#[test]
fn completing_dump_writes_string_pages_and_reopens_after_reclaim() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        write_all(&engine);
        assert_eq!(engine.wal_resident_block_count(1), KEYS);
        let before = engine.block_store.stats().bytes_written;
        engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
        assert_eq!(engine.wal_resident_block_count(1), 0);
        let written = engine.block_store.stats().bytes_written;
        assert!(written > before, "the dump wrote no physical String pages");
        assert!(lost(&engine).is_empty());
        engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
        assert_eq!(engine.block_store.stats().bytes_written, written,
            "an unchanged physical String was rewritten");
        let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
        assert!(engine.apply_storage_wal_reclaim(plan).wal_records_removed > 0,
            "the completed physical image released no source records");
    }
    assert!(lost(&open(dir.path())).is_empty(), "physical String pages did not reopen exactly");
}

#[test]
fn completing_dump_moves_only_its_selected_string_buckets() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        write_all(&engine);
        let selected = engine.routing_bucket_for_key(1, &key(0));
        let expected = (0..KEYS).filter(|item|
            engine.routing_bucket_for_key(1, &key(*item)) == selected).count();
        assert!(expected > 0 && expected < KEYS);
        let stays_resident: Vec<_> = (0..KEYS).map(|item|
            engine.routing_bucket_for_key(1, &key(item)) != selected).collect();
        engine.create_bucket_dump_manifest_and_clear(1, [selected], true).unwrap();
        assert_eq!(engine.wal_resident_block_count(1), KEYS - expected);
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            for item in 0..KEYS {
                let address = state.string_address(&key(item)).unwrap();
                let resident = crate::wal_record::is_wal_resident(address.block_slab_id());
                assert_eq!(resident, stays_resident[item]);
            }
        });
        assert!(lost(&engine).is_empty());
        let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
        engine.apply_storage_wal_reclaim(plan);
    }
    assert!(lost(&open(dir.path())).is_empty(), "selected or retained String values did not reopen");
}

#[test]
fn failed_page_barrier_leaves_string_addresses_and_sources_unchanged() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = std::sync::Arc::new(open(dir.path()));
        write_all(&engine);
        engine.flush_shard_index(1);
        let before = engine.block_store.stats().bytes_written;
        let addresses = engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            (0..KEYS).map(|item| state.string_address(&key(item)).unwrap()).collect::<Vec<_>>()
        });
        let _reset = ResetPageSyncHook;
        let captured = engine.clone();
        let observed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let entered = observed.clone();
        super::super::bucket_dump_manifest_methods::BEFORE_DUMP_STRING_PAGE_SYNC.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                assert!(captured.block_store.stats().bytes_written > before);
                assert_eq!(captured.wal_resident_block_count(1), KEYS);
                captured.shards.with_state(1, |state| {
                    let state = state.unwrap();
                    for item in 0..KEYS {
                        assert_eq!(state.string_address(&key(item)).as_ref(), Some(&addresses[item]));
                    }
                });
                entered.store(true, std::sync::atomic::Ordering::SeqCst);
                Err(Status::error("test_page_barrier_failed", "injected page barrier failure"))
            }));
        });
        let error = engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true)
            .err().expect("the injected page barrier succeeded");
        assert_eq!(error.message, "injected page barrier failure");
        assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(engine.wal_resident_block_count(1), KEYS);
        assert!(lost(&engine).is_empty());
    }
    assert!(lost(&open(dir.path())).is_empty(), "failed page barrier lost original sources");
}

#[test]
fn post_copy_overwrite_and_delete_win_before_page_installation() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let check = |engine: &TemporalEngine| {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: key(0) },
        });
        assert!(matches!(response.response,
            CommandResponse::Bytes { value: Some(ref bytes) } if bytes == b"newer-than-prepared-page"));
        let response = engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: key(1) },
        });
        assert!(matches!(response.response, CommandResponse::Bytes { value: None }));
        assert_eq!(lost(engine), vec![key(0), key(1)]);
    };
    {
        let engine = std::sync::Arc::new(open(dir.path()));
        write_all(&engine);
        let captured = engine.clone();
        let _reset = ResetPageSyncHook;
        let observed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let entered = observed.clone();
        super::super::bucket_dump_manifest_methods::BEFORE_DUMP_STRING_PAGE_SYNC.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                assert_eq!(captured.wal_resident_block_count(1), KEYS,
                    "a page address became visible before the page barrier");
                for command in [
                    Command::StringSet { key: key(0), value: b"newer-than-prepared-page".to_vec() },
                    Command::CommonDelete { key: key(1) },
                ] {
                    let response = captured.execute(ExecuteRequest { shard_id: 1, command });
                    assert!(response.status.ok, "{:?}", response.status);
                }
                entered.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }));
        });
        engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
        assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
        check(&engine);
        let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
        engine.apply_storage_wal_reclaim(plan);
    }
    check(&open(dir.path()));
}

#[test]
fn torn_operation_log_commit_cannot_install_prepared_string_pages() {
    let _on = crate::engine::value_once_in_test(true);
    crate::wal::with_group_write_config_for_test(true, usize::MAX, || {
        struct ResetTornWrite;
        impl Drop for ResetTornWrite {
            fn drop(&mut self) {
                crate::wal::set_torn_batch_write(-1);
            }
        }
        let _torn = ResetTornWrite;
        let _hook = ResetPageSyncHook;
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = open(dir.path());
            engine.wal_store.disable_background_flush_for_test();
            assert!(engine.set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            }).ok);
            write_all(&engine);
            let stats = engine.wal_store.stats_without_rescan(1);
            assert!(stats.last_flushed_sequence < stats.last_sequence,
                "the operation log was already durable");
            assert_eq!(engine.wal_resident_block_count(1), KEYS);
            let before = engine.block_store.stats().bytes_written;
            super::super::bucket_dump_manifest_methods::BEFORE_DUMP_STRING_PAGE_SYNC.with(|cell| {
                *cell.borrow_mut() = Some(Box::new(|| {
                    crate::wal::set_torn_batch_write(2);
                    Ok(())
                }));
            });
            let error = engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true)
                .err().expect("a torn operation-log commit installed pages");
            assert_eq!(error.code, "slot_dump_failed");
            assert!(error.message.contains("wal barrier failed before dump publication"));
            assert_eq!(crate::wal::TORN_BATCH_WRITE_BYTES.load(std::sync::atomic::Ordering::SeqCst), -1,
                "the actual WAL write fault was not consumed");
            assert!(engine.block_store.stats().bytes_written > before);
            assert_eq!(engine.wal_resident_block_count(1), KEYS,
                "prepared pages were installed before both streams committed");
            assert!(lost(&engine).is_empty());
            crate::wal::set_torn_batch_write(-1);
            engine.wal_store.flush(1).unwrap();
            engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
            assert_eq!(engine.wal_resident_block_count(1), 0);
            assert!(lost(&engine).is_empty());
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            engine.apply_storage_wal_reclaim(plan);
        }
        assert!(lost(&open(dir.path())).is_empty(), "retry after torn WAL commit did not reopen");
    });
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
    let reopened = open(dir.path());
    lost(&reopened)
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
            crate::wal::DEAD_PIECE_DROP_IGNORES_LIVE.with(|cell| cell.set(plant));
            dump_and_reclaim(&engine);
            crate::wal::DEAD_PIECE_DROP_IGNORES_LIVE.with(|cell| cell.set(false));
            if !plant {
                assert_eq!(engine.wal_resident_block_count(1), KEYS, "the dump moved strings out of the log");
            }
        }
        let reopened = open(dir.path());
        lost(&reopened)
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
