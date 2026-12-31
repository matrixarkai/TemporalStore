// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DUMP MOVES EVERY KIND OF LOG-RESIDENT BLOCK, NOT ONLY STRINGS.
//!
//! On the log-carried path a container write keeps its element -- a hash field, a set or sorted-set
//! member, a list item -- in its log record. The dump's mover took only strings, so the image it
//! published named container elements by their log records, and every retained image that names a
//! record holds the log's reclaim floor at it: a container-only workload reclaimed nothing.
//!
//! Two tests. Per kind: the move writes the elements into blocks and reads stay correct, and a crash
//! that loses the moved blocks before any dump reopens with every element from the log. All kinds
//! together: a dump and a log reclaim remove records, and a reopen reads everything. The planted
//! fault `TS_PLANT_DUMP_MOVES_STRINGS_ONLY` turns the dump back to strings only and must turn the
//! reclaim test red.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 24;
const ELEMENTS: usize = 4;
const KINDS: [&str; 4] = ["hash", "set", "zset", "list"];

fn async_config() -> crate::control::Config {
    crate::control::Config { version: 2, async_storage: true, ..Default::default() }
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: 1, config: async_config() }).ok);
    engine
}

fn key(kind: &str, item: usize) -> String {
    format!("{kind}-{item:03}")
}

fn write(engine: &TemporalEngine, kind: &str) {
    for item in 0..KEYS {
        for element in 0..ELEMENTS {
            let member = format!("{kind}-{item:03}-{element}").into_bytes();
            let command = match kind {
                "hash" => Command::HashSet { key: key(kind, item), field: format!("f{element}"), value: member },
                "set" => Command::SetAdd { key: key(kind, item), member },
                "zset" => Command::ZSetAdd { key: key(kind, item), member, score: element as f64 },
                _ => Command::ListPush { key: key(kind, item), member, left: false },
            };
            let response = engine.execute(ExecuteRequest { shard_id: 1, command });
            assert!(response.status.ok, "{kind} write {item}/{element}: {:?}", response.status);
        }
    }
}

/// Every object of `kind`, read whole, in a form that does not depend on a set's iteration order.
fn read(engine: &TemporalEngine, kind: &str) -> Vec<String> {
    (0..KEYS)
        .map(|item| {
            let command = match kind {
                "hash" => Command::HashGetAll { key: key(kind, item) },
                "set" => Command::SetMembers { key: key(kind, item) },
                "zset" => Command::ZSetRange { key: key(kind, item), start: 0, stop: -1, rev: false },
                _ => Command::ListRange { key: key(kind, item), start: 0, stop: -1 },
            };
            let response = engine.execute(ExecuteRequest { shard_id: 1, command });
            assert!(response.status.ok, "{kind} read {item}: {:?}", response.status);
            match &response.response {
                CommandResponse::Members { members, .. } if kind == "set" => {
                    let mut members = members.clone();
                    members.sort();
                    format!("{members:?}")
                }
                other => format!("{other:?}"),
            }
        })
        .collect()
}

fn resident_container_keys<K: crate::engine::recorded_map::RecordedKind>(
    map: &crate::engine::recorded_map::RecordedMap<K>,
) -> std::collections::BTreeSet<String> {
    use crate::engine::recorded_map::AddressedElementMap;
    let mut keys = std::collections::BTreeSet::new();
    for (key, elements) in map.iter() {
        let mut resident = false;
        elements.visit_addresses(|address| resident |= crate::wal_record::is_wal_resident(address.block_slab_id()));
        if resident {
            keys.insert(key.to_string());
        }
    }
    keys
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn restore_tree(snapshot: &std::path::Path, live: &std::path::Path) {
    if live.exists() {
        std::fs::remove_dir_all(live).unwrap();
    }
    if snapshot.exists() {
        copy_tree(snapshot, live);
    }
}

#[test]
fn each_container_kind_moves_out_of_the_log_and_survives_a_crash_before_the_dump() {
    for (kind, filing) in KINDS.into_iter().flat_map(|kind| {
        ["confirmed", "unconfirmed", "empty", "routed_cold", "routed_warm"]
            .into_iter().map(move |filing| (kind, filing))
    }) {
        let dir = tempfile::tempdir().unwrap();
        let saved = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        write(&engine, kind);
        engine.wal_store.flush(1).unwrap();
        let expected = read(&engine, kind);
        let resident = engine.wal_resident_block_count(1);
        // NON-VACUITY: the log-carried path left elements in the log for the move to take.
        assert!(resident > 0, "{kind}: nothing is log-resident, so the move has nothing to do");
        for part in ["blocks", "cache"] {
            if dir.path().join(part).exists() {
                copy_tree(&dir.path().join(part), &saved.path().join(part));
            }
        }

        assert!(engine.wal_store.flat_append());
        let (selected, selected_rows) = engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            assert!(shard.promote_scan_done, "{kind}/{filing}: writes did not confirm filing");
            assert!(!shard.bucket_index.bucket_map.is_empty());
            match filing {
                "unconfirmed" => shard.promote_scan_done = false,
                "empty" => {
                    shard.bucket_index.bucket_map.clear();
                    shard.bucket_index.object_block_lookup.clear();
                }
                _ => {}
            }
            let range = shard.routing_range();
            let mut selected = std::collections::BTreeSet::new();
            let mut selected_rows = 0;
            if filing.starts_with("routed_") {
                let bucket = crate::engine::hashing::block_routing_bucket(&key(kind, 0), range.0, range.1);
                selected.insert(bucket);
                selected_rows = (0..KEYS).filter(|item| {
                    crate::engine::hashing::block_routing_bucket(&key(kind, *item), range.0, range.1) == bucket
                }).count();
                assert!(selected_rows > 0 && selected_rows < KEYS, "{kind}: no unselected peer rows");
                assert!(shard.bucket_index.hashes.logical_rows_are_ready_for_test(range));
                assert!(shard.bucket_index.sets.logical_rows_are_ready_for_test(range));
                assert!(shard.bucket_index.zsets.logical_rows_are_ready_for_test(range));
                assert!(shard.bucket_index.lists.logical_rows_are_ready_for_test(range));
                if filing == "routed_cold" {
                    shard.bucket_index.hashes.discard_logical_rows_for_test();
                    shard.bucket_index.sets.discard_logical_rows_for_test();
                    shard.bucket_index.zsets.discard_logical_rows_for_test();
                    shard.bucket_index.lists.discard_logical_rows_for_test();
                }
            }
            (selected, selected_rows)
        });
        crate::engine::storage_bucket_internals::reset_promote_model_map_check_counts();
        crate::engine::recorded_map::take_logical_row_selection_work();
        let retired = engine.materialize_resident_container_blocks_in_buckets(1, &selected);
        let selection_work = crate::engine::recorded_map::take_logical_row_selection_work();
        if filing.starts_with("routed_") {
            let setup = if filing == "routed_cold" { KEYS } else { 0 };
            assert_eq!(selection_work, (setup, selected_rows), "{kind}/{filing}: selection walked peer rows");
            engine.shards.with_state(1, |state| {
                let shard = state.unwrap();
                let range = shard.routing_range();
                let expected: std::collections::BTreeSet<_> = (0..KEYS).map(|item| key(kind, item)).filter(|key| {
                    !selected.contains(&crate::engine::hashing::block_routing_bucket(key, range.0, range.1))
                }).collect();
                let remaining = match kind {
                    "hash" => resident_container_keys(&shard.bucket_index.hashes),
                    "set" => resident_container_keys(&shard.bucket_index.sets),
                    "zset" => resident_container_keys(&shard.bucket_index.zsets),
                    _ => resident_container_keys(&shard.bucket_index.lists),
                };
                assert_eq!(remaining, expected, "{kind}/{filing}: moved the wrong logical keys");
            });
        }
        let (checks, rebuilds, blocks) =
            crate::engine::storage_bucket_internals::promote_model_map_check_counts();
        match filing {
            "confirmed" | "routed_cold" | "routed_warm" => assert_eq!((checks, rebuilds, blocks), (0, 0, 0),
                "{kind}: confirmed filing still enumerated model blocks"),
            "unconfirmed" => {
                assert_eq!((checks, rebuilds), (1, 0), "{kind}: unconfirmed filing bypassed validation");
                assert!(blocks > 0, "{kind}: validation visited no model blocks");
            }
            "empty" => {
                assert_eq!((checks, rebuilds), (1, 1), "{kind}: empty index was not rebuilt");
                assert!(blocks > 0, "{kind}: empty-index validation visited no model blocks");
            }
            _ => unreachable!(),
        }
        println!("{kind}: log-resident {resident}, retired {retired}, left {}", engine.wal_resident_block_count(1));
        assert!(retired > 0, "{kind}: the move retired no log registration");
        assert!(engine.wal_resident_block_count(1) < resident, "{kind}: the move left every element in the log");
        engine.cache.invalidate_shard(1).unwrap();
        assert_eq!(read(&engine, kind), expected, "{kind}: reads changed after the move");

        // The crash: no dump, no barrier; the blocks the move wrote are lost.
        drop(engine);
        for part in ["blocks", "cache"] {
            restore_tree(&saved.path().join(part), &dir.path().join(part));
        }
        let reopened = open(dir.path());
        assert_eq!(read(&reopened, kind), expected, "{kind}: an element was lost to a crash after the move");
    }
}

#[test]
fn a_container_only_log_carried_workload_reclaims_its_log_after_a_dump() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for kind in KINDS {
        write(&engine, kind);
    }
    engine.wal_store.flush(1).unwrap();
    let expected: Vec<Vec<String>> = KINDS.iter().map(|kind| read(&engine, kind)).collect();
    assert!(engine.wal_resident_block_count(1) > 0, "nothing is log-resident");

    let dumped = engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: 4096,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..Default::default()
    });
    assert!(dumped.dump_manifest.is_some(), "the dump wrote no manifest: selected {:?}", dumped.plan.selected_dump_buckets);
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    let report = engine.apply_storage_wal_reclaim(plan);
    println!("left log-resident {}, reclaim applied {} removed {} records, {} segments, retain from {}, blockers {:?}",
        engine.wal_resident_block_count(1), report.applied, report.wal_records_removed,
        report.wal_segments_dropped, report.plan.retain_from_wal_sequence, report.plan.blocker_reasons);
    assert!(report.wal_records_removed > 0 || report.wal_segments_dropped > 0,
        "a container-only workload reclaimed nothing after a dump: {:?}", report.plan.blocker_reasons);

    drop(engine);
    let reopened = open(dir.path());
    for (kind, expected) in KINDS.iter().zip(&expected) {
        assert_eq!(&read(&reopened, kind), expected, "{kind}: reads changed after the dump, reclaim and reopen");
    }
}
