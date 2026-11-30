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
    for kind in KINDS {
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

        let retired = engine.materialize_resident_container_blocks_in_buckets(1, &std::collections::BTreeSet::new());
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
