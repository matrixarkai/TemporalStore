// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SET WITH A LIVE MEMBER ALWAYS LISTS IT, AND ITS MEMBER MAP ALWAYS HOLDS IT.
//!
//! A set listing answers from the shard's member map when the map has a row for the key. Only when
//! it has none does the listing fold the key's blocks, and a fold that cannot read every block it is
//! given declines and answers what the map holds: nothing. So an answer of EMPTY for a set that has
//! a live member is possible exactly when the map lost the key's row while a member block stayed
//! live. That is a silent empty read, with an ok status.
//!
//! This test holds the map to the index across every door that rebuilds or reorders it: a reopen
//! that replays the log, a dump of what the plan selects, a compaction that relocates every block,
//! a log reclaim behind the dump, and writes and removals after each of those. After every step it
//! asserts, for every set key, that
//!   - the listing equals the model, and
//!   - when the model is not empty, the member map has a row for the key holding every member.
//! The second clause is the one that guards the fold: a map with the row never reaches it.
//!
//! It runs with synchronous storage and with the log carrying blocks (`async_storage`), because the
//! second leaves member blocks resident in the log, which is where a fold cannot read them.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;
use std::collections::{BTreeMap, BTreeSet};

type Model = BTreeMap<String, BTreeSet<Vec<u8>>>;

fn open(dir: &std::path::Path, async_storage: bool) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        1 << 22,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    if async_storage {
        assert!(engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config { version: 2, async_storage: true, ..Config::default() },
            })
            .ok);
    }
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn add(engine: &TemporalEngine, model: &mut Model, key: &str, member: &str) {
    run(engine, Command::SetAdd { key: key.to_string(), member: member.as_bytes().to_vec() });
    model.entry(key.to_string()).or_default().insert(member.as_bytes().to_vec());
}

fn remove(engine: &TemporalEngine, model: &mut Model, key: &str, member: &str) {
    run(engine, Command::SetRemove { key: key.to_string(), member: member.as_bytes().to_vec() });
    model.entry(key.to_string()).or_default().remove(member.as_bytes());
}

/// Sets of several shapes: one that only grows, one that loses some members, one emptied and
/// refilled with one member, one emptied for good, and enough keys to span routing buckets.
fn first_writes(engine: &TemporalEngine, model: &mut Model) {
    for index in 0..12 {
        add(engine, model, "grows", &format!("g{index}"));
        add(engine, model, "thinned", &format!("t{index}"));
        add(engine, model, "refilled", &format!("r{index}"));
        add(engine, model, "emptied", &format!("e{index}"));
    }
    for index in 0..24 {
        add(engine, model, &format!("spread-{index}"), &format!("s{index}"));
    }
    for index in (0..12).step_by(2) {
        remove(engine, model, "thinned", &format!("t{index}"));
    }
    for index in 0..12 {
        remove(engine, model, "refilled", &format!("r{index}"));
        remove(engine, model, "emptied", &format!("e{index}"));
    }
    add(engine, model, "refilled", "back");
}

/// Writes after a step: a member removed from a key that was dumped or compacted, a member added
/// to a key whose other members live only in slabs, and a key emptied and refilled again.
fn later_writes(engine: &TemporalEngine, model: &mut Model, round: usize) {
    remove(engine, model, "grows", &format!("g{round}"));
    add(engine, model, "grows", &format!("late-{round}"));
    add(engine, model, "thinned", &format!("t{}", round * 2));
    remove(engine, model, "refilled", "back");
    add(engine, model, "refilled", &format!("back-{round}"));
    remove(engine, model, &format!("spread-{round}"), &format!("s{round}"));
}

fn check(engine: &TemporalEngine, model: &Model, step: &str) {
    let mut failures = Vec::new();
    for (key, members) in model {
        let listed = match run(engine, Command::SetMembers { key: key.clone() }) {
            CommandResponse::Members { members } => members.into_iter().collect::<BTreeSet<_>>(),
            other => panic!("{step}: {key}: not a member listing: {other:?}"),
        };
        if &listed != members {
            failures.push(format!(
                "{key}: listed {} member(s), the model holds {}{}",
                listed.len(),
                members.len(),
                if listed.is_empty() && !members.is_empty() { " -- A SILENT EMPTY READ" } else { "" }
            ));
        }
        if members.is_empty() {
            continue;
        }
        let in_map = engine.shards.with_state(1, |state| {
            state.unwrap().bucket_index.sets.get(key).map(|row| {
                row.iter().map(|(member, _)| member.clone()).collect::<BTreeSet<Vec<u8>>>()
            })
        });
        match in_map {
            None => failures.push(format!("{key}: {} live member(s) and NO map row", members.len())),
            Some(row) => {
                let missing = members.difference(&row).count();
                if missing > 0 {
                    failures.push(format!("{key}: the map row is missing {missing} live member(s)"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{step}:\n  {}", failures.join("\n  "));
}

fn dump(engine: &TemporalEngine) {
    engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
}

fn reclaim(engine: &TemporalEngine) -> u64 {
    let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
    // WHAT HOLDS THE LOG: this workload writes no strings, so every log-resident block is a set
    // member, and the lowest registration is the floor a reclaim may not pass.
    let resident = engine.wal_resident_block_count(1);
    let floor = crate::engine::block_in_wal::min_registered_sequence(&engine.block_store, 1, &engine.wal_store);
    let plan_text = format!("{plan:?}");
    let retention_floor = engine.wal_store().block_retention_floor(1);
    let report = engine.apply_storage_wal_reclaim(plan);
    // A reclaim removes log two ways: records rewritten out of the active segment, and whole
    // rolled segments unlinked. Either is the log leaving.
    let removed = report.wal_records_removed as u64 + report.wal_segments_dropped as u64;
    eprintln!(
        "RECLAIM: applied {}; records removed {}; segments dropped {} ({} bytes); active bytes {} -> {}; \
         log-resident blocks {resident}; lowest registration {floor:?}; retention floor {retention_floor:?}; last sequence {}; plan {}",
        report.applied,
        report.wal_records_removed,
        report.wal_segments_dropped,
        report.wal_segment_bytes_dropped,
        report.wal_bytes_before,
        report.wal_bytes_after,
        engine.wal_store.cached_last_sequence(1),
        &plan_text[..plan_text.len().min(300)]
    );
    removed
}

fn compact(engine: &TemporalEngine) {
    let report = engine.compact_shard_blocks(1);
    assert!(report.is_ok(), "{:?}", report.err());
}

fn every_door(async_storage: bool) {
    let label = if async_storage { "log-carried" } else { "synchronous" };
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    let mut reclaimed = 0;
    let declined_before = crate::engine::execute_on_shard::set_listings_declined_without_map_row();

    let engine = open(dir.path(), async_storage);
    first_writes(&engine, &mut model);
    check(&engine, &model, &format!("{label}: as written"));
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);

    // A reopen that replays the whole log.
    let engine = open(dir.path(), async_storage);
    check(&engine, &model, &format!("{label}: reopened from the log"));
    later_writes(&engine, &mut model, 1);
    check(&engine, &model, &format!("{label}: written after the replay"));

    // A dump of what the plan selects, then a reopen from the dump and the log behind it.
    dump(&engine);
    check(&engine, &model, &format!("{label}: dumped"));
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let engine = open(dir.path(), async_storage);
    check(&engine, &model, &format!("{label}: reopened from a dump"));
    later_writes(&engine, &mut model, 2);

    // A compaction that relocates every block, then a reopen.
    compact(&engine);
    check(&engine, &model, &format!("{label}: compacted"));
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let engine = open(dir.path(), async_storage);
    check(&engine, &model, &format!("{label}: reopened after a compaction"));
    later_writes(&engine, &mut model, 3);

    // Dump, reclaim the log behind it, reopen: the map must come back from the dump alone.
    dump(&engine);
    reclaimed += reclaim(&engine);
    check(&engine, &model, &format!("{label}: dumped and the log reclaimed"));
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let engine = open(dir.path(), async_storage);
    check(&engine, &model, &format!("{label}: reopened after a log reclaim"));

    // All of it again over state that has been through every door once.
    later_writes(&engine, &mut model, 4);
    compact(&engine);
    dump(&engine);
    reclaimed += reclaim(&engine);
    later_writes(&engine, &mut model, 5);
    check(&engine, &model, &format!("{label}: written over a compacted, dumped, reclaimed store"));
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let engine = open(dir.path(), async_storage);
    check(&engine, &model, &format!("{label}: final reopen"));

    let declined = crate::engine::execute_on_shard::set_listings_declined_without_map_row() - declined_before;
    eprintln!("{label}: log records and segments reclaimed {reclaimed}; declined listings answered empty (process-wide) {declined}");
    // THE FIXTURE MUST REACH THE DOORS: a run that never reclaimed the log never tested the map
    // coming back from a dump alone.
    assert!(reclaimed > 0, "{label}: no log was reclaimed (no record rewritten out, no segment dropped), so the sequence never reached a dump-only map");
}

#[test]
fn a_set_with_a_live_member_always_lists_it_with_synchronous_storage() {
    every_door(false);
}

#[test]
fn a_set_with_a_live_member_always_lists_it_with_blocks_carried_in_the_log() {
    every_door(true);
}

/// THE SAME QUESTION WITH NO COMPACTION. A log-carried set member leaves the log only if something
/// writes it into a slab; a compaction does, so the run above cannot say whether a dump alone
/// does. Here nothing compacts: writes, dumps, log reclaims and reopens only. The listings and the
/// map must still be right at every step, and the log must still be reclaimable -- a member that
/// stays in the log forever holds the log's floor forever.
#[test]
fn a_log_carried_set_leaves_the_log_without_a_compaction() {
    let label = "log-carried, no compaction";
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    let mut reclaimed = 0;

    let engine = open(dir.path(), true);
    first_writes(&engine, &mut model);
    check(&engine, &model, &format!("{label}: as written"));
    for round in 1..=3 {
        dump(&engine);
        reclaimed += reclaim(&engine);
        check(&engine, &model, &format!("{label}: dumped and reclaimed, round {round}"));
        later_writes(&engine, &mut model, round);
    }
    dump(&engine);
    reclaimed += reclaim(&engine);
    drop(engine);
    let engine = open(dir.path(), true);
    check(&engine, &model, &format!("{label}: reopened"));
    eprintln!("{label}: log records and segments reclaimed {reclaimed}; log-resident blocks at the end {}",
        engine.wal_resident_block_count(1));
    assert!(reclaimed > 0,
        "{label}: no log was reclaimed: a log-carried set member never left the log without a compaction");
}
