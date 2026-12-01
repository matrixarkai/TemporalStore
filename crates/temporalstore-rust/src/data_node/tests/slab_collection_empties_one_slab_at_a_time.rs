// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! SLAB COLLECTION EMPTIES ONE SLAB AT A TIME, IN BOUNDED STEPS, AND THEN COLLECTS IT.
//!
//! A sealed slab whose live fraction is low enough is emptied by the slab-collection stage itself:
//! it picks the shard's sealed slab with the lowest kept live fraction, moves that slab's live
//! blocks off it a bounded step per tick, and collects the slab once the move has published. The
//! test drives real ticks and requires:
//!
//!   1. the stage picks the low-utility sealed slab, and holds that one victim until it is done;
//!   2. the slab ends up collected, and every key still reads its latest value;
//!   3. the compaction slot moves nothing, so two stages never drain the same shard.
//!
//! The planted switch `TS_PLANT_RECLAIM_MOVES_NOTHING` turns the move off in the stage; the slab is
//! then never picked or emptied, and the test fails at (1).
#![allow(clippy::all)]
use super::*;
use crate::data_node::round_budget::ShardRoundState;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

const KEYS: usize = 400;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(
        engine
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                load_version: 0,
                local_node_id: None,
                shard_uri: String::new(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: String::new(),
            })
            .status
            .ok
    );
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: false, ..crate::control::Config::default() },
            })
            .ok
    );
    engine
}

fn value_of(i: usize, generation: u8) -> Vec<u8> {
    vec![(i as u8).wrapping_add(generation); 96]
}

fn write(engine: &TemporalEngine, expected: &mut BTreeMap<String, Vec<u8>>, keys: impl Iterator<Item = usize>, generation: u8) {
    let mut commands = Vec::new();
    for i in keys {
        commands.push(Command::StringSet { key: format!("key-{i}"), value: value_of(i, generation) });
        expected.insert(format!("key-{i}"), value_of(i, generation));
    }
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
}

fn wrong_keys(runtime: &DataNodeRuntime, expected: &BTreeMap<String, Vec<u8>>) -> Vec<String> {
    expected
        .iter()
        .filter(|(key, value)| {
            let response = runtime.engine().execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: (*key).clone() },
            });
            response.response != CommandResponse::Bytes { value: Some((*value).clone()) }
        })
        .map(|(key, _)| key.clone())
        .collect()
}

#[test]
fn slab_collection_empties_one_slab_at_a_time_and_then_collects_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let mut expected = BTreeMap::new();
    // Every key on one slab, which is then sealed; three keys in four are then rewritten onto the
    // writer's slab, so the sealed slab is a quarter live and the shard's sealed slabs together are
    // below the utility threshold. The writer's slab counts toward neither.
    write(&engine, &mut expected, 0..KEYS, 0);
    let victim = engine.block_store().roll_slab_for_shard(1).unwrap().previous_block_slab_id;
    write(&engine, &mut expected, (0..KEYS).filter(|i| i % 4 != 0), 1);
    assert!(wrong_keys_engine(&engine, &expected).is_empty(), "CONTROL: the seed does not read back");

    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
    );
    let options = StorageManagerOptions::default();
    assert!(options.enable_block_gc && options.enable_block_compaction, "CONTROL: the shipped options move nothing");
    let period = Duration::from_secs(600);
    let mut state = ShardRoundState::new(Instant::now() - period * 2, period);

    let mut held: Option<u64> = None;
    let mut picked = Vec::new();
    let mut collected_at = None;
    let mut compaction_ran = Vec::new();
    for tick in 0..400 {
        let before = runtime.engine().block_store().slab_ids().unwrap();
        for (slot, report) in runtime.run_storage_manager_tick(1, &options, &mut state, period) {
            if slot == crate::data_node::round_budget::HeavySlot::Compaction {
                if report.executed_stages.iter().any(|stage| stage == "compact_pages") {
                    compaction_ran.push(tick);
                }
            }
        }
        let now = match state.cursors.page.victim {
            Some(crate::data_node::round_budget::ReclaimVictim::Slab(slab)) => Some(slab),
            _ => None,
        };
        match (held, now) {
            (Some(was), Some(is)) => assert_eq!(was, is, "tick {tick}: the stage switched victims mid-move"),
            (None, Some(is)) => picked.push(is),
            _ => {}
        }
        held = now;
        let after = runtime.engine().block_store().slab_ids().unwrap();
        if before.contains(&victim) && !after.contains(&victim) {
            collected_at = Some(tick);
        }
        if collected_at.is_some() && held.is_none() {
            break;
        }
    }
    assert_eq!(
        picked.first().copied(),
        Some(victim),
        "the stage did not pick the quarter-live sealed slab {victim}: picked {picked:?}"
    );
    assert!(collected_at.is_some(), "slab {victim} was picked but never collected");
    assert!(compaction_ran.is_empty(), "the compaction slot ran a pass on ticks {compaction_ran:?}");
    assert!(wrong_keys(&runtime, &expected).is_empty(), "a key changed across the move and the collection");
}

fn wrong_keys_engine(engine: &TemporalEngine, expected: &BTreeMap<String, Vec<u8>>) -> Vec<String> {
    expected
        .iter()
        .filter(|(key, value)| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: (*key).clone() },
            });
            response.response != CommandResponse::Bytes { value: Some((*value).clone()) }
        })
        .map(|(key, _)| key.clone())
        .collect()
}
