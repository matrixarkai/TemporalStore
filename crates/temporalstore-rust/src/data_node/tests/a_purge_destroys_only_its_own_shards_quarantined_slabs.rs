// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A PURGE DESTROYS ONLY ITS OWN SHARD'S QUARANTINED SLABS.
//!
//! Each shard purges the slabs it set aside, as each shard owns its slabs: a shard's round does
//! not reach into another shard's quarantine. Two shards each get a dead slab, set aside and aged.
//! Shard 1's round must destroy shard 1's slab and leave shard 2's; shard 2's round then destroys
//! its own. Every key of both shards reads after a reopen. The planted switch
//! `TS_PLANT_PURGE_IS_STORE_WIDE` purges the whole quarantine from shard 1's round, shard 2's slab
//! goes with it, and the test fails.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 32;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    for shard in [1, 2] {
        engine.load_shard(shard);
        assert!(engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: shard,
                config: crate::control::Config { version: 2, async_storage: false, ..Default::default() },
            })
            .ok);
    }
    engine
}

fn key(shard: u64, item: usize) -> String {
    format!("owned-{shard}-{item:03}")
}

fn value(shard: u64, item: usize, generation: u8) -> Vec<u8> {
    vec![(item as u8).wrapping_add(generation).wrapping_add(shard as u8); 96]
}

fn write(engine: &TemporalEngine, shard: u64, generation: u8) {
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: shard,
            command: Command::StringSet { key: key(shard, item), value: value(shard, item, generation) },
        });
        assert!(response.status.ok, "shard {shard} write {item}: {:?}", response.status);
    }
}

fn wrong_keys(engine: &TemporalEngine) -> Vec<String> {
    let mut wrong = Vec::new();
    for shard in [1, 2] {
        for item in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: shard,
                command: Command::StringGet { key: key(shard, item) },
            });
            if response.response != (CommandResponse::Bytes { value: Some(value(shard, item, 1)) }) {
                wrong.push(key(shard, item));
            }
        }
    }
    wrong
}

#[test]
fn a_purge_destroys_only_its_own_shards_quarantined_slabs() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        let mut dead = Vec::new();
        for shard in [1u64, 2] {
            write(&engine, shard, 0);
            dead.push(engine.block_store().roll_slab_for_shard(shard).unwrap().previous_block_slab_id);
            write(&engine, shard, 1);
        }
        let (dead_1, dead_2) = (dead[0], dead[1]);
        assert_ne!(dead_1, dead_2, "CONTROL: the two shards share a slab");
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let engine = runtime.engine();
        engine.publish_block_slab_live_bytes();
        let options = StorageManagerOptions { enable_block_gc: true, ..StorageManagerOptions::default() };
        let quarantined = |engine: &TemporalEngine| engine.block_store().delayed_destroy_slab_ids().unwrap();
        for _ in 0..4 {
            for shard in [1u64, 2] {
                runtime.run_storage_manager_once(shard, options.clone());
            }
            let set_aside = quarantined(&engine);
            if set_aside.contains(&dead_1) && set_aside.contains(&dead_2) {
                break;
            }
        }
        let set_aside = quarantined(&engine);
        assert!(
            set_aside.contains(&dead_1) && set_aside.contains(&dead_2),
            "CONTROL: both dead slabs must be set aside first: {set_aside:?} (dead {dead_1}, {dead_2})"
        );
        assert!(engine.block_store().backdate_delayed_destroy_stamps_for_test(48 * 60 * 60 * 1000).unwrap() >= 2);

        runtime.run_storage_manager_once(1, options.clone());
        let after_shard_1 = quarantined(&engine);
        assert!(!after_shard_1.contains(&dead_1), "shard 1's round left its own aged slab {dead_1}: {after_shard_1:?}");
        assert!(
            after_shard_1.contains(&dead_2),
            "shard 1's round destroyed shard 2's slab {dead_2}: {after_shard_1:?}"
        );

        runtime.run_storage_manager_once(2, options.clone());
        let after_shard_2 = quarantined(&engine);
        assert!(!after_shard_2.contains(&dead_2), "shard 2's round left its own aged slab {dead_2}: {after_shard_2:?}");
        assert!(wrong_keys(&engine).is_empty(), "a key changed across the purges");
    }
    let reopened = open(dir.path());
    let wrong = wrong_keys(&reopened);
    assert!(wrong.is_empty(), "{} keys wrong after the purges and a reopen, first {:?}", wrong.len(), &wrong[..wrong.len().min(5)]);
}
