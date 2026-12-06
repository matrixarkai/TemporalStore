// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The store's open brings in no shard's slabs: each shard's load adopts its own, from its meta.
//! Every key of every shard reads back whichever order the shards load in.

use super::*;
use crate::types::CommandResponse;

const SHARDS: [u64; 3] = [1, 2, 3];
const KEYS: usize = 300;
const ROUNDS: u8 = 3;

fn request(shard_id: u64) -> crate::control::LoadShardRequest {
    crate::control::LoadShardRequest {
        shard_id,
        table_name: "order".to_string(),
        shard_uri: format!("local://order/{shard_id}"),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    }
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(64 * 1024 * 1024, dir.join("cache"), dir.join("blocks"), dir.join("indexes"))
}

/// A value no other shard, key or round writes.
fn value(shard: u64, key: usize, round: u8) -> Vec<u8> {
    let mut value = format!("shard {shard} key {key} round {round} ").into_bytes();
    value.resize(96, b'.');
    value
}

fn set(engine: &TemporalEngine, shard: u64, key: String, value: Vec<u8>) {
    let response = engine.execute(ExecuteRequest { shard_id: shard, command: Command::StringSet { key, value } });
    assert!(response.status.ok, "shard {shard}: {:?}", response.status);
}

fn lost_keys(engine: &TemporalEngine, shard: u64) -> Vec<usize> {
    (0..KEYS)
        .filter(|i| {
            engine
                .execute(ExecuteRequest { shard_id: shard, command: Command::StringGet { key: format!("k-{i}") } })
                .response
                != (CommandResponse::Bytes { value: Some(value(shard, *i, ROUNDS - 1)) })
        })
        .collect()
}

/// Reopens the engine, loads the shards in `order`, and checks every key of every shard. A shard
/// not loaded yet has no slab rows in the store.
fn load_in_order_and_check(dir: &std::path::Path, order: &[u64]) {
    let engine = open(dir);
    assert!(
        engine.block_store().slab_descriptors().iter().all(|slab| slab.owner_shard_id.is_none()),
        "the open builds no shard's slab rows"
    );
    for (position, &shard) in order.iter().enumerate() {
        let loaded = engine.load_shard_with(request(shard));
        assert!(loaded.status.ok, "order {order:?}: shard {shard} load: {:?}", loaded.status);
        assert!(!engine.block_store().shard_slab_ids(shard).is_empty(), "shard {shard} adopted its slabs");
        for &later in &order[position + 1..] {
            assert!(
                engine.block_store().shard_slab_ids(later).is_empty(),
                "order {order:?}: shard {later} has rows before it loads"
            );
        }
    }
    for &shard in order {
        let lost = lost_keys(&engine, shard);
        assert!(
            lost.is_empty(),
            "order {order:?}: shard {shard} lost {} of {KEYS} keys, first {:?}",
            lost.len(),
            &lost[..lost.len().min(5)]
        );
    }
    // Each shard's writer resumed: it writes again, and what it wrote reads back.
    for &shard in order {
        set(&engine, shard, "after-load".to_string(), value(shard, KEYS, ROUNDS));
        let read = engine
            .execute(ExecuteRequest { shard_id: shard, command: Command::StringGet { key: "after-load".to_string() } })
            .response;
        assert_eq!(read, CommandResponse::Bytes { value: Some(value(shard, KEYS, ROUNDS)) });
    }
    for &shard in order {
        engine.unload_shard(shard);
    }
}

#[test]
fn every_key_reads_back_whichever_order_the_shards_load_in() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for &shard in &SHARDS {
        let loaded = engine.load_shard_with(request(shard));
        assert!(loaded.status.ok, "{:?}", loaded.status);
    }
    for round in 0..ROUNDS {
        for &shard in &SHARDS {
            for i in 0..KEYS {
                set(&engine, shard, format!("k-{i}"), value(shard, i, round));
            }
            engine.block_store().roll_slab_for_shard(shard).unwrap();
        }
    }
    for &shard in &SHARDS {
        let slabs = engine.block_store().shard_slab_ids(shard);
        assert!(slabs.len() >= ROUNDS as usize, "shard {shard} rolled {ROUNDS} times: {slabs:?}");
        engine.unload_shard(shard);
    }
    drop(engine);

    load_in_order_and_check(dir.path(), &SHARDS);
    let reversed = SHARDS.iter().rev().copied().collect::<Vec<_>>();
    load_in_order_and_check(dir.path(), &reversed);
}
