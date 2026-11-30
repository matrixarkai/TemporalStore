// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHAT MAINTENANCE READS ABOUT A SHARD IS PUBLISHED BY ITS WRITES, AND READ WITHOUT ITS GUARD.
//!
//! The dirty bucket count, the bucket index's resident bytes and the oldest dirty claim are copied
//! into atomics by every write path just before the guard is released. At each state of a dump
//! cycle -- written, a capped dump, writes after it, a full dump -- the published figures must
//! equal what the shard says when read under its guard, and the oldest claim must be the front of
//! the dirty order, which must equal what a walk of the flags derives.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;

fn async_engine(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(SHARD);
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: SHARD,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok
    );
    engine
}

fn write(engine: &TemporalEngine, range: std::ops::Range<usize>, generation: usize) {
    for index in range {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet {
                key: format!("gauge-{index:05}"),
                value: format!("value-{index}-{generation}").repeat(5).into_bytes(),
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn cycle(engine: &TemporalEngine, cap: usize) {
    let request: StorageManagerCycleRequest = serde_json::from_str(&format!(
        r#"{{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0,"max_dump_buckets_per_round":{cap}}}"#
    ))
    .expect("the cycle request parses");
    engine.run_storage_manager_cycle(request);
}

fn check(engine: &TemporalEngine, state: &str) -> u64 {
    let (dirty, resident, oldest, maintained, derived) = engine.shards.with_state(SHARD, |shard| {
        let shard = shard.expect("shard loaded");
        let map = &shard.bucket_index.bucket_map;
        let (maintained, derived) = map.dirty_by_claim_maintained_and_derived();
        (
            map.iter().filter(|(_bucket, node)| node.dirty()).count() as u64,
            crate::engine::storage_bucket_internals::bucket_index_resident_bytes(shard),
            derived.first().map(|(claim, _bucket)| *claim),
            maintained,
            derived,
        )
    });
    println!(
        "  {state}: dirty {dirty} (gauge {}), oldest {oldest:?} (gauge {:?}), resident {resident} (gauge {})",
        engine.dirty_bucket_count(SHARD),
        engine.oldest_dirty_claim(SHARD),
        engine.bucket_index_resident_bytes_gauge(SHARD)
    );
    assert_eq!(maintained, derived, "{state}: the dirty order disagrees with the flags");
    assert_eq!(engine.dirty_bucket_count(SHARD), dirty, "{state}: the published dirty count");
    assert_eq!(engine.oldest_dirty_claim(SHARD), oldest.filter(|claim| *claim > 0), "{state}: the published oldest claim");
    assert_eq!(engine.bucket_index_resident_bytes_gauge(SHARD), resident, "{state}: the published resident bytes");
    dirty
}

#[test]
fn the_shard_gauges_equal_the_shard_at_every_state_of_a_dump_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let engine = async_engine(dir.path());
    write(&engine, 0..600, 0);
    let written = check(&engine, "written, nothing dumped");
    // CONTROL: the figures are not all zero, so equality is not two empty readings.
    assert!(written > 0 && engine.oldest_dirty_claim(SHARD).is_some(), "the fixture left nothing dirty");
    cycle(&engine, 64);
    let capped = check(&engine, "after a capped dump");
    assert!(capped < written, "the capped dump cleaned nothing: {written} -> {capped}");
    write(&engine, 0..60, 1);
    check(&engine, "writes after the capped dump");
    cycle(&engine, 1_000_000);
    let full = check(&engine, "after a full dump");
    assert_eq!(full, 0, "a full dump left {full} buckets dirty");
    assert_eq!(engine.oldest_dirty_claim(SHARD), None, "no bucket is dirty, yet a claim is published");
}
