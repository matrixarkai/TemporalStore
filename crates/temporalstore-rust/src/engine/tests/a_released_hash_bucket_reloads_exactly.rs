// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A HASH BUCKET IS RELEASABLE, AND A RELEASE LOSES NOTHING.
//!
//! A release drops a bucket's resident block index and keeps the model maps; a reload rebuilds the
//! index from them. A hash spans many blocks, so each claim is checked on a wide one:
//!
//!   1. a hash of thousands of fields releases every block, every field reads while it is
//!      released, and a reload rebuilds the exact block index it dropped;
//!   2. a write that arrives while the bucket is released lands, and the bucket it lands in holds
//!      every earlier field too;
//!   3. a release, then the process ending without a clean shutdown, then a reopen, keeps every
//!      field (a release changes nothing durable);
//!   4. the blocks given back are counted under `hash`.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const KEY: &str = "wide-hash";
const FIELDS: usize = 3_000;

fn engine_at(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(SHARD);
    // ASYNC STORAGE, as the dump-cycle tests use: a write files its blocks and the dump cycle then
    // captures and cleans every bucket. On the default synchronous path a value lives in its log
    // record alone until a dump moves it, so the bucket would hold no block to release.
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

fn value(field: usize) -> Vec<u8> {
    format!("value-{field:05}").repeat(4).into_bytes()
}

fn write_fields(engine: &TemporalEngine, fields: std::ops::Range<usize>) {
    for field in fields {
        let response = engine.execute_durable(ExecuteRequest {
            shard_id: SHARD,
            command: Command::HashSet { key: KEY.into(), field: format!("f{field:05}"), value: value(field) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn dump_everything(engine: &TemporalEngine) {
    let request: StorageManagerCycleRequest = serde_json::from_str(
        // NO EVICTION in this cycle: hash buckets are releasable, so an evicting cycle would release
        // the bucket itself and leave the test nothing to release.
        r#"{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0,"max_dump_buckets_per_round":1000000,"enable_evict":false}"#,
    )
    .expect("the cycle request parses");
    engine.run_storage_manager_cycle(request);
}

fn read_field(engine: &TemporalEngine, field: usize) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::HashGet { key: KEY.into(), field: format!("f{field:05}") },
    });
    assert!(response.status.ok, "f{field:05}: {:?}", response.status);
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("f{field:05}: {other:?}"),
    }
}

fn assert_every_field(engine: &TemporalEngine, fields: std::ops::Range<usize>, when: &str) {
    for field in fields {
        assert_eq!(read_field(engine, field), Some(value(field)), "{when}: f{field:05}");
    }
}

/// The bucket's resident block index, printed in key order, and its length.
fn block_index_of(engine: &TemporalEngine, bucket: u32) -> (String, usize) {
    engine.shards.with_state(SHARD, |shard| {
        let node = shard.expect("shard").bucket_index.bucket_map.get(&bucket).expect("bucket node");
        let mut entries = node.block_index.iter().map(|entry| format!("{entry:?}")).collect::<Vec<_>>();
        entries.sort();
        (entries.join("\n"), entries.len())
    })
}

fn release(engine: &TemporalEngine, bucket: u32) -> (Vec<u32>, usize) {
    engine.shards.with_state_mut(SHARD, |shard| {
        let outcome = crate::engine::storage_bucket_internals::release_bucket_blocks(shard.expect("shard"), &[bucket]);
        (outcome.released_buckets, outcome.released_blocks)
    })
}

fn hash_blocks_released() -> u64 {
    crate::engine::storage_bucket_internals::released_blocks_by_kind()
        .into_iter()
        .find(|(kind, _)| *kind == "hash")
        .map_or(0, |(_, count)| count)
}

#[test]
fn a_wide_hash_releases_every_block_reads_while_released_and_reloads_the_exact_index() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path());
    write_fields(&engine, 0..FIELDS);
    dump_everything(&engine);
    let bucket = engine.routing_bucket_for_key(SHARD, KEY);
    let (before, blocks) = block_index_of(&engine, bucket);
    // CONTROL: the hash spans more than one block, or "every block" is one block.
    assert!(blocks > 1, "the fixture's hash sits in {blocks} block(s)");

    let counted = hash_blocks_released();
    let (released, released_blocks) = release(&engine, bucket);
    assert_eq!(released, vec![bucket], "the hash bucket was not released");
    assert_eq!(released_blocks, blocks, "released {released_blocks} of {blocks} blocks");
    assert_eq!(hash_blocks_released() - counted, blocks as u64, "the hash blocks were not counted under hash");
    engine.shards.with_state(SHARD, |shard| {
        let shard = shard.expect("shard");
        assert!(shard.bucket_index.released_buckets.contains(&bucket));
        assert!(shard.bucket_index.bucket_map.get(&bucket).expect("node").block_index.is_empty());
    });

    engine.cache.invalidate_shard(SHARD).unwrap();
    assert_every_field(&engine, 0..FIELDS, "while released");

    let reloaded = engine.shards.with_state_mut(SHARD, |shard| {
        crate::engine::storage_bucket_internals::reload_released_bucket(shard.expect("shard"), SHARD, bucket)
    });
    // A read may already have reloaded it; either way the index must be back, exactly.
    let _ = reloaded;
    let (after, after_blocks) = block_index_of(&engine, bucket);
    assert_eq!(after_blocks, blocks, "the reload rebuilt {after_blocks} of {blocks} blocks");
    assert_eq!(after, before, "the reloaded block index differs from the one released");
}

#[test]
fn a_write_while_a_hash_bucket_is_released_lands_and_keeps_every_field() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path());
    write_fields(&engine, 0..FIELDS);
    dump_everything(&engine);
    let bucket = engine.routing_bucket_for_key(SHARD, KEY);
    let (_, blocks) = block_index_of(&engine, bucket);
    let (released, _) = release(&engine, bucket);
    assert_eq!(released, vec![bucket]);

    write_fields(&engine, FIELDS..FIELDS + 1);
    engine.shards.with_state(SHARD, |shard| {
        let shard = shard.expect("shard");
        assert!(!shard.bucket_index.released_buckets.contains(&bucket), "the write did not bring the bucket back");
    });
    let (_, after_blocks) = block_index_of(&engine, bucket);
    assert!(after_blocks >= blocks, "the bucket holds {after_blocks} blocks after the write, fewer than the {blocks} released");
    engine.cache.invalidate_shard(SHARD).unwrap();
    assert_every_field(&engine, 0..FIELDS + 1, "after a write into the released bucket");
}

#[test]
fn a_released_hash_bucket_survives_the_process_ending_and_a_reopen() {
    let root = tempfile::tempdir().unwrap();
    {
        let engine = engine_at(root.path());
        write_fields(&engine, 0..FIELDS);
        dump_everything(&engine);
        let bucket = engine.routing_bucket_for_key(SHARD, KEY);
        let (released, _) = release(&engine, bucket);
        assert_eq!(released, vec![bucket]);
        // No clean shutdown: the engine is dropped with the bucket released.
    }
    let reopened = engine_at(root.path());
    assert_every_field(&reopened, 0..FIELDS, "after a reopen");
}

/// THE SHIPPED CONFIGURATION. The tests above open the engine with async storage, where a write
/// files its blocks. By default a synchronous write keeps its value in the log record alone until a
/// dump moves it into a block. This drives the storage cycle the way the shipped loop does -- with
/// the dump thresholds at zero so one cycle takes the bucket -- and requires that the hash ends up in
/// blocks, clean, and releasable. If it cannot, container eviction would do nothing on the default
/// path, whatever the async tests say.
#[test]
fn on_the_default_path_a_dumped_hash_bucket_is_releasable() {
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.path().join("cache"),
        root.path().join("blocks"),
        root.path().join("indexes"),
    );
    engine.load_shard(SHARD);
    write_fields(&engine, 0..FIELDS);
    let bucket = engine.routing_bucket_for_key(SHARD, KEY);
    let request: StorageManagerCycleRequest = serde_json::from_str(
        r#"{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0,"max_dump_buckets_per_round":1000000,
            "min_undumped_wal_records":0,"min_undumped_wal_bytes":0,"enable_evict":false}"#,
    )
    .expect("the cycle request parses");
    let mut state = (true, 0usize);
    for _ in 0..4 {
        engine.run_storage_manager_cycle(request.clone());
        state = engine.shards.with_state(SHARD, |shard| {
            let node = shard.expect("shard").bucket_index.bucket_map.get(&bucket).expect("bucket node");
            (node.dirty(), node.block_index.len())
        });
        if !state.0 && state.1 > 0 {
            break;
        }
    }
    println!("  default path after the dump cycles: dirty {}, blocks {}", state.0, state.1);
    assert!(!state.0, "the hash bucket is still dirty after the dump cycles on the default path");
    assert!(state.1 > 0, "the hash bucket holds no block after the dump cycles on the default path");

    let (released, released_blocks) = release(&engine, bucket);
    assert_eq!(released, vec![bucket], "the dumped hash bucket was not released on the default path");
    assert!(released_blocks > 0);
    engine.cache.invalidate_shard(SHARD).unwrap();
    assert_every_field(&engine, 0..FIELDS, "released on the default path");
}
