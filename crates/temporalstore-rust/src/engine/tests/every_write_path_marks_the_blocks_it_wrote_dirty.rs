// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY WRITE PATH MARKS THE BLOCKS IT WROTE DIRTY, AND A DUMP CLEARS THEM.
//!
//! The index-log collection decides per index item whether to keep it from the dirtiness of the
//! one block the item names: a dirty block's state is in the write-ahead log, so its older index
//! records may go; a clean block's records may be the only copy a reload has. That is only safe if
//! every path that writes a block marks that block dirty. This pins it per model and through the
//! batch path: write, dump the key's bucket (every block clean), write again, and the bucket must
//! hold a dirty block. The accessor's other answers are pinned beside it.
#![allow(clippy::all)]
use super::*;
use crate::engine::state::BlockDirtiness;

const SHARD: u64 = 1;

fn engine_over(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(SHARD);
    engine
}

fn command(model: &str, key: &str, generation: u8) -> Command {
    let value = vec![b'a' + generation; 48];
    match model {
        "string" => Command::StringSet { key: key.into(), value },
        "hash" => Command::HashSet { key: key.into(), field: "field".into(), value },
        "set" => Command::SetAdd { key: key.into(), member: value },
        "zset" => Command::ZSetAdd { key: key.into(), member: b"member".to_vec(), score: f64::from(generation) },
        "list" => Command::ListPush { key: key.into(), member: value, left: false },
        other => panic!("no model {other}"),
    }
}

fn dirtiness(engine: &TemporalEngine, bucket: u32) -> Vec<(u64, BlockDirtiness)> {
    engine.shards.with_state(SHARD, |state| state.expect("loaded").block_dirtiness_in(bucket))
}

fn write_dump_write(model: &str, batched: bool) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = engine_over(dir.path());
    let key = format!("dirty-{model}-{}", if batched { "batch" } else { "single" });
    let bucket = engine.routing_bucket_for_key(SHARD, &key);
    let run = |generation: u8| {
        if batched {
            let response = engine.batch_execute(crate::types::BatchExecuteRequest {
                shard_id: SHARD,
                commands: vec![command(model, &key, generation)],
            });
            assert!(response.status.ok, "{model} batch write: {:?}", response.status);
        } else {
            let response = engine.execute(ExecuteRequest { shard_id: SHARD, command: command(model, &key, generation) });
            assert!(response.status.ok, "{model} write: {:?}", response.status);
        }
    };
    run(0);
    engine
        .create_bucket_dump_manifest_and_clear(SHARD, [bucket], true)
        .expect("a completing dump of the key's bucket");
    let after_dump = dirtiness(&engine, bucket);
    assert!(!after_dump.is_empty(), "PRECONDITION ({model}): the bucket holds blocks");
    assert!(
        after_dump.iter().all(|(_, state)| *state == BlockDirtiness::Clean),
        "CONTROL ({model}): a dump leaves every block of its bucket clean: {after_dump:?}"
    );
    run(1);
    let after_write = dirtiness(&engine, bucket);
    assert!(
        after_write.iter().any(|(_, state)| *state == BlockDirtiness::Dirty),
        "{model} ({}): the write marked no block of its bucket dirty: {after_write:?}",
        if batched { "batch" } else { "single" }
    );
    // The accessor answers the same for each block, and Gone for a key no block has.
    engine.shards.with_state(SHARD, |state| {
        let state = state.expect("loaded");
        for (key, expected) in &after_write {
            assert_eq!(state.block_dirtiness(bucket, &key.to_string()), *expected);
        }
        let unused = (0..u64::MAX).find(|candidate| after_write.iter().all(|(key, _)| key != candidate)).unwrap();
        assert_eq!(state.block_dirtiness(bucket, &unused.to_string()), BlockDirtiness::Gone);
        assert_eq!(state.block_dirtiness(bucket, "not-a-number"), BlockDirtiness::NotResident);
    });
}

#[test]
fn a_string_write_marks_its_blocks_dirty() {
    write_dump_write("string", false);
}

#[test]
fn a_hash_write_marks_its_blocks_dirty() {
    write_dump_write("hash", false);
}

#[test]
fn a_set_write_marks_its_blocks_dirty() {
    write_dump_write("set", false);
}

#[test]
fn a_zset_write_marks_its_blocks_dirty() {
    write_dump_write("zset", false);
}

#[test]
fn a_list_write_marks_its_blocks_dirty() {
    write_dump_write("list", false);
}

#[test]
fn a_batched_string_write_marks_its_blocks_dirty() {
    write_dump_write("string", true);
}

#[test]
fn a_batched_hash_write_marks_its_blocks_dirty() {
    write_dump_write("hash", true);
}

/// A bucket with no node in memory cannot be answered here, so the item is kept, never dropped.
#[test]
fn a_bucket_with_no_node_reads_not_resident() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = engine_over(dir.path());
    engine.shards.with_state(SHARD, |state| {
        let state = state.expect("loaded");
        assert_eq!(state.block_dirtiness(u32::MAX, "1"), BlockDirtiness::NotResident);
    });
}
