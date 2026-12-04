// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY KEY OF EVERY DATA MODEL READS BACK, AND EVERY SLAB IT LIVES IN IS THE SHARD'S OWN.
//!
//! A slab reaches a shard three ways besides an ordinary local write: a reopen that adopts the
//! shard's slabs, a raft snapshot install, and a shared-store checkpoint restored lazily. This
//! file covers the first and the third; the second is in the raft tests, which can reach the
//! snapshot functions (`raft/tests/every_key_reads_back_after_a_snapshot_install.rs`).
//!
//! Each model (see `every_key_models.rs`) writes a few hundred keys or elements across several
//! slab rolls on shard 1. For each way there are two tests:
//!   - `every_key_reads_back_after_...`: every key reads back exactly, and container
//!     cardinalities are right.
//!   - `..._and_every_slab_is_owned_by_the_shard`: no slab holding the shard's keys is unowned.
//!     This is the target state, so it may fail until every slab is owned by a shard.
//!
//! Adding a model is one row in `models()` and one name in the `guards!` list below.
#![allow(clippy::all)]
use super::*;
use std::path::Path;
use std::sync::Arc;

include!("every_key_models.rs");

fn request(shard_id: u64) -> crate::control::LoadShardRequest {
    crate::control::LoadShardRequest {
        shard_id,
        table_name: "every-key".to_string(),
        shard_uri: format!("local://every-key/{shard_id}"),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    }
}

fn engine_in(root: &Path, role: &str) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join(format!("{role}-cache")),
        root.join(format!("{role}-blocks")),
        root.join(format!("{role}-indexes")),
    )
}

// WAY (i): dump, drop the engine, reopen over the same directories and load the shard.
fn after_a_reopen(model: &Model) -> (tempfile::TempDir, TemporalEngine) {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_in(root.path(), "node");
    assert!(engine.load_shard_with(request(SHARD)).status.ok, "{}: the shard loads", model.name);
    populate(&engine, model);
    kv_dump(&engine);
    engine.unload_shard(SHARD);
    drop(engine);

    let engine = engine_in(root.path(), "node");
    let loaded = engine.load_shard_with(request(SHARD));
    assert!(loaded.status.ok, "{}: the reopen adopts the shard's slabs: {:?}", model.name, loaded.status);
    (root, engine)
}

// WAY (iii): publish a checkpoint to a shared path store, then restore it lazily into a fresh
// engine. No slab bytes move at restore; each is fetched on the first read that needs it.
fn after_a_lazy_checkpoint_restore(model: &Model) -> (tempfile::TempDir, TemporalEngine) {
    let root = tempfile::tempdir().unwrap();
    let source = engine_in(root.path(), "source");
    source.load_shard(SHARD);
    populate(&source, model);

    let objects = Arc::new(temporalstore_snapshot::FileObjectStore::new(root.path().join("objects")));
    let replicator = crate::SharedStoreReplicator::new("every-key", objects);
    let follower = engine_in(root.path(), "follower");
    let executor = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    executor.block_on(async {
        replicator
            .publish_checkpoint(SHARD, 1, &source, &source.block_store())
            .await
            .expect("publish the checkpoint");
        replicator
            .restore_index_and_block_addresses(SHARD, &follower, &follower.block_store())
            .await
            .expect("restore the checkpoint lazily");
    });
    follower.load_shard(SHARD);
    (root, follower)
}

macro_rules! guards {
    ($($model:ident $(=> $reason:literal)?),+ $(,)?) => {
        const GUARDED: &[&str] = &[$(stringify!($model)),+];
        $(
            mod $model {
                use super::*;

                #[test]
                fn every_key_reads_back_after_a_reopen() {
                    let model = model_named(stringify!($model));
                    let (_root, engine) = after_a_reopen(&model);
                    assert_reads_back(&engine, &model, "a dump, a drop and a reopen");
                }

                #[test]
                fn a_reopen_adopts_slabs_and_every_slab_is_owned_by_the_shard() {
                    let model = model_named(stringify!($model));
                    let (_root, engine) = after_a_reopen(&model);
                    assert_every_slab_is_owned_by(&engine, SHARD, model.name, "a dump, a drop and a reopen");
                }

                #[test]
                fn every_key_reads_back_after_a_lazy_checkpoint_restore() {
                    let model = model_named(stringify!($model));
                    let (_root, engine) = after_a_lazy_checkpoint_restore(&model);
                    assert_reads_back(&engine, &model, "a lazy checkpoint restore");
                }

                #[test]
                $(#[ignore = $reason])?
                fn a_lazy_checkpoint_restore_attaches_slabs_and_every_slab_is_owned_by_the_shard() {
                    let model = model_named(stringify!($model));
                    let (_root, engine) = after_a_lazy_checkpoint_restore(&model);
                    // Read every key first: a lazy slab is fetched on the read that needs it.
                    let _ = (model.read_all)(&engine);
                    assert_every_slab_is_owned_by(&engine, SHARD, model.name, "a lazy checkpoint restore");
                }
            }
        )+
    };
}

guards!(
    string,
    hash,
    set => "ownership after a lazy restore is not yet proven for this model; box run pending",
    zset => "ownership after a lazy restore is not yet proven for this model; box run pending",
    list,
    counter,
    feature,
    sequence,
);

// The model table and the guard list must name the same models.
#[test]
fn every_model_has_its_guards() {
    let mut table: Vec<&str> = models().iter().map(|model| model.name).collect();
    let mut guarded: Vec<&str> = GUARDED.to_vec();
    table.sort();
    guarded.sort();
    assert_eq!(table, guarded, "a model is missing its guards, or a guard names no model");
}
