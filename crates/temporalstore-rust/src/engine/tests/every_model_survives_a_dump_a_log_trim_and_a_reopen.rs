// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY MODEL READS BACK AFTER A DUMP, A LOG TRIM AND A REOPEN, ON THE DEFAULT SETTINGS.
//!
//! The default load starts from the durable image, folds the bucket dump records above it and the
//! relocations, and replays the log from the dumped frontier. It reads no per-write delta record.
//! That is what makes the per-write delta fold (and the mode that wrote full records for it) dead
//! weight, and this file is the proof that the default path is complete without it: each model
//! writes through the real `execute` path, the storage cycle dumps and trims the log, the engine is
//! dropped, and a new engine over the same directories must serve every key exactly as written.
//!
//! WHAT A REMOVED CARRIER MUST NOT TAKE WITH IT, each as a model below:
//!   string, hash, set, zset, list    -- the blocks and, for containers, the element rows;
//!   counter, feature, sequence       -- the per-key series (the trimmed membership);
//!   context                          -- the node, which is a block and a field of a hash;
//!   window_reduce                    -- stored samples written by a merge, and re-merged after a dump.
//!
//! NON-VACUITY: a model that reads back nothing fails (each model has to hold lines), the log has to
//! have been trimmed before the reopen, and the control reopen of a shard whose dump never ran must
//! still serve everything by replay, so the dump is not the only thing standing between the test and
//! an empty answer.
//!
//! rust-internal: measures this crate's own durability paths, no product behaviour

#![allow(clippy::all)]
use super::*;
use std::path::Path;

include!("every_key_models.rs");

use crate::engine::cell_set::{encode_key, encode_value, Cell, CellHeader, CellKey, DimSpec, DimType, DimValue, EntityType, EntityValue, KeySpec, LaneReducer, LaneSpec, Member, HEADER_VERSION};
use crate::types::{ContextNode, FeatureWritePolicy};

fn request() -> crate::control::LoadShardRequest {
    crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "trimmed".to_string(),
        shard_uri: "local://trimmed/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    }
}

fn engine_in(root: &Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    )
}

/// One storage cycle: the dump, the relocation, the log reclaim, as the manager runs them.
fn cycle(engine: &TemporalEngine) {
    let request: StorageManagerCycleRequest =
        serde_json::from_str(r#"{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0}"#).expect("the cycle parses");
    engine.run_storage_manager_cycle(request);
}

// ---------------------------------------------------------------------------------------------
// two models of this file's own: a context node and window reducer samples
// ---------------------------------------------------------------------------------------------

const NODES: u64 = 24;

fn node(node_hash: u64, round: usize) -> ContextNode {
    ContextNode {
        node_hash,
        parent_hash: 0,
        kind: 1,
        canonical_name: format!("node_{node_hash:08}"),
        l0: format!("round {round} of node {node_hash}"),
        status: 0,
        last_event_time_ms: 0,
        l1_ref: String::new(),
        raw_metadata_ref: String::new(),
        vector: Vec::new(),
        embedding_model_hash: 0,
        embedding_updated_at_ms: 0,
        summary_vector: Vec::new(),
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
    }
}

// `node_hash: 0` is a reserved sentinel ("all pending nodes" in the embedding drainer's wildcard
// scan, `execute_on_shard.rs:6825`) and `validate_context_required(node_hash != 0, ..)` refuses it
// as an ordinary id on both ContextUpsertNode and ContextGetNode. Node ids here run 1..=NODES.
fn context_write(engine: &TemporalEngine, round: usize) {
    // A node written again in a later round replaces the earlier one; the last round's l0 wins.
    let commands = (1..=NODES)
        .map(|hash| Command::ContextUpsertNode { tenant_hash: 7, node: Box::new(node(hash, round)) })
        .collect();
    let response = engine.batch_execute(crate::types::BatchExecuteRequest { shard_id: SHARD, commands });
    assert!(response.status.ok, "{:?}", response.status);
}

fn context_read(engine: &TemporalEngine) -> Vec<String> {
    (1..=NODES)
        .map(|hash| {
            let response = engine.batch_execute(crate::types::BatchExecuteRequest {
                shard_id: SHARD,
                commands: vec![Command::ContextGetNode { tenant_hash: 7, node_hash: hash }],
            });
            assert!(response.status.ok, "{:?}", response.status);
            let text = format!("{:?}", response.responses);
            // The l0 the node came back with: the part of the answer a stale or missing node would not carry.
            let wanted = format!("round {} of node {hash}", ROUNDS - 1);
            format!("{hash}:{}", text.contains(&wanted))
        })
        .collect()
}

fn context_expected() -> Vec<String> {
    (1..=NODES).map(|hash| format!("{hash}:true")).collect()
}

fn reducer_header() -> CellHeader {
    CellHeader {
        version: HEADER_VERSION,
        key: KeySpec {
            namespace: "ns".to_string(),
            entity: EntityType::U64,
            dimensions: vec![DimSpec { name: "channel".to_string(), ty: DimType::U16, required: true }],
        },
        labels: vec!["slot".to_string()],
        lanes: vec![
            LaneSpec { name: "shown".to_string(), reducer: LaneReducer::Sum },
            LaneSpec { name: "peak".to_string(), reducer: LaneReducer::Max },
        ],
    }
}

fn reducer_key(object: usize) -> String {
    let header = reducer_header();
    encode_key(&header.key, &CellKey { entity: EntityValue::U64(object as u64), dims: vec![Some(DimValue::U16(3))] }).unwrap()
}

fn reducer_cells(object: usize, round: usize) -> Vec<Cell> {
    (0..8u64)
        .map(|m| Cell {
            member: Member::U64(m + 8 * round as u64),
            labels: vec![m % 3],
            lanes: vec![(object as i64 + 1) * (round as i64 + 1), m as i64 + round as i64],
        })
        .collect()
}

const STAMPS: [u64; 2] = [1_000, 2_000];

fn window_reduce_write(engine: &TemporalEngine, round: usize) {
    // Each round MERGES new members into the two samples every key already holds, so a sample that
    // went through a dump is merged into again.
    for object in 0..OBJECTS {
        for stamp in STAMPS {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::FeatureAppendWithPolicy {
                    key: reducer_key(object),
                    points: vec![FeaturePoint {
                        timestamp_ms: stamp,
                        value: encode_value(&reducer_header(), &reducer_cells(object, round)).unwrap(),
                    }],
                    policy: FeatureWritePolicy::MergeReduce,
                    retry_token: None,
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
    }
}

fn window_reduce_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = reducer_key(object);
            let points = match kv_run(engine, Command::FeatureQuery { key, start_ms: 0, end_ms: u64::MAX, count: None }) {
                CommandResponse::FeaturePoints { points } => points,
                other => return format!("{object}:unexpected {other:?}"),
            };
            let mut line = format!("{object}:");
            for point in points {
                line.push_str(&format!("[{}:{:x}]", point.timestamp_ms, fnv(&point.value)));
            }
            line
        })
        .collect()
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325u64, |hash, byte| (hash ^ *byte as u64).wrapping_mul(0x100000001b3))
}

/// The lines the same merges produce on an engine that is never reopened.
fn window_reduce_expected() -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path());
    assert!(engine.load_shard_with(request()).status.ok);
    for round in 0..ROUNDS {
        window_reduce_write(&engine, round);
    }
    window_reduce_read(&engine)
}

fn extra_models() -> Vec<Model> {
    vec![
        Model { name: "context", write_round: context_write, read_all: context_read, expected: context_expected, dump_between_rounds: false },
        Model { name: "window_reduce", write_round: window_reduce_write, read_all: window_reduce_read, expected: window_reduce_expected, dump_between_rounds: false },
    ]
}

fn every_model() -> Vec<Model> {
    let mut all = models();
    all.extend(extra_models());
    all
}

// ---------------------------------------------------------------------------------------------
// the drive
// ---------------------------------------------------------------------------------------------

/// Writes, dumps, trims the log, reopens, and returns what the reopened engine serves.
/// `cycles` is how many storage cycles run before the reopen; 0 is the control that replays.
fn after(model: &Model, cycles: usize) -> (Vec<String>, u64, u64) {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_in(dir.path());
    assert!(engine.load_shard_with(request()).status.ok, "{}: the shard loads", model.name);
    for round in 0..ROUNDS {
        (model.write_round)(&engine, round);
        engine.block_store().roll_slab_for_shard(SHARD).expect("roll the shard's slab");
    }
    let before = engine.write_ahead_log_store().stats(SHARD).persistent_bytes;
    for _ in 0..cycles {
        cycle(&engine);
    }
    let after_trim = engine.write_ahead_log_store().stats(SHARD).persistent_bytes;
    engine.unload_shard(SHARD);
    drop(engine);
    let engine = engine_in(dir.path());
    let loaded = engine.load_shard_with(request());
    assert!(loaded.status.ok, "{}: the reopen loads: {:?}", model.name, loaded.status);
    ((model.read_all)(&engine), before, after_trim)
}

#[test]
fn every_model_reads_back_after_a_dump_a_log_trim_and_a_reopen() {
    let mut trimmed_somewhere = false;
    for model in every_model() {
        let expected = (model.expected)();
        assert!(!expected.is_empty(), "{}: the model expects nothing, so it proves nothing", model.name);
        let (served, before, after_trim) = after(&model, 4);
        assert_eq!(served, expected, "{}: the reopen after a dump and a trim served other contents", model.name);
        eprintln!("  [reopen] {:<14} {} lines, log {before} -> {after_trim} bytes", model.name, served.len());
        trimmed_somewhere |= after_trim < before;
    }
    // NON-VACUITY: the cycles reclaimed log somewhere, so a reopen was reading the dump and not
    // replaying everything.
    assert!(trimmed_somewhere, "no model's log shrank under four storage cycles: the trim never ran");
}

/// THE CONTROL: the same models reopened with no cycle at all are served by replaying the log, so
/// the answers above cannot be an artefact of the models being easy to serve.
#[test]
fn every_model_reads_back_after_a_reopen_that_replays_the_whole_log() {
    for model in every_model() {
        let expected = (model.expected)();
        let (served, before, after_trim) = after(&model, 0);
        assert_eq!(served, expected, "{}: a replay-only reopen served other contents", model.name);
        assert_eq!(before, after_trim, "{}: the control ran a cycle", model.name);
    }
}
