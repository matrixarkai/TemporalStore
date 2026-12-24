// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A VECTOR A CONTEXT RECORD CARRIES IS HELD TO THE SAME BOUND AS A QUERY VECTOR.
//!
//! The traversal query vector was always refused outside 1..=4096 finite values, while the vector a
//! write stored -- `ContextSetNodeEmbedding`, and the inline vector on a node, event, entity or
//! summary -- was not looked at. A stored vector of 100,000 values or a NaN was accepted and then
//! read by the scorer. This drives each door with the boundary sizes, so a refusal cannot come from
//! anything but the dimension or finiteness check, and the accepted sizes prove the bound is not
//! simply "refuse vectors".
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const TENANT: u64 = 7;
const NODE: u64 = 41;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "vector-bound".to_string(),
        shard_uri: "local://vector-bound/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn set_embedding(engine: &TemporalEngine, vector: Vec<f32>, tenant: u64, node: u64) -> crate::types::Status {
    engine
        .execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::ContextSetNodeEmbedding {
                tenant_hash: tenant,
                node_hash: node,
                model_hash: 9,
                vector,
                updated_at_ms: 1_700_000_000_000,
            },
        })
        .status
}

fn node_with(vector: Vec<f32>, summary_vector: Vec<f32>) -> crate::types::ContextNode {
    crate::types::ContextNode {
        node_hash: NODE,
        parent_hash: 3,
        kind: 1,
        canonical_name: "vector_bound_node".to_string(),
        l0: String::new(),
        status: 0,
        last_event_time_ms: 0,
        l1_ref: String::new(),
        raw_metadata_ref: String::new(),
        vector,
        embedding_model_hash: 0,
        embedding_updated_at_ms: 0,
        summary_vector,
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
    }
}

fn upsert(engine: &TemporalEngine, node: crate::types::ContextNode) -> crate::types::Status {
    engine
        .execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(node) },
        })
        .status
}

#[test]
fn a_stored_embedding_is_bounded_in_size_and_finite() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    upsert(&engine, node_with(Vec::new(), Vec::new()));

    // The bound's own edge: 4096 is the last size accepted, 4097 the first refused.
    assert!(set_embedding(&engine, vec![0.5; 4096], TENANT, NODE).ok, "4096 values are in bounds");
    let too_wide = set_embedding(&engine, vec![0.5; 4097], TENANT, NODE);
    assert!(!too_wide.ok);
    assert!(too_wide.message.contains("dimension exceeds maximum"), "{:?}", too_wide);
    // Far past the bound, the size a careless producer sends.
    assert!(!set_embedding(&engine, vec![0.5; 200_000], TENANT, NODE).ok);

    let nan = set_embedding(&engine, vec![0.5, f32::NAN], TENANT, NODE);
    assert!(!nan.ok);
    assert!(nan.message.contains("non-finite"), "{:?}", nan);
    assert!(!set_embedding(&engine, vec![f32::INFINITY], TENANT, NODE).ok);

    // An embedding of nothing, and one with no tenant or node to belong to, is no embedding.
    assert!(set_embedding(&engine, Vec::new(), TENANT, NODE).message.contains("vector is required"));
    assert!(set_embedding(&engine, vec![1.0], 0, NODE).message.contains("tenant_hash"));
    assert!(set_embedding(&engine, vec![1.0], TENANT, 0).message.contains("node_hash"));
}

#[test]
fn a_vector_inline_on_a_record_is_held_to_the_same_bound() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());

    // A node without a vector is the ordinary case and stays accepted; so does one at the edge.
    assert!(upsert(&engine, node_with(Vec::new(), Vec::new())).ok);
    assert!(upsert(&engine, node_with(vec![0.25; 4096], vec![0.25; 4096])).ok);

    let wide = upsert(&engine, node_with(vec![0.25; 4097], Vec::new()));
    assert!(!wide.ok && wide.message.contains("vector dimension exceeds maximum"), "{:?}", wide);
    let wide_summary = upsert(&engine, node_with(Vec::new(), vec![0.25; 4097]));
    assert!(!wide_summary.ok && wide_summary.message.contains("summary_vector"), "{:?}", wide_summary);
    let nan = upsert(&engine, node_with(vec![f32::NAN], Vec::new()));
    assert!(!nan.ok && nan.message.contains("non-finite"), "{:?}", nan);

    // The refused write left the accepted one standing: nothing half-applied.
    let read = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::ContextGetNode { tenant_hash: TENANT, node_hash: NODE },
    });
    match read.response {
        CommandResponse::ContextNode { node: Some(node), .. } => assert_eq!(node.vector.len(), 4096),
        other => panic!("the accepted node must still be served, got {other:?}"),
    }
}

#[test]
fn an_entity_summary_and_event_vector_are_checked_by_their_validators() {
    let mut summary = crate::types::ContextSummary {
        node_hash: NODE,
        level: 1,
        text: String::new(),
        valid_from_ms: 1_700_000_000_000,
        vector: Vec::new(),
        embedding_model_hash: 0,
    };
    assert!(validate_context_summary(&summary).is_ok());
    summary.vector = vec![0.1; 4097];
    assert!(validate_context_summary(&summary).is_err());
    summary.vector = vec![f32::NAN];
    assert!(validate_context_summary(&summary).is_err());
    summary.vector = vec![0.1; 4096];
    assert!(validate_context_summary(&summary).is_ok());

    assert!(validate_context_optional_vector("vector", &[]).is_ok());
    assert!(validate_context_optional_vector("vector", &vec![1.0; 4097]).is_err());
    assert!(validate_context_optional_vector("vector", &[f32::NEG_INFINITY]).is_err());
}
