// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! AN ENTITY VALUE MAY BE SIXTEEN KIBIBYTES, AND NOT ONE BYTE MORE.
//!
//! The cap was 4096, so an entity whose value ran 4097 to 16384 bytes -- a long extracted passage
//! held as an attribute -- was refused. It is 16 KiB now. This drives the edge on both sides, then
//! reads the largest accepted value back whole, so "accepted" cannot mean "accepted and cut".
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
        table_name: "entity-cap".to_string(),
        shard_uri: "local://entity-cap/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn entity(hash: u64, value_bytes: usize) -> crate::types::ContextEntity {
    crate::types::ContextEntity {
        entity_hash: hash,
        node_hash: NODE,
        entity_type: 1,
        name: "long_value".to_string(),
        value: "v".repeat(value_bytes),
        updated_at_ms: 1_700_000_000_000,
        valid_from_ms: 1_700_000_000_000,
        confidence: 0.5,
        source_event_hashes: Vec::new(),
        vector: Vec::new(),
        embedding_model_hash: 0,
    }
}

fn upsert(engine: &TemporalEngine, entity: crate::types::ContextEntity) -> crate::types::Status {
    engine
        .execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::ContextUpsertEntity { tenant_hash: TENANT, entity },
        })
        .status
}

#[test]
fn an_entity_value_is_served_to_sixteen_kib_and_refused_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    // The old bound's edge and the first size past it are both served now.
    assert!(upsert(&engine, entity(1, 4096)).ok);
    assert!(upsert(&engine, entity(2, 4097)).ok, "4097 was the first refused size under the old cap");
    assert!(upsert(&engine, entity(3, 16 * 1024)).ok);
    let over = upsert(&engine, entity(4, 16 * 1024 + 1));
    assert!(!over.ok && over.message.contains("entity value"), "{:?}", over);
    // The size a careless producer sends.
    assert!(!upsert(&engine, entity(5, 1024 * 1024)).ok);

    let read = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::ContextGetEntity { tenant_hash: TENANT, node_hash: NODE, entity_hash: 3 },
    });
    match read.response {
        CommandResponse::ContextEntity { entity: Some(entity), .. } => {
            assert_eq!(entity.value.len(), 16 * 1024, "the largest accepted value reads back whole")
        }
        other => panic!("the entity must be served, got {other:?}"),
    }
}
