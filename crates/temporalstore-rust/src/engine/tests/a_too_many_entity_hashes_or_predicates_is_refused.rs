// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! TWO BATCH FIELDS THAT WERE NAMED BUT NEVER COUNTED: `ContextWriteExtractedEvent`'s
//! `indexes.entity_hashes` and `ContextQueryIndexIntersection`'s `predicates`.
//!
//! Every element was validated (non-zero, individually well-formed), but neither list's LENGTH
//! was. Both now share the same bound every other small-list field in this file already uses
//! (`CONTEXT_MAX_FILTER_VALUES`, 32), refused whole rather than truncated -- a write that silently
//! dropped entity links past some count would lose index data with nothing in the response saying
//! so, and a query answered from a truncated predicate list would answer a different question than
//! the one asked.
#![allow(clippy::all)]
use super::*;

fn open() -> TemporalEngine {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine
}

fn extracted_event_with_entity_hashes(entity_hashes: Vec<u64>) -> Command {
    Command::ContextWriteExtractedEvent {
        tenant_hash: 11,
        node_hash: 42,
        event: Box::new(ContextEvent {
            event_id_hash: 701,
            event_time_ms: 1_781_500_000_000,
            ingestion_time_ms: 1_781_500_000_000,
            kind: 7,
            event_type: 7,
            actor_hash: 0,
            status: 1,
            valid_until_ms: 0,
            confidence: 0.9,
            importance: 0.8,
            text: "event".to_string(),
            source_ref: String::new(),
            related_node_hashes: Vec::new(),
            compact_attrs: Vec::new(),
            vector: Vec::new(),
            embedding_model_hash: 0,
        }),
        indexes: ContextExtractedEventIndexes {
            scope_hash: 0,
            entity_hashes,
            status_hash: 0,
            source_hash: 0,
            event_time_bucket_ms: 0,
            disabled_indexes: vec![
                InternalContextIndex::EventKind,
                InternalContextIndex::Status,
                InternalContextIndex::Source,
                InternalContextIndex::EventTimeBucket,
            ],
        },
        first_write_only: false,
        cold_storage: false,
    }
}

#[test]
fn exactly_the_cap_of_entity_hashes_is_accepted() {
    let engine = open();
    let entity_hashes: Vec<u64> = (1..=32).collect();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: extracted_event_with_entity_hashes(entity_hashes),
    });
    assert!(response.status.ok, "{:?}", response.status);
}

#[test]
fn one_more_entity_hash_than_the_cap_is_refused() {
    let engine = open();
    let entity_hashes: Vec<u64> = (1..=33).collect();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: extracted_event_with_entity_hashes(entity_hashes),
    });
    assert!(!response.status.ok);
    assert_eq!(response.status.code, "invalid_argument");
    assert!(response.status.message.contains("entity_hashes"), "{:?}", response.status);
}

fn predicate(index_value_hash: u64) -> crate::types::ContextIndexLookup {
    crate::types::ContextIndexLookup {
        index_name: "entity".to_string(),
        index_value_hash,
        scope_hash: 0,
        start_time_ms: 1,
        end_time_ms: 2,
    }
}

#[test]
fn exactly_the_cap_of_predicates_is_accepted() {
    let engine = open();
    let predicates: Vec<crate::types::ContextIndexLookup> = (1..=32).map(predicate).collect();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryIndexIntersection {
            tenant_hash: 11,
            predicates,
            limit: Some(10),
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

#[test]
fn one_more_predicate_than_the_cap_is_refused() {
    let engine = open();
    let predicates: Vec<crate::types::ContextIndexLookup> = (1..=33).map(predicate).collect();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextQueryIndexIntersection {
            tenant_hash: 11,
            predicates,
            limit: Some(10),
        },
    });
    assert!(!response.status.ok);
    assert_eq!(response.status.code, "invalid_argument");
    assert!(response.status.message.contains("predicates"), "{:?}", response.status);
}
