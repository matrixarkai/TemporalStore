// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A BATCH COMMAND NAMES AT MOST A THOUSAND IDS, AND A LIMIT OF ZERO IS THE DEFAULT LIMIT.
//!
//! Five context commands take a list of ids and did lookups for however many it held: one command,
//! one shard-lock hold, N reads. Each is refused whole above the bound a `limit` already has, since
//! answering for a prefix of what was asked would be a wrong answer. The bound's own edge is driven
//! (1000 served, 1001 refused) so a refusal cannot come from anything but the count.
//!
//! And `limit: Some(0)` returned ONE row, because the limit was clamped up to one; it now means "no
//! limit given", which is the default of 100, observed here as 100 summaries out of 150.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const TENANT: u64 = 7;
const NODE: u64 = 41;
const BASE_MS: u64 = 1_700_000_000_000;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "id-count".to_string(),
        shard_uri: "local://id-count/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> crate::types::ExecuteResponse {
    engine.execute(ExecuteRequest { shard_id: SHARD, command })
}

fn ids(count: u64) -> Vec<u64> {
    (1..=count).collect()
}

#[test]
fn a_batch_of_ids_is_served_at_a_thousand_and_refused_at_a_thousand_and_one() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let commands = |count: u64| -> Vec<(&'static str, Command)> {
        vec![
            ("get_nodes", Command::ContextGetNodes { tenant_hash: TENANT, node_hashes: ids(count) }),
            (
                "node_embeddings",
                Command::ContextQueryNodeEmbeddings { tenant_hash: TENANT, node_hashes: ids(count) },
            ),
            (
                "vector_projections",
                Command::ContextQueryNodeVectorProjections { tenant_hash: TENANT, node_hashes: ids(count) },
            ),
            (
                "summary_vectors",
                Command::ContextQuerySummaryVectors {
                    tenant_hash: TENANT,
                    node_hashes: ids(count),
                    level: 1,
                    as_of_ms: BASE_MS,
                },
            ),
            (
                "events_by_ids",
                Command::ContextQueryEventsByIds {
                    tenant_hash: TENANT,
                    node_hash: NODE,
                    event_id_hashes: ids(count),
                    limit: None,
                },
            ),
        ]
    };
    for (name, command) in commands(1000) {
        let response = run(&engine, command);
        assert!(response.status.ok, "{name} at 1000 ids must be served: {:?}", response.status);
    }
    for (name, command) in commands(1001) {
        let response = run(&engine, command);
        assert!(!response.status.ok, "{name} at 1001 ids must be refused");
        assert!(response.status.message.contains("exceeds maximum"), "{name}: {:?}", response.status);
    }
    // Far past the bound, the size an unbounded caller sends.
    for (name, command) in commands(50_000) {
        assert!(!run(&engine, command).status.ok, "{name} at 50,000 ids must be refused");
    }
}

#[test]
fn a_limit_of_zero_is_the_default_limit_not_one_row() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for version in 0..150u64 {
        let summary = crate::types::ContextSummary {
            node_hash: NODE,
            level: 1,
            text: format!("v{version}"),
            valid_from_ms: BASE_MS + version * 1000,
            vector: Vec::new(),
            embedding_model_hash: 0,
        };
        assert!(run(&engine, Command::ContextUpsertSummary { tenant_hash: TENANT, summary }).status.ok);
    }
    let count = |limit: Option<usize>| -> usize {
        let response = run(
            &engine,
            Command::ContextQuerySummaries {
                tenant_hash: TENANT,
                node_hash: NODE,
                level: 1,
                as_of_ms: BASE_MS + 10_000_000,
                limit,
            },
        );
        assert!(response.status.ok, "{:?}", response.status);
        match response.response {
            CommandResponse::ContextSummaries { summaries, .. } => summaries.len(),
            other => panic!("unexpected {other:?}"),
        }
    };
    assert_eq!(count(Some(0)), 100, "zero is the default of 100");
    assert_eq!(count(None), 100);
    assert_eq!(count(Some(7)), 7);
    assert_eq!(count(Some(1000)), 150);
}
