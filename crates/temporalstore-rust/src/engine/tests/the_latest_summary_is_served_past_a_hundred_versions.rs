// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE LATEST SUMMARY OF A NODE IS THE LATEST, HOWEVER MANY VERSIONS THE NODE HAS.
//!
//! `ContextQueryNodeContext` named the latest summary by loading the node's summaries and taking
//! the largest `valid_from_ms`. The load is bounded to the first 100 in time order, so once a node
//! held more than 100 versions at one level the answer was the 100th, not the newest. The write
//! below puts 250 versions on one node and asks at several `as_of` points, so an answer can only
//! be right if the newest entry at or before `as_of` was read, wherever it sits in the series.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const TENANT: u64 = 7;
const NODE: u64 = 41;
const VERSIONS: u64 = 250;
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
        table_name: "latest-summary".to_string(),
        shard_uri: "local://latest-summary/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn summary(version: u64, level: u32) -> crate::types::ContextSummary {
    crate::types::ContextSummary {
        node_hash: NODE,
        level,
        text: format!("version-{version}"),
        valid_from_ms: BASE_MS + version * 1000,
        vector: Vec::new(),
        embedding_model_hash: 0,
    }
}

fn latest_text(engine: &TemporalEngine, level: u32, as_of_ms: u64) -> Option<String> {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::ContextQueryNodeContext {
            tenant_hash: TENANT,
            node_hash: NODE,
            summary_level: Some(level),
            as_of_ms,
            cold_start_time_ms: 0,
            cold_end_time_ms: 0,
            compression_limit: None,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::ContextNodeContext { overall_summary, .. } => overall_summary.map(|s| s.text),
        other => panic!("unexpected response {other:?}"),
    }
}

#[test]
fn the_newest_summary_is_served_past_a_hundred_versions() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for version in 0..VERSIONS {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::ContextUpsertSummary { tenant_hash: TENANT, summary: summary(version, 1) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    // A different level holds one version: it must not leak into level 1's answer.
    let other = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::ContextUpsertSummary { tenant_hash: TENANT, summary: summary(9_999, 2) },
    });
    assert!(other.status.ok);

    let far_future = BASE_MS + 10_000_000;
    // The answer a bounded-to-100 read gave was "version-99"; only a read of the newest entry gives 249.
    assert_eq!(latest_text(&engine, 1, far_future).as_deref(), Some("version-249"));
    // As-of in the middle of the series, past the 100th entry and before the last.
    assert_eq!(latest_text(&engine, 1, BASE_MS + 180 * 1000).as_deref(), Some("version-180"));
    // As-of inside the first hundred still answers from there.
    assert_eq!(latest_text(&engine, 1, BASE_MS + 42 * 1000 + 500).as_deref(), Some("version-42"));
    // Before every version: no summary.
    assert_eq!(latest_text(&engine, 1, BASE_MS - 1), None);
    assert_eq!(latest_text(&engine, 2, far_future).as_deref(), Some("version-9999"));
}
