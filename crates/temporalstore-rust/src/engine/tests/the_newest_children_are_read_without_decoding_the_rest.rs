// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A QUESTION ABOUT THE NEWEST CHILDREN READS THE NEWEST CHILDREN.
//!
//! `ContextQueryChildren` and the traversal's per-parent cut both want the newest N children of a
//! parent, and both used to decode every child the parent held, sort them, and throw away all but
//! N. The cost of a question about ten children grew with the size of the parent. The loader now
//! walks the series from its newest end and stops after N, and this counts the records it decoded
//! (a counter the loader bumps once per decode) next to the answer, so a reader that answered
//! correctly by decoding everything cannot pass.
#![allow(clippy::all)]
use super::*;
use std::sync::atomic::Ordering;

const SHARD: u64 = 1;
const TENANT: u64 = 7;
const PARENT: u64 = 100;
const CHILDREN: u64 = 1200;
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
        table_name: "newest-children".to_string(),
        shard_uri: "local://newest-children/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn children_of(engine: &TemporalEngine, limit: Option<usize>) -> Vec<crate::types::ContextChildRef> {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::ContextQueryChildren { tenant_hash: TENANT, parent_hash: PARENT, limit },
    });
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::ContextChildRefs { refs, .. } => refs,
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn the_newest_children_are_read_without_decoding_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for child in 1..=CHILDREN {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::ContextUpsertChildRef {
                tenant_hash: TENANT,
                child_ref: crate::types::ContextChildRef {
                    parent_hash: PARENT,
                    child_hash: child,
                    updated_at_ms: BASE_MS + child * 10,
                },
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }

    let before = crate::engine::context::CONTEXT_CHILD_DECODES.load(Ordering::Relaxed);
    let newest = children_of(&engine, Some(10));
    let decoded = crate::engine::context::CONTEXT_CHILD_DECODES.load(Ordering::Relaxed) - before;
    let hashes: Vec<u64> = newest.iter().map(|child| child.child_hash).collect();
    assert_eq!(hashes, (CHILDREN - 9..=CHILDREN).collect::<Vec<u64>>(), "the newest ten, oldest of them first");
    assert_eq!(decoded, 10, "ten children asked, ten decoded -- not the {CHILDREN} the parent holds");

    // The default limit keeps its meaning, and a limit past the parent's size still answers it all.
    assert_eq!(children_of(&engine, None).len(), 100);
    let widest = children_of(&engine, Some(1000));
    assert_eq!(widest.len(), 1000);
    assert_eq!(widest.last().unwrap().child_hash, CHILDREN);
    assert_eq!(widest.first().unwrap().child_hash, CHILDREN - 999);
}
