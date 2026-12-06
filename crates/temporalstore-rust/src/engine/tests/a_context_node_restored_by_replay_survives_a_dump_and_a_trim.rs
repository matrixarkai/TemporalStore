// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CONTEXT NODE THAT ONLY THE LOG HOLDS, RESTORED BY A RESTART, MUST SURVIVE A DUMP AND A TRIM.
//!
//! A context node written and never dumped exists only in the write-ahead log. A restart restores
//! it by replay, and the replay arm installs its element row into the resident `hashes` map without
//! filing a block entry for it. A dump then writes a record from what the resident maps and the
//! bucket index hold, a log trim removes the node's own log record once a frontier passes it, and
//! the next restart has to find the node in that dump record alone. The load keeps a carried
//! container element only while the block at its address is in the live set built from the bucket
//! index, so the question is whether a node installed by replay is still served after all three.
//!
//! WHAT THIS DRIVES, in two orders that differ only in whether a restart sits between the write and
//! the dump:
//!
//!   * REPLAY FIRST (the question): write the node, flush the log, DO NOT dump, reopen (the node is
//!     now restored by replay only), write filler strings, run a completing dump, reclaim the log
//!     past the node's record, reopen again, ask for the node.
//!   * DUMP FIRST (the control): the same writes with no restart before the dump. The node is then
//!     in the bucket index when the dump runs; this order proves the fixture can see a survival.
//!
//! Each order asserts the node is served before the dump, that the dump recorded a frontier, and that
//! the reclaim removed records, so a clean final read cannot come from a trim that never happened.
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
        table_name: "node-by-replay".to_string(),
        shard_uri: "local://node-by-replay/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard {SHARD}: {:?}", response.status);
    let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: SHARD, config }).ok);
    engine
}

fn the_node() -> crate::types::ContextNode {
    crate::types::ContextNode {
        node_hash: NODE,
        parent_hash: 3,
        kind: 1,
        canonical_name: "node_under_replay".to_string(),
        l0: "a node only the log holds".to_string(),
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

fn write_node(engine: &TemporalEngine) {
    let response = engine.batch_execute(crate::types::BatchExecuteRequest {
        shard_id: SHARD,
        commands: vec![Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(the_node()) }],
    });
    assert!(response.status.ok, "the node write must ack: {:?}", response.status);
}

fn write_fillers(engine: &TemporalEngine) {
    for item in 0..32 {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("filler-{item:03}"), value: vec![b'f'; 48] },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

/// What `ContextGetNode` answers for the node: the node itself, or None.
fn served_node(engine: &TemporalEngine) -> Option<crate::types::ContextNode> {
    let response = engine.batch_execute(crate::types::BatchExecuteRequest {
        shard_id: SHARD,
        commands: vec![Command::ContextGetNode { tenant_hash: TENANT, node_hash: NODE }],
    });
    assert!(response.status.ok, "the read itself must ack: {:?}", response.status);
    response.responses.into_iter().find_map(|r| match r.response {
        CommandResponse::ContextNode { node, .. } => node,
        _ => None,
    })
}

/// Does the resident hashes map hold the node's element row, and does the bucket index hold a block
/// entry naming the node's object key? Printed so a failure shows which half was missing.
fn resident_and_indexed(engine: &TemporalEngine) -> (bool, bool) {
    let node_key = format!("ctx:node:{TENANT}:{NODE}");
    engine.shards.with_state_mut(SHARD, |state| {
        let shard = state.expect("shard is loaded");
        let resident = shard
            .bucket_index
            .hashes
            .get(node_key.as_str())
            .map(|fields| fields.get("meta").is_some())
            .unwrap_or(false);
        let named = super::BlockObjects::of(&shard.bucket_index);
        let mut indexed = false;
        for (bucket_id, bucket) in &shard.bucket_index.bucket_map {
            for (handle, _block) in &bucket.block_index {
                if named.at(*bucket_id, *handle).as_ref() == node_key.as_str() {
                    indexed = true;
                }
            }
        }
        (resident, indexed)
    })
}

/// Returns (the node as served after the final reopen, log records the reclaim removed).
fn run(restart_before_the_dump: bool) -> Option<crate::types::ContextNode> {
    let dir = tempfile::tempdir().unwrap();
    let removed;
    {
        let mut engine = open(dir.path());
        write_node(&engine);
        engine.write_ahead_log_store().flush(SHARD).unwrap();
        let (source_records, truncated) = engine.wal_store()
            .scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(source_records.len(), 1, "the node must have one actual source record");
        let source_sequence = source_records[0].1.sequence;
        assert!(source_sequence > 0);
        if restart_before_the_dump {
            // THE NODE IS NOW IN THE LOG AND NOWHERE ELSE: no dump has run, so a reopen restores it
            // by replay alone.
            drop(engine);
            engine = open(dir.path());
            let (resident, indexed) = resident_and_indexed(&engine);
            println!("AFTER REPLAY: resident row={resident} bucket-index block entry={indexed}");
        }
        assert_eq!(
            Some(the_node()),
            served_node(&engine),
            "CONTROL: the node is not served before the dump, so the fixture never built the state"
        );

        write_fillers(&engine);
        engine.write_ahead_log_store().flush(SHARD).unwrap();

        engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
        assert!(
            engine.index_log_store.dumped_wal_sequence(SHARD).unwrap().is_some(),
            "CONTROL: the completing dump recorded no frontier, so nothing could be trimmed"
        );
        let (resident, indexed) = resident_and_indexed(&engine);
        println!("AFTER THE DUMP: resident row={resident} bucket-index block entry={indexed}");
        assert!(resident && indexed, "the dump must retain both served and filed node views");

        if restart_before_the_dump {
            // Recovery persisted an older served base. The newer bucket image cannot
            // release a carrier still named by that independently recoverable base.
            assert_eq!(crate::engine::base_checkpoint_anchor::checked_wal_floor(
                &engine.index_path(SHARD)).unwrap(), Some(source_sequence));
            let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
            let blocked = engine.apply_storage_wal_reclaim(plan);
            assert_eq!(blocked.wal_records_removed, 0,
                "the old served base must keep its original carrier: {blocked:?}");
            let (retained, truncated) = engine.wal_store()
                .scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
            assert!(!truncated);
            assert_eq!(retained.iter().find(|(_, record)| record.sequence == source_sequence),
                source_records.first(), "the exact source record must survive refusal");
            assert_eq!(served_node(&engine), Some(the_node()));
        }
        // Replace the actual served base, not merely a bucket image. This real
        // catalog publication makes the old node carrier redundant for recovery.
        assert!(engine.dump_index_catalog(SHARD), "the replacement catalog must complete");
        assert!(crate::engine::base_checkpoint_anchor::checked_wal_floor(
            &engine.index_path(SHARD)).unwrap().is_none_or(|floor| floor > source_sequence),
            "the replacement base must no longer name the node's source record");

        let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
        let report = engine.apply_storage_wal_reclaim(plan);
        removed = report.wal_records_removed as usize;
        assert!(removed > 0, "the actual source record must be reclaimed: {report:?}");
        let (remaining, truncated) = engine.wal_store()
            .scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert!(remaining.iter().all(|(_, record)| record.sequence > source_sequence),
            "a successful final read must not come from the original node record");
    }
    println!("the reclaim removed {removed} log records (restart before the dump: {restart_before_the_dump})");
    assert!(removed > 0, "the reclaim removed no record, so a clean reopen proves nothing");

    let reopened = open(dir.path());
    let (resident, indexed) = resident_and_indexed(&reopened);
    println!("AFTER THE FINAL REOPEN: resident row={resident} bucket-index block entry={indexed}");
    served_node(&reopened)
}

#[test]
fn a_context_node_restored_by_replay_is_still_served_after_a_dump_a_trim_and_a_reopen() {
    let served = run(true);
    assert_eq!(
        Some(the_node()),
        served,
        "DATA LOSS: a context node restored by replay, then dumped, then trimmed from the log, was \
         not served with its exact content after a reopen"
    );
}

#[test]
fn a_context_node_written_by_a_command_and_dumped_is_still_served_after_a_trim_and_a_reopen() {
    let served = run(false);
    assert_eq!(
        Some(the_node()),
        served,
        "CONTROL FAILED: a node written by the command path and dumped was lost by a trim and a reopen"
    );
}
