// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! `time_bucket_ms` FILES A REF INTO ITS OWN COMPACT SERIES, SEPARATE FROM THE UNTAGGED ONE.
//!
//! Zero is the untagged series every ref has always been filed into. A non-zero bucket files into
//! a series named by that bucket alone, so two refs naming different buckets land in different
//! series and a query naming one bucket does not see the other's refs -- nor the untagged series'.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const TENANT: u64 = 7;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "time-bucketed-index".to_string(),
        shard_uri: "local://time-bucketed-index/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn write_ref(engine: &TemporalEngine, event_id_hash: u64, time_bucket_ms: u64) {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::ContextWriteIndexRef {
            tenant_hash: TENANT,
            index_name: "status".to_string(),
            index_value_hash: 9,
            scope_hash: 0,
            event_time_ms: 1_700_000_000_000 + event_id_hash,
            index_ref: crate::types::ContextIndexRef {
                primary_node_hash: 1,
                primary_event_time_ms: 1_700_000_000_000 + event_id_hash,
                event_id_hash,
            },
            time_bucket_ms,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

fn query_refs(engine: &TemporalEngine, time_bucket_ms: u64) -> Vec<u64> {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::ContextQueryIndex {
            tenant_hash: TENANT,
            index_name: "status".to_string(),
            index_value_hash: 9,
            scope_hash: 0,
            start_time_ms: 0,
            end_time_ms: 4_000_000_000_000,
            limit: None,
            time_bucket_ms,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::ContextIndexRefs { refs, .. } => {
            refs.into_iter().map(|r| r.event_id_hash).collect()
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn a_bucketed_ref_is_isolated_from_the_untagged_series_and_other_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());

    write_ref(&engine, 1, 0); // untagged, as every ref has always been filed
    write_ref(&engine, 2, 1_700_000_000_000);
    write_ref(&engine, 3, 1_700_000_060_000);

    assert_eq!(query_refs(&engine, 0), vec![1], "the untagged series holds only the untagged ref");
    assert_eq!(query_refs(&engine, 1_700_000_000_000), vec![2]);
    assert_eq!(query_refs(&engine, 1_700_000_060_000), vec![3]);
    // A bucket nothing was written to answers empty, not a fallback to the untagged series.
    assert!(query_refs(&engine, 999).is_empty());
}

fn ref_command(index_name: &str, time_bucket_ms: u64) -> Command {
    Command::ContextWriteIndexRef {
        tenant_hash: TENANT,
        index_name: index_name.to_string(),
        index_value_hash: 9,
        scope_hash: 0,
        event_time_ms: 1_700_000_000_001,
        index_ref: crate::types::ContextIndexRef {
            primary_node_hash: 1,
            primary_event_time_ms: 1_700_000_000_001,
            event_id_hash: 5,
        },
        time_bucket_ms,
    }
}

/// The bucket travels in the protobuf record: a bucketed write comes back with its bucket, an
/// untagged write comes back untagged, and the cost is read off the encoded size at three index
/// name lengths. An untagged write carries no bucket field at all (zero is the field's absence),
/// so its record is the size it always was; a bucketed one adds exactly one tag byte and the
/// bucket's varint.
#[test]
fn the_bucket_is_carried_in_the_record_and_costs_seven_bytes_only_when_present() {
    use prost::Message;
    let bucket = 1_700_000_000_000u64; // a six-byte varint
    let mut rows = Vec::new();
    for name_len in [4usize, 16, 64] {
        let name = "n".repeat(name_len);
        let untagged = ref_command(&name, 0);
        let tagged = ref_command(&name, bucket);
        let untagged_proto = crate::shared_store::command_to_sdk_proto(&untagged).expect("untagged maps");
        let tagged_proto = crate::shared_store::command_to_sdk_proto(&tagged).expect("tagged maps");
        assert_eq!(crate::sdk::sdk_command_to_types(untagged_proto.clone()).unwrap(), untagged);
        assert_eq!(crate::sdk::sdk_command_to_types(tagged_proto.clone()).unwrap(), tagged);
        let (before, after) = (untagged_proto.encoded_len(), tagged_proto.encoded_len());
        assert_eq!(after - before, 7, "name length {name_len}: one tag byte plus a six-byte varint");
        rows.push((name_len, before, after));
    }
    println!("CONTEXT_WRITE_INDEX_REF encoded bytes per write (name_len, untagged, bucketed): {rows:?}");
}

/// Every ref written under a bucket is still found, in its own bucket, after the engine is dropped
/// and the shard is loaded again from the same directory.
#[test]
fn every_ref_is_read_back_from_its_own_bucket_after_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let buckets = [0u64, 1_700_000_000_000, 1_700_000_060_000, 1_700_000_120_000];
    {
        let engine = open(dir.path());
        for (i, bucket) in buckets.iter().enumerate() {
            for k in 0..25u64 {
                write_ref(&engine, (i as u64) * 100 + k + 1, *bucket);
            }
        }
    }
    let engine = open(dir.path());
    for (i, bucket) in buckets.iter().enumerate() {
        let mut found = query_refs(&engine, *bucket);
        found.sort();
        let expected: Vec<u64> = (0..25u64).map(|k| (i as u64) * 100 + k + 1).collect();
        assert_eq!(found, expected, "bucket {bucket} after a reopen");
    }
}
