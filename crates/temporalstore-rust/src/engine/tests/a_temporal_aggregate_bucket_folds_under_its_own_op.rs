// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A TEMPORAL-AGGREGATE BUCKET FOLDS REPEATED WRITES UNDER ITS OWN OP, AND A QUERY'S WINDOW IS BOUNDED.
//!
//! Three write ops (COUNT, SUM, MAX) land in the series `(key, metric, dimensions, bucket_width_ms)`
//! names, keyed by bucket start; dimension order does not change the series. A query folds the
//! window under its own op and is capped at `TEMPORAL_AGGREGATE_MAX_BUCKETS`, reporting `truncated`
//! rather than growing its answer with the window -- driven here with one bucket over the cap.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "temporal-aggregate".to_string(),
        shard_uri: "local://temporal-aggregate/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn incr(
    engine: &TemporalEngine,
    dims: &[(&str, &str)],
    timestamp_ms: u64,
    value: i64,
    op: crate::types::TemporalAggregateOp,
) -> crate::types::CommandResponse {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::TemporalAggregateIncr {
            key: "k".to_string(),
            metric: "m".to_string(),
            dimensions: dims.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect(),
            timestamp_ms,
            bucket_width_ms: 1_000,
            value,
            op,
            ttl_ms: None,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn query(engine: &TemporalEngine, start_ms: u64, end_ms: u64, op: crate::types::TemporalAggregateOp) -> crate::types::CommandResponse {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::TemporalAggregateQuery {
            key: "k".to_string(),
            metric: "m".to_string(),
            dimensions: vec![("b".to_string(), "2".to_string()), ("a".to_string(), "1".to_string())],
            bucket_width_ms: 1_000,
            start_ms,
            end_ms,
            op,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

#[test]
fn a_bucket_folds_under_its_own_op_regardless_of_dimension_order() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    use crate::types::TemporalAggregateOp as Op;
    let dims_ab = [("a", "1"), ("b", "2")];
    let dims_ba = [("b", "2"), ("a", "1")];

    let first = incr(&engine, &dims_ab, 10_500, 3, Op::Sum);
    match first {
        CommandResponse::TemporalAggregate { value, bucket_start_ms, has_value, .. } => {
            assert!(has_value);
            assert_eq!(bucket_start_ms, 10_000);
            assert_eq!(value, 3);
        }
        other => panic!("unexpected {other:?}"),
    }
    // Same bucket, dimensions reversed: it must land in the SAME series.
    let second = incr(&engine, &dims_ba, 10_900, 4, Op::Sum);
    assert!(matches!(second, CommandResponse::TemporalAggregate { value: 7, has_value: true, .. }), "{second:?}");

    match query(&engine, 10_000, 11_000, Op::Sum) {
        CommandResponse::TemporalAggregate { value, has_value, truncated, .. } => {
            assert!(has_value && !truncated);
            assert_eq!(value, 7);
        }
        other => panic!("unexpected {other:?}"),
    }

    // MAX compares against the bucket's own value, a different bucket (11_xxx).
    incr(&engine, &dims_ab, 11_200, 9, Op::Max);
    incr(&engine, &dims_ab, 11_300, 2, Op::Max);
    match query(&engine, 11_000, 12_000, Op::Max) {
        CommandResponse::TemporalAggregate { value, .. } => assert_eq!(value, 9),
        other => panic!("unexpected {other:?}"),
    }

    // COUNT: two writes to a fresh bucket both increment occurrences.
    incr(&engine, &dims_ab, 12_100, 0, Op::Count);
    incr(&engine, &dims_ab, 12_200, 0, Op::Count);
    match query(&engine, 12_000, 13_000, Op::Count) {
        CommandResponse::TemporalAggregate { value, .. } => assert_eq!(value, 2),
        other => panic!("unexpected {other:?}"),
    }

    // A window with nothing in it answers no value, not zero.
    match query(&engine, 90_000, 91_000, Op::Sum) {
        CommandResponse::TemporalAggregate { has_value, .. } => assert!(!has_value),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn a_query_window_past_the_bound_is_truncated_not_grown() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    use crate::types::TemporalAggregateOp as Op;
    let cap = crate::engine::constants::TEMPORAL_AGGREGATE_MAX_BUCKETS;
    for i in 0..=cap {
        incr(&engine, &[("a", "1"), ("b", "2")], (i as u64) * 1_000 + 500, 1, Op::Sum);
    }
    match query(&engine, 0, (cap as u64 + 1) * 1_000, Op::Sum) {
        CommandResponse::TemporalAggregate { value, truncated, .. } => {
            assert_eq!(value, cap as i64, "the scan stopped at the cap, not at the window's end");
            assert!(truncated, "a window holding one more bucket than the cap must say so");
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn an_overflowing_sum_leaves_the_bucket_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    use crate::types::TemporalAggregateOp as Op;
    // The same series `query` asks for: dimension order does not matter, but the set does.
    let dims = [("a", "1"), ("b", "2")];
    incr(&engine, &dims, 1_500, i64::MAX, Op::Sum);
    let overflowed = incr(&engine, &dims, 1_600, 1, Op::Sum);
    assert!(matches!(overflowed, CommandResponse::TemporalAggregate { has_value: false, .. }), "{overflowed:?}");
    match query(&engine, 1_000, 2_000, Op::Sum) {
        CommandResponse::TemporalAggregate { value, .. } => assert_eq!(value, i64::MAX, "the refused write did not change the bucket"),
        other => panic!("unexpected {other:?}"),
    }
}

fn incr_command(dims: usize, op: crate::types::TemporalAggregateOp, ttl_ms: Option<u64>) -> Command {
    Command::TemporalAggregateIncr {
        key: "k".to_string(),
        metric: "m".to_string(),
        dimensions: (0..dims).map(|i| (format!("d{i}"), format!("v{i}"))).collect(),
        timestamp_ms: 1_700_000_000_500,
        bucket_width_ms: 1_000,
        value: -7,
        op,
        ttl_ms,
    }
}

/// The record a write leaves in the shared log is a protobuf message, field for field: every op,
/// dimensions present and absent, a ttl of zero kept distinct from no ttl, and an unspecified op
/// refused by name rather than defaulted to a fold. Prints the encoded size at three dimension
/// counts so the per-write bytes can be read off a `--nocapture` run.
#[test]
fn an_incr_is_a_protobuf_message_and_comes_back_field_for_field() {
    use crate::types::TemporalAggregateOp as Op;
    use prost::Message;
    let mut sizes = Vec::new();
    for dims in [0usize, 2, 8] {
        for op in [Op::Count, Op::Sum, Op::Min, Op::Max] {
            for ttl in [None, Some(0), Some(60_000)] {
                let command = incr_command(dims, op, ttl);
                let proto = crate::shared_store::command_to_sdk_proto(&command)
                    .expect("a temporal-aggregate write must have a protobuf encoding");
                let back = crate::sdk::sdk_command_to_types(proto.clone()).unwrap();
                assert_eq!(back, command, "dims={dims} op={op:?} ttl={ttl:?}");
                if op == Op::Sum && ttl.is_none() {
                    sizes.push((dims, proto.encoded_len()));
                }
            }
        }
    }
    println!("TEMPORAL_AGGREGATE_INCR encoded bytes per write (dims, bytes): {sizes:?}");
    assert!(sizes[0].1 < sizes[1].1 && sizes[1].1 < sizes[2].1, "{sizes:?}");

    let mut unspecified = crate::shared_store::command_to_sdk_proto(&incr_command(1, Op::Sum, None)).unwrap();
    if let Some(crate::sdk::v1::command::Kind::TemporalAggregateIncr(message)) = unspecified.kind.as_mut() {
        message.op = 0;
    } else {
        panic!("the mapping did not produce a TemporalAggregateIncr message");
    }
    let refusal = crate::sdk::sdk_command_to_types(unspecified).expect_err("an unspecified op must be refused");
    assert!(refusal.message().contains("op"), "{}", refusal.message());
}

/// Every bucket a write left is still there, with its value, after the engine is dropped and the
/// shard is loaded again from the same directory: the write reached the log as a record the
/// reader understands, not only the in-memory series.
#[test]
fn every_bucket_written_is_read_back_after_a_reopen() {
    use crate::types::TemporalAggregateOp as Op;
    let dir = tempfile::tempdir().unwrap();
    let mut expected = Vec::new();
    {
        let engine = open(dir.path());
        for i in 0..40u64 {
            incr(&engine, &[("a", "1"), ("b", "2")], i * 1_000 + 100, 3, Op::Sum);
            incr(&engine, &[("a", "1"), ("b", "2")], i * 1_000 + 200, 4, Op::Sum);
        }
        for window in [(0u64, 10_000u64), (10_000, 40_000), (0, 40_000)] {
            expected.push((window, query(&engine, window.0, window.1, Op::Sum)));
        }
    }
    let engine = open(dir.path());
    for (window, before) in expected {
        let after = query(&engine, window.0, window.1, Op::Sum);
        assert_eq!(after, before, "window {window:?} differs after a reopen");
        match after {
            crate::types::CommandResponse::TemporalAggregate { value, has_value, truncated, .. } => {
                assert!(has_value && !truncated);
                assert_eq!(value, 7 * ((window.1 - window.0) / 1_000) as i64, "seven per bucket, buckets of one second");
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
