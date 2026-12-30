// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::types::{CommandResponse, TemporalAggregateOp::Count};

#[test]
fn temporal_query_includes_partially_overlapping_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let run = |command| {
        let result = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        assert!(result.status.ok, "{:?}", result.status);
        result.response
    };
    for (timestamp_ms, value) in [(307, 9), (107, 7), (207, 0)] {
        let receipt = run(Command::TemporalAggregateIncr {
            key: "user".into(),
            metric: "views".into(),
            dimensions: vec![],
            timestamp_ms,
            bucket_width_ms: 100,
            value,
            op: Count,
            ttl_ms: None,
        });
        assert!(matches!(
            receipt,
            CommandResponse::TemporalAggregate {
                has_value: true,
                truncated: false,
                ..
            }
        ));
    }
    for (start_ms, end_ms, expected) in
        [(101, 200, 7), (199, 201, 8), (200, 300, 1), (201, 301, 10)]
    {
        let response = run(Command::TemporalAggregateQuery {
            key: "user".into(),
            metric: "views".into(),
            dimensions: vec![],
            bucket_width_ms: 100,
            start_ms,
            end_ms,
            op: Count,
        });
        assert!(
            matches!(response, CommandResponse::TemporalAggregate {
            has_value: true, truncated: false, value, ..
        } if value == expected),
            "range {start_ms}..{end_ms}: {response:?}"
        );
    }
}

#[test]
fn aggregate_overflow_is_an_error_and_does_not_poison_the_next_read() {
    use crate::types::TemporalAggregateOp::Sum;
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let run = |command| {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        })
    };
    for op in [Count, Sum] {
        for (limit, delta) in [(i64::MAX, 1), (i64::MIN, -1)] {
            let key = format!("user-{op:?}-{limit}");
            for (timestamp_ms, value) in [(100, limit), (200, delta)] {
                let write = run(Command::TemporalAggregateIncr {
                    key: key.clone(),
                    metric: "views".into(),
                    dimensions: vec![],
                    timestamp_ms,
                    bucket_width_ms: 100,
                    value,
                    op,
                    ttl_ms: None,
                });
                assert!(write.status.ok, "{:?}", write.status);
            }
            let query = |end_ms| {
                run(Command::TemporalAggregateQuery {
                    key: key.clone(),
                    metric: "views".into(),
                    dimensions: vec![],
                    bucket_width_ms: 100,
                    start_ms: 100,
                    end_ms,
                    op,
                })
            };
            let rejected = query(300);
            assert!(!rejected.status.ok);
            assert_eq!(rejected.status.code, "out_of_range");
            let next = query(200);
            assert!(next.status.ok);
            assert!(matches!(next.response, CommandResponse::TemporalAggregate {
                has_value: true, truncated: false, value, ..
            } if value == limit));
        }
    }
}

#[test]
fn aggregate_recreation_retires_siblings_before_clock_rollback() {
    use crate::types::TemporalAggregateOp::Sum;
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let run = |now, command| {
        let result = engine.execute_raft_apply_at(
            ExecuteRequest { shard_id: 1, command }, Some(now),
        );
        assert!(result.status.ok, "{:?}", result.status);
        result.response
    };
    for (key, ttl) in [("plain", None), ("a:b", Some(60000))] {
        let write = |now, metric: &str, ttl_ms| {
            run(now, Command::TemporalAggregateIncr {
                key: key.into(), metric: metric.into(), dimensions: vec![],
                timestamp_ms: 100, bucket_width_ms: 100, value: 1, op: Sum, ttl_ms,
            })
        };
        let read = |metric: &str| run(1200, Command::TemporalAggregateQuery {
            key: key.into(), metric: metric.into(), dimensions: vec![],
            start_ms: 0, end_ms: 200, bucket_width_ms: 100, op: Sum,
        });
        write(1000, "old", None);
        write(1100, "m", Some(800));
        write(1150, "late:field", Some(0));
        write(2100, "m", ttl);
        assert!(matches!(read("m"), CommandResponse::TemporalAggregate {
            has_value: true, value: 1, ..
        }));
        for name in ["old", "late:field"] {
            assert!(matches!(read(name), CommandResponse::TemporalAggregate {
                has_value: false, ..
            }));
        }
    }
}
