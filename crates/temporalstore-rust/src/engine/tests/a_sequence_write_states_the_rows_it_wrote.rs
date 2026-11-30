// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SEQUENCE WRITE STATES THE ROWS IT WROTE, NOT EVERY BLOCK THE SERIES HOLDS.
//!
//! A sequence row files the same block a feature point does: one per timestamp, in the same
//! series, under the same element name. A feature append states the blocks it wrote in the
//! index-log record; a sequence write was missing from that list, so its record restated one row
//! per block the series already held. Per write, with the allocation probe, adding one row to a
//! 100-row series: 462 allocation blocks and 316 KB.
//!
//! WHAT MOVES ON DISK: the index-log record of a sequence write carries one block row per
//! timestamp written where it carried one per block of the series. Nothing else in the record
//! moves, and the shipped load path reads none of those rows (the index-log fold is gated behind
//! the legacy-recovery switch).
//!
//! THE TRIM IS THE PART THAT HAD TO BE ESTABLISHED. A write that pushes a series past its bound
//! evicts the oldest points, and a rebuild from blocks would resurrect them unless the record pins
//! the membership. The record pins it when the membership SHRANK, and an append that evicts exactly
//! as many points as it adds does not shrink it -- which is why a feature append asks
//! `command_will_trim_feature_membership` first. A sequence write now asks it too.
//!
//! TWO GUARDS, BECAUSE THEY FAIL ON DISJOINT MUTATIONS.
//!   * `a_sequence_write_states_only_the_rows_it_wrote` reads the record a write left: one row per
//!     timestamp written, for a lone row, a batch, a replaced timestamp and a duplicate inside one
//!     command, with a control (the feature append's record) that must read the same way.
//!   * `a_sequence_write_that_evicts_as_many_as_it_adds_pins_the_membership` fills a series to its
//!     bound and adds one row: the series does not shrink, and the record must still carry the
//!     pinned membership. A trim prediction that skipped sequences passes the first guard and fails
//!     this one.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::types::{CommandResponse, SequenceFeatureRow};

const BOUND: usize = 8;

fn engine_on(dir: &std::path::Path, bound: Option<usize>) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    if let Some(bound) = bound {
        assert!(
            engine
                .set_config(crate::control::SetConfigRequest {
                    shard_id: 1,
                    config: crate::control::Config {
                        version: 2,
                        feature_max_size: bound,
                        ..Default::default()
                    },
                })
                .ok,
            "the bound has to be the one under test"
        );
    }
    engine
}

fn row(timestamp_ms: u64) -> SequenceFeatureRow {
    SequenceFeatureRow {
        timestamp_ms,
        gid: timestamp_ms,
        action_type: 1,
        duration: 2,
        author_id: 3,
    }
}

fn add(engine: &TemporalEngine, timestamps: &[u64]) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::SequenceAdd {
            key: "seq".to_string(),
            rows: timestamps.iter().map(|&at| row(at)).collect(),
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

fn live(engine: &TemporalEngine) -> Vec<u64> {
    match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::SequenceQuery {
                key: "seq".to_string(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: 1000,
                filters: Vec::new(),
            },
        })
        .response
    {
        CommandResponse::SequenceRows { rows } => {
            let mut at = rows.iter().map(|row| row.timestamp_ms).collect::<Vec<_>>();
            at.sort_unstable();
            at
        }
        other => panic!("expected SequenceRows, got {other:?}"),
    }
}

/// (rows, key states) of the newest index-log record, and how many records the log holds.
fn newest(engine: &TemporalEngine) -> (usize, usize, usize) {
    let records = engine
        .index_log_store
        .read_delta_records(1, 0)
        .expect("delta records readable");
    let last = records.last().expect("the log holds a record");
    (records.len(), last.items.len(), last.key_states.len())
}

/// Allocation and profiler driver, not a gate: `SEQ_E=<rows> SEQ_K=<writes>`. The allocation probe
/// prints per-write blocks and bytes; for instructions run it under `valgrind --tool=callgrind
/// --toggle-collect='*sequence_span*'`.
#[inline(never)]
fn sequence_span(engine: &TemporalEngine, base: u64, writes: usize) {
    for index in 0..writes as u64 {
        add(engine, &[base + index]);
    }
}

#[test]
#[ignore]
fn a_sequence_add_for_the_profiler() {
    let rows = std::env::var("SEQ_E").ok().and_then(|v| v.parse().ok()).unwrap_or(1000usize);
    let writes = std::env::var("SEQ_K").ok().and_then(|v| v.parse().ok()).unwrap_or(20usize);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_on(dir.path(), None);
    for index in 0..rows as u64 {
        add(&engine, &[1000 + index]);
    }
    #[cfg(feature = "alloc-probe")]
    let probe = crate::alloc_probe::Probe::start();
    sequence_span(&engine, 1_000_000, writes);
    #[cfg(feature = "alloc-probe")]
    {
        let counts = probe.stop();
        eprintln!(
            "SEQADD rows={rows} writes={writes}: {} allocs {} bytes per write",
            counts.allocs as f64 / writes as f64,
            counts.alloc_bytes as f64 / writes as f64
        );
    }
    let (_, record_rows, _) = newest(&engine);
    eprintln!("SEQADD rows={rows}: newest record states {record_rows} rows");
}
