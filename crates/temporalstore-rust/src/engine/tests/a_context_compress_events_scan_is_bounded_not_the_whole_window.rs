// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A COMPRESS-EVENTS SCAN STOPS ONCE IT HAS ENOUGH, INSTEAD OF DECODING THE WHOLE WINDOW.
//!
//! The scan used to collect every qualifying event in `[source_start_ms, source_end_ms]`, sort
//! the whole set by `(event_time_ms, event_id_hash)`, and only then truncate to
//! `max_source_events`. A window with far more candidates than the limit paid for decoding every
//! one of them to answer a question whose answer only ever needed the smallest few.
//!
//! The scan now stops once it has `source_limit` qualifying events AND has finished the whole
//! millisecond those events ended on. That second half is the whole point: `context_event_time_range`
//! walks the timeline in ascending `timeline_key` order, which ties within one millisecond by
//! `event_id_hash % CONTEXT_TIMELINE_FANOUT` -- not by the raw `event_id_hash` the final sort below
//! breaks ties by. The two orders can disagree (a larger raw hash can still reduce to a smaller
//! value mod the fanout), so stopping the instant the count is reached, without finishing the tied
//! millisecond, can keep the wrong event and drop the right one whenever a tie straddles the cutoff.
//!
//! ONE GUARD PROVES THE TIE IS HANDLED, ONE PROVES THE BOUND STILL BOUNDS.
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn write_event(engine: &TemporalEngine, tenant: u64, node: u64, event_id_hash: u64, event_time_ms: u64, text: &str) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextWriteEvent {
            tenant_hash: tenant,
            node_hash: node,
            event: Box::new(ContextEvent {
                event_id_hash,
                event_time_ms,
                ingestion_time_ms: event_time_ms,
                kind: 1,
                event_type: 1,
                actor_hash: 0,
                status: 0,
                valid_until_ms: 0,
                confidence: 0.9,
                importance: 0.9,
                text: text.to_string(),
                source_ref: String::new(),
                related_node_hashes: Vec::new(),
                compact_attrs: Vec::new(),
                vector: Vec::new(),
                embedding_model_hash: 0,
            }),
            first_write_only: false,
            cold_storage: false,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

/// `event_id_hash % CONTEXT_TIMELINE_FANOUT` orders these two the OPPOSITE way the final sort's
/// raw-hash tie-break does, which is exactly the case an early break that stops at the count
/// alone would get wrong. `H1` is visited first in timeline order (its reduced value is smaller)
/// but sorts SECOND by raw value; `H2` is visited second but sorts FIRST.
const FANOUT: u64 = 1_048_576;
const H1_TIMELINE_FIRST_BUT_SORTS_SECOND: u64 = 2 * FANOUT + 5;
const H2_TIMELINE_SECOND_BUT_SORTS_FIRST: u64 = FANOUT + 1_000_000;

#[test]
fn the_bound_picks_the_same_winner_as_an_unbounded_scan_when_two_events_tie_on_one_millisecond() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    const TENANT: u64 = 42;
    const NODE: u64 = 777;
    const T: u64 = 2_000_000_000_000;

    assert!(H1_TIMELINE_FIRST_BUT_SORTS_SECOND % FANOUT < H2_TIMELINE_SECOND_BUT_SORTS_FIRST % FANOUT);
    assert!(H1_TIMELINE_FIRST_BUT_SORTS_SECOND > H2_TIMELINE_SECOND_BUT_SORTS_FIRST);

    // Both at the SAME millisecond T, so they tie on `event_time_ms` and the raw-hash tie-break
    // decides -- H2 is smaller, so it is the one an unbounded scan would keep at limit 1.
    write_event(&engine, TENANT, NODE, H1_TIMELINE_FIRST_BUT_SORTS_SECOND, T, "event H1 (wrong winner)");
    write_event(&engine, TENANT, NODE, H2_TIMELINE_SECOND_BUT_SORTS_FIRST, T, "event H2 (correct winner)");
    // A decoy strictly after the tied millisecond: it must never be picked over either of the
    // tied events, by the unbounded rule (smaller time always wins) and so must not survive the
    // bound either.
    write_event(&engine, TENANT, NODE, 999, T + 50, "decoy (must not survive)");

    let compressed = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextCompressEvents {
            tenant_hash: TENANT,
            node_hash: NODE,
            source_start_ms: T,
            source_end_ms: T + 100,
            compressed_time_ms: T + 1_000,
            max_source_events: Some(1),
            min_confidence: 0.0,
            min_importance: 0.0,
        },
    });
    assert!(response_summary(&compressed.response).contains("event H2 (correct winner)"));
    assert!(!response_summary(&compressed.response).contains("event H1"));
    assert!(!response_summary(&compressed.response).contains("decoy"));
    assert_source_count_and_truncated(&compressed.response, 1, true);
}

/// The same tie, but this time the limit is 2: both tied events are kept (so there is no winner
/// to get wrong), and the result must be identical to what an unbounded scan would produce --
/// both texts present, nothing truncated, the later decoy still excluded.
#[test]
fn a_tie_group_that_entirely_fits_the_limit_keeps_every_member() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    const TENANT: u64 = 43;
    const NODE: u64 = 778;
    const T: u64 = 2_000_000_000_000;

    write_event(&engine, TENANT, NODE, H1_TIMELINE_FIRST_BUT_SORTS_SECOND, T, "event H1");
    write_event(&engine, TENANT, NODE, H2_TIMELINE_SECOND_BUT_SORTS_FIRST, T, "event H2");
    write_event(&engine, TENANT, NODE, 999, T + 50, "decoy (must not survive)");

    let compressed = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextCompressEvents {
            tenant_hash: TENANT,
            node_hash: NODE,
            source_start_ms: T,
            source_end_ms: T + 100,
            compressed_time_ms: T + 1_000,
            max_source_events: Some(2),
            min_confidence: 0.0,
            min_importance: 0.0,
        },
    });
    let summary = response_summary(&compressed.response);
    assert!(summary.contains("event H1") && summary.contains("event H2"));
    assert!(!summary.contains("decoy"));
    assert_source_count_and_truncated(&compressed.response, 2, true);
}

/// Far more candidates than the limit, spread over many distinct, non-tied milliseconds: the
/// bound must still pick the earliest `max_source_events` of them, same as an unbounded scan.
#[test]
fn many_non_tied_candidates_still_keep_exactly_the_earliest_ones() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    const TENANT: u64 = 44;
    const NODE: u64 = 779;
    const T: u64 = 2_000_000_000_000;
    const COUNT: u64 = 50;
    for index in 0..COUNT {
        write_event(&engine, TENANT, NODE, 1000 + index, T + index, &format!("event-{index:03}"));
    }
    let compressed = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextCompressEvents {
            tenant_hash: TENANT,
            node_hash: NODE,
            source_start_ms: T,
            source_end_ms: T + COUNT,
            compressed_time_ms: T + 1_000_000,
            max_source_events: Some(3),
            min_confidence: 0.0,
            min_importance: 0.0,
        },
    });
    let summary = response_summary(&compressed.response);
    for index in 0..3u64 {
        assert!(summary.contains(&format!("event-{index:03}")), "missing event-{index:03}: {summary}");
    }
    for index in 3..COUNT {
        assert!(!summary.contains(&format!("event-{index:03}")), "unexpected event-{index:03}: {summary}");
    }
    assert_source_count_and_truncated(&compressed.response, 3, true);
}

fn response_summary(response: &CommandResponse) -> String {
    match response {
        CommandResponse::ContextCompressionEvents { events, .. } if !events.is_empty() => {
            events[0].summary.clone()
        }
        CommandResponse::ContextCompressionEvents { .. } => String::new(),
        other => panic!("expected ContextCompressionEvents, got {other:?}"),
    }
}

fn assert_source_count_and_truncated(response: &CommandResponse, count: u32, truncated: bool) {
    match response {
        CommandResponse::ContextCompressionEvents { source_event_count, truncated_source_events, .. } => {
            assert_eq!(*source_event_count, Some(count));
            assert_eq!(*truncated_source_events, Some(truncated));
        }
        other => panic!("expected ContextCompressionEvents, got {other:?}"),
    }
}
