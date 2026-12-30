// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A COUNTER KEY'S SERIES IS ONE SERIES WHETHER IT WAS WRITTEN BY `ControlStateIncrement` OR BY
//! `ControlStateSet`, AND A MANAGER QUESTION MUST SEE BOTH.
//!
//! `ControlStateIncrement` files its series under the bare key, directly on
//! `shard.control_state()`. `ControlStateSet`/`ControlStateSetAndGet*` file the SAME conceptual
//! Counter series under the family-prefixed key `control_state_family_key(Counter, key)`
//! (`control_state:h:<key>`), because that one map also holds the Distinct and Selection
//! families and needs a way to tell them apart. `ControlStateManager` (QUERY/FIELD_LIST/
//! FIELD_COUNT/ALL_DATA_VALUE/the summary) and `ControlStateManagerWrite` (DEL) read and delete
//! only the family-prefixed key, so a key written by plain `ControlStateIncrement` was invisible
//! to every one of them -- not an empty answer the caller could tell from "nothing was ever
//! written here", but a wrong one indistinguishable from it.
#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn increment(engine: &TemporalEngine, key: &str, timestamp_ms: u64, amount: i64) {
    run(
        engine,
        Command::ControlStateIncrement { key: key.to_string(), timestamp_ms, amount },
    );
}

fn manager_entries(
    engine: &TemporalEngine,
    key: &str,
    op_type: Option<&str>,
    field_list: Vec<(String, String)>,
    start_offset: &str,
    end_offset: &str,
) -> Vec<(String, Vec<u8>)> {
    match run(
        engine,
        Command::ControlStateManager {
            key: key.to_string(),
            op_type: op_type.map(str::to_string),
            field_list,
            start_offset: start_offset.to_string(),
            end_offset: end_offset.to_string(),
            is_distinct: false,
        },
    ) {
        CommandResponse::HashEntries { entries } => entries,
        other => panic!("expected HashEntries, got {other:?}"),
    }
}

fn field(entries: &[(String, Vec<u8>)], name: &str) -> Option<String> {
    entries
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, value)| String::from_utf8_lossy(value).into_owned())
}

fn manager_del(engine: &TemporalEngine, key: &str, field_list: Vec<String>) -> i64 {
    match run(
        engine,
        Command::ControlStateManagerWrite {
            key: key.to_string(),
            op_type: "DEL".to_string(),
            field_list,
            is_distinct: false,
        },
    ) {
        CommandResponse::Integer { value } => value,
        other => panic!("expected Integer, got {other:?}"),
    }
}

#[test]
fn field_count_sees_a_key_written_only_by_plain_increment() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    increment(&engine, "plain-k", 10, 1);
    increment(&engine, "plain-k", 20, 2);
    increment(&engine, "plain-k", 30, 4);
    assert_eq!(
        field(&manager_entries(&engine, "plain-k", Some("6"), Vec::new(), "", ""), "size").as_deref(),
        Some("3"),
        "FIELD_COUNT must count the buckets a plain increment filed"
    );
}

#[test]
fn field_list_and_query_see_a_key_written_only_by_plain_increment() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    increment(&engine, "plain-fl", 10, 1);
    increment(&engine, "plain-fl", 20, 2);
    increment(&engine, "plain-fl", 30, 4);
    assert_eq!(
        field(&manager_entries(&engine, "plain-fl", Some("FIELD_LIST"), Vec::new(), "0", "100"), "key_list")
            .as_deref(),
        Some("10,20,30")
    );
    let q = manager_entries(
        &engine,
        "plain-fl",
        Some("2"),
        vec![("20".to_string(), String::new()), ("30".to_string(), String::new())],
        "",
        "",
    );
    assert_eq!(field(&q, "20").as_deref(), Some("2"));
    assert_eq!(field(&q, "30").as_deref(), Some("4"));
}

#[test]
fn the_summary_counts_a_key_written_only_by_plain_increment() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    increment(&engine, "plain-sum", 10, 1);
    increment(&engine, "plain-sum", 20, 2);
    increment(&engine, "plain-sum", 30, 4);
    let summary = manager_entries(&engine, "plain-sum", None, Vec::new(), "", "");
    assert_eq!(field(&summary, "h_events").as_deref(), Some("3"));
    assert_eq!(field(&summary, "h_sum").as_deref(), Some("7"));
}

#[test]
fn manager_del_removes_a_bucket_a_plain_increment_filed() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    increment(&engine, "plain-del", 10, 1);
    increment(&engine, "plain-del", 20, 2);
    increment(&engine, "plain-del", 30, 4);
    let removed = manager_del(&engine, "plain-del", vec!["20".to_string()]);
    assert_eq!(removed, 1, "DEL must report removing the bucket a plain increment filed");
    assert_eq!(
        field(&manager_entries(&engine, "plain-del", Some("6"), Vec::new(), "", ""), "size").as_deref(),
        Some("2"),
        "the removed bucket must actually be gone"
    );
    let q = manager_entries(&engine, "plain-del", Some("2"), vec![("20".to_string(), String::new())], "", "");
    assert!(q.is_empty(), "the deleted bucket must not still answer a QUERY");
}

/// A key written through BOTH paths (a plain increment, and a manager-style `ControlStateSet`) is
/// still one series to a manager question: no double-counting, and a bucket named by either path
/// is visible.
#[test]
fn a_key_written_through_both_paths_is_still_one_series() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    increment(&engine, "mixed", 10, 1);
    run(
        &engine,
        Command::ControlStateSet {
            family: crate::types::ControlStateFamily::Counter,
            key: "mixed".to_string(),
            timestamp_ms: 20,
            amount: 2,
        },
    );
    assert_eq!(
        field(&manager_entries(&engine, "mixed", Some("6"), Vec::new(), "", ""), "size").as_deref(),
        Some("2"),
        "one bucket from each path, not duplicated and not dropped"
    );
    let summary = manager_entries(&engine, "mixed", None, Vec::new(), "", "");
    assert_eq!(field(&summary, "h_events").as_deref(), Some("2"));
    assert_eq!(field(&summary, "h_sum").as_deref(), Some("3"));
}

/// The existing contract this fix must not disturb: a key written only through
/// `ControlStateSet` (the manager's own write path) answers exactly as it always did.
#[test]
fn a_key_written_only_through_control_state_set_is_unaffected() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for (timestamp_ms, amount) in [(10u64, 1i64), (20, 2), (30, 4)] {
        run(
            &engine,
            Command::ControlStateSet {
                family: crate::types::ControlStateFamily::Counter,
                key: "set-only".to_string(),
                timestamp_ms,
                amount,
            },
        );
    }
    assert_eq!(
        field(&manager_entries(&engine, "set-only", Some("6"), Vec::new(), "", ""), "size").as_deref(),
        Some("3")
    );
    let removed = manager_del(&engine, "set-only", vec!["20".to_string()]);
    assert_eq!(removed, 1);
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        1 << 22,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

/// A MANAGER DEL against a plain increment's bucket is itself durable: it survives a reopen, not
/// only the in-memory removal.
#[test]
fn a_manager_del_on_a_plain_increments_bucket_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        increment(&engine, "reopen-del", 10, 1);
        increment(&engine, "reopen-del", 20, 2);
        increment(&engine, "reopen-del", 30, 4);
        let removed = manager_del(&engine, "reopen-del", vec!["20".to_string()]);
        assert_eq!(removed, 1);
    }
    let engine = open(dir.path());
    assert_eq!(
        field(&manager_entries(&engine, "reopen-del", Some("6"), Vec::new(), "", ""), "size").as_deref(),
        Some("2"),
        "the deletion of a plain increment's bucket must survive a reopen"
    );
    assert_eq!(
        field(&manager_entries(&engine, "reopen-del", Some("FIELD_LIST"), Vec::new(), "0", "100"), "key_list")
            .as_deref(),
        Some("10,30")
    );
}

/// A key written only by plain increment is also visible to MANAGER after a reopen, not only in
/// the session that wrote it.
#[test]
fn a_key_written_only_by_plain_increment_is_visible_to_manager_after_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        increment(&engine, "reopen-plain", 10, 1);
        increment(&engine, "reopen-plain", 20, 2);
    }
    let engine = open(dir.path());
    assert_eq!(
        field(&manager_entries(&engine, "reopen-plain", Some("6"), Vec::new(), "", ""), "size").as_deref(),
        Some("2")
    );
}
