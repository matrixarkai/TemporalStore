// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE ALL-SHARD READS THAT NEED NO SINGLE VIEW VISIT ONE SHARD AT A TIME.
//!
//! A sum or a per-shard report over every shard needs each shard's own state, not one moment in
//! which every shard's guard is held. These functions visit the loaded shards in turn, each under
//! its own guard, and never take every shard's guard at once (`with_all_states`,
//! `with_all_states_mut`, `with_all_shards_read`). This guard reads their source, comments left
//! out, and fails if one of them takes every shard's guard again.

const WHOLE_SHARD_SET: [&str; 3] = ["with_all_states(", "with_all_states_mut(", "with_all_shards_read("];

/// The body of `fn <name>` in `source`: from its signature to the next function at the same
/// indentation, with comment lines dropped.
fn body(source: &str, name: &str) -> String {
    let start = source
        .find(&format!("fn {name}("))
        .unwrap_or_else(|| panic!("fn {name} not found"));
    let rest = &source[start..];
    let end = ["\n    pub fn ", "\n    pub(crate) fn ", "\n    fn ", "\n    pub(super) fn "]
        .iter()
        .filter_map(|marker| rest[1..].find(marker))
        .min()
        .map_or(rest.len(), |at| at + 1);
    rest[..end]
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn all_shard_reads_that_need_no_single_view_visit_one_shard_at_a_time() {
    let engine = include_str!("../engine.rs");
    let sweep = include_str!("recovery_sweep_compact.rs");
    let checked = [
        (engine, "shard_index_lags"),
        (engine, "shard_expiry_backlogs"),
        (sweep, "expiry_overdue_keys"),
        (sweep, "discard_recorded_stale_ranges"),
        (sweep, "start_slab_confirm_pass"),
    ];
    for (source, name) in checked {
        let body = body(source, name);
        assert!(body.contains("shard_ids()"), "fn {name} no longer lists the shards to visit");
        for whole in WHOLE_SHARD_SET {
            assert!(!body.contains(whole), "fn {name} takes every shard's guard at once ({whole})");
        }
    }
}
