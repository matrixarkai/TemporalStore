// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SLOT'S ROUND COUNTS NO SKIP FOR ANOTHER SLOT'S STAGE. Each heavy slot runs the whole-round
//! function with the other slots' stages switched off, and that function counted every one as a
//! `<stage>_disabled` skip in the exported counters: a server reported the write-ahead-log stage
//! "skipped" each time another slot ran, which read as the stage being starved. A stage the
//! deployment really switches off is still counted.
#![allow(clippy::all)]
use super::*;

fn runtime_with_writes() -> DataNodeRuntime {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    for item in 0..64 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("skip-{item:03}"), value: vec![b'v'; 64] },
        });
        assert!(response.status.ok, "write {item}: {:?}", response.status);
    }
    DataNodeRuntime::new_without_workers_for_test(engine, 8)
}

/// Planted fault: dropping the uncount after a slot's round leaves `reclaim_wal_disabled` counted
/// for a memory round, and turns this red.
#[test]
fn a_memory_round_counts_no_write_ahead_log_skip() {
    use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
    let runtime = runtime_with_writes();
    // The memory slot has work: its resident gauge is over a one-byte limit.
    let options = StorageManagerOptions { index_resident_limit_bytes: 1, ..StorageManagerOptions::default() };
    assert!(options.enable_wal_reclaim, "CONTROL: the write-ahead-log stage is on in the base options");
    let period = std::time::Duration::from_secs(600);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let ran: Vec<HeavySlot> = runtime
        .run_storage_manager_tick(1, &options, &mut state, period)
        .into_iter()
        .map(|(slot, _)| slot)
        .collect();
    assert!(ran.contains(&HeavySlot::Memory), "CONTROL: the memory slot must run a round: {ran:?}");
    let reasons = runtime.stats().storage_manager_stage_skip_reasons;
    for stage in ["reclaim_wal", "reclaim_page", "reclaim_index", "compact_pages"] {
        let reason = format!("{stage}_disabled");
        assert_eq!(
            reasons.get(&reason).copied().unwrap_or(0),
            0,
            "a memory round counted {reason}, a stage another slot runs: {reasons:?}"
        );
    }
}

/// The other half: a whole round with the write-ahead-log stage really switched off counts it.
#[test]
fn a_stage_the_options_switch_off_is_still_counted_as_disabled() {
    let runtime = runtime_with_writes();
    let options = StorageManagerOptions { enable_wal_reclaim: false, ..StorageManagerOptions::default() };
    let _ = runtime.run_storage_manager_once(1, options);
    let reasons = runtime.stats().storage_manager_stage_skip_reasons;
    assert!(
        reasons.get("reclaim_wal_disabled").copied().unwrap_or(0) >= 1,
        "a round with the write-ahead-log stage switched off must count it: {reasons:?}"
    );
}
