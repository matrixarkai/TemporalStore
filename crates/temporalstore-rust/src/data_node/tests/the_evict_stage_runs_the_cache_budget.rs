// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE EVICT STAGE RUNS THE CACHE BUDGET; THERE IS NO SEPARATE BUDGET STAGE.
//!
//! Memory relief is expire then evict. The cache-class budget reclaim is the second half of the
//! evict call: the tick and the one-shot round both report a single `evict` stage, time it as one,
//! and carry the budget's signal on evict's pressure decision. What the budget deletes is counted
//! in the eviction report's dropped objects.
//!
//! The plant `CACHE_BUDGET_SKIPPED_IN_EVICT_FOR_TEST` makes evict skip its budget half; the
//! planted arm must then reclaim nothing through the budget.
//!
//! rust-internal: drives this crate's own runtime, no product behaviour

#![allow(clippy::all)]
use super::*;
use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
use crate::data_node::runtime_storage::CACHE_BUDGET_SKIPPED_IN_EVICT_FOR_TEST;
use std::sync::atomic::{AtomicUsize, Ordering};

const RECLAIMED: usize = 3;
const OBSERVED_BYTES: u64 = 4_096;
const BUDGET_BYTES: u64 = 1_024;

#[derive(Debug, Default)]
struct CountingBudget {
    calls: AtomicUsize,
}

impl ShardLeadershipSource for CountingBudget {
    fn shard_leadership(&self, _: ShardId) -> ShardLeadership {
        ShardLeadership::Leading
    }

    fn reclaim_cache_budget(
        &self,
        budget: ShardCacheBudget,
        _limit: usize,
        _authorized: &dyn Fn() -> bool,
    ) -> Option<(u64, usize)> {
        assert_eq!(budget.bytes, BUDGET_BYTES);
        self.calls.fetch_add(1, Ordering::SeqCst);
        Some((OBSERVED_BYTES, RECLAIMED))
    }
}

fn runtime_with_a_budget() -> (DataNodeRuntime, Arc<CountingBudget>) {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let load_version = (0..64)
        .find(|version| engine.validate_load_version(1, *version).is_ok())
        .expect("the loaded shard has a load version");
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let source = Arc::new(CountingBudget::default());
    runtime.set_shard_leadership_source(source.clone());
    runtime.record_metaserver_heartbeat(&crate::meta::ServerHeartbeatResponse {
        status: Status::ok(),
        forbid_auto_register: false,
        topology_version: 1,
        server_state: "normal".to_string(),
        cache_budgets: vec![ShardCacheBudget {
            shard_id: 1,
            table_id: 1,
            load_version,
            raft_term: 1,
            bytes: BUDGET_BYTES,
        }],
    });
    (runtime, source)
}

fn options() -> StorageManagerOptions {
    StorageManagerOptions {
        enable_evict: true,
        ..StorageManagerOptions::default()
    }
}

/// The memory slot's report from one tick, if it ran.
fn memory_slot_on_one_tick(runtime: &DataNodeRuntime) -> Option<StorageManagerLoopReport> {
    let period = std::time::Duration::from_secs(600);
    let mut state = ShardRoundState::new(std::time::Instant::now() - period * 2, period);
    runtime
        .run_storage_manager_tick(1, &options(), &mut state, period)
        .into_iter()
        .find(|(slot, _)| *slot == HeavySlot::Memory)
        .map(|(_, report)| report)
}

#[test]
fn the_evict_stage_reclaims_the_cache_budget_and_no_budget_stage_runs() {
    let (runtime, source) = runtime_with_a_budget();

    // The tick: one evict call, the budget inside it.
    let report = memory_slot_on_one_tick(&runtime).expect("the budget deleted records, so evict ran");
    assert_eq!(source.calls.load(Ordering::SeqCst), 1, "the tick's evict did not reclaim the budget");
    assert_eq!(report.executed_stages, vec!["evict".to_string()]);
    let eviction = report.eviction.as_ref().expect("evict reports its eviction");
    assert_eq!(eviction.dropped_object_count, RECLAIMED);
    assert_eq!(runtime.stats().storage_manager_evict_dropped_objects, RECLAIMED as u64);

    // The one-shot round: evict carries the budget's signal; no stage is named for the budget.
    let round = runtime.run_storage_manager_once(1, options());
    assert_eq!(source.calls.load(Ordering::SeqCst), 2, "the round's evict did not reclaim the budget");
    assert!(round.executed_stages.iter().any(|stage| stage == "evict"), "{:?}", round.executed_stages);
    assert!(
        !round
            .executed_stages
            .iter()
            .chain(round.skipped_stages.iter())
            .any(|stage| stage.starts_with("cache_budget")),
        "a separate budget stage was reported: {:?} / {:?}",
        round.executed_stages,
        round.skipped_stages
    );
    assert_eq!(
        round.eviction.as_ref().expect("evict reports its eviction").dropped_object_count,
        RECLAIMED
    );
    let evict = round
        .pressure_decisions
        .iter()
        .find(|decision| decision.stage == "evict")
        .expect("evict has a pressure decision");
    assert!(evict.pressure_active, "over budget, so evict's pressure is active: {evict:?}");
    assert!(
        evict.signals.iter().any(|signal| signal.name == "cache_live_payload_bytes"
            && signal.observed == OBSERVED_BYTES
            && signal.threshold == BUDGET_BYTES
            && signal.over_threshold),
        "evict's decision does not carry the budget signal: {evict:?}"
    );
    assert!(round.pressure_decisions.iter().all(|decision| decision.stage != "cache_budget"));
    assert_eq!(runtime.stats().storage_manager_evict_dropped_objects, 2 * RECLAIMED as u64);

    // PLANT: evict skips its budget half. Nothing is reclaimed and the slot does not run.
    CACHE_BUDGET_SKIPPED_IN_EVICT_FOR_TEST.with(|planted| planted.set(true));
    let planted = memory_slot_on_one_tick(&runtime);
    CACHE_BUDGET_SKIPPED_IN_EVICT_FOR_TEST.with(|planted| planted.set(false));
    assert_eq!(source.calls.load(Ordering::SeqCst), 2, "the plant did not skip the budget");
    assert_eq!(runtime.stats().storage_manager_evict_dropped_objects, 2 * RECLAIMED as u64);
    assert!(planted.is_none(), "with no budget work and no limit the slot must not run: {planted:?}");
}

#[test]
fn zero_eviction_limits_skip_the_cache_budget_scan() {
    let (runtime, source) = runtime_with_a_budget();
    for (batch, count) in [(0, 1), (1, 0), (0, 0)] {
        let options = StorageManagerOptions {
            eviction_batch_limit: batch,
            eviction_count_limit: count,
            ..options()
        };
        let report = runtime.run_storage_manager_once(1, options);
        assert!(report.status.ok);
        assert_eq!(report.eviction.unwrap().dropped_object_count, 0);
        assert_eq!(source.calls.load(Ordering::SeqCst), 0);
        assert_eq!(runtime.stats().storage_manager_evict_dropped_objects, 0);
    }
}
