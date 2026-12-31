// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::types::{Command, CommandResponse, ExecuteRequest};

fn seeded(dir: &std::path::Path) -> DataNodeRuntime {
    seeded_keys(dir, 32)
}

/// Like `seeded_keys`, but the shard's routing range is constrained to `end_routing_bucket`
/// buckets instead of the unbounded 0..u32::MAX default -- so average bucket occupancy actually
/// grows with key count, the way a fixed-size production shard's does, instead of staying near 1
/// regardless of scale (which is what `seeded_keys`'s unbounded range gives every isolated dump
/// test in this file, and why none of them can exercise a density-sensitive cap).
fn seeded_keys_with_bucket_range(
    dir: &std::path::Path, keys: usize, end_routing_bucket: u32,
) -> DataNodeRuntime {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket,
        readonly: false,
        table_name: String::new(),
    });
    for i in 0..keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("key-{i}"),
                value: vec![i as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 64,
            max_background_queue_depth: 8,
        },
    )
}

/// Like `settled_with`, but on a density-constrained shard -- see
/// `seeded_keys_with_bucket_range`.
fn settled_with_bucket_range(
    dir: &std::path::Path, keys: usize, end_routing_bucket: u32,
) -> DataNodeRuntime {
    let runtime = seeded_keys_with_bucket_range(dir, keys, end_routing_bucket);
    let settle_options = StorageManagerOptions {
        min_undumped_wal_records: 0,
        max_dump_buckets_per_round: 0,
        max_dump_objects_per_round: 0,
        ..StorageManagerOptions::default()
    };
    for _ in 0..12 {
        let report = runtime.run_storage_manager_once_with_report_details(
            1, settle_options.clone(), false,
        );
        assert!(report.status.ok, "{:?}", report.status);
    }
    runtime
}

fn seeded_keys(dir: &std::path::Path, keys: usize) -> DataNodeRuntime {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    for i in 0..keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("key-{i}"),
                value: vec![i as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 64,
            max_background_queue_depth: 8,
        },
    )
}

fn options() -> StorageManagerOptions {
    StorageManagerOptions {
        min_undumped_wal_records: 1,
        max_dump_buckets_per_round: 4,
        enable_expire: false,
        enable_block_gc: false,
        enable_block_compaction: false,
        enable_evict: false,
        enable_metrics_reap: false,
        ..Default::default()
    }
}

#[test]
fn timer_execution_preserves_actions_and_counters_without_exposing_partial_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    let report = runtime.run_storage_manager_once_with_report_details(1, options(), false);
    assert!(report.status.ok, "{:?}", report.status);
    assert!(
        report
            .executed_stages
            .iter()
            .any(|stage| stage == "reclaim_wal")
    );
    assert!(report.lifecycle_report.is_none());
    let stats = runtime.stats();
    assert!(stats.dump_runs > 0);
    assert!(stats.storage_lifecycle_runs > 0);
    assert_eq!(stats.storage_manager_runs, 1);
    for i in 0..32 {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet {
                key: format!("key-{i}"),
            },
        });
        assert!(response.status.ok);
        assert!(
            matches!(response.response, CommandResponse::Bytes { value: Some(value) } if value == vec![i as u8; 96])
        );
    }
}

#[test]
fn timer_pressure_plans_preserve_work_without_bucket_reports() {
    for threshold in [1, u64::MAX] {
        let dir = tempfile::tempdir().unwrap();
        let runtime = seeded(dir.path());
        let options = StorageManagerOptions {
            min_undumped_wal_records: threshold,
            min_undumped_wal_bytes: u64::MAX,
            ..options()
        };
        crate::engine::reset_live_block_scan_entries();
        let (mut detailed_pressure, mut detailed_plan) =
            runtime.storage_manager_pressure_snapshot(1, &options);
        let detailed_work = crate::engine::live_block_scan_entries();
        crate::engine::reset_live_block_scan_entries();
        let (pressure, plan) =
            runtime.storage_manager_pressure_snapshot_with_report_details(1, &options, false);
        let execution_work = crate::engine::live_block_scan_entries();

        assert!(detailed_pressure.live_block_summaries_measured);
        assert!(detailed_pressure.expired_bucket_object_scan_debt > 0);
        assert!(!pressure.live_block_summaries_measured);
        assert_eq!(pressure.expired_bucket_object_scan_debt, 0);
        assert!(detailed_plan.bucket_summaries.is_some());
        assert!(plan.bucket_summaries.is_none());
        detailed_pressure.live_block_summaries_measured = false;
        detailed_pressure.expired_bucket_object_scan_debt = 0;
        detailed_plan.bucket_summaries = None;
        // A capped execution plan ranks only the claims its cap reaches: a window of the detailed
        // ranking in the same order, with the whole set's count. Past that the plans are equal.
        let mut whole = detailed_plan.dirty_buckets.iter();
        assert!(plan.dirty_buckets.iter().all(|bucket| whole.any(|other| other == bucket)),
            "the execution plan's ranking is not a window of the detailed one: {:?} vs {:?}",
            plan.dirty_buckets, detailed_plan.dirty_buckets);
        assert_eq!(plan.dirty_bucket_count, detailed_plan.dirty_buckets.len());
        detailed_plan.dirty_buckets = plan.dirty_buckets.clone();
        assert_eq!(pressure, detailed_pressure);
        assert_eq!(plan, detailed_plan);
        assert!(detailed_work > execution_work,
            "detailed={detailed_work} execution={execution_work}");
    }
}

#[test]
fn explicit_manager_and_lifecycle_requests_still_return_full_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    let report = runtime.run_storage_manager_once(1, options());
    assert!(report.status.ok);
    let lifecycle = report
        .lifecycle_report
        .expect("explicit manager diagnostics");
    assert!(
        !lifecycle
            .storage_index_snapshot
            .page_index_entry_samples
            .is_empty()
    );
    let response = runtime.apply_storage_lifecycle(StorageLifecycleRequest {
        shard_id: 1,
        ..Default::default()
    });
    assert!(response.status.ok);
    assert!(
        !response
            .report
            .storage_index_snapshot
            .page_index_entry_samples
            .is_empty()
    );
}

#[test]
fn background_compaction_task_preserves_counters_and_error_status() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    // A pass never drains the slab the writer is filling (it is the pass's target): seal it.
    runtime.engine().block_store().roll_slab_for_shard(1).unwrap();
    let drain = runtime.engine().live_block_slab_ids(1);
    assert!(!drain.is_empty());
    let status = task_execution::run_compaction_background_draining(
        &runtime.inner,
        1,
        drain.into_iter().collect(),
    );
    assert!(status.ok, "{status:?}");
    assert_eq!(runtime.stats().compaction_runs, 1);
    let status =
        task_execution::run_compaction_background_draining(&runtime.inner, 99, BTreeSet::new());
    assert!(!status.ok);
    assert_eq!(status.code, "shard_not_loaded");
    assert_eq!(runtime.stats().compaction_runs, 2);
}

/// THE OPERATOR COMPACTION RUNS THE SLICED PASS TOO, AND STILL REPORTS. The queued task and the
/// operator RPC compact every live block and return a detailed report. They used to run the whole
/// round, which holds the shard write guard across every read, append, sync and publish; now they
/// run the sliced pass, which pauses between slices. A boundary callback that never fires is a pass
/// that was not sliced. The report must still count what moved, and every key must still read.
#[test]
fn the_operator_compaction_runs_the_sliced_pass_and_reports_what_it_moved() {
    let boundaries = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let seen = std::rc::Rc::clone(&boundaries);
    let keys = crate::engine::COMPACTION_ROUND_BUCKETS * 3;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_keys(dir.path(), keys);
    // A pass never drains the slab the writer is filling (it is the pass's target): seal it.
    runtime.engine().block_store().roll_slab_for_shard(1).unwrap();
    crate::engine::set_slice_boundary_for_test(Some(Box::new(move |_| {
        seen.set(seen.get() + 1);
    })));
    let response = task_execution::run_compaction_inner_draining(
        &runtime.inner,
        CompactionRequest { shard_id: 1 },
        None,
    );
    crate::engine::set_slice_boundary_for_test(None);
    assert!(response.status.ok, "{:?}", response.status);
    assert!(boundaries.get() > 0, "the operator compaction did not pause between slices: it ran a whole round");
    assert!(response.compacted_objects > 0, "the report counted nothing moved: {response:?}");
    assert!(response.compacted_block_slab_id > 0, "the report names no slab the pass filled");
    for i in 0..keys {
        let read = runtime.engine().execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("key-{i}") },
        });
        assert!(
            matches!(read.response, CommandResponse::Bytes { value: Some(ref value) } if *value == vec![i as u8; 96]),
            "key-{i} lost its value"
        );
    }
}

/// THE DRAINING STAGE ALWAYS RUNS THE SLICED PASS. A sliced pass pauses between slices, so a boundary
/// callback that never fires is a pass that was not sliced. The whole round it replaced held the
/// shard write guard for the whole stage; the control is the whole-round entry point itself, which
/// must NOT fire the callback, so the instrument can tell the two apart.
#[test]
fn the_draining_stage_always_runs_the_sliced_pass() {
    let boundaries = std::rc::Rc::new(std::cell::Cell::new(0usize));
    let count = |boundaries: &std::rc::Rc<std::cell::Cell<usize>>| {
        let boundaries = std::rc::Rc::clone(boundaries);
        crate::engine::set_slice_boundary_for_test(Some(Box::new(move |_| {
            boundaries.set(boundaries.get() + 1);
        })));
    };

    // More keys than one slice holds, or the pass is a single slice and never pauses.
    let keys = crate::engine::COMPACTION_ROUND_BUCKETS * 3;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_keys(dir.path(), keys);
    // A pass never drains the slab the writer is filling (it is the pass's target): seal it.
    runtime.engine().block_store().roll_slab_for_shard(1).unwrap();
    let drain: BTreeSet<u64> = runtime.engine().live_block_slab_ids(1).into_iter().collect();
    count(&boundaries);
    let status = task_execution::run_compaction_background_draining(&runtime.inner, 1, drain);
    assert!(status.ok, "{status:?}");
    assert!(boundaries.get() > 0, "the draining stage did not pause between slices: it ran a whole round");

    // Control: the whole-round entry point does not pause, so a zero above would not have meant
    // 'the stage ran one'.
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_keys(dir.path(), keys);
    boundaries.set(0);
    runtime
        .engine()
        .compact_shard_blocks_with_budgets(1, u64::MAX, usize::MAX)
        .unwrap();
    crate::engine::set_slice_boundary_for_test(None);
    assert_eq!(boundaries.get(), 0, "the whole-round control fired the boundary callback");
}

/// A compaction step returns when its budget is spent, not when the pass is over: with room for one
/// slice it moves one slice and reports `More`, the pass stays in flight, and stepping on finishes
/// it with every key still readable. A step that ignored its budget would finish the pass in one
/// call and report `Done` the first time.
#[test]
#[ignore = "seeds strings, and under value-once a string's value stays in the log, so no sealed slab holds a live block to drain and the step is Idle; re-seed with a container the dump moves into blocks"]
fn a_compaction_step_returns_when_its_budget_is_spent_and_the_pass_resumes() {
    use super::compaction_stage::{CompactionCursor, CompactionStage};
    use super::round_budget::{BoundedStage, StageBudget, StageContext, StageProgress};

    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    runtime.engine().block_store().roll_slab().unwrap();
    for i in 0..16 {
        assert!(
            runtime
                .engine()
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("key-{i}"),
                        value: vec![42; 96]
                    },
                })
                .status
                .ok
        );
    }
    let options = StorageManagerOptions {
        enable_block_compaction: true,
        stale_block_slab_pressure: 1,
        reclaimable_physical_bytes_pressure: 1,
        // Half the seeded keys are overwritten, which is not below half: lift the gate so any dead
        // byte opens it, as these fixtures are about stepping, not about the gate.
        compaction_space_utility_threshold_basis_points: 10_000,
        ..options()
    };
    let context = StageContext { options: &options, plan: None };
    let mut stage = CompactionStage::new(&runtime);
    stage.round_size = 2;
    let mut cursor = CompactionCursor::default();

    // Room for one slice: one slice is moved and the pass is left in flight.
    let mut budget = StageBudget::new(std::time::Duration::from_secs(60), 1);
    let first = stage.step(1, &mut cursor, &mut budget, &context);
    assert_eq!(first.progress, StageProgress::More, "the step ran past its budget");
    assert_eq!(first.work_done, 2, "a step with room for one slice moved more or less than one");
    assert!(first.status.ok, "{:?}", first.status);
    assert!(
        runtime.engine().compaction_pass_in_flight(1),
        "a step that returned More must leave the pass in flight"
    );

    // Stepping on finishes the pass, in more than one further step.
    let mut steps = 1;
    loop {
        let mut budget = StageBudget::new(std::time::Duration::from_secs(60), 1);
        let step = stage.step(1, &mut cursor, &mut budget, &context);
        assert!(step.status.ok, "{:?}", step.status);
        steps += 1;
        if step.progress != StageProgress::More {
            assert_eq!(step.progress, StageProgress::Done);
            break;
        }
        assert!(steps < 100, "the pass never finished");
    }
    assert!(steps > 2, "the pass was not spread over steps: {steps}");
    assert!(!runtime.engine().compaction_pass_in_flight(1));
    for i in 0..32 {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("key-{i}") },
        });
        let expected = if i < 16 { vec![42; 96] } else { vec![i as u8; 96] };
        assert!(
            matches!(response.response, CommandResponse::Bytes { value: Some(value) } if value == expected),
            "key-{i} lost its value across the stepped pass"
        );
    }

    // Nothing to compact: a step with compaction off is Idle and starts no pass.
    let off = StorageManagerOptions { enable_block_compaction: false, ..options.clone() };
    let mut idle_cursor = CompactionCursor::default();
    let mut budget = StageBudget::new(std::time::Duration::from_secs(60), 200);
    let idle = stage.step(1, &mut idle_cursor, &mut budget, &StageContext { options: &off, plan: None });
    assert_eq!(idle.progress, StageProgress::Idle);
}

/// COMPACTION RUNS ONLY WHILE LESS THAN HALF OF THE SEALED BYTES ARE LIVE.
///
/// Thirty-two keys on one slab, sealed. With a quarter of them overwritten the slab is three
/// quarters live: there IS dead space and stale-slab pressure says so, but the store is mostly live,
/// so the step must stay idle and start no pass. With three quarters overwritten the slab is a
/// quarter live and the step must start a pass. Both checks read the gate first, so a failure says
/// whether the gate or the stage disagreed.
#[test]
fn compaction_waits_until_less_than_half_the_sealed_bytes_are_live() {
    use super::compaction_stage::{compaction_space_utility_due, stale_block_pressure, CompactionCursor, CompactionStage};
    use super::round_budget::{BoundedStage, StageBudget, StageContext, StageProgress};

    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    runtime.engine().block_store().roll_slab_for_shard(1).unwrap();
    let overwrite = |keys: std::ops::Range<usize>| {
        for i in keys {
            let response = runtime.engine().execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("key-{i}"), value: vec![42; 96] },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
    };
    let options = StorageManagerOptions {
        enable_block_compaction: true,
        stale_block_slab_pressure: 1,
        reclaimable_physical_bytes_pressure: 1,
        ..options()
    };
    assert_eq!(
        options.compaction_space_utility_threshold_basis_points,
        crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS,
        "the fixture must run at the shipped threshold"
    );
    let context = StageContext { options: &options, plan: None };
    let stage = CompactionStage::new(&runtime);

    // A quarter dead: pressure, but not below half.
    overwrite(0..8);
    runtime.engine().publish_block_slab_live_bytes();
    let (pressure, _) = runtime.storage_manager_pressure_snapshot_with_report_details(1, &options, false);
    assert!(
        stale_block_pressure(&pressure, &options),
        "CONTROL: the old trigger would have run here, or this arm proves nothing: {pressure:?}"
    );
    assert!(
        !compaction_space_utility_due(&runtime, &options),
        "a store three quarters live opened the gate"
    );
    let mut cursor = CompactionCursor::default();
    let mut budget = StageBudget::new(std::time::Duration::from_secs(60), 200);
    let idle = stage.step(1, &mut cursor, &mut budget, &context);
    assert_eq!(idle.progress, StageProgress::Idle, "a mostly live store started a pass");
    assert!(!runtime.engine().compaction_pass_in_flight(1));

    // Seal what's been written so far into shard 1's own owned slab: without this, every write
    // -- the original seed and both overwrite batches -- lands on the one Active slab the gate
    // always excludes as the current writer's, and reclaim_gate reads a permanent 0/0 ("not
    // ready to collect") no matter how much of it is dead.
    runtime.engine().block_store().roll_slab_for_shard(1).unwrap();

    // Three quarters dead: below half, a pass starts.
    overwrite(8..24);
    runtime.engine().publish_block_slab_live_bytes();
    assert!(
        compaction_space_utility_due(&runtime, &options),
        "a store a quarter live kept the gate closed"
    );
    let mut cursor = CompactionCursor::default();
    let mut budget = StageBudget::new(std::time::Duration::from_secs(60), 200);
    let ran = stage.step(1, &mut cursor, &mut budget, &context);
    assert_ne!(ran.progress, StageProgress::Idle, "a mostly dead store started no pass");
    assert!(ran.status.ok, "{:?}", ran.status);
}

/// A tick-mode compaction step is exported under the same stage name a whole round uses, so the
/// scrape shows its busy time and longest step. A step that left the timing table alone ran
/// compaction and exported nothing for it. The step is the per-object merge scan: on a store whose
/// sealed slab is mostly dead it still moves no block off a slab -- slab collection empties slabs --
/// and counts no compaction run.
#[test]
fn a_tick_compaction_step_is_timed_under_the_compaction_stage_name() {
    use super::round_budget::ShardRoundState;

    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    runtime.engine().block_store().roll_slab_for_shard(1).unwrap();
    for i in 0..16 {
        assert!(
            runtime
                .engine()
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: format!("key-{i}"), value: vec![42; 96] },
                })
                .status
                .ok
        );
    }
    let options = StorageManagerOptions {
        enable_block_compaction: true,
        stale_block_slab_pressure: 1,
        reclaimable_physical_bytes_pressure: 1,
        // Half the seeded keys are overwritten, which is not below half: lift the gate so any dead
        // byte opens it, as these fixtures are about stepping, not about the gate.
        compaction_space_utility_threshold_basis_points: 10_000,
        ..options()
    };
    assert!(
        runtime.stats().storage_manager_stage_timing.get("compact_pages").is_none(),
        "nothing has run yet"
    );
    let period = std::time::Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let slabs_before = runtime.engine().block_store().slab_ids().unwrap();
    let report = runtime.run_compaction_step(1, &options, &mut state, period);
    assert!(report.status.ok, "{:?}", report.status);
    assert!(
        report.skipped_stages.iter().any(|stage| stage == "compact_pages_idle" || stage == "compact_pages_merge_pending"),
        "the merge scan did not run: {report:?}"
    );
    assert!(report.executed_stages.is_empty(), "the merge scan reported work it does not do yet: {report:?}");
    assert_eq!(
        runtime.engine().block_store().slab_ids().unwrap(),
        slabs_before,
        "the compaction step changed the slabs: emptying slabs is slab collection's"
    );
    assert_eq!(runtime.stats().compaction_runs, 0, "the merge scan counted a compaction run");
    let timing = runtime
        .stats()
        .storage_manager_stage_timing
        .get("compact_pages")
        .cloned()
        .expect("a tick compaction step must be timed under the stage name the scrape exports");
    assert_eq!(timing.rounds_executed, 1);
    assert!(timing.total_us > 0 && timing.max_us == timing.total_us, "{timing:?}");
}

/// THE MERGE SCAN WALKS ITS OBJECTS FROM A CURSOR AND WRAPS. Each step examines at most its object
/// budget, the cursor advances between steps, and once the buckets run out the cursor starts over.
/// A store of strings only has no merge candidate. Disabled, the step scans nothing.
#[test]
fn the_merge_scan_walks_its_buckets_from_a_cursor_and_wraps() {
    use super::round_budget::ShardRoundState;
    use crate::engine::MergeScanCursor;

    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    let engine = runtime.engine();
    let mut cursor = MergeScanCursor::default();
    let mut steps = 0;
    loop {
        let scan = engine.merge_scan_step(1, &mut cursor, 1);
        assert!(scan.examined_objects <= 1, "{scan:?}");
        assert!(scan.candidates.is_empty(), "a string has no merge candidate: {scan:?}");
        steps += 1;
        if scan.wrapped {
            assert_eq!(cursor, MergeScanCursor::default(), "a wrapped scan left its cursor behind");
            break;
        }
        assert_ne!(cursor, MergeScanCursor::default(), "a step that did not wrap left no cursor");
        assert!(steps < 1_000_000, "the scan never wrapped");
    }
    assert!(steps > 1, "CONTROL: one object per step and a single step covered the shard");

    let disabled = StorageManagerOptions { enable_block_compaction: false, ..options() };
    let period = std::time::Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let report = runtime.run_compaction_step(1, &disabled, &mut state, period);
    assert!(report.skipped_stages.iter().any(|stage| stage == "compact_pages_disabled"), "{report:?}");
    assert_eq!(state.cursors.compaction.merge_scan, crate::engine::MergeScanCursor::default(), "a disabled step moved the cursor");
}

/// AN IDLE COMPACTION STEP IS TIMED TOO, AND COUNTS NO RUN. A step that only asks the gate and finds
/// nothing to do is still time the compaction slot spent, so it is a round of the stage's series,
/// which is what makes the series comparable with a compactor timed on every tick. The run counters
/// still count only steps that did work.
#[test]
fn an_idle_compaction_step_is_timed_and_counts_no_run() {
    use super::round_budget::ShardRoundState;

    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded(dir.path());
    // Nothing sealed and nothing overwritten: the gate stays closed and the step is idle.
    let options = StorageManagerOptions { enable_block_compaction: true, ..options() };
    let period = std::time::Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let report = runtime.run_compaction_step(1, &options, &mut state, period);
    assert!(report.status.ok, "{:?}", report.status);
    assert!(
        report.skipped_stages.iter().any(|stage| stage == "compact_pages_idle"),
        "CONTROL: the step was not idle, so this says nothing about idle timing: {report:?}"
    );
    let timing = runtime
        .stats()
        .storage_manager_stage_timing
        .get("compact_pages")
        .cloned()
        .expect("an idle compaction step must still be timed under the stage name");
    assert_eq!(timing.rounds_executed, 1, "{timing:?}");
    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_compact_runs, 0, "an idle step counted a compaction run");
    assert_eq!(stats.compaction_runs, 0, "an idle step counted a finished pass");
}

/// EVERY STAGE IS CALLED AND TIMED ON EVERY TICK, AN IDLE ONE INCLUDED. A quiet shard with the
/// shipped options gives no stage any work, and each still makes its call and records a round of
/// its series. Slab collection is called directly, with no slot gate in front of it, and its idle
/// call answers from memory: three ticks must add three of its gate rows and take no pressure
/// snapshot. The first tick is a warm-up, because a fresh slab-collection cursor builds one round
/// to record the log front it compares against. Planted faults: dropping the idle record leaves
/// the stage rows short; putting a slot gate back in front of slab collection leaves its gate
/// rows unmoved. Either turns this red.
#[test]
fn a_tick_with_every_gate_closed_still_times_every_stage() {
    use super::round_budget::{HeavySlot, ShardRoundState};

    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_keys(dir.path(), 0);
    let options = StorageManagerOptions::default();
    let period = std::time::Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let rounds = |runtime: &DataNodeRuntime, stage: &str| {
        runtime.stats().storage_manager_stage_timing.get(stage).map_or(0, |timing| timing.rounds_executed)
    };
    // Warm-up: a fresh slab-collection cursor builds one round.
    runtime.run_storage_manager_tick(1, &options, &mut state, period);
    let stages: Vec<&str> = HeavySlot::ALL
        .into_iter()
        .map(|slot| slot.stage_name())
        .chain(["prepare", "expire", "reap_metrics", "reclaim_page.gate", "pressure_snapshot"])
        .collect();
    let before: Vec<u64> = stages.iter().map(|stage| rounds(&runtime, stage)).collect();
    let runs_before = runtime.stats().storage_manager_runs;
    for tick in 0..3 {
        let ran = runtime.run_storage_manager_tick(1, &options, &mut state, period);
        assert!(
            ran.is_empty(),
            "CONTROL: tick {tick} ran a slot on an empty shard, so it says nothing about idle stages: {:?}",
            ran.iter().map(|(slot, _)| *slot).collect::<Vec<_>>()
        );
    }
    for (stage, before) in stages.iter().zip(before) {
        let added = rounds(&runtime, stage) - before;
        // The pressure snapshot belongs to a built round: an idle call takes none.
        let expected = if *stage == "pressure_snapshot" { 0 } else { 3 };
        assert_eq!(added, expected, "{stage}: {added} rounds over three quiet ticks, expected {expected}");
    }
    let stats = runtime.stats();
    for stage in &stages {
        if let Some(timing) = stats.storage_manager_stage_timing.get(*stage) {
            assert!(timing.max_us <= timing.total_us, "{stage}: {timing:?}");
        }
    }
    assert_eq!(stats.storage_manager_runs, runs_before, "an idle tick counted a storage-manager run");
}

#[test]
fn timer_manager_compacts_without_a_partial_response_while_explicit_calls_keep_details() {
    for detailed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let runtime = seeded(dir.path());
        runtime.engine().block_store().roll_slab_for_shard(1).unwrap();
        for i in 0..16 {
            assert!(
                runtime
                    .engine()
                    .execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringSet {
                            key: format!("key-{i}"),
                            value: vec![42; 96]
                        },
                    })
                    .status
                    .ok
            );
        }
        // Slab emptying is a step of slab collection, so collection is on; half the seeded keys are
        // overwritten, which is not below half, so the gate is lifted as the step fixtures lift it.
        let report = runtime.run_storage_manager_once_with_report_details(
            1,
            StorageManagerOptions {
                enable_block_compaction: true,
                enable_block_gc: true,
                stale_block_slab_pressure: 1,
                reclaimable_physical_bytes_pressure: 1,
                compaction_space_utility_threshold_basis_points: 10_000,
                ..options()
            },
            detailed,
        );
        assert!(report.status.ok, "{:?}", report.status);
        assert!(
            report
                .executed_stages
                .iter()
                .any(|stage| stage == "reclaim_page_relocate"),
            "{report:?}"
        );
        assert_eq!(runtime.stats().compaction_runs, 1);
        assert_eq!(runtime.stats().storage_manager_compact_runs, 1);
        if detailed {
            let compaction = report
                .compaction_report
                .expect("explicit compaction report");
            assert!(compaction.rewritten_object_blocks > 0);
            assert!(!compaction.model_layouts.is_empty());
        } else {
            assert!(report.compaction_report.is_none());
        }
    }
}

/// A LOOP ROUND'S INDEX STAGE BUILDS NO LIFECYCLE PLAN AND STILL COLLECTS.
///
/// The reclaim_index stage asks for no dump, so on a loop round (no detailed report) it collects
/// directly instead of applying the lifecycle; install roll-forward and manifest prune are the
/// reclaim_wal stage's.
/// The index log is grown past its floor so the capped reclaim_wal stage's forced dump gives the
/// collector a durable frontier; the rounds must then shrink the index log, every one of them on
/// the plan-free branch. Control: detailed rounds on the same shape take the full apply (the branch
/// counter does not move) and still report their manifest prune. Planted fault: make the stage
/// apply the lifecycle on every round and the branch counter stays at 0.
#[test]
fn a_loop_round_index_stage_builds_no_lifecycle_plan_and_still_collects() {
    fn grown(dir: &std::path::Path) -> (DataNodeRuntime, usize) {
        // Exercise collection of superseded items. Empty claim records alone
        // cannot satisfy the live-item density gate.
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(self.0));
                crate::index_log::set_index_log_segment_bytes_for_test(None);
            }
        }
        let _reset = Reset(crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.replace(true)));
        crate::index_log::set_index_log_segment_bytes_for_test(Some(128 * 1024));
        let runtime = seeded_keys_with_bucket_range(dir, 0, 127);
        let floor = crate::engine::reports::StorageManagerCycleRequest::default()
            .index_gc_index_log_bytes_threshold;
        let engine = runtime.engine();
        let mut written = 0usize;
        while engine.index_log_store().log_len_bytes(1) < floor + floor / 4 {
            assert!(written < 400_000, "PRECONDITION: the index log never passed {floor} bytes");
            for i in written..written + 1_000 {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: format!("planless-{:07}", i % 500), value: vec![i as u8; 48] },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
            written += 1_000;
        }
        let records = engine.index_log_store().scan(1, 0, u64::MAX, u64::MAX).expect("scan the index").len();
        (runtime, records)
    }
    let loop_options = || StorageManagerOptions { min_undumped_wal_records: 1, min_undumped_wal_bytes: 0, enable_block_compaction: false, ..StorageManagerOptions::default() };

    let dir = tempfile::tempdir().unwrap();
    let (runtime, before) = grown(dir.path());
    assert!(before > 0);
    let rounds_before = INDEX_STAGE_PLANLESS_ROUNDS.with(std::cell::Cell::get);
    // The forced dump is capped per round, so the durable frontier can take several rounds to pass
    // the oldest records; stop at the first round that shrinks the log.
    let count = |runtime: &DataNodeRuntime| {
        runtime.engine().index_log_store().scan(1, 0, u64::MAX, u64::MAX).expect("scan the index").len()
    };
    let mut index_rounds = 0u64;
    let mut after = before;
    for _ in 0..40 {
        let report = runtime.run_storage_manager_once_with_report_details(1, loop_options(), false);
        assert!(report.status.ok, "{:?}", report.status);
        if report.executed_stages.iter().any(|stage| stage == "reclaim_index") {
            index_rounds += 1;
        }
        after = count(&runtime);
        if after < before {
            break;
        }
    }
    let planless = INDEX_STAGE_PLANLESS_ROUNDS.with(std::cell::Cell::get) - rounds_before;
    assert!(index_rounds > 0, "the index stage never ran on a loop round");
    assert_eq!(planless, index_rounds, "every loop round's index stage must take the plan-free branch");
    assert!(after < before, "loop rounds without the lifecycle apply must still collect: {before} before, {after} after");

    // CONTROL: detailed rounds keep the full apply and its report.
    let control_dir = tempfile::tempdir().unwrap();
    let (control, _) = grown(control_dir.path());
    let before_detailed = INDEX_STAGE_PLANLESS_ROUNDS.with(std::cell::Cell::get);
    let report = control.run_storage_manager_once_with_report_details(1, loop_options(), true);
    assert!(report.status.ok, "{:?}", report.status);
    assert_eq!(INDEX_STAGE_PLANLESS_ROUNDS.with(std::cell::Cell::get), before_detailed,
        "a detailed round took the plan-free branch");
    assert!(
        report.lifecycle_report.as_ref().and_then(|r| r.dump_manifest.as_ref()).is_some(),
        "a detailed round must still report its bucket publication"
    );
}

/// A settled shard: seeded, then given enough loop rounds to dump what the seed wrote and collect
/// what that freed. Nobody writes to it afterwards.
fn settled(dir: &std::path::Path) -> DataNodeRuntime {
    settled_with(dir, 64)
}

/// The same settling, at a caller-chosen key count: seed, then round until nothing is left dirty.
///
/// Settling forces the dump gate open (`min_undumped_wal_records: 0`, which the gate reads as a
/// floor of 1 record) rather than using `StorageManagerOptions::default()`'s real floors: the
/// record trigger defaults OFF (`WAL_DUMP_RECORD_TRIGGER_OFF` = `u64::MAX`) and the byte trigger
/// defaults to 128 MiB, so at small key counts the seeded bytes cross that floor anyway and the
/// gate opens on its own, but at larger counts with small values (100,000 x 96 B is ~9.6 MB, well
/// under 128 MiB) neither floor ever trips, nothing is ever dumped, and every later round still
/// finds the same shard fully dirty. Forcing the gate for settling answers "is the shard actually
/// idle once it has been dumped", not "does this fixture's byte total happen to clear the
/// production floor". NOTE: `min_undumped_wal_bytes: 0` does NOT force the gate open -- the byte
/// term is itself gated on `min_undumped_wal_bytes > 0`, so 0 disables it, same as OFF.
fn settled_with(dir: &std::path::Path, keys: usize) -> DataNodeRuntime {
    let runtime = seeded_keys(dir, keys);
    // Also lifts the per-round dump cap (`0` means "every dirty bucket, uncapped" -- see
    // `selected_dirty_bucket_count`'s own match arm): the production default caps a round at 200
    // buckets, so 12 settle rounds could clear at most 2,400 of 100,000 -- the gate opening is not
    // enough by itself at this scale.
    let settle_options = StorageManagerOptions {
        min_undumped_wal_records: 0,
        max_dump_buckets_per_round: 0,
        ..StorageManagerOptions::default()
    };
    for _ in 0..12 {
        let report = runtime.run_storage_manager_once_with_report_details(
            1, settle_options.clone(), false,
        );
        assert!(report.status.ok, "{:?}", report.status);
    }
    runtime
}

/// AN IDLE TICK BUILDS NO LIFECYCLE PLAN, ANYWHERE IN THE ROUND.
///
/// Every stage is called every tick and gates itself from counters. The round's opening pressure
/// snapshot used to build a whole lifecycle plan (dirty claims, dump selection, manifest listing) on
/// every tick to publish figures the gates read; it now reads the shard's gauges and the slab half
/// only, and a stage that needs the plan builds it past its own gate. On a settled shard no gate
/// opens, so the round builds none. CONTROL, same shard and round: the plant makes the snapshot
/// build the plan again and the counter must see it.
#[test]
fn an_idle_tick_builds_no_lifecycle_plan() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled(dir.path());
    let round = |planted: bool| {
        PLANT_ROUND_SNAPSHOT_BUILDS_THE_PLAN.with(|plant| plant.set(planted));
        let before = crate::engine::calling_thread_lifecycle_plan_builds();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, StorageManagerOptions::default(), false,
        );
        PLANT_ROUND_SNAPSHOT_BUILDS_THE_PLAN.with(|plant| plant.set(false));
        assert!(report.status.ok, "{:?}", report.status);
        (crate::engine::calling_thread_lifecycle_plan_builds() - before, report)
    };
    let (planted, _) = round(true);
    assert!(planted >= 1, "CONTROL: the planted snapshot built no plan, so the counter cannot see one");
    let (plans, report) = round(false);
    assert_eq!(
        plans, 0,
        "an idle tick built {plans} lifecycle plan(s); stages run {:?}, pressure {:?}",
        report.executed_stages, report.pressure
    );
}

/// THE LOOP'S SNAPSHOT PUBLISHES WHAT THE PLAN WOULD HAVE: the figures it now reads from gauges and
/// the slab half equal the ones a plan-built snapshot gives, on a shard with dirty buckets and an
/// undumped log, and again once it has settled.
#[test]
fn the_loop_snapshot_reads_the_same_figures_as_the_plan() {
    let compare = |runtime: &DataNodeRuntime, label: &str| {
        let options = StorageManagerOptions::default();
        let (planned, plan, _, _) =
            runtime.storage_manager_pressure_snapshot_with_phase_details(1, &options, false, true);
        assert!(plan.is_some(), "{label}: the plan-built snapshot returned no plan");
        let (gauged, plan, _, _) =
            runtime.storage_manager_pressure_snapshot_with_phase_details(1, &options, false, false);
        assert!(plan.is_none(), "{label}: the loop snapshot built a plan");
        let figures = |p: &StorageManagerPressureSnapshot| {
            (
                p.dirty_bucket_count,
                p.undumped_wal_records,
                p.wal_bytes,
                p.stale_block_slab_count,
                p.reclaim_candidate_count,
                p.reclaimable_physical_bytes,
                p.delayed_destroy_slab_count,
            )
        };
        assert_eq!(figures(&gauged), figures(&planned), "{label}: the loop snapshot disagrees with the plan");
    };
    let dir = tempfile::tempdir().unwrap();
    let dirty = seeded_keys(dir.path(), 64);
    let before = dirty.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    assert!(
        before.dirty_bucket_count > 0 && before.undumped_wal_records > 0,
        "PRECONDITION: the seeded shard must have dirty buckets and an undumped log: {before:?}"
    );
    compare(&dirty, "dirty");
    let settled_dir = tempfile::tempdir().unwrap();
    let clean = settled(settled_dir.path());
    assert!(clean.engine().write_ahead_log_store().stats_without_rescan(1).last_sequence > 0,
        "the settled cohort must retain an actual written log");
    let clean_pressure = clean.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, true,
    ).0;
    assert_eq!(clean_pressure.dirty_bucket_count, 0);
    assert_eq!(clean_pressure.undumped_wal_records, 0,
        "retained pages of clean owners do not become undumped after manifest pruning");
    compare(&clean, "settled");
    assert!(clean.engine().execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "after-settle".into(), value: vec![7; 96] },
    }).status.ok);
    let redirtied = clean.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, true,
    ).0;
    assert!(redirtied.dirty_bucket_count > 0);
    assert_eq!(redirtied.undumped_wal_records, 1,
        "the new dirty claim counts its own record, not clean retained pages");
    compare(&clean, "redirtied");

    // QUARANTINED SLABS, young and then past the collection grace. The block-collection trigger
    // reads `reclaimable_physical_bytes`, which on a loop round is the quarantine's bytes as the
    // slab helper lists them; it must read what the plan's would under the same grace, whichever
    // side of it the quarantine sits. Overwrites over a small keyspace make whole slabs fall out of
    // use, and the rounds collect them into quarantine.
    let quarantined = {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        )
    };
    let mut written = 0usize;
    for _ in 0..6 {
        for index in 0..400 {
            let response = quarantined.engine().execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("quarantined-{:06}", (written + index) % 100),
                    value: vec![b'v'; 96],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        written += 400;
        let report = quarantined.run_storage_manager_once(1, StorageManagerOptions::default());
        assert!(report.status.ok, "{:?}", report.status);
        // Seal the slab this round wrote to. A slab only falls out of use once it is sealed and
        // every block on it has been overwritten, and the default slab is far larger than this
        // keyspace, so without the roll nothing is ever sealed and nothing can be quarantined.
        quarantined.engine().block_store().roll_slab().expect("roll the writer slab");
    }
    let held = quarantined.engine().block_store().delayed_destroy_slab_ids().unwrap_or_default().len();
    assert!(
        held > 0,
        "PRECONDITION: the rounds quarantined no slab, so the quarantine figures are not exercised;          snapshot {:?}; in-memory {:?}; catalog {:?}; tally {:?}",
        quarantined
            .storage_manager_pressure_snapshot_with_phase_details(1, &StorageManagerOptions::default(), false, false)
            .0,
        quarantined.engine().storage_slab_figures_in_memory(1),
        quarantined.engine().block_store().catalog_slab_rows(1),
        quarantined.engine().block_slab_live_tallies(1)
    );
    let young = quarantined
        .storage_manager_pressure_snapshot_with_phase_details(1, &StorageManagerOptions::default(), false, false)
        .0;
    // The quarantine's bytes are the trash files' own sizes, as the store lists them. Held to that
    // figure rather than to "above zero", which says nothing about what the files hold.
    let listed_bytes = quarantined
        .engine()
        .block_store()
        .delayed_destroy_slab_reports()
        .unwrap_or_default()
        .iter()
        .map(|report| report.physical_bytes)
        .sum::<u64>();
    assert!(
        young.delayed_destroy_slab_count > 0 && young.reclaimable_physical_bytes == listed_bytes,
        "the loop snapshot does not see the quarantine (the trash lists {listed_bytes} bytes): {young:?}"
    );
    compare(&quarantined, "quarantined, inside the grace");
    quarantined
        .engine()
        .block_store()
        .backdate_delayed_destroy_stamps_for_test(25 * 60 * 60 * 1000)
        .expect("backdate the quarantine");
    compare(&quarantined, "quarantined, past the grace");
}

/// A LOOP TICK READS ITS SLAB FIGURES FROM MEMORY. The slab half of the snapshot is the catalog
/// joined with the shard's live tally: it lists no slab or trash directory, stats no slab and reads
/// no slab file, so the file census (`storage_slab_pressure`) is not called. CONTROL, same shard:
/// the plant makes the in-memory read decline, the snapshot takes the file census again, and the
/// counter must see it. The figures themselves are held equal to the plan's by
/// `the_loop_snapshot_reads_the_same_figures_as_the_plan`.
#[test]
fn a_loop_tick_reads_its_slab_figures_from_memory() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled(dir.path());
    let options = StorageManagerOptions::default();
    let snapshot = |planted: bool| {
        crate::engine::PLANT_SNAPSHOT_READS_THE_FILES.with(|plant| plant.set(planted));
        let before = crate::engine::calling_thread_slab_pressure_builds();
        let (pressure, plan, _, _) =
            runtime.storage_manager_pressure_snapshot_with_phase_details(1, &options, false, false);
        crate::engine::PLANT_SNAPSHOT_READS_THE_FILES.with(|plant| plant.set(false));
        assert!(plan.is_none(), "the loop snapshot built a plan");
        (crate::engine::calling_thread_slab_pressure_builds() - before, pressure)
    };
    let (planted, _) = snapshot(true);
    assert!(planted >= 1, "CONTROL: the planted snapshot took no file census, so the counter cannot see one");
    for tick in 0..3 {
        let (census_reads, pressure) = snapshot(false);
        assert_eq!(
            census_reads, 0,
            "tick {tick} took the file census (or the shard's live tally is not derived); pressure {pressure:?}; catalog {:?}; tally {:?}",
            runtime.engine().block_store().catalog_slab_rows(1),
            runtime.engine().block_slab_live_tallies(1)
        );
    }
}

/// A MEASUREMENT, NOT A GUARD: what a quiet maintenance round costs, and which scans it makes.
///
/// A shard that has been settled and is then left alone, 200 production-mode rounds back to back.
/// It prints the mean time per round and every scan counter that moved, per round. Run with
/// `--ignored --nocapture`. A counter that moves on every quiet round is a walk the round makes
/// for nothing.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn quiet_round_cost_probe() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled(dir.path());
    let before = crate::durability_metrics::snapshot();
    let rounds = 200u32;
    let started = std::time::Instant::now();
    for _ in 0..rounds {
        let report = runtime.run_storage_manager_once_with_report_details(
            1, StorageManagerOptions::default(), false,
        );
        assert!(report.status.ok, "{:?}", report.status);
    }
    let total = started.elapsed();
    let after = crate::durability_metrics::snapshot();
    println!(
        "QUIET ROUND PROBE: {rounds} rounds in {:.1} ms, mean {:.1} us per round",
        total.as_secs_f64() * 1000.0,
        total.as_secs_f64() * 1_000_000.0 / f64::from(rounds)
    );
    for (name, count) in &after {
        let moved = count.saturating_sub(before.get(name).copied().unwrap_or(0));
        if moved > 0 {
            println!(
                "QUIET ROUND PROBE: scan {name} moved {moved} over {rounds} rounds ({:.2} per round)",
                moved as f64 / f64::from(rounds)
            );
        }
    }
}

/// THE SAME PROBE, AT 100,000 KEYS: whether the quiet-round cost at scale is in the slab figures
/// (which stay at zero scans per `quiet_round_cost_probe`) or elsewhere. Fewer rounds, because one
/// round at this size is not free.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn quiet_round_cost_probe_100k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 100_000);
    let before = crate::durability_metrics::snapshot();
    let rounds = 20u32;
    // VERIFYING THE FIXTURE ITSELF: is the store actually quiet, or still working a dump backlog
    // the settling rounds' dump cap could not clear? If this is nonzero, the rounds below are
    // measuring backlog dumping, not an idle tick.
    let pre = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "QUIET ROUND PROBE 100K: before measured rounds, dirty_bucket_count={} undumped_wal_records={}",
        pre.dirty_bucket_count, pre.undumped_wal_records
    );
    let started = std::time::Instant::now();
    for _ in 0..rounds {
        let report = runtime.run_storage_manager_once_with_report_details(
            1, StorageManagerOptions::default(), false,
        );
        assert!(report.status.ok, "{:?}", report.status);
    }
    let total = started.elapsed();
    let post = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "QUIET ROUND PROBE 100K: after measured rounds, dirty_bucket_count={} undumped_wal_records={}",
        post.dirty_bucket_count, post.undumped_wal_records
    );
    // The per-stage timing the runtime already keeps for itself (`reclaim_wal.*` and the rest),
    // read after the rounds above instead of threaded through the report, which carries none of
    // it on this path.
    for (name, timing) in &runtime.stats().storage_manager_stage_timing {
        if timing.rounds_executed > 0 {
            println!(
                "QUIET ROUND PROBE 100K: stage {name} total {} us over {} rounds ({:.2} us/round), max {} us",
                timing.total_us,
                timing.rounds_executed,
                timing.total_us as f64 / timing.rounds_executed as f64,
                timing.max_us
            );
        }
    }
    let after = crate::durability_metrics::snapshot();
    println!(
        "QUIET ROUND PROBE 100K: {rounds} rounds in {:.1} ms, mean {:.2} ms per round",
        total.as_secs_f64() * 1000.0,
        total.as_secs_f64() * 1000.0 / f64::from(rounds)
    );
    for (name, count) in &after {
        let moved = count.saturating_sub(before.get(name).copied().unwrap_or(0));
        if moved > 0 {
            println!(
                "QUIET ROUND PROBE 100K: scan {name} moved {moved} over {rounds} rounds ({:.2} per round)",
                moved as f64 / f64::from(rounds)
            );
        }
    }
}

/// THE PRODUCTION-CAPPED DUMP ROUND, ISOLATED: settles at 100,000 keys (the settle loop lifts
/// the cap only to clear its own huge initial backlog fast -- see `settled_with`'s own comment),
/// takes a stats snapshot, dirties exactly 500 NEW keys (more than the 200-bucket cap so the cap
/// actually bites), runs exactly ONE round with the shipped default options (cap = 200), and
/// prints the DELTA in per-stage timing across that one round only -- not a cumulative figure
/// that could include the uncapped settling rounds.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn one_capped_dump_round_isolated_at_100k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 100_000);
    let pre = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "CAPPED ROUND ISOLATED: before dirtying, dirty_bucket_count={} undumped_wal_records={}",
        pre.dirty_bucket_count, pre.undumped_wal_records
    );
    for i in 0..2000 {
        let response = runtime.engine().execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: format!("key-{i}"),
                value: vec![(i % 256) as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    let mid = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "CAPPED ROUND ISOLATED: after dirtying 2000 keys, dirty_bucket_count={} undumped_wal_records={}",
        mid.dirty_bucket_count, mid.undumped_wal_records
    );
    // Forces the gate open (the record-count gate is WAL_DUMP_RECORD_TRIGGER_OFF and the byte
    // gate is 128 MiB by production default, neither of which 2,000 small records reaches) while
    // LEAVING max_dump_buckets_per_round at its production default (200) -- this isolates the
    // capped dump's own cost from the separate question of when the gate opens in practice.
    let gate_open_options = StorageManagerOptions {
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    for round_num in 0..30 {
        let before_timing: std::collections::HashMap<_, _> = runtime
            .stats()
            .storage_manager_stage_timing
            .iter()
            .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
            .collect();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, gate_open_options.clone(), false,
        );
        let elapsed = started.elapsed();
        assert!(report.status.ok, "{:?}", report.status);
        let dump_fired = runtime
            .stats()
            .storage_manager_stage_timing
            .get("reclaim_wal")
            .map(|t| t.rounds_executed)
            .unwrap_or(0)
            > before_timing.get("reclaim_wal").map(|(_, r)| *r).unwrap_or(0);
        println!(
            "CAPPED ROUND ISOLATED: round {round_num} wall time {:.3} ms, dump_fired={dump_fired}",
            elapsed.as_secs_f64() * 1000.0
        );
        if dump_fired {
            for (name, timing) in &runtime.stats().storage_manager_stage_timing {
                let (before_us, before_rounds) = before_timing.get(name).copied().unwrap_or((0, 0));
                let delta_us = timing.total_us.saturating_sub(before_us);
                let delta_rounds = timing.rounds_executed.saturating_sub(before_rounds);
                if delta_rounds > 0 {
                    println!(
                        "CAPPED ROUND ISOLATED: round {round_num} stage {name} delta {delta_us} us over {delta_rounds} round(s)"
                    );
                }
            }
            let post = runtime.storage_manager_pressure_snapshot_with_phase_details(
                1, &StorageManagerOptions::default(), false, false,
            ).0;
            println!(
                "CAPPED ROUND ISOLATED: after dump round {round_num}, dirty_bucket_count={} undumped_wal_records={}",
                post.dirty_bucket_count, post.undumped_wal_records
            );
            break;
        }
    }
}

#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn one_capped_dump_round_isolated_at_300k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 300_000);
    let pre = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "CAPPED ROUND ISOLATED: before dirtying, dirty_bucket_count={} undumped_wal_records={}",
        pre.dirty_bucket_count, pre.undumped_wal_records
    );
    for i in 0..2000 {
        let response = runtime.engine().execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: format!("key-{i}"),
                value: vec![(i % 256) as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    let mid = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "CAPPED ROUND ISOLATED: after dirtying 2000 keys, dirty_bucket_count={} undumped_wal_records={}",
        mid.dirty_bucket_count, mid.undumped_wal_records
    );
    // Forces the gate open (the record-count gate is WAL_DUMP_RECORD_TRIGGER_OFF and the byte
    // gate is 128 MiB by production default, neither of which 2,000 small records reaches) while
    // LEAVING max_dump_buckets_per_round at its production default (200) -- this isolates the
    // capped dump's own cost from the separate question of when the gate opens in practice.
    let gate_open_options = StorageManagerOptions {
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    for round_num in 0..30 {
        let before_timing: std::collections::HashMap<_, _> = runtime
            .stats()
            .storage_manager_stage_timing
            .iter()
            .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
            .collect();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, gate_open_options.clone(), false,
        );
        let elapsed = started.elapsed();
        assert!(report.status.ok, "{:?}", report.status);
        let dump_fired = runtime
            .stats()
            .storage_manager_stage_timing
            .get("reclaim_wal")
            .map(|t| t.rounds_executed)
            .unwrap_or(0)
            > before_timing.get("reclaim_wal").map(|(_, r)| *r).unwrap_or(0);
        println!(
            "CAPPED ROUND ISOLATED: round {round_num} wall time {:.3} ms, dump_fired={dump_fired}",
            elapsed.as_secs_f64() * 1000.0
        );
        if dump_fired {
            for (name, timing) in &runtime.stats().storage_manager_stage_timing {
                let (before_us, before_rounds) = before_timing.get(name).copied().unwrap_or((0, 0));
                let delta_us = timing.total_us.saturating_sub(before_us);
                let delta_rounds = timing.rounds_executed.saturating_sub(before_rounds);
                if delta_rounds > 0 {
                    println!(
                        "CAPPED ROUND ISOLATED: round {round_num} stage {name} delta {delta_us} us over {delta_rounds} round(s)"
                    );
                }
            }
            let post = runtime.storage_manager_pressure_snapshot_with_phase_details(
                1, &StorageManagerOptions::default(), false, false,
            ).0;
            println!(
                "CAPPED ROUND ISOLATED: after dump round {round_num}, dirty_bucket_count={} undumped_wal_records={}",
                post.dirty_bucket_count, post.undumped_wal_records
            );
            break;
        }
    }
}


/// THE DUMP ROUND WITH ITS OBJECT CAP EXPLICITLY ENABLED, AT 100k KEYS: same shape as
/// `one_capped_dump_round_isolated_at_100k`, but with `max_dump_objects_per_round` set
/// non-zero (500, matching compaction's own COMPACTION_ROUND_OBJECTS) instead of left at its
/// shipped default of 0 (unbounded). Measures what the cap actually does once a caller opts in.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn capped_dump_round_with_object_cap_enabled_at_100k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 100_000);
    let pre = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "OBJECT CAP ROUND: before dirtying, dirty_bucket_count={} undumped_wal_records={}",
        pre.dirty_bucket_count, pre.undumped_wal_records
    );
    for i in 0..2000 {
        let response = runtime.engine().execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: format!("key-{i}"),
                value: vec![(i % 256) as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    let gate_open_options = StorageManagerOptions {
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        max_dump_objects_per_round: 500,
        ..StorageManagerOptions::default()
    };
    for round_num in 0..30 {
        let before_timing: std::collections::HashMap<_, _> = runtime
            .stats()
            .storage_manager_stage_timing
            .iter()
            .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
            .collect();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, gate_open_options.clone(), false,
        );
        let elapsed = started.elapsed();
        assert!(report.status.ok, "{:?}", report.status);
        let dump_fired = runtime
            .stats()
            .storage_manager_stage_timing
            .get("reclaim_wal")
            .map(|t| t.rounds_executed)
            .unwrap_or(0)
            > before_timing.get("reclaim_wal").map(|(_, r)| *r).unwrap_or(0);
        println!(
            "OBJECT CAP ROUND: round {round_num} wall time {:.3} ms, dump_fired={dump_fired}",
            elapsed.as_secs_f64() * 1000.0
        );
        if dump_fired {
            for (name, timing) in &runtime.stats().storage_manager_stage_timing {
                let (before_us, before_rounds) = before_timing.get(name).copied().unwrap_or((0, 0));
                let delta_us = timing.total_us.saturating_sub(before_us);
                let delta_rounds = timing.rounds_executed.saturating_sub(before_rounds);
                if delta_rounds > 0 {
                    println!(
                        "OBJECT CAP ROUND: round {round_num} stage {name} delta {delta_us} us over {delta_rounds} round(s)"
                    );
                }
            }
            let post = runtime.storage_manager_pressure_snapshot_with_phase_details(
                1, &StorageManagerOptions::default(), false, false,
            ).0;
            println!(
                "OBJECT CAP ROUND: after dump round {round_num}, dirty_bucket_count={} undumped_wal_records={}",
                post.dirty_bucket_count, post.undumped_wal_records
            );
            break;
        }
    }
}

/// THE DUMP ROUND WITH ITS OBJECT CAP EXPLICITLY ENABLED, AT 300k KEYS: same shape as
/// `one_capped_dump_round_isolated_at_300k`, but with `max_dump_objects_per_round` set
/// non-zero (500, matching compaction's own COMPACTION_ROUND_OBJECTS) instead of left at its
/// shipped default of 0 (unbounded). Measures what the cap actually does once a caller opts in.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn capped_dump_round_with_object_cap_enabled_at_300k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 300_000);
    let pre = runtime.storage_manager_pressure_snapshot_with_phase_details(
        1, &StorageManagerOptions::default(), false, false,
    ).0;
    println!(
        "OBJECT CAP ROUND: before dirtying, dirty_bucket_count={} undumped_wal_records={}",
        pre.dirty_bucket_count, pre.undumped_wal_records
    );
    for i in 0..2000 {
        let response = runtime.engine().execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: format!("key-{i}"),
                value: vec![(i % 256) as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    let gate_open_options = StorageManagerOptions {
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        max_dump_objects_per_round: 500,
        ..StorageManagerOptions::default()
    };
    for round_num in 0..30 {
        let before_timing: std::collections::HashMap<_, _> = runtime
            .stats()
            .storage_manager_stage_timing
            .iter()
            .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
            .collect();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, gate_open_options.clone(), false,
        );
        let elapsed = started.elapsed();
        assert!(report.status.ok, "{:?}", report.status);
        let dump_fired = runtime
            .stats()
            .storage_manager_stage_timing
            .get("reclaim_wal")
            .map(|t| t.rounds_executed)
            .unwrap_or(0)
            > before_timing.get("reclaim_wal").map(|(_, r)| *r).unwrap_or(0);
        println!(
            "OBJECT CAP ROUND: round {round_num} wall time {:.3} ms, dump_fired={dump_fired}",
            elapsed.as_secs_f64() * 1000.0
        );
        if dump_fired {
            for (name, timing) in &runtime.stats().storage_manager_stage_timing {
                let (before_us, before_rounds) = before_timing.get(name).copied().unwrap_or((0, 0));
                let delta_us = timing.total_us.saturating_sub(before_us);
                let delta_rounds = timing.rounds_executed.saturating_sub(before_rounds);
                if delta_rounds > 0 {
                    println!(
                        "OBJECT CAP ROUND: round {round_num} stage {name} delta {delta_us} us over {delta_rounds} round(s)"
                    );
                }
            }
            let post = runtime.storage_manager_pressure_snapshot_with_phase_details(
                1, &StorageManagerOptions::default(), false, false,
            ).0;
            println!(
                "OBJECT CAP ROUND: after dump round {round_num}, dirty_bucket_count={} undumped_wal_records={}",
                post.dirty_bucket_count, post.undumped_wal_records
            );
            break;
        }
    }
}


/// THE OBJECT CAP'S EFFECT ON A DENSITY-REALISTIC SHARD: 100,000 keys constrained to 2,000
/// routing buckets (average ~50 objects/bucket), instead of the unbounded 0..u32::MAX range
/// every other isolated dump test in this file uses (which keeps occupancy near 1 regardless of
/// scale and so can never show this cap doing anything). Runs the same capped round twice on two
/// freshly-settled runtimes at the same density -- once with max_dump_objects_per_round left at
/// its shipped default (0, unbounded), once with it set to 500 -- and prints both so the delta is
/// visible directly, not inferred from two separate test files.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn object_cap_effect_at_realistic_bucket_density() {
    const END_ROUTING_BUCKET: u32 = 2_000;

    fn one_round(label: &str, object_cap: u64) {
        let dir = tempfile::tempdir().unwrap();
        let runtime = settled_with_bucket_range(dir.path(), 100_000, END_ROUTING_BUCKET);
        for i in 0..2000 {
            let response = runtime.engine().execute(crate::types::ExecuteRequest {
                shard_id: 1,
                command: crate::types::Command::StringSet {
                    key: format!("key-{i}"),
                    value: vec![(i % 256) as u8; 96],
                },
            });
            assert!(response.status.ok);
        }
        let gate_open_options = StorageManagerOptions {
            min_undumped_wal_records: 1,
            min_undumped_wal_bytes: 1,
            max_dump_objects_per_round: object_cap,
            ..StorageManagerOptions::default()
        };
        for round_num in 0..30 {
            let before_timing: std::collections::HashMap<_, _> = runtime
                .stats()
                .storage_manager_stage_timing
                .iter()
                .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
                .collect();
            let started = std::time::Instant::now();
            let report = runtime.run_storage_manager_once_with_report_details(
                1, gate_open_options.clone(), false,
            );
            let elapsed = started.elapsed();
            assert!(report.status.ok, "{:?}", report.status);
            let dump_fired = runtime
                .stats()
                .storage_manager_stage_timing
                .get("reclaim_wal")
                .map(|t| t.rounds_executed)
                .unwrap_or(0)
                > before_timing.get("reclaim_wal").map(|(_, r)| *r).unwrap_or(0);
            if dump_fired {
                let delta_us = runtime
                    .stats()
                    .storage_manager_stage_timing
                    .get("reclaim_wal")
                    .map(|t| t.total_us)
                    .unwrap_or(0)
                    .saturating_sub(before_timing.get("reclaim_wal").map(|(us, _)| *us).unwrap_or(0));
                println!(
                    "DENSITY TEST ({label}, object_cap={object_cap}): round {round_num} wall time {:.3} ms, reclaim_wal delta {} us",
                    elapsed.as_secs_f64() * 1000.0, delta_us
                );
                let post = runtime.storage_manager_pressure_snapshot_with_phase_details(
                    1, &StorageManagerOptions::default(), false, false,
                ).0;
                println!(
                    "DENSITY TEST ({label}): after dump round {round_num}, dirty_bucket_count={} undumped_wal_records={}",
                    post.dirty_bucket_count, post.undumped_wal_records
                );
                return;
            }
        }
        panic!("{label}: dump never fired within 30 rounds");
    }

    one_round("unbounded (shipped default)", 0);
    one_round("capped at 500", 500);
}

/// THE PRODUCTION-CAPPED reclaim_index ROUND, ISOLATED, AT 100,000 KEYS: same shape as the dump
/// probe above -- settle, dirty keys, run production-default rounds until index_gc actually
/// fires, and print that one round's delta only.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn one_capped_index_gc_round_isolated_at_100k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 100_000);
    for i in 0..2000 {
        let response = runtime.engine().execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: format!("key-{i}"),
                value: vec![(i % 256) as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    for round_num in 0..60 {
        let before_timing: std::collections::HashMap<_, _> = runtime
            .stats()
            .storage_manager_stage_timing
            .iter()
            .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
            .collect();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, StorageManagerOptions::default(), false,
        );
        let elapsed = started.elapsed();
        assert!(report.status.ok, "{:?}", report.status);
        let fired = runtime
            .stats()
            .storage_manager_stage_timing
            .get("reclaim_index")
            .map(|t| t.rounds_executed)
            .unwrap_or(0)
            > before_timing.get("reclaim_index").map(|(_, r)| *r).unwrap_or(0);
        println!(
            "INDEX_GC ROUND ISOLATED: round {round_num} wall time {:.3} ms, fired={fired}",
            elapsed.as_secs_f64() * 1000.0
        );
        if fired {
            for (name, timing) in &runtime.stats().storage_manager_stage_timing {
                let (before_us, before_rounds) = before_timing.get(name).copied().unwrap_or((0, 0));
                let delta_us = timing.total_us.saturating_sub(before_us);
                let delta_rounds = timing.rounds_executed.saturating_sub(before_rounds);
                if delta_rounds > 0 {
                    println!(
                        "INDEX_GC ROUND ISOLATED: round {round_num} stage {name} delta {delta_us} us over {delta_rounds} round(s)"
                    );
                }
            }
            break;
        }
    }
}

#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn one_capped_index_gc_round_isolated_at_300k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 300_000);
    for i in 0..2000 {
        let response = runtime.engine().execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: format!("key-{i}"),
                value: vec![(i % 256) as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    for round_num in 0..60 {
        let before_timing: std::collections::HashMap<_, _> = runtime
            .stats()
            .storage_manager_stage_timing
            .iter()
            .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
            .collect();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, StorageManagerOptions::default(), false,
        );
        let elapsed = started.elapsed();
        assert!(report.status.ok, "{:?}", report.status);
        let fired = runtime
            .stats()
            .storage_manager_stage_timing
            .get("reclaim_index")
            .map(|t| t.rounds_executed)
            .unwrap_or(0)
            > before_timing.get("reclaim_index").map(|(_, r)| *r).unwrap_or(0);
        println!(
            "INDEX_GC ROUND ISOLATED: round {round_num} wall time {:.3} ms, fired={fired}",
            elapsed.as_secs_f64() * 1000.0
        );
        if fired {
            for (name, timing) in &runtime.stats().storage_manager_stage_timing {
                let (before_us, before_rounds) = before_timing.get(name).copied().unwrap_or((0, 0));
                let delta_us = timing.total_us.saturating_sub(before_us);
                let delta_rounds = timing.rounds_executed.saturating_sub(before_rounds);
                if delta_rounds > 0 {
                    println!(
                        "INDEX_GC ROUND ISOLATED: round {round_num} stage {name} delta {delta_us} us over {delta_rounds} round(s)"
                    );
                }
            }
            break;
        }
    }
}


/// THE PRODUCTION compact_pages ROUND, FORCED OPEN, AT 100,000 KEYS: overwrites 2,000 EXISTING
/// keys (not new ones) to orphan their old blocks and create real reclaimable garbage, then
/// forces the space-utility gate always-due (threshold=0) while leaving the round-size cap at
/// its own default, and loops production-default rounds until compact_pages actually fires.
#[test]
#[ignore = "a measurement, not a guard: run with --ignored --nocapture"]
fn one_capped_compact_round_isolated_at_100k() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = settled_with(dir.path(), 100_000);
    for i in 0..2000 {
        let response = runtime.engine().execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: format!("key-{i}"),
                value: vec![((i + 1) % 256) as u8; 96],
            },
        });
        assert!(response.status.ok);
    }
    let gate_open_options = StorageManagerOptions {
        compaction_space_utility_threshold_basis_points: 0,
        ..StorageManagerOptions::default()
    };
    for round_num in 0..60 {
        let before_timing: std::collections::HashMap<_, _> = runtime
            .stats()
            .storage_manager_stage_timing
            .iter()
            .map(|(name, timing)| (name.clone(), (timing.total_us, timing.rounds_executed)))
            .collect();
        let started = std::time::Instant::now();
        let report = runtime.run_storage_manager_once_with_report_details(
            1, gate_open_options.clone(), false,
        );
        let elapsed = started.elapsed();
        assert!(report.status.ok, "{:?}", report.status);
        let fired = runtime
            .stats()
            .storage_manager_stage_timing
            .get("compact_pages")
            .map(|t| t.rounds_executed)
            .unwrap_or(0)
            > before_timing.get("compact_pages").map(|(_, r)| *r).unwrap_or(0);
        println!(
            "COMPACT ROUND ISOLATED: round {round_num} wall time {:.3} ms, fired={fired}",
            elapsed.as_secs_f64() * 1000.0
        );
        if fired {
            for (name, timing) in &runtime.stats().storage_manager_stage_timing {
                let (before_us, before_rounds) = before_timing.get(name).copied().unwrap_or((0, 0));
                let delta_us = timing.total_us.saturating_sub(before_us);
                let delta_rounds = timing.rounds_executed.saturating_sub(before_rounds);
                if delta_rounds > 0 {
                    println!(
                        "COMPACT ROUND ISOLATED: round {round_num} stage {name} delta {delta_us} us over {delta_rounds} round(s)"
                    );
                }
            }
            break;
        }
    }
}
