// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! What the periodic maintenance loop reports about its own stages, and what a quiet round of it
//! costs. `run_storage_manager_once` is the function the scheduler runs unattended; the on-demand
//! cycle is a different function with a different report.
#![allow(clippy::all)]
use super::*;

const END_BUCKET: u32 = 1023;

#[test]
fn operator_eviction_respects_disabled_zero_and_equal_limits() {
    use crate::engine::reports::StorageManagerCycleRequest;
    let dir = tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 128);
    let engine = runtime.engine();
    let resident = engine.bucket_index_resident_bytes(1);
    assert!(resident > 1);
    let base = StorageManagerCycleRequest {
        shard_id: 1,
        enable_wal_reclaim: false,
        enable_expire: false,
        enable_block_reclaim: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        enable_evict: true,
        index_resident_limit_bytes: 0,
        eviction_memory_pressure_threshold: 0,
        eviction_dump_before_evict: true,
        ..Default::default()
    };
    let unlimited = engine.run_storage_manager_cycle(base.clone());
    let report = unlimited.eviction_report.as_ref().unwrap();
    assert_eq!(report.skipped_reason, "no_memory_limit");
    assert!(!report.pressure_gate_open);
    assert!(report.selected_victims.is_empty());
    assert!(report.dump_manifest_ids.is_empty());
    let disabled = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        enable_evict: false, index_resident_limit_bytes: 1, ..base.clone()
    });
    assert!(disabled.eviction_report.is_none());
    for (pressure, index) in [(resident, 0), (0, resident)] {
        let equal = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            eviction_memory_pressure_threshold: pressure,
            index_resident_limit_bytes: index, ..base.clone()
        });
        let report = equal.eviction_report.unwrap();
        assert!(!report.pressure_gate_open, "{report:?}");
        assert_eq!(report.bucket_index_buckets_released, 0);
        assert_eq!(report.bucket_index_bytes_before, resident);
        assert_eq!(report.bucket_index_bytes_after, resident);
        assert_eq!(engine.bucket_index_resident_bytes(1), resident);
    }
    let active = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        index_resident_limit_bytes: 1,
        eviction_memory_pressure_threshold: u64::MAX, ..base
    }).eviction_report.unwrap();
    assert!(active.pressure_gate_open, "{active:?}");
    assert_eq!(active.memory_pressure_threshold, 1);
    assert!(active.bucket_index_buckets_released > 0, "{active:?}");
    assert_eq!(active.dropped_object_count, 0);
}

const LOOP_STAGES: [&str; 8] = [
    "prepare",
    "reclaim_wal",
    "expire",
    "evict",
    "reclaim_page",
    "reclaim_index",
    "compact_pages",
    "reap_metrics",
];

/// The write that seeds or dirties key `index`. Strings by default; `LOOP_MIXED=1` spreads the
/// keys over strings, hashes, sets and sorted sets, a quarter each. A dump of strings alone can
/// capture just the selected buckets, so a strings-only corpus does not show what the others pay.
fn seed_write(index: usize, fill: u8) -> Command {
    let key = format!("loop-{index:06}");
    let value = vec![fill; 96];
    let mixed = std::env::var("LOOP_MIXED").is_ok_and(|value| value == "1");
    match if mixed { index % 4 } else { 0 } {
        1 => Command::HashSet {
            key,
            field: "field".to_string(),
            value,
        },
        2 => Command::SetAdd { key, member: value },
        3 => Command::ZSetAdd {
            key,
            member: value,
            score: 1.0,
        },
        _ => Command::StringSet { key, value },
    }
}

fn seeded_runtime(dir: &std::path::Path, keys: usize) -> DataNodeRuntime {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "loop-report".to_string(),
        shard_uri: "local://loop-report/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: END_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    for index in 0..keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: seed_write(index, b'v'),
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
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

/// Every stage the loop reaches has a row, in order; a row says whether its stage ran; the rows
/// are intervals of the round's own clock so they cannot add up to more than the round; and the
/// walk charge reaches the row of the stage that did the walking.
/// Whether the measurement harnesses run their rounds with the detailed report the way `run_storage_manager_once`
/// does (`LOOP_DETAILED=1`), or the way the server's loop and tick do (the default). The detailed report builds
/// the post-stage snapshots, which walk the shard after the stages have run; the production loop never does, so
/// numbers taken with it include walks no served round takes.
fn harness_detailed() -> bool {
    std::env::var("LOOP_DETAILED").is_ok_and(|value| value == "1")
}

/// One round as the harnesses take it: production-faithful (`detailed_report` false) unless `LOOP_DETAILED=1`.
fn harness_round(runtime: &DataNodeRuntime, options: StorageManagerOptions) -> StorageManagerLoopReport {
    runtime.run_storage_manager_once_with_report_details(1, options, harness_detailed())
}

#[test]
fn the_loop_report_prices_every_stage_it_reaches() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 300);

    let options = StorageManagerOptions {
        // One stage off, so the skip path has to produce a row too.
        enable_block_compaction: false,
        // The gate is crossed so the plans walk the dirty fixture: under the shipped byte gate a
        // shard this small is left undumped and the only walker was the index stage's purge, which
        // the block stage now skips while no quarantined slab can mature.
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, options);

    let names = report
        .stage_spans
        .iter()
        .map(|span| span.stage.as_str())
        .collect::<Vec<_>>();
    let mut expected = vec!["pressure_snapshot"];
    expected.extend(LOOP_STAGES);
    assert_eq!(names, expected, "one row per stage reached, in the order reached");

    for span in report.stage_spans.iter().skip(1) {
        assert_eq!(
            span.executed,
            report.executed_stages.contains(&span.stage),
            "row `{}` disagrees with executed_stages {:?}",
            span.stage,
            report.executed_stages
        );
    }
    let compact = report
        .stage_spans
        .iter()
        .find(|span| span.stage == "compact_pages")
        .unwrap();
    assert!(!compact.executed, "the disabled stage must read as skipped");
    assert!(
        report.executed_stages.len() + report.skipped_stages.len() >= LOOP_STAGES.len(),
        "every loop stage reports either way"
    );

    let summed = report
        .stage_spans
        .iter()
        .map(|span| span.duration_us)
        .sum::<u64>();
    assert!(
        summed <= report.duration_us,
        "the rows are intervals of the round's clock: {summed} us of rows in a {} us round",
        report.duration_us
    );

    // NON-VACUITY. A fixture written and not dumped is dirty, so the plan walks it; the counters
    // are process-wide and a neighbouring test can only add to them, so a positive floor is stable.
    let walked = report
        .stage_spans
        .iter()
        .map(|span| span.walk.live_block_entries)
        .sum::<u64>();
    assert!(
        walked > 0,
        "a dirty shard's round walked nothing, so the rows are not reading the walk counters"
    );

    // ADDITIVE: an older serialised report still reads, and the new fields come back empty.
    let mut json = serde_json::to_value(&report).unwrap();
    let object = json.as_object_mut().unwrap();
    assert!(object.remove("stage_spans").is_some());
    assert!(object.remove("duration_us").is_some());
    let old: StorageManagerLoopReport = serde_json::from_value(json).unwrap();
    assert!(old.stage_spans.is_empty());
    assert_eq!(old.duration_us, 0);
    assert_eq!(old.executed_stages, report.executed_stages);
}

fn percentile(sorted: &[u64], pct: usize) -> u64 {
    sorted[((sorted.len() * pct).div_ceil(100)).clamp(1, sorted.len()) - 1]
}

fn measure(label: &str, runtime: &DataNodeRuntime, options: &StorageManagerOptions, rounds: usize) {
    let mut per_stage: std::collections::BTreeMap<String, (Vec<u64>, Vec<u64>, usize)> =
        Default::default();
    let mut totals = Vec::new();
    let mut order = Vec::new();
    for _ in 0..rounds {
        let report = runtime.run_storage_manager_once(1, options.clone());
        totals.push(report.duration_us);
        for span in &report.stage_spans {
            if !order.contains(&span.stage) {
                order.push(span.stage.clone());
            }
            let row = per_stage.entry(span.stage.clone()).or_default();
            row.0.push(span.duration_us);
            row.1.push(span.walk.live_block_entries);
            row.2 += usize::from(span.executed);
        }
    }
    totals.sort_unstable();
    eprintln!(
        "== {label}: {rounds} rounds, round us min={} p50={} p80={} max={}",
        totals[0],
        percentile(&totals, 50),
        percentile(&totals, 80),
        totals[totals.len() - 1]
    );
    for stage in &order {
        let (mut us, walk, ran) = per_stage[stage].clone();
        us.sort_unstable();
        let walk_min = walk.iter().min().unwrap();
        let walk_max = walk.iter().max().unwrap();
        eprintln!(
            "   {stage:<18} ran {ran:>2}/{rounds}  walk_entries {walk_min}..{walk_max}  us p50={} p80={} max={}",
            percentile(&us, 50),
            percentile(&us, 80),
            us[us.len() - 1]
        );
    }
}

fn state(runtime: &DataNodeRuntime, options: &StorageManagerOptions) -> String {
    let (pressure, plan) = runtime.storage_manager_pressure_snapshot(1, options);
    format!(
        "undumped_wal_records={} dirty_buckets={} dump_delayed={} selected={}",
        pressure.undumped_wal_records,
        pressure.dirty_bucket_count,
        plan.dump_delayed,
        plan.selected_dump_buckets.len()
    )
}

/// Measurement harness, not a gate: `--nocapture`, one test thread, `LOOP_KEYS=<n>`.
#[test]
fn what_a_quiet_loop_round_pays_stage_by_stage() {
    let keys = std::env::var("LOOP_KEYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1000usize);
    let shipped = StorageManagerOptions::default();
    // Releases the dump unconditionally; everything else shipped.
    let releasing = StorageManagerOptions {
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..StorageManagerOptions::default()
    };
    eprintln!(
        "N={keys} keys, shipped: bytes_gate={} records_gate={} max_dump_buckets_per_round={}",
        shipped.min_undumped_wal_bytes,
        shipped.min_undumped_wal_records,
        shipped.max_dump_buckets_per_round
    );

    // ---- A: dirty but below the shipped gate: what a server's written shard looks like. ----
    let dir_a = tempfile::tempdir().unwrap();
    let a = seeded_runtime(dir_a.path(), keys);
    eprintln!("A pre-state (shipped): {}", state(&a, &shipped));
    for round in 1..=6 {
        let report = a.run_storage_manager_once(1, shipped.clone());
        let walked: u64 = report.stage_spans.iter().map(|s| s.walk.live_block_entries).sum();
        let encodes: u64 = report.stage_spans.iter().map(|s| s.walk.index_encodes).sum();
        eprintln!(
            "A shipped round {round}: {} us, walk_entries={walked}, index_encodes={encodes}, \
             dump_manifest_in_reclaim_wal={}, in-round plan: undumped={} dirty={} | after: {}",
            report.duration_us,
            report
                .lifecycle_report
                .as_ref()
                .and_then(|r| r.dump_manifest.as_ref())
                .map(|m| m.bucket_ids.len())
                .unwrap_or(0),
            report.pressure.undumped_wal_records,
            report.pressure.dirty_bucket_count,
            state(&a, &shipped)
        );
        for span in &report.stage_spans {
            eprintln!(
                "      {:<18} ran={} {:>8} us walk={} encodes={}",
                span.stage, span.executed, span.duration_us, span.walk.live_block_entries,
                span.walk.index_encodes
            );
        }
    }
    measure("A dirty-but-delayed, shipped", &a, &shipped, 25);
    eprintln!("A after measuring: {}", state(&a, &shipped));

    // ---- B: drain with the releasing gate, printing the state after EVERY round. ----
    let dir_b = tempfile::tempdir().unwrap();
    let b = seeded_runtime(dir_b.path(), keys);
    eprintln!("B pre-state (releasing): {}", state(&b, &releasing));
    for round in 1..=12 {
        let report = b.run_storage_manager_once(1, releasing.clone());
        eprintln!(
            "B drain round {round}: executed={:?} dumped_in_round={} | after: {}",
            report.executed_stages,
            report
                .lifecycle_report
                .as_ref()
                .and_then(|r| r.dump_manifest.as_ref())
                .map(|m| m.bucket_ids.len())
                .unwrap_or(0),
            state(&b, &releasing)
        );
    }
    eprintln!("B state under SHIPPED gate: {}", state(&b, &shipped));
    for _ in 0..5 {
        b.run_storage_manager_once(1, shipped.clone());
    }
    measure("B after drain, shipped", &b, &shipped, 25);
    eprintln!("B after measuring: {}", state(&b, &shipped));
}

/// 1 when the slab stage built and applied a log-truncation plan this round, 0 when its memory
/// answered (or nothing was recorded to truncate to). The stage plans from the recorded dump
/// frontier alone and lists no blocks, so its walk charge is 0 either way and cannot be the signal.
fn collection_stage_asked(report: &StorageManagerLoopReport) -> u64 {
    u64::from(report.page_log_reclaim.is_some())
}

/// A SHARD THAT NOBODY WRITES TO STOPS ASKING THE WAL-RECLAIM QUESTION, AND A WRITE MAKES IT ASK
/// AGAIN.
///
/// The question is "could a reclaim do anything", and answering it builds a plan that walks every
/// live block. A quiet shard used to pay that walk on every round for an answer that could not have
/// changed. The round that finds nothing to reclaim now remembers what it read in O(1) and the next
/// one skips the question while none of it has moved.
///
/// BOTH HALVES ARE ASSERTED. The skip alone would pass a stage that had stopped working, so the
/// second half writes to the shard and requires the very next round to ask again. Whether the round
/// built a plan (`page_log_reclaim`) is the observable; the plan reads only the recorded frontier, so
/// there is no walk to count.
#[test]
fn a_quiet_shard_stops_asking_the_wal_reclaim_question_and_a_write_makes_it_ask_again() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    // THE DUMP THRESHOLDS ARE RAISED, AND THAT IS WHAT MAKES THE WRITE HALF MEAN ANYTHING. At the
    // old defaults one write made the shard dirty enough to cross a dirty-bucket trigger, and
    // the stage then runs for THAT reason on a path that never consults the memory at all. The
    // post-write walk was satisfied by the other trigger, so planting a memory that never
    // invalidates still passed. With the thresholds out of reach, the only thing that can make the
    // stage ask again after a write is the memory's own key having moved.
    let options = StorageManagerOptions {
        min_undumped_wal_records: 1_000_000,
        ..StorageManagerOptions::default()
    };

    // Settle: the first rounds do the shard's real work (dump, reclaim). Bound the wait so a stage
    // that never settles fails here instead of hanging the suite.
    //
    // THE SEEDED WRITES ARE RELEASED WITH A ONE-BYTE GATE. A dirty shard below the byte gate is
    // deliberately left undumped, so settling under the shipped gate would never finish: the seed
    // is a few kilobytes of log. The quiet rounds below then run under `options`, where nothing
    // is dirty and the memory alone decides.
    let settling = StorageManagerOptions {
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        ..options.clone()
    };
    let mut settled_after = None;
    for round in 1..=12 {
        let report = runtime.run_storage_manager_once(1, settling.clone());
        // Settled means IDLE and not asking: a round that skips the stage because the shard is
        // still dirty below the byte gate walks nothing either, and is not the memory at work.
        if collection_stage_asked(&report) == 0 && report.pressure.dirty_bucket_count == 0 {
            settled_after = Some(round);
            break;
        }
    }
    let settled_after =
        settled_after.expect("page collection never stopped walking on an idle shard");

    // QUIET: several further rounds, every one of them skipping the question. A stage that asked
    // once more per round would be caught here, and one that had never asked would be caught below.
    for round in 0..5 {
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert_eq!(
            collection_stage_asked(&report),
            0,
            "quiet round {round} (settled after {settled_after}) walked the shard again although \
             nothing had changed"
        );
    }

    // A write changes collection inputs even below the independent dump byte gate.
    let response = runtime.inner.engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "loop-after-the-quiet".to_string(),
            value: vec![b'w'; 96],
        },
    });
    assert!(response.status.ok, "write after the quiet rounds: {:?}", response.status);
    let report = runtime.run_storage_manager_once(1, options.clone());
    assert!(collection_stage_asked(&report) > 0,
        "a write did not invalidate the physical log collection memo");
    assert_eq!(report.stage_spans.iter().find(|span| span.stage == "reclaim_wal")
        .unwrap().walk.live_block_entries, 0, "a below-threshold write caused a dump");

    // Release the write with a one-byte gate until the shard is clean again, then QUIET AGAIN.
    let releasing = StorageManagerOptions {
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        ..options.clone()
    };
    for _ in 0..12 {
        runtime.run_storage_manager_once(1, releasing.clone());
    }
    let mut quiet_again = false;
    for _ in 0..12 {
        let report = runtime.run_storage_manager_once(1, options.clone());
        if collection_stage_asked(&report) == 0 && report.pressure.dirty_bucket_count == 0 {
            quiet_again = true;
            break;
        }
    }
    assert!(quiet_again, "the stage never went quiet again after the write");
    // Change only what the CALLER passes. A reader that appears registers no write, so nothing on
    // the shard moves; the retention inputs are the only part of the memory's key that can notice,
    // and a stage that answered from the old key would keep skipping.
    let with_a_reader = StorageManagerOptions {
        follower_replay_cursors: vec![crate::BucketDumpFollowerReplayCursor {
            follower_id: "a-reader-that-just-appeared".to_string(),
            shard_id: 1,
            wal_sequence: 1,
            index_log_sequence: 1,
        }],
        ..options.clone()
    };
    let report = runtime.run_storage_manager_once(1, with_a_reader);
    assert!(
        collection_stage_asked(&report) > 0,
        "a new retention input did not make page collection ask again, so the memory's key \
         does not include what the caller passes"
    );
}

/// What the index-reclaim stage's walk charge was in one round: nonzero means it did its work.
fn index_stage_walk(report: &StorageManagerLoopReport) -> u64 {
    report
        .stage_spans
        .iter()
        .find(|span| span.stage == "reclaim_index")
        .expect("every round reports the reclaim_index stage")
        .walk
        .live_block_entries
}

/// A SHARD WITH NOTHING FOR THE INDEX STAGE TO DO STOPS PAYING FOR IT, AND A DIRTY ONE DOES NOT.
///
/// The stage dumps the dirty set, prunes manifests, purges delayed destroys and only then asks
/// whether the index log is big enough to collect; on a shard where none of that has work, every
/// round paid a walk of every live block to find that out. The stage now answers from the round's
/// own plan, and still counts as having run, so the stage list keeps saying maintenance is alive.
///
/// BOTH HALVES ARE ASSERTED, and the second is the one that proves the first is a gate and not a
/// stage that stopped working: a write makes the shard dirty, and the very next round must do the
/// stage's real work, which is the dump, which walks. The stage must also stay in the executed
/// list on every quiet round.
#[test]
fn a_shard_with_nothing_for_the_index_stage_stops_paying_for_it_and_a_dirty_one_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    // The stage dumps through the shipped byte gate, so this fixture crosses it; below the gate a
    // dirty shard is left undumped on purpose and keeps walking, which is a different property.
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };

    // Settle: the first round dumps the whole dirty set through this stage. Bound the wait so a
    // stage that never settles fails here and does not hang the suite.
    let mut settled = false;
    for _ in 0..12 {
        let report = runtime.run_storage_manager_once(1, options.clone());
        if index_stage_walk(&report) == 0 {
            settled = true;
            break;
        }
    }
    assert!(settled, "the index stage never stopped walking on an idle shard");

    for round in 0..5 {
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert_eq!(
            index_stage_walk(&report),
            0,
            "quiet round {round}: the index stage walked the shard although it had no work"
        );
        assert!(
            report.executed_stages.iter().any(|stage| stage == "reclaim_index"),
            "quiet round {round}: the index stage left the stage list, which an operator reads \
             as maintenance having died: {:?}",
            report.executed_stages
        );
    }

    // A WRITE makes the shard dirty, so the next round has real work for the stage.
    let response = runtime.inner.engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "loop-after-the-quiet-index".to_string(),
            value: vec![b'w'; 96],
        },
    });
    assert!(response.status.ok, "write after the quiet rounds: {:?}", response.status);
    // THE DUMP IS THE LOG STAGE'S WORK. The index stage writes no dump of its own; below its
    // index-log floor it has nothing to do whether or not the shard is dirty, and that gate is O(1).
    // So the dirty round must dump, through `reclaim_wal`, while the index stage still walks nothing
    // and still counts as having run. The index stage's own work above the floor is held by
    // `an_index_round_with_work_reports_each_of_its_phases`.
    let report = runtime.run_storage_manager_once(1, options.clone());
    assert!(
        report.wal_reclaim_round.dumped,
        "a dirty shard's round did not dump: {:?}",
        report.wal_reclaim_round
    );
    assert_eq!(index_stage_walk(&report), 0, "the index stage walked for a dump it no longer makes");
    assert!(
        report.executed_stages.iter().any(|stage| stage == "reclaim_index"),
        "the dirty round dropped the index stage from the stage list: {:?}",
        report.executed_stages
    );
}

/// A DIRTY SHARD THE BYTE GATE HOLDS BACK STOPS PAYING FOR THE INDEX STAGE TOO.
///
/// With the shipped gate and a log under the collector's floor, the stage has no dump to make and
/// no log to collect, so a round must not walk the shard to find that out. The shard is dirty, so
/// the older "nothing dirty" shortcut does not apply; the gate decision is what lets the round skip.
/// The stage must still count as having run.
///
/// Planted fault: reverting the stage's idle test to "nothing dirty and nothing undumped" makes the
/// first assertion fail, because the dirty shard then walks on every round.
#[test]
fn a_dirty_shard_below_the_byte_gate_does_not_walk_for_the_index_stage() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    let options = StorageManagerOptions::default();
    for round in 0..4 {
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert!(
            report.pressure.dirty_bucket_count > 0,
            "round {round}: the fixture must keep the shard dirty under the shipped gate"
        );
        assert_eq!(
            index_stage_walk(&report),
            0,
            "round {round}: a dirty shard below the gate and the floor walked for the index stage"
        );
        assert!(
            report.executed_stages.iter().any(|stage| stage == "reclaim_index"),
            "round {round}: the index stage left the stage list: {:?}",
            report.executed_stages
        );
    }
}



/// The span a profiler collects over: ONE periodic round of a shard that has nothing to do, so the
/// instructions it reports are the unattended loop's idle cost. `#[inline(never)]` so the symbol
/// exists for `valgrind --toggle-collect`.
#[inline(never)]
fn quiet_round_span(
    runtime: &DataNodeRuntime,
    options: &StorageManagerOptions,
) -> StorageManagerLoopReport {
    runtime.run_storage_manager_once(1, options.clone())
}

/// Drain a seeded shard with a gate that releases the dump, then settle it under the shipped
/// options, so the round the profiler sees is a round with nothing to do.
fn drained_runtime(dir: &std::path::Path, keys: usize) -> DataNodeRuntime {
    let releasing = StorageManagerOptions {
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let runtime = seeded_runtime(dir, keys);
    for _ in 0..12 {
        runtime.run_storage_manager_once(1, releasing.clone());
    }
    let shipped = StorageManagerOptions::default();
    for _ in 0..3 {
        runtime.run_storage_manager_once(1, shipped.clone());
    }
    runtime
}

/// Profiler driver, not a gate: `LOOP_KEYS=<n>`, run under
/// `valgrind --tool=callgrind --toggle-collect='*quiet_round_span*'`.
#[test]
fn a_quiet_round_for_the_profiler() {
    let keys = std::env::var("LOOP_KEYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1000usize);
    let dir = tempfile::tempdir().unwrap();
    let runtime = drained_runtime(dir.path(), keys);
    let shipped = StorageManagerOptions::default();
    crate::engine::reset_storage_plan_build_counts();
    crate::engine::reset_manifest_digest_memo_counts();
    let report = quiet_round_span(&runtime, &shipped);
    let (lifecycle_plans, wal_plans) = crate::engine::storage_plan_build_counts();
    let (digest_hits, digest_computed) = crate::engine::manifest_digest_memo_counts();
    eprintln!(
        "QUIET_PLANS keys={keys} lifecycle_plans={lifecycle_plans} wal_reclaim_plans={wal_plans} manifest_digest_hits={digest_hits} manifest_digests_computed={digest_computed} manifests_retained={}",
        runtime.engine().list_bucket_dump_manifests(1).len()
    );
    eprintln!(
        "QUIET_ROUND keys={keys} state=[{}] executed={:?}",
        state(&runtime, &shipped),
        report.executed_stages
    );
    for span in &report.stage_spans {
        eprintln!(
            "QUIET_STAGE keys={keys} {:<18} ran={} walk_entries={} encodes={}",
            span.stage, span.executed, span.walk.live_block_entries, span.walk.index_encodes
        );
    }
}

/// THE REAP PUBLISHES PER-BUCKET GAUGES IN BOUNDED, RESUMABLE SLICES, AND THE SLICES ADD UP.
///
/// Three claims, each of which can fail on its own. A slice never holds more buckets than the option
/// allows, so a round's cost does not grow with the shard. The slices, taken in the order the rounds
/// ran, are EXACTLY the whole-shard sweep -- no bucket twice, none skipped, in routing order -- so
/// resuming from the cursor loses nothing. And once the last bucket is read the next round starts
/// again from the first, so the gauges stay current instead of stopping at the end.
///
/// The fixture must hold more buckets than two slices, or the sweep never has to resume and the
/// second claim is satisfied by a sweep that is really one slice. That is asserted, not assumed.
#[test]
fn the_metrics_reap_sweeps_every_bucket_in_bounded_slices_and_wraps() {
    const SLICE: usize = 16;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    let off = StorageManagerOptions {
        reap_metrics_max_buckets_per_round: 0,
        ..StorageManagerOptions::default()
    };
    let sliced = StorageManagerOptions {
        reap_metrics_max_buckets_per_round: SLICE,
        ..StorageManagerOptions::default()
    };

    // Settle first, with the gauges off, so maintenance has finished changing the shard before the
    // whole-shard sweep that the slices are compared against is taken.
    for _ in 0..3 {
        runtime.run_storage_manager_once(1, off.clone());
    }
    let truth = runtime.inner.engine.bucket_gauge_sweep(1, None, usize::MAX);
    assert!(
        truth.gauges.len() > SLICE * 2,
        "the fixture holds {} buckets, which is not more than two slices of {SLICE}; the sweep \
         would never have to resume",
        truth.gauges.len()
    );
    assert_eq!(truth.buckets_total, truth.gauges.len());
    assert_eq!(truth.next_after, None, "a whole-shard sweep reaches the end");
    assert_eq!(
        truth.gauges.iter().map(|gauge| gauge.object_count).sum::<u64>(),
        200,
        "every seeded key is one object in exactly one bucket"
    );

    let mut seen = Vec::new();
    let mut rounds = 0usize;
    let mut wrapped = false;
    while rounds < 200 {
        rounds += 1;
        let report = runtime.run_storage_manager_once(1, sliced.clone());
        let reap = report.metrics_reap.as_ref().expect("the reap ran");
        assert!(
            reap.bucket_gauges.len() <= SLICE,
            "round {rounds} published {} buckets against a slice of {SLICE}",
            reap.bucket_gauges.len()
        );
        assert_eq!(reap.buckets_total, truth.buckets_total);
        seen.extend(reap.bucket_gauges.iter().cloned());
        if reap.bucket_sweep_next_after.is_none() {
            wrapped = true;
            break;
        }
    }
    assert!(wrapped, "{rounds} rounds never reached the last bucket");
    assert!(rounds > 1, "a single slice cannot show that the sweep resumes");
    assert_eq!(
        seen, truth.gauges,
        "the slices, in the order the rounds ran, must be exactly the whole-shard sweep"
    );

    // Wrapped: the next round starts again from the first bucket.
    let again = runtime.run_storage_manager_once(1, sliced.clone());
    assert_eq!(
        again
            .metrics_reap
            .as_ref()
            .and_then(|reap| reap.bucket_gauges.first()),
        truth.gauges.first(),
        "after the last bucket the sweep must start over from the first"
    );

    // Zero turns the per-bucket gauges off and leaves the rest of the reap running.
    let report = runtime.run_storage_manager_once(1, off);
    let reap = report.metrics_reap.as_ref().expect("the reap still ran");
    assert!(reap.bucket_gauges.is_empty());
    assert_eq!(reap.buckets_total, 0);
}

/// The runtime's expired-key count is what the loop's expire stage removed, summed over rounds.
///
/// The metrics endpoint publishes `expired_records_removed` from the runtime stats, so this is the
/// number an operator reads to tell whether expiry keeps up. Three keys with a one-millisecond
/// deadline are made due and one round runs: the count must read exactly three, and a second round
/// with nothing due must leave it at three.
#[test]
fn the_runtime_counts_the_keys_the_expire_stage_removed() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 10);
    let engine = runtime.engine();
    for index in 0..3 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetEx {
                key: format!("due-{index}"),
                value: vec![b'v'; 16],
                ttl_ms: 1,
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(runtime.stats().expired_records_removed, 0);
    let first = runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert_eq!(first.expired_records_removed, 3);
    assert_eq!(runtime.stats().expired_records_removed, 3);
    runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert_eq!(
        runtime.stats().expired_records_removed,
        3,
        "a round with nothing due moved the expired-key count"
    );
}

/// A shard's round expires that shard's keys and no other shard's.
///
/// The expire stage used to sweep every loaded shard from each shard's round, so with two shards a
/// round for shard 1 removed shard 2's due key and reported it as its own. Shard 2 holds the only
/// due key here; shard 1's round must remove nothing and shard 2's own round must remove it.
#[test]
fn a_shards_round_expires_only_that_shards_keys() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 10);
    let engine = runtime.engine();
    engine.load_shard(2);
    let response = engine.execute(ExecuteRequest {
        shard_id: 2,
        command: Command::StringSetEx {
            key: "other-shard-due".to_string(),
            value: vec![b'v'; 16],
            ttl_ms: 1,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    std::thread::sleep(std::time::Duration::from_millis(20));
    let options = StorageManagerOptions::default();
    let own = runtime.run_storage_manager_once(1, options.clone());
    assert_eq!(
        own.expired_records_removed, 0,
        "shard 1's round removed a key that belongs to shard 2"
    );
    let other = runtime.run_storage_manager_once(2, options);
    assert_eq!(
        other.expired_records_removed, 1,
        "shard 2's own round did not remove its due key"
    );
}

/// The evict and expire counts are each stage's own run count, once per round.
///
/// `storage_manager_evict_count` read the reclaim-memory run count, so it stayed at zero on a
/// server where eviction ran every round, and `storage_manager_expire_count` added a second counter
/// that the same round also bumped, so it read two per round.
#[test]
fn the_expire_and_evict_counts_are_each_stages_own_runs() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    let options = StorageManagerOptions::default();
    for _ in 0..3 {
        let report = runtime.run_storage_manager_once(1, options.clone());
        assert!(report.executed_stages.iter().any(|stage| stage == "expire"));
        assert!(report.executed_stages.iter().any(|stage| stage == "evict"));
    }
    let metrics = data_node_storage_lifecycle_metrics(&runtime.stats());
    assert_eq!(metrics["storage_manager_expire_count"], 3);
    assert_eq!(metrics["storage_manager_evict_count"], 3);

    // The evict count moves only on evict: a round with eviction off must leave it where it was.
    // Eviction has two gates: `enable_evict` and the per-shard index bound, which opens the stage
    // on its own. Both are off here, or the evict stage runs and its count legitimately moves.
    let evict_off = StorageManagerOptions {
        enable_evict: false,
        index_resident_limit_bytes: 0,
        ..StorageManagerOptions::default()
    };
    let report = runtime.run_storage_manager_once(1, evict_off);
    assert!(
        report.executed_stages.iter().any(|stage| stage == "expire"),
        "the round with eviction off did not run: {:?}",
        report.executed_stages
    );
    let after = data_node_storage_lifecycle_metrics(&runtime.stats());
    assert_eq!(
        after["storage_manager_evict_count"], 3,
        "a round with eviction off moved the evict count"
    );
}

/// A round drains what is due within its time budget, and the budget still bounds it.
///
/// 1,000 keys are made due against a per-slice bound of 100 routing buckets (each bucket expires
/// everything due in it, so a slice removes more than 100 keys). With one slice alone a round
/// removed 100 however many were due, so deadlines passing faster than that left a backlog that
/// grew every round (measured: 1,000 made due per round, 100 removed per round, 90,000 overdue
/// after 100 rounds). With a time budget the round repeats the slice and removes all 1,000. Three
/// arms: a generous budget drains everything; a budget of zero takes one slice, the old behaviour;
/// a budget of one microsecond lets the first slice run and then stops, so a long backlog is not
/// drained in one unbounded round.
#[test]
fn a_round_drains_what_is_due_within_its_time_budget_and_no_further() {
    fn make_due(runtime: &DataNodeRuntime, count: usize) {
        let engine = runtime.engine();
        for index in 0..count {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSetEx {
                    key: format!("backlog-{index:05}"),
                    value: vec![b'v'; 16],
                    ttl_ms: 1,
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let with_budget = |micros: u64| StorageManagerOptions {
        max_expire_hot_buckets_per_round: 100,
        expire_round_budget_micros: micros,
        ..StorageManagerOptions::default()
    };

    // Generous budget: everything due goes in one round.
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 10);
    make_due(&runtime, 1_000);
    let drained = runtime.run_storage_manager_once(1, with_budget(30_000_000));
    assert_eq!(drained.expired_records_removed, 1_000, "the round left a backlog behind");

    // Budget zero: one slice, the key bound alone.
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 10);
    make_due(&runtime, 1_000);
    let one_slice = runtime.run_storage_manager_once(1, with_budget(0));
    let slice = one_slice.expired_records_removed;
    assert!(slice > 0 && slice < 1_000, "one slice removed {slice}, expected a bounded slice");

    // THE BUCKET BOUND IS WHAT LIMITS THE SLICE, checked as numbers. Half the buckets per slice
    // removes strictly fewer keys from the same fixture; with no practical bound one slice drains
    // all 1,000, which the bounded assertion above would reject -- so that assertion can go red.
    let slice_of = |buckets: usize| {
        let dir = tempfile::tempdir().unwrap();
        let runtime = seeded_runtime(dir.path(), 10);
        make_due(&runtime, 1_000);
        runtime
            .run_storage_manager_once(1, StorageManagerOptions {
                max_expire_hot_buckets_per_round: buckets,
                expire_round_budget_micros: 0,
                ..StorageManagerOptions::default()
            })
            .expired_records_removed
    };
    let half = slice_of(50);
    assert!(half > 0 && half < slice, "50 buckets per slice removed {half}, 100 removed {slice}");
    assert_eq!(slice_of(1_000_000), 1_000, "CONTROL: a slice with no practical bucket bound drains everything");

    // One microsecond: the first slice always runs, then the budget has elapsed.
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 10);
    make_due(&runtime, 1_000);
    let bounded = runtime.run_storage_manager_once(1, with_budget(1));
    assert!(
        bounded.expired_records_removed > 0 && bounded.expired_records_removed < 1_000,
        "a one-microsecond budget removed {}, expected one slice and no drain",
        bounded.expired_records_removed
    );
}

/// Measurement harness, not a gate: `--nocapture`, one test thread, `LOOP_KEYS=<n>`,
/// `LOOP_WRITES=<writes per round>`. A shard that takes writes between rounds is dirty at every
/// round, so this prices what a round pays then, stage by stage and by the call site that walked.
#[test]
fn what_a_reader_waits_during_each_stage_of_a_dumping_round() {
    // Read-side counterpart to what_a_writer_waits_during_each_stage_of_a_dumping_round: a
    // reader thread issues point reads against keys already present, while a dump round runs on
    // the calling thread, tracking the same per-phase max-wait breakdown for reads instead of
    // writes.
    let keys = std::env::var("LOOP_KEYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1500usize);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let engine = std::sync::Arc::new(runtime.engine());
    for index in 0..keys.min(2000) {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("loop-{index:06}"),
                value: vec![b'w'; 96],
            },
        });
        assert!(response.status.ok, "dirtying write {index}: {:?}", response.status);
    }
    let dumping = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    for (label, options) in [
        ("DUMPING", dumping),
        ("QUIET", StorageManagerOptions::default()),
    ] {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let engine = std::sync::Arc::clone(&engine);
            let stop = std::sync::Arc::clone(&stop);
            let read_key_space = keys.min(2000).max(1);
            std::thread::spawn(move || {
                let mut reads = 0usize;
                let mut max_wait_us = 0u128;
                let mut by_phase: Vec<(&'static str, u128)> = Vec::new();
                let mut sequence = 0u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let phase = crate::engine::writer_stall_probe::current_phase();
                    let key_index = (sequence as usize) % read_key_space;
                    let started = std::time::Instant::now();
                    let response = engine.execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringGet { key: format!("loop-{key_index:06}") },
                    });
                    let waited = started.elapsed().as_micros();
                    assert!(response.status.ok, "{:?}", response.status);
                    sequence += 1;
                    reads += 1;
                    max_wait_us = max_wait_us.max(waited);
                    match by_phase.iter_mut().find(|(name, _)| *name == phase) {
                        Some((_, longest)) => *longest = (*longest).max(waited),
                        None => by_phase.push((phase, waited)),
                    }
                    std::thread::sleep(std::time::Duration::from_micros(200));
                }
                (reads, max_wait_us, by_phase)
            })
        };
        crate::engine::writer_stall_probe::set_phase("outside the round");
        std::thread::sleep(std::time::Duration::from_millis(20));
        let started = std::time::Instant::now();
        let _report = harness_round(&runtime, options.clone());
        let round_us = started.elapsed().as_micros();
        crate::engine::writer_stall_probe::set_phase("outside the round");
        std::thread::sleep(std::time::Duration::from_millis(20));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let (reads, max_wait_us, by_phase) = reader.join().expect("reader thread");
        eprintln!(
            "R {label} keys={keys}: round {round_us} us, reader saw {reads} reads, longest wait {max_wait_us} us"
        );
        for (phase, wait) in &by_phase {
            eprintln!("      R {label} phase {phase:<72} max wait {wait:>10} us");
        }
    }
}

#[ignore]
fn what_a_dirty_loop_round_walks_by_call_site() {
    eprintln!("H detailed_report={} (production loop and tick use false; LOOP_DETAILED=1 selects true)", harness_detailed());
    let keys = std::env::var("LOOP_KEYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1500usize);
    let writes = std::env::var("LOOP_WRITES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(20usize);
    let rounds = 8usize;
    let shipped = StorageManagerOptions::default();
    // `LOOP_DUMP=1` crosses the byte gate so every round dumps, which prices the whole-index encode.
    let shipped = if std::env::var("LOOP_DUMP").is_ok() {
        StorageManagerOptions {
            min_undumped_wal_bytes: 1,
            ..shipped
        }
    } else {
        shipped
    };
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    // Warm the cache the way a served shard would be, so the stage's gate has something to see.
    {
        let engine = runtime.engine();
        for index in 0..keys.min(200) {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: format!("loop-{index:06}"),
                },
            });
        }
    }
    for _ in 0..6 {
        harness_round(&runtime, shipped.clone());
    }
    let engine = runtime.engine();
    for round in 0..rounds {
        for write in 0..writes {
            let index = (round * writes + write) % keys;
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("loop-{index:06}"),
                    value: vec![b'w'; 96],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        crate::engine::reset_live_block_scan_sites();
        let report = harness_round(&runtime, shipped.clone());
        let walked: u64 = report.stage_spans.iter().map(|s| s.walk.live_block_entries).sum();
        eprintln!(
            "D round {round}: {} us, walk_entries={walked} (= {:.1} whole-shard walks of {keys})",
            report.duration_us,
            walked as f64 / keys as f64
        );
        for span in &report.stage_spans {
            eprintln!(
                "      {:<18} ran={} {:>8} us walk={} encodes={}",
                span.stage,
                span.executed,
                span.duration_us,
                span.walk.live_block_entries,
                span.walk.index_encodes
            );
        }
        for (site, entries) in crate::engine::live_block_scan_sites_snapshot() {
            eprintln!("      site {site:<60} {entries:>8} entries ({:.1}x)", entries as f64 / keys as f64);
        }
    }
    // THE IDLE PHASE: rounds with no client writes after the write rounds, which is where a server
    // spends the time between loads. `LOOP_IDLE_ROUNDS=<n>` sets how many (default 4). One line per
    // round with the index stage's own time, walk and encodes, because that stage is what idles.
    let idle_rounds = std::env::var("LOOP_IDLE_ROUNDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(4usize);
    // THE IDLE PHASE RUNS THE SHIPPED OPTIONS unless `LOOP_IDLE_FORCED=1` keeps the write phase's
    // forced-dump options. `LOOP_DUMP=1` crosses the byte gate so that every round dumps, which is
    // right for pricing a dump and wrong for an idle round: a round that is forced to dump is never
    // quiet, and the quiet-reclaim memo is never consulted for it.
    let idle_options = if std::env::var("LOOP_IDLE_FORCED").is_ok() {
        shipped.clone()
    } else {
        StorageManagerOptions::default()
    };
    eprintln!(
        "I options: forced={} min_undumped_wal_bytes={}",
        std::env::var("LOOP_IDLE_FORCED").is_ok(),
        idle_options.min_undumped_wal_bytes
    );
    for round in 0..idle_rounds {
        crate::engine::reset_live_block_scan_sites();
        // What the quiet-reclaim memo holds BEFORE the round: a remembered key that still equals
        // the round's key is a hit, so the round's own plan walk is skipped.
        let memo_before = runtime
            .inner
            .quiet_wal_reclaim
            .lock()
            .unwrap()
            .get(&1)
            .map(|(key, reclaimable)| format!("{key:?} reclaimable={reclaimable}"));
        let report = harness_round(&runtime, idle_options.clone());
        let memo_after = runtime
            .inner
            .quiet_wal_reclaim
            .lock()
            .unwrap()
            .get(&1)
            .map(|(key, reclaimable)| format!("{key:?} reclaimable={reclaimable}"));
        eprintln!(
            "      I{round} memo before: {}",
            memo_before.as_deref().unwrap_or("none")
        );
        eprintln!(
            "      I{round} memo after : {}",
            memo_after.as_deref().unwrap_or("none")
        );
        eprintln!(
            "      I{round} pressure: dirty_buckets={} undumped_wal_records={} wal_reclaim_round={:?} executed={:?} skipped={:?}",
            report.pressure.dirty_bucket_count,
            report.pressure.undumped_wal_records,
            report.wal_reclaim_round,
            report.executed_stages,
            report.skipped_stages
        );
        // The decision record of every stage the round owner asked about, with its signals.
        for decision in report
            .pressure_decisions
            .iter()
            .filter(|decision| decision.stage == "reclaim_wal" || decision.stage == "compact_pages")
        {
            let signals: Vec<String> = decision
                .signals
                .iter()
                .map(|signal| {
                    format!(
                        "{}={}/{}{}",
                        signal.name,
                        signal.observed,
                        signal.threshold,
                        if signal.over_threshold { "!" } else { "" }
                    )
                })
                .collect();
            eprintln!(
                "      I{round} decision {} enabled={} pressure_active={} executed={} reasons={:?} skip={:?} signals=[{}]",
                decision.stage,
                decision.enabled,
                decision.pressure_active,
                decision.executed,
                decision.trigger_reasons,
                decision.skip_reason,
                signals.join(" ")
            );
        }
        let index = report
            .stage_spans
            .iter()
            .find(|span| span.stage == "reclaim_index")
            .expect("every round reports the reclaim_index stage");
        let walked: u64 = report.stage_spans.iter().map(|s| s.walk.live_block_entries).sum();
        let spans_us: u64 = report.stage_spans.iter().map(|s| s.duration_us).sum();
        eprintln!(
            "I round {round}: {} us whole round, reclaim_index {} us walk={} encodes={}; round walk_entries={walked} (= {:.1} whole-shard walks of {keys}), stage spans sum {spans_us} us, outside every span {} us",
            report.duration_us,
            index.duration_us,
            index.walk.live_block_entries,
            index.walk.index_encodes,
            walked as f64 / keys as f64,
            report.duration_us.saturating_sub(spans_us)
        );
        // EVERY span of the idle round, executed or skipped, so the owner of an idle round's time
        // is in the data and not inferred from the one stage that happens to be cheap.
        for span in &report.stage_spans {
            eprintln!(
                "      I{round} span {:<20} ran={} {:>10} us walk={} encodes={}",
                span.stage,
                span.executed,
                span.duration_us,
                span.walk.live_block_entries,
                span.walk.index_encodes
            );
        }
        for (site, entries) in crate::engine::live_block_scan_sites_snapshot() {
            eprintln!(
                "      I{round} site {site:<60} {entries:>8} entries ({:.1}x)",
                entries as f64 / keys as f64
            );
        }
    }
}

/// Measurement harness, not a gate: what a writer waits inside each stage window of one round, at
/// `LOOP_KEYS` keys. `--nocapture`, one test thread. Two rounds are measured on a fresh
/// shard: a DUMPING round (the byte gate crossed, so the index stage
/// dumps the whole dirty set) and then a QUIET round on the shipped options. For each, one line per
/// stage window with the writes that began in it and their p50, p99 and longest wait, so the stall
/// a stage causes is read from the stage's own window and not from the round's total.
#[test]
fn what_a_writer_waits_during_each_stage_of_a_dumping_round() {
    eprintln!("H detailed_report={} (production loop and tick use false; LOOP_DETAILED=1 selects true)", harness_detailed());
    let keys = std::env::var("LOOP_KEYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1500usize);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let engine = std::sync::Arc::new(runtime.engine());
    // Dirty the shard so the dumping round has a dirty set to dump.
    for index in 0..keys.min(2000) {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: seed_write(index, b'w'),
        });
        assert!(response.status.ok, "dirtying write {index}: {:?}", response.status);
    }
    // `LOOP_TTL=<n>` adds n keys that are already due when the round starts, so the expire stage
    // has work. Without it the stage has nothing to remove and its row says nothing.
    let due = std::env::var("LOOP_TTL")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0usize);
    for index in 0..due {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetEx {
                key: format!("due-{index:06}"),
                value: vec![b't'; 96],
                ttl_ms: 1,
            },
        });
        assert!(response.status.ok, "due write {index}: {:?}", response.status);
    }
    if due > 0 {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let dumping = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    for (label, options) in [
        ("DUMPING", dumping),
        ("QUIET", StorageManagerOptions::default()),
    ] {
        // Per-site walk times start from nothing for this round, and are only taken for it.
        crate::engine::reset_live_block_scan_sites();
        crate::engine::set_walk_timing(true);
        let (stall, report) = crate::engine::writer_stall_probe::measure_writer_stall_with(
            &engine,
            1,
            || harness_round(&runtime, options.clone()),
        );
        eprintln!(
            "W {label} keys={keys}: round {} us, writer saw {} writes, longest wait {} us",
            stall.round_us, stall.writes, stall.max_wait_us
        );
        let windows: Vec<(String, u64, u64)> = report
            .stage_spans
            .iter()
            .map(|span| (span.stage.clone(), span.start_offset_us, span.duration_us))
            .collect();
        for window in stall.window_stalls(&windows) {
            let stage_us = report
                .stage_spans
                .iter()
                .find(|span| span.stage == window.name)
                .map(|span| span.duration_us)
                .unwrap_or(0);
            eprintln!(
                "      W {label} stage {:<18} {:>10} us  writes={:<6} p50={:>8} us p99={:>9} us max={:>10} us",
                window.name, stage_us, window.writes, window.p50_us, window.p99_us, window.max_wait_us
            );
        }
        let idle = stall.idle_baseline();
        eprintln!(
            "      W {label} outside the round: writes={} p50={} us p99={} us max={} us",
            idle.writes, idle.p50_us, idle.p99_us, idle.max_wait_us
        );
        // The longest wait of a write that began in each PHASE the engine named while the round ran
        // (`writer_stall_probe::set_phase`, test builds): which step of the dump holds the writer.
        for (phase, max_wait_us) in &stall.max_wait_us_by_phase {
            eprintln!("      W {label} phase {phase:<72} max wait {max_wait_us:>10} us");
        }
        for (sample, spent) in stall.longest_writes(3) {
            let spent: Vec<String> = spent.iter().filter(|(_, us)| *us >= 1_000)
                .map(|(name, us)| format!("{name}={us}")).collect();
            eprintln!(
                "      W {label} slow write at {} us waited {} us in: {}",
                sample.started_us.saturating_sub(stall.round_start_us), sample.wait_us, spent.join(" | ")
            );
        }
        // Every whole-shard walk of the round, by calling site: how many times it ran, its total and
        // its longest single walk. A walk under a guard holds that guard for its longest run.
        crate::engine::set_walk_timing(false);
        for (site, (calls, total_us, max_us)) in crate::engine::live_block_walk_times_snapshot() {
            eprintln!(
                "      W {label} walk {site:<66} calls={calls:<3} total={total_us:>10} us longest={max_us:>10} us"
            );
        }
    }
}

/// Measurement harness, not a gate: how many rounds a shard that has just been written to takes to
/// go QUIET on the shipped options, at `LOOP_KEYS` keys. Quiet means the WAL reclaim stage did not
/// walk the shard (it answered from the quiet-reclaim memo) and the compaction stage did not run.
/// One line per round with the memo's key before and after (a key that moves every round is a memo
/// that can never hit), the stage walks, and what the compaction plan says it could relocate. The
/// last line is the number of rounds it took, or NEVER within `LOOP_QUIET_MAX` (default 20).
///
/// `wal_reclaim_round` on the report names, per round, whether the stage dumped, how many blocks it
/// moved and how many WAL records it removed; a memo that ends a round as `reclaimable=true` is the
/// loop's own statement that all three were zero.
#[test]
fn how_many_rounds_a_written_shard_takes_to_go_quiet() {
    eprintln!("H detailed_report={} (production loop and tick use false; LOOP_DETAILED=1 selects true)", harness_detailed());
    let keys = std::env::var("LOOP_KEYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1500usize);
    let max_rounds = std::env::var("LOOP_QUIET_MAX")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(20usize);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let engine = runtime.engine();
    for index in 0..keys.min(2000) {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("loop-{index:06}"),
                value: vec![b'w'; 96],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let options = StorageManagerOptions::default();
    let mut quiet_after = None;
    for round in 1..=max_rounds {
        crate::engine::reset_live_block_scan_sites();
        let memo_of = |runtime: &DataNodeRuntime| {
            runtime
                .inner
                .quiet_wal_reclaim
                .lock()
                .unwrap()
                .get(&1)
                .map(|(key, reclaimable)| format!("{key:?} reclaimable={reclaimable}"))
        };
        let before = memo_of(&runtime);
        let report = harness_round(&runtime, options.clone());
        let after = memo_of(&runtime);
        let span = |name: &str| {
            report
                .stage_spans
                .iter()
                .find(|span| span.stage == name)
                .cloned()
                .unwrap_or_default()
        };
        let wal = span("reclaim_wal");
        let compact = span("compact_pages");
        let relocatable =
            crate::engine::compaction_relocatable_block_refs(&report.lifecycle_plan.reclaim_candidates);
        eprintln!(
            "Q round {round}: whole {} us; reclaim_wal {} us walk={} ran={}; compact_pages {} us walk={} ran={}; \
             compaction_relocatable_block_refs={relocatable} reclaim_candidates={} dump_manifest={}; \
             dirty_buckets={} undumped_wal_records={} wal_reclaim_round={:?}",
            report.duration_us,
            wal.duration_us,
            wal.walk.live_block_entries,
            wal.executed,
            compact.duration_us,
            compact.walk.live_block_entries,
            compact.executed,
            report.lifecycle_plan.reclaim_candidates.len(),
            report
                .lifecycle_report
                .as_ref()
                .map(|lifecycle| lifecycle.dump_manifest.is_some())
                .unwrap_or(false),
            report.pressure.dirty_bucket_count,
            report.pressure.undumped_wal_records,
            report.wal_reclaim_round
        );
        eprintln!("      Q{round} memo before: {}", before.as_deref().unwrap_or("none"));
        eprintln!("      Q{round} memo after : {}", after.as_deref().unwrap_or("none"));
        let quiet = wal.walk.live_block_entries == 0 && !compact.executed;
        if quiet && quiet_after.is_none() {
            quiet_after = Some(round);
            // One more round to show it stays quiet.
            if round < max_rounds {
                continue;
            }
        }
        if quiet_after.is_some() && quiet {
            break;
        }
    }
    match quiet_after {
        Some(rounds) => eprintln!("Q RESULT keys={keys}: quiet after {rounds} round(s)"),
        None => eprintln!("Q RESULT keys={keys}: NEVER quiet within {max_rounds} rounds"),
    }
}

/// THE ROUND REPORT SAYS WHETHER THE WAL RECLAIM STAGE DUMPED, so a shard that stays busy while idle
/// names the work that keeps it busy. A round forced over the byte gate on a dirty shard reports a
/// dump; a round with the stage switched off reports none of its work.
///
/// Planted fault: dropping the `wal_reclaim_round.dumped = dumped` assignment in the loop leaves the
/// first assertion false.
#[test]
fn the_round_report_says_whether_the_wal_reclaim_stage_dumped() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 300);
    let engine = runtime.engine();
    for index in 0..40usize {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("loop-{index:06}"),
                value: vec![b'w'; 96],
            },
        });
        assert!(response.status.ok);
    }
    let forced = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let dumping = runtime.run_storage_manager_once(1, forced);
    assert!(
        dumping.wal_reclaim_round.dumped,
        "a round forced over the byte gate on a dirty shard must report its dump: {:?}",
        dumping.wal_reclaim_round
    );
    // The control: a round with the stage switched off reports nothing, so the first assertion
    // cannot be satisfied by a field that is simply always true.
    let off = runtime.run_storage_manager_once(
        1,
        StorageManagerOptions {
            enable_wal_reclaim: false,
            ..StorageManagerOptions::default()
        },
    );
    assert_eq!(
        off.wal_reclaim_round,
        StorageManagerWalReclaimRound::default(),
        "a round without the WAL reclaim stage must report none of its work"
    );
    let page = off.page_log_reclaim.as_ref().expect("page collection still runs independently");
    // The slab stage drops only whole SEALED pieces, and this fixture's log is one unsealed piece,
    // so it removes nothing here; that it planned safely and applied is the independent work.
    assert!(page.applied && page.plan.safe_to_reclaim, "{page:?}");
    assert!(off.stage_spans.iter().any(|stage| stage.stage == "reclaim_page" && stage.executed));
    let both_off = runtime.run_storage_manager_once(1, StorageManagerOptions {
        enable_wal_reclaim: false,
        enable_block_gc: false,
        ..Default::default()
    });
    assert_eq!(both_off.wal_reclaim_round, StorageManagerWalReclaimRound::default());
    assert!(both_off.page_log_reclaim.is_none());
}

/// The detailed report walks the shard once for pressure and twice for WAL
/// summaries. Reading the selected buckets can also visit untouched neighbors.
/// A fourth complete walk on top of those selected entries must fail the cap.
const DIRTY_ROUND_WALK_BOUND: u64 = 4;

#[test]
fn a_dirty_round_lists_the_shards_live_blocks_no_more_than_the_bound() {
    let keys = 300usize;
    let writes = 20usize;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    // THE GATE IS CROSSED, because the control below is that the round dumped. Under the shipped
    // byte gate a shard this small is left undumped and the stages skip their walks, so a round that
    // listed nothing would fail the floor for the right reason and say nothing about the bound.
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    for _ in 0..6 {
        runtime.run_storage_manager_once(1, options.clone());
    }
    let engine = runtime.engine();
    let mut checked = 0;
    for round in 0..4usize {
        for write in 0..writes {
            let index = (round * writes + write) % keys;
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("loop-{index:06}"),
                    value: vec![b'w'; 96],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        let report = runtime.run_storage_manager_once(1, options.clone());
        let walked: u64 = report.stage_spans.iter().map(|s| s.walk.live_block_entries).sum();
        eprintln!("dirty round {round}: walk_entries={walked} ({:.1} listings)", walked as f64 / keys as f64);
        // The first dirty round also settles the writes of the warm-up; the bound is for the rest.
        if round == 0 {
            continue;
        }
        assert!(report.wal_reclaim_round.dumped, "dirty round {round} did not dump: {:?}", report.wal_reclaim_round);
        let charged = |stage: &str| report.stage_spans.iter()
            .filter(|span| span.stage == stage && span.executed)
            .map(|span| span.walk.live_block_entries)
            .sum::<u64>();
        let pressure = charged("pressure_snapshot");
        let reclaim = charged("reclaim_wal");
        assert_eq!(pressure, keys as u64);
        assert!(reclaim >= (keys * 2 + writes) as u64, "missing selected bucket work: {reclaim}");
        assert_eq!(walked, pressure + reclaim, "another stage listed live entries");
        // TS_PLANT_DIRTY_ROUND_WALK_BOUND=3 excludes the selected entries.
        let bound = std::env::var("TS_PLANT_DIRTY_ROUND_WALK_BOUND")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(DIRTY_ROUND_WALK_BOUND);
        assert!(
            walked <= bound * keys as u64,
            "a dirty round listed {walked} entries = {:.1} listings of {keys} keys, bound {bound}",
            walked as f64 / keys as f64
        );
        checked += 1;
    }
    assert_eq!(checked, 3);
}

/// A DIRTY ROUND UNDER THE BYTE GATE LISTS NOTHING FOR THE INDEX STAGE.
///
/// The other arm of `a_dirty_round_lists_the_shards_live_blocks_no_more_than_the_bound`: the same
/// fixture with the shipped gate, where the round has no dump to make. In every round where the
/// index log is below its floor and the plan names no prune, roll-forward or destroy, the index
/// stage's own span must list zero live blocks. The round total stays under the dumping arm's 18
/// listings in every round.
///
/// Planted fault: reverting the index stage's idle test to "nothing dirty and nothing undumped"
/// makes the stage list the shard and fails the zero assertion.
#[test]
fn a_dirty_round_under_the_byte_gate_lists_less_than_a_dumping_round_does() {
    let keys = 300usize;
    let writes = 20usize;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let options = StorageManagerOptions::default();
    for _ in 0..6 {
        runtime.run_storage_manager_once(1, options.clone());
    }
    let engine = runtime.engine();
    let mut checked = 0;
    for round in 0..4usize {
        for write in 0..writes {
            let index = (round * writes + write) % keys;
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("loop-{index:06}"),
                    value: vec![b'w'; 96],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        // The index log is read before the round: once it reaches the floor the stage collects it by
        // design, and only below the floor is "lists nothing" the claim.
        let log_below_floor = engine.index_log_store().log_len_bytes(1)
            < StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
        let report = runtime.run_storage_manager_once(1, options.clone());
        let walked: u64 = report.stage_spans.iter().map(|s| s.walk.live_block_entries).sum();
        // The stage also has work when the round's own plan names a manifest to prune, an install to
        // roll forward or a slab to destroy; those rounds are the stage doing its job, not a walk
        // the gate should have saved.
        let plan = &report.lifecycle_plan;
        let other_work = plan.reasons.iter().any(|reason| {
            reason == "slot_dump_manifest_prune" || reason == "slot_dump_install_roll_forward_check"
        }) || !plan.delayed_destroy_block_slab_ids.is_empty();
        eprintln!(
            "gated dirty round {round}: walk_entries={walked} ({:.1} listings), index stage walk={}, \
             log below floor={log_below_floor}, other work={other_work}, reasons={:?}",
            walked as f64 / keys as f64,
            index_stage_walk(&report),
            plan.reasons
        );
        assert!(
            report.pressure.dirty_bucket_count > 0,
            "round {round}: the fixture must keep the shard dirty under the shipped gate"
        );
        if log_below_floor && !other_work {
            assert_eq!(
                index_stage_walk(&report),
                0,
                "round {round}: the index stage listed live blocks although the gate holds its dump back"
            );
            checked += 1;
        }
        // Other stages may still list, so the round total is only held under the dumping arm's
        // measured level (18 listings), not under a floor of its own.
        assert!(
            walked < keys as u64 * 18,
            "round {round}: a dirty round the gate holds back listed {walked} entries, at the dumping \
             round's level of {}",
            keys * 18
        );
    }
    assert!(checked >= 1, "no round had an idle index stage under the gate, so nothing was checked");
}

/// The stage rows say where in the round each stage began, on the round's own clock: the first row
/// begins at zero, each row begins where the one before it ended, and the last one ends inside the
/// round. That is what lets a writer's acknowledgements, timestamped on any other clock, be placed
/// inside the stage that was running, so a stage's effect on writers can be read from one run.
/// With a writer attached, every write is charged to exactly one of the stage windows or to the
/// idle baseline, so no write is dropped and none is counted twice.
#[test]
fn a_writers_waits_are_attributed_to_the_stage_window_it_began_in() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 300);
    let engine = std::sync::Arc::new(runtime.engine());

    let (stall, report) = crate::engine::writer_stall_probe::measure_writer_stall_with(
        &engine,
        1,
        || runtime.run_storage_manager_once(1, StorageManagerOptions::default()),
    );

    let spans = &report.stage_spans;
    assert!(!spans.is_empty(), "the round reported no stage rows");
    assert_eq!(spans[0].start_offset_us, 0, "the first stage row does not begin at the round's start");
    for pair in spans.windows(2) {
        let end = pair[0].start_offset_us + pair[0].duration_us;
        // The next row begins where this one ended, to within the microsecond truncation of two
        // separate conversions.
        assert!(
            pair[1].start_offset_us.abs_diff(end) <= 2,
            "row {} begins at {} but row {} ended at {end}",
            pair[1].stage,
            pair[1].start_offset_us,
            pair[0].stage
        );
    }
    let last = spans.last().unwrap();
    assert!(
        last.start_offset_us + last.duration_us <= report.duration_us + 2,
        "the last stage row ends after the round did"
    );

    let windows: Vec<(String, u64, u64)> = spans
        .iter()
        .map(|span| (span.stage.clone(), span.start_offset_us, span.duration_us))
        .collect();
    let by_window = stall.window_stalls(&windows);
    let idle = stall.idle_baseline();
    let charged: usize = by_window.iter().map(|w| w.writes).sum::<usize>() + idle.writes;
    // A write that began in the few microseconds between the probe calling the round and the round
    // taking its first timestamp, or between the last row and the end of the call, belongs to no
    // window and to no idle count; there can only be a handful of them.
    assert!(
        charged <= stall.samples.len() && stall.samples.len() - charged <= 4,
        "{} writes were issued but {charged} were charged to a window or to the idle baseline",
        stall.samples.len()
    );
    assert!(idle.writes > 0, "the writer issued nothing outside the round to read the windows against");
    println!("PROBE round_us={} idle={idle:?}", stall.round_us);
    for window in &by_window {
        println!("PROBE {window:?}");
    }
}

/// Runs the gated fixture for ten rounds, writing only in the first `write_rounds` of them, and
/// returns per round whether the plan listed a quarantined slab and what the index stage walked.
///
/// The writing rounds are what put a slab in quarantine; the quiet rounds after them are the shape a
/// running server spends nearly all its time in, with a quarantine that is neither growing nor old
/// enough to purge. `options_for` picks the options of each round.
fn quarantine_rounds(
    write_rounds: usize,
    options_for: impl Fn(usize) -> StorageManagerOptions,
) -> Vec<(bool, u64)> {
    let keys = 300usize;
    let writes = 20usize;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    for _ in 0..6 {
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    }
    let engine = runtime.engine();
    let mut rounds = Vec::new();
    for round in 0..10usize {
        if round < write_rounds {
            // EACH WRITING ROUND GETS ITS OWN SLAB, AND REWRITES THE SAME KEYS. A slab seals only at
            // the slab target (a gibibyte), so without this roll every round lands on the writer's one
            // open slab and no slab ever dies. Rewriting the same keys leaves the previous round's
            // slab with nothing live, which is the slab collection sets aside in quarantine.
            engine
                .block_store()
                .roll_slab_for_shard(1)
                .expect("sealing the previous round's slab");
            for write in 0..writes {
                let index = write % keys;
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("loop-{index:06}"),
                        value: vec![b'w'; 96],
                    },
                });
                assert!(response.status.ok, "write {index}: {:?}", response.status);
            }
        }
        let report = runtime.run_storage_manager_once(1, options_for(round));
        let quarantined = !report.lifecycle_plan.delayed_destroy_block_slab_ids.is_empty();
        eprintln!(
            "quarantine round {round}: quarantined={quarantined} index stage walk={} reasons={:?}",
            index_stage_walk(&report),
            report.lifecycle_plan.reasons
        );
        rounds.push((quarantined, index_stage_walk(&report)));
    }
    rounds
}

/// A QUARANTINE THAT HAS NOT AGED OUT AND HAS BEEN CHECKED DOES NOT MAKE THE INDEX STAGE WALK.
///
/// The plan lists every slab in quarantine, and a quarantine is never empty once overwrites have
/// collected a slab. The purge acts on none of it before the grace has passed, so a quarantine that
/// nothing has joined since a purge round checked it against the live set is not work for the stage.
/// After four writing rounds the shard goes quiet with its quarantine intact; the last three rounds
/// must list a quarantined slab (the denominator) and leave the index stage at zero walk. The first
/// quiet rounds may still pay one full round for the arrival that preceded them.
///
/// Planted fault: dropping `|| index_quarantine_waits` from the stage's idle test, or the
/// `checked == arrivals` half from the store's answer, puts the walk back (1500 entries on this
/// fixture).
#[test]
fn a_checked_quarantine_that_has_not_aged_out_does_not_make_the_index_stage_walk() {
    let rounds = quarantine_rounds(4, |_| StorageManagerOptions::default());
    for round in 7..10usize {
        let (quarantined, walk) = rounds[round];
        assert!(quarantined, "round {round} must still list a quarantined slab: {rounds:?}");
        assert_eq!(walk, 0, "round {round}: a young checked quarantine made the stage walk: {rounds:?}");
    }
}

/// A YOUNG QUARANTINE COSTS THE INDEX STAGE NO WALK EVEN WHILE WRITES KEEP ADDING TO IT.
///
/// With writes every round the page stage sets a new slab aside each time, so the quarantine is
/// never "checked since the last arrival" and the stage cannot skip. It still needs only the purge:
/// the dump, the prune, the roll-forward and the log collector are idle, and the purge reads the
/// maintained tally while nothing can age out. Every round whose plan lists a quarantined slab must
/// leave the index stage at zero walk, and at least two must exist.
///
/// Planted fault: making `index_gc_purge_only` false sends these rounds down the full path and the
/// stage walks the shard again (1500 entries on this fixture).
#[test]
fn a_young_quarantine_fed_by_steady_writes_costs_the_index_stage_no_walk() {
    let rounds = quarantine_rounds(10, |_| StorageManagerOptions::default());
    let quarantined: Vec<_> = rounds.iter().filter(|(quarantined, _)| *quarantined).collect();
    assert!(
        quarantined.len() >= 2,
        "the fixture must leave a slab in quarantine for at least two rounds, got {rounds:?}"
    );
    for (_, walk) in &quarantined {
        assert_eq!(*walk, 0, "a young quarantine made the stage walk the shard: {rounds:?}");
    }
}

/// THE TALLY NAMES THE SLABS THE WALK DOES, on the shapes this fixture can make: overwrites that
/// retire slabs, with rounds of compaction and collection between them.
///
/// The tally is only handed to a purge that cannot destroy, so a gap would delay a restore and not
/// lose a slab; this is what says the gap is not there for strings. It does not cover the other
/// models, which is why the walked set stays the one a purge that can destroy is given.
///
/// Planted fault: leaving the tally's compaction-pinned slabs out of the set makes the two differ
/// while a compaction round is unpublished.
#[test]
fn the_tally_names_the_slabs_the_walk_does_across_overwrites_and_collection() {
    let keys = 300usize;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let engine = runtime.engine();
    for round in 0..8usize {
        for write in 0..40usize {
            let index = (round * 40 + write) % keys;
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("loop-{index:06}"),
                    value: vec![b'w'; 96],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());
        let walked = engine.live_block_slab_ids_all_shards();
        let from_tally = engine
            .live_block_slab_ids_all_shards_from_tally()
            .expect("the tally is derived after loop rounds");
        assert!(!walked.is_empty(), "round {round}: the fixture holds no live slab");
        assert_eq!(from_tally, walked, "round {round}: the tally and the walk name different slabs");
    }
}

/// The compaction stage asks whether a pass is worth starting from the production-mode pressure
/// snapshot, so a step that finds nothing to do walks no live block, at any corpus size.
///
/// It asked the detailed snapshot, whose plan lists every live block of a dirty shard to build
/// summaries nothing here reads: a quiet round then cost one whole-shard listing, 1.09 s of a 1.11 s
/// round at 300k keys against 0.2 s at 100k. The control is the detailed snapshot on the SAME
/// fixture, which must walk at least the corpus, so a fixture that stops being dirty (and the guard
/// with it) fails on the control instead of passing vacuously.
#[test]
fn a_compaction_gate_check_walks_no_live_block_at_any_scale() {
    use crate::data_node::compaction_stage::{CompactionCursor, CompactionStage};
    use crate::data_node::round_budget::{BoundedStage, StageBudget, StageContext, StageProgress};

    for keys in [1_000usize, 8_000, 64_000] {
        let dir = tempfile::tempdir().unwrap();
        let runtime = seeded_runtime(dir.path(), keys);
        let options = StorageManagerOptions::default();

        crate::engine::reset_stage_walk_charges();
        let _ = runtime.storage_manager_pressure_snapshot(1, &options);
        let control = crate::engine::take_stage_walk_charges().live_block_entries;
        assert!(
            control >= keys as u64,
            "control: the detailed snapshot must walk the corpus on this fixture, walked {control} \
             of {keys}; the guard below would pass for the wrong reason"
        );

        crate::engine::reset_stage_walk_charges();
        let stage = CompactionStage::new(&runtime);
        let mut cursor = CompactionCursor::default();
        let mut budget = StageBudget::new(std::time::Duration::from_millis(10), 200);
        let context = StageContext { options: &options, plan: None };
        let step = stage.step(1, &mut cursor, &mut budget, &context);
        let walked = crate::engine::take_stage_walk_charges().live_block_entries;
        assert_eq!(
            step.progress,
            StageProgress::Idle,
            "a freshly written shard has no stale slab to drain, so the step must be idle"
        );
        assert_eq!(
            walked, 0,
            "a quiet compaction step walked {walked} live blocks at {keys} keys; it must walk none"
        );
    }
}

/// Once the work a corpus created is done, a full cycle of the tick loop walks no live block, at any
/// corpus size: every heavy slot answers its own gate from counters and returns.
///
/// A cycle is the five heavy slots, each once. The first cycle on a freshly written shard is the
/// CONTROL: it dumps and plans, so it must walk, or the counter is not reading this loop. Cycles
/// then repeat until one walks nothing (the dump is capped per round, so a larger corpus takes more
/// of them), and one more must still walk nothing. The cost of a quiet cycle then does not grow
/// with the corpus because it reads no corpus.
#[test]
fn a_quiet_tick_cycle_walks_no_live_block_at_any_scale() {
    use crate::data_node::round_budget::ShardRoundState;
    let period = std::time::Duration::from_secs(600);
    for keys in [1_000usize, 8_000, 64_000] {
        let dir = tempfile::tempdir().unwrap();
        let runtime = seeded_runtime(dir.path(), keys);
        // The byte gate crossed, so the WAL slot dumps the writes the seed left dirty.
        let options = StorageManagerOptions {
            min_undumped_wal_bytes: 1,
            ..StorageManagerOptions::default()
        };
        let cycle = || -> u64 {
            crate::engine::reset_live_block_scan_sites();
            let mut state = ShardRoundState::new(std::time::Instant::now() - period * 2, period);
            let mut ticks = 0;
            while !runtime
                .run_storage_manager_tick(1, &options, &mut state, period)
                .is_empty()
            {
                ticks += 1;
                assert!(ticks <= 20, "a cycle ran more than its five slots");
            }
            crate::engine::live_block_scan_sites_snapshot().values().sum()
        };
        let first = cycle();
        assert!(
            first > 0,
            "control: the first cycle on a freshly written shard of {keys} keys walked nothing, so \
             the counter is not reading this loop"
        );
        let mut quiet_after = None;
        for round in 0..40 {
            if cycle() == 0 {
                quiet_after = Some(round);
                break;
            }
        }
        assert!(
            quiet_after.is_some(),
            "{keys} keys: no cycle in 40 walked nothing; the loop never goes quiet (first cycle \
             walked {first})"
        );
        assert_eq!(
            cycle(),
            0,
            "{keys} keys: a quiet loop walked live blocks on the cycle after it went quiet"
        );
    }
}

/// THE METRICS REAP RUNS ON EVERY TICK AND LAST, NOT ONCE A PERIOD INSIDE THE MEMORY SLOT. On a
/// tick with no heavy slot due, the reap still reads its next slice: the per-bucket cursor moves on
/// every such tick. On a tick where slots have work, the reap runs ONCE, after all of them: its
/// report rides on the last slot that ran, no earlier slot carries one, and the memory slot no
/// longer runs it as one of its own stages. Planted fault: reaping only when a slot ran leaves the
/// cursor where it was on a tick with no slot due, which turns this red.
#[test]
fn the_metrics_reap_runs_on_every_tick_after_the_heavy_slot() {
    use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 2_000);
    // Nothing over any counter threshold: the idle ticks below have no slot to run.
    let quiet = StorageManagerOptions {
        reap_metrics_max_buckets_per_round: 50,
        ..StorageManagerOptions::default()
    };
    // The memory and write-ahead-log slots have no period; gates below the fixture's resident bytes
    // and undumped log give both work on the overdue tick, so both run there. Slab collection,
    // index collection and compaction are called on that tick too, but each counts as having run
    // only when it collected or merged something, which this fixture does not set up.
    let options = StorageManagerOptions {
        index_resident_limit_bytes: 1,
        min_undumped_wal_bytes: 1,
        ..quiet.clone()
    };
    let cursor = || {
        runtime.inner.engine.metrics_reap_cursor_for_test(1)
    };
    // A fresh state's first slot falls due a sixth of a period from now: nothing is due yet.
    let mut idle = ShardRoundState::new(std::time::Instant::now(), period);
    let before = cursor();
    assert!(
        runtime.run_storage_manager_tick(1, &quiet, &mut idle, period).is_empty(),
        "control: a slot was due on the first tick"
    );
    let first = cursor();
    assert_ne!(first, before, "a tick with no slot due did not reap");
    assert!(runtime.run_storage_manager_tick(1, &quiet, &mut idle, period).is_empty());
    assert_ne!(cursor(), first, "the next idle tick did not move the reap on");

    let mut due = ShardRoundState::new(std::time::Instant::now() - period * 2, period);
    let ran = runtime.run_storage_manager_tick(1, &options, &mut due, period);
    let slots: Vec<HeavySlot> = ran.iter().map(|(slot, _)| *slot).collect();
    let expected: Vec<HeavySlot> = HeavySlot::ALL
        .into_iter()
        .filter(|slot| {
            !matches!(slot, HeavySlot::PageGc | HeavySlot::Compaction | HeavySlot::IndexGc)
                || slots.contains(slot)
        })
        .collect();
    assert_eq!(slots, expected, "every slot with work runs on the tick, in stage order");
    let (last, earlier) = ran.split_last().unwrap();
    assert!(last.1.metrics_reap.is_some(), "the reap did not ride on the last slot");
    for (slot, report) in earlier {
        assert!(report.metrics_reap.is_none(), "{slot:?} carried a reap: the reap runs once, last");
    }
    for (slot, report) in &ran {
        assert!(
            !report.executed_stages.iter().any(|stage| stage == "reap_metrics"),
            "{slot:?} ran the reap as its own stage: {:?}",
            report.executed_stages
        );
    }
}

/// A STAGE THAT MOVED NOTHING IS CALLED AGAIN ON EVERY TICK. Every heavy stage is asked on every
/// tick and answers from its own gate, and a run that made no progress leaves nothing behind that
/// holds the stage back. Across a dozen ticks on a shard with nothing to do, each switched-on
/// stage's idle call is timed once per tick. Planted fault: skipping every other call of the
/// write-ahead-log stage leaves it with half the rounds and turns this red.
#[test]
fn a_stage_that_moved_nothing_is_called_again_on_every_tick() {
    use crate::data_node::round_budget::ShardRoundState;
    const TICKS: u64 = 12;
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    let options = StorageManagerOptions {
        enable_wal_reclaim: true,
        enable_evict: true,
        enable_block_gc: true,
        enable_index_gc: true,
        ..StorageManagerOptions::default()
    };
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    for _ in 0..TICKS {
        let _ = runtime.run_storage_manager_tick(1, &options, &mut state, period);
    }
    let timing = runtime.inner.stats.lock().unwrap().storage_manager_stage_timing.clone();
    for stage in ["reclaim_wal", "evict", "reclaim_page", "reclaim_index"] {
        let rounds = timing.get(stage).map_or(0, |row| row.rounds_executed);
        assert!(
            rounds >= TICKS,
            "{stage} was called {rounds} times in {TICKS} ticks: a stage that moved nothing was held back"
        );
    }
}

/// Per-stage latency of the unattended loop's quiet round: `LOOP_KEYS=<n>`, `LOOP_ROUNDS=<n>`
/// (default 200), `--nocapture --test-threads=1`, release. Counts are the claim; the
/// microseconds are how long this box took.
#[test]
fn a_quiet_round_by_stage_p50_and_p99() {
    let keys = std::env::var("LOOP_KEYS").ok().and_then(|v| v.parse().ok()).unwrap_or(1000usize);
    let rounds = std::env::var("LOOP_ROUNDS").ok().and_then(|v| v.parse().ok()).unwrap_or(200usize);
    let dir = tempfile::tempdir().unwrap();
    let runtime = drained_runtime(dir.path(), keys);
    let shipped = StorageManagerOptions::default();
    let mut totals = Vec::new();
    let mut order: Vec<String> = Vec::new();
    let mut per_stage: std::collections::BTreeMap<String, (Vec<u64>, u64, usize)> = Default::default();
    for _ in 0..rounds {
        let report = runtime.run_storage_manager_once(1, shipped.clone());
        totals.push(report.duration_us);
        for span in &report.stage_spans {
            if !order.contains(&span.stage) {
                order.push(span.stage.clone());
            }
            let row = per_stage.entry(span.stage.clone()).or_default();
            row.0.push(span.duration_us);
            row.1 = row.1.max(span.walk.live_block_entries);
            row.2 += usize::from(span.executed);
        }
    }
    totals.sort_unstable();
    eprintln!(
        "QLAT keys={keys} rounds={rounds} state=[{}] round_us p50={} p99={} max={}",
        state(&runtime, &shipped),
        percentile(&totals, 50),
        percentile(&totals, 99),
        totals[totals.len() - 1]
    );
    for stage in &order {
        let (mut us, walk, ran) = per_stage[stage].clone();
        us.sort_unstable();
        eprintln!(
            "QLAT keys={keys} {stage:<18} ran {ran:>3}/{rounds} max_walk={walk:<6} us p50={:<6} p99={:<6} max={}",
            percentile(&us, 50),
            percentile(&us, 99),
            us[us.len() - 1]
        );
    }
}

/// Measurement harness, not a gate: `--nocapture`, `LOOP_KEYS=<n>` (default 100000).
/// Which call sites hold the shard table guard, and for how long, during tick-loop cycles of a
/// shard taking writes. A cycle is the five heavy slots once each; the hold probe is on only while
/// the cycle runs, so the seed writes and the test's own writes are not in the table.
#[test]
fn which_sites_hold_the_shard_guard_during_tick_cycles() {
    use crate::data_node::round_budget::ShardRoundState;
    use crate::engine::shard_guard;
    let keys = std::env::var("LOOP_KEYS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(100_000usize);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        ..StorageManagerOptions::default()
    };
    let period = std::time::Duration::from_secs(600);
    let engine = runtime.engine();
    for (cycle, overwrites) in [("seeded", 0usize), ("overwritten", keys.min(20_000)), ("quiet", 0)] {
        for index in 0..overwrites {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("loop-{index:06}"),
                    value: vec![b'o'; 96],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }
        shard_guard::reset_holds();
        shard_guard::set_hold_probe(true);
        let started = std::time::Instant::now();
        let mut state = ShardRoundState::new(std::time::Instant::now() - period * 2, period);
        let mut ticks = 0;
        while !runtime.run_storage_manager_tick(1, &options, &mut state, period).is_empty() {
            ticks += 1;
            if ticks > 40 {
                break;
            }
        }
        shard_guard::set_hold_probe(false);
        let (holds, dropped) = shard_guard::hold_report();
        let write_total: u64 = holds.iter().filter(|h| h.write).map(|h| h.total_ns).sum();
        eprintln!(
            "HOLDS keys={keys} cycle={cycle} ticks={ticks} cycle_ms={} write_hold_total_ms={:.1} sites={} dropped={dropped}",
            started.elapsed().as_millis(),
            write_total as f64 / 1e6,
            holds.len()
        );
        for hold in holds.iter().take(15) {
            eprintln!(
                "HOLD   {}:{} {} count={} max_ms={:.2} p99_le_ms={:.2} total_ms={:.1} entries_max={}",
                hold.file,
                hold.line,
                if hold.write { "WRITE" } else { "read " },
                hold.count,
                hold.max_ns as f64 / 1e6,
                hold.p99_ns as f64 / 1e6,
                hold.total_ns as f64 / 1e6,
                hold.entries_max
            );
        }
    }
}

/// Measurement harness, not a gate: how long each call site holds the engine-wide shard table lock
/// during one DUMPING and one QUIET storage-manager round, at `LOOP_KEYS` keys (default 1500).
///
/// The hold probe (`engine::shard_guard`) is on for the round only, so seeding and dirtying are not
/// in the table. No writer runs beside the round: every hold reported is maintenance's own. Each
/// round kind runs `LOOP_REPEAT` times (default 3) from the same seeded shard; one block per run.
/// Lines: `S <kind> run=<n> keys=<k> site=<file:line> <R|W> count p50 p99 max entries_max`, longest
/// max hold first; p50/p99 are the upper bound of the power-of-two bucket the hold fell in.
#[test]
fn how_long_each_call_site_holds_the_shard_lock_during_a_round() {
    use crate::engine::shard_guard;
    eprintln!("H detailed_report={} (production loop and tick use false; LOOP_DETAILED=1 selects true)", harness_detailed());
    let env = |name: &str, default: usize| {
        std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
    };
    let keys = env("LOOP_KEYS", 1500);
    let repeat = env("LOOP_REPEAT", 3);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let engine = runtime.engine();
    for run in 1..=repeat {
        // Dirty the shard so the dumping round has a dirty set to dump.
        for index in 0..keys.min(2000) {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("loop-{index:06}"), value: vec![b'h'; 96] },
            });
            assert!(response.status.ok, "dirtying write {index}: {:?}", response.status);
        }
        let dumping = StorageManagerOptions {
            min_undumped_wal_bytes: 1,
            ..StorageManagerOptions::default()
        };
        for (label, options) in [("DUMPING", dumping), ("QUIET", StorageManagerOptions::default())] {
            shard_guard::reset_holds();
            shard_guard::set_hold_probe(true);
            let started = std::time::Instant::now();
            let _report = harness_round(&runtime, options);
            let round_us = started.elapsed().as_micros();
            shard_guard::set_hold_probe(false);
            let (sites, dropped) = shard_guard::hold_report();
            let held_ns: u64 = sites.iter().map(|site| site.total_ns).sum();
            eprintln!(
                "S {label} run={run} keys={keys} round={round_us} us sites={} dropped={dropped} held_total={} us",
                sites.len(),
                held_ns / 1000
            );
            for site in &sites {
                eprintln!(
                    "S {label} run={run} keys={keys} site={}:{} {} count={} p50<={} us p99<={} us max={} us entries_max={}",
                    site.file,
                    site.line,
                    if site.write { "W" } else { "R" },
                    site.count,
                    site.p50_ns / 1000,
                    site.p99_ns / 1000,
                    site.max_ns / 1000,
                    site.entries_max
                );
            }
        }
    }
}

/// AN IDLE INDEX ROUND LEAVES THE WRITERS' QUEUE ALONE.
///
/// Index-log records nothing waits on are queued and written as a batch. The index stage decides
/// whether it has work by comparing the log's length to its floor, and that read used to write the
/// queue first, so a round with nothing to do still did the writers' batch I/O under the stream lock.
/// The round here runs only the index slot over a log below its floor, with records queued: the
/// stage must run (and find nothing to do) and the queue must still hold every record.
///
/// Controls: the fixture queues records (or nothing is tested), the log is below the floor (or the
/// forced dump legitimately writes the queue), and a flushed read empties the queue (so the count
/// can see a write). Planted fault: putting `log_len_bytes` back in the idle check fails the queue
/// assertion.
#[test]
fn an_idle_index_round_does_not_write_the_index_logs_queue() {
    use crate::data_node::round_budget::{options_for_slot, HeavySlot};
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    let options = options_for_slot(&StorageManagerOptions::default(), HeavySlot::IndexGc);
    for _ in 0..4 {
        runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    }
    let _batched = crate::index_log::group_write_in_test(true);
    let engine = runtime.engine();
    for index in 0..20 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("loop-{index:06}"),
                value: vec![b'q'; 96],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let store = engine.index_log_store();
    let queued = store.queued_records_for_test(1);
    assert!(queued > 0, "CONTROL: the fixture queued no index-log record, so nothing is tested");
    let floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
    assert!(
        floor != 0 && store.log_len_bytes_unflushed(1) < floor,
        "CONTROL: the log must be below the floor, where the stage has nothing to do"
    );

    let report = runtime.run_storage_manager_once(1, options);
    assert!(
        report.executed_stages.iter().any(|stage| stage == "reclaim_index"),
        "the index stage did not run: {:?} / {:?}",
        report.executed_stages,
        report.skipped_stages
    );
    assert_eq!(
        store.queued_records_for_test(1),
        queued,
        "an idle index round wrote the index log's queue"
    );

    // CONTROL: a flushed read writes the queue, so the count above can see a write.
    let _ = store.log_len_bytes(1);
    assert_eq!(store.queued_records_for_test(1), 0, "a flushed read left the queue");
}

/// A reclaim_index round with work reports where its time went, one row per phase, in the round
/// timing table: the lifecycle apply, the two plans the collector builds before it decides, and the
/// bounded collection. The stage's single row cannot tell those apart. Control: an idle round
/// (index log below its floor) files no phase row. Planted fault: drop any one
/// `record_index_stage_phase` call in the stage and its row is absent.
#[test]
fn an_index_round_with_work_reports_each_of_its_phases() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 200);
    let has_phase_row = |runtime: &DataNodeRuntime| {
        runtime.stats().storage_manager_stage_timing.keys().any(|name| name.starts_with("reclaim_index."))
    };
    let floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
    let engine = runtime.engine();
    assert!(
        floor != 0 && engine.index_log_store().log_len_bytes(1) < floor,
        "CONTROL: the seeded log must start below the floor"
    );
    runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    assert!(!has_phase_row(&runtime), "CONTROL: an idle index round filed a phase row");

    let mut written = 0usize;
    while engine.index_log_store().log_len_bytes(1) < floor {
        for index in 0..500usize {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("phase-{:07}", written + index),
                    value: vec![b'p'; 32],
                },
            });
            assert!(response.status.ok, "write {}: {:?}", written + index, response.status);
        }
        written += 500;
        assert!(written <= 400_000, "the index log never reached its floor of {floor} bytes");
    }

    runtime.run_storage_manager_once(1, StorageManagerOptions::default());
    let timing = runtime.stats().storage_manager_stage_timing;
    for phase in ["lifecycle_apply", "gc_plan", "wal_plan", "collect"] {
        let row = timing
            .get(&format!("reclaim_index.{phase}"))
            .unwrap_or_else(|| panic!("no row for phase {phase}: {:?}", timing.keys().collect::<Vec<_>>()));
        assert_eq!(row.rounds_executed, 1, "phase {phase} should have run once: {row:?}");
        assert!(row.max_us <= row.total_us, "phase {phase}: max exceeds total: {row:?}");
    }
}

/// EVICTION RUNS ON EVERY TICK ITS GAUGE IS OVER THE LIMIT, AND ON NO OTHER: the memory slot has no
/// period. Over its limit it runs on a tick where its period is not due; under its limit it does not
/// run on a tick where its period is overdue (while the other slots, still on their periods, do).
/// Deciding takes no shard lock: the gate reads the resident-bytes atomic. Planted fault: gating
/// memory on its period again turns the first assertion red.
#[test]
fn the_memory_slot_runs_on_its_resident_gauge_not_its_period() {
    use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
    use crate::engine::shard_guard;
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 300);
    let resident = runtime.engine().bucket_index_resident_bytes_gauge(1);
    assert!(resident > 1, "CONTROL: the fixture must hold resident index bytes");

    let over = StorageManagerOptions {
        index_resident_limit_bytes: resident / 2,
        ..StorageManagerOptions::default()
    };
    // A fresh state's first slot falls due a sixth of a period from now: no period is due.
    let mut fresh = ShardRoundState::new(std::time::Instant::now(), period);
    let ran = runtime.run_storage_manager_tick(1, &over, &mut fresh, period);
    let slots: Vec<HeavySlot> = ran.iter().map(|(slot, _)| *slot).collect();
    assert_eq!(slots, vec![HeavySlot::Memory], "over its limit, only memory runs on a tick no period is due");
    assert!(
        ran[0].1.executed_stages.iter().any(|stage| stage == "evict"),
        "the memory slot ran without evicting: {:?}",
        ran[0].1.executed_stages
    );

    let under = StorageManagerOptions {
        index_resident_limit_bytes: resident.saturating_mul(1_000).max(1),
        ..StorageManagerOptions::default()
    };
    let mut overdue = ShardRoundState::new(std::time::Instant::now() - period * 2, period);
    assert!(
        overdue.is_due(HeavySlot::Memory, std::time::Instant::now()),
        "CONTROL: the memory slot's old period must be overdue, or not running proves nothing"
    );
    let ran = runtime.run_storage_manager_tick(1, &under, &mut overdue, period);
    let slots: Vec<HeavySlot> = ran.iter().map(|(slot, _)| *slot).collect();
    assert!(!slots.contains(&HeavySlot::Memory), "under its limit, memory ran on its period: {slots:?}");

    // The idle decision: no shard lock, and its cost per tick.
    shard_guard::reset_holds();
    shard_guard::set_hold_probe(true);
    let started = std::time::Instant::now();
    for _ in 0..10_000 {
        let _ = runtime.slot_gate(1, &under, HeavySlot::Memory);
    }
    let per_call_ns = started.elapsed().as_nanos() / 10_000;
    shard_guard::set_hold_probe(false);
    let (holds, _) = shard_guard::hold_report();
    assert!(holds.is_empty(), "the memory gate took the shard lock: {holds:?}");
    eprintln!("MEMORY_GATE_IDLE_NS_PER_TICK={per_call_ns}");
}

/// THE WRITE-AHEAD-LOG SLOT RUNS ON THE FIRST TICK ITS UNDUMPED BYTES REACH THE GATE, AND NOT BEFORE:
/// no period. Below the gate it does not run on a tick where no period is due either way; at the gate
/// it runs on that same kind of tick and dumps. The figures come from counters (the oldest dirty
/// claim and the log's byte marks), and the control reads them so the gate is set exactly at them.
/// Planted fault: gating the slot on its period again leaves the second tick without a dump.
#[test]
fn the_wal_slot_runs_on_the_first_tick_its_undumped_bytes_reach_the_gate() {
    use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 300);
    let (records, bytes) = runtime
        .undumped_wal_from_counters(1)
        .expect("CONTROL: the log's byte marks must reach the oldest dirty claim");
    assert!(records > 0 && bytes > 0, "CONTROL: the fixture must leave undumped log ({records}, {bytes})");

    let held = StorageManagerOptions { min_undumped_wal_bytes: bytes + 1, ..StorageManagerOptions::default() };
    let mut fresh = ShardRoundState::new(std::time::Instant::now(), period);
    let ran = runtime.run_storage_manager_tick(1, &held, &mut fresh, period);
    assert!(
        !ran.iter().any(|(slot, _)| *slot == HeavySlot::WalReclaim),
        "below its gate the write-ahead-log slot ran"
    );

    let open = StorageManagerOptions { min_undumped_wal_bytes: bytes, ..StorageManagerOptions::default() };
    let ran = runtime.run_storage_manager_tick(1, &open, &mut fresh, period);
    let wal = ran.iter().find(|(slot, _)| *slot == HeavySlot::WalReclaim);
    let (_, report) = wal.expect("at its gate the write-ahead-log slot did not run on a tick no period was due");
    assert!(report.wal_reclaim_round.dumped, "the slot ran at its gate and did not dump: {:?}", report.executed_stages);
    let dumped = report
        .lifecycle_report
        .as_ref()
        .and_then(|lifecycle| lifecycle.dump_manifest.as_ref())
        .map(|manifest| manifest.bucket_ids.len())
        .unwrap_or(0);
    eprintln!("WAL_GATE dump buckets={dumped} cap={}", open.max_dump_buckets_per_round);
}

/// EVERY SLOT'S IDLE DECISION TAKES NO SHARD LOCK. On a shard with nothing over any threshold, each
/// of the five gates (and the undumped-log figures the write-ahead-log gate and the metrics reap
/// read) is answered with the hold probe on, and the probe records nothing. The cost per decision is
/// printed. A gate that built a plan, a pressure snapshot or a listing would record a hold here.
#[test]
fn every_slot_decides_an_idle_tick_without_the_shard_lock() {
    use crate::data_node::round_budget::HeavySlot;
    use crate::engine::shard_guard;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 300);
    let options = StorageManagerOptions::default();
    assert!(
        runtime.engine().oldest_dirty_claim(1).is_some(),
        "CONTROL: the fixture must have a dirty claim, so the log gate reads its byte marks"
    );
    // Warm: the first read may scan the log once to learn its last sequence.
    let _ = runtime.undumped_wal_from_counters(1);
    let listings_before = crate::wal::WAL_SEGMENT_LISTINGS.with(|listings| listings.get());
    shard_guard::reset_holds();
    shard_guard::set_hold_probe(true);
    let started = std::time::Instant::now();
    const CALLS: u32 = 10_000;
    for _ in 0..CALLS {
        for slot in HeavySlot::ALL {
            let _ = runtime.slot_gate(1, &options, slot);
        }
        let _ = runtime.undumped_wal_from_counters(1);
    }
    let per_tick_ns = started.elapsed().as_nanos() / u128::from(CALLS);
    shard_guard::set_hold_probe(false);
    let (holds, _) = shard_guard::hold_report();
    assert!(holds.is_empty(), "an idle slot decision took the shard lock: {holds:?}");
    // AN IDLE DECISION LISTS NO LOG SEGMENT. The log gate needs the last sequence, which the
    // writer keeps; listing the segments to read it cost a directory walk and a length per segment
    // on every tick of every shard. Planted fault: reading it through `stats_without_rescan` again
    // lists twice per iteration here.
    let listings = crate::wal::WAL_SEGMENT_LISTINGS.with(|listings| listings.get()) - listings_before;
    assert_eq!(listings, 0, "{CALLS} idle decisions listed the log's segments {listings} times");
    eprintln!("ALL_GATES_IDLE_NS_PER_TICK={per_tick_ns}");
}

/// EVICTION'S PER-RUN CAP HOLDS ON A COUNTER-GATED RUN: with the gauge far over a tiny limit, one run
/// releases at most `eviction_count_limit` buckets.
#[test]
fn a_counter_gated_eviction_run_stays_within_its_count_limit() {
    use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 300);
    let options = StorageManagerOptions {
        index_resident_limit_bytes: 1,
        eviction_count_limit: 3,
        ..StorageManagerOptions::default()
    };
    let mut fresh = ShardRoundState::new(std::time::Instant::now(), period);
    let ran = runtime.run_storage_manager_tick(1, &options, &mut fresh, period);
    let (_, report) = ran
        .iter()
        .find(|(slot, _)| *slot == HeavySlot::Memory)
        .expect("the memory slot did not run over its limit");
    let eviction = report.eviction.as_ref().expect("the memory slot ran no eviction");
    assert!(
        eviction.bucket_index_buckets_released <= 3,
        "one run released {} buckets against a count limit of 3",
        eviction.bucket_index_buckets_released
    );
}

/// THE TICK'S TALLY CHECK READS THE KEPT TABLE AND WALKS NO SHARD once every loaded shard forwards
/// its tally. The check is forced due on every tick here; with the kept table ready it must neither
/// run the all-shard publish (which takes every shard's read guard) nor count one. Planted fault:
/// calling the all-shard publish from the tick again turns the call count red.
#[test]
fn a_ready_kept_table_makes_the_tick_tally_check_walk_no_shard() {
    use crate::data_node::round_budget::ShardRoundState;
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 2_000);
    assert!(
        runtime.engine().block_store().slab_live_stats().is_ready(),
        "CONTROL: the kept table must be ready, or the fallback walk is the right answer",
    );
    let options = StorageManagerOptions::default();
    assert!(
        options.enable_block_gc || options.enable_block_compaction,
        "CONTROL: with both collectors off the tally check never runs",
    );
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let before = runtime.stats().storage_manager_slab_tally_publishes;
    let calls_before = crate::engine::all_shard_publish_calls();
    for _ in 0..20 {
        state.last_slab_tally_publish = None;
        runtime.run_storage_manager_tick(1, &options, &mut state, period);
    }
    assert_eq!(
        crate::engine::all_shard_publish_calls() - calls_before,
        0,
        "the tick ran the all-shard publish with the kept table ready",
    );
    assert_eq!(
        runtime.stats().storage_manager_slab_tally_publishes - before,
        0,
        "the tick counted a publish with the kept table ready",
    );
}

/// What an idle tick costs, and what one republish of the slab tally costs, at `TICK_KEYS` keys
/// (default 300,000). Prints, asserts nothing. `--nocapture --test-threads=1`; run it
/// under `strace -c -f` to count the syscalls an idle tick makes.
#[test]
fn idle_tick_and_tally_publish_cost() {
    use crate::data_node::round_budget::ShardRoundState;
    use crate::engine::shard_guard;
    let keys = std::env::var("TICK_KEYS").ok().and_then(|v| v.parse().ok()).unwrap_or(300_000usize);
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), keys);
    let options = StorageManagerOptions::default();
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let mut settle = 0;
    while settle < 400 && !runtime.run_storage_manager_tick(1, &options, &mut state, period).is_empty() {
        settle += 1;
    }

    shard_guard::reset_holds();
    shard_guard::set_hold_probe(true);
    let started = std::time::Instant::now();
    runtime.engine().publish_block_slab_live_bytes();
    let publish_us = started.elapsed().as_micros();
    shard_guard::set_hold_probe(false);
    let (holds, _) = shard_guard::hold_report();
    let hold_max_ns = holds.iter().map(|hold| hold.max_ns).max().unwrap_or(0);
    let hold_total_ns: u64 = holds.iter().map(|hold| hold.total_ns).sum();

    let before = runtime.stats();
    const TICKS: u32 = 2_000;
    let started = std::time::Instant::now();
    let mut ran_slots = 0usize;
    for _ in 0..TICKS {
        ran_slots += runtime.run_storage_manager_tick(1, &options, &mut state, period).len();
    }
    let tick_ns = started.elapsed().as_nanos() / u128::from(TICKS);
    let after = runtime.stats();
    eprintln!(
        "IDLE_TICK keys={keys} settle_ticks={settle} ns_per_tick={tick_ns} slots_run={ran_slots} \
         publish_wall_us={publish_us} publish_hold_max_ns={hold_max_ns} publish_hold_total_ns={hold_total_ns} \
         tally_publishes={} listing_reads={}",
        after.storage_manager_slab_tally_publishes - before.storage_manager_slab_tally_publishes,
        after.storage_manager_slab_listing_reads - before.storage_manager_slab_listing_reads,
    );
}

/// INDEX COLLECTION HAS NO PERIOD: it runs on the first tick its written log reaches the collector's
/// byte floor, and not before. Below the floor it does not run on a tick where its old period was
/// overdue; once writes carry the log over the floor (measured, not assumed from a record width) it
/// runs on a tick where no period is due. Deciding reads the log's written length and the
/// publication map, never the shard guard. Planted fault: gating index collection on its period
/// again leaves the second tick without an index step.
#[test]
fn index_collection_runs_on_the_first_tick_its_log_reaches_the_floor() {
    use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
    use crate::data_node::runtime_storage::SlotGate;
    use crate::engine::reports::StorageManagerCycleRequest;
    use crate::engine::shard_guard;
    let period = std::time::Duration::from_secs(600);
    let floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 100);
    let options = StorageManagerOptions::default();
    let log = runtime.engine().index_log_store();
    assert!(log.log_len_bytes_unflushed(1) < floor, "CONTROL: the fixture must start below the floor");

    let mut overdue = ShardRoundState::new(std::time::Instant::now() - period * 2, period);
    shard_guard::reset_holds();
    shard_guard::set_hold_probe(true);
    let decided = runtime.slot_gate(1, &options, HeavySlot::IndexGc);
    shard_guard::set_hold_probe(false);
    assert!(shard_guard::hold_report().0.is_empty(), "the index decision took the shard lock");
    assert!(!matches!(decided, SlotGate::Counter(true)), "below the floor the index gate said work");
    let ran = runtime.run_storage_manager_tick(1, &options, &mut overdue, period);
    assert!(
        !ran.iter().any(|(slot, _)| *slot == HeavySlot::IndexGc),
        "below its floor index collection ran on its old period"
    );

    let engine = runtime.engine();
    let mut index = 0usize;
    while log.log_len_bytes_unflushed(1) < floor {
        engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("over-floor-{index:07}"), value: vec![b'i'; 64] },
        });
        index += 1;
        assert!(index < 200_000, "the index log never reached its floor");
    }
    let mut fresh = ShardRoundState::new(std::time::Instant::now(), period);
    let ran = runtime.run_storage_manager_tick(1, &options, &mut fresh, period);
    assert!(
        ran.iter().any(|(slot, _)| *slot == HeavySlot::IndexGc),
        "the index log reached its floor after {index} writes and index collection did not run on a \
         tick no period was due"
    );
}

/// EVERY TICK IS COUNTED AND TIMED AS A WHOLE, an idle one included. The whole-tick figure is the
/// loop's round time (`storage_manager_round_us_*`), and the top-level stage rows tile inside it.
/// Planted fault: counting a tick only when a heavy slot ran reads 0 here on a quiet shard.
#[test]
fn every_tick_is_counted_and_timed_as_a_whole() {
    use crate::data_node::round_budget::ShardRoundState;
    let period = std::time::Duration::from_secs(600);
    let dir = tempfile::tempdir().unwrap();
    let runtime = seeded_runtime(dir.path(), 8);
    let options = StorageManagerOptions::default();
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let before = runtime.stats();
    const TICKS: u64 = 5;
    for _ in 0..TICKS {
        runtime.run_storage_manager_tick(1, &options, &mut state, period);
    }
    let after = runtime.stats();
    assert_eq!(
        after.storage_manager_round_runs - before.storage_manager_round_runs,
        TICKS,
        "every tick is a round of the series, one that found nothing to do included"
    );
    assert!(
        after.storage_manager_round_us_total > before.storage_manager_round_us_total,
        "the ticks took time and the whole-tick figure did not move"
    );
    assert!(after.storage_manager_round_us_max <= after.storage_manager_round_us_total);
    let staged_us: u64 = after
        .storage_manager_stage_timing
        .iter()
        .filter(|(stage, _)| !stage.contains('.'))
        .map(|(_, timing)| timing.total_us)
        .sum();
    assert!(
        staged_us <= after.storage_manager_round_us_total,
        "the top-level stages sum to {staged_us} us against {} us of whole-tick time",
        after.storage_manager_round_us_total
    );
}

/// Measurement harness, not a gate: what a writer waits while the storage tick loop runs beside it
/// and while it does not, on the same seeded shard shape. `--nocapture`, one test thread.
///
/// `LOOP_KEYS` seeds the shard (default 20000), `WL_SECONDS` is each phase's length (default 10) and
/// `WL_TICK_MS` is the loop's tick (default 30, the shipped value). Three phases, each on a freshly
/// seeded shard: `off` (no loop), `on` (the loop started through the supervisor the data server
/// uses) and `off-again`, so a difference that is only the order of the phases shows as `off` and
/// `off-again` disagreeing. The writer is the stall probe's: one string write, then 200 us of rest,
/// so its writes keep dirtying the shard and the loop has real work. One line per phase:
/// `P <phase> writes p50 p99 p999 max` (microseconds per write, a write is charged to the moment it
/// began), then the loop's own whole-tick figures for the `on` phase.
#[test]
fn what_a_writer_waits_with_the_tick_loop_running_and_not() {
    let env = |name: &str, default: usize| {
        std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
    };
    let keys = env("LOOP_KEYS", 20_000);
    let seconds = env("WL_SECONDS", 10) as u64;
    let tick_ms = env("WL_TICK_MS", 30) as u64;
    for (phase, with_loop) in [("off", false), ("on", true), ("off-again", false)] {
        let dir = tempfile::tempdir().unwrap();
        let runtime = seeded_runtime(dir.path(), keys);
        let engine = std::sync::Arc::new(runtime.engine());
        let before = runtime.stats();
        let (stall, ()) = crate::engine::writer_stall_probe::measure_writer_stall_with(&engine, 1, || {
            let scheduler = with_loop.then(|| {
                runtime.start_storage_manager_tick_scheduler_for_all_shards(
                    std::time::Duration::from_millis(tick_ms),
                    std::time::Duration::from_secs(600),
                    StorageManagerOptions::default(),
                )
            });
            std::thread::sleep(std::time::Duration::from_secs(seconds));
            if let Some(scheduler) = scheduler {
                scheduler.stop();
            }
        });
        let all = stall.window_stalls(&[("all".to_string(), 0, stall.round_us as u64)]);
        let all = &all[0];
        let mut waits: Vec<u128> = stall
            .samples
            .iter()
            .filter(|s| s.started_us >= stall.round_start_us && s.started_us < stall.round_start_us + stall.round_us)
            .map(|s| s.wait_us)
            .collect();
        waits.sort_unstable();
        eprintln!(
            "P {phase:<10} keys={keys} tick_ms={tick_ms} writes={:<8} p50={:>6} us p99={:>7} us p999={:>8} us max={:>9} us",
            all.writes,
            all.p50_us,
            all.p99_us,
            crate::engine::writer_stall_probe::percentile_us(&waits, 999),
            all.max_wait_us
        );
        let after = runtime.stats();
        eprintln!(
            "      {phase:<10} loop whole-tick runs={} total={} us max={} us",
            after.storage_manager_round_runs.saturating_sub(before.storage_manager_round_runs),
            after.storage_manager_round_us_total.saturating_sub(before.storage_manager_round_us_total),
            after.storage_manager_round_us_max
        );
    }
}
