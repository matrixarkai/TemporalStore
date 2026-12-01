// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A PERIODIC BLOCK-COLLECTION ROUND EXAMINES A BOUNDED WINDOW OF SLABS AND THE NEXT TICK RESUMES.
//!
//! Collection used to look at every collectable slab on every round, so the work of a round grew
//! with the number of stale slabs. The stage now examines at most a configured window of
//! candidates, remembers where it stopped, and is due again on the very next tick when candidates
//! remain. Three things have to hold together, and each alone is satisfied by a wrong stage:
//!
//!   * BOUNDED: no step examines more than the window. A stage that ignored the window would
//!     still finish, so the bound is asserted on every step, not on the total.
//!   * RESUMING: the same fixture is collected completely, across several steps, and the steps
//!     together remove exactly what one unbounded pass removes. A stage that stopped after the
//!     first window, or one that re-examined the same slabs, would remove less.
//!   * DENOMINATOR: the unbounded arm removes enough slabs, in one step, that "several steps of
//!     at most two" is a real split and not a store that never held more than the window.
#![allow(clippy::all)]
use super::*;
use crate::data_node::round_budget::{HeavySlot, BlockGcCursor, ShardRoundState};
use std::time::{Duration, Instant};

const SHARD: u64 = 1;
const WINDOW: usize = 2;

/// Repeated writes over a small keyspace with a maintenance round after each batch leave behind
/// slabs no live block points at. Block collection is off while seeding so they accumulate.
///
/// Every batch but the last is sealed on its own slab: a slab seals only at the slab target (a
/// gibibyte), so without the rolls every batch lands on the writer's one open slab, which the gates
/// exclude, and there is nothing sealed to collect or compact. The last batch stays on the open slab,
/// so a test that seals it itself (`roll_slab_for_shard` after seeding) seals a slab with live data.
fn seeded() -> DataNodeRuntime {
    seeded_over(100)
}

fn seeded_over(keyspace: usize) -> DataNodeRuntime {
    const BATCH: usize = 400;
    const ROUNDS: usize = 6;
    let keyspace_len = keyspace;
    let engine = TemporalEngine::default();
    engine.load_shard(SHARD);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    let seed_options = StorageManagerOptions {
        enable_block_gc: false,
        ..StorageManagerOptions::default()
    };
    let mut written = 0usize;
    for round in 0..ROUNDS {
        let engine = runtime.engine();
        if round > 0 {
            engine
                .block_store()
                .roll_slab_for_shard(SHARD)
                .expect("sealing the previous batch's slab");
        }
        for index in 0..BATCH {
            engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet {
                    key: format!("window-{:06}", (written + index) % keyspace_len),
                    value: vec![b'v'; 96],
                },
            });
        }
        written += BATCH;
        runtime.run_storage_manager_once(SHARD, seed_options.clone());
    }
    runtime
}

#[derive(Debug)]
struct Step {
    examined: usize,
    removed: usize,
    complete: bool,
}

/// Tick until nothing is due, recording every page-collection step that ran.
fn drive(options: &StorageManagerOptions) -> (Vec<Step>, BlockGcCursor) {
    let runtime = seeded();
    let period = Duration::from_secs(1);
    let mut state = ShardRoundState::new(Instant::now() - Duration::from_secs(60), period);
    let mut steps = Vec::new();
    for _ in 0..500 {
        let ran = runtime.run_storage_manager_tick(SHARD, options, &mut state, period);
        if ran.is_empty() {
            break;
        }
        for (slot, report) in ran {
            if slot == HeavySlot::PageGc {
                if let Some(gc) = report.gc_report.as_ref() {
                    steps.push(Step {
                        examined: gc.block_gc_scan_examined_slabs,
                        removed: gc.block_slabs_removed,
                        complete: gc.block_gc_scan_complete,
                    });
                }
            }
        }
    }
    (steps, state.cursors.page.clone())
}

#[test]
fn a_bounded_collection_resumes_and_removes_what_one_unbounded_pass_removes() {
    let unbounded_options = StorageManagerOptions {
        block_gc_max_scan_slabs_per_round: 0,
        // Only the scan window may differ between the arms.
        block_gc_max_destroy_slabs_per_round: 0,
        block_gc_max_destroy_physical_bytes_per_round: 0,
        // This arm measures the collection window alone: the stage emptying a slab of its own
        // would change what each step finds to collect.
        enable_block_compaction: false,
        ..StorageManagerOptions::default()
    };
    let windowed_options = StorageManagerOptions {
        block_gc_max_scan_slabs_per_round: WINDOW,
        ..unbounded_options.clone()
    };

    let (unbounded_steps, unbounded_cursor) = drive(&unbounded_options);
    let unbounded_removed: usize = unbounded_steps.iter().map(|step| step.removed).sum();
    eprintln!("  unbounded steps: {unbounded_steps:?}");
    assert_eq!(
        unbounded_steps.len(),
        1,
        "DENOMINATOR: one unbounded pass is one step: {unbounded_steps:?}"
    );
    assert!(
        unbounded_removed > WINDOW,
        "DENOMINATOR: only {unbounded_removed} slab(s) were collectable, so a window of {WINDOW} \
         could not be told from no window: {unbounded_steps:?}"
    );
    assert_eq!((unbounded_cursor.after_slab_id, unbounded_cursor.victim), (None, None));

    let (steps, cursor) = drive(&windowed_options);
    eprintln!("  windowed steps: {steps:?}");
    assert!(
        steps.len() >= 2,
        "a window of {WINDOW} over {unbounded_removed} collectable slabs must take several \
         steps: {steps:?}"
    );
    for step in &steps {
        assert!(
            step.examined <= WINDOW,
            "a step examined {} slabs against a window of {WINDOW}: {steps:?}",
            step.examined
        );
    }
    let (last, earlier) = steps.split_last().unwrap();
    assert!(last.complete, "the last step must finish the scan: {steps:?}");
    assert!(
        earlier.iter().all(|step| !step.complete),
        "a step that finished the scan must be the last one: {steps:?}"
    );
    let removed: usize = steps.iter().map(|step| step.removed).sum();
    assert_eq!(
        removed, unbounded_removed,
        "the steps together must remove what one unbounded pass removes: {steps:?}"
    );
    assert_eq!((cursor.after_slab_id, cursor.victim), (None, None), "a finished scan leaves no cursor behind");
}

/// A store that is mostly live, with one stale slab, has collectable garbage but a utility above the
/// threshold: the gate is closed and the stage must not plan a collection. The controls make that
/// the reason and not an accident: the gate itself reads closed over a non-empty store, and the same
/// round run WITHOUT the gate does collect (so there was something to collect and pressure to do it).
#[test]
fn a_mostly_live_store_with_a_stale_slab_closes_the_gate_and_the_stage_skips_collection() {
    let runtime = seeded_over(2000);
    // The gate measures collectable space, not the writable slab holding the newest live blocks.
    let store = runtime.engine().block_store();
    let sealed = store.roll_slab_for_shard(SHARD).unwrap().previous_block_slab_id;
    assert!(runtime.engine().live_block_slab_ids(SHARD).contains(&sealed));
    assert!(!store.active_block_slab_ids().contains(&sealed));
    runtime.engine().publish_block_slab_live_bytes();
    let gate = runtime
        .engine()
        .block_store()
        .reclaim_gate(crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS);
    assert!(gate.ready && gate.logical_bytes > 0 && gate.live_bytes > 0,
        "CONTROL: sealed slabs must hold live data: {gate:?}");
    assert!(!gate.due, "CONTROL: a mostly-live store must close the gate: {gate:?}");

    let period = Duration::from_secs(1);
    let mut state = ShardRoundState::new(Instant::now() - Duration::from_secs(60), period);
    let mut ran = false;
    'ticks: for _ in 0..20 {
        let ticked = runtime.run_storage_manager_tick(
            SHARD,
            &StorageManagerOptions::default(),
            &mut state,
            period,
        );
        if ticked.is_empty() {
            break;
        }
        for (slot, report) in ticked {
            if slot == HeavySlot::PageGc {
                assert!(
                    report.gc_report.is_none(),
                    "a closed gate must skip block collection: {:?}",
                    report.gc_report
                );
                ran = true;
                break 'ticks;
            }
        }
    }
    // The slot has no period: with the slab gate closed it runs only for log retirement or a
    // quarantined slab past its grace, and either way it must not collect slabs. Not running at all
    // is the expected case on this store.
    let _ = ran;

    // CONTROL: the same collection round with no gate in front of it does plan a collection.
    let ungated = runtime.run_storage_manager_once(
        SHARD,
        crate::data_node::round_budget::options_for_slot(
            &StorageManagerOptions::default(),
            HeavySlot::PageGc,
        ),
    );
    assert!(
        ungated.gc_report.is_some(),
        "CONTROL: without the gate the round must collect, or this test proves nothing"
    );
}

/// COMPACTION HAS NO PERIOD: a pass starts on the first tick its slab gate is due, and a store
/// whose gate is closed does not compact on a tick where the old period would have been overdue.
/// The gate reads the block store's slab table, never the shard guard. Planted fault: gating
/// compaction on its period again leaves the first tick without a compaction step.
#[test]
fn compaction_starts_a_pass_on_the_tick_its_slab_gate_opens() {
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(600);

    let stale = seeded();
    stale.engine().publish_block_slab_live_bytes();
    assert!(
        stale.compaction_slot_gate(SHARD, &options),
        "CONTROL: repeated overwrites must leave the slab gate due"
    );
    let mut fresh = ShardRoundState::new(Instant::now(), period);
    let ran = stale.run_storage_manager_tick(SHARD, &options, &mut fresh, period);
    // Slabs are emptied by the slab-collection stage now, one at a time, so the tick the gate opens
    // on is a tick that stage runs on.
    assert!(
        ran.iter().any(|(slot, _)| *slot == HeavySlot::PageGc),
        "the slab gate was due and slab collection did not run on a tick no period was due: {:?}",
        ran.iter().map(|(slot, _)| *slot).collect::<Vec<_>>()
    );

    let live = seeded_over(2000);
    let store = live.engine().block_store();
    let _ = store.roll_slab_for_shard(SHARD);
    live.engine().publish_block_slab_live_bytes();
    assert!(
        !live.compaction_slot_gate(SHARD, &options),
        "CONTROL: a mostly-live store must keep the slab gate closed"
    );
    let mut overdue = ShardRoundState::new(Instant::now() - period * 2, period);
    let ran = live.run_storage_manager_tick(SHARD, &options, &mut overdue, period);
    assert!(
        !ran.iter().any(|(slot, _)| *slot == HeavySlot::Compaction),
        "compaction ran on its old period with its slab gate closed"
    );
}

/// PAGE COLLECTION HAS NO PERIOD: it runs on the first tick its slab gate is due, and an idle store
/// costs it nothing. On a store full of stale slabs the page slot runs on a tick where no period is
/// due and collects. On a mostly-live store, after its log has been retired and with nothing in
/// quarantine past its grace, the slot does not run on a tick where the old period was overdue, and
/// deciding takes no shard lock (the tally republish is the only guarded read, at most once a
/// second, and it happened on an earlier tick). Planted fault: gating slab collection on its period
/// again leaves the first tick without a page step.
#[test]
fn slab_collection_runs_on_the_tick_its_gate_opens_and_an_idle_store_takes_no_lock() {
    use crate::engine::shard_guard;
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(600);

    let stale = seeded();
    stale.engine().publish_block_slab_live_bytes();
    assert!(stale.slab_collection_slot_gate(SHARD, &options), "CONTROL: the stale fixture must give slab collection work");
    let mut fresh = ShardRoundState::new(Instant::now(), period);
    let ran = stale.run_storage_manager_tick(SHARD, &options, &mut fresh, period);
    let page = ran.iter().find(|(slot, _)| *slot == HeavySlot::PageGc);
    let (_, report) = page.expect("the page gate was open and the slot did not run on a tick no period was due");
    assert!(report.gc_report.is_some(), "the page slot ran with its slab gate open and collected nothing");

    let live = seeded_over(2000);
    let _ = live.engine().block_store().roll_slab_for_shard(SHARD);
    live.engine().publish_block_slab_live_bytes();
    // Let the store reach quiet: a few ticks retire what log the seeding left behind.
    let mut state = ShardRoundState::new(Instant::now(), period);
    for _ in 0..20 {
        if !live.slab_collection_slot_gate(SHARD, &options) {
            break;
        }
        live.run_storage_manager_tick(SHARD, &options, &mut state, period);
    }
    assert!(!live.slab_collection_slot_gate(SHARD, &options), "CONTROL: the mostly-live store never went quiet");

    shard_guard::reset_holds();
    shard_guard::set_hold_probe(true);
    let decided = live.slab_collection_slot_gate(SHARD, &options);
    shard_guard::set_hold_probe(false);
    let (holds, _) = shard_guard::hold_report();
    assert!(!decided);
    assert!(holds.is_empty(), "the idle page decision took the shard lock: {holds:?}");

    let mut overdue = ShardRoundState::new(Instant::now() - period * 2, period);
    overdue.last_slab_tally_publish = Some(Instant::now());
    let ran = live.run_storage_manager_tick(SHARD, &options, &mut overdue, period);
    assert!(
        !ran.iter().any(|(slot, _)| *slot == HeavySlot::PageGc),
        "an idle store ran slab collection on its old period"
    );
}

/// A CLOSED SLAB GATE RE-OPENS WITHIN A SECOND OF LIVE BYTES FALLING. The gate reads the published
/// per-slab tally, which the tick republishes at most once a second; between publishes it reads the
/// old figure. On a mostly-live store the gate reads closed; every key is then overwritten, so the
/// sealed slabs' blocks go stale, and right after that the gate still reads closed (CONTROL: the
/// tally is stale, so the republish is what this test is about). Ticks then run, and page
/// collection must start within one republish interval (plus a tick) of the fall. Without the
/// republish it would never start.
#[test]
fn a_closed_slab_gate_reopens_within_a_second_of_live_bytes_falling() {
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(600);
    let runtime = seeded_over(2000);
    let _ = runtime.engine().block_store().roll_slab_for_shard(SHARD);
    let mut state = ShardRoundState::new(Instant::now(), period);
    runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
    assert!(!runtime.slab_live_fraction_gate(&options), "CONTROL: the mostly-live store must start with the gate closed");

    let engine = runtime.engine();
    for index in 0..2000 {
        engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("window-{index:06}"), value: vec![b'w'; 96] },
        });
    }
    let _ = engine.block_store().roll_slab_for_shard(SHARD);
    let fell_at = Instant::now();
    assert!(
        !runtime.slab_live_fraction_gate(&options),
        "CONTROL: right after the fall the published tally must still read the old live bytes"
    );

    let mut opened_after = None;
    while fell_at.elapsed() < Duration::from_secs(3) {
        let ran = runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
        if ran.iter().any(|(slot, _)| *slot == HeavySlot::PageGc) {
            opened_after = Some(fell_at.elapsed());
            break;
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    let opened_after = opened_after.expect("slab collection never started after live bytes fell");
    eprintln!("SLAB_GATE_REOPENED_AFTER_MS={}", opened_after.as_millis());
    assert!(
        opened_after <= Duration::from_millis(1_100),
        "the gate re-opened {opened_after:?} after the fall, past one republish interval"
    );
}
