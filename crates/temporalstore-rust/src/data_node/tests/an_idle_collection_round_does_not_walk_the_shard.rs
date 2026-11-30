// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A COLLECTION ROUND WITH NOTHING TO COLLECT DOES NO WHOLE-SHARD WORK, AND A WRONG TALLY NEVER
//! COSTS A LIVE SLAB.
//!
//! Collection used to build the set of live slab ids by walking every index entry of every loaded
//! shard on every round, whether or not any slab was a candidate. The store keeps a per-slab tally
//! of live blocks as it goes, so when that tally accounts for every slab collection could remove,
//! the answer is a map read. Three arms, because each guards a different way to be wrong:
//!
//!   * IDLE: every slab is live or current. No walk may happen, and nothing may be removed.
//!   * COLLECTABLE: a slab loses its last live block. A confirmation MUST happen (the tally only
//!     says a slab looks dead; looking for it in the buckets confirms it) and the slab MUST be
//!     removed. Without this arm, an implementation that never collects would pass the first one.
//!   * WRONG TALLY: the tally is made to forget a slab that still holds live blocks. The slab
//!     looks collectable, so the confirmation must run, find a bucket pointing at it, and keep it.
//!     This is the arm an implementation that trusts the tally to destroy would fail, and it is the
//!     one that loses data when it does.
//!
//! The confirmation looks for only the candidate slabs, a slice of buckets per hold, so neither
//! collecting arm takes the whole-shard walk either: `walks` stays 0 and `confirmations` is 1.
//!
//! The same idle round also builds no lifecycle plan (a second survey of the whole shard, now
//! opt-in through the request) and asks the allocator for no trim (a walk of its free lists,
//! now only after a round that released something). The controls are the arms that DO collect
//! or DO ask for the plan: they must show one of each, or "zero" would only mean "never".
//!
//! Each arm first asserts the tally was derived, so none of them can pass by taking the fallback
//! walk for a reason unrelated to what it is about.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;

fn runtime_with_slabs(slabs: usize, keys_per_slab: usize) -> (DataNodeRuntime, u64, u64) {
    let engine = TemporalEngine::default();
    engine.load_shard(SHARD);
    let mut sealed = Vec::with_capacity(slabs);
    let mut retain_from = 0;
    for slab in 0..slabs {
        for key in 0..keys_per_slab {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet {
                    key: format!("slab{slab}-key{key:04}"),
                    value: vec![b'v'; 96],
                },
            });
            assert!(response.status.ok);
        }
        let rolled = engine.block_store().roll_slab_for_shard(SHARD).unwrap();
        assert!(!engine.block_store().active_block_slab_ids().contains(&rolled.previous_block_slab_id));
        assert!(rolled.previous_block_slab_id < rolled.new_block_slab_id);
        sealed.push(rolled.previous_block_slab_id);
        retain_from = rolled.new_block_slab_id;
    }
    assert_eq!(engine.live_block_slab_ids(SHARD), sealed);
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    );
    (runtime, sealed[0], retain_from)
}

/// What one collection round cost on THIS thread, so the counters belong to it.
struct Round {
    walks: u64,
    confirmations: u64,
    plans: u64,
    trims: u64,
    response: crate::data_node::GcResponse,
}

fn collect(runtime: &DataNodeRuntime, retain_from: u64) -> Round {
    collect_with(runtime, retain_from, false)
}

fn collect_with(runtime: &DataNodeRuntime, retain_from: u64, include_lifecycle_plan: bool) -> Round {
    let walks = crate::data_node::task_execution::gc_live_set_walks();
    let confirmations = crate::engine::slab_confirm_passes_on_this_thread();
    let plans = crate::data_node::task_execution::gc_lifecycle_plans();
    let trims = crate::data_node::task_execution::gc_heap_trims();
    let response = crate::data_node::task_execution::run_gc_inner(
        &runtime.inner,
        GcRequest {
            shard_id: SHARD,
            retain_wal_from_sequence: None,
            retain_index_log_from_sequence: None,
            retain_block_slabs_from_id: Some(retain_from),
            block_gc_delayed_destroy: false,
            // The loop's setting: only the cache entries of slabs actually removed. The default drops
            // the whole shard's cache, which would make an idle round release memory by itself.
            block_gc_invalidate_removed_slabs_only: true,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan,
        },
    );
    assert!(response.status.ok, "{:?}", response.status);
    Round {
        walks: crate::data_node::task_execution::gc_live_set_walks() - walks,
        confirmations: crate::engine::slab_confirm_passes_on_this_thread() - confirmations,
        plans: crate::data_node::task_execution::gc_lifecycle_plans() - plans,
        trims: crate::data_node::task_execution::gc_heap_trims() - trims,
        response,
    }
}

fn assert_tally_derived(runtime: &DataNodeRuntime) {
    assert!(
        runtime.engine().block_slab_live_tallies(SHARD).is_some(),
        "the tally was never derived, so this arm would take the fallback walk for the wrong reason"
    );
}

#[test]
fn an_idle_collection_round_does_not_walk_the_shard() {
    let (runtime, _, retain_from) = runtime_with_slabs(3, 40);
    assert_tally_derived(&runtime);
    let round = collect(&runtime, retain_from);
    assert_eq!(round.walks, 0, "a round with nothing collectable walked every shard's index");
    assert_eq!(round.confirmations, 0, "a round with nothing collectable confirmed candidates");
    assert_eq!(round.plans, 0, "an idle round built a lifecycle plan nobody asked for");
    assert!(round.response.lifecycle_plan.is_none());
    assert_eq!(round.trims, 0, "an idle round asked the allocator for a trim");
    assert_eq!(round.response.block_slabs_removed, 0);
    assert!(
        round.response.block_slabs_retained_live >= 3,
        "the live slabs were not reported as retained: {}",
        round.response.block_slabs_retained_live
    );
}

#[test]
fn a_slab_that_lost_its_last_live_block_is_still_collected() {
    let (runtime, first_slab, retain_from) = runtime_with_slabs(3, 40);
    assert_tally_derived(&runtime);
    // Rewrite every key in the first slab, so nothing points into it any more.
    for key in 0..40 {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet {
                key: format!("slab0-key{key:04}"),
                value: vec![b'w'; 96],
            },
        });
        assert!(response.status.ok);
    }
    assert!(!runtime.engine().live_block_slab_ids(SHARD).contains(&first_slab));
    assert!(runtime.engine().block_store().slab_ids().unwrap().contains(&first_slab));
    let round = collect(&runtime, retain_from);
    assert_eq!(round.confirmations, 1, "a collectable slab was removed without being confirmed");
    assert_eq!(round.walks, 0, "the confirmation fell back to walking every shard");
    assert!(
        round.response.block_slabs_removed >= 1,
        "control: a slab with no live block was not collected, so the idle arm proves nothing"
    );
    assert_eq!(round.plans, 0);
    assert!(!runtime.engine().block_store().slab_ids().unwrap().contains(&first_slab));
}

/// Removing a slab deletes a file and frees no heap, so the round runs no trim and notes nothing
/// for the trimmer either.
#[test]
fn a_round_that_only_removed_a_slab_notes_no_heap_and_runs_no_trim() {
    let (runtime, first_slab, retain_from) = runtime_with_slabs(3, 40);
    for key in 0..40 {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("slab0-key{key:04}"), value: vec![b'w'; 96] },
        });
        assert!(response.status.ok);
    }
    let inline_trims = crate::memory_trim::trims_on_this_thread();
    let round = collect(&runtime, retain_from);
    assert!(
        round.response.block_slabs_removed >= 1,
        "control: the dead slab was not collected, so the round removed nothing to judge",
    );
    assert!(!runtime.engine().block_store().slab_ids().unwrap().contains(&first_slab));
    assert_eq!(
        crate::memory_trim::trims_on_this_thread() - inline_trims,
        0,
        "the collecting thread ran the heap trim itself",
    );
    assert_eq!(round.trims, 0, "a round that only removed a slab file noted heap for a trim");
}

/// A round that frees heap -- here the whole shard's cache, dropped by the default invalidation --
/// notes it for the trimmer and runs no trim itself, and the trimmer thread then runs one. The
/// second half is the control: without it, "no trim on this thread" could mean no trim at all.
#[test]
fn a_round_that_frees_heap_leaves_the_trim_to_the_trimmer_thread() {
    let (runtime, _, retain_from) = runtime_with_slabs(3, 40);
    for slab in 0..3 {
        for key in 0..40 {
            let response = runtime.engine().execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringGet { key: format!("slab{slab}-key{key:04}") },
            });
            assert!(response.status.ok);
        }
    }
    let cached = runtime.engine().cache().stats().memory_bytes;
    assert!(cached > 0, "control: reading every key cached nothing, so the round frees no heap");
    // A threshold of one byte, so whatever this round frees is enough for a trim.
    std::env::set_var("TS_MALLOC_TRIM_BYTES", "1");
    let inline_trims = crate::memory_trim::trims_on_this_thread();
    let background_trims = crate::memory_trim::background_trims_done();
    let trims_asked = crate::data_node::task_execution::gc_heap_trims();
    let response = crate::data_node::task_execution::run_gc_inner(
        &runtime.inner,
        GcRequest {
            shard_id: SHARD,
            retain_wal_from_sequence: None,
            retain_index_log_from_sequence: None,
            retain_block_slabs_from_id: Some(retain_from),
            block_gc_delayed_destroy: false,
            // The default: drop the whole shard's cache, which is heap this round frees.
            block_gc_invalidate_removed_slabs_only: false,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
    );
    assert!(response.status.ok, "{:?}", response.status);
    assert!(response.cache_entries_removed > 0, "control: the round dropped no cache entries");
    assert_eq!(
        crate::memory_trim::trims_on_this_thread() - inline_trims,
        0,
        "the collecting thread ran the heap trim itself instead of leaving it to the trimmer",
    );
    assert_eq!(
        crate::data_node::task_execution::gc_heap_trims() - trims_asked,
        1,
        "a round that freed {cached} bytes of cache noted nothing for the trimmer",
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while crate::memory_trim::background_trims_done() == background_trims {
        assert!(
            std::time::Instant::now() < deadline,
            "control: the noted heap never produced a trim on the trimmer thread",
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    std::env::remove_var("TS_MALLOC_TRIM_BYTES");
}

/// Removing a slab does not go looking for its cache entries. They are keyed by the slab's block
/// addresses, nothing addresses a removed slab, and finding them was a scan of every cache key per
/// removed slab. The arm caches the first slab's blocks, makes the slab dead, collects it, and
/// requires the entries to be still there (the scan is the only thing that would drop them) while
/// every read answers with the new value.
#[test]
fn a_removed_slab_is_collected_without_scanning_the_cache_for_its_entries() {
    let (runtime, first_slab, retain_from) = runtime_with_slabs(3, 40);
    assert_tally_derived(&runtime);
    for key in 0..40 {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: format!("slab0-key{key:04}") },
        });
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![b'v'; 96]) });
    }
    let segment = format!("segment-{first_slab:020}");
    let cached_in_slab = |runtime: &DataNodeRuntime| {
        runtime
            .engine()
            .cache()
            .keys_for_shard_matching(SHARD, |key| {
                key.namespace == "page" && key.record_key.as_ref() == segment
            })
            .len()
    };
    let cached_before = cached_in_slab(&runtime);
    assert!(
        cached_before > 0,
        "control: reading the first slab cached none of its blocks, so this arm proves nothing"
    );
    for key in 0..40 {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet {
                key: format!("slab0-key{key:04}"),
                value: vec![b'w'; 96],
            },
        });
        assert!(response.status.ok);
    }
    let round = collect(&runtime, retain_from);
    assert!(
        round.response.block_slabs_removed >= 1,
        "control: the dead slab was not collected, so its entries were never at risk"
    );
    assert!(!runtime.engine().block_store().slab_ids().unwrap().contains(&first_slab));
    assert_eq!(
        cached_in_slab(&runtime),
        cached_before,
        "the collection scanned the cache for the removed slab's entries"
    );
    for key in 0..40 {
        let response = runtime.engine().execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: format!("slab0-key{key:04}") },
        });
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![b'w'; 96]) });
    }
}

#[test]
fn a_tally_that_forgot_a_live_slab_costs_a_walk_and_not_the_slab() {
    let (runtime, first_slab, retain_from) = runtime_with_slabs(3, 40);
    assert_tally_derived(&runtime);
    assert!(runtime.engine().live_block_slab_ids(SHARD).contains(&first_slab));
    runtime.engine().forget_tally_slab_for_test(SHARD, first_slab);
    assert!(
        !runtime
            .engine()
            .live_block_slab_ids_from_tally()
            .unwrap()
            .contains(&first_slab),
        "the tally still names the first slab, so this arm is not testing a wrong tally"
    );
    let disagreements = crate::engine::slab_confirm_disagreements();
    let round = collect(&runtime, retain_from);
    assert_eq!(round.confirmations, 1, "a slab the tally did not name was not confirmed");
    assert_eq!(round.walks, 0, "the confirmation fell back to walking every shard");
    assert!(
        crate::engine::slab_confirm_disagreements() > disagreements,
        "the bucket that still points at the forgotten slab was not counted as a disagreement"
    );
    assert_eq!(
        round.response.block_slabs_removed, 0,
        "a live slab was destroyed on the tally's word"
    );
    assert!(runtime.engine().block_store().slab_ids().unwrap().contains(&first_slab));
    assert_eq!(
        runtime.engine().execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: "slab0-key0000".to_string() },
        }).response,
        CommandResponse::Bytes { value: Some(vec![b'v'; 96]) }
    );
}

/// The plan is still available to a caller that asks for it, and then it is built exactly once.
/// This is the control for the zero above: without it, "no plan" could mean the plan is gone.
#[test]
fn the_lifecycle_plan_is_built_once_when_the_request_asks_for_it() {
    let (runtime, _, retain_from) = runtime_with_slabs(3, 40);
    assert_tally_derived(&runtime);
    let round = collect_with(&runtime, retain_from, true);
    assert_eq!(round.plans, 1);
    assert!(round.response.lifecycle_plan.is_some());
}

/// WHEN THE BUCKET-SLICE CONFIRMATION STEPS ASIDE, A SLAB'S LIVENESS IS ASKED OF ITS OWNER, NOT OF
/// EVERY SHARD.
///
/// Two shards are loaded. Shard 1 empties one of its slabs; shard 2 holds many keys in slabs of
/// its own. The round must remove the empty slab, walk exactly one shard's index to confirm it
/// (shard 1's, the owner), and keep every slab of shard 2. The control arm runs the same round
/// with shard 2's slab the empty one, so "one shard walked" cannot mean "always shard 1".
fn two_shard_round(empty_shard: u64) {
    const OTHER: u64 = 2;
    let (runtime, first_slab_of_one, _) = runtime_with_slabs(3, 40);
    let engine = runtime.engine();
    engine.load_shard(OTHER);
    let mut other_sealed = Vec::new();
    for slab in 0..3 {
        for key in 0..40 {
            assert!(engine.execute(ExecuteRequest {
                shard_id: OTHER,
                command: Command::StringSet {
                    key: format!("other{slab}-key{key:04}"),
                    value: vec![b'o'; 96],
                },
            }).status.ok);
        }
        other_sealed.push(engine.block_store().roll_slab_for_shard(OTHER).unwrap().previous_block_slab_id);
    }
    let retain_from = engine.block_store().slab_ids().unwrap().into_iter().max().unwrap() + 1;
    for shard in [SHARD, OTHER] {
        assert!(engine.block_slab_live_tallies(shard).is_some(), "shard {shard}: tally not derived");
    }
    let (emptied, prefix, fill) = if empty_shard == SHARD {
        (first_slab_of_one, "slab0", b'w')
    } else {
        (other_sealed[0], "other0", b'p')
    };
    let descriptors = engine
        .block_store()
        .checkpoint_slab_descriptors(&std::iter::once(emptied).collect());
    assert_eq!(
        descriptors.get(&emptied).and_then(|slab| slab.owner_shard_id),
        Some(empty_shard),
        "the emptied slab has no recorded owner, so this arm would take the every-shard walk"
    );
    for key in 0..40 {
        assert!(engine.execute(ExecuteRequest {
            shard_id: empty_shard,
            command: Command::StringSet { key: format!("{prefix}-key{key:04}"), value: vec![fill; 96] },
        }).status.ok);
    }
    let walks = crate::data_node::task_execution::gc_live_set_walks();
    let shards_walked = crate::data_node::task_execution::gc_shards_walked();
    // The bucket-slice confirmation answers this round on its own when it can; this guard is for
    // the walk behind it, which runs when the confirmation steps aside.
    let round = crate::data_node::task_execution::with_sliced_confirm_skipped(|| collect(&runtime, retain_from));
    assert_eq!(crate::data_node::task_execution::gc_live_set_walks() - walks, 1);
    assert_eq!(
        crate::data_node::task_execution::gc_shards_walked() - shards_walked,
        1,
        "confirming a slab owned by shard {empty_shard} walked more than its owner's index"
    );
    assert!(round.response.block_slabs_removed >= 1, "control: the emptied slab was not collected");
    let on_disk = engine.block_store().slab_ids().unwrap();
    assert!(!on_disk.contains(&emptied));
    for (shard, key, fill) in [(SHARD, "slab1-key0000", b'v'), (OTHER, "other1-key0000", b'o')] {
        assert_eq!(
            engine.execute(ExecuteRequest {
                shard_id: shard,
                command: Command::StringGet { key: key.to_string() },
            }).response,
            CommandResponse::Bytes { value: Some(vec![fill; 96]) },
            "shard {shard} lost a live value"
        );
    }
}

#[test]
fn confirming_a_slab_walks_only_the_shard_that_owns_it() {
    two_shard_round(SHARD);
}

#[test]
fn confirming_a_slab_of_the_second_shard_walks_only_the_second_shard() {
    two_shard_round(2);
}
