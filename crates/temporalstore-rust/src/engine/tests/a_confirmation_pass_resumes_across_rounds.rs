// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DEAD-SLAB CONFIRMATION PASS IS SPREAD OVER ROUNDS AND RESUMES WHERE IT STOPPED.
//!
//! Collection and the purge confirm the slabs the tally calls dead by looking for them in every
//! bucket. A round now visits at most a budget of buckets and the next round of the same purpose
//! resumes from its cursor. What these tests hold it to:
//!
//!   1. A pass spread over one-bucket rounds visits every bucket once and names exactly what one
//!      unbounded call names; no round visits more than its budget.
//!   2. A round whose pass is unfinished names nothing dead.
//!   3. An unfinished purge pass neither destroys nor restores a quarantined slab; once it
//!      finishes the dead slabs are destroyed.
//!   4. Reopen after a purge driven by one-bucket rounds, 14 times: every key reads back.
//!
//! Planted faults (each turns a test red): treat a pending purge round as finished; restart the
//! cursor every round; ignore the round budget.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;
use std::collections::BTreeSet;

const KEYS: u64 = 600;

fn open(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn must(engine: &TemporalEngine, command: Command) {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
}

/// Every key written in one slab, then overwritten in the next: the first slab is dead.
fn populated(root: &std::path::Path) -> TemporalEngine {
    let engine = open(root);
    for i in 0..KEYS {
        must(&engine, Command::StringSet { key: format!("r-{i}"), value: vec![1; 96] });
    }
    engine.block_store().roll_slab().unwrap();
    for i in 0..KEYS {
        must(&engine, Command::StringSet { key: format!("r-{i}"), value: vec![2; 96] });
    }
    engine.block_store().roll_slab().unwrap();
    engine
}

fn candidates_of(engine: &TemporalEngine, tally: &BTreeSet<u64>) -> BTreeSet<u64> {
    let active = engine.block_store().active_block_slab_ids();
    engine
        .block_store()
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|id| !active.contains(id) && !tally.contains(id))
        .collect()
}

fn tally_of(engine: &TemporalEngine) -> BTreeSet<u64> {
    engine.live_block_slab_ids_from_tally().unwrap().into_iter().collect()
}

#[test]
fn a_pass_spread_over_one_bucket_rounds_names_what_one_call_names() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let candidates = candidates_of(&engine, &tally_of(&engine));
    assert!(!candidates.is_empty(), "the fixture left no candidate");
    let whole = engine
        .confirm_dead_slabs_in_bucket_slices(&candidates, usize::MAX)
        .expect("one call");
    assert!(whole.buckets_visited >= 2, "one bucket cannot show a round boundary: {whole:?}");
    assert!(!whole.dead.is_empty(), "nothing dead, so the comparison proves nothing: {whole:?}");

    let mut rounds = 0u64;
    let mut visited_before = 0u64;
    let done = loop {
        rounds += 1;
        assert!(
            rounds <= whole.buckets_visited + 2,
            "the pass did not finish in {} rounds over {} buckets: it is not resuming",
            rounds,
            whole.buckets_visited
        );
        match engine
            .advance_slab_confirmation(ConfirmPurpose::Collect, &candidates, 1)
            .expect("pass")
        {
            ConfirmStep::Pending => {
                let (_, visited) = engine
                    .slab_confirm_pass_progress(ConfirmPurpose::Collect)
                    .expect("a pending pass is kept");
                assert!(
                    visited - visited_before <= 1,
                    "round {rounds} visited {} buckets against a budget of 1",
                    visited - visited_before
                );
                visited_before = visited;
            }
            ConfirmStep::Done(found) => break found,
        }
    };
    assert_eq!(done.dead, whole.dead);
    assert_eq!(done.referenced, whole.referenced);
    assert_eq!(done.buckets_visited, whole.buckets_visited, "a bucket was skipped or revisited");
    assert!(rounds >= whole.buckets_visited, "{rounds} rounds for {} buckets", whole.buckets_visited);
    assert!(engine.slab_confirm_pass_progress(ConfirmPurpose::Collect).is_none(), "a finished pass is kept");
}

#[test]
fn a_round_whose_pass_is_unfinished_names_nothing_dead() {
    // DESTROY-BY-COUNTER IS ON BY DEFAULT and short-circuits the per-bucket confirmation pass
    // this test drives -- the counter path never calls into the resumable, budgeted walk at
    // all. Disable it for this test so the mechanism under test actually runs.
    crate::engine::set_slab_destroy_by_counter_for_test(Some(false));
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let mut candidates = BTreeSet::new();
    let confirmed = engine
        .live_block_slab_ids_confirming_within(ConfirmPurpose::Collect, 1, |tally| {
            candidates = candidates_of(&engine, tally);
            candidates.clone()
        })
        .expect("confirmation");
    assert!(!candidates.is_empty());
    assert!(confirmed.pending, "one bucket finished the pass; the fixture is too small");
    for id in &candidates {
        assert!(confirmed.live.contains(id), "slab {id} named dead by an unfinished pass");
    }
}

/// Quarantine the slabs one unbounded confirmation names dead, aged past the grace.
fn quarantine_dead(engine: &TemporalEngine) -> BTreeSet<u64> {
    let live = engine
        .live_block_slab_ids_confirming_candidates(|tally| candidates_of(engine, tally))
        .expect("confirmation");
    let retain_from = engine.block_store().current_block_slab_id();
    engine
        .block_store()
        .gc_slabs_before_with_live_refs_delayed_destroy(retain_from, live)
        .unwrap();
    engine
        .block_store()
        .backdate_delayed_destroy_stamps_for_test(crate::block_store::DELAYED_DESTROY_MIN_AGE_MS * 4)
        .unwrap();
    engine.block_store().delayed_destroy_slab_ids().unwrap().into_iter().collect()
}

fn purge(engine: &TemporalEngine) -> crate::block_store::BlockStorePurgeDelayedDestroyReport {
    engine
        .try_purge_storage_delayed_destroy(&StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            ..StorageLifecycleRequest::default()
        })
        .expect("purge")
}

/// Drive one-bucket purge rounds until one destroys something. Every earlier round must leave the
/// quarantine exactly as it was.
fn purge_in_one_bucket_rounds(engine: &TemporalEngine, quarantined: &BTreeSet<u64>) -> Vec<u64> {
    crate::engine::set_confirm_round_budget_for_test(Some(1));
    let mut rounds = 0;
    let purged = loop {
        rounds += 1;
        assert!(rounds < 10_000, "the purge pass never finished");
        let report = purge(engine);
        if !report.purged_block_slab_ids.is_empty() {
            break report.purged_block_slab_ids;
        }
        assert!(report.restored_block_slab_ids.is_empty(), "an unfinished pass restored {report:?}");
        let still: BTreeSet<u64> =
            engine.block_store().delayed_destroy_slab_ids().unwrap().into_iter().collect();
        assert_eq!(&still, quarantined, "round {rounds} changed the quarantine before its pass finished");
    };
    crate::engine::set_confirm_round_budget_for_test(None);
    assert!(rounds > 1, "the purge pass finished in one round; the fixture shows no resumption");
    purged
}

#[test]
fn an_unfinished_purge_pass_neither_destroys_nor_restores() {
    // DESTROY-BY-COUNTER IS ON BY DEFAULT and short-circuits the per-bucket confirmation pass
    // this test drives -- the counter path never calls into the resumable, budgeted walk at
    // all. Disable it for this test so the mechanism under test actually runs.
    crate::engine::set_slab_destroy_by_counter_for_test(Some(false));
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let quarantined = quarantine_dead(&engine);
    assert!(!quarantined.is_empty(), "nothing quarantined");
    let walks = whole_live_slab_walks();
    let purged = purge_in_one_bucket_rounds(&engine, &quarantined);
    assert_eq!(whole_live_slab_walks(), walks, "a resumable purge fell back to the whole walk");
    for id in &purged {
        assert!(quarantined.contains(id), "slab {id} destroyed but never quarantined");
    }
}

#[test]
fn every_key_reads_back_after_a_purge_in_one_bucket_rounds_and_a_reopen() {
    // DESTROY-BY-COUNTER IS ON BY DEFAULT and short-circuits the per-bucket confirmation pass
    // this test drives -- the counter path never calls into the resumable, budgeted walk at
    // all. Disable it for this test so the mechanism under test actually runs.
    crate::engine::set_slab_destroy_by_counter_for_test(Some(false));
    for run in 0..14 {
        let dir = tempfile::tempdir().unwrap();
        let engine = populated(dir.path());
        let quarantined = quarantine_dead(&engine);
        purge_in_one_bucket_rounds(&engine, &quarantined);
        drop(engine);
        let engine = open(dir.path());
        let mut lost = 0;
        for i in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("r-{i}") },
            });
            if response.response != (CommandResponse::Bytes { value: Some(vec![2; 96]) }) {
                lost += 1;
            }
        }
        assert_eq!(lost, 0, "run {run}: {lost} keys lost after a purge in one-bucket rounds");
    }
}
