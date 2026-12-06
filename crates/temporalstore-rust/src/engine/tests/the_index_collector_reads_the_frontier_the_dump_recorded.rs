// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE INDEX COLLECTION READS THE FRONTIER THE LAST DUMP RECORDED.
//!
//! A dump clears the buckets it captured, and at that point -- under the same write hold -- it
//! records where that leaves the logs: the dirty buckets' first-dirty claims, or the logs' last
//! sequences when none is dirty. The periodic index collection reads that recording instead of
//! passing over every dirty bucket's claim on every round. These guards pin what the recording has to
//! keep: it is read and the claims are not, it is never above the claims' own floor, and a write
//! that lands after a dump's capture keeps the recorded floor below that write.
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "dumped-frontier".to_string(),
        shard_uri: "local://dumped-frontier/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn set(engine: &TemporalEngine, key: &str, value: &[u8]) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.to_string(), value: value.to_vec() },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
}

/// ONE WRITE AND A FULL DUMP BEFORE A FIXTURE THAT NEEDS ITS CLAIMS KNOWN.
///
/// The first write into a fresh log claims WAL sequence 1, which the claims read as unknown, so a
/// dump cleared over that bucket records nothing. After this every claim the fixture's own writes
/// stamp is above 1.
fn warm_up(engine: &TemporalEngine) {
    set(engine, "warm-up", b"w");
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
}

fn recorded(engine: &TemporalEngine) -> Option<crate::engine::state::DumpedLogFrontier> {
    engine.shards.with_state(1, |state| state.unwrap().dumped_log_frontier)
}

fn index_log_tail(engine: &TemporalEngine) -> u64 {
    engine.index_log_store.stats_without_rescan(1).last_sequence
}

/// One periodic collection past its byte gate: the frontier reads and claim passes it made, and
/// the floor it reported (`None` when it did not get past the gate).
fn collect(engine: &TemporalEngine) -> (u64, u64, Option<u64>) {
    let reads_before = crate::engine::calling_thread_dumped_frontier_reads();
    let passes_before = crate::engine::calling_thread_claims_frontier_passes();
    let report = crate::engine::with_periodic_index_gc_bytes_threshold_for_test(0, || {
        engine.apply_periodic_index_gc(
            StorageLifecycleRequest { shard_id: 1, ..Default::default() },
            None,
            crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
        )
    });
    (
        crate::engine::calling_thread_dumped_frontier_reads() - reads_before,
        crate::engine::calling_thread_claims_frontier_passes() - passes_before,
        report.retain_from_index_log_sequence,
    )
}

/// THE COST GUARD: after a dump, a collection round reads the recorded frontier and makes no pass
/// over the claims. The control is the same round before any dump, which has nothing recorded and
/// must take the claims.
#[test]
fn after_a_dump_the_collection_reads_the_recorded_frontier_and_passes_no_claims() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..64 {
        set(&engine, &format!("cost-key-{item:03}"), &[b'a'; 48]);
    }
    assert_eq!(recorded(&engine), None, "a freshly loaded shard has recorded no dump frontier");

    // CONTROL: no dump yet, so the round must fall back to the claims. (It may then decline:
    // the first write into a fresh log claims WAL sequence 1, which the claims cannot name, and
    // no frontier is recorded yet -- `a_gate_round_with_no_named_floor_builds_no_whole_plan`.)
    let (reads, passes, _) = collect(&engine);
    assert_eq!((reads, passes), (0, 1), "with nothing recorded the round must read the claims once");

    // The durable dump path: it publishes the checkpoint lifetime a periodic round needs, which a
    // direct capture does not, so a round after a direct capture declines before its gate.
    engine.write_ahead_log_store().flush(1).unwrap();
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    let frontier = recorded(&engine).expect("the dump clear must record a frontier");
    assert_eq!(frontier.dirty_buckets, 0, "everything was dumped: {frontier:?}");
    assert_eq!(
        frontier.index_log_sequence,
        manifest.index_log_sequence,
        "with no dirty bucket the dump records the index log as its capture saw it"
    );
    assert!(frontier.index_log_sequence <= index_log_tail(&engine));

    let (reads, passes, floor) = collect(&engine);
    assert!(floor.is_some(), "the round did not get past the gate");
    assert_eq!(reads, 1, "after a dump the round did not read the recorded frontier");
    assert_eq!(passes, 0, "after a dump the round still passed over the dirty buckets' claims");
}

/// THE SAFETY GUARD: a write that lands after a dump's capture keeps the bucket dirty with its old
/// claim, and the frontier the clear records must stay below that claim -- never at the log's
/// tail, which would let the collection drop the second write's record. The recorded floor is also
/// never above the claims' own floor for the same state.
#[test]
fn a_write_after_the_capture_keeps_the_recorded_frontier_below_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    warm_up(&engine);
    let key = "captured-then-written";
    set(&engine, key, b"first");
    let bucket = engine.routing_bucket_for_key(1, key);
    let manifest = engine.create_bucket_dump_manifest(1, [bucket]).unwrap();
    set(&engine, key, b"second");
    let second_write_tail = index_log_tail(&engine);
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    let still_dirty = engine.shards.with_state(1, |state| {
        state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap().dirty()
    });
    assert!(still_dirty, "the clear zeroed a bucket written after its capture");

    let frontier = recorded(&engine).expect("the bucket keeps both claims, so the clear records a frontier");
    assert_eq!(frontier.dirty_buckets, 1, "{frontier:?}");
    assert!(
        frontier.index_log_sequence < manifest.index_log_sequence.max(1)
            && frontier.index_log_sequence < second_write_tail,
        "the recorded frontier {} is not below the dump at {} and the second write at {}: \
         the second write's record could be dropped",
        frontier.index_log_sequence, manifest.index_log_sequence, second_write_tail
    );

    let from_recording = engine
        .storage_wal_reclaim_plan_from_dumped_frontier(1, &[], &[])
        .expect("a frontier is recorded");
    let from_claims = engine
        .storage_wal_reclaim_plan_from_claims(1, &[], &[])
        .expect("every dirty bucket holds both claims");
    assert!(
        from_recording.retain_from_index_log_sequence <= from_claims.retain_from_index_log_sequence
            && from_recording.durable_bucket_generation_frontier_index_log_sequence
                <= from_claims.durable_bucket_generation_frontier_index_log_sequence,
        "the recorded floor is above the claims' floor\n recorded {from_recording:?}\n claims   {from_claims:?}"
    );
    assert!(
        from_recording.retain_from_index_log_sequence <= second_write_tail,
        "the collection would drop the second write's record: retain from {} > {}",
        from_recording.retain_from_index_log_sequence, second_write_tail
    );
}

/// THE GATE NEVER WALKS THE SHARD: a periodic round whose floor neither the recorded frontier nor
/// the claims can name declines, builds no whole reclaim plan and visits no live block. The
/// shard here has never dumped and its first write claimed WAL sequence 1, so both answer `None`.
/// The plant restores the old whole-plan fallback and must turn this red.
#[test]
fn a_gate_round_with_no_named_floor_builds_no_whole_plan() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..64 {
        set(&engine, &format!("unnamed-floor-{item:03}"), &[b'a'; 48]);
    }
    assert_eq!(recorded(&engine), None, "the fixture must have recorded no frontier");
    assert!(
        engine.storage_wal_reclaim_plan_from_claims(1, &[], &[]).is_none(),
        "the fixture must leave the claims unable to name the floor"
    );
    let round = |planted: bool| {
        crate::engine::storage_lifecycle_methods::PLANT_INDEX_GATE_FALLS_BACK_TO_THE_WHOLE_PLAN
            .with(|plant| plant.set(planted));
        crate::engine::reset_live_block_scan_entries();
        let builds_before = crate::engine::calling_thread_wal_reclaim_plan_builds();
        let report = crate::engine::with_periodic_index_gc_bytes_threshold_for_test(0, || {
            engine.apply_periodic_index_gc(
                StorageLifecycleRequest { shard_id: 1, ..Default::default() },
                None,
                crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
            )
        });
        crate::engine::storage_lifecycle_methods::PLANT_INDEX_GATE_FALLS_BACK_TO_THE_WHOLE_PLAN
            .with(|plant| plant.set(false));
        (
            report,
            crate::engine::calling_thread_wal_reclaim_plan_builds() - builds_before,
            crate::engine::live_block_scan_entries(),
        )
    };
    // CONTROL: with the old fallback planted, the same round walks the shard. Without this the
    // counters below could read zero because they count nothing.
    let (_, planted_builds, planted_visits) = round(true);
    assert!(
        planted_builds >= 1 && planted_visits > 0,
        "the planted fallback built {planted_builds} plan(s) and visited {planted_visits} live blocks: \
         the counters cannot see a whole plan"
    );
    let (report, builds, visits) = round(false);
    assert_eq!(
        report.skipped_reason,
        crate::engine::storage_lifecycle_methods::INDEX_GC_FLOOR_NOT_KNOWN,
        "{report:?}"
    );
    assert_eq!(report.retain_from_index_log_sequence, None, "{report:?}");
    assert_eq!(builds, 0, "the gate built the whole reclaim plan");
    assert_eq!(visits, 0, "the gate visited {visits} live blocks");
}

/// AN UNKNOWN WAL CLAIM AT THE DUMP RECORDS NOTHING, so the collection goes back to the claims (which
/// in turn send it to the whole plan) instead of trusting a frontier the claims could not name.
#[test]
fn an_unknown_wal_claim_at_the_dump_records_no_frontier() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    warm_up(&engine);
    let key = "unknown-at-dump";
    set(&engine, key, b"first");
    let bucket = engine.routing_bucket_for_key(1, key);
    let manifest = engine.create_bucket_dump_manifest(1, [bucket]).unwrap();
    set(&engine, key, b"second");
    // NOT VACUOUS: both claims are known before one is taken away, so the `None` below is the
    // missing WAL claim's doing and nothing else.
    let (wal_claim, index_claim) = engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap();
        (node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence)
    });
    assert!(wal_claim > 1 && index_claim > 0, "the fixture left a claim unknown: wal {wal_claim}, index {index_claim}");
    // The same state as `a_write_after_the_capture_keeps_the_recorded_frontier_below_it`, which is
    // the control: there the claim is known and the clear records a frontier. Here the WAL claim is
    // taken away before the clear, as a replay or a bulk write leaves it.
    engine.shards.with_state_mut(1, |state| {
        let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
        node.first_dirty_wal_sequence = 0;
    });
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    assert_eq!(recorded(&engine), None, "a dirty bucket with no WAL claim was recorded as captured");
    assert!(
        engine.storage_wal_reclaim_plan_from_dumped_frontier(1, &[], &[]).is_none(),
        "with nothing recorded the recorded plan must decline"
    );
}

/// AN INDEX CLAIM OF 0 IS NOT AN UNKNOWN CLAIM. A write that appends no index-log record (a
/// value-once write) leaves its bucket's index claim at 0, and the bucket still holds the WAL from
/// its WAL claim. The dump records a frontier for it: the WAL side stops one record below that
/// bucket's own first dirty record, so a trim cannot pass it, and the index side is capped at the
/// dump's capture, so nothing appended after the capture is passed either.
#[test]
fn an_index_claim_of_zero_records_a_frontier_bounded_by_the_wal_claim() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    warm_up(&engine);
    let key = "no-index-record";
    set(&engine, key, b"first");
    let bucket = engine.routing_bucket_for_key(1, key);
    let manifest = engine.create_bucket_dump_manifest(1, [bucket]).unwrap();
    set(&engine, key, b"second");
    let wal_claim = engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap();
        node.first_dirty_wal_sequence
    });
    assert!(wal_claim > 1, "the fixture left the WAL claim unknown: {wal_claim}");
    engine.shards.with_state_mut(1, |state| {
        let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
        node.first_dirty_index_log_sequence = 0;
    });
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    let frontier = recorded(&engine).expect("an index claim of 0 with a known WAL claim must record a frontier");
    assert!(
        frontier.wal_sequence < wal_claim,
        "the WAL side {} must stay below the bucket's own first dirty record {wal_claim}",
        frontier.wal_sequence
    );
    assert!(
        frontier.index_log_sequence <= manifest.index_log_sequence,
        "the index side {} must stop at the dump's capture {}",
        frontier.index_log_sequence, manifest.index_log_sequence
    );
}
