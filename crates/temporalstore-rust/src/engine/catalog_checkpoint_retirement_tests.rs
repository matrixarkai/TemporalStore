// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn open(root: &std::path::Path, cache: &str, asynchronous: bool) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        root.join(cache),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(1);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: crate::control::Config {
            version: 2,
            async_storage: asynchronous,
            ..Default::default()
        },
    }).ok);
    engine
}

fn put(engine: &TemporalEngine, key: &str, value: &str) {
    let result = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.into(), value: value.as_bytes().to_vec() },
    });
    assert!(result.status.ok, "{:?}", result.status);
}

fn seed(engine: &TemporalEngine) {
    for index in 0..8 {
        put(engine, &format!("key-{index}"), &format!("value-{index}"));
    }
    assert_eq!(engine.registration_count_for_test(1), 8);
}

fn check_extra(engine: &TemporalEngine, key: &str, expected: &[u8]) {
    engine.cache().invalidate_shard(1).unwrap();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1, command: Command::StringGet { key: key.into() },
    });
    assert!(response.status.ok, "{:?}", response.status);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(expected.to_vec()) });
}

fn check(engine: &TemporalEngine, updated: bool) {
    engine.cache().invalidate_shard(1).unwrap();
    for index in 0..8 {
        let expected = if updated && index == 0 { "new-zero".into() } else { format!("value-{index}") };
        let result = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("key-{index}") },
        });
        assert!(result.status.ok, "{:?}", result.status);
        assert_eq!(result.response, CommandResponse::Bytes { value: Some(expected.into_bytes()) });
    }
    if updated {
        assert_eq!(engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: "late".into() },
        }).response, CommandResponse::Bytes { value: Some(b"late-value".to_vec()) });
    }
}

#[test]
fn catalog_publication_retires_only_durable_fallbacks() {
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    assert!(!crate::wal_record::is_wal_resident(
        engine.string_block_address(1, "key-0").unwrap().block_slab_id(),
    ));
    let report = engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
    assert_eq!(engine.registration_count_for_test(1), 0);
    assert_eq!(report.wal_retention_floor, None);
    assert!(report.wal_records_removed + report.wal_segments_dropped > 0);
    assert!(engine.shards.with_state(1, |state| state.unwrap().wal_resident_blocks.is_empty()));
    check(&engine, false);
    drop(engine);
    check(&open(dir.path(), "restart-cache", false), false);
}

/// A DUMP RETIRES ITS FALLBACK REGISTRATIONS IN CAPPED WRITE HOLDS, AND STILL RETIRES ALL OF THEM.
/// With the cap at 3, the 8 seeded fallbacks take three holds of at most 3 each, and afterwards
/// none is left and every value still reads, before and after a restart. Planted fault: applying
/// the whole list under one hold (the cap ignored) gives one hold of 8 and turns this red.
#[test]
fn a_dump_retires_its_fallbacks_in_capped_write_holds() {
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    let cap = crate::engine::bucket_dump_manifest_methods::retirements_per_hold_in_test(3, None);
    engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
    let tally = crate::engine::bucket_dump_manifest_methods::retirement_tally_in_test();
    drop(cap);
    assert_eq!((tally.holds, tally.offered, tally.largest, tally.left), (3, 8, 3, 0),
        "(write holds, retirements, largest chunk, left behind)");
    assert_eq!(engine.registration_count_for_test(1), 0);
    assert!(engine.shards.with_state(1, |state| state.unwrap().wal_resident_blocks.is_empty()));
    check(&engine, false);
    drop(engine);
    check(&open(dir.path(), "restart-cache", false), false);
}

/// A WRITE BETWEEN TWO RETIREMENT CHUNKS STOPS THE REST, AND THE NEXT DUMP FINISHES THEM. With one
/// retirement per hold and a write landing after the third, exactly three fallbacks are retired,
/// the other five stay registered (plus the new write's own), every value reads, and a second dump
/// retires everything; values read after a restart. Planted fault: dropping the per-chunk re-check
/// of the log anchor lets chunks after the write land, so `left` is 0 and this turns red.
#[test]
fn a_write_between_retirement_chunks_leaves_the_rest_for_the_next_dump() {
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    let writer = engine.clone();
    let cap = crate::engine::bucket_dump_manifest_methods::retirements_per_hold_in_test(
        1,
        Some((3, Box::new(move || put(&writer, "late", "late-value")))),
    );
    engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
    let tally = crate::engine::bucket_dump_manifest_methods::retirement_tally_in_test();
    drop(cap);
    assert_eq!((tally.holds, tally.offered, tally.left), (3, 3, 5),
        "(write holds, retirements offered, left behind)");
    assert_eq!(engine.registration_count_for_test(1), 6, "5 left behind + the late write");
    check(&engine, false);
    check_extra(&engine, "late", b"late-value");
    engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
    assert_eq!(engine.registration_count_for_test(1), 0);
    drop(engine);
    let reopened = open(dir.path(), "restart-cache", false);
    check(&reopened, false);
    check_extra(&reopened, "late", b"late-value");
}

#[test]
fn failed_catalog_publication_keeps_fallback_registrations() {
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    let path = engine.index_path(1);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let saved = path.with_extension("before-failed-dump");
    let had_index = path.exists();
    if had_index {
        std::fs::rename(&path, &saved).unwrap();
    }
    std::fs::create_dir(&path).unwrap();
    assert!(!engine.dump_index_catalog(1));
    assert_eq!(engine.registration_count_for_test(1), 8);
    assert_eq!(engine.shards.with_state(1, |state| state.unwrap().wal_resident_blocks.len()), 8);
    check(&engine, false);
    std::fs::remove_dir(&path).unwrap();
    if had_index {
        std::fs::rename(saved, &path).unwrap();
    }
    assert!(engine.dump_index_catalog(1));
    assert_eq!(engine.registration_count_for_test(1), 0);
}

#[test]
fn catalog_publication_keeps_live_wal_only_values() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", true);
    seed(&engine);
    let report = engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
    assert_eq!(engine.registration_count_for_test(1), 8);
    assert_eq!(report.wal_retention_floor, Some(1));
    assert_eq!(report.wal_records_removed, 0);
    assert_eq!(report.wal_segments_dropped, 0);
    assert_eq!(engine.shards.with_state(1, |state| state.unwrap().wal_resident_blocks.len()), 8);
    check(&engine, false);
    drop(engine);
    check(&open(dir.path(), "restart-cache", true), false);
}

#[test]
fn a_write_during_the_catalog_barrier_keeps_its_fallback() {
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    let writer = engine.clone();
    engine.block_store.with_after_next_sync_for_test(
        move || {
            put(&writer, "key-0", "new-zero");
            put(&writer, "late", "late-value");
        },
        || assert!(engine.dump_index_catalog(1)),
    );
    assert_eq!(engine.registration_count_for_test(1), 9);
    check(&engine, true);
    let report = engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
    assert_eq!(engine.registration_count_for_test(1), 0);
    assert_eq!(report.wal_retention_floor, None);
    drop(engine);
    check(&open(dir.path(), "restart-cache", false), true);
}


/// The old and new index items of a real relocation of `key`'s block: the block is copied to a new
/// address and synced, as a compaction slice does, and the record pair names both placements. A
/// relocation onto the block's own address is not one a compaction writes, and the reclaim treats it
/// as such, so these tests must not use one.
fn moved_block(engine: &TemporalEngine, key: &str) -> (crate::index_log::IndexItem, crate::index_log::IndexItem) {
    let from = engine.shards.with_state(1, |shard| {
        let shard = shard.unwrap();
        let mut items = crate::engine::collect_upsert_index_items(
            shard, 1, &[("string", key.to_string(), None)], 0, u32::MAX,
        );
        assert_eq!(items.len(), 1);
        items.remove(0)
    });
    let old = from.entry.clone().expect("the item names a block");
    let bytes = engine.block_store.read(&old).expect("the old block reads");
    let new = engine
        .block_store
        .append_block_of_object(
            &bytes,
            Some(from.object_id),
            Some(from.routing_bucket),
            old.block_id().unwrap_or_default() as u32,
        )
        .expect("the copy is written");
    engine.block_store.sync_durable().expect("the copy is synced before its record");
    let mut to = from.clone();
    to.entry = Some(new);
    to.block_ref_key = crate::index_log::block_ref_key_from_parts(
        "string",
        key,
        None,
        to.entry.as_ref().unwrap().block_slab_id(),
        to.entry.as_ref().unwrap().offset(),
        to.entry.as_ref().unwrap().length(),
        to.entry.as_ref().unwrap().block_id().unwrap_or_default(),
        to.entry.as_ref().unwrap().generation().unwrap_or_default(),
    );
    (from, to)
}

/// A DURABLE RELOCATION RECORD DOES NOT STOP THE INDEX LOG FROM BEING RECLAIMED, AND IS ITSELF
/// RECLAIMED BY THE NEXT DUMP. The bounded prefix step refuses a prefix holding a relocation record
/// (it needs the captured-piece proof only the relocation-aware sweep has) and reports it Blocked.
/// The dump used to treat this relocation-specific refusal as "skip this round", so once compaction
/// wrote its first relocation record the record was never unlinked and the log stopped shrinking.
/// Removing NeedsRelocationProof from the captured sweep dispatch turns this red.
#[test]
fn a_relocation_record_is_unlinked_by_the_next_dump_and_does_not_stop_reclaim() {
    struct SegmentOverride;
    impl Drop for SegmentOverride {
        fn drop(&mut self) {
            crate::index_log::set_index_log_segment_bytes_for_test(None);
        }
    }
    let _override = SegmentOverride;
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    // Every append seals its piece, so the relocation record sits in a sealed piece the dump's
    // relocation capture can name.
    crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
    let (from, to) = moved_block(&engine, "key-0");
    let sequence = engine
        .index_log_store
        .append_relocation(1, vec![from], vec![to], vec![String::new()])
        .unwrap();
    assert!(sequence > 0, "the relocation record was not written");
    put(&engine, "after-the-relocation", "value");
    let relocations_in_log = |engine: &TemporalEngine| {
        engine.index_log_store.read_delta_records(1, 0).unwrap()
            .iter().filter(|record| !record.relocated_from.is_empty()).count()
    };
    assert_eq!(relocations_in_log(&engine), 1);
    // TWO DUMPS, BY DESIGN. The bounded prefix step removes the anchored pieces in front of the
    // relocation in one round and stops at the relocation; the next round meets the relocation first,
    // asks for the captured-piece proof, and the relocation-aware sweep unlinks it. The reclaim lags
    // one dump; it must not lag for ever.
    let first = engine.dump_and_reclaim_catalog_inner(1, 0, true).expect("the first dump ran");
    assert!(!first.index_log_sweep_failed);
    let second = engine.dump_and_reclaim_catalog_inner(1, 0, true).expect("the second dump ran");
    assert!(!second.index_log_sweep_failed);
    assert_eq!(
        relocations_in_log(&engine),
        0,
        "two dumps left the relocation record in the log (removed {} then {})",
        first.index_log_records_removed,
        second.index_log_records_removed
    );
    check(&engine, false);
    check_extra(&engine, "after-the-relocation", b"value");
    drop(engine);
    let recovered = open(dir.path(), "restart-cache", false);
    check(&recovered, false);
    check_extra(&recovered, "after-the-relocation", b"value");
}

/// THE INDEX LOG STAYS BOUNDED WHILE COMPACTION KEEPS WRITING RELOCATION RECORDS. Each round appends
/// a relocation record and an ordinary write, every append seals its piece, and a dump follows. If a
/// relocation record stopped the reclaim (the Blocked-means-skip defect) the sealed pieces would pile
/// up one round at a time; with the reclaim running, the count after the last round is no larger
/// than after the first.
#[test]
fn the_index_log_stays_bounded_while_relocation_records_keep_arriving() {
    struct SegmentOverride;
    impl Drop for SegmentOverride {
        fn drop(&mut self) {
            crate::index_log::set_index_log_segment_bytes_for_test(None);
        }
    }
    let _override = SegmentOverride;
    let _placement = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
    let mut pieces_after_round = Vec::new();
    for round in 0..6 {
        let (from, to) = moved_block(&engine, "key-0");
        engine
            .index_log_store
            .append_relocation(1, vec![from], vec![to], vec![String::new()])
            .unwrap();
        put(&engine, &format!("round-{round}"), "value");
        let report = engine.dump_and_reclaim_catalog_inner(1, 0, true).expect("the dump ran");
        assert!(!report.index_log_sweep_failed, "round {round}: the sweep failed");
        pieces_after_round.push(engine.index_log_store.piece_count(1));
    }
    let first = pieces_after_round[0];
    let last = *pieces_after_round.last().unwrap();
    assert!(
        last <= first,
        "sealed index-log pieces grew with the rounds: {pieces_after_round:?}"
    );
    check(&engine, false);
    for round in 0..6 {
        check_extra(&engine, &format!("round-{round}"), b"value");
    }
    drop(engine);
    let recovered = open(dir.path(), "restart-cache", false);
    check(&recovered, false);
    for round in 0..6 {
        check_extra(&recovered, &format!("round-{round}"), b"value");
    }
}

#[test]
fn a_zero_prefix_budget_does_not_escalate_to_the_reflected_sweep() {
    struct ResetBudget(Option<usize>);
    impl Drop for ResetBudget {
        fn drop(&mut self) { CATALOG_PREFIX_BUDGET_FOR_TEST.with(|budget| budget.set(self.0)); }
    }
    struct ResetSegment;
    impl Drop for ResetSegment {
        fn drop(&mut self) { crate::index_log::set_index_log_segment_bytes_for_test(None); }
    }
    let _placement = crate::engine::value_once_in_test(false);
    let _segment = ResetSegment;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
    put(&engine, "zero-budget-late", "kept");
    let original: std::collections::BTreeSet<_> = engine.index_log_store
        .read_delta_records(1, 0).unwrap().into_iter().map(|record| record.sequence).collect();
    assert!(original.len() > 1);
    assert!(engine.shards.with_state(1, |state| state.unwrap().checkpoint_wal_sequence().unwrap() > 0));
    let _budget = ResetBudget(CATALOG_PREFIX_BUDGET_FOR_TEST.with(|budget| budget.replace(Some(0))));
    let sweeps = crate::index_log::probe::sweep_entries_post_dump();
    let report = engine.dump_and_reclaim_catalog_inner(1, 0, true).unwrap();
    assert_eq!(crate::index_log::probe::sweep_entries_post_dump(), sweeps);
    assert!(report.index_log_rewrite_skipped);
    assert_eq!(report.index_log_records_removed, 0);
    let surviving: std::collections::BTreeSet<_> = engine.index_log_store
        .read_delta_records(1, 0).unwrap().into_iter().map(|record| record.sequence).collect();
    assert!(original.is_subset(&surviving));
    // Spending the entire budget on one frame must not start another piece or
    // fall through to the reflected sweep, even when that frame ends a piece.
    CATALOG_PREFIX_BUDGET_FOR_TEST.with(|budget| budget.set(Some(1)));
    crate::index_log::take_prefix_work_for_test();
    let bounded = engine.dump_and_reclaim_catalog_inner(1, 0, true).unwrap();
    let work = crate::index_log::take_prefix_work_for_test();
    assert_eq!(work.frames, 1);
    assert!(bounded.index_log_records_removed <= 1);
    assert!(!bounded.index_log_sweep_failed);
    assert_eq!(crate::index_log::probe::sweep_entries_post_dump(), sweeps);
    check(&engine, false);
    check_extra(&engine, "zero-budget-late", b"kept");
    drop(engine);
    let recovered = open(dir.path(), "restart-cache", false);
    check(&recovered, false);
    check_extra(&recovered, "zero-budget-late", b"kept");
}

#[cfg(unix)]
#[test]
fn catalog_timer_resumes_a_productive_sealed_cut_without_republishing_the_base() {
    struct SegmentOverride;
    impl Drop for SegmentOverride {
        fn drop(&mut self) {
            crate::index_log::set_index_log_segment_bytes_for_test(None);
        }
    }
    let _override = SegmentOverride;
    let _placement = crate::engine::value_once_in_test(false);
    crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    seed(&engine);
    for value in 0..210 {
        put(&engine, "prefix", &format!("v-{value}"));
    }
    let cut = engine.index_log_store.stats_without_rescan(1).last_sequence;
    let sealed_count = engine.index_log_store.record_count(1).unwrap();
    assert!(sealed_count > super::super::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND);
    assert_eq!(engine.index_log_store.piece_count(1), 1);
    crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
    put(&engine, "delete-during-sync", "old");
    assert!(engine.index_log_store.piece_count(1) >= 2);
    let writer = engine.clone();
    let initial = engine.block_store.with_after_next_sync_for_test(
        move || {
            put(&writer, "key-0", "new-zero");
            put(&writer, "late", "late-value");
            assert!(writer.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::CommonDelete { key: "delete-during-sync".into() },
            }).status.ok);
        },
        || engine.dump_and_reclaim_catalog_inner(1, 0, true),
    ).unwrap();
    assert_eq!(initial.index_log_records_removed, 0, "the large piece cannot finish in one round");
    assert!(!initial.index_log_sweep_failed);
    assert!(engine.checkpoint_publications.current_catalog_prefix(1).is_some());
    let base = std::fs::read(engine.index_path(1)).unwrap();
    let staged = engine.index_log_store.read_delta_records(1, 0).unwrap();
    assert!(staged.iter().any(|record| record.sequence <= cut));
    let pending = engine.maybe_dump_and_reclaim_index_logs(1).expect("productive continuation");
    assert_eq!(pending.index_log_records_removed, sealed_count);
    assert!(pending.index_log_bytes_before > pending.index_log_bytes_after);
    assert_eq!(std::fs::read(engine.index_path(1)).unwrap(), base);
    assert!(engine.index_log_store.read_delta_records(1, 0).unwrap()
        .iter().all(|record| record.sequence > cut));
    check(&engine, true);
    drop(engine);

    let reopened = open(dir.path(), "restart-cache", false);
    check(&reopened, true);
    for (key, expected) in [
        ("delete-during-sync", None),
        ("prefix", Some(b"v-209".to_vec())),
    ] {
        let read = reopened.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: key.into() },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: expected });
    }
}

#[cfg(unix)]
fn exercise_manifest_scan_across_publication(interpose_unqualified_manifest: bool) {
    use crate::index_log::{take_prefix_work_for_test, CatalogPrefixStep, BEFORE_PREFIX_SCAN};
    use std::sync::mpsc;
    use std::time::Duration;

    struct ResetRoll;
    impl Drop for ResetRoll {
        fn drop(&mut self) {
            crate::index_log::set_index_log_segment_bytes_for_test(None);
        }
    }

    const LIMIT: usize = super::super::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND;
    assert_eq!(LIMIT, 200);
    let _roll = ResetRoll;
    let _placement = crate::engine::value_once_in_test(false);
    crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), "cache", false);
    engine.load_shard(2);
    for value in 0..410 {
        put(&engine, "prefix", &format!("v-{value}"));
    }
    let log = engine.index_log_store();
    let count = log.record_count(1).unwrap();
    let bytes = log.log_len_bytes(1);
    let last_sequence = log.stats(1).last_sequence;
    let bucket = engine.routing_bucket_for_key(1, "prefix");
    assert!(count > LIMIT * 2 && count <= LIMIT * 3);
    assert_eq!(log.piece_count(1), 1);
    crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
    put(&engine, "prefix", "roll-tail");
    crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
    assert_eq!(log.piece_count(1), 2);

    let rounds = if interpose_unqualified_manifest { 4 } else { 3 };
    let mut previous_cut = (0, 0);
    let mut checked_frames = 0;
    let mut checked_bytes = 0;
    for round in 0..rounds {
        if round == 1 && interpose_unqualified_manifest {
            // This genuinely writes a manifest without maintenance completion.
            // A later eligible publication must start scanning from byte zero.
            let unqualified = engine.create_bucket_dump_manifest(1, [bucket]).unwrap();
            assert!(unqualified.wal_sequence >= previous_cut.0);
            assert!(engine.checkpoint_publications.current_catalog_prefix(1).is_none());
        }
        put(&engine, "prefix", &format!("round-{round}"));
        let published = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
        assert!(published.wal_sequence > previous_cut.0);
        assert!(published.index_log_sequence > previous_cut.1);
        previous_cut = (published.wal_sequence, published.index_log_sequence);
        let plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(plan.safe_to_reclaim, "{plan:?}");
        let round_before = log.record_count(1).unwrap();
        take_prefix_work_for_test();

        let (step, work, retained_suffix) = if round + 1 == rounds {
            let scanner_engine = engine.clone();
            let (paused_tx, paused_rx) = mpsc::sync_channel(1);
            let (resume_tx, resume_rx) = mpsc::sync_channel(1);
            let scanner = std::thread::spawn(move || {
                BEFORE_PREFIX_SCAN.with(|hook| hook.replace(Some(Box::new(move || {
                    paused_tx.send(()).unwrap();
                    resume_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                }))));
                let step = scanner_engine.start_periodic_index_prefix(&plan, LIMIT).unwrap().unwrap();
                (step, take_prefix_work_for_test())
            });
            paused_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            let writer_engine = engine.clone();
            let (written_tx, written_rx) = mpsc::sync_channel(1);
            let writer = std::thread::spawn(move || {
                let _placement = crate::engine::value_once_in_test(false);
                crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
                put(&writer_engine, "prefix", "after-final-manifest");
                let peer = writer_engine.execute(ExecuteRequest {
                    shard_id: 2,
                    command: Command::StringSet { key: "peer".into(), value: b"continues".to_vec() },
                });
                assert!(peer.status.ok, "{peer:?}");
                written_tx.send(()).unwrap();
            });
            let writer_progress = written_rx.recv_timeout(Duration::from_secs(5));
            let retained_suffix = writer_progress.as_ref().ok().map(|_| {
                log.scan(1, 0, u64::MAX, u64::MAX).unwrap().into_iter()
                    .skip(count).map(|(_, raw)| raw).collect::<Vec<_>>()
            });
            resume_tx.send(()).unwrap();
            let (step, work) = scanner.join().unwrap();
            writer.join().unwrap();
            writer_progress.expect("same-shard and peer writers finish during the scan");
            (step, work, retained_suffix)
        } else {
            let step = engine.start_periodic_index_prefix(&plan, LIMIT).unwrap().unwrap();
            (step, take_prefix_work_for_test(), None)
        };
        let last = round + 1 == rounds;
        assert_eq!(work.frames, if last { count - LIMIT * 2 } else { LIMIT }, "{work:?}");
        assert_eq!(work.writer_acquisitions, 2, "{work:?}");
        assert_eq!(work.copied_bytes, 0, "{work:?}");
        if !interpose_unqualified_manifest || round != 0 {
            checked_frames += work.frames;
            checked_bytes += work.framed_bytes;
        }
        if last {
            let CatalogPrefixStep::Removed(report) = step else {
                panic!("compatible manifests must finish the original piece");
            };
            assert_eq!(work.removed_bytes, bytes);
            assert_eq!(work.removed_records, count);
            assert_eq!(report.records_removed, count);
            assert_eq!(log.record_count(1).unwrap(), round_before + 1 - count);
            let actual_suffix = log.scan(1, 0, u64::MAX, u64::MAX).unwrap().into_iter()
                .map(|(_, raw)| raw).collect::<Vec<_>>();
            assert_eq!(actual_suffix, retained_suffix.unwrap());
        } else {
            assert!(matches!(step, CatalogPrefixStep::Pending));
            assert_eq!(work.removed_records, 0);
            assert_eq!(log.record_count(1).unwrap(), round_before);
        }
    }
    assert_eq!(checked_frames, count);
    assert_eq!(checked_bytes, bytes);
    assert!(log.read_delta_records(1, 0).unwrap().iter().all(|row| row.sequence > last_sequence));
    drop(log);
    drop(engine);

    let reopened = open(dir.path(), "restart-cache", false);
    reopened.load_shard(2);
    for (shard_id, key, value) in [(1, "prefix", "after-final-manifest"), (2, "peer", "continues")] {
        let read = reopened.execute(ExecuteRequest {
            shard_id, command: Command::StringGet { key: key.into() },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(value.as_bytes().to_vec()) });
    }
}

#[cfg(unix)]
#[test]
fn newer_maintenance_manifests_continue_one_bounded_sealed_scan() {
    exercise_manifest_scan_across_publication(false);
}

#[cfg(unix)]
#[test]
fn unqualified_manifest_breaks_the_sealed_scan_chain() {
    exercise_manifest_scan_across_publication(true);
}

#[cfg(unix)]
mod manifest_continuation_controls {
    use super::*;
    use crate::engine::reports::{
        BucketDumpFollowerReplayCursor, BucketDumpManifest, BucketDumpRaftSnapshotRef,
        DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND as LIMIT,
    };
    use crate::index_log::{take_prefix_work_for_test, CatalogPrefixStep, BEFORE_PREFIX_SCAN};
    use std::sync::mpsc;
    use std::time::Duration;

    struct SealedPrefix {
        records: usize,
        bytes: u64,
        last_index: u64,
        bucket: u32,
        initial: BucketDumpManifest,
    }

    fn with_partial_manifest_prefix(test: impl FnOnce(&TemporalEngine, &SealedPrefix)) {
        struct ResetRoll;
        impl Drop for ResetRoll {
            fn drop(&mut self) {
                crate::index_log::set_index_log_segment_bytes_for_test(None);
            }
        }
        let _roll = ResetRoll;
        let _placement = crate::engine::value_once_in_test(false);
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        let root = tempfile::tempdir().unwrap();
        let engine = open(root.path(), "cache", false);
        for value in 0..220 {
            put(&engine, "prefix", &format!("version-{value}"));
        }
        let log = engine.index_log_store();
        let records = log.record_count(1).unwrap();
        let bytes = log.log_len_bytes(1);
        let last_index = log.stats(1).last_sequence;
        assert_eq!(LIMIT, 200);
        assert!((LIMIT + 2..=LIMIT * 2).contains(&records));
        assert_eq!(log.piece_count(1), 1);
        crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
        put(&engine, "prefix", "sealed-tail");
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        assert_eq!(log.piece_count(1), 2);
        let bucket = engine.routing_bucket_for_key(1, "prefix");
        let initial = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
        assert!(initial.index_log_sequence > last_index);
        let prefix = SealedPrefix { records, bytes, last_index, bucket, initial };
        let plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(plan.safe_to_reclaim, "{plan:?}");
        take_prefix_work_for_test();
        let step = engine.start_periodic_index_prefix(&plan, LIMIT).unwrap().unwrap();
        assert!(matches!(step, CatalogPrefixStep::Pending));
        let first_work = take_prefix_work_for_test();
        assert_eq!(first_work.frames, LIMIT);
        assert_eq!(first_work.removed_records, 0);
        test(&engine, &prefix);
        drop(log);
        drop(engine);

        let reopened = open(root.path(), "reopened", false);
        let read = reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: "prefix".into() },
        });
        assert!(read.status.ok, "{read:?}");
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(b"late-suffix".to_vec()) });
    }

    fn publish_successor(engine: &TemporalEngine, prefix: &SealedPrefix) -> BucketDumpManifest {
        put(engine, "prefix", "successor");
        let manifest = engine.create_bucket_dump_manifest_and_clear(1, [prefix.bucket], true).unwrap();
        assert!(manifest.wal_sequence > prefix.initial.wal_sequence);
        assert!(manifest.index_log_sequence > prefix.initial.index_log_sequence);
        manifest
    }

    fn finish_prefix(engine: &TemporalEngine, prefix: &SealedPrefix, restart_at_zero: bool) {
        // Re-admit against the successful root, then let an ordinary write extend its tail.
        let plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(plan.safe_to_reclaim, "{plan:?}");
        put(engine, "prefix", "late-suffix");
        let log = engine.index_log_store();
        let retained = log.scan(1, 0, u64::MAX, u64::MAX).unwrap().into_iter()
            .skip(prefix.records).map(|(_, raw)| raw).collect::<Vec<_>>();
        assert!(!retained.is_empty());

        take_prefix_work_for_test();
        let step = engine.start_periodic_index_prefix(&plan, LIMIT).unwrap().unwrap();
        let first = take_prefix_work_for_test();
        let (step, work) = if restart_at_zero {
            assert!(matches!(step, CatalogPrefixStep::Pending));
            assert_eq!(first.frames, LIMIT);
            assert_eq!(first.removed_records, 0);
            let step = engine.resume_periodic_index_prefix(1, LIMIT, &[], &[]).unwrap().unwrap();
            (step, take_prefix_work_for_test())
        } else {
            (step, first)
        };
        let CatalogPrefixStep::Removed(report) = step else {
            panic!("the covered oldest piece should now retire");
        };
        assert_eq!(work.frames, prefix.records - LIMIT);
        assert_eq!(work.copied_bytes, 0);
        assert_eq!(report.records_removed, prefix.records);
        assert_eq!(report.dropped_segment_bytes, prefix.bytes);
        assert_eq!(log.piece_count(1), 1);
        let remaining = log.scan(1, 0, u64::MAX, u64::MAX).unwrap().into_iter()
            .map(|(_, raw)| raw).collect::<Vec<_>>();
        assert_eq!(remaining, retained);
    }

    #[test]
    fn compatible_manifest_respects_lower_follower_and_snapshot_cuts() {
        with_partial_manifest_prefix(|engine, prefix| {
            let current = publish_successor(engine, prefix);
            let log = engine.index_log_store();
            let before = log.scan(1, 0, u64::MAX, u64::MAX).unwrap();
            let early_delta = log.read_delta_records(1, 0).unwrap().into_iter()
                .filter(|row| row.sequence <= prefix.last_index)
                .nth(49).expect("covered early delta");
            let wal_bound = early_delta.applied_wal_sequence.unwrap();
            assert!(wal_bound > 0 && wal_bound < prefix.initial.wal_sequence);
            let follower = BucketDumpFollowerReplayCursor {
                shard_id: 1,
                follower_id: "lower-wal".into(),
                wal_sequence: wal_bound,
                index_log_sequence: current.index_log_sequence,
                ..Default::default()
            };
            let plan = engine.storage_wal_reclaim_plan(1, [follower], []);
            assert!(plan.safe_to_reclaim, "{plan:?}");
            assert_eq!(plan.retain_from_wal_sequence, wal_bound + 1);
            assert!(plan.retain_from_index_log_sequence > prefix.last_index);
            take_prefix_work_for_test();
            let step = engine.start_periodic_index_prefix(&plan, LIMIT).unwrap().unwrap();
            assert!(matches!(step, CatalogPrefixStep::Pinned));
            let held = take_prefix_work_for_test();
            // Starting at the saved frame 200 would hit the pin on the first decode.
            assert!((2..LIMIT).contains(&held.frames), "{held:?}");
            assert_eq!(held.removed_records, 0);
            assert_eq!(log.scan(1, 0, u64::MAX, u64::MAX).unwrap(), before);

            let snapshot = BucketDumpRaftSnapshotRef {
                shard_id: 1,
                snapshot_id: "lower-index".into(),
                wal_sequence: current.wal_sequence,
                index_log_sequence: prefix.last_index - 1,
                ..Default::default()
            };
            let plan = engine.storage_wal_reclaim_plan(1, [], [snapshot.clone()]);
            assert!(plan.safe_to_reclaim, "{plan:?}");
            assert_eq!(plan.retain_from_index_log_sequence, prefix.last_index);
            let step = engine.resume_periodic_index_prefix(1, LIMIT, &[], &[snapshot]).unwrap().unwrap();
            assert!(matches!(step, CatalogPrefixStep::Pinned));
            let held = take_prefix_work_for_test();
            assert_eq!(held.frames, 0);
            assert_eq!(held.removed_records, 0);
            assert_eq!(log.scan(1, 0, u64::MAX, u64::MAX).unwrap(), before);
            finish_prefix(engine, prefix, false);
        });
    }

    fn supersede_while_old_scan_is_paused(
        engine: &TemporalEngine, prefix: &SealedPrefix, supersede: impl FnOnce(),
    ) {
        let log = engine.index_log_store();
        let old_prefix = log.scan(1, 0, u64::MAX, u64::MAX).unwrap().into_iter()
            .take(prefix.records).collect::<Vec<_>>();
        std::thread::scope(|scope| {
            let (parked_tx, parked_rx) = mpsc::sync_channel(1);
            let (release_tx, release_rx) = mpsc::sync_channel(1);
            let collector = scope.spawn(move || {
                BEFORE_PREFIX_SCAN.with(|hook| hook.replace(Some(Box::new(move || {
                    parked_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                }))));
                let step = engine.resume_periodic_index_prefix(1, LIMIT, &[], &[]).unwrap().unwrap();
                (step, take_prefix_work_for_test())
            });
            parked_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            supersede();
            release_tx.send(()).unwrap();
            let (step, work) = collector.join().unwrap();
            assert!(matches!(step, CatalogPrefixStep::Stale));
            assert_eq!(work.frames, prefix.records - LIMIT);
            assert_eq!(work.writer_acquisitions, 1);
            assert_eq!(work.removed_records, 0);
        });
        assert_eq!(log.piece_count(1), 2);
        let after = log.scan(1, 0, u64::MAX, u64::MAX).unwrap().into_iter()
            .take(prefix.records).collect::<Vec<_>>();
        assert_eq!(after, old_prefix);
    }

    #[test]
    fn compatible_successor_rejects_old_adoption_and_resumes() {
        with_partial_manifest_prefix(|engine, prefix| {
            supersede_while_old_scan_is_paused(engine, prefix, || {
                publish_successor(engine, prefix);
            });
            finish_prefix(engine, prefix, false);
        });
    }

    #[test]
    fn failed_manifest_directory_barrier_rejects_old_adoption_and_restarts() {
        with_partial_manifest_prefix(|engine, prefix| {
            supersede_while_old_scan_is_paused(engine, prefix, || {
                let dir = crate::engine::bucket_dump_io::bucket_dump_manifest_dir(&engine.index_dir, 1);
                let manifest_files = || {
                    std::fs::read_dir(&dir).unwrap()
                        .map(|entry| entry.unwrap().path())
                        .filter(|path| path.extension().is_some_and(|suffix| suffix == "manifest"))
                        .collect::<std::collections::BTreeSet<_>>()
                };
                let before = manifest_files();
                put(engine, "prefix", "failed-publication");
                let error = crate::engine::FAIL_METADATA_RENAME_PARENT_SYNC.with(|fail| {
                    struct ResetFault<'a>(&'a std::cell::Cell<bool>);
                    impl Drop for ResetFault<'_> {
                        fn drop(&mut self) { self.0.set(false); }
                    }
                    let _reset = ResetFault(fail);
                    fail.set(true);
                    engine.create_bucket_dump_manifest_and_clear(1, [prefix.bucket], true)
                }).unwrap_err();
                assert!(error.message.contains("injected metadata rename parent sync failure"));
                let after = manifest_files();
                let mut added = after.difference(&before);
                let renamed = added.next().expect("failed directory barrier followed a visible rename");
                assert!(added.next().is_none());
                let bytes = std::fs::read(renamed).unwrap();
                let manifest = crate::engine::bucket_dump_codec::decode_bucket_dump_manifest(&bytes).unwrap();
                assert!(manifest.wal_sequence > prefix.initial.wal_sequence);
                assert!(engine.checkpoint_publications.current_catalog_prefix(1).is_none());
            });
            publish_successor(engine, prefix);
            finish_prefix(engine, prefix, true);
        });
    }

    #[test]
    fn same_id_replacement_rejects_old_adoption_and_restarts() {
        with_partial_manifest_prefix(|engine, prefix| {
            supersede_while_old_scan_is_paused(engine, prefix, || {
                let unloaded = engine.unload_shard_with(UnloadShardRequest { shard_id: 1 });
                assert!(unloaded.status.ok, "{unloaded:?}");
                assert!(engine.shards.handle(1).is_none());
                assert!(engine.checkpoint_publications.current_catalog_prefix(1).is_none());
                engine.load_shard(1);
                assert!(engine.shards.handle(1).is_some());
                publish_successor(engine, prefix);
            });
            finish_prefix(engine, prefix, true);
        });
    }
}
