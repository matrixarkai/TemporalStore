// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::index_log::{ActiveValidationStep as Step, BEFORE_ACTIVE_FD_DROP, BEFORE_ACTIVE_SCAN};
use std::io::{BufReader, Write};
use std::sync::atomic::{AtomicBool, Ordering};

struct NoRoll;
impl NoRoll {
    fn new() -> Self { crate::index_log::set_index_log_segment_bytes_for_test(Some(0)); Self }
}
impl Drop for NoRoll {
    fn drop(&mut self) { crate::index_log::set_index_log_segment_bytes_for_test(None); }
}

struct Release(Option<std::sync::mpsc::Sender<()>>);
impl Drop for Release {
    fn drop(&mut self) { if let Some(send) = self.0.take() { let _ = send.send(()); } }
}

fn seed(root: &std::path::Path) -> TemporalEngine { TemporalEngine::seed_active_validation_for_test(root) }

fn start(engine: &TemporalEngine, budget: usize) -> CatalogPrefixStep {
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    assert!(plan.safe_to_reclaim, "{plan:?}");
    engine.start_periodic_index_prefix(&plan, budget).unwrap().unwrap()
}

fn resume(engine: &TemporalEngine, budget: usize) -> CatalogPrefixStep {
    engine.resume_periodic_index_prefix(1, budget, &[], &[]).unwrap().unwrap()
}

fn finish(engine: &TemporalEngine, budget: usize, mut frames: usize) -> (usize, crate::index_log::IndexLogGcReport) {
    for _ in 0..4096 {
        match resume(engine, budget) {
            CatalogPrefixStep::Active(Step::Pending { physical_frames }) => {
                assert!(physical_frames > 0 && physical_frames <= budget);
                frames += physical_frames;
            }
            CatalogPrefixStep::Active(Step::Complete { physical_frames, report }) => {
                assert!(physical_frames <= budget);
                return (frames + physical_frames, report);
            }
            _ => panic!("active continuation lost its authority or reservation"),
        }
    }
    panic!("finite captured extent did not finish");
}

fn frames(path: &std::path::Path) -> usize {
    let mut reader = BufReader::new(std::fs::File::open(path).unwrap());
    let mut n = 0;
    while crate::log_framing::read_frame(&mut reader).unwrap().is_some() { n += 1; }
    n
}

fn check(engine: &TemporalEngine) {
    engine.cache().invalidate_shard(1).unwrap();
    for i in 0..32 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: format!("active-{i}") },
        });
        assert!(response.status.ok, "{response:?}");
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![i as u8; 96]) });
    }
}

fn reopen(root: &std::path::Path) {
    let engine = TemporalEngine::with_local_dirs(1 << 20, root.join("fresh-cache"), root.join("blocks"), root.join("indexes"));
    engine.load_shard(1);
    check(&engine);
}

#[test]
fn a_real_base_grant_validates_a_fixed_extent_before_any_mark() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    let log = engine.index_log_store();
    let count = frames(&log.active_validation_path_for_test(1));
    assert!(count > 5);
    let mark = log.active_validation_mark_for_test(1);
    assert!(matches!(start(&engine, 5), CatalogPrefixStep::Active(Step::Pending { physical_frames: 5 })));
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 2);
    // A queued suffix is flushed by the ordinary store API, not inserted by a fixture.
    log.refresh_meta(1).unwrap();
    assert!(log.record_count(1).unwrap() > count);
    let (read, report) = finish(&engine, 5, 5);
    assert_eq!(read, 2 * (count + 1), "one full validation and one fixed-source rewrite pass");
    assert!(report.records_removed > 0);
    assert_eq!(report.records_before, count + 1);
    assert!(!report.rewrite_skipped);
    assert!(report.bytes_copied > 0);
    assert!(report.bytes_after < report.bytes_before);
    assert_eq!(log.active_validation_files_for_test(), 0);
    check(&engine);
    drop(log);
    drop(engine);
    reopen(root.path());
}

#[test]
fn compatible_dump_and_base_publications_keep_the_same_validation_progress() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let count = frames(&log.active_validation_path_for_test(1));
    assert!(matches!(start(&engine, 3), CatalogPrefixStep::Active(Step::Pending { physical_frames: 3 })));
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    engine.flush_shard_index(1);
    assert_eq!(log.active_validation_files_for_test(), 2);
    let with_late_publication = frames(&log.active_validation_path_for_test(1));
    let (read, _) = finish(&engine, 3, 3);
    assert!(with_late_publication >= count);
    assert_eq!(read, 2 * with_late_publication, "validate then rewrite the finite publication extent");
    assert_eq!(log.active_validation_files_for_test(), 0);
    check(&engine);
}

#[test]
fn a_parked_active_reader_allows_peer_writes_and_refuses_a_second_resume() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.load_shard(2);
    let log = engine.index_log_store();
    // Planning can write accepted queued records before the fixed source is captured.
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    assert!(plan.safe_to_reclaim, "{plan:?}");
    let captured_frames = frames(&log.active_validation_path_for_test(1));
    assert!(captured_frames > 0);
    let path = log.active_validation_path_for_test(1);
    let captured_bytes = std::fs::read(&path).unwrap();
    let mut input = captured_bytes.as_slice();
    let mut captured_last = 0;
    let mut captured_meta = None;
    let mut captured_count = 0;
    while let Some((_, payload)) = crate::log_framing::read_frame(&mut input).unwrap() {
        let head: crate::index_log::IndexRecordHead = crate::index_log::decode_index_payload(&payload).unwrap();
        assert_eq!(head.shard_id, 1);
        assert!(head.sequence > captured_last);
        captured_last = head.sequence;
        captured_count += 1;
        if crate::index_log::index_payload_shape(&payload) == Some(crate::index_log::INDEX_LOG_SHAPE_DELTA) {
            let record: crate::index_log::IndexDeltaRecord = crate::index_log::decode_index_payload(&payload).unwrap();
            if let Some(meta) = record.meta { captured_meta = Some(meta); }
        }
    }
    assert_eq!(captured_count, captured_frames);
    let captured_meta = captured_meta.expect("the real seed recorded its dumped frontier");
    let owned = |meta: &crate::index_log::MetaItem| {
        meta.slabs.iter().filter(|slab| slab.owner_shard_id == Some(1)).cloned()
            .map(|mut slab| { slab.version = 0; slab }).collect::<Vec<_>>()
    };
    let current_owned = engine.block_store.shard_meta_slab_catalog(1, 0).into_iter()
        .filter(|slab| slab.owner_shard_id == Some(1)).collect::<Vec<_>>();
    assert!(!current_owned.is_empty());
    assert!(current_owned.iter().map(|slab| slab.physical_bytes).sum::<u64>()
        > owned(&captured_meta).iter().map(|slab| slab.physical_bytes).sum::<u64>(),
        "the seed appended real slab bytes after its last catalog recording");
    let mut finite_frames = captured_frames;
    let mark = log.active_validation_mark_for_test(1);
    assert!(matches!(engine.start_periodic_index_prefix(&plan, 1).unwrap().unwrap(),
        CatalogPrefixStep::Active(Step::Pending { .. })));
    assert_eq!(frames(&log.active_validation_path_for_test(1)), captured_frames,
        "admission must keep the prepared physical source extent");
    std::thread::scope(|scope| {
        let (arrive, entered) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let release = Release(Some(release));
        let worker_engine = &engine;
        let worker = scope.spawn(move || {
            BEFORE_ACTIVE_SCAN.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
                arrive.send(()).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(10)).expect("explicit reader release");
            })));
            resume(worker_engine, 1)
        });
        entered.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(engine.index_log_store().active_validation_writer_available_for_test(1));
        assert!(matches!(resume(&engine, 1), CatalogPrefixStep::Active(Step::Busy)));
        let peer = engine.execute(ExecuteRequest {
            shard_id: 2, command: Command::StringSet { key: "peer".into(), value: b"peer-visible".to_vec() },
        });
        assert!(peer.status.ok, "{peer:?}");
        let wal = engine.write_ahead_log_store();
        wal.commit_barrier(2, wal.stats(2).last_sequence).unwrap();
        // Peer publication records the physical namespace before publishing the
        // changed catalog for shard 1's earlier payload appends.
        let after_peer = std::fs::read(&path).unwrap();
        assert!(after_peer.starts_with(&captured_bytes), "the captured prefix must remain byte-exact");
        let mut suffix = &after_peer[captured_bytes.len()..];
        let mut next_meta = |sequence| {
            let (_, payload) = crate::log_framing::read_frame(&mut suffix).unwrap()?;
            assert_eq!(crate::index_log::index_payload_shape(&payload), Some(crate::index_log::INDEX_LOG_SHAPE_DELTA));
            let record: crate::index_log::IndexDeltaRecord = crate::index_log::decode_index_payload(&payload).unwrap();
            assert_eq!(record.shard_id, 1);
            assert_eq!(record.sequence, sequence);
            assert!(record.items.is_empty() && record.key_states.is_empty()
                && record.relocated_from.is_empty() && record.relocated_elements.is_empty());
            assert_eq!(record.applied_wal_sequence, None);
            let meta = record.meta.expect("each late frame must be a metadata publication");
            assert_eq!(meta.start_wal_sequence, captured_meta.start_wal_sequence);
            assert_eq!(meta.dumped_wal_sequence, captured_meta.dumped_wal_sequence);
            assert_eq!(meta.dumped_index_sequence, captured_meta.dumped_index_sequence);
            Some(meta)
        };
        let physical = next_meta(captured_last + 1).expect("physical namespace publication");
        assert_eq!(physical.version, captured_meta.version + 1);
        assert_eq!(physical.slab_version, captured_meta.slab_version);
        assert_eq!(owned(&physical), owned(&captured_meta));
        assert!(!physical.physical_namespace.is_empty());
        let meta = next_meta(captured_last + 2).expect("owned slab catalog publication");
        assert_eq!(meta.version, captured_meta.version + 2);
        assert_eq!(meta.slab_version, captured_meta.slab_version + 1);
        assert_eq!(meta.physical_namespace, physical.physical_namespace);
        assert_eq!(owned(&meta), current_owned);
        assert!(meta.slabs.iter().all(|slab| slab.owner_shard_id != Some(2)));
        let mut appended = 2;
        while let Some(physical) = next_meta(captured_last + appended + 1) {
            appended += 1;
            assert_eq!(physical.version, captured_meta.version + appended);
            assert_eq!(physical.slab_version, meta.slab_version);
            assert_eq!(physical.slabs, meta.slabs);
            assert!(!physical.physical_namespace.is_empty());
        }
        assert!(suffix.is_empty(), "no partial physical suffix is permitted");
        finite_frames = captured_frames + usize::try_from(appended).unwrap();
        assert_eq!(frames(&path), finite_frames);
        let slot = engine.pass_slot(1);
        let install = slot.lock().unwrap();
        drop(release);
        assert!(matches!(worker.join().unwrap(), CatalogPrefixStep::Active(Step::Pending { .. })));
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        drop(install);
    });
    let (read, report) = finish(&engine, 8, 2);
    assert_eq!(read, 2 * finite_frames, "validate and rewrite exactly the finite source sealed after peer publication");
    assert_eq!(report.records_before, finite_frames);
    assert!(report.records_removed > 0);
    assert_eq!(engine.execute(ExecuteRequest { shard_id: 2, command: Command::StringGet { key: "peer".into() } }).response,
        CommandResponse::Bytes { value: Some(b"peer-visible".to_vec()) });
    drop(log); drop(engine);
    reopen(root.path());
    let peer = TemporalEngine::with_local_dirs(1 << 20, root.path().join("peer-cache"), root.path().join("blocks"), root.path().join("indexes"));
    peer.load_shard(2);
    assert_eq!(peer.execute(ExecuteRequest { shard_id: 2, command: Command::StringGet { key: "peer".into() } }).response,
        CommandResponse::Bytes { value: Some(b"peer-visible".to_vec()) });
}

#[test]
fn a_lower_follower_cut_and_a_real_roll_refuse_saved_active_eligibility() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let mark = log.active_validation_mark_for_test(1);
    start(&engine, 1);
    let follower = crate::engine::reports::BucketDumpFollowerReplayCursor {
        shard_id: 1, wal_sequence: 0, index_log_sequence: 0, ..Default::default()
    };
    let step = engine.resume_periodic_index_prefix(1, 1, &[follower], &[]).unwrap().unwrap();
    assert!(matches!(step, CatalogPrefixStep::Pinned | CatalogPrefixStep::Active(Step::Blocked | Step::Stale)));
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 0);
    engine.flush_shard_index(1);
    start(&engine, 1);
    crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
    log.refresh_meta(1).unwrap();
    log.record_count(1).unwrap();
    crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
    assert!(log.piece_count(1) > 1, "roll control needs a real sealed piece");
    let step = resume(&engine, 1);
    assert!(matches!(step, CatalogPrefixStep::Active(Step::Pending { .. })),
        "a real seal preserves the fixed source inode, not stale active-name eligibility");
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    let (_, report) = finish(&engine, 200, 0);
    assert!(report.records_removed > 0);
    assert_eq!(log.active_validation_files_for_test(), 0);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn closing_an_owner_drops_the_scan_off_publication_and_writer_guards() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    start(&engine, 1);
    let log = engine.index_log_store();
    let observed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&observed);
    let copy = engine.clone();
    BEFORE_ACTIVE_FD_DROP.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
        assert!(!copy.checkpoint_publications.active_publication_is_locked_for_test(1));
        assert!(copy.index_log_store().active_validation_writer_available_for_test(1));
        flag.store(true, Ordering::Release);
    })));
    assert!(engine.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 1 }).status.ok);
    assert!(observed.load(Ordering::Acquire));
    assert_eq!(log.active_validation_files_for_test(), 0);
    engine.load_shard(1);
    check(&engine);
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    start(&engine, 1);
    std::thread::scope(|scope| {
        let (arrive, entered) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let release = Release(Some(release));
        let worker_engine = &engine;
        let worker = scope.spawn(move || {
            BEFORE_ACTIVE_SCAN.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
                arrive.send(()).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(10)).expect("explicit old reader release");
            })));
            worker_engine.resume_periodic_index_prefix(1, 1, &[], &[])
        });
        entered.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(engine.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 1 }).status.ok);
        engine.load_shard(1);
        check(&engine);
        engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
        assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Busy)));
        drop(release);
        assert!(worker.join().unwrap().is_err());
    });
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert!(matches!(resume(&engine, 1), CatalogPrefixStep::Active(Step::Pending { .. })));
    finish(&engine, 8, 1);
}

#[test]
fn a_failed_index_scan_counts_the_bad_frame_without_charging_unused_capacity() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let path = log.active_validation_path_for_test(1);
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    assert!(plan.safe_to_reclaim);
    let count = frames(&path);
    assert!((2..=200).contains(&count));
    let saved = std::fs::read(&path).unwrap();
    let mut damaged = saved.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, damaged).unwrap();
    let mark = log.active_validation_mark_for_test(1);
    assert!(matches!(engine.start_periodic_index_prefix(&plan, 1).unwrap().unwrap(), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    let mut scanned = usize::MAX;
    assert!(engine.resume_periodic_index_prefix_metered(1, 200, &[], &[], &mut scanned).is_err());
    assert_eq!(scanned, count - 1);
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert!(engine.resume_periodic_index_prefix_metered(1, 0, &[], &[], &mut scanned).unwrap().is_none());
    assert_eq!(scanned, 0);
    std::fs::write(path, saved).unwrap();
    drop(log);
    drop(engine);
    reopen(root.path());
}

#[test]
fn late_corruption_or_a_torn_header_never_turns_a_partial_scan_into_a_mark() {
    for torn in [false, true] {
        let _roll = NoRoll::new();
        let root = tempfile::tempdir().unwrap();
        let engine = seed(root.path());
        let log = engine.index_log_store();
        let plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(plan.safe_to_reclaim);
        let path = log.active_validation_path_for_test(1);
        let raw = std::fs::read(&path).unwrap();
        let mut damaged = raw.clone();
        if torn {
            let mut reader = BufReader::new(raw.as_slice());
            let mut begin = 0;
            let mut offset = 0;
            while let Some((bytes, _)) = crate::log_framing::read_frame(&mut reader).unwrap() {
                begin = offset; offset += bytes;
            }
            damaged[begin..].fill(b'\n');
            let encoded = crate::log_framing::encode_record(b"tail");
            *damaged.last_mut().unwrap() = encoded[0];
        } else { *damaged.last_mut().unwrap() ^= 1; }
        std::fs::write(&path, &damaged).unwrap();
        let mark = log.active_validation_mark_for_test(1);
        assert!(matches!(engine.start_periodic_index_prefix(&plan, 1).unwrap().unwrap(),
            CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
        let mut failed = false;
        for _ in 0..damaged.len() + 1 {
            if engine.resume_periodic_index_prefix(1, 3, &[], &[]).is_err() { failed = true; break; }
            assert_eq!(log.active_validation_mark_for_test(1), mark);
        }
        assert!(failed, "retained bytes after the first budget must actually be validated");
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        assert_eq!(log.active_validation_files_for_test(), 0);
        std::fs::write(path, raw).unwrap();
        drop(log); drop(engine);
        reopen(root.path());
    }
}

#[test]
fn failed_publication_and_real_append_debt_release_pending_validation_without_a_mark() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    let log = engine.index_log_store();
    let mark = log.active_validation_mark_for_test(1);
    start(&engine, 1);
    let base = engine.index_path(1);
    let saved = base.with_extension("saved");
    std::fs::rename(&base, &saved).unwrap();
    std::fs::create_dir(&base).unwrap();
    engine.flush_shard_index(1); // actual rename refusal, not a fabricated successful publication
    assert!(engine.checkpoint_publications.current_catalog_prefix(1).is_none());
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    std::fs::remove_dir(&base).unwrap();
    std::fs::rename(saved, base).unwrap();
    engine.flush_shard_index(1);
    start(&engine, 1);
    log.fail_active_validation_append_for_test(1, engine.write_ahead_log_store().stats(1).last_sequence);
    assert!(engine.resume_periodic_index_prefix(1, 1, &[], &[]).is_err());
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 0);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn a_folded_durable_cut_is_the_next_application_anchor_without_a_replay_suffix() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    let base_anchor = engine.read_index_base(1).unwrap().expect("durable base is present").0.applied_wal_sequence.unwrap();
    let write = |engine: &TemporalEngine| {
        let _placement = crate::engine::value_once_in_test(false);
        let response = engine.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "active-0".into(), value: vec![0; 96] },
        });
        assert!(response.status.ok, "{response:?}");
    };
    write(&engine);
    let covered = engine.write_ahead_log_store().raw_stats(1).last_sequence;
    assert_eq!(covered, base_anchor + 1);
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    let log = engine.index_log_store();
    log.commit_queued(1).unwrap();
    assert_eq!(engine.read_index_base(1).unwrap().expect("durable base is present").0.applied_wal_sequence, Some(base_anchor),
        "the bucket records, not a rewritten full base, must cover the new cut");
    assert_eq!(log.dumped_wal_sequence(1).unwrap().unwrap().0, covered);
    drop(log);
    drop(engine);

    let engine = TemporalEngine::with_local_dirs(1 << 20, root.path().join("anchor-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    let (loaded, watermark, _, _) = engine.load_durable_index_with_catalog(1, false).unwrap();
    assert_eq!(watermark, covered);
    assert_eq!(loaded.unwrap().checkpoint_wal_sequence(), Some(covered),
        "the exact durable cut skipped by replay must seed the application anchor");
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: u32::MAX, readonly: false,
        table_name: String::new(),
    });
    assert!(response.status.ok, "{response:?}");
    engine.shards.with_state(1, |state| {
        assert_eq!(state.unwrap().checkpoint_wal_sequence(), Some(covered));
    });
    check(&engine);
    write(&engine);
    assert_eq!(engine.write_ahead_log_store().raw_stats(1).last_sequence, covered + 1);
    engine.shards.with_state(1, |state| {
        assert_eq!(state.unwrap().checkpoint_wal_sequence(), Some(covered + 1));
    });
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    check(&engine);
    // An actual application discontinuity still refuses a checkpoint.
    engine.shards.with_state_mut(1, |state| {
        let state = state.unwrap();
        state.note_wal_application(covered + 3, covered + 3);
        assert!(state.checkpoint_wal_sequence().is_none());
    });
    let error = engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap_err();
    assert_eq!(error.code, "checkpoint_unavailable");
    drop(engine);
    reopen(root.path());
}

#[test]
fn physical_whitespace_frames_are_charged_and_descriptor_admission_is_bounded() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let path = log.active_validation_path_for_test(1);
    drop(engine);
    let mut file = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b"\n\n\n").unwrap();
    file.sync_all().unwrap();
    drop(file);
    drop(log);
    let engine = TemporalEngine::with_local_dirs(1 << 20, root.path().join("cache2"), root.path().join("blocks"), root.path().join("indexes"));
    engine.load_shard(1);
    let log = engine.index_log_store();
    // Recovery may seed this optimization. Exercise the uncached-span producer
    // without changing any accepted sequence, root, file identity or queued work.
    log.clear_active_validation_span_for_test(1);
    assert!(!log.active_validation_span_cached_for_test(1));
    let recovered_manifest = engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    let recovered_root = engine.checkpoint_publications.current_catalog_prefix(1)
        .expect("the recovered durable cut supports a completed no-write publication");
    assert!(recovered_root.authority.is_periodic_root());
    assert_eq!(recovered_root.authority.wal_anchor(), recovered_manifest.wal_sequence);
    // The real no-write publisher may seed the span optimization. Keep its
    // authority intact, but start the subsequent physical producer uncached.
    log.clear_active_validation_span_for_test(1);
    assert!(!log.active_validation_span_cached_for_test(1));
    let address = || engine.shards.with_state(1, |state| {
        collect_live_block_entries(state.unwrap()).into_iter()
            .find(|entry| entry.kind.as_str() == "string" && entry.object_key.as_ref() == "active-0")
            .expect("real active-0 placement").address
    });
    let before_address = address();
    let before_wal = engine.write_ahead_log_store().stats(1).last_sequence;
    assert_eq!(recovered_root.authority.wal_anchor(), before_wal);
    {
        struct RestoreFull(bool);
        impl Drop for RestoreFull {
            fn drop(&mut self) { crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|flag| flag.set(self.0)); }
        }
        let _full = RestoreFull(crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|flag| flag.replace(true)));
        let _placement = crate::engine::value_once_in_test(false);
        let response = engine.execute_durable(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: "active-0".into(), value: vec![0; 96] },
        });
        assert!(response.status.ok, "{response:?}");
    }
    let accepted_wal = engine.write_ahead_log_store().raw_stats(1).last_sequence;
    assert_eq!(accepted_wal, before_wal + 1);
    let physical_address = address();
    assert_ne!(physical_address, before_address, "the same-value write must really place a new block");
    assert!(!crate::wal_record::is_wal_resident(physical_address.block_slab_id()));
    let accepted_index = log.stats_without_rescan(1).last_sequence;
    assert!(accepted_index > recovered_manifest.index_log_sequence,
        "the physical write needs a new receipt beyond the recovered publication");
    assert!(!log.active_validation_span_cached_for_test(1),
        "the acknowledged producer must not depend on a prewarmed span cache");
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    assert!(manifest.index_log_sequence >= accepted_index);
    let physical_root = engine.checkpoint_publications.current_catalog_prefix(1).unwrap();
    assert!(physical_root.authority.is_periodic_root(),
        "a cold append receipt, not a warm span cache, must qualify this root");
    assert!(!std::sync::Arc::ptr_eq(&recovered_root.authority, &physical_root.authority),
        "the older completed root cannot stand in for the physical write's publication");
    assert_eq!(physical_root.authority.wal_anchor(), accepted_wal);
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    assert!(plan.safe_to_reclaim, "{plan:?}");
    let records = log.read_delta_records(1, 0).unwrap();
    let receipts: Vec<_> = records.iter().filter(|record| record.applied_wal_sequence == Some(accepted_wal)
        && record.items.iter().any(|item| item.object_key.as_ref() == "active-0"
            && item.entry.as_ref() == Some(&physical_address))).collect();
    assert_eq!(receipts.len(), 1, "the acknowledged physical write needs its own real Index receipt");
    assert!(receipts[0].sequence > 0 && receipts[0].sequence <= manifest.index_log_sequence);
    drop(physical_root);
    drop(recovered_root);
    let mut physical = 0;
    let mut whitespace = 0;
    let mut input = BufReader::new(std::fs::File::open(&path).unwrap());
    while let Some((_, payload)) = crate::log_framing::read_frame(&mut input).unwrap() {
        physical += 1;
        whitespace += usize::from(payload.iter().all(u8::is_ascii_whitespace));
    }
    drop(input);
    assert_eq!(whitespace, 3, "all three actual whitespace frames remain in the source");
    assert_eq!(log.active_validation_mark_for_test(1), 0,
        "the fixture counts the whole untruncated physical source");
    assert_eq!(physical, log.record_count(1).unwrap(),
        "the raw scan includes whitespace, bucket dumps and anchor frames");
    assert!(physical >= records.len() + whitespace,
        "decoded deltas are only a subset of non-whitespace frames");
    assert!(matches!(engine.start_periodic_index_prefix(&plan, 2).unwrap().unwrap(),
        CatalogPrefixStep::Active(Step::Pending { physical_frames: 2 })));
    let (read, _) = finish(&engine, 2, 2);
    assert_eq!(read, 2 * physical);
    check(&engine);

    for shard in 1..=17 {
        if shard == 1 { engine.flush_shard_index(shard); }
        else { engine.seed_active_validation_shard_for_test(shard); }
        let plan = engine.storage_wal_reclaim_plan(shard, [], []);
        assert!(plan.safe_to_reclaim, "{plan:?}");
        let step = engine.start_periodic_index_prefix(&plan, 1).unwrap().unwrap();
        if shard <= 16 { assert!(matches!(step, CatalogPrefixStep::Active(Step::Pending { .. }))); }
        else { assert!(matches!(step, CatalogPrefixStep::Active(Step::Busy))); }
    }
    assert_eq!(log.active_validation_files_for_test(), 32);
    assert!(engine.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 1 }).status.ok);
    assert_eq!(log.active_validation_files_for_test(), 30);
    assert!(matches!(engine.resume_periodic_index_prefix(17, 1, &[], &[]).unwrap().unwrap(),
        CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    assert_eq!(log.active_validation_files_for_test(), 32);
    drop(engine);
    assert_eq!(log.active_validation_files_for_test(), 0);
    drop(log);
    reopen(root.path());
}

#[test]
fn an_export_without_a_completed_recovery_root_cannot_authorize_periodic_retirement() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    // This real export/dump path returns a document but deliberately publishes no file grant.
    engine.create_bucket_dump_manifest(1, []).unwrap();
    assert!(engine.checkpoint_publications.current_catalog_prefix(1).is_none());
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    assert!(plan.safe_to_reclaim, "{plan:?}");
    assert!(engine.start_periodic_index_prefix(&plan, 2).unwrap().is_none());
    let log = engine.index_log_store();
    assert_eq!(log.active_validation_files_for_test(), 0);
    // The explicit one-shot API still accepts its caller's existing numeric plan and removal cap.
    let report = log.gc_before_sequence_limited(1, plan.retain_from_index_log_sequence, 1).unwrap();
    assert!(report.records_before > 1);
    assert!(report.records_removed <= 1);
    assert!(report.rewrite_skipped);
    check(&engine);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn a_survivor_recipient_barrier_allows_owner_and_peer_progress_and_copies_the_late_suffix() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.load_shard(2);
    let log = engine.index_log_store();
    let path = log.active_validation_path_for_test(1);
    let initial = frames(&path);
    assert!(initial <= 200, "the parked recipient control must reach its real barrier in one bounded round");
    let initial_mark = log.active_validation_mark_for_test(1);
    assert!(matches!(start(&engine, 200), CatalogPrefixStep::Active(Step::Pending { physical_frames }) if physical_frames == initial));
    log.refresh_meta(1).unwrap();
    log.commit_queued(1).unwrap();
    let captured = frames(&path);
    assert_eq!(captured, initial + 1, "one real late frame before source seal");
    std::thread::scope(|scope| {
        let (arrive, arrived) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let release = Release(Some(release));
        let worker_engine = &engine;
        let worker = scope.spawn(move || {
            crate::index_log::BEFORE_SURVIVOR_BARRIER.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    arrive.send(()).unwrap();
                    wait.recv_timeout(std::time::Duration::from_secs(10)).expect("explicit recipient release");
                }));
            });
            finish(worker_engine, 200, initial)
        });
        arrived.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(log.active_validation_writer_available_for_test(1));
        assert!(!engine.checkpoint_publications.active_publication_is_locked_for_test(1));
        assert_eq!(log.active_validation_mark_for_test(1), initial_mark);
        for shard_id in [1, 2] {
            let response = engine.execute(ExecuteRequest { shard_id,
                command: Command::StringSet { key: "recipient-late".into(), value: b"accepted-after-capture".to_vec() } });
            assert!(response.status.ok, "{response:?}");
            let wal = engine.write_ahead_log_store();
            wal.commit_barrier(shard_id, wal.stats(shard_id).last_sequence).unwrap();
            log.commit_queued(shard_id).unwrap();
        }
        let sealed = log.validation_source_path_for_test(1);
        assert_ne!(sealed, path);
        assert_eq!(frames(&sealed), captured, "post-seal producers cannot extend the GC source");
        assert!(frames(&path) > 0, "same-owner writes use the live successor");
        drop(release);
        let (read, report) = worker.join().unwrap();
        assert_eq!(read, 2 * captured);
        assert!(!report.rewrite_skipped);
        assert!(report.records_removed > 0 && report.bytes_copied > 0);
        assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    });
    check(&engine);
    drop(log); drop(engine);
    let reopened = TemporalEngine::with_local_dirs(1 << 20, root.path().join("recipient-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    for shard_id in [1, 2] {
        reopened.load_shard(shard_id);
        assert_eq!(reopened.execute(ExecuteRequest { shard_id,
            command: Command::StringGet { key: "recipient-late".into() } }).response,
            CommandResponse::Bytes { value: Some(b"accepted-after-capture".to_vec()) });
    }
    check(&reopened);
}

#[test]
fn a_failed_real_recipient_barrier_cannot_retire_the_source_or_leak_its_admission() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let path = log.active_validation_path_for_test(1);
    let original = std::fs::read(&path).unwrap();
    let mark = log.active_validation_mark_for_test(1);
    log.fail_survivor_barrier_for_test();
    assert!(matches!(start(&engine, 200), CatalogPrefixStep::Active(Step::Pending { .. })));
    let error = match engine.resume_periodic_index_prefix(1, 200, &[], &[]) {
        Err(error) => error,
        _ => panic!("a real replacement ticket must reach the injected barrier"),
    };
    assert!(error.to_string().contains("injected survivor barrier failure"));
    assert_eq!(std::fs::read(log.validation_source_path_for_test(1)).unwrap(), original);
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    assert!(std::fs::read_dir(path.parent().unwrap()).unwrap().all(|entry| {
        !entry.unwrap().file_name().to_string_lossy().contains("survivors-")
    }));
    engine.flush_shard_index(1);
    let first = start(&engine, 1);
    assert!(matches!(first, CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    let (_, report) = finish(&engine, 200, 1);
    assert!(!report.rewrite_skipped);
    assert!(report.records_removed > 0 && report.bytes_copied > 0);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn survivor_rewrite_crosses_a_retained_meta_without_reordering_its_typed_records() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = {
        struct RestoreFull(bool);
        impl Drop for RestoreFull {
            fn drop(&mut self) {
                crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|flag| flag.set(self.0));
            }
        }
        let _full = RestoreFull(crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|flag| flag.replace(true)));
        seed(root.path())
    };
    let log = engine.index_log_store();
    let source = log.read_delta_records(1, 0).unwrap().into_iter().find(|record| {
        record.meta.is_none() && record.key_states.is_empty()
            && record.relocated_from.is_empty() && record.relocated_elements.is_empty()
            && record.applied_wal_sequence.is_some() && !record.items.is_empty()
            && record.items.iter().all(|item| item.kind == crate::index_log::IndexItemKind::Block
                && item.model_id == "string" && !item.deleted
                && item.entry.as_ref().is_some_and(|entry|
                    !crate::wal_record::is_wal_resident(entry.block_slab_id())))
    }).expect("real seed writes must provide a physical String Index carrier");
    // Restate actual accepted placements, not invented block IDs or WAL positions.
    let before_meta = log.append_delta(1, source.items.clone(), Vec::new(),
        source.applied_wal_sequence, None, source.upsert.clone(), true).unwrap();
    let retained_meta = log.refresh_meta(1).unwrap();
    log.commit_queued(1).unwrap();
    let after_meta = log.append_delta(1, source.items.clone(), Vec::new(),
        source.applied_wal_sequence, None, source.upsert.clone(), true).unwrap();
    let tail = log.append_delta(1, source.items.clone(), Vec::new(),
        source.applied_wal_sequence, None, source.upsert.clone(), true).unwrap();
    assert!(before_meta < retained_meta && retained_meta < after_meta && after_meta < tail);
    let meta = log.read_delta_records(1, 0).unwrap().into_iter()
        .find(|record| record.sequence == retained_meta).unwrap();
    assert!(meta.meta.is_some());
    engine.flush_shard_index(1);
    assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    let (_, report) = finish(&engine, 200, 1);
    assert!(!report.rewrite_skipped && report.bytes_copied > 0);
    assert!(report.records_removed >= 2);
    let after = log.read_delta_records(1, 0).unwrap();
    assert!(!after.iter().any(|record| record.sequence == before_meta || record.sequence == after_meta));
    assert_eq!(after.iter().find(|record| record.sequence == retained_meta), Some(&meta));
    assert!(after.windows(2).all(|pair| pair[0].sequence < pair[1].sequence));
    assert_eq!(after.last().unwrap().sequence, tail, "retain the real source sequence carrier");
    let next = log.append_delta(1, source.items, Vec::new(), source.applied_wal_sequence,
        None, source.upsert, true).unwrap();
    assert!(next > tail);
    check(&engine);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn failed_postrename_sync_keeps_the_durable_recipient_and_the_old_read_descriptor() {
    use std::io::Read;
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let path = log.active_validation_path_for_test(1);
    let original = std::fs::read(&path).unwrap();
    let mut reader = std::fs::File::open(&path).unwrap();
    log.fail_survivor_install_sync_for_test();
    assert!(matches!(start(&engine, 200), CatalogPrefixStep::Active(Step::Pending { .. })));
    let error = match engine.resume_periodic_index_prefix(1, 200, &[], &[]) {
        Err(error) => error,
        _ => panic!("actual rename must reach its directory barrier failure"),
    };
    assert!(error.to_string().contains("injected survivor install directory sync failure"));
    let installed = std::fs::read(log.validation_source_path_for_test(1)).unwrap();
    assert!(!installed.is_empty() && installed.len() < original.len());
    let mut held = Vec::new();
    reader.read_to_end(&mut held).unwrap();
    assert_eq!(held, original, "the pre-existing reader still owns its exact original inode");
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    assert!(engine.checkpoint_publications.current_catalog_prefix(1).is_none());
    check(&engine);
    drop(reader); drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn a_real_full_base_covers_feature_and_ttl_state_without_erasing_late_mutations() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    {
        struct RestoreFull(bool);
        impl Drop for RestoreFull {
            fn drop(&mut self) {
                crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|flag| flag.set(self.0));
            }
        }
        let _full = RestoreFull(crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|flag| flag.replace(true)));
        for command in [
            Command::StringSetEx { key: "full-ttl".into(), value: b"ttl-original".to_vec(), ttl_ms: 600_000 },
            Command::FeatureAppendWithTtl { key: "full-feature".into(),
                points: vec![crate::types::FeaturePoint { timestamp_ms: 10, value: b"point-10".to_vec() }],
                ttl_ms: 600_000 },
        ] {
            let response = engine.execute(ExecuteRequest { shard_id: 1, command });
            assert!(response.status.ok, "{response:?}");
        }
    }
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    let log = engine.index_log_store();
    log.refresh_meta(1).unwrap();
    log.commit_queued(1).unwrap();
    let typed_sequences: Vec<_> = log.read_delta_records(1, 0).unwrap().into_iter()
        .filter(|record| record.applied_wal_sequence.is_some() && record.key_states.iter().any(|blob|
            matches!(blob.get("key").and_then(serde_json::Value::as_str), Some("full-feature" | "full-ttl"))))
        .map(|record| record.sequence).collect();
    assert!(!typed_sequences.is_empty(), "real commands must produce nonempty typed TTL/model state");
    let deadlines = engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        [*state.expires_at_ms().get("full-ttl").unwrap(), *state.expires_at_ms().get("full-feature").unwrap()]
    });
    engine.flush_shard_index(1);
    let image = decode_index_bytes(&std::fs::read(engine.index_path(1)).unwrap()).unwrap();
    assert_eq!(image.expires_at_ms().get("full-ttl"), Some(&deadlines[0]));
    assert_eq!(image.expires_at_ms().get("full-feature"), Some(&deadlines[1]));
    assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    // Actual acknowledged writes after this captured base must survive the GC.
    for command in [
        Command::StringSet { key: "full-ttl".into(), value: b"ttl-later".to_vec() },
        Command::FeatureAppend { key: "full-feature".into(),
            points: vec![crate::types::FeaturePoint { timestamp_ms: 20, value: b"point-20".to_vec() }] },
    ] {
        let response = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{response:?}");
    }
    log.commit_queued(1).unwrap();
    let (_, report) = finish(&engine, 200, 1);
    assert!(!report.rewrite_skipped && report.records_removed > 0);
    let physical = log.physical_survivor_sequences_for_test(1);
    assert!(typed_sequences.iter().all(|old| !physical.contains(old)),
        "full model/TTL rows, not only clean physical String rows, must actually leave the file");
    drop(log); drop(engine);
    let fresh = TemporalEngine::with_local_dirs(1 << 20, root.path().join("full-base-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    fresh.load_shard(1);
    assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key: "full-ttl".into() } }).response,
        CommandResponse::Bytes { value: Some(b"ttl-later".to_vec()) });
    assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1, command: Command::FeatureQuery {
        key: "full-feature".into(), start_ms: 0, end_ms: u64::MAX, count: None } }).response,
        CommandResponse::FeaturePoints { points: vec![
            crate::types::FeaturePoint { timestamp_ms: 10, value: b"point-10".to_vec() },
            crate::types::FeaturePoint { timestamp_ms: 20, value: b"point-20".to_vec() },
        ] });
    assert_eq!(fresh.shards.with_state(1, |state| *state.unwrap().expires_at_ms().get("full-feature").unwrap()), deadlines[1]);
    check(&fresh);
}

#[test]
fn actual_compaction_placements_retire_only_after_the_consuming_base_is_durable() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let frontier = engine.checkpoint_publications.current_catalog_prefix(1).unwrap();
    let before: Vec<_> = (0..32).map(|i| engine.string_block_address(1, &format!("active-{i}")).unwrap()).collect();
    let drain: std::collections::BTreeSet<_> = before.iter().map(|address| {
        assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
        address.block_slab_id()
    }).collect();
    engine.block_store().roll_slab_for_shard(1).unwrap();
    engine.compact_shard_blocks_slice(1, &drain, 1).unwrap();
    assert!((0..32).any(|i| engine.string_block_address(1, &format!("active-{i}")).unwrap() != before[i]),
        "the real slice must install at least one physically copied placement");
    let log = engine.index_log_store();
    let actual_records: Vec<_> = log.read_delta_records(1, 0).unwrap().into_iter()
        .filter(|record| !record.relocated_from.is_empty()).collect();
    let relocated: Vec<_> = actual_records.iter().map(|record| record.sequence).collect();
    assert!(!relocated.is_empty(), "actual owner adoption must append a real relocation receipt");
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        assert!(snapshot_relocation_inputs_are_known(state, &actual_records[0]));
        let mut unknown = actual_records[0].clone();
        unknown.items[0].model_id = "unrecognized-model".into();
        unknown.relocated_from[0].model_id = "unrecognized-model".into();
        assert!(!snapshot_relocation_inputs_are_known(state, &unknown));
        let mut mismatched = actual_records[0].clone();
        mismatched.items[0].object_id = mismatched.items[0].object_id.wrapping_add(1);
        assert!(!snapshot_relocation_inputs_are_known(state, &mismatched));
    });
    // Without a consumed full base the frontier grant cannot elide placements.
    let records = log.read_delta_records(1, 0).unwrap();
    for record in records.iter().filter(|record| relocated.contains(&record.sequence)) {
        assert!(!frontier.authority.reflects_survivor_record(record, u64::MAX));
    }
    drop(frontier);
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    engine.flush_shard_index(1);
    let base = engine.checkpoint_publications.current_catalog_prefix(1).unwrap();
    for record in log.read_delta_records(1, 0).unwrap().iter().filter(|record| relocated.contains(&record.sequence)) {
        assert!(base.authority.reflects_survivor_record(record, base.authority.wal_anchor()));
    }
    drop(base);
    assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    let (_, report) = finish(&engine, 200, 1);
    assert!(!report.rewrite_skipped && report.records_removed > 0);
    let physical = log.physical_survivor_sequences_for_test(1);
    assert!(relocated.iter().all(|sequence| !physical.contains(sequence)));
    check(&engine);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn a_bucket_frontier_cannot_inherit_a_full_base_model_or_placement_decision() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    let log = engine.index_log_store();
    let mark = log.active_validation_mark_for_test(1);
    assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    assert_eq!(log.active_validation_files_for_test(), 2);
    // Same owner and nondecreasing numeric cuts are insufficient: the new real
    // bucket receipt does not carry the previous full-base model/placement scope.
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    let physical = frames(&log.active_validation_path_for_test(1));
    assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    let (read, _) = finish(&engine, 200, 1);
    assert_eq!(read, 2 * physical, "scope loss starts new full validation and rewrite passes");
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn a_fixed_survivor_source_finishes_while_every_round_accepts_another_owner_write() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    let log = engine.index_log_store();
    let active = log.active_validation_path_for_test(1);
    assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    let mut sealed = None;
    let mut after_seal = 0;
    let mut final_value = Vec::new();
    let mut completed = false;
    for round in 1u64..4096 {
        final_value = round.to_le_bytes().repeat(16);
        let response = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: "continuous-owner".into(), value: final_value.clone() } });
        assert!(response.status.ok, "{response:?}");
        log.commit_queued(1).unwrap();
        if sealed.is_some() { after_seal += 1; }
        let step = resume(&engine, 1);
        match step {
            CatalogPrefixStep::Active(Step::Pending { physical_frames }) => {
                assert_eq!(physical_frames, 1);
                let path = log.validation_source_path_for_test(1);
                if path != active {
                    let len = std::fs::metadata(&path).unwrap().len();
                    if let Some((prior, end)) = &sealed {
                        assert_eq!((&path, len), (prior, *end), "accepted traffic cannot move the source end");
                    } else { sealed = Some((path, len)); }
                }
            }
            CatalogPrefixStep::Active(Step::Complete { physical_frames, report }) => {
                assert!(physical_frames <= 1);
                assert!(after_seal > 1, "keep acknowledging writes throughout the sealed scan");
                assert!(report.records_removed > 0 && !report.rewrite_skipped);
                assert!(report.bytes_after < report.bytes_before);
                assert_eq!(report.bytes_before, sealed.as_ref().unwrap().1);
                assert!(frames(&active) > 0, "the newer live suffix is a different physical piece");
                completed = true;
                break;
            }
            _ => panic!("acknowledged same-owner traffic prevented fixed-source progress"),
        }
    }
    assert!(completed, "finite source must finish despite a new write before every round");
    let sequences = log.physical_survivor_sequences_for_test(1);
    assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    let wal = engine.write_ahead_log_store();
    wal.commit_barrier(1, wal.stats(1).last_sequence).unwrap();
    drop(wal);
    check(&engine);
    drop(log); drop(engine);
    let fresh = TemporalEngine::with_local_dirs(1 << 20, root.path().join("continuous-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    fresh.load_shard(1);
    check(&fresh);
    assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "continuous-owner".into() } }).response,
        CommandResponse::Bytes { value: Some(final_value) });
}

#[test]
fn sealing_does_not_flush_or_rename_accepted_queued_records_into_the_old_source() {
    let _roll = NoRoll::new();
    let _background = crate::index_log::flusher_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    let log = engine.index_log_store();
    let active = log.active_validation_path_for_test(1);
    let original = std::fs::read(&active).unwrap();
    let initial = frames(&active);
    assert!(initial <= 200);
    let source_last = *log.physical_survivor_sequences_for_test(1).last().unwrap();
    assert!(matches!(start(&engine, 200), CatalogPrefixStep::Active(Step::Pending { physical_frames }) if physical_frames == initial));
    let queued = {
        let _grouped = crate::index_log::group_write_in_test(true);
        log.refresh_meta(1).unwrap()
    };
    assert!(queued > source_last);
    assert_eq!(log.validation_queued_for_test(1), 1);
    assert_eq!(std::fs::read(&active).unwrap(), original);
    let report = match resume(&engine, 200) {
        CatalogPrefixStep::Active(Step::Complete { physical_frames, report }) if physical_frames == initial => report,
        _ => panic!("the queued logical sequence is not part of the sealed physical source"),
    };
    assert!(report.records_removed > 0);
    assert_eq!(report.records_before, initial);
    assert_eq!(log.validation_queued_for_test(1), 1, "GC cannot hide a queue drain in preparation");
    assert!(!active.exists(), "no empty successor is created until an actual producer writes");
    let sealed = log.validation_source_path_for_test(1);
    assert_ne!(sealed, active);
    log.commit_queued(1).unwrap();
    assert_eq!(log.validation_queued_for_test(1), 0);
    assert_eq!(frames(&active), 1);
    let sequences = log.physical_survivor_sequences_for_test(1);
    assert_eq!(sequences.last(), Some(&queued));
    assert!(sequences.contains(&source_last), "sealed endpoint carrier survives physical rewrite");
    assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]));
    check(&engine);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn survivor_rewrite_restates_actual_latest_metadata_without_fresh_sequence_or_wal_anchor() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let older = log.refresh_meta(1).unwrap();
    let newer = log.refresh_meta(1).unwrap();
    log.commit_queued(1).unwrap();
    {
        let _placement = crate::engine::value_once_in_test(false);
        let response = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: "metadata-owner".into(), value: b"real-dump-progress".to_vec() } });
        assert!(response.status.ok, "{response:?}");
    }
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    engine.flush_shard_index(1);
    let before = log.read_delta_records(1, 0).unwrap();
    let latest = before.iter().rev().find(|record| record.meta.is_some()).unwrap().clone();
    let catalog = before.iter().rev().find(|record|
        record.meta.as_ref().is_some_and(|meta| !meta.slabs.is_empty())).cloned();
    assert!(latest.sequence > newer && newer > older);
    let tail = before.last().unwrap().sequence;
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    assert!(plan.safe_to_reclaim);
    assert!(newer < plan.retain_from_index_log_sequence, "real durable frontier must cover the old metadata");
    assert!(matches!(start(&engine, 1), CatalogPrefixStep::Active(Step::Pending { .. })));
    let (_, report) = finish(&engine, 200, 1);
    assert!(report.records_removed > 0 && !report.rewrite_skipped);
    let after = log.read_delta_records(1, 0).unwrap();
    assert!(!after.iter().any(|record| record.sequence == older || record.sequence == newer));
    assert_eq!(after.iter().find(|record| record.sequence == latest.sequence), Some(&latest),
        "copy the exact existing metadata payload and sequence, not a guessed current snapshot");
    if let Some(catalog) = &catalog {
        assert_eq!(after.iter().find(|record| record.sequence == catalog.sequence), Some(catalog));
    }
    assert_eq!(after.last().unwrap().sequence, tail, "GC must not allocate a new logical sequence");
    check(&engine);
    let expected_catalog = log.latest_slab_catalog(1).unwrap();
    let expected_frontier = log.dumped_wal_sequence(1).unwrap();
    drop(log); drop(engine);
    {
        // Check the rewrite before shard adoption can publish a new slab inventory.
        let durable = LocalIndexLogStore::new(root.path().join("indexes").join("indexlogs"));
        assert_eq!(durable.read_delta_records(1, 0).unwrap(), after);
        assert_eq!(durable.latest_slab_catalog(1).unwrap(), expected_catalog);
    }
    let fresh = TemporalEngine::with_local_dirs(1 << 20, root.path().join("metadata-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    fresh.load_shard(1);
    check(&fresh);
    assert_eq!(fresh.index_log_store().dumped_wal_sequence(1).unwrap(), expected_frontier);
    assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "metadata-owner".into() } }).response,
        CommandResponse::Bytes { value: Some(b"real-dump-progress".to_vec()) });
}

fn advance_to_sealed_source(engine: &TemporalEngine) -> std::path::PathBuf {
    let log = engine.index_log_store();
    let active = log.active_validation_path_for_test(1);
    assert!(matches!(start(engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
    for _ in 0..4096 {
        assert!(matches!(resume(engine, 1), CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
        let path = log.validation_source_path_for_test(1);
        if path != active { return path; }
    }
    panic!("real fixed source did not seal");
}

#[test]
fn a_lower_cut_after_the_source_seal_discards_progress_without_retiring_bytes() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let mark = log.active_validation_mark_for_test(1);
    let source = advance_to_sealed_source(&engine);
    let original = std::fs::read(&source).unwrap();
    assert_eq!(log.active_validation_files_for_test(), 2);
    let follower = crate::engine::reports::BucketDumpFollowerReplayCursor {
        shard_id: 1, wal_sequence: 0, index_log_sequence: 0, ..Default::default()
    };
    assert!(matches!(engine.resume_periodic_index_prefix(1, 1, &[follower], &[]).unwrap().unwrap(),
        CatalogPrefixStep::Pinned | CatalogPrefixStep::Active(Step::Blocked | Step::Stale)));
    assert_eq!(std::fs::read(&source).unwrap(), original);
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    check(&engine);
    drop(log); drop(engine);
    reopen(root.path());
}

#[test]
fn unload_after_a_real_source_seal_releases_the_cursor_before_same_id_recovery() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let source = advance_to_sealed_source(&engine);
    assert!(source.exists());
    assert_eq!(log.active_validation_files_for_test(), 2);
    let copy = engine.clone();
    let observed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&observed);
    BEFORE_ACTIVE_FD_DROP.with(|hook| *hook.borrow_mut() = Some(Box::new(move || {
        assert!(!copy.checkpoint_publications.active_publication_is_locked_for_test(1));
        assert!(copy.index_log_store().active_validation_writer_available_for_test(1));
        flag.store(true, Ordering::Release);
    })));
    assert!(engine.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 1 }).status.ok);
    assert!(observed.load(Ordering::Acquire));
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    engine.load_shard(1);
    check(&engine);
    let response = engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringSet { key: "replacement-owner".into(), value: b"after-fixed-source".to_vec() } });
    assert!(response.status.ok, "{response:?}");
    let wal = engine.write_ahead_log_store();
    wal.commit_barrier(1, wal.stats(1).last_sequence).unwrap();
    drop(wal); drop(log); drop(engine);
    let fresh = TemporalEngine::with_local_dirs(1 << 20, root.path().join("sealed-reload-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    fresh.load_shard(1);
    check(&fresh);
    assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "replacement-owner".into() } }).response,
        CommandResponse::Bytes { value: Some(b"after-fixed-source".to_vec()) });
}

#[test]
fn a_fixed_session_rewrites_later_pieces_without_crossing_an_earlier_retained_claim() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let protected_meta = log.read_delta_records(1, 0).unwrap().into_iter().rev()
        .find(|row| row.meta.is_some()).expect("seed publishes a real frontier record");
    // Roll only at explicit producer boundaries; every later piece has several
    // actual physically placed records, not one endpoint-only test artifact.
    for piece in 0..4u8 {
        crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
        log.refresh_meta(1).unwrap();
        log.commit_queued(1).unwrap();
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        let _placement = crate::engine::value_once_in_test(false);
        for row in 0..8u8 {
            let response = engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: format!("session-{piece}-{row}"), value: vec![piece * 8 + row; 128] } });
            assert!(response.status.ok, "{response:?}");
        }
    }
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    engine.flush_shard_index(1);
    let paths = log.validation_sealed_paths_for_test(1);
    assert!(paths.len() >= 4);
    let original_sizes: Vec<_> = paths.iter().map(|path| std::fs::metadata(path).unwrap().len()).collect();
    let before = log.physical_survivor_sequences_for_test(1);
    let initial_mark = log.active_validation_mark_for_test(1);
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    assert!(plan.safe_to_reclaim);
    let cut = plan.retain_from_index_log_sequence;
    assert!(protected_meta.sequence < cut);
    let mut step = start(&engine, 3);
    let mut boundaries = 0;
    let mut last_boundary = 0;
    let mut final_value = Vec::new();
    let mut result = None;
    for round in 0u64..4096 {
        match step {
            CatalogPrefixStep::Active(Step::Pending { physical_frames }) => {
                assert!(physical_frames > 0 && physical_frames <= 3);
                assert!(engine.periodic_index_prefix_pending(1), "More cannot be memoized as idle");
                let pending = engine.checkpoint_publications.current_catalog_prefix(1).unwrap();
                if let Some((next, _)) = pending.authority.survivor_between_pieces_for_test() {
                    assert!(next > last_boundary, "do not repeatedly choose the retained leading piece");
                    last_boundary = next;
                    boundaries += 1;
                    assert_eq!(log.active_validation_files_for_test(), 0);
                    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
                }
                assert!(log.active_validation_mark_for_test(1) <= protected_meta.sequence,
                    "a later extent must not move the global mark across earlier retained metadata");
                final_value = round.to_le_bytes().repeat(16);
                let response = engine.execute(ExecuteRequest { shard_id: 1,
                    command: Command::StringSet { key: "session-late".into(), value: final_value.clone() } });
                assert!(response.status.ok, "{response:?}");
                log.commit_queued(1).unwrap();
                step = resume(&engine, 3);
            }
            CatalogPrefixStep::Active(Step::Complete { physical_frames, report }) => {
                assert!(physical_frames <= 3);
                result = Some(report);
                break;
            }
            _ => panic!("fixed-cut multi-piece session failed to resume"),
        }
    }
    let report = result.expect("fixed cut must finish despite acknowledged writes between every round");
    assert!(boundaries >= 3, "real multiple-piece progress is required");
    let after = log.physical_survivor_sequences_for_test(1);
    let removed = before.iter().filter(|sequence| **sequence >= initial_mark && !after.contains(sequence)).count();
    assert!(removed > 0);
    assert_eq!(report.records_removed, removed, "aggregate report counts actual physical retirement exactly");
    assert!(after.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(after.iter().any(|sequence| *sequence >= cut), "live post-cut suffix remains");
    let changed = paths.iter().zip(original_sizes).filter(|(path, old)| std::fs::metadata(path).unwrap().len() < *old).count();
    assert!(changed >= 2, "later pieces must actually rewrite, not merely advance a cursor");
    assert_eq!(log.read_delta_records(1, 0).unwrap().iter().find(|row| row.sequence == protected_meta.sequence), Some(&protected_meta));
    assert!(!engine.periodic_index_prefix_pending(1));
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    let wal = engine.write_ahead_log_store();
    wal.commit_barrier(1, wal.stats(1).last_sequence).unwrap();
    drop(wal); drop(log); drop(engine);
    let fresh = TemporalEngine::with_local_dirs(1 << 20, root.path().join("session-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    fresh.load_shard(1);
    check(&fresh);
    for piece in 0..4u8 {
        for row in 0..8u8 {
            assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key: format!("session-{piece}-{row}") } }).response,
                CommandResponse::Bytes { value: Some(vec![piece * 8 + row; 128]) });
        }
    }
    assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "session-late".into() } }).response,
        CommandResponse::Bytes { value: Some(final_value) });
}

#[test]
fn actual_cold_owner_recovery_reuses_its_index_metadata_in_the_next_preparation() {
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    drop(engine);
    crate::index_log::take_recovery_metadata_adoptions_for_test();
    let cold = TemporalEngine::with_local_dirs(1 << 20, root.path().join("metadata-load-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    cold.load_shard(1);
    check(&cold);
    assert!(crate::index_log::take_recovery_metadata_adoptions_for_test() > 0,
        "actual load must consume the recovery producer, not a test-only registry");
    let log = cold.index_log_store();
    assert!(log.recovery_metadata_ready_for_test(1));
    let listings = crate::index_log::probe::DIR_LISTINGS.load(Ordering::Relaxed);
    let frames = crate::index_log::probe::FOLD_FRAMES_READ.load(Ordering::Relaxed);
    let last = log.last_sequence_unflushed(1);
    assert!(last > 0);
    assert!(log.log_len_bytes_unflushed(1) > 0);
    assert!(log.dumped_wal_sequence(1).unwrap().is_some());
    let summary = log.gate_summary(1, last + 1);
    assert!(summary.records > 0);
    assert_eq!((summary.records_decoded, summary.bytes_decoded), (0, 0));
    assert_eq!(crate::index_log::probe::DIR_LISTINGS.load(Ordering::Relaxed), listings);
    assert_eq!(crate::index_log::probe::FOLD_FRAMES_READ.load(Ordering::Relaxed), frames);
    check(&cold);
}

fn pressure_authority(engine: &TemporalEngine) -> Arc<crate::index_log::CatalogIndexGc> {
    engine.checkpoint_publications.current_catalog_prefix(1).expect("real published root").authority
}

fn pressure(engine: &TemporalEngine, floor: u64, budget: usize) -> crate::index_log::PressureStep {
    engine.index_log_store().periodic_pressure_step(pressure_authority(engine), floor, budget).unwrap()
}

#[cfg(unix)]
#[test]
fn oversized_active_pressure_finishes_its_fixed_extent_during_real_late_appends() {
    use crate::index_log::PressureStep as P;
    let _roll = NoRoll::new();
    let _group = crate::index_log::group_write_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.flush_shard_index(1);
    let log = engine.index_log_store();
    // Real accepted Index records exceed the existing bounded boundary cache.
    // Empty deltas carry no model effect or invented WAL/retirement authority.
    for _ in 0..4100 {
        log.append_delta(1, Vec::new(), Vec::new(), None, None, false, false).unwrap();
    }
    log.commit_queued(1).unwrap();
    assert!(!log.forget_pressure_cache_for_test(1), "oversized cache must already be absent");
    let path = log.active_validation_path_for_test(1);
    let physical = frames(&path);
    assert!(physical > 4096);
    let floor = log.last_sequence_unflushed(1) + 1;
    let mark = log.active_validation_mark_for_test(1);
    let mut read = 0;
    let mut result = None;
    let mut late_value = Vec::new();
    for round in 0..physical + 2 {
        match pressure(&engine, floor, 37) {
            P::Pending { physical_frames } => {
                assert!(physical_frames > 0 && physical_frames <= 37);
                read += physical_frames;
                assert!(engine.periodic_index_pressure_pending(1));
                assert_eq!(log.active_validation_files_for_test(), 1);
                late_value = vec![round as u8; 128];
                assert!(engine.execute(ExecuteRequest { shard_id: 1,
                    command: Command::StringSet { key: "pressure-late".into(), value: late_value.clone() } }).status.ok);
                log.commit_queued(1).unwrap();
            }
            P::Ready(summary) => { result = Some(summary); break; }
            other => panic!("fixed pressure extent must finish: {other:?}"),
        }
        assert_eq!(log.active_validation_mark_for_test(1), mark);
    }
    let summary = result.expect("continuous appends cannot move the captured pressure end");
    assert_eq!(read, physical);
    assert_eq!(summary.records, physical);
    assert!(summary.bytes < std::fs::metadata(&path).unwrap().len());
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 0);
    let wal = engine.write_ahead_log_store();
    wal.commit_barrier(1, wal.stats(1).last_sequence).unwrap();
    drop(wal); drop(log); drop(engine);
    reopen(root.path());
    let fresh = TemporalEngine::with_local_dirs(1 << 20, root.path().join("pressure-tail-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    fresh.load_shard(1);
    assert_eq!(fresh.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "pressure-late".into() } }).response,
        CommandResponse::Bytes { value: Some(late_value) });
}

#[cfg(unix)]
#[test]
fn parked_pressure_releases_the_selected_writer_and_reserves_only_one_reader() {
    use crate::index_log::{PressureStep as P, BEFORE_PRESSURE_READ};
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    engine.load_shard(2);
    let log = engine.index_log_store();
    log.forget_pressure_cache_for_test(1);
    let floor = log.last_sequence_unflushed(1) + 1;
    let mark = log.active_validation_mark_for_test(1);
    std::thread::scope(|scope| {
        let (arrive, entered) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let release = Release(Some(release));
        let copy = &engine;
        let worker = scope.spawn(move || {
            BEFORE_PRESSURE_READ.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
                arrive.send(()).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(10)).expect("explicit pressure release");
            })));
            pressure(copy, floor, 1)
        });
        entered.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(log.active_validation_writer_available_for_test(1));
        assert!(matches!(pressure(&engine, floor, 1), P::Busy));
        assert!(engine.execute(ExecuteRequest { shard_id: 2,
            command: Command::StringSet { key: "pressure-peer".into(), value: b"peer".to_vec() } }).status.ok);
        let wal = engine.write_ahead_log_store();
        wal.commit_barrier(2, wal.stats(2).last_sequence).unwrap();
        drop(release);
        assert!(matches!(worker.join().unwrap(), P::Pending { physical_frames: 1 }));
    });
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    assert_eq!(log.active_validation_files_for_test(), 1);
    assert!(engine.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 1 }).status.ok);
    assert_eq!(log.active_validation_files_for_test(), 0, "unload needs no future tick to close the pressure FD");
    drop(log); drop(engine);
    reopen(root.path());
}

#[cfg(unix)]
#[test]
fn a_lower_pressure_floor_and_a_real_roll_discard_old_observations_without_marking() {
    use crate::index_log::PressureStep as P;
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    log.forget_pressure_cache_for_test(1);
    let floor = log.last_sequence_unflushed(1) + 1;
    let mark = log.active_validation_mark_for_test(1);
    assert!(matches!(pressure(&engine, floor, 1), P::Pending { physical_frames: 1 }));
    assert!(matches!(pressure(&engine, floor - 1, 1), P::Stale { physical_frames: 0 }));
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert!(matches!(pressure(&engine, floor, 1), P::Pending { .. }));
    crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
    log.refresh_meta(1).unwrap();
    log.commit_queued(1).unwrap();
    assert!(!log.validation_sealed_paths_for_test(1).is_empty());
    assert!(matches!(pressure(&engine, floor, 1), P::Stale { physical_frames: 0 }));
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert_eq!(log.active_validation_mark_for_test(1), mark);
    drop(log); drop(engine);
    reopen(root.path());
}

#[cfg(unix)]
#[test]
fn late_pressure_corruption_and_partial_headers_never_publish_a_partial_summary() {
    use crate::index_log::PressureStep as P;
    let _roll = NoRoll::new();
    for partial in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let engine = seed(root.path());
        let log = engine.index_log_store();
        let path = log.active_validation_path_for_test(1);
        let raw = std::fs::read(&path).unwrap();
        let mut damaged = raw.clone();
        if partial {
            let mut reader = BufReader::new(raw.as_slice());
            let mut begin = 0;
            let mut end = 0;
            while let Some((bytes, _)) = crate::log_framing::read_frame(&mut reader).unwrap() {
                begin = end;
                end += bytes;
            }
            damaged[begin..].fill(b'\n');
            *damaged.last_mut().unwrap() = crate::log_framing::encode_record(b"tail")[0];
        } else { *damaged.last_mut().unwrap() ^= 1; }
        std::fs::write(&path, &damaged).unwrap();
        log.forget_pressure_cache_for_test(1);
        // Exercise the real cold length producer as well as an absent boundary
        // cache. The torn final header occupies the intact file's exact length.
        log.forget_pressure_length_for_test(1);
        let floor = log.last_sequence_unflushed(1) + 1;
        let mark = log.active_validation_mark_for_test(1);
        let mut failed = false;
        for _ in 0..raw.len() + 2 {
            match pressure(&engine, floor, 2) {
                P::Pending { physical_frames } => assert!(physical_frames <= 2),
                P::Failed { physical_frames, .. } => { assert!((1..=2).contains(&physical_frames)); failed = true; break; }
                other => panic!("damaged extent cannot become a pressure summary: {other:?}"),
            }
        }
        assert!(failed);
        assert!(!engine.periodic_index_pressure_pending(1));
        assert_eq!(log.active_validation_files_for_test(), 0);
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        std::fs::write(&path, raw).unwrap();
        drop(log); drop(engine);
        reopen(root.path());
    }
}

#[cfg(unix)]
#[test]
fn warm_pressure_uses_existing_boundaries_and_pending_pressure_cancellation_drops_its_fd() {
    use crate::index_log::PressureStep as P;
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    let floor = log.last_sequence_unflushed(1) + 1;
    let reads = crate::index_log::index_log_piece_read_counts_on_this_thread();
    assert!(matches!(pressure(&engine, floor, 1), P::Ready(_)));
    assert_eq!(reads, crate::index_log::index_log_piece_read_counts_on_this_thread());
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert!(log.forget_pressure_cache_for_test(1));
    let authority = pressure_authority(&engine);
    assert!(matches!(pressure(&engine, floor, 1), P::Pending { physical_frames: 1 }));
    authority.cancel_active_validation();
    assert_eq!(log.active_validation_files_for_test(), 0);
    assert!(matches!(log.periodic_pressure_step(authority, floor, 1).unwrap(), P::Blocked));
}

#[cfg(unix)]
#[test]
fn pressure_and_survivors_share_the_actual_descriptor_cap_and_unload_releases_capacity() {
    use crate::index_log::PressureStep as P;
    let _roll = NoRoll::new();
    let root = tempfile::tempdir().unwrap();
    let engine = seed(root.path());
    let log = engine.index_log_store();
    for shard in 1..=17 {
        if shard != 1 { engine.seed_active_validation_shard_for_test(shard); }
        if shard <= 16 {
            let plan = engine.storage_wal_reclaim_plan(shard, [], []);
            assert!(plan.safe_to_reclaim, "{plan:?}");
            assert!(matches!(engine.start_periodic_index_prefix(&plan, 1).unwrap().unwrap(),
                CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
        }
    }
    assert_eq!(log.active_validation_files_for_test(), 32);
    let root17 = engine.checkpoint_publications.current_catalog_prefix(17).unwrap().authority;
    log.forget_pressure_cache_for_test(17);
    let floor = log.last_sequence_unflushed(17) + 1;
    assert!(matches!(log.periodic_pressure_step(Arc::clone(&root17), floor, 1).unwrap(), P::Busy));
    assert_eq!(log.active_validation_files_for_test(), 32);
    assert!(engine.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 1 }).status.ok);
    assert_eq!(log.active_validation_files_for_test(), 30);
    assert!(matches!(log.periodic_pressure_step(Arc::clone(&root17), floor, 1).unwrap(),
        P::Pending { physical_frames: 1 }));
    assert_eq!(log.active_validation_files_for_test(), 31);
    root17.cancel_active_validation();
    assert_eq!(log.active_validation_files_for_test(), 30);
    drop(root17); drop(engine);
    assert_eq!(log.active_validation_files_for_test(), 0);
}

#[test]
fn matrixobject_index_barrier_failure_keeps_the_source_until_a_bounded_retry() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    use crate::served_storage::{is_served, list, read};
    struct Mounted(SharedRoots);
    impl Drop for Mounted {
        fn drop(&mut self) { stop_shared_roots(&self.0); }
    }
    let store = crate::served_storage::tests::matrixobject();
    let mount = |root: &std::path::Path| {
        let roots = SharedRoots::under(&root.join("indexes"), &root.join("blocks"));
        serve_shared_roots(&roots, store.clone(), "index-barrier/").unwrap();
        Mounted(roots)
    };
    let _roll = NoRoll::new();
    {
        let root = tempfile::tempdir().unwrap();
        let _mounted = mount(root.path());
        let engine = seed(root.path());
        let log = engine.index_log_store();
        let source = log.active_validation_path_for_test(1);
        assert!(is_served(&source) && !source.exists());
        let original = read(&source).unwrap();
        assert!(!original.is_empty());
        let before = log.active_validation_mark_for_test(1);
        log.fail_survivor_barrier_for_test();
        assert!(matches!(start(&engine, 200), CatalogPrefixStep::Active(Step::Pending { .. })));
        let runtime = crate::data_node::DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            crate::data_node::DataNodeRuntimeOptions {
                worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
            },
        );
        let failed = runtime.run_storage_manager_once(1, crate::data_node::StorageManagerOptions {
            enable_prepare: false,
            enable_wal_reclaim: false,
            enable_expire: false,
            enable_evict: false,
            index_resident_limit_bytes: 0,
            enable_block_gc: false,
            enable_index_gc: true,
            index_gc_max_entries_per_round: 200,
            enable_block_compaction: false,
            enable_metrics_reap: false,
            ..Default::default()
        });
        assert!(!failed.status.ok);
        assert_eq!(failed.status.code, "index_gc_failed");
        assert!(failed.status.message.contains("injected survivor barrier failure"));
        assert_eq!(read(log.validation_source_path_for_test(1)).unwrap(), original);
        assert_eq!(log.active_validation_mark_for_test(1), before);
        assert_eq!(log.active_validation_files_for_test(), 0);
        assert_eq!(log.active_rewrite_bytes_for_test(), 0);
        assert!(list(source.parent().unwrap()).unwrap().all(|entry| {
            !entry.unwrap().file_name().to_string_lossy().contains("survivors-")
        }));
        engine.flush_shard_index(1);
        assert!(matches!(start(&engine, 1),
            CatalogPrefixStep::Active(Step::Pending { physical_frames: 1 })));
        let (frames, report) = finish(&engine, 2, 1);
        assert!(frames > 2 && !report.rewrite_skipped);
        assert!(report.records_removed > 0 && report.bytes_copied > 0);
        assert!(log.active_validation_mark_for_test(1) > before);
        assert_eq!(log.active_validation_files_for_test(), 0);
        assert_eq!(log.active_rewrite_bytes_for_test(), 0);
    }
    let next = tempfile::tempdir().unwrap();
    let _mounted = mount(next.path());
    reopen(next.path());
}
