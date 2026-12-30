// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DUMP RECORDS ITS FRONTIER IN THE SHARD'S INDEX LOG, and the reclaim reads it back.
//!
//! A completing dump clears the buckets it captured and computes, once, where that leaves the logs
//! (`ShardState::dumped_log_frontier`). That same value is made durable as one meta record in the
//! index log, after the shard's write hold is released, and read back across a reopen. A bucket that
//! cannot name its first-dirty claim -- as a replay leaves it -- is bounded by that record instead of
//! sending the round to the whole plan.
//!
//! The plant for all three: `SKIP_DUMPED_FRONTIER_RECORD`, a dump that completes and records nothing.
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(load_request());
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn load_request() -> crate::control::LoadShardRequest {
    crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "recorded-frontier".to_string(),
        shard_uri: "local://recorded-frontier/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    }
}

fn set(engine: &TemporalEngine, key: &str, value: &[u8]) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.to_string(), value: value.to_vec() },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
}

fn in_memory(engine: &TemporalEngine) -> Option<crate::engine::state::DumpedLogFrontier> {
    engine.shards.with_state(1, |state| state.unwrap().dumped_log_frontier)
}

fn durable(engine: &TemporalEngine) -> Option<(u64, u64)> {
    engine.index_log_store.dumped_wal_sequence(1).unwrap()
}

fn dump_everything(engine: &TemporalEngine, record: bool) {
    crate::engine::bucket_dump_manifest_methods::SKIP_DUMPED_FRONTIER_RECORD.with(|skip| skip.set(!record));
    let dumped = engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true);
    crate::engine::bucket_dump_manifest_methods::SKIP_DUMPED_FRONTIER_RECORD.with(|skip| skip.set(false));
    dumped.unwrap();
}

#[test]
fn a_completed_dump_makes_the_frontier_it_computed_durable() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..16 {
        set(&engine, &format!("recorded-{item:02}"), &[b'a'; 48]);
    }
    assert_eq!(durable(&engine), None, "nothing is recorded before the first dump");
    dump_everything(&engine, true);
    let computed = in_memory(&engine).expect("every claim is known, so the clear computes a frontier");
    assert_eq!(
        durable(&engine),
        Some((computed.wal_sequence, computed.index_log_sequence)),
        "the index log must hold the one value the clear computed",
    );
}

#[test]
fn the_recorded_frontier_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let recorded = {
        let engine = open(dir.path());
        for item in 0..16 {
            set(&engine, &format!("reopened-{item:02}"), &[b'a'; 48]);
        }
        dump_everything(&engine, true);
        durable(&engine).expect("the dump recorded a frontier")
    };
    let reopened = open(dir.path());
    assert_eq!(in_memory(&reopened), None, "the in-memory copy starts empty after a load");
    assert_eq!(durable(&reopened), Some(recorded), "the index log lost the dumped frontier across a reopen");
}

/// What a reopened key reads as, for a loss count: anything but its bytes is a loss.
fn read_back(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    });
    match response.response {
        CommandResponse::Bytes { value } => value,
        // A lost value answers with a failed read, not with bytes: that is a loss, not a panic.
        _ => None,
    }
}

fn get(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    });
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("{key}: {other:?}"),
    }
}

/// THE INDEX SIDE STOPS AT THE CAPTURE: an index-log record appended after a dump's capture and
/// before its clear -- a relocation from a compaction in between -- is not in the image the dump
/// makes durable, so the recorded index frontier must stay below it, even with nothing left dirty.
/// The plant leaves the index frontier uncapped, which puts it at the log's tail.
#[test]
fn an_index_record_after_the_capture_stays_above_the_dumped_frontier() {
    let run = |plant: bool| {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        for item in 0..16 {
            set(&engine, &format!("captured-{item:02}"), &[b'a'; 48]);
        }
        let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
        let late = engine
            .index_log_store
            .append_delta(1, Vec::new(), Vec::new(), None, None, true, true)
            .unwrap();
        crate::engine::storage_lifecycle_methods::UNCAPPED_INDEX_FRONTIER.with(|cell| cell.set(plant));
        engine.clear_dumped_bucket_dirty_state(1, &manifest);
        crate::engine::storage_lifecycle_methods::UNCAPPED_INDEX_FRONTIER.with(|cell| cell.set(false));
        let frontier = in_memory(&engine).expect("nothing is left dirty, so the clear records a frontier");
        (frontier.index_log_sequence, late)
    };
    let (planted, late) = run(true);
    assert!(planted >= late, "the plant stayed below the late record, so this test cannot see the cap");
    let (capped, late) = run(false);
    assert!(capped < late, "the dumped index frontier {capped} covers record {late}, which the capture never saw");
}

/// THE BUCKET DUMP RECORDS: a completing dump writes one record per dumped bucket that held dirty
/// keys -- naming the bucket, the capture's WAL sequence, and the per-key state of exactly those
/// keys -- and writes them before the meta record that records its frontier. Every delta walk
/// passes them over by shape, so a reopen still loads every key.
#[test]
fn a_dump_writes_one_record_per_dumped_bucket_before_its_frontier() {
    use std::collections::{BTreeMap, BTreeSet};
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..16 {
        set(&engine, &format!("bucketed-{item:02}"), &[b'a'; 48]);
    }
    let dirty: BTreeMap<u32, BTreeSet<String>> = engine.shards.with_state(1, |state| {
        let shard = state.unwrap();
        shard
            .dirty_objects
            .bucket_ids()
            .map(|bucket| (bucket, shard.dirty_objects.keys_in_bucket(bucket).into_iter().collect()))
            .collect()
    });
    assert!(!dirty.is_empty(), "vacuous: the writes left no bucket dirty");
    dump_everything(&engine, true);

    let mut records = Vec::new();
    engine.index_log_store.for_each_bucket_dump_record(1, |record| records.push(record)).unwrap();
    let buckets: BTreeSet<u32> = records.iter().map(|record| record.routing_bucket).collect();
    assert_eq!(buckets, dirty.keys().copied().collect::<BTreeSet<_>>(), "one record per dirty bucket");
    assert_eq!(records.len(), buckets.len(), "one record per bucket, not one per key");
    for record in &records {
        let keys: BTreeSet<String> = record
            .key_states
            .iter()
            .map(|state| state["key"].as_str().expect("a key state names its key").to_string())
            .collect();
        assert_eq!(&keys, &dirty[&record.routing_bucket], "bucket {}", record.routing_bucket);
        assert!(record.applied_wal_sequence.is_none(), "a bucket dump must not carry a shard anchor");
        assert!(record.dumped_wal_sequence > 0);
    }
    let meta_sequence = engine
        .index_log_store
        .read_delta_records(1, 0)
        .unwrap()
        .into_iter()
        .filter(|record| record.meta.is_some())
        .map(|record| record.sequence)
        .max()
        .expect("the dump recorded its frontier");
    assert!(
        records.iter().all(|record| record.sequence < meta_sequence),
        "the bucket records must precede the meta record that records the frontier",
    );

    drop(engine);
    let reopened = open(dir.path());
    for item in 0..16 {
        assert_eq!(get(&reopened, &format!("bucketed-{item:02}")), Some(vec![b'a'; 48]), "bucketed-{item:02}");
    }
}

/// THE ROUND AFTER A RELOAD: the in-memory frontier is gone and a bucket's claim is unknown, yet the
/// round's plan comes from the recorded frontier and lists no block. The control records nothing, and
/// the same round has to build the whole plan, which lists the dirty buckets' blocks.
#[test]
fn after_a_reload_a_round_with_an_unknown_claim_lists_no_block() {
    let run = |record: bool| {
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = open(dir.path());
            for item in 0..16 {
                set(&engine, &format!("reloaded-{item:02}"), &[b'a'; 48]);
            }
            dump_everything(&engine, record);
        }
        let engine = open(dir.path());
        assert_eq!(in_memory(&engine), None, "a load starts with no in-memory frontier");
        let key = "written-after-the-reload";
        set(&engine, key, b"after");
        let bucket = engine.routing_bucket_for_key(1, key);
        engine.shards.with_state_mut(1, |state| {
            let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
            node.first_dirty_index_log_sequence = 0;
        });
        crate::engine::reset_live_block_scan_entries();
        let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
        (crate::engine::live_block_scan_entries(), plan, durable(&engine))
    };

    let (control_visits, _, nothing) = run(false);
    assert_eq!(nothing, None, "the plant must leave no frontier recorded");
    assert!(control_visits > 0, "with nothing recorded the round must build the whole plan");

    let (visits, plan, recorded) = run(true);
    let (wal, _) = recorded.expect("the dump recorded a frontier");
    assert_eq!(visits, 0, "the recorded frontier could answer, yet the round listed blocks");
    assert!(plan.durable_bucket_generation_frontier_wal_sequence <= wal, "{plan:?}");
}

/// THE READER: a dirty bucket with no index claim -- the state a replay leaves -- is bounded by the
/// recorded frontier. The control is the same state with no frontier recorded, where the claims
/// still cannot answer.
#[test]
fn an_unknown_claim_is_bounded_by_the_recorded_frontier() {
    let run = |record: bool| {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        for item in 0..16 {
            set(&engine, &format!("before-{item:02}"), &[b'a'; 48]);
        }
        dump_everything(&engine, record);
        let key = "written-after-the-dump";
        set(&engine, key, b"after");
        let bucket = engine.routing_bucket_for_key(1, key);
        engine.shards.with_state_mut(1, |state| {
            let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
            assert!(node.dirty(), "the bucket written after the dump must be dirty");
            node.first_dirty_index_log_sequence = 0;
        });
        let plan = engine.storage_wal_reclaim_plan_from_claims(1, &[], &[]);
        (plan, durable(&engine))
    };

    let (control, nothing) = run(false);
    assert_eq!(nothing, None, "the plant must leave no frontier recorded");
    assert!(control.is_none(), "with nothing recorded an unknown claim must still decline");

    let (plan, recorded) = run(true);
    let (wal, index_log) = recorded.expect("the dump recorded a frontier");
    let plan = plan.expect("an unknown claim is bounded by the recorded frontier");
    assert!(
        plan.durable_bucket_generation_frontier_wal_sequence <= wal
            && plan.durable_bucket_generation_frontier_index_log_sequence <= index_log,
        "the floor rose above the recorded frontier ({wal}, {index_log}): {plan:?}",
    );
}

/// A BUCKET RECORD ABOVE AN OLDER BASE IS FOLDED, AND THE WRITES IT REFLECTS ARE NOT REPLAYED. The
/// second dump's records sit above the first dump's base; with that base restored and the recorded
/// frontier set back to the first dump's, the load folds the records and the replay passes over
/// every outcome they already reflect, while every key still reads its latest value.
///
/// Plant: `NO_BUCKET_REPLAY_SKIP` set true below, a replay that applies every record above its
/// watermark; this test must then fail on the skip count.
#[test]
fn a_bucket_record_above_an_older_base_is_folded_and_not_replayed() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..16 {
        set(&engine, &format!("folded-{item:02}"), &[b'a'; 48]);
    }
    dump_everything(&engine, true);
    let first = durable(&engine).expect("the first dump records its frontier");
    let base_path = engine.index_path(1);
    let first_base = std::fs::read(&base_path).ok();
    for item in 0..16 {
        set(&engine, &format!("folded-{item:02}"), &[b'b'; 48]);
    }
    dump_everything(&engine, true);
    let mut records = Vec::new();
    engine.index_log_store.for_each_bucket_dump_record(1, |record| records.push(record)).unwrap();
    assert!(
        records.iter().any(|record| record.dumped_wal_sequence > first.0),
        "vacuous: no bucket record above the first dump's frontier",
    );
    engine.index_log_store.set_dumped_wal_sequence(1, first.0, first.1).unwrap();
    drop(engine);
    if let Some(first_base) = &first_base {
        std::fs::write(&base_path, first_base).unwrap();
    }

    crate::engine::persistence::NO_BUCKET_REPLAY_SKIP.with(|skip| skip.set(false));
    let reopened = open(dir.path());
    let skipped = crate::engine::persistence::BUCKET_REPLAY_SKIPPED.with(std::cell::Cell::get);
    for item in 0..16 {
        assert_eq!(
            get(&reopened, &format!("folded-{item:02}")),
            Some(vec![b'b'; 48]),
            "folded-{item:02} after the fold and the replay",
        );
    }
    assert!(skipped >= 16, "the replay passed over {skipped} outcomes; every second-round write is in a folded record");
}

/// THE COLLECTOR KEEPS A BUCKET RECORD ABOVE THE BASE. With an older base under the second dump's
/// records, the reclaim plan retains the index log from the oldest of those records; ignoring them
/// (the plant, run here as the control) the same plan would collect past it.
#[test]
fn the_collector_keeps_a_bucket_record_above_the_base() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..16 {
        set(&engine, &format!("kept-{item:02}"), &[b'a'; 48]);
    }
    dump_everything(&engine, true);
    let base_path = engine.index_path(1);
    let first_base = std::fs::read(&base_path).ok();
    let first_anchor = crate::engine::base_checkpoint_anchor::read(&base_path);
    for item in 0..16 {
        set(&engine, &format!("kept-{item:02}"), &[b'b'; 48]);
    }
    dump_everything(&engine, true);
    if let Some(first_base) = &first_base {
        std::fs::write(&base_path, first_base).unwrap();
    }
    let mut records = Vec::new();
    engine.index_log_store.for_each_bucket_dump_record(1, |record| records.push(record)).unwrap();
    let oldest_above = records
        .iter()
        .filter(|record| record.dumped_wal_sequence > first_anchor)
        .map(|record| record.sequence)
        .min()
        .expect("vacuous: no bucket record above the restored base");

    let plan = |ignore: bool| {
        crate::engine::storage_lifecycle_methods::COLLECT_BUCKET_RECORDS_ABOVE_THE_BASE.with(|cell| cell.set(ignore));
        let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        crate::engine::storage_lifecycle_methods::COLLECT_BUCKET_RECORDS_ABOVE_THE_BASE.with(|cell| cell.set(false));
        plan.retain_from_index_log_sequence
    };
    let control = plan(true);
    assert!(
        control > oldest_above,
        "vacuous: without the records the plan retains from {control}, already at or below record {oldest_above}",
    );
    let kept = plan(false);
    assert!(kept <= oldest_above, "the plan retains from {kept} and would collect bucket record {oldest_above}");
}

/// A DUMP WRITES NO BASE, AND A RELOAD AFTER THE LOG IS RECLAIMED FINDS EVERY KEY. Each dump writes
/// only its bucket records and its frontier (the base's anchor does not move across a dump), the reclaim truncates the log, and the reload builds
/// the shard from the records alone. A string and a set are both checked, so a container's members
/// are recovered from the records too.
///
/// Plant: `IGNORE_BUCKET_RECORDS_AT_LOAD`, a load that folds no record: the second round's writes
/// are then in neither the base nor the log.
#[test]
fn a_dump_writes_no_base_and_a_reload_finds_every_key() {
    fn members(engine: &TemporalEngine, key: &str) -> Vec<Vec<u8>> {
        let response = engine.execute(ExecuteRequest { shard_id: 1, command: Command::SetMembers { key: key.into() } });
        assert!(response.status.ok, "{key}: {:?}", response.status);
        match response.response {
            CommandResponse::Members { members } => members,
            other => panic!("{key}: {other:?}"),
        }
    }
    fn add(engine: &TemporalEngine, key: &str, member: &str) {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::SetAdd { key: key.into(), member: member.as_bytes().to_vec() },
        });
        assert!(response.status.ok, "{key}: {:?}", response.status);
    }
    let run = |plant: bool| {
        let dir = tempfile::tempdir().unwrap();
        let (base_after_first, removed) = {
            let engine = open(dir.path());
            for item in 0..16 {
                set(&engine, &format!("later-{item:02}"), &[b'a'; 48]);
            }
            add(&engine, "later-set", "one");
            let before = crate::engine::base_checkpoint_anchor::read(&engine.index_path(1));
            dump_everything(&engine, true);
            assert_eq!(crate::engine::base_checkpoint_anchor::read(&engine.index_path(1)), before, "the first dump moved the base");
            let base_after_first = ();
            for item in 0..16 {
                set(&engine, &format!("later-{item:02}"), &[b'b'; 48]);
            }
            add(&engine, "later-set", "two");
            let before = crate::engine::base_checkpoint_anchor::read(&engine.index_path(1));
            dump_everything(&engine, true);
            assert_eq!(crate::engine::base_checkpoint_anchor::read(&engine.index_path(1)), before, "the second dump moved the base");
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let report = engine.apply_storage_wal_reclaim(plan);
            (base_after_first, report.wal_records_removed)
        };
        let _ = base_after_first;
        assert!(removed > 0, "vacuous: the reclaim removed no log record");
        crate::engine::persistence::IGNORE_BUCKET_RECORDS_AT_LOAD.with(|cell| cell.set(plant));
        let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(dir.path())));
        crate::engine::persistence::IGNORE_BUCKET_RECORDS_AT_LOAD.with(|cell| cell.set(false));
        let Ok(reopened) = reopened else { return usize::MAX };
        let mut lost = (0..16)
            .filter(|item| get(&reopened, &format!("later-{item:02}")) != Some(vec![b'b'; 48]))
            .count();
        if members(&reopened, "later-set") != vec![b"one".to_vec(), b"two".to_vec()] {
            lost += 1;
        }
        lost
    };
    assert!(run(true) > 0, "the plant lost nothing, so this test cannot see the records being folded");
    assert_eq!(run(false), 0, "a reload after a dump that left the base alone lost keys");
}

/// THE LOG FLOOR HOLDS FOR VALUE-ONCE VALUES. With values kept in the log, neither dump writes a
/// base; the second round's strings and hash fields may stay log-resident,
/// named only by the bucket records above the base. The log is then trimmed and the shard reopened,
/// and every acknowledged key and field must read back.
///
/// Plant: `DROP_THE_CAPTURED_LOG_FLOOR`, a recorded frontier that ignores the captured state's
/// oldest log placement, so the trim frees values a record still points at.
#[test]
fn a_log_trim_after_a_dump_keeps_every_value_once_key() {
    fn hash_get(engine: &TemporalEngine, key: &str, field: &str) -> Option<Vec<u8>> {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::HashGet { key: key.into(), field: field.into() },
        });
        assert!(response.status.ok, "{key}.{field}: {:?}", response.status);
        match response.response {
            CommandResponse::Bytes { value } => value,
            other => panic!("{key}.{field}: {other:?}"),
        }
    }
    let run = |plant: bool| {
        let _resident = crate::engine::value_once_in_test(true);
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = open(dir.path());
            for item in 0..16 {
                set(&engine, &format!("floor-{item:02}"), &[b'a'; 48]);
            }
            dump_everything(&engine, true);
            for item in 0..16 {
                set(&engine, &format!("floor-{item:02}"), &[b'b'; 48]);
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::HashSet { key: "floor-hash".into(), field: format!("f{item:02}"), value: vec![b'h'; 24] },
                });
                assert!(response.status.ok, "hash: {:?}", response.status);
            }
            crate::engine::bucket_dump_manifest_methods::DROP_THE_CAPTURED_LOG_FLOOR.with(|cell| cell.set(plant));
            dump_everything(&engine, true);
            crate::engine::bucket_dump_manifest_methods::DROP_THE_CAPTURED_LOG_FLOOR.with(|cell| cell.set(false));
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let _ = engine.apply_storage_wal_reclaim(plan);
        }
        let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(dir.path())));
        let Ok(reopened) = reopened else { return usize::MAX };
        // A LOST VALUE MAY ANSWER IN ANY SHAPE: an absent value, an empty response or an error all
        // count as a loss, so the planted arm counts its losses instead of panicking on the first.
        let lost = |read: &dyn Fn() -> Option<Vec<u8>>, want: &[u8]| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)).ok().flatten().as_deref() != Some(want)
        };
        let strings = (0..16)
            .filter(|item| lost(&|| get(&reopened, &format!("floor-{item:02}")), &[b'b'; 48]))
            .count();
        let fields = (0..16)
            .filter(|item| lost(&|| hash_get(&reopened, "floor-hash", &format!("f{item:02}")), &[b'h'; 24]))
            .count();
        strings + fields
    };
    assert!(run(true) > 0, "the plant lost nothing, so this test cannot see the log floor");
    assert_eq!(run(false), 0, "a log trim after a dump that left the base lost value-once keys");
}

/// A COMPLETING DUMP ENCODES NO IMAGE, AN EXPORT STILL DOES. The storage manager's dump writes no
/// base and no manifest file, so the whole-shard encode it used to make is skipped; a dump taken
/// for export or merge still carries the image its reader decodes. Every key reads back after a
/// reopen either way, and the dump reports where its time went.
#[test]
fn a_completing_dump_encodes_no_image_and_an_export_still_does() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..16 {
        set(&engine, &format!("image-{item:02}"), &[b'i'; 48]);
    }
    let exported = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    assert!(!exported.index_bytes.is_empty(), "an export must carry its image");
    let completed = engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true).unwrap();
    assert!(completed.index_bytes.is_empty(), "a completing dump encoded an image nothing reads");
    let phases = crate::engine::bucket_dump_manifest_methods::take_last_dump_phases();
    assert!(
        phases.iter().any(|(phase, _)| phase == "capture_checkpoint_clone_under_read_guard"),
        "the dump reported no capture phase: {phases:?}",
    );
    assert!(durable(&engine).is_some(), "the completing dump recorded no frontier");
    let dumps = crate::engine::bucket_dump_io::bucket_dump_manifest_dir(&engine.index_dir, 1);
    assert!(!dumps.exists() || std::fs::read_dir(dumps).unwrap().next().is_none());
    drop(engine);
    let reopened = open(dir.path());
    for item in 0..16 {
        assert_eq!(get(&reopened, &format!("image-{item:02}")), Some(vec![b'i'; 48]), "image-{item:02}");
    }
}

/// A DUMPED CONTAINER KEEPS ITS ELEMENTS ACROSS A LOG TRIM AND A RELOAD. A hash's fields and a
/// set's members are written, dumped (no base), the log is reclaimed, and the shard reopened: the
/// load folds the bucket records, and the element rows must come back with them.
///
/// Plant: `DROP_CARRIED_CONTAINER_ELEMENTS`, a record that carries no element row.
#[test]
fn a_dumped_container_keeps_its_elements_across_a_trim_and_a_reload() {
    fn run_command(engine: &TemporalEngine, command: Command) -> CommandResponse {
        let response = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{:?}", response.status);
        response.response
    }
    let run = |plant: bool| {
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = open(dir.path());
            for item in 0..8 {
                run_command(&engine, Command::HashSet {
                    key: "elems-hash".into(), field: format!("f{item:02}"), value: vec![b'h'; 24],
                });
                run_command(&engine, Command::SetAdd { key: "elems-set".into(), member: format!("m{item:02}").into_bytes() });
            }
            crate::engine::bucket_dump_manifest_methods::DROP_CARRIED_CONTAINER_ELEMENTS.with(|cell| cell.set(plant));
            dump_everything(&engine, true);
            crate::engine::bucket_dump_manifest_methods::DROP_CARRIED_CONTAINER_ELEMENTS.with(|cell| cell.set(false));
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let _ = engine.apply_storage_wal_reclaim(plan);
        }
        let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(dir.path())));
        let Ok(reopened) = reopened else { return usize::MAX };
        let mut lost = 0;
        for item in 0..8 {
            match run_command(&reopened, Command::HashGet { key: "elems-hash".into(), field: format!("f{item:02}") }) {
                CommandResponse::Bytes { value: Some(value) } if value == vec![b'h'; 24] => {}
                _ => lost += 1,
            }
        }
        match run_command(&reopened, Command::SetMembers { key: "elems-set".into() }) {
            CommandResponse::Members { members } => {
                lost += (0..8).filter(|item| !members.contains(&format!("m{item:02}").into_bytes())).count();
            }
            _ => lost += 8,
        }
        lost
    };
    assert!(run(true) > 0, "the plant lost nothing, so this test cannot see the carried rows");
    assert_eq!(run(false), 0, "a reload after a dump and a log trim lost container elements");
}

/// A VALUE MOVED OUT OF THE LOG IS IN THE NEXT DUMP'S RECORD. Value-once strings are written and
/// dumped (the record names their log placements), then moved into blocks, dumped again and the log
/// reclaimed: the reload must find each value at its new address, because the second dump's record
/// carries it.
///
/// Plant: `MOVED_KEY_LEFT_CLEAN`, a move that leaves its key out of the dirty set.
#[test]
fn a_value_moved_out_of_the_log_is_in_the_next_dumps_record() {
    let run = |plant: bool| {
        let _resident = crate::engine::value_once_in_test(true);
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = open(dir.path());
            for item in 0..16 {
                set(&engine, &format!("moved-{item:02}"), &[b'v'; 48]);
            }
            dump_everything(&engine, true);
            crate::engine::lifecycle::MOVED_KEY_LEFT_CLEAN.with(|cell| cell.set(plant));
            let moved = engine.relocate_wal_piece_values(1, 0, u64::MAX);
            crate::engine::lifecycle::MOVED_KEY_LEFT_CLEAN.with(|cell| cell.set(false));
            assert!(moved > 0, "vacuous: no value moved out of the log");
            dump_everything(&engine, true);
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let report = engine.apply_storage_wal_reclaim(plan);
            assert!(report.wal_records_removed > 0, "vacuous: the reclaim removed no log record");
        }
        let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(dir.path())));
        let Ok(reopened) = reopened else { return usize::MAX };
        (0..16).filter(|item| read_back(&reopened, &format!("moved-{item:02}")) != Some(vec![b'v'; 48])).count()
    };
    assert!(run(true) > 0, "the plant lost nothing, so this test cannot see the moved key");
    assert_eq!(run(false), 0, "a value moved out of the log was lost after a dump, a trim and a reload");
}

/// A WRITE BETWEEN A DUMP'S CAPTURE AND ITS CLEAR SURVIVES A TRIM AND A RELOAD. Every key is written,
/// then overwritten from inside the dump (after its capture, before its clear); a second dump runs,
/// the log is reclaimed and the shard reopened, and every key must read the newer value.
///
/// A GUARD, NOT A PLANT-PROVEN TEST. The recorded frontier never passes the dump's capture (the
/// dumped log id is where the dump started), but on this path the late writes leave their keys
/// dirty, so the first dump records no frontier at all and nothing can be trimmed past them; no
/// switch makes this test lose a key. It holds the outcome, not the cap.
#[test]
fn a_write_between_a_dumps_capture_and_its_clear_survives_a_trim_and_a_reload() {
    let dir = tempfile::tempdir().unwrap();
    let fired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let engine = open(dir.path());
        for item in 0..16 {
            set(&engine, &format!("late-{item:02}"), &[b'a'; 48]);
        }
        // The hook is 'static; the engine outlives the dump call that runs it.
        let engine_at = &engine as *const TemporalEngine as usize;
        let seen = fired.clone();
        crate::engine::bucket_dump_manifest_methods::BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                seen.store(true, std::sync::atomic::Ordering::SeqCst);
                let engine = unsafe { &*(engine_at as *const TemporalEngine) };
                for item in 0..16 {
                    set(engine, &format!("late-{item:02}"), &[b'b'; 48]);
                }
            }));
        });
        dump_everything(&engine, true);
        dump_everything(&engine, true);
        let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
        let _ = engine.apply_storage_wal_reclaim(plan);
    }
    assert!(fired.load(std::sync::atomic::Ordering::SeqCst), "vacuous: no write landed between the capture and the clear");
    let reopened = open(dir.path());
    let lost = (0..16).filter(|item| read_back(&reopened, &format!("late-{item:02}")) != Some(vec![b'b'; 48])).count();
    assert_eq!(lost, 0, "a write between a dump's capture and its clear was lost after a trim and a reload");
}


#[test]
fn same_segment_engine_frontier_survives_late_writes_and_reopen() {
    use crate::engine::bucket_dump_manifest_methods::BEFORE_DUMP_DIRTY_COMPLETION;

    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set(&engine, "same-segment-padding", b"padding");
    dump_everything(&engine, true);
    assert!(durable(&engine).is_some());
    let key = "same-segment-covered";
    let bucket = engine.routing_bucket_for_key(1, key);
    let peer = (0..1024)
        .map(|i| format!("same-segment-peer-{i}"))
        .find(|key| engine.routing_bucket_for_key(1, key) != bucket)
        .unwrap();
    let peer_bucket = engine.routing_bucket_for_key(1, &peer);
    set(&engine, key, b"captured");
    let writer = engine.clone();
    let later_peer = peer.clone();
    BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| {
        *cell.borrow_mut() = Some(Box::new(move || {
            let bucket_record = writer.index_log_store.latest_noted_bucket_record(1, bucket)
                .expect("the bucket record must be durable before dirty completion");
            assert_eq!(writer.index_log_store.last_sequence_unflushed(1), bucket_record + 1,
                "the frontier must follow the bucket record before dirty completion");
            set(&writer, key, b"late");
            set(&writer, &later_peer, b"peer");
        }));
    });
    let before = TemporalEngine::same_segment_dump_hits_for_sample();
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, vec![bucket], true).unwrap();
    assert_eq!(TemporalEngine::same_segment_dump_hits_for_sample(), before + 1);
    let (wal, index) = durable(&engine).expect("combined frontier");
    assert!(wal <= manifest.wal_sequence);
    assert!(index <= manifest.index_log_sequence);
    engine.wal_store.flush(1).unwrap();
    let dirty = engine.shards.with_state(1, |state| {
        let shard = state.unwrap();
        (shard.dirty_objects.has_bucket(bucket),
            shard.dirty_objects.has_bucket(peer_bucket))
    });
    assert_eq!(dirty, (true, true));

    let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
    let _ = engine.apply_storage_wal_reclaim(plan);
    drop(engine);
    let reopened = open(dir.path());
    assert_eq!(read_back(&reopened, key), Some(b"late".to_vec()));
    assert_eq!(read_back(&reopened, &peer), Some(b"peer".to_vec()));
}

#[test]
fn same_segment_engine_frontier_preserves_an_unselected_dirty_buckets_claim() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set(&engine, "single-sync-peer-padding", b"padding");
    dump_everything(&engine, true);

    let target = "single-sync-peer-target";
    let bucket = engine.routing_bucket_for_key(1, target);
    let peer = (0..1024)
        .map(|i| format!("single-sync-unselected-{i}"))
        .find(|key| engine.routing_bucket_for_key(1, key) != bucket)
        .unwrap();
    let peer_bucket = engine.routing_bucket_for_key(1, &peer);
    set(&engine, &peer, b"peer");
    set(&engine, target, b"target");
    let claim = engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&peer_bucket).unwrap();
        (node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence)
    });
    assert!(claim.0 > 1, "peer must have a known claim");
    let previous_peer_record = engine.index_log_store.latest_noted_bucket_record(1, peer_bucket);

    let before = TemporalEngine::same_segment_dump_hits_for_sample();
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
    assert_eq!(TemporalEngine::same_segment_dump_hits_for_sample(), before + 1);
    let (wal, index) = durable(&engine).expect("a scoped dump must record its frontier");
    assert!(wal < claim.0 && wal <= manifest.wal_sequence);
    assert!(claim.1 == 0 || index < claim.1);
    assert_eq!(engine.index_log_store.latest_noted_bucket_record(1, peer_bucket), previous_peer_record);
    assert!(engine.shards.with_state(1, |state| {
        state.unwrap().dirty_objects.has_bucket(peer_bucket)
    }));

    engine.wal_store.flush(1).unwrap();
    let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
    let _ = engine.apply_storage_wal_reclaim(plan);
    drop(engine);
    let reopened = open(dir.path());
    assert_eq!(read_back(&reopened, &peer), Some(b"peer".to_vec()));
    assert_eq!(read_back(&reopened, target), Some(b"target".to_vec()));
}

#[test]
fn an_unknown_peer_claim_leaves_the_combined_frontier_unpublished() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set(&engine, "unknown-peer-padding", b"padding");
    dump_everything(&engine, true);
    let previous_frontier = durable(&engine).expect("earlier dump established a frontier");

    let key = "unknown-peer-target";
    let bucket = engine.routing_bucket_for_key(1, key);
    let peer = (0..1024)
        .map(|i| format!("unknown-peer-{i}"))
        .find(|key| engine.routing_bucket_for_key(1, key) != bucket)
        .unwrap();
    let peer_bucket = engine.routing_bucket_for_key(1, &peer);
    set(&engine, &peer, b"peer");
    set(&engine, key, b"target");
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let mut node = shard.bucket_index.bucket_map.get_mut(&peer_bucket).unwrap();
        assert!(node.dirty());
        node.first_dirty_wal_sequence = 0;
    });

    let before = TemporalEngine::same_segment_dump_hits_for_sample();
    let before_record = engine.index_log_store.latest_noted_bucket_record(1, bucket);
    engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
    assert_eq!(TemporalEngine::same_segment_dump_hits_for_sample(), before);
    assert_eq!(durable(&engine), Some(previous_frontier));
    assert!(engine.index_log_store.latest_noted_bucket_record(1, bucket) > before_record);
    assert!(engine.shards.with_state(1, |state| state.unwrap().dirty_objects.has_bucket(peer_bucket)));
}

#[test]
fn same_segment_engine_dump_uses_regular_path_when_batch_will_not_fit() {
    use crate::index_log::set_index_log_segment_bytes_for_test;

    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            set_index_log_segment_bytes_for_test(None);
            TemporalEngine::set_same_segment_dump_for_sample(false);
        }
    }
    let _reset = Reset;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set(&engine, "same-segment-refusal-padding", b"padding");
    dump_everything(&engine, true);
    let key = "same-segment-refused-batch";
    let bucket = engine.routing_bucket_for_key(1, key);
    set(&engine, key, b"complete");
    set_index_log_segment_bytes_for_test(Some(1));
    let before = TemporalEngine::same_segment_dump_hits_for_sample();
    TemporalEngine::set_same_segment_dump_for_sample(true);
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, [bucket], true).unwrap();
    assert_eq!(TemporalEngine::same_segment_dump_hits_for_sample(), before);
    let (wal, index) = durable(&engine).expect("regular append publishes the frontier");
    assert!(wal <= manifest.wal_sequence);
    assert!(index <= manifest.index_log_sequence);
    assert!(engine.index_log_store.latest_noted_bucket_record(1, bucket).is_some());
    assert!(engine.shards.with_state(1, |state| {
        !state.unwrap().dirty_objects.has_bucket(bucket)
    }));
    engine.wal_store.flush(1).unwrap();
    drop(engine);
    assert_eq!(read_back(&open(dir.path()), key), Some(b"complete".to_vec()));
}

fn open_log_carried(dir: &std::path::Path) -> TemporalEngine {
    let engine = open(dir);
    let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: 1, config }).ok);
    engine
}

const CONTAINER_KINDS: [&str; 4] = ["hash", "set", "zset", "list"];

fn run_ok(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn container_key(kind: &str, item: usize) -> String {
    format!("{kind}-{item:02}")
}

fn write_container(engine: &TemporalEngine, kind: &str, item: usize) {
    for element in 0..4 {
        let member = format!("m{element}").into_bytes();
        let key = container_key(kind, item);
        run_ok(engine, match kind {
            "hash" => Command::HashSet { key, field: format!("f{element}"), value: member },
            "set" => Command::SetAdd { key, member },
            "zset" => Command::ZSetAdd { key, member, score: element as f64 },
            _ => Command::ListPush { key, member, left: false },
        });
    }
}

/// Whole object, in a form independent of a set's iteration order; a failed read is its own value.
fn read_container(engine: &TemporalEngine, kind: &str, item: usize) -> String {
    let key = container_key(kind, item);
    let command = match kind {
        "hash" => Command::HashGetAll { key },
        "set" => Command::SetMembers { key },
        "zset" => Command::ZSetRange { key, start: 0, stop: -1, rev: false },
        _ => Command::ListRange { key, start: 0, stop: -1 },
    };
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    if !response.status.ok {
        return format!("FAILED {:?}", response.status);
    }
    match response.response {
        CommandResponse::Members { mut members, .. } => {
            members.sort();
            format!("{members:?}")
        }
        other => format!("{other:?}"),
    }
}

/// A REMOVE AND AN OVERWRITE BETWEEN TWO DUMPS SURVIVE A TRIM AND A RELOAD, for every container
/// kind. Elements are written and dumped; then one element is removed and one overwritten (a hash
/// field deleted and another rewritten, a set member removed and another added, a sorted-set member
/// removed and another re-scored, a list item rewritten in place and the head popped); a second
/// dump, a log reclaim, a reopen. A removed element must not come back from the first record's rows
/// and an overwritten one must read its new value. One hash is deleted whole and one set emptied by
/// removes between the dumps: neither may come back.
///
/// Plant: `KEEP_SUPERSEDED_ELEMENT_ROWS`, a load that keeps an older record's element rows for a
/// key a newer record names (a deleted hash field came back this way).
#[test]
fn a_remove_and_an_overwrite_between_two_dumps_survive_a_trim_and_a_reload() {
    let run = |plant: bool| {
        let dir = tempfile::tempdir().unwrap();
        let mut expected = Vec::new();
        {
            let engine = open_log_carried(dir.path());
            for kind in CONTAINER_KINDS {
                for item in 0..4 {
                    write_container(&engine, kind, item);
                }
            }
            dump_everything(&engine, true);
            for kind in CONTAINER_KINDS {
                for item in 0..4 {
                    let key = container_key(kind, item);
                    match kind {
                        "hash" => {
                            run_ok(&engine, Command::HashDelete { key: key.clone(), field: "f0".into() });
                            run_ok(&engine, Command::HashSet { key, field: "f1".into(), value: b"new".to_vec() });
                        }
                        "set" => {
                            run_ok(&engine, Command::SetRemove { key: key.clone(), member: b"m0".to_vec() });
                            run_ok(&engine, Command::SetAdd { key, member: b"m9".to_vec() });
                        }
                        "zset" => {
                            run_ok(&engine, Command::ZSetRemove { key: key.clone(), member: b"m0".to_vec() });
                            run_ok(&engine, Command::ZSetAdd { key, member: b"m1".to_vec(), score: 9.0 });
                        }
                        _ => {
                            run_ok(&engine, Command::ListSet { key: key.clone(), index: 1, member: b"new".to_vec() });
                            run_ok(&engine, Command::ListPop { key, left: true });
                        }
                    }
                    // A whole container deleted, so the newer record may not name it at all; and a
                    // set emptied by removes.
                    if kind == "hash" && item == 1 {
                        run_ok(&engine, Command::CommonDelete { key: container_key(kind, item) });
                    }
                    if kind == "set" && item == 2 {
                        for member in ["m1", "m2", "m3", "m9"] {
                            run_ok(&engine, Command::SetRemove { key: container_key(kind, item), member: member.as_bytes().to_vec() });
                        }
                    }
                    let before = read_container(&engine, kind, item);
                    // The deleted hash may answer as absent; it must answer the same after the reload.
                    let deleted = kind == "hash" && item == 1;
                    assert!(deleted || !before.starts_with("FAILED"), "{kind}-{item}: {before}");
                    expected.push((kind, item, before));
                }
            }
            dump_everything(&engine, true);
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let _ = engine.apply_storage_wal_reclaim(plan);
        }
        crate::engine::persistence::KEEP_SUPERSEDED_ELEMENT_ROWS.with(|cell| cell.set(plant));
        let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open_log_carried(dir.path())));
        crate::engine::persistence::KEEP_SUPERSEDED_ELEMENT_ROWS.with(|cell| cell.set(false));
        let Ok(reopened) = reopened else { return usize::MAX };
        let changed: Vec<_> = expected
            .iter()
            .filter(|(kind, item, before)| read_container(&reopened, kind, *item) != *before)
            .map(|(kind, item, _)| format!("{kind}-{item}"))
            .collect();
        println!("plant={plant} changed={changed:?}");
        changed.len()
    };
    assert!(run(true) > 0, "the plant changed nothing, so this test cannot see a superseded element row");
    assert_eq!(run(false), 0, "an element removed or overwritten between two dumps changed across a trim and a reload");
}

/// A CONTAINER MOVED OUT OF THE LOG BY A DUMP IS IN THAT DUMP'S RECORD, though nothing wrote to it.
/// Containers are written on the log-carried path and captured clean by a dump that moves nothing,
/// so their elements stay log-resident; the next dump moves them into blocks before its capture,
/// then the log is reclaimed and the shard reopened. Every object must read as it did.
///
/// Plant: `MOVED_KEY_LEFT_CLEAN`, a container move that leaves its key out of the dirty set.
#[test]
fn a_container_moved_by_a_dump_is_in_that_dumps_record() {
    let run = |plant: bool| {
        let dir = tempfile::tempdir().unwrap();
        let mut expected = Vec::new();
        {
            let engine = open_log_carried(dir.path());
            for kind in CONTAINER_KINDS {
                for item in 0..4 {
                    write_container(&engine, kind, item);
                    expected.push((kind, item, read_container(&engine, kind, item)));
                }
            }
            engine.wal_store.flush(1).unwrap();
            // A dump that moves nothing: its clear leaves every container clean and log-resident.
            let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
            engine.clear_dumped_bucket_dirty_state(1, &manifest);
            let resident = engine.wal_resident_block_count(1);
            assert!(resident > 0, "vacuous: nothing is log-resident for the next dump to move");
            crate::engine::lifecycle::MOVED_KEY_LEFT_CLEAN.with(|cell| cell.set(plant));
            dump_everything(&engine, true);
            crate::engine::lifecycle::MOVED_KEY_LEFT_CLEAN.with(|cell| cell.set(false));
            assert!(engine.wal_resident_block_count(1) < resident, "vacuous: the dump moved no container");
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let _ = engine.apply_storage_wal_reclaim(plan);
        }
        let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open_log_carried(dir.path())));
        let Ok(reopened) = reopened else { return usize::MAX };
        expected.iter().filter(|(kind, item, before)| read_container(&reopened, kind, *item) != *before).count()
    };
    assert!(run(true) > 0, "the plant lost nothing, so this test cannot see the container mover's dirty mark");
    assert_eq!(run(false), 0, "a container moved by a dump was lost after a trim and a reload");
}

/// What a crash leaves of the shard's log: every sealed piece, and the active piece only as far as
/// its last barrier reached. The rest of the active piece reads as zeros, as the preallocated
/// reservation a crash leaves behind does.
fn crash_losing_what_the_log_has_not_made_durable(engine: TemporalEngine) {
    use std::io::{Seek, SeekFrom, Write};
    let active = engine.wal_store.info(1).unwrap().path;
    let durable = engine.wal_store.stats_without_rescan(1).persistent_bytes;
    let directory = active.parent().unwrap().to_path_buf();
    let sealed: u64 = std::fs::read_dir(&directory).unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| *path != active)
        .filter(|path| path.file_name().unwrap().to_string_lossy().starts_with("shard-1.wal."))
        .map(|path| std::fs::metadata(path).unwrap().len())
        .sum();
    let durable_in_active = durable.saturating_sub(sealed);
    drop(engine);
    let length = std::fs::metadata(&active).unwrap().len();
    assert!(durable_in_active > 0, "vacuous: nothing in the active piece was ever made durable");
    if durable_in_active < length {
        let mut file = std::fs::OpenOptions::new().write(true).open(&active).unwrap();
        file.seek(SeekFrom::Start(durable_in_active)).unwrap();
        file.write_all(&vec![0u8; (length - durable_in_active) as usize]).unwrap();
        file.sync_all().unwrap();
    }
}

/// A DUMP WAITS FOR THE LOG UP TO WHAT IT CLAIMS. Under asynchronous storage a write is applied
/// and acknowledged before its log record is durable, so a dump can capture an image whose anchor
/// is past what the log has synced. The dump's record claims every log record up to that anchor:
/// a reload replays only what comes after it. If the log loses the claimed records in a crash, the
/// next writes after the restart reuse their sequences, the reload after that skips them as
/// already dumped, and they are gone.
///
/// `roll`: the anchor lands in a piece started after a roll, whose directory entry the barrier
/// must also leave durable.
///
/// Plant: `SKIP_THE_DUMP_LOG_BARRIER`, a dump that publishes without waiting.
fn a_dump_after_unsynced_writes_then_a_crash(plant: bool, roll: bool) -> usize {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        engine.wal_store.disable_background_flush_for_test();
        let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
        assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: 1, config }).ok);
        set(&engine, "warm", &[b'w'; 48]);
        engine.wal_store.flush(1).unwrap();
        if roll {
            // Every append rolls for this one write, so the records after it start a new piece.
            crate::wal::set_wal_segment_bytes_for_test(Some(1));
            set(&engine, "rolled", &[b'r'; 48]);
            crate::wal::set_wal_segment_bytes_for_test(None);
            engine.wal_store.flush(1).unwrap();
        }
        for item in 0..16 {
            set(&engine, &format!("claimed-{item:02}"), &[b'c'; 48]);
        }
        let durable_before = engine.wal_store.stats_without_rescan(1).last_flushed_sequence;
        let applied = engine.shards.with_state(1, |state| state.unwrap().applied_wal_sequence).unwrap_or(0);
        assert!(applied > durable_before, "vacuous: the writes were durable before the dump ({applied} <= {durable_before})");
        crate::engine::bucket_dump_manifest_methods::SKIP_THE_DUMP_LOG_BARRIER.with(|cell| cell.set(plant));
        let dumped = engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true);
        crate::engine::bucket_dump_manifest_methods::SKIP_THE_DUMP_LOG_BARRIER.with(|cell| cell.set(false));
        dumped.unwrap();
        crash_losing_what_the_log_has_not_made_durable(engine);
    }
    // A reload that refuses the log counts as losing everything it was asked to keep.
    let reopen = || std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(dir.path()))).ok();
    // After the crash: what the dump claimed, then writes that take the next log sequences.
    let mut lost = {
        let Some(reopened) = reopen() else { return 48 };
        let mut lost = (0..16)
            .filter(|item| read_back(&reopened, &format!("claimed-{item:02}")) != Some(vec![b'c'; 48]))
            .count();
        for item in 0..16 {
            let response = reopened.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("after-{item:02}"), value: vec![b'a'; 48] },
            });
            if !response.status.ok {
                lost += 1;
            }
        }
        reopened.wal_store.flush(1).unwrap();
        lost
    };
    let Some(again) = reopen() else { return lost + 32 };
    lost += (0..16)
        .filter(|item| read_back(&again, &format!("claimed-{item:02}")) != Some(vec![b'c'; 48]))
        .count();
    lost += (0..16)
        .filter(|item| read_back(&again, &format!("after-{item:02}")) != Some(vec![b'a'; 48]))
        .count();
    lost
}

#[test]
fn a_dump_waits_for_the_log_up_to_its_anchor_and_a_crash_after_it_loses_nothing() {
    assert!(a_dump_after_unsynced_writes_then_a_crash(true, false) > 0,
        "the plant lost nothing, so this test cannot see the dump's barrier");
    assert_eq!(a_dump_after_unsynced_writes_then_a_crash(false, false), 0,
        "a crash after a dump lost keys the dump claimed, or writes made after the restart");
}

#[test]
fn a_dump_whose_anchor_is_in_a_new_piece_loses_nothing_to_a_crash() {
    assert!(a_dump_after_unsynced_writes_then_a_crash(true, true) > 0,
        "the plant lost nothing, so this test cannot see the dump's barrier");
    assert_eq!(a_dump_after_unsynced_writes_then_a_crash(false, true), 0,
        "a crash after a dump whose anchor is in a new piece lost keys");
}

/// UNDER SYNCHRONOUS ACKNOWLEDGEMENT A DUMP SYNCS NOTHING IN THE LOG. Every applied write was made
/// durable by its own group commit before it was acknowledged, so the barrier up to the image's
/// anchor has nothing to wait for. A record past the anchor that no barrier has covered yet -- a
/// writer between its append and its commit -- is not the dump's to sync: syncing it is what made
/// the dump wait out the writers' group writes and stall them behind its own.
///
/// Counted per log store (its `syncs`), so tests running beside this one cannot move it.
///
/// Plant: `DUMP_SYNCS_THE_WHOLE_LOG_TAIL`, the dump flushing the whole tail as it once did.
fn log_syncs_during_a_dump(plant: bool) -> u64 {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    engine.wal_store.disable_background_flush_for_test();
    for item in 0..16 {
        set(&engine, &format!("acked-{item:02}"), &[b'a'; 48]);
    }
    // A record appended past the anchor and not yet covered by a barrier.
    engine.wal_store.append_with_sync(1, Command::StringSet {
        key: "in-flight".to_string(), value: vec![b'f'; 48],
    }, false).unwrap();
    let before = engine.wal_store.stats_without_rescan(1).syncs;
    crate::engine::bucket_dump_manifest_methods::DUMP_SYNCS_THE_WHOLE_LOG_TAIL.with(|cell| cell.set(plant));
    let dumped = engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true);
    crate::engine::bucket_dump_manifest_methods::DUMP_SYNCS_THE_WHOLE_LOG_TAIL.with(|cell| cell.set(false));
    dumped.unwrap();
    engine.wal_store.stats_without_rescan(1).syncs - before
}

#[test]
fn under_synchronous_acknowledgement_a_dump_syncs_nothing_in_the_log() {
    assert!(log_syncs_during_a_dump(true) > 0,
        "the plant synced nothing, so this test cannot see the dump's log sync");
    assert_eq!(log_syncs_during_a_dump(false), 0,
        "a dump synced the log although every write it captured was already durable");
}

#[test]
fn an_index_bound_physical_dump_recovers_after_reopen() {
    let _placement = crate::engine::value_once_in_test(false);
    for unreadable_base in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let engine = open(root.path());
        for row in 0..16 {
            set(&engine, &format!("bound-index-dump-{row}"), &[0x56; 64]);
        }
        engine.enable_bound_dumps_for_test(1);
        let (minimum, expected_phase) = if unreadable_base {
            (0, "join_slab_data_sync_for_index_cut")
        } else {
            (u64::MAX, "slab_data_sync_for_index_cut")
        };
        TemporalEngine::with_overlapping_block_sync_for_test(minimum, || dump_everything(&engine, true));
        let phases = crate::engine::bucket_dump_manifest_methods::take_last_dump_phases();
        assert!(phases.iter().any(|(phase, _)| phase == expected_phase), "{phases:?}");
        let mut recorded = Vec::new();
        engine.index_log_store.for_each_bucket_dump_record(1, |record| {
            recorded.push(record.durable_slab_cut);
        }).unwrap();
        assert!(recorded.iter().any(Option::is_some), "fixture must exercise the index-bound write");
        let base = engine.index_path(1);
        assert!(!base.exists(), "a completing dump must leave the base absent");
        drop(engine);
        if unreadable_base {
            std::fs::write(base, b"invalid index fixture").unwrap();
        }

        let reopened = open(root.path());
        for row in 0..16 {
            assert_eq!(
                get(&reopened, &format!("bound-index-dump-{row}")),
                Some(vec![0x56; 64]),
                "unreadable_base={unreadable_base}",
            );
        }
        if !unreadable_base {
            drop(reopened);
            let index_dir = root.path().join("indexes");
            let stamp_path = crate::engine::routing_range_stamp::routing_range_stamp_path(&index_dir, 1);
            let legacy = crate::shared_store::encode_routing_range_stamp(
                &crate::engine::routing_range_stamp::RoutingRangeStamp {
                    start_routing_bucket: 0,
                    end_routing_bucket: 1023,
                },
            ).unwrap();
            std::fs::write(stamp_path, legacy).unwrap();
            let engine = TemporalEngine::with_local_dirs(
                16 << 20, root.path().join("cache"), root.path().join("blocks"), index_dir,
            );
            let response = engine.load_shard_with(load_request());
            assert_eq!(response.status.code, "index_dump_format", "{response:?}");
        }
    }
}


#[test]
fn an_index_bound_dump_checkpoints_the_cursor_when_the_combined_write_declines() {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TemporalEngine::set_same_segment_dump_for_sample(true);
        }
    }
    let _reset = Reset;
    let _placement = crate::engine::value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = open(root.path());
    engine.enable_bound_dumps_for_test(1);
    set(&engine, "bound-fallback", b"checkpoint the cursor");
    let (_, staged_offset) = engine.block_store.owned_slab_position_for_test(1).unwrap();
    assert!(engine.block_store.durable_owned_cursor_for_test(1) < staged_offset);
    TemporalEngine::set_same_segment_dump_for_sample(false);
    dump_everything(&engine, true);

    assert_eq!(engine.block_store.durable_owned_cursor_for_test(1), staged_offset);
    let mut records = 0;
    engine.index_log_store.for_each_bucket_dump_record(1, |record| {
        assert!(record.durable_slab_cut.is_none());
        records += 1;
    }).unwrap();
    assert!(records > 0);
    drop(engine);
    assert_eq!(get(&open(root.path()), "bound-fallback"), Some(b"checkpoint the cursor".to_vec()));
}
