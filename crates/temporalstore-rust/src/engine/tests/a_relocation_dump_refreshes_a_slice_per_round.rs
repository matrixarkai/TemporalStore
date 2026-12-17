// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A RELOCATION DUMP REFRESHES A CAPPED SLICE PER ROUND, AND NO VACATED SLAB IS RELEASED EARLY.
//!
//! A compaction vacates slabs that the shard's dump manifest still names. The plan refreshes the
//! buckets of that manifest a capped slice per round, until newer manifests cover every one of
//! them and prune drops the old manifest. Checked here:
//!   * the refresh takes several rounds (more buckets than the cap), each within the cap;
//!   * until the set is empty, every vacated slab is still named by a manifest on disk;
//!   * a reopen in the middle reads every key back;
//!   * the set empties within ceil(buckets / cap) + 1 rounds -- including a bucket whose last key
//!     was deleted before the compaction and a bucket whose block list was released, both of which
//!     a dump must still be able to cover, or the round repeats for ever
//!     (`relocation_dump_rounds_without_progress`).

use super::*;
use std::collections::BTreeSet;

const SHARD: u64 = 1;
const ROUTING_END: u32 = 63;
const KEYS: usize = 640;
const CAP: usize = 8;

fn open_local(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(16 * 1024 * 1024, dir.join("cache"), dir.join("blocks"), dir.join("indexes"))
}

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    load(open_local(dir))
}

#[cfg(target_os = "linux")]
fn managed_engine_at(dir: &std::path::Path, issue: bool) -> TemporalEngine {
    std::fs::create_dir_all(dir.join("indexes")).unwrap();
    let mut engine = open_local(dir);
    if issue {
        engine.initialize_local_stored_export_roots(true).expect("issue the fixture's local export namespace");
    } else {
        engine.reopen_local_relocation_exports_if_present().expect("reopen the matching local export namespace");
    }
    load(engine)
}

fn load(engine: TemporalEngine) -> TemporalEngine {
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: ROUTING_END, readonly: false,
        table_name: String::new(),
    }).status.ok);
    engine
}

fn key_at(item: usize) -> String {
    format!("moved-{item:04}")
}

fn value_for(item: usize) -> Vec<u8> {
    vec![(item % 251) as u8; 80]
}

fn read(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    match engine.execute(ExecuteRequest { shard_id: SHARD, command: Command::StringGet { key: key.to_string() } }).response {
        CommandResponse::Bytes { value } => value,
        _ => None,
    }
}

/// Every slab a dump manifest on disk names.
fn named_slabs(engine: &TemporalEngine) -> BTreeSet<u64> {
    engine
        .list_bucket_dump_manifests(SHARD)
        .iter()
        .flat_map(|manifest| manifest.block_slab_ids.iter().copied())
        .collect()
}

fn round(engine: &TemporalEngine) -> crate::engine::reports::StorageLifecycleReport {
    let mut request = crate::engine::reports::StorageLifecycleRequest {
        shard_id: SHARD,
        max_dump_buckets_per_round: CAP,
        prune_bucket_dump_manifests: true,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    };
    let plan = engine.storage_lifecycle_plan(request.clone());
    if plan.reasons.iter().any(|reason| reason == "slot_dump_refresh_after_relocation") {
        request.selected_dump_buckets = plan.selected_dump_buckets.clone();
        engine.apply_planned_page_relocation_lifecycle(request, true, &plan)
    } else {
        engine.apply_storage_lifecycle(request)
    }
}

#[test]
fn cold_export_census_rejects_valid_bytes_under_a_foreign_manifest_name() {
    let _physical = crate::engine::value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path());
    assert!(engine.execute_durable(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key_at(0), value: value_for(0) },
    }).status.ok);
    let manifest = engine.create_bucket_dump_manifest(SHARD, Vec::<u32>::new()).unwrap();
    engine.validate_bucket_dump_manifest(&manifest).unwrap();
    engine.store_bucket_dump_manifest(&manifest).unwrap();
    let index = root.path().join("indexes");
    let entries = crate::engine::bucket_dump_io::list_reclaim_manifests_at(&index).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].manifest_id, manifest.manifest_id);
    let name = crate::engine::bucket_dump_io::bucket_dump_manifest_path(&index, SHARD, &manifest.manifest_id);
    std::fs::rename(&name, name.with_file_name("foreign.manifest")).unwrap();
    let refusal = crate::engine::bucket_dump_io::list_reclaim_manifests_at(&index).unwrap_err();
    assert_eq!(refusal.kind(), std::io::ErrorKind::InvalidData);
    assert!(refusal.to_string().contains("named shard and file identity"));
}

#[cfg(target_os = "linux")]
#[test]
fn server_startup_reopens_only_the_matching_prepared_local_export_binding() {
    let root = tempfile::tempdir().unwrap();
    let blocks = root.path().join("blocks");
    let indexes = root.path().join("indexes");
    let mut standalone = open_local(root.path());
    standalone.reopen_local_relocation_exports_if_present().unwrap();
    assert!(!TemporalEngine::has_local_relocation_binding(&blocks, &indexes));
    assert!(!standalone.block_store.has_managed_stored_exports());
    drop(standalone);

    let engine = managed_engine_at(root.path(), true);
    assert!(TemporalEngine::has_local_relocation_binding(&blocks, &indexes));
    drop(engine);
    let wrong = tempfile::tempdir().unwrap();
    let wrong_index = wrong.path().join("indexes");
    std::fs::create_dir(&wrong_index).unwrap();
    let mut wrong_engine = TemporalEngine::with_local_dirs(
        16 << 20, wrong.path().join("cache"), &blocks, &wrong_index,
    );
    assert!(wrong_engine.reopen_local_relocation_exports_if_present().is_err());
    assert!(!TemporalEngine::has_local_relocation_binding(&wrong.path().join("unbound"), &wrong_index));
    assert!(wrong_engine.block_store.gc_slabs_before(u64::MAX).unwrap_err().to_string()
        .contains("stored export census has not been admitted"));
    drop(wrong_engine);

    let reopened = managed_engine_at(root.path(), false);
    assert!(reopened.block_store.ready_local_stored_export_namespace(&indexes).unwrap().is_some());
}

#[cfg(target_os = "linux")]
#[test]
fn a_metadata_reload_cannot_reinterpret_the_managed_relocation_source_range() {
    let _physical = crate::engine::value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = managed_engine_at(root.path(), true);
    assert!(engine.execute_durable(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key_at(0), value: value_for(0) },
    }).status.ok);
    let bucket = engine.routing_bucket_for_key(SHARD, &key_at(0));
    let original = engine.refresh_stored_relocation_export(SHARD, &[bucket]).unwrap();
    let manifest_path = crate::engine::bucket_dump_io::bucket_dump_manifest_path(
        &root.path().join("indexes"), SHARD, &original.manifest_id,
    );
    let before = std::fs::read(&manifest_path).unwrap();
    assert!(engine.reload_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD, load_version: 1, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: ROUTING_END + 1, readonly: false,
        table_name: String::new(),
    }).status.ok);
    let refused = engine.refresh_stored_relocation_export(SHARD, &[bucket]).unwrap_err();
    assert_eq!(refused.code, "relocation_export_scope_changed");
    assert_eq!(engine.list_bucket_dump_manifests(SHARD).len(), 1);
    assert_eq!(std::fs::read(manifest_path).unwrap(), before);
}

#[cfg(target_os = "linux")]
#[test]
fn a_managed_physical_export_never_adopts_wal_backed_image_coverage() {
    fn write_and_capture_wal_value(engine: &TemporalEngine) -> crate::engine::reports::BucketDumpManifest {
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: key_at(0), value: value_for(0) },
        }).status.ok);
        let address = engine.string_block_address(SHARD, &key_at(0)).expect("real String placement");
        assert!(crate::wal_record::is_wal_resident(address.block_slab_id()), "exercise the real WAL-backed path");
        let bucket = engine.routing_bucket_for_key(SHARD, &key_at(0));
        let export = engine.create_bucket_dump_manifest(SHARD, [bucket]).expect("ordinary v4 export remains available");
        assert_eq!(export.version, 4);
        assert!(!export.wal_frames.is_empty());
        engine.validate_bucket_dump_manifest(&export).expect("the ordinary WAL export is genuinely valid");
        export
    }

    let _wal = crate::engine::value_once_in_test(true);
    let warm_root = tempfile::tempdir().unwrap();
    let engine = managed_engine_at(warm_root.path(), true);
    let ordinary = write_and_capture_wal_value(&engine);
    let failure = engine.refresh_stored_relocation_export(SHARD, &ordinary.bucket_ids).unwrap_err();
    assert_eq!(failure.code, "relocation_export_unavailable");
    assert!(failure.message.contains("WAL-backed block dependencies"));
    assert!(engine.list_bucket_dump_manifests(SHARD).is_empty());
    assert_eq!(read(&engine, &key_at(0)), Some(value_for(0)));

    let cold_root = tempfile::tempdir().unwrap();
    let legacy = engine_at(cold_root.path());
    let stored = write_and_capture_wal_value(&legacy);
    legacy.store_bucket_dump_manifest(&stored).expect("the standalone path still stores v4 exports");
    let path = crate::engine::bucket_dump_io::bucket_dump_manifest_path(
        &cold_root.path().join("indexes"), SHARD, &stored.manifest_id,
    );
    let before = std::fs::read(&path).unwrap();
    drop(legacy);
    let mut reopened = open_local(cold_root.path());
    let error = reopened.initialize_local_stored_export_roots(true).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
    assert!(error.to_string().contains("physical v3 image"));
    assert!(reopened.block_store.gc_slabs_before(u64::MAX).unwrap_err().to_string()
        .contains("stored export census has not been admitted"));
    assert_eq!(std::fs::read(path).unwrap(), before);
}

#[cfg(target_os = "linux")]
#[test]
fn first_managed_relocation_keeps_the_qualified_range_after_reopen() {
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = managed_engine_at(dir.path(), true);
    let key = key_at(0);
    let value = value_for(0);
    assert!(engine.execute_durable(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key.clone(), value: value.clone() },
    }).status.ok);
    let bucket = engine.routing_bucket_for_key(SHARD, &key);
    let original = engine.refresh_stored_relocation_export(SHARD, &[bucket]).unwrap();
    let base_path = engine.index_path(SHARD);
    assert!(!base_path.try_exists().unwrap(), "the source must start without a base");
    let old = engine.string_block_address(SHARD, &key).unwrap();
    assert!(original.block_slab_ids.contains(&old.block_slab_id()));
    engine.block_store.roll_slab_for_shard(SHARD).unwrap();
    engine.compact_shard_blocks_draining_sliced(
        SHARD, BTreeSet::from([old.block_slab_id()]), CAP,
    ).unwrap();
    assert_ne!(engine.string_block_address(SHARD, &key).unwrap(), old);
    let base_bytes = std::fs::read(&base_path).expect("first managed move publishes a base");
    let base = crate::engine::decode_index_bytes(&base_bytes).unwrap();
    assert_eq!(base.source_owner_range, Some((0, ROUTING_END)));
    drop(engine);

    let reopened = managed_engine_at(dir.path(), false);
    assert_eq!(read(&reopened, &key), Some(value));
    let successor = reopened.refresh_stored_relocation_export(SHARD, &[bucket]).unwrap();
    reopened.validate_bucket_dump_manifest(&successor).unwrap();
    assert!(!successor.block_slab_ids.contains(&old.block_slab_id()));
    assert!(reopened.list_bucket_dump_manifests(SHARD).iter()
        .any(|manifest| manifest.manifest_id == original.manifest_id));
}

#[cfg(target_os = "linux")]
#[test]
fn a_relocation_dump_refreshes_a_slice_per_round_and_releases_nothing_early() {
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let mut engine = managed_engine_at(dir.path(), true);
    let emptied = engine.routing_bucket_for_key(SHARD, &key_at(0));
    let released_bucket = (0..KEYS)
        .map(|item| engine.routing_bucket_for_key(SHARD, &key_at(item)))
        .find(|bucket| *bucket != emptied)
        .expect("a second bucket");
    // A released bucket retains its original page. Give it its own slab so it cannot
    // keep every other key's source slab live after those keys have been relocated.
    for released_phase in [false, true] {
        if released_phase {
            engine.block_store.roll_slab_for_shard(SHARD).unwrap();
        }
        for item in (0..KEYS).filter(|item|
            (engine.routing_bucket_for_key(SHARD, &key_at(*item)) == released_bucket) == released_phase)
        {
            assert!(engine.execute_durable(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: key_at(item), value: value_for(item) },
            }).status.ok);
        }
    }
    let released_source_slabs: BTreeSet<u64> = (0..KEYS)
        .filter(|item| engine.routing_bucket_for_key(SHARD, &key_at(*item)) == released_bucket)
        .map(|item| engine.string_block_address(SHARD, &key_at(item))
            .expect("a seeded released-bucket page").block_slab_id())
        .collect();
    assert!(!released_source_slabs.is_empty());
    assert!((0..KEYS)
        .filter(|item| engine.routing_bucket_for_key(SHARD, &key_at(*item)) != released_bucket)
        .all(|item| !released_source_slabs.contains(&engine.string_block_address(SHARD, &key_at(item))
            .expect("a seeded drainable page").block_slab_id())),
        "the released bucket must not share a source slab with the drainable keys");
    engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true)
        .expect("the clearing dump failed");
    assert!(engine.list_bucket_dump_manifests(SHARD).is_empty(),
        "ordinary completion must not create a stored export");
    let original_buckets: Vec<_> = (0..=ROUTING_END).collect();
    let old = engine.refresh_stored_relocation_export(SHARD, &original_buckets)
        .expect("durably capture the initial installable export");
    assert!(!old.index_bytes.is_empty(), "the initial export must carry the index image");
    engine.validate_bucket_dump_manifest(&old).expect("validate the initial export");
    assert!(engine.list_bucket_dump_manifests(SHARD).iter().any(|stored|
        stored.manifest_id == old.manifest_id && stored.checksum == old.checksum),
        "the planner needs the exact export in its durable manifest listing");
    assert!(!old.block_slab_ids.is_empty()
        && old.block_slab_ids.iter().all(|slab| !crate::wal_record::is_wal_resident(*slab)),
        "the relocation fixture needs real physical source slabs");
    let covered: BTreeSet<u32> = old.bucket_ids.iter().copied().collect();
    let old_pin = crate::block_store::StoredExportPinKey {
        shard_id: SHARD, manifest_id: old.manifest_id.clone(), manifest_checksum: old.checksum.clone(),
    };
    let old_path = crate::engine::bucket_dump_io::bucket_dump_manifest_path(
        &dir.path().join("indexes"), SHARD, &old.manifest_id,
    );
    assert!(covered.len() > CAP * 2, "the dump covers {} buckets, too few for several rounds", covered.len());
    // One bucket loses its last key before the compaction: a dump must still cover it.
    let deleted: BTreeSet<usize> = (0..KEYS).filter(|item| engine.routing_bucket_for_key(SHARD, &key_at(*item)) == emptied).collect();
    for item in &deleted {
        assert!(engine.execute(ExecuteRequest { shard_id: SHARD, command: Command::StringDelete { key: key_at(*item) } }).status.ok);
    }
    engine.write_ahead_log_store().flush(SHARD).expect("commit the deleted bucket before relocation");
    // A second bucket has its block list released: still routable, and a dump must still cover it.
    let (released, _blocks, refused) = engine.release_bucket_index_blocks(SHARD, vec![released_bucket]);
    assert!(released > 0 && refused == 0,
        "bucket {released_bucket} was not released (released {released}, refused {refused}), so that case did not happen");
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter()
        .filter(|slab| !released_source_slabs.contains(slab)).collect();
    engine.block_store.roll_slab_for_shard(SHARD).unwrap();
    engine.compact_shard_blocks_draining_sliced(SHARD, drain.clone(), 200).expect("the compaction failed");
    let vacated: BTreeSet<u64> = drain.iter().copied().filter(|slab| old.block_slab_ids.contains(slab)).collect();
    assert!(!vacated.is_empty(), "no vacated slab is named by the dump, so this measures nothing");
    let after_compaction = engine.storage_lifecycle_plan(crate::engine::reports::StorageLifecycleRequest {
        shard_id: SHARD,
        max_dump_buckets_per_round: CAP,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
    assert!(vacated.iter().all(|slab| after_compaction.stale_block_slab_ids.contains(slab)),
        "the source slabs must actually be vacated before the refresh starts: {after_compaction:?}");
    assert!(after_compaction.reasons.iter().any(|reason| reason == "slot_dump_refresh_after_relocation"),
        "the real planner must request a relocation refresh: {after_compaction:?}");

    let no_progress_before = crate::engine::relocation_dump_rounds_without_progress();
    let limit = covered.len().div_ceil(CAP) + 1;
    let read_scope = |engine: &TemporalEngine| {
        engine.shards.with_state(SHARD, |state| {
            state.map(|state| (state.source_owner_range, state.routing_range()))
        })
    };
    let mut refresh_rounds = 0usize;
    let mut reopened = false;
    let mut settled_unlink = false;
    for _ in 0..limit + 2 {
        let before: BTreeSet<_> = engine.list_bucket_dump_manifests(SHARD).into_iter()
            .map(|manifest| manifest.manifest_id).collect();
        let scope_before = read_scope(&engine);
        let (report, injected) = crate::block_store::stored_export_namespace::with_remove_barrier_fault(
            SHARD, &old.manifest_id, || round(&engine),
        );
        if !report.plan.reasons.iter().any(|reason| reason == "slot_dump_refresh_after_relocation") {
            assert!(!report.storage_lifecycle_metrics.contains_key("timing_relocation_export_us"));
            assert!(injected, "the real prune did not reach the predecessor's post-unlink barrier");
            let failed = report.manifest_prune_report.expect("a managed prune was attempted");
            let failure = failed.error.expect("the real prune must report the directory barrier failure");
            assert_eq!(failure.code, "slot_dump_prune_failed");
            assert_eq!(failure.message, "injected stored export directory barrier failure");
            assert!(!failed.removed_manifest_ids.contains(&old.manifest_id));
            assert_eq!(std::fs::symlink_metadata(&old_path).unwrap_err().kind(), std::io::ErrorKind::NotFound);
            let namespace = engine.block_store.ready_local_stored_export_namespace(&engine.index_dir)
                .expect("the reopened namespace remains current").expect("managed namespace");
            assert!(engine.block_store.holds_stored_export(&namespace, &old_pin));

            // Give the collector no live references for the vacated slabs. Its own pin check
            // must retain them even while the predecessor's name is missing from every listing.
            let floor = vacated.iter().copied().max().unwrap() + 1;
            let live: Vec<_> = engine.block_store.slab_ids().unwrap().into_iter()
                .filter(|id| !vacated.contains(id)).collect();
            let gc = engine.block_store.gc_slabs_before_with_live_refs(floor, live.iter().copied()).unwrap();
            assert!(vacated.iter().all(|id| gc.retained_live_block_slab_ids.contains(id)));
            assert!(gc.removed_block_slab_ids.iter().all(|id| !vacated.contains(id)));

            let retry = round(&engine).manifest_prune_report.expect("retry the pending directory barrier");
            assert!(retry.error.is_none(), "retry must certify the real predecessor unlink");
            assert_eq!(retry.removed_manifest_ids.iter().filter(|id| *id == &old.manifest_id).count(), 1);
            assert!(!engine.block_store.holds_stored_export(&namespace, &old_pin));
            let gc = engine.block_store.gc_slabs_before_with_live_refs(floor, live).unwrap();
            assert!(vacated.iter().all(|id| gc.removed_block_slab_ids.contains(id)),
                "successfully retired vacated slabs must not stay pinned");
            settled_unlink = true;
            break;
        }
        assert!(!injected, "a capped coverage round must not prune its predecessor");
        refresh_rounds += 1;
        for key in ["timing_dump_us", "timing_dump_phase_wal_dependency_proof_us",
            "timing_relocation_export_us", "timing_relocation_export_phase_wal_dependency_proof_us"] {
            assert!(report.storage_lifecycle_metrics.contains_key(key), "{}", {
                let base = std::fs::read(engine.index_path(SHARD))
                    .map_err(|error| error.to_string())
                    .and_then(|bytes| crate::engine::decode_index_bytes(&bytes))
                    .map(|state| state.source_owner_range);
                format!("missing separate phase {key}: round={refresh_rounds} reopened={reopened} \
                    before={scope_before:?} after={:?} durable_base_scope={base:?}",
                    read_scope(&engine))
            });
        }
        assert!(report.plan.selected_dump_buckets.len() <= CAP,
            "a round selected {} buckets, over the cap of {CAP}", report.plan.selected_dump_buckets.len());
        let successors: Vec<_> = engine.list_bucket_dump_manifests(SHARD).into_iter()
            .filter(|manifest| !before.contains(&manifest.manifest_id)).collect();
        assert_eq!(successors.len(), 1, "a capped refresh must publish one stored successor");
        let successor = &successors[0];
        assert_eq!(successor.bucket_ids, report.plan.selected_dump_buckets.iter().copied()
            .collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>());
        assert!(successor.block_slab_ids.iter().all(|id| !vacated.contains(id)),
            "successor still names a vacated physical slab");
        engine.validate_bucket_dump_manifest(successor).expect("validate the durable successor");
        let named = named_slabs(&engine);
        for slab in &vacated {
            assert!(named.contains(slab),
                "vacated slab {slab} stopped being named by a manifest while the refresh was still pending");
        }
        if refresh_rounds == 2 && !reopened {
            drop(engine);
            engine = managed_engine_at(dir.path(), false);
            reopened = true;
            let wrong = (0..KEYS).filter(|item| {
                let expected = (!deleted.contains(item)).then(|| value_for(*item));
                read(&engine, &key_at(*item)) != expected
            }).count();
            assert_eq!(wrong, 0, "{wrong} of {KEYS} keys read back wrong after the reopen in the middle");
        }
    }
    assert!(settled_unlink, "the loop never exercised stored-export unlink and durability retry");
    assert!(reopened, "the refresh ended before the reopen, so the reopen measured nothing");
    assert!(refresh_rounds >= 2, "the refresh took {refresh_rounds} round(s): the cap did not bound it");
    assert!(refresh_rounds <= limit,
        "the refresh was still asking after {refresh_rounds} rounds (limit {limit}): a bucket no dump covers keeps it alive");
    assert_eq!(crate::engine::relocation_dump_rounds_without_progress(), no_progress_before,
        "a dump left the relocation set no smaller");
    let named = named_slabs(&engine);
    assert!(vacated.iter().all(|slab| !named.contains(slab)),
        "the refresh ended and a manifest still names a vacated slab: it is pinned for good");
    drop(engine);
    let engine = managed_engine_at(dir.path(), false);
    let wrong = (0..KEYS).filter(|item| {
        let expected = (!deleted.contains(item)).then(|| value_for(*item));
        read(&engine, &key_at(*item)) != expected
    }).count();
    assert_eq!(wrong, 0, "{wrong} of {KEYS} keys read back wrong at the end");
}
