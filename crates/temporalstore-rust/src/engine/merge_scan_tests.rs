// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE MERGE SCAN STEPS OVER OBJECTS, NOT BUCKETS.
//!
//! A step looks at no more than [`MERGE_SCAN_OBJECTS_PER_STEP`] objects from a cursor that persists
//! between steps, through each bucket's owners. An object with fewer than two refs is passed over
//! before anything is allocated for it, so a step over a store with nothing to merge builds no
//! identity index and visits no owner through one:
//!
//! * a hash of three small blocks is found again after the cursor has passed it and wrapped;
//! * an idle step's identity visits are zero and its objects are within the budget;
//! * the plant restores the bucket walk (every block of every object of 200 buckets), and the same
//!   guard must then see identity visits.

use super::*;
use crate::engine::{MergeScanCursor, MERGE_SCAN_OBJECTS_PER_STEP};

/// Single-block objects spread across the shard's buckets: many more than one step's budget.
const FILLER: usize = 2_000;
/// The hash whose fields are written one command each, so each field is its own small block.
const TRIPLE: &str = "triple";

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(
        engine
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                load_version: 0,
                local_node_id: None,
                shard_uri: String::new(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: String::new(),
            })
            .status
            .ok
    );
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: Config { version: 2, async_storage: false, ..Config::default() },
            })
            .ok
    );
    engine
}

fn hash_set(engine: &TemporalEngine, key: &str, field: &str, value: Vec<u8>) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashSet { key: key.into(), field: field.into(), value },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

/// `FILLER` one-field hashes and as many strings, all single-block, and the three-block hash when
/// `with_triple`.
fn seed(engine: &TemporalEngine, with_triple: bool) {
    for i in 0..FILLER {
        hash_set(engine, &format!("filler-{i}"), "f", vec![1; 32]);
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("string-{i}"), value: vec![2; 32] },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    if with_triple {
        for field in 0..3u8 {
            hash_set(engine, TRIPLE, &format!("f-{field}"), vec![field; 64]);
        }
    }
    // CONTROL: the owners index the object scan reads is there, so a pass of these tests is not
    // the bucket-walk fallback passing for it.
    let owners = engine.shards.with_state(1, |shard| shard.unwrap().bucket_index.bucket_owners.get().is_some());
    assert!(owners, "the shard has no owners index, so the step would fall back to the bucket walk");
}

/// One step over the seeded store, with the identity visits it made on this thread.
fn idle_step(plant: bool) -> (crate::engine::MergeScan, usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed(&engine, false);
    super::compaction_slices::MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(|walk| walk.set(plant));
    let mut cursor = MergeScanCursor::default();
    let measured = crate::engine::state::measure_block_identity_visits_for_test(|| {
        engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP)
    });
    super::compaction_slices::MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(|walk| walk.set(false));
    measured
}

/// THE SCAN STILL FINDS A THREE-BLOCK HASH AFTER ITS CURSOR WRAPS. The cursor starts just past the
/// hash's bucket, so the hash can only be reached by wrapping to the first bucket; every step stays
/// within its object budget, and the candidate names all three blocks.
#[test]
fn the_merge_scan_finds_a_three_block_object_after_the_cursor_wraps() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed(&engine, true);
    // The hash is dumped first: its blocks are held by the log until then, and the scan leaves such an
    // object alone.
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    let bucket = block_routing_bucket(TRIPLE, 0, u32::MAX);
    let mut cursor = MergeScanCursor { bucket: Some(bucket), next_owner: usize::MAX };
    let mut wrapped = false;
    let mut steps = 0;
    let candidate = loop {
        let scan = engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP);
        assert!(scan.examined_objects <= MERGE_SCAN_OBJECTS_PER_STEP,
            "a step looked at {} objects past a budget of {MERGE_SCAN_OBJECTS_PER_STEP}", scan.examined_objects);
        if let Some(found) = scan.candidates.into_iter().find(|candidate| &*candidate.object_key == TRIPLE) {
            break found;
        }
        wrapped |= scan.wrapped;
        steps += 1;
        assert!(steps < 1_000, "the scan never found the three-block hash");
    };
    assert!(wrapped, "the hash was found before the cursor wrapped, so the wrap was not exercised");
    assert!(steps > 1, "CONTROL: one step covered the whole shard, so the cursor carried nothing");
    assert_eq!(candidate.blocks.len(), 3, "the hint picked {} of the hash's 3 blocks", candidate.blocks.len());
}

/// AN IDLE STEP LOOKS AT OBJECTS AND BUILDS NO IDENTITY INDEX. Over a store of single-block objects
/// the step finds nothing, looks at no more than its budget of objects, and visits no owner through
/// an identity index (the bucket walk rebuilt one per bucket and visited every owner in it).
#[test]
fn an_idle_merge_scan_step_visits_no_identity_index() {
    let (scan, identity_visits) = idle_step(false);
    assert!(scan.candidates.is_empty(), "a store of single-block objects gave candidates: {scan:?}");
    assert!(scan.examined_objects > 0, "CONTROL: the step looked at no object, so it measured nothing");
    assert!(scan.examined_objects <= MERGE_SCAN_OBJECTS_PER_STEP,
        "an idle step looked at {} objects past a budget of {MERGE_SCAN_OBJECTS_PER_STEP}", scan.examined_objects);
    assert_eq!(identity_visits, 0, "an idle step visited {identity_visits} owners through an identity index");
}

/// THE PLANT: the step walks whole buckets again. The guard above must then see identity visits.
#[test]
fn with_the_bucket_walk_planted_an_idle_step_visits_owners_through_an_identity_index() {
    let (scan, identity_visits) = idle_step(true);
    assert!(scan.examined_buckets > 0, "CONTROL: the planted walk entered no bucket");
    assert!(identity_visits > 0, "the planted bucket walk visited no owner, so the guard above proves nothing");
}

/// Fields of the hash the merge tests fold: written one command each, so each is its own block.
const CATALOG_FIELDS: usize = 12;

fn seed_catalog(engine: &TemporalEngine) {
    for field in 0..CATALOG_FIELDS {
        hash_set(engine, "catalog", &format!("f-{field}"), vec![field as u8; 64]);
    }
    engine.block_store.roll_slab_for_shard(1).unwrap();
}

#[test]
fn merge_scan_zero_preserves_cursor_and_both_paths_pick_the_same_blocks() {
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed_catalog(&engine);
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    check_merge_scan_paths(&engine);
}

#[test]
fn matrixobject_merge_scan_reads_the_same_tier_without_directory_publication() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    struct Mount(SharedRoots);
    impl Drop for Mount {
        fn drop(&mut self) { stop_shared_roots(&self.0); }
    }
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
    serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "tier-scan/").unwrap();
    let mount = Mount(roots);
    let engine = open(dir.path());
    seed_catalog(&engine);
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    let swaps = || mount.0.named().map(|(_, path)| {
        crate::served_storage::served_storage_root_counters(path).unwrap().directory_swaps
    });
    let before = swaps();
    check_merge_scan_paths(&engine);
    assert_eq!(swaps(), before);
}

fn check_merge_scan_paths(engine: &TemporalEngine) {
    assert!(engine.shards.with_state(1, |shard| shard.unwrap().bucket_index.bucket_owners.get().is_some()));
    let scan_path = |fallback| {
        let mut cursor = MergeScanCursor { bucket: Some(u32::MAX), next_owner: 7 };
        let saved = cursor.clone();
        let (idle, scan) = super::compaction_slices::MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(|walk| {
            let previous = walk.replace(fallback);
            let idle = engine.merge_scan_step(1, &mut cursor, 0);
            let scan = engine.merge_scan_step(1, &mut MergeScanCursor::default(), MERGE_SCAN_OBJECTS_PER_STEP);
            walk.set(previous);
            (idle, scan)
        });
        assert_eq!(cursor, saved);
        assert!(!idle.wrapped && idle.candidates.is_empty());
        assert_eq!((idle.examined_buckets, idle.examined_objects), (0, 0));
        assert!(scan.examined_buckets > 0);
        assert_eq!(scan.candidates.len(), 1);
        let candidate = &scan.candidates[0];
        assert_eq!(&*candidate.object_key, "catalog");
        let addresses: Vec<_> = candidate.blocks.iter()
            .map(|entry| (entry.block_slab_id(), entry.offset())).collect();
        assert!(addresses.len() >= 3);
        assert!(addresses.windows(2).all(|pair| pair[0] < pair[1]));
        (addresses, candidate.remove_tombstone)
    };
    assert_eq!(scan_path(false), scan_path(true));
}

/// Whether one full pass of the scan, from the first bucket to its wrap, offers the hash.
fn scan_offers_the_catalog(engine: &TemporalEngine) -> bool {
    let mut cursor = MergeScanCursor::default();
    for _ in 0..1_000 {
        let scan = engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP);
        if scan.candidates.iter().any(|candidate| &*candidate.object_key == "catalog") {
            return true;
        }
        if scan.wrapped {
            return false;
        }
    }
    panic!("the scan never wrapped");
}

/// THE HINT LEAVES AN OBJECT WHOSE BLOCKS THE LOG STILL HOLDS. Right after its writes every block of
/// the hash has a log registration, and a merge of it would have to retire those; the scan offers no
/// candidate, so no merge runs and none can reach a whole-shard finish. After a dump the same hash is
/// offered.
fn registered_object_is_offered(walk_buckets: bool, hint_planted: bool) -> (bool, bool) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed_catalog(&engine);
    assert!(
        crate::engine::block_in_wal::has_registrations(&engine.block_store, 1),
        "CONTROL: the hash holds no log registration, so the scan has nothing to leave it for"
    );
    super::compaction_slices::MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(|walk| walk.set(walk_buckets));
    super::compaction_slices::MERGE_HINT_IGNORES_REGISTRATIONS_FOR_PLANT.with(|plant| plant.set(hint_planted));
    let before_dump = scan_offers_the_catalog(&engine);
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    let after_dump = scan_offers_the_catalog(&engine);
    super::compaction_slices::MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(|walk| walk.set(false));
    super::compaction_slices::MERGE_HINT_IGNORES_REGISTRATIONS_FOR_PLANT.with(|plant| plant.set(false));
    (before_dump, after_dump)
}

#[test]
fn a_merge_scan_offers_no_object_whose_blocks_the_log_still_holds_until_a_dump() {
    assert_eq!(registered_object_is_offered(false, false), (false, true));
}

#[test]
fn the_bucket_walk_leaves_a_registered_object_until_a_dump_too() {
    assert_eq!(registered_object_is_offered(true, false), (false, true));
}

/// THE PLANT: the hint ignores registrations. The registered hash is offered again, so the two guards
/// above go red.
#[test]
fn with_the_hint_planted_a_registered_object_is_offered_before_its_dump() {
    assert_eq!(registered_object_is_offered(false, true), (true, true));
    assert_eq!(registered_object_is_offered(true, true), (true, true));
}

/// The distinct blocks the live index names for the hash.
fn catalog_blocks(engine: &TemporalEngine) -> usize {
    engine.shards.with_state(1, |shard| {
        collect_live_block_entries(shard.unwrap())
            .into_iter()
            .filter(|entry| &*entry.object_key == "catalog")
            .map(|entry| (entry.address.block_slab_id(), entry.address.offset()))
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    })
}

/// The hash's fields that do not read back their value.
fn wrong_catalog_fields(engine: &TemporalEngine) -> Vec<usize> {
    (0..CATALOG_FIELDS)
        .filter(|field| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashGet { key: "catalog".into(), field: format!("f-{field}") },
            });
            !matches!(
                (response.status.ok, response.response),
                (true, CommandResponse::Bytes { value: Some(value) }) if value == vec![*field as u8; 64]
            )
        })
        .collect()
}

/// What one merge of the hash did while another object holds a log registration in the shard.
struct MergeOutcome {
    whole_shard_finishes: u64,
    merge_whole_shard_finishes: u64,
    before: usize,
    after: usize,
    wrong: Vec<usize>,
    reopened_blocks: usize,
    reopened_wrong: Vec<usize>,
}

fn merge_beside_a_registration(wait_planted: bool, records_planted_away: bool) -> MergeOutcome {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed_catalog(&engine);
    // THE HASH IS DUMPED FIRST. Merged straight after its writes, every block it holds still has a log
    // registration, and retiring those needs the whole-shard image finish: the case this fixture is not
    // about. With the dump, the only registration in the shard is another object's.
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    // Another object's block is still held by the log: the state right after a burst of writes.
    crate::engine::block_in_wal::register_at(&engine.block_store, 1, 4_242, None, 1, 1, &engine.wal_store);
    assert!(
        crate::engine::block_in_wal::has_registrations(&engine.block_store, 1),
        "CONTROL: no log registration in the shard, so the merge would end on its records anyway"
    );
    let before = catalog_blocks(&engine);
    let mut cursor = MergeScanCursor::default();
    let candidate = loop {
        let scan = engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP);
        if let Some(found) = scan.candidates.into_iter().find(|candidate| &*candidate.object_key == "catalog") {
            break found;
        }
        assert!(!scan.wrapped, "CONTROL: the scan did not pick the hash's small blocks");
    };
    super::compaction_slices::MERGE_FINISH_WAITS_ON_REGISTRATIONS_FOR_PLANT.with(|plant| plant.set(wait_planted));
    super::compaction_slices::MERGE_RECORDS_NOT_APPENDED_FOR_PLANT.with(|plant| plant.set(records_planted_away));
    let finishes_before = super::whole_shard_finishes_on_this_thread_for_test();
    let merge_finishes_before = super::compaction_slices::MERGE_WHOLE_SHARD_FINISHES_ON_THIS_THREAD.with(std::cell::Cell::get);
    let merged = engine.merge_object_blocks(1, &candidate);
    let whole_shard_finishes = super::whole_shard_finishes_on_this_thread_for_test() - finishes_before;
    let merge_whole_shard_finishes =
        super::compaction_slices::MERGE_WHOLE_SHARD_FINISHES_ON_THIS_THREAD.with(std::cell::Cell::get) - merge_finishes_before;
    super::compaction_slices::MERGE_FINISH_WAITS_ON_REGISTRATIONS_FOR_PLANT.with(|plant| plant.set(false));
    super::compaction_slices::MERGE_RECORDS_NOT_APPENDED_FOR_PLANT.with(|plant| plant.set(false));
    assert!(merged.expect("the merge failed"), "the merge did not run");
    let after = catalog_blocks(&engine);
    let wrong = wrong_catalog_fields(&engine);
    drop(engine);
    let reopened = open(dir.path());
    MergeOutcome {
        whole_shard_finishes,
        merge_whole_shard_finishes,
        before,
        after,
        wrong,
        reopened_blocks: catalog_blocks(&reopened),
        reopened_wrong: wrong_catalog_fields(&reopened),
    }
}

/// A MERGE ENDS ON ITS RELOCATION RECORDS WHILE ANOTHER OBJECT HOLDS A LOG REGISTRATION. It takes no
/// whole-shard finish, folds the hash onto fewer blocks, every field reads back, and a reopen finds
/// the hash on the merged blocks with every field intact.
#[test]
fn a_merge_ends_on_its_records_while_another_object_holds_a_log_registration() {
    let outcome = merge_beside_a_registration(false, false);
    assert_eq!(outcome.whole_shard_finishes, 0,
        "the merge took {} whole-shard finishes for one object", outcome.whole_shard_finishes);
    assert_eq!(outcome.merge_whole_shard_finishes, 0, "the merge counter saw a merge that paid the image finish");
    assert!(outcome.after < outcome.before, "the merge left the hash on {} blocks, from {}", outcome.after, outcome.before);
    assert!(outcome.wrong.is_empty(), "the merge lost or changed fields {:?}", outcome.wrong);
    assert_eq!(outcome.reopened_blocks, outcome.after,
        "after a reopen the hash is on {} blocks, not the {} the merge left", outcome.reopened_blocks, outcome.after);
    assert!(outcome.reopened_wrong.is_empty(), "fields {:?} are wrong after a reopen", outcome.reopened_wrong);
}

/// PLANT: the merge waits on other objects' registrations again. It must then pay a whole-shard
/// finish, or the count above cannot see one.
#[test]
fn with_the_registration_wait_planted_a_merge_pays_a_whole_shard_finish() {
    let outcome = merge_beside_a_registration(true, false);
    assert!(outcome.whole_shard_finishes > 0, "the planted wait took no whole-shard finish, so the test above proves nothing");
    assert!(outcome.merge_whole_shard_finishes > 0, "the merge counter did not count the merge that paid the image finish");
}

/// PLANT: the merge's records are counted but never appended. A reopen must then find the hash on
/// its old blocks, or the reopen check above cannot see a merge that was never made durable.
#[test]
fn with_the_merge_records_planted_away_a_reopen_finds_the_old_blocks() {
    let outcome = merge_beside_a_registration(false, true);
    assert_eq!(outcome.whole_shard_finishes, 0, "CONTROL: the planted merge took the image finish, so its records were not the only copy");
    assert_ne!(outcome.reopened_blocks, outcome.after,
        "with no records appended the reopen still found the merged blocks, so the reopen check proves nothing");
}

/// What one merge that ended on its records did across a dump with no base image and a reopen.
struct DumpedMerge {
    before: usize,
    after: usize,
    reopened_blocks: usize,
    reopened_wrong: Vec<usize>,
}

/// The hash is written and dumped by a completing dump (bucket records, no base image), another
/// object then holds a log registration, the hash is merged, and the engine is reopened over the same
/// directories. The reopen rebuilds from the bucket records and the merge's relocation records alone.
fn merge_after_a_dump_then_reopen(records_planted_away: bool) -> DumpedMerge {
    let dir = tempfile::tempdir().unwrap();
    let (before, after);
    {
        let engine = open(dir.path());
        seed_catalog(&engine);
        engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
        crate::engine::block_in_wal::register_at(&engine.block_store, 1, 4_242, None, 1, 1, &engine.wal_store);
        assert!(
            crate::engine::block_in_wal::has_registrations(&engine.block_store, 1),
            "CONTROL: no log registration in the shard, so the merge would end on its records anyway"
        );
        before = catalog_blocks(&engine);
        let mut cursor = MergeScanCursor::default();
        let candidate = loop {
            let scan = engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP);
            if let Some(found) = scan.candidates.into_iter().find(|candidate| &*candidate.object_key == "catalog") {
                break found;
            }
            assert!(!scan.wrapped, "CONTROL: the scan did not pick the hash's small blocks");
        };
        super::compaction_slices::MERGE_RECORDS_NOT_APPENDED_FOR_PLANT.with(|plant| plant.set(records_planted_away));
        let merged = engine.merge_object_blocks(1, &candidate);
        super::compaction_slices::MERGE_RECORDS_NOT_APPENDED_FOR_PLANT.with(|plant| plant.set(false));
        assert!(merged.expect("the merge failed"), "the merge did not run");
        after = catalog_blocks(&engine);
    }
    let reopened = open(dir.path());
    DumpedMerge {
        before,
        after,
        reopened_blocks: catalog_blocks(&reopened),
        reopened_wrong: wrong_catalog_fields(&reopened),
    }
}

/// EVERY FIELD OF A HASH READS BACK AFTER A MERGE THAT ENDED ON ITS RECORDS, A DUMP WITH NO BASE
/// IMAGE AND A REOPEN. The merge folds the hash onto fewer blocks, and the reopen finds it on exactly
/// those blocks with every field intact.
#[test]
fn every_field_of_a_merged_hash_reads_back_after_a_dump_without_a_base_and_a_reopen() {
    let outcome = merge_after_a_dump_then_reopen(false);
    println!("MERGE THEN DUMP: {} blocks before, {} after the merge, {} after the reopen, wrong fields {:?}",
        outcome.before, outcome.after, outcome.reopened_blocks, outcome.reopened_wrong);
    assert!(outcome.after < outcome.before, "CONTROL: the merge left the hash on {} blocks, from {}", outcome.after, outcome.before);
    assert!(outcome.reopened_wrong.is_empty(), "fields {:?} are wrong after the reopen", outcome.reopened_wrong);
    assert_eq!(outcome.reopened_blocks, outcome.after,
        "after the reopen the hash is on {} blocks, not the {} the merge left", outcome.reopened_blocks, outcome.after);
}

/// PLANT: the merge's records are never appended. The reopen must then find the hash on its old
/// blocks, or the reopen check above cannot see a merge that was never made durable.
#[test]
fn with_the_merge_records_planted_away_a_dumped_hash_reopens_on_its_old_blocks() {
    let outcome = merge_after_a_dump_then_reopen(true);
    assert!(outcome.after < outcome.before, "CONTROL: the planted merge did not fold the hash in memory");
    assert_ne!(outcome.reopened_blocks, outcome.after,
        "with no records appended the reopen still found the merged blocks, so the reopen check proves nothing");
}

#[test]
fn matrixobject_merge_rechecks_recipients_after_copy_before_install() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    use crate::served_storage::{create_dir_all, serve_root_from_object_store_batched, stop_serving_root, ServedRootOwnershipLost};

    struct Mounted(SharedRoots, std::path::PathBuf);
    impl Drop for Mounted {
        fn drop(&mut self) {
            crate::engine::set_slice_copied_for_test(None);
            TemporalEngine::before_relocation_index_for_test(None);
            stop_shared_roots(&self.0);
            stop_serving_root(&self.1);
        }
    }
    fn addresses(engine: &TemporalEngine) -> std::collections::BTreeSet<(u64, u64)> {
        engine.shards.with_state(1, |shard| {
            collect_live_block_entries(shard.unwrap()).into_iter()
                .filter(|entry| &*entry.object_key == "catalog")
                .map(|entry| (entry.address.block_slab_id(), entry.address.offset()))
                .collect()
        })
    }
    let _physical = crate::engine::value_once_in_test(false);
    #[derive(Clone, Copy)]
    enum Fault { Takeover, Remount, Layout, InFlight, None }
    for (fault, late) in [
        (Fault::Takeover, false), (Fault::Layout, false), (Fault::None, false),
        (Fault::Takeover, true), (Fault::Layout, true), (Fault::Remount, true), (Fault::InFlight, true),
    ] {
        let plane = std::sync::Arc::new(std::sync::Mutex::new(crate::matrixobject_test_plane::Shared::default()));
        let backend = crate::served_storage::tests::matrixobject_over(&plane);
        let mount = |path: &std::path::Path| {
            let roots = SharedRoots::under(&path.join("indexes"), &path.join("blocks"));
            serve_shared_roots(&roots, backend.clone(), "merge/").unwrap();
            Mounted(roots, path.join("next"))
        };
        let expected = {
            let dir = tempfile::tempdir().unwrap();
            let mounted = mount(dir.path());
            let engine = open(dir.path());
            seed_catalog(&engine);
            engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
            let before = addresses(&engine);
            let mark = engine.index_log_store().last_sequence_unflushed(1);
            let mut cursor = MergeScanCursor::default();
            let candidate = (0..1000).find_map(|_| {
                engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP)
                    .candidates.into_iter().find(|item| &*item.object_key == "catalog")
            }).expect("missing merge candidate");
            let runtime = crate::data_node::DataNodeRuntime::new_without_workers_with_options(
                engine.clone(),
                crate::data_node::DataNodeRuntimeOptions {
                    worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
                },
            );
            let old = mounted.0.slab.clone();
            let next = mounted.1.clone();
            let store = backend.clone();
            let inject = move |engine: &TemporalEngine| {
                if matches!(fault, Fault::Remount) {
                    serve_root_from_object_store_batched(&old, store.clone(), "merge/slab/").unwrap();
                    assert!(engine.maintenance_roots().lost_owner());
                } else if matches!(fault, Fault::Takeover) {
                    serve_root_from_object_store_batched(&next, store.clone(), "merge/slab/").unwrap();
                    let err = create_dir_all(old.join("stale")).unwrap_err();
                    assert!(err.get_ref().is_some_and(|e| e.is::<ServedRootOwnershipLost>()));
                } else {
                    let roots = engine.maintenance_roots();
                    roots.fence_layout_for_test(0);
                    assert!(roots.layout_fenced());
                    assert!(!roots.lost_owner());
                }
            };
            let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
            if matches!(fault, Fault::InFlight) {
                let seen = observed.clone();
                let slab = mounted.0.slab.clone();
                crate::engine::set_slice_copied_for_test(Some(Box::new(move |_| {
                    let slab = slab.clone();
                    let seen = seen.clone();
                    plane.lock().unwrap().after_append = Some(Box::new(move |key| {
                        *seen.lock().unwrap() = Some(key.to_owned());
                        let roots = crate::served_storage::MaintenanceRoots::capture([slab.as_path(); 3]);
                        roots.fence_layout_for_test(2);
                    }));
                })));
            } else if late {
                TemporalEngine::before_relocation_index_for_test(Some(Box::new(inject)));
            } else if !matches!(fault, Fault::None) {
                crate::engine::set_slice_copied_for_test(Some(Box::new(inject)));
            }
            let (report, stopped) = runtime.run_pending_merge_tick_for_test(1, candidate, matches!(fault, Fault::None));
            crate::engine::set_slice_copied_for_test(None);
            let after = addresses(&engine);
            if !matches!(fault, Fault::None) {
                if matches!(fault, Fault::InFlight) {
                    let key = observed.lock().unwrap().take().expect("missing slab append");
                    assert!(key.contains("merge/slab/object-"), "unexpected append {key}");
                }
                let code = if matches!(fault, Fault::Layout | Fault::InFlight) { "compaction_layout_fenced" } else { "compaction_owner_lost" };
                assert_eq!(report.status.code, code);
                assert!(stopped);
                assert!(report.metrics_reap.is_none());
                assert!(report.executed_stages.is_empty());
                assert_eq!(report.skipped_stages, ["compact_pages_failed"]);
                if late {
                    assert!(after.len() < before.len());
                    let pins = engine.unpublished_compaction_slabs.read().unwrap();
                    assert!(before.iter().all(|(id, _)| pins[&1].contains(id)));
                } else {
                    assert_eq!(after, before);
                }
                assert_eq!(engine.index_log_store().last_sequence_unflushed(1), mark);
            } else {
                assert!(report.status.ok);
                assert!(!stopped);
                assert!(report.metrics_reap.is_some());
                assert_eq!(report.executed_stages, ["compact_pages"]);
                assert!(after.len() < before.len());
            }
            if late { before } else { after }
        };
        let fresh = tempfile::tempdir().unwrap();
        let _mounted = mount(fresh.path());
        let reopened = open(fresh.path());
        assert_eq!(addresses(&reopened), expected);
        assert!(wrong_catalog_fields(&reopened).is_empty());
    }
}
