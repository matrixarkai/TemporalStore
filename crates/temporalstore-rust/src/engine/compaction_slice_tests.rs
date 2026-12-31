// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The sliced pass: what holds while the shard write guard is free between slices.

use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

fn open(dir: &std::path::Path) -> TemporalEngine {
    open_over(dir, u32::MAX)
}

fn open_over(dir: &std::path::Path, end_routing_bucket: u32) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket, readonly: false, table_name: String::new(),
    }).status.ok);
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

fn value_of(i: usize, generation: u8) -> Vec<u8> {
    vec![(i as u8).wrapping_add(generation); 96]
}

/// Strings, a hash and a set, so the pass moves a keyed model, a folded container and a flat one.
/// Returns the slabs the pass drains: every slab but the newest, which holds the rewrites made after
/// the roll.
fn seed(engine: &TemporalEngine, keys: usize) -> (BTreeMap<String, Vec<u8>>, BTreeSet<u64>) {
    let mut expected = BTreeMap::new();
    let mut commands = Vec::new();
    // The keys in the middle of the sort order live on a slab of their own. A pass walks keys in
    // sorted order, so that slab runs out of live blocks at a boundary in the middle of the pass,
    // while the durable index still names it -- which is what the pin exists for.
    let middle = |i: usize| (200..300).contains(&i);
    for i in (0..keys).filter(|i| !middle(*i)) {
        commands.push(Command::StringSet { key: format!("key-{i}"), value: value_of(i, 0) });
        expected.insert(format!("key-{i}"), value_of(i, 0));
    }
    for i in 0..12 {
        commands.push(Command::HashSet {
            key: "catalog".into(),
            field: format!("f-{i}"),
            value: vec![i as u8; 64],
        });
        commands.push(Command::SetAdd { key: "order".into(), member: format!("m-{i}").into_bytes() });
    }
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    engine.block_store.roll_slab_for_shard(1).unwrap();
    let mut commands = Vec::new();
    for i in (0..keys).filter(|i| middle(*i)) {
        commands.push(Command::StringSet { key: format!("key-{i}"), value: value_of(i, 0) });
        expected.insert(format!("key-{i}"), value_of(i, 0));
    }
    if !commands.is_empty() {
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
        engine.block_store.roll_slab_for_shard(1).unwrap();
    }
    for i in 0..keys / 20 {
        write(engine, i, 1, &mut expected);
    }
    let newest = *engine.block_store.slab_ids().unwrap().iter().max().unwrap();
    let drain = engine
        .block_store
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|slab| *slab != newest)
        .collect();
    (expected, drain)
}

fn write(engine: &TemporalEngine, i: usize, generation: u8, expected: &mut BTreeMap<String, Vec<u8>>) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: format!("key-{i}"), value: value_of(i, generation) },
    });
    assert!(response.status.ok);
    expected.insert(format!("key-{i}"), value_of(i, generation));
}

fn read(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    });
    assert!(response.status.ok);
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("unexpected response {other:?}"),
    }
}

fn assert_every_key_reads(engine: &TemporalEngine, expected: &BTreeMap<String, Vec<u8>>, when: &str) {
    for (key, value) in expected {
        assert_eq!(read(engine, key).as_ref(), Some(value), "{when}: {key} did not read back");
    }
    let field = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashGet { key: "catalog".into(), field: "f-3".into() },
    });
    assert!(
        matches!(field.response, CommandResponse::Bytes { value: Some(ref value) } if *value == vec![3u8; 64]),
        "{when}: a hash field did not read back"
    );
}

/// What the invariant says holds whenever the guard is free: the bucket index names the blocks the
/// model maps hold, and the per-slab live tally agrees with a walk of the index.
fn assert_index_agrees(engine: &TemporalEngine, when: &str) {
    engine.shards.with_state_mut(1, |owner_state| {
        let shard = owner_state.unwrap();
        let name = |entries: Vec<LiveBlockEntry>| -> BTreeSet<(String, u64, u64, u64)> {
            entries
                .into_iter()
                .filter(|entry| !entry.deleted)
                .map(|entry| {
                    (
                        entry.object_key.to_string(),
                        entry.address.block_slab_id(),
                        entry.address.offset(),
                        entry.address.length(),
                    )
                })
                .collect()
        };
        let held = name(collect_live_block_entries(shard));
        let derived = name(collect_model_live_block_entries(shard));
        assert_eq!(
            held.difference(&derived).count() + derived.difference(&held).count(),
            0,
            "{when}: the bucket index and the model maps name different blocks: {:?} / {:?}",
            held.difference(&derived).take(3).collect::<Vec<_>>(),
            derived.difference(&held).take(3).collect::<Vec<_>>()
        );
        let drift = reconcile_block_slab_live(shard);
        assert_eq!(drift.drifted_slabs, 0, "{when}: the live tally disagrees with the index: {drift:?}");
    });
}

#[test]
fn selected_compaction_visits_one_owner_across_every_live_model() {
    use crate::engine::storage_bucket_internals::model_kind_registry_guards;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let fixture = model_kind_registry_guards::shard_holding_one_block_of_every_kind();
    let entries = collect_model_live_block_entries(&fixture);
    assert_eq!(entries.len(), 15);
    for entry in entries {
        let mut shard = fixture.clone();
        let keys = std::collections::HashSet::from([entry.object_key.clone()]);
        let mut stats = CompactionRewriteStats::for_round(99, 0, 0);
        engine.relocate_keyed_blocks(1, &mut shard, 0, u32::MAX, Some(&keys), &mut stats).unwrap();
        engine.relocate_unkeyed_blocks(1, &mut shard, 0, u32::MAX, Some(&keys), &mut stats).unwrap();
        assert_eq!(stats.decisions, 1, "selected {}:{}", entry.kind, entry.object_key);
        assert!(stats.moved.is_empty(), "zero budget must not move a block");
    }
}

#[test]
fn selected_series_compaction_does_not_visit_unrelated_owners() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let mut shard = ShardState::default();
    let at = ElementEntry::from_parts(3, 128, 64, Some(0), None);
    for index in 0..100_000 {
        shard.features_mut().insert(format!("feature-{index}").into(),
            BTreeMap::from([(1, at.clone())]).into());
        shard.context_nodes_mut().insert(format!("node-{index}").into(), at.clone());
    }
    let keys = std::collections::HashSet::from([Arc::from("feature-7")]);
    let mut stats = CompactionRewriteStats::for_round(99, 0, 0);
    engine.relocate_unkeyed_blocks(1, &mut shard, 0, u32::MAX, Some(&keys), &mut stats).unwrap();
    assert_eq!(stats.decisions, 1);
}

#[test]
fn scoped_compaction_identity_still_names_a_misfiled_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let commands = (0..16).map(|index| Command::StringSet {
        key: format!("key-{index}"), value: value_of(index, 0),
    }).collect();
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    engine.shards.with_state_mut(1, |owner_state| {
        let shard = owner_state.unwrap();
        let original = *shard.bucket_index.bucket_map.keys().next().unwrap();
        let mut wrong = original.wrapping_add(1);
        while shard.bucket_index.bucket_map.contains_key(&wrong) { wrong = wrong.wrapping_add(1); }
        let node = shard.bucket_index.bucket_map.remove(&original).unwrap();
        let blocks = node.block_index.len();
        shard.bucket_index.bucket_map.insert(wrong, node);
        shard.bucket_index.ensure_bucket_owners();
        let mut entries = Vec::new();
        storage_bucket_internals::visit_owned_bucket_live_block_entries(
            shard, &wrong, shard.bucket_index.bucket_map.get(&wrong).unwrap(),
            |entry| entries.push(entry),
        );
        assert!(blocks > 0);
        assert_eq!(entries.len(), blocks, "a scoped inversion must not hide damaged blocks");
        let report = validate_bucket_ownership_index_from_entries(1, shard, &entries, 0, u32::MAX);
        assert!(!report.mismatches.is_empty());
    });
}

#[test]
fn a_selected_entity_key_must_keep_its_canonical_numeric_suffix() {
    use crate::engine::storage_bucket_internals::model_kind_registry_guards;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let mut shard = model_kind_registry_guards::shard_holding_one_block_of_every_kind();
    for key in ["ctx:entity:t:n:01", "ctx:entity:t:n:+1", "ctx:entity:t:n:other"] {
        let keys = std::collections::HashSet::from([Arc::from(key)]);
        let mut stats = CompactionRewriteStats::for_round(99, 0, 0);
        engine.relocate_unkeyed_blocks(1, &mut shard, 0, u32::MAX, Some(&keys), &mut stats).unwrap();
        assert_eq!(stats.decisions, 0, "{key} is not the owner key of entity 1");
    }
}

#[test]
fn selected_entity_compaction_moves_only_the_named_point_and_keeps_its_bytes() {
    use crate::engine::timestamped_series::TimestampedSeries;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let mut shard = ShardState::default();
    let mut points = BTreeMap::new();
    for entity in 1..=3 {
        let key = format!("collection:with:colons:{entity}");
        let bucket = block_routing_bucket(&key, 0, u32::MAX);
        let address = append_value(&engine.cache.for_shard(1), &engine.block_store, 1, &value_of(entity, 0),
            Some(stable_block_object_id(1, "context_entity", &key)), None, Some(bucket), false).unwrap();
        points.insert(entity as u64, address);
    }
    let before = points.clone();
    shard.context_entities_mut().insert(Arc::from("collection:with:colons"), points.into());
    let target = engine.block_store.roll_slab_for_shard(1).unwrap().new_block_slab_id;
    let mut stats = CompactionRewriteStats::for_round(target, u64::MAX, usize::MAX);
    let keys = std::collections::HashSet::from([Arc::from("collection:with:colons:2")]);
    engine.relocate_unkeyed_blocks(1, &mut shard, 0, u32::MAX, Some(&keys), &mut stats).unwrap();
    assert_eq!(stats.decisions, 1);
    assert_eq!(stats.moved.len(), 1);
    assert_eq!(stats.moved[0].object_key, "collection:with:colons:2");
    let series = shard.context_entities().get("collection:with:colons").unwrap();
    for entity in [1, 3] {
        assert_eq!(TimestampedSeries::get(series, entity), before.get(&entity));
    }
    let address = TimestampedSeries::get(series, 2).unwrap();
    assert_eq!(address.block_slab_id(), target);
    let key = "collection:with:colons:2";
    engine.cache.invalidate_shard(1).unwrap();
    assert_eq!(read_block_bytes(&engine.cache.for_shard(1), &engine.block_store, 1, address,
        BlockIdentity::of(1, "context_entity", key, None),
        Some(block_routing_bucket(key, 0, u32::MAX))).unwrap(), value_of(2, 0));
}

/// Objects a round of this test may choose: a round takes whole buckets until it has this many.
const FEATURE_ROUND_OBJECTS: usize = 16;

fn feature_slice_case(count: usize, cursor: bool, routing_end: u32) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            super::compaction_slices::ROUND_OBJECTS_FOR_TEST.with(|cap| cap.set(None));
        }
    }
    let _reset = Reset;
    super::compaction_slices::ROUND_OBJECTS_FOR_TEST.with(|cap| cap.set(Some(FEATURE_ROUND_OBJECTS)));
    let dir = tempfile::tempdir().unwrap();
    let engine = open_over(dir.path(), routing_end);
    let commands = (0..count).map(|index| Command::FeatureAppend {
        key: format!("feature-{index}"),
        points: vec![FeaturePoint { timestamp_ms: 1, value: value_of(index, 0) }],
    }).collect();
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    let drain = engine.block_store.slab_ids().unwrap().into_iter().collect::<BTreeSet<_>>();
    engine.block_store.roll_slab_for_shard(1).unwrap();
    if !cursor {
        engine.shards.with_state_mut(1, |owner_state| {
            owner_state.unwrap().bucket_index.block_slab_live.forget_for_test();
        });
    }
    let started = std::time::Instant::now();
    let (progress, identity_visits) = crate::engine::state::measure_block_identity_visits_for_test(|| {
        engine.compact_shard_blocks_slice(1, &drain, 16).unwrap()
    });
    let first_slice_us = started.elapsed().as_micros();
    let remaining = engine.shards.with_state(1, |owner_state| {
        collect_model_live_block_entries(owner_state.unwrap()).iter()
            .filter(|entry| drain.contains(&entry.address.block_slab_id())).count()
    });
    // A drain ends when its slabs count zero live blocks: a first slice that emptied them (one
    // routing bucket, taken whole) ends the pass; any other first slice leaves more to do.
    let expected = if cursor && remaining == 0 { super::SliceProgress::Done } else { super::SliceProgress::More };
    assert_eq!(progress, expected,
        "first slice left {remaining} of {count} on the drain slabs, cursor={cursor}, end={routing_end}");
    // A round takes WHOLE buckets until it has chosen its objects. With one routing bucket
    // (`routing_end == 0`) every owner is in it, so the first round moves them all; with a wide
    // range a bucket holds few owners and the round stops just past its object cap.
    let moved = count - remaining;
    if routing_end == 0 {
        assert_eq!(moved, count, "the only bucket was not taken whole, cursor={cursor}");
    } else if cursor {
        assert!(moved > 0 && moved < count,
            "first round moved {moved} of {count} owners, cursor={cursor}, end={routing_end}");
        let mut owners = std::collections::BTreeMap::new();
        for index in 0..count {
            let bucket = engine.routing_bucket_for_key(1, &format!("feature-{index}"));
            *owners.entry(bucket).or_insert(0usize) += 1;
        }
        // The final whole bucket can overshoot the limit by at most its size minus one.
        assert!(moved < FEATURE_ROUND_OBJECTS + owners.values().max().unwrap(),
            "first round moved {moved} owners past an object cap of {FEATURE_ROUND_OBJECTS}");
    } else {
        // A pass with no tally takes an explicit key list, `round_size` keys at a time.
        assert!(remaining < count && remaining >= count - 16,
            "first slice moved {moved} of {count} owners, cursor={cursor}");
    }
    if cursor && routing_end >= 1023 {
        assert!(identity_visits < count / 2,
            "first slice visited {identity_visits} identity owners out of {count}");
    }
    assert_index_agrees(&engine, "after the first feature slice");
    let tail_started = std::time::Instant::now();
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 16).unwrap();
    eprintln!("FEATURE_COMPACTION keys={count} cursor={cursor} routing_end={routing_end} first_slice_us={first_slice_us} first_slice_owners={} tail_and_publication_us={}",
        count - remaining, tail_started.elapsed().as_micros());
    assert_index_agrees(&engine, "after all feature slices");
    engine.flush_shard_index(1);
    drop(engine);
    let reopened = open_over(dir.path(), routing_end);
    reopened.cache.invalidate_shard(1).unwrap();
    reopened.shards.with_state(1, |owner_state| {
        let shard = owner_state.unwrap();
        let entries = collect_model_live_block_entries(shard);
        assert_eq!(entries.len(), count);
        assert!(entries.iter().all(|entry| !drain.contains(&entry.address.block_slab_id())));
        for entry in entries {
            let index = entry.object_key.strip_prefix("feature-").unwrap().parse::<usize>().unwrap();
            let bytes = read_block_bytes(&reopened.cache.for_shard(1), &reopened.block_store, 1, &entry.address,
                BlockIdentity::of(1, "feature", &entry.object_key, None),
                Some(entry.filed_routing_bucket)).unwrap();
            let points = super::super::packed_blocks::decode_feature_block(&bytes).unwrap();
            assert_eq!(points, vec![FeaturePoint { timestamp_ms: 1, value: value_of(index, 0) }]);
        }
    });
}

#[test]
fn feature_only_compaction_moves_a_slice_instead_of_the_whole_shard() {
    for (cursor, end) in [(false, u32::MAX), (true, u32::MAX), (true, 1023), (true, 0)] {
        feature_slice_case(256, cursor, end);
    }
}

#[test]
fn feature_compaction_slices_at_scale() {
    feature_slice_case(100_000, true, 1023);
}

/// A pass in slices holds the invariant at EVERY boundary, with writes, a delete and a whole-round
/// attempt landing between slices, and what it publishes survives a restart.
#[test]
fn a_sliced_pass_keeps_every_key_readable_and_the_index_consistent_between_slices() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine, 400);
    let expected = Arc::new(Mutex::new(expected));
    let pre_round = engine.live_block_slab_ids(1);
    let boundaries = Arc::new(Mutex::new(0usize));
    {
        let expected = Arc::clone(&expected);
        let boundaries = Arc::clone(&boundaries);
        let pre_round = pre_round.clone();
        super::compaction_slices::set_slice_boundary_for_test(Some(Box::new(move |engine| {
            let at = {
                let mut count = boundaries.lock().unwrap();
                *count += 1;
                *count
            };
            let when = format!("slice boundary {at}");
            let mut expected = expected.lock().unwrap();
            assert_every_key_reads(engine, &expected, &when);
            assert_index_agrees(engine, &when);
            // The slabs the durable index still names must stay out of reclaim's reach.
            let live = engine.live_block_slab_ids(1);
            let all_shards = engine.live_block_slab_ids_all_shards();
            for slab in &pre_round {
                assert!(live.contains(slab), "{when}: slab {slab} was released");
                assert!(all_shards.contains(slab), "{when}: slab {slab} was released for reclaim");
            }
            // Writes and a delete between slices: some of the keys the pass has not reached, some it
            // has.
            write(engine, at * 7 % 400, 2, &mut expected);
            write(engine, 399 - at, 3, &mut expected);
            if at == 1 {
                // A container element rewritten between slices: its fresh registration must
                // survive the finish.
                assert!(
                    engine
                        .execute(ExecuteRequest {
                            shard_id: 1,
                            command: Command::HashSet {
                                key: "catalog".into(),
                                field: "f-5".into(),
                                value: vec![77u8; 64],
                            },
                        })
                        .status
                        .ok
                );
            }
            if at == 2 {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringDelete { key: "key-250".into() },
                });
                assert!(response.status.ok);
                expected.remove("key-250");
                assert!(read(engine, "key-250").is_none());
                // A whole round must not start under a pass in flight.
                let refused = engine.compact_shard_blocks(1).expect_err("a pass owns the shard");
                assert_eq!(refused.code, "compaction_pass_in_progress");
            }
        })));
    }
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
    super::compaction_slices::set_slice_boundary_for_test(None);
    let slices = *boundaries.lock().unwrap();
    assert!(slices >= 8, "the fixture produced {slices} boundaries, so the guard was released too rarely to prove anything");

    let expected = expected.lock().unwrap().clone();
    assert_every_key_reads(&engine, &expected, "after the pass");
    assert_index_agrees(&engine, "after the pass");
    // The pass moved what it was asked to: no live block remains on a drain slab.
    let still_on_drain = engine.shards.with_state_mut(1, |owner_state| {
        collect_live_block_entries(owner_state.as_deref().unwrap())
            .into_iter()
            .filter(|entry| drain.contains(&entry.address.block_slab_id()))
            .count()
    });
    assert_eq!(still_on_drain, 0, "blocks were left on the drained slabs");
    // And the published index is complete: a restart serves the same values.
    drop(engine);
    let restarted = open(dir.path());
    assert_every_key_reads(&restarted, &expected, "after a restart");
    let field = restarted.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashGet { key: "catalog".into(), field: "f-5".into() },
    });
    assert!(
        matches!(field.response, CommandResponse::Bytes { value: Some(ref v) } if *v == vec![77u8; 64]),
        "a hash field rewritten between slices did not survive a restart"
    );
}

/// A ROUND NAMES THE BLOCKS THE LOG WAS HOLDING THAT IT TOOK OUT, each with the placement it had.
/// A string or series block is found by its object alone, a container element by its object AND its
/// element name, and a block with no registration is not named. Two elements of one object with one
/// registered must name exactly that one: looking an element up by its object alone would name both
/// or neither. Dropping the element name from the lookup turns this red.
#[test]
fn a_round_names_the_log_placements_of_the_blocks_it_moved() {
    use super::super::block_in_wal::wal_resident_key;
    use super::super::compaction::{CompactionRewriteStats, MovedBlock, RelocatedWalBlock};
    use super::super::hashing::stable_block_object_id;
    use super::super::state::WalResidentBlock;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let entry = crate::block_store::ElementEntry::default;
    let moved = |model: &str, key: &str, element: Option<&str>| MovedBlock {
        model_id: model.to_string(),
        object_key: key.to_string(),
        element_name: element.map(str::to_string),
        old: entry(),
        new: entry(),
    };
    let string_object = stable_block_object_id(1, "string", "held");
    let hash_object = stable_block_object_id(1, "hash", "catalog");
    engine.shards.with_state_mut(1, |owner_state| {
        let shard = owner_state.unwrap();
        shard.wal_resident_blocks.insert(
            wal_resident_key(string_object, None),
            WalResidentBlock { log_id: 3, sequence: 41 },
        );
        shard.wal_resident_blocks.insert(
            wal_resident_key(hash_object, Some("f-1")),
            WalResidentBlock { log_id: 3, sequence: 42 },
        );
    });
    let mut stats = CompactionRewriteStats::for_drain_round(1, u64::MAX, usize::MAX, BTreeSet::new());
    stats.moved = vec![
        moved("string", "held", None),
        moved("string", "never-in-the-log", None),
        moved("hash", "catalog", Some("f-1")),
        moved("hash", "catalog", Some("f-2")),
    ];
    engine.shards.with_state_mut(1, |owner_state| {
        stats.note_relocated_wal_blocks(1, owner_state.as_deref().unwrap());
    });
    assert_eq!(
        stats.relocated_wal_blocks,
        vec![
            RelocatedWalBlock { object_id: string_object, element_name: None, from_log_id: 3, from_sequence: 41 },
            RelocatedWalBlock {
                object_id: hash_object,
                element_name: Some("f-1".to_string()),
                from_log_id: 3,
                from_sequence: 42,
            },
        ],
        "a round must name exactly the moved blocks the log held, one per registration"
    );
}

/// A second pass over slabs nothing is left on does no work: no roll, no publish.
#[test]
fn a_pass_with_nothing_on_the_drain_slabs_does_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_, drain) = seed(&engine, 60);
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
    let slabs = engine.block_store.slab_ids().unwrap();
    let log_sequence = engine.index_log_store.stats(1).last_sequence;
    reset_live_block_scan_entries();
    engine.compact_shard_blocks_draining_sliced(1, drain, 32).unwrap();
    assert_eq!(engine.block_store.slab_ids().unwrap(), slabs, "a pass with nothing to move rolled a slab");
    // AN IDLE PASS WALKS NOTHING AND WRITES NOTHING: the per-slab tally says no block is left on the
    // drained slabs, so the gate answers without a walk, and no step ran, so no record was appended.
    assert_eq!(
        live_block_scan_entries(),
        0,
        "a pass with nothing on the drain slabs walked the shard to find that out"
    );
    assert_eq!(
        engine.index_log_store.stats(1).last_sequence,
        log_sequence,
        "a pass with nothing to move appended an index-log record"
    );
}

/// A PASS MAKES THE RELOCATION OF EVERY BLOCK IT MOVED DURABLE. Each slice's moves become relocation
/// records (old item, new item, element name, one of each per block), appended after the blocks they
/// name are synced, so recovery can repoint a block from the base image plus the records. Not
/// appending them (dropping `flush_relocation_records`, or its call at the finish) leaves the log with
/// none, and this turns red.
#[test]
fn a_pass_writes_a_durable_relocation_record_for_every_block_it_moved() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_, drain) = seed(&engine, 60);
    let expected: BTreeSet<_> = engine.shards.with_state(1, |owner_state| {
        collect_live_block_entries(owner_state.unwrap())
            .into_iter()
            .filter(|entry| !entry.deleted && drain.contains(&entry.address.block_slab_id()))
            .map(|entry| (entry.address.block_slab_id(), entry.address.offset(), entry.address.length()))
            .collect()
    });
    assert!(!expected.is_empty(), "the fixture must leave live blocks on the drain slabs");
    engine.compact_shard_blocks_draining_sliced(1, drain, 32).unwrap();
    let mut recorded = BTreeSet::new();
    let mut ordinary = 0usize;
    engine.index_log_store.for_each_delta_record_above_anchor(1, 0, 0, |record| {
        if record.relocated_from.is_empty() {
            ordinary += 1;
            return;
        }
        assert_eq!(record.relocated_from.len(), record.items.len(), "unpaired relocation items");
        assert_eq!(record.relocated_elements.len(), record.items.len(), "unpaired element names");
        for from in &record.relocated_from {
            let address = from.entry.as_ref().expect("a moved block must have its old address");
            assert!(recorded.insert((address.block_slab_id(), address.offset(), address.length())),
                "the pass recorded one source block twice");
        }
    }).expect("the durable relocation log must decode completely");
    assert!(ordinary > 0, "the guard must distinguish relocation records from ordinary deltas");
    assert_eq!(recorded, expected, "the pass must record exactly every block it moved");
}

// One string per owner gives exactly one relocation pair per live input page.
use super::compaction_slices::ImageFinish;

fn terminal_receipt_case(keys: usize, fail_tail: bool) -> (String, Vec<usize>) {
    use super::compaction_slices::{FAIL_FINAL_RELOCATION_APPEND, PASS_SUMMARY};
    // These receipts count an image publish: the image finish, opted into.
    let _image = ImageFinish::opt_in();

    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let expected: BTreeMap<_, _> = (0..keys)
        .map(|i| (format!("receipt-{i}"), value_of(i, 0)))
        .collect();
    let commands = expected.iter()
        .map(|(key, value)| Command::StringSet { key: key.clone(), value: value.clone() })
        .collect();
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    engine.block_store.roll_slab_for_shard(1).unwrap();

    PASS_SUMMARY.with(|receipt| receipt.take());
    FAIL_FINAL_RELOCATION_APPEND.with(|fail| fail.set(fail_tail));
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
    assert!(!FAIL_FINAL_RELOCATION_APPEND.with(|fail| fail.replace(false)),
        "the final relocation append was never reached");
    let receipt = PASS_SUMMARY.with(|receipt| receipt.take()).expect("terminal receipt");
    let mut batches = Vec::new();
    let mut destinations = BTreeSet::new();
    engine.index_log_store.for_each_delta_record_above_anchor(1, 0, 0, |record| {
        if !record.relocated_from.is_empty() {
            assert_eq!(record.relocated_from.len(), record.items.len());
            batches.push(record.items.len());
            for item in &record.items {
                let address = item.entry.as_ref().expect("relocation names a destination");
                assert!(destinations.insert((address.block_slab_id(), address.offset(), address.length())),
                    "each selected string has a distinct recorded destination");
            }
        }
    }).unwrap();
    drop(engine);
    let reopened = open(dir.path());
    for (key, value) in &expected {
        assert_eq!(read(&reopened, key).as_ref(), Some(value), "after terminal receipt: {key}");
    }
    assert_index_agrees(&reopened, "after terminal receipt");
    reopened.shards.with_state(1, |owner_state| {
        let shard = owner_state.expect("reopened shard");
        let indexed: BTreeSet<_> = collect_live_block_entries(shard).into_iter()
            .filter(|entry| !entry.deleted)
            .map(|entry| (entry.object_key.to_string(), entry.address.block_slab_id(),
                          entry.address.offset(), entry.address.length()))
            .collect();
        let served: BTreeSet<_> = expected.keys().map(|key| {
            let address = shard.string_address(key).expect("reopened string address");
            assert!(!drain.contains(&address.block_slab_id()), "{key} still names a source slab");
            let extent = (address.block_slab_id(), address.offset(), address.length());
            if !fail_tail {
                assert!(destinations.contains(&extent), "{key} has no durable relocation record");
            }
            (key.clone(), extent.0, extent.1, extent.2)
        }).collect();
        assert_eq!(indexed, served, "the reopened index must name every relocated string exactly");
    });
    if fail_tail {
        assert!(destinations.is_empty(), "the final append failure should use the published image");
    }
    (receipt, batches)
}

fn assert_receipt_field(receipt: &str, field: &str, value: impl std::fmt::Display) {
    let expected = format!("{field}={value}");
    assert!(receipt.split_whitespace().any(|token| token == expected.as_str()),
        "missing {expected} in {receipt}");
}

#[test]
fn terminal_receipt_counts_a_small_final_batch() {
    let (receipt, batches) = terminal_receipt_case(12, false);
    assert_eq!(batches, vec![12]);
    assert_receipt_field(&receipt, "moved_refs", 12);
    assert_receipt_field(&receipt, "records", 12);
    assert_receipt_field(&receipt, "records_complete", true);
    assert_receipt_field(&receipt, "records_failed", 0);
    assert_receipt_field(&receipt, "records_pending", 0);
    assert_receipt_field(&receipt, "image_published", true);
    assert_receipt_field(&receipt, "status", "ok");
}

#[test]
fn terminal_receipt_counts_intermediate_batches_and_the_tail() {
    // Relocation records commit once per round, so a pass over many rounds writes several batches,
    // none empty, that together name every block it moved. A batch's size is a round's moves and
    // depends on how a round is bounded, so it is not pinned here.
    let (receipt, batches) = terminal_receipt_case(1500, false);
    assert!(batches.len() >= 2, "a many-round pass must commit several record batches: {batches:?}");
    assert!(batches.iter().all(|&batch| batch > 0), "an empty record batch was written: {batches:?}");
    assert_eq!(batches.iter().sum::<usize>(), 1500);
    assert_receipt_field(&receipt, "moved_refs", 1500);
    assert_receipt_field(&receipt, "records", 1500);
    assert_receipt_field(&receipt, "records_complete", true);
    assert_receipt_field(&receipt, "records_failed", 0);
    assert_receipt_field(&receipt, "records_pending", 0);
    assert_receipt_field(&receipt, "image_published", true);
    assert_receipt_field(&receipt, "status", "ok");
}

#[test]
fn terminal_receipt_distinguishes_failed_tail_from_published_image() {
    let (receipt, batches) = terminal_receipt_case(12, true);
    assert!(batches.is_empty());
    assert_receipt_field(&receipt, "moved_refs", 12);
    assert_receipt_field(&receipt, "records", 0);
    assert_receipt_field(&receipt, "records_complete", false);
    assert_receipt_field(&receipt, "records_failed", 12);
    assert_receipt_field(&receipt, "records_pending", 0);
    assert_receipt_field(&receipt, "image_published", true);
    assert_receipt_field(&receipt, "status", "ok");
}

/// Write `expected` in two batches. The write path confirms the bucket index (`promote_scan_done`)
/// when a batch lands on a shard that already holds entries, so a shard written once never reaches
/// the record-only finish, which needs that confirmation. A live shard has always written twice.
fn seed_confirmed(engine: &TemporalEngine, expected: &BTreeMap<String, Vec<u8>>) {
    let mut commands: Vec<Command> = expected.iter()
        .map(|(key, value)| Command::StringSet { key: key.clone(), value: value.clone() })
        .collect();
    let last = commands.pop().expect("at least one key");
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands: vec![last] }).status.ok);
    assert!(engine.shards.with_state(1, |shard| shard.expect("shard").promote_scan_done),
        "the second write must confirm the bucket index");
}

/// Run the storage manager's block reclaim, the path that deletes slabs in service, until none of
/// `slabs` is left or `rounds` cycles have run. Returns whether every one of them is gone.
fn reclaim_until_gone(engine: &TemporalEngine, slabs: &BTreeSet<u64>, rounds: usize) -> bool {
    for _ in 0..rounds {
        let cycle = engine.run_storage_manager_cycle(crate::engine::reports::StorageManagerCycleRequest {
            shard_id: 1, enable_prepare: false, enable_wal_reclaim: false,
            enable_evict: false, enable_expire: false, enable_block_reclaim: true,
            enable_block_compaction: false, enable_index_gc: false,
            min_undumped_wal_records: u64::MAX, min_undumped_wal_bytes: u64::MAX,
            max_dump_buckets_per_round: 0,
            ..crate::engine::reports::StorageManagerCycleRequest::default()
        });
        assert!(cycle.errors.is_empty(), "block reclaim failed: {:?}", cycle.errors);
        let present = engine.block_store.slab_ids().unwrap();
        if slabs.iter().all(|slab| !present.contains(slab)) {
            return true;
        }
    }
    false
}

/// A pass whose finish takes the record-only route; `fail_tail` makes the final relocation append fail,
/// which must send the finish back to publishing the image. Both cases then let block reclaim delete
/// the old slabs and restart: every key must read back from where the pass moved it.
fn finish_without_image_case(keys: usize, fail_tail: bool) -> String {
    use super::compaction_slices::{FAIL_FINAL_RELOCATION_APPEND, FINISH_WITHOUT_IMAGE, PASS_SUMMARY};
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            FINISH_WITHOUT_IMAGE.with(|on| on.set(true));
            FAIL_FINAL_RELOCATION_APPEND.with(|fail| fail.set(false));
        }
    }
    let _reset = Reset;

    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let expected: BTreeMap<_, _> = (0..keys)
        .map(|i| (format!("recorded-{i}"), value_of(i, 0)))
        .collect();
    seed_confirmed(&engine, &expected);
    // A durable base that names every key at its old address.
    engine.flush_shard_index(1);
    let base_before = std::fs::read(engine.index_path(1)).expect("a base index was written");
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    engine.block_store.roll_slab_for_shard(1).unwrap();

    FINISH_WITHOUT_IMAGE.with(|on| on.set(true));
    PASS_SUMMARY.with(|receipt| receipt.take());
    FAIL_FINAL_RELOCATION_APPEND.with(|fail| fail.set(fail_tail));
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
    assert!(!FAIL_FINAL_RELOCATION_APPEND.with(|fail| fail.replace(false)),
        "the final relocation append was never reached");
    let receipt = PASS_SUMMARY.with(|receipt| receipt.take()).expect("terminal receipt");
    let pinned = engine.unpublished_compaction_slabs.read().unwrap()
        .get(&1).is_some_and(|slabs| !slabs.is_disjoint(&drain));
    assert!(!pinned, "a finished pass still pins the slabs it drained: {receipt}");
    let base_after = std::fs::read(engine.index_path(1)).unwrap();
    if fail_tail {
        assert_ne!(base_after, base_before, "a pass missing a record must publish its image: {receipt}");
    } else {
        assert_eq!(base_after, base_before, "a pass carried by its records wrote an image: {receipt}");
    }
    // THE OLD SLABS ARE RECLAIMED: nothing pins them any more, so block reclaim deletes them.
    assert!(reclaim_until_gone(&engine, &drain, 64), "block reclaim never deleted the drained slabs: {receipt}");
    drop(engine);

    let reopened = open(dir.path());
    for (key, value) in &expected {
        assert_eq!(read(&reopened, key).as_ref(), Some(value), "after the old slabs are gone: {key}");
    }
    reopened.shards.with_state(1, |owner_state| {
        let shard = owner_state.expect("reopened shard");
        for key in expected.keys() {
            let address = shard.string_address(key).expect("reopened string address");
            assert!(!drain.contains(&address.block_slab_id()), "{key} still names a drained slab");
        }
    });
    assert_index_agrees(&reopened, "after the old slabs are gone");
    receipt
}

#[test]
fn a_finish_carried_by_its_relocation_records_writes_no_image_and_frees_the_old_slabs() {
    let receipt = finish_without_image_case(12, false);
    assert_receipt_field(&receipt, "moved_refs", 12);
    assert_receipt_field(&receipt, "records", 12);
    assert_receipt_field(&receipt, "records_complete", true);
    assert_receipt_field(&receipt, "image_published", false);
    assert_receipt_field(&receipt, "status", "ok");
}

#[test]
fn a_finish_carried_by_several_record_batches_writes_no_image_and_frees_the_old_slabs() {
    let receipt = finish_without_image_case(1500, false);
    assert_receipt_field(&receipt, "moved_refs", 1500);
    assert_receipt_field(&receipt, "records", 1500);
    assert_receipt_field(&receipt, "records_complete", true);
    assert_receipt_field(&receipt, "image_published", false);
    assert_receipt_field(&receipt, "status", "ok");
}

/// Copy a data directory as a crash would leave it, hard links included (see
/// `crate::test_fs::copy_tree_preserving_links`).
fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    crate::test_fs::copy_tree_preserving_links(from, to);
}

/// A CRASH IN THE MIDDLE OF A RECORD-ONLY FINISH. The files are copied as they stand at the crash
/// point and reopened, and block reclaim runs on the reopened copy before a second restart. Before the
/// last records are appended, the old slabs must still be pinned, and after the crash reclaim must keep
/// them: the last batch's keys are read from them. After the records are durable and before the pin
/// is released, the reopen must fold every record, so reclaim may delete the old slabs and every key
/// still reads back from where the pass moved it.
fn finish_crash_case(before_pin_release: bool) {
    use super::compaction_slices::{
        FINISH_WITHOUT_IMAGE, NO_IMAGE_BEFORE_LAST_RECORD, NO_IMAGE_BEFORE_PIN_RELEASE, PASS_SUMMARY,
    };
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            FINISH_WITHOUT_IMAGE.with(|on| on.set(true));
            NO_IMAGE_BEFORE_LAST_RECORD.with(|cell| cell.borrow_mut().take());
            NO_IMAGE_BEFORE_PIN_RELEASE.with(|cell| cell.borrow_mut().take());
        }
    }
    let _reset = Reset;

    let dir = tempfile::tempdir().unwrap();
    let crashed = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let keys = 1500;
    let expected: BTreeMap<_, _> = (0..keys)
        .map(|i| (format!("crash-{i}"), value_of(i, 0)))
        .collect();
    seed_confirmed(&engine, &expected);
    engine.flush_shard_index(1);
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    engine.block_store.roll_slab_for_shard(1).unwrap();

    let unpinned_at_crash = Arc::new(Mutex::new(None::<BTreeSet<u64>>));
    let hook = {
        let source = dir.path().to_path_buf();
        let target = crashed.path().to_path_buf();
        let drain = drain.clone();
        let unpinned_at_crash = Arc::clone(&unpinned_at_crash);
        Box::new(move |engine: &TemporalEngine| {
            let pinned = engine.unpublished_compaction_slabs.read().unwrap()
                .get(&1).cloned().unwrap_or_default();
            *unpinned_at_crash.lock().unwrap() = Some(drain.difference(&pinned).copied().collect());
            copy_tree(&source, &target.join("copy"));
        }) as Box<dyn FnOnce(&TemporalEngine)>
    };
    if before_pin_release {
        NO_IMAGE_BEFORE_PIN_RELEASE.with(|cell| *cell.borrow_mut() = Some(hook));
    } else {
        NO_IMAGE_BEFORE_LAST_RECORD.with(|cell| *cell.borrow_mut() = Some(hook));
    }
    FINISH_WITHOUT_IMAGE.with(|on| on.set(true));
    PASS_SUMMARY.with(|receipt| receipt.take());
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
    let receipt = PASS_SUMMARY.with(|receipt| receipt.take()).expect("terminal receipt");
    assert_receipt_field(&receipt, "image_published", false);
    let unpinned = unpinned_at_crash.lock().unwrap().take()
        .expect("the finish never reached the crash point");
    assert!(unpinned.is_empty(),
        "the old slabs were released before the last relocation records were durable: {unpinned:?}");
    drop(engine);

    let copy = crashed.path().join("copy");
    let recovered = open(&copy);
    // Before the last records are durable, the last batch's keys live only on the old slabs, so
    // reclaim must keep them. After, reclaim MAY delete them (whether it does in these cycles is not
    // this test's subject); either way every key must read back after the second restart below.
    let gone = reclaim_until_gone(&recovered, &drain, 64);
    if before_pin_release {
        // BOUNDED: once the next image is published, nothing durable names the drained slabs, so
        // reclaim must delete them. A slab that is never reclaimed is a leak.
        if !gone {
            recovered.flush_shard_index(1);
            recovered.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0)
                .expect("the dump after the crash ran");
            assert!(reclaim_until_gone(&recovered, &drain, 64),
                "the drained slabs outlived the next published image: a reclaim leak");
        }
    } else {
        assert!(!gone, "block reclaim deleted slabs that the last batch's keys still live on");
    }
    drop(recovered);
    let reopened = open(&copy);
    for (key, value) in &expected {
        assert_eq!(read(&reopened, key).as_ref(), Some(value), "after the crash: {key}");
    }
    assert_index_agrees(&reopened, "after the crash");
}

#[test]
fn a_crash_before_the_last_relocation_records_keeps_the_old_slabs_and_every_key() {
    finish_crash_case(false);
}

#[test]
fn a_crash_after_the_last_relocation_records_folds_them_and_reads_every_key() {
    finish_crash_case(true);
}

/// WHAT A FINISH HOLDS, with the image and without it. Prints every step's wall time, the last step
/// (the last slice and the finish) and the whole pass, at `SLICE_FIXTURE_KEYS` keys (default 20000).
/// With `TS_COMPACTION_PHASE_TIMING=1` the finish phases print too: `finish_guarded` is the part of
/// the finish that runs under the shard guard.
#[test]
fn what_the_finish_holds_with_and_without_the_image() {
    use super::compaction_slices::{FINISH_WITHOUT_IMAGE, PASS_SUMMARY};
    let keys: usize = std::env::var("SLICE_FIXTURE_KEYS").ok()
        .and_then(|value| value.parse().ok()).unwrap_or(20_000);
    for records_only in [false, true] {
        FINISH_WITHOUT_IMAGE.with(|on| on.set(records_only));
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        let (_expected, drain) = seed(&engine, keys);
        engine.flush_shard_index(1);
        PASS_SUMMARY.with(|receipt| receipt.take());
        let mut steps = Vec::new();
        let pass_started = std::time::Instant::now();
        loop {
            let started = std::time::Instant::now();
            let progress = engine.compact_shard_blocks_slice(1, &drain, 32).unwrap();
            steps.push(started.elapsed().as_micros());
            if progress == super::SliceProgress::Done {
                break;
            }
        }
        let pass_us = pass_started.elapsed().as_micros();
        let receipt = PASS_SUMMARY.with(|receipt| receipt.take()).unwrap_or_default();
        let last = *steps.last().unwrap();
        let other_max = steps[..steps.len() - 1].iter().copied().max().unwrap_or(0);
        eprintln!(
            "FINISH_COST mode={} keys={keys} steps={} last_step_us={last} max_other_step_us={other_max} pass_us={pass_us} | {receipt}",
            if records_only { "records" } else { "image" },
            steps.len(),
        );
    }
    FINISH_WITHOUT_IMAGE.with(|on| on.set(true));
}

#[test]
fn a_finish_missing_a_relocation_record_publishes_the_image_instead() {
    let receipt = finish_without_image_case(12, true);
    assert_receipt_field(&receipt, "records", 0);
    assert_receipt_field(&receipt, "records_failed", 12);
    assert_receipt_field(&receipt, "image_published", true);
    assert_receipt_field(&receipt, "status", "ok");
}

/// A KEYED STEP NAMES THE BLOCKS OF ITS OWN BUCKETS, NOT THE SHARD'S. Naming a block's object needs an
/// inversion of the object tables; built with the whole-shard walk once per bucket a 200-key step
/// visited every object of every kind about 200 times, which measured 4.1 s a step at 100k keys and
/// 18 s at 300k. Built from the buckets' own recorded owners it visits only those buckets' objects. The
/// count of objects visited while naming blocks is the instrument: it must stay a small multiple of the
/// keys of the step, far below the shard's objects.
#[test]
fn a_keyed_step_names_the_blocks_of_its_buckets_and_not_the_shards() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_expected, drain) = seed(&engine, 900);
    // The setup step, then one keyed step that records the bucket owners the later steps reuse.
    assert_eq!(engine.compact_shard_blocks_slice(1, &drain, 16).unwrap(), super::SliceProgress::More);
    assert_eq!(engine.compact_shard_blocks_slice(1, &drain, 16).unwrap(), super::SliceProgress::More);
    let (progress, visits) = crate::engine::state::measure_block_identity_visits_for_test(|| {
        engine.compact_shard_blocks_slice(1, &drain, 16).unwrap()
    });
    assert_eq!(progress, super::SliceProgress::More);
    eprintln!("COMPACTION_STEP_IDENTITY_VISITS visits={visits} keys_per_step=16 shard_objects>=900");
    assert!(
        visits <= 16 * 8,
        "a 16-key step visited {visits} objects while naming blocks: it inverted the shard"
    );
}

/// THE SETUP AND THE FINISH OF A PASS DO NOT WALK THE SHARD TO CONFIRM THE INDEX WHEN THE WRITE PATH
/// ALREADY HAS. Each owed a promote check (a walk of every live block against the bucket index); the
/// write path keeps the index in step once one scan has confirmed it and says so with
/// `promote_scan_done`, which the per-command scan already consults. A shard that has taken writes
/// is confirmed, so a whole pass runs no promote check at all. Dropping the test at either site turns
/// this red (two checks, one per site). A shard that has NOT been confirmed still walks, which the
/// second half asserts so the skip cannot become unconditional.
#[test]
fn a_pass_over_a_confirmed_index_runs_no_promote_scan() {
    use super::super::storage_bucket_internals::{
        promote_model_map_check_counts, reset_promote_model_map_check_counts,
    };
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine, 300);
    // The seed's writes confirmed the index; a read-back command proves the latch holds.
    assert_every_key_reads(&engine, &expected, "before the pass");
    let confirmed = engine.shards.with_state_mut(1, |owner_state| {
        owner_state.as_deref().unwrap().promote_scan_done
    });
    assert!(confirmed, "the fixture's writes did not confirm the index, so this test would prove nothing");
    reset_promote_model_map_check_counts();
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
    assert_eq!(
        promote_model_map_check_counts().0,
        0,
        "a pass over a confirmed index still walked the shard to promote it"
    );
    assert_every_key_reads(&engine, &expected, "after the pass");

    // The control: an unconfirmed shard still pays the check, once at setup and once at the finish.
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_, drain) = seed(&engine, 300);
    engine.shards.with_state_mut(1, |owner_state| {
        owner_state.unwrap().promote_scan_done = false;
    });
    reset_promote_model_map_check_counts();
    engine.compact_shard_blocks_draining_sliced(1, drain, 32).unwrap();
    assert!(
        promote_model_map_check_counts().0 >= 2,
        "an unconfirmed index was not promoted at setup and at the finish"
    );
}

/// THE TALLY ONLY SKIPS WORK; IT NEVER DECIDES WHAT IS SAFE. The pin that keeps reclaim away from the
/// slabs the durable index names is the tally's slabs UNION every slab the block store holds, so a
/// tally that forgot a slab (a counting bug, a door that did not charge) cannot leave a slab out of the
/// pin. Taking the pin from the tally alone turns this red.
#[test]
fn the_pin_covers_a_slab_the_tally_forgot() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_expected, drain) = seed(&engine, 300);
    let forgotten = *drain.iter().next().unwrap();
    engine.shards.with_state_mut(1, |owner_state| {
        owner_state
            .unwrap()
            .bucket_index
            .block_slab_live
            .drop_slab_for_test(forgotten);
    });
    // The slabs that exist BEFORE the pass: the slab the pass rolls for itself is new, and no durable
    // index names it, so it is not part of the pin.
    let before = engine.block_store.slab_ids().unwrap();
    // A drain slab other than the forgotten one still reads live, so the pass starts.
    assert_eq!(engine.compact_shard_blocks_slice(1, &drain, 16).unwrap(), super::SliceProgress::More);
    let pinned = engine
        .unpublished_compaction_slabs
        .read()
        .unwrap()
        .get(&1)
        .cloned()
        .unwrap_or_default();
    assert!(
        pinned.contains(&forgotten),
        "slab {forgotten} holds blocks the tally forgot and was left out of the pin {pinned:?}"
    );
    for slab in before {
        assert!(pinned.contains(&slab), "slab {slab} the store held before the pass is not pinned: {pinned:?}");
    }
}

#[test]
fn a_keyed_slice_does_not_rebuild_every_buckets_object_index() {
    use super::super::storage_bucket_internals::{bucket_visit_sites, refresh_bucket_runtime_flags};

    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine, 900);
    assert_eq!(
        engine.compact_shard_blocks_slice(1, &drain, 16).unwrap(),
        super::SliceProgress::More,
    );
    bucket_visit_sites::reset();
    engine.shards.with_state_mut(1, |owner_state| {
        refresh_bucket_runtime_flags(owner_state.unwrap());
    });
    let complete_layout_visits = bucket_visit_sites::snapshot().0;
    assert!(complete_layout_visits >= expected.len() as u64);
    bucket_visit_sites::reset();
    assert_eq!(
        engine.compact_shard_blocks_slice(1, &drain, 16).unwrap(),
        super::SliceProgress::More,
    );
    assert_eq!(bucket_visit_sites::snapshot().0, 0);
    assert!(bucket_visit_sites::flag_folds() < complete_layout_visits / 2);
    eprintln!(
        "COMPACTION_SLICE_INDEX complete_layout={complete_layout_visits} selected_layout={} selected_flags={}",
        bucket_visit_sites::snapshot().0,
        bucket_visit_sites::flag_folds(),
    );
    assert_every_key_reads(&engine, &expected, "after targeted refresh");
    assert_index_agrees(&engine, "after targeted refresh");
    bucket_visit_sites::reset();
    engine.compact_shard_blocks_draining_sliced(1, drain, 16).unwrap();
    assert_eq!(
        bucket_visit_sites::snapshot().0,
        0,
        "the remaining slices and publication must keep the maintained object lists",
    );
    assert_index_agrees(&engine, "after publication");
    engine.shards.with_state_mut(1, |owner_state| {
        let shard = owner_state.unwrap();
        let state = |shard: &ShardState| {
            shard.bucket_index.bucket_map.iter().map(|(id, bucket)| {
                (*id, (
                    bucket.object_index.iter().copied().collect::<BTreeSet<_>>(),
                    bucket.deleted_object_index.iter().copied().collect::<BTreeSet<_>>(),
                    format!("{:?}", bucket.layout),
                    bucket.dirty(), bucket.deleted(), bucket.in_memory(),
                    bucket.meta_loaded(), bucket.loading(), bucket.ttl_ms.ms(),
                ))
            }).collect::<BTreeMap<_, _>>()
        };
        let maintained = state(shard);
        assert!(!maintained.is_empty());
        refresh_bucket_runtime_flags(shard);
        assert_eq!(state(shard), maintained, "a full rebuild must find the same published state");
        assert!(bucket_visit_sites::snapshot().0 >= expected.len() as u64,
            "the control must actually rebuild the object lists");
    });
    drop(engine);
    let reopened = open(dir.path());
    assert_every_key_reads(&reopened, &expected, "after restart");
    assert_index_agrees(&reopened, "after restart");
}

#[test]
fn finishing_a_pass_recomputes_expiry_minima_without_rebuilding_object_lists() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine, 48);
    const DEADLINE: u64 = u64::MAX / 2;
    engine.shards.with_state_mut(1, |owner_state| {
        let shard = owner_state.unwrap();
        let keys: BTreeSet<_> = collect_live_block_entries(shard).into_iter()
            .map(|entry| entry.object_key.to_string()).collect();
        assert!(keys.len() >= expected.len());
        for key in keys {
            super::super::set_expiry(shard, key, DEADLINE);
        }
    });
    let started = super::super::now_ms();
    super::super::storage_bucket_internals::bucket_visit_sites::reset();
    engine.compact_shard_blocks_draining_sliced(1, drain, 8).unwrap();
    let finished = super::super::now_ms();
    assert_eq!(super::super::storage_bucket_internals::bucket_visit_sites::snapshot().0, 0);
    // Off-guard publication refreshes the captured index. Inspect it before reopening,
    // since recovery also recomputes the TTL.
    let published = std::fs::read(engine.index_path(1)).unwrap();
    let shard = super::super::decode_index_bytes(&published).unwrap();
    let mut checked = 0;
    for bucket in shard.bucket_index.bucket_map.values() {
        if bucket.block_index.is_empty() {
            continue;
        }
        let ttl = bucket.ttl_ms.ms().expect("publication must compute a numeric TTL");
        assert!((DEADLINE - finished..=DEADLINE - started).contains(&ttl));
        checked += 1;
    }
    assert!(checked > 0);
    assert_every_key_reads(&engine, &expected, "after expiring publication");
    drop(engine);
    let reopened = open(dir.path());
    assert_every_key_reads(&reopened, &expected, "after expiring restart");
    assert_index_agrees(&reopened, "after expiring restart");
}

/// SETUP AND EACH SLICE READ THE BUCKETS THEY REACH, NOT THE SHARD. The gate and the pin come from
/// the per-slab tally and the slices walk the buckets after a cursor, so the number of live-block
/// entries the first two steps materialize is a small part of the shard, and the whole pass reads
/// each bucket about once. A setup that walks every block again makes the first step cost the
/// shard and turns this red.
#[test]
fn a_pass_reads_the_buckets_it_reaches_and_not_the_shard() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine, 900);
    // THE REGISTRATIONS ARE CLEARED FIRST, AND THAT IS A STATED LIMIT. Every block a write made is
    // registered against the log it was written through, and the finish of a pass retires those
    // registrations by walking every registered object once (`retained_objects_outside_slab`). That
    // walk is the one item this guard does not claim to bound; the pass over a shard whose
    // registrations are already retired is what it measures.
    super::super::block_in_wal::clear_shard(&engine.block_store, 1);
    let total = engine.shards.with_state_mut(1, |owner_state| {
        collect_live_block_entries(owner_state.as_deref().unwrap()).len() as u64
    });
    assert!(total >= 900, "the fixture holds {total} live blocks");

    // Both steps move only the owners selected by their bucket cursors.
    reset_live_block_scan_entries();
    assert_eq!(engine.compact_shard_blocks_slice(1, &drain, 16).unwrap(), super::SliceProgress::More);
    let setup = live_block_scan_entries();
    assert_eq!(engine.compact_shard_blocks_slice(1, &drain, 16).unwrap(), super::SliceProgress::More);
    let two_steps = live_block_scan_entries();
    eprintln!("COMPACTION_PASS_SCAN total_blocks={total} setup={setup} two_steps={two_steps}");
    assert!(
        setup * 4 < total,
        "setup materialized {setup} live-block entries of {total}: it walked the shard"
    );
    assert!(
        two_steps * 4 < total,
        "two steps materialized {two_steps} live-block entries of {total}: a slice walked the shard"
    );

    // The rest of the pass reads each bucket about once, not the shard once per slice.
    let mut steps = 2u64;
    while engine.compact_shard_blocks_slice(1, &drain, 16).unwrap() == super::SliceProgress::More {
        steps += 1;
    }
    let whole_pass = live_block_scan_entries();
    eprintln!(
        "COMPACTION_PASS_SCAN_SITES whole_pass={whole_pass} steps={steps} sites={:?}",
        super::super::storage_bucket_internals::live_block_scan_sites_snapshot()
    );
    assert!(steps >= 10, "the pass took {steps} steps, too few to prove a per-step bound");
    assert!(
        whole_pass <= total + total / 2,
        "the pass materialized {whole_pass} live-block entries over {steps} steps for a shard of {total}"
    );
    assert_every_key_reads(&engine, &expected, "after a cursor pass");
    assert_index_agrees(&engine, "after a cursor pass");
    let still_on_drain = engine.shards.with_state_mut(1, |owner_state| {
        collect_live_block_entries(owner_state.as_deref().unwrap())
            .into_iter()
            .filter(|entry| drain.contains(&entry.address.block_slab_id()))
            .count()
    });
    assert_eq!(still_on_drain, 0, "blocks were left on the drained slabs");
}

/// Run by hand at scale: `SCALE_KEYS=300000 TS_COMPACTION_PHASE_TIMING=1 cargo test --release --lib
/// repro_cursor_pass_at_scale -- --ignored --nocapture`. Runs the SAME fixture twice in one process, once
/// through the whole-round function the stage used to call and once through the sliced pass it calls
/// now, and prints for each the pass time and the longest write wait of a concurrent writer; with the
/// timing switch it also prints the duration of the setup, every slice and the finish.
#[test]
fn repro_cursor_pass_at_scale() {
    let keys: usize = std::env::var("SCALE_KEYS").ok().and_then(|v| v.parse().ok()).unwrap_or(100_000);
    for sliced in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(open(dir.path()));
        let (_, drain) = seed(&engine, keys);
        let stall = super::super::writer_stall_probe::measure_writer_stall(&engine, 1, || {
            if sliced {
                engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 200).unwrap();
            } else {
                engine.compact_shard_blocks_draining_background(1, drain.clone()).unwrap();
            }
        });
        eprintln!(
            "SCALE keys={keys} arm={} pass {} ms, longest write wait {} ms, writes {}",
            if sliced { "sliced" } else { "whole_round" },
            stall.round_us / 1000,
            stall.max_wait_us / 1000,
            stall.writes
        );
    }
}

/// The point of slicing: a writer waits for a slice, not for the pass.
#[test]
fn a_writer_waits_less_for_a_sliced_pass_than_for_a_whole_round() {
    // The probe times an entire foreground write, including its sync. Use
    // the same memory-backed filesystem for both arms when available so
    // unrelated disk flushes do not dominate the measured lock contention.
    let root = tempfile::tempdir_in("/dev/shm").or_else(|_| tempfile::tempdir()).unwrap();
    let measure = |sliced: bool| {
        let dir = tempfile::tempdir_in(root.path()).unwrap();
        let engine = Arc::new(open(dir.path()));
        let (_, drain) = seed(&engine, 1500);
        let stall = super::super::writer_stall_probe::measure_writer_stall(&engine, 1, || {
            if sliced {
                engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
            } else {
                // THE WHOLE ROUND ITSELF. `compact_shard_blocks_draining_background` is a sliced
                // pass now (every compaction entry point runs one, #3730 and #3737), so timing it
                // here compared two slice sizes of the same pass and the longest waits came out
                // equal. The round that holds the shard guard across its block IO is this one.
                engine.compact_shard_blocks_relocating(1, u64::MAX, usize::MAX, Some(drain.clone())).unwrap();
            }
        });
        eprintln!("STALL sliced={sliced} {stall:?}");
        stall
    };
    let whole = measure(false);
    // A scheduler stall on a loaded machine lands on either arm at random, so the sliced arm is
    // taken as the best of three: a pass that really holds the guard for long cannot do well in any.
    let sliced = (0..3)
        .map(|_| measure(true))
        .min_by_key(|stall| stall.max_wait_us)
        .unwrap();
    assert!(whole.writes > 0 && sliced.writes > 0);
    assert!(
        sliced.max_wait_us * 2 < whole.max_wait_us,
        "a sliced pass made a writer wait {} us against {} us for a whole round",
        sliced.max_wait_us,
        whole.max_wait_us
    );
}

/// A ROUND WRITES ITS BLOCKS ONCE. Every block a slice moves is read and encoded again for the target
/// slab, then the slice hands all of them to the block store in one call: one `write` into the slab
/// for the round, not one per block. Appending each block as it is encoded (one `write` per moved
/// block) turns this red, because the pass moves several dozen blocks in a handful of rounds.
#[test]
fn a_compaction_round_writes_the_blocks_it_moves_in_one_write() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine, 60);
    let _ = crate::block_store::take_owned_slab_writes_for_test();
    let _ = super::super::compaction::take_round_writes_for_test();
    engine.compact_shard_blocks_draining_sliced(1, drain, 32).unwrap();
    let slab_writes = crate::block_store::take_owned_slab_writes_for_test();
    let rounds = super::super::compaction::take_round_writes_for_test();
    let mut moved = 0usize;
    engine.index_log_store.for_each_delta_record_above_anchor(1, 0, 0, |record| {
        moved += record.relocated_from.len();
    }).expect("the durable relocation log must decode completely");
    eprintln!("ROUND_WRITES moved={moved} rounds={rounds} slab_writes={slab_writes}");
    assert!(rounds > 0, "the pass must have moved something");
    assert!(moved >= 4 * rounds, "the fixture must move several blocks per round: moved {moved} in {rounds} rounds");
    assert_eq!(
        slab_writes, rounds,
        "each round must write its blocks into the slab once: {slab_writes} writes for {rounds} rounds and {moved} moved blocks"
    );
    assert_every_key_reads(&engine, &expected, "after the pass");
    assert_index_agrees(&engine, "after the pass");
}

/// A BLOCK THAT WILL NOT READ FAILS THE WHOLE ROUND, AND THE ROUND MOVES NOTHING. The round reads
/// every block it would move before it writes any; one failed read ends the pass with
/// `block_compaction_failed`, nothing reaches the target slab, every element keeps the block it had,
/// the drain slabs stay, and every key still reads. The next pass, with the block readable again,
/// moves everything. Moving the readable blocks and skipping the unreadable one (the old behaviour)
/// writes into the slab and moves blocks off the drain slabs, and this turns red.
#[test]
fn a_compaction_round_with_an_unreadable_block_fails_and_moves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine, 60);
    let on_drain = |engine: &TemporalEngine| -> BTreeSet<(String, u64, u64, u64)> {
        engine.shards.with_state(1, |owner_state| {
            collect_live_block_entries(owner_state.unwrap())
                .into_iter()
                .filter(|entry| !entry.deleted && drain.contains(&entry.address.block_slab_id()))
                .map(|entry| {
                    (
                        entry.object_key.to_string(),
                        entry.address.block_slab_id(),
                        entry.address.offset(),
                        entry.address.length(),
                    )
                })
                .collect()
        })
    };
    let before = on_drain(&engine);
    assert!(!before.is_empty(), "the fixture must leave live blocks on the drain slabs");
    let records_before = engine.index_log_store.stats(1).last_sequence;
    let _ = crate::block_store::take_owned_slab_writes_for_test();
    let _ = super::super::compaction::take_round_writes_for_test();

    // The fourth read of the first round fails; the three before it read fine.
    crate::engine::fail_only_compaction_block_read_at_for_test(Some(3));
    let failed = engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32);
    crate::engine::fail_only_compaction_block_read_at_for_test(None);

    let failure = failed.expect_err("a round with an unreadable block must fail");
    assert_eq!(failure.code, "block_compaction_failed", "{failure:?}");
    assert!(failure.message.contains("moved nothing"), "{failure:?}");
    assert_eq!(super::super::compaction::take_round_writes_for_test(), 0, "the failed round wrote its blocks");
    assert_eq!(crate::block_store::take_owned_slab_writes_for_test(), 0, "the failed round wrote into a slab");
    assert_eq!(on_drain(&engine), before, "the failed round moved blocks off the drain slabs");
    let slabs = engine.block_store.slab_ids().unwrap();
    assert!(drain.iter().all(|slab| slabs.contains(slab)), "a drain slab went away after a failed round");
    let mut relocations = 0usize;
    engine.index_log_store.for_each_delta_record_above_anchor(1, 0, 0, |record| {
        relocations += record.relocated_from.len();
    }).expect("the durable relocation log must decode completely");
    assert_eq!(relocations, 0, "the failed round recorded relocations");
    assert_every_key_reads(&engine, &expected, "after the failed round");
    assert_index_agrees(&engine, "after the failed round");
    eprintln!(
        "FAILED_ROUND log_sequence {records_before} -> {}",
        engine.index_log_store.stats(1).last_sequence
    );

    // The next pass meets the same blocks, now readable, and moves all of them.
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).unwrap();
    assert!(on_drain(&engine).is_empty(), "the retry left blocks on the drain slabs");
    assert_every_key_reads(&engine, &expected, "after the retry");
    assert_index_agrees(&engine, "after the retry");
}
