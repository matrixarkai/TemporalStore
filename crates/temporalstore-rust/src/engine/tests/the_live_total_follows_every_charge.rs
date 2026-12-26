// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE LIVE TOTAL EQUALS THE SUM OF THE TALLY AFTER EVERY WAY THE TALLY CAN CHANGE.
//!
//! The block-GC gate reads one number instead of walking the per-slab map, so the number has to be
//! the sum the walk would have produced. Each arm moves the tally one way: a charge, a discharge,
//! a discharge of a slab that holds less than the address says, a discharge on a slab with no
//! tally, a wholesale replacement, and a clear. The check after every step is the same: the total
//! against the sum taken the slow way.
#![allow(clippy::all)]
use crate::block_store::ElementEntry;
use crate::engine::state::{BlockSlabLiveIndex, SlabLiveTally, StaleCause};
use std::collections::BTreeMap;

fn entry(block_slab_id: u64, offset: u64, length: u64) -> ElementEntry {
    ElementEntry::from_parts(block_slab_id, offset, length, Some(0), None)
}

fn walked(live: &BlockSlabLiveIndex) -> u64 {
    live.iter().map(|(_, tally)| tally.bytes).sum()
}

#[test]
fn the_live_total_follows_every_charge_discharge_replacement_and_clear() {
    let mut live = BlockSlabLiveIndex::default();
    assert_eq!(live.total_live_bytes(), 0);

    // Charges across several slabs.
    for slab in 1..=4_u64 {
        for block in 0..5_u64 {
            live.add_address(&entry(slab, block * 100, 100 + slab));
        }
    }
    assert_eq!(live.total_live_bytes(), walked(&live));
    assert!(live.total_live_bytes() > 0, "DENOMINATOR: the arms below move a real total");

    // Discharges, recorded and unrecorded.
    live.remove_address(&entry(2, 0, 102), StaleCause::Overwrite);
    live.remove_address_unrecorded(&entry(3, 100, 103));
    assert_eq!(live.total_live_bytes(), walked(&live));

    // A discharge larger than the slab holds gives up only what the slab has.
    live.remove_address_unrecorded(&entry(1, 0, 1_000_000));
    assert_eq!(live.total_live_bytes(), walked(&live));

    // A discharge on a slab that has no tally changes nothing.
    let before = live.total_live_bytes();
    live.remove_address_unrecorded(&entry(99, 0, 50));
    assert_eq!(live.total_live_bytes(), before);
    assert_eq!(live.total_live_bytes(), walked(&live));

    // A slab discharged to nothing leaves the total at the remaining slabs.
    for block in 0..5_u64 {
        live.remove_address_unrecorded(&entry(4, block * 100, 104));
    }
    assert_eq!(live.tally(4), SlabLiveTally::default());
    assert_eq!(live.total_live_bytes(), walked(&live));

    // A wholesale replacement recomputes it.
    let replacement = BTreeMap::from([
        (10_u64, SlabLiveTally { block_refs: 2, bytes: 700 }),
        (11_u64, SlabLiveTally { block_refs: 1, bytes: 25 }),
    ]);
    live.reset_from(replacement);
    assert_eq!(live.total_live_bytes(), 725);
    assert_eq!(live.total_live_bytes(), walked(&live));

    // And a clear empties it and un-derives the tally.
    live.clear();
    assert_eq!(live.total_live_bytes(), 0);
    assert!(!live.is_ready());
}

fn walked_refs(live: &BlockSlabLiveIndex) -> u64 {
    let sum = live.iter().map(|(_, tally)| u128::from(tally.block_refs)).sum::<u128>();
    u64::try_from(sum).unwrap_or(u64::MAX)
}

#[test]
fn the_reference_total_matches_every_charge_discharge_clone_reset_and_clear() {
    let mut live = BlockSlabLiveIndex::default();
    for slab in 1..=1000 {
        live.add_address(&entry(slab, 0, slab));
        live.add_address(&entry(slab, 100, 0)); // Zero-byte references keep the previous tally semantics.
        assert_eq!(live.total_block_refs(), walked_refs(&live));
    }
    assert_eq!(live.total_block_refs(), 2000);
    live.mark_ready();
    let snapshot = live.clone();
    live.remove_address(&entry(7, 0, 7), StaleCause::Removed);
    live.remove_address_unrecorded(&entry(8, 100, 0));
    live.remove_address_unrecorded(&entry(9999, 0, 1));
    assert_eq!(live.total_block_refs(), 1998);
    assert_eq!(live.total_block_refs(), walked_refs(&live));
    assert_eq!(snapshot.total_block_refs(), 2000);
    assert!(snapshot.is_ready());
    live.drop_slab_for_test(9);
    assert_eq!(live.total_block_refs(), 1996, "the existing undercount plant must remain observable");
    assert_eq!(live.total_block_refs(), walked_refs(&live));
    live.replace_keeping_attachment(snapshot);
    assert_eq!(live.total_block_refs(), 2000);
    live.reset_from(BTreeMap::from([
        (11, SlabLiveTally { block_refs: 3, bytes: 128 }),
        (12, SlabLiveTally { block_refs: 7, bytes: 0 }),
    ]));
    assert_eq!(live.total_block_refs(), 10);
    assert_eq!(live.total_block_refs(), walked_refs(&live));
    live.clear();
    assert!(!live.is_ready());
    assert_eq!(live.total_block_refs(), 0);
    assert_eq!(live.total_block_refs(), walked_refs(&live));
}

#[test]
fn a_reference_total_keeps_saturation_debt_until_the_actual_tallies_fit() {
    let mut live = BlockSlabLiveIndex::default();
    live.reset_from(BTreeMap::from([
        (1, SlabLiveTally { block_refs: u64::MAX, bytes: 0 }),
        (2, SlabLiveTally { block_refs: 4, bytes: 0 }),
    ]));
    live.add_address(&entry(1, 0, 0)); // A saturated per-slab reference count adds no aggregate delta.
    assert_eq!(live.total_block_refs(), walked_refs(&live));
    for _ in 0..4 {
        live.remove_address_unrecorded(&entry(2, 0, 0));
        assert_eq!(live.total_block_refs(), u64::MAX);
        assert_eq!(live.total_block_refs(), walked_refs(&live));
    }
    live.remove_address_unrecorded(&entry(1, 0, 0));
    assert_eq!(live.total_block_refs(), u64::MAX - 1);
    assert_eq!(live.total_block_refs(), walked_refs(&live));
    live.clear();
    assert_eq!(live.total_block_refs(), 0);
}

fn exact_serving_pressure(engine: &crate::TemporalEngine) -> u64 {
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        assert!(state.bucket_index.block_slab_live.is_ready(), "the real load/rebuild producer must qualify the tally");
        let model = crate::engine::storage_bucket_internals::recompute_block_slab_live(state);
        let expected = model.values().map(|tally| tally.block_refs).sum::<u64>();
        crate::engine::state::take_index_live_item_bucket_visits_for_test();
        let actual = state.index_live_item_count();
        assert_eq!(actual, expected, "all current model references, including released buckets");
        assert_eq!(crate::engine::state::take_index_live_item_bucket_visits_for_test(), 0);
        actual
    })
}

#[test]
fn actual_released_hash_and_other_model_references_remain_in_periodic_pressure() {
    use crate::types::{Command, CommandResponse, ExecuteRequest};
    let root = tempfile::tempdir().unwrap();
    let engine = crate::TemporalEngine::with_local_dirs(1 << 22, root.path().join("cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    engine.load_shard(1);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1, config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    {
        let _placement = crate::engine::value_once_in_test(false);
        for i in 0..64 {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::HashSet { key: "pressure-hash".into(), field: format!("f{i}"), value: vec![i as u8; 128] } }).status.ok);
        }
        for i in 0..8 {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: format!("pressure-string-{i}"), value: vec![i as u8; 128] } }).status.ok);
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::FeatureAppend { key: "pressure-feature".into(), points: vec![crate::types::FeaturePoint {
                    timestamp_ms: 1000 + i, value: vec![i as u8; 128],
                }] } }).status.ok);
        }
    }
    engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    engine.flush_shard_index(1);
    let before = exact_serving_pressure(&engine);
    assert!(before > 2);
    let bucket = engine.routing_bucket_for_key(1, "pressure-hash");
    engine.shards.with_state_mut(1, |state| {
        let state = state.unwrap();
        let held = state.bucket_index.bucket_map.get(&bucket).unwrap().block_index.len();
        assert!(held > 1, "the real hash must carry multiple block references");
        let outcome = crate::engine::storage_bucket_internals::release_bucket_blocks(state, &[bucket]);
        assert_eq!(outcome.released_buckets, vec![bucket]);
        assert_eq!(outcome.released_blocks, held);
        assert!(state.bucket_index.bucket_map.get(&bucket).unwrap().block_index.is_empty());
    });
    assert_eq!(exact_serving_pressure(&engine), before, "release is not retirement");
    engine.cache().invalidate_shard(1).unwrap();
    for i in 0..64 {
        assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashGet { key: "pressure-hash".into(), field: format!("f{i}") } }).response,
            CommandResponse::Bytes { value: Some(vec![i as u8; 128]) });
    }
    assert_eq!(exact_serving_pressure(&engine), before, "reload cannot charge the same references twice");
    let changed = engine.execute_durable(ExecuteRequest { shard_id: 1,
        command: Command::HashSet { key: "pressure-hash".into(), field: "f0".into(), value: vec![77; 128] } });
    assert!(changed.status.ok);
    assert!(exact_serving_pressure(&engine) > 0);
    drop(engine);
    let reopened = crate::TemporalEngine::with_local_dirs(1 << 22, root.path().join("fresh-cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    reopened.load_shard(1);
    assert!(exact_serving_pressure(&reopened) > 0);
    for i in 0..64 {
        assert_eq!(reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashGet { key: "pressure-hash".into(), field: format!("f{i}") } }).response,
            CommandResponse::Bytes { value: Some(vec![if i == 0 { 77 } else { i as u8 }; 128]) });
    }
    for i in 0..8 {
        assert_eq!(reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: format!("pressure-string-{i}") } }).response,
            CommandResponse::Bytes { value: Some(vec![i as u8; 128]) });
    }
    match reopened.execute(ExecuteRequest { shard_id: 1,
        command: Command::FeatureQuery { key: "pressure-feature".into(), start_ms: 0, end_ms: u64::MAX, count: None } }).response {
        CommandResponse::FeaturePoints { points } => {
            assert_eq!(points.len(), 8);
            for (i, point) in points.iter().enumerate() { assert_eq!(point.timestamp_ms, 1000 + i as u64); assert_eq!(point.value, vec![i as u8; 128]); }
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_unknown_pressure_tally_keeps_the_resident_fallback_and_never_changes_index_bytes() {
    use crate::types::{Command, ExecuteRequest};
    let root = tempfile::tempdir().unwrap();
    let engine = crate::TemporalEngine::with_local_dirs(1 << 20, root.path().join("cache"),
        root.path().join("blocks"), root.path().join("indexes"));
    engine.load_shard(1);
    {
        let _placement = crate::engine::value_once_in_test(false);
        for i in 0..8 {
            assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: format!("pressure-known-{i}"), value: vec![i as u8; 128] } }).status.ok);
        }
    }
    engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        let expected = state.bucket_index.bucket_map.iter().map(|(_, bucket)| bucket.block_index.len() as u64).sum::<u64>();
        assert!(expected > 0);
        let mut image = state.clone();
        let ready_bytes = crate::engine::encode_index_document(&image).unwrap();
        image.bucket_index.block_slab_live.clear();
        assert!(!image.bucket_index.block_slab_live.is_ready());
        assert_eq!(image.bucket_index.block_slab_live.total_block_refs(), 0);
        crate::engine::state::take_index_live_item_bucket_visits_for_test();
        assert_eq!(image.index_live_item_count(), expected, "unknown zero is not known empty");
        assert_eq!(crate::engine::state::take_index_live_item_bucket_visits_for_test(), image.bucket_index.bucket_map.len() as u64);
        assert!(image.bucket_index.bucket_map.len() > 0);
        let unknown_bytes = crate::engine::encode_index_document(&image).unwrap();
        assert_eq!(ready_bytes, unknown_bytes, "derived pressure totals must not change the checkpoint wire");
        let decoded = crate::engine::decode_index_bytes(&unknown_bytes).unwrap();
        assert!(!decoded.bucket_index.block_slab_live.is_ready());
        assert_eq!(decoded.index_live_item_count(), expected);
    });
}
