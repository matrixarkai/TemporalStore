// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SLAB THE PURGE DESTROYS IS NEVER ONE A DURABLE INDEX IMAGE STILL NAMES.
//!
//! The in-memory index can stop naming a slab long before anything durable does: an overwrite
//! moves the key to a new slab at once, but the dumped index on disk keeps naming the old one
//! until the next dump publishes. If the purge destroyed the old slab in that window and the
//! process then died, the reopened shard would load the old dump and dangle.
//!
//! Two arms, each ending in a crash (the engine dropped with no unload and no dump) and a reopen
//! that reads every key:
//!   1. NO NEWER DUMP: the dumped image still names the dead slab. The purge must keep it.
//!   2. NEWER DUMP PUBLISHED: the image no longer names it. The purge may destroy it, and the
//!      reopened shard must not need it.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;
use std::collections::BTreeSet;

const KEYS: u64 = 200;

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

fn write_all(engine: &TemporalEngine, generation: u8) {
    for i in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("d-{i}"), value: vec![generation; 96] },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn lost_keys(engine: &TemporalEngine, generation: u8) -> Vec<String> {
    (0..KEYS)
        .map(|i| format!("d-{i}"))
        .filter(|key| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key.clone() },
            });
            !(response.status.ok
                && response.response == (CommandResponse::Bytes { value: Some(vec![generation; 96]) }))
        })
        .collect()
}

/// Quarantine every slab the confirmed live set does not name, age it past the grace, purge, and
/// return (the slabs quarantined, the slabs destroyed).
fn quarantine_and_purge(engine: &TemporalEngine) -> (BTreeSet<u64>, BTreeSet<u64>) {
    let live = engine
        .live_block_slab_ids_confirming_candidates(|tally| {
            let active = engine.block_store().active_block_slab_ids();
            engine
                .block_store()
                .slab_ids()
                .unwrap()
                .into_iter()
                .filter(|id| !active.contains(id) && !tally.contains(id))
                .collect()
        })
        .expect("confirmation");
    let retain_from = engine.block_store().current_block_slab_id();
    engine
        .block_store()
        .gc_slabs_before_with_live_refs_delayed_destroy(retain_from, live)
        .unwrap();
    let quarantined: BTreeSet<u64> =
        engine.block_store().delayed_destroy_slab_ids().unwrap().into_iter().collect();
    engine
        .block_store()
        .backdate_delayed_destroy_stamps_for_test(crate::block_store::DELAYED_DESTROY_MIN_AGE_MS * 4)
        .unwrap();
    let report = engine
        .try_purge_storage_delayed_destroy(&StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            ..StorageLifecycleRequest::default()
        })
        .expect("purge");
    (quarantined, report.purged_block_slab_ids.into_iter().collect())
}

/// ARM 1: the dumped image still names the old slab when the purge runs; crash before any newer
/// dump publishes; every key must read its latest value after the reopen.
#[test]
fn a_slab_the_last_dump_still_names_survives_the_purge_and_a_crash() {
    for run in 0..14 {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        write_all(&engine, 1);
        engine.write_ahead_log_store().flush(1).unwrap();
        assert!(engine.dump_index_catalog(1), "run {run}: the first dump did not publish");
        engine.block_store().roll_slab().unwrap();
        write_all(&engine, 2);
        engine.write_ahead_log_store().flush(1).unwrap();
        engine.block_store().roll_slab().unwrap();
        let (quarantined, destroyed) = quarantine_and_purge(&engine);
        // CRASH: no unload, no dump. The newest durable image is the first dump.
        drop(engine);
        let engine = open(dir.path());
        let lost = lost_keys(&engine, 2);
        assert!(
            lost.is_empty(),
            "run {run}: {} keys lost or misread after a purge (quarantined {quarantined:?}, destroyed \
             {destroyed:?}) and a crash before the next dump: {:?}",
            lost.len(),
            &lost[..lost.len().min(5)]
        );
        println!("arm1 run={run} quarantined={quarantined:?} destroyed={destroyed:?}");
    }
}

/// ARM 2: a newer dump published before the purge, so no durable image names the old slab; it may
/// be destroyed, and the reopened shard must not need it.
#[test]
fn a_slab_no_durable_image_names_may_go_and_a_crash_after_loses_nothing() {
    for run in 0..14 {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        write_all(&engine, 1);
        engine.write_ahead_log_store().flush(1).unwrap();
        assert!(engine.dump_index_catalog(1), "run {run}: the first dump did not publish");
        engine.block_store().roll_slab().unwrap();
        write_all(&engine, 2);
        engine.write_ahead_log_store().flush(1).unwrap();
        assert!(engine.dump_index_catalog(1), "run {run}: the second dump did not publish");
        engine.block_store().roll_slab().unwrap();
        let (quarantined, destroyed) = quarantine_and_purge(&engine);
        drop(engine);
        let engine = open(dir.path());
        let lost = lost_keys(&engine, 2);
        assert!(
            lost.is_empty(),
            "run {run}: {} keys lost or misread after destroying {destroyed:?} (quarantined \
             {quarantined:?}) and a crash: {:?}",
            lost.len(),
            &lost[..lost.len().min(5)]
        );
        println!("arm2 run={run} quarantined={quarantined:?} destroyed={destroyed:?}");
    }
}
