// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! AN UNREADABLE DUMP MANIFEST LISTING STOPS SLAB COLLECTION; IT DOES NOT EMPTY THE LIVE SET.
//!
//! Collection adds every slab a retained dump manifest names to its live set: a lagging follower
//! or a snapshot install reads that slab through the manifest, so it is live even after the shard
//! itself moved off it. The listing used to read a failure as "no manifest", which took every such
//! slab out of the live set. Here one slab is held by nothing but a manifest; with the listing made
//! to fail, the round must refuse with `dump_manifest_unreadable`, count it, and destroy nothing --
//! and with the listing readable the same round must still keep the slab.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const KEYS: usize = 48;

fn key_at(item: usize) -> String {
    format!("held-{item:03}")
}

fn value_for(item: usize, round: u8) -> Vec<u8> {
    vec![round; 64 + item % 7]
}

fn write_all(engine: &TemporalEngine, round: u8) {
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: key_at(item), value: value_for(item, round) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn collect(runtime: &DataNodeRuntime, retain_from: u64) -> crate::data_node::GcResponse {
    crate::data_node::task_execution::run_gc_inner(
        &runtime.inner,
        GcRequest {
            shard_id: SHARD,
            retain_wal_from_sequence: None,
            retain_index_log_from_sequence: None,
            retain_block_slabs_from_id: Some(retain_from),
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: true,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        },
    )
}

/// Restores the listing however the test ends.
struct ListingFails;

impl ListingFails {
    fn on() -> Self {
        crate::engine::fail_dump_manifest_listing_for_test(true);
        ListingFails
    }
}

impl Drop for ListingFails {
    fn drop(&mut self) {
        crate::engine::fail_dump_manifest_listing_for_test(false);
    }
}

#[test]
fn an_unreadable_manifest_listing_destroys_no_slab() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(SHARD);
    // Slab `held`: the first values, then a dump whose manifest names it.
    write_all(&engine, 1);
    let held = engine.block_store().roll_slab_for_shard(SHARD).unwrap().previous_block_slab_id;
    let manifest = engine.create_bucket_dump_manifest(SHARD, Vec::<u32>::new()).expect("the dump failed");
    assert!(manifest.block_slab_ids.contains(&held), "the dump does not name slab {held}");
    // Every key moves off `held`: only the manifest still names it.
    write_all(&engine, 2);
    let retain_from = engine.block_store().roll_slab_for_shard(SHARD).unwrap().new_block_slab_id;
    assert!(
        !engine.live_block_slab_ids(SHARD).contains(&held),
        "slab {held} still holds a live block, so this measures nothing"
    );
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
    );
    let on_disk = |runtime: &DataNodeRuntime| runtime.inner.engine.block_store().slab_ids().unwrap();

    let refused_before = crate::engine::unreadable_dump_manifest_listings();
    let failed = {
        let _fails = ListingFails::on();
        collect(&runtime, retain_from)
    };
    assert!(!failed.status.ok, "a round whose manifest listing failed reported ok");
    assert_eq!(failed.status.code, "dump_manifest_unreadable", "{:?}", failed.status);
    assert_eq!(failed.block_slabs_removed, 0, "a round that could not list the manifests destroyed a slab");
    assert!(on_disk(&runtime).contains(&held), "slab {held}, held by a retained dump, was destroyed");
    assert!(
        crate::engine::unreadable_dump_manifest_listings() > refused_before,
        "the refused round was not counted"
    );

    // Readable again: the manifest keeps the slab, and the round succeeds.
    let readable = collect(&runtime, retain_from);
    assert!(readable.status.ok, "{:?}", readable.status);
    assert!(on_disk(&runtime).contains(&held), "slab {held} was destroyed while a retained dump names it");

    let mut wrong = 0usize;
    for item in 0..KEYS {
        let response = runtime.inner.engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: key_at(item) },
        });
        match response.response {
            CommandResponse::Bytes { value: Some(bytes) } if bytes == value_for(item, 2) => {}
            _ => wrong += 1,
        }
    }
    assert_eq!(wrong, 0, "{wrong} of {KEYS} keys read back wrong or missing");
}
