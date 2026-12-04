// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE PURGE COMMITS THE INDEX BEFORE IT DESTROYS.
//!
//! A purge unlinks slabs that left the index long ago, but a re-point that moved data off one can
//! still sit in the index log's queue, or be written without a sync. The purge commits every loaded
//! shard's index log first, so nothing it destroys can be named by an index that a crash rolls back.
//!
//! The test leaves index records queued, sets a dead slab aside and ages it, then purges. It
//! requires that the purge wrote the queue (the index log's written length grew across the purge
//! while nothing else wrote it), that the slab is gone, and that every key reads its latest value
//! after a reopen. The planted switch `TS_PLANT_PURGE_SKIPS_INDEX_COMMIT` skips the commit: the
//! written length does not move and the test fails.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 64;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    set_async_storage(&engine, false);
    engine
}

/// The slab is filled and set aside with synchronous storage, so the values land in slabs and
/// collection has a dead slab to set aside; only the last write, whose index records must stay
/// queued for the purge to commit, runs with asynchronous storage.
fn set_async_storage(engine: &TemporalEngine, async_storage: bool) {
    // One past whatever the loaded shard already carries: a config is refused as legacy below it.
    let version = engine.get_config(1).config.version + 1;
    let status = engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: crate::control::Config { version, async_storage, ..Default::default() },
    });
    assert!(status.ok, "set_config version {version}: {status:?}");
}

fn value(item: usize, generation: u8) -> Vec<u8> {
    vec![(item as u8).wrapping_add(generation); 96]
}

fn write(engine: &TemporalEngine, generation: u8) {
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("purgecommit-{item:03}"), value: value(item, generation) },
        });
        assert!(response.status.ok, "write {item}: {:?}", response.status);
    }
}

fn wrong_keys(engine: &TemporalEngine, generation: u8) -> Vec<usize> {
    (0..KEYS)
        .filter(|item| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("purgecommit-{item:03}") },
            });
            response.response != CommandResponse::Bytes { value: Some(value(*item, generation)) }
        })
        .collect()
}

#[test]
fn the_purge_commits_the_index_before_it_destroys() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        // Every key on slab A, which is sealed; every key rewritten, so A is dead.
        write(&engine, 0);
        let dead = engine.block_store().roll_slab_for_shard(1).unwrap().previous_block_slab_id;
        write(&engine, 1);
        engine.write_ahead_log_store().flush(1).unwrap();

        // Collection sets A aside.
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let engine = runtime.engine();
        engine.publish_block_slab_live_bytes();
        let options = StorageManagerOptions { enable_block_gc: true, ..StorageManagerOptions::default() };
        for _ in 0..4 {
            runtime.run_storage_manager_once(1, options.clone());
            if engine.block_store().delayed_destroy_slab_ids().unwrap().contains(&dead) {
                break;
            }
        }
        assert!(
            engine.block_store().delayed_destroy_slab_ids().unwrap().contains(&dead),
            "CONTROL: the dead slab {dead} was not set aside"
        );
        assert!(engine.block_store().backdate_delayed_destroy_stamps_for_test(48 * 60 * 60 * 1000).unwrap() > 0);

        // Index records left queued: the same keys once more, under asynchronous storage, nothing
        // flushed.
        set_async_storage(&engine, true);
        write(&engine, 2);
        let written_before = engine.index_log_store().log_len_bytes_unflushed(1);

        let purge = engine.purge_storage_delayed_destroy(&StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            block_gc_delayed_destroy_grace_ms: crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
            ..StorageLifecycleRequest::default()
        });
        let written_after = engine.index_log_store().log_len_bytes_unflushed(1);
        assert!(
            purge.purged_block_slab_ids.contains(&dead) || !engine.block_store().slab_ids().unwrap().contains(&dead),
            "CONTROL: the aged dead slab {dead} was not purged: {purge:?}"
        );
        assert!(
            written_after > written_before,
            "the purge destroyed slab {dead} without committing the queued index records first \
             (written length {written_before} -> {written_after})"
        );
        assert!(wrong_keys(&engine, 2).is_empty(), "a key changed across the purge");
    }
    let reopened = open(dir.path());
    let wrong = wrong_keys(&reopened, 2);
    assert!(wrong.is_empty(), "{} keys wrong after the purge and a reopen, first {:?}", wrong.len(), &wrong[..wrong.len().min(5)]);
}
