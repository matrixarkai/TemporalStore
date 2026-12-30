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
//! after a reopen. It also requires that, at the moment the purge destroys its first slab, its own commit loop has
//! already run (a count only that loop moves). The planted switch skips the commit: that count is zero
//! at the destroy and the test fails; the second test sets the plant in-process and asserts the zero.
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

/// What the scenario saw: the purge's commits, the written length before and after, and how many
/// commits it had made when it destroyed its first slab (`None`: nothing was destroyed).
struct Seen {
    commits: u64,
    written_before: u64,
    written_after: u64,
    commits_at_first_destroy: Option<u64>,
}

fn aged_quarantine(engine: TemporalEngine) -> (DataNodeRuntime, u64) {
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

    // Durably acknowledge the newest WAL writes while the asynchronous index records
    // remain queued for the purge's own commit.
    set_async_storage(&engine, true);
    write(&engine, 2);
    engine.write_ahead_log_store().flush(1).unwrap();
    (runtime, dead)
}

#[test]
fn matrixobject_index_takeover_prevents_page_purge_and_preserves_recovery() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    use crate::served_storage::{create_dir_all, serve_root_from_object_store, stop_serving_root, ServedRootOwnershipLost};

    struct Mounted(SharedRoots, std::path::PathBuf);
    impl Drop for Mounted {
        fn drop(&mut self) {
            stop_shared_roots(&self.0);
            stop_serving_root(&self.1);
        }
    }
    let backend = crate::served_storage::tests::matrixobject();
    let mount = |base: &std::path::Path| {
        let roots = SharedRoots::under(&base.join("indexes"), &base.join("blocks"));
        serve_shared_roots(&roots, backend.clone(), "purge/").unwrap();
        Mounted(roots, base.join("next-index"))
    };
    let _physical = crate::engine::value_once_in_test(false);
    let request = StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        block_gc_delayed_destroy_grace_ms: crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
        ..StorageLifecycleRequest::default()
    };
    let dead = {
        let dir = tempfile::tempdir().unwrap();
        let mounted = mount(dir.path());
        let (runtime, dead) = aged_quarantine(open(dir.path()));
        let engine = runtime.engine();
        let before = engine.block_store().delayed_destroy_slab_ids().unwrap();
        serve_root_from_object_store(&mounted.1, backend.clone(), "purge/indexlog/").unwrap();
        let err = create_dir_all(mounted.0.index_log.join("stale")).unwrap_err();
        assert!(err.get_ref().is_some_and(|e| e.is::<ServedRootOwnershipLost>()));
        let _ = crate::snapshot_probe::take_commits_at_first_destroy();
        let failure = engine.try_purge_storage_delayed_destroy(&request).err().expect("Index commit must fail");
        assert_eq!(failure.code, "index_commit_before_purge_failed");
        assert_eq!(crate::snapshot_probe::take_commits_at_first_destroy(), None);
        assert_eq!(engine.block_store().delayed_destroy_slab_ids().unwrap(), before);
        dead
    };
    let fresh = tempfile::tempdir().unwrap();
    let _mounted = mount(fresh.path());
    let engine = open(fresh.path());
    assert!(wrong_keys(&engine, 2).is_empty());
    assert!(engine.block_store().delayed_destroy_slab_ids().unwrap().contains(&dead));
    let report = engine.try_purge_storage_delayed_destroy(&request).unwrap();
    assert!(report.purged_block_slab_ids.contains(&dead));
    assert!(wrong_keys(&engine, 2).is_empty());
}

fn scenario() -> Seen {
    let dir = tempfile::tempdir().unwrap();
    let seen;
    {
        let (runtime, dead) = aged_quarantine(open(dir.path()));
        let engine = runtime.engine();
        let written_before = engine.index_log_store().log_len_bytes_unflushed(1);

        let commits_before = crate::snapshot_probe::purge_index_commits();
        let _ = crate::snapshot_probe::take_commits_at_first_destroy();
        let purge = engine.purge_storage_delayed_destroy(&StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            block_gc_delayed_destroy_grace_ms: crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
            ..StorageLifecycleRequest::default()
        });
        let written_after = engine.index_log_store().log_len_bytes_unflushed(1);
        let commits = crate::snapshot_probe::purge_index_commits() - commits_before;
        assert!(
            purge.purged_block_slab_ids.contains(&dead) || !engine.block_store().slab_ids().unwrap().contains(&dead),
            "CONTROL: the aged dead slab {dead} was not purged: {purge:?}"
        );
        seen = Seen {
            commits,
            written_before,
            written_after,
            commits_at_first_destroy: crate::snapshot_probe::take_commits_at_first_destroy(),
        };
        assert!(wrong_keys(&engine, 2).is_empty(), "a key changed across the purge");
        // The purge observations above are taken while the writes are asynchronous.
        // Make the WAL durable before reopening so recovery does not race the group flusher.
        let wal = engine.write_ahead_log_store();
        let accepted = wal.cached_last_sequence(1);
        let flushed = wal.flush(1).unwrap();
        assert!(
            flushed.synced && flushed.last_sequence >= accepted,
            "the fixture did not make its writes durable"
        );
    }
    let reopened = open(dir.path());
    let wrong = wrong_keys(&reopened, 2);
    assert!(wrong.is_empty(), "{} keys wrong after the purge and a reopen, first {:?}", wrong.len(), &wrong[..wrong.len().min(5)]);
    seen
}

#[test]
fn the_purge_commits_the_index_before_it_destroys() {
    let seen = scenario();
    // THE ORDER, NOT THE TOTAL: how many commits the purge had made at the moment it destroyed its
    // first slab. A commit made after the destroy would leave the total at one and this at zero.
    assert!(
        matches!(seen.commits_at_first_destroy, Some(at) if at >= 1),
        "the purge destroyed a slab before committing a shard's index log \
         (commits at the first destroy {:?}, commits in all {})",
        seen.commits_at_first_destroy,
        seen.commits
    );
    assert!(
        seen.written_after > seen.written_before,
        "the purge destroyed a slab without writing the queued index records \
         (written length {} -> {})",
        seen.written_before,
        seen.written_after
    );
}

/// The plant, in-process: with the commit skipped the purge still destroys its slab, having made no
/// commit by then, so the count the test above requires at the first destroy is zero, not one or more.
#[test]
fn with_the_planted_skip_the_purge_makes_no_index_commit() {
    crate::snapshot_probe::plant_purge_skips_index_commit(true);
    let seen = scenario();
    crate::snapshot_probe::plant_purge_skips_index_commit(false);
    assert_eq!(seen.commits, 0, "the planted skip still committed");
    assert_eq!(seen.commits_at_first_destroy, Some(0), "the planted skip did not reach a destroy with no commit");
}
