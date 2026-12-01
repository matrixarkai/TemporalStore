// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EACH LOADED SHARD TICKS ON ITS OWN LOOP. One loop thread used to tick every shard in turn, so a
//! long round on one shard delayed every other shard's next tick by the length of that round. Each
//! shard now has its own loop, as each partition has its own loop: a slow shard delays only itself.
#![allow(clippy::all)]
use super::*;
use crate::data_node::runtime_storage::tick_probe;
use std::time::Duration;

/// Shard 1's every tick takes 400 ms; shard 2's are quick. In 1.5 s at a 20 ms tick, shard 2 must
/// tick many times. Planted fault: one loop ticking the shards in turn gives shard 2 at most one
/// tick per 400 ms round of shard 1, and turns this red.
#[test]
fn a_slow_shard_does_not_hold_back_another_shards_ticks() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.load_shard(2);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    tick_probe::start(Some((1, Duration::from_millis(400))));
    let scheduler = runtime.start_storage_manager_tick_scheduler_for_all_shards(
        Duration::from_millis(20),
        Duration::from_secs(600),
        StorageManagerOptions::default(),
    );
    std::thread::sleep(Duration::from_millis(1500));
    let (slow, quick) = (tick_probe::ticks(1), tick_probe::ticks(2));
    scheduler.stop();
    tick_probe::stop();
    assert!(slow >= 1, "CONTROL: the slow shard must have ticked at least once: {slow}");
    assert!(
        quick >= 10,
        "shard 2 ticked {quick} times in 1.5 s at a 20 ms tick while shard 1's ticks took 400 ms each \
         ({slow} of them): a slow shard held back another"
    );
}

/// Every slab file under `dir`, at any depth.
fn slab_files_under(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("block_segment_") && name.ends_with(".seg"))
            {
                found.push(path);
            }
        }
    }
    found
}

/// A STANDALONE NODE'S LOOP RUNS A STAGE ROUND THAT WRITES A SLAB. Set up as the data server sets
/// up a node with no metaserver: local directories, one shard loaded, the tick scheduler started
/// with the default options at a short tick. Writes plus a one-byte dump gate make a dump due, so
/// within a few seconds the loop must have dumped (a stage round ran) and a slab file must exist
/// (the round could create one). Shard 7, not 1, so the other test's slow-shard probe never slows
/// this one. Planted fault: a supervisor that starts no shard loop leaves the dump count at 0 and
/// turns this red.
#[test]
fn a_standalone_node_loop_runs_a_round_that_writes_a_slab() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        blocks.clone(),
        dir.path().join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "standalone-loop".to_string(),
        shard_uri: "local://standalone-loop/7".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 7: {:?}", response.status);
    for index in 0..300 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 7,
            command: Command::StringSet {
                key: format!("standalone-{index:05}"),
                value: vec![b'v'; 96],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 64,
            max_background_queue_depth: 8,
        },
    );
    // NON-VACUITY: nothing dumped before the loop starts.
    assert_eq!(runtime.stats().storage_manager_dump_buckets, 0);
    let scheduler = runtime.start_storage_manager_tick_scheduler_for_all_shards(
        Duration::from_millis(30),
        Duration::from_secs(30),
        StorageManagerOptions {
            min_undumped_wal_bytes: 1,
            ..StorageManagerOptions::default()
        },
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while runtime.stats().storage_manager_dump_buckets == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let stats = runtime.stats();
    scheduler.stop();
    assert!(
        stats.storage_manager_dump_buckets > 0,
        "a standalone node's loop dumped nothing in 10 s at a 30 ms tick with a one-byte dump gate \
         (prepare runs {}): the loop never ran a stage round",
        stats.storage_manager_prepare_runs
    );
    let slabs = slab_files_under(&blocks);
    assert!(
        !slabs.is_empty(),
        "the loop dumped {} buckets but no slab file exists under {}: the round could not create one",
        stats.storage_manager_dump_buckets,
        blocks.display()
    );
}
