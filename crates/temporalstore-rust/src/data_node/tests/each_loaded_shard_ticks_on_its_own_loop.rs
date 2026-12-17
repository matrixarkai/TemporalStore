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

/// The stage rows a runtime has recorded, by name and round count.
fn stage_rounds(runtime: &DataNodeRuntime) -> std::collections::BTreeMap<String, u64> {
    runtime
        .stats()
        .storage_manager_stage_timing
        .into_iter()
        .map(|(stage, timing)| (stage, timing.rounds_executed))
        .collect()
}

/// A FAILED PREPARE ENDS THE TICK. It is counted and timed, and no later stage runs on that tick:
/// no expire, no heavy stage, no metrics reap. The control: the next tick, with prepare working
/// again, runs them. Shard 9, which no other test in this file uses, so the planted failure touches
/// no other test. Planted fault: carrying on after the failure records the later stages' rows on
/// the failed tick and turns this red.
#[test]
fn a_failed_prepare_ends_the_tick() {
    use crate::data_node::round_budget::ShardRoundState;
    let engine = TemporalEngine::default();
    engine.load_shard(9);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);

    tick_probe::fail_prepare(Some(9));
    runtime.run_storage_manager_tick(9, &options, &mut state, period);
    tick_probe::fail_prepare(None);
    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_prepare_failures, 1, "the planted failure was not counted");
    assert_eq!(stats.storage_manager_prepare_runs, 1);
    let rows = stage_rounds(&runtime);
    assert_eq!(rows.get("prepare"), Some(&1), "the failed prepare must still be timed: {rows:?}");
    assert_eq!(rows.len(), 1, "a stage ran after the failed prepare: {rows:?}");

    // CONTROL: prepare works again, so the next tick runs the rest.
    runtime.run_storage_manager_tick(9, &options, &mut state, period);
    let rows = stage_rounds(&runtime);
    assert_eq!(runtime.stats().storage_manager_prepare_failures, 1);
    for stage in ["expire", "reclaim_wal", "reap_metrics"] {
        assert_eq!(rows.get(stage), Some(&1), "CONTROL: {stage} did not run on a clean tick: {rows:?}");
    }
}

/// A STOPPING LOOP STARTS NO FURTHER STAGE. With the stop flag already set, the tick finishes the
/// stage it is in (prepare) and starts none after it. The control: the same tick with the flag
/// clear runs them. Planted fault: dropping the stage-boundary check runs every stage on a stopping
/// tick and turns this red.
#[test]
fn a_stopping_tick_starts_no_further_stage() {
    use crate::data_node::round_budget::ShardRoundState;
    use std::sync::atomic::AtomicBool;
    let engine = TemporalEngine::default();
    engine.load_shard(10);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);

    let ran = runtime.run_storage_manager_tick_until(10, &options, &mut state, period, &AtomicBool::new(true));
    assert!(ran.is_empty(), "a stopping tick ran a heavy slot");
    let rows = stage_rounds(&runtime);
    assert_eq!(rows.get("prepare"), Some(&1), "the stage in progress (prepare) finishes: {rows:?}");
    assert_eq!(rows.len(), 1, "a stage started after the stop: {rows:?}");

    runtime.run_storage_manager_tick_until(10, &options, &mut state, period, &AtomicBool::new(false));
    let rows = stage_rounds(&runtime);
    for stage in ["expire", "reclaim_wal", "reap_metrics"] {
        assert_eq!(rows.get(stage), Some(&1), "CONTROL: {stage} did not run on a running tick: {rows:?}");
    }
}

/// THE METRICS REAP PUBLISHES THE BACKLOG ON EVERY TICK, A QUIET ONE INCLUDED. A shard with
/// writes and the shipped options runs no heavy slot on a tick (its log is far below the dump
/// gate), and the backlog gauges a scrape reads used to be set only by a slot's round, so they
/// stayed at zero while the log grew. After one quiet tick they must hold what the counters say.
/// Planted fault: dropping the publish leaves them at zero and turns this red.
#[test]
fn a_quiet_tick_publishes_the_backlog_gauges() {
    use crate::data_node::round_budget::ShardRoundState;
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(11);
    for index in 0..200 {
        let response = engine.execute(ExecuteRequest {
            shard_id: 11,
            command: Command::StringSet { key: format!("reap-{index:05}"), value: vec![b'r'; 64] },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    let before = runtime.stats();
    assert_eq!(before.storage_manager_loop_index_log_bytes, 0, "CONTROL: nothing published yet");
    // Slab collection off: a fresh slab-collection cursor builds one round, and a round sets these
    // gauges too, which would hide a reap that publishes nothing.
    let options = StorageManagerOptions { enable_block_gc: false, ..StorageManagerOptions::default() };
    let period = Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let ran = runtime.run_storage_manager_tick(11, &options, &mut state, period);
    assert!(ran.is_empty(), "CONTROL: a slot ran, so this tick was not quiet: {:?}",
        ran.iter().map(|(slot, _)| *slot).collect::<Vec<_>>());
    let stats = runtime.stats();
    let index_log = runtime.engine().index_log_store().log_len_bytes_unflushed(11);
    assert!(index_log > 0, "CONTROL: the writes must have grown the index log");
    assert_eq!(stats.storage_manager_loop_index_log_bytes, index_log, "the index-log gauge was not published");
    let (records, bytes) = runtime.undumped_wal_from_counters(11).unwrap_or((0, 0));
    assert_eq!(stats.storage_manager_loop_undumped_wal_records, records);
    assert_eq!(stats.storage_manager_loop_wal_bytes, bytes);
    assert!(stats.storage_manager_loop_dirty_buckets > 0, "the dirty-bucket gauge was not published");
}

/// A SHARD LOADED AFTER THE SCHEDULER STARTED GETS ITS OWN LOOP. A server does not know its shards
/// up front, so the supervisor asks the engine on every tick. Shard 2 is loaded only once shard 1
/// has ticked, so nothing could have been told about it. Planted fault: a supervisor that snapshots
/// the loaded shards when it starts never ticks shard 2 and turns this red.
#[test]
fn a_shard_loaded_after_the_scheduler_started_gets_its_own_loop() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);
    tick_probe::start(None);
    let scheduler = runtime.start_storage_manager_tick_scheduler_for_all_shards(
        Duration::from_millis(20),
        Duration::from_secs(600),
        StorageManagerOptions::default(),
    );
    let wait_for = |shard: u64| {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while tick_probe::ticks(shard) < 3 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    wait_for(1);
    let first = tick_probe::ticks(1);
    let before_load = tick_probe::ticks(2);
    engine.load_shard(2);
    wait_for(2);
    let late = tick_probe::ticks(2);
    scheduler.stop();
    tick_probe::stop();
    assert!(first >= 3, "CONTROL: the shard loaded at the start must tick: {first}");
    assert_eq!(before_load, 0, "CONTROL: a shard that is not loaded must not tick");
    assert!(late >= 3, "the shard loaded after the start ticked {late} times: no loop reached it");
}

/// A SHARD WHOSE LOG IS FENCED STOPS TICKING AND ITS PEER DOES NOT. Shard 1 is planted as fenced; its
/// first tick ends its loop, shard 2 keeps ticking. Planted fault: no fenced check leaves shard 1
/// ticking and turns this red.
#[test]
fn a_fenced_shard_stops_ticking_and_a_peer_does_not() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.load_shard(2);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    tick_probe::start(None);
    tick_probe::fence(Some(1));
    let scheduler = runtime.start_storage_manager_tick_scheduler_for_all_shards(
        Duration::from_millis(20),
        Duration::from_secs(600),
        StorageManagerOptions::default(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while tick_probe::ticks(2) < 10 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let (fenced, peer) = (tick_probe::ticks(1), tick_probe::ticks(2));
    scheduler.stop();
    tick_probe::stop();
    assert!(peer >= 10, "CONTROL: the peer shard must keep ticking: {peer}");
    assert!(fenced <= 2, "the fenced shard ticked {fenced} times while its peer ticked {peer}");
}

/// A FENCED SHARD TICKS AGAIN ONCE IT IS RELOADED: the fence is gone with the old writer, and the
/// supervisor starts a loop for a shard it sees loaded after it was unloaded.
#[test]
fn a_reloaded_shard_ticks_again_after_a_fence() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);
    tick_probe::start(None);
    tick_probe::fence(Some(1));
    let scheduler = runtime.start_storage_manager_tick_scheduler_for_all_shards(
        Duration::from_millis(20),
        Duration::from_secs(600),
        StorageManagerOptions::default(),
    );
    std::thread::sleep(Duration::from_millis(400));
    let while_fenced = tick_probe::ticks(1);
    tick_probe::fence(None);
    engine.unload_shard(1);
    std::thread::sleep(Duration::from_millis(300));
    engine.load_shard(1);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while tick_probe::ticks(1) < while_fenced + 5 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let after = tick_probe::ticks(1);
    scheduler.stop();
    tick_probe::stop();
    assert!(while_fenced <= 2, "CONTROL: the fenced shard must have stopped: {while_fenced}");
    assert!(after >= while_fenced + 5, "the reloaded shard ticked {after} times: its loop was not started again");
}

/// What one slowed tick of `shard` reports about its slowest tick, with `stage` planted to take 150 ms.
fn slowest_tick_with_delay_in(shard: u64, stage: &'static str) -> crate::data_node::DataNodeRuntimeStats {
    use crate::data_node::round_budget::ShardRoundState;
    let engine = TemporalEngine::default();
    engine.load_shard(shard);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine, 8);
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    tick_probe::plant_stage_delay(Some((shard, stage, Duration::from_millis(150))));
    runtime.run_storage_manager_tick(shard, &options, &mut state, period);
    tick_probe::plant_stage_delay(None);
    runtime.stats()
}

/// THE SLOWEST TICK NAMES THE STAGE THAT OWNED IT. A 150 ms delay planted inside the metrics reap
/// makes that tick the slowest, and the stats name `reap_metrics` as its owner with at least the
/// planted time, and the tick's untimed remainder is well under the delay. Planted fault: an owner
/// taken from the first row instead of the longest turns this red.
#[test]
fn the_slowest_tick_names_the_stage_that_owned_it() {
    let stats = slowest_tick_with_delay_in(11, "reap_metrics");
    assert_eq!(stats.storage_manager_slowest_tick_owner, "reap_metrics");
    assert!(stats.storage_manager_slowest_tick_owner_us >= 150_000, "{stats:?}");
    assert!(stats.storage_manager_slowest_tick_us >= stats.storage_manager_slowest_tick_owner_us);
    assert!(
        stats.storage_manager_slowest_tick_unattributed_us < 150_000,
        "the planted delay was not inside any timed row: {} us untimed",
        stats.storage_manager_slowest_tick_unattributed_us
    );
}

/// THE ONCE-A-SECOND SLAB TALLY REFRESH IS A ROW OF THE TICK, so the rows tile the tick. A delay
/// planted inside it makes it the owner of the slowest tick and gives it a stage row of its own.
/// Planted fault: leaving the refresh out of the timed rows names a different owner (or none) and
/// leaves the delay in the untimed remainder, and turns this red.
#[test]
fn the_slab_tally_refresh_is_timed_as_a_row_of_the_tick() {
    let stats = slowest_tick_with_delay_in(12, "slab_tally_refresh");
    assert_eq!(stats.storage_manager_slowest_tick_owner, "slab_tally_refresh", "{stats:?}");
    assert!(stats.storage_manager_slowest_tick_owner_us >= 150_000);
    assert!(stats.storage_manager_slowest_tick_unattributed_us < 150_000);
    let row = &stats.storage_manager_stage_timing["slab_tally_refresh"];
    assert_eq!((row.rounds_executed, row.max_us >= 150_000), (1, true));
}

#[test]
fn cursor_publication_failure_stops_ticks_but_whole_rounds_count_it_and_continue() {
    use crate::data_node::round_budget::ShardRoundState;
    use crate::engine::reports::StorageManagerCycleRequest;

    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.path().join("cache"),
        blocks.clone(),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let runtime = DataNodeRuntime::new_without_workers_for_test(engine.clone(), 8);
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);

    // A directory at the temporary cursor path prevents the first writer from publishing.
    let blocked = blocks.join(format!("slab_writer_{:020}.tmp", 1));
    std::fs::create_dir_all(&blocked).unwrap();
    runtime.run_storage_manager_tick(1, &options, &mut state, period);
    assert_eq!(runtime.stats().storage_manager_prepare_failures, 1);
    assert_eq!(stage_rounds(&runtime).len(), 1);

    let round = runtime.run_storage_manager_once(1, options.clone());
    assert!(round.metrics_reap.is_some());
    let stats = runtime.stats();
    assert_eq!((stats.storage_manager_prepare_runs, stats.storage_manager_prepare_failures), (2, 2));

    let cycle = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: true,
        dry_run: false,
        ..Default::default()
    });
    let prepare = cycle.stages.iter().find(|stage| stage.stage == "prepare").unwrap();
    assert!(prepare.applied && !prepare.skipped);
    assert!(prepare.prepared_block_slab_id.is_none());
    assert!(prepare.reason.contains("failed"));
    assert!(cycle.errors.iter().any(|error| error.starts_with("prepare: ")));
    assert!(cycle.stages.iter().any(|stage| stage.stage == "reap_metrics"));

    std::fs::remove_dir(blocked).unwrap();
    let retry = runtime.run_storage_manager_once(1, options);
    assert!(retry.metrics_reap.is_some());
    assert!(blocks.join(format!("slab_writer_{:020}", 1)).is_file());
    let stats = runtime.stats();
    assert_eq!((stats.storage_manager_prepare_runs, stats.storage_manager_prepare_failures), (3, 2));
}
