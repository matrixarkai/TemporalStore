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
