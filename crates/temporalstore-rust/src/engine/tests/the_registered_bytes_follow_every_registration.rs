// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE REGISTERED BYTES FOLLOW EVERY REGISTRATION.
//!
//! A log-resident block's registration carries its length, summed per log sequence beside the live
//! count. A log piece's live bytes are a range sum of these, so they must move exactly with the
//! registrations: up on a write, the replaced location's bytes down on an overwrite, and to nothing
//! when the dump's move re-points every value at a block.
#![allow(clippy::all)]
use super::*;

#[test]
fn the_registered_bytes_follow_writes_overwrites_and_a_move() {
    let _on = value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let walk = |engine: &TemporalEngine| {
        engine.wal_store.registered_bytes_by_sequence(engine.block_store.store_id(), 1)
    };

    // The latest value's length for each key, which is what must stay registered.
    let mut latest = std::collections::BTreeMap::<u64, u64>::new();
    let mut written = 0u64;
    for round in 0..3u64 {
        for item in 0..8u64 {
            let value = vec![b'v'; 100 + (round * 8 + item) as usize];
            written += value.len() as u64;
            latest.insert(item, value.len() as u64);
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("k{item}"), value },
            });
            assert!(response.status.ok, "{response:?}");
            let walked = walk(&engine);
            let live: u64 = walked.iter().map(|(_, bytes)| bytes).sum();
            assert!(walked.iter().all(|(_, bytes)| *bytes > 0), "a live sequence reports no bytes: {walked:?}");
            // Each registration counts its block, which holds at least the value.
            let floor: u64 = latest.values().sum();
            assert!(live >= floor, "round {round} item {item}: {live} registered bytes under {floor} live value bytes");
        }
    }
    let walked = walk(&engine);
    let live: u64 = walked.iter().map(|(_, bytes)| bytes).sum();
    // NON-VACUITY: values are registered, and the overwrites retired the locations they replaced.
    assert_eq!(walked.len(), 8, "eight keys should leave eight live sequences: {walked:?}");
    assert!(live < written, "overwrites did not retire their previous registrations ({live} of {written})");

    let moved = engine.materialize_synthetic_blocks(1);
    assert_eq!(moved, 8, "the move should re-point every key");
    assert!(walk(&engine).is_empty(), "registrations survived the move: {:?}", walk(&engine));
}
