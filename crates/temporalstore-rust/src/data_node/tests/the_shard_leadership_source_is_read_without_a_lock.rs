// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE SHARD LEADERSHIP SOURCE IS INSTALLED ONCE AND READ WITHOUT A LOCK.
//!
//! Every maintenance round asks "do I lead this shard" once per stage, and the cache-budget
//! reclaim and the storage-engine lookup ask it too. The source sat behind a `Mutex`, so those
//! readers queued behind one another for a value set once at startup. It is a `OnceLock` now: a
//! read is an atomic load, and a second install is refused rather than swapped in.
//!
//! The source scan excludes comments, so prose naming the old shape cannot trip it, and it counts
//! the lock-free reads it saw so a scan that stopped matching cannot read as a clean pass.
//!
//! rust-internal: measures this crate's own lock use, no product behaviour

#![allow(clippy::all)]
use super::*;

#[derive(Debug)]
struct Fixed(ShardLeadership);
impl ShardLeadershipSource for Fixed {
    fn shard_leadership(&self, _: ShardId) -> ShardLeadership {
        self.0
    }
}

#[test]
fn the_shard_leadership_source_is_read_without_a_lock() {
    let code: String = include_str!("../../data_node.rs")
        .lines()
        .map(|line| line.split("//").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n");
    let squashed: String = code.split_whitespace().collect();
    for banned in [
        "shard_leadership.lock()",
        "shard_leadership.read()",
        "shard_leadership.write()",
        "Mutex<Option<Arc<dynShardLeadershipSource>>>",
    ] {
        assert!(!squashed.contains(banned), "data_node.rs: the source is behind a lock again: {banned}");
    }
    let reads = squashed.matches("shard_leadership.get()").count();
    assert!(reads >= 3, "the scan saw {reads} lock-free reads; it stopped matching");
}

#[test]
fn a_second_install_of_the_shard_leadership_source_is_refused() {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 4);
    assert_eq!(runtime.shard_leadership(1), ShardLeadership::Unknown, "no source reads as Unknown");
    runtime.set_shard_leadership_source(Arc::new(Fixed(ShardLeadership::Leading)));
    assert_eq!(runtime.shard_leadership(1), ShardLeadership::Leading, "the installed source answers");
    let again = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.set_shard_leadership_source(Arc::new(Fixed(ShardLeadership::NotLeading)));
    }));
    assert!(again.is_err(), "a second install must be refused, not swapped in");
    assert_eq!(runtime.shard_leadership(1), ShardLeadership::Leading, "the refused install left the first source in place");
}
