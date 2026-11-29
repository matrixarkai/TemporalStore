// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE MAINTENANCE MIRROR IS INSTALLED ONCE AND READ WITHOUT A LOCK.
//!
//! The expiry sweep and the delete-drop eviction look the mirror up from inside the shard-table
//! WRITE guard. It sat behind an `RwLock`, so each such round took a second lock while holding the
//! one that excludes everyone. It is a `OnceLock` now: a lookup is an atomic load, and a second
//! install is refused rather than swapped in.
//!
//! The source scan excludes comments, so prose naming the old shape cannot trip it, and it counts
//! the lock-free reads it saw so a scan that stopped matching cannot read as a clean pass.
//!
//! rust-internal: measures this crate's own lock use, no product behaviour

#![allow(clippy::all)]
use super::*;
use std::sync::Arc;

#[derive(Debug, Default)]
struct Sink;
impl crate::data_node::SharedWalSink for Sink {
    fn record_write(&self, _: ShardId, _: &Command) {}
    fn record_outcomes(&self, _: ShardId, _: &[crate::wal::WalOutcomeItem]) {}
}

#[test]
fn the_maintenance_mirror_is_read_without_a_lock() {
    let code: String = include_str!("../../engine.rs")
        .lines()
        .map(|line| line.split("//").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n");
    let squashed: String = code.split_whitespace().collect();
    for banned in [
        "maintenance_mirror.read()",
        "maintenance_mirror.write()",
        "RwLock<Option<Arc<dyncrate::data_node::SharedWalSink>>>",
    ] {
        assert!(!squashed.contains(banned), "engine.rs: the mirror is behind a lock again: {banned}");
    }
    let reads = squashed.matches("maintenance_mirror.get()").count();
    assert!(reads >= 1, "the scan saw {reads} lock-free reads; it stopped matching");
}

#[test]
fn a_second_install_of_the_maintenance_mirror_is_refused() {
    let engine = TemporalEngine::default();
    assert!(engine.maintenance_mirror_sink().is_none(), "no mirror before an install");
    let first: Arc<dyn crate::data_node::SharedWalSink> = Arc::new(Sink);
    engine.set_maintenance_wal_mirror(Arc::clone(&first));
    let found = engine.maintenance_mirror_sink().expect("the installed mirror is found");
    assert!(Arc::ptr_eq(&found, &first), "the lookup returns the mirror that was installed");
    let again = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.set_maintenance_wal_mirror(Arc::new(Sink));
    }));
    assert!(again.is_err(), "a second install must be refused, not swapped in");
    let kept = engine.maintenance_mirror_sink().expect("the first mirror is still installed");
    assert!(Arc::ptr_eq(&kept, &first), "the refused install left the first mirror in place");
}
