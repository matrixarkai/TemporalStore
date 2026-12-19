// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE SHARED WAL SINK IS INSTALLED ONCE AND READ WITHOUT A LOCK.
//!
//! It sat behind an `RwLock`, and every write command held the READ guard across the whole engine
//! call, durable barrier included. A write therefore took one shared lock it had no use for, and the
//! one installer at startup could queue behind a write in flight. It is a `OnceLock` now: a read is
//! an atomic load, and a second install is refused.
//!
//! The source scan excludes comments and classifies every field access as a read or the sole
//! startup install, even when multiple callers share a lock-free helper.
//!
//! rust-internal: measures this crate's own lock use, no product behaviour

#![allow(clippy::all)]
use super::*;

#[derive(Debug, Default)]
struct Sink;
impl SharedWalSink for Sink {
    fn record_write(&self, _: ShardId, _: &Command) {}
    fn record_outcomes(&self, _: ShardId, _: &[crate::wal::WalOutcomeItem]) {}
}

#[test]
fn the_shared_wal_sink_is_read_without_a_lock() {
    const SOURCES: [(&str, &str); 2] = [
        ("data_node.rs", include_str!("../../data_node.rs")),
        ("data_node/borrowed_hash_rows.rs", include_str!("../borrowed_hash_rows.rs")),
    ];
    for (name, source) in SOURCES {
        let code: String = source
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        let squashed: String = code.split_whitespace().collect();
        let calls = squashed.matches(".shared_wal_sink").count();
        let reads = squashed.matches(".shared_wal_sink.get()").count();
        let installs = squashed.matches(".shared_wal_sink.set(").count();
        assert!(reads > 0, "{name}: the scan stopped matching sink reads");
        assert_eq!(installs, usize::from(name == "data_node.rs"), "{name}: sink installer changed");
        assert_eq!(calls, reads + installs, "{name}: every sink access must be a get or the one set");
        for banned in [
            "shared_wal_sink.read()",
            "shared_wal_sink.write()",
            "RwLock<Option<Arc<dynSharedWalSink>>>",
        ] {
            assert!(!squashed.contains(banned), "{name}: the sink is behind a lock again: {banned}");
        }
    }
}

#[test]
fn a_second_install_of_the_shared_wal_sink_is_refused() {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 4);
    let _: &std::sync::OnceLock<Arc<dyn SharedWalSink>> = &runtime.inner.shared_wal_sink;
    runtime.set_shared_wal_sink(Arc::new(Sink));
    let again = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.set_shared_wal_sink(Arc::new(Sink));
    }));
    assert!(again.is_err(), "a second install must be refused, not swapped in");
}
