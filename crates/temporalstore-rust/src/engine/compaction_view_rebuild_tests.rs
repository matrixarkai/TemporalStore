// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Test-only accounting for actual whole-model enumeration inside the current compaction update.

use super::*;
use std::cell::Cell;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Work {
    pub(super) walks: u64,
    pub(super) visited: u64,
    pub(super) emitted: u64,
}

thread_local! {
    static ACTIVE: Cell<Option<Work>> = const { Cell::new(None) };
    static LAST: Cell<Option<Work>> = const { Cell::new(None) };
}

pub(super) struct UpdateWork(Option<Work>);

pub(super) struct PausedWork(Option<Work>);

impl PausedWork {
    pub(super) fn start() -> Self {
        Self(ACTIVE.with(|slot| slot.replace(None)))
    }
}

impl Drop for PausedWork {
    fn drop(&mut self) {
        ACTIVE.with(|slot| slot.set(self.0));
    }
}

impl UpdateWork {
    pub(super) fn start() -> Self {
        Self(ACTIVE.with(|slot| slot.replace(Some(Work::default()))))
    }
}

impl Drop for UpdateWork {
    fn drop(&mut self) {
        let completed = ACTIVE.with(|slot| slot.replace(self.0)).expect("active update scope");
        ACTIVE.with(|slot| {
            if let Some(mut outer) = slot.get() {
                outer.walks += completed.walks;
                outer.visited += completed.visited;
                outer.emitted += completed.emitted;
                slot.set(Some(outer));
            }
        });
        LAST.with(|slot| slot.set(Some(completed)));
    }
}

pub(in crate::engine) fn note_enumeration(visited: u64, emitted: u64) {
    ACTIVE.with(|slot| {
        if let Some(mut work) = slot.get() {
            work.walks += 1;
            work.visited += visited;
            work.emitted += emitted;
            slot.set(Some(work));
        }
    });
}

pub(super) fn reset() {
    assert!(ACTIVE.with(Cell::get).is_none(), "reset outside a live update");
    LAST.with(|slot| slot.set(None));
}

pub(super) fn last() -> Work {
    LAST.with(Cell::get).expect("the actual compaction update must complete a measured scope")
}

fn fixture() -> ShardState {
    let mut state = ShardState::default();
    state.set_string_address(Arc::from("counter-row"),
        &ElementEntry::from_parts(1, 0, 64, Some(0), Some(1)));
    state
}

#[test]
fn compaction_work_counter_observes_actual_model_enumeration() {
    reset();
    let state = fixture();
    let scope = UpdateWork::start();
    let entries = storage_bucket_internals::collect_model_live_block_entries(&state);
    assert_eq!(entries.len(), 1);
    drop(scope);
    let measured = last();
    assert_eq!(measured.walks, 1);
    assert_eq!(measured.emitted, entries.len() as u64);
    assert!(measured.visited >= measured.emitted);
}

#[test]
fn compaction_work_counter_ignores_enumeration_outside_an_update() {
    reset();
    assert_eq!(storage_bucket_internals::collect_model_live_block_entries(&fixture()).len(), 1);
    assert!(LAST.with(Cell::get).is_none());
    let scope = UpdateWork::start();
    let pause = PausedWork::start();
    assert_eq!(storage_bucket_internals::collect_model_live_block_entries(&fixture()).len(), 1);
    drop(pause);
    drop(scope);
    assert_eq!(last(), Work::default());
}

#[test]
fn compaction_work_counter_includes_nested_update_work() {
    reset();
    let state = fixture();
    let outer = UpdateWork::start();
    assert_eq!(storage_bucket_internals::collect_model_live_block_entries(&state).len(), 1);
    let inner = UpdateWork::start();
    assert_eq!(storage_bucket_internals::collect_model_live_block_entries(&state).len(), 1);
    drop(inner);
    assert_eq!(last().walks, 1);
    assert_eq!(storage_bucket_internals::collect_model_live_block_entries(&state).len(), 1);
    drop(outer);
    assert_eq!(last().walks, 3);
    assert_eq!(last().emitted, 3);
}

#[test]
fn compaction_work_counter_keeps_peer_threads_independent() {
    reset();
    let scope = UpdateWork::start();
    let peer = std::thread::spawn(|| {
        reset();
        let scope = UpdateWork::start();
        assert_eq!(storage_bucket_internals::collect_model_live_block_entries(&fixture()).len(), 1);
        drop(scope);
        last()
    }).join().unwrap();
    drop(scope);
    assert_eq!(peer.walks, 1);
    assert_eq!(peer.emitted, 1);
    assert_eq!(last(), Work::default());
}
