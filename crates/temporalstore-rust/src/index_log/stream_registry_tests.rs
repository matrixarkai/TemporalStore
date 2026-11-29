// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

type BeforeHook = Box<dyn FnOnce(&LocalIndexLogStore, ShardId)>;
type DropHook = Box<dyn FnOnce(&IndexLogInner)>;

thread_local! {
    static BEFORE: RefCell<Option<BeforeHook>> = RefCell::new(None);
    static DROPPING: RefCell<Option<DropHook>> = RefCell::new(None);
}

pub(super) fn before_candidate(store: &LocalIndexLogStore, shard: ShardId) {
    let hook = BEFORE.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook { hook(store, shard); }
}

pub(super) fn dropping_stream(inner: &IndexLogInner) {
    let hook = DROPPING.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook { hook(inner); }
}

struct BeforeReset(Option<BeforeHook>);
impl Drop for BeforeReset {
    fn drop(&mut self) {
        let discarded = BEFORE.with(|slot| slot.replace(self.0.take()));
        drop(discarded);
    }
}

fn before(hook: BeforeHook) -> BeforeReset {
    BeforeReset(BEFORE.with(|slot| slot.replace(Some(hook))))
}

struct DropReset(Option<DropHook>);
impl Drop for DropReset {
    fn drop(&mut self) {
        let discarded = DROPPING.with(|slot| slot.replace(self.0.take()));
        drop(discarded);
    }
}

fn on_drop(hook: DropHook) -> DropReset {
    DropReset(DROPPING.with(|slot| slot.replace(Some(hook))))
}

struct Release(Option<mpsc::Sender<()>>);
impl Drop for Release {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() { let _ = sender.send(()); }
    }
}

fn append(store: &LocalIndexLogStore, shard: ShardId, stamp: u64) -> u64 {
    let sequence = store.append_delta(shard, Vec::new(), Vec::new(), None,
        Some(MetaItem { timestamp_ms: stamp, ..MetaItem::default() }), false, true).unwrap();
    assert!(sequence > 0, "the append must write a real durable record");
    sequence
}

fn stamps(store: &LocalIndexLogStore, shard: ShardId) -> Vec<u64> {
    store.read_delta_records(shard, 0).unwrap().into_iter()
        .map(|record| record.meta.expect("the fixture wrote metadata").timestamp_ms).collect()
}

#[test]
fn cold_stream_construction_allows_warm_and_cold_peer_appends() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(root.path());
    assert_eq!(append(&store, 7, 1), 1);
    let parked = Arc::new(AtomicBool::new(false));
    let outcome = std::thread::scope(|scope| {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release = Release(Some(release_tx));
        let cold_store = store.clone();
        let parked_worker = parked.clone();
        let cold = scope.spawn(move || {
            let _reset = before(Box::new(move |store, shard| {
                assert_eq!(shard, 20);
                assert!(store.streams.handles.try_write().is_ok(), "construction holds the registry");
                parked_worker.store(true, Ordering::SeqCst);
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(30))
                    .expect("construction must be explicitly released, not expire");
                parked_worker.store(false, Ordering::SeqCst);
            }));
            append(&cold_store, 20, 20)
        });
        let entered = entered_rx.recv_timeout(Duration::from_secs(10));
        let (done_tx, done_rx) = mpsc::channel();
        let peer_store = store.clone();
        let peer = scope.spawn(move || {
            let sequences = (append(&peer_store, 7, 2), append(&peer_store, 30, 30));
            done_tx.send(sequences).unwrap();
        });
        let peers = done_rx.recv_timeout(Duration::from_secs(10));
        let still_parked = parked.load(Ordering::SeqCst);
        drop(release);
        let cold_sequence = cold.join();
        let peer_join = peer.join();
        (entered, peers, still_parked, cold_sequence, peer_join)
    });
    outcome.0.unwrap();
    assert_eq!(outcome.1.unwrap(), (2, 1));
    assert!(outcome.2, "peer progress must precede the explicit constructor release");
    assert_eq!(outcome.3.unwrap(), 1);
    outcome.4.unwrap();
    assert_eq!(stamps(&store, 7), [1, 2]);
    assert_eq!(stamps(&store, 20), [20]);
    assert_eq!(stamps(&store, 30), [30]);
    drop(store);
    let reopened = LocalIndexLogStore::new(root.path());
    assert_eq!(stamps(&reopened, 7), [1, 2]);
    assert_eq!(stamps(&reopened, 20), [20]);
    assert_eq!(stamps(&reopened, 30), [30]);
}

#[test]
fn a_losing_candidate_drops_off_registry_and_keeps_the_published_writer() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(root.path());
    let winner: Arc<Mutex<Option<Arc<Mutex<IndexLogInner>>>>> = Arc::new(Mutex::new(None));
    let winner_hook = winner.clone();
    let drops = Arc::new(AtomicUsize::new(0));
    let drop_count = drops.clone();
    let drop_store = store.clone();
    let drop_reset = on_drop(Box::new(move |inner| {
        assert_eq!(inner.shard_id, 7);
        assert!(inner.queued.is_empty() && inner.stuck.is_empty() && inner.failed_append.is_none());
        assert!(inner.file_durability.is_none());
        assert_eq!(inner.counters.writes.load(AtomicOrdering::Relaxed), 0);
        assert!(drop_store.streams.handles.try_write().is_ok(), "loser destruction holds the registry");
        assert_eq!(append(&drop_store, 11, 50), 1);
        drop_count.fetch_add(1, Ordering::SeqCst);
    }));
    let before_reset = before(Box::new(move |store, shard| {
        assert_eq!(shard, 7);
        assert_eq!(append(store, 7, 1), 1);
        *winner_hook.lock().unwrap() = Some(store.stream(7));
    }));
    let returned = store.stream(7);
    assert_eq!(drops.load(Ordering::SeqCst), 1, "the unused writer must actually be destroyed");
    assert!(Arc::ptr_eq(&returned, winner.lock().unwrap().as_ref().unwrap()));
    drop(before_reset);
    drop(drop_reset);
    let (counters, flush) = {
        let handles = store.streams.handles.read().unwrap();
        assert_eq!(handles.len(), 2);
        let handle = &handles[&7];
        assert!(Arc::ptr_eq(&returned, &handle.writer));
        (handle.counters.clone(), handle.flush.clone())
    };
    {
        let inner = returned.lock().unwrap();
        assert!(Arc::ptr_eq(&counters, &inner.counters));
        assert!(Arc::ptr_eq(&flush, &inner.flush));
    }
    assert_eq!(append(&store, 7, 2), 2);
    assert_eq!(store.aggregate_stats().writes, 3);
    assert_eq!(stamps(&store, 7), [1, 2]);
    assert_eq!(stamps(&store, 11), [50]);
    drop(returned);
    drop(winner.lock().unwrap().take());
    drop(winner);
    drop(store);
    let reopened = LocalIndexLogStore::new(root.path());
    assert_eq!(stamps(&reopened, 7), [1, 2]);
    assert_eq!(stamps(&reopened, 11), [50]);
}

#[test]
fn a_panicking_constructor_does_not_poison_the_registry() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(root.path());
    let reset = before(Box::new(|_, _| panic!("injected constructor unwind")));
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| store.stream(7)));
    assert!(failed.is_err());
    drop(reset);
    assert!(store.streams.handles.try_write().is_ok());
    assert_eq!(append(&store, 7, 1), 1);
    assert_eq!(append(&store, 42, 2), 1);
    assert_eq!(stamps(&store, 7), [1]);
    assert_eq!(stamps(&store, 42), [2]);
}

#[test]
fn a_warm_stream_lookup_does_not_construct_a_candidate() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(root.path());
    let first = store.stream(7);
    let reset = before(Box::new(|_, _| panic!("warm lookup entered construction")));
    let again = store.stream(7);
    assert!(Arc::ptr_eq(&first, &again));
    drop(reset);
    assert_eq!(append(&store, 7, 1), 1);
    assert_eq!(stamps(&store, 7), [1]);
}
