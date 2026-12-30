// SPDX-License-Identifier: Apache-2.0

use super::*;

thread_local! {
    static AFTER_DISPATCH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const {
        std::cell::RefCell::new(None)
    };
    static REQUEST_TRACE: std::cell::RefCell<Option<Vec<(usize, ShardId, u64)>>> = const {
        std::cell::RefCell::new(None)
    };
}

pub(crate) fn note_request_for_test(store: &LocalWriteAheadLogStore, shard: ShardId, sequence: u64) {
    REQUEST_TRACE.with(|trace| {
        if let Some(rows) = trace.borrow_mut().as_mut() {
            rows.push((Arc::as_ptr(&store.inner) as usize, shard, sequence));
        }
    });
}

fn request_sequences(store: &LocalWriteAheadLogStore) -> Vec<u64> {
    let owner = Arc::as_ptr(&store.inner) as usize;
    REQUEST_TRACE.with(|trace| trace.borrow().as_ref().unwrap().iter()
        .filter_map(|(id, shard, sequence)| (*id == owner && *shard == 1).then_some(*sequence)).collect())
}

fn with_request_trace(run: impl FnOnce()) {
    struct Reset(Option<Vec<(usize, ShardId, u64)>>);
    impl Drop for Reset {
        fn drop(&mut self) { REQUEST_TRACE.with(|trace| *trace.borrow_mut() = self.0.take()); }
    }
    let old = REQUEST_TRACE.with(|trace| trace.replace(Some(Vec::new())));
    let _reset = Reset(old);
    assert!(_reset.0.is_none(), "nested request trace");
    run();
}

pub(crate) fn after_dump_dispatch_for_test() {
    let hook = AFTER_DISPATCH.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook { hook(); }
}

fn with_after_dispatch(hook: impl FnOnce() + 'static, run: impl FnOnce()) {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) { AFTER_DISPATCH.with(|slot| { slot.borrow_mut().take(); }); }
    }
    let _clear = Clear;
    AFTER_DISPATCH.with(|slot| {
        assert!(slot.borrow().is_none(), "nested dispatch hook");
        *slot.borrow_mut() = Some(Box::new(hook));
    });
    run();
    assert!(AFTER_DISPATCH.with(|slot| slot.borrow().is_none()), "dispatch hook was not reached");
}

fn command(key: &str) -> Command {
    Command::StringSet { key: key.into(), value: vec![7; 64] }
}

fn wait_for_durable(store: &LocalWriteAheadLogStore, sequence: u64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while store.durable_sequence_for_test(1) < sequence {
        assert!(std::time::Instant::now() < deadline,
            "the requested prefix did not complete before the other recipient returned");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[test]
fn a_commit_request_does_not_create_an_owner_or_schedule_a_durable_prefix() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    assert!(!store.request_commit_barrier(1, 0));
    assert!(!store.request_commit_barrier(1, 1));
    assert!(store.existing_shard_writer(1).is_none());
    assert!(!store.background_flush_started_for_test());
    let record = store.append_with_sync(1, command("durable"), true).unwrap();
    store.commit_barrier(1, record.sequence).unwrap();
    assert!(!store.request_commit_barrier(1, record.sequence));
}

#[test]
fn both_wal_commit_policies_preserve_a_real_served_root_takeover() {
    use crate::served_storage::{create_dir_all, serve_root_from_object_store_batched,
        stop_serving_root, ServedRootOwnershipLost};

    struct StopRoots([std::path::PathBuf; 2]);
    impl Drop for StopRoots {
        fn drop(&mut self) {
            for root in &self.0 {
                stop_serving_root(root);
            }
        }
    }

    struct ClearSyncHook;
    impl Drop for ClearSyncHook {
        fn drop(&mut self) {
            BEFORE_GROUP_COMMIT_SYNC.with(|slot| { slot.borrow_mut().take(); });
        }
    }

    for buffered in [false, true] {
        with_group_write_config_for_test(buffered, 512 << 10, || {
            let dir = tempfile::tempdir().unwrap();
            let old_root = dir.path().join("old");
            let new_root = dir.path().join("new");
            let backend = crate::served_storage::tests::matrixobject();
            let _roots = StopRoots([old_root.clone(), new_root.clone()]);
            serve_root_from_object_store_batched(&old_root, backend.clone(), "wal/").unwrap();
            let store = LocalWriteAheadLogStore::new(old_root.clone());
            store.disable_background_flush_for_test();
            let durable = store.append_with_sync(1, command("already durable"), true).unwrap();
            let pending = store.append_with_sync(1, command("must not certify"), false).unwrap();
            assert!(pending.sequence > durable.sequence);
            assert_eq!(store.durable_sequence_for_test(1), durable.sequence);
            let target = new_root.clone();
            let _reset = ClearSyncHook;
            BEFORE_GROUP_COMMIT_SYNC.with(|slot| {
                assert!(slot.borrow().is_none());
                *slot.borrow_mut() = Some(Box::new(move || {
                    serve_root_from_object_store_batched(&target, backend, "wal/").unwrap();
                    let cause = create_dir_all(old_root.join("obsolete-writer")).unwrap_err();
                    assert!(matches!(
                        cause.get_ref().and_then(|error| error.downcast_ref::<ServedRootOwnershipLost>()),
                        Some(ServedRootOwnershipLost::DirectoryCas(_))
                    ));
                }));
            });
            let error = store.commit_barrier(1, pending.sequence).unwrap_err();
            assert!(BEFORE_GROUP_COMMIT_SYNC.with(|slot| slot.borrow().is_none()));
            let WriteAheadLogError::Io(error) = error else {
                panic!("buffered={buffered}: the commit barrier did not preserve the I/O error");
            };
            assert!(matches!(
                error.get_ref().and_then(|cause| cause.downcast_ref::<ServedRootOwnershipLost>()),
                Some(ServedRootOwnershipLost::PreviouslyObserved)
            ), "buffered={buffered}: {error}");
            assert_eq!(store.durable_sequence_for_test(1), durable.sequence);
            drop(store);
            let reopened = LocalWriteAheadLogStore::new(new_root);
            let (records, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
            assert!(!truncated);
            let (_, first) = records.first().expect("the acknowledged prefix must reopen");
            assert_eq!(first.sequence, durable.sequence);
            assert_eq!(first.command, Some(command("already durable")));
        });
    }
}

#[test]
fn a_commit_request_does_not_wait_for_a_busy_coordinator() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    store.disable_background_flush_for_test();
    let record = store.append_with_sync(1, command("busy"), false).unwrap();
    let writer = store.shard_writer(1);
    let held = writer.coordinator.state.lock().unwrap();
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let requesting = store.clone();
        let task = scope.spawn(move || {
            done.send(requesting.request_commit_barrier(1, record.sequence)).unwrap();
        });
        let outcome = finished.recv_timeout(std::time::Duration::from_secs(3));
        drop(held);
        task.join().unwrap();
        assert_eq!(outcome, Ok(true), "the request waited on the coordinator");
    });
    assert!(store.ready_contains_for_test(1));
    assert_eq!(store.durable_sequence_for_test(1), 0);
    store.commit_barrier(1, record.sequence).unwrap();
}

#[test]
fn a_requested_direct_prefix_completes_without_a_waiting_caller() {
    let root = tempfile::tempdir().unwrap();
    {
        let store = LocalWriteAheadLogStore::new(root.path());
        let record = store.append_with_sync(1, command("written"), false).unwrap();
        assert!(store.durable_sequence_for_test(1) < record.sequence);
        assert!(!store.background_flush_started_for_test());
        assert!(store.request_commit_barrier(1, record.sequence));
        wait_for_durable(&store, record.sequence);
        store.commit_barrier(1, record.sequence).unwrap();
    }
    let reopened = LocalWriteAheadLogStore::new(root.path());
    let (records, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1.command, Some(command("written")));
}

#[test]
fn a_request_is_not_a_receipt_and_the_join_still_drives_a_stopped_flusher() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    store.disable_background_flush_for_test();
    let record = store.append_with_sync(1, command("fallback"), false).unwrap();
    assert!(store.request_commit_barrier(1, record.sequence));
    assert!(!store.background_flush_started_for_test());
    assert!(store.durable_sequence_for_test(1) < record.sequence);
    store.commit_barrier(1, record.sequence).unwrap();
    assert!(store.durable_sequence_for_test(1) >= record.sequence);
}

#[test]
fn a_dump_requests_its_log_before_the_page_barrier_returns() {
    use crate::control::{Config, SetConfigRequest};
    use crate::types::ExecuteRequest;
    let root = tempfile::tempdir().unwrap();
    let engine = Arc::new(crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    ));
    engine.load_shard(1);
    let store = engine.write_ahead_log_store();
    store.disable_background_flush_for_test();
    assert!(engine.execute_durable(ExecuteRequest { shard_id: 1, command: command("physical") }).status.ok);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    assert!(engine.execute(ExecuteRequest { shard_id: 1, command: command("resident") }).status.ok);
    let anchor = store.stats_without_rescan(1).last_sequence;
    assert!(anchor > 0);
    assert!(store.durable_sequence_for_test(1) < anchor);
    assert!(!store.background_flush_started_for_test());
    store.inner.background_flush_disabled.store(false, AtomicOrdering::Relaxed);
    let observed = Arc::new(AtomicBool::new(false));
    let reached = observed.clone();
    let waiting = store.clone();
    let serving = engine.clone();
    with_after_dispatch(move || {
        wait_for_durable(&waiting, anchor);
        let (done, finished) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let response = serving.execute_durable(ExecuteRequest { shard_id: 1,
                command: command("after-capture") });
            let _ = done.send(response.status);
        });
        let result = finished.recv_timeout(std::time::Duration::from_secs(3));
        assert!(result.expect("the selected writer stalled during dispatch").ok);
        writer.join().unwrap();
        reached.store(true, AtomicOrdering::Release);
    }, || {
        engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    });
    assert!(observed.load(AtomicOrdering::Acquire));
    drop(engine);
    drop(store);
    let reopened = crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    reopened.load_shard(1);
    for key in ["physical", "resident", "after-capture"] {
        let read = reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: key.into() } });
        assert!(read.status.ok);
        assert_eq!(read.response, crate::types::CommandResponse::Bytes { value: Some(vec![7; 64]) });
    }
}

#[test]
fn a_dump_requests_its_log_before_preparing_container_pages() {
    use crate::control::{Config, SetConfigRequest};
    use crate::types::{CommandResponse, ExecuteRequest};
    let root = tempfile::tempdir().unwrap();
    let engine = Arc::new(crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    ));
    engine.load_shard(1);
    let store = engine.write_ahead_log_store();
    store.disable_background_flush_for_test();
    assert!(engine.set_config(SetConfigRequest {
        shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    assert!(engine.execute(ExecuteRequest { shard_id: 1, command: Command::HashSet {
        key: "container".into(), field: "field".into(), value: vec![9; 64],
    }}).status.ok);
    assert!(engine.wal_resident_block_count(1) > 0, "the fixture must prepare a resident container");
    let anchor = store.stats_without_rescan(1).last_sequence;
    let page_bytes = engine.block_store().stats().bytes_written;
    assert!(store.durable_sequence_for_test(1) < anchor);
    store.inner.background_flush_disabled.store(false, AtomicOrdering::Relaxed);
    let waiting = store.clone();
    let serving = engine.clone();
    with_after_dispatch(move || {
        wait_for_durable(&waiting, anchor);
        assert_eq!(serving.block_store().stats().bytes_written, page_bytes,
            "page preparation ran before the log dispatch");
        let (done, finished) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let response = serving.execute_durable(ExecuteRequest {
                shard_id: 1, command: command("concurrent"),
            });
            let _ = done.send(response.status);
        });
        assert!(finished.recv_timeout(std::time::Duration::from_secs(3))
            .expect("the owner writer remained locked during dispatch").ok);
        writer.join().unwrap();
    }, || {
        engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    });
    assert_eq!(engine.wal_resident_block_count(1), 0, "the container pages were not materialized");
    assert!(engine.block_store().stats().bytes_written > page_bytes);
    drop(engine);
    drop(store);
    let reopened = crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    reopened.load_shard(1);
    let hash = reopened.execute(ExecuteRequest { shard_id: 1,
        command: Command::HashGet { key: "container".into(), field: "field".into() } });
    assert!(hash.status.ok);
    assert_eq!(hash.response, CommandResponse::Bytes { value: Some(vec![9; 64]) });
    let peer = reopened.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "concurrent".into() } });
    assert!(peer.status.ok);
    assert_eq!(peer.response, CommandResponse::Bytes { value: Some(vec![7; 64]) });
}

#[test]
fn a_real_log_open_failure_after_page_sync_cannot_publish_the_dump() {
    use crate::control::{Config, SetConfigRequest};
    use crate::types::ExecuteRequest;

    struct ParkedFile { path: std::path::PathBuf, parked: std::path::PathBuf }
    impl ParkedFile {
        fn new(path: std::path::PathBuf) -> Self {
            assert!(path.is_file());
            let parked = path.with_extension("dispatch-held");
            assert!(!parked.exists());
            let guard = Self { path, parked };
            std::fs::rename(&guard.path, &guard.parked).unwrap();
            std::fs::create_dir(&guard.path).unwrap();
            guard
        }
        fn restore(self) {
            std::fs::remove_dir(&self.path).unwrap();
            std::fs::rename(&self.parked, &self.path).unwrap();
        }
    }
    impl Drop for ParkedFile {
        fn drop(&mut self) {
            if self.parked.exists() {
                let _ = std::fs::remove_dir(&self.path);
                let _ = std::fs::rename(&self.parked, &self.path);
            }
        }
    }

    let root = tempfile::tempdir().unwrap();
    let engine = crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    engine.load_shard(1);
    let store = engine.write_ahead_log_store();
    store.disable_background_flush_for_test();
    assert!(engine.execute_durable(ExecuteRequest { shard_id: 1, command: command("physical") }).status.ok);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    assert!(engine.execute(ExecuteRequest { shard_id: 1, command: command("resident") }).status.ok);
    let anchor = store.stats_without_rescan(1).last_sequence;
    let pending = store.undumped_len_since_dump(1);
    assert!(anchor > 0 && pending > 0);
    assert!(store.durable_sequence_for_test(1) < anchor);
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    let before_dump = recorded_dump_state(&engine);
    assert_eq!(before_dump.2, 0);
    let writer = store.existing_shard_writer(1).unwrap();
    let path = {
        let mut inner = writer.lock_inner_raw();
        active_wal_path(&mut inner, 1).as_ref().clone()
    };
    assert!(path.starts_with(root.path()));
    let parked = std::rc::Rc::new(std::cell::RefCell::new(None));
    let observed = parked.clone();
    let result = engine.block_store().with_after_next_sync_for_test(move || {
        *observed.borrow_mut() = Some(ParkedFile::new(path));
    }, || engine.create_bucket_dump_manifest_and_clear(1, [], true));
    parked.borrow_mut().take().expect("the real page sync did not complete").restore();
    let error = result.unwrap_err();
    assert_eq!(error.code, "slot_dump_failed");
    assert!(format!("{error:?}").contains("wal barrier failed before dump publication"), "{error:?}");
    assert!(store.durable_sequence_for_test(1) < anchor);
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    assert_eq!(store.undumped_len_since_dump(1), pending);
    assert_eq!(recorded_dump_state(&engine), before_dump);
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    assert!(manifest.wal_sequence >= anchor && manifest.index_log_sequence > 0);
    let completed = recorded_dump_state(&engine);
    assert!(completed.0 > before_dump.0 && completed.2 > before_dump.2);
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    drop(writer);
    drop(engine);
    drop(store);
    let reopened = crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    reopened.load_shard(1);
    for key in ["physical", "resident"] {
        let read = reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: key.into() } });
        assert!(read.status.ok);
        assert_eq!(read.response, crate::types::CommandResponse::Bytes { value: Some(vec![7; 64]) });
    }
}

#[test]
fn a_page_cursor_failure_after_log_completion_cannot_publish_the_dump() {
    check_page_cursor_failure(false);
}

#[test]
fn a_page_cursor_failure_still_waits_for_the_captured_log() {
    check_page_cursor_failure(true);
}

fn check_page_cursor_failure(hold_log_pending: bool) {
    use crate::control::{Config, SetConfigRequest};
    use crate::types::ExecuteRequest;

    struct ParkedDirectory { path: std::path::PathBuf, parked: std::path::PathBuf }
    impl ParkedDirectory {
        fn new(path: std::path::PathBuf) -> Self {
            assert!(path.is_dir());
            let parked = path.with_extension("dispatch-held");
            assert!(!parked.exists());
            let guard = Self { path, parked };
            std::fs::rename(&guard.path, &guard.parked).unwrap();
            std::fs::write(&guard.path, b"unavailable page namespace").unwrap();
            guard
        }
        fn restore(self) {
            std::fs::remove_file(&self.path).unwrap();
            std::fs::rename(&self.parked, &self.path).unwrap();
        }
    }
    impl Drop for ParkedDirectory {
        fn drop(&mut self) {
            if self.parked.exists() {
                let _ = std::fs::remove_file(&self.path);
                let _ = std::fs::rename(&self.parked, &self.path);
            }
        }
    }

    let root = tempfile::tempdir().unwrap();
    let block_root = root.path().join("blocks");
    let engine = crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), block_root.clone(), root.path().join("indexes"),
    );
    engine.load_shard(1);
    let store = engine.write_ahead_log_store();
    store.disable_background_flush_for_test();
    assert!(engine.execute_durable(ExecuteRequest { shard_id: 1, command: command("physical") }).status.ok);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    assert!(engine.execute(ExecuteRequest { shard_id: 1, command: command("resident") }).status.ok);
    let anchor = store.stats_without_rescan(1).last_sequence;
    let pending = store.undumped_len_since_dump(1);
    assert!(anchor > 0 && pending > 0);
    assert!(store.durable_sequence_for_test(1) < anchor);
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    let before_dump = recorded_dump_state(&engine);
    assert_eq!(before_dump.2, 0);
    if !hold_log_pending {
        store.inner.background_flush_disabled.store(false, AtomicOrdering::Relaxed);
    }
    let waiting = store.clone();
    let pages = engine.block_store().clone();
    let late = std::rc::Rc::new(std::cell::RefCell::new(None));
    let captured_late = late.clone();
    let parked = std::rc::Rc::new(std::cell::RefCell::new(None));
    let captured_fault = parked.clone();
    let mut result = None;
    engine.block_store().with_during_next_sync_for_test(move || {
        *captured_fault.borrow_mut() = Some(ParkedDirectory::new(block_root));
    }, || {
        with_after_dispatch(move || {
            if hold_log_pending {
                assert!(waiting.durable_sequence_for_test(1) < anchor);
            } else {
                wait_for_durable(&waiting, anchor);
            }
            let address = pages.append_block_of_object_for_shard(
                1, b"accepted after capture", None, None, 0).unwrap();
            assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
            *captured_late.borrow_mut() = Some(address);
        }, || {
            result = Some(engine.create_bucket_dump_manifest_and_clear(1, [], true));
        });
    });
    parked.borrow_mut().take().expect("no dirty slab reached the actual barrier fsync").restore();
    let error = result.unwrap().unwrap_err();
    assert_eq!(error.code, "slot_dump_failed");
    assert!(format!("{error:?}").contains("block durability barrier failed before dump publication"), "{error:?}");
    assert!(store.durable_sequence_for_test(1) >= anchor);
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    assert_eq!(store.undumped_len_since_dump(1), pending);
    assert_eq!(recorded_dump_state(&engine), before_dump);
    let late = late.borrow_mut().take().expect("the selected physical writer was not made dirty");
    let manifest = engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
    assert!(manifest.wal_sequence >= anchor && manifest.index_log_sequence > 0);
    let completed = recorded_dump_state(&engine);
    assert!(completed.0 > before_dump.0 && completed.2 > before_dump.2);
    assert!(engine.list_bucket_dump_manifests(1).is_empty());
    drop(engine);
    drop(store);
    let reopened = crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    reopened.load_shard(1);
    assert_eq!(reopened.block_store().read(&late).unwrap(), b"accepted after capture");
    for key in ["physical", "resident"] {
        let read = reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: key.into() } });
        assert!(read.status.ok);
        assert_eq!(read.response, crate::types::CommandResponse::Bytes { value: Some(vec![7; 64]) });
    }
}

fn recorded_dump_state(engine: &crate::engine::TemporalEngine) -> (u64, Option<(u64, u64)>, usize) {
    let log = engine.index_log_store();
    let mut buckets = 0;
    log.for_each_bucket_dump_record(1, |_| buckets += 1).unwrap();
    (log.stats_without_rescan(1).last_sequence, log.dumped_wal_sequence(1).unwrap(), buckets)
}

#[test]
fn a_dump_requests_its_newer_captured_cut_before_waiting_on_pages() {
    use crate::control::{Config, SetConfigRequest};
    use crate::types::{CommandResponse, ExecuteRequest};
    let root = tempfile::tempdir().unwrap();
    let engine = Arc::new(crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    ));
    engine.load_shard(1);
    let store = engine.write_ahead_log_store();
    store.disable_background_flush_for_test();
    assert!(engine.execute_durable(ExecuteRequest { shard_id: 1, command: command("physical") }).status.ok);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
    assert!(engine.execute(ExecuteRequest { shard_id: 1, command: command("early") }).status.ok);
    let early = store.stats_without_rescan(1).last_sequence;
    assert!(store.durable_sequence_for_test(1) < early);
    let late = std::rc::Rc::new(std::cell::Cell::new(0));
    let prepared_late = late.clone();
    let observed_late = late.clone();
    let observed = std::rc::Rc::new(std::cell::Cell::new(false));
    let reached = observed.clone();
    let serving = engine.clone();
    let initial_store = store.clone();
    let final_store = store.clone();
    let pages = engine.block_store().clone();
    let mut result = None;
    with_request_trace(|| {
        engine.block_store().with_during_next_sync_for_test(move || {
            let captured = observed_late.get();
            assert!(captured > early, "no accepted write advanced the captured cut");
            assert_eq!(request_sequences(&final_store), vec![early, captured],
                "the page recipient waited before the captured WAL cut was requested");
            assert!(final_store.durable_sequence_for_test(1) < captured,
                "the stopped-flusher fixture must distinguish a request from a receipt");
            reached.set(true);
        }, || {
            with_after_dispatch(move || {
                assert_eq!(request_sequences(&initial_store), vec![early]);
                initial_store.commit_barrier(1, early).unwrap();
                assert!(serving.execute(ExecuteRequest { shard_id: 1, command: command("late") }).status.ok);
                let captured = initial_store.stats_without_rescan(1).last_sequence;
                assert!(captured > early);
                assert!(initial_store.durable_sequence_for_test(1) < captured);
                prepared_late.set(captured);
                pages.append_block_of_object_for_shard(1, b"dirty page recipient", None, None, 0).unwrap();
            }, || {
                result = Some(engine.create_bucket_dump_manifest_and_clear(1, [], true));
            });
        });
    });
    assert!(observed.get(), "the actual dirty page recipient was not reached");
    let manifest = result.unwrap().unwrap();
    assert_eq!(manifest.wal_sequence, late.get());
    assert!(store.durable_sequence_for_test(1) >= late.get(), "the final join was omitted");
    assert!(!store.background_flush_started_for_test());
    drop(engine);
    drop(store);
    let reopened = crate::engine::TemporalEngine::with_local_dirs(
        16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    reopened.load_shard(1);
    for key in ["physical", "early", "late"] {
        let read = reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: key.into() } });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![7; 64]) });
    }
}
