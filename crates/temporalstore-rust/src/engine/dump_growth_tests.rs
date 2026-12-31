// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

type Hook = Box<dyn FnOnce() -> Result<(), Status>>;
thread_local! {
    static AFTER_CAPTURE: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn after_capture() -> Result<(), Status> {
    let hook = AFTER_CAPTURE.with(|slot| slot.borrow_mut().take());
    match hook {
        Some(hook) => hook(),
        None => Ok(()),
    }
}

struct HookGuard;
impl Drop for HookGuard {
    fn drop(&mut self) {
        AFTER_CAPTURE.with(|slot| {
            slot.borrow_mut().take();
        });
    }
}

fn arm(hook: impl FnOnce() -> Result<(), Status> + 'static) -> HookGuard {
    AFTER_CAPTURE.with(|slot| assert!(slot.replace(Some(Box::new(hook))).is_none()));
    HookGuard
}

fn engine_at(root: &std::path::Path, cache: &str) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        2048,
        root.join(cache),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(1);
    assert!(
        engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config {
                    version: 2,
                    async_storage: true,
                    ..Config::default()
                },
            })
            .ok
    );
    engine
}

fn execute(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let result = engine.execute(ExecuteRequest {
        shard_id: 1,
        command,
    });
    assert!(result.status.ok, "{:?}", result.status);
    result.response
}

#[test]
fn captured_dump_preserves_growth_after_its_image_and_recovers_every_tail_value() {
    for tail_count in [1, 128] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path(), "before");
        execute(
            &engine,
            Command::StringSet {
                key: "base".into(),
                value: vec![7; 64],
            },
        );
        execute(
            &engine,
            Command::FeatureAppend {
                key: "series".into(),
                points: vec![crate::types::FeaturePoint {
                    timestamp_ms: 1,
                    value: vec![1],
                }],
            },
        );
        execute(
            &engine,
            Command::ControlStateIncrement {
                key: "counter".into(),
                timestamp_ms: 1,
                amount: 7,
            },
        );
        let anchor = engine.wal_store.stats_without_rescan(1).last_sequence;
        assert!(anchor > 0);
        let appended = std::sync::Arc::new(std::sync::Mutex::new(None));
        let observed = appended.clone();
        let writer = engine.clone();
        let _hook = arm(move || {
            let before_bytes = writer.wal_store.undumped_len_since_dump(1);
            let before_objects = writer.wal_store.undumped_objects_since_dump(1);
            for n in 0..tail_count {
                execute(
                    &writer,
                    Command::StringSet {
                        key: format!("tail-{n:04}"),
                        value: vec![n as u8; 64],
                    },
                );
            }
            execute(
                &writer,
                Command::FeatureAppend {
                    key: "series".into(),
                    points: vec![crate::types::FeaturePoint {
                        timestamp_ms: 2,
                        value: vec![2],
                    }],
                },
            );
            execute(
                &writer,
                Command::ControlStateIncrement {
                    key: "counter".into(),
                    timestamp_ms: 2,
                    amount: 5,
                },
            );
            *observed.lock().unwrap() = Some((
                writer.wal_store.undumped_len_since_dump(1) - before_bytes,
                writer.wal_store.undumped_objects_since_dump(1) - before_objects,
            ));
            Ok(())
        });
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        let (tail_bytes, tail_objects) = appended.lock().unwrap().unwrap();
        assert!(tail_bytes > 0 && tail_objects > 0);
        assert_eq!(manifest.wal_sequence, anchor);
        let image = decode_index_bytes(&manifest.index_bytes).unwrap();
        assert!(!image.strings().contains_key("tail-0000"));
        assert_eq!(image.features()["series"].len(), 1);
        assert_eq!(engine.wal_store.undumped_len_since_dump(1), tail_bytes);
        assert_eq!(
            engine.wal_store.undumped_objects_since_dump(1),
            tail_objects
        );
        drop(engine);
        let restored = engine_at(dir.path(), "after");
        for n in 0..tail_count {
            assert_eq!(
                execute(
                    &restored,
                    Command::StringGet {
                        key: format!("tail-{n:04}")
                    }
                ),
                CommandResponse::Bytes {
                    value: Some(vec![n as u8; 64])
                }
            );
        }
        assert_eq!(
            execute(
                &restored,
                Command::FeatureQuery {
                    key: "series".into(),
                    start_ms: 0,
                    end_ms: 3,
                    count: None,
                }
            ),
            CommandResponse::FeaturePoints {
                points: vec![
                    crate::types::FeaturePoint {
                        timestamp_ms: 1,
                        value: vec![1]
                    },
                    crate::types::FeaturePoint {
                        timestamp_ms: 2,
                        value: vec![2]
                    },
                ]
            }
        );
        assert_eq!(
            execute(
                &restored,
                Command::ControlStateQuery {
                    with_detail: false,
                    key: "counter".into(),
                    start_ms: 0,
                    end_ms: 3,
                    aggregator: "sum".into(),
                    precision_ms: None,
                }
            ),
            CommandResponse::Integer { value: 12 }
        );
    }
}

#[test]
fn an_aborted_dump_capture_retires_no_growth() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache");
    execute(
        &engine,
        Command::StringSet {
            key: "owed".into(),
            value: vec![3; 64],
        },
    );
    let bytes = engine.wal_store.undumped_len_since_dump(1);
    let objects = engine.wal_store.undumped_objects_since_dump(1);
    assert!(bytes > 0 && objects > 0);
    let _hook = arm(|| {
        Err(Status::error(
            "capture_stopped",
            "injected pre-publication failure",
        ))
    });
    assert_eq!(
        engine.create_bucket_dump_manifest(1, []).unwrap_err().code,
        "capture_stopped"
    );
    assert_eq!(engine.wal_store.undumped_len_since_dump(1), bytes);
    assert_eq!(engine.wal_store.undumped_objects_since_dump(1), objects);
    assert!(latest_bucket_dump_manifest_at(&engine.index_dir, 1).is_none());
}

#[test]
fn a_superseded_dump_cannot_clear_the_newer_generations_tail() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache");
    execute(
        &engine,
        Command::StringSet {
            key: "base".into(),
            value: vec![1; 64],
        },
    );
    let tail = std::sync::Arc::new(std::sync::Mutex::new(None));
    let observed = tail.clone();
    // The image the inner dump returned: a dump stores no manifest to read back.
    let inner_image = std::sync::Arc::new(std::sync::Mutex::new(None));
    let kept_image = inner_image.clone();
    let writer = engine.clone();
    let _hook = arm(move || {
        execute(
            &writer,
            Command::StringSet {
                key: "middle".into(),
                value: vec![2; 64],
            },
        );
        let inner = writer.create_bucket_dump_manifest(1, [])?;
        *kept_image.lock().unwrap() = Some(inner.index_bytes.clone());
        assert_eq!(writer.wal_store.undumped_len_since_dump(1), 0);
        execute(
            &writer,
            Command::StringSet {
                key: "tail".into(),
                value: vec![3; 64],
            },
        );
        *observed.lock().unwrap() = Some((
            writer.wal_store.undumped_len_since_dump(1),
            writer.wal_store.undumped_objects_since_dump(1),
        ));
        Ok(())
    });
    assert_eq!(
        engine.create_bucket_dump_manifest(1, []).unwrap_err().code,
        "checkpoint_superseded"
    );
    let expected = tail.lock().unwrap().unwrap();
    assert!(expected.0 > 0 && expected.1 > 0);
    assert_eq!(engine.wal_store.undumped_len_since_dump(1), expected.0);
    assert_eq!(engine.wal_store.undumped_objects_since_dump(1), expected.1);
    let bytes = inner_image.lock().unwrap().take().expect("the inner dump returned no image");
    let image = decode_index_bytes(&bytes).unwrap();
    assert!(image.strings().contains_key("middle"));
    assert!(!image.strings().contains_key("tail"));
}

#[test]
fn a_frozen_bulk_image_does_not_retire_growth_it_never_captured() {
    if std::env::var_os("MATRIXARK_BULK_INGEST").as_deref() != Some(std::ffi::OsStr::new("1")) {
        let name = "engine::dump_growth_tests::a_frozen_bulk_image_does_not_retire_growth_it_never_captured";
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1"])
            .env("MATRIXARK_BULK_INGEST", "1")
            .output().unwrap();
        assert!(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{output:?}");
        return;
    }
    assert!(
        bulk_ingest_mode(),
        "this guard requires a fresh bulk-mode process"
    );
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), "cache");
    execute(
        &engine,
        Command::StringSet {
            key: "base".into(),
            value: vec![1; 64],
        },
    );
    engine.flush_shard_index(1);
    let first = engine.create_bucket_dump_manifest(1, []).unwrap();
    assert_eq!(engine.wal_store.undumped_len_since_dump(1), 0);
    execute(
        &engine,
        Command::StringSet {
            key: "tail".into(),
            value: vec![2; 64],
        },
    );
    let bytes = engine.wal_store.undumped_len_since_dump(1);
    let objects = engine.wal_store.undumped_objects_since_dump(1);
    assert!(bytes > 0 && objects > 0);
    assert!(engine.wal_store.stats_without_rescan(1).last_sequence > first.wal_sequence);
    let second = engine.create_bucket_dump_manifest(1, []).unwrap();
    assert_eq!(second.wal_sequence, first.wal_sequence);
    assert!(!decode_index_bytes(&second.index_bytes)
        .unwrap()
        .strings()
        .contains_key("tail"));
    assert_eq!(engine.wal_store.undumped_len_since_dump(1), bytes);
    assert_eq!(engine.wal_store.undumped_objects_since_dump(1), objects);
}

fn engine_with_queued_dump_claims(root: &std::path::Path) -> (TemporalEngine, String) {
    let engine = TemporalEngine::with_local_dirs(
        1 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
    );
    engine.load_shard(1);
    let key = "queued-dump-capture".to_string();
    for value in 1..=4 {
        let response = engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: key.clone(), value: vec![value; 64] },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    assert!(engine.index_log_store().queued_records_for_test(1) >= 4);
    assert!(engine.index_log_store().last_sequence_unflushed(1) > 0);
    (engine, key)
}

fn assert_queued_dump_reopens_exactly(root: &std::path::Path, key: &str) {
    let reopened = TemporalEngine::with_local_dirs(
        1 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
    );
    reopened.load_shard(1);
    let response = reopened.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: key.into() },
    });
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![4; 64]) });
}

#[test]
fn completing_dump_capture_keeps_queued_claims_until_the_final_index_append() {
    let _group = crate::index_log::group_write_in_test(true);
    let _flusher = crate::index_log::flusher_in_test(false);
    let _physical = value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let (engine, key) = engine_with_queued_dump_claims(root.path());
    let queued = engine.index_log_store().queued_records_for_test(1);
    let assigned = engine.index_log_store().last_sequence_unflushed(1);
    let bytes = engine.index_log_store().log_len_bytes_unflushed(1);
    let observed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = observed.clone();
    let copy = engine.clone();
    let _hook = arm(move || {
        assert_eq!(copy.index_log_store().queued_records_for_test(1), queued,
            "capture must not perform the command queue's Index writes");
        assert_eq!(copy.index_log_store().log_len_bytes_unflushed(1), bytes);
        seen.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    });
    let bucket = engine.routing_bucket_for_key(1, &key);
    let report = engine.create_bucket_dump_manifest_and_clear(1, [bucket], false).unwrap();
    assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(report.index_log_sequence, assigned);
    assert!(report.index_bytes.is_empty(), "this sequence is not an installable image bound");
    assert_eq!(engine.index_log_store().queued_records_for_test(1), 0);
    assert_eq!(engine.dirty_bucket_count(1), 0);
    let mut records = Vec::new();
    engine.index_log_store().for_each_bucket_dump_record(1, |record| records.push(record)).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].routing_bucket, bucket);
    assert_eq!(records[0].dumped_wal_sequence, report.wal_sequence);
    assert!(records[0].items.iter().any(|item| item.object_key.as_ref() == key));
    drop(engine);
    assert_queued_dump_reopens_exactly(root.path(), &key);
}

#[test]
fn exported_dump_keeps_the_flushed_index_bound_and_complete_image() {
    let _group = crate::index_log::group_write_in_test(true);
    let _flusher = crate::index_log::flusher_in_test(false);
    let _physical = value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let (engine, _) = engine_with_queued_dump_claims(root.path());
    let assigned = engine.index_log_store().last_sequence_unflushed(1);
    let observed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = observed.clone();
    let copy = engine.clone();
    let _hook = arm(move || {
        assert_eq!(copy.index_log_store().queued_records_for_test(1), 0,
            "an exported image retains its existing flushed bound");
        seen.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    });
    let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
    assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(manifest.index_log_sequence, assigned);
    assert!(!manifest.index_bytes.is_empty());
    engine.validate_bucket_dump_manifest(&manifest).unwrap();
}

#[test]
fn a_refused_final_index_append_keeps_pending_claims_and_dirty_state_for_retry() {
    use super::bucket_dump_manifest_methods::DUMP_RECORD_APPEND_FAILS_FOR_TEST;
    let _group = crate::index_log::group_write_in_test(true);
    let _flusher = crate::index_log::flusher_in_test(false);
    let _physical = value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let (engine, key) = engine_with_queued_dump_claims(root.path());
    let queued = engine.index_log_store().queued_records_for_test(1);
    let bytes = engine.index_log_store().log_len_bytes_unflushed(1);
    let bucket = engine.routing_bucket_for_key(1, &key);
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) { DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|flag| flag.set(self.0)); }
    }
    let fault = Restore(DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|flag| flag.replace(true)));
    let error = engine.create_bucket_dump_manifest_and_clear(1, [bucket], false).unwrap_err();
    drop(fault);
    assert_eq!(error.code, "slot_dump_failed");
    assert!(error.message.contains("bucket dump records could not be written"));
    assert_eq!(engine.index_log_store().queued_records_for_test(1), queued);
    assert_eq!(engine.index_log_store().log_len_bytes_unflushed(1), bytes);
    assert!(engine.dirty_bucket_count(1) > 0, "a failed append must not clear pending owners");
    let report = engine.create_bucket_dump_manifest_and_clear(1, [bucket], false).unwrap();
    assert!(report.index_bytes.is_empty());
    assert_eq!(engine.index_log_store().queued_records_for_test(1), 0);
    assert_eq!(engine.dirty_bucket_count(1), 0);
    drop(engine);
    assert_queued_dump_reopens_exactly(root.path(), &key);
}
