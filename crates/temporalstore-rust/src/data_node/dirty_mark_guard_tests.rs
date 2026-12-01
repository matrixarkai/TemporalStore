// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A successful write takes no per-key dirty-set lock on the data node.
//!
//! The engine files the written routing bucket dirty; the data node keeps nothing of its own.
//! These two tests pin that: the first drives a real StringSet through the runtime's execute
//! path and requires that no per-key dirty mark was made; the second sets the plant, which puts
//! the removed mark back on that same path, and requires the counter to move -- so the first
//! test is shown able to fail.

use super::*;

fn runtime_with_one_shard() -> DataNodeRuntime {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions {
            worker_threads: 0,
            max_queue_depth: 4,
            max_background_queue_depth: 2,
        },
    )
}

/// Run one StringSet through `DataNodeRuntime::execute` and return how many per-key dirty marks
/// it made on this thread.
fn dirty_marks_for_one_string_set(planted: bool) -> usize {
    let runtime = runtime_with_one_shard();
    WRITE_MARKS_A_DIRTY_SET_FOR_PLANT.with(|plant| plant.set(planted));
    DIRTY_MARKS.with(|marks| marks.set(0));
    let response = runtime.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: "guarded".to_string(),
            value: b"value".to_vec(),
        },
    });
    let marks = DIRTY_MARKS.with(|marks| marks.replace(0));
    WRITE_MARKS_A_DIRTY_SET_FOR_PLANT.with(|plant| plant.set(false));
    // The write must have succeeded, or "no mark" would be read off a path that never ran.
    assert!(response.status.ok, "CONTROL: the StringSet failed: {response:?}");
    // And the engine must have filed it: that is the dirty state that replaced the per-key set.
    assert!(
        runtime.engine().dirty_bucket_count(1) > 0,
        "CONTROL: the write left no dirty bucket in the engine"
    );
    assert_eq!(runtime.dirty_shards(), vec![1]);
    marks
}

#[test]
fn a_write_takes_no_dirty_set_lock() {
    assert_eq!(
        dirty_marks_for_one_string_set(false),
        0,
        "a successful write made a per-key dirty mark; the data node keeps no per-key dirty set"
    );
}

#[test]
fn a_write_planted_to_mark_a_dirty_set_counts_a_mark() {
    assert_eq!(
        dirty_marks_for_one_string_set(true),
        1,
        "PLANT: with the per-key mark put back on the write path the counter must move, or \
         a_write_takes_no_dirty_set_lock could not fail"
    );
}
