// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHAT MAINTENANCE READS ABOUT A SHARD IS PUBLISHED BY ITS WRITES, AND READ WITHOUT ITS GUARD.
//!
//! The dirty bucket count, the bucket index's resident bytes and the oldest dirty claim are copied
//! into atomics by every write path just before the guard is released. At each state of a dump
//! cycle -- written, a capped dump, writes after it, a full dump -- the published figures must
//! equal what the shard says when read under its guard, and the oldest claim must be the front of
//! the dirty order, which must equal what a walk of the flags derives.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;

fn async_engine(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(SHARD);
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: SHARD,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok
    );
    engine
}

fn write(engine: &TemporalEngine, range: std::ops::Range<usize>, generation: usize) {
    for index in range {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet {
                key: format!("gauge-{index:05}"),
                value: format!("value-{index}-{generation}").repeat(5).into_bytes(),
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn cycle(engine: &TemporalEngine, cap: usize) {
    let request: StorageManagerCycleRequest = serde_json::from_str(&format!(
        r#"{{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0,"max_dump_buckets_per_round":{cap}}}"#
    ))
    .expect("the cycle request parses");
    engine.run_storage_manager_cycle(request);
}

fn check(engine: &TemporalEngine, state: &str) -> u64 {
    let (dirty, resident, oldest, maintained, derived) = engine.shards.with_state(SHARD, |shard| {
        let shard = shard.expect("shard loaded");
        let map = &shard.bucket_index.bucket_map;
        let (maintained, derived) = map.dirty_by_claim_maintained_and_derived();
        (
            map.iter().filter(|(_bucket, node)| node.dirty()).count() as u64,
            crate::engine::storage_bucket_internals::bucket_index_resident_bytes(shard),
            derived.first().map(|(claim, _bucket)| *claim),
            maintained,
            derived,
        )
    });
    println!(
        "  {state}: dirty {dirty} (gauge {}), oldest {oldest:?} (gauge {:?}), resident {resident} (gauge {})",
        engine.dirty_bucket_count(SHARD),
        engine.oldest_dirty_claim(SHARD),
        engine.bucket_index_resident_bytes_gauge(SHARD)
    );
    assert_eq!(maintained, derived, "{state}: the dirty order disagrees with the flags");
    assert_eq!(engine.dirty_bucket_count(SHARD), dirty, "{state}: the published dirty count");
    assert_eq!(engine.oldest_dirty_claim(SHARD), oldest.filter(|claim| *claim > 0), "{state}: the published oldest claim");
    assert_eq!(engine.bucket_index_resident_bytes_gauge(SHARD), resident, "{state}: the published resident bytes");
    dirty
}

#[test]
fn the_shard_gauges_equal_the_shard_at_every_state_of_a_dump_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let engine = async_engine(dir.path());
    write(&engine, 0..600, 0);
    let written = check(&engine, "written, nothing dumped");
    // CONTROL: the figures are not all zero, so equality is not two empty readings.
    assert!(written > 0 && engine.oldest_dirty_claim(SHARD).is_some(), "the fixture left nothing dirty");
    cycle(&engine, 64);
    let capped = check(&engine, "after a capped dump");
    assert!(capped < written, "the capped dump cleaned nothing: {written} -> {capped}");
    write(&engine, 0..60, 1);
    check(&engine, "writes after the capped dump");
    cycle(&engine, 1_000_000);
    let full = check(&engine, "after a full dump");
    assert_eq!(full, 0, "a full dump left {full} buckets dirty");
    assert_eq!(engine.oldest_dirty_claim(SHARD), None, "no bucket is dirty, yet a claim is published");
}

/// NO SHARD STATE IS WRITTEN PAST THE GAUGES. The shard lock's writers publish the gauges as they
/// release; a write through the raw shard handle or the registry skips that, and every counter gate
/// then reads a stale figure until some unrelated write republishes it. Two such writers (the
/// bounded materialize pass and the dump-completion clear) hid a dirty bucket with no log claim from
/// the write-ahead-log slot. This scan lists every raw writer in production source and holds it to
/// an allow-list of writers that change no bucket state, so a new raw writer fails here by name.
///
/// The scan walks the source tree, not a fixed file list, so a raw writer in a new file is seen; it
/// drops comments and whitespace, so prose cannot trip it and a fluent multi-line call cannot hide;
/// and it counts the writers inside the lock itself, so a matcher that stopped matching cannot read
/// as a clean pass. Planted fault: the materialize pass writing through `handle.with_write` again
/// makes the second writer in its file, and the allow-list refuses it.
#[test]
fn every_shard_state_writer_outside_the_lock_is_on_the_allow_list() {
    const RAW_WRITERS: [&str; 3] = [".with_write(", ".with_shard_mut(", ".with_all_shards_mut("];
    // The lock, whose writers publish, and the registry primitive under it.
    const PRIMITIVES: [&str; 2] = ["engine/shard_guard.rs", "engine/shard_state_registry.rs"];
    // Raw writers that change no bucket state, so there is nothing for the gauges to publish.
    const ALLOWED: [(&str, usize, &str); 1] = [(
        "engine/engine_lifecycle.rs",
        1,
        "the unload close reserves the shard and retires it; it files and clears no bucket",
    )];
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut pending = vec![root.clone()];
    let (mut scanned, mut in_the_lock) = (0usize, 0usize);
    let mut found = std::collections::BTreeMap::<String, usize>::new();
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).expect("read a source directory") {
            let path = entry.expect("a source entry").path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name != "tests") {
                    pending.push(path);
                }
                continue;
            }
            let name = path.strip_prefix(&root).unwrap().to_string_lossy().replace('\', "/");
            if !name.ends_with(".rs") || name.ends_with("tests.rs") {
                continue;
            }
            let source = std::fs::read_to_string(&path).expect("read a source file");
            let code: String = source
                .lines()
                .map(|line| line.split("//").next().unwrap_or(""))
                .collect::<Vec<_>>()
                .join("
");
            let squashed: String = code.split_whitespace().collect();
            let writers: usize = RAW_WRITERS.iter().map(|writer| squashed.matches(writer).count()).sum();
            scanned += 1;
            if PRIMITIVES.contains(&name.as_str()) {
                in_the_lock += writers;
            } else if writers > 0 {
                found.insert(name, writers);
            }
        }
    }
    assert!(scanned > 200, "the scan read only {scanned} source files; it stopped walking the tree");
    assert!(in_the_lock >= 5, "the scan saw {in_the_lock} writers in the lock itself; it stopped matching");
    let allowed: std::collections::BTreeMap<String, usize> =
        ALLOWED.iter().map(|(file, count, _why)| (file.to_string(), *count)).collect();
    assert_eq!(
        found, allowed,
        "a shard state writer bypasses the gauge publish: write through ShardsLock          (with_state_mut / with_handle_state_mut), or, if it changes no bucket state, allow-list it with why"
    );
}
