// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A LOG SEGMENT THAT A DUMP COVERS MUST BE UNLINKED, EVEN WHEN IT HOLDS VALUES NOBODY REWROTE.
//!
//! With the value kept only in its log record, a key written once and never again holds a
//! registration in the oldest segment, and the lowest registration is the log's retention floor.
//! The loop copied only a fixed count of those values out per dumping round (the bucket cap,
//! 200 by default), so a shard with more untouched keys than that never moved its floor off the
//! first segment: measured on a 100k-key server, 455 MB of log behind a segment from the run's first
//! minute, 75 minutes later.
//!
//! A dump now moves the log-resident values of exactly the buckets it captures, before capturing
//! them. Here most keys are written once and a small set is rewritten every round, so the dumps
//! advance while the untouched values sit in the first segment. After the rounds, that segment must be gone,
//! the retention floor must be past it, and every key must read back before and after a restart.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 600;
// A narrow routing range, so each bucket holds ~9 keys: a dump that moves its buckets' values moves
// many more values per round than the periodic pass's fixed count, which is what this test separates.
const LAST_BUCKET: u32 = 63;
const CAP: usize = 8;
const CHURN: usize = 3;
const ROUNDS: usize = 20;
// Small enough that the fill alone seals several segments.
const SEGMENT_BYTES: u64 = 8 * 1024;

fn key_at(item: usize) -> String {
    format!("segkey-{item:05}")
}

fn value_for(item: usize, generation: usize) -> Vec<u8> {
    format!("value-{item:05}-g{generation}-{}", "x".repeat(96)).into_bytes()
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "seg-once".to_string(),
        shard_uri: "local://seg-once/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

/// The sealed segments of shard 1, oldest first: `shard-1.wal.<number>.bin`.
fn sealed_segments(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<(u64, String)> = std::fs::read_dir(dir.join("indexes").join("wals"))
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                .filter_map(|name| {
                    let middle = name.strip_prefix("shard-1.wal.")?.strip_suffix(".bin")?;
                    let number = middle.parse::<u64>().ok()?;
                    Some((number, name))
                })
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names.into_iter().map(|(_, name)| name).collect()
}

fn missing(engine: &TemporalEngine, latest: &[usize]) -> Vec<usize> {
    engine.cache().invalidate_shard(1).unwrap();
    (0..KEYS)
        .filter(|item| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key_at(*item) },
            });
            !matches!(&response.response,
                CommandResponse::Bytes { value: Some(bytes) } if *bytes == value_for(*item, latest[*item]))
        })
        .collect()
}

#[test]
fn a_segment_of_untouched_values_is_unlinked_once_a_dump_covers_it() {
    let _on = crate::engine::value_once_in_test(true);
    crate::wal::set_wal_segment_bytes_for_test(Some(SEGMENT_BYTES));
    let dir = tempfile::tempdir().unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let write = |from: usize, to: usize, generation: usize| {
        for item in from..to {
            let response = runtime.inner.engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: key_at(item), value: value_for(item, generation) },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
    };
    // The bucket cap scaled to the fixture: the periodic pass moves this many values a round, the
    // dump this many buckets.
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        max_dump_buckets_per_round: CAP,
        ..StorageManagerOptions::default()
    };
    write(0, KEYS, 0);
    let mut latest = vec![0usize; KEYS];
    // NON-VACUITY: the values really are log-resident, and the fill really sealed segments.
    assert!(runtime.inner.engine.synthetic_address_count_for_test(1) > 0, "values are not log-resident");
    let first = sealed_segments(dir.path());
    assert!(first.len() >= 2, "the fill sealed {} segments; the fixture needs several", first.len());
    let oldest = first[0].clone();

    let mut first_dump: Option<String> = None;
    for round in 1..=ROUNDS {
        write(0, CHURN, round);
        for item in 0..CHURN {
            latest[item] = round;
        }
        runtime.run_storage_manager_once(1, options.clone());
        runtime.inner.engine.flush_shard_index(1);
        if first_dump.is_none() {
            first_dump = runtime.inner.engine.list_bucket_dump_manifests(1).into_iter()
                .min_by_key(|manifest| (manifest.index_log_sequence, manifest.created_unix_ms))
                .map(|manifest| manifest.manifest_id);
        }
        println!(
            "round {round}: resident {} floor {:?} dump {:?} segments {}",
            runtime.inner.engine.wal_resident_block_count(1),
            runtime.inner.engine.write_ahead_log_store().block_retention_floor(1),
            runtime.inner.engine.storage_dump_wal_sequence(1),
            sealed_segments(dir.path()).len(),
        );
    }
    // NON-VACUITY: the untouched keys outnumber what the periodic pass's fixed count moves in these
    // rounds, so only the dump moving its buckets' values can have cleared the first segment.
    assert!(KEYS - CHURN > ROUNDS * CAP);
    let after = sealed_segments(dir.path());
    assert!(
        !after.contains(&oldest),
        "the oldest segment {oldest} is still on disk after {ROUNDS} dumping rounds; {} sealed segments remain, \
         resident values {}, retention floor {:?}, newest dump at {:?}",
        after.len(),
        runtime.inner.engine.wal_resident_block_count(1),
        runtime.inner.engine.write_ahead_log_store().block_retention_floor(1),
        runtime.inner.engine.storage_dump_wal_sequence(1),
    );
    let gone = missing(&runtime.inner.engine, &latest);
    assert!(gone.is_empty(), "{} keys wrong or missing while running, first {:?}", gone.len(), &gone[..gone.len().min(5)]);

    // THE FIRST DUMP IS PRUNED, and the newest names every bucket: the ones it selected and the ones
    // it carried. Without the carried summaries the first dump stays retained as the only cover of
    // buckets nobody rewrote, and its image holds the floor (the failure the assertion above names).
    let manifests = runtime.inner.engine.list_bucket_dump_manifests(1);
    let first_dump = first_dump.expect("the first round dumped nothing; the fixture did not run");
    assert!(manifests.iter().all(|manifest| manifest.manifest_id != first_dump),
        "the first dump {first_dump} is still retained among {} manifests", manifests.len());
    let newest = manifests.iter()
        .max_by_key(|manifest| (manifest.wal_sequence, manifest.index_log_sequence, manifest.created_unix_ms))
        .expect("no manifest retained")
        .clone();
    let named = newest.bucket_ids.iter().copied()
        .chain(newest.carried_bucket_summaries.iter().map(|summary| summary.routing_bucket))
        .collect::<std::collections::BTreeSet<_>>();
    // NON-VACUITY: the newest dump selected only a few buckets, so the rest are carried.
    assert!(newest.bucket_ids.len() <= CAP && !newest.carried_bucket_summaries.is_empty(),
        "the newest dump selected {} buckets and carried {}; the cap did not bind",
        newest.bucket_ids.len(), newest.carried_bucket_summaries.len());
    drop(runtime);
    crate::wal::set_wal_segment_bytes_for_test(None);

    let reopened = open(dir.path());
    let gone = missing(&reopened, &latest);
    assert!(gone.is_empty(), "{} keys wrong or missing after the restart, first {:?}", gone.len(), &gone[..gone.len().min(5)]);
    let occupied = (0..KEYS)
        .map(|item| reopened.routing_bucket_for_key(1, &key_at(item)))
        .collect::<std::collections::BTreeSet<_>>();
    assert!(occupied.is_subset(&named),
        "the newest dump names {} buckets, but keys live in {}", named.len(), occupied.len());
    drop(reopened);

    // A FRESH STORE INSTALLS THE NEWEST RETAINED DUMP AND READS EVERY KEY: with the older dumps
    // pruned, it alone has to hold the whole shard. Same blocks, no index, no log. The shard is
    // loaded empty first, as every install target is: an install writes into a loaded shard.
    let fresh = tempfile::tempdir().unwrap();
    copy_tree(&dir.path().join("blocks"), &fresh.path().join("blocks"));
    let installer = open(fresh.path());
    // On a refusal, say which check refused: the preflight's blockers and what the manifest binds
    // to, so a failure names its cause instead of only the install's error.
    let preflight = installer.bucket_dump_install_preflight_report(&newest);
    if let Err(status) = installer.install_bucket_dump_manifest(&newest) {
        panic!(
            "the newest retained dump did not install on a fresh store: {status:?}; preflight install_safe {} \
             blockers {:?} stale {} (fresh index log at {}, manifest at {}) unreadable block refs {} ({} bytes); \
             manifest version {} wal_sequence {} wal frames {} carried {} selected {}",
            preflight.install_safe, preflight.blockers, preflight.stale_manifest,
            preflight.current_index_log_sequence, newest.index_log_sequence,
            preflight.unreadable_block_ref_count, preflight.unreadable_block_bytes,
            newest.version, newest.wal_sequence, newest.wal_frames.len(),
            newest.carried_bucket_summaries.len(), newest.bucket_ids.len(),
        );
    }
    let gone = missing(&installer, &latest);
    assert!(gone.is_empty(), "{} keys wrong or missing right after the install, first {:?}",
        gone.len(), &gone[..gone.len().min(5)]);
    drop(installer);
    let installed = open(fresh.path());
    let gone = missing(&installed, &latest);
    assert!(gone.is_empty(), "{} keys wrong or missing after a fresh install of the newest dump, first {:?}",
        gone.len(), &gone[..gone.len().min(5)]);
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}
