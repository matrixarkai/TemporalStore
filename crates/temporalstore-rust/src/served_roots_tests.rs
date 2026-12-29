// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A node on the shared backend loses nothing when its disk is wiped.
//!
//! An engine runs with its three roots served from a store. Some keys are written and dumped, so
//! the values are in slabs and the addresses in the index log; more keys are written after the
//! dump, so they are only in the write-ahead log. Then the engine is dropped, the roots are
//! stopped and every directory the node had is deleted. A new engine on fresh directories serves
//! the same namespace and must read back every key.
//!
//! Run against both stores: MatrixObject (through the in-process test plane) and a file-backed
//! object store. The plants each leave one root on the local disk, and the keys that lived only
//! there are lost on the wiped disk.
//!
//! The reads below are for strings, the one model every build can read back with one command. The
//! other models are exercised by the data-node reopen harness over the same served roots.

use std::sync::Arc;

use temporalstore_snapshot::object_store::{FileObjectStore, ObjectStore};

use super::plants::{Armed, PLANT_SLAB_ROOT_LOCAL, PLANT_WAL_ROOT_LOCAL};
use super::*;
use crate::engine::TemporalEngine;
use crate::served_storage::tests::matrixobject;
use crate::types::{Command, CommandResponse, ExecuteRequest};

struct Dirs {
    _keep: tempfile::TempDir,
    cache: std::path::PathBuf,
    blocks: std::path::PathBuf,
    indexes: std::path::PathBuf,
}

fn dirs() -> Dirs {
    let keep = tempfile::tempdir().unwrap();
    let base = keep.path().to_path_buf();
    Dirs { cache: base.join("cache"), blocks: base.join("blocks"), indexes: base.join("indexes"), _keep: keep }
}

fn open(dirs: &Dirs) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(16 * 1024 * 1024, dirs.cache.clone(), dirs.blocks.clone(), dirs.indexes.clone());
    engine.load_shard(1);
    engine
}

const KEYS: u64 = 48;

fn value(generation: u8) -> Vec<u8> {
    vec![generation; 96]
}

fn set(engine: &TemporalEngine, prefix: &str, generation: u8) {
    for i in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("{prefix}-{i}"), value: value(generation) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn losses(engine: &TemporalEngine) -> Vec<String> {
    let mut lost = Vec::new();
    for (prefix, generation) in [("dumped", 1u8), ("logged", 2u8)] {
        for i in 0..KEYS {
            let key = format!("{prefix}-{i}");
            let response = engine.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key: key.clone() } });
            if !(response.status.ok && response.response == (CommandResponse::Bytes { value: Some(value(generation)) })) {
                lost.push(key);
            }
        }
    }
    lost
}

/// One node's life: write, dump, write more, drop, wipe the disk, come back on a fresh one.
fn after_a_wiped_disk(store: Arc<dyn ObjectStore>) -> Vec<String> {
    let namespace = namespace("cluster-a", 7, None);
    let first = dirs();
    let roots = SharedRoots::under(&first.indexes, &first.blocks);
    serve_shared_roots(&roots, Arc::clone(&store), &namespace).unwrap();
    let engine = open(&first);
    set(&engine, "dumped", 1);
    engine.block_store().roll_slab().unwrap();
    assert!(engine.dump_index_catalog(1), "the dump did not publish");
    if !plants::armed(&plants::PLANT_SLAB_ROOT_LOCAL) {
        let manifest = first.blocks.join("slab_manifest.pb");
        assert!(!crate::served_storage::exists(&manifest));
        assert!(!(0..=1).any(|slot| crate::served_storage::exists(
            first.blocks.join(format!("slab-index-{slot}.log")))));
        assert!(!manifest.exists(), "slab manifest was written to node-local disk");
    }
    set(&engine, "logged", 2);
    drop(engine);
    stop_shared_roots(&roots);
    drop(first); // every directory the node had is gone

    let second = dirs();
    let roots = SharedRoots::under(&second.indexes, &second.blocks);
    serve_shared_roots(&roots, Arc::clone(&store), &namespace).unwrap();
    let engine = open(&second);
    let lost = losses(&engine);
    drop(engine);
    stop_shared_roots(&roots);
    lost
}

#[test]
fn a_shared_checkpoint_and_routing_stamp_survive_a_new_node_directory() {
    let (_storage, store) = file_store();
    let first = dirs();
    let roots = SharedRoots::under(&first.indexes, &first.blocks);
    let namespace = namespace("checkpoint-test", 1, None);
    serve_shared_roots(&roots, Arc::clone(&store), &namespace).unwrap();
    let engine = open(&first);
    set(&engine, "dumped", 1);
    set(&engine, "logged", 2);
    engine.unload_shard(1);
    for name in ["shard-1.index.json", "shard-1.routing-range.json"] {
        let shared = roots.index_log.join("checkpoints").join(name);
        assert!(!crate::served_storage::read(&shared).unwrap().is_empty());
        assert!(!shared.exists());
        assert!(!first.indexes.join(name).exists());
    }
    drop(engine);
    stop_shared_roots(&roots);
    drop(first);

    let second = dirs();
    let roots = SharedRoots::under(&second.indexes, &second.blocks);
    serve_shared_roots(&roots, store, &namespace).unwrap();
    let engine = open(&second);
    assert!(losses(&engine).is_empty());
    drop(engine);
    stop_shared_roots(&roots);
}

#[test]
fn upgrading_in_place_imports_local_checkpoints_without_replacing_shared_state() {
    let (_storage, store) = file_store();
    let node = dirs();
    std::fs::create_dir_all(&node.indexes).unwrap();
    std::fs::write(node.indexes.join("shard-1.routing-range.json"), b"initial stamp").unwrap();
    std::fs::write(node.indexes.join("shard-1.index.json"), b"initial image").unwrap();
    let roots = SharedRoots::under(&node.indexes, &node.blocks);
    let namespace = namespace("checkpoint-upgrade", 1, None);
    serve_shared_roots(&roots, Arc::clone(&store), &namespace).unwrap();
    let image = roots.index_log.join("checkpoints/shard-1.index.json");
    let stamp = roots.index_log.join("checkpoints/shard-1.routing-range.json");
    assert_eq!(crate::served_storage::read(&image).unwrap(), b"initial image");
    assert_eq!(crate::served_storage::read(&stamp).unwrap(), b"initial stamp");
    stop_shared_roots(&roots);

    std::fs::write(node.indexes.join("shard-1.index.json"), b"stale image").unwrap();
    serve_shared_roots(&roots, store, &namespace).unwrap();
    assert_eq!(crate::served_storage::read(&image).unwrap(), b"initial image");
    stop_shared_roots(&roots);
}

#[test]
fn engine_resource_payloads_survive_a_new_node_directory() {
    let (_storage, store) = file_store();
    let first = dirs();
    let roots = SharedRoots::under(&first.indexes, &first.blocks);
    let namespace = namespace("resource-payload-test", 1, None);
    serve_shared_roots(&roots, Arc::clone(&store), &namespace).unwrap();
    let engine = open(&first);
    let token = engine.resource_blob_begin(7).unwrap();
    assert_eq!(engine.resource_blob_append(&token, b"first").unwrap(), 5);
    assert_eq!(engine.resource_blob_append(&token, b"second").unwrap(), 11);
    let (_, size, content_hash) = engine.resource_blob_commit(7, &token).unwrap();
    assert_eq!(size, 11);
    assert!(!first.indexes.join("resources").exists());
    assert!(!roots.index_log.join("resources").exists());
    drop(engine);
    stop_shared_roots(&roots);
    drop(first);

    let second = dirs();
    let roots = SharedRoots::under(&second.indexes, &second.blocks);
    serve_shared_roots(&roots, store, &namespace).unwrap();
    let engine = open(&second);
    let (bytes, size, eof) = engine.resource_blob_fetch(7, content_hash, 3, 4).unwrap();
    assert_eq!((bytes.as_slice(), size, eof), (b"stse".as_slice(), 11, false));
    assert_eq!(engine.resource_blob_fetch(7, content_hash, 0, 0).unwrap().0, b"firstsecond");
    drop(engine);
    stop_shared_roots(&roots);
}

#[test]
fn upgrading_in_place_imports_published_resource_payloads() {
    let (_storage, store) = file_store();
    let node = dirs();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024, node.cache.clone(), node.blocks.clone(), node.indexes.clone(),
    );
    let (_, _, hash) = engine.resource_blob_put(7, b"existing resource").unwrap();
    let pending = engine.resource_blob_begin(7).unwrap();
    engine.resource_blob_append(&pending, b"unpublished").unwrap();
    drop(engine);
    let roots = SharedRoots::under(&node.indexes, &node.blocks);
    let namespace = namespace("resource-upgrade", 1, None);
    serve_shared_roots(&roots, store, &namespace).unwrap();
    let engine = open(&node);
    assert_eq!(engine.resource_blob_fetch(7, hash, 0, 0).unwrap().0, b"existing resource");
    let missing = engine.resource_blob_commit(7, &pending).unwrap_err();
    assert_eq!(missing.kind(), std::io::ErrorKind::NotFound);
    drop(engine);
    stop_shared_roots(&roots);
}

#[test]
fn a_corrupt_shared_base_checkpoint_does_not_load_an_empty_shard() {
    let (_storage, store) = file_store();
    let node = dirs();
    let roots = SharedRoots::under(&node.indexes, &node.blocks);
    let namespace = namespace("checkpoint-corruption", 1, None);
    serve_shared_roots(&roots, store, &namespace).unwrap();
    let engine = open(&node);
    engine.unload_shard(1);
    let path = roots.index_log.join("checkpoints/shard-1.index.json");
    let mut file = crate::served_storage::create(&path).unwrap();
    std::io::Write::write_all(&mut file, b"invalid checkpoint").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let request = crate::control::LoadShardRequest {
        shard_id: 1,
        load_version: 1,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    };
    let result = engine.load_shard_with(request.clone());
    assert_eq!(result.status.code, "shared_checkpoint_unreadable");

    let stamp = roots.index_log.join("checkpoints/shard-1.routing-range.json");
    let mut file = crate::served_storage::create(&stamp).unwrap();
    std::io::Write::write_all(&mut file, b"invalid routing stamp").unwrap();
    file.sync_all().unwrap();
    drop(file);
    assert_eq!(engine.load_shard_with(request).status.code, "shared_routing_stamp_unreadable");
    drop(engine);
    stop_shared_roots(&roots);
}

fn file_store() -> (tempfile::TempDir, Arc<dyn ObjectStore>) {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(FileObjectStore::new(dir.path().to_path_buf()));
    (dir, store)
}

#[test]
fn an_existing_ingestion_ledger_survives_upgrade_and_fresh_node_replay() {
    use crate::ingestion::{IngestionRecord, IngestionSource, IngestionStreamRequest};

    let (_storage, store) = file_store();
    let original = dirs();
    let original_roots = SharedRoots::under(&original.indexes, &original.blocks);
    let namespace = namespace("ingestion-upgrade", 1, None);
    let request = IngestionStreamRequest {
        stream_id: "upstream".into(),
        start_sequence: 9,
        records: vec![IngestionRecord {
            source: IngestionSource::Kafka {
                topic: "events".into(),
                partition: 1,
                offset: 17,
                key: None,
                timestamp_ms: None,
            },
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: "record".into(),
                value: b"payload".to_vec(),
            },
        }],
        stop_on_error: false,
        max_in_flight_records: 0,
        kafka_high_watermarks: Vec::new(),
        flink_checkpoints: Vec::new(),
    };

    // Create the ledger at the legacy local path before enabling shared roots.
    let engine = open(&original);
    let first = engine.ingest_stream(request.clone());
    assert!(first.ready, "{first:?}");
    assert_eq!(first.committed_sequence, 9);
    assert!(original.indexes.join("ingestion/state.json").is_file());
    drop(engine);
    serve_shared_roots(&original_roots, Arc::clone(&store), &namespace).unwrap();
    stop_shared_roots(&original_roots);

    let replacement = dirs();
    let roots = SharedRoots::under(&replacement.indexes, &replacement.blocks);
    serve_shared_roots(&roots, store, &namespace).unwrap();
    let engine = open(&replacement);
    let report = engine.ingestion_state_report();
    assert!(report.status.ok, "{report:?}");
    assert_eq!(report.kafka_offsets[0].committed_offset, 17);
    assert_eq!(report.stream_commits[0].committed_sequence, 9);

    let duplicate = engine.ingest_stream(request.clone());
    assert_eq!(duplicate.accepted_count, 0);
    assert_eq!(duplicate.duplicate_count, 1);
    assert!(!replacement.indexes.join("ingestion").exists());

    std::thread::scope(|threads| {
        for (partition, suffix) in [(2, "left"), (3, "right")] {
            let engine = engine.clone();
            let mut request = request.clone();
            request.stream_id = format!("upstream-{suffix}");
            request.records[0].source = IngestionSource::Kafka {
                topic: "events".into(),
                partition,
                offset: 18,
                key: None,
                timestamp_ms: None,
            };
            request.records[0].command = crate::types::Command::StringSet {
                key: format!("ingestion-{suffix}"),
                value: suffix.as_bytes().to_vec(),
            };
            threads.spawn(move || {
                let report = engine.ingest_stream(request);
                assert!(report.ready, "{report:?}");
            });
        }
    });
    let report = engine.ingestion_state_report();
    assert_eq!(report.kafka_offsets.len(), 3);
    assert_eq!(report.stream_commits.len(), 3);

    let path = roots.index_log.join("ingestion/state.json");
    crate::engine::atomic_write_bytes(&path, b"invalid ingestion state").unwrap();
    let rejected = engine.ingest_stream(request);
    assert_eq!(rejected.accepted_count, 0);
    assert!(!rejected.state_persist_status.ok);
    assert_eq!(
        crate::served_storage::read(&path).unwrap(),
        b"invalid ingestion state",
    );
    drop(engine);
    stop_shared_roots(&roots);
}

#[test]
fn a_node_on_matrixobject_loses_no_key_when_its_disk_is_wiped() {
    let lost = after_a_wiped_disk(matrixobject());
    assert!(lost.is_empty(), "{} keys lost on a wiped disk: {:?}", lost.len(), &lost[..lost.len().min(6)]);
}

#[test]
fn a_node_on_a_file_backed_store_loses_no_key_when_its_disk_is_wiped() {
    let (_dir, store) = file_store();
    let lost = after_a_wiped_disk(store);
    assert!(lost.is_empty(), "{} keys lost on a wiped disk: {:?}", lost.len(), &lost[..lost.len().min(6)]);
}

#[test]
fn a_node_on_matrixobject_loses_no_key_when_its_disk_is_wiped_goes_red_under_its_plants() {
    {
        let _plant = Armed::new(&PLANT_SLAB_ROOT_LOCAL);
        let lost = after_a_wiped_disk(matrixobject());
        assert!(lost.iter().any(|key| key.starts_with("dumped-")), "with the slab root on the local disk, dumped values are lost: {lost:?}");
    }
    let _plant = Armed::new(&PLANT_WAL_ROOT_LOCAL);
    let lost = after_a_wiped_disk(matrixobject());
    assert!(lost.iter().any(|key| key.starts_with("logged-")), "with the log root on the local disk, logged-only keys are lost: {lost:?}");
}

#[test]
fn the_namespace_names_the_cluster_and_the_node_unless_the_operator_names_it() {
    assert_eq!(namespace("c1", 3, None), "c1/node-3/");
    assert_eq!(namespace("c1", 3, Some("  /edge/a/ ")), "edge/a/");
    assert_eq!(namespace("c1", 3, Some("   ")), "c1/node-3/", "a blank setting is no setting");
}

#[test]
fn serving_is_off_unless_the_operator_asks_for_it_on_a_shared_backend() {
    assert!(!serving_enabled(true, None), "off by default");
    assert!(!serving_enabled(true, Some("0")));
    assert!(!serving_enabled(true, Some("")));
    assert!(serving_enabled(true, Some("1")));
    assert!(serving_enabled(true, Some(" True ")));
    assert!(!serving_enabled(false, Some("1")), "a node on local storage never serves");
}

#[test]
fn the_roots_sit_where_the_engine_keeps_them() {
    let roots = SharedRoots::under(std::path::Path::new("/n/indexes"), std::path::Path::new("/n/blocks"));
    assert_eq!(roots.wal, std::path::Path::new("/n/indexes/wals"));
    assert_eq!(roots.index_log, std::path::Path::new("/n/indexes/indexlogs"));
    assert_eq!(roots.slab, std::path::Path::new("/n/blocks"));
    assert_eq!(roots.named().map(|(name, _)| name), ["wal", "index_log", "slab"]);
}

#[test]
fn a_node_that_does_not_opt_in_keeps_its_roots_on_the_local_disk_exactly_as_before() {
    let node = dirs();
    let roots = SharedRoots::under(&node.indexes, &node.blocks);
    // Nothing asked for serving: the decision is off, nothing is served, and the engine writes its
    // log under the index directory on the local disk, where it always did.
    assert!(!serving_enabled(true, None));
    assert!(!serving_enabled(true, Some("0")));
    let engine = open(&node);
    set(&engine, "dumped", 1);
    for (role, path) in roots.named() {
        assert!(!crate::served_storage::is_served(path), "the {role} root is served without an opt-in");
        let named = path.display().to_string();
        assert!(!active_roots().iter().any(|(_, served)| *served == named), "the {role} root is listed as served");
    }
    let log_files = std::fs::read_dir(&roots.wal).map(|entries| entries.count()).unwrap_or(0);
    assert!(log_files > 0, "the write-ahead log is files on the local disk");
    assert!(losses_in(&engine, "dumped", 1).is_empty(), "and what was written reads back");
    drop(engine);
}

/// Keys of `prefix` that do not read back as `generation`.
fn losses_in(engine: &TemporalEngine, prefix: &str, generation: u8) -> Vec<String> {
    let mut lost = Vec::new();
    for i in 0..KEYS {
        let key = format!("{prefix}-{i}");
        let response = engine.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key: key.clone() } });
        if !(response.status.ok && response.response == (CommandResponse::Bytes { value: Some(value(generation)) })) {
            lost.push(key);
        }
    }
    lost
}

#[test]
fn a_bucket_dump_manifest_is_listed_after_local_disk_loss() {
    let (_storage, store) = file_store();
    let first = dirs();
    let roots = SharedRoots::under(&first.indexes, &first.blocks);
    let namespace = namespace("bucket-dump-test", 1, None);
    serve_shared_roots(&roots, Arc::clone(&store), &namespace).unwrap();
    let engine = open(&first);
    set(&engine, "dumped", 1);
    let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
    // Capturing a dump returns its manifest. The stored-manifest API publishes the file.
    engine.store_bucket_dump_manifest(&manifest).unwrap();
    assert!(engine.list_bucket_dump_manifests(1).iter()
        .any(|item| item.manifest_id == manifest.manifest_id));
    assert!(!first.indexes.join("slot-dumps").exists());
    drop(engine);
    stop_shared_roots(&roots);
    drop(first);

    let second = dirs();
    let roots = SharedRoots::under(&second.indexes, &second.blocks);
    serve_shared_roots(&roots, store, &namespace).unwrap();
    let engine = open(&second);
    let recovered = engine.list_bucket_dump_manifests(1).into_iter()
        .find(|item| item.manifest_id == manifest.manifest_id).unwrap();
    assert_eq!(recovered.checksum, manifest.checksum);
    drop(engine);
    stop_shared_roots(&roots);
}

#[test]
fn shared_bucket_dump_import_does_not_restore_a_pruned_manifest() {
    let (_storage, store) = file_store();
    let node = dirs();
    let local = node.indexes.join("slot-dumps/shard-1");
    std::fs::create_dir_all(&local).unwrap();
    std::fs::write(local.join("example.manifest"), b"legacy manifest").unwrap();
    std::fs::write(local.join("example.prepare.1.marker"), b"legacy marker").unwrap();
    let roots = SharedRoots::under(&node.indexes, &node.blocks);
    let namespace = namespace("manifest-upgrade", 1, None);
    let remote = roots.index_log.join("slot-dumps/shard-1");
    let manifest = remote.join("example.manifest");
    let marker = remote.join("example.prepare.1.marker");
    serve_shared_roots(&roots, Arc::clone(&store), &namespace).unwrap();
    assert_eq!(crate::served_storage::read(&manifest).unwrap(), b"legacy manifest");
    assert_eq!(crate::served_storage::read(&marker).unwrap(), b"legacy marker");
    crate::served_storage::remove(&manifest).unwrap();
    stop_shared_roots(&roots);

    serve_shared_roots(&roots, store, &namespace).unwrap();
    assert!(!crate::served_storage::exists(&manifest));
    assert!(local.join("example.manifest").exists());
    stop_shared_roots(&roots);
}
