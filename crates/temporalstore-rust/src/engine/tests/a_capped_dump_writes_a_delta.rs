// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CAPPED DUMP AFTER A WHOLE ONE WRITES ONLY THE BUCKETS IT NAMES, AND EVERY READER GETS THE SHARD.
//!
//! A completing dump of named buckets, on a shard whose other buckets hold no undumped write, writes
//! a delta: an image of the named buckets only, chained to the newest manifest by
//! `base_manifest_id`. These pin what that has to keep true:
//!
//!   * `a_capped_dump_after_a_whole_dump_writes_a_delta`: the delta names its base, its own image
//!     holds only the selected buckets, it validates, and its chain folds to every key.
//!   * `a_reopen_after_a_base_and_three_deltas_reads_every_key`: the base index file is removed
//!     before the reopen, so the load has to recover from the chain, and replays from the newest
//!     delta's anchor.
//!   * `a_fresh_install_of_the_newest_delta_reads_every_key`: another store holding the blocks and
//!     the chain's manifests installs the newest delta.
//!   * `the_chain_rolls_to_a_whole_image_after_the_fold_limit`: after `DELTA_FOLD_WITHIN` deltas the
//!     next capped dump is whole, and the one after it builds on that.
//!   * `a_crash_after_the_manifest_and_before_the_clear_reopens_whole`: the dump stops dead after
//!     its manifest is published and before the dumped buckets' dirty state is cleared.
//!
//! Every test writes Strings only: a completing dump moves the dumped buckets' log-resident values
//! into blocks, so no image in these chains depends on WAL frames.

#![allow(clippy::all)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::engine::bucket_dump_chain::DELTA_FOLD_WITHIN;
use crate::engine::reports::BucketDumpManifest;
use crate::engine::{decode_index_bytes, TemporalEngine};
use crate::types::{Command, CommandResponse, ExecuteRequest};

const SHARD: u64 = 1;

fn open(root: &Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 << 20,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(SHARD);
    engine
}

fn put(engine: &TemporalEngine, key: &str, value: &[u8]) {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key.to_string(), value: value.to_vec() },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
}

fn get(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringGet { key: key.to_string() },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("{key}: unexpected response {other:?}"),
    }
}

fn reads_every_key(engine: &TemporalEngine, expected: &BTreeMap<String, Vec<u8>>, label: &str) {
    let wrong: Vec<&String> = expected
        .iter()
        .filter(|(key, value)| get(engine, key).as_ref() != Some(*value))
        .map(|(key, _)| key)
        .collect();
    assert!(
        wrong.is_empty(),
        "{label}: {} of {} keys read wrong, first {:?}",
        wrong.len(),
        expected.len(),
        wrong.first()
    );
}

fn dirty_buckets(engine: &TemporalEngine) -> BTreeSet<u32> {
    engine.shards.with_state(SHARD, |state| {
        state.unwrap().bucket_index.bucket_map.dirty_buckets().clone()
    })
}

/// `count` keys, written, and the whole dump that makes the chain's base.
fn base(engine: &TemporalEngine, count: usize, expected: &mut BTreeMap<String, Vec<u8>>) -> BucketDumpManifest {
    for index in 0..count {
        let key = format!("base-{index:05}");
        let value = format!("{key}-v0").into_bytes();
        put(engine, &key, &value);
        expected.insert(key, value);
    }
    let whole = engine
        .create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true)
        .expect("the whole dump persists");
    assert_eq!(whole.base_manifest_id, None, "a full dump is whole");
    assert!(
        dirty_buckets(engine).is_empty(),
        "the whole dump left buckets dirty: {:?}",
        dirty_buckets(engine)
    );
    whole
}

/// One round: overwrite some base keys and add new ones, then dump exactly the buckets that went
/// dirty, which is the selection a delta needs.
fn delta_round(
    engine: &TemporalEngine,
    round: usize,
    expected: &mut BTreeMap<String, Vec<u8>>,
) -> (BTreeSet<u32>, BucketDumpManifest) {
    for index in [round * 7 % 50, round * 7 % 50 + 1] {
        let key = format!("base-{index:05}");
        let value = format!("{key}-v{round}").into_bytes();
        put(engine, &key, &value);
        expected.insert(key, value);
    }
    let key = format!("round-{round:03}");
    let value = format!("{key}-new").into_bytes();
    put(engine, &key, &value);
    expected.insert(key, value);
    let selected = dirty_buckets(engine);
    assert!(!selected.is_empty() && selected.len() <= 3, "round {round} dirtied {selected:?}");
    let manifest = engine
        .create_bucket_dump_manifest_and_clear(SHARD, selected.iter().copied().collect::<Vec<_>>(), true)
        .expect("the capped dump persists");
    (selected, manifest)
}

#[test]
fn a_capped_dump_after_a_whole_dump_writes_a_delta() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let mut expected = BTreeMap::new();
    let whole = base(&engine, 200, &mut expected);
    let (selected, delta) = delta_round(&engine, 1, &mut expected);

    assert_eq!(delta.base_manifest_id.as_deref(), Some(whole.manifest_id.as_str()), "{delta:?}");
    assert_eq!(delta.bucket_ids, selected.iter().copied().collect::<Vec<_>>());
    // Every bucket it did not capture is carried, so its summaries still name the whole shard.
    assert!(delta.carried_bucket_summaries.len() + delta.bucket_ids.len() >= whole.bucket_ids.len());

    // ITS OWN IMAGE HOLDS THE SELECTED BUCKETS AND NOTHING ELSE.
    let own = decode_index_bytes(&delta.index_bytes).expect("the slice decodes");
    let nodes: BTreeSet<u32> = own.bucket_index.bucket_map.keys().copied().collect();
    assert_eq!(nodes, selected, "the slice holds nodes outside the selection");
    let keys: Vec<String> = own.strings().keys().map(|key| key.to_string()).collect();
    assert_eq!(keys.len(), 3, "the slice holds {keys:?}");
    for key in &keys {
        assert!(selected.contains(&engine.routing_bucket_for_key(SHARD, key)), "{key} is outside the selection");
    }
    assert!(
        delta.index_bytes.len() < whole.index_bytes.len() / 4,
        "the delta is {} bytes against a base of {}",
        delta.index_bytes.len(),
        whole.index_bytes.len()
    );
    // Its slabs are its slice's: a subset of what the whole shard reaches.
    assert!(delta.block_slab_ids.iter().all(|slab| engine.bucket_dump_manifest_block_slab_ids(SHARD).contains(slab)));

    engine.validate_bucket_dump_manifest(&delta).expect("a delta validates with its chain");
    let folded = engine.whole_image_state(&delta).expect("the chain folds");
    assert_eq!(folded.applied_wal_sequence, Some(delta.wal_sequence));
    assert_eq!(folded.strings().len(), expected.len());
    reads_every_key(&engine, &expected, "live");
}

#[test]
fn a_reopen_after_a_base_and_three_deltas_reads_every_key() {
    let dir = tempfile::tempdir().unwrap();
    let mut expected = BTreeMap::new();
    let engine = open(dir.path());
    let whole = base(&engine, 200, &mut expected);
    let mut parent = whole.manifest_id.clone();
    for round in 1..=3 {
        let (_, delta) = delta_round(&engine, round, &mut expected);
        assert_eq!(delta.base_manifest_id.as_deref(), Some(parent.as_str()), "round {round}");
        parent = delta.manifest_id.clone();
    }
    // A write after the last dump: the replay from the newest delta's anchor must bring it back.
    put(&engine, "after-the-chain", b"tail");
    expected.insert("after-the-chain".to_string(), b"tail".to_vec());
    let base_index = engine.index_path(SHARD);
    drop(engine);
    // Without the base file the load has nothing to start from but the chain.
    let _ = std::fs::remove_file(&base_index);
    let reopened = open(dir.path());
    reads_every_key(&reopened, &expected, "reopened over base + 3 deltas");
}

fn copy_tree(from: &Path, to: &Path) {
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

#[test]
fn a_fresh_install_of_the_newest_delta_reads_every_key() {
    let source_dir = tempfile::tempdir().unwrap();
    let source = open(source_dir.path());
    let mut expected = BTreeMap::new();
    base(&source, 200, &mut expected);
    let mut newest = None;
    for round in 1..=3 {
        let (_, delta) = delta_round(&source, round, &mut expected);
        assert!(delta.base_manifest_id.is_some(), "round {round} wrote a whole image");
        newest = Some(delta);
    }
    let newest = newest.unwrap();
    let chain = source.list_bucket_dump_manifests(SHARD);
    assert!(chain.len() >= 4, "the chain is not on disk: {}", chain.len());

    // ANOTHER STORE: the blocks copied, the chain's manifests stored, nothing installed yet.
    let target_dir = tempfile::tempdir().unwrap();
    copy_tree(&source_dir.path().join("blocks"), &target_dir.path().join("blocks"));
    let target = TemporalEngine::with_local_dirs(
        16 << 20,
        target_dir.path().join("cache"),
        target_dir.path().join("blocks"),
        target_dir.path().join("indexes"),
    );
    for manifest in &chain {
        target.store_bucket_dump_manifest(manifest).expect("a chain member is stored");
    }
    target.install_bucket_dump_manifest(&newest).expect("the newest delta installs");
    target.load_shard(SHARD);
    reads_every_key(&target, &expected, "fresh install of the newest delta");
}

#[test]
fn the_chain_rolls_to_a_whole_image_after_the_fold_limit() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let mut expected = BTreeMap::new();
    // A base heavy enough that DELTA_FOLD_WITHIN small deltas stay under its bytes, so the chain
    // length is what rolls it over, not the byte rule.
    let whole = base(&engine, 3000, &mut expected);
    let mut delta_bytes = 0usize;
    for round in 1..=DELTA_FOLD_WITHIN {
        let (_, delta) = delta_round(&engine, round, &mut expected);
        assert!(
            delta.base_manifest_id.is_some(),
            "round {round} wrote a whole image after {delta_bytes} delta bytes on a base of {}",
            whole.index_bytes.len()
        );
        delta_bytes += delta.index_bytes.len();
    }
    println!("{DELTA_FOLD_WITHIN} deltas, {delta_bytes} bytes, base {} bytes", whole.index_bytes.len());
    let (_, rolled) = delta_round(&engine, DELTA_FOLD_WITHIN + 1, &mut expected);
    assert_eq!(rolled.base_manifest_id, None, "the chain did not roll over at {DELTA_FOLD_WITHIN} deltas");
    let (_, next) = delta_round(&engine, DELTA_FOLD_WITHIN + 2, &mut expected);
    assert_eq!(next.base_manifest_id.as_deref(), Some(rolled.manifest_id.as_str()));
    reads_every_key(&engine, &expected, "after the rollover");
}

#[test]
fn a_crash_after_the_manifest_and_before_the_clear_reopens_whole() {
    let dir = tempfile::tempdir().unwrap();
    let mut expected = BTreeMap::new();
    let engine = open(dir.path());
    base(&engine, 200, &mut expected);
    for round in 1..=2 {
        let (_, delta) = delta_round(&engine, round, &mut expected);
        assert!(delta.base_manifest_id.is_some(), "round {round} wrote a whole image");
    }
    // The third round's writes, then a dump that dies between its manifest and its clear.
    for key in ["crash-a", "crash-b"] {
        put(&engine, key, key.as_bytes());
        expected.insert(key.to_string(), key.as_bytes().to_vec());
    }
    let selected = dirty_buckets(&engine);
    crate::engine::set_dump_crash_point_for_test(Some(crate::engine::DumpCrashPoint::AfterManifestBeforeClear));
    let crashed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.create_bucket_dump_manifest_and_clear(SHARD, selected.iter().copied().collect::<Vec<_>>(), true)
    }));
    crate::engine::set_dump_crash_point_for_test(None);
    assert!(crashed.is_err(), "the crash point did not fire");
    let newest = engine
        .list_bucket_dump_manifests(SHARD)
        .into_iter()
        .max_by_key(|manifest| (manifest.wal_sequence, manifest.index_log_sequence, manifest.created_unix_ms))
        .unwrap();
    assert!(newest.base_manifest_id.is_some(), "the crashed dump's manifest is not a delta on disk");
    assert_eq!(newest.bucket_ids, selected.iter().copied().collect::<Vec<_>>());
    let base_index = engine.index_path(SHARD);
    drop(engine);
    // As in the reopen test: no base file, so the load recovers from the chain the crash left.
    let _ = std::fs::remove_file(&base_index);
    let reopened = open(dir.path());
    reads_every_key(&reopened, &expected, "reopened after a crash before the clear");
}
