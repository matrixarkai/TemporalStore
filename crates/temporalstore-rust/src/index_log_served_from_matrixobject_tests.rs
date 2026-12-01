// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The index log with its pieces on MatrixObject: what one owner wrote, a new owner reads.
//!
//! These run the unchanged index log over a root served from a MatrixObject cluster in this
//! process. Nothing is written under the root on disk; every piece, seal and prefix removal is an
//! object and a swap of the piece directory.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use matrixobjectstore_rs::net::InProcessDoor;
use temporalstore_snapshot::object_store::{NetworkedMatrixObject, ObjectStore, DEFAULT_HTTP_BUCKET};

use super::storage::{serve_index_log_from_object_store, stop_serving_index_log};
use super::{set_index_log_segment_bytes_for_test, IndexItem, IndexItemKind, LocalIndexLogStore};
use crate::matrixobject_test_plane::{gateway_over, Shared};

const PREFIX: &str = "shard-7-index/";

fn matrixobject() -> Arc<dyn ObjectStore> {
    let cluster = Arc::new(Mutex::new(Shared::default()));
    let gateway = gateway_over(&cluster, DEFAULT_HTTP_BUCKET);
    Arc::new(NetworkedMatrixObject::direct(Arc::new(InProcessDoor::new(Arc::new(gateway))), DEFAULT_HTTP_BUCKET))
}

fn item(key: &str) -> IndexItem {
    IndexItem {
        kind: IndexItemKind::Block,
        routing_bucket: 1,
        block_ref_key: key.to_string(),
        object_key: key.into(),
        model_id: "m".to_string(),
        object_id: 1,
        entry: None,
        deleted: false,
    }
}

/// A root served from the store for the life of the test, and a roll after every record.
struct Served {
    root: PathBuf,
    _dir: tempfile::TempDir,
}

impl Served {
    fn new(store: &Arc<dyn ObjectStore>) -> Self {
        set_index_log_segment_bytes_for_test(Some(1));
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("indexlogs");
        serve_index_log_from_object_store(&root, Arc::clone(store), PREFIX).unwrap();
        Self { root, _dir: dir }
    }

    /// What a new owner does: forget everything held in memory and load the directory again.
    fn reopen(&self, store: &Arc<dyn ObjectStore>) {
        stop_serving_index_log(&self.root);
        serve_index_log_from_object_store(&self.root, Arc::clone(store), PREFIX).unwrap();
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        stop_serving_index_log(&self.root);
        set_index_log_segment_bytes_for_test(None);
    }
}

fn keys_of(log: &LocalIndexLogStore) -> Vec<String> {
    log.read_delta_records(7, 0)
        .unwrap()
        .into_iter()
        .map(|record| record.items[0].block_ref_key.clone())
        .collect()
}

fn write(log: &LocalIndexLogStore, keys: &[String]) -> Vec<u64> {
    keys.iter()
        .enumerate()
        .map(|(i, key)| log.append_delta(7, vec![item(key)], Vec::new(), Some(i as u64 + 1), None, false, true).unwrap())
        .collect()
}

fn nothing_on_disk(root: &Path) {
    assert!(!root.exists(), "{} was created on disk; the pieces belong on the store", root.display());
}

#[test]
fn every_key_an_index_log_on_matrixobject_holds_reads_back_after_a_new_owner_reopens_it() {
    let store = matrixobject();
    let served = Served::new(&store);
    let keys: Vec<String> = (0..120).map(|i| format!("key-{i:04}")).collect();

    let log = LocalIndexLogStore::new(&served.root);
    write(&log, &keys);
    assert!(log.piece_count(7) > 1, "every record should have sealed a piece");
    assert_eq!(keys_of(&log), keys);
    drop(log);
    nothing_on_disk(&served.root);

    served.reopen(&store);
    let reopened = LocalIndexLogStore::new(&served.root);
    assert_eq!(keys_of(&reopened), keys, "a new owner must read every key, in order");
    nothing_on_disk(&served.root);
}

#[test]
fn a_prefix_removed_on_matrixobject_stays_removed_and_every_kept_key_reads_back_after_reopen() {
    let store = matrixobject();
    let served = Served::new(&store);
    let keys: Vec<String> = (0..80).map(|i| format!("key-{i:04}")).collect();

    let log = LocalIndexLogStore::new(&served.root);
    let sequences = write(&log, &keys);
    let pieces_before = log.piece_count(7);
    let cut = 50;
    let report = log.gc_before_sequence_limited(7, sequences[cut], usize::MAX).unwrap();
    assert!(report.records_removed > 0, "the prefix holds records below the cutoff");
    assert!(log.piece_count(7) < pieces_before, "whole sealed pieces below the cutoff are removed");
    assert_eq!(keys_of(&log), keys[cut..].to_vec());
    drop(log);

    served.reopen(&store);
    let reopened = LocalIndexLogStore::new(&served.root);
    assert_eq!(keys_of(&reopened), keys[cut..].to_vec(), "a new owner sees the removal and every kept key");

    let more: Vec<String> = (80..90).map(|i| format!("key-{i:04}")).collect();
    for key in &more {
        reopened.append_delta(7, vec![item(key)], Vec::new(), Some(1_000), None, false, true).unwrap();
    }
    drop(reopened);
    served.reopen(&store);
    let last = LocalIndexLogStore::new(&served.root);
    let mut expected = keys[cut..].to_vec();
    expected.extend(more);
    assert_eq!(keys_of(&last), expected, "appends after a reopen continue the same log");
    nothing_on_disk(&served.root);
}

#[test]
fn a_second_owner_of_the_same_pieces_stops_the_first_at_its_next_naming_step() {
    let store = matrixobject();
    let first = Served::new(&store);
    let log = LocalIndexLogStore::new(&first.root);
    write(&log, &["one".to_string()]);

    // Another owner loads the same pieces under its own root and seals one more.
    let second_dir = tempfile::tempdir().unwrap();
    let second_root = second_dir.path().join("indexlogs");
    serve_index_log_from_object_store(&second_root, Arc::clone(&store), PREFIX).unwrap();
    let taken = LocalIndexLogStore::new(&second_root);
    taken.append_delta(7, vec![item("two")], Vec::new(), Some(2), None, false, true).unwrap();

    let stale = log.append_delta(7, vec![item("three")], Vec::new(), Some(3), None, false, true);
    stop_serving_index_log(&second_root);
    assert!(stale.is_err(), "the first owner must not name pieces over the second owner's directory");
    drop(taken);
    drop(log);

    // Whatever the stale owner wrote is in no piece the directory names.
    first.reopen(&store);
    let next = LocalIndexLogStore::new(&first.root);
    assert_eq!(keys_of(&next), vec!["one".to_string(), "two".to_string()]);
}
