// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Files under a root served from MatrixObject, and the guard that keeps the slab files on the
//! one path that can serve them.

use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use matrixobjectstore_rs::net::InProcessDoor;
use temporalstore_snapshot::object_store::{NetworkedMatrixObject, ObjectStore, DEFAULT_HTTP_BUCKET};

use super::*;
use crate::matrixobject_test_plane::{gateway_over, Shared};

pub(crate) fn matrixobject() -> Arc<dyn ObjectStore> {
    let cluster = Arc::new(Mutex::new(Shared::default()));
    let gateway = gateway_over(&cluster, DEFAULT_HTTP_BUCKET);
    Arc::new(NetworkedMatrixObject::direct(Arc::new(InProcessDoor::new(Arc::new(gateway))), DEFAULT_HTTP_BUCKET))
}

/// A root served from a store for the life of a test; nothing under it exists on disk.
struct Served {
    root: PathBuf,
    _dir: tempfile::TempDir,
}

impl Served {
    fn new(store: &Arc<dyn ObjectStore>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("served");
        serve_root_from_object_store(&root, Arc::clone(store), "root/", None).unwrap();
        Self { root, _dir: dir }
    }

    /// What a new owner does: forget everything held in memory and load the record again.
    fn reopen(&self, store: &Arc<dyn ObjectStore>) {
        stop_serving_root(&self.root);
        serve_root_from_object_store(&self.root, Arc::clone(store), "root/", None).unwrap();
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        stop_serving_root(&self.root);
    }
}

fn names(dir: &Path) -> Vec<(String, bool)> {
    let mut names: Vec<(String, bool)> = list(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name().to_string_lossy().into_owned(), entry.file_type().unwrap().is_dir())
        })
        .collect();
    names.sort();
    names
}

#[test]
fn directories_renames_links_and_removals_on_matrixobject_survive_a_new_owner() {
    let store = matrixobject();
    let served = Served::new(&store);
    let root = served.root.clone();
    let shard = root.join("shard-7");
    let trash = root.join("trash");

    // A file cannot be created in a directory that does not exist, as on disk.
    assert_eq!(open_append(shard.join("a.seg")).unwrap_err().kind(), io::ErrorKind::NotFound);
    create_dir_all(&shard).unwrap();
    create_dir_all(&trash).unwrap();
    let mut file = open_append(shard.join("a.seg")).unwrap();
    file.write_all(b"hello ").unwrap();
    file.write_all(b"world").unwrap();
    drop(file);
    hard_link(shard.join("a.seg"), root.join("anchor")).unwrap();
    rename(shard.join("a.seg"), trash.join("a.seg.deleted")).unwrap();
    let mut doomed = create(shard.join("b.seg")).unwrap();
    doomed.write_all(b"gone").unwrap();
    remove(shard.join("b.seg")).unwrap();
    sync_dir(&shard).unwrap();

    for pass in 0..2 {
        assert_eq!(names(&root), vec![("anchor".into(), false), ("shard-7".into(), true), ("trash".into(), true)], "pass {pass}");
        assert!(names(&shard).is_empty(), "pass {pass}");
        assert_eq!(read(trash.join("a.seg.deleted")).unwrap(), b"hello world");
        assert_eq!(read(root.join("anchor")).unwrap(), b"hello world");
        assert!(same_object(&root.join("anchor"), &trash.join("a.seg.deleted")));
        assert!(!exists(shard.join("b.seg")));
        assert!(metadata(&shard).unwrap().is_dir());
        served.reopen(&store);
    }

    // A linked object stays until its last name goes.
    remove(trash.join("a.seg.deleted")).unwrap();
    assert_eq!(read(root.join("anchor")).unwrap(), b"hello world");
    remove(root.join("anchor")).unwrap();
    served.reopen(&store);
    assert_eq!(names(&root), vec![("shard-7".into(), true), ("trash".into(), true)]);
    assert!(!served.root.exists(), "nothing is written under a served root on disk");
}

fn same_object(a: &Path, b: &Path) -> bool {
    metadata(a).unwrap().identity() == metadata(b).unwrap().identity()
}

#[test]
fn a_truncated_file_on_matrixobject_keeps_its_prefix_and_a_held_handle_follows_it() {
    let store = matrixobject();
    let served = Served::new(&store);
    let path = served.root.join("tail.log");
    let mut file = open_append(&path).unwrap();
    file.write_all(b"0123456789").unwrap();
    let held = open_read(&path).unwrap();
    file.set_len(4).unwrap();
    assert_eq!(held.metadata().unwrap().len(), 4);
    let mut buf = [0u8; 4];
    held.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(&buf, b"0123");
    file.write_all(b"xy").unwrap();
    served.reopen(&store);
    let mut all = Vec::new();
    open_read(&path).unwrap().read_to_end(&mut all).unwrap();
    assert_eq!(all, b"0123xy");
}

#[test]
fn a_second_owner_of_the_same_root_stops_the_first_at_its_next_naming_step() {
    let store = matrixobject();
    let first = Served::new(&store);
    create_dir_all(first.root.join("d")).unwrap();
    let second_dir = tempfile::tempdir().unwrap();
    let second_root = second_dir.path().join("served");
    serve_root_from_object_store(&second_root, Arc::clone(&store), "root/", None).unwrap();
    create_dir_all(second_root.join("e")).unwrap();
    let stale = create_dir_all(first.root.join("f"));
    stop_serving_root(&second_root);
    assert!(stale.is_err(), "the first owner must not swap over the second owner's record");
    first.reopen(&store);
    assert_eq!(names(&first.root), vec![("d".into(), true), ("e".into(), true)]);
}

// ---------------------------------------------------------------------------------------------
// The slab files reach storage only through this module.
// ---------------------------------------------------------------------------------------------

const SLAB_FILES: [(&str, &str); 5] = [
    ("block_store/slab_backend.rs", include_str!("block_store/slab_backend.rs")),
    ("block_store/slab_ids.rs", include_str!("block_store/slab_ids.rs")),
    ("block_store/block_store_append.rs", include_str!("block_store/block_store_append.rs")),
    ("block_store/block_store_read.rs", include_str!("block_store/block_store_read.rs")),
    ("block_store/block_store_paths.rs", include_str!("block_store/block_store_paths.rs")),
];

const FORBIDDEN: [&str; 9] = [
    "std::fs", "fs::", "OpenOptions", "File::", ".exists()", ".try_exists()", "path.metadata()", ".read_dir()", ".canonicalize()",
];

fn direct_calls(name: &str, source: &str) -> (Vec<String>, usize) {
    // The production part: everything before the first test module.
    let production = source.split("\n#[cfg(test)]\nmod ").next().unwrap_or(source);
    let mut offenders = Vec::new();
    let mut lines = 0;
    for (number, line) in production.lines().enumerate() {
        lines += 1;
        let code = line.split("//").next().unwrap_or("");
        if let Some(token) = FORBIDDEN.iter().find(|token| code.contains(*token)) {
            offenders.push(format!("{name}:{}: `{token}` in `{}`", number + 1, line.trim()));
        }
    }
    (offenders, lines)
}

/// No slab file opens, lists, measures, renames or removes anything on its own: every such call
/// goes through `served_storage`, which is what lets a slab root be served from MatrixObject.
#[test]
fn the_slab_files_reach_storage_only_through_served_storage() {
    let mut offenders = Vec::new();
    let mut lines = 0;
    let mut routed = 0;
    for (name, source) in SLAB_FILES {
        let (found, read) = direct_calls(name, source);
        offenders.extend(found);
        lines += read;
        routed += source.matches("crate::served_storage::").count();
    }
    assert!(lines > 1_500, "the guard read only {lines} lines; it is not reading the sources");
    assert!(routed >= 30, "only {routed} calls name served_storage; the guard is reading the wrong files");
    assert!(offenders.is_empty(), "slab storage reached outside served_storage:\n{}", offenders.join("\n"));
}

/// The guard is armed: a line it must refuse is refused, and a comment is not.
#[test]
fn the_slab_storage_guard_refuses_a_direct_call() {
    let (found, _) = direct_calls("x.rs", "fn f() {\n    let file = std::fs::File::open(path)?;\n}\n");
    assert_eq!(found.len(), 1);
    let (found, _) = direct_calls("x.rs", "fn f() {\n    // std::fs::File::open would not be counted\n}\n");
    assert!(found.is_empty());
    let (found, _) = direct_calls("x.rs", "fn f() {}\n#[cfg(test)]\nmod tests {\n    std::fs::read(p);\n}\n");
    assert!(found.is_empty(), "a test module is not production code");
}
