// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Files under a served root (an in-process cluster stands behind it), and the guard that keeps
//! the slab files on the one path that can serve them.

use std::cell::Cell;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::rc::Rc;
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
fn directories_renames_links_and_removals_on_a_served_root_survive_a_new_owner() {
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
fn a_truncated_file_on_a_served_root_keeps_its_prefix_and_a_held_handle_follows_it() {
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

/// A second root path served over the same objects, as another owner would.
struct Owner {
    root: PathBuf,
    _dir: tempfile::TempDir,
}

impl Owner {
    fn load(store: &Arc<dyn ObjectStore>, prefix: &str, take_over: Option<TakeOver>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("served");
        serve_root_from_object_store(&root, Arc::clone(store), prefix, take_over).unwrap();
        Self { root, _dir: dir }
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        stop_serving_root(&self.root);
    }
}

fn object_keys(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
    let (store, prefix) = (Arc::clone(store), format!("{prefix}object-"));
    crate::durable_log::wait(async move { store.list(&prefix).await }).unwrap()
}

fn is_active(name: &str) -> bool {
    name.ends_with(".active")
}

#[test]
fn a_new_owner_takes_over_an_active_file_and_the_old_owners_append_never_reaches_it() {
    let store = matrixobject();
    let old = Owner::load(&store, "take/", Some(is_active));
    let mut appending = open_append(old.root.join("log.active")).unwrap();
    appending.write_all(b"abc").unwrap();
    let mut sealed = open_append(old.root.join("log.sealed")).unwrap();
    sealed.write_all(b"xyz").unwrap();
    let old_active = metadata(old.root.join("log.active")).unwrap().identity();
    let old_sealed = metadata(old.root.join("log.sealed")).unwrap().identity();

    let new = Owner::load(&store, "take/", Some(is_active));
    // The control: only the file the predicate names moved.
    assert_ne!(metadata(new.root.join("log.active")).unwrap().identity(), old_active, "the active file moved to a fresh object");
    assert_eq!(metadata(new.root.join("log.sealed")).unwrap().identity(), old_sealed, "a sealed file stays where it is");

    // The old owner still holds the old object and tries to append to it.
    assert!(appending.write_all(b"zz").is_err(), "the old object is gone, so the append cannot land where the old owner expects");
    drop(old);
    stop_serving_root(&new.root);
    serve_root_from_object_store(&new.root, Arc::clone(&store), "take/", Some(is_active)).unwrap();
    assert_eq!(read(new.root.join("log.active")).unwrap(), b"abc", "the old owner's bytes are in no named file");
    assert_eq!(read(new.root.join("log.sealed")).unwrap(), b"xyz");
    assert_eq!(object_keys(&store, "take/").len(), 2, "whatever the old owner left is swept");
}

// Each data-path scenario below is a helper that reports what it observed. The guarded test
// asserts the property; its `_goes_red_under_its_plant` companion arms the plant that disables
// the one behaviour behind it and asserts the property is violated, so the guard is known to bite.

struct TimesSeen {
    started: SystemTime,
    before: (SystemTime, SystemTime),
    after: (SystemTime, SystemTime),
}

/// A file is written and named, then a new owner loads the root: its (created, modified) both
/// times. Hands back the root, still served, for further steps.
fn times_across_a_reopen(store: &Arc<dyn ObjectStore>) -> (Served, PathBuf, TimesSeen) {
    let served = Served::new(store);
    let path = served.root.join("t.log");
    let started = SystemTime::now() - Duration::from_secs(1);
    let mut file = open_append(&path).unwrap();
    file.write_all(b"0123").unwrap();
    // A naming step writes the record, and with it the time the append set.
    create_dir_all(served.root.join("sync")).unwrap();
    let times = |path: &Path| {
        let seen = metadata(path).unwrap();
        (seen.created().unwrap(), seen.modified().unwrap())
    };
    let before = times(path.as_path());
    served.reopen(store);
    let after = times(path.as_path());
    (served, path, TimesSeen { started, before, after })
}

#[test]
fn creation_and_modification_times_on_a_served_root_are_real_and_survive_a_new_owner() {
    let store = matrixobject();
    let (_served, path, seen) = times_across_a_reopen(&store);
    let (created, modified) = seen.before;
    assert!(created >= seen.started && modified >= created, "created {created:?}, modified {modified:?}, started {:?}", seen.started);
    assert_eq!(seen.after, seen.before, "a new owner reads the recorded times");
    let after = metadata(&path).unwrap();
    assert!(after.is_file() && !after.is_dir());

    // A truncation copies the file to a new object but keeps when it was created.
    open_write(&path).unwrap().set_len(2).unwrap();
    let cut = metadata(&path).unwrap();
    assert_ne!(cut.identity(), after.identity());
    assert_eq!(cut.created().unwrap(), created);
    assert!(cut.modified().unwrap() > modified);
}

#[test]
fn creation_and_modification_times_on_a_served_root_are_real_and_survive_a_new_owner_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_LOAD_FORGETS_TIMES);
    let store = matrixobject();
    let (_served, _path, seen) = times_across_a_reopen(&store);
    assert!(seen.before.0 >= seen.started, "the times are real until a load forgets them");
    assert_eq!(seen.after, (UNIX_EPOCH, UNIX_EPOCH), "under the plant a new owner reads 1970");
}

struct StaleAppend {
    stale_ok: bool,
    fenced: bool,
    other_ok: bool,
    naming_ok: bool,
    second_reads: Vec<u8>,
}

/// Two owners append to one file; the first appends last, from an end the second already moved.
fn a_stale_append() -> StaleAppend {
    let store = matrixobject();
    let first = Owner::load(&store, "two/", None);
    let mut mine = open_append(first.root.join("f")).unwrap();
    mine.write_all(b"aa").unwrap();
    let mut other_file = open_append(first.root.join("g")).unwrap();
    other_file.write_all(b"g1").unwrap();

    let second = Owner::load(&store, "two/", None);
    let mut other = open_append(second.root.join("f")).unwrap();
    other.write_all(b"bb").unwrap();

    let stale_ok = mine.write_all(b"cc").is_ok();
    let fenced = super::served(&first.root).expect("first root served").0.fenced.load(Ordering::SeqCst);
    // A file nobody else touched, whose end the first owner knows exactly.
    let other_ok = other_file.write_all(b"g2").is_ok();
    let naming_ok = create_dir_all(first.root.join("d")).is_ok();
    let second_reads = read(second.root.join("f")).unwrap();
    StaleAppend { stale_ok, fenced, other_ok, naming_ok, second_reads }
}

#[test]
fn an_append_that_lands_past_where_this_owner_expects_fails_and_fences_the_root() {
    let seen = a_stale_append();
    assert!(!seen.stale_ok, "the first owner's append landed after the second's, not where it expected");
    assert!(seen.fenced, "the mismatch fences the root");
    assert!(!seen.other_ok, "a fenced root takes no append");
    assert!(!seen.naming_ok, "a fenced root takes no naming step");
    // The second owner reads the file only as far as it knows it ends.
    assert_eq!(seen.second_reads, b"aabb");
}

#[test]
fn an_append_that_lands_past_where_this_owner_expects_fails_and_fences_the_root_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_NO_APPEND_OFFSET_CHECK);
    let seen = a_stale_append();
    assert!(seen.stale_ok, "without the check the mismatched append reports success");
    assert!(!seen.fenced, "and fences nothing");
    assert!(seen.other_ok, "so the root keeps taking appends");
}

struct RefusedSwap {
    before: Vec<(String, bool)>,
    after: Vec<(String, bool)>,
    refused: bool,
    x_exists: bool,
    first: Served,
}

/// A second owner publishes between the first owner's steps; the first then creates `x`.
fn a_refused_swap(store: &Arc<dyn ObjectStore>) -> RefusedSwap {
    let first = Served::new(store);
    create_dir_all(first.root.join("d")).unwrap();
    open_append(first.root.join("kept")).unwrap().write_all(b"k").unwrap();
    let before = names(&first.root);
    drop(Owner::load(store, "root/", None));
    let refused = create_dir_all(first.root.join("x")).is_err();
    RefusedSwap { before, after: names(&first.root), refused, x_exists: exists(first.root.join("x")), first }
}

#[test]
fn a_refused_swap_leaves_the_owner_as_it_was_and_its_next_step_fails() {
    let store = matrixobject();
    let seen = a_refused_swap(&store);
    assert!(seen.refused);
    assert_eq!(seen.after, seen.before, "a refused swap leaves memory as it was");
    assert!(!seen.x_exists);
    let root = &seen.first.root;
    assert!(create(root.join("y")).is_err());
    assert!(!exists(root.join("y")));
    assert!(remove(root.join("kept")).is_err());
    assert!(exists(root.join("kept")), "a refused removal leaves the name");
    assert_eq!(names(root), seen.before);
}

#[test]
fn a_refused_swap_leaves_the_owner_as_it_was_and_its_next_step_fails_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_MUTATE_BEFORE_SWAP);
    let store = matrixobject();
    let seen = a_refused_swap(&store);
    assert!(seen.refused, "the swap is still refused");
    assert_ne!(seen.after, seen.before, "but memory moved before it");
    assert!(seen.x_exists, "and names a directory no record holds");
}

struct SweepRace {
    old_publish_ok: Option<bool>,
    old_fenced: bool,
    new_load_ok: bool,
    swept: bool,
    reload_ok: bool,
    f_named: bool,
}

/// An old owner creates an object and tries to name it in the middle of a new owner's load,
/// between the fencing swap and the sweep.
fn an_old_owner_names_during_a_load() -> SweepRace {
    let store = matrixobject();
    let old = Arc::new(ServedRoot::load(Arc::clone(&store), "sweep/", None).unwrap());
    let mut next = old.lock().clone();
    let object = old.new_object(&mut next, Bytes::from_static(b"orphan"), None).unwrap();
    next.files.insert("f".to_string(), object);
    let published = Rc::new(Cell::new(None));
    {
        let (old, published) = (Arc::clone(&old), Rc::clone(&published));
        let step: Box<dyn FnOnce()> = Box::new(move || {
            let mut next = next;
            published.set(Some(old.publish(&mut next).is_ok()));
        });
        plants::BETWEEN_FENCE_AND_SWEEP.with(|slot| *slot.borrow_mut() = Some(step));
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    let new_load_ok = serve_root_from_object_store(&root, Arc::clone(&store), "sweep/", None).is_ok();
    plants::BETWEEN_FENCE_AND_SWEEP.with(|slot| slot.borrow_mut().take());
    let swept = !object_keys(&store, "sweep/").iter().any(|key| old.object_of_key(key) == Some(object));
    stop_serving_root(&root);
    let reload_ok = serve_root_from_object_store(&root, Arc::clone(&store), "sweep/", None).is_ok();
    let f_named = reload_ok && exists(root.join("f"));
    stop_serving_root(&root);
    SweepRace { old_publish_ok: published.get(), old_fenced: old.fenced.load(Ordering::SeqCst), new_load_ok, swept, reload_ok, f_named }
}

#[test]
fn a_new_owner_fences_before_it_sweeps_so_an_old_owner_cannot_name_a_swept_object() {
    let seen = an_old_owner_names_during_a_load();
    assert_eq!(seen.old_publish_ok, Some(false), "the old owner must not name an object the new owner is about to sweep");
    assert!(seen.old_fenced);
    assert!(seen.new_load_ok);
    assert!(seen.swept, "the unnamed object was swept");
    assert!(seen.reload_ok, "the root still loads");
    assert!(!seen.f_named);
}

#[test]
fn a_new_owner_fences_before_it_sweeps_so_an_old_owner_cannot_name_a_swept_object_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_SWEEP_BEFORE_FENCE);
    let seen = an_old_owner_names_during_a_load();
    assert_eq!(seen.old_publish_ok, Some(true), "swept before the fence, the old owner names the swept object");
    assert!(seen.swept);
    assert!(!seen.reload_ok, "and the record now names a deleted object, so the root no longer loads");
}

// ---------------------------------------------------------------------------------------------
// The slab files reach storage only through this module.
// ---------------------------------------------------------------------------------------------

const SLAB_FILES: [(&str, &str); 10] = [
    ("block_store/slab_backend.rs", include_str!("block_store/slab_backend.rs")),
    ("block_store/slab_ids.rs", include_str!("block_store/slab_ids.rs")),
    ("block_store/block_store_append.rs", include_str!("block_store/block_store_append.rs")),
    ("block_store/block_store_read.rs", include_str!("block_store/block_store_read.rs")),
    ("block_store/block_store_paths.rs", include_str!("block_store/block_store_paths.rs")),
    ("block_store/owned_writer.rs", include_str!("block_store/owned_writer.rs")),
    ("block_store/durable_namespace.rs", include_str!("block_store/durable_namespace.rs")),
    ("block_store/quarantine_scan.rs", include_str!("block_store/quarantine_scan.rs")),
    ("block_store/block_store_gc.rs", include_str!("block_store/block_store_gc.rs")),
    ("block_store/slab_restore_bindings.rs", include_str!("block_store/slab_restore_bindings.rs")),
];

const FORBIDDEN: [&str; 9] = [
    "std::fs", "fs::", "OpenOptions", "File::", ".exists()", ".try_exists()", "path.metadata()", ".read_dir()", ".canonicalize()",
];

fn direct_calls(name: &str, source: &str) -> (Vec<String>, usize) {
    // The production part: everything before the first test module written inline. A test
    // module declared here but kept in another file (`#[cfg(test)]`, an optional `#[path]`, then
    // `mod name;`) is only its declaration, so those lines are skipped and reading goes on.
    let all: Vec<&str> = source.lines().collect();
    let mut skip = 0;
    let mut offenders = Vec::new();
    let mut lines = 0;
    for (number, line) in all.iter().enumerate() {
        if skip > 0 {
            skip -= 1;
            continue;
        }
        if *line == "#[cfg(test)]" {
            let next = all.get(number + 1).copied().unwrap_or("");
            if next.starts_with("#[path") && all.get(number + 2).is_some_and(|decl| decl.starts_with("mod ") && decl.ends_with(';')) {
                skip = 2;
                continue;
            }
            if next.starts_with("mod ") && next.ends_with(';') {
                skip = 1;
                continue;
            }
            if next.starts_with("mod ") || next.starts_with("#[path") {
                break;
            }
        }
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
    assert!(lines > 6_000, "the guard read only {lines} lines; it is not reading the sources");
    assert!(routed >= 115,"only {routed} calls name served_storage; the guard is reading the wrong files");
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
    // A test module kept in another file is only declared here; what follows is production code.
    let declared = "#[cfg(test)]\n#[path = \"x_tests.rs\"]\nmod tests;\n\nfn f() {\n    std::fs::read(p);\n}\n";
    let (found, lines) = direct_calls("x.rs", declared);
    assert_eq!(found.len(), 1, "the code after a declared test module is still read");
    assert_eq!(lines, 4);
}
