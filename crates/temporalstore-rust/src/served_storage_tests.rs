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
        serve_root_from_object_store(&root, Arc::clone(store), "root/").unwrap();
        Self { root, _dir: dir }
    }

    /// What a new owner does: forget everything held in memory and load the record again.
    fn reopen(&self, store: &Arc<dyn ObjectStore>) {
        stop_serving_root(&self.root);
        serve_root_from_object_store(&self.root, Arc::clone(store), "root/").unwrap();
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
fn directory_encoding_matches_the_persisted_protobuf_format() {
    let first = FileState {
        extents: vec![
            Extent { object: 11, len: 256, sealed: true, charged_pages: 1 },
            Extent { object: 12, len: 0, sealed: false, charged_pages: 0 },
        ],
        created: 250,
        modified: 900,
    };
    let directory = Directory {
        owner_epoch: 2,
        next_object: 37,
        names: BTreeMap::from([("alpha".into(), 1), ("alias".into(), 1), ("é".into(), 2)]),
        dirs: BTreeSet::from(["nested".into()]),
        files: HashMap::from([(1, first), (2, FileState::default())]),
        seals: vec![b"owner-seal".to_vec(), Vec::new()],
        ..Directory::default()
    };
    let record = |name: &str| ServedFileRecord {
        name: name.into(),
        file: 1,
        extents: vec![
            ServedExtentRecord { object: 11, len: 256, sealed: true },
            ServedExtentRecord { object: 12, len: 0, sealed: false },
        ],
        created_unix_micros: 250,
        modified_unix_micros: 900,
    };
    let expected = ServedDirectoryRecord {
        next_object: 37,
        files: vec![
            record("alias"), record("alpha"),
            ServedFileRecord { name: "é".into(), file: 2, ..ServedFileRecord::default() },
        ],
        dirs: vec!["nested".into()],
        owner_epoch: 2,
        seals: vec![b"owner-seal".to_vec(), Vec::new()],
    };
    assert_eq!(directory.record(), expected.encode_to_vec());
    assert_eq!(Directory::default().record(), ServedDirectoryRecord::default().encode_to_vec());
}

#[test]
fn a_wal_roll_publishes_both_pieces_in_one_swap_and_survives_reopen() {
    let store = matrixobject();
    let served = Served::new(&store);
    let active = served.root.join("active");
    let sealed = served.root.join("sealed");
    let mut old = open_append(&active).unwrap();
    old.write_all(b"old durable records").unwrap();
    old.sync_all().unwrap();

    let before = root_counters(&served.root);
    assert!(roll_wal_with_header(&active, &sealed, b"new header").unwrap());
    let after = root_counters(&served.root);
    assert_eq!(after.directory_swaps - before.directory_swaps, 1);
    assert_eq!(after.object_creates - before.object_creates, 1);
    assert_eq!(after.append_requests, before.append_requests);
    assert_eq!(read(&sealed).unwrap(), b"old durable records");
    assert_eq!(read(&active).unwrap(), b"new header");
    assert_eq!(
        roll_wal_with_header(&active, &sealed, b"cannot replace a sealed piece")
            .unwrap_err()
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    drop(old);

    served.reopen(&store);
    assert_eq!(read(&sealed).unwrap(), b"old durable records");
    let mut reopened = open_append(&active).unwrap();
    reopened.write_all(b" and records").unwrap();
    reopened.sync_all().unwrap();
    assert_eq!(read(&active).unwrap(), b"new header and records");
}

#[test]
fn a_wal_roll_refused_by_the_next_owner_never_publishes_the_staged_header() {
    let store = matrixobject();
    let served = Served::new(&store);
    let active = served.root.join("active");
    let sealed = served.root.join("sealed");
    let mut old = open_append(&active).unwrap();
    old.write_all(b"old durable records").unwrap();
    old.sync_all().unwrap();
    drop(Owner::load(&store, "root/"));

    assert!(roll_wal_with_header(&active, &sealed, b"staged header").is_err());
    assert!(old.write_all(b" stale writer").is_err());
    drop(old);
    served.reopen(&store);
    assert!(!exists(&sealed));
    assert_eq!(read(&active).unwrap(), b"old durable records");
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
    serve_root_from_object_store(&second_root, Arc::clone(&store), "root/").unwrap();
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
    fn load(store: &Arc<dyn ObjectStore>, prefix: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("served");
        serve_root_from_object_store(&root, Arc::clone(store), prefix).unwrap();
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

struct LateAppend {
    late_ok: bool,
    log: Vec<u8>,
    other: Vec<u8>,
    log_extents: usize,
}

/// An owner appends to two files; a new owner loads the root and continues one of them; the old
/// owner, not yet aware, appends again. A third load reads both files.
fn an_old_owner_appends_after_a_new_owner_loads() -> LateAppend {
    let store = matrixobject();
    let old = Owner::load(&store, "take/");
    let mut appending = open_append(old.root.join("log")).unwrap();
    appending.write_all(b"abc").unwrap();
    open_append(old.root.join("other")).unwrap().write_all(b"xyz").unwrap();

    let new = Owner::load(&store, "take/");
    let late_ok = appending.write_all(b"zz").is_ok();
    open_append(new.root.join("log")).unwrap().write_all(b"de").unwrap();
    drop(old);
    stop_serving_root(&new.root);
    serve_root_from_object_store(&new.root, Arc::clone(&store), "take/").unwrap();
    let log = read(new.root.join("log")).unwrap();
    let other = read(new.root.join("other")).unwrap();
    let (served, name) = super::served(&new.root.join("log")).expect("served");
    let file = served.file_named(&name).unwrap();
    let log_extents = served.lock().files[&file].extents.len();
    LateAppend { late_ok, log, other, log_extents }
}

#[test]
fn every_append_an_old_owner_was_told_succeeded_is_in_the_file_after_a_new_owner_loads() {
    let seen = an_old_owner_appends_after_a_new_owner_loads();
    assert!(!seen.late_ok, "the new owner's seal moved the end, so the old owner's late append is refused");
    assert_eq!(seen.log, b"abcde", "the file is what the old owner wrote before the load, then what the new owner wrote");
    assert_eq!(seen.other, b"xyz", "a file nobody appended to after the load reads as it was");
    assert_eq!(seen.log_extents, 2, "the old owner's bytes stay in their object; nothing was copied");
}

#[test]
fn every_append_an_old_owner_was_told_succeeded_is_in_the_file_after_a_new_owner_loads_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_SEAL_WITHOUT_MARK);
    let seen = an_old_owner_appends_after_a_new_owner_loads();
    assert!(seen.late_ok, "with nothing appended at the load, the old owner's late append lands where it expects");
    assert_eq!(seen.log, b"abcde", "and is in no file: an append reported done is lost");
}

struct StoppedLoad {
    stopped: bool,
    stale_ok: bool,
    log: Vec<u8>,
}

/// A load seals the open file and stops before it records where; the old owner appends again;
/// then another load reads the file.
fn a_load_that_stops_after_sealing() -> StoppedLoad {
    let store = matrixobject();
    let old = Owner::load(&store, "stop/");
    let mut appending = open_append(old.root.join("log")).unwrap();
    appending.write_all(b"abc").unwrap();
    let stopped = {
        let _stop = plants::Armed::new(&plants::STOP_AFTER_SEALING);
        let dir = tempfile::tempdir().unwrap();
        serve_root_from_object_store(&dir.path().join("served"), Arc::clone(&store), "stop/").is_err()
    };
    let stale_ok = appending.write_all(b"zz").is_ok();
    drop(old);
    let next = Owner::load(&store, "stop/");
    StoppedLoad { stopped, stale_ok, log: read(next.root.join("log")).unwrap() }
}

#[test]
fn a_file_ends_at_the_seal_of_a_load_that_stopped_before_recording_it() {
    let seen = a_load_that_stops_after_sealing();
    assert!(seen.stopped);
    assert!(!seen.stale_ok, "the stopped load's seal moved the end, so the old owner's append is refused");
    assert_eq!(seen.log, b"abc", "the file ends where the stopped load's seal starts");
}

#[test]
fn a_file_ends_at_the_seal_of_a_load_that_stopped_before_recording_it_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_IGNORE_EARLIER_SEALS);
    let seen = a_load_that_stops_after_sealing();
    assert!(seen.stopped && !seen.stale_ok);
    assert!(seen.log.starts_with(b"abc") && seen.log.len() > 3, "the earlier seal and the refused bytes read as part of the file");
}

#[test]
fn a_file_reads_across_its_extents_and_a_truncation_cuts_inside_one() {
    let store = matrixobject();
    let served = Served::new(&store);
    let path = served.root.join("f");
    open_append(&path).unwrap().write_all(b"0123").unwrap();
    served.reopen(&store);
    open_append(&path).unwrap().write_all(b"4567").unwrap();
    served.reopen(&store);
    let mut file = open_append(&path).unwrap();
    file.write_all(b"89").unwrap();
    let mut buf = [0u8; 6];
    file.read_exact_at(&mut buf, 2).unwrap();
    assert_eq!(&buf, b"234567", "a read crosses from one extent into the next");
    file.set_len(6).unwrap();
    file.write_all(b"x").unwrap();
    served.reopen(&store);
    assert_eq!(read(&path).unwrap(), b"012345x");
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

    // A truncation copies the retained bytes to a new underlying object, but identity() is
    // keyed on the file's own slot, not its extents -- it answers "is this still the same
    // file", which a truncation never changes, not "does it still hold the same object", which
    // it does. That's the contract the one real caller (same_observed_wal_metadata, detecting a
    // path replaced out from under it) needs: a legitimate truncation of the SAME file must not
    // read as a different one.
    open_write(&path).unwrap().set_len(2).unwrap();
    let cut = metadata(&path).unwrap();
    assert_eq!(cut.identity(), after.identity());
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
    let first = Owner::load(&store, "two/");
    let mut mine = open_append(first.root.join("f")).unwrap();
    mine.write_all(b"aa").unwrap();
    let mut other_file = open_append(first.root.join("g")).unwrap();
    other_file.write_all(b"g1").unwrap();

    let second = Owner::load(&store, "two/");
    let mut other = open_append(second.root.join("f")).unwrap();
    other.write_all(b"bb").unwrap();

    let stale_ok = mine.write_all(b"cc").is_ok();
    let fenced = super::served(&first.root).expect("first root served").0.fenced.load(Ordering::SeqCst);
    // Another file of the first owner's: a fenced root takes no append to any file.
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
    drop(Owner::load(store, "root/"));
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
    let old = Arc::new(ServedRoot::load(Arc::clone(&store), "sweep/").unwrap());
    let mut next = old.lock().clone();
    let object = old.new_object(&mut next, Bytes::from_static(b"orphan")).unwrap();
    let file = next.new_file();
    next.files.get_mut(&file).unwrap().extents.push(Extent { object, len: 6, sealed: false, charged_pages: 0 });
    next.names.insert("f".to_string(), file);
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
    let new_load_ok = serve_root_from_object_store(&root, Arc::clone(&store), "sweep/").is_ok();
    plants::BETWEEN_FENCE_AND_SWEEP.with(|slot| slot.borrow_mut().take());
    let swept = !object_keys(&store, "sweep/").iter().any(|key| old.object_of_key(key) == Some(object));
    stop_serving_root(&root);
    let reload_ok = serve_root_from_object_store(&root, Arc::clone(&store), "sweep/").is_ok();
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

/// How many of a file's bytes have reached the store (its extents, not what is held unwritten).
fn written_len(path: &Path) -> u64 {
    let (served, name) = super::served(path).expect("served");
    let file = served.file_named(&name).unwrap();
    let written = served.lock().files[&file].len();
    written
}

struct Batched {
    written_after_small: u64,
    seen_after_small: Vec<u8>,
    written_after_sync: u64,
    written_after_batch: u64,
    after_crash: Vec<u8>,
}

/// A batched root: a small append, a sync, a batch's worth, an unsynced tail, then a crash and a
/// reload.
fn appends_on_a_batched_root() -> Batched {
    let store = matrixobject();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    let path = root.join("slab");
    serve_root_from_object_store_batched(&root, Arc::clone(&store), "batch/").unwrap();
    let mut file = open_append(&path).unwrap();
    file.write_all(b"abc").unwrap();
    let written_after_small = written_len(&path);
    let seen_after_small = read(&path).unwrap();
    file.sync_data().unwrap();
    let written_after_sync = written_len(&path);
    file.write_all(&vec![7u8; COMMIT_BATCH_BYTES]).unwrap();
    let written_after_batch = written_len(&path);
    file.write_all(b"tail").unwrap();
    drop_serving_root_unwritten(&root);
    serve_root_from_object_store_batched(&root, Arc::clone(&store), "batch/").unwrap();
    let after_crash = read(&path).unwrap();
    stop_serving_root(&root);
    Batched { written_after_small, seen_after_small, written_after_sync, written_after_batch, after_crash }
}

#[test]
fn a_batched_root_writes_appends_at_a_sync_or_a_full_batch_and_a_crash_keeps_every_synced_byte() {
    let seen = appends_on_a_batched_root();
    assert_eq!(seen.written_after_small, 0, "a small append waits for the sync");
    assert_eq!(seen.seen_after_small, b"abc", "while it waits, a reader in this process sees it");
    assert_eq!(seen.written_after_sync, 3, "the sync writes it");
    assert_eq!(seen.written_after_batch, 3 + COMMIT_BATCH_BYTES as u64, "a full batch is written without a sync");
    let mut expected = b"abc".to_vec();
    expected.extend(vec![7u8; COMMIT_BATCH_BYTES]);
    assert_eq!(seen.after_crash, expected, "after a crash, every synced byte is there and the unsynced tail is not");
}

#[test]
fn a_batched_root_writes_appends_at_a_sync_or_a_full_batch_and_a_crash_keeps_every_synced_byte_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_SYNC_LEAVES_UNWRITTEN);
    let seen = appends_on_a_batched_root();
    assert_eq!(seen.written_after_sync, 0, "a sync that writes nothing leaves a synced append out of the store");
}

#[test]
fn a_batched_root_holds_small_appends_back() {
    let seen = appends_on_a_batched_root();
    assert_eq!(seen.written_after_small, 0, "one request per sync, not one per record");
}

#[test]
fn a_batched_root_holds_small_appends_back_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_WRITE_EVERY_APPEND);
    let seen = appends_on_a_batched_root();
    assert_eq!(seen.written_after_small, 3, "writing every append at once sends one request per record");
}

#[test]
fn a_batched_root_writes_what_it_holds_before_a_truncation_and_when_it_stops() {
    let store = matrixobject();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    let path = root.join("slab");
    serve_root_from_object_store_batched(&root, Arc::clone(&store), "stops/").unwrap();
    let mut file = open_append(&path).unwrap();
    file.write_all(b"0123456789").unwrap();
    file.set_len(4).unwrap();
    assert_eq!(read(&path).unwrap(), b"0123", "a truncation cuts held bytes like written ones");
    file.write_all(b"xy").unwrap();
    stop_serving_root(&root);
    serve_root_from_object_store_batched(&root, Arc::clone(&store), "stops/").unwrap();
    assert_eq!(read(&path).unwrap(), b"0123xy", "stopping writes what the root still held");
    remove(&path).unwrap();
    stop_serving_root(&root);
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

// ---------------------------------------------------------------------------------------------
// Request counters.
// ---------------------------------------------------------------------------------------------

/// What one root has sent its store so far.
fn root_counters(path: &Path) -> ServedStorageCounters {
    let (served, _) = super::served(path).expect("served");
    served.counters()
}

struct Requests {
    after_small_writes: ServedStorageCounters,
    after_sync: ServedStorageCounters,
    opened: ServedStorageCounters,
}

/// Three small appends of three bytes, then a sync, on a root served batched or not.
fn three_small_appends_then_a_sync(batched: bool) -> Requests {
    let store = matrixobject();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    let path = root.join("slab");
    if batched {
        serve_root_from_object_store_batched(&root, Arc::clone(&store), "count/").unwrap();
    } else {
        serve_root_from_object_store(&root, Arc::clone(&store), "count/").unwrap();
    }
    let mut file = open_append(&path).unwrap();
    let opened = root_counters(&path);
    for _ in 0..3 {
        file.write_all(b"abc").unwrap();
    }
    assert_eq!(read(&path).unwrap(), b"abcabcabc");
    let after_small_writes = root_counters(&path);
    file.sync_data().unwrap();
    assert_eq!(read(&path).unwrap(), b"abcabcabc");
    let after_sync = root_counters(&path);
    stop_serving_root(&root);
    Requests { after_small_writes, after_sync, opened }
}

#[test]
fn a_batched_root_counts_one_append_for_the_syncs_three_records() {
    let seen = three_small_appends_then_a_sync(true);
    assert_eq!(seen.after_small_writes, seen.opened, "three held appends sent nothing");
    let sync = ServedStorageCounters {
        append_requests: seen.after_sync.append_requests - seen.after_small_writes.append_requests,
        append_bytes: seen.after_sync.append_bytes - seen.after_small_writes.append_bytes,
        sync_writes: seen.after_sync.sync_writes - seen.after_small_writes.sync_writes,
        object_creates: seen.after_sync.object_creates - seen.after_small_writes.object_creates,
        directory_swaps: seen.after_sync.directory_swaps - seen.after_small_writes.directory_swaps,
        seal_appends: 0,
    };
    assert_eq!(
        sync,
        ServedStorageCounters { append_requests: 1, append_bytes: 9, sync_writes: 1, object_creates: 1, directory_swaps: 1, seal_appends: 0 },
        "the sync wrote the three records as one append to one new object"
    );
}

#[test]
fn a_batched_root_counts_one_append_for_the_syncs_three_records_goes_red_under_its_plant() {
    let _plant = plants::Armed::new(&plants::PLANT_WRITE_EVERY_APPEND);
    let seen = three_small_appends_then_a_sync(true);
    assert_eq!(
        seen.after_small_writes.append_requests - seen.opened.append_requests,
        3,
        "writing every append at once sends one request per record, and the counter says so"
    );
}

#[test]
fn a_root_that_writes_every_append_counts_one_request_per_record_and_no_sync_writes() {
    let seen = three_small_appends_then_a_sync(false);
    assert_eq!(seen.after_sync.append_requests - seen.opened.append_requests, 3, "one request per record");
    assert_eq!(seen.after_sync.append_bytes - seen.opened.append_bytes, 9);
    assert_eq!(seen.after_sync.sync_writes, 0, "nothing was held, so no sync wrote anything");
}

#[test]
fn the_process_totals_cover_a_root_and_a_load_counts_its_seals() {
    let before = served_storage_counters();
    let seen = three_small_appends_then_a_sync(true);
    let after = served_storage_counters();
    assert!(
        after.append_requests - before.append_requests >= seen.after_sync.append_requests,
        "the process total includes this root's appends"
    );
    let store = matrixobject();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    serve_root_from_object_store(&root, Arc::clone(&store), "seals/").unwrap();
    let mut file = open_append(&root.join("log")).unwrap();
    file.write_all(b"x").unwrap();
    drop(file);
    stop_serving_root(&root);
    serve_root_from_object_store(&root, Arc::clone(&store), "seals/").unwrap();
    assert_eq!(root_counters(&root.join("log")).seal_appends, 1, "the reload sealed the one open extent");
    stop_serving_root(&root);
}
