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
    matrixobject_over(&cluster)
}

pub(crate) fn matrixobject_over(cluster: &Arc<Mutex<Shared>>) -> Arc<dyn ObjectStore> {
    let gateway = gateway_over(cluster, DEFAULT_HTTP_BUCKET);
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

#[test]
fn matrixobject_index_candidates_keep_both_suffixes_and_matching_directories() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let dir = mount.root.join("index");
    let bad = "shard-7.indexlog.1-2-3.bin";
    create_dir_all(dir.join(bad)).unwrap();
    create(dir.join(bad).join("nested")).unwrap();
    for name in ["shard-7.indexlog.2-3-4.jsonl", "shard-7.indexlog.3-4-5.bin",
                 "shard-70.indexlog.2-3-4.bin", "shard-7.indexlogX", "shard-7.wal"] {
        create(dir.join(name)).unwrap();
    }
    create(mount.root.join("shard-7.indexlog.bin")).unwrap();
    for _ in 0..2 {
        let found = list_candidates(&dir, "shard-7.indexlog.").unwrap().map(|entry| {
            let entry = entry.unwrap();
            (entry.path(), entry.file_type().unwrap().is_dir())
        }).collect::<Vec<_>>();
        assert_eq!(found, vec![
            (dir.join(bad), true),
            (dir.join("shard-7.indexlog.2-3-4.jsonl"), false),
            (dir.join("shard-7.indexlog.3-4-5.bin"), false),
        ]);
        assert_eq!(names(&dir).len(), 6);
        mount.reopen(&store);
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        stop_serving_root(&self.root);
    }
}

#[test]
fn sealed_prefix_preserves_directory_bytes_for_aliases_and_varint_boundaries() {
    for count in [7usize, 8, 9, 128, 2048] {
        for open in [false, true] {
            let mut state = FileState::default();
            for i in 0..count {
                let start = state.len();
                state.extents_mut().push(Extent {
                    charged_pages: 0,
                    object: i as u64,
                    start,
                    len: [0, 127, 128, 16_384][i % 4],
                    sealed: true,
                });
            }
            if open {
                let start = state.len();
                state.extents_mut().push(Extent {
                    charged_pages: 0,
                    object: u64::MAX, start, len: 33, sealed: false,
                });
                state.modified = u64::MAX;
            }
            let mut directory = Directory::default();
            directory.names.insert("alias".into(), 0);
            directory.names.insert("é".repeat(128), 0);
            directory.files.insert(0, state);
            let plain = directory.record();
            let state = directory.files.get_mut(&0).unwrap();
            state.encode_sealed_prefix();
            assert_eq!(state.sealed_prefix.is_some(), count >= 8);
            assert_eq!(directory.record(), plain);
            let decoded = ServedDirectoryRecord::decode(plain.as_slice()).unwrap();
            assert_eq!(decoded.files.len(), 2);
            assert_eq!(decoded.files[0].extents.len(), count + usize::from(open));
            assert_eq!(decoded.encode_to_vec(), directory.record());
        }
    }
}

#[test]
fn extent_lookup_skips_empty_objects_at_the_requested_boundary() {
    let state = FileState {
        extents: Arc::new(vec![
            Extent { charged_pages: 0, start: 0, object: 1, len: 0, sealed: true },
            Extent { charged_pages: 0, start: 0, object: 2, len: 3, sealed: true },
            Extent { charged_pages: 0, start: 3, object: 3, len: 0, sealed: true },
            Extent { charged_pages: 0, start: 3, object: 4, len: 5, sealed: true },
            Extent { charged_pages: 0, start: 8, object: 5, len: 0, sealed: false },
        ]),
        ..FileState::default()
    };
    assert_eq!(state.len(), 8);
    for offset in 0..8 {
        assert_eq!(state.from_offset(offset)[0].object, if offset < 3 { 2 } else { 4 });
    }
    assert!(state.from_offset(8).is_empty());
    assert!(state.from_offset(u64::MAX).is_empty());
}

#[test]
fn matrixobject_directory_swaps_share_only_unchanged_extent_histories() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let path = mount.root.join("log");
    let peer = mount.root.join("peer");
    for n in 0..9u8 {
        if n > 0 { mount.reopen(&store); }
        let mut file = open_append(&path).unwrap();
        file.write_all(&[n]).unwrap();
        file.sync_all().unwrap();
    }
    let (owner, name) = super::served(&path).unwrap();
    let before = owner.lock().clone();
    let id = before.names[&name];
    let base = &before.files[&id];
    let compare = |directory: &Directory| {
        let mut plain = directory.clone();
        for (_, state) in plain.files.iter_mut() {
            state.sealed_prefix = None;
        }
        assert_eq!(directory.record(), plain.record());
    };
    compare(&before);
    assert_eq!(base.sealed_prefix.as_ref().unwrap().count, 8);
    assert_eq!(base.extents.len(), 9);
    assert_eq!(base.from_offset(8).len(), 1);
    assert!(base.from_offset(9).is_empty());
    let mut span = [0; 4];
    open_read(&path).unwrap().read_exact_at(&mut span, 3).unwrap();
    assert_eq!(span, [3, 4, 5, 6]);
    let encoded = before.record();
    let mut other = create(&peer).unwrap();
    other.write_all(b"peer").unwrap();
    other.sync_all().unwrap();
    drop(other);
    let staged = owner.lock().clone();
    let peer_id = staged.names["peer"];
    assert!(Arc::ptr_eq(&base.extents, &staged.files[&id].extents));
    let mut log = open_append(&path).unwrap();
    log.write_all(&[9]).unwrap();
    log.sync_all().unwrap();
    drop(log);
    let appended = owner.lock().clone();
    compare(&appended);
    assert!(Arc::ptr_eq(base.sealed_prefix.as_ref().unwrap(),
        appended.files[&id].sealed_prefix.as_ref().unwrap()));
    assert_eq!(base.len(), 9);
    assert_eq!(appended.files[&id].len(), 10);
    assert!(!Arc::ptr_eq(&base.extents, &appended.files[&id].extents));
    assert!(Arc::ptr_eq(&staged.files[&peer_id].extents, &appended.files[&peer_id].extents));
    open_write(&path).unwrap().set_len(3).unwrap();
    assert_eq!(appended.files[&id].len(), 10);
    let truncated = owner.lock().clone();
    assert!(truncated.files[&id].sealed_prefix.is_none());
    compare(&truncated);
    assert_eq!(before.record(), encoded);
    mount.reopen(&store);
    assert_eq!(read(&path).unwrap(), vec![0, 1, 2]);
    assert_eq!(read(&peer).unwrap(), b"peer");
}

#[test]
fn matrixobject_wal_tail_identity_tracks_alias_writes_replacement_and_remount() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let path = mount.root.join("sealed");
    let peer = mount.root.join("peer");
    let put = |path: &std::path::Path, bytes: &[u8]| {
        let mut f = create(path).unwrap();
        f.write_all(bytes).unwrap();
        f.sync_all().unwrap();
    };
    put(&path, b"abcd");
    let capture = || ServedFileVersion::capture(&path).unwrap();
    let before = capture();
    put(&peer, b"x");
    let named = capture();
    assert!(before.same_contents(&named));
    assert!(!before.unchanged_during_read(&named));
    let alias = mount.root.join("alias");
    hard_link(&path, &alias).unwrap();
    let mut f = open_append(&alias).unwrap();
    f.write_all(b"x").unwrap();
    assert!(ServedFileVersion::capture(&path).is_none_or(|now| !named.same_contents(&now)));
    f.sync_all().unwrap();
    drop(f);
    let appended = capture();
    assert!(!named.same_contents(&appended));
    open_write(&path).unwrap().set_len(4).unwrap();
    let cut = capture();
    assert!(!before.same_contents(&cut));
    remove(&path).unwrap();
    put(&path, b"efgh");
    let replaced = capture();
    assert!(!cut.same_contents(&replaced));
    mount.reopen(&store);
    assert!(!replaced.same_contents(&capture()));
}

#[test]
fn matrixobject_index_listing_releases_directory_before_visiting_names() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let dir = mount.root.join("inventory");
    create_dir_all(&dir).unwrap();
    let first = dir.join("shard-7.indexlog.1-2-3.bin");
    let moved = dir.join("shard-7.indexlog.4-5-6.jsonl");
    let new_dir = dir.join("shard-7.indexlog.7-8-9.bin");
    let peer = dir.join("shard-70.indexlog.1-2-3.bin");
    drop(create(&first).unwrap());
    drop(create(&peer).unwrap());
    let (root, _) = super::served(&first).unwrap();
    let from = first.clone();
    let to = moved.clone();
    let added = new_dir.clone();
    LIST_CAPTURED.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            assert!(root.directory.try_lock().is_ok());
            rename(&from, &to).unwrap();
            create_dir_all(&added).unwrap();
            drop(create(added.join("nested")).unwrap());
        }));
    });
    let candidates = || list_candidates(&dir, "shard-7.indexlog.").unwrap().map(|entry| {
        let entry = entry.unwrap();
        (entry.path(), entry.file_type().unwrap().is_dir())
    }).collect::<Vec<_>>();
    assert_eq!(candidates(), vec![(first, false)]);
    LIST_CAPTURED.with(|hook| assert!(hook.borrow().is_none()));
    assert_eq!(candidates(), vec![(new_dir, true), (moved, false)]);
    assert!(exists(&peer));
    assert_eq!(list_candidates(&dir.join("missing"), "shard-7.indexlog.").err().unwrap().kind(),
        io::ErrorKind::NotFound);
}

#[test]
fn matrixobject_name_snapshot_tracks_mutations_but_survives_content_writes() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let path = mount.root.join("active");
    let sealed = mount.root.join("sealed");
    let mut file = create(&path).unwrap();
    let snapshot = || served_names(&mount.root).unwrap();
    let before = snapshot();
    file.write_all(b"one").unwrap();
    file.sync_all().unwrap();
    assert!(before.token().ptr_eq(&snapshot().token()));
    rename(&path, &sealed).unwrap();
    let renamed = snapshot();
    assert!(!before.token().ptr_eq(&renamed.token()));
    assert_eq!(before.children(&mount.root, "").next().unwrap().path(), path);
    assert_eq!(renamed.children(&mount.root, "").next().unwrap().path(), sealed);
    mount.reopen(&store);
    let reopened = snapshot();
    assert!(!renamed.token().ptr_eq(&reopened.token()));
    remove(&sealed).unwrap();
    assert!(!reopened.token().ptr_eq(&snapshot().token()));
    assert_eq!(snapshot().children(&mount.root, "").count(), 0);
}

#[test]
fn matrixobject_refused_directory_swap_keeps_the_last_accepted_bytes() {
    let store = matrixobject();
    let seen = a_refused_swap(&store);
    assert!(seen.refused);
    let (owner, _) = served(&seen.first.root).unwrap();
    {
        let held = owner.lock();
        assert!(held.cached_dirs().is_some());
        assert!(held.dirs.contains("d"));
        assert!(!held.dirs.contains("x"));
        let (encoded, _, range) = held.encode_directory(true);
        assert_eq!(held.cached_dirs().unwrap().as_ref(), &encoded[range]);
        // Appending to an open extent can change the next file length
        // without publishing it. Compare just the accepted directory list.
        let accepted = held.written.as_ref().unwrap();
        let decoded = ServedDirectoryRecord::decode(accepted.as_ref()).unwrap();
        assert_eq!(decoded.dirs, vec!["d".to_owned()]);
        assert!(accepted.as_ref().as_ptr_range().contains(&held.cached_dirs().unwrap().as_ptr()));
        assert_eq!(encoded, held.record());
    }
    drop(owner);
    seen.first.reopen(&store);
    assert_eq!(names(&seen.first.root), seen.before);
    assert_eq!(read(seen.first.root.join("kept")).unwrap(), b"k");
    create_dir_all(seen.first.root.join("y")).unwrap();
    seen.first.reopen(&store);
    assert!(exists(seen.first.root.join("d")));
    assert!(exists(seen.first.root.join("y")));
    assert!(!exists(seen.first.root.join("x")));
}

#[test]
fn unchanged_subdirectories_reuse_only_the_current_publication() {
    fn commit(dir: &mut Directory) {
        let (wire, blocks, range) = dir.encode_directory(true);
        assert_eq!(wire, dir.record());
        let record = Bytes::from(wire);
        dir.accept_record(record.clone(), blocks, range.clone());
        let cached = dir.cached_dirs().unwrap();
        assert_eq!(cached.as_ref(), &record[range.clone()]);
        if !range.is_empty() {
            assert_eq!(cached.as_ptr(), record[range].as_ptr());
        }
    }
    let mut live = Directory::default();
    commit(&mut live);
    for n in 0..4096 {
        live.dirs.insert(format!("shard-{n:04}"));
    }
    assert!(live.cached_dirs().is_none());
    commit(&mut live);
    let previous = live.cached_dirs().unwrap().clone();
    let file = live.new_file();
    live.names.insert("shard-0001/active".into(), file);
    live.owner_epoch = 128;
    live.seals.push(vec![7; 128]);
    assert_eq!(live.cached_dirs().unwrap().as_ptr(), previous.as_ptr());
    commit(&mut live);
    assert_ne!(live.cached_dirs().unwrap().as_ptr(), previous.as_ptr());

    let mut rejected = live.clone();
    rejected.dirs.remove("shard-4095");
    rejected.dirs.insert("shard-4096".into());
    assert!(rejected.cached_dirs().is_none());
    let (wire, _, _) = rejected.encode_directory(true);
    assert_eq!(wire, rejected.record());
    assert_ne!(wire, live.record());
    drop(rejected);
    assert_eq!(live.cached_dirs().unwrap(), &previous);
    live.dirs.remove("shard-0000");
    assert!(live.cached_dirs().is_none());
    commit(&mut live);
    live.dirs.clear();
    commit(&mut live);
    assert!(live.cached_dirs().unwrap().is_empty());
}

#[test]
fn directory_sparse_survivors_share_blocks_after_collection() {
    fn publish(dir: &mut Directory) {
        let (wire, blocks, dirs) = dir.encode_directory(true);
        assert_eq!(wire, dir.record());
        assert_eq!(blocks.iter().map(|b| b.count).sum::<usize>(), dir.names.len());
        assert!(blocks.iter().all(|b| (1..=64).contains(&b.count)));
        assert!(blocks.windows(2).all(|w| w[0].count + w[1].count > 64));
        dir.accept_record(Bytes::from(wire), blocks, dirs);
    }
    let mut dir = Directory::default();
    for n in 0..4096 {
        let file = dir.new_file();
        dir.names.insert(format!("p{n:04}"), file);
    }
    publish(&mut dir);
    assert_eq!(dir.encoded_names.len(), 64);
    // Keep the last name in each old range, alternating dirty and clean
    // ranges in the first pass so the second pass must merge both kinds.
    for pass in [0, 1] {
        for n in 0..4096 {
            if n / 64 % 2 == pass && n % 64 != 63 {
                let file = dir.names.remove(&format!("p{n:04}")).unwrap();
                dir.release(file);
            }
        }
        publish(&mut dir);
    }
    assert_eq!(dir.encoded_names.len(), 1);
    assert_eq!(dir.encoded_names[0].count, 64);
    for name in ["a", "p0127!", "p4000", "z"] {
        let file = dir.new_file();
        dir.names.insert(name.into(), file);
        publish(&mut dir);
    }
    assert_eq!(dir.encoded_names.len(), 2);
}

#[test]
fn directory_cached_blocks_match_full_encoding_after_mutations_and_failed_swap() {
    fn commit(dir: &mut Directory) {
        let (bytes, blocks, dirs) = dir.encode_directory(true);
        assert_eq!(bytes, dir.record());
        dir.accept_record(Bytes::from(bytes), blocks, dirs);
    }
    let mut dir = Directory::default();
    for n in 0..256 {
        let file = dir.new_file();
        dir.names.insert(format!("p{n:04}"), file);
    }
    let file = dir.names["p0017"];
    dir.add_alias(file);
    dir.names.insert("z".into(), file);
    commit(&mut dir);
    assert_eq!(dir.encoded_names.len(), 5);
    let old = dir.encoded_names.clone();
    dir.files.get_mut(&file).unwrap().modified += 1;
    dir.names.touch(file);
    let mut rejected = dir.clone();
    let removed = rejected.names.remove("p0127").unwrap();
    rejected.release(removed);
    let (wire, _, _) = rejected.encode_directory(true);
    assert_eq!(wire, rejected.record());
    drop(rejected);
    assert!(dir.names.contains_key("p0127"));
    commit(&mut dir);
    for (i, block) in dir.encoded_names.iter().enumerate() {
        assert_eq!(Arc::ptr_eq(&old[i].last, &block.last), (1..4).contains(&i));
    }
    for n in 64..128 {
        let removed = dir.names.remove(&format!("p{n:04}")).unwrap();
        dir.release(removed);
    }
    commit(&mut dir);
    for key in ["a", "p0063!", "p0127", "p0128!", "zz", "Ω"] {
        let file = dir.new_file();
        dir.names.insert(key.into(), file);
        commit(&mut dir);
    }
    let moved = dir.names.remove("z").unwrap();
    dir.names.insert("b".into(), moved);
    commit(&mut dir);
    let names = dir.names.keys().cloned().collect::<Vec<_>>();
    for name in names {
        let removed = dir.names.remove(&name).unwrap();
        dir.release(removed);
    }
    commit(&mut dir);
    assert!(dir.encoded_names.is_empty());
}

#[test]
fn directory_staging_shares_inventory_and_discards_unpublished_changes() {
    let mut live = Directory::default();
    for n in 0..4096 {
        let file = live.new_file();
        live.names.insert(format!("log-{n:05}"), file);
        live.dirs.insert(format!("dir-{n:05}"));
    }
    let original = live.record();
    let old = Arc::downgrade(&live.names.by_name);
    let mut staged = live.clone();
    assert!(staged.files.ptr_eq(&live.files));
    assert!(staged.dirs.ptr_eq(&live.dirs));
    assert!(Arc::ptr_eq(&staged.names.by_name, &live.names.by_name));
    let removed = staged.names.remove("log-02048").unwrap();
    assert!(staged.release(removed).is_empty());
    staged.dirs.remove("dir-02048");
    assert!(!staged.files.ptr_eq(&live.files));
    assert!(!staged.dirs.ptr_eq(&live.dirs));
    assert!(!old.ptr_eq(&Arc::downgrade(&staged.names.by_name)));
    assert!(old.ptr_eq(&Arc::downgrade(&live.names.by_name)));
    assert_eq!(live.names["log-02048"], removed);
    assert!(live.files.contains_key(&removed));
    assert!(live.dirs.contains("dir-02048"));
    assert_ne!(original, staged.record());
    drop(staged);
    assert_eq!(original, live.record());
}

#[test]
fn served_alias_counts_survive_reopen_rename_and_partial_piece_cleanup() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let a = mount.root.join("a");
    let b = mount.root.join("b");
    let c = mount.root.join("c");
    let d = mount.root.join("d");
    {
        let mut file = create(&a).unwrap();
        file.write_all(b"held").unwrap();
        file.sync_all().unwrap();
    }
    for path in [&b, &c, &d] {
        hard_link(&a, path).unwrap();
    }
    mount.reopen(&store);
    let (root, name) = super::served(&d).unwrap();
    let id = root.lock().names[&name];
    assert_eq!(root.lock().files[&id].aliases, 3);
    rename(&a, &b).unwrap();
    assert!(!exists(&a));
    assert_eq!(root.lock().files[&id].aliases, 2);
    let owner = MaintenanceOwner::capture(&mount.root);
    let snapshot = served_piece_snapshot(&mount.root).unwrap();
    assert!(owner.remove_piece(Some(&snapshot), &[&b, &c], None).unwrap().finish(|| true).unwrap());
    assert_eq!(root.lock().files[&id].aliases, 0);
    assert_eq!(read(&d).unwrap(), b"held");
    remove(&d).unwrap();
    assert!(!root.lock().files.contains_key(&id));
    mount.reopen(&store);
    assert!(!exists(&d));
}

pub(crate) fn piece_gate(path: &Path) -> Arc<Mutex<()>> {
    let (served, name) = super::served(path).unwrap();
    let id = served.lock().names[&name];
    served.append_gate(id)
}

#[test]
fn matrixobject_gc_rechecks_candidate_and_successor_extents_under_their_gates() {
    for change_successor in [false, true] {
        let store = matrixobject();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("served");
        serve_root_from_object_store_batched(&root, store.clone(), "gc-proof/").unwrap();
        let mount = Served { root, _dir: dir };
        let first = mount.root.join("shard-1.wal.1.bin");
        let next = mount.root.join("shard-1.wal.7.jsonl");
        for path in [&first, &next] {
            let mut file = open_append(path).unwrap();
            file.write_all(b"base").unwrap();
            file.sync_all().unwrap();
        }
        let alias = mount.root.join("alias");
        hard_link(if change_successor { &next } else { &first }, &alias).unwrap();
        let owner = MaintenanceOwner::capture(&mount.root);
        let snapshot = || served_piece_snapshot(&mount.root).unwrap();
        let stale = snapshot();
        let (served, name) = super::served(&alias).unwrap();
        let id = served.lock().names[&name];
        let swaps = || served_storage_root_counters(&mount.root).unwrap().directory_swaps;
        let refused = |seen: &PieceSnapshot, busy: bool| {
            let before = swaps();
            let err = owner.remove_piece(Some(seen), &[&first], Some(&next)).err().expect("unsafe cut");
            assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
            assert_eq!(PieceBusy::caused(&err), busy);
            assert_eq!(swaps(), before);
            assert!(exists(&first) && exists(&next));
        };
        let gate = served.append_gate(id);
        let turn = gate.lock().unwrap();
        refused(&stale, true);
        drop(turn);
        let mut file = open_append(&alias).unwrap();
        file.write_all(b"tail").unwrap();
        refused(&stale, true);
        file.sync_all().unwrap();
        drop(file);
        refused(&stale, false);
        let longer = snapshot();
        open_write(&alias).unwrap().set_len(4).unwrap();
        refused(&longer, false);
        refused(&stale, false);
        let current = snapshot();
        // A different shard must not invalidate an otherwise good cut.
        drop(create(mount.root.join("shard-2.wal.1.bin")).unwrap());
        assert!(owner.remove_piece(Some(&current), &[&first], Some(&next)).unwrap().finish(|| true).unwrap());
        assert!(!exists(&first));
        assert_eq!(read(&alias).unwrap(), b"base");
        assert_eq!(read(&next).unwrap(), b"base");
        assert_eq!(served_names(&mount.root).unwrap().sealed_bytes(1), 4);
    }
}

#[test]
fn matrixobject_piece_batch_rejects_replaced_names_and_preserves_aliases() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let owner = MaintenanceOwner::capture(&mount.root);
    let a = mount.root.join("a");
    let b = mount.root.join("b");
    let alias = mount.root.join("alias");
    let put = |path: &Path, bytes: &[u8]| {
        let mut file = create(path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    };
    put(&a, b"held");
    put(&b, b"before");
    hard_link(&a, &alias).unwrap();
    let stale = served_piece_snapshot(&mount.root).unwrap();
    remove(&b).unwrap();
    put(&b, b"after");
    let swaps = || served_storage_root_counters(&mount.root).unwrap().directory_swaps;
    let prior = swaps();
    let error = owner.remove_piece(Some(&stale), &[&a, &b], None).err().expect("replaced file");
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
    assert_eq!(swaps(), prior);
    assert_eq!(read(&a).unwrap(), b"held");
    assert_eq!(read(&b).unwrap(), b"after");
    let current = served_piece_snapshot(&mount.root).unwrap();
    assert!(owner.remove_piece(Some(&current), &[&a, &b], None).unwrap().finish(|| true).unwrap());
    assert_eq!(swaps() - prior, 1);
    mount.reopen(&store);
    assert!(!exists(&a) && !exists(&b));
    assert_eq!(read(&alias).unwrap(), b"held");
}

#[test]
fn matrixobject_extent_cleanup_honors_zero_partial_and_default_request_limits() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let path = mount.root.join("rolled");
    for n in 0..19u8 {
        if n != 0 { mount.reopen(&store); }
        let mut handle = open_append(&path).unwrap();
        handle.write_all(&[n]).unwrap();
        handle.sync_all().unwrap();
    }
    assert_eq!(read(&path).unwrap(), (0..19u8).collect::<Vec<_>>());
    let count = || object_keys(&store, "root/").len();
    assert_eq!(count(), 19);
    let snapshot = served_piece_snapshot(&mount.root).unwrap();
    let mut cleanup = MaintenanceOwner::capture(&mount.root)
        .remove_piece(Some(&snapshot), &[&path], None).unwrap();
    let swaps = || served_storage_root_counters(&mount.root).unwrap().directory_swaps;
    let after_cut = swaps();
    assert!(!exists(&path));
    let file = snapshot.inventory.names.get("rolled").unwrap();
    let history = Arc::downgrade(&snapshot.files.get(file).unwrap().extents);
    drop(snapshot);
    let check = |cleanup: &PieceCleanup, remaining: usize| {
        let files = &cleanup.0.as_ref().unwrap().1;
        assert_eq!(files.len(), 1);
        assert!(history.ptr_eq(&Arc::downgrade(&files[0].extents)));
        assert_eq!(files[0].remaining, remaining);
    };
    assert!(!cleanup.finish(|| false).unwrap());
    check(&cleanup, 19);
    FAIL_PIECE_DELETE.with(|fail| fail.set(true));
    let failed = cleanup.finish(|| true);
    FAIL_PIECE_DELETE.with(|fail| fail.set(false));
    assert!(failed.is_err());
    check(&cleanup, 19);
    assert_eq!(count(), 19);
    let mut permit = 2usize;
    assert!(!cleanup.finish(|| {
        if permit == 0 { return false; }
        permit -= 1;
        true
    }).unwrap());
    assert_eq!(count(), 17);
    check(&cleanup, 17);
    assert!(!cleanup.finish(|| true).unwrap());
    assert_eq!(count(), 1);
    check(&cleanup, 1);
    assert!(cleanup.finish(|| true).unwrap());
    assert!(history.upgrade().is_none());
    assert_eq!(count(), 0);
    assert!(cleanup.finish(|| panic!("already drained")).unwrap());
    assert_eq!(swaps(), after_cut);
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
        cuts: 0,
        aliases: 1,
        extents: Arc::new(vec![
            Extent { charged_pages: 0, start: 0, object: 11, len: 256, sealed: true },
            Extent { charged_pages: 0, start: 256, object: 12, len: 0, sealed: false },
        ]),
        sealed_prefix: None,
        created: 250,
        modified: 900,
    };
    let directory = Directory {
        owner_epoch: 2,
        next_object: 37,
        names: {
            let mut names = FileNames::default();
            names.insert("alpha".into(), 1);
            names.insert("alias".into(), 1);
            names.insert("é".into(), 2);
            names
        },
        dirs: ["nested".to_string()].into_iter().collect(),
        files: [(1u64, first), (2, FileState::default())].into_iter().collect(),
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
fn matrixobject_append_gate_cleanup_is_bounded_and_never_splits_a_waiter() {
    let store = matrixobject();
    let mounted = Served::new(&store);
    let (root, _) = super::served(&mounted.root).unwrap();
    let acquire = |file| {
        let before = root.appending.lock().unwrap().examined;
        let gate = root.append_gate(file);
        let gates = root.appending.lock().unwrap();
        assert!(gates.examined - before <= 2);
        assert_eq!(gates.rotation.len(), gates.files.len());
        gate
    };
    let held = acquire(0);
    let guard = held.lock().unwrap();
    let waiter = acquire(0);
    assert!(Arc::ptr_eq(&held, &waiter));
    for count in [1024_u64, 8192] {
        let active: Vec<_> = (1..=count).map(&acquire).collect();
        for (i, gate) in active.iter().enumerate() {
            assert!(Arc::ptr_eq(gate, &acquire(i as u64 + 1)));
        }
        drop(active);
        for _ in 0..=count {
            assert!(Arc::ptr_eq(&waiter, &acquire(0)));
        }
        let gates = root.appending.lock().unwrap();
        assert!(gates.files.len() <= AppendGates::KEEP);
        assert_eq!(gates.rotation.iter().copied().collect::<BTreeSet<_>>(),
                   gates.files.keys().copied().collect::<BTreeSet<_>>());
    }
    drop(guard);
    drop(held);
    let _turn = waiter.lock().unwrap();
    for id in 10000..20000 {
        drop(acquire(id));
    }
    assert!(Arc::ptr_eq(&waiter, &acquire(0)));
    assert!(root.appending.lock().unwrap().examined > 0);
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

pub(crate) fn after_directory_capture(action: impl FnOnce() + 'static) {
    LIST_CAPTURED.with(|hook| assert!(hook.borrow_mut().replace(Box::new(action)).is_none()));
}

#[test]
fn matrixobject_index_mark_reopens_the_committed_value_after_lost_acknowledgement() {
    for operation in [1, 2] {
        let store = matrixobject();
        let lost = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let broken: Arc<dyn ObjectStore> = Arc::new(AlterStoreReply {
            lost: lost.clone(), inner: store.clone(), range_delta: 0, alter: |_| {},
        });
        let mount = Served::new(&broken);
        let path = mount.root.join("shard-7.indexmark");
        let owner = MaintenanceOwner::capture(&mount.root);
        let swaps = || served_storage_root_counters(&mount.root).unwrap().directory_swaps;
        let before = swaps();
        owner.replace_index_mark(&path, "17".to_owned()).unwrap();
        assert_eq!(swaps() - before, 1);
        assert_eq!(read(&path).unwrap(), b"17");
        lost.store(operation, Ordering::SeqCst);
        assert!(owner.replace_index_mark(&path, "29".to_owned()).is_err());
        assert_eq!(lost.load(Ordering::SeqCst), 0);
        assert!(owner.check(&path).is_err());
        assert!(owner.replace_index_mark(&path, "31".to_owned()).is_err());
        mount.reopen(&store);
        let expected = if operation == 1 { b"17" } else { b"29" };
        assert_eq!(read(&path).unwrap(), expected);
        assert!(owner.replace_index_mark(&path, "37".to_owned()).is_err());
        let fresh = MaintenanceOwner::capture(&mount.root);
        fresh.replace_index_mark(&path, "41".to_owned()).unwrap();
        mount.reopen(&store);
        assert_eq!(read(&path).unwrap(), b"41");
    }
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

pub(crate) fn direct_store_with_counters() -> (Arc<Mutex<Shared>>, NetworkedMatrixObject) {
    let cluster = Arc::new(Mutex::new(Shared::default()));
    let gateway = gateway_over(&cluster, DEFAULT_HTTP_BUCKET);
    (cluster, NetworkedMatrixObject::direct(Arc::new(InProcessDoor::new(Arc::new(gateway))), DEFAULT_HTTP_BUCKET))
}

#[test]
fn matrixobject_old_block_store_cannot_reserve_or_persist_after_remount() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let old = crate::block_store::BlockStore::new(&mount.root);
    let generation = "a".repeat(64);
    let ids = [5, 9];
    let first = old.bind_checkpoint_slab_ids(&generation, &ids, true).unwrap();
    mount.reopen(&store);
    let next = crate::block_store::BlockStore::new(&mount.root);
    let current = next.bind_checkpoint_slab_ids(&generation, &ids, false).unwrap();
    assert_eq!(current.encode(), first.encode());
    let high = *next.reserve_checkpoint_slab_ids(8).unwrap().end();
    let swaps = || served_storage_root_counters(&mount.root).unwrap().directory_swaps;
    let before = swaps();
    assert!(old.bind_checkpoint_slab_ids(&generation, &ids, false).is_err());
    assert!(old.reserve_checkpoint_slab_ids(1).is_err());
    assert!(old.persist_lazy_checkpoint_manifest(&generation, b"stale").is_err());
    assert_eq!(swaps(), before);
    assert!(!next.has_saved_lazy_checkpoints().unwrap());
    mount.reopen(&store);
    let fresh = crate::block_store::BlockStore::new(&mount.root);
    assert!(*fresh.reserve_checkpoint_slab_ids(1).unwrap().start() > high);
}

#[test]
fn matrixobject_restore_metadata_refuses_replaced_names_and_mounts() {
    for change in 0..3 {
        let store = matrixobject();
        let mount = Served::new(&store);
        let path = mount.root.join("slab-restore.bindings");
        let temp = path.with_extension("tmp");
        write_restore_metadata(&MaintenanceOwner::capture(&mount.root), &temp, &path, b"prior").unwrap();
        let peer = if change == 0 { temp.clone() } else { path.clone() };
        let root = mount.root.clone();
        let backend = store.clone();
        BEFORE_RESTORE_RENAME.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                if change == 2 {
                    stop_serving_root(&root);
                    serve_root_from_object_store(&root, backend, "root/").unwrap();
                } else {
                    let mut file = create(peer).unwrap();
                    file.write_all(b"peer").unwrap();
                    file.sync_all().unwrap();
                }
            }));
        });
        let error = write_restore_metadata(&MaintenanceOwner::capture(&mount.root), &temp, &path, b"stale").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        mount.reopen(&store);
        let expected: &[u8] = if change == 1 { b"peer" } else { b"prior" };
        assert_eq!(read(&path).unwrap(), expected);
        write_restore_metadata(&MaintenanceOwner::capture(&mount.root), &temp, &path, b"fresh").unwrap();
        mount.reopen(&store);
        assert_eq!(read(&path).unwrap(), b"fresh");
        assert!(!exists(&temp));
    }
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

#[test]
fn matrixobject_position_is_checked_after_waiting_for_the_file_gate() {
    for batched in [false, true] {
        let store = matrixobject();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("served");
        super::serve(&root, store.clone(), "position/", batched).unwrap();
        let old = Owner { root, _dir: dir };
        let path = old.root.join("piece");
        let file = open_append(&path).unwrap();
        let (served, name) = super::served(&path).unwrap();
        let id = served.file_named(&name).unwrap();
        let gate = served.append_gate(id);
        let guard = gate.lock().unwrap();
        let held = Arc::strong_count(&gate);
        let waiting = std::thread::spawn(move || file.write_all_at(b"late", 0));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while Arc::strong_count(&gate) == held {
            assert!(std::time::Instant::now() < deadline, "writer did not reach the file gate");
            std::thread::yield_now();
        }
        served.append_under_gate(id, b"first", None).unwrap();
        drop(guard);
        assert_eq!(waiting.join().unwrap().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        let next = open_append(&path).unwrap();
        next.write_all_at(b"-next", 5).unwrap();
        next.sync_all().unwrap();
        let fresh = Owner::load(&store, "position/");
        assert_eq!(read(fresh.root.join("piece")).unwrap(), b"first-next");
    }
}

struct AlterStoreReply {
    lost: Arc<std::sync::atomic::AtomicU8>,
    range_delta: i8,
    inner: Arc<dyn ObjectStore>,
    alter: fn(&mut temporalstore_snapshot::object_store::AppendBlobReceipt),
}

impl AlterStoreReply {
    fn acknowledge(&self, key: &str, operation: u8) -> Result<(), ObjectStoreError> {
        if self.lost.compare_exchange(operation, 0, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
            return Err(ObjectStoreError::OutcomeUnknown {
                key: key.to_owned(), detail: "lost acknowledgement".to_owned(),
            });
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ObjectStore for AlterStoreReply {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<(), ObjectStoreError> {
        self.inner.put(key, bytes).await?;
        self.acknowledge(key, 1)
    }
    async fn append_blob(
        &self, key: &str, bytes: Bytes,
    ) -> Result<temporalstore_snapshot::object_store::AppendBlobReceipt, ObjectStoreError> {
        let mut receipt = self.inner.append_blob(key, bytes).await?;
        self.acknowledge(key, 3)?;
        (self.alter)(&mut receipt);
        Ok(receipt)
    }
    async fn append_blob_with_proof(&self, key: &str, bytes: Bytes) -> Result<ObservedAppendBlob, ObjectStoreError> {
        let mut observed = self.inner.append_blob_with_proof(key, bytes).await?;
        self.acknowledge(key, 4)?;
        (self.alter)(&mut observed.receipt);
        Ok(observed)
    }
    async fn get_range(&self, key: &str, offset: u64, length: u64) -> Result<Bytes, ObjectStoreError> {
        let bytes = self.inner.get_range(key, offset, length).await?;
        Ok(match self.range_delta {
            -1 => bytes.slice(..bytes.len().saturating_sub(1)),
            1 => {
                let mut extra = bytes.to_vec();
                extra.push(0);
                Bytes::from(extra)
            }
            _ => bytes,
        })
    }
    async fn compare_and_swap(&self, key: &str, expected: Option<Bytes>, new: Bytes) -> Result<(), ObjectStoreError> {
        self.inner.compare_and_swap(key, expected, new).await?;
        self.acknowledge(key, 2)
    }
    async fn get(&self, key: &str) -> Result<Bytes, ObjectStoreError> { self.inner.get(key).await }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectStoreError> { self.inner.list(prefix).await }
    async fn delete(&self, key: &str) -> Result<(), ObjectStoreError> { self.inner.delete(key).await }
    fn uri(&self, key: &str) -> String { self.inner.uri(key) }
}

#[test]
fn matrixobject_alias_conflicts_stop_recovery_before_fencing_or_sweeping() {
    for change in 0..4 {
        let store = matrixobject();
        let owner = Owner::load(&store, "alias-check/");
        let path = owner.root.join("shard-3.wal.1.bin");
        let mut file = open_append(&path).unwrap();
        file.write_all(b"records").unwrap();
        file.sync_all().unwrap();
        drop(file);
        hard_link(&path, owner.root.join("shard-3.wal.8.jsonl")).unwrap();
        let (root, _) = super::served(&path).unwrap();
        let original = root.lock().written.clone().unwrap();
        let mut record = ServedDirectoryRecord::decode(original.as_ref()).unwrap();
        assert_eq!(record.files.len(), 2);
        let alias = &mut record.files[1].extents;
        assert_eq!(alias.len(), 1);
        match change {
            0 => alias[0].len += 1,
            1 => alias[0].object += 1,
            2 => alias[0].sealed = !alias[0].sealed,
            _ => alias.clear(),
        }
        if change % 2 == 0 { record.files.reverse(); }
        let damaged = Bytes::from(record.encode_to_vec());
        let replacement = damaged.clone();
        let key = root.directory_key();
        root.call(move |store| async move {
            store.compare_and_swap(&key, Some(original), replacement).await
        }).unwrap();
        // A sweep would remove this unreferenced object even if the
        // loader selected the intact extent layout.
        let orphan = root.object_key(u64::MAX - 1);
        root.call(move |store| async move { store.put(&orphan, Bytes::from_static(b"orphan")).await }).unwrap();
        let inventory = || {
            let mut keys = object_keys(&store, "alias-check/");
            keys.sort();
            keys
        };
        let objects = inventory();
        assert_eq!(objects.len(), 2);
        let dir = tempfile::tempdir().unwrap();
        let err = serve_root_from_object_store(dir.path(), store.clone(), "alias-check/").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("conflicting served alias extents"));
        assert!(served_names(dir.path()).is_none());
        let key = root.directory_key();
        assert_eq!(root.call(move |store| async move { store.get(&key).await }).unwrap(), damaged);
        assert_eq!(inventory(), objects);
        assert_eq!(read(&path).unwrap(), b"records");
    }
}

#[test]
fn matrixobject_lost_roll_and_unlink_rebuild_sealed_totals_on_takeover() {
    for unlink in [false, true] {
        let store = matrixobject();
        let lost = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let broken: Arc<dyn ObjectStore> = Arc::new(AlterStoreReply {
            lost: lost.clone(), inner: store.clone(), range_delta: 0, alter: |_| {},
        });
        let owner = Owner::load(&broken, "wal-reply/");
        let active = owner.root.join("active");
        let sealed = owner.root.join("shard-3.wal.1.bin");
        let mut file = open_append(&active).unwrap();
        file.write_all(b"records").unwrap();
        file.sync_all().unwrap();
        drop(file);
        if unlink {
            assert!(roll_wal_with_header(&active, &sealed, b"header").unwrap());
        }
        let before = served_piece_snapshot(&owner.root).unwrap();
        let old = if unlink { 7 } else { 0 };
        assert_eq!(before.inventory.sealed_bytes(3), old);
        let (root, _) = super::served(&active).unwrap();
        let cleanup = MaintenanceOwner::capture(&owner.root);
        lost.store(2, Ordering::SeqCst);
        if unlink {
            assert!(cleanup.remove_piece(Some(&before), &[&sealed], None).is_err());
        } else {
            assert!(roll_wal_with_header(&active, &sealed, b"header").is_err());
        }
        assert_eq!(lost.load(Ordering::SeqCst), 0);
        assert!(root.fenced.load(Ordering::SeqCst));
        let stale = served_names(&owner.root).unwrap();
        assert_eq!(stale.sealed_bytes(3), old);
        assert!(before.inventory.wal_token(3).ptr_eq(&stale.wal_token(3)));
        assert_eq!(object_keys(&store, "wal-reply/").len(), 2);
        let next = Owner::load(&store, "wal-reply/");
        let rebuilt = served_names(&next.root).unwrap();
        assert_eq!(rebuilt.sealed_bytes(3), 7 - old);
        assert_eq!(rebuilt.ordered_seals(&next.root, 3).count(), usize::from(!unlink));
        assert_eq!(read(next.root.join("active")).unwrap(), b"header");
        let piece = next.root.join("shard-3.wal.1.bin");
        assert_eq!(exists(&piece), !unlink);
        if !unlink { assert_eq!(read(&piece).unwrap(), b"records"); }
        assert_eq!(object_keys(&store, "wal-reply/").len(), if unlink { 1 } else { 2 });
        assert!(cleanup.remove_piece(Some(&before), &[&sealed], None).is_err());
        assert_eq!(before.inventory.sealed_bytes(3), old);
    }
}

#[test]
fn matrixobject_unknown_write_outcome_requires_remount_before_retry() {
    for operation in 1..=4 {
        let store = matrixobject();
        let lost = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let broken: Arc<dyn ObjectStore> = Arc::new(AlterStoreReply {
            lost: lost.clone(), inner: store.clone(), range_delta: 0, alter: |_| {},
        });
        let first = Owner::load(&broken, "unknown/");
        let path = first.root.join("piece");
        let moved = first.root.join("moved");
        let mut file = open_append(&path).unwrap();
        let (root, _) = super::served(&path).unwrap();
        if operation != 1 {
            file.write_all(b"base").unwrap();
            file.sync_all().unwrap();
        }
        let before = root.lock().written.clone();
        lost.store(operation, Ordering::SeqCst);
        let result = match operation {
            2 => rename(&path, &moved),
            4 => file.write_all_at_with_proof(b"tail", 4).map(|_| ()),
            _ => file.write_all(b"tail"),
        };
        assert!(result.is_err());
        assert_eq!(lost.load(Ordering::SeqCst), 0);
        assert!(root.fenced.load(Ordering::SeqCst));
        assert!(!root.ownership_lost.load(Ordering::SeqCst));
        assert_eq!(root.lock().written, before);
        assert!(file.write_all(b"tail").is_err());
        assert!(file.sync_all().is_err());
        assert!(create_dir_all(first.root.join("stale")).is_err());
        let next = Owner::load(&store, "unknown/");
        let piece = next.root.join("piece");
        match operation {
            1 => {
                assert!(read(&piece).unwrap().is_empty());
                assert!(object_keys(&store, "unknown/").is_empty());
            }
            2 => {
                assert!(!exists(&piece));
                assert_eq!(read(next.root.join("moved")).unwrap(), b"base");
            }
            _ => assert_eq!(read(&piece).unwrap(), b"basetail"),
        }
    }
}

#[test]
fn matrixobject_unknown_batch_reply_never_duplicates_a_flushed_tail() {
    let store = matrixobject();
    let lost = Arc::new(std::sync::atomic::AtomicU8::new(0));
    let broken = Arc::new(AlterStoreReply {
        lost: lost.clone(), inner: store.clone(), range_delta: 0, alter: |_| {},
    });
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    serve_root_from_object_store_batched(&root, broken, "unknown-batch/").unwrap();
    let owner = Owner { root, _dir: dir };
    let file = open_append(owner.root.join("piece")).unwrap();
    let first = file.write_all_at_with_proof(b"abc", 0).unwrap().unwrap();
    let second = file.write_all_at_with_proof(b"def", 3).unwrap().unwrap();
    lost.store(4, Ordering::SeqCst);
    assert!(file.sync_data().is_err());
    assert_eq!(lost.load(Ordering::SeqCst), 0);
    assert!(!first.is_available() && !second.is_available());
    assert!(file.sync_data().is_err());
    assert!(file.write_all_at(b"abc", 0).is_err());
    let next = Owner::load(&store, "unknown-batch/");
    assert_eq!(read(next.root.join("piece")).unwrap(), b"abcdef");
}

#[test]
fn matrixobject_inconsistent_append_reply_cannot_advance_a_served_extent() {
    use temporalstore_snapshot::object_store::AppendBlobReceipt;
    let faults: [fn(&mut AppendBlobReceipt); 5] = [
        |r| r.key.push('x'),
        |r| r.bytes_written -= 1,
        |r| r.end_offset -= 1,
        |r| r.object_length = r.end_offset - 1,
        |r| { r.start_offset = u64::MAX; r.end_offset = r.bytes_written - 1; },
    ];
    for alter in faults {
        for observe in [false, true] {
            let store = matrixobject();
            let broken: Arc<dyn ObjectStore> = Arc::new(AlterStoreReply { lost: Default::default(), range_delta: 0, inner: store.clone(), alter });
            let first = Owner::load(&broken, "extent/");
            let path = first.root.join("piece");
            let mut file = open_append(&path).unwrap();
            let failed = if observe {
                file.write_all_at_with_proof(b"abc", 0).map(|_| ())
            } else {
                file.write_all(b"abc")
            };
            assert_eq!(failed.unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert_eq!(written_len(&path), 0);
            assert!(file.sync_all().is_err());
            assert!(create_dir_all(first.root.join("stale")).is_err());
            let next = Owner::load(&store, "extent/");
            assert_eq!(read(next.root.join("piece")).unwrap(), b"abc");
        }
    }
}

#[test]
fn matrixobject_bad_batch_reply_keeps_both_observations_unavailable() {
    let store = matrixobject();
    let broken = Arc::new(AlterStoreReply { lost: Default::default(), range_delta: 0,
        inner: store.clone(), alter: |r| r.object_length = r.end_offset - 1,
    });
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("served");
    serve_root_from_object_store_batched(&root, broken, "batch-reply/").unwrap();
    let old = Owner { root, _dir: dir };
    let path = old.root.join("piece");
    let file = open_append(&path).unwrap();
    let first = file.write_all_at_with_proof(b"abc", 0).unwrap().unwrap();
    let second = file.write_all_at_with_proof(b"de", 3).unwrap().unwrap();
    assert_eq!(file.sync_data().unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert!(!first.is_available() && !second.is_available());
    assert_eq!(written_len(&path), 0);
    assert!(file.sync_data().is_err());
    let next = Owner::load(&store, "batch-reply/");
    assert_eq!(read(next.root.join("piece")).unwrap(), b"abcde");
}

#[test]
fn matrixobject_range_length_errors_preserve_file_and_truncate_source() {
    for range_delta in [-1, 1] {
        let store = matrixobject();
        let broken: Arc<dyn ObjectStore> = Arc::new(AlterStoreReply { lost: Default::default(),
            inner: store.clone(), range_delta, alter: |_| {},
        });
        let old = Owner::load(&store, "ranges/");
        open_append(old.root.join("log")).unwrap().write_all(b"abc").unwrap();
        let current = Owner::load(&broken, "ranges/");
        let path = current.root.join("log");
        let mut file = open_append(&path).unwrap();
        file.write_all(b"def").unwrap();
        for offset in [0, 2, 4] {
            let mut buf = [77; 2];
            assert_eq!(file.read_at(&mut buf, offset).unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert_eq!(buf, [77; 2]);
        }
        let before = object_keys(&store, "ranges/");
        assert_eq!(file.set_len(4).unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(object_keys(&store, "ranges/"), before);
        assert_eq!(written_len(&path), 6);
        let next = Owner::load(&store, "ranges/");
        assert_eq!(read(next.root.join("log")).unwrap(), b"abcdef");
    }
}

#[test]
fn matrixobject_recovery_rejects_incomplete_earlier_seal_scan() {
    let store = matrixobject();
    let old = Owner::load(&store, "seal-scan/");
    open_append(old.root.join("log")).unwrap().write_all(b"prefix").unwrap();
    let dir = tempfile::tempdir().unwrap();
    {
        let _stop = plants::Armed::new(&plants::STOP_AFTER_SEALING);
        assert!(serve_root_from_object_store(dir.path(), store.clone(), "seal-scan/").is_err());
    }
    for range_delta in [-1, 1] {
        let broken = Arc::new(AlterStoreReply { lost: Default::default(), inner: store.clone(), range_delta, alter: |_| {} });
        let err = serve_root_from_object_store(dir.path(), broken, "seal-scan/").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(!is_served(dir.path()));
    }
    let fresh = Owner::load(&store, "seal-scan/");
    assert_eq!(read(fresh.root.join("log")).unwrap(), b"prefix");
}

#[test]
fn matrixobject_bad_seal_receipt_refuses_mount_and_retry_uses_first_seal() {
    let store = matrixobject();
    let old = Owner::load(&store, "seal-reply/");
    open_append(old.root.join("piece")).unwrap().write_all(b"abc").unwrap();
    let broken = Arc::new(AlterStoreReply { lost: Default::default(), range_delta: 0,
        inner: store.clone(), alter: |r| r.bytes_written -= 1,
    });
    let dir = tempfile::tempdir().unwrap();
    let failure = serve_root_from_object_store(dir.path(), broken, "seal-reply/").unwrap_err();
    assert_eq!(failure.kind(), io::ErrorKind::InvalidData);
    assert!(!is_served(dir.path()));
    let next = Owner::load(&store, "seal-reply/");
    assert_eq!(read(next.root.join("piece")).unwrap(), b"abc");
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
    next.files.get_mut(&file).unwrap().extents_mut().push(Extent { charged_pages: 0, start: 0, object, len: 6, sealed: false });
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

#[test]
fn matrixobject_takeover_before_append_reply_refuses_old_commit_and_preserves_bytes() {
    use std::sync::mpsc;
    use std::time::Duration;
    for batched in [false, true] {
        let plane = Arc::new(Mutex::new(Shared::default()));
        let first = matrixobject_over(&plane);
        let second = matrixobject_over(&plane);
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("old");
        super::serve(&root, first, "reply/", batched).unwrap();
        let old = Owner { root, _dir: dir };
        let path = old.root.join("piece");
        let mut file = open_append(&path).unwrap();
        file.write_all(b"prefix").unwrap();
        file.sync_all().unwrap();
        let (entered, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        plane.lock().unwrap().after_append = Some(Box::new(move |_| {
            entered.send(()).unwrap();
            tokio::task::block_in_place(|| {
                resume.recv_timeout(Duration::from_secs(15)).expect("append reply was never released");
            });
        }));
        let writer = std::thread::spawn(move || {
            file.write_all(b"-tail")?;
            if batched { file.sync_all() } else { Ok(()) }
        });
        ready.recv_timeout(Duration::from_secs(5)).expect("append did not reach the plane");
        let next = Owner::load(&second, "reply/");
        let stale = create_dir_all(old.root.join("lost")).unwrap_err();
        assert!(stale.get_ref().is_some_and(|e| e.is::<ServedRootOwnershipLost>()));
        release.send(()).unwrap();
        let refused = writer.join().unwrap().unwrap_err();
        assert!(refused.get_ref().is_some_and(|e| e.is::<ServedRootOwnershipLost>()));
        assert_eq!(written_len(&path), 6);
        let current = next.root.join("piece");
        assert_eq!(read(&current).unwrap(), b"prefix-tail");
        open_append(&current).unwrap().write_all(b"-next").unwrap();
        drop(next);
        let fresh = Owner::load(&second, "reply/");
        assert_eq!(read(fresh.root.join("piece")).unwrap(), b"prefix-tail-next");
        assert!(!exists(fresh.root.join("lost")));
    }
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

#[test]
fn matrixobject_survivor_rejects_reused_ordinals_and_replaced_names() {
    let store = matrixobject();
    let mount = Served::new(&store);
    let path = mount.root.join("index");
    let tmp = mount.root.join("scratch");
    let mut old = create(&path).unwrap();
    old.write_all(b"before").unwrap();
    old.sync_all().unwrap();
    let scratch = old.create_survivor(&tmp).unwrap();
    stop_serving_root(&mount.root);
    serve_root_from_object_store(&mount.root, Arc::clone(&store), "replacement/").unwrap();
    let mut source = create(&path).unwrap();
    source.write_all(b"source").unwrap();
    source.sync_all().unwrap();
    let mut current = source.create_survivor(&tmp).unwrap();
    current.write_all(b"winner").unwrap();
    current.sync_all().unwrap();
    assert_eq!(scratch.metadata().unwrap().identity(), current.metadata().unwrap().identity());
    let sealed = mount.root.join("sealed");
    assert!(old.seal_served_index_source(&path, &sealed).is_err());
    assert!(!try_exists(&sealed).unwrap());
    assert!(source.seal_served_index_source(&path, &tmp).is_err());
    assert_eq!(read(&path).unwrap(), b"source");
    assert_eq!(read(&tmp).unwrap(), b"winner");
    assert!(old.create_survivor(&mount.root.join("other")).is_err());
    assert!(scratch.install_survivor(&tmp, &old, &path).is_err());
    assert!(scratch.remove_index_piece(&tmp).is_err());
    assert!(source.create_survivor(&tmp).is_err());
    assert_eq!(read(&path).unwrap(), b"source");
    assert_eq!(read(&tmp).unwrap(), b"winner");

    let newer = create(&path).unwrap();
    assert!(current.install_survivor(&tmp, &source, &path).is_err());
    let mut latest = create(&tmp).unwrap();
    latest.write_all(b"latest").unwrap();
    latest.sync_all().unwrap();
    assert!(current.install_survivor(&tmp, &newer, &path).is_err());
    assert!(current.remove_index_piece(&tmp).is_err());
    latest.install_survivor(&tmp, &newer, &path).unwrap();
    assert_eq!(read(&path).unwrap(), b"latest");
}

#[test]
fn matrixobject_index_seal_syncs_the_held_file_and_rejects_a_replaced_source() {
    let store = matrixobject();
    let mount = Served::new(&store);
    stop_serving_root(&mount.root);
    serve_root_from_object_store_batched(&mount.root, store.clone(), "seal/").unwrap();
    let active = mount.root.join("active");
    let sealed = mount.root.join("sealed");
    let old = create(&active).unwrap();
    remove(&active).unwrap();
    let mut current = create(&active).unwrap();
    current.write_all(b"queued").unwrap();
    assert!(old.seal_served_index_source(&active, &sealed).is_err());
    assert!(!try_exists(&sealed).unwrap());
    let reader = open_read(&active).unwrap();
    assert!(reader.seal_served_index_source(&active, &sealed).unwrap());
    stop_serving_root(&mount.root);
    serve_root_from_object_store_batched(&mount.root, store, "seal/").unwrap();
    assert!(!try_exists(&active).unwrap());
    assert_eq!(read(&sealed).unwrap(), b"queued");
}

#[test]
fn a_served_prefix_expires_on_replacement_or_remount() {
    let dir = tempfile::tempdir().unwrap();
    let backend = matrixobject();
    let root = dir.path();
    let path = root.join("counts");
    let mount = || serve_root_from_object_store_batched(root, backend.clone(), "prefix/").unwrap();
    mount();
    let first = create(&path).unwrap();
    let old = first.served_prefix(&path).unwrap();
    let second = create(&path).unwrap();
    assert!(first.served_prefix(&path).is_err());
    let current = second.served_prefix(&path).unwrap();
    assert!(!current.extends(&old));
    stop_serving_root(root);
    mount();
    assert!(second.served_prefix(&path).is_err());
    assert!(!open_read(&path).unwrap().served_prefix(&path).unwrap().extends(&current));
    stop_serving_root(root);
}
