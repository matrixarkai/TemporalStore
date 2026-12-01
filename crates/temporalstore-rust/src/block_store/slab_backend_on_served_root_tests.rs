// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The slab backend over a served root: every block one owner wrote, a new owner reads back.
//!
//! The slab backend, the shard directories and the delayed-destroy trash run unchanged over a
//! root served from an in-process cluster; nothing is written under the root on disk. This covers
//! the slab files only, not a whole block store.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use temporalstore_snapshot::object_store::ObjectStore;

use super::{BlockStoreReadTally, LocalSlabBackend, SlabBackend};
use crate::block_store::paths::{
    ensure_slab_dir, file_created_unix_ms, file_modified_unix_ms, shard_dir, shard_dirs, slab_path_of,
};
use crate::block_store::slab_ids::{delayed_destroy_slab_ids_at, move_slab_to_delayed_destroy_unsynced, slab_ids_at};
use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};

fn matrixobject() -> Arc<dyn ObjectStore> {
    crate::served_storage::tests::matrixobject()
}

struct Served {
    root: PathBuf,
    _dir: tempfile::TempDir,
}

impl Served {
    fn new(store: &Arc<dyn ObjectStore>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("blocks");
        serve_root_from_object_store_batched(&root, Arc::clone(store), "shard-blocks/").unwrap();
        Self { root, _dir: dir }
    }

    fn reopen(&self, store: &Arc<dyn ObjectStore>) {
        stop_serving_root(&self.root);
        serve_root_from_object_store_batched(&self.root, Arc::clone(store), "shard-blocks/").unwrap();
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        stop_serving_root(&self.root);
    }
}

fn block(slab: u64, i: usize) -> Vec<u8> {
    format!("slab {slab} block {i:04} ").repeat(1 + i % 7).into_bytes()
}

fn read_back(backend: &LocalSlabBackend<'_>, slab: u64, offset: u64, len: usize) -> Vec<u8> {
    let mut tally = BlockStoreReadTally::start();
    backend.read_range(slab, offset, len as u64, &mut tally).unwrap().into_bytes_charged_to_the_process_only()
}

#[test]
fn every_block_the_slab_backend_wrote_on_a_served_root_reads_back_after_a_new_owner_reopens_it() {
    let store = matrixobject();
    let served = Served::new(&store);
    let root = served.root.clone();

    let mut written = Vec::new();
    {
        let backend = LocalSlabBackend::new(&root);
        for slab in 1..=3u64 {
            for i in 0..40 {
                let bytes = block(slab, i);
                let offset = backend.append(slab, &bytes).unwrap();
                written.push((slab, offset, bytes));
            }
            backend.sync(slab).unwrap();
        }
        // A torn tail cut back, as recovery does.
        let len = backend.len(3).unwrap();
        backend.append(3, b"torn").unwrap();
        backend.truncate(3, len).unwrap();
        assert_eq!(backend.len(3).unwrap(), len);
    }

    // A shard directory is named before any slab in it, and a slab moves to the trash.
    let owned = slab_path_of(&root, Some(9), 4);
    ensure_slab_dir(&root, &owned).unwrap();
    assert_eq!(shard_dirs(&root).unwrap(), vec![shard_dir(&root, 9)]);
    move_slab_to_delayed_destroy_unsynced(&root, 2).unwrap();
    written.retain(|(slab, _, _)| *slab != 2);

    served.reopen(&store);
    let backend = LocalSlabBackend::new(&root);
    assert_eq!(slab_ids_at(&root).unwrap(), vec![1, 3]);
    assert_eq!(delayed_destroy_slab_ids_at(&root).unwrap(), vec![2]);
    assert_eq!(shard_dirs(&root).unwrap(), vec![shard_dir(&root, 9)]);
    for (slab, offset, bytes) in &written {
        assert_eq!(&read_back(&backend, *slab, *offset, bytes.len()), bytes, "slab {slab} at {offset}");
    }
    assert_eq!(written.len(), 80, "every block of the two kept slabs was checked");
    assert!(!root.exists(), "nothing is written under a served slab root on disk");
}

/// The quarantine sweep falls back to a slab's modification time when the manifest has no stamp
/// for it, and the install records its creation time. On a served root both must be the real
/// times, before and after a new owner reopens the root: a time near 1970 would purge a slab
/// with no grace at all.
#[test]
fn a_slab_on_a_served_root_reports_real_times_to_the_block_store_before_and_after_a_reopen() {
    let store = matrixobject();
    let served = Served::new(&store);
    let root = served.root.clone();
    let started_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    {
        let backend = LocalSlabBackend::new(&root);
        backend.append(1, b"a block").unwrap();
        backend.sync(1).unwrap();
    }
    // A naming step after the append, so the record carries the time the append set.
    ensure_slab_dir(&root, &slab_path_of(&root, Some(9), 4)).unwrap();
    let path = slab_path_of(&root, None, 1);
    let window = Duration::from_secs(600).as_millis() as u64;
    let mut seen = None;
    for pass in 0..2 {
        let modified = file_modified_unix_ms(&path).unwrap_or_else(|| panic!("pass {pass}: no modification time"));
        let created = file_created_unix_ms(&path).unwrap_or_else(|| panic!("pass {pass}: no creation time"));
        // The control: 1970 plus a write count, which is what the store once answered, fails here.
        assert!(modified + window >= started_ms, "pass {pass}: modified {modified} ms is not recent (started {started_ms})");
        assert!(created + window >= started_ms, "pass {pass}: created {created} ms is not recent (started {started_ms})");
        assert!(modified >= created, "pass {pass}");
        if let Some(before) = seen {
            assert_eq!(before, (modified, created), "a reopen keeps the recorded times");
        }
        seen = Some((modified, created));
        served.reopen(&store);
    }
}
