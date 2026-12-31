// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! FILES UNDER A ROOT, ON LOCAL DISK OR ON MATRIXOBJECT.
//!
//! The index log, the write-ahead log and the block store keep their bytes in files under one
//! root each. Every file
//! operation they make goes through here. A root is the local filesystem, exactly as before,
//! unless [`serve_root_from_object_store`] names it; then every path under it is an object on
//! MatrixObject and nothing is written under the root on disk. Raft mode keeps its roots on local
//! files; shared-store mode serves them from MatrixObject. The code above this module is the
//! same either way.
//!
//! On an object store:
//! - a file is a list of extents, each a prefix of one append-only object; appends go to the
//!   last extent while it is open, and an append is one `append_blob` request, durable when the
//!   store acknowledges it (so `sync_*` does nothing);
//! - what a file is CALLED, the directories that exist, and which names share an object (a hard
//!   link) live in ONE directory record per root, replaced by compare-and-swap. Creating a
//!   directory, sealing a file under a new name, installing a rewrite, linking, truncating and
//!   removing are each one swap: the record names either the new state or the old one;
//! - the swap is also the fence: an owner whose record was replaced by another owner fails its
//!   next naming step instead of overwriting the newer record. A new owner's FIRST act is such a
//!   swap (it raises the record's owner epoch), before it reads or deletes anything;
//! - an append must land where this owner expects the file to end; one that lands elsewhere means
//!   another writer reached the object, and the root is fenced: every later append and naming
//!   step on it fails until it is served again;
//! - a new owner seals every open extent before it serves the root: it appends a seal of its own
//!   to the extent's object, so an append a previous owner makes afterwards lands away from where
//!   that owner expects and is refused, while every append it was told succeeded is in the file,
//!   which ends where the seal starts. Nothing is copied; this owner appends to new extents;
//! - a truncation keeps the extents before the cut, copies the one the cut falls in up to the cut,
//!   and names that in the swap; a handle on the file follows it;
//! - each file's creation and modification times are kept in the record;
//! - a file's objects are deleted when the last name holding it goes;
//! - a root served with [`serve_root_from_object_store_batched`] holds each file's appends in
//!   memory and writes them as one append when the file is synced, when [`COMMIT_BATCH_BYTES`]
//!   are waiting, or when the root stops being served. Until then they are readable in this
//!   process and not durable, as written but unsynced bytes are on a local disk.

use std::collections::{BTreeSet, HashMap};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use prost::Message;
use temporalstore_snapshot::object_store::{AppendObjectLimits, AppendRangeProof, ObjectStore, ObjectStoreError, ObservedAppendBlob};

// ---------------------------------------------------------------------------------------------
// Which roots are served from an object store.
// ---------------------------------------------------------------------------------------------

/// Test-only switches. Each disables the one behaviour a test guards, so that test can be shown
/// to go red. All are off unless a test arms one with [`plants::Armed`]; none exists outside tests.
#[cfg(test)]
pub(crate) mod plants {
    use std::cell::{Cell, RefCell};
    use std::thread::LocalKey;

    thread_local! {
        /// Load forgets every recorded time: each reads back as 0, the unix epoch.
        pub(crate) static PLANT_LOAD_FORGETS_TIMES: Cell<bool> = const { Cell::new(false) };
        /// An append that lands away from the end this owner expects is accepted, and fences nothing.
        pub(crate) static PLANT_NO_APPEND_OFFSET_CHECK: Cell<bool> = const { Cell::new(false) };
        /// Load sweeps unnamed objects before the swap that fences earlier owners.
        pub(crate) static PLANT_SWEEP_BEFORE_FENCE: Cell<bool> = const { Cell::new(false) };
        /// Creating a directory changes memory before its swap, and keeps the change if the swap fails.
        pub(crate) static PLANT_MUTATE_BEFORE_SWAP: Cell<bool> = const { Cell::new(false) };
        /// Load seals each open extent at the length it measures, appending nothing to it.
        pub(crate) static PLANT_SEAL_WITHOUT_MARK: Cell<bool> = const { Cell::new(false) };
        /// Load ends each open extent at its own seal, ignoring any an earlier load left there.
        pub(crate) static PLANT_IGNORE_EARLIER_SEALS: Cell<bool> = const { Cell::new(false) };
        /// Serving a root again stops serving it first, so for the length of the load a path under
        /// it resolves to the local disk.
        pub(crate) static PLANT_STOP_BEFORE_LOAD: Cell<bool> = const { Cell::new(false) };
        /// Serving a root again does not write what the earlier serving still holds before the load.
        pub(crate) static PLANT_SKIP_FLUSH_BEFORE_LOAD: Cell<bool> = const { Cell::new(false) };
        /// A sync does not look at the fence, so on a fenced root with nothing held it answers OK.
        pub(crate) static PLANT_SYNC_SKIPS_FENCE_CHECK: Cell<bool> = const { Cell::new(false) };
        /// A batched root writes every append to the store at once, holding nothing back.
        pub(crate) static PLANT_WRITE_EVERY_APPEND: Cell<bool> = const { Cell::new(false) };
        /// A sync on a batched root leaves the file's held appends in memory.
        pub(crate) static PLANT_SYNC_LEAVES_UNWRITTEN: Cell<bool> = const { Cell::new(false) };
        /// Not a plant: load stops (fails) after it sealed every open extent and before it records
        /// where, as a process that died there would.
        pub(crate) static STOP_AFTER_SEALING: Cell<bool> = const { Cell::new(false) };
        /// Not a plant: a step a test runs inside load, between the fencing swap and the sweep
        /// (whichever comes first), so another owner can act in that window.
        pub(crate) static BETWEEN_FENCE_AND_SWEEP: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    pub(crate) type Plant = &'static LocalKey<Cell<bool>>;

    pub(crate) fn armed(plant: Plant) -> bool {
        plant.with(Cell::get)
    }

    /// Arms a plant on this thread until dropped.
    #[must_use]
    pub(crate) struct Armed(Plant);

    impl Armed {
        pub(crate) fn new(plant: Plant) -> Self {
            plant.with(|on| on.set(true));
            Self(plant)
        }
    }

    impl Drop for Armed {
        fn drop(&mut self) {
            self.0.with(|on| on.set(false));
        }
    }

    pub(crate) fn between_fence_and_sweep() {
        let step = BETWEEN_FENCE_AND_SWEEP.with(|slot| slot.borrow_mut().take());
        if let Some(step) = step {
            step();
        }
    }
}

fn served_roots() -> &'static RwLock<Vec<(PathBuf, Arc<ServedRoot>)>> {
    static ROOTS: OnceLock<RwLock<Vec<(PathBuf, Arc<ServedRoot>)>>> = OnceLock::new();
    ROOTS.get_or_init(|| RwLock::new(Vec::new()))
}

impl MaintenanceRoots {
    pub(crate) fn same_routes(&self, other: &Self) -> bool {
        self.0.iter().zip(&other.0).all(|pair| match pair {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        })
    }
}

/// Serve every path under `root` from `store`, under `prefix` (empty, or ending in `/`).
///
/// Loads the root's directory record and fences every earlier owner by swapping it, seals every
/// file a previous owner may still be appending to, and removes objects no record names (a file
/// created by an owner that stopped before naming it).
pub fn serve_root_from_object_store(root: &Path, store: Arc<dyn ObjectStore>, prefix: &str) -> io::Result<()> {
    serve(root, store, prefix, false)
}

/// Serve `root` as [`serve_root_from_object_store`] does, with each file's appends held in memory
/// and written as one append when the file is synced, when [`COMMIT_BATCH_BYTES`] are waiting,
/// or when the root stops being served. For a root whose writer syncs at its own commit points
/// (the slab root), this turns one request per record into one per commit.
pub fn serve_root_from_object_store_batched(root: &Path, store: Arc<dyn ObjectStore>, prefix: &str) -> io::Result<()> {
    serve(root, store, prefix, true)
}

fn serve(root: &Path, store: Arc<dyn ObjectStore>, prefix: &str, batched: bool) -> io::Result<()> {
    // Whatever an earlier serving of this root still holds is written BEFORE the load, whose seal
    // would otherwise refuse it. The earlier serving stays registered until the new one replaces
    // it, so a path under the root resolves to the store for the whole load and never to the
    // local disk.
    #[cfg(test)]
    if plants::armed(&plants::PLANT_STOP_BEFORE_LOAD) {
        stop_serving_root(root);
    }
    // `earlier` keeps the replaced root alive until the end of this function, so its last handle
    // drops after the registry write lock is released: anything a `Drop` of a served root ever does
    // (it has none today) must stay outside that lock.
    let earlier: Vec<Arc<ServedRoot>> = served_roots()
        .read()
        .expect("served roots lock")
        .iter()
        .filter(|(existing, _)| existing == root)
        .map(|(_, served)| Arc::clone(served))
        .collect();
    #[cfg(test)]
    let earlier = if plants::armed(&plants::PLANT_SKIP_FLUSH_BEFORE_LOAD) { Vec::new() } else { earlier };
    for served in &earlier {
        write_held(root, served);
    }
    let mut served = ServedRoot::load(store, prefix)?;
    served.batched = batched;
    let mut roots = served_roots().write().expect("served roots lock");
    take_root(&mut roots, root);
    roots.push((root.to_path_buf(), Arc::new(served)));
    Ok(())
}

/// Write what `served` still holds. A failure loses those appends, exactly as a failed sync loses
/// unsynced bytes on a local disk, so it is logged rather than dropped.
fn write_held(root: &Path, served: &ServedRoot) {
    if let Err(error) = served.flush_all() {
        tracing::error!(root = %root.display(), %error, "a served root could not write the appends it held; they are lost");
    }
}

fn take_root(roots: &mut Vec<(PathBuf, Arc<ServedRoot>)>, root: &Path) -> Vec<Arc<ServedRoot>> {
    let mut taken = Vec::new();
    roots.retain(|(existing, served)| {
        if existing == root {
            served.detached.store(true, Ordering::Release);
            taken.push(Arc::clone(served));
            false
        } else {
            true
        }
    });
    taken
}

/// Stop serving `root` from an object store, writing any appends it still holds. Its objects
/// stay where they are.
pub fn stop_serving_root(root: &Path) {
    let taken = take_root(&mut served_roots().write().expect("served roots lock"), root);
    for served in taken {
        write_held(root, &served);
    }
}

/// Stop serving `root` as a process that died would: appends it still holds are lost.
#[cfg(test)]
pub(crate) fn drop_serving_root_unwritten(root: &Path) {
    take_root(&mut served_roots().write().expect("served roots lock"), root);
}

/// Whether `path` is under a root served from an object store.
pub(crate) fn is_served(path: impl AsRef<Path>) -> bool {
    served(path.as_ref()).is_some()
}

fn enclosing_root<'a>(
    roots: &'a [(PathBuf, Arc<ServedRoot>)],
    path: &Path,
) -> Option<&'a (PathBuf, Arc<ServedRoot>)> {
    roots.iter()
        .filter(|(root, _)| path.starts_with(root))
        .max_by_key(|(root, _)| root.components().count())
}

/// The served root `path` is under, and its name relative to that root (`""` for the root).
fn served(path: &Path) -> Option<(Arc<ServedRoot>, String)> {
    let roots = served_roots().read().expect("served roots lock");
    if roots.is_empty() {
        return None;
    }
    let (root, served) = enclosing_root(&roots, path)?;
    let mut parts = Vec::new();
    for component in path.strip_prefix(root).ok()?.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_str()?.to_string()),
            Component::CurDir => {}
            _ => return None,
        }
    }
    Some((Arc::clone(served), parts.join("/")))
}

// A served file number is meaningful only within the mount that issued it.
// Keep a weak identity so old streams cannot keep an unmounted store alive.
#[derive(Debug, Clone)]
pub(crate) struct MaintenanceOwner(Option<std::sync::Weak<ServedRoot>>);

impl MaintenanceOwner {
    pub(crate) fn capture(path: &Path) -> Self {
        Self(served(path).map(|(root, _)| Arc::downgrade(&root)))
    }

    pub(crate) fn open_index_source(&self, path: &Path) -> io::Result<StorageFile> {
        match (&self.0, served(path)) {
            (None, None) => File::open(path).map(|file| StorageFile(Handle::Local(file))),
            (Some(owner), Some((root, name))) if owner.ptr_eq(&Arc::downgrade(&root)) => {
                root.check_fence()?;
                root.open(&name, OpenAs::Existing)
            }
            _ => Err(io::Error::new(io::ErrorKind::WouldBlock, "Index source mount changed")),
        }
    }

    pub(crate) fn open_append(&self, path: &Path) -> io::Result<StorageFile> {
        match (&self.0, served(path)) {
            (None, None) => OpenOptions::new().create(true).append(true).open(path)
                .map(|file| StorageFile(Handle::Local(file))),
            (Some(owner), Some((root, name))) if owner.ptr_eq(&Arc::downgrade(&root)) => {
                root.check_fence()?;
                root.open(&name, OpenAs::AppendCreating)
            }
            _ => Err(io::Error::new(io::ErrorKind::WouldBlock, "storage mount changed")),
        }
    }

    pub(crate) fn check(&self, path: &Path) -> io::Result<()> {
        match (&self.0, served(path)) {
            (None, None) => Ok(()),
            (Some(owner), Some((root, _))) if owner.ptr_eq(&Arc::downgrade(&root)) => root.check_fence(),
            _ => Err(io::Error::new(io::ErrorKind::WouldBlock, "storage mount changed")),
        }
    }
}

fn not_found(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, format!("nothing named {name}"))
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, what.to_string())
}

impl MaintenanceOwner {
    // A sealed piece must have a published length. Resolve its name and
    // length under one directory lock on the stream's original mount.
    pub(crate) fn sealed_index_len(&self, path: &Path) -> io::Result<Option<u64>> {
        let (root, name) = match (&self.0, served(path)) {
            (None, None) => {
                let metadata = fs::symlink_metadata(path)?;
                return Ok(metadata.is_file().then(|| metadata.len()));
            }
            (Some(owner), Some((root, name))) if owner.ptr_eq(&Arc::downgrade(&root)) => (root, name),
            _ => return Err(io::ErrorKind::WouldBlock.into()),
        };
        let pending = root.unwritten();
        let directory = root.lock();
        root.check_fence()?;
        if directory.is_dir(&name) {
            return Ok(None);
        }
        let id = directory.names.get(&name).ok_or_else(|| not_found(&name))?;
        if pending.contains_key(id) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let file = directory.files.get(id).ok_or_else(|| not_found(&name))?;
        Ok(Some(file.len()))
    }

    // A served mark fits in one object. Publish its complete contents and
    // name together, without exposing an empty file or a buffered tail.
    pub(crate) fn replace_index_mark(&self, path: &Path, value: String) -> io::Result<()> {
        let (root, name) = match (&self.0, served(path)) {
            (None, None) => {
                let temp = path.with_extension("indexmark.tmp");
                fs::write(&temp, value)?;
                return fs::rename(temp, path);
            }
            (Some(owner), Some((root, name))) if owner.ptr_eq(&Arc::downgrade(&root)) => (root, name),
            _ => return Err(io::ErrorKind::WouldBlock.into()),
        };
        root.check_fence()?;
        let mut directory = root.lock();
        ServedRoot::require_parent(&directory, &name)?;
        if directory.is_dir(&name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let mut next = directory.clone();
        let file = next.new_file();
        let extent = root.new_extent(&mut next, Bytes::from(value))?;
        next.files.get_mut(&file).expect("new mark").extents_mut().push(extent);
        let previous = next.insert_name(name, file);
        let orphaned = previous.map_or_else(Vec::new, |id| next.release(id));
        let gone = previous.filter(|id| !next.files.contains_key(id));
        root.publish(&mut next)?;
        *directory = next;
        drop(directory);
        if let Some(id) = gone {
            root.unwritten().remove(&id);
        }
        root.delete_objects(orphaned)
    }
}

fn parent_of(name: &str) -> &str {
    name.rsplit_once('/').map_or("", |(parent, _)| parent)
}

// ---------------------------------------------------------------------------------------------
// The handle and metadata types the callers hold.
// ---------------------------------------------------------------------------------------------

/// A file (or directory) held open.
pub(crate) struct StorageFile(Handle);

enum Handle {
    Local(File),
    /// A served directory, opened only so it can be synced; there is nothing to sync.
    Directory,
    Object(ObjectHandle),
}

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_BOUND_PEER_OPEN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

impl std::fmt::Debug for StorageFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Handle::Local(file) => write!(f, "StorageFile({file:?})"),
            Handle::Directory => write!(f, "StorageFile(served directory)"),
            Handle::Object(handle) => write!(f, "StorageFile(served file {})", handle.file),
        }
    }
}

impl MaintenanceOwner {
    pub(crate) fn served_roll_source(&self, path: &Path) -> io::Result<Option<StorageFile>> {
        if self.0.is_some() {
            self.open_index_source(path).map(Some)
        } else {
            self.check(path)?;
            Ok(None)
        }
    }
}

pub(crate) struct ServedPrefix {
    owner: std::sync::Weak<ServedRoot>,
    file: u64,
    cuts: u64,
    pub(crate) committed: u64,
    pub(crate) visible: u64,
}

impl ServedPrefix {
    pub(crate) fn extends(&self, earlier: &Self) -> bool {
        self.owner.ptr_eq(&earlier.owner) && self.file == earlier.file
            && self.cuts == earlier.cuts && self.committed >= earlier.committed
    }
}

impl StorageFile {
    pub(crate) fn served_prefix(&self, path: &Path) -> io::Result<ServedPrefix> {
        let Handle::Object(handle) = &self.0 else { return Err(moved_error()); };
        let (root, name) = served(path).ok_or_else(moved_error)?;
        if !Arc::ptr_eq(&root, &handle.served) { return Err(moved_error()); }
        let pending = root.unwritten();
        let directory = root.lock();
        root.check_fence()?;
        if directory.names.get(&name) != Some(&handle.file) { return Err(moved_error()); }
        let state = directory.files.get(&handle.file).ok_or_else(moved_error)?;
        let committed = state.len();
        let held = pending.get(&handle.file).map_or(0, |tail| tail.as_slice().len() as u64);
        Ok(ServedPrefix {
            owner: Arc::downgrade(&root), file: handle.file, cuts: state.cuts, committed,
            visible: committed.checked_add(held).ok_or_else(|| invalid("file length overflow"))?,
        })
    }

    pub(crate) fn local_file_mut(&mut self) -> Option<&mut std::fs::File> {
        match &mut self.0 {
            Handle::Local(file) => Some(file),
            _ => None,
        }
    }

    pub(crate) fn check_current_served_root(&self, path: &Path) -> io::Result<()> {
        if matches!(&self.0, Handle::Object(_)) && !self.belongs_to_current_root(path) {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "the serving owner was replaced"));
        }
        Ok(())
    }

    /// A served peer is opened through the original root, never a newly routed
    /// root between qualification and open. Local callers keep their own flags.
    pub(crate) fn open_peer_in_served_root(&self, path: &Path, create: bool) -> io::Result<Option<Self>> {
        let Handle::Object(handle) = &self.0 else { return Ok(None); };
        let Some((current, name)) = served(path).filter(|(current, _)| Arc::ptr_eq(current, &handle.served)) else {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "the serving owner was replaced"));
        };
        #[cfg(test)]
        if let Some(hook) = BEFORE_BOUND_PEER_OPEN.with(|slot| slot.borrow_mut().take()) { hook(); }
        let mode = if create { OpenAs::AppendCreating } else { OpenAs::Existing };
        current.open(&name, mode).map(Some)
    }

    // File ordinals can repeat across mounts. Resolve each route once and
    // check the names under the same directory lock as publication.
    pub(crate) fn seal_served_index_source(&self, from: &Path, to: &Path) -> io::Result<bool> {
        match (&self.0, served(from), served(to)) {
            (Handle::Local(_), None, None) => Ok(false),
            (Handle::Object(source), Some((root, active)), Some((same, sealed)))
                if Arc::ptr_eq(&source.served, &root) && Arc::ptr_eq(&root, &same) => {
                    root.check_fence()?;
                    crate::durability_metrics::record_barrier("engine_index_log_seal");
                    self.sync_all()?;
                    root.rename_matching(&active, &sealed, Some((source.file, None)))?;
                    Ok(true)
                }
            _ => Err(io::ErrorKind::WouldBlock.into()),
        }
    }

    pub(crate) fn create_survivor(&self, path: &Path) -> io::Result<Self> {
        match (&self.0, served(path)) {
            (Handle::Object(h), Some((root, name))) if Arc::ptr_eq(&h.served, &root) => root.create_new(&name),
            (Handle::Local(_), None) => OpenOptions::new().write(true).create_new(true).open(path)
                .map(|file| Self(Handle::Local(file))),
            _ => Err(io::ErrorKind::WouldBlock.into()),
        }
    }

    pub(crate) fn remove_index_piece(self, path: &Path) -> io::Result<()> {
        match (self.0, served(path)) {
            (Handle::Object(h), Some((root, name))) if Arc::ptr_eq(&h.served, &root) => {
                root.remove_matching(&name, Some(h.file))
            }
            (Handle::Local(file), None) => {
                drop(file);
                fs::remove_file(path)
            }
            _ => Err(io::ErrorKind::WouldBlock.into()),
        }
    }

    pub(crate) fn install_survivor(&self, from: &Path, source: &Self, to: &Path) -> io::Result<()> {
        match (&self.0, &source.0, served(from), served(to)) {
            (Handle::Object(a), Handle::Object(b), Some((root, scratch)), Some((same, target)))
                if Arc::ptr_eq(&root, &a.served) && Arc::ptr_eq(&root, &b.served) && Arc::ptr_eq(&root, &same) => {
                    root.rename_matching(&scratch, &target, Some((a.file, Some(b.file))))
                }
            (Handle::Local(_), Handle::Local(_), None, None) => fs::rename(from, to),
            _ => Err(io::ErrorKind::WouldBlock.into()),
        }
    }

    pub(crate) fn roll_peer_wal(&self, active: &Path, sealed: &Path, header: &[u8]) -> io::Result<bool> {
        let Handle::Object(handle) = &self.0 else {
            if !self.belongs_to_current_root(active) {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "the serving owner was replaced"));
            }
            return Ok(false);
        };
        match (served(active), served(sealed)) {
            (Some((root, active)), Some((same, sealed)))
                if Arc::ptr_eq(&root, &handle.served) && Arc::ptr_eq(&same, &handle.served) => {
                    handle.served.roll_wal_with_header(&active, &sealed, header)?;
                    Ok(true)
                }
            _ => Err(io::Error::new(io::ErrorKind::WouldBlock, "the serving owner was replaced")),
        }
    }

    /// Compare the actual open namespace, not just the reused root pathname.
    pub(crate) fn belongs_to_current_root(&self, path: &Path) -> bool {
        match (&self.0, served(path)) {
            (Handle::Object(handle), Some((current, _))) => Arc::ptr_eq(&handle.served, &current),
            (Handle::Local(_), None) => true,
            _ => false,
        }
    }

    /// Return only evidence from this write. The caller still retains its real
    /// source lease; neither this result nor a successful check authorizes GC.
    pub(crate) fn write_all_at_with_proof(&self, bytes: &[u8], offset: u64) -> io::Result<Option<StreamAppendProof>> {
        let Handle::Object(handle) = &self.0 else {
            self.write_all_at(bytes, offset)?;
            return Ok(None);
        };
        if bytes.is_empty() {
            self.write_all_at(bytes, offset)?;
            return Ok(None);
        }
        let gate = handle.served.append_gate(handle.file);
        let _turn = gate.lock().expect("served append gate");
        if offset != handle.served.len_of(handle.file) {
            return Err(invalid("an object is written only at its end"));
        }
        if handle.served.batched {
            handle.served.check_fence()?;
            let end = offset.checked_add(bytes.len() as u64)
                .ok_or_else(|| invalid("an append range overflowed"))?;
            let pending = Arc::new(std::sync::OnceLock::new());
            handle.served.append_under_gate(handle.file, bytes, Some(Arc::downgrade(&pending)))?;
            return Ok(Some(StreamAppendProof {
                stream: handle.served.clone(), file: handle.file,
                start: offset, end,
                evidence: StreamAppendEvidence::Pending(pending),
            }));
        }
        let (_, evidence) = handle.served.append_now_receipt(
            handle.file, Bytes::copy_from_slice(bytes), false, true)?;
        Ok(evidence.map(|evidence| StreamAppendProof {
            stream: handle.served.clone(), file: handle.file,
            start: evidence.start, end: evidence.end,
            evidence: StreamAppendEvidence::Published(Arc::new(evidence)),
        }))
    }

    pub(crate) fn metadata(&self) -> io::Result<StorageMetadata> {
        match &self.0 {
            Handle::Local(file) => file.metadata().map(StorageMetadata::of_file),
            Handle::Directory => Ok(StorageMetadata::directory()),
            Handle::Object(handle) => Ok(handle.served.metadata_of(handle.file)),
        }
    }

    /// Cut the file to `len` bytes. Only ever shortens: a failed append's rollback, a torn tail.
    pub(crate) fn set_len(&self, len: u64) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.set_len(len),
            Handle::Directory => Err(invalid("a directory has no length")),
            Handle::Object(handle) => handle.served.truncate(handle.file, len),
        }
    }

    /// An object append is durable when the store acknowledges it, so a sync writes what a
    /// batched root still holds for the file, and otherwise has nothing to do.
    pub(crate) fn sync_all(&self) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.sync_all(),
            Handle::Directory => Ok(()),
            Handle::Object(handle) => handle.served.flush(handle.file),
        }
    }

    pub(crate) fn sync_data(&self) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.sync_data(),
            Handle::Directory => Ok(()),
            Handle::Object(handle) => handle.served.flush(handle.file),
        }
    }

    /// A second handle on the same file, at the same position.
    pub(crate) fn try_clone(&self) -> io::Result<StorageFile> {
        Ok(StorageFile(match &self.0 {
            Handle::Local(file) => Handle::Local(file.try_clone()?),
            Handle::Directory => Handle::Directory,
            Handle::Object(handle) => Handle::Object(ObjectHandle {
                served: Arc::clone(&handle.served),
                file: handle.file,
                pos: handle.pos,
                ahead: Bytes::new(),
                ahead_at: 0,
            }),
        }))
    }

    /// Read up to `buf.len()` bytes at `offset`, without moving the handle's position.
    pub(crate) fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        match &self.0 {
            Handle::Local(file) => local_read_at(file, buf, offset),
            Handle::Directory => Err(invalid("a directory is not readable")),
            Handle::Object(handle) => {
                let len = handle.served.len_of(handle.file);
                if offset >= len || buf.is_empty() {
                    return Ok(0);
                }
                let want = (buf.len() as u64).min(len - offset);
                let bytes = handle.served.read(handle.file, offset, want)?;
                buf[..bytes.len()].copy_from_slice(&bytes);
                Ok(bytes.len())
            }
        }
    }

    /// Write all of `bytes` at `offset`, without moving the handle's position. An object is only
    /// ever written at its end.
    pub(crate) fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => local_write_all_at(file, bytes, offset),
            Handle::Directory => Err(invalid("a directory is not writable")),
            Handle::Object(handle) => {
                let gate = handle.served.append_gate(handle.file);
                let _turn = gate.lock().expect("served append gate");
                if offset != handle.served.len_of(handle.file) {
                    return Err(invalid("an object is written only at its end"));
                }
                if !bytes.is_empty() {
                    handle.served.check_fence()?;
                    handle.served.append_under_gate(handle.file, bytes, None)?;
                }
                Ok(())
            }
        }
    }

    /// Fill `buf` from `offset`, or fail if the file ends first.
    pub(crate) fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let mut filled = 0;
        while filled < buf.len() {
            match self.read_at(&mut buf[filled..], offset + filled as u64)? {
                0 => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "file ended before the range did")),
                read => filled += read,
            }
        }
        Ok(())
    }
}

/// The descriptor of a local file, so a test can tell whether a writer kept the same one open.
/// A served file has no descriptor and answers -1.
#[cfg(unix)]
impl std::os::unix::io::AsRawFd for StorageFile {
    fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
        match &self.0 {
            Handle::Local(file) => file.as_raw_fd(),
            Handle::Directory | Handle::Object(_) => -1,
        }
    }
}

#[cfg(unix)]
fn local_read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt as _;
    file.read_at(buf, offset)
}

#[cfg(not(unix))]
fn local_read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    let mut file = file.try_clone()?;
    file.seek(SeekFrom::Start(offset))?;
    file.read(buf)
}

#[cfg(unix)]
fn local_write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, offset)
}

#[cfg(not(unix))]
fn local_write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    let mut file = file.try_clone()?;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(bytes)
}

impl Read for StorageFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.0 {
            Handle::Local(file) => file.read(buf),
            Handle::Directory => Err(invalid("a directory is not readable")),
            Handle::Object(handle) => handle.read(buf),
        }
    }
}

impl Write for StorageFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut self.0 {
            Handle::Local(file) => file.write(buf),
            Handle::Directory => Err(invalid("a directory is not writable")),
            Handle::Object(handle) => handle.write(buf),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        match &mut self.0 {
            Handle::Local(file) => file.write_all(buf),
            Handle::Directory => Err(invalid("a directory is not writable")),
            // One append per call: an object append is a request, and splitting one record
            // into several appends would make it several requests.
            Handle::Object(handle) => handle.write(buf).map(|_| ()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.0 {
            Handle::Local(file) => file.flush(),
            Handle::Directory | Handle::Object(_) => Ok(()),
        }
    }
}

impl Seek for StorageFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        match &mut self.0 {
            Handle::Local(file) => file.seek(pos),
            Handle::Directory => Err(invalid("a directory is not seekable")),
            Handle::Object(handle) => handle.seek(pos),
        }
    }
}

/// What the store reports about a file: its length, whether it is a directory, and an identity
/// that changes when the file is replaced (on unix, device and inode; on an object store, the
/// object holding it).
#[derive(Clone, Debug)]
pub(crate) struct StorageMetadata {
    len: u64,
    is_dir: bool,
    /// As the local filesystem reports it: a symlink, fifo or socket is neither a file nor a
    /// directory. Every object is a file.
    is_file: bool,
    modified: Option<SystemTime>,
    created: Option<SystemTime>,
    identity: (u64, u64),
    times: Times,
}

/// Modification and status-change times as (seconds, nanoseconds).
pub(crate) type Times = ((i64, i64), (i64, i64));

impl StorageMetadata {
    pub(crate) fn of_file(metadata: fs::Metadata) -> Self {
        #[cfg(unix)]
        let identity = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(not(unix))]
        let identity = (0, 0);
        #[cfg(unix)]
        let times = {
            use std::os::unix::fs::MetadataExt;
            ((metadata.mtime(), metadata.mtime_nsec()), (metadata.ctime(), metadata.ctime_nsec()))
        };
        #[cfg(not(unix))]
        let times = ((0, 0), (0, 0));
        Self {
            len: metadata.len(),
            is_dir: metadata.is_dir(),
            is_file: metadata.is_file(),
            modified: metadata.modified().ok(),
            created: metadata.created().ok(),
            identity,
            times,
        }
    }

    fn directory() -> Self {
        Self { len: 0, is_dir: true, is_file: false, modified: None, created: None, identity: (0, 0), times: ((0, 0), (0, 0)) }
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn is_file(&self) -> bool {
        self.is_file
    }

    pub(crate) fn is_dir(&self) -> bool {
        self.is_dir
    }

    pub(crate) fn modified(&self) -> io::Result<SystemTime> {
        self.modified.ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "no modification time"))
    }

    /// When the file was created, where the store records it.
    pub(crate) fn created(&self) -> io::Result<SystemTime> {
        self.created.ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "no creation time"))
    }

    /// Two metadata name the same stored file when these are equal.
    pub(crate) fn identity(&self) -> (u64, u64) {
        self.identity
    }

    /// When the file was last modified and last changed, as (seconds, nanoseconds); on an
    /// object store, both are its write count.
    pub(crate) fn times(&self) -> Times {
        self.times
    }
}

/// One entry of a directory listing.
pub(crate) struct StorageEntry {
    path: PathBuf,
    file_type: StorageFileType,
}

/// Whether an entry is a directory or a file, as `std::fs::FileType` answers it (on local disk,
/// a symlink, fifo or socket is neither).
#[derive(Clone, Copy, Debug)]
pub(crate) struct StorageFileType {
    is_dir: bool,
    is_file: bool,
}

impl StorageFileType {
    pub(crate) fn is_dir(&self) -> bool {
        self.is_dir
    }

    pub(crate) fn is_file(&self) -> bool {
        self.is_file
    }
}

impl StorageEntry {
    pub(crate) fn into_path(self) -> PathBuf {
        self.path
    }

    pub(crate) fn path(&self) -> PathBuf {
        self.path.clone()
    }

    pub(crate) fn file_name(&self) -> OsString {
        self.path.file_name().map(OsString::from).unwrap_or_default()
    }

    pub(crate) fn file_type(&self) -> io::Result<StorageFileType> {
        Ok(self.file_type)
    }

    pub(crate) fn metadata(&self) -> io::Result<StorageMetadata> {
        metadata(&self.path)
    }
}

// ---------------------------------------------------------------------------------------------
// The operations.
// ---------------------------------------------------------------------------------------------

/// Create a directory and every missing parent. On an object store this is one swap that names
/// the new directories, so a file created inside one is never named in a directory that is not.
pub(crate) fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.create_dir_all(&name),
        None => fs::create_dir_all(path),
    }
}

/// Open a file to read it. Also opens a directory so it can be synced.
pub(crate) fn open_read(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.open(&name, OpenAs::Existing),
        None => File::open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open a file to read it and truncate a torn end.
pub(crate) fn open_read_write(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.open(&name, OpenAs::Existing),
        None => OpenOptions::new().read(true).write(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open a file to append to it, creating it if it is new.
pub(crate) fn open_append(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.open(&name, OpenAs::AppendCreating),
        None => OpenOptions::new().create(true).append(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open an existing file to append to it; it is an error if the file does not exist.
pub(crate) fn open_append_existing(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.open(&name, OpenAs::AppendExisting),
        None => OpenOptions::new().append(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open an existing file to read it from the start and append to it.
pub(crate) fn open_read_append(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        // An object handle always appends at the end, so it opens at the start for reading.
        Some((served, name)) => served.open(&name, OpenAs::Existing),
        None => OpenOptions::new().read(true).append(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open a file to write it at chosen offsets, creating it if it is new; nothing is truncated.
pub(crate) fn open_write_creating(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.open(&name, OpenAs::AppendCreating),
        None => OpenOptions::new().create(true).write(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open a file to read and write it, creating it if it is new; nothing is truncated.
pub(crate) fn open_read_write_creating(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.open(&name, OpenAs::AppendCreating),
        None => OpenOptions::new().create(true).read(true).write(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open an existing file to write (truncate or sync) it.
pub(crate) fn open_write(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.open(&name, OpenAs::Existing),
        None => OpenOptions::new().write(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

#[cfg(test)]
thread_local! {
    static BEFORE_RESTORE_RENAME: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

impl MaintenanceOwner {
    fn restore_target(&self, path: &Path) -> io::Result<Option<(Arc<ServedRoot>, String)>> {
        match (&self.0, served(path)) {
            (None, None) => Ok(None),
            (Some(owner), Some((root, name))) if owner.ptr_eq(&Arc::downgrade(&root)) => {
                root.check_fence()?;
                Ok(Some((root, name)))
            }
            _ => Err(io::Error::new(io::ErrorKind::WouldBlock, "restore mount changed")),
        }
    }

    pub(crate) fn create_restore_root(&self, path: &Path) -> io::Result<()> {
        match self.restore_target(path)? {
            Some((root, name)) => root.create_dir_all(&name),
            None => fs::create_dir_all(path),
        }
    }
}

// The temporary name is reused across restarts. Never publish a peer's
// staged bytes or overwrite a target replaced while our sync was in flight.
pub(crate) fn write_restore_metadata(owner: &MaintenanceOwner, temp: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let (mut file, expected) = match (owner.restore_target(temp)?, owner.restore_target(path)?) {
        (None, None) => (StorageFile(Handle::Local(File::create(temp)?)), None),
        (Some((root, scratch)), Some((same, target))) if Arc::ptr_eq(&root, &same) => {
            let prior = root.lock().names.get(&target).copied();
            (root.create(&scratch)?, prior)
        }
        _ => return Err(io::ErrorKind::WouldBlock.into()),
    };
    file.write_all(bytes)?;
    file.sync_all()?;
    #[cfg(test)]
    if let Some(action) = BEFORE_RESTORE_RENAME.with(|hook| hook.borrow_mut().take()) {
        action();
    }
    match (&file.0, served(temp), served(path)) {
        (Handle::Local(_), None, None) => fs::rename(temp, path),
        (Handle::Object(handle), Some((root, scratch)), Some((same, target)))
            if Arc::ptr_eq(&handle.served, &root) && Arc::ptr_eq(&root, &same) => {
                root.rename_matching(&scratch, &target, Some((handle.file, expected)))
            }
        _ => Err(io::ErrorKind::WouldBlock.into()),
    }
}

/// Create (or empty) a file.
pub(crate) fn create(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.create(&name),
        None => File::create(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Create a file to write it; it is an error if anything already has its name.
pub(crate) fn create_new(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    create_new_as(path.as_ref(), OpenOptions::new().write(true).create_new(true))
}

/// [`create_new`], with every write appended at the end.
pub(crate) fn create_new_append(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    create_new_as(path.as_ref(), OpenOptions::new().write(true).append(true).create_new(true))
}

/// [`create_new`], readable as well.
pub(crate) fn create_new_read_write(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    create_new_as(path.as_ref(), OpenOptions::new().read(true).write(true).create_new(true))
}

/// A new file is empty, so an object append lands where a local write at its start would.
fn create_new_as(path: &Path, local: &OpenOptions) -> io::Result<StorageFile> {
    match served(path) {
        Some((served, name)) => served.create_new(&name),
        None => local.open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// The whole of a file.
pub(crate) fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => {
            let file = served.file_named(&name)?;
            let len = served.len_of(file);
            if len == 0 {
                return Ok(Vec::new());
            }
            served.read(file, 0, len).map(Vec::from)
        }
        None => fs::read(path),
    }
}

pub(crate) fn metadata(path: impl AsRef<Path>) -> io::Result<StorageMetadata> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.metadata_named(&name),
        None => fs::metadata(path).map(StorageMetadata::of_file),
    }
}

/// Metadata without following a link: an inventory refuses a name that is not a plain file.
pub(crate) fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<StorageMetadata> {
    let path = path.as_ref();
    match served(path) {
        Some(_) => metadata(path),
        None => fs::symlink_metadata(path).map(StorageMetadata::of_file),
    }
}

pub(crate) fn exists(path: impl AsRef<Path>) -> bool {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.exists(&name),
        None => path.exists(),
    }
}

/// Whether `path` exists, failing only when that cannot be determined.
pub(crate) fn try_exists(path: impl AsRef<Path>) -> io::Result<bool> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => Ok(served.exists(&name)),
        None => path.try_exists(),
    }
}

/// The entries of a directory.
pub(crate) fn list(dir: impl AsRef<Path>) -> io::Result<std::vec::IntoIter<io::Result<StorageEntry>>> {
    list_candidates(dir.as_ref(), "")
}

// Local callers still see every entry and every file-type error. A served
// directory can seek to the candidate names before allocating paths.
pub(crate) fn list_candidates(dir: &Path, prefix: &str) -> io::Result<std::vec::IntoIter<io::Result<StorageEntry>>> {
    let entries: Vec<io::Result<StorageEntry>> = match served(dir) {
        Some((served, name)) => served
            .children(&name, prefix)?
            .into_iter()
            .map(|(child, is_dir)| {
                Ok(StorageEntry { path: dir.join(child), file_type: StorageFileType { is_dir, is_file: !is_dir } })
            })
            .collect(),
        None => fs::read_dir(dir)?
            .map(|entry| {
                let entry = entry?;
                let real = entry.file_type()?;
                Ok(StorageEntry { path: entry.path(), file_type: StorageFileType { is_dir: real.is_dir(), is_file: real.is_file() } })
            })
            .collect(),
    };
    Ok(entries.into_iter())
}

pub(crate) fn remove(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) => served.remove(&name),
        None => fs::remove_file(path),
    }
}

/// Rename a file: seal it under a new name, install a rewrite over another, or move it to
/// another directory under the same root.
pub(crate) fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let (from, to) = (from.as_ref(), to.as_ref());
    match (served(from), served(to)) {
        (Some((served, from_name)), Some((same, to_name))) if Arc::ptr_eq(&served, &same) => served.rename(&from_name, &to_name),
        (None, None) => fs::rename(from, to),
        _ => Err(invalid("a rename cannot move a file between stores")),
    }
}

/// Publish an already-synced outgoing WAL piece and its new active header in one directory swap.
/// Returns false for local paths so their caller can use the filesystem rollover protocol.
pub(crate) fn roll_wal_with_header(active: &Path, sealed: &Path, header: &[u8]) -> io::Result<bool> {
    match (served(active), served(sealed)) {
        (Some((root, active)), Some((same, sealed))) if Arc::ptr_eq(&root, &same) => {
            root.roll_wal_with_header(&active, &sealed, header)?;
            Ok(true)
        }
        (None, None) => Ok(false),
        _ => Err(invalid("a WAL roll cannot move a file between stores")),
    }
}

/// Give the file at `original` a second name, `link`. On an object store both names hold the
/// same object, which goes when the last of them is removed.
pub(crate) fn hard_link(original: impl AsRef<Path>, link: impl AsRef<Path>) -> io::Result<()> {
    let (original, link) = (original.as_ref(), link.as_ref());
    match (served(original), served(link)) {
        (Some((served, from_name)), Some((same, to_name))) if Arc::ptr_eq(&served, &same) => served.link(&from_name, &to_name),
        (None, None) => fs::hard_link(original, link),
        _ => Err(invalid("a link cannot join two stores")),
    }
}

/// Make a directory's entries durable: fsync it on local disk. On an object store the entries
/// were durable when the directory record was swapped, so there is nothing to do; a directory
/// that does not exist is still an error, as it is on disk.
pub(crate) fn sync_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    match served(path) {
        Some((served, name)) if served.is_dir(&name) => Ok(()),
        Some((_, name)) => Err(not_found(&name)),
        None => File::open(path)?.sync_all(),
    }
}

// ---------------------------------------------------------------------------------------------
// The object-store side.
// ---------------------------------------------------------------------------------------------

/// How much a reader fetches per request; callers read files through small buffers.
const OBJECT_READ_AHEAD: u64 = 1 << 20;

#[cfg(test)]
thread_local! {
    pub(crate) static REQUESTED_RANGE_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Each owner numbers its objects and files from its epoch shifted up by this much, so an owner
/// fenced while it was creating an object can never write a key the next owner will use.
const OBJECT_EPOCH_SHIFT: u32 = 40;

/// How many held bytes make a batched root write a file's appends without waiting for a sync.
pub(crate) const COMMIT_BATCH_BYTES: usize = 512 << 10;

/// How much of an extent is read per request while looking for an earlier owner's seal.
const SEAL_SCAN_CHUNK: u64 = 8 << 20;

#[derive(Clone, PartialEq, Message)]
struct ServedDirectoryRecord {
    #[prost(uint64, tag = "1")]
    next_object: u64,
    /// One entry per name; two names holding one file are hard links.
    #[prost(message, repeated, tag = "2")]
    files: Vec<ServedFileRecord>,
    /// Every directory under the root, by its path relative to the root.
    #[prost(string, repeated, tag = "3")]
    dirs: Vec<String>,
    /// Raised by every owner when it starts serving the root, in the swap that fences the owners
    /// before it.
    #[prost(uint64, tag = "4")]
    owner_epoch: u64,
    /// The seal of every owner that started serving the root and has not yet recorded where it
    /// sealed each open extent. The swap that records those lengths clears them.
    #[prost(bytes = "vec", repeated, tag = "5")]
    seals: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct ServedFileRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    file: u64,
    /// The file's bytes, in order.
    #[prost(message, repeated, tag = "3")]
    extents: Vec<ServedExtentRecord>,
    /// When the file was created, in unix microseconds (0: not recorded).
    #[prost(uint64, tag = "4")]
    created_unix_micros: u64,
    /// When the file was last appended to or truncated, as of the last swap.
    #[prost(uint64, tag = "5")]
    modified_unix_micros: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ServedExtentRecord {
    #[prost(uint64, tag = "1")]
    object: u64,
    /// A sealed extent's exact length. An open extent only grows between records, so this is
    /// where it was when the record was last written.
    #[prost(uint64, tag = "2")]
    len: u64,
    #[prost(bool, tag = "3")]
    sealed: bool,
}

fn now_micros() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_micros() as u64)
}

fn time_of(micros: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_micros(micros)
}

/// Part of a file: a prefix of one object. Only a file's last extent may be open; appends go to
/// it, and nothing is ever appended to a sealed one.
#[derive(Clone, Copy, Debug)]
struct Extent {
    // Derived on mount. Only the last extent can change length in place.
    start: u64,
    object: u64,
    len: u64,
    sealed: bool,
    // Only the current owner appends. Load seals the old objects before it
    // returns, so the upper bound need not change the directory wire format.
    charged_pages: usize,
}

struct AppendEvidence {
    object: u64,
    object_start: u64,
    start: u64,
    end: u64,
    proof: Arc<dyn AppendRangeProof>,
}

type PendingAppendEvidence = std::sync::OnceLock<Option<Arc<AppendEvidence>>>;

enum StreamAppendEvidence {
    Published(Arc<AppendEvidence>),
    Pending(Arc<PendingAppendEvidence>),
}

/// Same-operation content evidence bound to the actual file and extent. It is
/// not a replacement for the WAL reader lease or conditional Index completion.
pub(crate) struct StreamAppendProof {
    stream: Arc<ServedRoot>,
    file: u64,
    start: u64,
    end: u64,
    evidence: StreamAppendEvidence,
}

impl StreamAppendProof {
    fn evidence(&self) -> Option<&AppendEvidence> {
        match &self.evidence {
            StreamAppendEvidence::Published(evidence) => Some(evidence.as_ref()),
            StreamAppendEvidence::Pending(pending) => pending.get()?.as_deref(),
        }
    }

    pub(crate) fn is_available(&self) -> bool {
        self.evidence().is_some()
    }

    #[cfg(test)]
    pub(crate) fn verify(&self, source: &StorageFile, offset: u64, length: u64) -> io::Result<bool> {
        let Some(prepared) = self.prepare_verification(source, offset, length)? else {
            return Ok(false);
        };
        verify_append_ranges(vec![prepared])
    }

    pub(crate) fn prepare_verification(
        &self, source: &StorageFile, offset: u64, length: u64,
    ) -> io::Result<Option<PreparedAppendRangeVerification<'_>>> {
        self.stream.check_fence()?;
        let Handle::Object(handle) = &source.0 else { return Ok(None); };
        let Some(evidence) = self.evidence() else { return Ok(None); };
        if !Arc::ptr_eq(&handle.served, &self.stream) || handle.file != self.file
            || length == 0 || offset < self.start || offset < evidence.start
        {
            return Ok(None);
        }
        let Some(end) = offset.checked_add(length).filter(|end| *end <= self.end && *end <= evidence.end) else {
            return Ok(None);
        };
        if !self.maps(evidence, offset, end) { return Ok(None); }
        let Some(object_offset) = evidence.object_start.checked_add(offset - evidence.start) else {
            return Ok(None);
        };
        Ok(Some(PreparedAppendRangeVerification {
            stream_proof: self, evidence, offset, end, object_offset,
        }))
    }

    fn maps(&self, evidence: &AppendEvidence, offset: u64, end: u64) -> bool {
        let directory = self.stream.lock();
        let Some(state) = directory.files.get(&self.file) else { return false; };
        let Some(extent) = state.from_offset(offset).first() else { return false; };
        extent.start <= offset && end <= extent.start + extent.len
            && extent.object == evidence.object
            && evidence.object_start.checked_add(offset - evidence.start) == Some(offset - extent.start)
    }
}

pub(crate) struct PreparedAppendRangeVerification<'a> {
    stream_proof: &'a StreamAppendProof,
    evidence: &'a AppendEvidence,
    offset: u64,
    end: u64,
    object_offset: u64,
}

/// Join all original observations before returning authority to the caller.
/// Each producer keeps its own identity/integrity checks. A false result must
/// not hide a hard error from another member of the captured window.
pub(crate) fn verify_append_ranges(ranges: Vec<PreparedAppendRangeVerification<'_>>) -> io::Result<bool> {
    use futures_util::{stream, StreamExt};
    const MAX_IN_FLIGHT: usize = 8;
    if ranges.is_empty() { return Ok(false); }
    let jobs: Vec<_> = ranges.iter().map(|range| {
        let key = range.stream_proof.stream.object_key(range.evidence.object);
        let proof = Arc::clone(&range.evidence.proof);
        let offset = range.object_offset;
        let length = range.end - range.offset;
        async move { proof.verify(&key, offset, length).await }
    }).collect();
    let outcomes = crate::durable_log::wait(async move {
        stream::iter(jobs).buffered(MAX_IN_FLIGHT).collect::<Vec<_>>().await
    });
    let mut all = true;
    for outcome in outcomes {
        all &= outcome.map_err(store_error)?;
    }
    // Check the mappings after the join, not merely after each individual RPC.
    for range in ranges {
        range.stream_proof.stream.check_fence()?;
        all &= range.stream_proof.maps(range.evidence, range.offset, range.end);
    }
    Ok(all)
}

#[derive(Default)]
struct HeldBuffer {
    bytes: BytesMut,
    observations: Vec<std::sync::Weak<PendingAppendEvidence>>,
}

enum HeldAppend {
    Buffered(HeldBuffer),
    InFlight(Bytes),
}

impl HeldAppend {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Buffered(held) => &held.bytes,
            Self::InFlight(bytes) => bytes,
        }
    }
}

#[derive(Clone, Default)]
struct FileState {
    // A truncation can be followed by an append to precisely the old size.
    // Scope this counter to one file in one mount, including all its aliases.
    cuts: u64,
    // Names beyond the first. Rebuilt from the directory record on mount.
    aliases: usize,
    // Directory publication stages a private copy. Unchanged files
    // share their extent histories across that copy, including sealed logs.
    extents: Arc<Vec<Extent>>,
    sealed_prefix: Option<Arc<SealedPrefix>>,
    /// Unix microseconds.
    created: u64,
    /// Unix microseconds. Moves on every append and truncation; written at the next swap.
    modified: u64,
}

// Only sealed extents are immutable. The open tail, names and timestamps
// are encoded afresh for every swap.
struct SealedPrefix {
    count: usize,
    wire: Vec<u8>,
}

impl FileState {
    fn encode_sealed_prefix(&mut self) {
        let count = self.extents.iter().take_while(|extent| extent.sealed).count();
        self.sealed_prefix = (count >= 8).then(|| {
            let mut wire = Vec::new();
            for extent in &self.extents[..count] {
                let record = ServedExtentRecord {
                    object: extent.object, len: extent.len, sealed: true,
                };
                prost::encoding::message::encode(3, &record, &mut wire);
            }
            Arc::new(SealedPrefix { count, wire })
        });
    }

    fn extents_mut(&mut self) -> &mut Vec<Extent> {
        Arc::make_mut(&mut self.extents)
    }

    fn len(&self) -> u64 {
        self.extents.last().map_or(0, |extent| extent.start + extent.len)
    }

    fn from_offset(&self, offset: u64) -> &[Extent] {
        let first = self.extents.partition_point(|extent| extent.start + extent.len <= offset);
        &self.extents[first..]
    }

    /// The extent appends go to, while there is one.
    fn open_extent(&self) -> Option<Extent> {
        self.extents.last().copied().filter(|extent| !extent.sealed)
    }

    fn touch(&mut self) {
        // Strictly later than before, so two writes in one microsecond still differ.
        self.modified = now_micros().max(self.modified + 1);
    }
}

// Appends change file contents without changing their names. Readers can
// retain a snapshot without holding the directory lock during enumeration.
#[derive(Clone, Default)]
struct FileNames {
    pieces: PieceGenerations,
    // Number of sealed aliases and last published length, by file id.
    sealed_files: imbl::HashMap<u64, (usize, u64)>,
    by_name: Arc<imbl::OrdMap<String, u64>>,
    by_file: imbl::HashMap<u64, imbl::OrdSet<String>>,
    changed: imbl::OrdSet<String>,
    touched: imbl::OrdSet<u64>,
}

struct EncodedNames {
    count: usize,
    last: Arc<String>,
    bytes: std::ops::Range<usize>,
}

impl std::ops::Deref for FileNames {
    type Target = imbl::OrdMap<String, u64>;

    fn deref(&self) -> &Self::Target {
        &self.by_name
    }
}

impl FileNames {
    #[cfg(test)]
    fn insert(&mut self, name: String, file: u64) -> Option<u64> {
        self.insert_file(name, file, 0)
    }

    fn insert_file(&mut self, name: String, file: u64, len: u64) -> Option<u64> {
        let old = self.remove(&name);
        if let Some((shard, path)) = crate::wal::sealed_wal_key(&name) {
            let entry = self.pieces.entry(shard).or_default();
            entry.adjust(path.0.clone(), 0, len);
            entry.paths.insert(path);
            entry.generation = Arc::new(());
            let state = self.sealed_files.entry(file).or_insert((0, len));
            debug_assert_eq!(state.1, len);
            state.0 += 1;
        }
        self.changed.insert(name.clone());
        self.by_file.entry(file).or_default().insert(name.clone());
        Arc::make_mut(&mut self.by_name).insert(name, file);
        old
    }

    fn remove(&mut self, name: &str) -> Option<u64> {
        let file = Arc::make_mut(&mut self.by_name).remove(name)?;
        if let Some((shard, path)) = crate::wal::sealed_wal_key(name) {
            let entry = self.pieces.get_mut(&shard).expect("sealed piece paths");
            let state = self.sealed_files.get_mut(&file).expect("sealed file");
            entry.paths.remove(&path);
            entry.adjust(path.0, state.1, 0);
            state.0 -= 1;
            if state.0 == 0 {
                self.sealed_files.remove(&file);
            }
            if entry.paths.is_empty() {
                self.pieces.remove(&shard);
            } else {
                entry.generation = Arc::new(());
            }
        }
        let names = self.by_file.get_mut(&file).expect("live file names");
        names.remove(name);
        if names.is_empty() {
            self.by_file.remove(&file);
        }
        self.changed.insert(name.to_owned());
        Some(file)
    }

    fn resized(&mut self, file: u64, len: u64) {
        self.touch(file);
        let Some(&(_, old)) = self.sealed_files.get(&file) else { return };
        if old == len { return; }
        self.sealed_files.get_mut(&file).expect("sealed file").1 = len;
        for name in self.by_file.get(&file).expect("sealed aliases") {
            if let Some((shard, (base, _, _))) = crate::wal::sealed_wal_key(name) {
                self.pieces.get_mut(&shard).expect("sealed paths").adjust(base, old, len);
            }
        }
    }

    fn touch(&mut self, file: u64) {
        if !self.touched.contains(&file) {
            self.touched.insert(file);
        }
    }

    fn dirty_names(&self) -> imbl::OrdSet<String> {
        let mut changed = self.changed.clone();
        for file in &self.touched {
            if let Some(names) = self.by_file.get(file) {
                changed.extend(names.iter().cloned());
            }
        }
        changed
    }
}

// Order by directory, numeric log id, then spelling for ties.
type PiecePaths = imbl::OrdSet<(String, u64, String)>;
#[derive(Clone, Default)]
struct ShardPieces {
    paths: PiecePaths,
    generation: Arc<()>,
    bytes: imbl::HashMap<String, u128>,
}

impl ShardPieces {
    fn adjust(&mut self, base: String, old: u64, new: u64) {
        let total = self.bytes.get(&base).copied().unwrap_or(0) - u128::from(old) + u128::from(new);
        if total == 0 {
            self.bytes.remove(&base);
        } else {
            self.bytes.insert(base, total);
        }
    }
}

type PieceGenerations = imbl::HashMap<crate::types::ShardId, ShardPieces>;

#[derive(Debug)]
pub(crate) struct WalNames {
    owner: std::sync::Weak<ServedRoot>,
    generation: Option<std::sync::Weak<()>>,
}

impl WalNames {
    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        self.owner.ptr_eq(&other.owner) && match (&self.generation, &other.generation) {
            (Some(left), Some(right)) => left.ptr_eq(right),
            (None, None) => true,
            _ => false,
        }
    }
}

#[derive(Clone)]
pub(crate) struct ServedNames {
    pieces: PieceGenerations,
    owner: std::sync::Weak<ServedRoot>,
    names: Arc<imbl::OrdMap<String, u64>>,
    base: String,
}

// Compare allocations, not timestamps or lengths. A weak handle forces
// copy-on-write edits to detach but never retains the retired contents.
#[derive(Debug)]
pub(crate) struct ServedFileVersion {
    owner: std::sync::Weak<ServedRoot>,
    names: std::sync::Weak<imbl::OrdMap<String, u64>>,
    extents: std::sync::Weak<Vec<Extent>>,
    file: u64,
}

impl ServedFileVersion {
    pub(crate) fn capture(path: &Path) -> Option<Self> {
        let (root, name) = served(path)?;
        let pending = root.unwritten();
        let directory = root.lock();
        root.check_fence().ok()?;
        let file = *directory.names.get(&name)?;
        if pending.contains_key(&file) {
            return None;
        }
        let state = directory.files.get(&file)?;
        Some(Self {
            owner: Arc::downgrade(&root),
            names: Arc::downgrade(&directory.names.by_name),
            extents: Arc::downgrade(&state.extents),
            file,
        })
    }

    pub(crate) fn same_contents(&self, other: &Self) -> bool {
        self.file == other.file && self.owner.ptr_eq(&other.owner)
            && self.extents.ptr_eq(&other.extents)
    }

    pub(crate) fn unchanged_during_read(&self, other: &Self) -> bool {
        self.names.ptr_eq(&other.names) && self.same_contents(other)
    }
}

pub(crate) struct PieceSnapshot {
    pub(crate) inventory: ServedNames,
    files: imbl::HashMap<u64, FileState>,
}

fn capture_names<T>(dir: &Path, take: impl FnOnce(ServedNames, &Directory) -> T) -> Option<T> {
    let (root, name) = served(dir)?;
    let base = if name.is_empty() { name } else { format!("{name}/") };
    let directory = root.lock();
    let names = Arc::clone(&directory.names.by_name);
    let pieces = directory.names.pieces.clone();
    Some(take(ServedNames { pieces, names, base, owner: Arc::downgrade(&root) }, &directory))
}

pub(crate) fn served_names(dir: &Path) -> Option<ServedNames> {
    capture_names(dir, |names, _| names)
}

pub(crate) fn served_piece_snapshot(dir: &Path) -> Option<PieceSnapshot> {
    capture_names(dir, |inventory, directory| PieceSnapshot { inventory, files: directory.files.clone() })
}

#[cfg(test)]
thread_local! {
    static LIST_CAPTURED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(crate) static FAIL_PIECE_DELETE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// Keep the immutable history and a reverse cursor. Building a flat delete
// list under the directory lock would visit every extent before the first
// request could be admitted.
#[derive(Debug)]
struct RetiredFile {
    extents: Arc<Vec<Extent>>,
    remaining: usize,
}

#[must_use]
#[derive(Debug)]
pub(crate) struct PieceCleanup(Option<(std::sync::Weak<ServedRoot>, Vec<RetiredFile>)>);

impl PieceCleanup {
    // The CAS retired the names. Consume only acknowledged deletions.
    // A new owner sweeps unreferenced objects after fencing at mount.
    pub(crate) fn finish(&mut self, mut admit: impl FnMut() -> bool) -> io::Result<bool> {
        let Some((owner, files)) = &mut self.0 else { return Ok(true) };
        let root = owner.upgrade().ok_or(io::ErrorKind::WouldBlock)?;
        // Repeated mounts can leave one file spanning many sealed extents.
        // Bound requests independently of the number of names retired.
        for _ in 0..16 {
            let Some(file) = files.last_mut() else { break };
            if !admit() { break; }
            root.check_fence()?;
            #[cfg(test)]
            if FAIL_PIECE_DELETE.with(std::cell::Cell::get) {
                return Err(io::Error::other("injected WAL extent cleanup failure"));
            }
            let key = root.object_key(file.extents[file.remaining - 1].object);
            root.call(move |store| async move { store.delete(&key).await }).or_else(ignore_missing)?;
            file.remaining -= 1;
            if file.remaining == 0 {
                files.pop();
            }
        }
        Ok(files.is_empty())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("sealed file is busy")]
pub(crate) struct PieceBusy;

impl PieceBusy {
    fn error() -> io::Error {
        io::Error::new(io::ErrorKind::WouldBlock, Self)
    }

    pub(crate) fn caused(error: &io::Error) -> bool {
        error.get_ref().is_some_and(|source| source.is::<Self>())
    }
}

impl MaintenanceOwner {
    pub(crate) fn remove_piece(
        &self, snapshot: Option<&PieceSnapshot>, paths: &[&Path], successor: Option<&Path>,
    ) -> io::Result<PieceCleanup> {
        let Some(first) = paths.first() else { return Ok(PieceCleanup(None)) };
        let (root, snapshot) = match (&self.0, snapshot, served(first)) {
            (None, None, None) if paths.len() == 1 => {
                fs::remove_file(first)?;
                return Ok(PieceCleanup(None));
            }
            (Some(owner), Some(snapshot), Some((root, _)))
                if owner.ptr_eq(&Arc::downgrade(&root)) && owner.ptr_eq(&snapshot.inventory.owner) => (root, snapshot),
            _ => return Err(io::ErrorKind::WouldBlock.into()),
        };
        root.check_fence()?;
        let mut entries = Vec::with_capacity(paths.len() + 1);
        let mut ids = BTreeSet::new();
        for path in paths.iter().copied().chain(successor) {
            let (current, name) = served(path).ok_or(io::ErrorKind::WouldBlock)?;
            if !Arc::ptr_eq(&root, &current) {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            let file = snapshot.inventory.names.get(&name).copied().ok_or(io::ErrorKind::WouldBlock)?;
            ids.insert(file);
            entries.push((name, file));
        }
        // An alias can append or truncate without changing the file id.
        // Never wait on a file operation while holding the retention lock.
        let gates: Vec<_> = ids.iter().map(|id| root.append_gate(*id)).collect();
        let mut turns = Vec::with_capacity(gates.len());
        for gate in &gates {
            turns.push(gate.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => PieceBusy::error(),
                std::sync::TryLockError::Poisoned(_) => io::Error::other("served append gate poisoned"),
            })?);
        }
        {
            let pending = root.unwritten();
            if ids.iter().any(|id| pending.contains_key(id)) {
                return Err(PieceBusy::error());
            }
        }
        let mut directory = root.lock();
        for (name, file) in &entries {
            let same = snapshot.files.get(file).zip(directory.files.get(file))
                .is_some_and(|(before, now)| Arc::ptr_eq(&before.extents, &now.extents));
            if !same || directory.names.get(name) != Some(file) {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        let mut next = directory.clone();
        let mut removed = BTreeSet::new();
        for (name, file) in entries.into_iter().take(paths.len()) {
            if next.names.remove(&name) != Some(file) {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            if next.last_name_removed(file) {
                removed.insert(file);
            }
        }
        let mut retired = Vec::with_capacity(removed.len());
        for file in &removed {
            if let Some(state) = next.files.remove(file) {
                let remaining = state.extents.len();
                if remaining != 0 {
                    retired.push(RetiredFile { extents: state.extents, remaining });
                }
            }
        }
        if let Err(error) = root.publish(&mut next) {
            root.fence(FenceReason::LayoutUnknown);
            return Err(error);
        }
        *directory = next;
        drop(directory);
        drop(turns);
        Ok(PieceCleanup(Some((Arc::downgrade(&root), retired))))
    }
}

impl ServedNames {
    pub(crate) fn sealed_bytes(&self, shard: crate::types::ShardId) -> u64 {
        let sum = self.pieces.get(&shard).and_then(|entry| entry.bytes.get(&self.base));
        sum.copied().unwrap_or(0).min(u128::from(u64::MAX)) as u64
    }

    pub(crate) fn ordered_seals<'a>(
        &'a self, dir: &'a Path, shard: crate::types::ShardId,
    ) -> impl Iterator<Item = (u64, PathBuf)> + 'a {
        self.pieces.get(&shard).into_iter()
            .flat_map(move |entry| entry.paths.range((self.base.clone(), 0u64, String::new())..))
            .take_while(move |(base, _, _)| base == &self.base)
            .map(move |(_, start, name)| (*start, dir.join(name)))
    }

    // Only for a fixed writer's sealed paths and lengths. Destructive
    // operations still validate the complete directory and file versions.
    pub(crate) fn wal_token(&self, shard: crate::types::ShardId) -> WalNames {
        WalNames {
            owner: self.owner.clone(),
            generation: self.pieces.get(&shard).map(|entry| Arc::downgrade(&entry.generation)),
        }
    }

    #[cfg(test)]
    pub(crate) fn token(&self) -> std::sync::Weak<imbl::OrdMap<String, u64>> {
        Arc::downgrade(&self.names)
    }

    pub(crate) fn children<'a>(&'a self, dir: &'a Path, prefix: &str) -> impl Iterator<Item = StorageEntry> + 'a {
        let start = format!("{}{prefix}", self.base);
        self.names.range(start.clone()..)
            .take_while(move |(key, _)| key.starts_with(&start))
            .filter_map(move |(key, _)| {
                let child = key.strip_prefix(&self.base)?;
                (!child.contains('/')).then(|| StorageEntry {
                    path: dir.join(child),
                    file_type: StorageFileType { is_dir: false, is_file: true },
                })
            })
    }
}

/// What a root holds. Every naming step builds the next one on a copy and keeps it only once the
/// swap that writes it succeeded.
#[derive(Clone, Default)]
struct Directory {
    /// The record's bytes as last written (or loaded): the swap's expected value.
    written: Option<Bytes>,
    owner_epoch: u64,
    next_object: u64,
    names: FileNames,
    encoded_names: Arc<Vec<EncodedNames>>,
    encoded_dirs: Option<(imbl::OrdSet<String>, Bytes)>,
    dirs: imbl::OrdSet<String>,
    /// Every file a name holds; a file leaves when the last name holding it goes.
    files: imbl::HashMap<u64, FileState>,
    seals: Vec<Vec<u8>>,
}

impl Directory {
    fn is_dir(&self, name: &str) -> bool {
        name.is_empty() || self.dirs.contains(name)
    }

    fn insert_name(&mut self, name: String, file: u64) -> Option<u64> {
        let len = self.files.get(&file).expect("linked file").len();
        self.names.insert_file(name, file, len)
    }

    fn add_alias(&mut self, file: u64) {
        self.files.get_mut(&file).expect("linked file").aliases += 1;
    }

    fn last_name_removed(&mut self, file: u64) -> bool {
        let state = self.files.get_mut(&file).expect("unlinked file");
        if state.aliases == 0 {
            return true;
        }
        state.aliases -= 1;
        false
    }

    /// Drop `file` when no name holds it any more, answering the objects to delete once the swap
    /// that drops it succeeded.
    fn release(&mut self, file: u64) -> Vec<u64> {
        if !self.last_name_removed(file) {
            return Vec::new();
        }
        self.files.remove(&file).map_or_else(Vec::new, |state| state.extents.iter().map(|extent| extent.object).collect())
    }

    fn take_number(&mut self) -> u64 {
        let number = self.next_object;
        self.next_object += 1;
        number
    }

    /// A new empty file, created now. It holds no object until the first append.
    fn new_file(&mut self) -> u64 {
        let file = self.take_number();
        let now = now_micros();
        self.files.insert(file, FileState { cuts: 0, aliases: 0, extents: Arc::default(), sealed_prefix: None, created: now, modified: now });
        file
    }

    #[cfg(test)]
    fn record(&self) -> Vec<u8> {
        self.encode_directory(false).0
    }

    fn cached_dirs(&self) -> Option<&Bytes> {
        let (dirs, bytes) = self.encoded_dirs.as_ref()?;
        dirs.ptr_eq(&self.dirs).then_some(bytes)
    }

    fn accept_record(&mut self, record: Bytes, blocks: Vec<EncodedNames>, dirs: std::ops::Range<usize>) {
        // Slice the new publication even on a cache hit. A slice into the old
        // record would retain the whole previous directory after every swap.
        self.encoded_dirs = Some((self.dirs.clone(), record.slice(dirs)));
        self.written = Some(record);
        self.encoded_names = Arc::new(blocks);
        self.names.changed.clear();
        self.names.touched.clear();
    }

    fn encode_directory(&self, reuse: bool) -> (Vec<u8>, Vec<EncodedNames>, std::ops::Range<usize>) {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        use prost::encoding::{bytes, message, string, uint64};

        // The previous publication is a good size hint for a directory changed by one operation.
        // Reuse the scratch file record instead of allocating a name and extent list per entry.
        // A single extra varint byte would otherwise double the allocation.
        let capacity = self.written.as_ref().map_or(0, |old| old.len().saturating_add(512));
        let mut encoded = Vec::with_capacity(capacity);
        if self.next_object != 0 {
            uint64::encode(1, &self.next_object, &mut encoded);
        }
        let empty = FileState::default();
        let mut entry = ServedFileRecord::default();
        // Blocks end at an inclusive name. The last one covers new names
        // beyond the previous maximum so sequential inserts fill a block.
        let previous = self.written.as_ref().filter(|_| reuse);
        let blocks = previous.map_or(&[][..], |_| self.encoded_names.as_slice());
        let mut output = Vec::<EncodedNames>::with_capacity(blocks.len());
        // Deletion can leave just one survivor per old block. The bytes
        // already abut in the new record, so combine their descriptors
        // without decoding the unchanged files or copying the bytes again.
        let mut finish = |next: EncodedNames| {
            if let Some(prev) = output.last_mut() {
                if prev.count + next.count <= 64 {
                    debug_assert_eq!(prev.bytes.end, next.bytes.start);
                    prev.bytes.end = next.bytes.end;
                    prev.last = next.last;
                    prev.count += next.count;
                    return;
                }
            }
            output.push(next);
        };
        let dirty = if blocks.is_empty() { Default::default() } else { self.names.dirty_names() };
        let mut changes = dirty.iter().peekable();
        let mut lower = Unbounded;
        for index in 0..blocks.len().max(1) {
            let block = blocks.get(index);
            let last = index + 1 >= blocks.len();
            let mut rebuild = block.is_none();
            if let Some(block) = block {
                while changes.peek().is_some_and(|name| last || *name <= block.last.as_ref()) {
                    rebuild = true;
                    changes.next();
                }
                if !rebuild {
                    let begin = encoded.len();
                    encoded.extend_from_slice(&previous.expect("published directory")[block.bytes.clone()]);
                    finish(EncodedNames { count: block.count, last: block.last.clone(), bytes: begin..encoded.len() });
                    lower = Excluded(block.last.as_ref());
                    continue;
                }
            }
            let upper = if last { Unbounded } else { Included(block.unwrap().last.as_ref()) };
            let mut entries = self.names.range::<_, String>((lower, upper)).peekable();
            let mut begin = encoded.len();
            let mut count = 0;
            let mut midpoint = None;
            while let Some((name, file)) = entries.next() {
                let state = self.files.get(file).unwrap_or(&empty);
                entry.name.clear();
                entry.name.push_str(name);
                entry.file = *file;
                entry.extents.clear();
                let prefix = state.sealed_prefix.as_deref();
                let skip = prefix.map_or(0, |held| held.count);
                entry.extents.extend(state.extents[skip..].iter().map(|extent| ServedExtentRecord {
                    object: extent.object,
                    len: extent.len,
                    sealed: extent.sealed,
                }));
                entry.created_unix_micros = state.created;
                entry.modified_unix_micros = state.modified;
                if let Some(prefix) = prefix {
                    // Field 2 is a length-delimited file. Emit the first two
                    // fields, the cached field-3 entries, then the live suffix.
                    let len = entry.encoded_len() + prefix.wire.len();
                    prost::encoding::encode_key(2, prost::encoding::WireType::LengthDelimited, &mut encoded);
                    prost::encoding::encode_varint(len as u64, &mut encoded);
                    if !entry.name.is_empty() {
                        string::encode(1, &entry.name, &mut encoded);
                    }
                    if entry.file != 0 {
                        uint64::encode(2, &entry.file, &mut encoded);
                    }
                    encoded.extend_from_slice(&prefix.wire);
                    for extent in &entry.extents {
                        message::encode(3, extent, &mut encoded);
                    }
                    if state.created != 0 {
                        uint64::encode(4, &state.created, &mut encoded);
                    }
                    if state.modified != 0 {
                        uint64::encode(5, &state.modified, &mut encoded);
                    }
                } else {
                    message::encode(2, &entry, &mut encoded);
                }
                count += 1;
                if !blocks.is_empty() && count == 32 {
                    midpoint = Some((name, encoded.len()));
                }
                if count == 64 && !blocks.is_empty() && entries.peek().is_some() {
                    // Leave room on both sides of a split for later insertions.
                    let (middle, offset) = midpoint.take().expect("half block");
                    finish(EncodedNames { count: 32, last: Arc::new(middle.clone()), bytes: begin..offset });
                    begin = offset;
                    count = 32;
                    midpoint = Some((name, encoded.len()));
                } else if count == 64 || entries.peek().is_none() {
                    finish(EncodedNames { count, last: Arc::new(name.clone()), bytes: begin..encoded.len() });
                    begin = encoded.len();
                    count = 0;
                }
            }
            if let Some(block) = block {
                lower = Excluded(block.last.as_ref());
            }
        }
        let dirs_start = encoded.len();
        if let Some(bytes) = self.cached_dirs().filter(|_| reuse) {
            encoded.extend_from_slice(bytes);
        } else {
            for dir in &self.dirs {
                string::encode(3, dir, &mut encoded);
            }
        }
        let dirs = dirs_start..encoded.len();
        if self.owner_epoch != 0 {
            uint64::encode(4, &self.owner_epoch, &mut encoded);
        }
        for seal in &self.seals {
            bytes::encode(5, seal, &mut encoded);
        }
        (encoded, output, dirs)
    }
}

/// How many requests a served root has sent to the store, by kind. Each is counted once the store
/// has answered, so a request that failed is not in it. `served_storage_counters` totals every
/// root served by this process; a root also keeps its own, which a test reads.
#[derive(Default)]
struct RequestCounts {
    append_requests: AtomicU64,
    append_bytes: AtomicU64,
    sync_writes: AtomicU64,
    directory_swaps: AtomicU64,
    object_creates: AtomicU64,
    seal_appends: AtomicU64,
}

static TOTAL_REQUESTS: RequestCounts = RequestCounts {
    append_requests: AtomicU64::new(0),
    append_bytes: AtomicU64::new(0),
    sync_writes: AtomicU64::new(0),
    directory_swaps: AtomicU64::new(0),
    object_creates: AtomicU64::new(0),
    seal_appends: AtomicU64::new(0),
};

impl RequestCounts {
    fn read(&self) -> ServedStorageCounters {
        ServedStorageCounters {
            append_requests: self.append_requests.load(Ordering::Relaxed),
            append_bytes: self.append_bytes.load(Ordering::Relaxed),
            sync_writes: self.sync_writes.load(Ordering::Relaxed),
            directory_swaps: self.directory_swaps.load(Ordering::Relaxed),
            object_creates: self.object_creates.load(Ordering::Relaxed),
            seal_appends: self.seal_appends.load(Ordering::Relaxed),
        }
    }
}

/// The requests served roots have sent to the store, by kind.
///
/// - `append_requests`, `append_bytes`: appends to a file's open object, and what they carried.
///   On a root that writes every append at once this is one per record; on a batched root it is
///   one per sync, per full batch, per truncation and per stop.
/// - `sync_writes`: syncs of a batched root that had held appends to write. Appends per sync is
///   `append_requests / sync_writes`.
/// - `directory_swaps`: conditional replacements of a root's directory record (a file created,
///   renamed, removed or given a new extent).
/// - `object_creates`: new objects put, one for each extent a file opens.
/// - `seal_appends`: seals appended to open extents when a root is loaded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServedStorageCounters {
    pub append_requests: u64,
    pub append_bytes: u64,
    pub sync_writes: u64,
    pub directory_swaps: u64,
    pub object_creates: u64,
    pub seal_appends: u64,
}

/// Totals for every root this process has served.
pub fn served_storage_counters() -> ServedStorageCounters {
    TOTAL_REQUESTS.read()
}

/// Counters for an exact registered root.
pub(crate) fn served_storage_root_counters(path: &Path) -> Option<ServedStorageCounters> {
    let roots = served_roots().read().expect("served roots lock");
    roots.iter().find(|(root, _)| root == path).map(|(_, root)| root.counters())
}

/// Resolve the three recipients once per tick. Later checks read only local
/// flags, even if an operation against the store is stalled.
pub(crate) struct MaintenanceRoots([Option<Arc<ServedRoot>>; 3], bool);

#[derive(Debug, Clone)]
pub(crate) struct MaintenanceOrigins([Option<std::sync::Weak<ServedRoot>>; 3]);

impl MaintenanceRoots {
    pub(crate) fn capture(paths: [&Path; 3]) -> Self {
        let roots = served_roots().read().expect("served roots lock");
        Self(paths.map(|path| {
            enclosing_root(&roots, path).map(|(_, root)| Arc::clone(root))
        }), false)
    }

    pub(crate) fn origins(&self) -> MaintenanceOrigins {
        MaintenanceOrigins(std::array::from_fn(|i| self.0[i].as_ref().map(Arc::downgrade)))
    }

    pub(crate) fn verify(mut self, original: &MaintenanceOrigins) -> Self {
        self.1 = self.0.iter().zip(&original.0).any(|pair| match pair {
            (Some(now), Some(opened)) => !opened.ptr_eq(&Arc::downgrade(now)),
            (None, None) => false,
            _ => true,
        });
        self
    }

    pub(crate) fn has_served_recipient(&self) -> bool {
        self.0.iter().any(Option::is_some)
    }

    pub(crate) fn layout_fenced(&self) -> bool {
        self.0.iter().flatten().any(|root| root.fenced.load(Ordering::SeqCst))
    }

    #[cfg(test)]
    pub(crate) fn fence_layout_for_test(&self, index: usize) {
        self.0[index].as_ref().expect("served recipient").fence(FenceReason::LayoutUnknown);
    }

    pub(crate) fn lost_owner(&self) -> bool {
        self.1 || self.0.iter().flatten().any(|root| {
            root.detached.load(Ordering::Acquire) || root.ownership_lost.load(Ordering::SeqCst)
        })
    }
}

#[derive(Default)]
struct AppendGates {
    files: HashMap<u64, Arc<Mutex<()>>>,
    rotation: std::collections::VecDeque<u64>,
    #[cfg(test)]
    examined: usize,
}

impl AppendGates {
    const KEEP: usize = 1024;

    fn acquire(&mut self, file: u64) -> Arc<Mutex<()>> {
        // One queue entry per file. Clone before rotating so this caller,
        // like a waiter on the file mutex, keeps its own gate alive.
        let gate = self.files.entry(file).or_insert_with(|| {
            self.rotation.push_back(file);
            Arc::default()
        }).clone();
        // A lookup adds at most one gate. Two probes also make progress
        // on old entries during a stream of new file numbers.
        for _ in 0..2 {
            if self.files.len() <= Self::KEEP {
                break;
            }
            let id = self.rotation.pop_front().expect("missing append gate");
            #[cfg(test)]
            { self.examined += 1; }
            if Arc::strong_count(&self.files[&id]) == 1 {
                self.files.remove(&id);
            } else {
                self.rotation.push_back(id);
            }
        }
        gate
    }
}

struct ServedRoot {
    counts: RequestCounts,
    store: Arc<dyn ObjectStore>,
    append_limits: Option<AppendObjectLimits>,
    prefix: String,
    directory: Mutex<Directory>,
    /// Set once another writer is known to have reached this root (a refused swap, or an append
    /// that landed somewhere this owner did not expect). Every later append and naming step fails.
    fenced: AtomicBool,
    ownership_lost: AtomicBool,
    detached: AtomicBool,
    /// One append (or truncation) at a time per file, so the end this owner expects is the end
    /// it last saw.
    appending: Mutex<AppendGates>,
    /// Whether appends are held until a sync (see [`serve_root_from_object_store_batched`]).
    batched: bool,
    /// Each file's appends not yet written to the store, which follow its last extent. Locked
    /// before the directory whenever both are held, so a reader sees a held append either here
    /// or in the extent, never in both or neither.
    unwritten: Mutex<HashMap<u64, HeldAppend>>,
}

#[derive(Clone, Copy)]
enum FenceReason {
    LayoutUnknown,
    OwnershipLost,
}

/// A rejected directory CAS proved this writer's published root was replaced.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ServedRootOwnershipLost {
    #[error("another owner has taken this served root over; serve it again to use it")]
    PreviouslyObserved,
    #[error("the served directory record: {0}")]
    DirectoryCas(String),
}

fn moved_error() -> io::Error {
    io::Error::other("the file was truncated or removed while an append to it was in flight")
}

fn store_error(error: ObjectStoreError) -> io::Error {
    match error {
        ObjectStoreError::NotFound(key) => io::Error::new(io::ErrorKind::NotFound, format!("object not found: {key}")),
        ObjectStoreError::Io(error) => error,
        other => io::Error::other(other.to_string()),
    }
}

fn ignore_missing(error: io::Error) -> io::Result<()> {
    if error.kind() == io::ErrorKind::NotFound {
        Ok(())
    } else {
        Err(error)
    }
}

/// Where the first of `seals` starts in `bytes`.
fn first_seal(bytes: &[u8], seals: &[Vec<u8>]) -> Option<usize> {
    seals
        .iter()
        .filter(|seal| !seal.is_empty())
        .filter_map(|seal| bytes.windows(seal.len()).position(|window| window == seal.as_slice()))
        .min()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpenAs {
    Existing,
    AppendExisting,
    AppendCreating,
}

fn valid_append_receipt(
    key: &str, bytes: u64, receipt: &temporalstore_snapshot::object_store::AppendBlobReceipt,
) -> bool {
    receipt.key == key
        && receipt.bytes_written == bytes
        && receipt.start_offset.checked_add(bytes) == Some(receipt.end_offset)
        && receipt.end_offset <= receipt.object_length
}

impl ServedRoot {
    fn count(&self, pick: fn(&RequestCounts) -> &AtomicU64, n: u64) {
        pick(&self.counts).fetch_add(n, Ordering::Relaxed);
        pick(&TOTAL_REQUESTS).fetch_add(n, Ordering::Relaxed);
    }

    fn counters(&self) -> ServedStorageCounters {
        self.counts.read()
    }

    fn directory_key(&self) -> String {
        format!("{}directory", self.prefix)
    }

    fn object_key(&self, object: u64) -> String {
        format!("{}object-{object:020}", self.prefix)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Directory> {
        self.directory.lock().expect("served directory lock")
    }

    /// One request to the store, waited on from this (synchronous) caller.
    fn call<T, F>(&self, request: impl FnOnce(Arc<dyn ObjectStore>) -> F) -> io::Result<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, ObjectStoreError>> + Send + 'static,
    {
        self.call_raw(request).map_err(store_error)
    }

    fn call_raw<T, F>(&self, request: impl FnOnce(Arc<dyn ObjectStore>) -> F) -> Result<T, ObjectStoreError>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, ObjectStoreError>> + Send + 'static,
    {
        crate::durable_log::wait(request(Arc::clone(&self.store)))
    }

    fn mutation_error(&self, error: ObjectStoreError) -> io::Error {
        // A lost acknowledgement may leave the published name, object number
        // or append offset ahead of our local copy. Reopen before another write.
        if matches!(&error, ObjectStoreError::OutcomeUnknown { .. }) {
            self.fence(FenceReason::LayoutUnknown);
        }
        store_error(error)
    }

    fn check_fence(&self) -> io::Result<()> {
        if !self.fenced.load(Ordering::SeqCst) {
            return Ok(());
        }
        if self.ownership_lost.load(Ordering::SeqCst) {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, ServedRootOwnershipLost::PreviouslyObserved));
        }
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the served root layout is uncertain; serve it again to use it",
        ))
    }

    fn fence(&self, reason: FenceReason) {
        // An uncertain roll reply must not erase a definitive CAS rejection.
        if matches!(reason, FenceReason::OwnershipLost) {
            self.ownership_lost.store(true, Ordering::SeqCst);
        }
        self.fenced.store(true, Ordering::SeqCst);
    }

    /// The object number in an object key, or `None` for any other key.
    fn object_of_key(&self, key: &str) -> Option<u64> {
        let digits = key.strip_prefix(&self.prefix)?.strip_prefix("object-")?;
        if digits.len() == 20 && digits.bytes().all(|byte| byte.is_ascii_digit()) {
            digits.parse().ok()
        } else {
            None
        }
    }

    fn load(store: Arc<dyn ObjectStore>, prefix: &str) -> io::Result<Self> {
        let served = Self {
            append_limits: store.append_object_limits(),
            store,
            prefix: prefix.to_string(),
            directory: Mutex::new(Directory::default()),
            counts: RequestCounts::default(),
            fenced: AtomicBool::new(false),
            ownership_lost: AtomicBool::new(false),
            detached: AtomicBool::new(false),
            appending: Mutex::new(AppendGates::default()),
            batched: false,
            unwritten: Mutex::new(HashMap::new()),
        };
        // Only `<prefix>directory` and `<prefix>object-<number>` are ever read or deleted. Keys
        // written under other names before this layout are not read.
        let key = served.directory_key();
        let loaded = {
            let key = key.clone();
            match served.call(move |store| async move { store.get(&key).await }) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            }
        };
        let loaded_at = now_micros();
        let or_loaded = |micros: u64| if micros == 0 { loaded_at } else { micros };
        let mut directory = Directory::default();
        if let Some(bytes) = loaded {
            let record = ServedDirectoryRecord::decode(bytes.as_ref())
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, format!("{key}: {error}")))?;
            directory.owner_epoch = record.owner_epoch;
            directory.next_object = record.next_object;
            directory.dirs = record.dirs.into_iter().collect();
            directory.seals = record.seals;
            for file in record.files {
                // A time not recorded becomes the load time: any grace measured from it restarts.
                if let imbl::hashmap::Entry::Vacant(slot) = directory.files.entry(file.file) {
                    let mut start = 0u64;
                    let mut extents = Vec::with_capacity(file.extents.len());
                    for extent in file.extents {
                        extents.push(Extent {
                            start, object: extent.object, len: extent.len, sealed: extent.sealed, charged_pages: 0,
                        });
                        start = start.checked_add(extent.len).ok_or_else(|| invalid("extent length overflow"))?;
                    }
                    slot.insert(FileState {
                        cuts: 0,
                        aliases: 0,
                        extents: Arc::new(extents),
                        sealed_prefix: None,
                        created: or_loaded(file.created_unix_micros),
                        modified: or_loaded(file.modified_unix_micros),
                    });
                } else {
                    // Every alias is emitted from the same file state. Picking
                    // one of two layouts could sweep the other one's objects.
                    let known = &directory.files[&file.file].extents;
                    if known.len() != file.extents.len() || known.iter().zip(&file.extents).any(|(a, b)| {
                        (a.object, a.len, a.sealed) != (b.object, b.len, b.sealed)
                    }) {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, "conflicting served alias extents"));
                    }
                    directory.add_alias(file.file);
                }
                if directory.insert_name(file.name, file.file).is_some() {
                    return Err(invalid("duplicate served file name"));
                }
            }
            directory.written = Some(bytes);
        }
        #[cfg(test)]
        if plants::armed(&plants::PLANT_LOAD_FORGETS_TIMES) {
            for (_, state) in directory.files.iter_mut() {
                state.created = 0;
                state.modified = 0;
            }
        }
        #[cfg(test)]
        let sweep_first = plants::armed(&plants::PLANT_SWEEP_BEFORE_FENCE);
        #[cfg(not(test))]
        let sweep_first = false;
        if sweep_first {
            served.sweep_unnamed(&directory)?;
            #[cfg(test)]
            plants::between_fence_and_sweep();
        }
        // THE FENCE, BEFORE ANYTHING IS READ, SEALED OR DELETED. Raising the epoch replaces the
        // record, so every earlier owner's next naming step fails from here on; one that created
        // an object and has not named it yet can no longer name it, so sweeping it below is safe.
        // The same swap records this owner's seal, so if this load stops before it records where
        // it sealed each extent, the next one can find the seal. A new root's first record is
        // written here too.
        let earlier_seals = directory.seals.clone();
        let seal = uuid::Uuid::new_v4().as_bytes().to_vec();
        directory.owner_epoch += 1;
        directory.next_object = directory.next_object.max(directory.owner_epoch << OBJECT_EPOCH_SHIFT);
        directory.seals.push(seal.clone());
        served.publish(&mut directory)?;
        #[cfg(test)]
        if !sweep_first {
            plants::between_fence_and_sweep();
        }
        // SEAL EVERY OPEN EXTENT. A previous owner that has not yet noticed it was replaced could
        // still append to any file it holds open, and its append is acknowledged when it lands
        // where that owner expects. Appending the seal moves every such end: an append the old
        // owner makes after it lands elsewhere and is refused, and one it made before it is in
        // the file, which ends where the seal starts. This owner appends to new extents.
        let open: Vec<(u64, Extent)> =
            directory.files.iter().filter_map(|(file, state)| state.open_extent().map(|extent| (*file, extent))).collect();
        for (file, len) in served.seal_extents(open, &seal, &earlier_seals)? {
            let extent = directory.files.get_mut(&file).and_then(|state| state.extents_mut().last_mut()).expect("open above");
            let size = extent.start.checked_add(len).ok_or_else(|| invalid("sealed extent overflow"))?;
            extent.len = len;
            extent.sealed = true;
            directory.names.resized(file, size);
        }
        #[cfg(test)]
        if plants::armed(&plants::STOP_AFTER_SEALING) {
            return Err(io::Error::other("this load stopped after sealing, as a test asked"));
        }
        if !sweep_first {
            served.sweep_unnamed(&directory)?;
        }
        directory.seals.clear();
        for (_, state) in directory.files.iter_mut() {
            state.encode_sealed_prefix();
        }
        served.publish(&mut directory)?;
        *served.lock() = directory;
        Ok(served)
    }

    /// Append `seal` to every open extent at once, and answer where each one now ends.
    ///
    /// An extent ends where the first seal in it starts: this owner's, or an earlier one's left by
    /// a load that stopped before recording it (everything after that is either a seal or an
    /// append that was refused).
    fn seal_extents(&self, open: Vec<(u64, Extent)>, seal: &[u8], earlier: &[Vec<u8>]) -> io::Result<Vec<(u64, u64)>> {
        #[cfg(test)]
        if plants::armed(&plants::PLANT_SEAL_WITHOUT_MARK) {
            return open.into_iter().map(|(file, extent)| Ok((file, self.measure(extent)?))).collect();
        }
        let requests: Vec<_> = open
            .into_iter()
            .map(|(file, extent)| {
                let key = self.object_key(extent.object);
                let seal = Bytes::copy_from_slice(seal);
                (file, extent, key, seal)
            })
            .collect();
        let marked = self.call(move |store| async move {
            futures_util::future::try_join_all(requests.into_iter().map(|(file, extent, key, seal)| {
                let store = Arc::clone(&store);
                async move {
                    let bytes = seal.len() as u64;
                    let receipt = store.append_blob(&key, seal).await?;
                    if !valid_append_receipt(&key, bytes, &receipt) {
                        return Err(ObjectStoreError::Io(io::Error::new(
                            io::ErrorKind::InvalidData, "inconsistent extent seal receipt",
                        )));
                    }
                    Ok::<_, ObjectStoreError>((file, extent, key, receipt.start_offset))
                }
            }))
            .await
        })?;
        self.count(|c| &c.seal_appends, marked.len() as u64);
        #[cfg(test)]
        let earlier: &[Vec<u8>] = if plants::armed(&plants::PLANT_IGNORE_EARLIER_SEALS) { &[] } else { earlier };
        let mut sealed = Vec::with_capacity(marked.len());
        for (file, extent, key, at) in marked {
            if at < extent.len {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{key} holds {at} bytes where the served directory record says it holds at least {}", extent.len),
                ));
            }
            let end = match self.find_seal(extent.object, extent.len, at, earlier)? {
                Some(earlier_seal) => earlier_seal,
                None => at,
            };
            sealed.push((file, end));
        }
        Ok(sealed)
    }

    // Each caller has already clipped its request to an extent or a
    // confirmed seal offset. Short reads here are not logical file EOF.
    fn exact_object_range(&self, object: u64, offset: u64, count: u64) -> io::Result<Bytes> {
        if count == 0 {
            return Ok(Bytes::new());
        }
        let mut result = Vec::new();
        let mut at = offset;
        let mut remaining = count;
        loop {
            let key = self.object_key(object);
            #[cfg(test)]
            REQUESTED_RANGE_BYTES.with(|bytes| bytes.set(bytes.get() + remaining));
            let bytes = self.call(move |store| async move { store.get_range(&key, at, remaining).await })?;
            let got = bytes.len() as u64;
            if got == 0 || got > remaining {
                return Err(io::Error::new(io::ErrorKind::InvalidData, format!(
                    "object {object} at {at} returned {got} bytes for {remaining} remaining",
                )));
            }
            if got == count {
                return Ok(bytes);
            }
            result.extend_from_slice(&bytes);
            remaining -= got;
            if remaining == 0 {
                return Ok(Bytes::from(result));
            }
            at = at.checked_add(got).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "object range offset overflow")
            })?;
        }
    }

    /// Where the first of `seals` starts in `object` between `from` and `to`, read a chunk at a
    /// time. Reads nothing when there is no earlier seal to look for, which is every load that
    /// follows one that finished.
    fn find_seal(&self, object: u64, from: u64, to: u64, seals: &[Vec<u8>]) -> io::Result<Option<u64>> {
        let longest = seals.iter().map(Vec::len).max().unwrap_or(0) as u64;
        if longest == 0 {
            return Ok(None);
        }
        let mut at = from;
        while at < to {
            let len = SEAL_SCAN_CHUNK.min(to - at);
            let bytes = self.exact_object_range(object, at, len)?;
            if let Some(found) = first_seal(&bytes, seals) {
                return Ok(Some(at + found as u64));
            }
            if at + len >= to {
                break;
            }
            // The next chunk starts early enough to hold a seal this one cut in two.
            at += len - (longest - 1).min(len - 1);
        }
        Ok(None)
    }

    /// How long an open extent is now, read from where the record left it.
    #[cfg(test)]
    fn measure(&self, extent: Extent) -> io::Result<u64> {
        let key = self.object_key(extent.object);
        let hint = extent.len;
        let tail = self.call(move |store| async move { store.get_range_from(&key, hint).await })?;
        Ok(match tail {
            Some(tail) => hint + tail.len() as u64,
            None => {
                let key = self.object_key(extent.object);
                self.call(move |store| async move { store.get(&key).await })?.len() as u64
            }
        })
    }

    /// Delete every object no extent holds: one created by an owner that stopped (or was fenced)
    /// before naming it. Runs only after the fencing swap, so no earlier owner can name one later.
    fn sweep_unnamed(&self, directory: &Directory) -> io::Result<()> {
        let held: BTreeSet<u64> =
            directory.files.values().flat_map(|state| state.extents.iter().map(|extent| extent.object)).collect();
        let listed = {
            let prefix = format!("{}object-", self.prefix);
            self.call(move |store| async move { store.list(&prefix).await })?
        };
        for key in listed {
            let Some(object) = self.object_of_key(&key) else { continue };
            if !held.contains(&object) {
                self.call(move |store| async move { store.delete(&key).await }).or_else(ignore_missing)?;
            }
        }
        Ok(())
    }

    /// Swap in `next`'s record, expecting exactly the bytes last written, and remember it as
    /// written. A refused swap means another owner replaced the record: the root is fenced.
    /// The caller keeps `next` only when this succeeds.
    fn publish(&self, next: &mut Directory) -> io::Result<()> {
        self.check_fence()?;
        let (wire, blocks, dirs) = next.encode_directory(true);
        let record = Bytes::from(wire);
        let expected = next.written.clone();
        let key = self.directory_key();
        let new = record.clone();
        match self.call_raw(move |store| async move { store.compare_and_swap(&key, expected, new).await }) {
            Ok(()) => {
                self.count(|c| &c.directory_swaps, 1);
                next.accept_record(record, blocks, dirs);
                Ok(())
            }
            Err(error @ ObjectStoreError::ConditionFailed { .. }) => {
                self.fence(FenceReason::OwnershipLost);
                Err(io::Error::other(ServedRootOwnershipLost::DirectoryCas(error.to_string())))
            }
            Err(error) => {
                let error = self.mutation_error(error);
                Err(io::Error::new(error.kind(), format!("the served directory record: {error}")))
            }
        }
    }

    /// A new object holding `bytes`, numbered in `directory`.
    fn new_object(&self, directory: &mut Directory, bytes: Bytes) -> io::Result<u64> {
        self.check_fence()?;
        let object = directory.take_number();
        let key = self.object_key(object);
        self.call_raw(move |store| async move { store.put(&key, bytes).await })
            .map_err(|error| self.mutation_error(error))?;
        self.count(|c| &c.object_creates, 1);
        Ok(object)
    }

    fn append_pages(&self, bytes: usize) -> usize {
        self.append_limits.map_or(0, |limits| bytes.div_ceil(limits.page_bytes.get()))
    }

    fn has_append_room(&self, length: u64, pages: usize, extra: usize, extra_pages: usize) -> bool {
        self.append_limits.is_none_or(|limits| {
            // A takeover appends a UUID seal. Leave room for interrupted
            // takeovers as well as the first one, even on a small-write object.
            const SEAL_BYTES: usize = 16;
            const RESERVED_SEALS: usize = 8;
            let reserved_pages = RESERVED_SEALS * SEAL_BYTES.div_ceil(limits.page_bytes.get());
            length.saturating_add(extra as u64)
                <= limits.max_bytes.saturating_sub(RESERVED_SEALS * SEAL_BYTES) as u64
                && pages.saturating_add(extra_pages) <= limits.max_extents.saturating_sub(reserved_pages)
        })
    }

    fn new_extent(&self, directory: &mut Directory, bytes: Bytes) -> io::Result<Extent> {
        let length = bytes.len();
        let charged_pages = self.append_pages(length);
        if !self.has_append_room(0, 0, length, charged_pages) {
            return Err(invalid("served object payload exceeds the append budget"));
        }
        let object = self.new_object(directory, bytes)?;
        Ok(Extent { start: 0, object, len: length as u64, sealed: false, charged_pages })
    }

    /// The gate that holds one append or truncation at a time to `file`.
    fn append_gate(&self, file: u64) -> Arc<Mutex<()>> {
        self.appending.lock().expect("served append gates").acquire(file)
    }

    fn delete_objects(&self, objects: Vec<u64>) -> io::Result<()> {
        for object in objects {
            let key = self.object_key(object);
            self.call(move |store| async move { store.delete(&key).await }).or_else(ignore_missing)?;
        }
        Ok(())
    }

    /// Fail unless `name`'s directory exists, as creating a file in a missing directory does.
    fn require_parent(directory: &Directory, name: &str) -> io::Result<()> {
        let parent = parent_of(name);
        if directory.is_dir(parent) {
            Ok(())
        } else {
            Err(not_found(parent))
        }
    }

    fn exists(&self, name: &str) -> bool {
        let directory = self.lock();
        directory.is_dir(name) || directory.names.contains_key(name)
    }

    fn is_dir(&self, name: &str) -> bool {
        self.lock().is_dir(name)
    }

    fn file_named(&self, name: &str) -> io::Result<u64> {
        self.lock().names.get(name).copied().ok_or_else(|| not_found(name))
    }

    fn create_dir_all(&self, name: &str) -> io::Result<()> {
        if name.is_empty() {
            return Ok(());
        }
        self.check_fence()?;
        let mut directory = self.lock();
        if directory.names.contains_key(name) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{name} is a file")));
        }
        let mut missing = Vec::new();
        let mut path = String::new();
        for part in name.split('/') {
            if !path.is_empty() {
                path.push('/');
            }
            path.push_str(part);
            if !directory.dirs.contains(&path) {
                missing.push(path.clone());
            }
        }
        if !missing.is_empty() {
            #[cfg(test)]
            if plants::armed(&plants::PLANT_MUTATE_BEFORE_SWAP) {
                directory.dirs.extend(missing.iter().cloned());
            }
            let mut next = directory.clone();
            next.dirs.extend(missing);
            self.publish(&mut next)?;
            *directory = next;
        }
        Ok(())
    }

    /// The direct children of a directory: names, and whether each is a directory.
    fn children(&self, name: &str, child_prefix: &str) -> io::Result<Vec<(String, bool)>> {
        let directory = self.lock();
        if !directory.is_dir(name) {
            return Err(not_found(name));
        }
        // Capture both ordered roots together. Index recovery can visit
        // many matching names while unrelated writers publish new files.
        struct Listing {
            names: Arc<imbl::OrdMap<String, u64>>,
            dirs: imbl::OrdSet<String>,
        }
        let listing = Listing {
            names: Arc::clone(&directory.names.by_name),
            dirs: directory.dirs.clone(),
        };
        drop(directory);
        #[cfg(test)]
        if let Some(captured) = LIST_CAPTURED.with(|hook| hook.borrow_mut().take()) {
            captured();
        }
        let directory = listing;
        let prefix = if name.is_empty() { String::new() } else { format!("{name}/") };
        let direct = |full: &String| full.strip_prefix(&prefix).filter(|rest| !rest.is_empty() && !rest.contains('/')).map(str::to_string);
        let start = format!("{prefix}{child_prefix}");
        let mut children: Vec<(String, bool)> = directory.dirs.range(start.clone()..)
            .take_while(|key| key.starts_with(&start))
            .filter_map(direct).map(|child| (child, true)).collect();
        children.extend(directory.names.range(start.clone()..)
            .take_while(|(key, _)| key.starts_with(&start))
            .filter_map(|(key, _)| direct(key)).map(|child| (child, false)));
        Ok(children)
    }

    fn handle(self: &Arc<Self>, file: u64, at_end: bool) -> StorageFile {
        let len = self.len_of(file);
        StorageFile(Handle::Object(ObjectHandle {
            served: Arc::clone(self),
            file,
            pos: if at_end { len } else { 0 },
            ahead: Bytes::new(),
            ahead_at: 0,
        }))
    }

    fn open(self: &Arc<Self>, name: &str, how: OpenAs) -> io::Result<StorageFile> {
        let mut directory = self.lock();
        if directory.is_dir(name) {
            return if how == OpenAs::Existing {
                Ok(StorageFile(Handle::Directory))
            } else {
                Err(invalid("a directory cannot be appended to"))
            };
        }
        let file = match directory.names.get(name) {
            Some(file) => *file,
            None if how == OpenAs::AppendCreating => {
                self.check_fence()?;
                Self::require_parent(&directory, name)?;
                let mut next = directory.clone();
                let file = next.new_file();
                next.insert_name(name.to_string(), file);
                self.publish(&mut next)?;
                *directory = next;
                file
            }
            None => return Err(not_found(name)),
        };
        drop(directory);
        Ok(self.handle(file, how != OpenAs::Existing))
    }

    fn create(self: &Arc<Self>, name: &str) -> io::Result<StorageFile> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, name)?;
        let mut next = directory.clone();
        let file = next.new_file();
        let replaced = next.insert_name(name.to_string(), file);
        let orphaned = replaced.map_or_else(Vec::new, |replaced| next.release(replaced));
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        self.delete_objects(orphaned)?;
        Ok(self.handle(file, false))
    }

    fn create_new(self: &Arc<Self>, name: &str) -> io::Result<StorageFile> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, name)?;
        if directory.names.contains_key(name) || directory.is_dir(name) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{name} already exists")));
        }
        let mut next = directory.clone();
        let file = next.new_file();
        next.insert_name(name.to_string(), file);
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        Ok(self.handle(file, false))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.remove_matching(name, None)
    }

    fn remove_matching(&self, name: &str, expected: Option<u64>) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        if expected.is_some_and(|id| directory.names.get(name) != Some(&id)) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let mut next = directory.clone();
        let Some(file) = next.names.remove(name) else {
            return Err(not_found(name));
        };
        let orphaned = next.release(file);
        let gone = !next.files.contains_key(&file);
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        if gone {
            self.unwritten().remove(&file);
        }
        self.delete_objects(orphaned)
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.rename_matching(from, to, None)
    }

    fn rename_matching(&self, from: &str, to: &str, expected: Option<(u64, Option<u64>)>) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        if let Some((scratch, source)) = expected {
            if directory.names.get(from) != Some(&scratch) || directory.names.get(to).copied() != source {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        Self::require_parent(&directory, to)?;
        let mut next = directory.clone();
        let Some(file) = next.names.remove(from) else {
            return Err(not_found(from));
        };
        let replaced = next.insert_name(to.to_string(), file);
        let orphaned = replaced.map_or_else(Vec::new, |replaced| next.release(replaced));
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        self.delete_objects(orphaned)
    }

    fn roll_wal_with_header(&self, active: &str, sealed: &str, header: &[u8]) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, sealed)?;
        if directory.names.contains_key(sealed) || directory.is_dir(sealed) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{sealed} already exists")));
        }
        let mut next = directory.clone();
        let old = next.names.remove(active).ok_or_else(|| not_found(active))?;
        next.insert_name(sealed.to_string(), old);
        let new = next.new_file();
        let extent = self.new_extent(&mut next, Bytes::copy_from_slice(header))?;
        next.files.get_mut(&new).expect("new active WAL file").extents_mut().push(extent);
        next.insert_name(active.to_string(), new);
        if let Err(error) = self.publish(&mut next) {
            // A lost reply can leave the new names published. Never append using the old map.
            self.fence(FenceReason::LayoutUnknown);
            return Err(error);
        }
        *directory = next;
        Ok(())
    }

    fn link(&self, from: &str, to: &str) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, to)?;
        let file = *directory.names.get(from).ok_or_else(|| not_found(from))?;
        if directory.names.contains_key(to) || directory.dirs.contains(to) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{to} already exists")));
        }
        let mut next = directory.clone();
        next.add_alias(file);
        next.insert_name(to.to_string(), file);
        self.publish(&mut next)?;
        *directory = next;
        Ok(())
    }

    fn metadata_of(&self, file: u64) -> StorageMetadata {
        let unwritten = self.unwritten();
        let directory = self.lock();
        let state = directory.files.get(&file);
        let held = unwritten.get(&file).map_or(0, |held| held.as_slice().len() as u64);
        StorageMetadata {
            len: state.map_or(0, FileState::len) + held,
            is_dir: false,
            is_file: true,
            modified: state.map(|state| time_of(state.modified)),
            created: state.map(|state| time_of(state.created)),
            identity: (u64::MAX, file),
            // The persisted modification time stands in for both: an object has no separate
            // status-change time, and it moves on every append and truncation.
            times: {
                let micros = state.map_or(0, |state| state.modified);
                let stamp = ((micros / 1_000_000) as i64, ((micros % 1_000_000) * 1_000) as i64);
                (stamp, stamp)
            },
        }
    }

    fn metadata_named(&self, name: &str) -> io::Result<StorageMetadata> {
        if self.is_dir(name) {
            return Ok(StorageMetadata::directory());
        }
        let file = self.file_named(name)?;
        Ok(self.metadata_of(file))
    }

    /// Append `bytes` to `file`, and answer its new length.
    ///
    /// The bytes go to the file's open extent; when it has none (a new file, or one whose
    /// extents a new owner sealed), a new one is named first, in one swap. The store's append
    /// takes no expected offset, so where the bytes landed is checked after: they must start
    /// where this owner knew the extent to end. Anywhere else means another writer (a previous
    /// owner, a new owner's seal, or a retry of ours whose outcome was unknown) reached the
    /// object, and the root is fenced. The directory lock is not held across the request; the
    /// per-file gate is, so appends of this process to one file cannot move the end under each
    /// other.
    fn append(&self, file: u64, bytes: &[u8]) -> io::Result<u64> {
        self.check_fence()?;
        let gate = self.append_gate(file);
        let _turn = gate.lock().expect("served append gate");
        self.check_fence()?;
        self.append_under_gate(file, bytes, None)
    }

    /// The caller owns this file's existing append gate. No callback runs under unwritten.
    fn append_under_gate(
        &self,
        file: u64,
        bytes: &[u8],
        observation: Option<std::sync::Weak<PendingAppendEvidence>>,
    ) -> io::Result<u64> {
        self.check_fence()?;
        if !self.batched {
            debug_assert!(observation.is_none());
            return self.append_now(file, Bytes::copy_from_slice(bytes), false);
        }
        if !self.lock().files.contains_key(&file) {
            return Err(moved_error());
        }
        let full = {
            let mut unwritten = self.unwritten();
            let HeldAppend::Buffered(held) = unwritten.entry(file)
                .or_insert_with(|| HeldAppend::Buffered(HeldBuffer::default()))
            else {
                unreachable!("the append gate serializes buffering and flushing");
            };
            held.bytes.extend_from_slice(bytes);
            if let Some(observation) = observation {
                held.observations.push(observation);
            }
            held.bytes.len() >= COMMIT_BATCH_BYTES
        };
        #[cfg(test)]
        let full = full || plants::armed(&plants::PLANT_WRITE_EVERY_APPEND);
        if full {
            self.flush_under_gate(file)?;
        }
        Ok(self.len_of(file))
    }

    fn unwritten(&self) -> std::sync::MutexGuard<'_, HashMap<u64, HeldAppend>> {
        self.unwritten.lock().expect("served unwritten appends")
    }

    /// Write `file`'s held appends to the store as one append. A failure loses them, as a failed
    /// sync loses unsynced bytes on a local disk, and is reported to the caller that synced.
    fn flush(&self, file: u64) -> io::Result<()> {
        // A sync on a root another owner has taken over is refused, even with nothing to write: the
        // caller learns it no longer owns the root, as it would from an append.
        #[cfg(test)]
        let look = !plants::armed(&plants::PLANT_SYNC_SKIPS_FENCE_CHECK);
        #[cfg(not(test))]
        let look = true;
        if look {
            self.check_fence()?;
        }
        if !self.batched {
            return Ok(());
        }
        #[cfg(test)]
        if plants::armed(&plants::PLANT_SYNC_LEAVES_UNWRITTEN) {
            return Ok(());
        }
        let gate = self.append_gate(file);
        let _turn = gate.lock().expect("served append gate");
        if look {
            self.check_fence()?;
        }
        self.flush_under_gate(file)
    }

    fn flush_under_gate(&self, file: u64) -> io::Result<()> {
        let (payload, observations) = {
            let mut unwritten = self.unwritten();
            let Some(HeldAppend::Buffered(held)) = unwritten.get_mut(&file) else {
                return Ok(());
            };
            let payload = std::mem::take(&mut held.bytes).freeze();
            let observations = std::mem::take(&mut held.observations);
            // Readers can still see the buffered tail until the durable extent advances.
            unwritten.insert(file, HeldAppend::InFlight(payload.clone()));
            (payload, observations)
        };
        match self.append_now_receipt(file, payload, true, !observations.is_empty()) {
            Ok((_, evidence)) => {
                let evidence = evidence.map(Arc::new);
                for observation in observations {
                    if let Some(pending) = observation.upgrade() {
                        let _ = pending.set(evidence.clone());
                    }
                }
                self.count(|c| &c.sync_writes, 1);
                Ok(())
            }
            Err(error) => {
                self.unwritten().remove(&file);
                Err(error)
            }
        }
    }

    /// Write every file's held appends; the first failure is reported after all were tried.
    fn flush_all(&self) -> io::Result<()> {
        let files: Vec<u64> = self.unwritten().keys().copied().collect();
        let mut first = Ok(());
        for file in files {
            if let Err(error) = self.flush(file) {
                if first.is_ok() {
                    first = Err(error);
                }
            }
        }
        first
    }

    /// Append `bytes` to `file`'s open extent now, under its gate. When `held` is set the bytes
    /// are the file's held appends, and they leave the held set in the same step that adds them
    /// to the extent.
    fn append_now(&self, file: u64, payload: Bytes, held: bool) -> io::Result<u64> {
        self.append_now_receipt(file, payload, held, false).map(|(length, _)| length)
    }

    fn append_now_receipt(&self, file: u64, payload: Bytes, held: bool, observe: bool)
        -> io::Result<(u64, Option<AppendEvidence>)>
    {
        self.check_fence()?;
        let bytes = payload.len() as u64;
        let pages = self.append_pages(payload.len());
        if !self.has_append_room(0, 0, payload.len(), pages) {
            return Err(invalid("served append does not fit an empty object"));
        }
        let (object, expected, before) = {
            let mut directory = self.lock();
            let state = directory.files.get(&file).ok_or_else(moved_error)?;
            let len = state.len();
            let open = state.open_extent();
            match open.filter(|extent| self.has_append_room(extent.len, extent.charged_pages, payload.len(), pages)) {
                Some(extent) => (extent.object, extent.len, len - extent.len),
                None => {
                    let mut next = directory.clone();
                    next.names.touch(file);
                    let mut extent = self.new_extent(&mut next, Bytes::new())?;
                    extent.start = len;
                    let file = next.files.get_mut(&file).expect("live above");
                    if open.is_some() {
                        file.extents_mut().last_mut().expect("open extent").sealed = true;
                    }
                    file.extents_mut().push(extent);
                    if let Err(err) = self.publish(&mut next) {
                        // A lost reply may have switched the mapping. Never
                        // issue the payload using the old object after that.
                        if self.append_limits.is_some() { self.fence(FenceReason::LayoutUnknown); }
                        return Err(err);
                    }
                    *directory = next;
                    (extent.object, 0, len)
                }
            }
        };
        self.check_fence()?;
        let key = self.object_key(object);
        let (key, ObservedAppendBlob { receipt, proof }) = self.call_raw(move |store| async move {
            let observed = if observe {
                store.append_blob_with_proof(&key, payload).await?
            } else {
                ObservedAppendBlob { receipt: store.append_blob(&key, payload).await?, proof: None }
            };
            Ok((key, observed))
        }).map_err(|error| {
            if self.append_limits.is_some() { self.fence(FenceReason::LayoutUnknown); }
            self.mutation_error(error)
        })?;
        self.count(|c| &c.append_requests, 1);
        self.count(|c| &c.append_bytes, bytes);
        let mut unwritten = self.unwritten();
        let mut directory = self.lock();
        // The directory lock was released during the append. A naming
        // operation may already have observed takeover while its reply was
        // outstanding. Leave recovery of any committed bytes to the new owner.
        self.check_fence()?;
        // A removal that ran meanwhile left these bytes in an object no name holds.
        let Some(state) = directory.files.get_mut(&file) else {
            return Err(moved_error());
        };
        if state.open_extent().map(|extent| extent.object) != Some(object) {
            return Err(moved_error());
        }
        #[cfg(test)]
        let checked = !plants::armed(&plants::PLANT_NO_APPEND_OFFSET_CHECK);
        #[cfg(not(test))]
        let checked = true;
        // An inconsistent reply cannot tell us where to put the next
        // append, even when the caller did not ask for range evidence.
        if !valid_append_receipt(&key, bytes, &receipt) {
            self.fence(FenceReason::LayoutUnknown);
            return Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent extent append receipt"));
        }
        if checked && receipt.start_offset != expected {
            self.fence(FenceReason::LayoutUnknown);
            return Err(io::Error::other(format!(
                "{}: an append landed at {} where this owner expected the extent to end at {expected}; another writer reached it",
                self.object_key(object),
                receipt.start_offset
            )));
        }
        let Some(len) = before.checked_add(receipt.end_offset) else {
            self.fence(FenceReason::LayoutUnknown);
            return Err(invalid("append extent overflow"));
        };
        let extent = state.extents_mut().last_mut().expect("open above");
        extent.len = receipt.end_offset;
        extent.charged_pages += pages;
        state.touch();
        directory.names.resized(file, len);
        if held {
            unwritten.remove(&file);
        }
        drop(directory);
        drop(unwritten);
        let evidence = proof.and_then(|proof| {
            Some(AppendEvidence { object, object_start: receipt.start_offset,
                start: before.checked_add(receipt.start_offset)?, end: before.checked_add(receipt.end_offset)?, proof })
        });
        Ok((len, evidence))
    }

    /// `len` bytes of `file` from `at`, from every extent the range crosses.
    fn read(&self, file: u64, at: u64, len: u64) -> io::Result<Bytes> {
        let (spans, held_tail): (Vec<(u64, u64, u64)>, Vec<u8>) = {
            let unwritten = self.unwritten();
            let directory = self.lock();
            let Some(state) = directory.files.get(&file) else {
                return Ok(Bytes::new());
            };
            let end = at.saturating_add(len);
            let written = state.len();
            let held_tail = match unwritten.get(&file) {
                Some(held) if end > written => {
                    let held = held.as_slice();
                    let from = (at.max(written) - written) as usize;
                    let to = ((end - written) as usize).min(held.len());
                    held.get(from..to).map(<[u8]>::to_vec).unwrap_or_default()
                }
                _ => Vec::new(),
            };
            let mut spans = Vec::new();
            for extent in state.from_offset(at) {
                if extent.start >= end { break; }
                let from = at.max(extent.start);
                let to = end.min(extent.start + extent.len);
                if from < to {
                    spans.push((extent.object, from - extent.start, to - from));
                }
            }
            (spans, held_tail)
        };
        if let ([(object, offset, count)], true) = (spans.as_slice(), held_tail.is_empty()) {
            return self.exact_object_range(*object, *offset, *count);
        }
        let mut bytes = Vec::with_capacity(len as usize);
        for (object, offset, count) in spans {
            bytes.extend_from_slice(&self.exact_object_range(object, offset, count)?);
        }
        bytes.extend_from_slice(&held_tail);
        Ok(Bytes::from(bytes))
    }

    /// A file's length: its extents, then what it holds unwritten.
    fn len_of(&self, file: u64) -> u64 {
        let unwritten = self.unwritten();
        let directory = self.lock();
        directory.files.get(&file).map_or(0, FileState::len)
            + unwritten.get(&file).map_or(0, |held| held.as_slice().len() as u64)
    }

    /// Cut a file to `len` bytes. Extents wholly kept stay where they are; the one the cut falls
    /// in is copied up to the cut into a new object, and everything after goes, in one swap.
    fn truncate(&self, file: u64, len: u64) -> io::Result<()> {
        self.check_fence()?;
        let gate = self.append_gate(file);
        let _turn = gate.lock().expect("served append gate");
        self.flush_under_gate(file)?;
        let mut directory = self.lock();
        let state = directory.files.get(&file).cloned().ok_or_else(moved_error)?;
        let total = state.len();
        if len == total {
            return Ok(());
        }
        if len > total {
            return Err(invalid("a file is never extended by truncation"));
        }
        let mut next = directory.clone();
        let mut kept = Vec::new();
        let mut dropped = Vec::new();
        let mut start = 0;
        for extent in state.extents.iter() {
            let stop = start + extent.len;
            if stop <= len {
                kept.push(*extent);
            } else {
                if start < len {
                    let keep = len - start;
                    let bytes = self.exact_object_range(extent.object, 0, keep)?;
                    let mut extent = self.new_extent(&mut next, bytes)?;
                    extent.start = start;
                    kept.push(extent);
                }
                dropped.push(extent.object);
            }
            start = stop;
        }
        let cut = next.files.get_mut(&file).expect("live above");
        cut.cuts = cut.cuts.checked_add(1).ok_or_else(|| invalid("file cut counter overflow"))?;
        cut.extents = Arc::new(kept);
        cut.encode_sealed_prefix();
        cut.touch();
        let size = cut.len();
        next.names.resized(file, size);
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        self.delete_objects(dropped)
    }
}

struct ObjectHandle {
    served: Arc<ServedRoot>,
    file: u64,
    pos: u64,
    ahead: Bytes,
    ahead_at: u64,
}

impl ObjectHandle {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let len = self.served.len_of(self.file);
        if self.pos >= len || buf.is_empty() {
            return Ok(0);
        }
        let held = self.ahead_at..self.ahead_at + self.ahead.len() as u64;
        if !held.contains(&self.pos) {
            let want = OBJECT_READ_AHEAD.min(len - self.pos);
            self.ahead = self.served.read(self.file, self.pos, want)?;
            self.ahead_at = self.pos;
            if self.ahead.is_empty() {
                return Ok(0);
            }
        }
        let from = (self.pos - self.ahead_at) as usize;
        let count = buf.len().min(self.ahead.len() - from);
        buf[..count].copy_from_slice(&self.ahead[from..from + count]);
        self.pos += count as u64;
        Ok(count)
    }

    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.pos = self.served.append(self.file, buf)?;
        self.ahead = Bytes::new();
        Ok(buf.len())
    }

    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let len = self.served.len_of(self.file) as i128;
        let target = match pos {
            SeekFrom::Start(at) => at as i128,
            SeekFrom::End(delta) => len + delta as i128,
            SeekFrom::Current(delta) => self.pos as i128 + delta as i128,
        };
        if target < 0 {
            return Err(invalid("seek before the start of a file"));
        }
        self.pos = target as u64;
        Ok(self.pos)
    }
}

#[cfg(test)]
#[path = "served_storage_tests.rs"]
pub(crate) mod tests;
#[cfg(test)]
#[path = "a_root_served_again_stays_served_tests.rs"]
mod a_root_served_again_stays_served_tests;
#[cfg(test)]
#[path = "a_sync_on_a_fenced_root_is_refused_tests.rs"]
mod a_sync_on_a_fenced_root_is_refused_tests;

#[cfg(test)]
#[path = "stream_append_observation_tests.rs"]
mod stream_append_observation_tests;
