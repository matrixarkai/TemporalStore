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

use std::collections::{BTreeMap, BTreeSet, HashMap};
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

/// The served root `path` is under, and its name relative to that root (`""` for the root).
fn served(path: &Path) -> Option<(Arc<ServedRoot>, String)> {
    let roots = served_roots().read().expect("served roots lock");
    if roots.is_empty() {
        return None;
    }
    let (root, served) = roots
        .iter()
        .filter(|(root, _)| path.starts_with(root))
        .max_by_key(|(root, _)| root.components().count())?;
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

fn not_found(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, format!("nothing named {name}"))
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, what.to_string())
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

impl StorageFile {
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
                if offset != handle.served.len_of(handle.file) {
                    return Err(invalid("an object is written only at its end"));
                }
                if !bytes.is_empty() {
                    handle.served.append(handle.file, bytes)?;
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
    let dir = dir.as_ref();
    let entries: Vec<io::Result<StorageEntry>> = match served(dir) {
        Some((served, name)) => served
            .children(&name)?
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
#[derive(Clone, Copy)]
struct Extent {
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
        let mut start = 0u64;
        for extent in &state.extents {
            let Some(stop) = start.checked_add(extent.len) else { return false; };
            if offset >= start && end <= stop {
                return extent.object == evidence.object
                    && evidence.object_start.checked_add(offset - evidence.start) == Some(offset - start);
            }
            start = stop;
        }
        false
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
    extents: Vec<Extent>,
    /// Unix microseconds.
    created: u64,
    /// Unix microseconds. Moves on every append and truncation; written at the next swap.
    modified: u64,
}

impl FileState {
    fn len(&self) -> u64 {
        self.extents.iter().map(|extent| extent.len).sum()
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

/// What a root holds. Every naming step builds the next one on a copy and keeps it only once the
/// swap that writes it succeeded.
#[derive(Clone, Default)]
struct Directory {
    /// The record's bytes as last written (or loaded): the swap's expected value.
    written: Option<Bytes>,
    owner_epoch: u64,
    next_object: u64,
    names: BTreeMap<String, u64>,
    dirs: BTreeSet<String>,
    /// Every file a name holds; a file leaves when the last name holding it goes.
    files: HashMap<u64, FileState>,
    seals: Vec<Vec<u8>>,
}

impl Directory {
    fn is_dir(&self, name: &str) -> bool {
        name.is_empty() || self.dirs.contains(name)
    }

    fn named(&self, file: u64) -> bool {
        self.names.values().any(|held| *held == file)
    }

    /// Drop `file` when no name holds it any more, answering the objects to delete once the swap
    /// that drops it succeeded.
    fn release(&mut self, file: u64) -> Vec<u64> {
        if self.named(file) {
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
        self.files.insert(file, FileState { extents: Vec::new(), created: now, modified: now });
        file
    }

    fn record(&self) -> Vec<u8> {
        use prost::encoding::{bytes, message, string, uint64};

        // The previous publication is a good size hint for a directory changed by one operation.
        // Reuse the scratch file record instead of allocating a name and extent list per entry.
        let mut encoded = Vec::with_capacity(self.written.as_ref().map_or(0, Bytes::len));
        if self.next_object != 0 {
            uint64::encode(1, &self.next_object, &mut encoded);
        }
        let empty = FileState::default();
        let mut entry = ServedFileRecord::default();
        for (name, file) in &self.names {
            let state = self.files.get(file).unwrap_or(&empty);
            entry.name.clear();
            entry.name.push_str(name);
            entry.file = *file;
            entry.extents.clear();
            entry.extents.extend(state.extents.iter().map(|extent| ServedExtentRecord {
                object: extent.object,
                len: extent.len,
                sealed: extent.sealed,
            }));
            entry.created_unix_micros = state.created;
            entry.modified_unix_micros = state.modified;
            message::encode(2, &entry, &mut encoded);
        }
        for dir in &self.dirs {
            string::encode(3, dir, &mut encoded);
        }
        if self.owner_epoch != 0 {
            uint64::encode(4, &self.owner_epoch, &mut encoded);
        }
        for seal in &self.seals {
            bytes::encode(5, seal, &mut encoded);
        }
        encoded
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

struct ServedRoot {
    counts: RequestCounts,
    store: Arc<dyn ObjectStore>,
    append_limits: Option<AppendObjectLimits>,
    prefix: String,
    directory: Mutex<Directory>,
    /// Set once another writer is known to have reached this root (a refused swap, or an append
    /// that landed somewhere this owner did not expect). Every later append and naming step fails.
    fenced: AtomicBool,
    /// One append (or truncation) at a time per file, so the end this owner expects is the end
    /// it last saw.
    appending: Mutex<HashMap<u64, Arc<Mutex<()>>>>,
    /// Whether appends are held until a sync (see [`serve_root_from_object_store_batched`]).
    batched: bool,
    /// Each file's appends not yet written to the store, which follow its last extent. Locked
    /// before the directory whenever both are held, so a reader sees a held append either here
    /// or in the extent, never in both or neither.
    unwritten: Mutex<HashMap<u64, HeldAppend>>,
}

fn fenced_error() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "another owner has taken this served root over; serve it again to use it")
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

    fn check_fence(&self) -> io::Result<()> {
        if self.fenced.load(Ordering::SeqCst) {
            Err(fenced_error())
        } else {
            Ok(())
        }
    }

    fn fence(&self) {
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
            appending: Mutex::new(HashMap::new()),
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
                directory.files.entry(file.file).or_insert_with(|| FileState {
                    extents: file
                        .extents
                        .iter()
                        .map(|extent| Extent { object: extent.object, len: extent.len, sealed: extent.sealed, charged_pages: 0 })
                        .collect(),
                    created: or_loaded(file.created_unix_micros),
                    modified: or_loaded(file.modified_unix_micros),
                });
                directory.names.insert(file.name, file.file);
            }
            directory.written = Some(bytes);
        }
        #[cfg(test)]
        if plants::armed(&plants::PLANT_LOAD_FORGETS_TIMES) {
            for state in directory.files.values_mut() {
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
            let extent = directory.files.get_mut(&file).and_then(|state| state.extents.last_mut()).expect("open above");
            extent.len = len;
            extent.sealed = true;
        }
        #[cfg(test)]
        if plants::armed(&plants::STOP_AFTER_SEALING) {
            return Err(io::Error::other("this load stopped after sealing, as a test asked"));
        }
        if !sweep_first {
            served.sweep_unnamed(&directory)?;
        }
        directory.seals.clear();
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
                    let receipt = store.append_blob(&key, seal).await?;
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
            let key = self.object_key(object);
            let bytes = self.call(move |store| async move { store.get_range(&key, at, len).await })?;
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
        let record = Bytes::from(next.record());
        let expected = next.written.clone();
        let key = self.directory_key();
        let new = record.clone();
        match self.call_raw(move |store| async move { store.compare_and_swap(&key, expected, new).await }) {
            Ok(()) => {
                self.count(|c| &c.directory_swaps, 1);
                next.written = Some(record);
                Ok(())
            }
            Err(error) => {
                if matches!(error, ObjectStoreError::ConditionFailed { .. }) {
                    self.fence();
                }
                let error = store_error(error);
                Err(io::Error::new(error.kind(), format!("the served directory record: {error}")))
            }
        }
    }

    /// A new object holding `bytes`, numbered in `directory`.
    fn new_object(&self, directory: &mut Directory, bytes: Bytes) -> io::Result<u64> {
        self.check_fence()?;
        let object = directory.take_number();
        let key = self.object_key(object);
        self.call(move |store| async move { store.put(&key, bytes).await })?;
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
        Ok(Extent { object, len: length as u64, sealed: false, charged_pages })
    }

    /// The gate that holds one append or truncation at a time to `file`.
    fn append_gate(&self, file: u64) -> Arc<Mutex<()>> {
        let mut gates = self.appending.lock().expect("served append gates");
        if gates.len() >= 1024 {
            gates.retain(|_, gate| Arc::strong_count(gate) > 1);
        }
        Arc::clone(gates.entry(file).or_default())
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
    fn children(&self, name: &str) -> io::Result<Vec<(String, bool)>> {
        let directory = self.lock();
        if !directory.is_dir(name) {
            return Err(not_found(name));
        }
        let prefix = if name.is_empty() { String::new() } else { format!("{name}/") };
        let direct = |full: &String| full.strip_prefix(&prefix).filter(|rest| !rest.is_empty() && !rest.contains('/')).map(str::to_string);
        let mut children: Vec<(String, bool)> = directory.dirs.iter().filter_map(direct).map(|child| (child, true)).collect();
        children.extend(directory.names.keys().filter_map(direct).map(|child| (child, false)));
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
                next.names.insert(name.to_string(), file);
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
        let replaced = next.names.insert(name.to_string(), file);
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
        next.names.insert(name.to_string(), file);
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        Ok(self.handle(file, false))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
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
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, to)?;
        let mut next = directory.clone();
        let Some(file) = next.names.remove(from) else {
            return Err(not_found(from));
        };
        let replaced = next.names.insert(to.to_string(), file);
        let orphaned = replaced.filter(|replaced| *replaced != file).map_or_else(Vec::new, |replaced| next.release(replaced));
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
        next.names.insert(sealed.to_string(), old);
        let new = next.new_file();
        let extent = self.new_extent(&mut next, Bytes::copy_from_slice(header))?;
        next.files.get_mut(&new).expect("new active WAL file").extents.push(extent);
        next.names.insert(active.to_string(), new);
        if let Err(error) = self.publish(&mut next) {
            // A lost reply can leave the new names published. Never append using the old map.
            self.fence();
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
        next.names.insert(to.to_string(), file);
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
        self.append_under_gate(file, bytes, None)
    }

    /// The caller owns this file's existing append gate. No callback runs under unwritten.
    fn append_under_gate(
        &self,
        file: u64,
        bytes: &[u8],
        observation: Option<std::sync::Weak<PendingAppendEvidence>>,
    ) -> io::Result<u64> {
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
                    let extent = self.new_extent(&mut next, Bytes::new())?;
                    let file = next.files.get_mut(&file).expect("live above");
                    if open.is_some() {
                        file.extents.last_mut().expect("open extent").sealed = true;
                    }
                    file.extents.push(extent);
                    if let Err(err) = self.publish(&mut next) {
                        // A lost reply may have switched the mapping. Never
                        // issue the payload using the old object after that.
                        if self.append_limits.is_some() { self.fence(); }
                        return Err(err);
                    }
                    *directory = next;
                    (extent.object, 0, len)
                }
            }
        };
        let key = self.object_key(object);
        let append = if observe {
            self.call(move |store| async move { store.append_blob_with_proof(&key, payload).await })
        } else {
            self.call(move |store| async move { store.append_blob(&key, payload).await })
                .map(|receipt| ObservedAppendBlob { receipt, proof: None })
        };
        let ObservedAppendBlob { receipt, proof } = match append {
            Ok(append) => append,
            Err(err) => {
                // Do not roll away from a possibly landed, uncounted append.
                // A new owner reestablishes the exact extent before writing.
                if self.append_limits.is_some() { self.fence(); }
                return Err(err);
            }
        };
        self.count(|c| &c.append_requests, 1);
        self.count(|c| &c.append_bytes, bytes);
        let mut unwritten = self.unwritten();
        let mut directory = self.lock();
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
        if checked && receipt.start_offset != expected {
            self.fence();
            return Err(io::Error::other(format!(
                "{}: an append landed at {} where this owner expected the extent to end at {expected}; another writer reached it",
                self.object_key(object),
                receipt.start_offset
            )));
        }
        if self.append_limits.is_some()
            && (receipt.bytes_written != bytes || expected.checked_add(bytes) != Some(receipt.end_offset)
                || receipt.object_length != receipt.end_offset)
        {
            self.fence();
            return Err(io::Error::other("the served append receipt has inconsistent extent bounds"));
        }
        let extent = state.extents.last_mut().expect("open above");
        extent.len = receipt.end_offset;
        extent.charged_pages += pages;
        let len = before + extent.len;
        state.touch();
        if held {
            unwritten.remove(&file);
        }
        drop(directory);
        drop(unwritten);
        let evidence = proof.and_then(|proof| {
            if receipt.bytes_written != bytes || receipt.start_offset.checked_add(bytes) != Some(receipt.end_offset)
                || receipt.object_length < receipt.end_offset
            {
                return None;
            }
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
            let mut start = 0;
            let mut spans = Vec::new();
            for extent in &state.extents {
                let stop = start + extent.len;
                if stop > at && start < end {
                    let from = at.max(start);
                    spans.push((extent.object, from - start, end.min(stop) - from));
                }
                start = stop;
            }
            (spans, held_tail)
        };
        if let ([(object, offset, count)], true) = (spans.as_slice(), held_tail.is_empty()) {
            let key = self.object_key(*object);
            let (offset, count) = (*offset, *count);
            return self.call(move |store| async move { store.get_range(&key, offset, count).await });
        }
        let mut bytes = Vec::with_capacity(len as usize);
        for (object, offset, count) in spans {
            let key = self.object_key(object);
            bytes.extend_from_slice(&self.call(move |store| async move { store.get_range(&key, offset, count).await })?);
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
        for extent in &state.extents {
            let stop = start + extent.len;
            if stop <= len {
                kept.push(*extent);
            } else {
                if start < len {
                    let keep = len - start;
                    let key = self.object_key(extent.object);
                    let bytes = self.call(move |store| async move { store.get_range(&key, 0, keep).await })?;
                    kept.push(self.new_extent(&mut next, bytes)?);
                }
                dropped.push(extent.object);
            }
            start = stop;
        }
        let cut = next.files.get_mut(&file).expect("live above");
        cut.extents = kept;
        cut.touch();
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
