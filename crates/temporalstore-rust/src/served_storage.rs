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
//! - a file is one append-only object, and an append is one `append_blob` request, durable when
//!   the store acknowledges it (so `sync_*` does nothing);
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
//! - a truncation copies what is kept to a new object and names that in the swap; a handle on the
//!   old object follows it;
//! - each file's creation and modification times are kept in the record;
//! - an object is deleted when the last name holding it goes.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use temporalstore_snapshot::object_store::{ObjectStore, ObjectStoreError};

// ---------------------------------------------------------------------------------------------
// Which roots are served from an object store.
// ---------------------------------------------------------------------------------------------

/// Names a new owner moves to fresh objects when it starts serving a root: the files a previous
/// owner may still be appending to. See [`ServedRoot::load`].
pub(crate) type TakeOver = fn(&str) -> bool;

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
/// Loads the root's directory record and fences every earlier owner by swapping it, then
/// measures every file, removes objects no record names (a file created by an owner that stopped
/// before naming it), and takes over the files `take_over` names.
pub fn serve_root_from_object_store(
    root: &Path,
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    take_over: Option<TakeOver>,
) -> io::Result<()> {
    let served = Arc::new(ServedRoot::load(store, prefix, take_over)?);
    let mut roots = served_roots().write().expect("served roots lock");
    roots.retain(|(existing, _)| existing != root);
    roots.push((root.to_path_buf(), served));
    Ok(())
}

/// Stop serving `root` from an object store. Its objects stay where they are.
pub fn stop_serving_root(root: &Path) {
    served_roots().write().expect("served roots lock").retain(|(existing, _)| existing != root);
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

impl std::fmt::Debug for StorageFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Handle::Local(file) => write!(f, "StorageFile({file:?})"),
            Handle::Directory => write!(f, "StorageFile(served directory)"),
            Handle::Object(handle) => write!(f, "StorageFile(object {})", handle.object),
        }
    }
}

impl StorageFile {
    pub(crate) fn metadata(&self) -> io::Result<StorageMetadata> {
        match &self.0 {
            Handle::Local(file) => file.metadata().map(StorageMetadata::of_file),
            Handle::Directory => Ok(StorageMetadata::directory()),
            Handle::Object(handle) => Ok(handle.served.metadata_of(handle.object)),
        }
    }

    /// Cut the file to `len` bytes. Only ever shortens: a failed append's rollback, a torn tail.
    pub(crate) fn set_len(&self, len: u64) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.set_len(len),
            Handle::Directory => Err(invalid("a directory has no length")),
            Handle::Object(handle) => handle.served.truncate(handle.object, len),
        }
    }

    /// An object append is durable when the store acknowledges it, so there is nothing to sync.
    pub(crate) fn sync_all(&self) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.sync_all(),
            Handle::Directory | Handle::Object(_) => Ok(()),
        }
    }

    pub(crate) fn sync_data(&self) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.sync_data(),
            Handle::Directory | Handle::Object(_) => Ok(()),
        }
    }

    /// A second handle on the same file, at the same position.
    pub(crate) fn try_clone(&self) -> io::Result<StorageFile> {
        Ok(StorageFile(match &self.0 {
            Handle::Local(file) => Handle::Local(file.try_clone()?),
            Handle::Directory => Handle::Directory,
            Handle::Object(handle) => Handle::Object(ObjectHandle {
                served: Arc::clone(&handle.served),
                object: handle.object,
                pos: handle.pos,
                ahead: Vec::new(),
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
                let len = handle.served.len_of(handle.object);
                if offset >= len || buf.is_empty() {
                    return Ok(0);
                }
                let want = (buf.len() as u64).min(len - offset);
                let bytes = handle.served.read(handle.object, offset, want)?;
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
                if offset != handle.served.len_of(handle.object) {
                    return Err(invalid("an object is written only at its end"));
                }
                if !bytes.is_empty() {
                    handle.served.append(handle.object, bytes)?;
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
    fn of_file(metadata: fs::Metadata) -> Self {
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
            let object = served.object_named(&name)?;
            let len = served.len_of(object);
            if len == 0 {
                return Ok(Vec::new());
            }
            served.read(object, 0, len)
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

/// Each owner numbers its objects from its epoch shifted up by this much, so an owner fenced
/// while it was creating an object can never write a key the next owner will use.
const OBJECT_EPOCH_SHIFT: u32 = 40;

#[derive(Clone, PartialEq, Message)]
struct ServedDirectoryRecord {
    #[prost(uint64, tag = "1")]
    next_object: u64,
    #[prost(message, repeated, tag = "2")]
    files: Vec<ServedFileRecord>,
    /// Every directory under the root, by its path relative to the root.
    #[prost(string, repeated, tag = "3")]
    dirs: Vec<String>,
    /// Raised by every owner when it starts serving the root, in the swap that fences the owners
    /// before it.
    #[prost(uint64, tag = "4")]
    owner_epoch: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ServedFileRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    object: u64,
    /// The length when the record was last written. A file only grows between records, so
    /// loading reads from here to the end to learn its length.
    #[prost(uint64, tag = "3")]
    len_hint: u64,
    /// When the file's object was created, in unix microseconds (0: not recorded).
    #[prost(uint64, tag = "4")]
    created_unix_micros: u64,
    /// When the file was last appended to or truncated, as of the last swap.
    #[prost(uint64, tag = "5")]
    modified_unix_micros: u64,
}

fn now_micros() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_micros() as u64)
}

fn time_of(micros: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_micros(micros)
}

#[derive(Clone, Copy, Default)]
struct ObjectState {
    len: u64,
    /// Unix microseconds. A truncation's copy keeps the original's.
    created: u64,
    /// Unix microseconds. Moves on every append and truncation; written at the next swap.
    modified: u64,
}

impl ObjectState {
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
    written: Option<Vec<u8>>,
    owner_epoch: u64,
    next_object: u64,
    files: BTreeMap<String, u64>,
    dirs: BTreeSet<String>,
    /// Every object a name holds; an object leaves when the last name holding it goes.
    objects: HashMap<u64, ObjectState>,
    /// A truncation moves a file to a new object; a handle on the old one follows it.
    moved: HashMap<u64, u64>,
}

impl Directory {
    fn current(&self, mut object: u64) -> u64 {
        while let Some(next) = self.moved.get(&object) {
            object = *next;
        }
        object
    }

    fn is_dir(&self, name: &str) -> bool {
        name.is_empty() || self.dirs.contains(name)
    }

    fn named(&self, object: u64) -> bool {
        self.files.values().any(|held| *held == object)
    }

    /// Whether an append into `object` still lands in a named file: not moved by a truncation,
    /// not removed.
    fn live(&self, object: u64) -> bool {
        self.current(object) == object && self.objects.contains_key(&object)
    }

    /// Drop `object` from the held set when no name holds it any more; true when it went.
    fn release(&mut self, object: u64) -> bool {
        if self.named(object) {
            return false;
        }
        self.objects.remove(&object);
        true
    }

    fn record(&self) -> Vec<u8> {
        ServedDirectoryRecord {
            next_object: self.next_object,
            files: self
                .files
                .iter()
                .map(|(name, object)| {
                    let state = self.objects.get(object).copied().unwrap_or_default();
                    ServedFileRecord {
                        name: name.clone(),
                        object: *object,
                        len_hint: state.len,
                        created_unix_micros: state.created,
                        modified_unix_micros: state.modified,
                    }
                })
                .collect(),
            dirs: self.dirs.iter().cloned().collect(),
            owner_epoch: self.owner_epoch,
        }
        .encode_to_vec()
    }
}

struct ServedRoot {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    directory: Mutex<Directory>,
    /// Set once another writer is known to have reached this root (a refused swap, or an append
    /// that landed somewhere this owner did not expect). Every later append and naming step fails.
    fenced: AtomicBool,
    /// One append at a time per object, so the end this owner expects is the end it last saw.
    appending: Mutex<HashMap<u64, Arc<Mutex<()>>>>,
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpenAs {
    Existing,
    AppendExisting,
    AppendCreating,
}

impl ServedRoot {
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

    fn load(store: Arc<dyn ObjectStore>, prefix: &str, take_over: Option<TakeOver>) -> io::Result<Self> {
        let served = Self {
            store,
            prefix: prefix.to_string(),
            directory: Mutex::new(Directory::default()),
            fenced: AtomicBool::new(false),
            appending: Mutex::new(HashMap::new()),
        };
        // Only `<prefix>directory` and `<prefix>object-<number>` are ever read or deleted. Keys
        // written under other names before this layout are not read.
        let key = served.directory_key();
        let loaded = {
            let key = key.clone();
            match served.call(move |store| async move { store.get(&key).await }) {
                Ok(bytes) => Some(bytes.to_vec()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            }
        };
        let loaded_at = now_micros();
        let or_loaded = |micros: u64| if micros == 0 { loaded_at } else { micros };
        let mut directory = Directory::default();
        if let Some(bytes) = loaded {
            let record = ServedDirectoryRecord::decode(bytes.as_slice())
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, format!("{key}: {error}")))?;
            directory.owner_epoch = record.owner_epoch;
            directory.next_object = record.next_object;
            directory.dirs = record.dirs.into_iter().collect();
            for file in record.files {
                // A time not recorded becomes the load time: any grace measured from it restarts.
                directory.objects.entry(file.object).or_insert(ObjectState {
                    len: file.len_hint,
                    created: or_loaded(file.created_unix_micros),
                    modified: or_loaded(file.modified_unix_micros),
                });
                directory.files.insert(file.name, file.object);
            }
            directory.written = Some(bytes);
        }
        #[cfg(test)]
        if plants::armed(&plants::PLANT_LOAD_FORGETS_TIMES) {
            for state in directory.objects.values_mut() {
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
        // THE FENCE, BEFORE ANYTHING IS READ OR DELETED. Raising the epoch replaces the record,
        // so every earlier owner's next naming step fails from here on; one that created an
        // object and has not named it yet can no longer name it, so sweeping it below is safe.
        // A new root's first record is written here too.
        directory.owner_epoch += 1;
        directory.next_object = directory.next_object.max(directory.owner_epoch << OBJECT_EPOCH_SHIFT);
        served.publish(&mut directory)?;
        #[cfg(test)]
        if !sweep_first {
            plants::between_fence_and_sweep();
        }
        // Measure every file now that no earlier owner can name anything new.
        let hints: Vec<(u64, u64)> = directory.objects.iter().map(|(object, state)| (*object, state.len)).collect();
        for (object, hint) in hints {
            let object_key = served.object_key(object);
            let tail = served.call(move |store| async move { store.get_range_from(&object_key, hint).await })?;
            let len = match tail {
                Some(tail) => hint + tail.len() as u64,
                None => {
                    let object_key = served.object_key(object);
                    served.call(move |store| async move { store.get(&object_key).await })?.len() as u64
                }
            };
            directory.objects.get_mut(&object).expect("listed above").len = len;
        }
        if !sweep_first {
            served.sweep_unnamed(&directory)?;
        }
        // Take over every file still being appended to. A previous owner that has not yet
        // noticed it was replaced could still append to the object it holds; each such file moves
        // to a fresh object, so whatever that owner appends afterwards lands in an object no
        // record names (or fails its offset check), and the next load removes it.
        if let Some(take_over) = take_over {
            let active: Vec<(String, u64)> = directory
                .files
                .iter()
                .filter(|(name, _)| take_over(name))
                .map(|(name, object)| (name.clone(), *object))
                .collect();
            let mut next = directory.clone();
            let mut retired = Vec::new();
            for (name, object) in active {
                let state = next.objects.get(&object).copied().unwrap_or_default();
                let len = state.len;
                let kept = if len == 0 {
                    Bytes::new()
                } else {
                    let key = served.object_key(object);
                    served.call(move |store| async move { store.get_range(&key, 0, len).await })?
                };
                let moved = served.new_object(&mut next, kept, Some(state.created))?;
                next.objects.get_mut(&moved).expect("just made").modified = state.modified;
                next.files.insert(name, moved);
                retired.push(object);
            }
            if !retired.is_empty() {
                retired.retain(|object| next.release(*object));
                served.publish(&mut next)?;
                directory = next;
                for object in retired {
                    served.delete_object(object)?;
                }
            }
        }
        *served.lock() = directory;
        Ok(served)
    }

    /// Delete every object no name holds: one created by an owner that stopped (or was fenced)
    /// before naming it. Runs only after the fencing swap, so no earlier owner can name one later.
    fn sweep_unnamed(&self, directory: &Directory) -> io::Result<()> {
        let listed = {
            let prefix = format!("{}object-", self.prefix);
            self.call(move |store| async move { store.list(&prefix).await })?
        };
        for key in listed {
            let Some(object) = self.object_of_key(&key) else { continue };
            if !directory.objects.contains_key(&object) {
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
        let record = next.record();
        let expected = next.written.clone().map(Bytes::from);
        let key = self.directory_key();
        let new = Bytes::from(record.clone());
        match self.call_raw(move |store| async move { store.compare_and_swap(&key, expected, new).await }) {
            Ok(()) => {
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

    /// A new object holding `bytes`, created now unless `created` carries an earlier time over.
    fn new_object(&self, directory: &mut Directory, bytes: Bytes, created: Option<u64>) -> io::Result<u64> {
        self.check_fence()?;
        let object = directory.next_object;
        directory.next_object += 1;
        let key = self.object_key(object);
        let len = bytes.len() as u64;
        self.call(move |store| async move { store.put(&key, bytes).await })?;
        let now = now_micros();
        directory.objects.insert(object, ObjectState { len, created: created.unwrap_or(now), modified: now });
        Ok(object)
    }

    /// The gate that holds one append at a time to `object`.
    fn append_gate(&self, object: u64) -> Arc<Mutex<()>> {
        let mut gates = self.appending.lock().expect("served append gates");
        if gates.len() >= 1024 {
            gates.retain(|_, gate| Arc::strong_count(gate) > 1);
        }
        Arc::clone(gates.entry(object).or_default())
    }

    fn delete_object(&self, object: u64) -> io::Result<()> {
        let key = self.object_key(object);
        self.call(move |store| async move { store.delete(&key).await }).or_else(ignore_missing)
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
        directory.is_dir(name) || directory.files.contains_key(name)
    }

    fn is_dir(&self, name: &str) -> bool {
        self.lock().is_dir(name)
    }

    fn object_named(&self, name: &str) -> io::Result<u64> {
        self.lock().files.get(name).copied().ok_or_else(|| not_found(name))
    }

    fn create_dir_all(&self, name: &str) -> io::Result<()> {
        if name.is_empty() {
            return Ok(());
        }
        self.check_fence()?;
        let mut directory = self.lock();
        if directory.files.contains_key(name) {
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
        children.extend(directory.files.keys().filter_map(direct).map(|child| (child, false)));
        Ok(children)
    }

    fn handle(self: &Arc<Self>, object: u64, at_end: bool) -> StorageFile {
        let len = self.len_of(object);
        StorageFile(Handle::Object(ObjectHandle {
            served: Arc::clone(self),
            object,
            pos: if at_end { len } else { 0 },
            ahead: Vec::new(),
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
        let object = match directory.files.get(name) {
            Some(object) => *object,
            None if how == OpenAs::AppendCreating => {
                Self::require_parent(&directory, name)?;
                let mut next = directory.clone();
                let object = self.new_object(&mut next, Bytes::new(), None)?;
                next.files.insert(name.to_string(), object);
                self.publish(&mut next)?;
                *directory = next;
                object
            }
            None => return Err(not_found(name)),
        };
        drop(directory);
        Ok(self.handle(object, how != OpenAs::Existing))
    }

    fn create(self: &Arc<Self>, name: &str) -> io::Result<StorageFile> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, name)?;
        let mut next = directory.clone();
        let object = self.new_object(&mut next, Bytes::new(), None)?;
        let replaced = next.files.insert(name.to_string(), object);
        let orphaned = replaced.filter(|replaced| next.release(*replaced));
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        if let Some(replaced) = orphaned {
            self.delete_object(replaced)?;
        }
        Ok(self.handle(object, false))
    }

    fn create_new(self: &Arc<Self>, name: &str) -> io::Result<StorageFile> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, name)?;
        if directory.files.contains_key(name) || directory.is_dir(name) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{name} already exists")));
        }
        let mut next = directory.clone();
        let object = self.new_object(&mut next, Bytes::new(), None)?;
        next.files.insert(name.to_string(), object);
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        Ok(self.handle(object, false))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        let mut next = directory.clone();
        let Some(object) = next.files.remove(name) else {
            return Err(not_found(name));
        };
        let orphaned = next.release(object);
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        if orphaned {
            self.delete_object(object)?;
        }
        Ok(())
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, to)?;
        let mut next = directory.clone();
        let Some(object) = next.files.remove(from) else {
            return Err(not_found(from));
        };
        let replaced = next.files.insert(to.to_string(), object);
        let orphaned = replaced.filter(|replaced| *replaced != object && next.release(*replaced));
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        match orphaned {
            Some(replaced) => self.delete_object(replaced),
            None => Ok(()),
        }
    }

    fn link(&self, from: &str, to: &str) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        Self::require_parent(&directory, to)?;
        let object = *directory.files.get(from).ok_or_else(|| not_found(from))?;
        if directory.files.contains_key(to) || directory.dirs.contains(to) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{to} already exists")));
        }
        let mut next = directory.clone();
        next.files.insert(to.to_string(), object);
        self.publish(&mut next)?;
        *directory = next;
        Ok(())
    }

    fn metadata_of(&self, object: u64) -> StorageMetadata {
        let directory = self.lock();
        let object = directory.current(object);
        let state = directory.objects.get(&object).copied();
        StorageMetadata {
            len: state.map_or(0, |state| state.len),
            is_dir: false,
            is_file: true,
            modified: state.map(|state| time_of(state.modified)),
            created: state.map(|state| time_of(state.created)),
            identity: (u64::MAX, object),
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
        let object = self.object_named(name)?;
        Ok(self.metadata_of(object))
    }

    /// Append `bytes` to the file `object` holds, and answer its new length.
    ///
    /// The store's append takes no expected offset, so where the bytes landed is checked after:
    /// they must start where this owner knew the file to end. Anywhere else means another writer
    /// (a previous owner, or a retry of ours whose outcome was unknown) reached the object, and
    /// the root is fenced. The directory lock is not held across the request; the per-object gate
    /// is, so appends of this process to one file cannot move the end under each other.
    fn append(&self, object: u64, bytes: &[u8]) -> io::Result<u64> {
        self.check_fence()?;
        let object = self.lock().current(object);
        let gate = self.append_gate(object);
        let _turn = gate.lock().expect("served append gate");
        let expected = {
            let directory = self.lock();
            if !directory.live(object) {
                return Err(moved_error());
            }
            directory.objects[&object].len
        };
        let key = self.object_key(object);
        let payload = Bytes::copy_from_slice(bytes);
        let receipt = self.call(move |store| async move { store.append_blob(&key, payload).await })?;
        let mut directory = self.lock();
        // A truncation or removal that ran meanwhile left these bytes in an object no name holds.
        if !directory.live(object) {
            return Err(moved_error());
        }
        #[cfg(test)]
        let checked = !plants::armed(&plants::PLANT_NO_APPEND_OFFSET_CHECK);
        #[cfg(not(test))]
        let checked = true;
        if checked && receipt.start_offset != expected {
            self.fence();
            return Err(io::Error::other(format!(
                "{}: an append landed at {} where this owner expected the file to end at {expected}; another writer reached it",
                self.object_key(object),
                receipt.start_offset
            )));
        }
        let state = directory.objects.get_mut(&object).expect("live above");
        state.len = receipt.end_offset;
        state.touch();
        Ok(state.len)
    }

    fn read(&self, object: u64, at: u64, len: u64) -> io::Result<Vec<u8>> {
        let object = self.lock().current(object);
        let key = self.object_key(object);
        Ok(self.call(move |store| async move { store.get_range(&key, at, len).await })?.to_vec())
    }

    fn len_of(&self, object: u64) -> u64 {
        let directory = self.lock();
        let object = directory.current(object);
        directory.objects.get(&object).map_or(0, |state| state.len)
    }

    /// Cut a file to `len` bytes: copy what is kept to a new object, then name it in one swap.
    fn truncate(&self, object: u64, len: u64) -> io::Result<()> {
        self.check_fence()?;
        let mut directory = self.lock();
        let object = directory.current(object);
        let state = directory.objects.get(&object).copied().unwrap_or_default();
        if len == state.len {
            return Ok(());
        }
        if len > state.len {
            return Err(invalid("a file is never extended by truncation"));
        }
        let kept = if len == 0 {
            Bytes::new()
        } else {
            let key = self.object_key(object);
            self.call(move |store| async move { store.get_range(&key, 0, len).await })?
        };
        let mut next = directory.clone();
        // The copy is the same file: it keeps the original's creation time.
        let replacement = self.new_object(&mut next, kept, Some(state.created))?;
        let moved = next.objects.get_mut(&replacement).expect("just made");
        moved.modified = state.modified;
        moved.touch();
        for named in next.files.values_mut() {
            if *named == object {
                *named = replacement;
            }
        }
        next.objects.remove(&object);
        next.moved.insert(object, replacement);
        self.publish(&mut next)?;
        *directory = next;
        drop(directory);
        self.delete_object(object)
    }
}

struct ObjectHandle {
    served: Arc<ServedRoot>,
    object: u64,
    pos: u64,
    ahead: Vec<u8>,
    ahead_at: u64,
}

impl ObjectHandle {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let len = self.served.len_of(self.object);
        if self.pos >= len || buf.is_empty() {
            return Ok(0);
        }
        let held = self.ahead_at..self.ahead_at + self.ahead.len() as u64;
        if !held.contains(&self.pos) {
            let want = OBJECT_READ_AHEAD.min(len - self.pos);
            self.ahead = self.served.read(self.object, self.pos, want)?;
            self.ahead_at = self.pos;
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
        self.pos = self.served.append(self.object, buf)?;
        self.ahead.clear();
        Ok(buf.len())
    }

    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let len = self.served.len_of(self.object) as i128;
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
