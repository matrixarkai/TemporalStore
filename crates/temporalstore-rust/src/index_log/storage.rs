// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHERE THE INDEX LOG'S BYTES ARE KEPT: EVERY STORAGE OPERATION THE INDEX LOG PERFORMS, IN ONE
//! PLACE.
//!
//! The index log keeps each shard's records in pieces: an active piece that is appended to, and
//! sealed pieces whose names carry the span they hold. Everything the log does to those pieces --
//! open, append, read, measure, list, seal by rename, rewrite through a temporary, truncate,
//! remove, sync a directory -- is a call into this module. Nothing else in `index_log` touches the
//! filesystem; `the_index_log_reaches_storage_only_through_this_module` holds that.
//!
//! A root is the local filesystem unless `serve_index_log_from_object_store` names it, in which
//! case its pieces are objects on MatrixObject and their names live in one directory record that
//! is replaced by compare-and-swap (see the object-store half below). Raft mode keeps the index
//! log in local files; shared-store mode serves it from MatrixObject. The rest of the index log
//! is the same code either way.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use temporalstore_snapshot::object_store::{ObjectStore, ObjectStoreError};

use crate::types::ShardId;

// ---------------------------------------------------------------------------------------------
// Where a root's pieces are kept: local files, or objects on MatrixObject.
//
// A root is served from MatrixObject once `serve_index_log_from_object_store` names it; every
// other root is the local filesystem, exactly as before. Raft mode never serves a root from an
// object store; shared-store mode does.
// ---------------------------------------------------------------------------------------------

fn served_roots() -> &'static RwLock<Vec<(PathBuf, Arc<ObjectPieces>)>> {
    static ROOTS: OnceLock<RwLock<Vec<(PathBuf, Arc<ObjectPieces>)>>> = OnceLock::new();
    ROOTS.get_or_init(|| RwLock::new(Vec::new()))
}

/// Serve the index log rooted at `root` from `store`, under `prefix` (empty, or ending in `/`).
///
/// Loads the root's piece directory, measures every piece, and removes objects no directory
/// names (a piece created by an owner that stopped before naming it). From here on every
/// operation on a path in `root` is an object operation; nothing is written under `root` on disk.
pub fn serve_index_log_from_object_store(
    root: &Path,
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> io::Result<()> {
    let pieces = Arc::new(ObjectPieces::load(store, prefix)?);
    let mut roots = served_roots().write().expect("served roots lock");
    roots.retain(|(served, _)| served != root);
    roots.push((root.to_path_buf(), pieces));
    Ok(())
}

/// Stop serving `root` from an object store. Its pieces stay where they are.
pub fn stop_serving_index_log(root: &Path) {
    served_roots().write().expect("served roots lock").retain(|(served, _)| served != root);
}

/// What `path` is on an object-served root: the root itself (`None`) or the piece it names.
fn served(path: &Path) -> Option<(Arc<ObjectPieces>, Option<String>)> {
    let roots = served_roots().read().expect("served roots lock");
    if roots.is_empty() {
        return None;
    }
    for (root, pieces) in roots.iter() {
        if path == root {
            return Some((Arc::clone(pieces), None));
        }
        if path.parent() == Some(root.as_path()) {
            let name = path.file_name()?.to_str()?.to_string();
            return Some((Arc::clone(pieces), Some(name)));
        }
    }
    None
}

fn piece_name(path: &Path, name: Option<String>) -> io::Result<String> {
    name.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("{} is a root, not a piece", path.display())))
}

/// A piece (or directory) the index log holds open.
pub(super) struct StorageFile(Handle);

enum Handle {
    Local(File),
    /// A served root, opened only so it can be synced; there is nothing to sync.
    Root,
    Object(ObjectHandle),
}

impl std::fmt::Debug for StorageFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Handle::Local(file) => write!(f, "StorageFile({file:?})"),
            Handle::Root => write!(f, "StorageFile(served root)"),
            Handle::Object(handle) => write!(f, "StorageFile(object {})", handle.object),
        }
    }
}

impl StorageFile {
    pub(super) fn metadata(&self) -> io::Result<StorageMetadata> {
        match &self.0 {
            Handle::Local(file) => file.metadata().map(StorageMetadata::of_file),
            Handle::Root => Ok(StorageMetadata::root()),
            Handle::Object(handle) => handle.pieces.metadata_of(handle.object),
        }
    }

    /// Cut the piece to `len` bytes. Only ever shortens: a failed append's rollback, a torn tail.
    pub(super) fn set_len(&self, len: u64) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.set_len(len),
            Handle::Root => Err(io::Error::new(io::ErrorKind::InvalidInput, "a root has no length")),
            Handle::Object(handle) => handle.pieces.truncate(handle.object, len),
        }
    }

    /// An object append is durable when the store acknowledges it, so there is nothing to sync.
    pub(super) fn sync_all(&self) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.sync_all(),
            Handle::Root | Handle::Object(_) => Ok(()),
        }
    }

    pub(super) fn sync_data(&self) -> io::Result<()> {
        match &self.0 {
            Handle::Local(file) => file.sync_data(),
            Handle::Root | Handle::Object(_) => Ok(()),
        }
    }

    /// A second handle on the same piece, at the same position.
    pub(super) fn try_clone(&self) -> io::Result<StorageFile> {
        Ok(StorageFile(match &self.0 {
            Handle::Local(file) => Handle::Local(file.try_clone()?),
            Handle::Root => Handle::Root,
            Handle::Object(handle) => Handle::Object(ObjectHandle {
                pieces: Arc::clone(&handle.pieces),
                object: handle.object,
                pos: handle.pos,
                ahead: Vec::new(),
                ahead_at: 0,
            }),
        }))
    }
}

impl Read for StorageFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.0 {
            Handle::Local(file) => file.read(buf),
            Handle::Root => Err(io::Error::new(io::ErrorKind::InvalidInput, "a root is not readable")),
            Handle::Object(handle) => handle.read(buf),
        }
    }
}

impl Write for StorageFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut self.0 {
            Handle::Local(file) => file.write(buf),
            Handle::Root => Err(io::Error::new(io::ErrorKind::InvalidInput, "a root is not writable")),
            Handle::Object(handle) => handle.write(buf),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        match &mut self.0 {
            Handle::Local(file) => file.write_all(buf),
            Handle::Root => Err(io::Error::new(io::ErrorKind::InvalidInput, "a root is not writable")),
            // One append per call: an object append is a request, and BufWriter-style splitting
            // would turn one record into several.
            Handle::Object(handle) => handle.write(buf).map(|_| ()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.0 {
            Handle::Local(file) => file.flush(),
            Handle::Root | Handle::Object(_) => Ok(()),
        }
    }
}

impl Seek for StorageFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        match &mut self.0 {
            Handle::Local(file) => file.seek(pos),
            Handle::Root => Err(io::Error::new(io::ErrorKind::InvalidInput, "a root is not seekable")),
            Handle::Object(handle) => handle.seek(pos),
        }
    }
}

/// What the store reports about a piece: its length, and an identity that changes when the
/// piece is replaced (on unix, device and inode; on an object store, the object it is held in).
#[derive(Clone, Debug)]
pub(super) struct StorageMetadata {
    len: u64,
    is_file: bool,
    modified: Option<SystemTime>,
    identity: (u64, u64),
}

impl StorageMetadata {
    fn of_file(metadata: fs::Metadata) -> Self {
        #[cfg(unix)]
        let identity = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(not(unix))]
        let identity = (0, 0);
        Self { len: metadata.len(), is_file: metadata.is_file(), modified: metadata.modified().ok(), identity }
    }

    fn root() -> Self {
        Self { len: 0, is_file: false, modified: None, identity: (0, 0) }
    }

    pub(super) fn len(&self) -> u64 {
        self.len
    }

    pub(super) fn is_file(&self) -> bool {
        self.is_file
    }

    pub(super) fn modified(&self) -> io::Result<SystemTime> {
        self.modified.ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "no modification time"))
    }

    fn identity(&self) -> (u64, u64) {
        self.identity
    }
}

/// One entry of a root's listing.
pub(super) struct StorageEntry {
    path: PathBuf,
}

impl StorageEntry {
    pub(super) fn path(&self) -> PathBuf {
        self.path.clone()
    }
}

pub(super) fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    if served(path.as_ref()).is_some() {
        return Ok(());
    }
    fs::create_dir_all(path)
}

/// Open a piece to read it. Also opens a directory so it can be synced.
pub(super) fn open_read(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((_, None)) => Ok(StorageFile(Handle::Root)),
        Some((pieces, Some(name))) => pieces.open(&name, false),
        None => File::open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open the active piece to read its tail and truncate a torn end.
pub(super) fn open_read_write(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((pieces, name)) => pieces.open(&piece_name(path, name)?, false),
        None => OpenOptions::new().read(true).write(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open the active piece to append to it, creating it if it is new.
pub(super) fn open_append(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((pieces, name)) => pieces.open(&piece_name(path, name)?, true),
        None => OpenOptions::new().create(true).append(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Open an existing piece to sync it before it is sealed.
pub(super) fn open_write(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((pieces, name)) => pieces.open(&piece_name(path, name)?, false),
        None => OpenOptions::new().write(true).open(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

/// Create (or empty) a temporary piece that a rewrite fills and then renames into place.
pub(super) fn create(path: impl AsRef<Path>) -> io::Result<StorageFile> {
    let path = path.as_ref();
    match served(path) {
        Some((pieces, name)) => pieces.create(&piece_name(path, name)?),
        None => File::create(path).map(|file| StorageFile(Handle::Local(file))),
    }
}

pub(super) fn metadata(path: impl AsRef<Path>) -> io::Result<StorageMetadata> {
    let path = path.as_ref();
    match served(path) {
        Some((_, None)) => Ok(StorageMetadata::root()),
        Some((pieces, Some(name))) => pieces.metadata_named(&name),
        None => fs::metadata(path).map(StorageMetadata::of_file),
    }
}

/// Metadata without following a link: an inventory refuses a sealed name that is not a file.
pub(super) fn symlink_metadata(path: impl AsRef<Path>) -> io::Result<StorageMetadata> {
    let path = path.as_ref();
    match served(path) {
        Some(_) => metadata(path),
        None => fs::symlink_metadata(path).map(StorageMetadata::of_file),
    }
}

pub(super) fn exists(path: impl AsRef<Path>) -> bool {
    let path = path.as_ref();
    match served(path) {
        Some((_, None)) => true,
        Some((pieces, Some(name))) => pieces.contains(&name),
        None => path.exists(),
    }
}

/// The entries of the directory a shard's pieces live in.
pub(super) fn list(dir: impl AsRef<Path>) -> io::Result<std::vec::IntoIter<io::Result<StorageEntry>>> {
    let dir = dir.as_ref();
    let entries: Vec<io::Result<StorageEntry>> = match served(dir) {
        Some((pieces, None)) => pieces.names().into_iter().map(|name| Ok(StorageEntry { path: dir.join(name) })).collect(),
        Some((_, Some(_))) => return Err(io::Error::new(io::ErrorKind::InvalidInput, "a piece is not a directory")),
        None => fs::read_dir(dir)?.map(|entry| entry.map(|entry| StorageEntry { path: entry.path() })).collect(),
    };
    Ok(entries.into_iter())
}

pub(super) fn remove(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    match served(path) {
        Some((pieces, name)) => pieces.remove(&piece_name(path, name)?),
        None => fs::remove_file(path),
    }
}

/// Seal a piece under its span-bearing name, or install a rewritten piece over the active one.
pub(super) fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let (from, to) = (from.as_ref(), to.as_ref());
    match (served(from), served(to)) {
        (Some((pieces, from_name)), Some((same, to_name))) if Arc::ptr_eq(&pieces, &same) => {
            pieces.rename(&piece_name(from, from_name)?, &piece_name(to, to_name)?)
        }
        (None, None) => fs::rename(from, to),
        _ => Err(io::Error::new(io::ErrorKind::InvalidInput, "a rename cannot move a piece between stores")),
    }
}

// ---------------------------------------------------------------------------------------------
// The object-store side: one object per piece, and one directory record naming them.
//
// A piece is an append-only object. What a piece is CALLED lives only in the directory record,
// which is replaced by compare-and-swap, so a seal (rename), a rewrite installed over the active
// piece, a truncation and a removal are each one atomic step: the record either names the new
// state or the old one. The swap also fences: an owner whose record was replaced by another
// owner fails its next naming step instead of overwriting it.
// ---------------------------------------------------------------------------------------------

/// How much a reader fetches per request; the index log reads pieces through small buffers.
const OBJECT_READ_AHEAD: u64 = 1 << 20;

#[derive(Clone, PartialEq, Message)]
struct PieceDirectoryRecord {
    #[prost(uint64, tag = "1")]
    next_object: u64,
    #[prost(message, repeated, tag = "2")]
    pieces: Vec<PieceRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct PieceRecord {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    object: u64,
    /// The length when the record was last written. A piece only grows between records, so
    /// loading reads from here to the end to learn its length.
    #[prost(uint64, tag = "3")]
    len_hint: u64,
}

#[derive(Clone, Copy, Default)]
struct ObjectState {
    len: u64,
    /// Bumped on every append and truncation; stands in for a modification time.
    writes: u64,
}

#[derive(Default)]
struct PieceDirectory {
    /// The record's bytes as last written (or loaded): the swap's expected value.
    written: Option<Vec<u8>>,
    next_object: u64,
    names: BTreeMap<String, u64>,
    objects: HashMap<u64, ObjectState>,
    /// A truncation moves a piece to a new object; a handle on the old one follows it.
    moved: HashMap<u64, u64>,
}

impl PieceDirectory {
    fn current(&self, mut object: u64) -> u64 {
        while let Some(next) = self.moved.get(&object) {
            object = *next;
        }
        object
    }

    fn record(&self) -> Vec<u8> {
        PieceDirectoryRecord {
            next_object: self.next_object,
            pieces: self
                .names
                .iter()
                .map(|(name, object)| PieceRecord {
                    name: name.clone(),
                    object: *object,
                    len_hint: self.objects.get(object).map_or(0, |state| state.len),
                })
                .collect(),
        }
        .encode_to_vec()
    }
}

struct ObjectPieces {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    directory: Mutex<PieceDirectory>,
}

fn store_error(error: ObjectStoreError) -> io::Error {
    match error {
        ObjectStoreError::NotFound(key) => io::Error::new(io::ErrorKind::NotFound, format!("object not found: {key}")),
        ObjectStoreError::Io(error) => error,
        other => io::Error::other(other.to_string()),
    }
}

impl ObjectPieces {
    fn directory_key(&self) -> String {
        format!("{}directory", self.prefix)
    }

    fn object_key(&self, object: u64) -> String {
        format!("{}piece-{object:020}", self.prefix)
    }

    /// One request to the store, waited on from this (synchronous) caller.
    fn call<T, F>(&self, request: impl FnOnce(Arc<dyn ObjectStore>) -> F) -> io::Result<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, ObjectStoreError>> + Send + 'static,
    {
        crate::durable_log::wait(request(Arc::clone(&self.store))).map_err(store_error)
    }

    fn load(store: Arc<dyn ObjectStore>, prefix: &str) -> io::Result<Self> {
        let pieces = Self { store, prefix: prefix.to_string(), directory: Mutex::new(PieceDirectory::default()) };
        let key = pieces.directory_key();
        let loaded = {
            let key = key.clone();
            match pieces.call(move |store| async move { store.get(&key).await }) {
                Ok(bytes) => Some(bytes.to_vec()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            }
        };
        let mut directory = PieceDirectory::default();
        if let Some(bytes) = loaded {
            let record = PieceDirectoryRecord::decode(bytes.as_slice())
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, format!("{key}: {error}")))?;
            directory.next_object = record.next_object;
            for piece in record.pieces {
                let object_key = pieces.object_key(piece.object);
                let hint = piece.len_hint;
                let tail = pieces.call(move |store| async move { store.get_range_from(&object_key, hint).await })?;
                let len = match tail {
                    Some(tail) => hint + tail.len() as u64,
                    None => {
                        let object_key = pieces.object_key(piece.object);
                        pieces.call(move |store| async move { store.get(&object_key).await })?.len() as u64
                    }
                };
                directory.objects.insert(piece.object, ObjectState { len, writes: 0 });
                directory.names.insert(piece.name, piece.object);
            }
            directory.written = Some(bytes);
        }
        // An object no record names was created by an owner that stopped before naming it.
        let listed = {
            let prefix = format!("{}piece-", pieces.prefix);
            pieces.call(move |store| async move { store.list(&prefix).await })?
        };
        for key in listed {
            let named = directory.objects.keys().any(|object| pieces.object_key(*object) == key);
            if !named {
                pieces.call(move |store| async move { store.delete(&key).await }).or_else(ignore_missing)?;
            }
        }
        // Take over every piece still being appended to. Appends are not conditional, so a
        // previous owner that has not yet noticed it was replaced could still append to the
        // object it holds. Each active piece moves to a fresh object in the same swap that makes
        // the previous owner's next naming step fail; whatever that owner appends afterwards
        // lands in an object no directory names, and the next load removes it.
        let active: Vec<(String, u64)> = directory
            .names
            .iter()
            .filter(|(name, _)| is_active_piece_name(name))
            .map(|(name, object)| (name.clone(), *object))
            .collect();
        let mut retired = Vec::new();
        for (name, object) in active {
            let len = directory.objects.get(&object).map_or(0, |state| state.len);
            let kept = if len == 0 {
                Bytes::new()
            } else {
                let key = pieces.object_key(object);
                pieces.call(move |store| async move { store.get_range(&key, 0, len).await })?
            };
            let moved = pieces.new_object(&mut directory, kept)?;
            directory.names.insert(name, moved);
            retired.push(object);
        }
        if !retired.is_empty() {
            pieces.publish(&mut directory)?;
            for object in retired {
                pieces.delete_object(object)?;
            }
        }
        *pieces.directory.lock().expect("piece directory lock") = directory;
        Ok(pieces)
    }

    /// Write the directory as it now stands, swapping out exactly the bytes last written.
    fn publish(&self, directory: &mut PieceDirectory) -> io::Result<()> {
        let record = directory.record();
        let expected = directory.written.clone().map(Bytes::from);
        let key = self.directory_key();
        let new = Bytes::from(record.clone());
        self.call(move |store| async move { store.compare_and_swap(&key, expected, new).await })
            .map_err(|error| io::Error::new(error.kind(), format!("the index log's piece directory: {error}")))?;
        directory.written = Some(record);
        Ok(())
    }

    fn new_object(&self, directory: &mut PieceDirectory, bytes: Bytes) -> io::Result<u64> {
        let object = directory.next_object;
        directory.next_object += 1;
        let key = self.object_key(object);
        let len = bytes.len() as u64;
        self.call(move |store| async move { store.put(&key, bytes).await })?;
        directory.objects.insert(object, ObjectState { len, writes: 0 });
        Ok(object)
    }

    fn delete_object(&self, object: u64) -> io::Result<()> {
        let key = self.object_key(object);
        self.call(move |store| async move { store.delete(&key).await }).or_else(ignore_missing)
    }

    fn contains(&self, name: &str) -> bool {
        self.directory.lock().expect("piece directory lock").names.contains_key(name)
    }

    fn names(&self) -> Vec<String> {
        self.directory.lock().expect("piece directory lock").names.keys().cloned().collect()
    }

    fn handle(self: &Arc<Self>, object: u64, at_end: bool) -> StorageFile {
        let len = self.directory.lock().expect("piece directory lock").objects.get(&object).map_or(0, |state| state.len);
        StorageFile(Handle::Object(ObjectHandle {
            pieces: Arc::clone(self),
            object,
            pos: if at_end { len } else { 0 },
            ahead: Vec::new(),
            ahead_at: 0,
        }))
    }

    fn open(self: &Arc<Self>, name: &str, create: bool) -> io::Result<StorageFile> {
        let mut directory = self.directory.lock().expect("piece directory lock");
        let object = match directory.names.get(name) {
            Some(object) => *object,
            None if create => {
                let object = self.new_object(&mut directory, Bytes::new())?;
                directory.names.insert(name.to_string(), object);
                self.publish(&mut directory)?;
                object
            }
            None => return Err(io::Error::new(io::ErrorKind::NotFound, format!("no piece named {name}"))),
        };
        drop(directory);
        Ok(self.handle(object, create))
    }

    fn create(self: &Arc<Self>, name: &str) -> io::Result<StorageFile> {
        let mut directory = self.directory.lock().expect("piece directory lock");
        let object = self.new_object(&mut directory, Bytes::new())?;
        let replaced = directory.names.insert(name.to_string(), object);
        self.publish(&mut directory)?;
        drop(directory);
        if let Some(replaced) = replaced {
            self.delete_object(replaced)?;
        }
        Ok(self.handle(object, false))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut directory = self.directory.lock().expect("piece directory lock");
        let Some(object) = directory.names.remove(name) else {
            return Err(io::Error::new(io::ErrorKind::NotFound, format!("no piece named {name}")));
        };
        self.publish(&mut directory)?;
        drop(directory);
        self.delete_object(object)
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut directory = self.directory.lock().expect("piece directory lock");
        let Some(object) = directory.names.remove(from) else {
            return Err(io::Error::new(io::ErrorKind::NotFound, format!("no piece named {from}")));
        };
        let replaced = directory.names.insert(to.to_string(), object);
        self.publish(&mut directory)?;
        drop(directory);
        match replaced {
            Some(replaced) if replaced != object => self.delete_object(replaced),
            _ => Ok(()),
        }
    }

    fn metadata_of(&self, object: u64) -> io::Result<StorageMetadata> {
        let directory = self.directory.lock().expect("piece directory lock");
        let object = directory.current(object);
        let state = directory.objects.get(&object).copied().unwrap_or_default();
        Ok(StorageMetadata {
            len: state.len,
            is_file: true,
            modified: Some(UNIX_EPOCH + Duration::from_micros(state.writes)),
            identity: (u64::MAX, object),
        })
    }

    fn metadata_named(&self, name: &str) -> io::Result<StorageMetadata> {
        let object = *self
            .directory
            .lock()
            .expect("piece directory lock")
            .names
            .get(name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("no piece named {name}")))?;
        self.metadata_of(object)
    }

    fn append(&self, object: u64, bytes: &[u8]) -> io::Result<u64> {
        let object = self.directory.lock().expect("piece directory lock").current(object);
        let key = self.object_key(object);
        let payload = Bytes::copy_from_slice(bytes);
        let receipt = self.call(move |store| async move { store.append_blob(&key, payload).await })?;
        let mut directory = self.directory.lock().expect("piece directory lock");
        let state = directory.objects.entry(object).or_default();
        state.len = receipt.object_length.max(receipt.end_offset);
        state.writes += 1;
        Ok(state.len)
    }

    fn read(&self, object: u64, at: u64, len: u64) -> io::Result<Vec<u8>> {
        let object = self.directory.lock().expect("piece directory lock").current(object);
        let key = self.object_key(object);
        Ok(self.call(move |store| async move { store.get_range(&key, at, len).await })?.to_vec())
    }

    fn len_of(&self, object: u64) -> u64 {
        let directory = self.directory.lock().expect("piece directory lock");
        let object = directory.current(object);
        directory.objects.get(&object).map_or(0, |state| state.len)
    }

    /// Cut a piece to `len` bytes: copy what is kept to a new object, then name it in one swap.
    fn truncate(&self, object: u64, len: u64) -> io::Result<()> {
        let mut directory = self.directory.lock().expect("piece directory lock");
        let object = directory.current(object);
        let state = directory.objects.get(&object).copied().unwrap_or_default();
        if len == state.len {
            return Ok(());
        }
        if len > state.len {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "a piece is never extended by truncation"));
        }
        let kept = if len == 0 {
            Bytes::new()
        } else {
            let key = self.object_key(object);
            self.call(move |store| async move { store.get_range(&key, 0, len).await })?
        };
        let replacement = self.new_object(&mut directory, kept)?;
        directory.objects.get_mut(&replacement).expect("just made").writes = state.writes + 1;
        for named in directory.names.values_mut() {
            if *named == object {
                *named = replacement;
            }
        }
        directory.moved.insert(object, replacement);
        self.publish(&mut directory)?;
        drop(directory);
        self.delete_object(object)
    }
}

/// The piece a shard appends to, under either name it may carry (sealed pieces are never
/// appended to, so they need no takeover).
fn is_active_piece_name(name: &str) -> bool {
    name.ends_with(&format!(".indexlog.{INDEX_LOG_SUFFIX}")) || name.ends_with(&format!(".indexlog.{LEGACY_INDEX_LOG_SUFFIX}"))
}

fn ignore_missing(error: io::Error) -> io::Result<()> {
    if error.kind() == io::ErrorKind::NotFound {
        Ok(())
    } else {
        Err(error)
    }
}

struct ObjectHandle {
    pieces: Arc<ObjectPieces>,
    object: u64,
    pos: u64,
    ahead: Vec<u8>,
    ahead_at: u64,
}

impl ObjectHandle {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let len = self.pieces.len_of(self.object);
        if self.pos >= len || buf.is_empty() {
            return Ok(0);
        }
        let held = self.ahead_at..self.ahead_at + self.ahead.len() as u64;
        if !held.contains(&self.pos) {
            let want = OBJECT_READ_AHEAD.min(len - self.pos);
            self.ahead = self.pieces.read(self.object, self.pos, want)?;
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
        self.pos = self.pieces.append(self.object, buf)?;
        self.ahead.clear();
        Ok(buf.len())
    }

    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let len = self.pieces.len_of(self.object) as i128;
        let target = match pos {
            SeekFrom::Start(at) => at as i128,
            SeekFrom::End(delta) => len + delta as i128,
            SeekFrom::Current(delta) => self.pos as i128 + delta as i128,
        };
        if target < 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "seek before the start of a piece"));
        }
        self.pos = target as u64;
        Ok(self.pos)
    }
}

// ---------------------------------------------------------------------------------------------
// What a piece is called, what its name says it holds, and how two handles are known to be the
// same piece. The index log asks for these; it does not spell names or compare inodes itself.
// ---------------------------------------------------------------------------------------------

/// Whether two handles name the same stored piece (on unix: same device and inode; on an object
/// store: the same object).
pub(super) fn same_piece(a: &StorageMetadata, b: &StorageMetadata) -> bool {
    a.identity() == b.identity()
}

/// The suffix an index log is written with.
///
/// Its records are binary -- the same framing the write-ahead log uses, a frame magic then a
/// payload -- and have been since the log stopped encoding JSON. A store written before this
/// carries the older name, which claimed a format it no longer held.
pub(super) const INDEX_LOG_SUFFIX: &str = "bin";

/// What the same file used to be called. Still read, never written.
///
/// Dropping it rather than keeping it would find no index log where one exists, which reads as an
/// empty log rather than an error -- and an empty index log is a silently emptier shard.
pub(super) const LEGACY_INDEX_LOG_SUFFIX: &str = "jsonl";

/// Where a shard's truncation mark is kept: beside its log, under a name no piece parser reads.
pub(crate) fn truncation_mark_path(root: &Path, shard_id: ShardId) -> PathBuf {
    root.join(format!("shard-{shard_id}.indexmark"))
}

/// The shard's truncation mark as last written, or 0 when none was.
pub(super) fn read_truncation_mark(root: &Path, shard_id: ShardId) -> u64 {
    fs::read_to_string(truncation_mark_path(root, shard_id))
        .ok()
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or(0)
}

/// Written by rename so a reader sees the old mark or the new one, never half of one. No barrier:
/// a lost mark only means reading again records a dump already reflects.
pub(super) fn write_truncation_mark(root: &Path, shard_id: ShardId, mark: u64) -> io::Result<()> {
    let path = truncation_mark_path(root, shard_id);
    let temp = path.with_extension("indexmark.tmp");
    fs::write(&temp, mark.to_string())?;
    fs::rename(&temp, &path)
}

pub(super) fn index_log_path(root: &Path, shard_id: ShardId) -> PathBuf {
    // Counted here as well as in `active_index_log`, and BEFORE the branches, so the probe is
    // "how many times was the active piece resolved, by any route" rather than "by the new
    // route". A change that put the append back on this function would otherwise read as free.
    #[cfg(test)]
    super::probe::APPEND_PATH_PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let renamed = root.join(format!("shard-{shard_id}.indexlog.{INDEX_LOG_SUFFIX}"));
    if exists(&renamed) {
        return renamed;
    }
    // An existing store keeps the name it already has, so one shard's log is never split across
    // two names. A store with neither is new, and starts under the current one.
    let legacy = root.join(format!("shard-{shard_id}.indexlog.{LEGACY_INDEX_LOG_SUFFIX}"));
    if exists(&legacy) {
        return legacy;
    }
    renamed
}

/// The file the shard's log is being written to, AND how many bytes are in it, in ONE probe.
///
/// [`index_log_path`] answers the first question with `exists()`, and the roll then asked
/// `metadata()` for the second -- of the same path, a syscall later. `Path::exists()` IS
/// `metadata().is_ok()`, so the existence answer was already inside the length answer and the
/// append was buying it twice. This asks once and returns both.
///
/// The three-way answer is [`index_log_path`]'s, unchanged: the current name when it is there,
/// the legacy name when only that is, and the current name when neither is -- so one shard's
/// log is still never split across two names.
///
/// A length of 0 means an empty file OR no file, and both are "nothing to seal", which is the
/// only thing the caller asks the length for.
pub(super) fn active_index_log(root: &Path, shard_id: ShardId) -> (PathBuf, u64) {
    #[cfg(test)]
    super::probe::APPEND_PATH_PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let renamed = root.join(format!("shard-{shard_id}.indexlog.{INDEX_LOG_SUFFIX}"));
    if let Ok(metadata) = metadata(&renamed) {
        return (renamed, metadata.len());
    }
    let legacy = root.join(format!("shard-{shard_id}.indexlog.{LEGACY_INDEX_LOG_SUFFIX}"));
    if let Ok(metadata) = metadata(&legacy) {
        return (legacy, metadata.len());
    }
    (renamed, 0)
}

/// What a sealed piece of the index log holds -- read from its NAME, not from the file.
///
/// Reclaim decides entirely from these three numbers, so deciding costs a `read_dir` entry rather
/// than a pass over the piece. They are written when the piece is sealed, which happens after a
/// complete append, so each one is final.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IndexSegmentSpan {
    /// The first sequence in the piece.
    pub(super) start: u64,
    /// One PAST the last sequence in the piece: the piece holds `start..end`.
    ///
    /// NOT the record count, though it used to be. Sequences are assigned `last + 1` with no
    /// holes, but the post-dump sweep rewrites the piece being WRITTEN and keeps an interior
    /// subset of it, so once that piece is sealed its span is wider than its contents. `end -
    /// start` is therefore an UPPER BOUND on how many records the piece holds -- see the note on
    /// the two sweeps that report it.
    pub(super) end: u64,
    /// The highest WAL anchor the dumped base must reach before this whole piece is reflected.
    ///
    /// Normally the highest anchor any record in the piece carries. [`INDEX_SEGMENT_UNREFLECTED`]
    /// when some record in the piece carries NO anchor and still carries content the fold would
    /// apply: no dump reflects such a record, so no anchor makes the piece droppable and the
    /// piece must say so in the one number the sweep reads.
    pub(super) max_applied_wal: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CapturedPieceIdentity {
    pub(super) len: u64,
    pub(super) modified: std::time::SystemTime,
    #[cfg(unix)]
    pub(super) device: u64,
    #[cfg(unix)]
    pub(super) inode: u64,
}

impl CapturedPieceIdentity {
    pub(super) fn permits_append(&self, after: &Self) -> bool {
        #[cfg(unix)]
        {
            self.device == after.device && self.inode == after.inode && after.len >= self.len
        }
        #[cfg(not(unix))]
        {
            after.len >= self.len
        }
    }

    pub(super) fn of(metadata: &StorageMetadata) -> std::io::Result<Self> {
        Ok(Self {
            len: metadata.len(),
            modified: metadata.modified()?,
            #[cfg(unix)]
            device: metadata.identity().0,
            #[cfg(unix)]
            inode: metadata.identity().1,
        })
    }
}

/// The anchor a piece names when nothing can prove the dumped base reflects it.
///
/// A SATURATED anchor rather than a fourth field in the name, and the difference is a
/// compatibility window. `max_applied_wal` has exactly one consumer -- the `>` in
/// the reflected sweep -- and `u64::MAX` is 20 digits, which is what `{:020}`
/// already writes, so the name keeps its shape, its length and its three-field parse. A binary
/// that predates this reads the name, finds the piece, folds it, and asks the SAME comparison,
/// so it declines to unlink it too. A fourth field would instead make the piece fail
/// [`sealed_index_log_span`]'s `if parts.next().is_some()` check on such a binary, and a piece
/// that does not parse is not stale -- it is INVISIBLE, which loses more than the hole this
/// closes. The saturation is safe in the other direction as well: a piece that named this by
/// some other route is merely retained.
pub(super) const INDEX_SEGMENT_UNREFLECTED: u64 = u64::MAX;

pub(super) fn sealed_index_log_path(root: &Path, shard_id: ShardId, span: IndexSegmentSpan) -> PathBuf {
    // Zero-padded so the names sort into log order, which is the order the pieces are read in.
    root.join(format!(
        "shard-{shard_id}.indexlog.{:020}-{:020}-{:020}.{INDEX_LOG_SUFFIX}",
        span.start, span.end, span.max_applied_wal
    ))
}

/// Whether this file is a sealed piece of the given shard's index log, and what it holds.
///
/// The piece being written has no numbers in its name, so it is not one of these.
pub(super) fn sealed_index_log_span(path: &Path, shard_id: ShardId) -> Option<IndexSegmentSpan> {
    let name = path.file_name()?.to_str()?;
    let middle = name.strip_prefix(&format!("shard-{shard_id}.indexlog."))?;
    // Either suffix is a piece of the log. A store part-way through the rename holds both, and
    // reading only one of them would silently skip whichever half it did not recognise.
    let middle = middle
        .strip_suffix(&format!(".{INDEX_LOG_SUFFIX}"))
        .or_else(|| middle.strip_suffix(&format!(".{LEGACY_INDEX_LOG_SUFFIX}")))?;
    let mut parts = middle.split('-');
    let start = parts.next()?.parse().ok()?;
    let end = parts.next()?.parse().ok()?;
    let max_applied_wal = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some(IndexSegmentSpan {
        start,
        end,
        max_applied_wal,
    })
}

pub(super) fn index_log_segment_paths(root: &Path, shard_id: ShardId) -> Vec<PathBuf> {
    #[cfg(test)]
    super::probe::DIR_LISTINGS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut sealed = list(root)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter_map(|path| sealed_index_log_span(&path, shard_id).map(|span| (span.start, path)))
        .collect::<Vec<_>>();
    sealed.sort_by_key(|(start, _)| *start);
    let mut paths = sealed.into_iter().map(|(_, path)| path).collect::<Vec<_>>();
    paths.push(index_log_path(root, shard_id));
    #[cfg(test)]
    super::probe::PIECE_PATHS.fetch_add(paths.len() as u64, std::sync::atomic::Ordering::Relaxed);
    paths
}

/// Bytes of every piece of this shard's index log, sealed pieces included.
pub(super) fn index_log_total_bytes(root: &Path, shard_id: ShardId) -> u64 {
    index_log_segment_paths(root, shard_id)
        .into_iter()
        .filter_map(|path| metadata(&path).ok())
        .map(|metadata| metadata.len())
        .sum()
}

pub(super) fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    sync_parent_dir_observed(path).map(|_| ())
}

pub(super) fn sync_parent_dir_observed(path: &Path) -> std::io::Result<bool> {
    if let Some(parent) = path.parent() {
        // A DIRECTORY handle, opened only to `fsync` it: no byte is ever read through it, so
        // it takes no tally. Spelled in full for the same reason the two creates above are.
        if let Ok(dir) = open_read(parent) {
            crate::durability_metrics::record_barrier("engine_index_log_dir");
            dir.sync_all()?;
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    /// No file outside this one opens, lists, measures, renames or removes anything on its own.
    ///
    /// Reads the production part of each index-log source (everything before its test module),
    /// with comments stripped so a sentence about the filesystem is not mistaken for a call, and
    /// fails naming the line that reaches storage directly.
    #[test]
    fn the_index_log_reaches_storage_only_through_this_module() {
        let sources = [
            ("index_log.rs", include_str!("../index_log.rs")),
            ("index_log/catalog_prefix_gc.rs", include_str!("catalog_prefix_gc.rs")),
            ("index_log/background_flush.rs", include_str!("background_flush.rs")),
            ("index_log/apply_mode.rs", include_str!("apply_mode.rs")),
        ];
        let forbidden = ["std::fs", "fs::", "OpenOptions", "File::", ".exists()"];
        let mut offenders = Vec::new();
        let mut lines_checked = 0;
        for (name, source) in sources {
            let production = source.split("\n#[cfg(test)]\nmod tests").next().unwrap_or(source);
            for (number, line) in production.lines().enumerate() {
                // The unix extension traits read a handle already opened here; importing them is not a call.
                let code = line.split("//").next().unwrap_or("").replace("std::os::unix::fs::", "");
                lines_checked += 1;
                if let Some(token) = forbidden.iter().find(|token| code.contains(*token)) {
                    offenders.push(format!("{name}:{}: `{token}` in `{}`", number + 1, line.trim()));
                }
            }
        }
        assert!(lines_checked > 5_000, "the guard read only {lines_checked} lines; it is not reading the sources");
        assert!(offenders.is_empty(), "storage reached outside index_log/storage.rs:\n{}", offenders.join("\n"));
    }

    /// Naming and identity live here too: the rest of the index log never spells a piece's name,
    /// parses one, or compares two handles by device and inode. That is what lets the same
    /// questions be answered by a store whose pieces have no file names at all.
    #[test]
    fn the_index_log_leaves_piece_names_and_identity_to_this_module() {
        let sources = [
            ("index_log.rs", include_str!("../index_log.rs")),
            ("index_log/catalog_prefix_gc.rs", include_str!("catalog_prefix_gc.rs")),
        ];
        let forbidden = ["indexlog.{", "MetadataExt", ".ino()", ".dev()", "fn index_log_path(", "fn sealed_index_log_span("];
        let mut offenders = Vec::new();
        for (name, source) in sources {
            let production = source.split("\n#[cfg(test)]\nmod tests").next().unwrap_or(source);
            for (number, line) in production.lines().enumerate() {
                let code = line.split("//").next().unwrap_or("");
                if let Some(token) = forbidden.iter().find(|token| code.contains(*token)) {
                    offenders.push(format!("{name}:{}: `{token}` in `{}`", number + 1, line.trim()));
                }
            }
        }
        assert!(offenders.is_empty(), "piece naming or identity outside index_log/storage.rs:\n{}", offenders.join("\n"));
        let own = include_str!("storage.rs");
        assert!(own.contains("fn sealed_index_log_span(") && own.contains("fn same_piece("), "the guard is looking for the wrong things");
    }

    /// The guard is armed: a line it must refuse is refused.
    #[test]
    fn the_storage_guard_refuses_a_direct_call() {
        let line = "        let file = std::fs::File::open(path)?;";
        let code = line.split("//").next().unwrap();
        assert!(["std::fs", "fs::", "OpenOptions", "File::", ".exists()"].iter().any(|token| code.contains(token)));
        let comment = "        // std::fs::File::open would not be counted";
        let code = comment.split("//").next().unwrap();
        assert!(!["std::fs", "fs::", "OpenOptions", "File::", ".exists()"].iter().any(|token| code.contains(token)));
    }
}
