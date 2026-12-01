// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE STORE UNDER A LOG: NAMED PIECES THAT ARE CREATED WHOLE, APPENDED TO, READ, SEALED AND
//! DELETED, AND THE FENCE THAT GUARDS EVERY ONE OF THOSE EXCEPT THE APPEND.
//!
//! Two stores, chosen by the volume root's scheme:
//!
//! * [`FilePieceStore`] -- a directory tree. Pieces are written with `O_APPEND | O_SYNC`, so an
//!   append that returns is on the device; a new piece is written under a temporary name and
//!   renamed into place; sealing makes the file read-only. The fence is a small file whose bytes
//!   are compared before every metadata operation, held under `flock` for the local variant.
//! * [`ObjectPieceStore`] -- an [`ObjectStore`], MatrixObject in practice. An append is the
//!   store's offset-conditioned append; a new piece is one `put` (already atomic, so it needs no
//!   temporary name); the fence is a `compare_and_swap` object.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use temporalstore_snapshot::object_store::{ObjectStore, ObjectStoreError};

use super::{LogError, LogFence, LogResult, FENCE_MAX_BYTES};

/// The suffix of an installed piece and of one being written.
pub(crate) const PIECE_SUFFIX: &str = ".log";
pub(crate) const PIECE_TMP_SUFFIX: &str = ".tmp";

pub trait PieceStore: Send + Sync {
    /// The piece names directly under the log `dir` (which ends in `/`), without the prefix.
    fn list(&self, dir: &str) -> LogResult<Vec<String>>;
    /// Create the piece `key` holding exactly `head`, atomically, under the fence.
    fn install(&self, fence: &LogFence, key: &str, head: &[u8]) -> LogResult<()>;
    /// Append `bytes` to `key`, durably; returns the piece's length afterwards.
    fn append(&self, key: &str, bytes: &[u8]) -> LogResult<u64>;
    fn read(&self, key: &str, offset: u64, len: usize) -> LogResult<Vec<u8>>;
    fn len(&self, key: &str) -> LogResult<u64>;
    /// Make `key` immutable, under the fence.
    fn seal(&self, fence: &LogFence, key: &str) -> LogResult<()>;
    /// Remove `key`, under the fence. A piece already gone is not an error.
    fn delete(&self, fence: &LogFence, key: &str) -> LogResult<()>;
    fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()>;
    fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>>;
}

fn io_error(what: impl Into<String>, error: impl std::fmt::Display) -> LogError {
    LogError::Io { what: what.into(), detail: error.to_string() }
}

fn fenced(name: &str, detail: impl Into<String>) -> LogError {
    LogError::Fenced { name: name.to_string(), detail: detail.into() }
}

/// The fence holds if it is empty or holds exactly the expected bytes.
fn fence_matches(current: &[u8], expected: &[u8]) -> bool {
    current.is_empty() || current == expected
}

// ---------------------------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------------------------

#[cfg(target_os = "linux")]
const O_SYNC: i32 = 0o4010000;

pub struct FilePieceStore {
    root: PathBuf,
    /// `flock` the fence file around each check; off on a shared mount.
    lock_fence: bool,
    /// The piece being appended to stays open between appends.
    writer: Mutex<HashMap<String, File>>,
}

/// Held for the duration of one fenced operation.
struct FenceGuard {
    #[allow(dead_code)]
    file: Option<File>,
}

impl FilePieceStore {
    pub fn local(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into(), lock_fence: true, writer: Mutex::new(HashMap::new()) }
    }

    pub fn shared(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into(), lock_fence: false, writer: Mutex::new(HashMap::new()) }
    }

    fn path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    fn lock(&self, file: &File) -> LogResult<()> {
        if !self.lock_fence {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            rustix::fs::flock(file, rustix::fs::FlockOperation::LockExclusive)
                .map_err(|error| io_error("fence lock", error))?;
        }
        #[cfg(not(target_os = "linux"))]
        let _ = file;
        Ok(())
    }

    /// Check the fence and keep it locked until the guard drops.
    fn check_fence(&self, fence: &LogFence) -> LogResult<FenceGuard> {
        if fence.name.is_empty() {
            return Ok(FenceGuard { file: None });
        }
        let path = self.path(&fence.name);
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(fenced(&fence.name, "the fence does not exist"));
            }
            Err(error) => return Err(io_error(path.display().to_string(), error)),
        };
        self.lock(&file)?;
        let mut current = Vec::new();
        file.read_to_end(&mut current).map_err(|error| io_error(&fence.name, error))?;
        if !fence_matches(&current, &fence.data) {
            return Err(fenced(&fence.name, "the fence holds another owner's bytes"));
        }
        Ok(FenceGuard { file: Some(file) })
    }

    fn sync_dir(&self, path: &Path) -> LogResult<()> {
        if let Some(parent) = path.parent() {
            File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(|error| io_error(parent.display().to_string(), error))?;
        }
        Ok(())
    }

    fn open_append(path: &Path) -> std::io::Result<File> {
        let mut options = OpenOptions::new();
        options.create(true).append(true);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(O_SYNC);
        }
        options.open(path)
    }
}

impl PieceStore for FilePieceStore {
    fn list(&self, dir: &str) -> LogResult<Vec<String>> {
        let path = self.path(dir);
        let entries = match fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(io_error(path.display().to_string(), error)),
        };
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| io_error(path.display().to_string(), error))?;
            if let Some(name) = entry.file_name().to_str() {
                names.push(name.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    fn install(&self, fence: &LogFence, key: &str, head: &[u8]) -> LogResult<()> {
        let _guard = self.check_fence(fence)?;
        let path = self.path(key);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| io_error(parent.display().to_string(), error))?;
        }
        let tmp = path.with_extension(PIECE_TMP_SUFFIX.trim_start_matches('.'));
        let mut file = File::create(&tmp).map_err(|error| io_error(tmp.display().to_string(), error))?;
        file.write_all(head)
            .and_then(|()| file.sync_all())
            .map_err(|error| io_error(tmp.display().to_string(), error))?;
        fs::rename(&tmp, &path).map_err(|error| io_error(path.display().to_string(), error))?;
        self.sync_dir(&path)
    }

    fn append(&self, key: &str, bytes: &[u8]) -> LogResult<u64> {
        let path = self.path(key);
        let mut open = self.writer.lock().expect("piece writer map poisoned");
        if !open.contains_key(key) {
            open.clear();
            let file = Self::open_append(&path).map_err(|error| io_error(path.display().to_string(), error))?;
            open.insert(key.to_string(), file);
        }
        let file = open.get_mut(key).expect("just inserted");
        let result = file.write_all(bytes).and_then(|()| file.metadata().map(|meta| meta.len()));
        match result {
            Ok(len) => Ok(len),
            Err(error) => {
                open.remove(key);
                Err(io_error(path.display().to_string(), error))
            }
        }
    }

    fn read(&self, key: &str, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let path = self.path(key);
        let file = File::open(&path).map_err(|error| io_error(path.display().to_string(), error))?;
        let mut buf = vec![0_u8; len];
        file.read_exact_at(&mut buf, offset)
            .map_err(|error| io_error(format!("{} @{offset}+{len}", path.display()), error))?;
        Ok(buf)
    }

    fn len(&self, key: &str) -> LogResult<u64> {
        let path = self.path(key);
        fs::metadata(&path)
            .map(|meta| meta.len())
            .map_err(|error| io_error(path.display().to_string(), error))
    }

    fn seal(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        use std::os::unix::fs::PermissionsExt;
        let _guard = self.check_fence(fence)?;
        self.writer.lock().expect("piece writer map poisoned").remove(key);
        let path = self.path(key);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444))
            .map_err(|error| io_error(path.display().to_string(), error))
    }

    fn delete(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        let _guard = self.check_fence(fence)?;
        self.writer.lock().expect("piece writer map poisoned").remove(key);
        let path = self.path(key);
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io_error(path.display().to_string(), error)),
        }
    }

    fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()> {
        if data.len() > FENCE_MAX_BYTES {
            return Err(fenced(name, "fence data is too large"));
        }
        let path = self.path(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| io_error(parent.display().to_string(), error))?;
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|error| io_error(path.display().to_string(), error))?;
        self.lock(&file)?;
        let mut current = Vec::new();
        file.read_to_end(&mut current).map_err(|error| io_error(name, error))?;
        if !fence_matches(&current, &expected.data) {
            return Err(fenced(name, "the fence holds another owner's bytes"));
        }
        file.set_len(0)
            .and_then(|()| file.write_all_at_start(data))
            .and_then(|()| file.sync_all())
            .map_err(|error| io_error(name, error))?;
        self.sync_dir(&path)
    }

    fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>> {
        let path = self.path(name);
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io_error(path.display().to_string(), error)),
        }
    }
}

trait WriteAtStart {
    fn write_all_at_start(&mut self, data: &[u8]) -> std::io::Result<()>;
}

impl WriteAtStart for File {
    fn write_all_at_start(&mut self, data: &[u8]) -> std::io::Result<()> {
        use std::os::unix::fs::FileExt;
        self.write_all_at(data, 0)
    }
}

// ---------------------------------------------------------------------------------------------
// An object store (MatrixObject)
// ---------------------------------------------------------------------------------------------

/// The runtime the synchronous log calls into the asynchronous object store on. Its own, so a
/// caller on any thread -- inside another runtime or none -- can wait on it.
fn object_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("log-volume-io")
            .enable_all()
            .build()
            .expect("the log volume's object runtime starts")
    })
}

fn wait<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    object_runtime().spawn(async move {
        let _ = send.send(future.await);
    });
    receive.recv().expect("the object runtime dropped a request")
}

pub struct ObjectPieceStore {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ObjectPieceStore {
    /// Pieces live under `prefix` (empty, or ending in `/`) in `store`.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        Self { store, prefix: prefix.to_string() }
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    fn object_error(key: &str, error: ObjectStoreError) -> LogError {
        match error {
            ObjectStoreError::ConditionFailed { key, detail } => LogError::Fenced { name: key, detail },
            other => io_error(key, other),
        }
    }

    fn check_fence(&self, fence: &LogFence) -> LogResult<()> {
        if fence.name.is_empty() {
            return Ok(());
        }
        match self.get_fence(&fence.name)? {
            None => Err(fenced(&fence.name, "the fence does not exist")),
            Some(current) if fence_matches(&current, &fence.data) => Ok(()),
            Some(_) => Err(fenced(&fence.name, "the fence holds another owner's bytes")),
        }
    }
}

impl PieceStore for ObjectPieceStore {
    fn list(&self, dir: &str) -> LogResult<Vec<String>> {
        let prefix = self.key(dir);
        let store = Arc::clone(&self.store);
        let owned = prefix.clone();
        let keys = wait(async move { store.list(&owned).await })
            .map_err(|error| Self::object_error(&prefix, error))?;
        let mut names: Vec<String> = keys
            .into_iter()
            .filter_map(|key| key.strip_prefix(&prefix).map(str::to_string))
            .filter(|name| !name.is_empty() && !name.contains('/'))
            .collect();
        names.sort();
        names.dedup();
        Ok(names)
    }

    fn install(&self, fence: &LogFence, key: &str, head: &[u8]) -> LogResult<()> {
        self.check_fence(fence)?;
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let bytes = Bytes::copy_from_slice(head);
        let owned = full.clone();
        wait(async move { store.put(&owned, bytes).await }).map_err(|error| Self::object_error(&full, error))
    }

    fn append(&self, key: &str, bytes: &[u8]) -> LogResult<u64> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let bytes = Bytes::copy_from_slice(bytes);
        let owned = full.clone();
        let receipt = wait(async move { store.append_blob(&owned, bytes).await })
            .map_err(|error| Self::object_error(&full, error))?;
        Ok(receipt.object_length.max(receipt.end_offset))
    }

    fn read(&self, key: &str, offset: u64, len: usize) -> LogResult<Vec<u8>> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        let bytes = wait(async move { store.get_range(&owned, offset, len as u64).await })
            .map_err(|error| Self::object_error(&full, error))?;
        Ok(bytes.to_vec())
    }

    fn len(&self, key: &str) -> LogResult<u64> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        let bytes = wait(async move { store.get(&owned).await })
            .map_err(|error| Self::object_error(&full, error))?;
        Ok(bytes.len() as u64)
    }

    /// The object store keeps no per-object mode: a sealed piece is immutable because its end is
    /// recorded in the next piece's header and nothing appends to it again.
    fn seal(&self, fence: &LogFence, _key: &str) -> LogResult<()> {
        self.check_fence(fence)
    }

    fn delete(&self, fence: &LogFence, key: &str) -> LogResult<()> {
        self.check_fence(fence)?;
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        match wait(async move { store.delete(&owned).await }) {
            Ok(()) | Err(ObjectStoreError::NotFound(_)) => Ok(()),
            Err(error) => Err(Self::object_error(&full, error)),
        }
    }

    fn set_fence(&self, expected: &LogFence, name: &str, data: &[u8]) -> LogResult<()> {
        if data.len() > FENCE_MAX_BYTES {
            return Err(fenced(name, "fence data is too large"));
        }
        let current = self.get_fence(name)?;
        let precondition = match current {
            None => None,
            Some(current) if fence_matches(&current, &expected.data) => Some(Bytes::from(current)),
            Some(_) => return Err(fenced(name, "the fence holds another owner's bytes")),
        };
        let full = self.key(name);
        let store = Arc::clone(&self.store);
        let new = Bytes::copy_from_slice(data);
        let owned = full.clone();
        wait(async move { store.compare_and_swap(&owned, precondition, new).await })
            .map_err(|error| Self::object_error(&full, error))
    }

    fn get_fence(&self, name: &str) -> LogResult<Option<Vec<u8>>> {
        let full = self.key(name);
        let store = Arc::clone(&self.store);
        let owned = full.clone();
        match wait(async move { store.get(&owned).await }) {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(ObjectStoreError::NotFound(_)) => Ok(None),
            Err(error) => Err(Self::object_error(&full, error)),
        }
    }
}
