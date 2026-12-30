// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Bounded, identity-checked file reuse for carried-block reads. No payload is cached here.

use super::*;
use std::collections::VecDeque;
use std::ffi::{OsStr, OsString};

const MAX_READERS: usize = 128;
const READER_BYTES: usize = 256 * 1024;
const OPEN_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_DIRECTORIES: usize = 8;
const DIRECTORY_BYTES: usize = 1024 * 1024;

// Idle descriptors, reader bookkeeping, represented extents, directory entries,
// directory metadata. Payload I/O never runs under this accounting mutex.
const LIMITS: [u64; 5] = [MAX_READERS as u64, READER_BYTES as u64, OPEN_FILE_BYTES,
    MAX_DIRECTORIES as u64, DIRECTORY_BYTES as u64];

#[derive(Debug, Default)]
pub(super) struct Budget {
    used: Mutex<[u64; 5]>,
}

impl Budget {
    #[cfg(test)]
    pub(super) fn snapshot(&self) -> [u64; 5] {
        *self.used.lock().unwrap()
    }

    fn lease(self: &Arc<Self>) -> Reservation {
        Reservation { budget: self.clone(), held: [0; 5] }
    }

    fn reserve(self: &Arc<Self>, amounts: [u64; 5]) -> Option<Reservation> {
        let mut lease = self.lease();
        lease.resize(amounts).then_some(lease)
    }
}

#[derive(Debug)]
struct Reservation {
    budget: Arc<Budget>,
    held: [u64; 5],
}

impl Reservation {
    fn resize(&mut self, wanted: [u64; 5]) -> bool {
        let mut used = self.budget.used.lock().expect("WAL reader budget poisoned");
        let mut next = [0; 5];
        for index in 0..5 {
            let Some(value) = (used[index] - self.held[index]).checked_add(wanted[index]) else {
                return false;
            };
            if value > LIMITS[index] {
                return false;
            }
            next[index] = value;
        }
        *used = next;
        self.held = wanted;
        true
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut used = self.budget.used.lock().expect("WAL reader budget poisoned");
        for index in 0..5 {
            used[index] -= self.held[index];
        }
    }
}

pub(super) fn descriptor_pressure(error: &WriteAheadLogError) -> bool {
    let WriteAheadLogError::Io(error) = error else { return false; };
    descriptor_pressure_io_error(error)
}

/// The same question `descriptor_pressure` answers, asked directly of a raw `io::Error` -- for a
/// call site that has not wrapped one into a `WriteAheadLogError` yet, such as `open` below, which
/// decides whether to retire an idle reader before the error ever reaches that wrapper.
fn descriptor_pressure_io_error(error: &std::io::Error) -> bool {
    #[cfg(unix)]
    { matches!(error.raw_os_error(), Some(23 | 24)) }
    #[cfg(not(unix))]
    { error.raw_os_error() == Some(4) }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Stamp {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    length: u64,
    #[cfg(unix)]
    modified: (i64, i64),
    #[cfg(unix)]
    changed: (i64, i64),
}

pub(super) fn stamp(metadata: &StorageMetadata) -> Option<Stamp> {
    #[cfg(unix)]
    {
        let (device, inode) = metadata.identity();
        let (modified, changed) = metadata.times();
        Some(Stamp {
            device,
            inode,
            length: metadata.len(),
            modified,
            changed,
        })
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        None
    }
}

#[derive(Debug)]
pub(super) struct Reader {
    shard: ShardId,
    base: u64,
    header: u64,
    length: u64,
    pub(super) sealed: bool,
    path: PathBuf,
    pub(super) stamp: Option<Stamp>,
    pub(super) file: StorageFile,
    pub(super) physical: u64,
    // Present only while idle. The descriptor closes before its reservation drops.
    reservation: Option<Reservation>,
}

impl Reader {
    pub(super) fn into_frame_span(self) -> LogFrameSpan {
        LogFrameSpan {
            base: self.base,
            header_len: self.header,
            holds: self.length - self.header,
            file: Some(self.file),
        }
    }
}

const CURRENT_SPELLING: usize = 0;
const LEGACY_SPELLING: usize = 1;
const FIRST_ALIAS: usize = 2;

struct Piece {
    start: u64,
    spelling: usize,
}

struct NameWriter<'a>(&'a mut OsString);

impl std::fmt::Write for NameWriter<'_> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.0.push(text);
        Ok(())
    }
}

struct Directory {
    shard: ShardId,
    stamp: Option<Stamp>,
    pieces: Vec<Piece>,
    aliases: Vec<OsString>,
    names: SealedNameParts,
    active: PathBuf,
    weight: usize,
    // Follows the last Arc, not merely membership in the cache's queue.
    reservation: Option<Reservation>,
}

fn canonical_spelling(name: &OsStr, parts: &SealedNameParts) -> Option<usize> {
    let tail = name.to_str()?.strip_prefix(parts.prefix.as_str())?;
    let (digits, spelling) = tail
        .strip_suffix(parts.suffix.as_str())
        .map(|digits| (digits, CURRENT_SPELLING))
        .or_else(|| {
            tail.strip_suffix(parts.legacy_suffix.as_str())
                .map(|digits| (digits, LEGACY_SPELLING))
        })?;
    (digits.len() == 20 && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .then_some(spelling)
}

impl Directory {
    fn from_entries(
        root: &Path,
        shard: ShardId,
        stamp: Option<Stamp>,
        entries: impl Iterator<Item = crate::served_storage::StorageEntry>,
    ) -> Self {
        #[cfg(test)]
        WAL_SEGMENT_LISTINGS.with(|count| count.set(count.get() + 1));
        let names = SealedNameParts::for_shard(shard);
        let mut pieces = Vec::new();
        let mut aliases = Vec::new();
        for entry in entries {
            #[cfg(test)]
            WAL_SEGMENT_LISTING_ENTRIES.with(|count| count.set(count.get() + 1));
            let name = entry.file_name();
            let Some(start) = sealed_wal_start_log_id_with(Path::new(&name), &names) else {
                continue;
            };
            let spelling = canonical_spelling(&name, &names).unwrap_or_else(|| {
                let spelling = FIRST_ALIAS + aliases.len();
                aliases.push(name);
                spelling
            });
            pieces.push(Piece { start, spelling });
        }
        pieces.sort_by_key(|piece| piece.start);
        // Retaining spare slots can make an otherwise bounded directory miss admission.
        pieces.shrink_to_fit();
        let active = write_ahead_log_path(root, shard);
        let weight = std::mem::size_of::<Self>()
            + 2 * std::mem::size_of::<usize>()
            + pieces.capacity() * std::mem::size_of::<Piece>()
            + aliases.capacity() * std::mem::size_of::<OsString>()
            + aliases.iter().map(|name| name.capacity()).sum::<usize>()
            + names.prefix.capacity()
            + names.suffix.capacity()
            + names.legacy_suffix.capacity()
            + active.capacity();
        Self {
            shard,
            stamp,
            pieces,
            aliases,
            names,
            active,
            weight,
            reservation: None,
        }
    }

    fn path(&self, root: &Path, index: usize) -> PathBuf {
        let Some(piece) = self.pieces.get(index) else {
            return self.active.clone();
        };
        match piece.spelling {
            CURRENT_SPELLING | LEGACY_SPELLING => {
                let suffix = if piece.spelling == CURRENT_SPELLING {
                    &self.names.suffix
                } else {
                    &self.names.legacy_suffix
                };
                let mut path = PathBuf::with_capacity(
                    root.as_os_str().len() + 1 + self.names.prefix.len() + 20 + suffix.len(),
                );
                path.push(root);
                path.push(&self.names.prefix);
                // Format into the path allocation without a separate filename buffer.
                std::fmt::write(
                    &mut NameWriter(path.as_mut_os_string()),
                    format_args!("{:020}{}", piece.start, suffix),
                ).expect("formatting a log file name");
                path
            }
            alias => {
                let name = &self.aliases[alias - FIRST_ALIAS];
                let mut path = PathBuf::with_capacity(root.as_os_str().len() + 1 + name.len());
                path.push(root);
                path.push(name);
                path
            }
        }
    }
}

impl std::fmt::Debug for Directory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Directory")
            .field("shard", &self.shard)
            .field("pieces", &self.pieces.len())
            .field("weight", &self.weight)
            .finish()
    }
}

#[derive(Debug)]
pub(super) struct Cache {
    readers: VecDeque<Reader>,
    reader_bytes: usize,
    open_file_bytes: u64,
    directories: VecDeque<Arc<Directory>>,
    directory_bytes: usize,
    reader_queue: Reservation,
    directory_queue: Reservation,
    budget: Arc<Budget>,
}

impl Default for Cache {
    fn default() -> Self { Self::with_budget(Arc::default()) }
}

impl Cache {
    pub(super) fn readers_empty(&self) -> bool { self.readers.is_empty() }

    pub(super) fn is_empty(&self) -> bool { self.readers.is_empty() && self.directories.is_empty() }

    pub(super) fn with_budget(budget: Arc<Budget>) -> Self {
        Self { readers: VecDeque::new(), reader_bytes: 0, open_file_bytes: 0,
            directories: VecDeque::new(), directory_bytes: 0,
            reader_queue: budget.lease(), directory_queue: budget.lease(), budget }
    }

    fn reset_empty_queues(&mut self) {
        if self.readers.is_empty() {
            self.readers = VecDeque::new();
            assert!(self.reader_queue.resize([0; 5]));
        }
        if self.directories.is_empty() {
            self.directories = VecDeque::new();
            assert!(self.directory_queue.resize([0; 5]));
        }
    }

    pub(super) fn frame_name_bounds(
        &mut self,
        root: &Path,
        shard: ShardId,
        log_id: u64,
    ) -> Result<Option<(Option<u64>, Option<u64>)>, WriteAheadLogError> {
        let directory = self.directory(root, shard, false)?;
        if !directory.aliases.is_empty() { return Ok(None); }
        let after = directory.pieces.partition_point(|piece| piece.start <= log_id);
        if after >= 2 && directory.pieces[after - 2].start == directory.pieces[after - 1].start {
            return Ok(None);
        }
        Ok(Some((after.checked_sub(1).map(|index| directory.pieces[index].start),
            directory.pieces.get(after).map(|piece| piece.start))))
    }

    pub(super) fn take(
        &mut self,
        root: &Path,
        shard: ShardId,
        log_id: u64,
    ) -> Result<Option<Reader>, WriteAheadLogError> {
        if let Some(index) = self.readers.iter().position(|reader| {
            reader.shard == shard
                && log_id >= reader.base
                && log_id - reader.base < reader.length.saturating_sub(reader.header)
        }) {
            let mut reader = self.readers.remove(index).unwrap();
            self.reader_bytes -= reader.path.capacity();
            self.open_file_bytes -= reader.length;
            reader.reservation.take();
            match crate::served_storage::metadata(&reader.path) {
                Ok(metadata) if reader.stamp.is_some() && stamp(&metadata) == reader.stamp => {
                    reader.physical = reader.header + (log_id - reader.base);
                    return Ok(Some(reader));
                }
                Ok(_) => (),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(error.into()),
            }
        }
        // A directory timestamp can have coarse granularity, and another process may roll
        // between listing and opening. A failed lookup refreshes once even when its stamp matches.
        for force in [false, true] {
            let directory = self.directory(root, shard, force)?;
            let sealed = directory.pieces.len();
            let upper = directory.pieces
                .partition_point(|piece| piece.start <= log_id);
            let first = upper.saturating_sub(1);
            for index in first..=sealed {
                if directory.pieces.get(index).is_some_and(|piece| piece.start > log_id) {
                    break;
                }
                let path = directory.path(root, index);
                let mut file = match self.open(&path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                #[cfg(test)]
                FILE_OPENS.with(|count| count.set(count.get() + 1));
                #[cfg(test)]
                if let Some(hook) = BEFORE_COLD_HEADER_READ.with(|slot| slot.borrow_mut().take()) {
                    hook();
                }
                let (base, header) = read_wal_base_from_file(&mut file)?;
                let metadata = file.metadata()?;
                if log_id < base {
                    break;
                }
                if log_id - base < metadata.len().saturating_sub(header) {
                    return Ok(Some(Reader {
                        shard,
                        base,
                        header,
                        length: metadata.len(),
                        sealed: index < sealed,
                        path,
                        stamp: stamp(&metadata),
                        file,
                        physical: header + (log_id - base),
                        reservation: None,
                    }));
                }
            }
        }
        Ok(None)
    }

    pub(super) fn put(&mut self, mut reader: Reader) {
        if let Some(index) = self
            .readers
            .iter()
            .position(|old| old.shard == reader.shard
                && old.path.as_os_str() == reader.path.as_os_str())
        {
            let old = self.readers.remove(index).unwrap();
            self.reader_bytes -= old.path.capacity();
            self.open_file_bytes -= old.length;
        }
        // Active pieces grow and can be replaced by reclaim. Keep their reads uncached;
        // retained descriptors only name immutable sealed extents with a bounded total size.
        if !reader.sealed
            || reader.stamp.is_none()
            || reader.path.capacity() > READER_BYTES
            || reader.length > OPEN_FILE_BYTES
        {
            return;
        }
        if self.readers.len() >= MAX_READERS {
            self.retire_oldest();
        }
        self.readers.reserve(1);
        let queue_bytes = self.readers.capacity() * std::mem::size_of::<Reader>();
        if !self.reader_queue.resize([0, queue_bytes as u64, 0, 0, 0]) {
            self.readers = VecDeque::new();
            self.reader_bytes = 0;
            self.open_file_bytes = 0;
            self.reset_empty_queues();
            return;
        }
        while self.reader_bytes + reader.path.capacity() + queue_bytes > READER_BYTES
            || self.open_file_bytes + reader.length > OPEN_FILE_BYTES
        {
            if !self.retire_oldest() {
                self.reset_empty_queues();
                return;
            }
        }
        loop {
            if let Some(reservation) = self.budget.reserve(
                [1, reader.path.capacity() as u64, reader.length, 0, 0]) {
                reader.reservation = Some(reservation);
                break;
            }
            if !self.retire_oldest() {
                self.reset_empty_queues();
                return;
            }
        }
        self.reader_bytes += reader.path.capacity();
        self.open_file_bytes += reader.length;
        self.readers.push_back(reader);
    }

    pub(super) fn clear_shard(&mut self, shard: ShardId) {
        self.readers.retain(|reader| reader.shard != shard);
        self.reader_bytes = self
            .readers
            .iter()
            .map(|reader| reader.path.capacity())
            .sum();
        self.open_file_bytes = self.readers.iter().map(|reader| reader.length).sum();
        self.directories
            .retain(|directory| directory.shard != shard);
        self.directory_bytes = self
            .directories
            .iter()
            .map(|directory| directory.weight)
            .sum();
        self.reset_empty_queues();
    }

    pub(super) fn clear_directory(&mut self, shard: ShardId) {
        self.directories
            .retain(|directory| directory.shard != shard);
        self.directory_bytes = self
            .directories
            .iter()
            .map(|directory| directory.weight)
            .sum();
        self.reset_empty_queues();
    }

    pub(super) fn retire_oldest(&mut self) -> bool {
        let Some(old) = self.readers.pop_front() else {
            return false;
        };
        self.reader_bytes -= old.path.capacity();
        self.open_file_bytes -= old.length;
        true
    }

    fn open(&mut self, path: &Path) -> std::io::Result<StorageFile> {
        // COLD_CAPTURE_OPEN_HOOK
        #[cfg(test)]
        {
            let hook=BEFORE_COLD_OPEN.with(|slot| slot.borrow_mut().take());
            if let Some(hook)=hook { hook(); }
        }
        #[cfg(test)]
        if let Some(code) = FAIL_NEXT_OPEN.with(|slot| slot.take()) {
            return Err(std::io::Error::from_raw_os_error(code));
        }
        match crate::served_storage::open_read(path) {
            // Retiring an idle reader is a trade: give up its warm cache to free a descriptor for
            // this open. That trade only pays off when the open failed FOR descriptor pressure --
            // an unrelated error (permissions, a vanished directory) retries into the identical
            // failure, having spent a peer's warm reader for nothing.
            Err(error) if descriptor_pressure_io_error(&error) && self.retire_oldest() => {
                crate::served_storage::open_read(path)
            }
            result => result,
        }
    }

    fn directory(
        &mut self,
        root: &Path,
        shard: ShardId,
        force: bool,
    ) -> Result<Arc<Directory>, WriteAheadLogError> {
        let current = match crate::served_storage::metadata(root) {
            Ok(metadata) => stamp(&metadata),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(index) = self
            .directories
            .iter()
            .position(|entry| entry.shard == shard)
        {
            let directory = self.directories.remove(index).unwrap();
            self.directory_bytes -= directory.weight;
            if !force && current.is_some() && directory.stamp == current {
                self.directory_bytes += directory.weight;
                self.directories.push_back(Arc::clone(&directory));
                return Ok(directory);
            }
        }
        let entries = match crate::served_storage::list(root) {
            Ok(entries) => Some(entries),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) if self.retire_oldest() => Some(crate::served_storage::list(root)?),
            Err(error) => return Err(error.into()),
        };
        let mut directory = Directory::from_entries(
            root, shard, current, entries.into_iter().flatten().flatten(),
        );
        let weight = directory.weight;
        if current.is_none() || weight > DIRECTORY_BYTES {
            self.reset_empty_queues();
            return Ok(Arc::new(directory));
        }
        if self.directories.len() >= MAX_DIRECTORIES {
            if let Some(old) = self.directories.pop_front() {
                self.directory_bytes -= old.weight;
            }
        }
        self.directories.reserve(1);
        let queue_bytes = self.directories.capacity() * std::mem::size_of::<Arc<Directory>>();
        if !self.directory_queue.resize([0, 0, 0, 0, queue_bytes as u64]) {
            self.directories = VecDeque::new();
            self.directory_bytes = 0;
            self.reset_empty_queues();
            return Ok(Arc::new(directory));
        }
        while self.directory_bytes + weight + queue_bytes > DIRECTORY_BYTES {
            let Some(old) = self.directories.pop_front() else {
                self.reset_empty_queues();
                return Ok(Arc::new(directory));
            };
            self.directory_bytes -= old.weight;
        }
        loop {
            if let Some(reservation) = self.budget.reserve([0, 0, 0, 1, weight as u64]) {
                directory.reservation = Some(reservation);
                break;
            }
            let Some(old) = self.directories.pop_front() else {
                self.reset_empty_queues();
                return Ok(Arc::new(directory));
            };
            self.directory_bytes -= old.weight;
        }
        let directory = Arc::new(directory);
        self.directory_bytes += weight;
        self.directories.push_back(Arc::clone(&directory));
        Ok(directory)
    }
}

#[cfg(test)]
thread_local! {
    static FILE_OPENS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(super) static FAIL_NEXT_OPEN: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
#[path = "point_reader_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "reader_budget_tests.rs"]
mod budget_tests;

// COLD_CAPTURE_OPEN_STORAGE
#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_COLD_OPEN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static BEFORE_COLD_HEADER_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static BEFORE_FALLBACK_ROOT_RECHECK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}
