// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Slabs as durable logs: the slab backend that keeps each slab in a `DurableLog`.
//!
//! One slab is one log, named by its shard and slab id. One `append` is one log record, so the
//! block store's own record (its marker, checksum, codec bits and block id) is the record's payload
//! and the log's framing around it is the log's business. The offset `append` answers is the
//! record's id, which is its logical byte offset in the log, so an address that names it reads it
//! back by id.
//!
//! WHAT DIFFERS FROM A SLAB FILE, and what a caller must therefore not assume:
//!
//! * An address's offset is a log id, not a position in a byte string. Footers, padding and
//!   record framing count, so the offset of the next record is not the offset plus its length.
//!   `read_all` returns the payloads back to back, and the offsets inside that string are NOT
//!   addresses; a walk that needs the ids asks the log for its records.
//! * `append` is one record. A caller that has several store records appends each in its own call,
//!   because only a record's own id reads it back.
//! * `len` is the length of the log's id space (framing included), the number a roll decision must
//!   compare with the slab target.
//! * A log is never cut. `truncate` is refused: a torn tail is ended where the log is opened, and
//!   what follows it is written after.
//! * There is no listing of logs. The ids this backend knows are those it has opened here, and
//!   whoever holds the slab manifest tells it the rest with `adopt`.
//! * `sync` is a commit. Until it, an append is readable only through the log that wrote it.
//!
//! Not used by the block store yet: it opens no slab through here.
#![allow(dead_code)] // until the block store opens its slabs through this backend

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::sync::{Arc, Mutex};

use crate::durable_log::{DurableLog, DurableLogs, LogError, LogFence, LogOptions, ShardLogNames};

use super::slab_backend::{BlockStoreReadTally, CountedSlabRead, SlabBackend};

/// Test-only switches: each breaks the one property a test guards, so that test can be shown to
/// go red. Off unless a test arms one; none exists outside tests.
#[cfg(test)]
pub(crate) mod plants {
    use std::cell::Cell;

    thread_local! {
        /// `append` answers the log's length after the record instead of the record's id.
        pub(crate) static PLANT_APPEND_ANSWERS_THE_LENGTH: Cell<bool> = const { Cell::new(false) };
        /// `read_range` accepts a record of any length, as `read_range_at_most` does.
        pub(crate) static PLANT_READ_RANGE_ACCEPTS_ANY_LENGTH: Cell<bool> = const { Cell::new(false) };
        /// `sync` writes nothing.
        pub(crate) static PLANT_SYNC_WRITES_NOTHING: Cell<bool> = const { Cell::new(false) };
        /// A writer that has lost its fence is told its append succeeded.
        pub(crate) static PLANT_A_LOST_FENCE_IS_NOT_REPORTED: Cell<bool> = const { Cell::new(false) };
    }

    /// Process-wide, because the properties these guard are about other threads.
    pub(crate) static PLANT_OPEN_UNDER_THE_HANDLE_LOCK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    pub(crate) static PLANT_REMOVE_DELETES_BEFORE_DROPPING_THE_WRITER: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    /// A test holds a read-only open here, after the handle lock is released.
    pub(crate) static READER_OPEN_GATE: std::sync::Mutex<Option<std::sync::Arc<dyn Fn() + Send + Sync>>> = std::sync::Mutex::new(None);
    pub(crate) static READER_PUBLISH_GATE: std::sync::Mutex<Option<std::sync::Arc<dyn Fn(usize) + Send + Sync>>> = std::sync::Mutex::new(None);
    pub(crate) static READER_DROP_GATE: std::sync::Mutex<Option<std::sync::Arc<dyn Fn(usize) + Send + Sync>>> = std::sync::Mutex::new(None);

    pub(crate) fn armed(plant: &'static std::thread::LocalKey<Cell<bool>>) -> bool {
        plant.with(Cell::get)
    }

    /// Arms a plant on this thread until dropped.
    #[must_use]
    pub(crate) struct Armed(&'static std::thread::LocalKey<Cell<bool>>);

    impl Armed {
        pub(crate) fn new(plant: &'static std::thread::LocalKey<Cell<bool>>) -> Self {
            plant.with(|on| on.set(true));
            Self(plant)
        }
    }

    impl Drop for Armed {
        fn drop(&mut self) {
            self.0.with(|on| on.set(false));
        }
    }
}

/// What a log error is, as the error a slab backend reports.
fn io_error(error: LogError) -> io::Error {
    let text = error.to_string();
    match error {
        LogError::OutOfRange { .. } => io::Error::new(io::ErrorKind::UnexpectedEof, text),
        LogError::Corrupt { .. } => io::Error::new(io::ErrorKind::InvalidData, text),
        LogError::Stale | LogError::Fenced { .. } => io::Error::new(io::ErrorKind::PermissionDenied, text),
        LogError::Closed => io::Error::new(io::ErrorKind::BrokenPipe, text),
        _ => io::Error::other(text),
    }
}

/// One slab's writer, opened at most once: the slot's own lock is held while it opens, so two first
/// opens of one slab cannot both start a segment, and no other slab waits for it.
type WriterSlot = Mutex<Option<Arc<DurableLog>>>;

#[derive(Default)]
struct Handles {
    /// The slabs this backend writes.
    writers: HashMap<u64, Arc<WriterSlot>>,
    /// The slabs it only reads, opened read-only so that reading writes nothing. A handle shows the
    /// log as it was when it was opened: it is for sealed slabs, and a slab written by another
    /// process has to be opened again to be read.
    readers: HashMap<u64, Arc<DurableLog>>,
    /// Every slab id this backend has opened or been told about.
    known: BTreeSet<u64>,
}

/// Slabs as durable logs of one shard.
pub(crate) struct DurableSlabBackend {
    logs: Arc<DurableLogs>,
    names: ShardLogNames,
    fence: LogFence,
    options: LogOptions,
    handles: Mutex<Handles>,
}

impl std::fmt::Debug for DurableSlabBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("DurableSlabBackend").field("shard", &self.names.fence()).finish_non_exhaustive()
    }
}

impl DurableSlabBackend {
    /// A backend for `shard_id`'s slabs in `logs`. Writers open under `fence` (an empty fence is no
    /// fence) with `options`.
    pub(crate) fn new(logs: Arc<DurableLogs>, shard_id: u64, fence: LogFence, options: LogOptions) -> Self {
        Self { logs, names: ShardLogNames::new(shard_id), fence, options, handles: Mutex::new(Handles::default()) }
    }

    /// Tell the backend which slabs exist, from the slab manifest: logs cannot be listed.
    pub(crate) fn adopt(&self, slab_ids: impl IntoIterator<Item = u64>) {
        self.handles.lock().expect("slab log handles").known.extend(slab_ids);
    }

    /// The slab's writer, opened on first use. The handle table is locked only to find the slab's
    /// slot; the open itself runs under the slot's lock, so a slow open of one slab never holds up
    /// an append to another.
    fn writer(&self, slab_id: u64) -> io::Result<Arc<DurableLog>> {
        let slot = {
            let mut handles = self.handles.lock().expect("slab log handles");
            Arc::clone(handles.writers.entry(slab_id).or_insert_with(|| Arc::new(Mutex::new(None))))
        };
        let mut open = slot.lock().expect("slab writer slot");
        if let Some(log) = open.as_ref() {
            return Ok(Arc::clone(log));
        }
        let log = self
            .logs
            .open_log(&self.fence, &self.names.slab(slab_id), self.options.clone())
            .map_err(io_error)?;
        *open = Some(Arc::clone(&log));
        drop(open);
        let mut handles = self.handles.lock().expect("slab log handles");
        // A reader opened before the writer would not see what the writer appends.
        let retired_reader = handles.readers.remove(&slab_id);
        handles.known.insert(slab_id);
        drop(handles);
        drop(retired_reader);
        Ok(log)
    }

    /// The log to read the slab from: its writer if this backend writes it, else a cached read-only
    /// open. The open runs outside the handle lock; a loser of a race drops its extra handle.
    fn reader(&self, slab_id: u64) -> io::Result<Arc<DurableLog>> {
        let (slot, cached) = {
            let handles = self.handles.lock().expect("slab log handles");
            let slot = handles.writers.get(&slab_id).cloned();
            let cached = if slot.is_none() { handles.readers.get(&slab_id).cloned() } else { None };
            (slot, cached)
        };
        if let Some(log) = cached {
            return Ok(log);
        }
        if let Some(slot) = slot {
            if let Some(log) = slot.lock().expect("slab writer slot").as_ref() {
                return Ok(Arc::clone(log));
            }
        }
        let log = self.open_read_only(slab_id)?;
        #[cfg(test)]
        {
            let gate = plants::READER_PUBLISH_GATE.lock().expect("reader publish gate").clone();
            if let Some(gate) = gate {
                gate(self as *const Self as usize);
            }
        }
        let (slot, cached) = {
            let mut handles = self.handles.lock().expect("slab log handles");
            if let Some(slot) = handles.writers.get(&slab_id) {
                (Some(Arc::clone(slot)), None)
            } else {
                let cached = handles.readers.entry(slab_id).or_insert_with(|| Arc::clone(&log));
                (None, Some(Arc::clone(cached)))
            }
        };
        // A writer may have appeared while the read-only open was in flight. Do not publish
        // that older snapshot over its invalidation, or queue on its slot under the table lock.
        if let Some(slot) = slot {
            if let Some(writer) = slot.lock().expect("slab writer slot").as_ref() {
                return Ok(Arc::clone(writer));
            }
            return Ok(log);
        }
        Ok(cached.expect("a reader without a writer is cached"))
    }

    /// A read-only open, outside the handle lock.
    fn open_read_only(&self, slab_id: u64) -> io::Result<Arc<DurableLog>> {
        #[cfg(test)]
        {
            if plants::PLANT_OPEN_UNDER_THE_HANDLE_LOCK.load(std::sync::atomic::Ordering::SeqCst) {
                let _held = self.handles.lock().expect("slab log handles");
                let gate = plants::READER_OPEN_GATE.lock().expect("gate").clone();
                if let Some(gate) = gate {
                    gate();
                }
            } else {
                let gate = plants::READER_OPEN_GATE.lock().expect("gate").clone();
                if let Some(gate) = gate {
                    gate();
                }
            }
        }
        let options = LogOptions { read_only: true, ..self.options.clone() };
        self.logs.open_log(&self.fence, &self.names.slab(slab_id), options).map_err(io_error)
    }

    /// The slab's length without keeping a handle: a probe of a slab nothing here has opened leaves
    /// nothing behind.
    fn probe_length(&self, slab_id: u64) -> io::Result<u64> {
        {
            let handles = self.handles.lock().expect("slab log handles");
            if let Some(log) = handles.readers.get(&slab_id) {
                return Ok(log.stats().length);
            }
        }
        self.reader_or_probe(slab_id).map(|log| log.stats().length)
    }

    /// The slab's writer or cached reader if there is one, else a read-only open that is not kept.
    fn reader_or_probe(&self, slab_id: u64) -> io::Result<Arc<DurableLog>> {
        let slot = self.handles.lock().expect("slab log handles").writers.get(&slab_id).cloned();
        if let Some(slot) = slot {
            if let Some(log) = slot.lock().expect("slab writer slot").as_ref() {
                return Ok(Arc::clone(log));
            }
        }
        self.open_read_only(slab_id)
    }

    /// Every record of the slab with its id, in order: the walk that needs addresses.
    pub(crate) fn records(&self, slab_id: u64) -> io::Result<Vec<(u64, Vec<u8>)>> {
        self.reader(slab_id)?.records(0, u64::MAX).map_err(io_error)
    }

    /// True when a writer this backend holds has been refused by its fence for good. A slot that is
    /// busy (a writer opening, or a slab being dropped) is skipped, never waited for: this is read once per
    /// maintenance tick and must not queue behind a slab's open.
    pub(crate) fn any_writer_fenced(&self) -> bool {
        let slots: Vec<Arc<WriterSlot>> = self.handles.lock().expect("slab log handles").writers.values().cloned().collect();
        slots.iter().any(|slot| match slot.try_lock() {
            Ok(open) => open.as_ref().is_some_and(|log| log.is_fenced()),
            Err(_) => false,
        })
    }
}

impl SlabBackend for DurableSlabBackend {
    fn append(&self, slab_id: u64, bytes: &[u8]) -> io::Result<u64> {
        let log = self.writer(slab_id)?;
        let appended = log.append_parts(&[bytes]);
        #[cfg(test)]
        if plants::armed(&plants::PLANT_A_LOST_FENCE_IS_NOT_REPORTED) && matches!(appended, Err(LogError::Stale | LogError::Fenced { .. })) {
            return Ok(0);
        }
        let id = appended.map_err(io_error)?;
        #[cfg(test)]
        if plants::armed(&plants::PLANT_APPEND_ANSWERS_THE_LENGTH) {
            return Ok(log.stats().length);
        }
        Ok(id)
    }

    fn read_range<'a>(
        &self,
        slab_id: u64,
        offset: u64,
        length: u64,
        tally: &'a mut BlockStoreReadTally,
    ) -> io::Result<CountedSlabRead<'a>> {
        let bytes = self.reader(slab_id)?.read_record(offset).map_err(io_error)?;
        #[cfg(test)]
        let exact = !plants::armed(&plants::PLANT_READ_RANGE_ACCEPTS_ANY_LENGTH);
        #[cfg(not(test))]
        let exact = true;
        if exact && bytes.len() as u64 != length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the record at {offset} of slab {slab_id} is {} bytes, and its address says {length}", bytes.len()),
            ));
        }
        Ok(CountedSlabRead::of(bytes, tally))
    }

    fn read_range_at_most<'a>(
        &self,
        slab_id: u64,
        offset: u64,
        length: u64,
        tally: &'a mut BlockStoreReadTally,
    ) -> io::Result<CountedSlabRead<'a>> {
        let mut bytes = match self.reader(slab_id)?.read_record(offset) {
            Ok(bytes) => bytes,
            // Nothing there is an empty answer, as a short slab file is.
            Err(LogError::OutOfRange { .. }) => Vec::new(),
            Err(error) => return Err(io_error(error)),
        };
        bytes.truncate(length as usize);
        Ok(CountedSlabRead::of(bytes, tally))
    }

    fn read_all<'a>(&self, slab_id: u64, tally: &'a mut BlockStoreReadTally) -> io::Result<CountedSlabRead<'a>> {
        let mut bytes = Vec::new();
        for (_, payload) in self.records(slab_id)? {
            bytes.extend(payload);
        }
        Ok(CountedSlabRead::of(bytes, tally))
    }

    fn len(&self, slab_id: u64) -> io::Result<u64> {
        let length = self.probe_length(slab_id)?;
        let known = self.handles.lock().expect("slab log handles").known.contains(&slab_id);
        if length == 0 && !known {
            return Err(io::Error::new(io::ErrorKind::NotFound, format!("slab {slab_id} has no log")));
        }
        Ok(length)
    }

    fn truncate(&self, slab_id: u64, _length: u64) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("the log of slab {slab_id} is never cut: its torn tail is ended when it is opened"),
        ))
    }

    fn remove(&self, slab_id: u64) -> io::Result<()> {
        let (slot, retired_reader) = {
            let mut handles = self.handles.lock().expect("slab log handles");
            let retired_reader = handles.readers.remove(&slab_id);
            handles.known.remove(&slab_id);
            (handles.writers.get(&slab_id).cloned(), retired_reader)
        };
        // The read-only stream can close its descriptor on final drop.
        // Only detach it while holding the shared handle table.
        #[cfg(test)]
        if retired_reader.is_some() {
            let gate = plants::READER_DROP_GATE.lock().expect("reader drop gate").clone();
            if let Some(gate) = gate { gate(self as *const Self as usize); }
        }
        drop(retired_reader);
        // Hold the writer's slot across the drop and the delete: a writer that comes for this slab
        // meanwhile waits, then finds no writer and opens a fresh log, and never appends to the log
        // being deleted.
        let mut open = slot.as_ref().map(|slot| slot.lock().expect("slab writer slot"));
        #[cfg(test)]
        let drop_first = !plants::PLANT_REMOVE_DELETES_BEFORE_DROPPING_THE_WRITER.load(std::sync::atomic::Ordering::SeqCst);
        #[cfg(not(test))]
        let drop_first = true;
        if drop_first {
            if let Some(open) = open.as_mut() {
                open.take();
            }
        }
        let deleted = self.logs.delete_log(&self.fence, &self.names.slab(slab_id)).map_err(io_error);
        if let Some(open) = open.as_mut() {
            open.take();
        }
        deleted
    }

    fn slab_ids(&self) -> io::Result<Vec<u64>> {
        Ok(self.handles.lock().expect("slab log handles").known.iter().copied().collect())
    }

    fn sync(&self, slab_id: u64) -> io::Result<()> {
        #[cfg(test)]
        if plants::armed(&plants::PLANT_SYNC_WRITES_NOTHING) {
            return Ok(());
        }
        let slot = self.handles.lock().expect("slab log handles").writers.get(&slab_id).cloned();
        let writer = slot.and_then(|slot| slot.lock().expect("slab writer slot").clone());
        match writer {
            Some(log) => {
                let committed = log.commit();
                #[cfg(test)]
                if plants::armed(&plants::PLANT_A_LOST_FENCE_IS_NOT_REPORTED)
                    && matches!(committed, Err(LogError::Stale | LogError::Fenced { .. }))
                {
                    return Ok(());
                }
                committed.map_err(io_error)
            }
            None => Ok(()), // a slab this backend does not write has nothing to make durable
        }
    }

    fn exists(&self, slab_id: u64) -> bool {
        if self.handles.lock().expect("slab log handles").known.contains(&slab_id) {
            return true;
        }
        self.probe_length(slab_id).map(|length| length > 0).unwrap_or(false)
    }
}

#[cfg(test)]
#[path = "durable_slab_backend_tests.rs"]
mod tests;
