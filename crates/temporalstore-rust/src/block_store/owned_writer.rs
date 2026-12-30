// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::served_storage::StorageFile;
use std::io::{Error, ErrorKind};
use std::path::Path;

use super::record::{encode_slab_owner, slab_owner, OWNED_SLAB_HEADER_LEN};

#[cfg(test)]
#[path = "owned_directory_tests.rs"]
mod published_directory_tests;

#[derive(Debug, Default)]
pub(super) struct OwnedWriterEntry {
    writer: Mutex<OwnedWriter>,
    accounting: AppendAccounting,
}

impl OwnedWriterEntry {
    fn recovered(writer: OwnedWriter) -> Self {
        Self { writer: Mutex::new(writer), accounting: AppendAccounting::default() }
    }
}

impl std::ops::Deref for OwnedWriterEntry {
    type Target = Mutex<OwnedWriter>;
    fn deref(&self) -> &Self::Target { &self.writer }
}

#[derive(Debug)]
pub(super) struct OwnedWriterDirectory {
    state: arc_swap::ArcSwap<OwnedWriterDirectoryState>,
    writer: Mutex<()>,
    #[cfg(test)]
    reads: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    writes: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    after_cold_miss: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    #[cfg(test)]
    writer_locks: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    next_writer_lock: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    #[cfg(test)]
    after_accounting_snapshot: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    #[cfg(test)]
    after_owner_accounting_copy: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    #[cfg(test)]
    accounting_entry_visits: std::sync::atomic::AtomicUsize,
}

#[derive(Clone, Debug)]
struct OwnedWriterDirectoryState {
    writers: BTreeMap<u64, Arc<OwnedWriterEntry>>,
    options: BlockStoreOptions,
    recovery_error: Option<String>,
    /// Shards whose writer cursor the open saw and that have not adopted their slabs yet. Such a
    /// shard gets no writer until its load adopts them, so nothing appends past a cursor that was
    /// never recovered.
    unadopted: BTreeSet<u64>,
    /// Shards whose load adopted their slabs in this store's lifetime.
    adopted: BTreeSet<u64>,
}

struct OwnedWriterDirectoryWrite<'a> {
    directory: &'a OwnedWriterDirectory,
    next: Option<OwnedWriterDirectoryState>,
    writer: Option<std::sync::MutexGuard<'a, ()>>,
}

impl std::ops::Deref for OwnedWriterDirectoryWrite<'_> {
    type Target = OwnedWriterDirectoryState;
    fn deref(&self) -> &Self::Target { self.next.as_ref().expect("directory write is unpublished") }
}

impl std::ops::DerefMut for OwnedWriterDirectoryWrite<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.next.as_mut().expect("directory write is unpublished")
    }
}

impl Drop for OwnedWriterDirectoryWrite<'_> {
    fn drop(&mut self) {
        let next = self.next.take();
        // Never publish an interrupted mutation. Dropping the writer below preserves poison.
        let (displaced, abandoned) = if std::thread::panicking() {
            (None, next)
        } else {
            let next = next.expect("directory write publishes once");
            (Some(self.directory.state.swap(Arc::new(next))), None)
        };
        // Publication remains serialized; file/lease teardown of the old map does not.
        drop(self.writer.take());
        drop(displaced);
        drop(abandoned);
    }
}

impl OwnedWriterDirectoryState {
    /// Admission for writers and whole-store work: refused only for a store-level failure.
    fn check_admission(&self) -> Result<(), BlockStoreError> {
        if let Some(error) = &self.recovery_error {
            return Err(Error::new(ErrorKind::InvalidData, error.clone()).into());
        }
        Ok(())
    }
}

impl OwnedWriterDirectory {
    pub(super) fn new(
        options: BlockStoreOptions,
        recovery_error: Option<String>,
        unadopted: BTreeSet<u64>,
    ) -> Self {
        Self {
            state: arc_swap::ArcSwap::from_pointee(OwnedWriterDirectoryState {
                writers: BTreeMap::new(), options, recovery_error, unadopted, adopted: BTreeSet::new(),
            }),
            writer: Mutex::new(()),
            #[cfg(test)]
            reads: Default::default(),
            #[cfg(test)]
            writes: Default::default(),
            #[cfg(test)]
            after_cold_miss: Mutex::new(None),
            #[cfg(test)]
            writer_locks: Default::default(),
            #[cfg(test)]
            next_writer_lock: Mutex::new(None),
            #[cfg(test)]
            after_accounting_snapshot: Mutex::new(None),
            #[cfg(test)]
            after_owner_accounting_copy: Mutex::new(None),
            #[cfg(test)]
            accounting_entry_visits: Default::default(),
        }
    }

    fn read(&self) -> arc_swap::Guard<Arc<OwnedWriterDirectoryState>> {
        // One coherent admission/options/membership snapshot; no publisher lock is taken.
        #[cfg(test)]
        self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        assert!(!self.writer.is_poisoned(), "owned writer directory lock poisoned");
        self.state.load()
    }

    fn write(&self) -> OwnedWriterDirectoryWrite<'_> {
        #[cfg(test)]
        self.writes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let writer = self.writer.lock().expect("owned writer directory lock poisoned");
        // Cold membership changes copy the map, preserving every existing writer identity.
        let next = self.state.load().as_ref().clone();
        OwnedWriterDirectoryWrite { directory: self, next: Some(next), writer: Some(writer) }
    }

    pub(super) fn check_admission(&self) -> Result<(), BlockStoreError> {
        self.read().check_admission()
    }

    pub(super) fn options(&self) -> BlockStoreOptions {
        self.read().options
    }

    pub(super) fn lock_writer<'a>(
        &self,
        writer: &'a Mutex<OwnedWriter>,
    ) -> std::sync::MutexGuard<'a, OwnedWriter> {
        #[cfg(test)]
        {
            self.writer_locks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if let Some(entered) = self.next_writer_lock.lock().unwrap().take() {
                let _ = entered.send(());
            }
        }
        writer.lock().expect("owned slab writer lock poisoned")
    }

    fn get_or_insert(
        &self,
        shard_id: u64,
    ) -> Result<(Arc<OwnedWriterEntry>, BlockStoreOptions), BlockStoreError> {
        {
            let state = self.read();
            state.check_admission()?;
            if let Some(writer) = state.writers.get(&shard_id) {
                return Ok((writer.clone(), state.options));
            }
        }
        #[cfg(test)]
        {
            let pause = self.after_cold_miss.lock().unwrap().take();
            if let Some((entered, resume)) = pause {
                entered.send(()).unwrap();
                resume.recv_timeout(std::time::Duration::from_secs(10))
                    .expect("cold insertion requires explicit release");
            }
        }
        // Recheck admission and insertion together after upgrading; never publish a second owner.
        let mut state = self.write();
        state.check_admission()?;
        if state.unadopted.contains(&shard_id) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("shard {shard_id} has a slab writer cursor it has not adopted"),
            )
            .into());
        }
        let options = state.options;
        let writer = state.writers.entry(shard_id).or_default().clone();
        Ok((writer, options))
    }

    /// Whether `shard_id` already has its slabs: adopted, or writing since this store opened.
    pub(super) fn has_adopted(&self, shard_id: u64) -> bool {
        let state = self.read();
        state.adopted.contains(&shard_id) || state.writers.contains_key(&shard_id)
    }

    /// Installs the writer a shard's adoption recovered, if it had one, and marks it adopted.
    pub(super) fn install_adopted(
        &self,
        shard_id: u64,
        writer: Option<OwnedWriter>,
    ) -> Result<(), BlockStoreError> {
        let mut state = self.write();
        if state.writers.contains_key(&shard_id) {
            return Err(Error::new(
                ErrorKind::AlreadyExists,
                format!("shard {shard_id} already has a slab writer"),
            )
            .into());
        }
        if let Some(writer) = writer {
            state.writers.insert(shard_id, Arc::new(OwnedWriterEntry::recovered(writer)));
        }
        state.unadopted.remove(&shard_id);
        state.adopted.insert(shard_id);
        Ok(())
    }

    /// Every writer, for the whole-store durability barrier; refused after a store-level recovery
    /// failure.
    pub(super) fn snapshot(&self) -> Result<Vec<Arc<OwnedWriterEntry>>, BlockStoreError> {
        let state = self.read();
        state.check_admission()?;
        Ok(state.writers.values().cloned().collect())
    }

    pub(super) fn existing(
        &self,
        shard_id: u64,
    ) -> Result<Option<Arc<OwnedWriterEntry>>, BlockStoreError> {
        let state = self.read();
        state.check_admission()?;
        Ok(state.writers.get(&shard_id).cloned())
    }

    #[cfg(test)]
    pub(super) fn accounting_entry_visits_for_test(&self) -> usize {
        self.accounting_entry_visits.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(super) fn accounting_snapshot(&self, legacy: &AppendAccounting) -> BlockStoreStats {
        // Copy legacy and its baseline first. No guard crosses membership capture.
        let mut total = *legacy.lock_totals();
        // Introspection does not apply serving admission. Membership is captured once.
        let entries: Vec<_> = self.read().writers.values().cloned().collect();
        #[cfg(test)]
        {
            let pause = self.after_accounting_snapshot.lock().unwrap().take();
            if let Some((entered, release)) = pause {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
        }
        for entry in entries {
            let owner = *entry.accounting.lock_totals();
            // Each statement's short guard has ended before summing or the next owner.
            AppendAccounting::sum_saturating(&mut total, &owner);
            #[cfg(test)]
            {
                self.accounting_entry_visits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let pause = self.after_owner_accounting_copy.lock().unwrap().take();
                if let Some((entered, release)) = pause {
                    entered.send(()).unwrap();
                    release.recv().unwrap();
                }
            }
        }
        total
    }
}

#[cfg(test)]
thread_local! {
    static FAIL_CURSOR_DIRECTORY_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_INDEX_CUT_DIRECTORY_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AFTER_OWNED_RECORD_ENCODE: std::cell::RefCell<Option<(
        std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>,
    )>> = const { std::cell::RefCell::new(None) };
    /// `write` calls this thread made into an owned slab's file.
    static OWNED_SLAB_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many `write` calls this thread made into owned slab files since the last call; resets it.
#[cfg(test)]
pub(crate) fn take_owned_slab_writes_for_test() -> usize {
    OWNED_SLAB_WRITES.with(|writes| writes.replace(0))
}

/// `TS_COMPACTION_PHASE_TIMING=1` also splits a single-block append into its encode (checksum and
/// compression) and its write (writer lock, roll check, `write`, accounting), in nanoseconds summed
/// per thread, so the compaction copy can report where its time goes. Off by default: no clock is
/// read unless it is on.
fn append_split_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        matches!(std::env::var("TS_COMPACTION_PHASE_TIMING").as_deref(), Ok("1") | Ok("true"))
    })
}

thread_local! {
    static APPEND_SPLIT_NS: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

fn add_append_split(encode_ns: u64, write_ns: u64) {
    APPEND_SPLIT_NS.with(|split| {
        let (encode, write) = split.get();
        split.set((encode.saturating_add(encode_ns), write.saturating_add(write_ns)));
    });
}

/// Encode and write nanoseconds this thread's single-block appends spent since the last call
/// (always zero unless `TS_COMPACTION_PHASE_TIMING` is on); resets both.
pub(crate) fn take_append_split_ns() -> (u64, u64) {
    APPEND_SPLIT_NS.with(|split| split.replace((0, 0)))
}

#[derive(Debug, Default)]
pub(super) struct OwnedWriter {
    current: Option<OwnedSlab>,
    needs_directory_sync: bool,
    pending_retirement: Option<SlabWriterLease>,
    namespace_confirmation_pending: bool,
    #[cfg(test)]
    after_complete_write: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
    #[cfg(test)]
    after_roll_io: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
}

#[derive(Debug)]
struct OwnedSlab {
    id: u64,
    owner: u64,
    offset: u64,
    /// The offset the owner's cursor last published for this slab. A barrier publishes only past it,
    /// so two barriers whose fsyncs finished out of order never move the cursor back.
    published: u64,
    /// The greatest synced boundary prepared for, or recovered from, the index log.
    index_published: u64,
    file: StorageFile,
    dirty: bool,
    needs_truncate: bool,
    lease: SlabWriterLease,
}

pub(super) fn reservation_path(root: &Path, id: u64) -> PathBuf {
    root.join(format!("slab_reservation_{id:020}"))
}

pub(super) fn has_owned_format(root: &Path, id: u64) -> std::io::Result<bool> {
    crate::served_storage::try_exists(reservation_path(root, id))
}

pub(super) fn stored_slab_owner(root: &Path, id: u64) -> Result<Option<u64>, BlockStoreError> {
    match crate::served_storage::read(reservation_path(root, id)) {
        Ok(bytes) => slab_owner(&bytes, id)?
            .map(Some)
            .ok_or_else(|| invalid_cursor().into()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn owned_format_ids(root: &Path) -> std::io::Result<BTreeSet<u64>> {
    let mut ids = BTreeSet::new();
    if !crate::served_storage::metadata(root).is_ok_and(|metadata| metadata.is_dir()) {
        return Ok(ids);
    }
    for entry in crate::served_storage::list(root)? {
        let entry = entry?;
        if let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix("slab_reservation_")?.parse::<u64>().ok())
        {
            ids.insert(id);
        }
    }
    Ok(ids)
}

fn cursor_path(root: &Path, owner: u64) -> PathBuf {
    root.join(format!("slab_writer_{owner:020}"))
}

pub(super) fn check_imported_slab_owner(
    root: &Path,
    id: u64,
    owner: Option<u64>,
) -> Result<(), BlockStoreError> {
    let path = reservation_path(root, id);
    match crate::served_storage::read(&path) {
        Ok(bytes) => {
            let registered = slab_owner(&bytes, id)?.ok_or_else(invalid_cursor)?;
            if owner != Some(registered) {
                return Err(invalid_cursor().into());
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if let Some(owner) = owner {
                match crate::served_storage::open_read(super::slab_ids::locate_slab_file(root, id)) {
                    Ok(mut file) => {
                        let mut existing = [0; OWNED_SLAB_HEADER_LEN];
                        if file.read_exact(&mut existing).is_err()
                            || slab_owner(&existing, id)? != Some(owner)
                        {
                            return Err(Error::new(
                                ErrorKind::AlreadyExists,
                                "cannot change the ownership of an installed slab",
                            )
                            .into());
                        }
                    }
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
                publish_new_header(&path, &encode_slab_owner(id, owner), false)?;
                sync_writer_directory(root)?;
            }
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn invalid_cursor() -> Error {
    Error::new(ErrorKind::InvalidData, "invalid slab writer cursor")
}

pub(super) fn validate_legacy_slab_owner(
    path: &Path,
    id: u64,
    owner: u64,
) -> Result<(), BlockStoreError> {
    match read_header_name(path, id) {
        HeaderName::Owner(named) if named == owner => Ok(()),
        _ => Err(invalid_cursor().into()),
    }
}

fn sync_writer_directory(root: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    durable_namespace::note_owned_directory_barrier();
    paths::note_directory_sync();
    crate::served_storage::sync_dir(root)
}

const CURSOR_LEN: usize = OWNED_SLAB_HEADER_LEN + 8 + 4;

fn cursor_bytes(owner: u64, id: u64, offset: u64) -> [u8; CURSOR_LEN] {
    let mut bytes = [0; CURSOR_LEN];
    bytes[..OWNED_SLAB_HEADER_LEN].copy_from_slice(&encode_slab_owner(id, owner));
    bytes[OWNED_SLAB_HEADER_LEN..CURSOR_LEN - 4].copy_from_slice(&offset.to_le_bytes());
    let checksum = crate::checksum::crc32c(&bytes[..CURSOR_LEN - 4]);
    bytes[CURSOR_LEN - 4..].copy_from_slice(&checksum.to_le_bytes());
    bytes
}

fn publish_cursor(root: &Path, owner: u64, id: u64, offset: u64) -> std::io::Result<()> {
    let cursor = cursor_path(root, owner);
    let temp = cursor.with_extension("tmp");
    let mut file = crate::served_storage::create(&temp)?;
    file.write_all(&cursor_bytes(owner, id, offset))?;
    file.sync_all()?;
    crate::served_storage::rename(temp, cursor)
}

fn durable_cursor_offset(bytes: &[u8]) -> std::io::Result<u64> {
    let bytes: &[u8; CURSOR_LEN] = bytes.try_into().map_err(|_| invalid_cursor())?;
    let checksum = u32::from_le_bytes(bytes[CURSOR_LEN - 4..].try_into().unwrap());
    if checksum != crate::checksum::crc32c(&bytes[..CURSOR_LEN - 4]) {
        return Err(invalid_cursor());
    }
    let offset = u64::from_le_bytes(
        bytes[OWNED_SLAB_HEADER_LEN..CURSOR_LEN - 4]
            .try_into()
            .unwrap(),
    );
    if offset < OWNED_SLAB_HEADER_LEN as u64 {
        return Err(invalid_cursor());
    }
    Ok(offset)
}

fn publish_new_header(path: &Path, header: &[u8], append: bool) -> std::io::Result<StorageFile> {
    let temp = path.with_extension("writing");
    let mut file = if append {
        crate::served_storage::create_new_append(&temp)?
    } else {
        crate::served_storage::create_new(&temp)?
    };
    let published = (|| {
        file.write_all(header)?;
        file.sync_all()?;
        crate::served_storage::hard_link(&temp, path)
    })();
    let cleanup = crate::served_storage::remove(temp);
    published?;
    cleanup?;
    Ok(file)
}

impl OwnedWriter {
    pub(super) fn id(&self) -> Option<u64> {
        self.current.as_ref().map(|slab| slab.id)
    }

    pub(super) fn offset(&self) -> u64 {
        self.current.as_ref().map_or(0, |slab| slab.offset)
    }

    #[cfg(test)]
    pub(super) fn roll(
        &mut self,
        root: &Path,
        owner: u64,
        id: u64,
    ) -> Result<BlockStoreRollReport, BlockStoreError> {
        let mut slabs = SlabCatalog::new();
        set_slab_state(&mut slabs, id, BlockStoreSlabState::Active);
        slabs.get_mut(&id).unwrap().owner_shard_id = Some(owner);
        self.roll_registered(root, owner, id, slabs.writer_lease(id).unwrap(), |header| {
            let file = publish_new_header(&slab_path_of(root, Some(owner), id), header, true)?;
            crate::served_storage::sync_dir(root)?;
            Ok(file)
        })
    }

    fn roll_registered(
        &mut self,
        root: &Path,
        owner: u64,
        id: u64,
        lease: SlabWriterLease,
        install: impl FnOnce(&[u8]) -> Result<StorageFile, BlockStoreError>,
    ) -> Result<BlockStoreRollReport, BlockStoreError> {
        self.sync(root)?;
        crate::served_storage::create_dir_all(root)?;
        let previous = self.id();
        let previous_block_slab_id = previous.unwrap_or(id);
        let header = encode_slab_owner(id, owner);
        let path = slab_path_of(root, Some(owner), id);
        if crate::served_storage::try_exists(&path)? || crate::served_storage::try_exists(slab_path_of(root, None, id))? {
            return Err(Error::new(ErrorKind::AlreadyExists, "slab ID already exists").into());
        }
        // A shard's first slab creates the shard's directory, durable in the root first.
        ensure_slab_dir(root, &path)?;
        let reservation = reservation_path(root, id);
        publish_new_header(&reservation, &header, false)?;
        let file = {
            let directory = crate::served_storage::open_read(root)?;
            directory.sync_all()?;

            install(&header)?
        };

        let initial_offset = OWNED_SLAB_HEADER_LEN as u64;
        publish_cursor(root, owner, id, initial_offset)?;

        // Once the pointer has been renamed, never resume writing to the outgoing
        // slab, even if the directory barrier needs another attempt.
        let outgoing = self.current.replace(OwnedSlab {
            id,
            owner,
            offset: initial_offset,
            published: initial_offset,
            index_published: 0,
            file,
            dirty: false,
            needs_truncate: false,
            lease,
        });
        self.needs_directory_sync = true;
        self.current.as_ref().expect("published owner cursor").lease.publish_header(initial_offset);
        self.pending_retirement = outgoing.map(|slab| {
            slab.lease.seal();
            slab.lease
        });
        self.sync(root)?;
        Ok(BlockStoreRollReport {
            previous_block_slab_id,
            new_block_slab_id: id,
        })
    }

    #[cfg(test)]
    pub(super) fn recover(
        root: &Path,
        owner: u64,
        slab: &BlockStoreSlabDescriptor,
    ) -> Result<Self, BlockStoreError> {
        Self::recover_registered(root, owner, SlabWriterLease::standalone(slab.clone()), 0)
    }

    fn recover_registered(
        root: &Path,
        owner: u64,
        lease: SlabWriterLease,
        index_durable_offset: u64,
    ) -> Result<Self, BlockStoreError> {
        let slab = lease.snapshot();
        let id = slab.block_slab_id;
        let cursor = crate::served_storage::read(cursor_path(root, owner))?;
        let durable_offset = durable_cursor_offset(&cursor)?;
        let expected_header = &cursor[..OWNED_SLAB_HEADER_LEN];
        let reservation = crate::served_storage::read(reservation_path(root, id))?;
        if slab_owner(&cursor, id)? != Some(owner)
            || reservation != expected_header
            || slab.owner_shard_id != Some(owner)
            || slab.readable_prefix_physical_bytes < durable_offset.max(index_durable_offset)
        {
            return Err(invalid_cursor().into());
        }
        let mut file = crate::served_storage::open_read_append(slab_path_of(root, Some(owner), id))?;
        let mut actual = [0; OWNED_SLAB_HEADER_LEN];
        file.read_exact(&mut actual)?;
        if actual.as_slice() != expected_header {
            return Err(invalid_cursor().into());
        }
        let offset = slab.readable_prefix_physical_bytes;
        let physical_bytes = file.metadata()?.len();
        if physical_bytes < offset {
            return Err(invalid_cursor().into());
        }
        if physical_bytes > offset {
            let tail_len = physical_bytes - offset;
            // The verified prefix includes the last published cursor. Only a
            // physically incomplete next record outside it is repairable.
            let mut tail = [0; BLOCK_RECORD_HEADER_LEN];
            let tail = &mut tail[..tail_len.min(BLOCK_RECORD_HEADER_LEN as u64) as usize];
            file.seek(std::io::SeekFrom::Start(offset))?;
            file.read_exact(tail)?;
            if !super::record::incomplete_block_record_tail(tail, tail_len, id, offset) {
                return Err(invalid_cursor().into());
            }
            file.set_len(offset)?;
            file.sync_all()?;
        }
        Ok(Self {
            current: Some(OwnedSlab {
                id,
                owner,
                offset,
                published: durable_offset,
                index_published: index_durable_offset,
                file,
                dirty: false,
                needs_truncate: false,
                lease,
            }),
            needs_directory_sync: false,
            pending_retirement: None,
            namespace_confirmation_pending: false,
            #[cfg(test)]
            after_complete_write: None,
            #[cfg(test)]
            after_roll_io: None,
        })
    }

    pub(super) fn append(
        &mut self,
        root: &Path,
        bytes: &[u8],
        block_id: u64,
        object_id: Option<u64>,
    ) -> Result<ElementEntry, BlockStoreError> {
        if self.needs_directory_sync {
            self.sync(root)?;
        }
        let slab = self
            .current
            .as_mut()
            .expect("owned slab allocated before append");
        let address = ElementEntry::try_from_parts(
            slab.id,
            slab.offset,
            bytes.len() as u64,
            Some(block_id),
            object_id,
        )?;
        // An interrupted write must never become a hole before a later append.
        // Retry starts by restoring the last fully written offset.
        if slab.needs_truncate {
            slab.file.set_len(slab.offset)?;
        }
        slab.dirty = true;
        slab.needs_truncate = true;
        #[cfg(test)]
        OWNED_SLAB_WRITES.with(|writes| writes.set(writes.get() + 1));
        slab.file.write_all(bytes)?;
        slab.needs_truncate = false;
        slab.offset += address.length();
        #[cfg(test)]
        if let Some((entered, release)) = self.after_complete_write.take() {
            entered.send(()).unwrap();
            release.recv_timeout(std::time::Duration::from_secs(10))
                .expect("append requires explicit release after complete write");
        }
        Ok(address)
    }

    /// Several records written as ONE `write` at the slab's end, in order, with the same no-hole
    /// rule as [`append`](Self::append): an interrupted write is truncated back to the last fully
    /// written offset before the next one. The caller has already decided that none of them rolls
    /// the slab.
    pub(super) fn append_many(
        &mut self,
        root: &Path,
        records: &[(&[u8], u64, Option<u64>)],
    ) -> Result<Vec<ElementEntry>, BlockStoreError> {
        if self.needs_directory_sync {
            self.sync(root)?;
        }
        let slab = self
            .current
            .as_mut()
            .expect("owned slab allocated before append");
        let mut addresses = Vec::with_capacity(records.len());
        let mut joined = Vec::with_capacity(records.iter().map(|(bytes, _, _)| bytes.len()).sum());
        let mut end = slab.offset;
        for (bytes, block_id, object_id) in records {
            let address = ElementEntry::try_from_parts(
                slab.id,
                end,
                bytes.len() as u64,
                Some(*block_id),
                *object_id,
            )?;
            end += address.length();
            joined.extend_from_slice(bytes);
            addresses.push(address);
        }
        if slab.needs_truncate {
            slab.file.set_len(slab.offset)?;
        }
        slab.dirty = true;
        slab.needs_truncate = true;
        #[cfg(test)]
        OWNED_SLAB_WRITES.with(|writes| writes.set(writes.get() + 1));
        slab.file.write_all(&joined)?;
        slab.needs_truncate = false;
        slab.offset = end;
        Ok(addresses)
    }

    pub(super) fn stage_index_cut(
        &mut self, root: &Path,
    ) -> Result<StagedIndexCut, BlockStoreError> {
        self.checkpoint_pending_namespace(root)?;
        if let Some(slab) = self.current.as_ref().filter(|slab| {
            !self.needs_directory_sync
                && !slab.needs_truncate
                && slab.offset == slab.index_published
                && slab.offset > slab.published
        }) {
            // A prior successful data sync already covered this exact slab and
            // offset. Return its cut again so this publication can embed it.
            return Ok(StagedIndexCut::Durable(crate::index_log::DurableSlabCut {
                slab_id: slab.id,
                offset: slab.offset,
            }));
        }
        Ok(self.stage_sync(root)?.map_or(StagedIndexCut::Clean, StagedIndexCut::Sync))
    }

    fn checkpoint_pending_namespace(&mut self, root: &Path) -> Result<(), BlockStoreError> {
        if self.namespace_confirmation_pending || self.pending_retirement.is_some() {
            self.sync(root)?;
        }
        Ok(())
    }

    pub(super) fn finish_index_cut(
        &mut self, root: &Path, staged: StagedSync,
    ) -> Result<Option<crate::index_log::DurableSlabCut>, BlockStoreError> {
        let Some(slab) = self.current.as_mut().filter(|slab| slab.id == staged.id) else {
            self.sync(root)?;
            return Ok(None);
        };
        if staged.offset <= slab.published {
            return Ok(None);
        }
        // Record the synced offset before the index publication can admit compaction.
        // Checkpointing this conservative bound is safe even if that publication fails.
        slab.index_published = slab.index_published.max(staged.offset);
        Ok(Some(crate::index_log::DurableSlabCut { slab_id: staged.id, offset: staged.offset }))
    }

    fn checkpoint_index_cut(&mut self, root: &Path) -> Result<(), BlockStoreError> {
        let Some(slab) = self.current.as_mut() else { return Ok(()); };
        if slab.index_published > slab.published {
            publish_cursor(root, slab.owner, slab.id, slab.index_published)?;
            #[cfg(test)]
            if FAIL_INDEX_CUT_DIRECTORY_SYNC.with(|fail| fail.replace(false)) {
                return Err(Error::other("injected index-cut directory sync failure").into());
            }
            sync_writer_directory(root)?;
            slab.published = slab.index_published;
            if slab.offset == slab.published && !slab.needs_truncate {
                // The data barrier already covered the whole slab. Publishing its
                // cursor must not leave the same bytes pending a second data sync.
                slab.dirty = false;
            }
        }
        Ok(())
    }

    pub(super) fn sync(&mut self, root: &Path) -> Result<(), BlockStoreError> {
        if self.needs_directory_sync {
            #[cfg(test)]
            if FAIL_CURSOR_DIRECTORY_SYNC.with(|fail| fail.replace(false)) {
                return Err(Error::other("injected cursor directory sync failure").into());
            }
            sync_writer_directory(root)?;
            self.needs_directory_sync = false;
        }
        if let Some(slab) = self.current.as_mut() {
            if slab.dirty {
                if slab.needs_truncate {
                    slab.file.set_len(slab.offset)?;
                    slab.needs_truncate = false;
                }
                slab.file.sync_data()?;
                // Data precedes the committed cursor so recovery can enforce
                // a lower bound independently of the extent manifest.
                if !crate::served_storage::try_exists(slab_path_of(root, Some(slab.owner), slab.id))? {
                    return Err(
                        Error::new(ErrorKind::NotFound, "active owned slab is missing").into(),
                    );
                }
                publish_cursor(root, slab.owner, slab.id, slab.offset)?;
                sync_writer_directory(root)?;
                slab.published = slab.offset;
                slab.dirty = false;
            }
        }
        // Only successful cursor/root publication resolves the exact outgoing
        // incarnation. Dropping this lease never looks up a possibly reused ID.
        self.pending_retirement.take();
        Ok(())
    }

    /// THE BARRIER'S FIRST HALF, UNDER THE WRITER LOCK: the directory sync and truncation it owes,
    /// then a second handle to the slab and the offset written so far. The data fsync runs on that
    /// handle OUTSIDE the lock, so appends to this writer continue while it does. `None` when the
    /// writer has nothing unsynced.
    pub(super) fn stage_sync(&mut self, root: &Path) -> Result<Option<StagedSync>, BlockStoreError> {
        if self.needs_directory_sync {
            #[cfg(test)]
            if FAIL_CURSOR_DIRECTORY_SYNC.with(|fail| fail.replace(false)) {
                return Err(Error::other("injected cursor directory sync failure").into());
            }
            sync_writer_directory(root)?;
            self.needs_directory_sync = false;
        }
        let Some(slab) = self.current.as_mut() else { return Ok(None) };
        if !slab.dirty {
            return Ok(None);
        }
        if slab.needs_truncate {
            slab.file.set_len(slab.offset)?;
            slab.needs_truncate = false;
        }
        Ok(Some(StagedSync {
            file: slab.file.try_clone()?,
            owner: slab.owner,
            id: slab.id,
            offset: slab.offset,
            cursor: None,
        }))
    }

    /// THE BARRIER'S SECOND HALF, UNDER THE LOCK AGAIN, after `staged.file` was synced outside it.
    /// Data precedes the cursor: the cursor is published at the staged offset, which the fsync
    /// covered, and only when the writer is still on that slab and the cursor moves forward. A writer
    /// that rolled meanwhile takes the whole barrier under the lock, as before. The slab stays dirty
    /// when appends landed after the staged offset.
    pub(super) fn finish_sync(
        &mut self,
        root: &Path,
        staged: Option<StagedSync>,
    ) -> Result<(), BlockStoreError> {
        let Some(staged) = staged else {
            self.pending_retirement.take();
            return Ok(());
        };
        if self.current.as_ref().map(|slab| slab.id) != Some(staged.id) {
            return self.sync(root);
        }
        let slab = self.current.as_mut().expect("the writer is on the staged slab");
        if staged.offset > slab.published {
            if !crate::served_storage::try_exists(slab_path_of(root, Some(slab.owner), slab.id))? {
                return Err(Error::new(ErrorKind::NotFound, "active owned slab is missing").into());
            }
            if let Some(cursor) = staged.cursor {
                cursor.publish(cursor_path(root, slab.owner))?;
            } else {
                publish_cursor(root, slab.owner, slab.id, staged.offset)?;
            }
            sync_writer_directory(root)?;
            slab.published = staged.offset;
        }
        #[cfg(test)]
        let clears_anyway = crate::block_store::append::FINISH_SYNC_CLEARS_DIRTY_FOR_PLANT.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let clears_anyway = false;
        if slab.offset == staged.offset || clears_anyway {
            slab.dirty = false;
        }
        self.pending_retirement.take();
        Ok(())
    }
}

pub(super) enum StagedIndexCut {
    Clean,
    Durable(crate::index_log::DurableSlabCut),
    Sync(StagedSync),
}

/// What a barrier syncs outside the writer lock: a second handle to the writer's slab and the
/// offset written when the handle was taken.
pub(super) struct StagedSync {
    pub(super) file: StorageFile,
    owner: u64,
    id: u64,
    offset: u64,
    cursor: Option<PreparedCursor>,
}

struct PreparedCursor {
    path: Option<PathBuf>,
}

impl PreparedCursor {
    fn publish(mut self, destination: PathBuf) -> std::io::Result<()> {
        if let Some(path) = &self.path {
            crate::served_storage::rename(path, destination)?;
            self.path = None;
        }
        Ok(())
    }
}

impl Drop for PreparedCursor {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = crate::served_storage::remove(path);
        }
    }
}

impl StagedSync {
    pub(super) fn sync_with_cursor(&mut self, root: &Path) -> Result<(), BlockStoreError> {
        // The temporary file is invisible to cursor recovery. The writer lock
        // still protects the monotonic rename in finish_sync.
        let owner = self.owner;
        let id = self.id;
        let offset = self.offset;
        self.cursor = std::thread::scope(|scope| -> std::io::Result<_> {
            let worker = std::thread::Builder::new().name("dump-cursor-sync".into())
                .spawn_scoped(scope, move || prepare_cursor(root, owner, id, offset));
            let data = self.file.sync_data();
            let cursor = match worker {
                Ok(worker) => worker.join()
                    .map_err(|_| Error::other("cursor sync worker stopped unexpectedly"))?,
                Err(_) => Ok(None),
            };
            data?;
            cursor
        })?;
        Ok(())
    }
}

fn prepare_cursor(root: &Path, owner: u64, id: u64, offset: u64) -> std::io::Result<Option<PreparedCursor>> {
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
    let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
    let name = format!("slab_writer_{owner:020}.{}.{sequence}.tmp", std::process::id());
    let path = root.join(name);
    let mut file = match crate::served_storage::create_new(&path) {
        Ok(file) => file,
        // A crashed process may have left this filename behind. The normal
        // cursor publication can still proceed without this optional stage.
        Err(error) if error.kind() == ErrorKind::AlreadyExists => return Ok(None),
        Err(error) => return Err(error),
    };
    let prepared = PreparedCursor { path: Some(path) };
    let result = file.write_all(&cursor_bytes(owner, id, offset)).and_then(|()| file.sync_all());
    drop(file);
    result?;
    Ok(Some(prepared))
}

/// What the open reads of the owned slabs: only their NAMES. Every reservation id, published or
/// staged, fences allocation; every cursor names a shard whose writer waits for that shard's
/// adoption. A malformed name still fails the open. No reservation, cursor or slab is read here.
pub(super) fn scan_owned_names(root: &Path) -> Result<OwnedNames, BlockStoreError> {
    let mut cursors = BTreeSet::new();
    let mut highest = 0;
    if !crate::served_storage::metadata(root).is_ok_and(|metadata| metadata.is_dir()) {
        return Ok(OwnedNames { highest, cursors });
    }
    for entry in crate::served_storage::list(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(stem) = name.strip_prefix("slab_reservation_") {
            let pending = stem.strip_suffix(".writing");
            let id = pending.unwrap_or(stem).parse::<u64>().map_err(|_| invalid_cursor())?;
            if id > MAX_ADDRESSABLE_BLOCK_SLAB_ID {
                return Err(invalid_cursor().into());
            }
            highest = highest.max(id);
        } else if let Some(owner) = name.strip_prefix("slab_writer_") {
            if owner.ends_with(".tmp") {
                continue;
            }
            let owner = owner.parse::<u64>().map_err(|_| invalid_cursor())?;
            if !cursors.insert(owner) {
                return Err(invalid_cursor().into());
            }
        }
    }
    Ok(OwnedNames { highest, cursors })
}

/// The published reservations that name `shard`. A reservation that cannot be read or decoded is
/// the shard's when the slab's own header names the shard, or when the slab's file is in the
/// shard's directory, and then the shard cannot adopt; a damaged reservation that is not the
/// shard's is left to the shard it belongs to.
fn reserved_by(root: &Path, shard: u64) -> Result<Vec<u64>, BlockStoreError> {
    let mut ids = Vec::new();
    for id in owned_format_ids(root)? {
        let named = crate::served_storage::read(reservation_path(root, id))
            .ok()
            .and_then(|bytes| slab_owner(&bytes, id).ok().flatten());
        if let Some(owner) = named {
            if owner == shard {
                ids.push(id);
            }
            continue;
        }
        let mine = match read_header_name(&super::slab_ids::locate_slab_file(root, id), id) {
            HeaderName::Owner(owner) => owner == shard,
            HeaderName::OtherSlab | HeaderName::Unreadable => {
                crate::served_storage::try_exists(slab_path_of(root, Some(shard), id))?
            }
        };
        if mine {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("slab {id}: reservation of shard {shard} cannot be read"),
            )
            .into());
        }
    }
    Ok(ids)
}

/// What a slab file's ownership header says about the file, read when a shard adopts its slabs.
enum HeaderName {
    /// A valid header for this slab, naming its owning shard.
    Owner(u64),
    /// A valid header for a DIFFERENT slab: the file is not this slab.
    OtherSlab,
    /// The file cannot be opened or read, or its header is absent or damaged.
    Unreadable,
}

fn read_header_name(path: &Path, id: u64) -> HeaderName {
    let mut header = [0; OWNED_SLAB_HEADER_LEN];
    if crate::served_storage::open_read(path).and_then(|mut file| file.read_exact(&mut header)).is_err() {
        return HeaderName::Unreadable;
    }
    match slab_owner(&header, id) {
        Ok(Some(owner)) => HeaderName::Owner(owner),
        Ok(None) => HeaderName::Unreadable,
        // `slab_owner` refuses both a damaged header and a header for another slab. Only an
        // intact header (its checksum holds) naming another id is an identity mismatch.
        Err(_) => {
            let stored_id = u64::from_le_bytes(header[8..16].try_into().unwrap());
            let checksum = u32::from_le_bytes(header[24..28].try_into().unwrap());
            if stored_id != id && checksum == crate::checksum::crc32c(&header[..24]) {
                HeaderName::OtherSlab
            } else {
                HeaderName::Unreadable
            }
        }
    }
}

/// What the open read of the owned slabs' names: the highest id any reservation fences, and the
/// shards that have a writer cursor.
pub(super) struct OwnedNames {
    pub(super) highest: u64,
    pub(super) cursors: BTreeSet<u64>,
}

fn adoption_refused(message: String) -> BlockStoreError {
    Error::new(ErrorKind::InvalidData, message).into()
}

/// The slab a writer cursor names.
fn cursor_slab_id(cursor: &[u8]) -> Result<u64, BlockStoreError> {
    let id = cursor.get(8..16).ok_or_else(invalid_cursor)?;
    Ok(u64::from_le_bytes(id.try_into().unwrap()))
}

impl BlockStore {
    /// What a shard's first adoption checks before it changes anything: every slab reserved for
    /// the shard that the store still binds has a file whose header still names the shard, at the
    /// root or in quarantine. Returns those slabs, and which of them the meta the shard brings
    /// does not list and the catalog does not hold: an older checkpoint recorded a reservation
    /// and not a meta row, and the slab file itself is the record of such a slab, so the adoption
    /// builds its row from the file. A slab whose header names another shard refuses the load.
    /// A reservation whose slab is no longer bound is the allocator's mark and needs nothing.
    pub(crate) fn checkpoint_index_slab_cut(&self, shard_id: u64) -> Result<(), BlockStoreError> {
        let Some(writer) = self.owned_directory.existing(shard_id)? else { return Ok(()); };
        let mut writer = self.owned_directory.lock_writer(&writer);
        writer.checkpoint_index_cut(&self.read_view.root)
    }

    pub(super) fn check_shard_reservations(
        &self,
        shard_id: u64,
        rows: &[crate::index_log::SlabCatalogEntry],
    ) -> Result<(Vec<u64>, Vec<u64>), BlockStoreError> {
        let root = self.read_view.root.clone();
        let reserved = reserved_by(&root, shard_id)?;
        let mut bound = Vec::new();
        let mut unlisted = Vec::new();
        let mut headers = Vec::new();
        {
            let inner = self.catalog();
            for id in reserved {
                let Some(binding) = inner.namespace.current.get(&id) else { continue };
                match binding {
                    durable_namespace::Binding::Quarantine { name, .. } => {
                        headers.push((id, delayed_destroy_dir(&root).join(name)));
                    }
                    durable_namespace::Binding::Root { .. } => {
                        headers.push((id, slab_path_of(&root, Some(shard_id), id)));
                    }
                    _ => {}
                }
                let listed = rows.iter().any(|row| {
                    row.block_slab_id == id && row.state != crate::index_log::SlabCatalogState::Purged
                });
                if !listed && !inner.slabs.contains_key(&id) {
                    unlisted.push(id);
                }
                bound.push(id);
            }
        }
        for (id, path) in headers {
            match read_header_name(&path, id) {
                HeaderName::Owner(named) if named == shard_id => {}
                _ => {
                    return Err(adoption_refused(format!(
                        "{}: slab {id} reserved for shard {shard_id} does not name it at {}",
                        invalid_cursor(),
                        path.display()
                    )))
                }
            }
        }
        Ok((bound, unlisted))
    }

    /// The rest of a shard's first adoption, once its rows are in the catalog: every reserved
    /// slab's row names the shard; the shard's writer slab and its active rows are read and
    /// verified, so their sizes, block ranges and damage come from the file and not the meta; and
    /// the writer resumes at its durable cursor. Any failure refuses the adoption and installs no
    /// writer. Returns whether a row changed.
    pub(super) fn recover_shard_writer(
        &self,
        shard_id: u64,
        reserved: &[u64],
        index_durable_offsets: &BTreeMap<u64, u64>,
    ) -> Result<bool, BlockStoreError> {
        let root = self.read_view.root.clone();
        let cursor = match crate::served_storage::read(cursor_path(&root, shard_id)) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        // After a store-level recovery failure every writer stays fenced, so none resumes, its slab
        // is not read for it and no tail is truncated; the rows still come in, so the shard's
        // bytes stay readable.
        let writer_slab = match &cursor {
            Some(bytes) if self.owned_directory.check_admission().is_ok() => Some(cursor_slab_id(bytes)?),
            _ => None,
        };
        if let Some((&newest_bound, _)) = index_durable_offsets.last_key_value() {
            // Allocations for one writer never reuse or decrease the slab ID.
            // A missing or older cursor cannot identify that writer's current slab.
            if writer_slab.is_none_or(|id| id < newest_bound) {
                return Err(invalid_cursor().into());
            }
        }
        let inspect = {
            let inner = self.catalog();
            for id in reserved {
                let Some(row) = inner.slabs.get(id) else { continue };
                if row.state != BlockStoreSlabState::Purged && row.owner_shard_id != Some(shard_id) {
                    return Err(adoption_refused(format!(
                        "{}: slab {id} no longer names its reserving shard {shard_id}",
                        invalid_cursor()
                    )));
                }
            }
            let mut ids = BTreeSet::new();
            for id in inner.slabs.owned_slab_ids(shard_id) {
                let active = inner.slabs.get(&id).is_some_and(|row| row.state == BlockStoreSlabState::Active);
                let rooted = matches!(inner.namespace.current.get(&id), Some(durable_namespace::Binding::Root { .. }));
                if active && rooted {
                    ids.insert(id);
                }
            }
            ids.extend(writer_slab);
            ids
        };
        let inspected = self.inspect_shard_slabs(&root, &inspect)?;
        let changed = !inspected.is_empty();
        {
            let mut inner = self.catalog();
            for (id, file) in &inspected {
                if let Some(mut row) = inner.slabs.get_mut(id) {
                    super::slab_manifest::apply_slab_inspection(&mut row, file);
                }
            }
            // Only the slab the cursor names is being written; a row the meta still lists as
            // active from before a roll settled is sealed, as the shard's writer left it.
            for id in inspect.iter().filter(|id| Some(**id) != writer_slab) {
                if let Some(mut row) = inner.slabs.get_mut(id) {
                    if row.state == BlockStoreSlabState::Active {
                        row.state = BlockStoreSlabState::Sealed;
                    }
                }
            }
        }
        let writer = match writer_slab {
            Some(id) => Some(self.recover_cursor(
                shard_id, id, index_durable_offsets.get(&id).copied().unwrap_or(0),
            )?),
            None => None,
        };
        self.owned_directory.install_adopted(shard_id, writer)?;
        if changed {
            self.catalog().persist_slab_manifest_counted()?;
        }
        Ok(changed)
    }

    /// Takes out the rows a refused adoption of `shard_id` added, and forgets what was recorded
    /// for the shard meanwhile, so no later publication writes the shard an emptied meta.
    pub(super) fn withdraw_adopted_rows(&self, shard_id: u64, ids: &BTreeSet<u64>) {
        let owner = self.manifest_publisher.clone();
        let mut publisher = owner.lock().expect("slab manifest publisher poisoned");
        publisher.forget(shard_id);
        let mut retired = Vec::new();
        let mut inner = self.catalog();
        for &id in ids {
            if !inner.slabs.protected(id) {
                inner.slabs.remove_descriptor(id, &mut retired);
            }
        }
        drop(inner);
        drop(publisher);
        drop(retired);
    }

    fn inspect_shard_slabs(
        &self,
        root: &Path,
        ids: &BTreeSet<u64>,
    ) -> Result<Vec<(u64, super::slab_manifest::InspectedSlabFile)>, BlockStoreError> {
        let mut inspected = Vec::with_capacity(ids.len());
        for &id in ids {
            inspected.push((id, super::slab_manifest::inspect_slab_file(root, id, true)?));
        }
        Ok(inspected)
    }

    /// Resumes `shard_id`'s writer on slab `id`, which its cursor names: the slab must be bound at
    /// the root and not already leased, and the file must hold at least the cursor's durable
    /// offset. An incomplete tail past the verified prefix is truncated.
    fn recover_cursor(
        &self, shard_id: u64, id: u64, index_durable_offset: u64,
    ) -> Result<OwnedWriter, BlockStoreError> {
        let inner = self.catalog();
        if !matches!(inner.namespace.current.get(&id), Some(durable_namespace::Binding::Root { .. })) {
            return Err(invalid_cursor().into());
        }
        if inner.slabs.protected(id) {
            return Err(invalid_cursor().into());
        }
        let lease = inner.slabs.writer_lease(id).ok_or_else(invalid_cursor)?;
        drop(inner);
        let writer = OwnedWriter::recover_registered(&self.read_view.root, shard_id, lease, index_durable_offset)?;
        let mut inner = self.catalog();
        let mut slab = inner.slabs.get_mut(&id).ok_or_else(invalid_cursor)?;
        slab.physical_bytes = writer.offset();
        slab.has_corruption = false;
        slab.first_error = None;
        slab.first_error_offset = None;
        slab.state = BlockStoreSlabState::Active;
        drop(slab);
        drop(inner);
        Ok(writer)
    }
}

impl BlockStoreInner {
    pub(super) fn check_owned_recovery(&self) -> Result<(), BlockStoreError> {
        self.owned_directory.check_admission()
    }

    pub(super) fn protects_writer_slab(&self, id: u64) -> bool {
        self.block_slab_id == id || self.slabs.protected(id)
    }

}

impl BlockStore {
    pub(super) fn cleanup_purged_reservations(
        &self,
        ids: &[u64],
        purged_from: &Path,
        tickets: &[super::slab_operations::Ticket],
    ) -> Result<(), BlockStoreError> {
        let authorized = tickets.iter().filter(|ticket| ticket.authorizes(self, ticket.completion().slab()))
            .map(|ticket| ticket.completion().slab()).collect::<BTreeSet<_>>();
        let inner = self.catalog();
        let purged = ids
            .iter()
            .copied()
            .filter(|id| {
                authorized.contains(id)
                    && *id < inner.owned_highest_id
                    && inner.slabs.get(id).is_some_and(|slab| {
                        slab.owner_shard_id.is_some() && slab.state == BlockStoreSlabState::Purged
                    })
            })
            .collect::<Vec<_>>();
        let highest = inner.owned_highest_id;
        let root = inner.root.clone();
        drop(inner);
        if purged.is_empty() {
            return Ok(());
        }
        // Keep one durable reservation as the allocator's high-water mark.
        let mark = match crate::served_storage::read(reservation_path(&root, highest)) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        if slab_owner(&mark, highest)?.is_none() {
            return Err(invalid_cursor().into());
        }
        sync_writer_directory(purged_from)?;
        if purged_from != root.as_path() {
            sync_writer_directory(&root)?;
        }
        for id in purged {
            if crate::served_storage::try_exists(self.slab_file(id))? {
                continue;
            }
            match crate::served_storage::remove(reservation_path(&root, id)) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        sync_writer_directory(&root)?;
        Ok(())
    }
}

#[cfg(test)]
impl BlockStore {
    /// Every shard's owned rows, as each shard's meta records them: what a shard's load hands
    /// back to `adopt_shard_slabs` after a reopen.
    pub(crate) fn shard_metas_for_test(&self) -> Vec<(u64, Vec<crate::index_log::SlabCatalogEntry>)> {
        self.shard_slab_owners()
            .into_keys()
            .map(|shard| (shard, self.shard_slab_catalog(shard)))
            .collect()
    }

    /// Adopts each captured shard meta, as each shard's load would.
    pub(crate) fn adopted_for_test(
        self,
        metas: &[(u64, Vec<crate::index_log::SlabCatalogEntry>)],
    ) -> Self {
        for (shard, meta) in metas {
            self.adopt_shard_slabs(*shard, meta)
                .unwrap_or_else(|error| panic!("shard {shard} adopts its slabs: {error}"));
        }
        self
    }

    /// Drops this store and opens its root again with the same options, then loads every shard
    /// that owned a slab, adopting the rows its meta recorded.
    pub(crate) fn reopen_adopting_for_test(self) -> Self {
        let metas = self.shard_metas_for_test();
        let root = self.read_view.root.clone();
        let options = self.owned_directory.options();
        drop(self);
        BlockStore::with_options(root, options).adopted_for_test(&metas)
    }
}

impl BlockStore {
    pub(crate) fn admits_owned_writers(&self) -> bool {
        self.owned_directory.read().recovery_error.is_none()
    }

    #[cfg(test)]
    pub(crate) fn durable_owned_cursor_for_test(&self, shard_id: u64) -> u64 {
        let path = cursor_path(&self.read_view.root, shard_id);
        durable_cursor_offset(&crate::served_storage::read(path).unwrap()).unwrap()
    }

    #[cfg(test)]
    pub(crate) fn owned_slab_position_for_test(&self, shard_id: u64) -> Option<(u64, u64)> {
        let writer = self.owned_directory.existing(shard_id).ok()??;
        let writer = self.owned_directory.lock_writer(&writer);
        Some((writer.id()?, writer.offset()))
    }

    pub(crate) fn active_block_slab_ids(&self) -> BTreeSet<u64> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        let mut active = inner.slabs.protected_ids();
        active.insert(inner.block_slab_id);
        active
    }

    fn owned_writer(
        &self,
        shard_id: u64,
    ) -> Result<(Arc<OwnedWriterEntry>, BlockStoreOptions), BlockStoreError> {
        self.owned_directory.get_or_insert(shard_id)
    }

    fn roll_owned_writer(
        &self,
        shard_id: u64,
        writer: &mut OwnedWriter,
    ) -> Result<BlockStoreRollReport, BlockStoreError> {
        #[cfg(test)]
        crate::snapshot_probe::note_io_under_guard();
        writer.sync(&self.read_view.root)?;
        writer.checkpoint_index_cut(&self.read_view.root)?;
        self.confirm_owned_cursor_if_pending(writer)?;
        let (id, lease) = {
            let mut inner = self.catalog();
            let highest = inner
                .owned_highest_id
                .max(inner.block_slab_id)
                .max(inner.namespace.highwater.unwrap_or(0))
                .max(inner.slabs.last_key_value().map_or(0, |(id, _)| *id));
            let id = highest
                .checked_add(1)
                .filter(|&id| id <= MAX_ADDRESSABLE_BLOCK_SLAB_ID)
                .ok_or(BlockAddressOutOfRange {
                    block_slab_id: highest.saturating_add(1),
                    offset: 0,
                    block_id: None,
                })?;
            // A SLAB ID IS NEVER HANDED OUT TWICE. Collection leaves a removed slab's cache
            // entries to age out instead of searching for them, which is sound only because no
            // later slab can carry the same id: the new id is above every id this store has
            // issued, including the durable highwater that outlives the removed slab's file.
            assert!(
                id > inner.owned_highest_id
                    && id > inner.block_slab_id
                    && inner.namespace.highwater.map_or(true, |high| id > high),
                "slab id {id} would reuse an id already issued"
            );
            inner.owned_highest_id = id;
            set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Active);
            inner.slabs.get_mut(&id).expect("reserved owned record").owner_shard_id = Some(shard_id);
            (id, inner.slabs.writer_lease(id).expect("reserved owned lease"))
        };
        let mut ticket = self.slab_operation(id)?;
        self.recover_namespace(std::slice::from_ref(&ticket))?;
        let mut plan = self.namespace_plan(id, durable_namespace::Action::Install)?;
        plan.capture_new_reservation(&self.read_view.root, Some(shard_id))?;
        let batch = self.prepare_namespace(vec![plan], std::slice::from_mut(&mut ticket))?;
        let result = writer.roll_registered(&self.read_view.root, shard_id, id, lease.fork(), |header| {
            // The shard's meta names the new slab before its file is written.
            self.record_shard_slabs(shard_id)?;
            drop(batch.write_candidate(self, &ticket, header)?);
            batch.execute(self, &ticket)?;
            durable_namespace::sync_names_for(&self.read_view.root, [Some(shard_id)], true, false)?;
            let file = crate::served_storage::open_read_append(slab_path_of(&self.read_view.root, Some(shard_id), id))?;
            let mut inner = self.catalog();
            set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Active);
            let mut row = inner.slabs.get_mut(&id).expect("new owned slab descriptor");
            row.owner_shard_id = Some(shard_id);
            row.physical_bytes = OWNED_SLAB_HEADER_LEN as u64;
            row.readable_prefix_physical_bytes = OWNED_SLAB_HEADER_LEN as u64;
            drop(row);
            batch.commit(&mut inner, std::slice::from_ref(&ticket))?;
            Ok(file)
        });
        #[cfg(test)]
        if let Some((entered, release)) = writer.after_roll_io.take() {
            entered.send(()).unwrap();
            release.recv_timeout(std::time::Duration::from_secs(10))
                .expect("roll completion requires explicit release");
        }
        // A failed cursor barrier must not acknowledge the published incarnation.
        if result.is_err() {
            ticket.advance(self);
            writer.namespace_confirmation_pending = writer.id() == Some(id);
        }
        let mut inner = self.catalog();
        if writer.id() == Some(id) {
            // The outgoing exact record was sealed before its lease could be
            // released. Do not restamp an ID that GC may already have retired.
            set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Active);
            let mut slab = inner
                .slabs
                .get_mut(&id)
                .expect("registered active owned slab");
            slab.owner_shard_id = Some(shard_id);
            slab.physical_bytes = writer.offset();
            slab.readable_prefix_physical_bytes = writer.offset();
        } else {
            set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Sealed);
        }
        if result.is_ok() { ticket.confirm_namespace(self)?; }
        drop(inner);
        if result.is_ok() { batch.cleanup(self, std::slice::from_ref(&ticket))?; }
        // And records the settled states: the outgoing slab is no longer the active one.
        if result.is_ok() { self.record_shard_slabs(shard_id)?; }
        drop(lease);
        result
    }

    pub(super) fn confirm_owned_cursor_if_pending(
        &self, writer: &mut OwnedWriter,
    ) -> Result<(), BlockStoreError> {
        if !writer.namespace_confirmation_pending { return Ok(()); }
        writer.sync(&self.read_view.root)?;
        let id = writer.id().expect("unconfirmed cursor must have an owned slab");
        let ticket = self.slab_operation(id)?;
        let current = {
            let inner = self.catalog();
            inner.slabs.protected(id)
                && inner.slabs.get(&id).is_some_and(|slab| slab.state == BlockStoreSlabState::Active)
                && !inner.namespace.pending.contains_key(&id)
                && matches!(inner.namespace.current.get(&id), Some(durable_namespace::Binding::Root { .. }))
        };
        if !current {
            return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: id,
                reason: "writer barrier no longer owns the active incarnation" });
        }
        ticket.confirm_namespace(self)?;
        writer.namespace_confirmation_pending = false;
        Ok(())
    }

    /// Seal the current slab for this shard and open its next slab.
    pub fn roll_slab_for_shard(
        &self,
        shard_id: u64,
    ) -> Result<BlockStoreRollReport, BlockStoreError> {
        let (writer, _) = self.owned_writer(shard_id)?;
        let mut writer = self.owned_directory.lock_writer(&writer);
        self.roll_owned_writer(shard_id, &mut writer)
    }

    /// The slab the shard's writer is filling now, or `None` before it has one. Takes the writer's
    /// lock and reads it; opens no file.
    pub(crate) fn writer_slab_for_shard(&self, shard_id: u64) -> Result<Option<u64>, BlockStoreError> {
        let (writer, _) = self.owned_writer(shard_id)?;
        let writer = self.owned_directory.lock_writer(&writer);
        Ok(writer.id())
    }

    /// Prepare the first writer for a data replica before admitting traffic.
    /// An existing writer must not roll merely because its replica restarted.
    pub fn prepare_initial_slab_for_shard(&self, shard_id: u64) -> Result<(), BlockStoreError> {
        self.prepare_next_slab_for_shard(shard_id, u64::MAX).map(|_| ())
    }

    pub(crate) fn prepare_next_slab_for_shard(
        &self,
        shard_id: u64,
        slab_target_bytes: u64,
    ) -> Result<Option<BlockStoreRollReport>, BlockStoreError> {
        let (writer, _) = self.owned_writer(shard_id)?;
        let mut writer = self.owned_directory.lock_writer(&writer);
        if writer.id().is_some() && !slab_is_at_target(writer.offset(), slab_target_bytes) {
            // A failed directory sync can leave a new cursor installed but unconfirmed.
            self.confirm_owned_cursor_if_pending(&mut writer)?;
            return Ok(None);
        }
        self.roll_owned_writer(shard_id, &mut writer).map(Some)
    }

    pub(crate) fn append_block_of_object_for_shard(
        &self,
        shard_id: u64,
        bytes: &[u8],
        object_id: Option<u64>,
        routing_bucket: Option<u32>,
        block_ordinal: u32,
    ) -> Result<ElementEntry, BlockStoreError> {
        let (writer, options) = self.owned_writer(shard_id)?;
        let block_id = u64::from(block_ordinal);
        let split = append_split_on();
        let encode_started = split.then(std::time::Instant::now);
        let record = encode_block_record(bytes, block_id, object_id, routing_bucket, options)?;
        if let Some(started) = encode_started {
            add_append_split(started.elapsed().as_nanos() as u64, 0);
        }
        let write_started = split.then(std::time::Instant::now);
        #[cfg(test)]
        {
            let pause = AFTER_OWNED_RECORD_ENCODE.with(|slot| slot.borrow_mut().take());
            if let Some((entered, release)) = pause {
                entered.send(()).unwrap();
                release.recv_timeout(std::time::Duration::from_secs(10))
                    .expect("encoded record requires explicit writer-admission release");
            }
        }
        let accounting = &writer.accounting;
        let mut writer = self.owned_directory.lock_writer(&writer);
        let address = self.append_encoded_owned_record(
            shard_id,
            &mut writer,
            accounting,
            &record,
            block_id,
            object_id,
        )?;
        drop(writer);
        if let Some(started) = write_started {
            add_append_split(0, started.elapsed().as_nanos() as u64);
        }
        Ok(address)
    }

    pub(crate) fn append_batch_with_block_metadata_for_shard(
        &self,
        shard_id: u64,
        records: Vec<BlockAppendRecord<'_>>,
    ) -> Result<Vec<ElementEntry>, BlockStoreError> {
        let (writer, options) = self.owned_writer(shard_id)?;
        let accounting = &writer.accounting;
        let mut writer = self.owned_directory.lock_writer(&writer);
        let mut addresses = Vec::with_capacity(records.len());
        for record in records {
            addresses.push(self.append_owned_record(shard_id, &mut writer, accounting, options, record)?);
        }
        Ok(addresses)
    }

    /// A compaction round's blocks, each encoded exactly as
    /// [`append_block_of_object_for_shard`](Self::append_block_of_object_for_shard) encodes one and
    /// outside the writer lock as it does, then written under ONE writer lock as one `write` per
    /// stretch between slab rolls instead of one `write` per block. Per record, the roll rule, the
    /// lease publication, the accounting and the durability rule are the single path's; only the
    /// lock and the syscalls are shared. The addresses come back in the order the records went in.
    pub(crate) fn append_blocks_of_objects_for_shard(
        &self,
        shard_id: u64,
        records: &[BlockAppendRecord<'_>],
    ) -> Result<Vec<ElementEntry>, BlockStoreError> {
        let mut addresses = Vec::with_capacity(records.len());
        if records.is_empty() {
            return Ok(addresses);
        }
        let (writer, options) = self.owned_writer(shard_id)?;
        let split = append_split_on();
        let encode_started = split.then(std::time::Instant::now);
        let mut encoded = Vec::with_capacity(records.len());
        for (bytes, object_id, routing_bucket, ordinal) in records {
            let block_id = u64::from(*ordinal);
            let record = encode_block_record(bytes, block_id, *object_id, *routing_bucket, options)?;
            encoded.push((record, block_id, *object_id));
        }
        if let Some(started) = encode_started {
            add_append_split(started.elapsed().as_nanos() as u64, 0);
        }
        let write_started = split.then(std::time::Instant::now);
        let accounting = &writer.accounting;
        let mut writer = self.owned_directory.lock_writer(&writer);
        let target = effective_block_slab_target_bytes();
        let mut start = 0;
        while start < encoded.len() {
            self.confirm_owned_cursor_if_pending(&mut writer)?;
            let first = encoded[start].0.bytes.len() as u64;
            if writer.id().is_none()
                || (writer.offset() > OWNED_SLAB_HEADER_LEN as u64
                    && should_roll_before_append(writer.offset(), first, target))
            {
                self.roll_owned_writer(shard_id, &mut writer)?;
            }
            // The stretch this write carries: the first record, and every following one that would
            // not roll the slab.
            let mut end = start + 1;
            let mut offset = writer.offset() + first;
            while end < encoded.len() {
                let length = encoded[end].0.bytes.len() as u64;
                if should_roll_before_append(offset, length, target) {
                    break;
                }
                offset += length;
                end += 1;
            }
            let parts: Vec<(&[u8], u64, Option<u64>)> = encoded[start..end]
                .iter()
                .map(|(record, block_id, object_id)| (record.bytes.as_slice(), *block_id, *object_id))
                .collect();
            let written = writer.append_many(&self.read_view.root, &parts)?;
            for ((record, block_id, _), address) in encoded[start..end].iter().zip(&written) {
                writer.current.as_ref().expect("appended owned record").lease.publish_append(
                    address.offset() + address.length(), record.logical_len as u64, *block_id,
                );
                let compressed = record.compression == BlockRecordCompression::Zstd;
                accounting.add(1, address.length(), record.logical_len as u64,
                    u64::from(compressed), if compressed { record.logical_len.saturating_sub(record.stored_len) as u64 } else { 0 });
            }
            addresses.extend(written);
            start = end;
        }
        drop(writer);
        if let Some(started) = write_started {
            add_append_split(0, started.elapsed().as_nanos() as u64);
        }
        Ok(addresses)
    }

    fn append_owned_record(
        &self,
        shard_id: u64,
        writer: &mut OwnedWriter,
        accounting: &AppendAccounting,
        options: BlockStoreOptions,
        (bytes, object_id, routing_bucket, ordinal): BlockAppendRecord<'_>,
    ) -> Result<ElementEntry, BlockStoreError> {
        let block_id = u64::from(ordinal);
        let record = encode_block_record(bytes, block_id, object_id, routing_bucket, options)?;
        self.append_encoded_owned_record(shard_id, writer, accounting, &record, block_id, object_id)
    }

    fn append_encoded_owned_record(
        &self,
        shard_id: u64,
        writer: &mut OwnedWriter,
        accounting: &AppendAccounting,
        record: &super::record::EncodedBlockRecord,
        block_id: u64,
        object_id: Option<u64>,
    ) -> Result<ElementEntry, BlockStoreError> {
        self.confirm_owned_cursor_if_pending(writer)?;
        if writer.id().is_none()
            || (writer.offset() > OWNED_SLAB_HEADER_LEN as u64
                && should_roll_before_append(
                    writer.offset(),
                    record.bytes.len() as u64,
                    effective_block_slab_target_bytes(),
                ))
        {
            self.roll_owned_writer(shard_id, writer)?;
        }
        let address = writer.append(&self.read_view.root, &record.bytes, block_id, object_id)?;
        writer.current.as_ref().expect("appended owned record").lease.publish_append(
            writer.offset(), record.logical_len as u64, block_id,
        );
        let compressed = record.compression == BlockRecordCompression::Zstd;
        accounting.add(1, address.length(), record.logical_len as u64,
            u64::from(compressed), if compressed { record.logical_len.saturating_sub(record.stored_len) as u64 } else { 0 });
        Ok(address)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, File};

    #[test]
    fn a_roll_records_the_shards_slabs_before_the_new_slab_file_exists() {
        use std::sync::{Arc, Mutex};
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (sink_seen, sink_root) = (Arc::clone(&seen), root.path().to_path_buf());
        store.set_slab_meta_sink(move |shard, slabs| {
            let ids: Vec<u64> = slabs.iter().map(|slab| slab.block_slab_id).collect();
            let newest = *ids.iter().max().expect("a roll records at least the new slab");
            let on_disk = slab_path_of(&sink_root, Some(shard), newest).exists();
            sink_seen.lock().unwrap().push((shard, ids, on_disk));
            Ok(())
        });
        let first = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        let second = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        let seen = seen.lock().unwrap().clone();
        assert!(seen.iter().all(|(shard, _, _)| *shard == 7), "{seen:?}");
        let before = seen
            .iter()
            .find(|(_, ids, _)| ids.contains(&second))
            .expect("the second slab was recorded");
        assert!(!before.2, "the new slab is recorded before its file is written: {seen:?}");
        assert!(before.1.contains(&first), "the record lists the shard's earlier slab too: {seen:?}");
        assert!(seen.last().unwrap().2, "the settled record names a slab whose file exists: {seen:?}");
    }

    #[test]
    fn a_fresh_store_rolls_a_shards_first_slab_into_a_new_shard_directory() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        assert!(!crate::block_store::paths::shard_dir(root.path(), 7).exists());
        let id = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        assert!(crate::block_store::paths::shard_dir(root.path(), 7).is_dir(), "the roll created the shard's directory");
        assert!(slab_path_of(root.path(), Some(7), id).is_file(), "the new slab file is in it");
        let second = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        assert!(slab_path_of(root.path(), Some(7), second).is_file());
    }

    #[test]
    fn a_collected_owned_slab_is_recorded_in_its_shards_meta_across_a_reopen() {
        let root = tempfile::tempdir().unwrap();
        let logs = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let log = crate::index_log::LocalIndexLogStore::new(logs.path());
        let sink = log.clone();
        store.set_slab_meta_sink(move |shard, slabs| {
            sink.set_slabs(shard, slabs).map(|_| ()).map_err(|error| format!("{error:?}"))
        });
        let old = store
            .append_block_of_object_for_shard(7, b"retire", None, None, 0)
            .unwrap()
            .block_slab_id();
        store.roll_slab_for_shard(7).unwrap();
        let removal = store.gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, []).unwrap();
        assert!(removal.delayed_destroy_block_slab_ids.contains(&old));
        drop(store);
        drop(log);

        let reopened = crate::index_log::LocalIndexLogStore::new(logs.path());
        let meta = reopened.latest_slab_catalog(7).unwrap().expect("shard 7 has a slab record");
        assert!(
            meta.slabs.iter().any(|slab| slab.block_slab_id == old
                && slab.state == crate::index_log::SlabCatalogState::DelayedDestroy),
            "the collection's state change is in the shard's meta: {meta:?}"
        );
    }

    #[test]
    fn a_shards_meta_lists_its_own_and_unowned_slabs_and_no_other_shards() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let mine = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        let other_shards = store.roll_slab_for_shard(8).unwrap().new_block_slab_id;
        let listed = store.shard_meta_slab_catalog(7, 3);
        assert!(listed.iter().any(|slab| slab.block_slab_id == mine && slab.owner_shard_id == Some(7)));
        assert!(listed.iter().all(|slab| slab.block_slab_id != other_shards), "{listed:?}");
        assert!(listed.iter().all(|slab| slab.owner_shard_id.is_none() || slab.owner_shard_id == Some(7)));
        assert!(listed.iter().all(|slab| slab.version == 3));
    }

    #[test]
    fn a_shard_adopts_the_slabs_its_meta_names_and_refuses_another_shards() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.append(b"shared").unwrap();
        let mine = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        let other_shards = store.roll_slab_for_shard(8).unwrap().new_block_slab_id;
        let mut listed = store.shard_meta_slab_catalog(7, 3);
        let unowned = listed
            .iter()
            .find(|slab| slab.owner_shard_id.is_none())
            .map(|slab| slab.block_slab_id)
            .expect("the shared writer's slab has no owner");
        for slab in listed.iter_mut().filter(|slab| slab.block_slab_id == unowned) {
            slab.owner_shard_id = Some(7);
        }
        assert!(store.adopt_shard_slabs(7, &listed).unwrap(), "naming an owner changes the row");
        let owners = store.slab_descriptors();
        let owner_of = |id: u64| owners.iter().find(|slab| slab.block_slab_id == id).unwrap().owner_shard_id;
        assert_eq!(owner_of(unowned), Some(7));
        assert_eq!(owner_of(mine), Some(7));
        assert_eq!(owner_of(other_shards), Some(8));
        let mut gone = store.shard_meta_slab_catalog(8, 3);
        gone.retain(|slab| slab.block_slab_id == other_shards);
        gone[0].block_slab_id = other_shards + 1_000;
        assert!(!store.adopt_shard_slabs(7, &gone).unwrap(), "a row the meta names as another shard's is skipped");
        assert!(store.slab_descriptors().iter().all(|slab| slab.block_slab_id != other_shards + 1_000));

        let mut claimed = store.shard_meta_slab_catalog(8, 3);
        let before = store.slab_descriptors();
        for slab in claimed.iter_mut() {
            slab.owner_shard_id = Some(9);
        }
        assert!(store.adopt_shard_slabs(9, &claimed).is_err(), "shard 8's slab is not shard 9's");
        assert_eq!(store.slab_descriptors(), before, "a refused adoption changes nothing");
    }

    #[test]
    fn a_collector_keeps_a_bound_slab_that_has_no_catalog_row() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let unadopted = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        let collectable = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        store.roll_slab_for_shard(7).unwrap();
        let mut retired = Vec::new();
        store.catalog().slabs.remove_descriptor(unadopted, &mut retired);
        drop(retired);
        let path = slab_path_of(root.path(), Some(7), unadopted);
        assert!(path.is_file());

        let report = store.gc_slabs_before_with_live_refs(u64::MAX, []).unwrap();
        assert!(report.removed_block_slab_ids.contains(&collectable),
            "the collector ran and took the sealed slab that has a row: {report:?}");
        assert!(!report.removed_block_slab_ids.contains(&unadopted), "{report:?}");
        assert!(report.retained_block_slab_ids.contains(&unadopted), "{report:?}");
        assert!(path.is_file(), "the slab of a shard that has not adopted it stays on disk");
        assert!(store.catalog().namespace.binds_root(unadopted), "and stays bound");
    }

    #[test]
    fn a_roll_whose_slab_record_fails_writes_no_new_slab() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.set_slab_meta_sink(|_, _| Err("index log refused".into()));
        assert!(store.roll_slab_for_shard(7).is_err());
        let mut segments = Vec::new();
        let mut pending = vec![root.path().to_path_buf()];
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else if path.extension().is_some_and(|ext| ext == "seg") {
                    segments.push(path);
                }
            }
        }
        assert!(segments.is_empty(), "no slab file without its record: {segments:?}");
    }

    #[test]
    fn rejected_single_record_does_not_acquire_the_owner_writer() {
        use std::sync::atomic::Ordering;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let seed = append_served(&store, 7, b"seed");
        let before = store.owned_slab_position_for_test(7);
        let acquisitions = store.owned_directory.writer_locks.load(Ordering::Relaxed);
        assert!(store.append_block_of_object_for_shard(
            7, b"rejected", None, None, u32::from(u16::MAX) + 1,
        ).is_err());
        assert_eq!(store.owned_directory.writer_locks.load(Ordering::Relaxed), acquisitions);
        assert_eq!(store.owned_slab_position_for_test(7), before);
        assert_eq!(store.stats().writes, 1);
        assert_eq!(store.read(&seed).unwrap(), b"seed");
    }

    #[test]
    fn encoded_single_record_waits_outside_the_owner_writer() {
        use std::sync::mpsc;
        use std::time::Duration;
        struct Release(Option<mpsc::Sender<()>>);
        impl Drop for Release {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() { let _ = sender.send(()); }
            }
        }
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::with_options(root.path(), BlockStoreOptions {
            compression_enabled: true, ..BlockStoreOptions::default()
        });
        let seed = append_served(&store, 7, b"seed");
        let payload = vec![b'x'; 64 << 10];
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (first_tx, first_rx) = mpsc::channel();
        let (peer_tx, peer_rx) = mpsc::channel();
        let result = std::thread::scope(|scope| {
            let release = Release(Some(release_tx));
            let source = &store;
            let bytes = &payload;
            let first = scope.spawn(move || {
                AFTER_OWNED_RECORD_ENCODE.with(|slot| {
                    *slot.borrow_mut() = Some((entered_tx, release_rx));
                });
                first_tx.send(append_served(source, 7, bytes)).unwrap();
            });
            let reached = entered_rx.recv_timeout(Duration::from_secs(5));
            let peer = scope.spawn(move || {
                let address = append_served(source, 7, b"same owner progresses");
                peer_tx.send(address).unwrap();
            });
            let progressed = peer_rx.recv_timeout(Duration::from_secs(5));
            let first_still_parked = matches!(first_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
            drop(release);
            first.join().unwrap();
            peer.join().unwrap();
            (reached, progressed, first_still_parked, first_rx.recv().unwrap())
        });
        result.0.unwrap();
        let peer = result.1.expect("same owner writer must be free after encoding and before admission");
        assert!(result.2, "progress must precede explicit release of the first append");
        assert_eq!(store.read(&seed).unwrap(), b"seed");
        assert_eq!(store.read(&peer).unwrap(), b"same owner progresses");
        assert_eq!(store.read(&result.3).unwrap(), payload);
        assert_eq!(store.stats().writes, 3);
        store.sync_durable().unwrap();
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&peer).unwrap(), b"same owner progresses");
        assert_eq!(reopened.read(&result.3).unwrap(), payload);
    }

    #[test]
    fn stream_report_and_catalog_progress_while_append_accounting_sampler_waits() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        append_served(&store, 7, b"seed A");
        append_served(&store, 42, b"seed B");
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let (attempt_tx, attempt_rx) = mpsc::channel();
        let outcome = std::thread::scope(|scope| {
            let held = entry.accounting.park_for_test(attempt_tx);
            let source = &store;
            let sampler = scope.spawn(move || source.stats());
            let attempted = attempt_rx.recv_timeout(Duration::from_secs(5));
            let before = source.accounting_entry_visits_for_test();
            let (report_tx, report_rx) = mpsc::channel();
            let reporter = scope.spawn(move || report_tx.send(source.stream_backed_slab_runtime_report()).unwrap());
            let reported = report_rx.recv_timeout(Duration::from_secs(5));
            let after_report = source.accounting_entry_visits_for_test();
            let catalog_available = source.inner.inner.try_lock().is_ok();
            let (peer_tx, peer_rx) = mpsc::channel();
            let peer = scope.spawn(move || peer_tx.send(append_served(source, 42, b"peer")).unwrap());
            let progressed = peer_rx.recv_timeout(Duration::from_secs(5));
            drop(held);
            let sampled = sampler.join().unwrap();
            reporter.join().unwrap(); peer.join().unwrap();
            (attempted, reported, after_report - before, catalog_available, progressed, sampled)
        });
        outcome.0.unwrap(); outcome.1.unwrap().unwrap(); outcome.4.unwrap();
        assert_eq!(outcome.2, 0, "stream report must not enumerate owner append counters");
        assert!(outcome.3);
        assert_eq!(outcome.5.writes, 3);
    }

    #[test]
    fn owner_coherent_sample_releases_each_owner_and_keeps_its_first_baseline() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::with_options(root.path(), BlockStoreOptions {
            compression_enabled: false, ..BlockStoreOptions::default()
        });
        let first = append_served(&store, 7, b"seed");
        let second = append_served(&store, 42, b"seed");
        let before = store.stats();
        store.mark_write_window_at_compaction(before.bytes_written);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *store.owned_directory.after_owner_accounting_copy.lock().unwrap() = Some((entered_tx, release_rx));
        let outcome = std::thread::scope(|scope| {
            let source = &store;
            let sampler = scope.spawn(move || source.stats());
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let (tx, rx) = mpsc::channel();
            let updates = scope.spawn(move || {
                let a = append_served(source, 7, b"later A");
                let b = append_served(source, 42, b"much longer later B");
                let cold = append_served(source, 99, b"cold");
                let latest = source.stats();
                source.mark_write_window_at_compaction(latest.bytes_written);
                tx.send((a, b, cold, latest)).unwrap();
            });
            let progressed = rx.recv_timeout(Duration::from_secs(5));
            let _ = release_tx.send(());
            let sampled = sampler.join().unwrap();
            updates.join().unwrap();
            (entered, progressed, sampled)
        });
        outcome.0.unwrap();
        let (new_a, new_b, cold, latest) = outcome.1.expect("no owner, legacy or directory guard may span the pause");
        let sample = outcome.2;
        assert_ne!(new_a.length(), new_b.length());
        assert_eq!(sample.writes, 3);
        assert_eq!(sample.bytes_written, first.length() + second.length() + new_b.length());
        assert_eq!(sample.logical_bytes_written, 8 + b"much longer later B".len() as u64);
        assert_eq!(sample.bytes_written_at_last_compaction, before.bytes_written);
        assert_eq!(sample.bytes_written.saturating_sub(sample.bytes_written_at_last_compaction), new_b.length());
        assert_eq!(latest.writes, 5);
        let next = store.stats();
        assert_eq!(next.writes, 5);
        assert_eq!(next.bytes_written, latest.bytes_written);
        assert_eq!(next.bytes_written_at_last_compaction, latest.bytes_written);
        assert_eq!(store.read(&cold).unwrap(), b"cold");
    }

    #[test]
    fn saturating_owner_legacy_single_batch_and_aggregate_accept_both_near_max_orders() {
        for batch_first in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            let (entry, _) = store.owned_writer(7).unwrap();
            entry.accounting.add(u64::MAX - 3, u64::MAX - 5, u64::MAX - 7, u64::MAX - 9, u64::MAX - 11);
            if batch_first {
                store.write_accounting.add_batch(4, 6, 8, 10, 12);
                entry.accounting.add(2, 2, 2, 2, 2);
            } else {
                entry.accounting.add(2, 2, 2, 2, 2);
                store.write_accounting.add_batch(4, 6, 8, 10, 12);
            }
            let total = store.stats();
            assert_eq!((total.writes, total.bytes_written, total.logical_bytes_written,
                total.compressed_records_written, total.compression_bytes_saved),
                (u64::MAX, u64::MAX, u64::MAX, u64::MAX, u64::MAX));
            // Exercise local single-add saturation as well as aggregate saturation.
            entry.accounting.add(u64::MAX, u64::MAX, u64::MAX, u64::MAX, u64::MAX);
            store.write_accounting.add(u64::MAX, u64::MAX, u64::MAX, u64::MAX, u64::MAX);
            store.write_accounting.add(2, 2, 2, 2, 2);
            store.mark_write_window_at_compaction(u64::MAX - 1);
            store.mark_write_window_at_compaction(3);
            let repeated = store.stats();
            assert_eq!((repeated.writes, repeated.bytes_written, repeated.logical_bytes_written,
                repeated.compressed_records_written, repeated.compression_bytes_saved),
                (u64::MAX, u64::MAX, u64::MAX, u64::MAX, u64::MAX));
            assert_eq!(repeated.bytes_written_at_last_compaction, 3);
        }
    }

    #[test]
    fn ordinary_legacy_and_owned_transactions_keep_exact_units_and_baseline_inputs() {
        let left_root = tempfile::tempdir().unwrap();
        let right_root = tempfile::tempdir().unwrap();
        let options = BlockStoreOptions {
            compression_enabled: true, compression_min_bytes: 1, ..BlockStoreOptions::default()
        };
        let legacy = BlockStore::with_options(left_root.path(), options);
        let mixed = BlockStore::with_options(right_root.path(), options);
        let payload = vec![b'x'; 4096];
        legacy.append(b"seed").unwrap();
        legacy.append(&payload).unwrap();
        legacy.append(b"c").unwrap();
        mixed.append(b"seed").unwrap();
        append_served(&mixed, 7, &payload);
        append_served(&mixed, 42, b"c");
        let before_left = legacy.stats().bytes_written;
        let before_right = mixed.stats().bytes_written;
        assert_eq!(before_left, before_right);
        for store in [&legacy, &mixed] {
            store.append_batch_with_block_metadata(vec![
                (b"d".as_slice(), None, None, 0), (b"ee".as_slice(), None, None, 0),
            ]).unwrap();
            store.mark_write_window_at_compaction(before_left);
        }
        let left = legacy.stats();
        let right = mixed.clone().stats();
        assert_eq!(left.writes, 5);
        assert_eq!(left.logical_bytes_written, 4104);
        assert_eq!((right.writes, right.bytes_written, right.logical_bytes_written,
            right.compressed_records_written, right.compression_bytes_saved, right.bytes_written_at_last_compaction),
            (left.writes, left.bytes_written, left.logical_bytes_written,
            left.compressed_records_written, left.compression_bytes_saved, before_left));
    }

    #[test]
    fn owner_coherent_sampling_visits_each_captured_entry_once_per_call() {
        use std::sync::atomic::Ordering;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        for owner in 1..=8 { append_served(&store, owner, b"counted"); }
        let before = store.owned_directory.accounting_entry_visits.load(Ordering::Relaxed);
        for _ in 0..8 { assert_eq!(store.stats().writes, 8); }
        let after = store.owned_directory.accounting_entry_visits.load(Ordering::Relaxed);
        assert_eq!(after - before, 64, "eight calls each visit eight known entries; not constant aggregate cost");
    }

    #[test]
    fn accounting_sample_and_peer_append_finish_while_an_owner_is_parked_after_file_write() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::with_options(root.path(), BlockStoreOptions {
            compression_enabled: false, ..BlockStoreOptions::default()
        });
        let a = append_deferred(&store, 7, b"seed");
        let b = append_deferred(&store, 42, b"seed");
        assert_warm_append_fits(&store, 7, b"paused write");
        assert_warm_append_fits(&store, 42, b"peer");
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        entry.lock().unwrap().after_complete_write = Some((entered_tx, release_rx));
        let outcome = std::thread::scope(|scope| {
            let source = &store;
            let first = scope.spawn(move || append_served(source, 7, b"paused write"));
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let (tx, rx) = mpsc::channel();
            let peer = scope.spawn(move || {
                let address = append_served(source, 42, b"peer");
                tx.send((source.stats(), address)).unwrap();
            });
            let sampled = rx.recv_timeout(Duration::from_secs(5));
            let _ = release_tx.send(());
            let first_address = first.join().unwrap();
            peer.join().unwrap();
            (entered, sampled, first_address)
        });
        outcome.0.unwrap();
        let (stats, peer) = outcome.1.expect("sampling and peer must not wait for writer/file pause");
        assert_eq!(stats.writes, 3);
        assert_eq!(stats.logical_bytes_written, 12);
        assert_eq!(stats.bytes_written, a.length() + b.length() + peer.length());
        assert_eq!(store.stats().writes, 4);
        assert_eq!(store.read(&outcome.2).unwrap(), b"paused write");
        assert_eq!(store.read(&peer).unwrap(), b"peer");
    }

    #[test]
    fn accounting_sample_cannot_observe_half_an_owner_tuple_and_peer_can_progress() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let options = BlockStoreOptions {
            compression_enabled: true, compression_min_bytes: 1, ..BlockStoreOptions::default()
        };
        let store = BlockStore::with_options(root.path(), options);
        append_deferred(&store, 7, b"seed");
        append_deferred(&store, 42, b"seed");
        let before = store.stats();
        let payload = vec![b't'; 4096];
        let bytes = payload.as_slice();
        let encoded = encode_block_record(bytes, 0, None, None, options).unwrap();
        assert_eq!(encoded.compression, BlockRecordCompression::Zstd);
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let (attempt_tx, attempt_rx) = mpsc::channel();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        entry.accounting.pause_first_field_for_test(attempt_tx, entered_tx, release_rx);
        let outcome = std::thread::scope(|scope| {
            let source = &store;
            let writer = scope.spawn(move || append_served(source, 7, bytes));
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let writer_attempt = attempt_rx.recv_timeout(Duration::from_secs(5));
            let (sample_tx, sample_rx) = mpsc::channel();
            let sample = scope.spawn(move || {
                sample_tx.send(source.stats()).unwrap();
            });
            let sample_attempt = attempt_rx.recv_timeout(Duration::from_secs(5));
            let incomplete = matches!(sample_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
            let catalog_available = source.inner.inner.try_lock().is_ok();
            let (peer_tx, peer_rx) = mpsc::channel();
            let peer = scope.spawn(move || peer_tx.send(append_served(source, 42, b"peer")).unwrap());
            let progressed = peer_rx.recv_timeout(Duration::from_secs(5));
            let _ = release_tx.send(());
            writer.join().unwrap(); sample.join().unwrap(); peer.join().unwrap();
            (entered, writer_attempt, sample_attempt, incomplete, progressed, sample_rx.recv().unwrap(), catalog_available)
        });
        outcome.0.unwrap(); outcome.1.unwrap(); outcome.2.unwrap();
        let peer = outcome.4.unwrap();
        assert!(outcome.3);
        assert!(outcome.6, "actual catalog try_lock succeeds while sampling waits on owner accounting");
        assert_eq!(outcome.5.writes, 4);
        assert_eq!(outcome.5.logical_bytes_written, 4108);
        assert_eq!(outcome.5.bytes_written, before.bytes_written + encoded.bytes.len() as u64 + peer.length());
        assert_eq!(outcome.5.compressed_records_written, before.compressed_records_written + 1);
        assert_eq!(outcome.5.compression_bytes_saved,
            before.compression_bytes_saved + encoded.logical_len.saturating_sub(encoded.stored_len) as u64);
    }

    #[test]
    fn owner_coherent_membership_defers_cold_owner_without_losing_lifetime_history() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        append_deferred(&store, 7, b"seed");
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *store.owned_directory.after_accounting_snapshot.lock().unwrap() = Some((entered_tx, release_rx));
        let outcome = std::thread::scope(|scope| {
            let source = &store;
            let sampler = scope.spawn(move || source.stats());
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let (cold_tx, cold_rx) = mpsc::channel();
            let cold_worker = scope.spawn(move || cold_tx.send(append_served(source, 99, b"cold")).unwrap());
            let cold = cold_rx.recv_timeout(Duration::from_secs(5));
            let _ = release_tx.send(());
            cold_worker.join().unwrap();
            (entered, sampler.join().unwrap(), cold)
        });
        outcome.0.unwrap();
        let cold = outcome.2.unwrap();
        assert_eq!(outcome.1.writes, 1);
        assert_eq!(outcome.1.logical_bytes_written, 4);
        assert_eq!(store.stats().writes, 2, "the next sample includes the registered cold owner");
        store.roll_slab_for_shard(7).unwrap();
        append_deferred(&store, 7, b"history");
        store.sync_durable().unwrap();
        let clone = store.clone();
        let expected = clone.stats();
        store.mark_write_window_at_compaction(outcome.1.bytes_written);
        store.owned_directory.write().recovery_error = Some("test admission fence".into());
        assert!(store.owned_writer(99).is_err());
        let fenced = clone.stats();
        assert_eq!(fenced.writes, 3);
        assert_eq!(fenced.bytes_written, expected.bytes_written);
        assert_eq!(fenced.bytes_written_at_last_compaction, outcome.1.bytes_written);
        assert_eq!(clone.read(&cold).unwrap(), b"cold");
        drop(clone);
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.stats().writes, 0, "a new store lifetime does not inherit old append totals");
        assert_eq!(reopened.read(&cold).unwrap(), b"cold");
    }

    fn append_served(store: &BlockStore, owner: u64, bytes: &[u8]) -> ElementEntry {
        store.append_block_of_object_for_shard(owner, bytes, None, None, 0).unwrap()
    }

    fn append_deferred(store: &BlockStore, owner: u64, bytes: &[u8]) -> ElementEntry {
        let (entry, options) = store.owned_writer(owner).unwrap();
        let mut writer = entry.lock().unwrap();
        store.append_owned_record(owner, &mut writer, &entry.accounting, options, (bytes, None, None, 0)).unwrap()
    }

    /// A row for owned slab `id` built from its file, as a shard's adoption inspects it.
    fn inspected_owned_row(root: &Path, owner: u64, id: u64) -> BlockStoreSlabDescriptor {
        let file = crate::block_store::slab_manifest::inspect_slab_file(root, id, true).unwrap();
        let mut row = BlockStoreSlabDescriptor {
            stored_slab_id: id, block_slab_id: id, owner_shard_id: Some(owner),
            state: BlockStoreSlabState::Active, physical_bytes: 0, logical_bytes: 0,
            created_unix_ms: None, updated_unix_ms: None, first_block_id: None, last_block_id: None,
            readable_prefix_physical_bytes: 0, verified_source_mtime_unix_ms: None,
            has_corruption: false, first_error_offset: None, first_error: None,
        };
        crate::block_store::slab_manifest::apply_slab_inspection(&mut row, &file);
        row
    }

    fn assert_warm_append_fits(store: &BlockStore, owner: u64, bytes: &[u8]) {
        let (writer, options) = store.owned_writer(owner).unwrap();
        let writer = writer.lock().unwrap();
        assert!(writer.id().is_some());
        let encoded = encode_block_record(bytes, 4, Some(17), Some(3), options).unwrap();
        assert!(!should_roll_before_append(writer.offset(), encoded.bytes.len() as u64,
            effective_block_slab_target_bytes()), "fixture must exercise a real warm no-roll append");
    }

    #[test]
    fn maintenance_active_api_does_not_walk_sealed_catalog_history() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let left = append_deferred(&store, 7, b"left active");
        let right = append_deferred(&store, 42, b"right active");
        let (before, legacy) = {
            let mut inner = store.inner.lock().unwrap();
            for id in 100_000..108_192 {
                set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Sealed);
            }
            (inner.slabs.enumeration_counters(), inner.block_slab_id)
        };
        let active = store.active_block_slab_ids();
        let after = store.inner.lock().unwrap().slabs.enumeration_counters();
        assert_eq!(active, BTreeSet::from([legacy, left.block_slab_id(), right.block_slab_id()]));
        assert_eq!((after.0 - before.0, after.1 - before.1), (2, 0));
    }

    #[test]
    fn legacy_accounting_pause_does_not_block_owned_appends_or_catalog_records() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::with_options(root.path(), BlockStoreOptions {
            compression_enabled: false, ..BlockStoreOptions::default()
        });
        let a = append_deferred(&store, 7, b"seed");
        let b = append_deferred(&store, 42, b"seed");
        assert_warm_append_fits(&store, 7, b"accounting wait");
        assert_warm_append_fits(&store, 42, b"accounting wait");
        let outcome = std::thread::scope(|scope| {
            let (attempt_tx, _attempt_rx) = mpsc::channel();
            let held = store.write_accounting.park_for_test(attempt_tx);
            let (done_tx, done_rx) = mpsc::channel();
            let source = &store;
            let first_tx = done_tx.clone();
            let first = scope.spawn(move || first_tx.send(append_deferred(source, 7, b"accounting wait")).unwrap());
            let second = scope.spawn(move || done_tx.send(append_deferred(source, 42, b"accounting wait")).unwrap());
            let first_done = done_rx.recv_timeout(Duration::from_secs(5));
            let second_done = done_rx.recv_timeout(Duration::from_secs(5));
            let (probe_tx, probe_rx) = mpsc::channel();
            let probe = scope.spawn(move || {
                let mut catalog = source.inner.lock().unwrap();
                let mut left = catalog.slabs.get_mut(&a.block_slab_id()).unwrap();
                let left_bytes = left.logical_bytes;
                left.updated_unix_ms = Some(now_unix_ms());
                drop(left);
                let right_bytes = catalog.slabs.get(&b.block_slab_id()).unwrap().logical_bytes;
                probe_tx.send((left_bytes, right_bytes)).unwrap();
            });
            let accessible = probe_rx.recv_timeout(Duration::from_secs(5));
            drop(held);
            first.join().unwrap(); second.join().unwrap(); probe.join().unwrap();
            (first_done, second_done, accessible)
        });
        let addresses = [outcome.0.unwrap(), outcome.1.unwrap()];
        let expected_logical_bytes = (b"seed".len() + b"accounting wait".len()) as u64;
        assert_eq!(outcome.2.unwrap(), (expected_logical_bytes, expected_logical_bytes));
        assert_eq!(store.stats().writes, 4);
        store.sync_durable().unwrap();
        for address in &addresses { assert_eq!(store.read(address).unwrap(), b"accounting wait"); }
        let reopened = store.reopen_adopting_for_test();
        for address in &addresses { assert_eq!(reopened.read(address).unwrap(), b"accounting wait"); }
    }

    #[test]
    fn canonical_owned_append_finishes_with_catalog_parked_and_publishes_exact_stats() {
        use std::sync::{atomic::Ordering, mpsc};
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::with_options(root.path(), BlockStoreOptions {
            compression_enabled: false, ..BlockStoreOptions::default()
        });
        let first = append_deferred(&store, 7, b"first canonical bytes");
        store.sync_durable().unwrap();
        assert_warm_append_fits(&store, 7, b"second canonical bytes");
        let before = store.stats();
        let outcome = std::thread::scope(|scope| {
            let held = store.inner.lock().unwrap();
            let (entered_tx, entered_rx) = mpsc::channel();
            let (control_tx, control_rx) = mpsc::channel();
            *store.inner.next_lock_attempt.lock().unwrap() = Some(entered_tx);
            let store_ref = &store;
            let control = scope.spawn(move || control_tx.send(store_ref.stats()).unwrap());
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let attempts = store.inner.lock_attempts.load(Ordering::Relaxed);
            let index_attempts = held.slabs.active_index_lock_attempts();
            let (tx, rx) = mpsc::channel();
            let append = scope.spawn(move || {
                tx.send(store_ref.append_block_of_object_for_shard(7,
                    b"second canonical bytes", Some(17), Some(3), 4)).unwrap();
            });
            let result = rx.recv_timeout(Duration::from_secs(5));
            let catalog_attempts = store.inner.lock_attempts.load(Ordering::Relaxed) - attempts;
            let descriptor = held.slabs.get(&first.block_slab_id()).unwrap().clone();
            let still_parked = matches!(control_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
            let index_delta = held.slabs.active_index_lock_attempts() - index_attempts;
            drop(held);
            let mut totals = BlockStoreStats::default();
            store.write_accounting.merge_into(&mut totals);
            append.join().unwrap();
            control.join().unwrap();
            (entered, result, catalog_attempts, descriptor, totals, still_parked, index_delta)
        });
        outcome.0.unwrap();
        let second = outcome.1.unwrap().unwrap();
        assert_eq!(outcome.2, 0, "measured catalog-lock attempts in the actual append actor");
        assert!(outcome.5, "real catalog consumer must await explicit release");
        assert_eq!(outcome.6, 0, "actual warm append takes no active-index lock");
        assert_eq!(outcome.3.physical_bytes, second.offset() + second.length());
        assert_eq!(outcome.3.logical_bytes, (b"first canonical bytes".len() + b"second canonical bytes".len()) as u64);
        assert_eq!(outcome.4.writes, before.writes + 1);
        assert_eq!(outcome.4.bytes_written, before.bytes_written + second.length());
        assert_eq!(store.stats().bytes_written, outcome.4.bytes_written);
        store.sync_durable().unwrap();
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"first canonical bytes");
        assert_eq!(reopened.read(&second).unwrap(), b"second canonical bytes");
    }

    #[test]
    fn active_physical_lease_refuses_same_id_import_and_gc_during_append() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = append_deferred(&store, 7, b"leased first");
        let peer = append_deferred(&store, 42, b"peer first");
        assert_warm_append_fits(&store, 7, b"leased second");
        let writer = store.owned_directory.existing(7).unwrap().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        writer.lock().unwrap().after_complete_write = Some((entered_tx, release_rx));
        let outcome = std::thread::scope(|scope| {
            let store_ref = &store;
            let worker = scope.spawn(move || store_ref.append_block_of_object_for_shard(7,
                b"leased second", None, None, 1));
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let bytes = fs::read(slab_path_of(root.path(), Some(7), first.block_slab_id()));
            let import = bytes.as_ref().map(|bytes| store.install_slab_with_format(
                first.block_slab_id(), bytes, Some(Some(7)), None, false));
            let gc = store.gc_slabs_before_with_live_refs(u64::MAX, []);
            let peer_progress = store.append_block_of_object_for_shard(42, b"peer progresses", None, None, 1);
            let released = release_tx.send(());
            let result = worker.join().unwrap();
            (entered, import.map_err(|error| error.kind()), gc, peer_progress, released, result)
        });
        outcome.0.unwrap();
        assert!(matches!(outcome.1.unwrap(), Err(BlockStoreError::Io(error)) if error.kind() == ErrorKind::AlreadyExists));
        assert!(outcome.2.unwrap().retained_current_block_slab_ids.contains(&first.block_slab_id()));
        let peer_next = outcome.3.unwrap();
        outcome.4.unwrap();
        let second = outcome.5.unwrap();
        store.sync_durable().unwrap();
        drop(writer);
        let reopened = store.reopen_adopting_for_test();
        for (entry, expected) in [(&first, b"leased first".as_slice()),
            (&second, b"leased second".as_slice()), (&peer, b"peer first".as_slice()),
            (&peer_next, b"peer progresses".as_slice())] {
            assert_eq!(reopened.read(entry).unwrap(), expected);
        }
    }

    #[test]
    fn failed_roll_retry_retires_exact_outgoing_lease_without_catalog() {
        use std::sync::{atomic::Ordering, mpsc};
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = append_deferred(&store, 7, b"before uncertain cursor");
        store.sync_durable().unwrap();
        FAIL_CURSOR_DIRECTORY_SYNC.with(|fail| fail.set(true));
        assert!(store.roll_slab_for_shard(7).is_err());
        let active = store.active_block_slab_ids();
        assert!(active.contains(&first.block_slab_id()));
        let outcome = std::thread::scope(|scope| {
            let held = store.inner.lock().unwrap();
            let attempts = store.inner.lock_attempts.load(Ordering::Relaxed);
            let (tx, rx) = mpsc::channel();
            let store_ref = &store;
            let worker = scope.spawn(move || tx.send(store_ref.append_block_of_object_for_shard(
                7, b"retry after cursor directory sync", None, None, 1)).unwrap());
            // Wait until the retry is queued on the catalog: everything it did before that ran
            // without the catalog, including retiring the outgoing slab, which the held catalog shows.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while store.inner.lock_attempts.load(Ordering::Relaxed) == attempts
                && std::time::Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            let retired = !held.slabs.protected(first.block_slab_id());
            let state = held.slabs.get(&first.block_slab_id()).unwrap().state;
            // Before acknowledging the uncertain cursor, the retry reads the catalog once to check
            // that it still owns the active incarnation, so it finishes after the catalog is free.
            drop(held);
            let result = rx.recv_timeout(Duration::from_secs(5));
            worker.join().unwrap();
            let delta = store.inner.lock_attempts.load(Ordering::Relaxed) - attempts;
            (result, retired, state, delta)
        });
        let second = outcome.0.unwrap().unwrap();
        assert!(outcome.1);
        assert_eq!(outcome.2, BlockStoreSlabState::Sealed);
        assert_eq!(outcome.3, 1, "one ownership check, no catalog hold for the retirement itself");
        assert_ne!(first.block_slab_id(), second.block_slab_id());
        store.sync_durable().unwrap();
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"before uncertain cursor");
        assert_eq!(reopened.read(&second).unwrap(), b"retry after cursor directory sync");
    }

    #[test]
    fn failed_create_keeps_its_provisional_lease_until_catalog_finalization() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = append_deferred(&store, 7, b"original before failed create");
        store.sync_durable().unwrap();
        let blocked = cursor_path(root.path(), 7).with_extension("tmp");
        fs::create_dir(&blocked).unwrap();
        let expected_id = {
            let inner = store.inner.lock().unwrap();
            inner.owned_highest_id.max(inner.block_slab_id)
                .max(inner.slabs.last_key_value().map_or(0, |(id, _)| *id)) + 1
        };
        let writer = store.owned_directory.existing(7).unwrap().unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        writer.lock().unwrap().after_roll_io = Some((entered_tx, release_rx));
        let outcome = std::thread::scope(|scope| {
            let store_ref = &store;
            let worker = scope.spawn(move || store_ref.roll_slab_for_shard(7));
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let active = store.active_block_slab_ids();
            let gc = store.gc_slabs_before_with_live_refs(u64::MAX, []);
            let released = release_tx.send(());
            let result = worker.join().unwrap();
            (entered, active, gc, released, result)
        });
        outcome.0.unwrap();
        assert!(outcome.1.contains(&expected_id));
        assert!(outcome.2.unwrap().retained_current_block_slab_ids.contains(&expected_id));
        outcome.3.unwrap();
        assert!(outcome.4.is_err());
        assert!(!store.active_block_slab_ids().contains(&expected_id));
        assert_eq!(store.inner.lock().unwrap().slabs.get(&expected_id).unwrap().state, BlockStoreSlabState::Sealed);
        fs::remove_dir(blocked).unwrap();
        let retry = store.roll_slab_for_shard(7).unwrap();
        assert!(retry.new_block_slab_id > expected_id);
        let second = append_deferred(&store, 7, b"after failed create");
        store.sync_durable().unwrap();
        drop(writer);
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"original before failed create");
        assert_eq!(reopened.read(&second).unwrap(), b"after failed create");
    }

    #[test]
    fn read_pin_and_current_lease_join_gc_and_same_id_install() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let old = append_deferred(&store, 7, b"pinned outgoing");
        store.roll_slab_for_shard(7).unwrap();
        let current = append_deferred(&store, 7, b"current survivor");
        store.sync_durable().unwrap();
        let mut retained = BlockStoreReadSnapshot::new(&store);
        retained.pin(store.capture_slab_read(old.block_slab_id()).unwrap()).unwrap();
        let bytes = fs::read(slab_path_of(root.path(), Some(7), old.block_slab_id())).unwrap();
        assert!(matches!(store.install_slab_with_format(old.block_slab_id(), &bytes,
            Some(Some(7)), None, false), Err(BlockStoreError::Io(error)) if error.kind() == ErrorKind::WouldBlock));
        let report = store.gc_slabs_before_with_live_refs(u64::MAX, []).unwrap();
        assert!(!report.removed_block_slab_ids.contains(&old.block_slab_id()));
        assert_eq!(store.read(&old).unwrap(), b"pinned outgoing");
        drop(retained);
        let report = store.gc_slabs_before_with_live_refs(u64::MAX, []).unwrap();
        assert!(report.removed_block_slab_ids.contains(&old.block_slab_id()));
        assert!(!report.removed_block_slab_ids.contains(&current.block_slab_id()));
        assert_eq!(store.reopen_adopting_for_test().read(&current).unwrap(), b"current survivor");
    }

    #[test]
    fn owned_and_legacy_accounting_share_exact_totals_and_window() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::with_options(root.path(), BlockStoreOptions {
            compression_enabled: false, ..BlockStoreOptions::default()
        });
        let mut entries = vec![store.append(b"a").unwrap()];
        entries.extend(store.append_batch_with_block_metadata(vec![(b"bb", None, None, 1),
            (b"ccc", None, None, 2)]).unwrap());
        entries.push(store.append_block_of_object_for_shard(7, b"dddd", None, None, 3).unwrap());
        entries.extend(store.append_batch_with_block_metadata_for_shard(7, vec![
            (b"eeeee", None, None, 4), (b"ffffff", None, None, 5)]).unwrap());
        let stats = store.stats();
        assert_eq!(stats.writes, 6);
        assert_eq!(stats.logical_bytes_written, 21);
        assert_eq!(stats.bytes_written, entries.iter().map(|entry| entry.length()).sum::<u64>());
        assert_eq!((stats.compressed_records_written, stats.compression_bytes_saved), (0, 0));
        store.mark_write_window_at_compaction(stats.bytes_written);
        let last = store.append_block_of_object_for_shard(7, b"window", None, None, 6).unwrap();
        let after = store.stats();
        assert_eq!(after.bytes_written_at_last_compaction, stats.bytes_written);
        assert_eq!(after.bytes_written, stats.bytes_written + last.length());
        store.sync_durable().unwrap();
        let reopened = store.reopen_adopting_for_test();
        for (entry, expected) in entries.iter().zip([b"a".as_slice(), b"bb", b"ccc", b"dddd", b"eeeee", b"ffffff"]) {
            assert_eq!(reopened.read(entry).unwrap(), expected);
        }
        assert_eq!(reopened.read(&last).unwrap(), b"window");
    }

    #[test]
    fn warm_prepare_completes_before_the_catalog_is_explicitly_released() {
        use std::sync::{atomic::Ordering, mpsc};
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let address = append_deferred(&store, 7, b"warm owner payload");
        store.sync_durable().unwrap();
        let cursor = fs::read(cursor_path(root.path(), 7)).unwrap();
        let outcome = std::thread::scope(|scope| {
            let held = store.inner.lock().unwrap();
            let (entered_tx, entered_rx) = mpsc::channel();
            let (control_tx, control_rx) = mpsc::channel();
            *store.inner.next_lock_attempt.lock().unwrap() = Some(entered_tx);
            let store_ref = &store;
            let control = scope.spawn(move || {
                let _ = store_ref.stats();
                control_tx.send(()).unwrap();
            });
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let before = store.inner.lock_attempts.load(Ordering::Relaxed);
            let reads = store.owned_directory.reads.load(Ordering::Relaxed);
            let writes = store.owned_directory.writes.load(Ordering::Relaxed);
            let writer_locks = store.owned_directory.writer_locks.load(Ordering::Relaxed);
            let (tx, rx) = mpsc::channel();
            let warm = scope.spawn(move || {
                tx.send(store_ref.prepare_next_slab_for_shard(7, u64::MAX)).unwrap();
            });
            let warm_result = rx.recv_timeout(Duration::from_secs(5));
            let delta = (
                store.inner.lock_attempts.load(Ordering::Relaxed) - before,
                store.owned_directory.reads.load(Ordering::Relaxed) - reads,
                store.owned_directory.writes.load(Ordering::Relaxed) - writes,
                store.owned_directory.writer_locks.load(Ordering::Relaxed) - writer_locks,
            );
            let control_still_waiting = matches!(control_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
            // Always release before inspecting failures, so a failed control cannot strand the scope.
            drop(held);
            warm.join().unwrap();
            control.join().unwrap();
            (entered, warm_result, delta, control_still_waiting, control_rx.recv())
        });
        outcome.0.unwrap();
        assert!(outcome.1.unwrap().unwrap().is_none());
        assert_eq!(outcome.2, (0, 1, 0, 1), "catalog locks/directory snapshots/directory writes/writer locks");
        assert!(outcome.3, "the real catalog consumer must await explicit release");
        outcome.4.unwrap();
        assert_eq!(fs::read(cursor_path(root.path(), 7)).unwrap(), cursor);
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&address).unwrap(), b"warm owner payload");
        assert!(reopened.prepare_next_slab_for_shard(7, u64::MAX).unwrap().is_none());
    }

    #[test]
    fn productive_prepare_rolls_while_an_unrelated_writer_is_parked() {
        use std::sync::{atomic::Ordering, mpsc};
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = append_deferred(&store, 7, b"target owner before roll");
        let other = append_deferred(&store, 42, b"peer stays pending");
        let peer_cursor = fs::read(cursor_path(root.path(), 42)).unwrap();
        let peer = store.owned_directory.existing(42).unwrap().unwrap();
        let completed = std::thread::scope(|scope| {
            let held = peer.lock().unwrap();
            assert!(held.current.as_ref().unwrap().dirty);
            let (tx, rx) = mpsc::channel();
            let before = store.inner.lock_attempts.load(Ordering::Relaxed);
            let reads = store.owned_directory.reads.load(Ordering::Relaxed);
            let store_ref = &store;
            let worker = scope.spawn(move || {
                tx.send(store_ref.prepare_next_slab_for_shard(7, 1)).unwrap();
            });
            let result = rx.recv_timeout(Duration::from_secs(5));
            let attempts = store.inner.lock_attempts.load(Ordering::Relaxed) - before;
            let lookup_reads = store.owned_directory.reads.load(Ordering::Relaxed) - reads;
            let remains_dirty = held.current.as_ref().unwrap().dirty;
            drop(held);
            worker.join().unwrap();
            (result, attempts, lookup_reads, remains_dirty)
        });
        let rolled = completed.0.unwrap().unwrap().expect("target must cause a real roll");
        assert_eq!(rolled.previous_block_slab_id, first.block_slab_id());
        assert_ne!(rolled.new_block_slab_id, first.block_slab_id());
        assert_ne!(rolled.new_block_slab_id, other.block_slab_id());
        // The roll stages its durable namespace work (recover, plan, prepare, commit, confirm,
        // cleanup) in short catalog holds, none of them across file I/O, so it takes the catalog
        // more often than the allocator and the completion alone. What this pins is that every one
        // of those holds finished while the peer writer stayed parked, and that the count does not
        // drift without someone looking. Two of them are the roll recording the shard's slabs in
        // its meta, once inside the install and once after it (`record_shard_slabs`).
        assert_eq!((completed.1, completed.2), (16, 1), "short catalog holds of one roll, owner lookups");
        assert!(completed.3);
        assert_eq!(fs::read(cursor_path(root.path(), 42)).unwrap(), peer_cursor);
        let next = append_deferred(&store, 7, b"target owner after roll");
        assert_eq!(next.block_slab_id(), rolled.new_block_slab_id);
        store.sync_durable().unwrap();
        drop(peer);
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"target owner before roll");
        assert_eq!(reopened.read(&next).unwrap(), b"target owner after roll");
        assert_eq!(reopened.read(&other).unwrap(), b"peer stays pending");
        assert!(reopened.active_block_slab_ids().contains(&rolled.new_block_slab_id));
        assert!(reopened.active_block_slab_ids().contains(&other.block_slab_id()));
    }

    #[test]
    fn concurrent_cold_lookup_has_one_authoritative_writer_and_options() {
        use std::sync::Barrier;
        let root = tempfile::tempdir().unwrap();
        let options = BlockStoreOptions {
            compression_enabled: false, compression_min_bytes: 117, compression_level: 5,
            slab_log: false,
        };
        let store = BlockStore::with_options(root.path(), options);
        let start = Barrier::new(8);
        let writers = std::thread::scope(|scope| {
            let workers = (0..8).map(|_| scope.spawn(|| {
                start.wait();
                store.owned_writer(7).unwrap()
            })).collect::<Vec<_>>();
            workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
        });
        for (writer, observed) in &writers {
            assert!(Arc::ptr_eq(writer, &writers[0].0));
            assert_eq!(*observed, options);
            assert!(writer.lock().unwrap().id().is_none());
        }
        assert_eq!(store.owned_directory.snapshot().unwrap().len(), 1);
        let alias = store.clone();
        assert!(Arc::ptr_eq(&store.owned_directory, &alias.owned_directory));
        assert!(Arc::ptr_eq(&store.owned_directory, &store.inner.lock().unwrap().owned_directory));
        let first = store.prepare_next_slab_for_shard(7, u64::MAX).unwrap().unwrap();
        assert!(alias.prepare_next_slab_for_shard(7, u64::MAX).unwrap().is_none());
        assert_eq!(writers[0].0.lock().unwrap().id(), Some(first.new_block_slab_id));
    }

    #[test]
    fn initial_prepare_is_idempotent_and_shard_local() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.prepare_initial_slab_for_shard(7).unwrap();
        let id = store.writer_slab_for_shard(7).unwrap().unwrap();
        store.prepare_initial_slab_for_shard(7).unwrap();
        assert_eq!(store.writer_slab_for_shard(7).unwrap(), Some(id));
        assert_eq!(store.writer_slab_for_shard(8).unwrap(), None);
    }

    #[test]
    fn concurrent_cold_prepare_publishes_one_initial_slab() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let start = std::sync::Barrier::new(8);
        let prepared = std::thread::scope(|scope| {
            let workers = (0..8).map(|_| scope.spawn(|| {
                start.wait();
                store.prepare_next_slab_for_shard(7, u64::MAX).unwrap()
            })).collect::<Vec<_>>();
            workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
        });
        let initial = prepared.into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(initial.len(), 1, "cold contenders must serialize on one authoritative owner");
        assert_eq!(store.owned_directory.snapshot().unwrap().len(), 1);
        let address = append_deferred(&store, 7, b"one initial slab exact bytes");
        assert_eq!(address.block_slab_id(), initial[0].new_block_slab_id);
        store.sync_durable().unwrap();
        assert_eq!(store.reopen_adopting_for_test().read(&address).unwrap(), b"one initial slab exact bytes");
    }

    #[test]
    fn waiting_for_a_writer_does_not_retain_the_directory_guard() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.prepare_next_slab_for_shard(7, u64::MAX).unwrap().unwrap();
        let target = store.owned_directory.existing(7).unwrap().unwrap();
        let results = std::thread::scope(|scope| {
            let held = target.lock().unwrap();
            let (entered_tx, entered_rx) = mpsc::channel();
            *store.owned_directory.next_writer_lock.lock().unwrap() = Some(entered_tx);
            let (warm_tx, warm_rx) = mpsc::channel();
            let store_ref = &store;
            let warm = scope.spawn(move || {
                warm_tx.send(store_ref.prepare_next_slab_for_shard(7, u64::MAX)).unwrap();
            });
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let (cold_tx, cold_rx) = mpsc::channel();
            let cold = scope.spawn(move || {
                cold_tx.send(store_ref.owned_writer(42)).unwrap();
            });
            let inserted = cold_rx.recv_timeout(Duration::from_secs(5));
            let waiting = matches!(warm_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
            drop(held);
            warm.join().unwrap();
            cold.join().unwrap();
            (entered, inserted, waiting, warm_rx.recv())
        });
        results.0.unwrap();
        assert!(results.1.unwrap().unwrap().0.lock().unwrap().id().is_none());
        assert!(results.2);
        assert!(results.3.unwrap().unwrap().is_none());
        assert_eq!(store.owned_directory.snapshot().unwrap().len(), 2);
    }

    /// A SHARD'S BARRIER NEVER WAITS ON ANOTHER SHARD'S WRITER. Shard 8's writer lock is held while
    /// shard 7's barrier runs: it must finish without it, and what it covered must read back after a
    /// reopen. PLANT: `SHARD_BARRIER_SYNCS_EVERY_WRITER_FOR_PLANT` makes it store-wide again, and it
    /// must then still be waiting when the timeout passes.
    fn shard_barrier_finishes_while_another_writer_is_held(plant: bool) -> bool {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let mine = append_deferred(&store, 7, b"the dumping shard's bytes");
        let _theirs = append_deferred(&store, 8, b"another shard's bytes");
        let other = store.owned_directory.existing(8).unwrap().unwrap();
        let finished = std::thread::scope(|scope| {
            let held = other.lock().unwrap();
            let (done_tx, done_rx) = mpsc::channel();
            let store_ref = &store;
            let sync = scope.spawn(move || {
                crate::block_store::append::SHARD_BARRIER_SYNCS_EVERY_WRITER_FOR_PLANT.with(|cell| cell.set(plant));
                done_tx.send(store_ref.sync_durable_shard(7)).unwrap();
            });
            let finished = done_rx.recv_timeout(Duration::from_secs(if plant { 2 } else { 10 }));
            drop(held);
            sync.join().unwrap();
            match finished {
                Ok(result) => { result.unwrap(); true }
                Err(_) => { done_rx.recv().unwrap().unwrap(); false }
            }
        });
        drop(other);
        assert_eq!(store.reopen_adopting_for_test().read(&mine).unwrap(), b"the dumping shard's bytes");
        finished
    }

    #[test]
    fn a_shard_barrier_never_waits_on_another_shards_writer() {
        assert!(shard_barrier_finishes_while_another_writer_is_held(false),
            "shard 7's barrier waited on shard 8's writer lock");
    }

    #[test]
    fn a_store_wide_barrier_waits_on_every_writer() {
        assert!(!shard_barrier_finishes_while_another_writer_is_held(true),
            "PLANT: the store-wide barrier finished while another shard's writer was held");
    }

    /// THE BARRIER FSYNCS A SLAB WITH ITS WRITER UNLOCKED. At the moment of the slab's fsync the
    /// writer's lock must be free (an append could take it), and the bytes the barrier covered must
    /// read back after a reopen. PLANT: `FSYNC_UNDER_WRITER_LOCK_FOR_PLANT` fsyncs under the lock
    /// again, and the lock must then be held at that moment.
    fn writer_free_during_the_barrier_fsync(plant: bool) -> bool {
        use std::cell::Cell;
        use std::rc::Rc;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let address = append_deferred(&store, 7, b"bytes the barrier covers");
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let free = Rc::new(Cell::new(None));
        let (hook_entry, hook_free) = (Arc::clone(&entry), Rc::clone(&free));
        crate::block_store::append::DURING_BARRIER_FSYNC.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || hook_free.set(Some(hook_entry.try_lock().is_ok()))));
        });
        crate::block_store::append::FSYNC_UNDER_WRITER_LOCK_FOR_PLANT.with(|cell| cell.set(plant));
        let synced = store.sync_durable_shard(7);
        crate::block_store::append::FSYNC_UNDER_WRITER_LOCK_FOR_PLANT.with(|cell| cell.set(false));
        crate::block_store::append::DURING_BARRIER_FSYNC.with(|slot| slot.borrow_mut().take());
        synced.unwrap();
        drop(entry);
        assert_eq!(store.reopen_adopting_for_test().read(&address).unwrap(), b"bytes the barrier covers");
        free.get().expect("CONTROL: the barrier fsynced nothing, so the writer was never dirty")
    }

    /// AN APPEND MADE DURING A BARRIER'S UNLOCKED FSYNC IS NOT CLAIMED BY THAT BARRIER. The hook
    /// appends a second value while the first barrier's fsync runs: afterwards the slab must still be
    /// dirty and the cursor must stand at the staged offset, below the new end. A second barrier then
    /// publishes the end, and both values read back after a reopen. Returns whether the slab was still
    /// dirty after the first barrier. PLANT: `FINISH_SYNC_CLEARS_DIRTY_FOR_PLANT` clears the dirty flag
    /// whatever was appended, and the slab then reads clean with unsynced bytes past its cursor.
    fn an_append_during_the_fsync_stays_dirty(plant: bool) -> bool {
        use std::cell::RefCell;
        use std::rc::Rc;
        let root = tempfile::tempdir().unwrap();
        let store = Arc::new(BlockStore::new(root.path()));
        let first = append_deferred(&store, 7, b"written before the barrier");
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let raced: Rc<RefCell<Option<ElementEntry>>> = Rc::new(RefCell::new(None));
        let (hook_store, hook_raced) = (Arc::clone(&store), Rc::clone(&raced));
        crate::block_store::append::DURING_BARRIER_FSYNC.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                *hook_raced.borrow_mut() = Some(append_deferred(&hook_store, 7, b"appended during the fsync"));
            }));
        });
        crate::block_store::append::FINISH_SYNC_CLEARS_DIRTY_FOR_PLANT.with(|cell| cell.set(plant));
        let synced = store.sync_durable_shard(7);
        crate::block_store::append::FINISH_SYNC_CLEARS_DIRTY_FOR_PLANT.with(|cell| cell.set(false));
        crate::block_store::append::DURING_BARRIER_FSYNC.with(|slot| slot.borrow_mut().take());
        synced.unwrap();
        let second = raced.borrow_mut().take().expect("CONTROL: the hook did not run, so nothing raced");
        let (dirty_after_first, published, end) = {
            let writer = entry.lock().unwrap();
            let slab = writer.current.as_ref().expect("the writer has a slab");
            (slab.dirty, slab.published, slab.offset)
        };
        if !plant {
            assert!(published < end, "the first barrier published {published}, past the bytes it synced (end {end})");
            store.sync_durable_shard(7).unwrap();
            let writer = entry.lock().unwrap();
            let slab = writer.current.as_ref().unwrap();
            assert_eq!(slab.published, slab.offset, "the second barrier did not publish the new end");
            assert!(!slab.dirty, "the second barrier left the slab dirty");
        }
        drop(entry);
        let store = Arc::try_unwrap(store).unwrap_or_else(|_| panic!("the barrier hook released its handle"));
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"written before the barrier");
        if !plant {
            assert_eq!(reopened.read(&second).unwrap(), b"appended during the fsync");
        }
        dirty_after_first
    }

    #[test]
    fn an_append_made_during_a_barriers_fsync_is_left_dirty_for_the_next_barrier() {
        assert!(an_append_during_the_fsync_stays_dirty(false),
            "the first barrier cleared the dirty flag over bytes it never synced");
    }

    #[test]
    fn a_barrier_planted_to_clear_dirty_anyway_leaves_the_raced_append_clean() {
        assert!(!an_append_during_the_fsync_stays_dirty(true),
            "PLANT: the slab stayed dirty although finish_sync cleared it unconditionally");
    }

    #[test]
    fn a_barrier_fsyncs_a_slab_with_its_writer_unlocked() {
        assert!(writer_free_during_the_barrier_fsync(false), "the writer was locked during the slab fsync");
    }

    #[test]
    fn a_barrier_planted_to_fsync_under_the_lock_holds_the_writer() {
        assert!(!writer_free_during_the_barrier_fsync(true),
            "PLANT: the writer was free although the fsync ran under its lock");
    }

    #[test]
    fn index_bound_cursor_checkpoint_cleans_only_the_covered_slab() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        append_deferred(&store, 7, b"captured block");
        let first = store.sync_shard_for_index_cut(7).unwrap().unwrap();
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        FAIL_INDEX_CUT_DIRECTORY_SYNC.with(|fail| fail.set(true));
        assert!(store.checkpoint_index_slab_cut(7).is_err());
        {
            let writer = entry.lock().unwrap();
            let slab = writer.current.as_ref().unwrap();
            assert!(slab.published < first.offset);
            assert!(slab.dirty, "the cursor update was not durable");
        }
        store.checkpoint_index_slab_cut(7).unwrap();
        {
            let mut writer = entry.lock().unwrap();
            let slab = writer.current.as_ref().unwrap();
            assert_eq!(slab.published, first.offset);
            assert_eq!(slab.offset, first.offset);
            assert!(!slab.dirty);
            assert!(matches!(writer.stage_index_cut(root.path()).unwrap(), StagedIndexCut::Clean));
        }
        assert!(store.sync_shard_for_index_cut(7).unwrap().is_none());

        append_deferred(&store, 7, b"next covered block");
        let next = store.sync_shard_for_index_cut(7).unwrap().unwrap();
        append_deferred(&store, 7, b"append beyond the captured cut");
        store.checkpoint_index_slab_cut(7).unwrap();
        {
            let writer = entry.lock().unwrap();
            let slab = writer.current.as_ref().unwrap();
            assert_eq!(slab.published, next.offset);
            assert!(slab.offset > slab.published);
            assert!(slab.dirty);
        }
        let remaining = store.sync_shard_for_index_cut(7).unwrap().unwrap();
        assert!(remaining.offset > next.offset);
    }

    #[test]
    fn index_bound_cut_reuses_synced_offset_until_the_next_append() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        append_deferred(&store, 7, b"first block");
        let first = store.sync_shard_for_index_cut(7).unwrap().unwrap();
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        {
            let mut writer = entry.lock().unwrap();
            let StagedIndexCut::Durable(cached) = writer.stage_index_cut(root.path()).unwrap()
            else {
                panic!("unchanged slab should reuse the durable cut");
            };
            assert_eq!(cached.slab_id, first.slab_id);
            assert_eq!(cached.offset, first.offset);
        }
        let repeated = store.sync_shard_for_index_cut(7).unwrap().unwrap();
        assert_eq!(repeated.offset, first.offset);

        append_deferred(&store, 7, b"second block");
        {
            let mut writer = entry.lock().unwrap();
            assert!(matches!(
                writer.stage_index_cut(root.path()).unwrap(),
                StagedIndexCut::Sync(_)
            ));
        }
        let second = store.sync_shard_for_index_cut(7).unwrap().unwrap();
        assert_eq!(second.slab_id, first.slab_id);
        assert!(second.offset > first.offset);
    }

    #[test]
    fn overlapping_cursor_keeps_the_published_cut_until_finish() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = append_deferred(&store, 7, b"first barrier");
        store.sync_durable_shard(7).unwrap();
        let cursor = cursor_path(root.path(), 7);
        let published = crate::served_storage::read(&cursor).unwrap();
        let second = append_deferred(&store, 7, b"next barrier");
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let mut staged = entry.lock().unwrap().stage_sync(root.path()).unwrap().unwrap();
        staged.sync_with_cursor(root.path()).unwrap();
        assert!(staged.cursor.is_some());
        assert_eq!(crate::served_storage::read(&cursor).unwrap(), published);
        entry.lock().unwrap().finish_sync(root.path(), Some(staged)).unwrap();
        assert_ne!(crate::served_storage::read(&cursor).unwrap(), published);
        drop(entry);
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"first barrier");
        assert_eq!(reopened.read(&second).unwrap(), b"next barrier");
    }

    #[test]
    fn overlapping_cursor_drop_keeps_the_old_cut_and_removes_temporary_file() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        append_deferred(&store, 7, b"first barrier");
        store.sync_durable_shard(7).unwrap();
        let cursor = cursor_path(root.path(), 7);
        let published = crate::served_storage::read(&cursor).unwrap();
        append_deferred(&store, 7, b"unpublished barrier");
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let mut staged = entry.lock().unwrap().stage_sync(root.path()).unwrap().unwrap();
        staged.sync_with_cursor(root.path()).unwrap();
        let temporary = staged.cursor.as_ref().unwrap().path.clone().unwrap();
        assert!(crate::served_storage::try_exists(&temporary).unwrap());
        assert_eq!(scan_owned_names(root.path()).unwrap().cursors, BTreeSet::from([7]));
        drop(staged);
        assert!(!crate::served_storage::try_exists(&temporary).unwrap());
        assert_eq!(crate::served_storage::read(&cursor).unwrap(), published);
    }

    #[test]
    fn overlapping_cursor_cannot_replace_a_newer_cut() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = append_deferred(&store, 7, b"older cut");
        let entry = store.owned_directory.existing(7).unwrap().unwrap();
        let mut staged = entry.lock().unwrap().stage_sync(root.path()).unwrap().unwrap();
        staged.sync_with_cursor(root.path()).unwrap();
        assert!(staged.cursor.is_some());
        let second = append_deferred(&store, 7, b"newer cut");
        store.sync_durable_shard(7).unwrap();
        let cursor = cursor_path(root.path(), 7);
        let newest = crate::served_storage::read(&cursor).unwrap();
        entry.lock().unwrap().finish_sync(root.path(), Some(staged)).unwrap();
        assert_eq!(crate::served_storage::read(&cursor).unwrap(), newest);
        drop(entry);
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"older cut");
        assert_eq!(reopened.read(&second).unwrap(), b"newer cut");
    }
    #[test]
    fn full_sync_snapshots_release_directory_before_waiting_for_a_writer() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let address = append_deferred(&store, 7, b"full sync selected bytes");
        let target = store.owned_directory.existing(7).unwrap().unwrap();
        let results = std::thread::scope(|scope| {
            let held = target.lock().unwrap();
            let (entered_tx, entered_rx) = mpsc::channel();
            *store.owned_directory.next_writer_lock.lock().unwrap() = Some(entered_tx);
            let (done_tx, done_rx) = mpsc::channel();
            let store_ref = &store;
            let sync = scope.spawn(move || done_tx.send(store_ref.sync_durable()).unwrap());
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let (cold_tx, cold_rx) = mpsc::channel();
            let cold = scope.spawn(move || cold_tx.send(store_ref.owned_writer(42)).unwrap());
            let inserted = cold_rx.recv_timeout(Duration::from_secs(5));
            let waiting = matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
            drop(held);
            sync.join().unwrap();
            cold.join().unwrap();
            (entered, inserted, waiting, done_rx.recv())
        });
        results.0.unwrap();
        results.1.unwrap().unwrap();
        assert!(results.2);
        results.3.unwrap().unwrap();
        drop(target);
        assert_eq!(store.reopen_adopting_for_test().read(&address).unwrap(), b"full sync selected bytes");
    }

    #[test]
    fn a_recovery_error_between_cold_read_and_insert_refuses_admission() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *store.owned_directory.after_cold_miss.lock().unwrap() = Some((entered_tx, release_rx));
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| store.owned_writer(7));
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            store.owned_directory.write().recovery_error = Some("new root error".into());
            release_tx.send(()).unwrap();
            let result = worker.join().unwrap();
            entered.unwrap();
            assert!(matches!(result, Err(BlockStoreError::Io(error)) if error.kind() == ErrorKind::InvalidData));
        });
        assert!(store.owned_directory.read().writers.is_empty());
        assert!(store.sync_durable().is_err());
    }

    #[test]
    fn warm_lookup_does_not_cache_past_an_admission_error_or_a_new_open() {
        let root = tempfile::tempdir().unwrap();
        let options = BlockStoreOptions { compression_enabled: false, ..BlockStoreOptions::default() };
        let store = BlockStore::with_options(root.path(), options);
        let address = append_deferred(&store, 7, b"exact prior durable bytes");
        store.sync_durable().unwrap();
        let cached = store.owned_writer(7).unwrap().0;
        store.owned_directory.write().recovery_error = Some("root became unhealthy".into());
        assert!(store.owned_writer(7).is_err());
        assert!(store.prepare_next_slab_for_shard(7, u64::MAX).is_err());
        assert!(store.append_block_of_object_for_shard(7, b"must not append", None, None, 0).is_err());
        assert!(store.sync_durable().is_err());
        assert!(Arc::ptr_eq(&cached, &store.owned_directory.read().writers[&7]));
        let meta = store.shard_slab_catalog(7);
        let cursor = cursor_path(root.path(), 7);
        let original = fs::read(&cursor).unwrap();
        fs::write(&cursor, b"bad cursor on the same root").unwrap();
        let failed = BlockStore::with_options(root.path(), options);
        assert!(failed.owned_writer(7).is_err(), "a shard with a cursor has no writer before it adopts");
        assert!(failed.adopt_shard_slabs(7, &meta).is_err(), "a bad cursor refuses the adoption");
        assert!(failed.owned_writer(7).is_err());
        assert!(failed.prepare_next_slab_for_shard(7, u64::MAX).is_err());
        assert!(failed.owned_directory.read().writers.is_empty());
        assert!(!Arc::ptr_eq(&failed.owned_directory, &store.owned_directory));
        drop(failed);
        fs::write(&cursor, original).unwrap();
        let new_options = BlockStoreOptions { compression_min_bytes: 999, compression_level: 11, ..options };
        let reopened = BlockStore::with_options(root.path(), new_options);
        reopened.adopt_shard_slabs(7, &meta).unwrap();
        let (recovered, observed) = reopened.owned_writer(7).unwrap();
        assert_eq!(observed, new_options);
        assert!(!Arc::ptr_eq(&cached, &recovered));
        assert!(store.owned_writer(7).is_err());
        assert_eq!(reopened.read(&address).unwrap(), b"exact prior durable bytes");
        assert!(reopened.prepare_next_slab_for_shard(7, u64::MAX).unwrap().is_none());
    }

    #[test]
    fn relocation_sync_leaves_unrelated_dirty_writer_locked_and_unchanged() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let address = append_deferred(&store, 0, b"selected");
        let peer_address = append_deferred(&store, 42, b"unacknowledged peer");
        let peer_cursor = fs::read(cursor_path(root.path(), 42)).unwrap();
        let peer = store.owned_directory.existing(42).unwrap().unwrap();
        let (send, receive) = std::sync::mpsc::channel();
        let completed = std::thread::scope(|scope| {
            let blocked = peer.lock().unwrap();
            assert!(blocked.current.as_ref().unwrap().dirty);
            let store_ref = &store;
            let address_ref = &address;
            let worker = scope.spawn(move || {
                send.send(store_ref.sync_relocation_destinations(0, [address_ref]).is_ok()).unwrap();
            });
            let result = receive.recv_timeout(std::time::Duration::from_secs(5));
            drop(blocked);
            worker.join().unwrap();
            result
        });
        assert!(completed.unwrap());
        assert!(peer.lock().unwrap().current.as_ref().unwrap().dirty);
        assert_eq!(fs::read(cursor_path(root.path(), 42)).unwrap(), peer_cursor);
        assert_eq!(store.read(&peer_address).unwrap(), b"unacknowledged peer");
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&address).unwrap(), b"selected");
    }

    #[test]
    fn relocation_sync_rejects_foreign_and_legacy_destinations_before_syncing() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let selected = append_deferred(&store, 0, b"selected");
        let peer = append_deferred(&store, 42, b"peer");
        let legacy = store.append(b"legacy").unwrap();
        let before = fs::read(cursor_path(root.path(), 0)).unwrap();
        for invalid in [&peer, &legacy] {
            assert!(store.sync_relocation_destinations(0, [&selected, invalid]).is_err());
            assert_eq!(fs::read(cursor_path(root.path(), 0)).unwrap(), before);
        }
        let writer = store.owned_directory.existing(0).unwrap().unwrap();
        assert!(writer.lock().unwrap().current.as_ref().unwrap().dirty);
    }

    #[test]
    fn relocation_sync_cursor_failure_is_retryable() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let selected = append_deferred(&store, 0, b"retry selected");
        let before = fs::read(cursor_path(root.path(), 0)).unwrap();
        let blocked = cursor_path(root.path(), 0).with_extension("tmp");
        fs::create_dir(&blocked).unwrap();
        assert!(store.sync_relocation_destinations(0, [&selected]).is_err());
        assert_eq!(fs::read(cursor_path(root.path(), 0)).unwrap(), before);
        fs::remove_dir(&blocked).unwrap();
        store.sync_relocation_destinations(0, [&selected]).unwrap();
        assert_eq!(store.reopen_adopting_for_test().read(&selected).unwrap(), b"retry selected");
    }

    #[test]
    fn empty_relocation_sync_does_not_create_a_writer() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.sync_relocation_destinations(42, std::iter::empty()).unwrap();
        assert!(store.owned_directory.snapshot().unwrap().is_empty());
    }

    #[test]
    fn selected_relocation_barrier_does_not_commit_unrelated_legacy_data() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let legacy = store.append(b"legacy pending data").unwrap();
        store.inner.lock().unwrap().relaxed_dirty = true;
        let selected = append_deferred(&store, 7, b"selected destination");
        let before_cursor = fs::read(cursor_path(root.path(), 7)).unwrap();
        let legacy_path = slab_path(root.path(), legacy.block_slab_id());
        let held = root.path().join("legacy-held");
        fs::rename(&legacy_path, &held).unwrap();

        store.sync_relocation_destinations(7, [&selected]).unwrap();
        assert!(store.inner.lock().unwrap().relaxed_dirty);
        assert_ne!(fs::read(cursor_path(root.path(), 7)).unwrap(), before_cursor);
        let writer = store.owned_directory.existing(7).unwrap().unwrap();
        assert!(!writer.lock().unwrap().current.as_ref().unwrap().dirty);
        assert!(store.sync_durable().is_err());
        assert!(store.inner.lock().unwrap().relaxed_dirty);

        fs::rename(&held, &legacy_path).unwrap();
        store.sync_durable().unwrap();
        assert!(!store.inner.lock().unwrap().relaxed_dirty);
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&selected).unwrap(), b"selected destination");
        assert_eq!(reopened.read(&legacy).unwrap(), b"legacy pending data");
    }

    #[test]
    fn empty_relocation_barrier_leaves_pending_legacy_data_untouched() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let legacy = store.append(b"legacy pending data").unwrap();
        store.inner.lock().unwrap().relaxed_dirty = true;
        let legacy_path = slab_path(root.path(), legacy.block_slab_id());
        let held = root.path().join("legacy-held");
        fs::rename(&legacy_path, &held).unwrap();

        store.sync_relocation_destinations(99, std::iter::empty()).unwrap();
        {
            let inner = store.inner.lock().unwrap();
            assert!(inner.relaxed_dirty);
            assert!(store.owned_directory.snapshot().unwrap().is_empty());
        }
        assert!(store.sync_durable().is_err());
        fs::rename(&held, &legacy_path).unwrap();
        store.sync_durable().unwrap();
        assert_eq!(store.reopen_adopting_for_test().read(&legacy).unwrap(), b"legacy pending data");
    }

    #[test]
    fn independent_owner_cursor_commits_survive_reopen() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let mut first = OwnedWriter::default();
        let mut second = OwnedWriter::default();
        first.roll(root, 0, 1).unwrap();
        second.roll(root, 42, 2).unwrap();
        first.roll(root, 0, 3).unwrap();
        let store = BlockStore::new(root);
        assert!(
            store.slab_descriptors().iter().all(|slab| ![1, 2, 3].contains(&slab.block_slab_id)),
            "the open builds no row for a slab reserved for a shard"
        );
        drop(store);
        // Each shard's rows as its adoption builds them: from the files themselves.
        let rows = [(0, 1), (42, 2), (0, 3)].map(|(owner, id)| inspected_owned_row(root, owner, id));
        let find = |id: u64| rows.iter().find(|slab| slab.block_slab_id == id).unwrap();

        assert!(OwnedWriter::recover(root, 0, find(1)).is_err());
        assert_eq!(
            OwnedWriter::recover(root, 0, find(3))
                .unwrap()
                .current
                .unwrap()
                .id,
            3
        );
        assert_eq!(
            OwnedWriter::recover(root, 42, find(2))
                .unwrap()
                .current
                .unwrap()
                .id,
            2
        );
    }

    #[test]
    fn concurrent_writers_sync_roll_reopen_and_keep_each_active_slab() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let (first, second) = std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                store
                    .append_block_of_object_for_shard(0, b"first", None, None, 0)
                    .unwrap()
            });
            let second = scope.spawn(|| {
                store
                    .append_block_of_object_for_shard(42, b"second", None, None, 0)
                    .unwrap()
            });
            (first.join().unwrap(), second.join().unwrap())
        });
        assert_ne!(first.block_slab_id(), second.block_slab_id());
        let rolled = store.roll_slab_for_shard(0).unwrap();
        assert_eq!(rolled.previous_block_slab_id, first.block_slab_id());
        store.sync_durable().unwrap();
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"first");
        assert_eq!(reopened.read(&second).unwrap(), b"second");
        let active = reopened.active_block_slab_ids();
        assert!(active.contains(&rolled.new_block_slab_id));
        assert!(active.contains(&second.block_slab_id()));
        assert!(!active.contains(&first.block_slab_id()));
        let retention = reopened
            .gc_slabs_before_with_live_refs(u64::MAX, [first.block_slab_id()])
            .unwrap();
        assert!(retention
            .retained_current_block_slab_ids
            .contains(&rolled.new_block_slab_id));
        assert!(retention
            .retained_current_block_slab_ids
            .contains(&second.block_slab_id()));
        let same = reopened
            .append_block_of_object_for_shard(42, b"after reopen", None, None, 0)
            .unwrap();
        assert_eq!(same.block_slab_id(), second.block_slab_id());
    }

    #[test]
    fn damaged_owned_header_cannot_reopen_as_a_legacy_writer() {
        for keep_manifest in [false, true] {
            for length in 0..=OWNED_SLAB_HEADER_LEN {
                let root = tempfile::tempdir().unwrap();
                let root = root.path();
                let store = BlockStore::new(root);
                let id = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
                store
                    .catalog()
                    .persist_slab_manifest_counted()
                    .unwrap();
                let meta = store.shard_slab_catalog(7);
                drop(store);
                if !keep_manifest {
                    slab_index::legacy(root);
                }
                let path = slab_path_of(root, Some(7), id);
                let mut header = fs::read(&path).unwrap();
                header.truncate(length);
                if length == OWNED_SLAB_HEADER_LEN {
                    header[0] ^= 1;
                }
                fs::write(&path, &header).unwrap();
                // The open reads no owned slab, so it opens; the damage refuses the shard's load.
                let reopened = BlockStore::new(root);
                assert!(reopened.adopt_shard_slabs(7, &meta).is_err());
                assert!(reopened
                    .append_block_of_object_for_shard(7, b"owner attempt", None, None, 0,)
                    .is_err());
                // The legacy writer never takes the damaged slab's id, and the collector never
                // touches a bound slab no shard has adopted.
                if let Ok(legacy) = reopened.append(b"legacy attempt") {
                    assert_ne!(legacy.block_slab_id(), id);
                }
                let _ = reopened.gc_slabs_before_with_live_refs(u64::MAX, []);
                assert_eq!(fs::read(path).unwrap(), header);
            }
        }
    }

    #[test]
    fn owned_reopen_preserves_a_damaged_record_and_every_later_record() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let append = |bytes: &[u8]| {
            store
                .append_block_of_object_for_shard(7, bytes, None, None, 0)
                .unwrap()
        };
        let first = append(b"first");
        let middle = append(b"middle");
        let last = append(b"last");
        store.sync_durable().unwrap();
        let meta = store.shard_slab_catalog(7);
        drop(store);
        assert_eq!(first.block_slab_id(), last.block_slab_id());
        let path = slab_path_of(root, Some(7), middle.block_slab_id());
        let mut damaged = fs::read(&path).unwrap();
        damaged[(middle.offset() + middle.length() - 1) as usize] ^= 1;
        fs::write(&path, &damaged).unwrap();
        let reopened = BlockStore::new(root);
        // The damaged record lies inside the durable cursor, so the shard cannot resume writing
        // there and its load is refused; nothing truncates or rewrites the slab.
        assert!(reopened.adopt_shard_slabs(7, &meta).is_err());
        assert!(reopened.read(&middle).is_err());
        assert!(reopened.append_block_of_object_for_shard(7, b"refused", None, None, 1).is_err());
        assert_eq!(fs::read(&path).unwrap(), damaged);
        assert!(reopened.catalog().namespace.binds_root(middle.block_slab_id()), "the slab stays bound");
        assert!(reopened.slab_descriptors().iter().all(|slab| slab.block_slab_id != middle.block_slab_id()),
            "a refused adoption leaves no row the collector could act on");
    }

    fn zero_slab_file(root: &Path, id: u64) {
        let path = crate::block_store::slab_ids::locate_slab_file(root, id);
        let len = fs::metadata(&path).unwrap().len() as usize;
        fs::write(&path, vec![0; len]).unwrap();
    }

    /// What reopen recorded: the store-level error, the shards still to adopt, and the writers.
    fn recovery_state(store: &BlockStore) -> String {
        let state = store.owned_directory.read();
        format!("store={:?} unadopted={:?} writers={:?}", state.recovery_error, state.unadopted,
            state.writers.keys().collect::<Vec<_>>())
    }

    /// Each shard's owned rows from `store`, by shard.
    fn metas_by_shard(store: &BlockStore) -> BTreeMap<u64, Vec<crate::index_log::SlabCatalogEntry>> {
        store.shard_metas_for_test().into_iter().collect()
    }

    #[test]
    fn a_zeroed_writing_slab_fences_only_its_own_shard() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let damaged = store.append_block_of_object_for_shard(7, b"seven", None, None, 0).unwrap();
        let intact = store.append_block_of_object_for_shard(9, b"nine", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let metas = metas_by_shard(&store);
        drop(store);
        assert_ne!(damaged.block_slab_id(), intact.block_slab_id());
        zero_slab_file(root, damaged.block_slab_id());

        let reopened = BlockStore::new(root);
        // The damaged shard's load is refused; the other shard loads, reads and keeps writing.
        assert!(reopened.adopt_shard_slabs(7, &metas[&7]).is_err(), "{}", recovery_state(&reopened));
        reopened.adopt_shard_slabs(9, &metas[&9]).unwrap();
        let state = recovery_state(&reopened);
        assert_eq!(reopened.read(&intact).unwrap(), b"nine", "{state}");
        let later = reopened.append_block_of_object_for_shard(9, b"nine again", None, None, 1)
            .unwrap_or_else(|error| panic!("shard 9 append: {error}; {state}"));
        assert_eq!(reopened.read(&later).unwrap(), b"nine again");
        // The zeroed slab answers an error, never bytes, and its own shard is refused.
        let zeroed = reopened.read(&damaged);
        assert!(zeroed.is_err(), "zeroed slab read {zeroed:?}; {state}");
        assert!(reopened.append_block_of_object_for_shard(7, b"seven again", None, None, 1).is_err(), "{state}");
        // The whole-store barrier covers the loaded shards and does not wait on the refused one.
        reopened.sync_durable().unwrap_or_else(|error| panic!("whole-store barrier: {error}; {state}"));
    }

    #[test]
    fn a_zeroed_sealed_slab_refuses_only_its_own_shards_load() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let old = store.append_block_of_object_for_shard(7, b"old", None, None, 0).unwrap();
        store.roll_slab_for_shard(7).unwrap();
        let new = store.append_block_of_object_for_shard(7, b"new", None, None, 1).unwrap();
        let other = store.append_block_of_object_for_shard(9, b"other", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let metas = store.shard_metas_for_test();
        drop(store);
        assert_ne!(old.block_slab_id(), new.block_slab_id());
        zero_slab_file(root, old.block_slab_id());
        let on_disk = fs::read(slab_path_of(root, Some(7), old.block_slab_id())).unwrap();
        assert!(on_disk.iter().all(|byte| *byte == 0), "the slab file was not zeroed");

        // The zeroed header no longer names shard 7, so shard 7's load is refused and none of its
        // slabs is served; shard 9 loads and keeps reading and writing.
        let metas: BTreeMap<_, _> = metas.into_iter().collect();
        let reopened = BlockStore::new(root);
        assert!(reopened.adopt_shard_slabs(7, &metas[&7]).is_err(), "{}", recovery_state(&reopened));
        reopened.adopt_shard_slabs(9, &metas[&9]).unwrap();
        let state = recovery_state(&reopened);
        assert_eq!(reopened.read(&other).unwrap(), b"other", "{state}");
        let zeroed = reopened.read(&old);
        assert!(zeroed.is_err(), "zeroed slab read {zeroed:?} at {old:?}; {state}");
        assert!(reopened.read(&new).is_err(), "a refused shard's slabs are not served; {state}");
        // Another shard keeps writing.
        let next = reopened.append_block_of_object_for_shard(9, b"next", None, None, 1)
            .unwrap_or_else(|error| panic!("shard 9 append: {error}; {state}"));
        assert_eq!(reopened.read(&next).unwrap(), b"next");
    }

    /// Put a directory where a file was, so every read of it fails whatever the permissions.
    fn make_unreadable(path: &Path) {
        fs::remove_file(path).unwrap();
        fs::create_dir(path).unwrap();
    }

    /// Reopen: the store itself is up, exactly `fenced` cannot adopt its slabs, and shard 9
    /// adopts and still writes.
    fn assert_only_fenced(
        reopened: &BlockStore,
        metas: &BTreeMap<u64, Vec<crate::index_log::SlabCatalogEntry>>,
        fenced: u64,
    ) {
        assert!(reopened.owned_directory.read().recovery_error.is_none(),
            "the store must open: {}", recovery_state(reopened));
        assert!(reopened.adopt_shard_slabs(fenced, &metas[&fenced]).is_err(),
            "shard {fenced} must not load: {}", recovery_state(reopened));
        reopened.adopt_shard_slabs(9, &metas[&9])
            .unwrap_or_else(|error| panic!("shard 9 adopts: {error}; {}", recovery_state(reopened)));
        let state = recovery_state(reopened);
        let next = reopened.append_block_of_object_for_shard(9, b"nine again", None, None, 1)
            .unwrap_or_else(|error| panic!("shard 9 append: {error}; {state}"));
        assert_eq!(reopened.read(&next).unwrap(), b"nine again");
        assert!(reopened.append_block_of_object_for_shard(fenced, b"refused", None, None, 9).is_err(), "{state}");
    }

    #[test]
    fn an_unreadable_reservation_fences_only_the_shard_its_slab_names() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let seven = store.append_block_of_object_for_shard(7, b"seven", None, None, 0).unwrap();
        let nine = store.append_block_of_object_for_shard(9, b"nine", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let metas = metas_by_shard(&store);
        drop(store);
        make_unreadable(&reservation_path(root, seven.block_slab_id()));

        let reopened = BlockStore::new(root);
        assert_only_fenced(&reopened, &metas, 7);
        assert_eq!(reopened.read(&nine).unwrap(), b"nine", "{}", recovery_state(&reopened));
    }

    /// The open reads no reservation, so it opens; a damaged reservation whose slab header names
    /// no shard is still pinned on the shard whose directory holds the slab, and only that
    /// shard's load is refused.
    #[test]
    fn an_unreadable_reservation_whose_slab_names_no_shard_refuses_the_shard_holding_it() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let seven = store.append_block_of_object_for_shard(7, b"seven", None, None, 0).unwrap();
        let nine = store.append_block_of_object_for_shard(9, b"nine", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let metas = metas_by_shard(&store);
        drop(store);
        make_unreadable(&reservation_path(root, seven.block_slab_id()));
        zero_slab_file(root, seven.block_slab_id());

        let reopened = BlockStore::new(root);
        assert_only_fenced(&reopened, &metas, 7);
        assert_eq!(reopened.read(&nine).unwrap(), b"nine", "{}", recovery_state(&reopened));
    }

    #[test]
    fn a_quarantined_slab_that_cannot_be_read_fences_only_its_owner() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let old = store.append_block_of_object_for_shard(7, b"retire", None, None, 0).unwrap().block_slab_id();
        store.roll_slab_for_shard(7).unwrap();
        let nine = store.append_block_of_object_for_shard(9, b"nine", None, None, 0).unwrap();
        let removal = store.gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, []).unwrap();
        assert!(!removal.delayed_destroy_block_slab_ids.contains(&nine.block_slab_id()), "{removal:?}");
        assert!(removal.delayed_destroy_block_slab_ids.contains(&old), "{removal:?}");
        store.sync_durable().unwrap();
        let metas = metas_by_shard(&store);
        drop(store);
        let quarantined: Vec<_> = fs::read_dir(delayed_destroy_dir(root)).unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_file())
            .collect();
        assert_eq!(quarantined.len(), 1, "{quarantined:?}");
        // The quarantined file is a hard-linked alias the namespace checks by inode, so it is cut
        // short in place rather than replaced: same file, a header that can no longer be read.
        fs::OpenOptions::new().write(true).open(&quarantined[0]).unwrap().set_len(4).unwrap();

        let reopened = BlockStore::new(root);
        assert_only_fenced(&reopened, &metas, 7);
        assert_eq!(reopened.read(&nine).unwrap(), b"nine", "{}", recovery_state(&reopened));
    }

    #[test]
    fn first_owned_append_retries_directory_creation() {
        let root = tempfile::tempdir().unwrap();
        let parent = root.path().join("parent");
        fs::write(&parent, b"temporarily blocked").unwrap();
        let store = BlockStore::new(parent.join("store"));
        assert!(store
            .append_block_of_object_for_shard(0, b"retry", None, None, 0)
            .is_err());
        fs::remove_file(parent).unwrap();
        let address = store
            .append_block_of_object_for_shard(0, b"retry", None, None, 0)
            .unwrap();
        assert_eq!(store.read(&address).unwrap(), b"retry");
    }

    #[test]
    fn damaged_imported_header_is_detected_after_manifest_loss() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let mut header = encode_slab_owner(17, 42);
        store
            .install_transferred_slab(17, &header, Some(42))
            .unwrap();
        let meta = store.shard_slab_catalog(42);
        drop(store);
        assert!(!slab_manifest_path(root).exists());
        let path = slab_path_of(root, Some(42), 17);
        header[0] ^= 1;
        fs::write(&path, header).unwrap();
        // The open reads no owned slab; the owning shard's load reads the header and refuses.
        let reopened = BlockStore::new(root);
        assert!(reopened.adopt_shard_slabs(42, &meta).is_err());
        if let Ok(legacy) = reopened.append(b"legacy attempt") {
            assert_ne!(legacy.block_slab_id(), 17, "the legacy writer never takes an owned slab's id");
        }
        let _ = reopened.gc_slabs_before_with_live_refs(u64::MAX, []);
        assert_eq!(fs::read(path).unwrap(), header);
    }

    #[test]
    fn lazy_checkpoint_reservation_refuses_unaddressable_ids() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = store.append(b"first").unwrap();
        let active = store.current_block_slab_id();
        let slabs = store.slab_ids().unwrap();
        for limit in [MAX_ADDRESSABLE_BLOCK_SLAB_ID, u64::MAX] {
            assert!(store.reserve_lazy_checkpoint_range(limit, 0).is_err());
            assert_eq!(store.current_block_slab_id(), active);
            assert_eq!(store.slab_ids().unwrap(), slabs);
        }
        let second = store.append(b"second").unwrap();
        assert_eq!(second.block_slab_id(), active);
        store.sync_durable().unwrap();
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"first");
        assert_eq!(reopened.read(&second).unwrap(), b"second");
    }

    #[test]
    fn same_owner_and_id_cannot_replace_a_different_slab() {
        let root_a = tempfile::tempdir().unwrap();
        let root_b = tempfile::tempdir().unwrap();
        let destination = tempfile::tempdir().unwrap();
        let source_a = BlockStore::new(root_a.path());
        let source_b = BlockStore::new(root_b.path());
        let receiver = BlockStore::new(destination.path());
        let first = source_a
            .append_block_of_object_for_shard(42, b"first", None, None, 0)
            .unwrap();
        let second = source_b
            .append_block_of_object_for_shard(42, b"other", None, None, 0)
            .unwrap();
        let id = first.block_slab_id();
        assert_eq!(id, second.block_slab_id());
        source_a.sync_durable().unwrap();
        source_b.sync_durable().unwrap();
        let (first_bytes, owner) = source_a.read_slab_for_transfer(id).unwrap();
        let (second_bytes, second_owner) = source_b.read_slab_for_transfer(id).unwrap();
        assert_eq!(owner, Some(42));
        assert_eq!(owner, second_owner);
        receiver.install_transferred_slab(id, &first_bytes, owner).unwrap();

        let mut snapshot = BlockStoreReadSnapshot::new(&receiver);
        snapshot.pin(receiver.capture_slab_read(id).unwrap()).unwrap();
        assert!(receiver.install_transferred_slab(id, &second_bytes, owner).is_err());
        assert_eq!(receiver.read(&first).unwrap(), b"first");
        drop(snapshot);
        assert!(receiver.install_transferred_slab(id, &second_bytes, owner).is_err());
        receiver.install_transferred_slab(id, &first_bytes, owner).unwrap();

        let reopened = receiver.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"first");
        assert_eq!(reopened.read_slab(id).unwrap(), first_bytes);
    }

    #[test]
    fn rebind_of_a_sealed_legacy_slab_does_not_write_a_reservation() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let legacy = store.append(b"legacy").unwrap();
        let id = legacy.block_slab_id();
        store.roll_slab().unwrap();
        let path = slab_path(root, id);
        let before = fs::read(&path).unwrap();
        assert!(store
            .install_transferred_slab(id, &encode_slab_owner(id, 42), Some(42))
            .is_err());
        assert!(!reservation_path(root, id).exists());
        assert_eq!(fs::read(path).unwrap(), before);
        drop(store);

        let reopened = BlockStore::new(root);
        assert_eq!(reopened.read(&legacy).unwrap(), b"legacy");
        reopened
            .append_block_of_object_for_shard(42, b"new", None, None, 0)
            .unwrap();
    }

    #[test]
    fn quarantined_slab_keeps_its_owner_until_physical_purge() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let first = store
            .append_block_of_object_for_shard(7, b"retire", None, None, 0)
            .unwrap();
        let old = first.block_slab_id();
        let current = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        let removal = store
            .gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, [])
            .unwrap();
        assert!(removal.delayed_destroy_block_slab_ids.contains(&old));
        assert!(reservation_path(root, old).exists());
        let meta = store.shard_slab_catalog(7);
        drop(store);
        slab_index::legacy(root);

        // The quarantined slab's row is shard 7's: the open does not rebuild it, and shard 7's
        // load brings it back with its owner from the shard's meta.
        let reopened = BlockStore::new(root);
        assert!(reopened.slab_descriptors().iter().all(|slab| slab.block_slab_id != old));
        reopened.adopt_shard_slabs(7, &meta).unwrap();
        assert!(reopened.slab_descriptors().iter().any(|slab| {
            slab.block_slab_id == old
                && slab.owner_shard_id == Some(7)
                && slab.state == BlockStoreSlabState::DelayedDestroy
        }));
        let purge = reopened.purge_delayed_destroy_slabs_checked(0, []).unwrap();
        assert!(purge.purged_block_slab_ids.contains(&old));
        assert!(!reservation_path(root, old).exists());
        assert!(reservation_path(root, current).exists());
    }

    #[test]
    fn index_cut_is_checkpointed_in_the_independent_cursor() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let address = append_deferred(&store, 7, b"index-bound block");
        let writer = store.owned_directory.existing(7).unwrap().unwrap();
        let staged = store.owned_directory.lock_writer(&writer).stage_sync(root).unwrap().unwrap();
        staged.file.sync_data().unwrap();
        let cut = staged.offset;
        drop(staged);
        drop(writer);
        let metas = store.shard_metas_for_test();
        let (_, rows) = metas.iter().find(|(owner, _)| *owner == 7).unwrap();
        let cuts = BTreeMap::from([(address.block_slab_id(), cut)]);
        let cursor = cursor_path(root, 7);
        assert!(durable_cursor_offset(&fs::read(&cursor).unwrap()).unwrap() < cut);
        drop(store);

        let store = BlockStore::new(root);
        store.adopt_shard_slabs_with_index_cuts(7, rows, &cuts).unwrap();
        store.checkpoint_index_slab_cut(7).unwrap();
        assert_eq!(durable_cursor_offset(&fs::read(&cursor).unwrap()).unwrap(), cut);
    }

    #[test]
    fn recovered_index_cut_refuses_a_missing_or_older_cursor() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let first = append_deferred(&store, 7, b"committed block");
        store.sync_durable().unwrap();
        let metas = store.shard_metas_for_test();
        let (_, rows) = metas.iter().find(|(owner, _)| *owner == 7).unwrap();
        let cursor = cursor_path(root, 7);
        drop(store);

        let store = BlockStore::new(root);
        let newer = BTreeMap::from([(first.block_slab_id() + 1, 4096)]);
        assert!(store.adopt_shard_slabs_with_index_cuts(7, rows, &newer).is_err());
        drop(store);

        fs::remove_file(&cursor).unwrap();
        let store = BlockStore::new(root);
        let cuts = BTreeMap::from([(first.block_slab_id(), 4096)]);
        assert!(store.adopt_shard_slabs_with_index_cuts(7, rows, &cuts).is_err());
        assert!(!cursor.exists());
    }

    #[test]
    fn owner_reopen_preserves_a_short_tail_below_the_index_cut() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let first = store.append_block_of_object_for_shard(0, b"committed", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let metas = store.shard_metas_for_test();
        let path = slab_path_of(root, Some(0), first.block_slab_id());
        drop(store);

        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"TB\x00").unwrap();
        file.sync_all().unwrap();
        drop(file);
        let before = fs::read(&path).unwrap();
        let cuts = BTreeMap::from([(first.block_slab_id(), before.len() as u64)]);
        let store = BlockStore::new(root);
        let (_, rows) = metas.iter().find(|(owner, _)| *owner == 0).unwrap();
        let result = store.adopt_shard_slabs_with_index_cuts(0, rows, &cuts);
        assert!(result.is_err(), "a short tail below a durable index cut is not repairable");
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[test]
    fn owner_reopen_repairs_only_the_incomplete_tail_beyond_committed_data() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let first = store
            .append_block_of_object_for_shard(0, b"committed", None, None, 0)
            .unwrap();
        store.sync_durable().unwrap();
        let metas = store.shard_metas_for_test();
        drop(store);
        let path = slab_path_of(root, Some(0), first.block_slab_id());
        let committed = fs::read(&path).unwrap();
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"TB\x00").unwrap();
        file.sync_all().unwrap();
        drop(file);

        let reopened = BlockStore::new(root);
        assert_eq!(fs::read(&path).unwrap(), [&committed[..], &b"TB\x00"[..]].concat(), "the open repairs nothing");
        let reopened = reopened.adopted_for_test(&metas);
        assert_eq!(fs::read(path).unwrap(), committed);
        assert_eq!(reopened.read(&first).unwrap(), b"committed");
        let next = reopened
            .append_block_of_object_for_shard(0, b"next", None, None, 1)
            .unwrap();
        assert_eq!(next.block_slab_id(), first.block_slab_id());
        assert_eq!(next.offset(), committed.len() as u64);
    }

    #[test]
    fn recovery_repairs_short_payloads_but_keeps_complete_corrupt_records() {
        for missing_bytes in [0, 1, 12] {
            let root = tempfile::tempdir().unwrap();
            let root = root.path();
            let store = BlockStore::new(root);
            let first = store
                .append_block_of_object_for_shard(0, b"committed", None, None, 0)
                .unwrap();
            store.sync_durable().unwrap();
            let meta = store.shard_slab_catalog(0);
            drop(store);
            let path = slab_path_of(root, Some(0), first.block_slab_id());
            let committed = fs::read(&path).unwrap();
            let mut incomplete =
                encode_block_record(b"second frame", 1, None, None, BlockStoreOptions::default())
                    .unwrap()
                    .bytes;
            incomplete.truncate(incomplete.len() - missing_bytes);
            if missing_bytes == 0 {
                *incomplete.last_mut().unwrap() ^= 1;
            }
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(&incomplete).unwrap();
            file.sync_all().unwrap();
            drop(file);
            let reopened = BlockStore::new(root);
            if missing_bytes == 0 {
                // A complete record past the cursor that fails its check is not an interrupted
                // append: the shard's load is refused and the slab is left as it is.
                assert!(reopened.adopt_shard_slabs(0, &meta).is_err());
                assert!(reopened.append_block_of_object_for_shard(0, b"refused", None, None, 1).is_err());
                assert_eq!(fs::read(path).unwrap(), [committed, incomplete].concat());
            } else {
                reopened.adopt_shard_slabs(0, &meta).unwrap();
                assert_eq!(reopened.read(&first).unwrap(), b"committed");
                assert_eq!(fs::read(path).unwrap(), committed);
                let next = reopened
                    .append_block_of_object_for_shard(0, b"after repair", None, None, 1)
                    .unwrap();
                assert_eq!(next.offset(), committed.len() as u64);
            }
        }
    }

    #[test]
    fn prepare_allocates_initial_owner_cursor_and_idle_syncs_do_no_manifest_work() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let target = 1 << 30;
        let first = store
            .prepare_next_slab_for_shard(0, target)
            .unwrap()
            .unwrap();
        let second = store
            .prepare_next_slab_for_shard(42, target)
            .unwrap()
            .unwrap();
        assert_ne!(first.new_block_slab_id, second.new_block_slab_id);
        assert!(store
            .prepare_next_slab_for_shard(0, target)
            .unwrap()
            .is_none());
        assert!(store
            .prepare_next_slab_for_shard(42, target)
            .unwrap()
            .is_none());
        let first_address = store
            .append_block_of_object_for_shard(0, b"prepared", None, None, 0)
            .unwrap();
        assert_eq!(first_address.block_slab_id(), first.new_block_slab_id);
        store.sync_durable().unwrap();
        let writes = store.stats().slab_manifest_writes;
        store.sync_durable().unwrap();
        store.sync_durable().unwrap();
        assert_eq!(store.stats().slab_manifest_writes, writes);
    }

    #[test]
    fn interrupted_reservation_names_are_never_reused_after_reopen() {
        let id = 1;
        let header = encode_slab_owner(id, 7);
        for interrupted in [&header[..], &header[..3]] {
            let root = tempfile::tempdir().unwrap();
            let temp = reservation_path(root.path(), id).with_extension("writing");
            let mut file = File::create(&temp).unwrap();
            file.write_all(interrupted).unwrap();
            file.sync_all().unwrap();
            sync_writer_directory(root.path()).unwrap();
            drop(file);

            let store = BlockStore::new(root.path());
            let owned = store.append_block_of_object_for_shard(7, b"owned", None, None, 0).unwrap();
            assert!(owned.block_slab_id() > id);
            let legacy = store.append(b"legacy").unwrap();
            assert_ne!(legacy.block_slab_id(), id);
            store.sync_durable().unwrap();
            assert_eq!(fs::read(&temp).unwrap(), interrupted);
            assert!(!reservation_path(root.path(), id).exists());
            assert!(!slab_path(root.path(), id).exists());

            let reopened = store.reopen_adopting_for_test();
            assert_eq!(reopened.read(&owned).unwrap(), b"owned");
            assert_eq!(reopened.read(&legacy).unwrap(), b"legacy");
        }
    }

    #[test]
    fn prepare_retries_the_cursor_barrier_before_reporting_room() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = store.append_block_of_object_for_shard(7, b"before", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let before = store.active_block_slab_ids();

        FAIL_CURSOR_DIRECTORY_SYNC.with(|fail| fail.set(true));
        assert!(store.roll_slab_for_shard(7).is_err());
        let active = store.active_block_slab_ids();
        let pending = *active.difference(&before).next().unwrap();
        FAIL_CURSOR_DIRECTORY_SYNC.with(|fail| fail.set(true));
        assert!(store.prepare_next_slab_for_shard(7, u64::MAX).is_err());
        assert!(matches!(store.capture_slab_read(pending), Err(BlockStoreError::SlabReadUnavailable { .. })));

        assert!(store.prepare_next_slab_for_shard(7, u64::MAX).unwrap().is_none());
        store.capture_slab_read(pending).unwrap();
        assert!(!store.active_block_slab_ids().contains(&first.block_slab_id()));
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&first).unwrap(), b"before");
        assert!(reopened.active_block_slab_ids().contains(&pending));
    }

    #[test]
    fn failed_owner_roll_releases_only_resolved_reservations() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let first = store
            .append_block_of_object_for_shard(7, b"first", None, None, 0)
            .unwrap();
        store.sync_durable().unwrap();
        let before = store.active_block_slab_ids();
        let blocked = cursor_path(root, 7).with_extension("tmp");
        fs::create_dir(&blocked).unwrap();
        assert!(store.roll_slab_for_shard(7).is_err());
        assert_eq!(store.active_block_slab_ids(), before);
        fs::remove_dir(blocked).unwrap();

        FAIL_CURSOR_DIRECTORY_SYNC.with(|fail| fail.set(true));
        assert!(store.roll_slab_for_shard(7).is_err());
        let unresolved = store.active_block_slab_ids();
        assert_eq!(unresolved.len(), before.len() + 1);
        assert!(unresolved.contains(&first.block_slab_id()));
        let pending = *unresolved.difference(&before).next().expect("failed roll must expose a new pending incarnation");
        assert!(matches!(store.capture_slab_read(pending), Err(BlockStoreError::SlabReadUnavailable { .. })));
        store.sync_durable().unwrap();
        let resolved = store.active_block_slab_ids();
        assert_eq!(resolved.len(), before.len());
        assert!(!resolved.contains(&first.block_slab_id()));
        assert_eq!(store.read(&first).unwrap(), b"first");
        let mut retained = BlockStoreReadSnapshot::new(&store);
        retained.pin(store.capture_slab_read(pending).unwrap()).unwrap();
        assert_eq!(store.read_slab_for_transfer_retained(&retained, pending).unwrap().0,
            store.read_slab(pending).unwrap());
    }

    #[test]
    fn failed_slab_publication_preserves_reservation_and_writer_cursors() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let store = BlockStore::new(root);
        let outgoing = store
            .append_block_of_object_for_shard(0, b"outgoing", None, None, 0)
            .unwrap();
        let peer = store
            .append_block_of_object_for_shard(42, b"peer", None, None, 0)
            .unwrap();
        store.sync_durable().unwrap();

        let old_cursor = fs::read(cursor_path(root, 0)).unwrap();
        let peer_cursor = fs::read(cursor_path(root, 42)).unwrap();
        let active = store.active_block_slab_ids();
        let blocked_id = {
            let inner = store.inner.lock().unwrap();
            inner.owned_highest_id
                .max(inner.block_slab_id)
                .max(inner.slabs.last_key_value().map_or(0, |(id, _)| *id))
                + 1
        };
        // Fail the publication between writing the new incarnation and naming it.
        super::super::slab_operations::ERROR.with(|slot| slot.set(Some("identity_before_rename")));
        let failed = store.roll_slab_for_shard(0);
        super::super::slab_operations::ERROR.with(|slot| slot.set(None));
        assert!(matches!(
            failed,
            Err(BlockStoreError::Io(error)) if error.to_string().contains("injected slab identity_before_rename failure")
        ));
        assert!(!slab_path(root, blocked_id).exists());
        assert_eq!(stored_slab_owner(root, blocked_id).unwrap(), Some(0));
        assert_eq!(fs::read(cursor_path(root, 0)).unwrap(), old_cursor);
        assert_eq!(fs::read(cursor_path(root, 42)).unwrap(), peer_cursor);
        assert_eq!(store.active_block_slab_ids(), active);

        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&outgoing).unwrap(), b"outgoing");
        assert_eq!(reopened.read(&peer).unwrap(), b"peer");
        let retry = reopened.roll_slab_for_shard(0).unwrap();
        assert_eq!(retry.previous_block_slab_id, outgoing.block_slab_id());
        assert!(retry.new_block_slab_id > blocked_id);
        // Recovery rolls the failed install intent back but keeps the reservation of the id it
        // allocated; the id also stays under the durable high-water mark.
        assert_eq!(stored_slab_owner(root, blocked_id).unwrap(), Some(0));
        assert!(reopened
            .inner
            .lock()
            .unwrap()
            .namespace
            .highwater
            .is_some_and(|high| high >= blocked_id));
        assert_eq!(fs::read(cursor_path(root, 42)).unwrap(), peer_cursor);
        let current = reopened
            .append_block_of_object_for_shard(0, b"current", None, None, 0)
            .unwrap();
        assert_eq!(current.block_slab_id(), retry.new_block_slab_id);
        reopened.sync_durable().unwrap();

        let reopened = reopened.reopen_adopting_for_test();
        assert_eq!(reopened.read(&outgoing).unwrap(), b"outgoing");
        assert_eq!(reopened.read(&current).unwrap(), b"current");
        assert_eq!(reopened.read(&peer).unwrap(), b"peer");
        assert_eq!(fs::read(cursor_path(root, 42)).unwrap(), peer_cursor);
        let inner = reopened.inner.lock().unwrap();
        assert_eq!(inner.slabs.protected_ids(), BTreeSet::from([
            retry.new_block_slab_id, peer.block_slab_id(),
        ]));
    }

    #[test]
    fn colliding_file_prevents_roll_without_reclassifying_legacy_bytes() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::new(root);
        let current = store.roll_slab_for_shard(0).unwrap().new_block_slab_id;
        let collision = current + 1;
        let path = slab_path(root, collision);
        fs::write(&path, b"existing legacy file").unwrap();
        assert!(store.roll_slab_for_shard(0).is_err());
        assert!(!reservation_path(root, collision).exists());

        let reopened = store.reopen_adopting_for_test();
        let next = reopened
            .append_block_of_object_for_shard(0, b"new payload", None, None, 0)
            .unwrap();
        assert_eq!(next.block_slab_id(), current);
        assert_eq!(fs::read(path).unwrap(), b"existing legacy file");
    }

    /// Shards 7 and 9 each fill several slabs and leave data in the slab they are writing.
    /// Returns every address with its bytes, by shard.
    fn two_shards_over_several_slabs(store: &BlockStore) -> BTreeMap<u64, Vec<(ElementEntry, Vec<u8>)>> {
        let mut written: BTreeMap<u64, Vec<(ElementEntry, Vec<u8>)>> = BTreeMap::new();
        let mut write = |shard: u64, round: u8, ordinal: u32| {
            let mut bytes = vec![b'x'; 4096];
            bytes.extend_from_slice(format!("shard {shard} round {round} block {ordinal}").as_bytes());
            let address = store.append_block_of_object_for_shard(shard, &bytes, None, None, ordinal).unwrap();
            written.entry(shard).or_default().push((address, bytes));
        };
        for round in 0..3u8 {
            for shard in [7, 9] {
                for ordinal in 0..4 {
                    write(shard, round, ordinal);
                }
                store.roll_slab_for_shard(shard).unwrap();
            }
        }
        for shard in [7, 9] {
            for ordinal in 0..2 {
                write(shard, 3, ordinal);
            }
        }
        store.sync_durable().unwrap();
        written
    }

    #[test]
    fn a_store_opens_with_no_shards_slabs_until_each_shard_adopts_them() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let store = BlockStore::with_options(root, BlockStoreOptions {
            compression_enabled: false, ..BlockStoreOptions::default()
        });
        let written = two_shards_over_several_slabs(&store);
        let metas = metas_by_shard(&store);
        let positions = [7, 9].map(|shard| store.owned_slab_position_for_test(shard).expect("a writing slab"));
        // The smallest slab that holds a record: an open that read any of them read at least this.
        let smallest_written = store.slab_descriptors().iter()
            .filter(|slab| slab.owner_shard_id.is_some() && slab.first_block_id.is_some())
            .map(|slab| slab.physical_bytes)
            .min()
            .unwrap();
        drop(store);

        // The manifest the store wrote lists no owned row.
        let mut tally = BlockStoreReadTally::start();
        let manifest = crate::block_store::slab_manifest::load_slab_manifest_at(root, &mut tally).unwrap();
        assert!(manifest.values().all(|slab| slab.owner_shard_id.is_none()), "{:?}", manifest.snapshot());
        for (address, _) in written.values().flatten() {
            assert!(!manifest.contains_key(&address.block_slab_id()), "owned slab {} in the manifest", address.block_slab_id());
        }

        // The open builds no owned row and reads no owned slab.
        let reopened = BlockStore::new(root);
        assert!(reopened.slab_descriptors().iter().all(|slab| slab.owner_shard_id.is_none()),
            "{:?}", reopened.slab_descriptors());
        assert!(reopened.shard_slab_owners().is_empty());
        let (open_bytes, open_reads) = reopened.open_file_read_counts();
        assert!(open_bytes < smallest_written,
            "the open read {open_bytes} bytes in {open_reads} reads; an owned slab is at least {smallest_written}");
        // Neither shard reads or writes before it adopts.
        assert!(reopened.read(&written[&7][0].0).is_err());
        assert!(reopened.append_block_of_object_for_shard(7, b"too early", None, None, 9).is_err());

        // Shard 7 adopts: its rows and its writer are back, its blocks read, and shard 9 has none.
        reopened.adopt_shard_slabs(7, &metas[&7]).unwrap();
        let ids = |rows: &[crate::index_log::SlabCatalogEntry]| {
            rows.iter().map(|row| row.block_slab_id).collect::<BTreeSet<_>>()
        };
        assert_eq!(reopened.shard_slab_ids(7).into_iter().collect::<BTreeSet<_>>(), ids(&metas[&7]));
        assert!(reopened.shard_slab_ids(9).is_empty());
        assert_eq!(reopened.owned_slab_position_for_test(7), Some(positions[0]), "the writer resumes at its cursor");
        for (address, bytes) in &written[&7] {
            assert_eq!(&reopened.read(address).unwrap(), bytes);
        }
        assert!(reopened.read(&written[&9][0].0).is_err());
        assert!(reopened.append_block_of_object_for_shard(9, b"still too early", None, None, 9).is_err());

        // Shard 9 adopts from a meta whose writer slab row lags the file. The meta carries no
        // readable prefix, so the row's size and verified prefix must come from reading the file.
        let (writer, offset) = positions[1];
        let mut stale = metas[&9].clone();
        for row in stale.iter_mut().filter(|row| row.block_slab_id == writer) {
            row.physical_bytes = 0;
            row.last_block_id = None;
        }
        reopened.adopt_shard_slabs(9, &stale).unwrap();
        let row = reopened.slab_descriptors().into_iter().find(|slab| slab.block_slab_id == writer).unwrap();
        let on_disk = fs::metadata(slab_path_of(root, Some(9), writer)).unwrap().len();
        assert_eq!(on_disk, offset);
        assert_eq!((row.physical_bytes, row.readable_prefix_physical_bytes), (on_disk, on_disk));
        assert_eq!(row.last_block_id, Some(1), "the block range comes from the file");
        assert_eq!(reopened.owned_slab_position_for_test(9), Some(positions[1]));
        for (address, bytes) in &written[&9] {
            assert_eq!(&reopened.read(address).unwrap(), bytes);
        }

        // Both writers append where they stopped. A second adoption of shard 7 (a reload in the
        // same process) only refines its rows: recovering its writer again would be refused.
        let next = reopened.append_block_of_object_for_shard(9, b"nine resumes", None, None, 2).unwrap();
        assert_eq!((next.block_slab_id(), next.offset()), (writer, offset));
        reopened.adopt_shard_slabs(7, &metas[&7]).unwrap();
        let seven = reopened.append_block_of_object_for_shard(7, b"seven resumes", None, None, 2).unwrap();
        assert_eq!((seven.block_slab_id(), seven.offset()), positions[0]);
        assert_eq!(reopened.read(&seven).unwrap(), b"seven resumes");
    }

    #[test]
    fn a_reserved_slab_the_meta_does_not_list_is_adopted_from_its_file() {
        // An older checkpoint recorded a reservation and no meta row. Two reopens, one with the
        // row dropped from the meta and one with it listed as purged while the store still binds
        // the slab: either way the file is the record, so the shard loads and every key reads.
        for purged in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let root = root.path();
            let store = BlockStore::new(root);
            let written = two_shards_over_several_slabs(&store);
            let metas = metas_by_shard(&store);
            drop(store);

            let reopened = BlockStore::new(root);
            let dropped = written[&7][0].0.block_slab_id();
            assert!(reopened.catalog().namespace.binds_root(dropped));
            let mut meta = metas[&7].clone();
            if purged {
                for row in meta.iter_mut().filter(|row| row.block_slab_id == dropped) {
                    row.state = crate::index_log::SlabCatalogState::Purged;
                }
            } else {
                meta.retain(|row| row.block_slab_id != dropped);
                assert_eq!(meta.len() + 1, metas[&7].len());
            }
            reopened.adopt_shard_slabs(7, &meta).expect("an unlisted reserved slab is adopted from its file");
            let row = reopened
                .slab_descriptors()
                .into_iter()
                .find(|row| row.block_slab_id == dropped)
                .expect("the adopted slab has a row");
            assert_eq!(row.owner_shard_id, Some(7));
            assert_ne!(row.state, BlockStoreSlabState::Purged);
            assert!(row.physical_bytes > 0, "its size comes from the file");
            reopened.adopt_shard_slabs(9, &metas[&9]).unwrap();
            for (address, bytes) in written.values().flatten() {
                assert_eq!(&reopened.read(address).unwrap(), bytes);
            }
            let next = reopened.append_block_of_object_for_shard(7, b"after adoption", None, None, 9).unwrap();
            assert_eq!(reopened.read(&next).unwrap(), b"after adoption");
        }
    }
}
