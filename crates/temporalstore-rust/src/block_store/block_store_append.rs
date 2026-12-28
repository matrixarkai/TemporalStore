// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! BlockStore append/append_batch methods, split from block_store.rs.
use super::*;
use super::record::sha256_bytes;

#[cfg(test)]
thread_local! {
    static AFTER_NEXT_SYNC: std::cell::RefCell<Option<(usize, Box<dyn FnOnce()>)>> =
        std::cell::RefCell::new(None);
}


#[cfg(test)]
thread_local! {
    /// PLANT: the barrier fsyncs a writer's slab under that writer's lock again.
    /// `a_barrier_fsyncs_a_slab_with_its_writer_unlocked` must fail with it on.
    pub(crate) static FSYNC_UNDER_WRITER_LOCK_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// PLANT: the barrier clears a slab's dirty flag even when an append landed past the offset it
    /// synced. `an_append_made_during_a_barriers_fsync_is_left_dirty_for_the_next_barrier` must fail.
    pub(crate) static FINISH_SYNC_CLEARS_DIRTY_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Runs once on the barrier's thread at the moment a writer's slab is fsynced.
    pub(crate) static DURING_BARRIER_FSYNC: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// PLANT: a shard's barrier syncs every writer again, the store-wide shape it replaced.
    /// `a_shard_barrier_never_waits_on_another_shards_writer` must fail with it on.
    pub(crate) static SHARD_BARRIER_SYNCS_EVERY_WRITER_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn run_during_barrier_fsync() {
    if let Some(hook) = DURING_BARRIER_FSYNC.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

impl BlockStore {
    #[cfg(test)]
    pub(crate) fn with_during_next_sync_for_test<R>(
        &self,
        hook: impl FnOnce() + 'static,
        action: impl FnOnce() -> R,
    ) -> R {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                DURING_BARRIER_FSYNC.with(|slot| { slot.borrow_mut().take(); });
            }
        }
        DURING_BARRIER_FSYNC.with(|slot| {
            assert!(slot.borrow().is_none(), "nested barrier hook");
            *slot.borrow_mut() = Some(Box::new(hook));
        });
        let _reset = Reset;
        action()
    }

    #[cfg(test)]
    pub(crate) fn with_after_next_sync_for_test<R>(
        &self,
        after: impl FnOnce() + 'static,
        action: impl FnOnce() -> R,
    ) -> R {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                AFTER_NEXT_SYNC.with(|slot| *slot.borrow_mut() = None);
            }
        }
        AFTER_NEXT_SYNC.with(|slot| {
            let mut slot = slot.borrow_mut();
            assert!(slot.is_none());
            *slot = Some((self.store_id(), Box::new(after)));
        });
        let _reset = Reset;
        action()
    }

    /// Force durability for writes made under relaxed (bulk) mode: fsync the
    /// active slab's data and persist the extent manifest once. No-op when
    /// nothing was deferred (e.g. the live per-append-fsync path).
    pub fn sync_durable(&self) -> Result<(), BlockStoreError> {
        #[cfg(test)]
        crate::snapshot_probe::note_io_under_guard();
        #[cfg(test)]
        crate::snapshot_probe::note_store_wide_barrier();
        self.check_legacy_writer_callback()?;
        let owned_writers = self.owned_directory.snapshot()?;
        self.sync_durable_writers(owned_writers, true, false)
    }

    /// THE BARRIER ONE SHARD'S DUMP NEEDS: that shard's writer and the shared legacy writer, and no
    /// other shard's. A shard's image names blocks its own writer appended (a relocation destination
    /// is checked to belong to the selected writer, and slab files live in the shard's directory),
    /// so the store-wide barrier made one shard's dump take every other shard's writer lock across
    /// that writer's fsync, twice per dump, stalling appends on shards that were not dumping. The
    /// commit is per shard now, as a partition's stream commit is.
    pub fn sync_durable_shard(&self, shard_id: u64) -> Result<(), BlockStoreError> {
        #[cfg(test)]
        crate::snapshot_probe::note_io_under_guard();
        #[cfg(test)]
        if SHARD_BARRIER_SYNCS_EVERY_WRITER_FOR_PLANT.with(std::cell::Cell::get) {
            return self.sync_durable();
        }
        self.check_legacy_writer_callback()?;
        let writer = self.owned_directory.existing(shard_id)?;
        self.sync_durable_writers(writer, true, false)
    }

    pub(crate) fn sync_shard_for_index_cut(
        &self, shard_id: u64,
    ) -> Result<Option<crate::index_log::DurableSlabCut>, BlockStoreError> {
        self.check_legacy_writer_callback()?;
        let root = &self.read_view.root;
        let mut cut = None;
        if let Some(writer) = self.owned_directory.existing(shard_id)? {
            let staged = {
                let mut locked = self.owned_directory.lock_writer(&writer);
                let staged = locked.stage_index_cut(root)?;
                self.confirm_owned_cursor_if_pending(&mut locked)?;
                staged
            };
            match staged {
                owned_writer::StagedIndexCut::Clean => {}
                owned_writer::StagedIndexCut::Durable(durable_cut) => cut = Some(durable_cut),
                owned_writer::StagedIndexCut::Sync(staged) => {
                    staged.file.sync_data()?;
                    let mut locked = self.owned_directory.lock_writer(&writer);
                    cut = locked.finish_index_cut(root, staged)?;
                    self.confirm_owned_cursor_if_pending(&mut locked)?;
                }
            }
        }
        self.sync_durable_writers(None, true, false)?;
        Ok(cut)
    }

    pub(crate) fn sync_durable_shard_for_dump(&self, shard_id: u64) -> Result<(), BlockStoreError> {
        self.check_legacy_writer_callback()?;
        let writer = self.owned_directory.existing(shard_id)?;
        self.sync_durable_writers(writer, true, true)
    }

    /// Commit locally relocated destinations without waiting for unrelated writers.
    /// Whole images must use the complete barrier instead.
    pub(crate) fn sync_relocation_destinations<'a>(
        &self,
        shard_id: u64,
        destinations: impl IntoIterator<Item = &'a ElementEntry>,
    ) -> Result<(), BlockStoreError> {
        #[cfg(test)]
        crate::snapshot_probe::note_io_under_guard();
        let nonempty = {
            let inner = self.inner.lock().expect("block store lock poisoned");
            inner.check_owned_recovery()?;
            let mut nonempty = false;
            for destination in destinations {
                nonempty = true;
                if inner.slabs.get(&destination.block_slab_id())
                    .and_then(|slab| slab.owner_shard_id) != Some(shard_id)
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "relocation destination does not belong to the selected writer",
                    ).into());
                }
            }
            nonempty
        };
        let writer = if nonempty {
                Some(self.owned_directory.existing(shard_id)?.ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData,
                        "relocation destination writer is not loaded")
                })?)
        } else {
            None
        };
        self.sync_durable_writers(writer, false, false)
    }

    fn sync_durable_writers(
        &self,
        writers: impl IntoIterator<Item = Arc<owned_writer::OwnedWriterEntry>>,
        include_legacy: bool,
        overlap_cursor: bool,
    ) -> Result<(), BlockStoreError> {
        // THE DATA FSYNC RUNS OUTSIDE THE WRITER LOCK. The lock is taken to stage the barrier (the
        // directory sync and truncation it owes, a second handle, the offset written) and again to
        // publish the cursor at that offset; the slab's fsync in between holds nothing, so appends to
        // the writer continue while it runs.
        for writer in writers {
            #[cfg(test)]
            if FSYNC_UNDER_WRITER_LOCK_FOR_PLANT.with(std::cell::Cell::get) {
                let mut locked = self.owned_directory.lock_writer(&writer);
                run_during_barrier_fsync();
                locked.sync(&self.read_view.root)?;
                self.confirm_owned_cursor_if_pending(&mut locked)?;
                continue;
            }
            let mut staged = self.owned_directory.lock_writer(&writer).stage_sync(&self.read_view.root)?;
            if let Some(staged) = staged.as_mut() {
                #[cfg(test)]
                run_during_barrier_fsync();
                if overlap_cursor {
                    staged.sync_with_cursor(&self.read_view.root)?;
                } else {
                    staged.file.sync_data()?;
                }
            }
            let mut locked = self.owned_directory.lock_writer(&writer);
            locked.finish_sync(&self.read_view.root, staged)?;
            self.confirm_owned_cursor_if_pending(&mut locked)?;
        }
        if include_legacy {
            let _legacy = self.lock_legacy_writer()?;
            let mut inner = self.catalog();
            let dirty = inner.relaxed_dirty;
            if dirty {
                if let Some(backend) = self.read_view.slab_log.clone() {
                    let slab = inner.block_slab_id;
                    inner.unlocked(|| {
                        backend.sync(slab)?;
                        Ok(())
                    })?;
                } else {
                    let path = slab_path_of(&inner.root, None, inner.block_slab_id);
                    inner.unlocked(|| {
                        crate::served_storage::open_append_existing(&path)?.sync_data()?;
                        Ok(())
                    })?;
                }
            }
            if dirty || inner.manifest_requested > inner.manifest_committed {
                inner.persist_slab_manifest_counted()?;
                inner.relaxed_dirty = false;
            }
        }
        #[cfg(test)]
        {
            let after = AFTER_NEXT_SYNC.with(|slot| {
                let mut slot = slot.borrow_mut();
                if slot.as_ref().is_some_and(|(owner, _)| *owner == self.store_id()) {
                    slot.take().map(|(_, after)| after)
                } else {
                    None
                }
            });
            if let Some(after) = after {
                after();
            }
        }
        Ok(())
    }

    /// The slab target for a roll decision. On a slab log it is capped so the last record id of a
    /// slab still fits in the address word's low half.
    fn slab_target_bytes(&self) -> u64 {
        let target = effective_block_slab_target_bytes();
        if self.read_view.slab_log.is_some() {
            target.min(crate::durable_log::max_slab_log_target_bytes())
        } else {
            target
        }
    }

    pub fn append(&self, bytes: &[u8]) -> Result<ElementEntry, BlockStoreError> {
        self.append_with_object_id(bytes, None)
    }

    pub fn append_with_object_id(
        &self,
        bytes: &[u8],
        object_id: Option<u64>,
    ) -> Result<ElementEntry, BlockStoreError> {
        self.append_with_block_metadata(bytes, object_id, None)
    }

    pub fn append_with_block_metadata(
        &self,
        bytes: &[u8],
        object_id: Option<u64>,
        routing_bucket: Option<u32>,
    ) -> Result<ElementEntry, BlockStoreError> {
        self.append_block_of_object(bytes, object_id, routing_bucket, 0)
    }

    /// Append one block, saying which block of its object it is.
    ///
    /// The index is the caller's to know, because the caller is what holds the object: a block
    /// id is a position INSIDE an object here, not a number handed out across the whole store.
    /// That is what makes the id small, and it is what removes the store-wide counter -- and
    /// the walk that used to recover the counter by reading every block header in every slab.
    pub fn append_block_of_object(
        &self,
        bytes: &[u8],
        object_id: Option<u64>,
        routing_bucket: Option<u32>,
        block_ordinal: u32,
    ) -> Result<ElementEntry, BlockStoreError> {
        let mut retired = Vec::new();
        let _legacy = self.lock_legacy_writer()?;
        let mut inner = self.catalog();
        inner.check_owned_recovery()?;
        if !inner.root_created {
            let root = inner.root.clone();
            inner.unlocked(|| Ok(crate::served_storage::create_dir_all(&root)?))?;
            inner.root_created = true;
        }
        let slab_target_bytes = self.slab_target_bytes();
        let block_id = u64::from(block_ordinal);
        // ENCODED ONCE, INCLUDING ACROSS A ROLL. This used to re-encode the whole record after
        // rolling, to restamp the slab id it was landing in -- a slab id `encode_block_record`
        // then discarded, so the second call re-ran zstd over the same payload and produced
        // byte-identical bytes. Measured on this box at load 1.92, release build, 1,244-byte
        // soak-corpus payload compressing to a 418-byte record: 5,277 ns per encode against
        // 16,237 ns per append, and one roll per 2,568,760 appends at the shipped 1 GiB slab
        // target -- 1.3e-7 of append time, which is noise by any measure. It is removed because
        // it re-encoded for a field nothing keeps, not because it cost anything.
        let options = inner.owned_directory.options();
        let record = inner.unlocked(|| encode_block_record(bytes, block_id, object_id, routing_bucket, options))?;
        // A slab log reopened after a restart starts the write position at the log's own length.
        if let Some(backend) = self.read_view.slab_log.clone() {
            if inner.write_offset == 0 {
                let slab = inner.block_slab_id;
                inner.write_offset = inner.unlocked(|| Ok(backend.len(slab).unwrap_or(0)))?;
            }
        }
        if should_roll_before_append(
            inner.write_offset,
            record.bytes.len() as u64,
            slab_target_bytes,
        ) {
            roll_slab_inner(&mut inner, &mut retired)?;
        }
        if let Some(backend) = self.read_view.slab_log.clone() {
            // SLAB LOG MODE. One record is one log record, and the address's offset is the id the
            // log answers, which is not the previous offset plus the previous length: footers and
            // framing count. So the address is built AFTER the append, from what it answered.
            let slab = inner.block_slab_id;
            let record_len = record.bytes.len() as u64;
            // The per-write data-block sync is deferred to the dump: recovery replays the WAL tail.
            let (id, length) = inner.unlocked(|| {
                let id = backend.append(slab, &record.bytes)?;
                Ok((id, backend.len(slab)?))
            })?;
            let address = ElementEntry::try_from_parts(slab, id, record_len, Some(block_id), object_id)?;
            inner.write_offset = length;
            upsert_slab_after_append(&mut inner.slabs, slab, length, record.logical_len as u64, block_id);
            inner.relaxed_dirty = true;
            let compressed = record.compression == BlockRecordCompression::Zstd;
            self.write_accounting.add(1, address.length(), record.logical_len as u64,
                u64::from(compressed), if compressed { record.logical_len.saturating_sub(record.stored_len) as u64 } else { 0 });
            return Ok(address);
        }
        if inner.active_append_file.is_none() {
            let id = inner.block_slab_id;
            inner.unlocked(|| self.create_legacy_root(id))?;
            let path = slab_path_of(&inner.root, None, inner.block_slab_id);
            let file = inner.unlocked(|| Ok(crate::served_storage::open_append_existing(path)?))?;
            inner.active_append_file = Some(file);
        }
        // CHECKED, NOT SATURATED. The slab target is capped so `write_offset` fits in the
        // address word's low half, but the cap binds what a store may be CONFIGURED with, not
        // what a slab file on disk already is: a slab grown past 4 GiB under an older, uncapped
        // target is recovered into `write_offset` verbatim (`read.rs` sets it from the file's
        // length), and the very next append would record an offset that does not fit. Refusing
        // the write turns that into a failed append; truncating it would turn it into a block
        // that reads back as a different block.
        let address = ElementEntry::try_from_parts(inner.block_slab_id, inner.write_offset, record.bytes.len() as u64, Some(block_id), object_id)?;
        let mut file = inner.active_append_file.take().expect("active slab file");
        // Two INDEPENDENT relaxations:
        //  * `defer_data_sync` skips this record's data-block fdatasync. UNSAFE on the live
        //    path: the served index references blocks by (slab,offset,page_id) and recovery
        //    may skip WAL replay when the index anchor is current, leaving dangling refs to
        //    an un-synced block (verified data loss under SIGKILL). Only bulk backfill --
        //    which pins the replay anchor and re-drives the whole chunk -- may defer it.
        //  * `defer_manifest` defers the per-record extent-manifest persist (write-tmp +
        //    fsync + rename EVERY record -- barriers 5/6) to sync_durable()/slab-seal. SAFE
        //    even with blocks kept durable: the manifest is slab/GC metadata reconstructed
        //    by reconcile-on-open from the durable block records, never a read dependency.
        let result = inner.unlocked(|| {
            file.write_all(&record.bytes)?;
            Ok(())
        });
        inner.active_append_file = Some(file);
        result?;
        inner.write_offset += address.length();
        let block_slab_id = inner.block_slab_id;
        let write_offset = inner.write_offset;
        upsert_slab_after_append(
            &mut inner.slabs,
            block_slab_id,
            write_offset,
            record.logical_len as u64,
            block_id,
        );
        inner.relaxed_dirty = true;
        let compressed = record.compression == BlockRecordCompression::Zstd;
        self.write_accounting.add(1, address.length(), record.logical_len as u64,
            u64::from(compressed), if compressed { record.logical_len.saturating_sub(record.stored_len) as u64 } else { 0 });
        Ok(address)
    }

    pub fn append_batch_with_block_metadata(
        &self,
        mut records: Vec<BlockAppendRecord<'_>>,
    ) -> Result<Vec<ElementEntry>, BlockStoreError> {
        if records.len() == 1 {
            let (bytes, object_id, routing_bucket, ordinal) = records.pop().expect("one record");
            return self.append_block_of_object(bytes, object_id, routing_bucket, ordinal)
                .map(|address| vec![address]);
        }
        if self.read_view.slab_log.is_some() {
            // A slab log: only a record's own id reads it back, so a batch is one append each.
            let mut addresses = Vec::with_capacity(records.len());
            for (bytes, object_id, routing_bucket, ordinal) in records {
                addresses.push(self.append_block_of_object(bytes, object_id, routing_bucket, ordinal)?);
            }
            return Ok(addresses);
        }
        let mut retired = Vec::new();
        let _legacy = self.lock_legacy_writer()?;
        let mut file = None::<crate::served_storage::StorageFile>;
        let mut inner = self.catalog();
        inner.check_owned_recovery()?;
        if records.is_empty() {
            return Ok(Vec::new());
        }
        if !inner.root_created {
            let root = inner.root.clone();
            inner.unlocked(|| Ok(crate::served_storage::create_dir_all(&root)?))?;
            inner.root_created = true;
        }
        let slab_target_bytes = self.slab_target_bytes();
        let mut addresses = Vec::with_capacity(records.len());
        let mut writes = 0u64;
        let mut bytes_written = 0u64;
        let mut logical_bytes_written = 0u64;
        let mut compressed_records_written = 0u64;
        let mut compression_bytes_saved = 0u64;

        for (bytes, object_id, routing_bucket, block_ordinal) in records {
            let block_id = u64::from(block_ordinal);
            // Encoded once, including across a roll -- see the note on the single-record path.
            let options = inner.owned_directory.options();
            let record = inner.unlocked(|| encode_block_record(bytes, block_id, object_id, routing_bucket, options))?;
            if should_roll_before_append(
                inner.write_offset,
                record.bytes.len() as u64,
                slab_target_bytes,
            ) {
                if let Some(mut current) = file.take() {
                    inner.unlocked(|| {
                        current.flush()?;
                        current.sync_data()?;
                        drop(current);
                        Ok(())
                    })?;
                }
                roll_slab_inner(&mut inner, &mut retired)?;
            }
            if file.is_none() {
                let id = inner.block_slab_id;
                inner.unlocked(|| self.create_legacy_root(id))?;
                let path = slab_path_of(&inner.root, None, inner.block_slab_id);
                file = Some(inner.unlocked(|| Ok(crate::served_storage::open_append_existing(path)?))?);
            }
            // Checked, not saturated -- see the single-record path.
            let address = ElementEntry::try_from_parts(inner.block_slab_id, inner.write_offset, record.bytes.len() as u64, Some(block_id), object_id)?;
            if let Some(current) = file.as_mut() {
                inner.unlocked(|| Ok(current.write_all(&record.bytes)?))?;
            }
            inner.write_offset += address.length();
            let block_slab_id = inner.block_slab_id;
            let write_offset = inner.write_offset;
            upsert_slab_after_append(
                &mut inner.slabs,
                block_slab_id,
                write_offset,
                record.logical_len as u64,
                block_id,
            );
            writes = writes.saturating_add(1);
            bytes_written = bytes_written.saturating_add(address.length());
            logical_bytes_written = logical_bytes_written.saturating_add(record.logical_len as u64);
            if record.compression == BlockRecordCompression::Zstd {
                compressed_records_written = compressed_records_written.saturating_add(1);
                compression_bytes_saved = compression_bytes_saved
                    .saturating_add(record.logical_len.saturating_sub(record.stored_len) as u64);
            }
            addresses.push(address);
        }
        // The batch already amortizes the data barrier across all its records (one
        // sync_data for the whole batch). Under the single-barrier default both the data-block
        // fdatasync and the extent-manifest persist are deferred (the manifest is reconciled on
        // open); base-only recovery re-derives every post-dump block by WAL replay, so a
        // never-fsync'd block is rebuilt, never left dangling.
        if let Some(mut current) = file {
            inner.unlocked(|| {
                current.flush()?;
                drop(current);
                Ok(())
            })?;
        }
        inner.relaxed_dirty = true;
        self.write_accounting.add_batch(writes, bytes_written, logical_bytes_written,
            compressed_records_written, compression_bytes_saved);
        Ok(addresses)
    }
}

#[cfg(test)]
#[path = "block_store_append_operation_tests.rs"]
mod append_operation_tests;

#[cfg(test)]
mod sync_tests {
    use super::*;

    #[test]
    fn missing_active_slab_refuses_the_durability_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = store.append(b"pending checkpoint data").unwrap();
        store.inner.lock().unwrap().relaxed_dirty = true;
        std::fs::remove_file(slab_path(dir.path(), address.block_slab_id())).unwrap();
        assert!(store.sync_durable().is_err());
        assert!(store.inner.lock().unwrap().relaxed_dirty);
    }
}
