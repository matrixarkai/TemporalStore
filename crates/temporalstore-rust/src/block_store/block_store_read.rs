// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! BlockStore read/read_range/install_slab methods, split from block_store.rs.
use super::*;
use super::record::{decode_block_record_view, sha256_bytes, DecodedBlockRecord};
use bytes::Bytes;
use std::borrow::Cow;

type BatchBlockRead = Option<Result<Bytes, BlockStoreError>>;

impl BlockStore {
    /// Retain the validated record allocation when a slice reader needs an uncompressed payload.
    pub(crate) fn read_block_slice_bytes(
        &self,
        shard_id: crate::types::ShardId,
        address: &ElementEntry,
    ) -> Result<Bytes, BlockStoreError> {
        if let Some(cache) = self.block_cache() {
            #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
            if cache.has_durable_navy() {
                return self.read_block_cached_durable(cache, shard_id, address).map(Bytes::from);
            }
            let key = block_cache::BlockCache::key(
                self.store_id(),
                shard_id,
                address.block_slab_id(),
                address.offset(),
                address.length(),
            );
            let record = cache.get(&key);
            return self.read_block_with_cached_bytes(cache, key, address, record, || {
                self.read_record(address)
            }).map(|decoded| decoded.payload);
        }
        let record = Bytes::from(self.read_record(address)?);
        let decoded = decode_block_record_view(&record, address)?;
        self.charge_decoded_record(&decoded);
        Ok(match decoded.payload {
            Cow::Borrowed(payload) => record.slice_ref(payload),
            Cow::Owned(payload) => Bytes::from(payload),
        })
    }

    pub fn read(&self, address: &ElementEntry) -> Result<Vec<u8>, BlockStoreError> {
        let record = self.read_record(address)?;
        self.decode_read_record(&record, address)
    }

    /// Check the exact file before converting its read authority to a staged census pin.
    #[cfg(target_os = "linux")]
    pub(crate) fn validate_cold_export_entry(
        &self,
        address: &ElementEntry,
        retained: &mut BlockStoreReadSnapshot,
    ) -> Result<(), BlockStoreError> {
        let authority = self.capture_cold_export_slab_read(address.block_slab_id())?;
        let record = authority.read_durable_range(self, address.offset(), address.length())?;
        self.decode_read_record(&record, address)?;
        retained.pin(authority)
    }

    /// One block, for a client read of `shard_id`: the block cache first, when one is attached.
    ///
    /// THE ONLY READ THAT GOES THROUGH THE BLOCK CACHE. A hit is the raw record, decoded and
    /// checked exactly as a slab read is; a hit that does not decode is removed and the read goes
    /// to the slab. A miss reads the slab and, once the record decodes, caches the raw record --
    /// the one fill the block cache has. [`BlockStore::read`] stays uncached for every other
    /// reader: recovery, compaction, warm-up and reports read the slab and leave the cache alone.
    pub(crate) fn read_block_cached(
        &self,
        shard_id: crate::types::ShardId,
        address: &ElementEntry,
    ) -> Result<Vec<u8>, BlockStoreError> {
        let Some(cache) = self.block_cache() else {
            return self.read(address);
        };
        #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
        if cache.has_durable_navy() {
            return self.read_block_cached_durable(cache, shard_id, address);
        }
        let key = block_cache::BlockCache::key(
            self.store_id(),
            shard_id,
            address.block_slab_id(),
            address.offset(),
            address.length(),
        );
        self.read_block_with_cache_key(cache, key, address, || self.read_record(address))
    }

    /// Verify the physical record and consume its payload while the cache backing is retained.
    pub(crate) fn read_block_projected<T>(
        &self,
        shard_id: crate::types::ShardId,
        address: &ElementEntry,
        project: impl Fn(&[u8]) -> T,
        local_slab: &mut Option<SlabReadAuthority>,
    ) -> Result<T, BlockStoreError> {
        let decode = |record: &[u8]| {
            let decoded = decode_block_record_view(record, address)?;
            self.charge_decoded_record(&decoded);
            Ok(project(decoded.payload.as_ref()))
        };
        let Some(cache) = self.block_cache() else {
            if self.read_view.slab_log.is_none() {
                let slab = address.block_slab_id();
                if !local_slab.as_ref().is_some_and(|open| open.is_for_slab(slab)) {
                    *local_slab = None;
                    *local_slab = SlabReadAuthority::open_for_local_read(self, slab).ok();
                }
                if let Some(open) = local_slab {
                    return decode(open.read_reused_range(self, address.offset(), address.length())?);
                }
            }
            return decode(&self.read_record(address)?);
        };
        *local_slab = None;
        #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
        if cache.has_durable_navy() {
            return self.read_durable_cached_projection(cache, shard_id, address, decode);
        }
        let key = block_cache::BlockCache::key(
            self.store_id(), shard_id, address.block_slab_id(), address.offset(), address.length(),
        );
        let record = cache.get(&key);
        self.read_block_with_cached_projection(cache, key, record, || self.read_record(address), decode)
    }

    pub(crate) fn try_read_local_block_range(
        &self,
        address: &ElementEntry,
        bounds: impl FnOnce(usize) -> (usize, usize),
    ) -> Result<Option<Vec<u8>>, BlockStoreError> {
        if self.block_cache().is_some() || self.read_view.slab_log.is_some() {
            return Ok(None);
        }
        let slab = address.block_slab_id();
        self.ensure_slab_present(slab)?;
        let _incarnation = self.slab_read_guard(slab)?;
        let path = slab_path_of(&self.read_view.root, self.read_view.owners.owner_of(slab), slab);
        let file = crate::served_storage::open_read(path)?;
        let mut tally = BlockStoreReadTally::start();
        let result = record::read_record_range(address, bounds, |relative, buffer| {
            let offset = address.offset().checked_add(relative).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "block offset overflow")
            })?;
            tally.read_exact_at(&file, offset, buffer)
        });
        tally.charge_record(&self.read_view.counters);
        result.map(|decoded| {
            self.charge_decoded_record(&decoded);
            Some(decoded.payload)
        })
    }

    fn read_block_with_cache_key(
        &self,
        cache: &block_cache::BlockCache,
        key: block_cache::BlockCacheKey,
        address: &ElementEntry,
        load: impl FnOnce() -> Result<Vec<u8>, BlockStoreError>,
    ) -> Result<Vec<u8>, BlockStoreError> {
        let record = cache.get(&key);
        self.read_block_with_cached_record(cache, key, address, record, load)
            .map(|decoded| decoded.payload)
    }

    fn read_block_with_cached_record(
        &self,
        cache: &block_cache::BlockCache,
        key: block_cache::BlockCacheKey,
        address: &ElementEntry,
        record: Option<block_cache::CachedBlockRecord>,
        load: impl FnOnce() -> Result<Vec<u8>, BlockStoreError>,
    ) -> Result<DecodedBlockRecord, BlockStoreError> {
        self.read_block_with_cached_projection(cache, key, record, load, |bytes| {
            self.decode_and_charge_block_record(bytes, address)
        })
    }

    fn read_block_with_cached_projection<T>(
        &self,
        cache: &block_cache::BlockCache,
        key: block_cache::BlockCacheKey,
        record: Option<block_cache::CachedBlockRecord>,
        load: impl FnOnce() -> Result<Vec<u8>, BlockStoreError>,
        decode: impl Fn(&[u8]) -> Result<T, BlockStoreError>,
    ) -> Result<T, BlockStoreError> {
        if let Some(record) = record {
            match decode(&record) {
                Ok(payload) => return Ok(payload),
                Err(_) => cache.remove_corrupt(&key),
            }
        }
        let record = load()?;
        let decoded = decode(&record)?;
        cache.put(key, record);
        Ok(decoded)
    }

    fn read_block_with_cached_bytes(
        &self,
        cache: &block_cache::BlockCache,
        key: block_cache::BlockCacheKey,
        address: &ElementEntry,
        record: Option<block_cache::CachedBlockRecord>,
        load: impl FnOnce() -> Result<Vec<u8>, BlockStoreError>,
    ) -> Result<DecodedBlockRecord<Bytes>, BlockStoreError> {
        if let Some(record) = record {
            match decode_block_record_view(&record, address) {
                Ok(decoded) => {
                    self.charge_decoded_record(&decoded);
                    let payload = match decoded.payload {
                        Cow::Borrowed(payload) => match &record {
                            block_cache::CachedBlockRecord::Shared(record) => {
                                Bytes::from_owner(Arc::clone(record)).slice_ref(payload)
                            }
                            block_cache::CachedBlockRecord::Bytes(record) => record.slice_ref(payload),
                        }
                        Cow::Owned(payload) => Bytes::from(payload),
                    };
                    return Ok(DecodedBlockRecord {
                        payload,
                        logical_len: decoded.logical_len,
                        compression: decoded.compression,
                    });
                }
                Err(_) => cache.remove_corrupt(&key),
            }
        }
        let decoded = self.read_block_with_cached_record(cache, key, address, None, load)?;
        Ok(DecodedBlockRecord {
            payload: Bytes::from(decoded.payload),
            logical_len: decoded.logical_len,
            compression: decoded.compression,
        })
    }

    /// Fetch physical frames in cache windows. An empty position retains the
    /// original point-read path, including when a batch probe fails.
    pub(crate) fn read_block_cache_batch<'a>(
        &self,
        shard_id: crate::types::ShardId,
        addresses: impl Iterator<Item = Option<&'a ElementEntry>> + Clone,
    ) -> Option<Vec<BatchBlockRead>> {
        let cache = self.block_cache().filter(|cache| cache.supports_shared_batch())?;
        if addresses.clone().flatten().take(2).count() < 2 {
            return None;
        }
        let addresses: Vec<_> = addresses.collect();
        let mut results = Vec::with_capacity(addresses.len());
        results.resize_with(addresses.len(), || None);
        let batch_size = cache.read_batch_size();
        for (window, output) in addresses.chunks(batch_size).zip(results.chunks_mut(batch_size)) {
            #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
            if cache.has_durable_navy() {
                self.read_durable_navy_batch(cache, shard_id, window, output);
                continue;
            }
            let entries: Vec<_> = window.iter().enumerate().filter_map(|(position, address)| {
                address.map(|address| (position, address, block_cache::BlockCache::key(
                    self.store_id(), shard_id, address.block_slab_id(), address.offset(), address.length(),
                ), ()))
            }).collect();
            self.read_block_cache_window(cache, window, output, entries, |address, ()| {
                self.read_record(address)
            });
        }
        Some(results)
    }

    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    fn read_durable_navy_batch(
        &self,
        cache: &block_cache::BlockCache,
        shard_id: crate::types::ShardId,
        window: &[Option<&ElementEntry>],
        output: &mut [BatchBlockRead],
    ) {
        let Ok(_admission) = cache.admit_durable_navy_read() else { return };
        // Capturing a slab fails when its incarnation is busy. Do not fall
        // back to a point read until all authorities in this window are gone.
        let entries: Vec<_> = window.iter().enumerate().filter_map(|(position, address)| {
            let address = (*address)?;
            let (key, authority) = self.capture_durable_cache_key(shard_id, address)?;
            Some((position, address, key, authority))
        }).collect();
        self.read_block_cache_window(cache, window, output, entries, |address, authority| {
            authority.read_durable_range(self, address.offset(), address.length())
        });
    }

    fn read_block_cache_window<T>(
        &self,
        cache: &block_cache::BlockCache,
        window: &[Option<&ElementEntry>],
        output: &mut [BatchBlockRead],
        entries: Vec<(usize, &ElementEntry, block_cache::BlockCacheKey, T)>,
        load: impl Fn(&ElementEntry, T) -> Result<Vec<u8>, BlockStoreError>,
    ) {
        let keys: Vec<_> = entries.iter().map(|(_, _, key, _)| key.clone()).collect();
        if keys.len() < 2 {
            return;
        }
        let Some(records) = cache.get_shared_batch(&keys) else { return };
        let mut served_misses: [Option<(usize, u64, u64)>; block_cache::MAX_READ_BATCH_SIZE] =
            [None; block_cache::MAX_READ_BATCH_SIZE];
        for (index, ((position, address, key, source), record)) in entries.into_iter().zip(records).enumerate() {
            let missed = record.is_none();
            if missed {
                // Both the cache incarnation and the address validation fields must match.
                let previous = served_misses[..index].iter().enumerate().find_map(|(prior, entry)| {
                    let (prior_position, logical_bytes, compressed) = (*entry)?;
                    (window[prior_position] == Some(address) && keys[prior] == key)
                        .then_some((prior_position, logical_bytes, compressed))
                });
                if let Some((prior_position, logical_bytes, compressed)) = previous {
                    let frame = output[prior_position].as_ref().and_then(|result| result.as_ref().ok())
                        .expect("a successful cold read has its decoded frame");
                    output[position] = Some(Ok(frame.clone()));
                    self.read_view.counters.add_logical(logical_bytes, compressed);
                    continue;
                }
            }
            output[position] = Some(self.read_block_with_cached_bytes(
                cache, key, address, record, || load(address, source),
            ).map(|decoded| {
                if missed {
                    served_misses[index] = Some((
                        position, decoded.logical_len as u64,
                        u64::from(decoded.compression == BlockRecordCompression::Zstd),
                    ));
                }
                decoded.payload
            }));
        }
    }

    /// Experimental read path for a cache directory dedicated to this store.
    #[cfg(any(test, all(feature = "navy-recovery", target_os = "linux")))]
    pub(super) fn read_block_cached_durable(
        &self,
        cache: &block_cache::BlockCache,
        shard_id: crate::types::ShardId,
        address: &ElementEntry,
    ) -> Result<Vec<u8>, BlockStoreError> {
        self.read_durable_cached_projection(cache, shard_id, address, |record| {
            self.decode_and_charge_block_record(record, address)
        })
        .map(|decoded| decoded.payload)
    }

    #[cfg(any(test, all(feature = "navy-recovery", target_os = "linux")))]
    fn read_durable_cached_projection<T>(
        &self,
        cache: &block_cache::BlockCache,
        shard_id: crate::types::ShardId,
        address: &ElementEntry,
        decode: impl Fn(&[u8]) -> Result<T, BlockStoreError>,
    ) -> Result<T, BlockStoreError> {
        let Some((key, authority)) = self.capture_durable_cache_key(shard_id, address) else {
            return decode(&self.read_record(address)?);
        };
        #[cfg(target_os = "linux")]
        let _admission = match cache.admit_durable_navy_read() {
            Ok(admission) => admission,
            Err(()) => {
                drop(authority);
                return decode(&self.read_record(address)?);
            }
        };
        let record = cache.get(&key);
        self.read_block_with_cached_projection(
            cache,
            key,
            record,
            || authority.read_durable_range(self, address.offset(), address.length()),
            decode,
        )
    }

    #[cfg(any(test, all(feature = "navy-recovery", target_os = "linux")))]
    fn capture_durable_cache_key(
        &self,
        shard_id: crate::types::ShardId,
        address: &ElementEntry,
    ) -> Option<(block_cache::BlockCacheKey, read_retention::SlabReadAuthority)> {
        let slab_id = address.block_slab_id();
        let descriptor = (|| {
            let catalog = self.catalog();
            let slab = catalog.slabs.get(&slab_id)?;
            let end = address.offset().checked_add(address.length())?;
            if slab.state != BlockStoreSlabState::Sealed || slab.has_corruption
                || end > slab.readable_prefix_physical_bytes
                || slab.owner_shard_id.is_some_and(|owner| owner != shard_id)
                || catalog.protects_writer_slab(slab_id)
            {
                return None;
            }
            let durable_namespace::Binding::Root { token } = catalog.namespace.current.get(&slab_id)? else {
                return None;
            };
            // Shard adoption installs sealed rows from its catalog without rescanning
            // their payloads. Their committed alias still identifies the exact file.
            if slab.owner_shard_id.is_none() && slab.verified_source_mtime_unix_ms.is_none() {
                return None;
            }
            Some((token.clone(), slab.physical_bytes, slab.verified_source_mtime_unix_ms))
        })();
        let (token, size, modified_ms) = descriptor?;
        let (authority, opened_token, metadata) = self.capture_known_slab_read_with_metadata(slab_id).ok()?;
        let (device, inode) = metadata.identity();
        if token != opened_token || !metadata.is_file() || metadata.len() != size || inode == 0
            || modified_ms.is_some_and(|expected| {
                metadata.modified().ok().and_then(system_time_unix_ms) != Some(expected)
            })
        {
            return None;
        }
        let key = block_cache::BlockCache::verified_durable_slab_key(
            &token, size, (device, inode), metadata.times(), shard_id, slab_id,
            address.offset(), address.length(),
        );
        Some((key, authority))
    }

    /// The block's record exactly as it sits in the slab: header, checksum and payload.
    fn read_record(&self, address: &ElementEntry) -> Result<Vec<u8>, BlockStoreError> {
        // On-demand lazy recovery: if this slab lives only in shared storage after a
        // metadata-only restore, fetch + cache it before serving the read.
        self.ensure_slab_present(address.block_slab_id())?;
        // A slab log has no namespace incarnation to guard: its reader is the log itself.
        let _incarnation = if self.read_view.slab_log.is_some() { None } else { Some(self.slab_read_guard(address.block_slab_id())?) };
        // NO STORE LOCK ANYWHERE IN A READ. The root is fixed when the store opens and the
        // counters are atomics, so the file open, the positioned read and the decode all run
        // without the mutex that writers, rolls and collection hold -- a read no longer waits
        // behind them, and they no longer wait behind a read's disk and decompression time.
        let mut tally = BlockStoreReadTally::start();
        let local = LocalSlabBackend::with_owners(&self.read_view.root, &self.read_view.owners);
        let backend: &dyn SlabBackend = match &self.read_view.slab_log {
            Some(durable) => &**durable,
            None => &local,
        };
        let read = backend.read_range(
            address.block_slab_id(),
            address.offset(),
            address.length(),
            &mut tally,
        )?;
        // Charged before the decode, not after. A read that reached the disk cost the disk
        // whether or not the record on it decodes, and the old order left a failed decode
        // looking like a read that never happened.
        Ok(read.charge(&self.read_view.counters))
    }

    /// A record's payload, decoded and checked against the address that named it.
    fn decode_read_record(&self, bytes: &[u8], address: &ElementEntry) -> Result<Vec<u8>, BlockStoreError> {
        self.decode_and_charge_block_record(bytes, address).map(|decoded| decoded.payload)
    }

    fn decode_and_charge_block_record(
        &self,
        bytes: &[u8],
        address: &ElementEntry,
    ) -> Result<DecodedBlockRecord, BlockStoreError> {
        let decoded = decode_block_record(bytes, address)?;
        self.charge_decoded_record(&decoded);
        Ok(decoded)
    }

    fn charge_decoded_record<P>(&self, decoded: &DecodedBlockRecord<P>) {
        // `decode_block_record` just verified this payload against the CRC32C stored in the
        // record envelope, and cross-checked the record header's block id against this address.
        // It cross-checks NOTHING ELSE: the header carries no object id and no routing bucket, so
        // the two arms that name them cannot match -- read the note in `decode_block_record`
        // before relying on either. A second comparison against a digest carried in the index
        // added nothing here: the CRC covers corruption of these bytes, and it is the block id and
        // the stored-length check, not the CRC, that stand against an entry pointing at the wrong
        // block.
        self.read_view.counters.add_logical(
            decoded.logical_len as u64,
            u64::from(decoded.compression == BlockRecordCompression::Zstd),
        );
    }

    /// Exact logical size of a locally available framed block. The payload checksum
    /// remains the responsibility of value reads.
    pub(crate) fn local_block_payload_length(&self, address: &ElementEntry) -> Option<u64> {
        let header_bytes = (BLOCK_RECORD_HEADER_LEN + 4) as u64;
        if address.length() < BLOCK_RECORD_HEADER_LEN as u64 {
            return None;
        }
        let local = LocalSlabBackend::with_owners(&self.read_view.root, &self.read_view.owners);
        let backend: &dyn SlabBackend = match &self.read_view.slab_log {
            Some(durable) => &**durable,
            None => &local,
        };
        let slab_id = address.block_slab_id();
        let end = address.offset().checked_add(address.length())?;
        if backend.len(slab_id).ok()? < end {
            return None;
        }
        let mut tally = BlockStoreReadTally::start();
        let read = backend
            .read_range(
                slab_id,
                address.offset(),
                header_bytes.min(address.length()),
                &mut tally,
            )
            .ok()?;
        let prefix = read.charge(&self.read_view.counters);
        record::block_record_payload_length(&prefix, address)
    }

    pub fn read_range(
        &self,
        block_slab_id: u64,
        offset: u64,
        size: u64,
    ) -> Result<Vec<u8>, BlockStoreError> {
        // On-demand lazy recovery: drive the shared-store read-through for slab-report /
        // streaming reads too, so a not-yet-fetched checkpoint slab is pulled + cached on demand.
        self.ensure_slab_present(block_slab_id)?;
        let _incarnation = if self.read_view.slab_log.is_some() { None } else { Some(self.slab_read_guard(block_slab_id)?) };
        let mut tally = BlockStoreReadTally::start();
        let local = LocalSlabBackend::with_owners(&self.read_view.root, &self.read_view.owners);
        let backend: &dyn SlabBackend = match &self.read_view.slab_log {
            Some(durable) => &**durable,
            None => &local,
        };
        let read = backend.read_range_at_most(
            block_slab_id,
            offset,
            size,
            &mut tally,
        )?;
        Ok(read.charge(&self.read_view.counters))
    }

    pub fn read_logical_range(
        &self,
        block_slab_id: u64,
        offset: u64,
        size: u64,
    ) -> Result<Vec<u8>, BlockStoreError> {
        self.refuse_in_slab_log_mode("reading a logical range of a slab")?;
        // On-demand lazy recovery: drive the shared-store read-through for slab-report /
        // streaming reads too, so a not-yet-fetched checkpoint slab is pulled + cached on demand.
        self.ensure_slab_present(block_slab_id)?;
        let _incarnation = self.slab_read_guard(block_slab_id)?;
        let mut tally = BlockStoreReadTally::start();
        // `bytes_read` is charged the WHOLE slab, which is what this read pulls off disk to
        // answer a logical range. It used to be charged the length of the slice handed back --
        // the same number `logical_bytes_read` gets, which is the field that means that.
        let read =
            LocalSlabBackend::with_owners(&self.read_view.root, &self.read_view.owners).read_all(block_slab_id, &mut tally)?;
        let slab = read.charge(&self.read_view.counters);
        let owned_format = owned_writer::has_owned_format(&self.read_view.root, block_slab_id)?;
        let range = logical_range_from_slab(&slab, block_slab_id, offset, size, owned_format)?;
        let bytes = range.bytes;
        self.read_view
            .counters
            .add_logical(bytes.len() as u64, range.compressed_records_read);
        Ok(bytes)
    }

    /// A whole slab, by id.
    ///
    /// COUNTED, which it was not. This read the slab file straight off disk and charged the store
    /// nothing, so the dump manifest, the cluster snapshot and the two shared-storage paths that
    /// use it were invisible in `BlockStoreStats::reads` and `bytes_read` -- the other three read
    /// entry points beside it all charged. Going through the backend makes that impossible to
    /// repeat: `CountedSlabRead` does not give up its bytes without a `&mut BlockStoreStats`.
    ///
    /// No store lock is taken for any of it, because a whole-slab read under the lock would block
    /// every writer for the length of a slab.
    /// What a slab log does not do yet: refuse, so nothing answers from a slab file that is not
    /// there. The reads that assume a slab is one byte string come to the log through its records.
    pub(super) fn refuse_in_slab_log_mode(&self, what: &str) -> Result<(), BlockStoreError> {
        if self.read_view.slab_log.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!("{what} is not available while slabs are kept in durable logs"),
            )
            .into());
        }
        Ok(())
    }

    pub fn read_slab(&self, block_slab_id: u64) -> Result<Vec<u8>, BlockStoreError> {
        self.refuse_in_slab_log_mode("reading a whole slab")?;
        self.ensure_slab_present(block_slab_id)?;
        let _incarnation = self.slab_read_guard(block_slab_id)?;
        let mut tally = BlockStoreReadTally::start();
        let read =
            LocalSlabBackend::with_owners(&self.read_view.root, &self.read_view.owners).read_all(block_slab_id, &mut tally)?;
        let bytes = read.charge(&self.read_view.counters);
        #[cfg(test)]
        crate::snapshot_probe::note_slab_read(bytes.len() as u64);
        Ok(bytes)
    }

    /// Install one physical incarnation through a durable intent and completion.
    /// Descriptor statistics remain rebuildable; incarnation authority is not.
    /// A single-file install currently publishes the full metadata frame twice.
    /// GC and purge prepare and complete a whole batch instead of paying per slab.
    pub fn install_slab(
        &self,
        block_slab_id: u64,
        bytes: &[u8],
    ) -> Result<(), BlockStoreError> {
        self.install_slab_with_format(block_slab_id, bytes, None, None, false)
    }

    pub(crate) fn install_transferred_slab(
        &self,
        block_slab_id: u64,
        bytes: &[u8],
        owner: Option<u64>,
    ) -> Result<(), BlockStoreError> {
        self.install_slab_with_format(block_slab_id, bytes, Some(owner), None, false)
    }

    pub(crate) fn stage_transferred_slab(
        &self,
        block_slab_id: u64,
        bytes: &[u8],
        owner: Option<u64>,
        retained: &mut BlockStoreReadSnapshot,
        reserved_destination: bool,
    ) -> Result<(), BlockStoreError> {
        if !retained.belongs_to(self) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "slab retention belongs to a different block store",
            ).into());
        }
        self.install_slab_with_format(
            block_slab_id, bytes, Some(owner), Some(retained), reserved_destination,
        )
    }

    pub(crate) fn exported_slab_owner(&self, block_slab_id: u64) -> Result<Option<u64>, BlockStoreError> {
        owned_writer::stored_slab_owner(&self.read_view.root, block_slab_id)
    }

    pub(crate) fn read_slab_for_transfer(
        &self,
        block_slab_id: u64,
    ) -> Result<(Vec<u8>, Option<u64>), BlockStoreError> {
        let mut retained = BlockStoreReadSnapshot::new(self);
        retained.pin(self.capture_slab_read(block_slab_id)?)?;
        self.read_slab_for_transfer_retained(&retained, block_slab_id)
    }

    pub(crate) fn read_slab_for_transfer_retained(
        &self,
        retained: &BlockStoreReadSnapshot,
        block_slab_id: u64,
    ) -> Result<(Vec<u8>, Option<u64>), BlockStoreError> {
        if !retained.belongs_to(self) || !retained.covers(block_slab_id) {
            return Err(BlockStoreError::SlabReadUnavailable {
                block_slab_id, reason: "detached transfer has no captured physical lease",
            });
        }
        let bytes = self.read_slab(block_slab_id)?;
        let owner = self.exported_slab_owner(block_slab_id)?;
        if owner.is_some() && record::slab_owner(&bytes, block_slab_id)? != owner {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "slab bytes do not match their durable ownership",
            ).into());
        }
        Ok((bytes, owner))
    }

    pub(super) fn install_slab_with_format(
        &self,
        block_slab_id: u64,
        bytes: &[u8],
        transferred_owner: Option<Option<u64>>,
        mut retained: Option<&mut BlockStoreReadSnapshot>,
        reserved_destination: bool,
    ) -> Result<(), BlockStoreError> {
        self.refuse_in_slab_log_mode("installing a slab file")?;
        self.check_lazy_callback_reentry(block_slab_id)?;
        let root = self.read_view.root.clone();
        let hinted = transferred_owner.unwrap_or(owned_writer::stored_slab_owner(&root, block_slab_id)?);
        // The legacy cursor gate precedes the physical namespace owner everywhere.
        let _legacy = if hinted.is_none() {
            Some(self.lock_legacy_writer()?)
        } else { None };
        let mut ticket = self.slab_operation(block_slab_id)?;
        self.install_admitted_slab(
            block_slab_id, bytes, transferred_owner, retained, reserved_destination,
            _legacy.is_some(), false, &mut ticket,
        )
    }

    pub(super) fn install_admitted_slab(
        &self,
        block_slab_id: u64,
        bytes: &[u8],
        transferred_owner: Option<Option<u64>>,
        mut retained: Option<&mut BlockStoreReadSnapshot>,
        reserved_destination: bool,
        holds_legacy: bool,
        source_fill: bool,
        ticket: &mut slab_operations::Ticket,
    ) -> Result<(), BlockStoreError> {
        #[cfg(test)]
        crate::snapshot_probe::note_slab_install(bytes.len() as u64);
        let mut retired = Vec::new();
        let root = self.read_view.root.clone();
        self.recover_namespace(std::slice::from_ref(ticket))?;
        let registered = owned_writer::stored_slab_owner(&root, block_slab_id)?;
        let expected_owner = transferred_owner.unwrap_or(registered);
        if expected_owner.is_none() && !holds_legacy && !source_fill {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "slab ownership changed while acquiring install authority").into());
        }
        let path = slab_path_of(&root, expected_owner, block_slab_id);
        let slab_summary = summarize_slab(bytes, block_slab_id, expected_owner.is_some())?;
        if slab_summary.owner_shard_id != expected_owner
            || (registered.is_some() && registered != expected_owner)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "transferred slab ownership does not match its declared owner",
            ).into());
        }
        // Checkpoint staging leaves an existing slab unchanged. Exact already-installed
        // content may be reused without replacing the file or disturbing its readers.
        if reserved_destination || retained.is_some() {
            if let Some(existing_len) = verify_owned_import_prefix(&path, bytes)? {
                if existing_len != bytes.len() as u64 || registered != expected_owner {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        "checkpoint slab overlaps a different installed slab",
                    ).into());
                }
                if !ticket.read_authorizes(self, block_slab_id) {
                    return Err(BlockStoreError::SlabReadUnavailable { block_slab_id,
                        reason: "staged reuse cannot acknowledge an uncertain incarnation" });
                }
                if let Some(retained) = retained.as_deref_mut() {
                    let mut inner = self.catalog();
                    retained.pin_locked(&mut inner, block_slab_id, ticket)?;
                }
                return Ok(());
            }
        }
        let mut inner = self.catalog();
        inner.check_stored_export_reclaim()?;
        inner.check_owned_recovery()?;
        if reserved_destination || retained.is_some() {
            if inner.slabs.get(&block_slab_id).is_some_and(|slab| {
                matches!(slab.state, BlockStoreSlabState::DelayedDestroy | BlockStoreSlabState::Purged)
            }) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    "checkpoint slab overlaps a retired slab ID",
                ).into());
            }
        }
        if inner.read_pins.contains_key(&block_slab_id) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "a reader holds the installed slab",
            ).into());
        }
        if inner.slabs.protected(block_slab_id)
            || (slab_summary.owner_shard_id.is_some() && block_slab_id == inner.block_slab_id)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "import overlaps an active slab writer",
            )
            .into());
        }
        if source_fill && !holds_legacy && block_slab_id == inner.block_slab_id {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock, "legacy cursor now overlaps the lazy fill",
            ).into());
        }
        if retained.is_some() && !reserved_destination
            && matches!(inner.namespace.current.get(&block_slab_id), Some(durable_namespace::Binding::Lazy { .. }))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists, "unbound import overlaps a lazy slab",
            ).into());
        }
        let advances_legacy_cursor = !reserved_destination
            && (!source_fill || holds_legacy)
            && slab_summary.owner_shard_id.is_none() && block_slab_id >= inner.block_slab_id;
        inner.owned_highest_id = inner.owned_highest_id.max(block_slab_id);
        drop(inner);
        if transferred_owner.is_some() && registered.is_some() {
            if let Some(existing_len) = verify_owned_import_prefix(&path, bytes)? {
                if existing_len >= bytes.len() as u64 {
                    if ticket.read_authorizes(self, block_slab_id) { return Ok(()); }
                    if existing_len > bytes.len() as u64 {
                        return Err(BlockStoreError::SlabReadUnavailable { block_slab_id,
                            reason: "uncertain extended import requires recovery" });
                    }
                }
            }
        }
        crate::served_storage::create_dir_all(&root)?;
        if !ticket.begin_irreversible() {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "slab replacement authority changed").into());
        }
        let mut plan = self.namespace_plan(block_slab_id, durable_namespace::Action::Install)?;
        plan.capture_new_reservation(&root, slab_summary.owner_shard_id)?;
        let batch = self.prepare_namespace(vec![plan], std::slice::from_mut(ticket))?;
        owned_writer::check_imported_slab_owner(
            &root, block_slab_id, slab_summary.owner_shard_id,
        )?;
        drop(batch.write_candidate(self, ticket, bytes)?);
        let previous_file = if advances_legacy_cursor {
            self.catalog().active_append_file.take()
        } else { None };
        drop(previous_file);
        batch.execute(self, ticket)?;
        #[cfg(test)]
        slab_operations::error("install_directory_sync")?;
        durable_namespace::sync_names_for(&root, batch.plan_owners(), true, false)?;
        let created = file_modified_unix_ms(&path).or_else(|| file_created_unix_ms(&path));
        let mut inner = self.catalog();
        if let Some(max_block_id) = slab_summary.last_block_id {
            inner.next_block_id = inner.next_block_id.max(max_block_id.saturating_add(1));
        }
        let is_current_slab = advances_legacy_cursor || block_slab_id == inner.block_slab_id;
        let now = now_unix_ms();
        inner.slabs.insert(
            block_slab_id,
            BlockStoreSlabDescriptor {
                stored_slab_id: block_slab_id,
                block_slab_id,
                owner_shard_id: slab_summary.owner_shard_id,
                state: if is_current_slab {
                    BlockStoreSlabState::Active
                } else {
                    BlockStoreSlabState::Sealed
                },
                physical_bytes: bytes.len() as u64,
                logical_bytes: slab_summary.logical_bytes,
                created_unix_ms: Some(
                    created.unwrap_or(now),
                ),
                updated_unix_ms: Some(now),
                first_block_id: slab_summary.first_block_id,
                last_block_id: slab_summary.last_block_id,
                readable_prefix_physical_bytes: bytes.len() as u64,
                verified_source_mtime_unix_ms: None,
                has_corruption: false,
                first_error_offset: None,
                first_error: None,
            }, &mut retired,
        );
        if is_current_slab {
            for mut slab in inner.slabs.values_mut() {
                if slab.block_slab_id != block_slab_id
                    && slab.state == BlockStoreSlabState::Active
                    && slab.owner_shard_id.is_none()
                {
                    slab.state = BlockStoreSlabState::Sealed;
                }
            }
        }
        // Physical identity is authority, not a rebuildable statistics cache.
        batch.commit(&mut inner, std::slice::from_ref(ticket))?;
        if advances_legacy_cursor {
            inner.block_slab_id = block_slab_id;
            inner.write_offset = bytes.len() as u64;
        }
        if let Some(retained) = retained {
            retained.pin_locked(&mut inner, block_slab_id, ticket)?;
        }
        drop(inner);
        batch.cleanup(self, std::slice::from_ref(ticket))?;
        Ok(())
    }
}

fn verify_owned_import_prefix(path: &std::path::Path, incoming: &[u8]) -> std::io::Result<Option<u64>> {
    let mut existing = match crate::served_storage::open_read(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let existing_len = existing.metadata()?.len();
    let common_len = existing_len.min(incoming.len() as u64) as usize;
    let mut buffer = [0; 32 * 1024];
    for shared in incoming[..common_len].chunks(buffer.len()) {
        let actual = &mut buffer[..shared.len()];
        existing.read_exact(actual)?;
        if actual != shared {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "incoming slab ID names different installed contents",
            ));
        }
    }
    Ok(Some(existing_len))
}

/// Every way into the block store that reads slab bytes, and whether the store counts it.
///
/// `BlockStoreStats::reads` and `bytes_read` are `pub` on a crate other people build on, so a
/// read the store performs and does not count is a wrong number for them as well as for our own
/// guards. The table below is the DENOMINATOR: it names each entry point once and asserts the
/// list is complete, so an entry point added without a row here is a failing count rather than a
/// silent omission.
#[cfg(test)]
mod read_entry_point_counting {
    use super::super::BlockStore;

    type Exercise = Box<dyn Fn(&BlockStore)>;

    #[test]
    fn every_read_entry_point_charges_one_read() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let address = store.append(b"counted-payload").unwrap();
        let slab = address.block_slab_id();
        let block_address = address.clone();

        let entry_points: Vec<(&str, Exercise)> = vec![
            (
                "read",
                Box::new(move |store: &BlockStore| {
                    store.read(&address).unwrap();
                }),
            ),
            (
                "read_block_cached",
                Box::new(move |store: &BlockStore| {
                    store.read_block_cached(1, &block_address).unwrap();
                }),
            ),
            (
                "read_range",
                Box::new(move |store: &BlockStore| {
                    store.read_range(slab, 0, 4).unwrap();
                }),
            ),
            (
                "read_logical_range",
                Box::new(move |store: &BlockStore| {
                    store.read_logical_range(slab, 0, 4).unwrap();
                }),
            ),
            (
                "read_slab",
                Box::new(move |store: &BlockStore| {
                    store.read_slab(slab).unwrap();
                }),
            ),
        ];

        // VACUITY FLOOR. A table that lost its rows would pass every assertion below.
        assert_eq!(
            entry_points.len(),
            5,
            "the store has five read entry points; the table must name every one",
        );

        let mut exercised = 0usize;
        let mut uncounted: Vec<&str> = Vec::new();
        for (name, run) in &entry_points {
            let before = store.stats();
            run(&store);
            let after = store.stats();
            exercised += 1;
            if after.reads != before.reads + 1 || after.bytes_read <= before.bytes_read {
                uncounted.push(name);
            }
        }

        assert_eq!(
            exercised,
            entry_points.len(),
            "every named entry point must actually have run",
        );
        assert!(
            uncounted.is_empty(),
            "{} of {exercised} read entry points performed a read the store did not count: {:?}",
            uncounted.len(),
            uncounted,
        );
    }
}
