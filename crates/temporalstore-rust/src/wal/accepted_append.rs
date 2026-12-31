// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) fn eligible(record: &WriteAheadLogRecord) -> bool {
    let [block] = record.staged_blocks.as_slice() else { return false; };
    let [item] = record.outcomes.as_slice() else { return false; };
    let Some(metadata) = record.metadata.as_ref() else { return false; };
    let Some(address) = item.resolved_address() else { return false; };
    metadata.version == WRITE_AHEAD_LOG_FORMAT_VERSION
        && metadata.batch_id.is_none() && metadata.batch_size.is_none() && metadata.batch_index.is_none()
        && item.kind == "string" && !item.deleted && !item.meta && item.value.is_none() && item.ttl.is_none()
        && item.element_name.is_none() && block.element_name.is_none()
        && item.object_id == block.object_id
        && crate::wal_record::is_wal_resident(address.block_slab_id())
        && address.length() == block.bytes.len() as u64
        && match &record.command {
            None => true,
            Some(Command::StringSet { key, .. } | Command::StringSetEx { key, .. }) => key == &item.object_key,
            _ => false,
        }
}

pub(super) struct WrittenRange {
    proof: crate::served_storage::StreamAppendProof,
    start: u64,
    length: u64,
}

impl WrittenRange {
    pub(super) fn new(proof: crate::served_storage::StreamAppendProof, start: u64, length: u64) -> Self {
        Self { proof, start, length }
    }
}

/// Metadata from the accepted standalone append, never a decoded-frame cache.
/// Written evidence does not certify a durability barrier or retain its source.
#[cfg_attr(test, derive(Clone))]
pub(crate) struct AcceptedStringAppend {
    source: WriteAheadLogIdentity,
    shard_id: ShardId,
    sequence: u64,
    log_id: u64,
    offset: u64,
    length: u64,
    owner: u32,
    object_id: u64,
    key: Arc<str>,
    address: crate::block_store::ElementEntry,
    written: std::sync::OnceLock<Option<Arc<WrittenRange>>>,
}

impl std::fmt::Debug for AcceptedStringAppend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AcceptedStringAppend")
            .field("shard_id", &self.shard_id).field("sequence", &self.sequence)
            .field("log_id", &self.log_id).field("written", &self.written.get().is_some())
            .finish_non_exhaustive()
    }
}

impl AcceptedStringAppend {
    #[cfg(test)]
    pub(crate) fn with_mismatched_offset(&self) -> Self {
        Self { offset: self.offset ^ 1, ..self.clone() }
    }

    pub(super) fn covered_by(
        &self, store: &LocalWriteAheadLogStore, shard_id: ShardId,
        log_id: u64, lease: &WriteAheadLogReadLease,
    ) -> bool {
        self.source.same_log(store) && self.shard_id == shard_id
            && self.log_id == log_id && self.sequence >= lease.sequence
    }

    pub(super) fn capture(
        source: WriteAheadLogIdentity,
        record: &WriteAheadLogRecord,
        log_id: u64,
        offset: u64,
        length: u64,
    ) -> Self {
        assert!(eligible(record));
        let item = &record.outcomes[0];
        Self {
            source, shard_id: record.shard_id, sequence: record.sequence, log_id, offset, length,
            owner: item.routing_bucket, object_id: item.object_id,
            key: Arc::from(item.object_key.as_str()), address: item.resolved_address().unwrap(),
            written: std::sync::OnceLock::new(),
        }
    }

    pub(super) fn note_written(&self, range: Option<Arc<WrittenRange>>) {
        assert!(self.written.set(range).is_ok(), "an accepted append was written twice");
    }

    pub(crate) fn matches(
        &self, store: &LocalWriteAheadLogStore, shard_id: ShardId,
        log_id: u64, sequence: u64, owner: u32, object_id: u64,
        key: &str, address: &crate::block_store::ElementEntry,
    ) -> bool {
        self.source.same_log(store) && self.shard_id == shard_id
            && self.log_id == log_id && self.sequence == sequence
            && self.owner == owner && self.object_id == object_id
            && self.key.as_ref() == key && self.address == *address
    }

    /// The caller must keep its original same-shard WAL lease and join the
    /// normal commit barrier. This only checks original content and mapping.
    pub(crate) fn has_written_proof(&self) -> bool {
        self.written.get().and_then(Option::as_ref).is_some_and(|written| written.proof.is_available())
    }

    /// Avoid one remote content check per tiny frame in a large capture. The
    /// checked frame reader remains authoritative for every excluded range.
    pub(crate) fn prefers_written_proof(&self, candidates: usize) -> bool {
        const SHORT_CAPTURE: usize = 32;
        const LARGE_FRAME_BYTES: u64 = 64 * 1024;
        (candidates <= SHORT_CAPTURE || self.length >= LARGE_FRAME_BYTES)
            && self.has_written_proof()
    }

    pub(crate) fn prepare_source_verification(
        &self, file: &StorageFile, offset: u64, available: u64,
    ) -> std::io::Result<Option<crate::served_storage::PreparedAppendRangeVerification<'_>>> {
        if offset != self.offset || self.length > available { return Ok(None); }
        let Some(Some(written)) = self.written.get() else { return Ok(None); };
        let Some(end) = offset.checked_add(self.length) else { return Ok(None); };
        if offset < written.start
            || written.start.checked_add(written.length).is_none_or(|limit| end > limit)
        {
            return Ok(None);
        }
        written.proof.prepare_verification(file, offset, self.length)
    }
}
