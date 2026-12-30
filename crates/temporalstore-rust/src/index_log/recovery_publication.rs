// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_RECOVERY_METADATA_ADOPTION: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static ADOPTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn take_recovery_metadata_adoptions_for_test() -> usize { ADOPTIONS.with(|count| count.replace(0)) }

/// Covers namespace work which deliberately runs between writer holds. This is
/// a cache-publication fence, not a new payload lock or retirement authority.
pub(super) struct Mutation(Arc<AtomicUsize>);

impl Mutation {
    pub(super) fn begin(inner: &mut IndexLogInner) -> Self {
        inner.recovery_epoch = Arc::new(());
        inner.recovery_mutations.fetch_add(1, AtomicOrdering::AcqRel);
        Self(Arc::clone(&inner.recovery_mutations))
    }
}

impl Drop for Mutation {
    fn drop(&mut self) { self.0.fetch_sub(1, AtomicOrdering::AcqRel); }
}

pub(super) struct Capture {
    handle: Arc<IndexStreamHandle>,
    shard_id: ShardId,
    epoch: Arc<()>,
    active_epoch: Arc<()>,
    mark: u64,
    active_path: PathBuf,
    active_identity: Option<CapturedPieceIdentity>,
    active_file: Option<MetadataFile>,
    facts: Vec<SealedPieceFact>,
    verified_facts: usize,
    complete: bool,
    active_end: u64,
    active_offset: u64,
    last_sequence: u64,
    active_first: Option<u64>,
    active_last: u64,
    max_wal: u64,
    unreflected: bool,
    boundaries: Option<Vec<(u64, u64)>>,
}

// The counted reader has finished. Retain identity only, with no Read/Seek API
// that could issue uncounted payload I/O after its tally goes out of scope.
struct MetadataFile(StorageFile);

pub(super) struct Publication {
    capture: Capture,
    ledger: Option<SealedLedger>,
}

impl Capture {
    /// The authoritative load already enumerates these pieces. Use one strict
    /// enumeration, not another stage-time listing which swallows directory errors.
    pub(super) fn begin(
        inner: &IndexLogInner, handle: Arc<IndexStreamHandle>, mark: u64,
    ) -> Result<(Self, Vec<PathBuf>), IndexLogError> {
        #[cfg(test)]
        probe::DIR_LISTINGS.fetch_add(1, AtomicOrdering::Relaxed);
        let mut facts = Vec::new();
        let listing = match storage::index_candidates(&inner.root, inner.shard_id) {
            Ok(entries) => Some(entries),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(entries) = listing {
            for entry in entries {
                let path = entry?.into_path();
                let Some(span) = sealed_index_log_span(&path, inner.shard_id) else { continue; };
                if span.start >= span.end {
                    return Err(IndexLogError::Corruption("invalid recovered sealed Index file".into()));
                }
                facts.push(SealedPieceFact { path, span: Some(span), bytes: 0 });
            }
        }
        facts.sort_unstable_by_key(|piece| piece.span.expect("parsed span").start);
        if facts.windows(2).any(|pair| pair[0].span.unwrap().end > pair[1].span.unwrap().start) {
            return Err(IndexLogError::Corruption("overlapping recovered sealed Index files".into()));
        }
        let active_path = index_log_path(&inner.root, inner.shard_id);
        let mut paths: Vec<_> = facts.iter().map(|piece| piece.path.clone()).collect();
        paths.push(active_path.clone());
        #[cfg(test)]
        probe::PIECE_PATHS.fetch_add(paths.len() as u64, AtomicOrdering::Relaxed);
        let capture = Self {
            handle, shard_id: inner.shard_id, epoch: Arc::clone(&inner.recovery_epoch), active_epoch: Arc::clone(&inner.active_piece_epoch),
            mark, active_path, active_identity: None, active_file: None, facts, verified_facts: 0,
            complete: inner.recovery_mutations.load(AtomicOrdering::Acquire) == 0,
            active_end: 0, active_offset: 0, last_sequence: 0, active_first: None, active_last: 0,
            max_wal: 0, unreflected: false, boundaries: Some(Vec::new()),
        };
        Ok((capture, paths))
    }

    pub(super) fn active_opened(&mut self, identity: &CapturedPieceIdentity) {
        self.active_end = identity.len;
        self.active_identity = Some(identity.clone());
    }

    pub(super) fn skip(&mut self, path: &Path, span: IndexSegmentSpan) {
        self.fact_observed(path, None);
        self.last_sequence = self.last_sequence.max(span.end.saturating_sub(1));
    }

    fn fact_observed(&mut self, path: &Path, held: Option<&CapturedPieceIdentity>) {
        let Some(span) = sealed_index_log_span(path, self.shard_id) else { self.complete = false; return; };
        let Ok(meta) = storage::symlink_metadata(path) else { self.complete = false; return; };
        let Ok(identity) = CapturedPieceIdentity::of(&meta) else { self.complete = false; return; };
        if !meta.is_file() || held.is_some_and(|held| held != &identity) { self.complete = false; return; }
        let index = self.facts.partition_point(|piece| piece.span.unwrap().start < span.start);
        let Some(piece) = self.facts.get_mut(index).filter(|piece| piece.path == path && piece.span == Some(span)) else {
            self.complete = false; return;
        };
        piece.bytes = meta.len();
        self.verified_facts += 1;
    }

    pub(super) fn frame(&mut self, path: &Path, bytes: usize, payload: &[u8]) {
        let active = path == self.active_path;
        if active { self.active_offset = self.active_offset.saturating_add(bytes as u64); }
        if payload.iter().all(u8::is_ascii_whitespace) {
            if active { self.boundaries = None; }
            return;
        }
        let Ok(head) = decode_index_payload::<IndexRecordHead>(payload) else {
            self.complete = false;
            return;
        };
        if head.shard_id != self.shard_id || head.sequence <= self.last_sequence {
            self.complete = false;
        }
        self.last_sequence = self.last_sequence.max(head.sequence);
        if active {
            self.active_first.get_or_insert(head.sequence);
            self.active_last = head.sequence;
            self.max_wal = self.max_wal.max(head.applied_wal_sequence.unwrap_or(0));
            if let Some(boundaries) = &mut self.boundaries {
                if boundaries.len() < MAX_ACTIVE_GATE_RECORDS {
                    boundaries.push((head.sequence, self.active_offset));
                } else { self.boundaries = None; }
            }
        }
    }

    pub(super) fn delta(&mut self, path: &Path, record: &IndexDeltaRecord) {
        if path == self.active_path && record.applied_wal_sequence.is_none()
            && delta_record_carries_content_of(record) {
            self.unreflected = true;
        }
    }

    pub(super) fn piece_finished(
        &mut self, path: &Path, consumed: u64, identity: &CapturedPieceIdentity, file: CountedIndexLogFile<'_>,
    ) {
        if consumed != identity.len { self.complete = false; }
        if path == self.active_path { self.active_file = Some(MetadataFile(file.file)); }
        else { self.fact_observed(path, Some(identity)); }
        // A sealed FD closes here, while the walk has released its writer.
    }

    pub(super) fn finish(self) -> Option<Publication> {
        if !self.complete || self.active_offset != self.active_end || self.verified_facts != self.facts.len() { return None; }
        Some(Publication { capture: self, ledger: None })
    }
}

impl Publication {
    pub(super) fn publish(mut self, mut latest_meta: Option<MetaItem>) -> bool {
        #[cfg(test)]
        {
            let hook = BEFORE_RECOVERY_METADATA_ADOPTION.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook { hook(); }
        }
        // Build the complete ledger, including its byte tree, before any guard.
        self.ledger = Some(std::mem::take(&mut self.capture.facts).into());
        let visible = match storage::metadata(&self.capture.active_path) {
            Ok(meta) => CapturedPieceIdentity::of(&meta).ok(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => return false,
        };
        if visible != self.capture.active_identity { return false; }
        if let Some(file) = &self.capture.active_file {
            if file.0.metadata().ok().and_then(|meta| CapturedPieceIdentity::of(&meta).ok()) != visible { return false; }
        }
        let handle = Arc::clone(&self.capture.handle);
        // Existing order: metadata before selected writer. Nothing waits for the
        // metadata lock while it owns the writer, an owner or a directory guard.
        let mut meta = handle.meta.lock().expect("index meta lock poisoned");
        let mut inner = handle.writer.lock().expect("index log lock poisoned");
        let shard = inner.shard_id;
        if inner.shared_root.owner.check(&self.capture.active_path).is_err() {
            return false;
        }
        if !Arc::ptr_eq(&inner.recovery_epoch, &self.capture.epoch)
            || !Arc::ptr_eq(&inner.active_piece_epoch, &self.capture.active_epoch)
            || inner.recovery_mutations.load(AtomicOrdering::Acquire) != 0
            || inner.failed_append.is_some() || !inner.queued.is_empty() || !inner.stuck.is_empty()
            || inner.truncated_before(shard) != self.capture.mark
            || inner.active_len_by_shard.get(&shard).is_some_and(|(path, len)|
                path != &self.capture.active_path || *len != self.capture.active_end)
        { return false; }
        let ledger = self.ledger.take().expect("prepared recovery ledger");
        let bytes = ledger.bytes();
        let old_ledger = inner.sealed_ledger_by_shard.insert(shard, ledger);
        inner.verified_sealed_bytes = bytes;
        inner.sealed_catalog_inventory_verified = true;
        // The mark is an existing accepted Index retirement receipt. Even an
        // empty physical tail cannot reuse an ID which that receipt retired.
        let assigned = self.capture.last_sequence.max(self.capture.mark.saturating_sub(1));
        inner.last_sequence_by_shard.entry(shard).and_modify(|current| *current = (*current).max(assigned))
            .or_insert(assigned);
        // Zero bytes in an observed file and no file are different states.
        // A missing active piece supplies no present-file length to cache.
        if self.capture.active_identity.is_some() {
            inner.active_len_by_shard.insert(shard, (self.capture.active_path.clone(), self.capture.active_end));
        } else {
            inner.active_len_by_shard.remove(&shard);
        }
        let old_span = if let Some(first) = self.capture.active_first {
            let span = IndexSegmentSpan { start: first, end: self.capture.active_last.saturating_add(1),
                max_applied_wal: if self.capture.unreflected { INDEX_SEGMENT_UNREFLECTED } else { self.capture.max_wal } };
            inner.active_written_tip = Some((self.capture.active_path.clone(), self.capture.active_end, self.capture.active_last));
            inner.active_span_by_shard.insert(shard, ActiveIndexSegment { path: self.capture.active_path.clone(),
                len: self.capture.active_end, span })
        } else { None };
        let old_gate = if let Some(records) = self.capture.boundaries.take() {
            inner.active_gate_records_by_shard.insert(shard, ActiveIndexGateRecords {
                path: self.capture.active_path.clone(), len: self.capture.active_end, records })
        } else { None };
        if meta.is_none() { *meta = Some(latest_meta.take().unwrap_or_default()); }
        drop(inner);
        drop(meta);
        drop(old_ledger); drop(old_span); drop(old_gate);
        #[cfg(test)]
        ADOPTIONS.with(|count| count.set(count.get() + 1));
        true
    }
}

#[cfg(test)]
impl LocalIndexLogStore {
    pub(crate) fn recovery_metadata_ready_for_test(&self, shard: ShardId) -> bool {
        let handle = self.handle(shard);
        let meta = handle.meta.lock().unwrap();
        let inner = handle.writer.lock().unwrap();
        meta.is_some() && inner.sealed_catalog_inventory_verified
            && inner.last_sequence_by_shard.contains_key(&shard)
            && inner.active_len_by_shard.contains_key(&shard)
    }
}

#[cfg(test)]
#[path = "recovery_publication_tests.rs"]
mod tests;
