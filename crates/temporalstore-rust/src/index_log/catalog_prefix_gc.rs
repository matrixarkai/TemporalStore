// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::{
    decode_index_payload, delta_record_is_reflected_by, index_log_path, is_relocation_record,
    payload_says_it_is_not_a_delta, sealed_index_log_span, sync_index_gc_parent,
    CapturedPieceIdentity, IndexDeltaRecord, IndexLogError, IndexLogGcReport, IndexLogInner,
    IndexItemKind, IndexLogReadTally, IndexRecordHead, IndexSegmentSpan, IndexStreams, LocalIndexLogStore,
    SealedPieceFact,
};
use crate::types::ShardId;
use super::storage::{self, StorageFile};
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::{Arc, Weak};

/// Bind the cut to the exact published recovery root. A manifest covers
/// ordinary effects. A committed catalog can also supersede older catalog rows.
#[derive(Debug)]
pub(crate) struct CatalogIndexGc {
    pub(super) store: Weak<IndexStreams>,
    pub(super) shard_id: ShardId,
    origin: PrefixRoot,
    origin_sequence: u64,
    wal_anchor: u64,
    retain_from: u64,
    pub(super) active_validation: Arc<super::active_validation::ActiveValidation>,
}

#[derive(Debug)]
enum PrefixRoot {
    /// The real dump's durable meta follows its bucket records. Only ordinary
    /// physical deltas below its claims frontier can retire; snapshot/meta rows stay.
    BucketFrontier {
        path: PathBuf,
        identity: CapturedPieceIdentity,
        writer_epoch: Arc<()>,
        scan_epoch: Option<ManifestScanEpoch>,
        index_frontier: u64,
    },
    /// This file was just atomically persisted by the captured owner's publisher.
    /// Its namespace is protected by that publication state/revision at adoption;
    /// idle base grants retain no FD. The active extent has its own capped FD.
    Base {
        path: PathBuf,
        identity: CapturedPieceIdentity,
        scan_epoch: Option<ManifestScanEpoch>,
        relocations: Option<Arc<super::CapturedRelocations>>,
    },
    Catalog {
        file: StorageFile,
        committed_end: u64,
    },
    Manifest {
        path: PathBuf,
        file: StorageFile,
        identity: CapturedPieceIdentity,
        scan_epoch: Option<ManifestScanEpoch>,
    },
}

/// In-memory progress can cross consecutive compatible manifest publications.
/// This marker owns no recovery root and grants no retirement authority.
#[derive(Clone, Debug)]
struct ManifestScanEpoch(Arc<()>);

impl PartialEq for ManifestScanEpoch {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ManifestScanEpoch {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IndexPrefixCut {
    pub(crate) wal_through: u64,
    pub(crate) retain_index_from: u64,
}

impl IndexPrefixCut {
    fn covers(self, prior: Self) -> bool {
        self.wal_through >= prior.wal_through && self.retain_index_from >= prior.retain_index_from
    }
}

impl CatalogIndexGc {
    /// Constructed under the writer, transferred to the caller after the barrier.
    pub(super) fn capture(
        store: &Arc<IndexStreams>,
        shard_id: ShardId,
        file: &StorageFile,
        wal_anchor: u64,
        catalog_sequence: u64,
        captured_through: u64,
    ) -> Option<Self> {
        if !cfg!(unix) || catalog_sequence <= captured_through {
            return None;
        }
        Some(Self {
            store: Arc::downgrade(store),
            shard_id,
            origin: PrefixRoot::Catalog {
                file: file.try_clone().ok()?,
                committed_end: file.metadata().ok()?.len(),
            },
            origin_sequence: catalog_sequence,
            wal_anchor,
            retain_from: catalog_sequence.min(captured_through.saturating_add(1)),
            active_validation: Default::default(),
        })
    }

    pub(crate) fn published_manifest(
        store: &LocalIndexLogStore,
        shard_id: ShardId,
        path: PathBuf,
        wal_anchor: u64,
        index_sequence: u64,
    ) -> Option<Self> {
        // Measured through storage, so a root served from an object store answers the same way.
        let metadata = storage::metadata(&path).ok()?;
        if !cfg!(unix) || !metadata.is_file() || wal_anchor == 0 || index_sequence == 0 {
            return None;
        }
        let identity = CapturedPieceIdentity::of(&metadata).ok()?;
        let file = storage::open_read(&path).ok()?;
        if CapturedPieceIdentity::of(&file.metadata().ok()?).ok()? != identity {
            return None;
        }
        Some(Self {
            store: Arc::downgrade(&store.streams),
            shard_id,
            origin: PrefixRoot::Manifest {
                path,
                file,
                identity,
                scan_epoch: None,
            },
            origin_sequence: index_sequence,
            wal_anchor,
            retain_from: index_sequence.saturating_add(1),
            active_validation: Default::default(),
        })
    }

    /// The caller has durably published this complete base from an owner capture.
    /// `index_sequence` was sampled BEFORE that capture, never from its later tail.
    pub(crate) fn published_base(
        store: &LocalIndexLogStore, shard_id: ShardId, path: PathBuf,
        wal_anchor: u64, index_sequence: u64,
    ) -> Option<Self> {
        let metadata = storage::metadata(&path).ok()?;
        if !cfg!(unix) || !metadata.is_file() || wal_anchor == 0 || index_sequence == 0 {
            return None;
        }
        Some(Self {
            store: Arc::downgrade(&store.streams), shard_id,
            origin: PrefixRoot::Base {
                path, identity: CapturedPieceIdentity::of(&metadata).ok()?, scan_epoch: None,
                relocations: None,
            },
            origin_sequence: index_sequence, wal_anchor,
            retain_from: index_sequence.saturating_add(1), active_validation: Default::default(),
        })
    }

    pub(crate) fn is_manifest(&self) -> bool {
        matches!(&self.origin, PrefixRoot::Manifest { .. } | PrefixRoot::Base { .. })
    }

    pub(crate) fn is_periodic_root(&self) -> bool {
        self.is_manifest() || matches!(&self.origin, PrefixRoot::BucketFrontier { .. })
    }

    fn supersedes_unanchored_meta(&self, record: &IndexDeltaRecord) -> bool {
        // Catalog capture is issued only for a durable, nonempty whole catalog.
        // Recovery selects the newest such record in Index sequence order.
        matches!(&self.origin, PrefixRoot::Catalog { .. })
            && record.sequence < self.retain_from
            && record.sequence < self.origin_sequence
            && record.applied_wal_sequence.is_none()
            && record.meta.is_some()
            && record.items.is_empty()
            && record.key_states.is_empty()
            && record.upsert.legacy_upsert() == Some(false)
            && record.relocated_from.is_empty()
            && record.relocated_elements.is_empty()
    }

    /// Only the actual whole-state base publisher grants the load fold's full
    /// model/TTL coverage. A bucket frontier does not prove those opaque effects.
    /// Catalog metadata and conditional placements remain in the replacement.
    pub(crate) fn reflects_survivor_record(&self, record: &IndexDeltaRecord, wal: u64) -> bool {
        if record.meta.is_some() { return false; }
        if record.items.iter().chain(&record.relocated_from)
            .any(|item| !super::MODEL_ID_NUMBERS.contains(&item.model_id.as_str())) { return false; }
        if !record.relocated_from.is_empty() || !record.relocated_elements.is_empty() {
            return matches!(&self.origin, PrefixRoot::Base { relocations: Some(capture), .. }
                if super::is_relocation_record(record) && record.sequence <= capture.through_sequence);
        }
        let scope = matches!(&self.origin, PrefixRoot::Base { .. })
            || covered_manifest_record(record);
        scope && delta_record_is_reflected_by(record, wal)
    }

    pub(super) fn covers_superseded_meta(&self, record: &IndexDeltaRecord, wal: u64) -> bool {
        // Both metadata readers choose the last record (the catalog reader the
        // last NONEMPTY catalog). The cursor retains both of those actual rows.
        // Mixed effects and uncovered WAL anchors are not metadata-only debt.
        record.meta.is_some() && record.items.is_empty() && record.key_states.is_empty()
            && record.relocated_from.is_empty() && record.relocated_elements.is_empty()
            && record.upsert.replacement_keys().is_none()
            && (record.applied_wal_sequence.is_none()
                || (matches!(&self.origin, PrefixRoot::Base { .. })
                    && record.applied_wal_sequence.is_some_and(|anchor| anchor <= wal)))
    }

    /// The caller consumed these exact conditional placements before publication
    /// and proved the owned capture already contained the adopted placements:
    /// folding changed zero live placements. Snapshot-only moves grant no cleanup.
    pub(crate) fn with_consumed_relocations(mut self, capture: Arc<super::CapturedRelocations>) -> Self {
        if capture.store == self.store.as_ptr() as usize && capture.shard_id == self.shard_id {
            if let PrefixRoot::Base { relocations, .. } = &mut self.origin {
                *relocations = Some(capture);
            }
        }
        self
    }

    fn preserves_survivor_scope(&self, prior: &Self) -> bool {
        match (&self.origin, &prior.origin) {
            (PrefixRoot::Base { relocations: next, .. }, PrefixRoot::Base { relocations: old, .. }) =>
                old.as_ref().is_none_or(|old|
                    next.as_ref().is_some_and(|next| next.through_sequence >= old.through_sequence)),
            (_, PrefixRoot::Base { .. }) => false,
            _ => true,
        }
    }

    /// Called only with the actual result of the durable dumped-frontier append.
    pub(super) fn recorded_frontier(
        store: &Arc<IndexStreams>, shard: ShardId, file: &StorageFile,
        path: &std::path::Path, epoch: &Arc<()>, sequence: u64, wal: u64, index: u64, end: u64,
    ) -> Option<Self> {
        if !cfg!(unix) || wal == 0 || index == 0 {
            return None;
        }
        let metadata = file.metadata().ok()?;
        let identity = CapturedPieceIdentity::of(&metadata).ok()?;
        if identity.len != end { return None; }
        Some(Self {
            store: Arc::downgrade(store), shard_id: shard,
            origin: PrefixRoot::BucketFrontier {
                path: path.to_path_buf(), identity, writer_epoch: Arc::clone(epoch), scan_epoch: None,
                index_frontier: index,
            },
            origin_sequence: sequence, wal_anchor: wal,
            retain_from: sequence.min(index.saturating_add(1)),
            active_validation: Default::default(),
        })
    }

    pub(super) fn frontier_record(&self) -> Option<(u64, u64, u64)> {
        match &self.origin {
            PrefixRoot::BucketFrontier { index_frontier, .. } =>
                Some((self.origin_sequence, self.wal_anchor, *index_frontier)),
            _ => None,
        }
    }

    fn manifest_scan_epoch(&self) -> Option<&ManifestScanEpoch> {
        match &self.origin {
            PrefixRoot::Manifest { scan_epoch, .. } | PrefixRoot::Base { scan_epoch, .. }
                | PrefixRoot::BucketFrontier { scan_epoch, .. } => scan_epoch.as_ref(),
            PrefixRoot::Catalog { .. } => None,
        }
    }

    /// Called by the publisher with the displaced root from the same owner.
    /// Install, failed publication and non-covering publication break the chain.
    pub(crate) fn continue_manifest_scan_from(&mut self, previous: Option<&Self>) {
        let inherited = previous
            .filter(|prior| {
                self.store.ptr_eq(&prior.store) && self.shard_id == prior.shard_id
                    && self.cut().covers(prior.cut())
                    && self.preserves_survivor_scope(prior)
            })
            .and_then(Self::manifest_scan_epoch)
            .cloned();
        if let PrefixRoot::Manifest { scan_epoch, .. } | PrefixRoot::Base { scan_epoch, .. }
            | PrefixRoot::BucketFrontier { scan_epoch, .. } = &mut self.origin {
            if inherited.is_some() {
                if let Some(prior) = previous {
                    self.active_validation = Arc::clone(&prior.active_validation);
                }
            }
            *scan_epoch = Some(inherited.unwrap_or_else(|| ManifestScanEpoch(Arc::new(()))));
        }
    }

    pub(crate) fn shares_active_validation(&self, prior: &Self) -> bool {
        Arc::ptr_eq(&self.active_validation, &prior.active_validation)
    }

    pub(crate) fn cut(&self) -> IndexPrefixCut {
        IndexPrefixCut {
            wal_through: self.wal_anchor,
            retain_index_from: self.retain_from,
        }
    }

    pub(crate) fn wal_anchor(&self) -> u64 {
        self.wal_anchor
    }

    pub(super) fn origin_is_retained(&self, inner: &IndexLogInner) -> bool {
        // File-descriptor identity, never just a sequence in a sealed name.
        let identity = |path: &std::path::Path| {
            storage::metadata(&path)
                .ok()
                .and_then(|meta| CapturedPieceIdentity::of(&meta).ok())
        };
        let (file, committed_end) = match &self.origin {
            PrefixRoot::BucketFrontier { path, identity: committed, writer_epoch, .. } => {
                if inner.truncated_before_by_shard.get(&self.shard_id).copied().unwrap_or(0) > self.origin_sequence {
                    return false;
                }
                if Arc::ptr_eq(writer_epoch, &inner.active_piece_epoch)
                    && identity(path).is_some_and(|visible| committed.permits_append(&visible)) {
                    return true;
                }
                // A normal seal changes the name, not the captured physical inode.
                // Replacement at either name still fails this exact identity check.
                return inner.sealed_ledger_by_shard.get(&self.shard_id)
                    .and_then(|ledger| ledger.containing(self.origin_sequence))
                    .and_then(|piece| identity(&piece.path))
                    .is_some_and(|visible| committed.permits_append(&visible));
            }
            PrefixRoot::Base { path, identity: committed, .. } => {
                return identity(path).is_some_and(|visible| &visible == committed);
            }
            PrefixRoot::Manifest {
                path,
                file,
                identity: committed,
                ..
            } => {
                return file
                    .metadata()
                    .is_ok_and(|metadata| metadata.len() == committed.len)
                    && identity(path).is_some_and(|visible| &visible == committed);
            }
            PrefixRoot::Catalog {
                file,
                committed_end,
            } => (file, committed_end),
        };
        let Some(origin) = file
            .metadata()
            .ok()
            .and_then(|meta| CapturedPieceIdentity::of(&meta).ok())
        else {
            return false;
        };
        if origin.len < *committed_end {
            return false;
        }
        let active = index_log_path(&inner.root, self.shard_id);
        if identity(&active).is_some_and(|found| origin.permits_append(&found)) {
            return true;
        }
        inner
            .sealed_ledger_by_shard
            .get(&self.shard_id)
            .and_then(|sealed| {
                sealed.containing(self.origin_sequence)
            })
            .and_then(|piece| identity(&piece.path))
            .is_some_and(|found| found == origin)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PrefixCursor {
    origin_sequence: u64,
    cut: IndexPrefixCut,
    retains_catalog: bool,
    manifest_scan_epoch: Option<ManifestScanEpoch>,
    path: PathBuf,
    span: IndexSegmentSpan,
    identity: CapturedPieceIdentity,
    offset: u64,
    last_sequence: u64,
    records: usize,
}

pub(crate) struct CatalogPrefixRound {
    saved: Option<PrefixCursor>,
    scanned: PrefixCursor,
    source: StorageFile,
    pub(crate) frames_read: usize,
}

pub(crate) enum PreparedCatalogPrefix {
    Ineligible,
    Blocked,
    NeedsRelocationProof,
    Pinned,
    Scan(CatalogPrefixRound),
}

pub(crate) enum CatalogPrefixStep {
    Ineligible,
    Blocked,
    NeedsRelocationProof,
    Pinned,
    Stale,
    Pending,
    Removed(IndexLogGcReport),
    Active(super::active_validation::ActiveValidationStep),
}

impl CatalogPrefixStep {
    pub(crate) fn is_pending(&self) -> bool {
        matches!(self, Self::Pending | Self::Active(super::active_validation::ActiveValidationStep::Pending { .. }
            | super::active_validation::ActiveValidationStep::Busy))
    }

    pub(crate) fn physical_frames(&self) -> usize {
        match self {
            Self::Active(super::active_validation::ActiveValidationStep::Pending { physical_frames }
                | super::active_validation::ActiveValidationStep::Complete { physical_frames, .. }) => *physical_frames,
            _ => 0,
        }
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_PREFIX_SCAN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static PREFIX_WORK: std::cell::Cell<PrefixWork> = std::cell::Cell::new(PrefixWork::default());
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct PrefixWork {
    pub(crate) frames: usize,
    pub(crate) framed_bytes: u64,
    pub(crate) file_read_bytes: u64,
    pub(crate) copied_bytes: u64,
    pub(crate) removed_records: usize,
    pub(crate) removed_bytes: u64,
    pub(crate) writer_acquisitions: usize,
    pub(crate) writer_wait_ns: u128,
    pub(crate) writer_hold_ns: u128,
    pub(crate) cold_inventory_pieces: usize,
    pub(crate) cold_directory_entries: usize,
}

#[cfg(test)]
pub(crate) fn take_prefix_work_for_test() -> PrefixWork {
    PREFIX_WORK.with(|work| work.take())
}

#[cfg(test)]
fn note_work(note: impl FnOnce(&mut PrefixWork)) {
    PREFIX_WORK.with(|cell| {
        let mut work = cell.get();
        note(&mut work);
        cell.set(work);
    });
}

#[cfg(test)]
struct PrefixWriterProbe(std::time::Instant);

#[cfg(test)]
impl PrefixWriterProbe {
    fn acquired(waiting_since: std::time::Instant) -> Self {
        let held_since = std::time::Instant::now();
        note_work(|work| {
            work.writer_acquisitions += 1;
            work.writer_wait_ns += held_since.duration_since(waiting_since).as_nanos();
        });
        Self(held_since)
    }
}

#[cfg(test)]
impl Drop for PrefixWriterProbe {
    fn drop(&mut self) {
        note_work(|work| work.writer_hold_ns += self.0.elapsed().as_nanos());
    }
}

pub(super) fn covered_manifest_record(record: &IndexDeltaRecord) -> bool {
    record.applied_wal_sequence.is_some()
        && record.meta.is_none()
        && record.key_states.is_empty()
        && record.relocated_from.is_empty()
        && record.relocated_elements.is_empty()
        && record.items.iter().all(|item| {
            item.kind == IndexItemKind::Block
                && matches!(item.model_id.as_str(), "string" | "hash" | "set" | "zset" | "list")
                && !item.deleted
                && item.entry.as_ref().is_some_and(|entry| {
                    !crate::wal_record::is_wal_resident(entry.block_slab_id())
                })
        })
}

impl LocalIndexLogStore {
    /// Sample the assigned cut before capturing the shard image. Unknown or
    /// contended writers retain the existing checkpoint path.
    pub(crate) fn cached_catalog_gc_capture_sequence(&self, shard_id: ShardId) -> Option<u64> {
        let stream = self.stream(shard_id);
        let inner = stream.try_lock().ok()?;
        inner.check_append_fence().ok()?;
        inner.last_sequence_by_shard.get(&shard_id).copied()
    }

    /// Capture the leading immutable piece under its writer. Decode a limited
    /// number of physical frames from that captured inode outside the writer.
    #[cfg(test)]
    pub(crate) fn prepare_catalog_prefix_gc(
        &self,
        authority: &CatalogIndexGc,
        max_entries: usize,
    ) -> Result<PreparedCatalogPrefix, IndexLogError> {
        self.prepare_index_prefix_gc(authority, authority.cut(), max_entries)
    }

    pub(crate) fn prepare_index_prefix_gc(
        &self,
        authority: &CatalogIndexGc,
        limit: IndexPrefixCut,
        max_entries: usize,
    ) -> Result<PreparedCatalogPrefix, IndexLogError> {
        let cut = IndexPrefixCut {
            wal_through: limit.wal_through.min(authority.wal_anchor),
            retain_index_from: limit.retain_index_from.min(authority.retain_from),
        };
        if cut.wal_through == 0 || cut.retain_index_from <= 1 {
            return Ok(PreparedCatalogPrefix::Pinned);
        }
        if max_entries == 0 || !authority.store.ptr_eq(&Arc::downgrade(&self.streams)) {
            return Ok(PreparedCatalogPrefix::Blocked);
        }
        let shard_id = authority.shard_id;
        let stream = self.stream(shard_id);
        let mut tally = IndexLogReadTally::start();
        let (file, saved, mut scanned) = {
            #[cfg(test)]
            let waiting_since = std::time::Instant::now();
            let mut inner = stream.lock().expect("index log lock poisoned");
            #[cfg(test)]
            let _hold = PrefixWriterProbe::acquired(waiting_since);
            inner.check_append_fence()?;
            inner.shared_root.owner.check(&inner.root)?;
            inner.verify_catalog_inventory()?;
            if !authority.origin_is_retained(&inner) {
                return Ok(PreparedCatalogPrefix::Blocked);
            }
            let Some(first) = inner
                .sealed_ledger_by_shard
                .get(&shard_id)
                .and_then(|sealed| sealed.front())
            else {
                return Ok(PreparedCatalogPrefix::Ineligible);
            };
            let Some(span) = first.span else {
                return Ok(PreparedCatalogPrefix::Blocked);
            };
            if span.end > authority.retain_from {
                return Ok(PreparedCatalogPrefix::Blocked);
            }
            if span.end > cut.retain_index_from {
                return Ok(PreparedCatalogPrefix::Pinned);
            }
            let file = super::CountedIndexLogFile {
                file: inner.shared_root.owner.open_index_source(&first.path)?,
                tally: &mut tally,
            };
            let identity = CapturedPieceIdentity::of(&file.metadata()?)?;
            if identity.len != first.bytes {
                // A stale inventory can never authorize removal.
                inner.sealed_ledger_by_shard.remove(&shard_id);
                return Ok(PreparedCatalogPrefix::Blocked);
            }
            let saved = inner.catalog_prefix_cursor.clone();
            let mut cursor = PrefixCursor {
                origin_sequence: authority.origin_sequence,
                cut,
                retains_catalog: authority.is_periodic_root(),
                manifest_scan_epoch: authority.manifest_scan_epoch().cloned(),
                path: first.path.clone(),
                span,
                identity,
                offset: 0,
                last_sequence: 0,
                records: 0,
            };
            if let Some(prior) = saved.as_ref().filter(|prior| {
                let same_origin = prior.origin_sequence == cursor.origin_sequence
                    && prior.cut == cursor.cut;
                let compatible_successor = cursor.manifest_scan_epoch.is_some()
                    && cursor.origin_sequence >= prior.origin_sequence
                    && cursor.cut.covers(prior.cut);
                (same_origin || compatible_successor)
                    && prior.manifest_scan_epoch == cursor.manifest_scan_epoch
                    && prior.retains_catalog == cursor.retains_catalog
                    && prior.path == cursor.path
                    && prior.span == cursor.span
                    && prior.identity == cursor.identity
            }) {
                cursor.offset = prior.offset;
                cursor.last_sequence = prior.last_sequence;
                cursor.records = prior.records;
            }
            (file, saved, cursor)
        };

        #[cfg(test)]
        {
            let hook = BEFORE_PREFIX_SCAN.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook {
                hook();
            }
        }
        let mut file = file;
        file.seek(SeekFrom::Start(scanned.offset))?;
        let mut reader = BufReader::new(file.take(scanned.identity.len - scanned.offset));
        let mut frames_read = 0;
        while frames_read < max_entries && scanned.offset < scanned.identity.len {
            let Some((frame_bytes, payload)) = crate::log_framing::read_frame(&mut reader)? else {
                return Err(IndexLogError::Corruption(
                    "incomplete sealed Index frame".into(),
                ));
            };
            frames_read += 1;
            #[cfg(test)]
            note_work(|work| {
                work.frames += 1;
                work.framed_bytes += frame_bytes as u64;
            });
            scanned.offset += frame_bytes as u64;
            if payload.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let (sequence, needs_relocation_proof) = if payload_says_it_is_not_a_delta(&payload) {
                let head: IndexRecordHead = decode_index_payload(&payload)?;
                if matches!(&authority.origin, PrefixRoot::BucketFrontier { .. }) {
                    return Ok(PreparedCatalogPrefix::Blocked);
                }
                if head.shard_id != shard_id {
                    return Ok(PreparedCatalogPrefix::Blocked);
                }
                (head.sequence, false)
            } else {
                let record: IndexDeltaRecord = decode_index_payload(&payload)?;
                let relocation = is_relocation_record(&record);
                let superseded_meta = authority.supersedes_unanchored_meta(&record);
                // The base reflects all anchored model and key-state effects at
                // this cut. A later committed catalog replaces old catalog rows.
                // A relocation needs its separate exact captured-piece proof.
                if record.shard_id != shard_id
                    || (!relocation && (!record.relocated_from.is_empty()
                        || (!superseded_meta && !delta_record_is_reflected_by(&record, authority.wal_anchor))
                        || (authority.is_periodic_root() && !covered_manifest_record(&record))))
                {
                    return Ok(PreparedCatalogPrefix::Blocked);
                }
                if !relocation && !superseded_meta && !delta_record_is_reflected_by(&record, cut.wal_through) {
                    return Ok(PreparedCatalogPrefix::Pinned);
                }
                (record.sequence, relocation)
            };
            let first_valid = scanned.records != 0 || sequence == scanned.span.start;
            if !first_valid || sequence <= scanned.last_sequence || sequence >= scanned.span.end {
                return Err(IndexLogError::Corruption(
                    "sealed Index extent disagrees with its records".into(),
                ));
            }
            scanned.last_sequence = sequence;
            scanned.records += 1;
            if needs_relocation_proof {
                if scanned.offset == scanned.identity.len
                    && sequence.checked_add(1) != Some(scanned.span.end)
                {
                    return Err(IndexLogError::Corruption(
                        "sealed Index extent has no verified endpoint".into(),
                    ));
                }
                // A reason to request the captured-piece proof, never authority by itself.
                return Ok(PreparedCatalogPrefix::NeedsRelocationProof);
            }
        }
        if scanned.offset == scanned.identity.len
            && scanned.last_sequence.checked_add(1) != Some(scanned.span.end)
        {
            return Err(IndexLogError::Corruption(
                "sealed Index extent has no verified endpoint".into(),
            ));
        }
        let source = reader.into_inner().into_inner().file;
        #[cfg(test)]
        note_work(|work| work.file_read_bytes += tally.bytes);
        Ok(PreparedCatalogPrefix::Scan(CatalogPrefixRound {
            saved,
            scanned,
            source,
            frames_read,
        }))
    }

    /// The caller holds the live checkpoint publication fence only for adoption.
    /// Revalidate the leading immutable file, cursor and replacement catalog.
    pub(crate) fn adopt_catalog_prefix_gc(
        &self,
        authority: &CatalogIndexGc,
        round: CatalogPrefixRound,
    ) -> Result<CatalogPrefixStep, IndexLogError> {
        let shard_id = authority.shard_id;
        let stream = self.stream(shard_id);
        #[cfg(test)]
        let waiting_since = std::time::Instant::now();
        let mut inner = stream.lock().expect("index log lock poisoned");
        #[cfg(test)]
        let _hold = PrefixWriterProbe::acquired(waiting_since);
        inner.check_append_fence()?;
        inner.shared_root.owner.check(&inner.root)?;
        let cursor = round.scanned;
        let eligible = authority.store.ptr_eq(&Arc::downgrade(&self.streams))
            && inner.sealed_catalog_inventory_verified
            && cursor.origin_sequence == authority.origin_sequence
            && cursor.retains_catalog == authority.is_periodic_root()
            && cursor.manifest_scan_epoch.as_ref() == authority.manifest_scan_epoch()
            && cursor.cut.wal_through <= authority.wal_anchor
            && cursor.span.end <= cursor.cut.retain_index_from
            && cursor.cut.retain_index_from <= authority.retain_from
            && inner.catalog_prefix_cursor == round.saved
            && round.source.belongs_to_current_root(&cursor.path)
            && round.source.metadata().ok()
                .and_then(|metadata| CapturedPieceIdentity::of(&metadata).ok())
                .is_some_and(|identity| cursor.identity == identity)
            && inner
                .sealed_ledger_by_shard
                .get(&shard_id)
                .and_then(|sealed| sealed.front())
                .is_some_and(|first| first.path == cursor.path && first.span == Some(cursor.span))
            && storage::metadata(&cursor.path)
                .ok()
                .and_then(|meta| CapturedPieceIdentity::of(&meta).ok())
                .is_some_and(|identity| cursor.identity == identity)
            && authority.origin_is_retained(&inner);
        if !eligible {
            return Ok(CatalogPrefixStep::Stale);
        }
        // The records this step read are truncated now, as the stream truncates through what a
        // scan has passed: readers stop seeing them and the gate stops counting them before the
        // piece itself goes, which waits for the cursor to reach its end.
        if cursor.last_sequence > 0 {
            inner.truncate_before(shard_id, cursor.last_sequence.saturating_add(1))?;
        }
        if cursor.offset < cursor.identity.len {
            inner.catalog_prefix_cursor = Some(cursor);
            return Ok(CatalogPrefixStep::Pending);
        }
        let active = index_log_path(&inner.root, shard_id);
        let active_bytes = storage::metadata(&active).map_or(0, |meta| meta.len());
        let bytes_before = inner.verified_sealed_bytes.saturating_add(active_bytes);
        inner.catalog_prefix_cursor = None;
        inner.recovery_epoch = Arc::new(());
        let removed =
            round.source.remove_index_piece(&cursor.path)
                .and_then(|()| sync_index_gc_parent(&cursor.path));
        match removed {
            Ok(true) => {
                inner
                    .sealed_ledger_by_shard
                    .get_mut(&shard_id)
                    .expect("verified sealed prefix")
                    .pop_front();
                inner.verified_sealed_bytes = inner.verified_sealed_bytes.saturating_sub(cursor.identity.len);
            }
            Ok(false) => {
                inner.sealed_ledger_by_shard.remove(&shard_id);
                return Err(
                    std::io::Error::other("Index prefix directory sync unavailable").into(),
                );
            }
            Err(error) => {
                inner.sealed_ledger_by_shard.remove(&shard_id);
                return Err(error.into());
            }
        }
        if let Some(dumped) = inner.last_dumped_len_by_shard.get_mut(&shard_id) {
            *dumped = dumped.saturating_sub(cursor.identity.len);
        }
        let report = IndexLogGcReport {
            shard_id,
            retain_from_sequence: cursor.cut.retain_index_from,
            records_removed: cursor.records,
            dropped_segments: 1,
            dropped_segment_bytes: cursor.identity.len,
            bytes_before,
            bytes_after: bytes_before.saturating_sub(cursor.identity.len),
            rewrite_skipped: true,
            ..IndexLogGcReport::default()
        };
        #[cfg(test)]
        note_work(|work| {
            work.removed_records += report.records_removed;
            work.removed_bytes += report.dropped_segment_bytes;
            work.copied_bytes += report.bytes_copied;
        });
        Ok(CatalogPrefixStep::Removed(report))
    }
}

impl IndexLogInner {
    pub(super) fn verify_catalog_inventory(&mut self) -> Result<(), IndexLogError> {
        let shard_id = self.shard_id;
        if self.sealed_catalog_inventory_verified
            && self.sealed_ledger_by_shard.contains_key(&shard_id)
        {
            return Ok(());
        }
        #[cfg(test)]
        super::probe::DIR_LISTINGS.fetch_add(1, super::AtomicOrdering::Relaxed);
        let mut sealed = Vec::new();
        let mut bytes = 0_u64;
        for entry in storage::index_candidates(&self.root, shard_id)? {
            #[cfg(test)]
            note_work(|work| work.cold_directory_entries += 1);
            let entry = entry?;
            let path = entry.into_path();
            let Some(span) = sealed_index_log_span(&path, shard_id) else {
                continue;
            };
            let len = self.shared_root.owner.sealed_index_len(&path)?;
            let Some(len) = len.filter(|_| span.start < span.end) else {
                return Err(IndexLogError::Corruption(
                    "invalid sealed Index file".into(),
                ));
            };
            #[cfg(test)]
            note_work(|work| work.cold_inventory_pieces += 1);
            bytes = bytes.saturating_add(len);
            sealed.push(SealedPieceFact {
                path,
                span: Some(span),
                bytes: len,
            });
        }
        sealed.sort_unstable_by_key(|piece| piece.span.expect("parsed sealed span").start);
        if sealed.windows(2).any(|pair| {
            pair[0].span.expect("parsed sealed span").end
                > pair[1].span.expect("parsed sealed span").start
        }) {
            return Err(IndexLogError::Corruption(
                "overlapping sealed Index files".into(),
            ));
        }
        // A takeover during the listing can also leave an empty inventory.
        self.shared_root.owner.check(&self.root)?;
        self.sealed_ledger_by_shard.insert(shard_id, sealed.into());
        self.verified_sealed_bytes = bytes;
        self.sealed_catalog_inventory_verified = true;
        Ok(())
    }
}
