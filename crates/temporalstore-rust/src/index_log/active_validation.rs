// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::io::Take;

const MAX_ACTIVE_VALIDATION_FILES: usize = 32;
const MAX_ACTIVE_REWRITE_BYTES: usize = 256 * 1024 * 1024;
const MAX_ACTIVE_PHYSICAL_FRAMES: usize = 200;
static NEXT_REWRITE_FILE: AtomicUsize = AtomicUsize::new(1);

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_ACTIVE_SCAN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(crate) static BEFORE_ACTIVE_FD_DROP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(crate) static BEFORE_SURVIVOR_BARRIER: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static FAIL_SURVIVOR_BARRIER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_SURVIVOR_INSTALL_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[derive(Debug, Default)]
pub(super) struct ActiveValidation {
    pub(super) cancelled: AtomicBool,
    state: Mutex<ScanState>,
    pub(super) pressure: Mutex<super::pressure_continuation::PressureState>,
}

#[derive(Debug, Default)]
enum ScanState {
    #[default]
    Empty,
    Reading(Arc<()>),
    Ready(Cursor),
    Between(PieceProgress),
}

#[derive(Debug)]
struct PieceProgress {
    next_sequence: u64,
    cut: IndexPrefixCut,
    mark: u64,
    allow_prefix: bool,
    report: IndexLogGcReport,
}

/// A writer updates only this small locator at a successful seal. The cursor's
/// open descriptor remains authoritative; the locator alone never authorizes GC.
#[derive(Clone, Debug)]
pub(super) enum SourceLocation {
    Active { path: PathBuf, epoch: Arc<()> },
    Sealed { path: PathBuf, span: IndexSegmentSpan, end: u64 },
    Stale,
}

fn empty_report(shard_id: ShardId, cut: IndexPrefixCut) -> IndexLogGcReport {
    IndexLogGcReport { shard_id, retain_from_sequence: cut.retain_index_from,
        max_entries_per_round: MAX_ACTIVE_PHYSICAL_FRAMES, rewrite_skipped: true, ..Default::default() }
}

/// Select only physical work before the session's fixed cut. Pending logical
/// assignments are not files and never extend that finite selection.
fn select_source(
    inner: &mut IndexLogInner, next: u64, before: u64,
) -> Result<Option<(PathBuf, Option<IndexSegmentSpan>, Option<u64>)>, IndexLogError> {
    if next >= before { return Ok(None); }
    let shard = inner.shard_id;
    if let Some(piece) = inner.sealed_ledger_by_shard.get(&shard).and_then(|ledger| ledger.at_or_after(next)) {
        let span = piece.span.ok_or_else(|| IndexLogError::Corruption("unnamed survivor source".into()))?;
        return Ok((span.start < before).then(|| (piece.path.clone(), Some(span), Some(piece.bytes))));
    }
    let path = index_log_path(&inner.root, shard);
    let length = match inner.active_len_by_shard.get(&shard).filter(|(named, _)| named == &path) {
        Some((_, len)) => *len,
        None => match storage::metadata(&path) {
            Ok(meta) => { let len = meta.len(); inner.active_len_by_shard.insert(shard, (path.clone(), len)); len },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        },
    };
    if length == 0 { return Ok(None); }
    if inner.active_span_by_shard.get(&shard)
        .is_some_and(|active| active.path == path && active.len == length && active.span.start >= before) {
        return Ok(None);
    }
    Ok(Some((path, None, Some(length))))
}

fn add_report(prior: Option<IndexLogGcReport>, report: IndexLogGcReport) -> IndexLogGcReport {
    let Some(mut total) = prior else { return report; };
    total.records_before = total.records_before.saturating_add(report.records_before);
    total.records_after = total.records_after.saturating_add(report.records_after);
    total.records_removed = total.records_removed.saturating_add(report.records_removed);
    total.removable_records_before_budget = total.removable_records_before_budget.saturating_add(report.removable_records_before_budget);
    total.bytes_before = total.bytes_before.saturating_add(report.bytes_before);
    total.bytes_after = total.bytes_after.saturating_add(report.bytes_after);
    total.reclaimable_bytes = total.reclaimable_bytes.saturating_add(report.reclaimable_bytes);
    total.bytes_copied = total.bytes_copied.saturating_add(report.bytes_copied);
    total.rewrite_skipped &= report.rewrite_skipped;
    total.max_entries_per_round = report.max_entries_per_round;
    total
}

#[derive(Debug)]
struct FilePermit(Arc<AtomicUsize>);

impl Drop for FilePermit {
    fn drop(&mut self) { self.0.fetch_sub(2, AtomicOrdering::AcqRel); }
}

#[derive(Debug)]
struct BytePermit { used: Arc<AtomicUsize>, bytes: usize }

impl BytePermit {
    fn extend(&mut self, bytes: u64) -> bool {
        let Ok(bytes) = usize::try_from(bytes) else { return false; };
        if self.used.fetch_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire,
            |used| used.checked_add(bytes).filter(|next| *next <= MAX_ACTIVE_REWRITE_BYTES)).is_err() {
            return false;
        }
        self.bytes += bytes;
        true
    }
}

impl Drop for BytePermit {
    fn drop(&mut self) { self.used.fetch_sub(self.bytes, AtomicOrdering::AcqRel); }
}

/// A private append recipient, never a recovery root until namespace adoption.
/// The ticket belongs to this exact file, not to the active source's fsync gate.
#[derive(Debug)]
struct Survivors {
    file: Option<StorageFile>,
    path: PathBuf,
    durability: IndexFileDurability,
    ticket: Option<crate::flush_gate::FlushTicket>,
    bytes: u64,
    durable: bool,
    installed: bool,
    cleanup_failed: Arc<AtomicBool>,
    _space: BytePermit,
}

impl Drop for Survivors {
    fn drop(&mut self) {
        let Some(file) = self.file.take() else { return; };
        if !self.installed {
            if let Err(error) = file.remove_index_piece(&self.path) {
                self.cleanup_failed.store(true, AtomicOrdering::Release);
                tracing::warn!(path = %self.path.display(), %error, "Index survivor scratch cleanup failed; further rewrite admission blocked");
            }
        }
    }
}

impl Survivors {
    fn append(&mut self, payload: &[u8]) -> Result<(), IndexLogError> {
        let framed = crate::log_framing::encode_record(payload);
        let next = self.bytes.checked_add(framed.len() as u64)
            .ok_or_else(|| IndexLogError::Corruption("survivor byte count overflow".into()))?;
        if next > self._space.bytes as u64 && !self._space.extend(next - self._space.bytes as u64) {
            return Err(std::io::Error::other("Index survivor scratch budget exhausted").into());
        }
        self.file.as_mut().expect("private survivor recipient").write_all(&framed)?;
        self.bytes = next;
        // Register only after the actual write succeeds. A torn recipient is discarded.
        self.ticket = Some(self.durability.gate.register_write());
        self.durable = false;
        Ok(())
    }

    fn commit(&mut self) -> Result<(), IndexLogError> {
        if self.durable { return Ok(()); }
        #[cfg(test)]
        {
            let hook = BEFORE_SURVIVOR_BARRIER.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook { hook(); }
        }
        let file = self.file.as_ref().expect("private survivor recipient");
        let ticket = self.ticket.ok_or_else(|| IndexLogError::Corruption("empty survivor recipient".into()))?;
        self.durability.gate.await_durable(ticket, || {
            #[cfg(test)]
            if FAIL_SURVIVOR_BARRIER.with(|fault| fault.replace(false)) {
                return Err(std::io::Error::other("injected survivor barrier failure"));
            }
            crate::durability_metrics::record_barrier("engine_index_log_survivors");
            file.sync_all()?;
            self.durability.sync_directory()
        })?;
        self.durable = true;
        Ok(())
    }
}

struct RoundPermit(Arc<IndexStreamHandle>);

impl Drop for RoundPermit {
    fn drop(&mut self) { self.0.validation_in_flight.store(false, AtomicOrdering::Release); }
}

#[derive(Debug)]
struct Cursor {
    reader: BufReader<Take<StorageFile>>,
    survivors: Survivors,
    path: PathBuf,
    location: Arc<Mutex<SourceLocation>>,
    identity: CapturedPieceIdentity,
    end: u64,
    // Immutable removal authority. Later appended bytes are copied, never classified away.
    captured_end: u64,
    captured_last_sequence: u64,
    offset: u64,
    mark: u64,
    cut: IndexPrefixCut,
    last_sequence: u64,
    first_sequence: Option<u64>,
    validating: bool,
    latest_meta: Option<u64>,
    latest_catalog: Option<u64>,
    records: usize,
    removed: usize,
    removed_bytes: u64,
    truncated_bytes: u64,
    removed_end: u64,
    last_removed: Option<u64>,
    retained: bool,
    root_record: Option<(u64, u64, u64)>,
    root_record_seen: bool,
    prior_report: Option<IndexLogGcReport>,
    // Both retained files close before another cursor can consume their permits.
    _permit: FilePermit,
}

impl Drop for Cursor {
    fn drop(&mut self) {
        #[cfg(test)]
        {
            let hook = BEFORE_ACTIVE_FD_DROP.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook { hook(); }
        }
    }
}

pub(crate) enum ActiveValidationStep {
    Pending { physical_frames: usize },
    Complete { physical_frames: usize, report: IndexLogGcReport },
    Busy,
    Stale,
    Blocked,
}

pub(crate) enum PreparedActiveValidation {
    Step(ActiveValidationStep),
    Scan(ActiveValidationRound),
}

/// Owns the reservation even during capture/decode errors or unwinding.
/// The facade keeps this value outside the publication callback so FD teardown
/// occurs after publication and writer guards have gone away.
pub(crate) struct ActiveValidationRound {
    authority: Arc<CatalogIndexGc>,
    ticket: Arc<()>,
    cursor: Option<Cursor>,
    progress: Option<PieceProgress>,
    physical_frames: usize,
    physical_limit: usize,
    // Dropped after cursor/FD, so another continuation cannot overtake teardown.
    permit: RoundPermit,
}

impl ActiveValidationRound {
    pub(crate) fn frames_scanned(&self) -> usize {
        self.physical_frames
    }
}

impl Drop for ActiveValidationRound {
    fn drop(&mut self) {
        let mut state = self.authority.active_validation.state.lock().expect("active Index scan poisoned");
        if matches!(&*state, ScanState::Reading(ticket) if Arc::ptr_eq(ticket, &self.ticket)) {
            *state = ScanState::Empty;
        }
        drop(state);
        // cursor/FD/permit are destroyed only after the short scan-state guard.
    }
}

impl CatalogIndexGc {
    #[cfg(test)]
    pub(crate) fn survivor_between_pieces_for_test(&self) -> Option<(u64, usize)> {
        let state = self.active_validation.state.lock().unwrap();
        match &*state {
            ScanState::Between(progress) => Some((progress.next_sequence, progress.report.records_removed)),
            _ => None,
        }
    }
    pub(crate) fn active_validation_pending(&self) -> bool {
        !matches!(*self.active_validation.state.lock().expect("active Index scan poisoned"), ScanState::Empty)
    }

    /// Called on displaced/closing authorities AFTER releasing publication guards.
    pub(crate) fn cancel_active_validation(&self) {
        self.active_validation.cancelled.store(true, AtomicOrdering::Release);
        let retired = {
            let mut state = self.active_validation.state.lock().expect("active Index scan poisoned");
            match &*state {
                ScanState::Reading(_) => None, // the in-flight owner drops its own FD
                _ => Some(std::mem::take(&mut *state)),
            }
        };
        drop(retired);
        // Pressure owns no retirement authority. Its captured FD nevertheless
        // belongs to this publication lifetime, including on unload with no next tick.
        let pressure = {
            let mut state = self.active_validation.pressure.lock().expect("Index pressure poisoned");
            std::mem::take(&mut *state)
        };
        drop(pressure);
    }
}

impl LocalIndexLogStore {
    pub(crate) fn prepare_active_validation(
        &self, authority: Arc<CatalogIndexGc>, limit: IndexPrefixCut,
    ) -> Result<PreparedActiveValidation, IndexLogError> {
        use ActiveValidationStep as Step;
        if !cfg!(unix) || !authority.is_periodic_root()
            || !authority.store.ptr_eq(&Arc::downgrade(&self.streams))
            || authority.active_validation.cancelled.load(AtomicOrdering::Acquire)
            || self.streams.active_rewrite_cleanup_failed.load(AtomicOrdering::Acquire)
        { return Ok(PreparedActiveValidation::Step(Step::Blocked)); }
        let handle = self.handle(authority.shard_id);
        if handle.validation_in_flight.compare_exchange(false, true, AtomicOrdering::AcqRel, AtomicOrdering::Acquire).is_err() {
            return Ok(PreparedActiveValidation::Step(Step::Busy));
        }
        let permit = RoundPermit(handle);
        let ticket = Arc::new(());
        let saved = {
            let mut state = authority.active_validation.state.lock().expect("active Index scan poisoned");
            if matches!(*state, ScanState::Reading(_)) {
                return Ok(PreparedActiveValidation::Step(Step::Busy));
            }
            std::mem::replace(&mut *state, ScanState::Reading(ticket.clone()))
        };
        let mut round = ActiveValidationRound { authority, ticket, cursor: None, progress: None, physical_frames: 0, physical_limit: 0, permit };
        match saved {
            ScanState::Ready(cursor) => round.cursor = Some(cursor),
            ScanState::Between(progress) => round.progress = Some(progress),
            _ => {},
        }
        let root_cut = round.authority.cut();
        let mut cut = IndexPrefixCut {
            wal_through: limit.wal_through.min(root_cut.wal_through),
            retain_index_from: limit.retain_index_from.min(root_cut.retain_index_from),
        };
        if let Some(progress) = &round.progress {
            if cut.wal_through < progress.cut.wal_through || cut.retain_index_from < progress.cut.retain_index_from {
                return Ok(PreparedActiveValidation::Step(Step::Stale));
            }
            // Compatible newer publications may strengthen authority, not move
            // this session's finite selection past its admitted position.
            cut = progress.cut;
        }
        if cut.wal_through == 0 || cut.retain_index_from <= 1 {
            return Ok(PreparedActiveValidation::Step(if round.cursor.is_some() { Step::Stale } else { Step::Blocked }));
        }
        let stream = Arc::clone(&round.permit.0.writer);
        let mut inner = stream.lock().expect("index log lock poisoned");
        inner.check_append_fence()?;
        inner.shared_root.owner.check(&inner.root)?;
        if let Some(cursor) = &mut round.cursor {
            if cut.wal_through < cursor.cut.wal_through
                || cut.retain_index_from < cursor.cut.retain_index_from
                || !cursor.current(&inner, &round.authority)?
            {
                drop(inner);
                return Ok(PreparedActiveValidation::Step(Step::Stale));
            }
            // A queue assigns logical sequences but has no bytes in this source.
            // It stays on the live successor; draining it here would chase traffic.
            if cursor.offset == cursor.end {
                if cursor.first_sequence.is_none() {
                    drop(inner);
                    return Ok(PreparedActiveValidation::Step(Step::Blocked));
                }
                cursor.freeze_source(&mut inner)?;
            }
            cursor.follow_seal()?;
        } else {
            // Existing cold preparation is deliberately not claimed as bounded.
            inner.verify_catalog_inventory()?;
            if !round.authority.origin_is_retained(&inner) {
                drop(inner);
                return Ok(PreparedActiveValidation::Step(Step::Blocked));
            }
            let shard_id = inner.shard_id;
            let mark = inner.truncated_before(shard_id);
            if round.progress.as_ref().is_some_and(|progress| progress.mark != mark) {
                return Ok(PreparedActiveValidation::Step(Step::Stale));
            }
            let next = round.progress.as_ref().map_or(0, |progress| progress.next_sequence);
            if inner.sealed_ledger_by_shard.get(&shard_id).is_some_and(|ledger| ledger.irregular != 0) {
                return Ok(PreparedActiveValidation::Step(Step::Blocked));
            }
            let selected = select_source(&mut inner, next, cut.retain_index_from)?;
            let Some((path, sealed_span, sealed_end)) = selected else {
                let report = round.progress.take().map_or_else(|| empty_report(shard_id, cut), |progress| progress.report);
                return Ok(PreparedActiveValidation::Step(Step::Complete { physical_frames: 0, report }));
            };
            let count = Arc::clone(&self.streams.active_validation_files);
            if count.fetch_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire,
                |open| (open <= MAX_ACTIVE_VALIDATION_FILES - 2).then_some(open + 2)).is_err()
            {
                drop(inner);
                return Ok(PreparedActiveValidation::Step(Step::Busy));
            }
            let permit = FilePermit(count);
            let shard_id = inner.shard_id;
            if inner.sealed_ledger_by_shard.get(&shard_id).is_some_and(|ledger| ledger.irregular != 0) {
                return Ok(PreparedActiveValidation::Step(Step::Blocked));
            }
            let identity = CapturedPieceIdentity::of(&storage::metadata(&path)?)?;
            let end = sealed_end.unwrap_or_else(|| inner.active_len_by_shard.get(&inner.shard_id)
                .filter(|(named, _)| named == &path).map_or(identity.len, |(_, len)| *len));
            if end > identity.len { return Err(IndexLogError::Corruption("active Index end exceeds file".into())); }
            if end > MAX_ACTIVE_REWRITE_BYTES as u64 {
                return Ok(PreparedActiveValidation::Step(Step::Blocked));
            }
            let shard_id = inner.shard_id;
            let epoch = Arc::clone(&inner.active_piece_epoch);
            if end == 0 {
                return Ok(PreparedActiveValidation::Step(Step::Blocked));
            }
            let captured_last_sequence = sealed_span.map_or(0, |span| span.end.saturating_sub(1));
            let location = Arc::new(Mutex::new(match sealed_span {
                Some(span) => SourceLocation::Sealed { path: path.clone(), span, end },
                None => SourceLocation::Active { path: path.clone(), epoch: Arc::clone(&epoch) },
            }));
            inner.validation_source = Arc::downgrade(&location);
            let mut space = BytePermit { used: Arc::clone(&self.streams.active_rewrite_bytes), bytes: 0 };
            if !space.extend(end) { return Ok(PreparedActiveValidation::Step(Step::Busy)); }
            let owner = inner.shared_root.owner.clone();
            drop(inner);
            let mut captured = match owner.open_index_source(&path) {
                Ok(file) => {
                    let held = CapturedPieceIdentity::of(&file.metadata()?)?;
                    identity.permits_append(&held).then_some(file)
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            if captured.is_none() {
                // The original inode can move once, from active to sealed,
                // between capture and open. Never follow a replacement inode.
                let sealed = match &*location.lock().expect("Index validation location poisoned") {
                    SourceLocation::Sealed { path, .. } => Some(path.clone()),
                    _ => None,
                };
                let Some(sealed) = sealed else { return Ok(PreparedActiveValidation::Step(Step::Stale)); };
                captured = Some(owner.open_index_source(&sealed)?);
            }
            let mut file = captured.expect("captured Index source descriptor");
            let opened = CapturedPieceIdentity::of(&file.metadata()?)?;
            if !identity.permits_append(&opened) || opened.len < end {
                return Ok(PreparedActiveValidation::Step(Step::Stale));
            }
            file.seek(SeekFrom::Start(0))?;
            let serial = NEXT_REWRITE_FILE.fetch_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire,
                |serial| serial.checked_add(1)).map_err(|_| IndexLogError::Corruption("survivor filename exhausted".into()))?;
            let temporary = path.with_extension(format!("survivors-{}-{serial}.tmp", std::process::id()));
            let mut survivors = Survivors {
                file: None, path: temporary.clone(),
                durability: IndexFileDurability { path: temporary, gate: Default::default(), directory_synced: AtomicBool::new(false) },
                ticket: None, bytes: 0, durable: false, installed: false, _space: space,
                cleanup_failed: Arc::clone(&self.streams.active_rewrite_cleanup_failed),
            };
            survivors.file = Some(file.create_survivor(&survivors.path)?);
            round.cursor = Some(Cursor {
                reader: BufReader::new(file.take(end)), _permit: permit, survivors, path,
                location, identity, end, captured_end: end, captured_last_sequence, offset: 0,
                mark, cut, last_sequence: 0, records: 0, removed: 0, removed_bytes: 0,
                first_sequence: None,
                validating: true, latest_meta: None, latest_catalog: None,
                truncated_bytes: 0, removed_end: 0,
                last_removed: None, retained: round.progress.as_ref().is_some_and(|progress| !progress.allow_prefix),
                root_record: round.authority.frontier_record(), root_record_seen: false,
                prior_report: round.progress.take().map(|progress| progress.report),
            });
            return Ok(PreparedActiveValidation::Scan(round));
        }
        drop(inner);
        Ok(PreparedActiveValidation::Scan(round))
    }

    pub(crate) fn adopt_active_validation(
        &self, round: &mut ActiveValidationRound, limit: IndexPrefixCut, publish_mark: bool,
    ) -> Result<ActiveValidationStep, IndexLogError> {
        use ActiveValidationStep as Step;
        if !round.authority.store.ptr_eq(&Arc::downgrade(&self.streams)) { return Ok(Step::Blocked); }
        let cursor = round.cursor.as_ref().expect("owned active scan");
        let stream = Arc::clone(&round.permit.0.writer);
        let mut inner = stream.lock().expect("index log lock poisoned");
        inner.check_append_fence()?;
        inner.shared_root.owner.check(&inner.root)?;
        if round.authority.active_validation.cancelled.load(AtomicOrdering::Acquire)
            || limit.wal_through < cursor.cut.wal_through
            || limit.retain_index_from < cursor.cut.retain_index_from
            || !cursor.current(&inner, &round.authority)?
        { return Ok(Step::Stale); }
        let mut state = round.authority.active_validation.state.lock().expect("active Index scan poisoned");
        if !matches!(&*state, ScanState::Reading(ticket) if Arc::ptr_eq(ticket, &round.ticket)) {
            return Ok(Step::Stale);
        }
        if cursor.offset != cursor.end || cursor.validating || !publish_mark {
            *state = ScanState::Ready(round.cursor.take().expect("partial active scan"));
            return Ok(Step::Pending { physical_frames: round.physical_frames });
        }
        drop(state);
        if cursor.root_record.is_some_and(|(sequence, _, _)|
            cursor.first_sequence.is_some_and(|first| first <= sequence) && sequence <= cursor.last_sequence)
            && !cursor.root_record_seen {
            return Err(IndexLogError::Corruption("captured dumped-frontier record is absent".into()));
        }
        // Freezing happens on the next preparation, outside publication/pass
        // guards. It is a normal durable seal, not a source-retirement action.
        let sealed = matches!(&*cursor.location.lock().expect("Index validation location poisoned"), SourceLocation::Sealed { .. });
        if !sealed
            || cursor.path != cursor.source_path().ok_or_else(|| IndexLogError::Corruption("lost survivor source".into()))? {
            let mut state = round.authority.active_validation.state.lock().expect("active Index scan poisoned");
            *state = ScanState::Ready(round.cursor.take().expect("source seal continuation"));
            return Ok(Step::Pending { physical_frames: round.physical_frames });
        }
        let cursor = round.cursor.as_mut().expect("owned active scan");
        let source = cursor.location.lock().expect("Index validation location poisoned").clone();
        let SourceLocation::Sealed { span, .. } = source else { return Ok(Step::Stale); };
        if cursor.first_sequence != Some(span.start) || cursor.last_sequence.checked_add(1) != Some(span.end) {
            return Err(IndexLogError::Corruption("survivor source endpoints do not match sealed span".into()));
        }
        if cursor.removed > 0 || cursor.truncated_bytes > 0 {
            if cursor.survivors.bytes > cursor.end {
                return Err(IndexLogError::Corruption("Index recipient grew beyond fixed source".into()));
            }
            if !cursor.survivors.durable {
                return Err(IndexLogError::Corruption("survivor recipient has no durable ticket".into()));
            }
            let recipient = cursor.survivors.file.as_ref().expect("owned survivor recipient");
            let held = recipient.metadata()?;
            let visible = storage::metadata(&cursor.survivors.path)?;
            if !storage::same_piece(&held, &visible) || held.len() != cursor.survivors.bytes {
                return Err(IndexLogError::Corruption("survivor recipient identity changed".into()));
            }
            inner.recovery_epoch = Arc::new(());
            recipient.install_survivor(&cursor.survivors.path, cursor.reader.get_ref().get_ref(), &cursor.path)?;
            cursor.survivors.installed = true;
            let shard = round.authority.shard_id;
            // The live successor, its pending queue, epoch and durability gate
            // are unrelated to this sealed inode and must remain untouched.
            let ledger = inner.sealed_ledger_by_shard.get_mut(&shard)
                .expect("validated sealed ledger");
            if !ledger.replace_piece_bytes(span.start, &cursor.path, cursor.end, cursor.survivors.bytes) {
                // Namespace changed already: discard cached inventory before any
                // error can expose stale byte arithmetic to another operation.
                inner.sealed_ledger_by_shard.remove(&shard);
                inner.sealed_catalog_inventory_verified = false;
                return Err(IndexLogError::Corruption("survivor ledger replacement failed".into()));
            }
            inner.verified_sealed_bytes = inner.verified_sealed_bytes.saturating_sub(cursor.end - cursor.survivors.bytes);
            inner.catalog_prefix_cursor = None;
            if let Some(last) = cursor.last_removed {
                inner.truncate_before(round.authority.shard_id, last.saturating_add(1))?;
            }
        }
        let shard = round.authority.shard_id;
        let mark = inner.truncated_before(shard);
        let more = select_source(&mut inner, span.end, cursor.cut.retain_index_from)?.is_some();
        drop(inner);
        // No selected writer is retained across the namespace barrier. A failed
        // barrier cannot enroll the next piece or report this session complete.
        if cursor.survivors.installed {
            #[cfg(test)]
            if FAIL_SURVIVOR_INSTALL_SYNC.with(|fault| fault.replace(false)) {
                return Err(std::io::Error::other("injected survivor install directory sync failure").into());
            }
            sync_parent_dir(&cursor.path)?;
        }
        let report = add_report(cursor.prior_report, IndexLogGcReport {
            shard_id: round.authority.shard_id, retain_from_sequence: cursor.cut.retain_index_from,
            max_entries_per_round: round.physical_limit,
            records_before: cursor.records, records_after: cursor.records - cursor.removed,
            records_removed: cursor.removed, removable_records_before_budget: cursor.removed,
            bytes_before: cursor.end,
            bytes_after: if cursor.survivors.installed { cursor.survivors.bytes } else { cursor.end },
            reclaimable_bytes: cursor.removed_bytes,
            bytes_copied: if cursor.survivors.installed { cursor.survivors.bytes } else { 0 },
            rewrite_skipped: !cursor.survivors.installed, ..Default::default()
        });
        if more {
            let mut state = round.authority.active_validation.state.lock().expect("active Index scan poisoned");
            if !matches!(&*state, ScanState::Reading(ticket) if Arc::ptr_eq(ticket, &round.ticket)) {
                return Ok(Step::Stale);
            }
            *state = ScanState::Between(PieceProgress { next_sequence: span.end, cut: cursor.cut,
                mark, allow_prefix: !cursor.retained, report });
            Ok(Step::Pending { physical_frames: round.physical_frames })
        } else {
            Ok(Step::Complete { physical_frames: round.physical_frames, report })
        }
    }
}

impl Cursor {
    fn source_path(&self) -> Option<PathBuf> {
        match &*self.location.lock().expect("Index validation location poisoned") {
            SourceLocation::Active { path, .. } | SourceLocation::Sealed { path, .. } => Some(path.clone()),
            SourceLocation::Stale => None,
        }
    }

    fn freeze_source(&mut self, inner: &mut IndexLogInner) -> Result<(), IndexLogError> {
        let source = self.location.lock().expect("Index validation location poisoned").clone();
        let SourceLocation::Active { path, epoch } = source else { return Ok(()); };
        if !Arc::ptr_eq(&epoch, &inner.active_piece_epoch) { return Ok(()); }
        let visible = CapturedPieceIdentity::of(&storage::metadata(&path)?)?;
        if !self.identity.permits_append(&visible) || visible.len < self.end {
            return Err(IndexLogError::Corruption("Index source changed before seal".into()));
        }
        let last = if visible.len == self.end {
            self.last_sequence
        } else {
            // Assigned-but-unflushed queue sequences cannot name physical bytes.
            let Some((named, end, last)) = &inner.active_written_tip else {
                return Err(IndexLogError::Corruption("Index source has no physical append tip".into()));
            };
            if named != &path || *end != visible.len {
                return Err(IndexLogError::Corruption("Index source physical tip mismatch".into()));
            }
            *last
        };
        let Some(first) = self.first_sequence else { return Ok(()); };
        let end = last.checked_add(1).ok_or_else(|| IndexLogError::Corruption("Index sequence exhausted".into()))?;
        let span = IndexSegmentSpan { start: first, end, max_applied_wal: INDEX_SEGMENT_UNREFLECTED };
        // Reuse the shipped seal ordering: outgoing file sync before rename and
        // directory sync. This existing selected-writer I/O is not a latency bound.
        let sealed = sealed_index_log_path(&inner.root, inner.shard_id, span);
        let result: Result<(), IndexLogError> = (|| {
            if self.reader.get_ref().get_ref().seal_served_index_source(&path, &sealed)? {
                sync_parent_dir(&sealed)?;
                Ok(())
            } else {
                seal_index_log_segment_at(&inner.root, inner.shard_id, &path, span)
            }
        })();
        if result.is_ok() { inner.note_validation_seal(&path, visible.len, span); }
        inner.invalidate_active_piece();
        if let Err(error) = result {
            inner.sealed_ledger_by_shard.remove(&inner.shard_id);
            inner.sealed_catalog_inventory_verified = false;
            return Err(error);
        }
        let shard = inner.shard_id;
        // This was the live tail at the serialized seal boundary. Keep a higher
        // assigned queue sequence, but do not make the next cold append rescan
        // the just-validated old piece merely to discover its physical last ID.
        inner.last_sequence_by_shard.entry(shard).and_modify(|assigned| *assigned = (*assigned).max(last)).or_insert(last);
        inner.note_sealed_piece(shard, span, visible.len);
        Ok(())
    }

    fn follow_seal(&mut self) -> Result<(), IndexLogError> {
        let source = self.location.lock().expect("Index validation location poisoned").clone();
        if let SourceLocation::Sealed { path, end, span } = source {
            if end < self.end || end > MAX_ACTIVE_REWRITE_BYTES as u64 {
                return Err(IndexLogError::Corruption("sealed Index source exceeds rewrite limit".into()));
            }
            if end > self.end {
                if !self.survivors._space.extend(end - self.end) {
                    return Err(std::io::Error::other("Index survivor scratch budget exhausted").into());
                }
                // BufReader may already hold prefetched bytes. Extend only the
                // underlying Take's remaining allowance, not end minus offset.
                let input = self.reader.get_mut();
                input.set_limit(input.limit() + end - self.end);
                self.end = end;
            }
            self.path = path;
            self.captured_last_sequence = span.end.saturating_sub(1);
        }
        Ok(())
    }

    fn current(&self, inner: &IndexLogInner, authority: &CatalogIndexGc) -> Result<bool, IndexLogError> {
        let shard = authority.shard_id;
        // Epoch is the writer's namespace identity; Unix inode checks additionally
        // reject external replacement. Appended suffixes never change this cut.
        if inner.truncated_before_by_shard.get(&shard).copied().unwrap_or(0) != self.mark
            || !authority.origin_is_retained(inner)
        { return Ok(false); }
        let source = self.location.lock().expect("Index validation location poisoned").clone();
        let (path, sealed) = match source {
            SourceLocation::Active { path, epoch } if Arc::ptr_eq(&epoch, &inner.active_piece_epoch) => (path, None),
            SourceLocation::Sealed { path, span, end } => (path, Some((span, end))),
            _ => return Ok(false),
        };
        if !self.reader.get_ref().get_ref().belongs_to_current_root(&path) { return Ok(false); }
        let visible = CapturedPieceIdentity::of(&storage::metadata(&path)?)?;
        let held = CapturedPieceIdentity::of(&self.reader.get_ref().get_ref().metadata()?)?;
        if let Some((span, end)) = sealed {
            return Ok(visible.len == end && held.len == end
                && self.identity.permits_append(&visible) && self.identity.permits_append(&held)
                && inner.sealed_ledger_by_shard.get(&shard).filter(|ledger| ledger.irregular == 0).and_then(|ledger| ledger.containing(span.start))
                    .is_some_and(|piece| piece.path == path && piece.span == Some(span) && piece.bytes == end));
        }
        Ok(self.identity.permits_append(&visible) && self.identity.permits_append(&held)
            && visible.len >= self.end && held.len >= self.end
            && inner.active_len_by_shard.get(&shard).is_none_or(|(path, end)| path == &self.path && *end >= self.end))
    }
}

impl ActiveValidationRound {
    pub(crate) fn scan(&mut self, physical_budget: usize) -> Result<(), IndexLogError> {
        self.physical_limit = physical_budget.min(MAX_ACTIVE_PHYSICAL_FRAMES);
        #[cfg(test)]
        {
            let hook = BEFORE_ACTIVE_SCAN.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook { hook(); }
        }
        let cursor = self.cursor.as_mut().expect("owned active scan");
        let sealed = match &*cursor.location.lock().expect("Index validation location poisoned") {
            SourceLocation::Sealed { path, span, end } if path == &cursor.path && *end == cursor.end => Some(*span),
            _ => None,
        };
        if cursor.validating && cursor.offset == cursor.end {
            if let Some(span) = sealed {
                if cursor.first_sequence != Some(span.start) || cursor.last_sequence.checked_add(1) != Some(span.end) {
                    return Err(IndexLogError::Corruption("validated source endpoints differ from sealed span".into()));
                }
                // Complete typed validation precedes every recipient write. The
                // same fixed FD is rewound; no source payload vector is retained.
                let buffered = cursor.reader.buffer().len();
                cursor.reader.consume(buffered);
                let input = cursor.reader.get_mut();
                input.get_mut().seek(SeekFrom::Start(0))?;
                input.set_limit(cursor.end);
                cursor.offset = 0;
                cursor.last_sequence = 0;
                cursor.validating = false;
            }
        }
        while self.physical_frames < self.physical_limit && cursor.offset < cursor.end {
            if self.authority.active_validation.cancelled.load(AtomicOrdering::Acquire) {
                return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "active Index validation cancelled").into());
            }
            self.physical_frames += 1;
            // None before the already-known boundary is torn input, even if
            // read_frame consumed a partial header/varint/digest before None.
            let Some((bytes, payload)) = crate::log_framing::read_frame(&mut cursor.reader)? else {
                return Err(IndexLogError::Corruption("incomplete captured active Index frame".into()));
            };
            cursor.offset = cursor.offset.checked_add(bytes as u64)
                .filter(|end| *end <= cursor.end)
                .ok_or_else(|| IndexLogError::Corruption("active Index frame exceeds captured end".into()))?;
            if payload.iter().all(u8::is_ascii_whitespace) { continue; }
            let head: IndexRecordHead = decode_index_payload(&payload)?;
            if head.shard_id != self.authority.shard_id || head.sequence <= cursor.last_sequence {
                return Err(IndexLogError::Corruption("active Index sequence or shard mismatch".into()));
            }
            cursor.last_sequence = head.sequence;
            let first = *cursor.first_sequence.get_or_insert(head.sequence);
            if cursor.offset == bytes as u64 && head.sequence != first {
                return Err(IndexLogError::Corruption("survivor source first sequence changed".into()));
            }
            // Validate the entire typed retained record, not only its two-field head.
            let delta: Option<IndexDeltaRecord> = match index_payload_shape(&payload) {
                Some(INDEX_LOG_SHAPE_BUCKET_DUMP) => { let _: BucketDumpRecord = decode_index_payload(&payload)?; None }
                Some(INDEX_LOG_SHAPE_ANCHOR) => { let _: IndexAnchorRecord = decode_index_payload(&payload)?; None }
                _ => Some(decode_index_payload(&payload)?),
            };
            if let Some((sequence, wal, index)) = cursor.root_record {
                if head.sequence == sequence {
                    if !delta.as_ref().and_then(|row| row.meta.as_ref()).is_some_and(|meta|
                        meta.dumped_wal_sequence == wal && meta.dumped_index_sequence == index) {
                        return Err(IndexLogError::Corruption("captured dumped-frontier record changed".into()));
                    }
                    cursor.root_record_seen = true;
                }
            }
            if cursor.validating {
                if let Some(meta) = delta.as_ref().and_then(|record| record.meta.as_ref()) {
                    cursor.latest_meta = Some(head.sequence);
                    if !meta.slabs.is_empty() { cursor.latest_catalog = Some(head.sequence); }
                }
                continue;
            }
            // Boundary carriers keep the sealed filename's exact first/last
            // sequence valid after replacement, including after a logical mark.
            let carrier = head.sequence == first || head.sequence == cursor.captured_last_sequence;
            if head.sequence < cursor.mark {
                if carrier { cursor.survivors.append(&payload)?; }
                else { cursor.truncated_bytes = cursor.offset; }
                continue;
            }
            cursor.records += 1;
            let covered = delta.as_ref().is_some_and(|delta|
                self.authority.reflects_survivor_record(delta, cursor.cut.wal_through)
                || (cursor.latest_meta.is_some_and(|latest| delta.sequence < latest)
                    && cursor.latest_catalog != Some(delta.sequence)
                    && self.authority.covers_superseded_meta(delta, cursor.cut.wal_through)));
            // An unchanged record's old sequence preserves snapshot/upsert/key-state
            // ordering. Never re-append historical state at a new logical sequence.
            // The source tail remains a real persisted sequence carrier on reopen.
            if cursor.offset <= cursor.captured_end
                && head.sequence < cursor.cut.retain_index_from && covered {
                if carrier { cursor.survivors.append(&payload)?; }
                else {
                    cursor.removed += 1;
                    cursor.removed_bytes = cursor.removed_bytes.saturating_add(bytes as u64);
                }
                if !cursor.retained {
                    cursor.removed_end = cursor.offset;
                    cursor.last_removed = Some(head.sequence);
                }
            } else {
                cursor.retained = true;
                cursor.survivors.append(&payload)?;
            }
        }
        Ok(())
    }

    /// Called by the facade before taking installation/publication ownership.
    pub(crate) fn commit_survivors(&mut self) -> Result<(), IndexLogError> {
        let cursor = self.cursor.as_mut().expect("owned active scan");
        let sealed = matches!(&*cursor.location.lock().expect("Index validation location poisoned"), SourceLocation::Sealed { .. });
        if !cursor.validating && sealed && cursor.path == cursor.source_path().unwrap_or_default()
            && cursor.offset == cursor.end && (cursor.removed > 0 || cursor.truncated_bytes > 0) {
            cursor.survivors.commit()?;
        }
        Ok(())
    }
}

#[cfg(test)]
impl LocalIndexLogStore {
    pub(crate) fn active_validation_files_for_test(&self) -> usize {
        self.streams.active_validation_files.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn active_validation_mark_for_test(&self, shard: crate::types::ShardId) -> u64 {
        self.stream(shard).lock().unwrap().truncated_before(shard)
    }

    pub(crate) fn active_validation_path_for_test(&self, shard: crate::types::ShardId) -> PathBuf {
        let stream = self.stream(shard);
        let inner = stream.lock().unwrap();
        index_log_path(&inner.root, shard)
    }

    pub(crate) fn active_validation_span_cached_for_test(&self, shard: crate::types::ShardId) -> bool {
        self.stream(shard).lock().unwrap().active_span_by_shard.contains_key(&shard)
    }

    pub(crate) fn clear_active_validation_span_for_test(&self, shard: crate::types::ShardId) {
        self.stream(shard).lock().unwrap().active_span_by_shard.remove(&shard);
    }

    pub(crate) fn validation_source_path_for_test(&self, shard: crate::types::ShardId) -> PathBuf {
        let stream = self.stream(shard);
        let inner = stream.lock().unwrap();
        inner.sealed_ledger_by_shard.get(&shard).and_then(|ledger| ledger.front())
            .map_or_else(|| index_log_path(&inner.root, shard), |piece| piece.path.clone())
    }

    pub(crate) fn validation_queued_for_test(&self, shard: crate::types::ShardId) -> usize {
        self.stream(shard).lock().unwrap().queued.len()
    }

    pub(crate) fn validation_sealed_paths_for_test(&self, shard: crate::types::ShardId) -> Vec<PathBuf> {
        let stream = self.stream(shard);
        let mut inner = stream.lock().unwrap();
        inner.ensure_sealed_ledger(shard);
        inner.sealed_ledger_by_shard[&shard].iter().map(|piece| piece.path.clone()).collect()
    }

    pub(crate) fn active_validation_writer_available_for_test(&self, shard: crate::types::ShardId) -> bool {
        self.stream(shard).try_lock().is_ok()
    }

    pub(crate) fn active_rewrite_bytes_for_test(&self) -> usize {
        self.streams.active_rewrite_bytes.load(AtomicOrdering::Acquire)
    }

    pub(crate) fn fail_survivor_barrier_for_test(&self) {
        FAIL_SURVIVOR_BARRIER.with(|fault| fault.set(true));
    }

    pub(crate) fn fail_survivor_install_sync_for_test(&self) {
        FAIL_SURVIVOR_INSTALL_SYNC.with(|fault| fault.set(true));
    }

    pub(crate) fn physical_survivor_sequences_for_test(&self, shard: crate::types::ShardId) -> Vec<u64> {
        let root = { let stream = self.stream(shard); let inner = stream.lock().unwrap(); inner.root.clone() };
        let mut sequences = Vec::new();
        for path in index_log_segment_paths(&root, shard) {
            let mut reader = match storage::open_read(&path) {
                Ok(file) => BufReader::new(file),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => panic!("physical Index source: {error}"),
            };
            while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader).unwrap() {
                if payload.iter().all(u8::is_ascii_whitespace) { continue; }
                let head: IndexRecordHead = decode_index_payload(&payload).unwrap();
                sequences.push(head.sequence);
            }
        }
        sequences
    }

    pub(crate) fn fail_active_validation_append_for_test(&self, shard: crate::types::ShardId, wal: u64) {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                FAIL_PARTIAL_FRAME_WRITE.with(|flag| flag.set(None));
                FAIL_INDEX_TAIL_TRUNCATE.with(|flag| flag.set(false));
            }
        }
        let _reset = Reset;
        FAIL_PARTIAL_FRAME_WRITE.with(|flag| flag.set(Some(0)));
        FAIL_INDEX_TAIL_TRUNCATE.with(|flag| flag.set(true));
        assert!(self.append_delta(shard, Vec::new(), Vec::new(), Some(wal), None, false, true).is_err());
    }
}

#[cfg(test)]
mod session_metadata_tests {
    use super::*;

    #[test]
    fn middle_piece_replacement_keeps_all_prefix_totals_exact_and_prunes_retired_nodes() {
        let mut ledger = SealedLedger::default();
        let mut bytes = Vec::new();
        for i in 0..1024u64 {
            let size = i + 1;
            ledger.push_back(SealedPieceFact { path: PathBuf::from(format!("piece-{i}")), bytes: size,
                span: Some(IndexSegmentSpan { start: i * 100 + 1, end: (i + 1) * 100 + 1,
                    max_applied_wal: INDEX_SEGMENT_UNREFLECTED }) });
            bytes.push(size);
        }
        for index in [511usize, 4, 900, 1023] {
            let path = PathBuf::from(format!("piece-{index}"));
            let sequence = index as u64 * 100 + 1;
            assert!(!ledger.replace_piece_bytes(sequence, &path, bytes[index] + 1, 7));
            assert!(ledger.replace_piece_bytes(sequence, &path, bytes[index], 3));
            bytes[index] = 3;
            for count in 0..=bytes.len() {
                assert_eq!(ledger.prefix(count), (count as u64 * 100, bytes[..count].iter().sum::<u64>()));
            }
        }
        for remaining in 0..1024 {
            let popped = ledger.pop_front().unwrap();
            assert_eq!(popped.bytes, bytes[remaining]);
            assert_eq!(ledger.bytes(), bytes[remaining + 1..].iter().sum::<u64>());
        }
        assert!(ledger.byte_totals.0.is_none(), "no retired ordinal branches may accumulate");
        // Reusing the same ledger after a long retired prefix must not retain a
        // byte base from the old cumulative representation.
        ledger.push_back(SealedPieceFact { path: PathBuf::from("next"), bytes: 91,
            span: Some(IndexSegmentSpan { start: 200_000, end: 200_003, max_applied_wal: 0 }) });
        assert_eq!(ledger.prefix(1), (3, 91));
        assert_eq!(ledger.at_or_after(200_000).unwrap().path, PathBuf::from("next"));
        assert!(ledger.at_or_after(200_003).is_none());
    }
}
