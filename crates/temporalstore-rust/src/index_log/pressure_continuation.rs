// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

const MAX_FRAMES: usize = 200;
// Shared with the two-FD survivor cursors, not an additional unbounded pool.
const MAX_FILES: usize = 32;

#[derive(Debug)]
pub(crate) enum PressureStep {
    Ready(IndexLogGateSummary),
    Pending { physical_frames: usize },
    Failed { physical_frames: usize, error: IndexLogError },
    Busy,
    Stale { physical_frames: usize },
    Blocked,
}

#[derive(Debug, Default)]
pub(super) enum PressureState {
    #[default]
    Empty,
    Reading(Arc<()>),
    Paused(Cursor),
    Ready(Cursor),
}

#[derive(Debug)]
struct Permit(Arc<AtomicUsize>);
impl Drop for Permit {
    fn drop(&mut self) { self.0.fetch_sub(1, AtomicOrdering::AcqRel); }
}

#[derive(Debug)]
pub(super) struct Cursor {
    file: Option<StorageFile>,
    _permit: Permit,
    path: PathBuf,
    identity: CapturedPieceIdentity,
    epoch: Arc<()>,
    recovery_epoch: Arc<()>,
    mark: u64,
    floor: u64,
    end: u64,
    consumed: u64,
    last: Option<u64>,
    summary: IndexLogGateSummary,
    below: IndexLogGateSummary,
}

// No owner/publication/stream guard is retained across IO or across ticks.
// Unwind clears only this invocation's token; cancellation cannot be undone.
struct Reading {
    authority: Arc<CatalogIndexGc>,
    token: Arc<()>,
}
impl Reading {
    fn publish(&self, next: PressureState) -> bool {
        let mut state = self.authority.active_validation.pressure.lock().expect("Index pressure poisoned");
        let current = matches!(&*state, PressureState::Reading(token) if Arc::ptr_eq(token, &self.token));
        if current && !self.authority.active_validation.cancelled.load(AtomicOrdering::Acquire) {
            *state = next;
            true
        } else {
            drop(state);
            drop(next);
            false
        }
    }
}
impl Drop for Reading {
    fn drop(&mut self) {
        let mut state = self.authority.active_validation.pressure.lock().expect("Index pressure poisoned");
        if matches!(&*state, PressureState::Reading(token) if Arc::ptr_eq(token, &self.token)) {
            *state = PressureState::Empty;
        }
    }
}

impl CatalogIndexGc {
    pub(crate) fn pressure_pending(&self) -> bool {
        !matches!(*self.active_validation.pressure.lock().expect("Index pressure poisoned"), PressureState::Empty)
    }
}

impl Cursor {
    fn valid(&self, inner: &IndexLogInner, shard: ShardId) -> bool {
        Arc::ptr_eq(&self.epoch, &inner.active_piece_epoch)
            && Arc::ptr_eq(&self.recovery_epoch, &inner.recovery_epoch)
            && inner.recovery_mutations.load(AtomicOrdering::Acquire) == 0
            && inner.failed_append.is_none()
            && inner.truncated_before_by_shard.get(&shard).copied().unwrap_or(0) == self.mark
            && inner.active_len_by_shard.get(&shard)
                .is_some_and(|(path, end)| path == &self.path && *end >= self.end)
    }

    fn identity_valid(&self) -> Result<bool, IndexLogError> {
        let held = CapturedPieceIdentity::of(&self.file.as_ref().expect("pressure FD").metadata()?)?;
        let visible = match storage::metadata(&self.path) {
            Ok(meta) => CapturedPieceIdentity::of(&meta)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        Ok(self.identity.permits_append(&held) && self.identity.permits_append(&visible)
            && held.len >= self.end && visible.len >= self.end)
    }

    fn scan(&mut self, budget: usize) -> (usize, Result<(), IndexLogError>) {
        let mut tally = IndexLogReadTally::start();
        let file = CountedIndexLogFile { file: self.file.take().expect("pressure FD"), tally: &mut tally };
        let mut reader = BufReader::new(file.take(self.end - self.consumed));
        let mut frames = 0;
        let result = (|| {
        reader.get_mut().get_mut().seek(SeekFrom::Start(self.consumed))?;
        while self.consumed < self.end && frames < budget.min(MAX_FRAMES) {
            frames += 1; // Attempted damaged/whitespace frames are physical work too.
            let Some((bytes, payload)) = crate::log_framing::read_frame(&mut reader)? else {
                return Err(IndexLogError::Corruption("incomplete Index pressure extent".into()));
            };
            self.consumed = self.consumed.checked_add(bytes as u64)
                .filter(|end| *end <= self.end)
                .ok_or_else(|| IndexLogError::Corruption("Index pressure frame exceeds extent".into()))?;
            self.summary.bytes_decoded = self.summary.bytes_decoded.saturating_add(bytes as u64);
            if payload.iter().all(|byte| byte.is_ascii_whitespace()) { continue; }
            let head = decode_index_payload::<IndexRecordHead>(&payload)?;
            if head.shard_id != self.summary.shard_id || self.last.is_some_and(|last| last >= head.sequence) {
                return Err(IndexLogError::Corruption("unordered Index pressure extent".into()));
            }
            self.last = Some(head.sequence);
            self.summary.records += 1;
            self.summary.records_decoded += 1;
            if head.sequence < self.floor {
                self.summary.removable_records += 1;
                self.summary.removable_bytes = self.summary.removable_bytes.saturating_add(bytes as u64);
            }
            if head.sequence < self.mark {
                self.below.removable_records += 1;
                self.below.removable_bytes = self.below.removable_bytes.saturating_add(bytes as u64);
            }
        }
        Ok(())
        })();
        self.file = Some(reader.into_inner().into_inner().file);
        (frames, result)
    }
}

impl LocalIndexLogStore {
    /// Fixed published prefix pressure only. This never flushes, repairs, marks,
    /// enrolls a retirement, or turns a numeric floor into a publication grant.
    pub(crate) fn periodic_pressure_step(
        &self, authority: Arc<CatalogIndexGc>, floor: u64, budget: usize,
    ) -> Result<PressureStep, IndexLogError> {
        if !cfg!(unix) || budget == 0 || authority.active_validation.cancelled.load(AtomicOrdering::Acquire)
            || !authority.store.upgrade().is_some_and(|store| Arc::ptr_eq(&store, &self.streams)) {
            return Ok(PressureStep::Blocked);
        }
        let shard = authority.shard_id;
        let token = Arc::new(());
        let saved = {
            let mut state = authority.active_validation.pressure.lock().expect("Index pressure poisoned");
            if matches!(*state, PressureState::Reading(_)) { return Ok(PressureStep::Busy); }
            std::mem::replace(&mut *state, PressureState::Reading(Arc::clone(&token)))
        };
        let reading = Reading { authority, token };
        let handle = self.handle(shard);
        let (mut cursor, ready) = match saved {
            PressureState::Paused(cursor) => (cursor, false),
            PressureState::Ready(cursor) => (cursor, true),
            PressureState::Empty => {
                let captured = {
                    let mut inner = handle.writer.lock().expect("Index writer poisoned");
                    if inner.failed_append.is_some() || inner.recovery_mutations.load(AtomicOrdering::Acquire) != 0 {
                        return Ok(PressureStep::Blocked);
                    }
                    // Recovery normally publishes this ledger. Its cold inventory
                    // fallback is unchanged and is not claimed bounded here.
                    inner.ensure_sealed_ledger(shard);
                    let mark = inner.truncated_before(shard);
                    let floor_at = floor.max(mark);
                    let mut summary = IndexLogGateSummary { shard_id: shard, retain_from_sequence: floor, ..Default::default() };
                    let mut below = IndexLogGateSummary::default();
                    if let Some(ledger) = inner.sealed_ledger_by_shard.get(&shard) {
                        ledger.summarize(&mut summary, floor_at);
                        if mark != 0 { ledger.summarize(&mut below, mark); }
                    }
                    let path = index_log_path(&inner.root, shard);
                    let end = match active_piece_len(&mut inner, shard, &path) {
                        Some(end) => end,
                        None => match storage::metadata(&path) {
                            Ok(metadata) => metadata.len(),
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
                            Err(error) => return Err(error.into()),
                        },
                    };
                    if end == 0 {
                        take_off_truncated(&mut summary, &below);
                        return Ok(PressureStep::Ready(summary));
                    }
                    summary.pieces += 1;
                    summary.bytes = summary.bytes.saturating_add(end);
                    if let Some(cache) = inner.active_gate_records_by_shard.get(&shard)
                        .filter(|cache| cache.path == path && cache.len == end) {
                        let count_below = |at: u64| {
                            let count = cache.records.partition_point(|(sequence, _)| *sequence < at);
                            (count, if count == 0 { 0 } else { cache.records[count - 1].1 })
                        };
                        let (count, bytes) = count_below(floor_at);
                        summary.records += cache.records.len();
                        summary.removable_records += count;
                        summary.removable_bytes = summary.removable_bytes.saturating_add(bytes);
                        let (count, bytes) = count_below(mark);
                        below.removable_records += count;
                        below.removable_bytes = below.removable_bytes.saturating_add(bytes);
                        take_off_truncated(&mut summary, &below);
                        return Ok(PressureStep::Ready(summary));
                    }
                    (path, end, mark, floor_at, Arc::clone(&inner.active_piece_epoch),
                        Arc::clone(&inner.recovery_epoch), summary, below)
                };
                if self.streams.active_validation_files.fetch_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire,
                    |held| held.checked_add(1).filter(|next| *next <= MAX_FILES)).is_err() {
                    return Ok(PressureStep::Busy);
                }
                let permit = Permit(Arc::clone(&self.streams.active_validation_files));
                let mut tally = IndexLogReadTally::start();
                let file = open_index_log_read(&captured.0, &mut tally)?.file;
                let identity = CapturedPieceIdentity::of(&file.metadata()?)?;
                let cursor = Cursor { file: Some(file), _permit: permit, identity, path: captured.0, end: captured.1,
                    mark: captured.2, floor: captured.3, epoch: captured.4, recovery_epoch: captured.5,
                    summary: captured.6, below: captured.7, consumed: 0, last: None };
                (cursor, false)
            }
            PressureState::Reading(_) => unreachable!("reading token checked under pressure mutex"),
        };
        if cursor.summary.retain_from_sequence != floor || !cursor.identity_valid()?
            || !cursor.valid(&handle.writer.lock().expect("Index writer poisoned"), shard) {
            return Ok(PressureStep::Stale { physical_frames: 0 });
        }
        if ready {
            let mut summary = cursor.summary;
            take_off_truncated(&mut summary, &cursor.below);
            return Ok(PressureStep::Ready(summary));
        }
        #[cfg(test)]
        {
            let hook = BEFORE_PRESSURE_READ.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook { hook(); }
        }
        let (frames, scanned) = cursor.scan(budget);
        handle.counters.scans.fetch_add(1, AtomicOrdering::Relaxed);
        if let Err(error) = scanned { return Ok(PressureStep::Failed { physical_frames: frames, error }); }
        let identity_valid = match cursor.identity_valid() {
            Ok(valid) => valid,
            Err(error) => return Ok(PressureStep::Failed { physical_frames: frames, error }),
        };
        if !identity_valid || !cursor.valid(&handle.writer.lock().expect("Index writer poisoned"), shard) {
            return Ok(PressureStep::Stale { physical_frames: frames });
        }
        let next = if cursor.consumed == cursor.end { PressureState::Ready(cursor) } else { PressureState::Paused(cursor) };
        if !reading.publish(next) { return Ok(PressureStep::Stale { physical_frames: frames }); }
        // Even a final decoding step returns before survivor work. The next tick
        // consumes the completed scalar snapshot without decoding a second budget.
        Ok(PressureStep::Pending { physical_frames: frames })
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_PRESSURE_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
impl LocalIndexLogStore {
    pub(crate) fn forget_pressure_cache_for_test(&self, shard: ShardId) -> bool {
        let retired = self.handle(shard).writer.lock().unwrap().active_gate_records_by_shard.remove(&shard);
        let existed = retired.is_some();
        drop(retired);
        existed
    }

    pub(crate) fn forget_pressure_length_for_test(&self, shard: ShardId) {
        self.handle(shard).writer.lock().unwrap().active_len_by_shard.remove(&shard);
    }
}
