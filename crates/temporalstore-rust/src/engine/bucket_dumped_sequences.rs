// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHAT EACH ROUTING BUCKET'S RESTORED IMAGE IS CURRENT TO: its "dumped sequence".
//!
//! Crash recovery restores an image and then replays the log on top of it. When the image is
//! whole, every bucket in it was captured at the same log point -- the image's anchor -- and the
//! replay is simply "everything after the anchor". A partial dump changes that: it captures only
//! the buckets it selects, so after it the image holds some buckets at the new anchor and the rest
//! at whatever older dump last captured them. Replaying from the newest anchor would then lose the
//! older buckets' records, and replaying everything from the oldest point would install records a
//! newer bucket already holds -- and installing an older outcome over a newer image is not
//! idempotent: it regresses the value.
//!
//! So replay reads from the LOWEST dumped sequence and applies a record to a bucket only when the
//! record is newer than THAT bucket's dumped sequence. The routing change that files a key's
//! control-state families in the key's own bucket is what makes this decidable per record: a
//! record touches exactly one bucket, so one comparison says whether its effects are already in
//! the image.
//!
//! This is load-time state handed to the replay, NOT durable state. A whole image is described by
//! `whole(anchor)`; a later delta chain supplies per-bucket values through `with_bucket`.

use std::collections::BTreeMap;

/// A routing bucket's dumped sequence, for every bucket of a shard.
///
/// Held as one default plus the buckets that differ from it, so a whole image costs no map at all
/// and a delta names only the buckets it did not capture at the newest anchor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BucketDumpedSequences {
    /// The dumped sequence of every bucket `by_bucket` does not name.
    otherwise: u64,
    /// The buckets whose image is current to a different point.
    by_bucket: BTreeMap<u32, u64>,
}

impl BucketDumpedSequences {
    /// Every bucket current to the same anchor, which is what a whole image is.
    pub(crate) fn whole(anchor: u64) -> Self {
        Self { otherwise: anchor, by_bucket: BTreeMap::new() }
    }

    /// The same, with one bucket current to `sequence` instead.
    pub(crate) fn with_bucket(mut self, bucket: u32, sequence: u64) -> Self {
        if sequence == self.otherwise {
            self.by_bucket.remove(&bucket);
        } else {
            self.by_bucket.insert(bucket, sequence);
        }
        self
    }

    /// What `bucket`'s image is current to.
    pub(crate) fn of(&self, bucket: u32) -> u64 {
        self.by_bucket.get(&bucket).copied().unwrap_or(self.otherwise)
    }

    /// Whether every bucket shares one dumped sequence -- true for every whole image.
    pub(crate) fn is_uniform(&self) -> bool {
        self.by_bucket.is_empty()
    }

    /// The oldest point any bucket is current to. The default counts even when every bucket of
    /// the shard is named, which can only make replay read MORE of the log, never less.
    pub(crate) fn lowest(&self) -> u64 {
        self.by_bucket.values().copied().fold(self.otherwise, u64::min)
    }

    /// The newest point any bucket is current to. State that belongs to no bucket -- the config,
    /// the shard's own fields -- is captured whole by every image, so it is current to this.
    pub(crate) fn highest(&self) -> u64 {
        self.by_bucket.values().copied().fold(self.otherwise, u64::max)
    }

    /// Where replay starts reading: after the lowest dumped sequence, so no bucket misses a
    /// record. For a whole image this is the anchor, exactly as before.
    pub(crate) fn replay_start(&self) -> u64 {
        #[cfg(test)]
        if planted::start_at_highest() {
            return self.highest();
        }
        self.lowest()
    }

    /// Whether `bucket`'s image already holds the record at `sequence`.
    pub(crate) fn covers(&self, bucket: u32, sequence: u64) -> bool {
        #[cfg(test)]
        if planted::skip_disabled() {
            return false;
        }
        self.of(bucket) >= sequence
    }

    /// Whether a record that names no bucket is already in the image. Such state is captured whole
    /// by every image, so the newest image's anchor decides.
    pub(crate) fn covers_shard_wide(&self, sequence: u64) -> bool {
        #[cfg(test)]
        if planted::skip_disabled() {
            return false;
        }
        self.highest() >= sequence
    }

    /// Whether ANY bucket could hold the record at `sequence`. False for every record a whole
    /// image replays, so the per-item bucket test is never run for one.
    pub(crate) fn may_cover(&self, sequence: u64) -> bool {
        #[cfg(test)]
        if planted::skip_disabled() {
            return false;
        }
        self.highest() >= sequence
    }
}

/// Test-only switches and observations. The switches PLANT A FAULT, so a test can show that the
/// check it relies on is the one that catches it: one turns the per-bucket skip off, the other
/// starts replay at the newest dumped sequence instead of the oldest.
#[cfg(test)]
pub(crate) mod planted {
    use super::BucketDumpedSequences;
    use std::cell::{Cell, RefCell};

    thread_local! {
        static SKIP_DISABLED: Cell<bool> = const { Cell::new(false) };
        static START_AT_HIGHEST: Cell<bool> = const { Cell::new(false) };
        static ON_NEXT_LOAD: RefCell<Option<BucketDumpedSequences>> = const { RefCell::new(None) };
        static LAST_LOADED: RefCell<Option<BucketDumpedSequences>> = const { RefCell::new(None) };
        static SKIPPED_RECORDS: Cell<u64> = const { Cell::new(0) };
        static SKIPPED_ITEMS: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn skip_disabled() -> bool {
        SKIP_DISABLED.with(Cell::get)
    }

    pub(crate) fn start_at_highest() -> bool {
        START_AT_HIGHEST.with(Cell::get)
    }

    /// Restores a switch on every exit, a panicking assertion included, so one test's fault
    /// never leaks into the next test this thread runs.
    pub(crate) struct Restore(&'static std::thread::LocalKey<Cell<bool>>);

    impl Drop for Restore {
        fn drop(&mut self) {
            self.0.with(|switch| switch.set(false));
        }
    }

    /// Replay applies every record, covered or not.
    pub(crate) fn disable_skip() -> Restore {
        SKIP_DISABLED.with(|switch| switch.set(true));
        Restore(&SKIP_DISABLED)
    }

    /// Replay starts after the newest dumped sequence instead of the oldest.
    pub(crate) fn start_replay_at_highest() -> Restore {
        START_AT_HIGHEST.with(|switch| switch.set(true));
        Restore(&START_AT_HIGHEST)
    }

    /// The next shard load on this thread uses `dumped` in place of the one it derives.
    pub(crate) fn on_next_load(dumped: BucketDumpedSequences) {
        ON_NEXT_LOAD.with(|slot| *slot.borrow_mut() = Some(dumped));
    }

    pub(crate) fn take_on_next_load() -> Option<BucketDumpedSequences> {
        ON_NEXT_LOAD.with(|slot| slot.borrow_mut().take())
    }

    pub(crate) fn note_loaded(dumped: &BucketDumpedSequences) {
        LAST_LOADED.with(|slot| *slot.borrow_mut() = Some(dumped.clone()));
    }

    /// What the last shard load on this thread handed its replay.
    pub(crate) fn last_loaded() -> Option<BucketDumpedSequences> {
        LAST_LOADED.with(|slot| slot.borrow().clone())
    }

    pub(crate) fn note_skipped_record() {
        SKIPPED_RECORDS.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn note_skipped_items(items: usize) {
        SKIPPED_ITEMS.with(|count| count.set(count.get() + items as u64));
    }

    /// Records skipped whole, and outcome items left out of records applied in part, since the
    /// last reset on this thread.
    pub(crate) fn skipped() -> (u64, u64) {
        (SKIPPED_RECORDS.with(Cell::get), SKIPPED_ITEMS.with(Cell::get))
    }

    pub(crate) fn reset_skipped() {
        SKIPPED_RECORDS.with(|count| count.set(0));
        SKIPPED_ITEMS.with(|count| count.set(0));
    }
}

#[cfg(test)]
mod tests {
    use super::BucketDumpedSequences;

    #[test]
    fn a_whole_image_is_one_point_for_every_bucket() {
        let whole = BucketDumpedSequences::whole(30);
        assert!(whole.is_uniform());
        assert_eq!((whole.lowest(), whole.highest(), whole.replay_start()), (30, 30, 30));
        assert!(whole.covers(7, 30));
        assert!(!whole.covers(7, 31));
        assert!(!whole.may_cover(31));
    }

    #[test]
    fn a_mixed_image_starts_at_its_oldest_bucket_and_covers_per_bucket() {
        let mixed = BucketDumpedSequences::whole(30).with_bucket(4, 10);
        assert!(!mixed.is_uniform());
        assert_eq!((mixed.lowest(), mixed.highest(), mixed.replay_start()), (10, 30, 10));
        assert!(mixed.covers(3, 20), "a bucket at the default holds 20");
        assert!(!mixed.covers(4, 20), "the bucket dumped at 10 does not");
        assert!(mixed.covers(4, 10));
        // Naming a bucket at the default value is the same as not naming it.
        assert!(mixed.clone().with_bucket(4, 30).is_uniform());
    }
}
