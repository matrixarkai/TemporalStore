// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Live block refs and live bytes per slab, kept on the index's mutation path and read with no
//! shard guard.
//!
//! # WHAT MOVES IT
//!
//! Only `BlockSlabLiveIndex`, the per-shard tally every block index mutation already goes through.
//! Each change to that tally is forwarded here as the exact difference it made, so this table is
//! always the sum of the tallies of the shard states that are attached to it: the states the
//! engine's shard registry holds. A clone of a shard state is never attached, and a state that is
//! dropped takes its own contribution back out, so the sum stays exact through a reload.
//!
//! # SHAPE
//!
//! A fixed ring of slots indexed by `slab_id % RING_SLOTS`, each tagged with the slab it holds.
//! One slab per slot, claimed when the slot is empty and given back when its counts reach zero.
//!
//! Every counter is an atomic, so two shards that write blocks into the same slab update it in
//! parallel with no lock between them. Shards are mutated under their own guards, not by one
//! owner thread, so plain integers would race.
//!
//! The head word packs the tag (high 32 bits) and the live block refs (low 32 bits). The claim,
//! the tag check and the ref change are therefore one compare-and-swap. Bytes live beside it and
//! are changed only while the slot is pinned by a ref, so a slot whose head reads zero refs has no
//! byte update in flight, and can be handed to another slab.
//!
//! A slab whose slot is held by another slab goes to a small locked side table, and stays there
//! until its counts there reach zero. Live slab ids would have to span more than `RING_SLOTS`
//! for that to happen at all.
//!
//! A count that would go below zero is a counting bug, and it aborts the process in every build,
//! with no clamp. The deltas are exact differences of a
//! per-shard tally, so nothing but a corrupted tally can reach it;
//! `the_kept_slab_table_equals_the_walk` drives every path that moves a tally (writes, overwrites,
//! element and key removals, compaction, dump, bucket release, reconcile after drift, unload and
//! load, restart, a dropped clone) and holds the table to the walk at each one.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;

/// Slots in the ring. A power of two, so the index is a mask.
pub const SLAB_LIVE_RING_SLOTS: usize = 1 << 14;

const FREE_TAG: u64 = u32::MAX as u64;
const REFS_MASK: u64 = u32::MAX as u64;

#[inline]
fn pack(tag: u64, refs: u64) -> u64 {
    (tag << 32) | (refs & REFS_MASK)
}

#[inline]
fn tag_of(head: u64) -> u64 {
    head >> 32
}

#[inline]
fn refs_of(head: u64) -> u64 {
    head & REFS_MASK
}

#[derive(Default)]
struct Slot {
    head: AtomicU64,
    bytes: AtomicU64,
}

/// Live refs and bytes of one slab, as this table holds them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SlabLive {
    pub block_refs: u64,
    pub bytes: u64,
}

const SIDE_STRIPES: usize = 64;

#[derive(Default)]
struct SideStripe {
    rows: Mutex<HashMap<u64, (i64, i64)>>,
    len: AtomicU64,
}

pub struct SlabLiveStats {
    slots: Box<[Slot]>,
    /// Slabs whose ring slot was held by another slab. Signed, because a slab can have
    /// contributions in both places when the slot frees up between two of its updates. Only the
    /// sum is meaningful.
    side: [SideStripe; SIDE_STRIPES],
    /// Shard states the registry holds, against which `attached` is compared.
    loaded: AtomicI64,
    /// Shard-state tallies attached to this table.
    attached: AtomicI64,
    /// Attached tallies that are not derived yet: `is_ready() == false`.
    attached_unready: AtomicI64,
    /// Set only by tests, to read the table as unknown.
    withheld: AtomicBool,
    side_entries_made: AtomicU64,
}

/// A live count went below zero: a corrupted tally. Never clamped, in any build. Outside tests it
/// aborts rather than panics, so the unwind cannot leave a shard guard poisoned and the node
/// serving on a count it knows is wrong; tests panic so the plants can assert the message.
#[cold]
#[inline(never)]
fn below_zero(slab: u64, what: &str, had: u64, delta: i64) -> ! {
    let message = format!("slab {slab}: live {what} went below zero (had {had}, delta {delta})");
    if cfg!(test) {
        panic!("{message}");
    }
    eprintln!("FATAL: {message}");
    std::process::abort();
}

impl Default for SlabLiveStats {
    fn default() -> Self {
        let mut slots = Vec::with_capacity(SLAB_LIVE_RING_SLOTS);
        slots.resize_with(SLAB_LIVE_RING_SLOTS, || Slot {
            head: AtomicU64::new(pack(FREE_TAG, 0)),
            bytes: AtomicU64::new(0),
        });
        Self {
            slots: slots.into_boxed_slice(),
            side: std::array::from_fn(|_| SideStripe::default()),
            loaded: AtomicI64::new(0),
            attached: AtomicI64::new(0),
            attached_unready: AtomicI64::new(0),
            withheld: AtomicBool::new(false),
            side_entries_made: AtomicU64::new(0),
        }
    }
}

impl std::fmt::Debug for SlabLiveStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlabLiveStats")
            .field("loaded", &self.loaded.load(Ordering::Relaxed))
            .field("attached", &self.attached.load(Ordering::Relaxed))
            .field("attached_unready", &self.attached_unready.load(Ordering::Relaxed))
            .field("side_len", &self.side.iter().map(|part| part.len.load(Ordering::Relaxed)).sum::<u64>())
            .finish_non_exhaustive()
    }
}

impl SlabLiveStats {
    #[inline]
    fn stripe(&self, slab: u64) -> &SideStripe {
        // Mix the ring lap into the slot so IDs colliding on the same
        // slot do not all contend for the same side lock.
        let lap = slab / SLAB_LIVE_RING_SLOTS as u64;
        &self.side[((slab ^ lap) as usize) & (SIDE_STRIPES - 1)]
    }

    #[inline]
    fn slot(&self, slab: u64) -> &Slot {
        &self.slots[(slab as usize) & (SLAB_LIVE_RING_SLOTS - 1)]
    }

    /// Apply one change to a slab's live refs and bytes.
    ///
    /// The deltas are exact differences of a per-shard tally, so the sum over every change a
    /// slab ever received is that slab's live figure, and is never negative while the tallies are
    /// right.
    pub fn apply(&self, slab: u64, d_refs: i64, d_bytes: i64) {
        if d_refs == 0 && d_bytes == 0 {
            return;
        }
        // A slab with an entry in the side table keeps using it until that entry reaches zero,
        // so its contributions do not scatter.
        if self.stripe(slab).len.load(Ordering::Acquire) > 0 && self.apply_side_if_present(slab, d_refs, d_bytes) {
            return;
        }
        if slab >= FREE_TAG {
            self.apply_side(slab, d_refs, d_bytes);
            return;
        }
        let slot = self.slot(slab);
        // Pin: one extra ref held across the byte update, taken together with the tag check.
        let mut head = slot.head.load(Ordering::Acquire);
        loop {
            let (tag, refs) = (tag_of(head), refs_of(head));
            let claimable = tag == FREE_TAG
                || (refs == 0 && slot.bytes.load(Ordering::Acquire) == 0);
            if tag != slab && !(claimable && d_refs >= 0 && (d_refs > 0 || d_bytes > 0)) {
                // Held by another slab, or a removal for a slab that has nothing in the ring:
                // the side table takes it, as a signed entry.
                self.apply_side(slab, d_refs, d_bytes);
                return;
            }
            let pinned_refs = if tag == slab { refs + 1 } else { 1 };
            if pinned_refs > REFS_MASK {
                self.apply_side(slab, d_refs, d_bytes);
                return;
            }
            match slot.head.compare_exchange_weak(
                head,
                pack(slab, pinned_refs),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => head = current,
            }
        }
        // Pinned. The bytes cannot be claimed out from under this update.
        if d_bytes >= 0 {
            slot.bytes.fetch_add(d_bytes as u64, Ordering::AcqRel);
        } else {
            let take = d_bytes.unsigned_abs();
            let mut current = slot.bytes.load(Ordering::Acquire);
            loop {
                let Some(next) = current.checked_sub(take) else {
                    below_zero(slab, "bytes", current, d_bytes);
                };
                match slot.bytes.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => break,
                    Err(seen) => current = seen,
                }
            }
        }
        // Unpin, applying the ref change in the same step.
        let mut head = slot.head.load(Ordering::Acquire);
        loop {
            let refs = refs_of(head) as i64;
            let next = refs - 1 + d_refs;
            if next < 0 {
                below_zero(slab, "block refs", refs as u64 - 1, d_refs);
            }
            let next = (next as u64).min(REFS_MASK);
            match slot.head.compare_exchange_weak(
                head,
                pack(slab, next),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => head = current,
            }
        }
    }

    fn apply_side_if_present(&self, slab: u64, d_refs: i64, d_bytes: i64) -> bool {
        let mut side = self.stripe(slab).rows.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = side.get_mut(&slab) else {
            return false;
        };
        entry.0 += d_refs;
        entry.1 += d_bytes;
        if *entry == (0, 0) {
            side.remove(&slab);
            self.stripe(slab).len.store(side.len() as u64, Ordering::Release);
        }
        true
    }

    fn apply_side(&self, slab: u64, d_refs: i64, d_bytes: i64) {
        let mut side = self.stripe(slab).rows.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = side.entry(slab).or_insert_with(|| {
            self.side_entries_made.fetch_add(1, Ordering::Relaxed);
            (0, 0)
        });
        entry.0 += d_refs;
        entry.1 += d_bytes;
        if *entry == (0, 0) {
            side.remove(&slab);
        }
        self.stripe(slab).len.store(side.len() as u64, Ordering::Release);
    }

    /// One slab's live figure. `None` when nothing is live there.
    pub fn get(&self, slab: u64) -> Option<SlabLive> {
        let (mut refs, mut bytes) = (0_i64, 0_i64);
        if slab < FREE_TAG {
            let slot = self.slot(slab);
            let head = slot.head.load(Ordering::Acquire);
            if tag_of(head) == slab {
                refs += refs_of(head) as i64;
                bytes += slot.bytes.load(Ordering::Acquire) as i64;
            }
        }
        if self.stripe(slab).len.load(Ordering::Acquire) > 0 {
            let side = self.stripe(slab).rows.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((side_refs, side_bytes)) = side.get(&slab) {
                refs += side_refs;
                bytes += side_bytes;
            }
        }
        let live = SlabLive { block_refs: refs.max(0) as u64, bytes: bytes.max(0) as u64 };
        (live.block_refs > 0 || live.bytes > 0).then_some(live)
    }

    /// Every slab with a nonzero figure. Walks the whole ring; for reports and tests, not gates.
    pub fn snapshot(&self) -> BTreeMap<u64, SlabLive> {
        let mut out = BTreeMap::new();
        self.visit_snapshot(|id, live| {
            if let Some(row) = live {
                out.insert(id, row);
            } else {
                out.remove(&id);
            }
        });
        out
    }

    pub(crate) fn referenced_slab_ids(&self) -> std::collections::BTreeSet<u64> {
        let mut ids = std::collections::BTreeSet::new();
        self.visit_snapshot(|id, live| {
            if live.is_some_and(|row| row.block_refs > 0) {
                ids.insert(id);
            } else {
                ids.remove(&id);
            }
        });
        ids
    }

    // Side entries can supersede an earlier ring sample, including by
    // disappearing. Report the final read even when it returns no row.
    fn visit_snapshot(&self, mut visit: impl FnMut(u64, Option<SlabLive>)) {
        for slot in self.slots.iter() {
            let head = slot.head.load(Ordering::Acquire);
            let tag = tag_of(head);
            if tag == FREE_TAG {
                continue;
            }
            if let Some(live) = self.get(tag) {
                visit(tag, Some(live));
            }
        }
        let mut slabs = Vec::new();
        for stripe in &self.side {
            let count = stripe.len.load(Ordering::Acquire);
            if count == 0 {
                continue;
            }
            // Reuse the largest stripe's scratch space. The count is only a
            // capacity hint. Capture every current key and unlock before get.
            slabs.clear();
            slabs.reserve(count as usize);
            {
                let rows = stripe.rows.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                slabs.extend(rows.keys().copied());
            }
            for &slab in &slabs {
                visit(slab, self.get(slab));
            }
        }
    }

    /// Whether every loaded shard's tally is attached and derived, so the figures are the whole
    /// union. Anything else is "unknown", never zero.
    pub fn is_ready(&self) -> bool {
        let loaded = self.loaded.load(Ordering::Acquire);
        !self.withheld.load(Ordering::Acquire)
            && loaded > 0
            && self.attached.load(Ordering::Acquire) == loaded
            && self.attached_unready.load(Ordering::Acquire) == 0
    }

    pub(crate) fn note_loaded(&self, delta: i64) {
        self.loaded.fetch_add(delta, Ordering::AcqRel);
    }

    pub(crate) fn note_attached(&self, delta: i64, unready_delta: i64) {
        self.attached.fetch_add(delta, Ordering::AcqRel);
        self.attached_unready.fetch_add(unready_delta, Ordering::AcqRel);
    }

    pub(crate) fn note_unready(&self, delta: i64) {
        self.attached_unready.fetch_add(delta, Ordering::AcqRel);
    }

    /// Slabs ever sent to the side table because their ring slot was held.
    pub fn side_entries_made(&self) -> u64 {
        self.side_entries_made.load(Ordering::Relaxed)
    }

    pub fn attached(&self) -> i64 {
        self.attached.load(Ordering::Relaxed)
    }

    pub fn loaded(&self) -> i64 {
        self.loaded.load(Ordering::Relaxed)
    }

    /// Read the table as unknown, so a consumer takes the path it takes with no figures at all.
    pub fn set_withheld_for_test(&self, withheld: bool) {
        self.withheld.store(withheld, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_rechecks_removed_side_keys_and_observes_reused_stripes() {
        use std::sync::mpsc::channel;
        use std::time::Duration;
        let stats = SlabLiveStats::default();
        let lap = SLAB_LIVE_RING_SLOTS as u64;
        let a = lap;
        let b = lap * (1 + SIDE_STRIPES as u64);
        let later = lap * 2;
        for id in [0, a, b, later] {
            stats.apply(id, 1, 10);
        }
        let (request, receive) = channel::<u64>();
        let (finished, ready) = channel();
        let mut visited = BTreeMap::new();
        std::thread::scope(|scope| {
            let table = &stats;
            scope.spawn(move || {
                let victim = receive.recv_timeout(Duration::from_secs(5)).unwrap();
                table.apply(victim, -1, -10);
                table.apply(later, -1, -10);
                table.apply(later, 2, 70);
                finished.send(()).unwrap();
            });
            let mut victim = None;
            stats.visit_snapshot(|id, row| {
                if victim.is_none() && (id == a || id == b) {
                    let other = if id == a { b } else { a };
                    victim = Some(other);
                    request.send(other).unwrap();
                    ready.recv_timeout(Duration::from_secs(5)).unwrap();
                }
                assert!(visited.insert(id, row).is_none());
            });
            assert_eq!(visited[&victim.unwrap()], None);
        });
        assert_eq!(visited.len(), 4);
        assert_eq!(visited[&later], Some(SlabLive { block_refs: 2, bytes: 70 }));
        assert_eq!(visited[&0], Some(SlabLive { block_refs: 1, bytes: 10 }));
        let remaining = stats.referenced_slab_ids();
        assert_eq!(remaining.len(), 3);
        assert_ne!(remaining.contains(&a), remaining.contains(&b));
        assert!(remaining.contains(&0) && remaining.contains(&later));
    }

    #[test]
    fn concurrent_ring_collisions_balance_each_side_stripe() {
        let stats = SlabLiveStats::default();
        stats.apply(3, 1, 10);
        let update = |delta: i64| {
            std::thread::scope(|scope| {
                for worker in 0..4 {
                    let stats = &stats;
                    scope.spawn(move || {
                        for step in 0..SIDE_STRIPES {
                            let lap = 1 + (step + worker) % SIDE_STRIPES;
                            stats.apply(3 + (lap * SLAB_LIVE_RING_SLOTS) as u64, delta, delta * 10);
                        }
                    });
                }
            });
        };
        update(1);
        assert!(stats.side.iter().all(|part| part.len.load(Ordering::Acquire) == 1));
        assert_eq!(stats.referenced_slab_ids().len(), SIDE_STRIPES + 1);
        for lap in 1..=SIDE_STRIPES {
            assert_eq!(stats.get(3 + (lap * SLAB_LIVE_RING_SLOTS) as u64),
                Some(SlabLive { block_refs: 4, bytes: 40 }));
        }
        update(-1);
        assert!(stats.side.iter().all(|part| part.len.load(Ordering::Acquire) == 0));
        assert_eq!(stats.snapshot().len(), 1);
        stats.apply(3, -1, -10);
        assert!(stats.referenced_slab_ids().is_empty());
    }

    #[test]
    fn referenced_ids_match_positive_counts_across_slot_collisions_and_reuse() {
        let stats = SlabLiveStats::default();
        let check = || {
            let expected: std::collections::BTreeSet<_> = stats.snapshot().into_iter()
                .filter_map(|(id, row)| (row.block_refs > 0).then_some(id)).collect();
            assert_eq!(stats.referenced_slab_ids(), expected);
        };
        for n in 0..256u64 {
            stats.apply(3 + n * SLAB_LIVE_RING_SLOTS as u64, 1, 10);
        }
        check();
        stats.apply(3, -1, -10);
        stats.apply(3 + 256 * SLAB_LIVE_RING_SLOTS as u64, 1, 20);
        check();
        for n in 1..256u64 {
            stats.apply(3 + n * SLAB_LIVE_RING_SLOTS as u64, -1, -10);
        }
        check();
        assert_eq!(stats.referenced_slab_ids().len(), 1);
    }

    #[test]
    fn a_slab_counts_up_and_back_to_nothing_and_its_slot_is_given_back() {
        let stats = SlabLiveStats::default();
        stats.apply(7, 1, 100);
        stats.apply(7, 1, 50);
        assert_eq!(stats.get(7), Some(SlabLive { block_refs: 2, bytes: 150 }));
        stats.apply(7, -2, -150);
        assert_eq!(stats.get(7), None);
        // The slot is claimable by the next slab that maps onto it.
        let other = 7 + SLAB_LIVE_RING_SLOTS as u64;
        stats.apply(other, 1, 10);
        assert_eq!(stats.get(other), Some(SlabLive { block_refs: 1, bytes: 10 }));
        assert_eq!(stats.side_entries_made(), 0);
    }

    #[test]
    fn a_slab_whose_slot_is_held_goes_to_the_side_table_and_both_read_back() {
        let stats = SlabLiveStats::default();
        let other = 3 + SLAB_LIVE_RING_SLOTS as u64;
        stats.apply(3, 1, 10);
        stats.apply(other, 2, 20);
        assert_eq!(stats.get(3), Some(SlabLive { block_refs: 1, bytes: 10 }));
        assert_eq!(stats.get(other), Some(SlabLive { block_refs: 2, bytes: 20 }));
        assert_eq!(stats.side_entries_made(), 1);
        stats.apply(other, -2, -20);
        assert_eq!(stats.get(other), None);
        assert_eq!(stats.snapshot().len(), 1);
    }

    #[test]
    fn a_change_to_bytes_alone_is_kept_and_the_ref_count_does_not_move() {
        let stats = SlabLiveStats::default();
        stats.apply(9, 1, 100);
        stats.apply(9, 0, 25);
        assert_eq!(stats.get(9), Some(SlabLive { block_refs: 1, bytes: 125 }));
    }

    #[test]
    fn parallel_updates_to_one_slab_from_many_threads_sum_exactly() {
        let stats = std::sync::Arc::new(SlabLiveStats::default());
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let stats = std::sync::Arc::clone(&stats);
                std::thread::spawn(move || {
                    for _ in 0..2_000 {
                        stats.apply(11, 1, 64);
                        stats.apply(11, -1, -64);
                        stats.apply(11, 1, 64);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(stats.get(11), Some(SlabLive { block_refs: 16_000, bytes: 16_000 * 64 }));
    }

    #[test]
    #[should_panic(expected = "slab 5: live block refs went below zero")]
    fn a_ref_count_below_zero_stops_the_process() {
        let stats = SlabLiveStats::default();
        stats.apply(5, 1, 10);
        stats.apply(5, -2, 0);
    }

    #[test]
    #[should_panic(expected = "slab 6: live bytes went below zero")]
    fn a_byte_count_below_zero_stops_the_process() {
        let stats = SlabLiveStats::default();
        stats.apply(6, 1, 10);
        stats.apply(6, 0, -11);
    }

    #[test]
    fn readiness_needs_every_loaded_shard_attached_and_derived() {
        let stats = SlabLiveStats::default();
        assert!(!stats.is_ready());
        stats.note_loaded(2);
        stats.note_attached(1, 0);
        assert!(!stats.is_ready());
        stats.note_attached(1, 1);
        assert!(!stats.is_ready());
        stats.note_unready(-1);
        assert!(stats.is_ready());
        stats.set_withheld_for_test(true);
        assert!(!stats.is_ready());
    }
}
