// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::collections::BTreeMap;

#[derive(Debug, Default)]
struct Record {
    live: usize,
    expected: usize,
    matching: usize,
    others: Option<Box<BTreeMap<usize, usize>>>,
    /// The bytes of the blocks its live registrations name, one length per registration, kept
    /// beside `live` under the same lock. A packed frame registered under several of its fields
    /// counts once per field, as the registrations do. A log piece's live bytes are a range sum of
    /// these, the same way its live count is a range sum of `live`.
    bytes: u64,
}

impl Record {
    fn incomplete(&self) -> bool {
        self.live != 0
            && (self.others.is_some() || self.expected == 0 || self.expected != self.live)
    }

    fn add_expected(&mut self, expected: usize) {
        if self.matching == 0 {
            self.expected = expected;
            self.matching = 1;
        } else if self.expected == expected {
            self.matching = self
                .matching
                .checked_add(1)
                .expect("registration expectation count exhausted");
        } else {
            let count = self
                .others
                .get_or_insert_with(Box::default)
                .entry(expected)
                .or_default();
            *count = count
                .checked_add(1)
                .expect("registration expectation count exhausted");
        }
    }

    fn remove_expected(&mut self, expected: usize) {
        if expected == self.expected {
            self.matching -= 1;
            if self.matching == 0 {
                if let Some(others) = self.others.as_mut() {
                    let (expected, count) =
                        others.pop_first().expect("conflicting expectation exists");
                    self.expected = expected;
                    self.matching = count;
                }
            }
        } else {
            let others = self
                .others
                .as_mut()
                .expect("conflicting expectation exists");
            let count = others
                .get_mut(&expected)
                .expect("registered expectation exists");
            *count -= 1;
            if *count == 0 {
                others.remove(&expected);
            }
        }
        if self.others.as_ref().is_some_and(|others| others.is_empty()) {
            self.others = None;
        }
    }
}

// A sealed piece has stable inclusive endpoints. Keep disjoint sums for
// ranges already asked about. Each cached range contains at least one
// current record, so dead pieces and empty probes cannot grow this map.
#[derive(Debug)]
struct PieceSum {
    last: u64,
    live: u64,
    // A saturated public result must become exact again on removal.
    bytes: u128,
}

#[derive(Debug, Default)]
struct PieceSums(BTreeMap<u64, PieceSum>);

impl PieceSums {
    fn adjust(&mut self, sequence: u64, adding: bool, before: u64, after: u64) {
        if self.0.is_empty() { return; }
        let Some((&first, sum)) = self.0.range_mut(..=sequence).next_back() else { return };
        if sequence > sum.last { return; }
        sum.bytes = sum.bytes - u128::from(before) + u128::from(after);
        if adding {
            sum.live += 1;
        } else {
            sum.live -= 1;
            if sum.live == 0 {
                self.0.remove(&first);
            }
        }
    }

    fn remember(&mut self, first: u64, sum: PieceSum) {
        if sum.live == 0 { return; }
        // Overlapping diagnostic ranges do not evict sealed pieces or
        // leave more than one sum for a write to update.
        if self.0.range(..=sum.last).next_back().is_some_and(|(_, prev)| prev.last >= first) {
            return;
        }
        self.0.insert(first, sum);
    }
}

#[derive(Debug, Default)]
struct Scope {
    records: BTreeMap<u64, Record>,
    sums: PieceSums,
    #[cfg(test)]
    records_visited: usize,
    incomplete: usize,
}

impl Scope {
    fn add(&mut self, sequence: u64, expected: usize, bytes: u64) {
        let record = self.records.entry(sequence).or_default();
        self.incomplete -= usize::from(record.incomplete());
        record.live = record
            .live
            .checked_add(1)
            .expect("registration count exhausted");
        let before = record.bytes;
        record.bytes = record.bytes.saturating_add(bytes);
        self.sums.adjust(sequence, true, before, record.bytes);
        record.add_expected(expected);
        self.incomplete += usize::from(record.incomplete());
    }

    fn remove(&mut self, sequence: u64, expected: usize, bytes: u64) {
        let record = self
            .records
            .get_mut(&sequence)
            .expect("registered sequence exists");
        self.incomplete -= usize::from(record.incomplete());
        record.remove_expected(expected);
        record.live -= 1;
        let before = record.bytes;
        record.bytes = record.bytes.saturating_sub(bytes);
        let after = if record.live == 0 { 0 } else { record.bytes };
        self.sums.adjust(sequence, false, before, after);
        self.incomplete += usize::from(record.incomplete());
        if record.live == 0 {
            self.records.remove(&sequence);
        }
    }

    fn range_sum(&mut self, first: u64, last: u64) -> (u64, u64) {
        if first > last { return (0, 0); }
        if let Some(sum) = self.sums.0.get(&first).filter(|sum| sum.last == last) {
            return (sum.live, sum.bytes.min(u128::from(u64::MAX)) as u64);
        }
        let mut sum = PieceSum { last, live: 0, bytes: 0 };
        for record in self.records.range(first..=last).map(|(_, record)| record) {
            #[cfg(test)]
            { self.records_visited += 1; }
            sum.live += record.live as u64;
            sum.bytes += u128::from(record.bytes);
        }
        let result = (sum.live, sum.bytes.min(u128::from(u64::MAX)) as u64);
        self.sums.remember(first, sum);
        result
    }

    fn has_holes(&self) -> bool {
        if self.incomplete != 0 {
            return true;
        }
        let (Some((first, _)), Some((last, _))) = (
            self.records.first_key_value(),
            self.records.last_key_value(),
        ) else {
            return false;
        };
        (self.records.len() as u64) < last.saturating_sub(*first).saturating_add(1)
    }
}

/// Counts registered slots, not temporary Arc clones or in-flight readers.
#[derive(Debug, Default)]
pub(super) struct RegistrationRecords {
    scopes: BTreeMap<(usize, ShardId), Scope>,
}

impl RegistrationRecords {
    // A record is removed with its last registration. Existence is sufficient
    // for deletion, even when the frame has many fields or several owners.
    pub(super) fn has_live_in(&self, shard: ShardId, first: u64, last: u64) -> bool {
        first <= last && self.scopes.iter().any(|((_, id), scope)| {
            *id == shard && scope.records.range(first..=last).next().is_some()
        })
    }

    pub(super) fn floor_for_shard(&self, shard: ShardId) -> Option<u64> {
        self.scopes.iter()
            .filter(|((_, scope_shard), _)| *scope_shard == shard)
            .filter_map(|(_, scope)| scope.records.first_key_value().map(|(sequence, _)| *sequence))
            .min()
    }

    fn add(&mut self, owner: usize, shard: ShardId, sequence: u64, expected: usize, bytes: u64) {
        self.scopes
            .entry((owner, shard))
            .or_default()
            .add(sequence, expected, bytes);
    }

    fn remove(&mut self, owner: usize, shard: ShardId, sequence: u64, expected: usize, bytes: u64) {
        let scope = self
            .scopes
            .get_mut(&(owner, shard))
            .expect("registration scope exists");
        scope.remove(sequence, expected, bytes);
        if scope.records.is_empty() {
            self.scopes.remove(&(owner, shard));
        }
    }
}

impl LocalWriteAheadLogStore {
    /// Register one block at `sequence`, retiring the location it replaces (an overwrite).
    /// `bytes` is the block's length; it joins `sequence`'s byte sum, and a replaced location's
    /// bytes leave its own.
    pub(crate) fn replace_block_location(
        &self,
        owner: usize,
        shard: ShardId,
        sequence: u64,
        expected: usize,
        bytes: u64,
        previous: Option<(&LocalWriteAheadLogStore, u64, usize, u64)>,
    ) {
        let same = previous.is_some_and(|(store, _, _, _)| self.same_log(store));
        {
            let coordinator = self.group_commit_coordinator(shard);
            let mut retention = coordinator
                .read_retention
                .lock()
                .expect("registration records lock poisoned");
            let records = &mut retention.registrations;
            records.add(owner, shard, sequence, expected, bytes);
            if let Some((_, sequence, expected, bytes)) = previous.filter(|_| same) {
                records.remove(owner, shard, sequence, expected, bytes);
            }
        }
        // Publish the new owner's floor before retiring the old owner's claim.
        if let Some((store, sequence, expected, bytes)) = previous.filter(|_| !same) {
            store.remove_block_location(owner, shard, sequence, expected, bytes);
        }
    }

    /// Retire one registration: a delete, an expiry, or a move of the block out of the log.
    pub(crate) fn remove_block_location(
        &self,
        owner: usize,
        shard: ShardId,
        sequence: u64,
        expected: usize,
        bytes: u64,
    ) {
        self.group_commit_coordinator(shard).read_retention
            .lock()
            .expect("registration records lock poisoned")
            .registrations
            .remove(owner, shard, sequence, expected, bytes);
    }

    #[cfg(test)]
    pub(crate) fn with_block_registration_retention_for_test<R>(
        &self, shard: ShardId, run: impl FnOnce() -> R,
    ) -> R {
        let coordinator = self.group_commit_coordinator(shard);
        let _guard = coordinator.read_retention.lock().expect("registration records lock poisoned");
        run()
    }

    /// `(sequence, bytes)` for every sequence with a live registration in this scope, lowest
    /// first: the oracle a range sum of the same bytes is tested against.
    pub(crate) fn registered_bytes_by_sequence(&self, owner: usize, shard: ShardId) -> Vec<(u64, u64)> {
        let Some(coordinator) = self.existing_group_commit_coordinator(shard) else {
            return Vec::new();
        };
        let retention = coordinator.read_retention.lock().expect("registration records lock poisoned");
        retention
            .registrations
            .scopes
            .get(&(owner, shard))
            .map(|scope| scope.records.iter().map(|(sequence, record)| (*sequence, record.bytes)).collect())
            .unwrap_or_default()
    }

    pub(crate) fn registered_block_floor(&self, owner: usize, shard: ShardId) -> Option<u64> {
        self.existing_group_commit_coordinator(shard)?.read_retention
            .lock()
            .expect("registration records lock poisoned")
            .registrations
            .scopes
            .get(&(owner, shard))?
            .records
            .first_key_value()
            .map(|(sequence, _)| *sequence)
    }

    /// Live registrations of this shard, over every owner, whose record lies in each of `ranges`
    /// (inclusive sequence ranges), in the order given. One take of the registration lock for all
    /// of them, and only in-memory range sums under it.
    pub(crate) fn registered_blocks_in_ranges(&self, shard: ShardId, ranges: &[(u64, u64)]) -> Vec<u64> {
        self.registered_in_ranges(shard, ranges)
            .into_iter()
            .map(|(count, _)| count)
            .collect()
    }

    /// [`Self::registered_blocks_in_ranges`] with each range's live BYTES beside its count: the
    /// sum of the registered blocks' lengths, kept on each record under the same lock.
    pub(crate) fn registered_in_ranges(&self, shard: ShardId, ranges: &[(u64, u64)]) -> Vec<(u64, u64)> {
        let mut counts = vec![(0u64, 0u64); ranges.len()];
        let Some(coordinator) = self.existing_group_commit_coordinator(shard) else {
            return counts;
        };
        // Planted: each range loses its last record, so a piece's final value goes uncounted.
        #[cfg(test)]
        let short = std::env::var_os("TS_PLANT_PIECE_LIVE_DROPS_LAST_RECORD").is_some();
        #[cfg(not(test))]
        let short = false;
        let mut retention = coordinator
            .read_retention
            .lock()
            .expect("registration records lock poisoned");
        for ((_, scope_shard), scope) in &mut retention.registrations.scopes {
            if *scope_shard != shard {
                continue;
            }
            for (count, (first, last)) in counts.iter_mut().zip(ranges) {
                if first > last {
                    continue;
                }
                let end = if short { last.saturating_sub(1) } else { *last };
                if end < *first {
                    continue;
                }
                let (live, bytes) = scope.range_sum(*first, end);
                count.0 += live;
                count.1 = count.1.saturating_add(bytes);
            }
        }
        counts
    }

    /// The lowest log sequence any owner still has a value registered against on `shard`: the
    /// front the log can be truncated up to, as far as live values go. In memory, one take of the
    /// registration lock.
    pub(crate) fn lowest_registered_sequence(&self, shard: ShardId) -> Option<u64> {
        let coordinator = self.existing_group_commit_coordinator(shard)?;
        let retention = coordinator
            .read_retention
            .lock()
            .expect("registration records lock poisoned");
        retention.registrations.floor_for_shard(shard)
    }

    pub(crate) fn registered_block_span_has_holes(&self, owner: usize, shard: ShardId) -> bool {
        let Some(coordinator) = self.existing_group_commit_coordinator(shard) else {
            return false;
        };
        let has_holes = coordinator.read_retention
            .lock()
            .expect("registration records lock poisoned")
            .registrations
            .scopes
            .get(&(owner, shard))
            .is_some_and(Scope::has_holes);
        has_holes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matrixobject_piece_totals_follow_owner_moves_and_shard_retention() {
        use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
        struct Reset(std::path::PathBuf);
        impl Drop for Reset {
            fn drop(&mut self) { stop_serving_root(&self.0); }
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        serve_root_from_object_store_batched(root, crate::served_storage::tests::matrixobject(), "piece-sums/").unwrap();
        let _reset = Reset(root.to_owned());
        let wal = LocalWriteAheadLogStore::new(root);
        let ranges = [(1, 8), (9, 16), (8, 9), (7, 6), (1, 8)];
        wal.replace_block_location(1, 7, 8, 1, 10, None);
        wal.replace_block_location(2, 7, 8, 1, 20, None);
        wal.replace_block_location(1, 7, 16, 1, 50, None);
        wal.replace_block_location(1, 8, 8, 1, 1000, None);
        assert_eq!(wal.registered_in_ranges(7, &ranges),
            [(2, 30), (1, 50), (2, 30), (0, 0), (2, 30)]);
        wal.replace_block_location(1, 7, 9, 1, 40, Some((&wal, 8, 1, 10)));
        assert_eq!(wal.registered_in_ranges(7, &ranges),
            [(1, 20), (2, 90), (2, 60), (0, 0), (1, 20)]);
        assert_eq!(wal.lowest_registered_sequence(7), Some(8));
        wal.remove_block_location(2, 7, 8, 1, 20);
        assert_eq!(wal.lowest_registered_sequence(7), Some(9));
        assert_eq!(wal.registered_in_ranges(7, &ranges),
            [(0, 0), (2, 90), (1, 40), (0, 0), (0, 0)]);
        assert_eq!(wal.registered_in_ranges(8, &ranges),
            [(1, 1000), (0, 0), (1, 1000), (0, 0), (1, 1000)]);
    }

    #[test]
    fn repeated_piece_queries_visit_no_records_after_registration_changes() {
        for size in [32, 4096, 65536] {
            let mut scope = Scope::default();
            for sequence in 1..=size {
                scope.add(sequence, 1, 5);
            }
            assert_eq!(scope.range_sum(1, size), (size, size * 5));
            assert_eq!(scope.records_visited as u64, size);
            scope.remove(1, 1, 5);
            scope.add(size, 2, 17);
            scope.add(size + 1, 1, 99);
            for _ in 0..16 {
                assert_eq!(scope.range_sum(1, size), (size, size * 5 + 12));
            }
            assert_eq!(scope.records_visited as u64, size);
            assert_eq!(scope.range_sum(size, size + 1), (3, 121));
            let visits = scope.records_visited;
            scope.remove(size, 2, 17);
            scope.add(1, 1, 9);
            assert_eq!(scope.range_sum(1, size), (size, size * 5 + 4));
            assert_eq!(scope.records_visited, visits);
            scope.remove(1, 1, 9);
            for sequence in 2..=size { scope.remove(sequence, 1, 5); }
            assert!(scope.sums.0.is_empty());
            assert_eq!(scope.range_sum(1, size), (0, 0));
            assert!(scope.sums.0.is_empty());
        }
    }

    #[test]
    fn piece_sums_match_direct_ranges_after_saturation_and_sparse_moves() {
        let mut scope = Scope::default();
        for sequence in [0, 1, 8, 9, 15, u64::MAX] {
            scope.add(sequence, 1, 11);
        }
        let check = |scope: &mut Scope| {
            for (first, last) in [(0, 8), (9, u64::MAX), (7, 15), (0, u64::MAX),
                (9, 8), (0, 0), (1, 7), (u64::MAX, u64::MAX)] {
                let mut expected = (0u64, 0u64);
                for (&sequence, record) in &scope.records {
                    if first <= sequence && sequence <= last {
                        expected.0 += record.live as u64;
                        expected.1 = expected.1.saturating_add(record.bytes);
                    }
                }
                assert_eq!(scope.range_sum(first, last), expected, "{first}..={last}");
            }
        };
        check(&mut scope);
        scope.add(2, 1, u64::MAX);
        scope.add(9, 2, u64::MAX);
        check(&mut scope);
        scope.remove(2, 1, u64::MAX);
        scope.remove(9, 2, u64::MAX);
        check(&mut scope);
        scope.remove(9, 1, 11);
        scope.remove(u64::MAX, 1, 11);
        scope.add(14, 1, 31);
        check(&mut scope);
    }

    #[test]
    fn mutations_match_an_independent_slot_model() {
        let mut index = RegistrationRecords::default();
        let mut slots = vec![None; 128];
        let mut random = 173u64;
        for _ in 0..20_000 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            let slot = (random >> 16) as usize % slots.len();
            if let Some((owner, shard, sequence, expected, bytes)) = slots[slot].take() {
                index.remove(owner, shard, sequence, expected, bytes);
            }
            if random & 7 != 0 {
                let value = (
                    1 + (random >> 10) as usize % 2,
                    1 + (random >> 12) % 2,
                    (random >> 20) % 32,
                    (random >> 30) as usize % 8,
                    (random >> 40) % 1000,
                );
                index.add(value.0, value.1, value.2, value.3, value.4);
                slots[slot] = Some(value);
            }
            for owner in 1..=2 {
                for shard in 1..=2 {
                    let mut records = BTreeMap::<u64, Vec<usize>>::new();
                    let mut bytes = BTreeMap::<u64, u64>::new();
                    for &(held, partition, sequence, expected, length) in slots.iter().flatten() {
                        if held == owner && partition == shard {
                            records.entry(sequence).or_default().push(expected);
                            *bytes.entry(sequence).or_default() += length;
                        }
                    }
                    let held_bytes: BTreeMap<u64, u64> = index
                        .scopes
                        .get(&(owner, shard))
                        .map(|scope| scope.records.iter().map(|(sequence, record)| (*sequence, record.bytes)).collect())
                        .unwrap_or_default();
                    assert_eq!(held_bytes, bytes, "per-sequence registered bytes drifted from the slot model");
                    if let Some(scope) = index.scopes.get_mut(&(owner, shard)) {
                        for (start, end) in [(0, 15), (16, 31), (7, 24)] {
                            let n = records.range(start..=end).map(|(_, r)| r.len() as u64).sum::<u64>();
                            let total = bytes.range(start..=end).map(|(_, b)| *b).sum::<u64>();
                            assert_eq!(scope.range_sum(start, end), (n, total));
                        }
                        assert!(scope.sums.0.len() <= records.len());
                    }
                    let wanted_floor = records.first_key_value().map(|(sequence, _)| *sequence);
                    let wanted_holes = records.values().any(|expected| {
                        expected[0] == 0
                            || expected.len() != expected[0]
                            || expected.iter().any(|value| *value != expected[0])
                    }) || records
                        .first_key_value()
                        .zip(records.last_key_value())
                        .is_some_and(|((first, _), (last, _))| {
                            (records.len() as u64) < last.saturating_sub(*first).saturating_add(1)
                        });
                    let scope = index.scopes.get(&(owner, shard));
                    assert_eq!(
                        scope.and_then(|scope| scope
                            .records
                            .first_key_value()
                            .map(|(sequence, _)| *sequence)),
                        wanted_floor
                    );
                    assert_eq!(scope.is_some_and(Scope::has_holes), wanted_holes);
                }
            }
        }
        for (owner, shard, sequence, expected, bytes) in slots.into_iter().flatten() {
            index.remove(owner, shard, sequence, expected, bytes);
        }
        assert!(index.scopes.is_empty());
    }

    #[test]
    fn uniform_expectations_stay_inline_and_conflicts_release_their_storage() {
        assert!(std::mem::size_of::<Record>() <= 5 * std::mem::size_of::<usize>());
        let mut scope = Scope::default();
        for _ in 0..500 {
            scope.add(7, 500, 1);
        }
        assert!(!scope.has_holes());
        assert!(scope.records[&7].others.is_none());
        scope.add(7, 0, 1);
        assert!(scope.has_holes());
        scope.remove(7, 0, 1);
        assert!(!scope.has_holes());
        assert!(scope.records[&7].others.is_none());
        scope.add(9, 1, 1);
        assert!(scope.has_holes());
        scope.add(8, 1, 1);
        assert!(!scope.has_holes());
    }
}
