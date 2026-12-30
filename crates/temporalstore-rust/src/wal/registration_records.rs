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

#[derive(Debug, Default)]
struct Scope {
    records: BTreeMap<u64, Record>,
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
        record.bytes = record.bytes.saturating_add(bytes);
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
        record.bytes = record.bytes.saturating_sub(bytes);
        self.incomplete += usize::from(record.incomplete());
        if record.live == 0 {
            self.records.remove(&sequence);
        }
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
        let retention = coordinator
            .read_retention
            .lock()
            .expect("registration records lock poisoned");
        for ((_, scope_shard), scope) in &retention.registrations.scopes {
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
                for (_, record) in scope.records.range(*first..=end) {
                    count.0 += record.live as u64;
                    count.1 = count.1.saturating_add(record.bytes);
                }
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
