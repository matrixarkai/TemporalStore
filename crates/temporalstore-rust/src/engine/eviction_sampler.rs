// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Bounded victim selection for eviction.
//!
//! # Why this exists
//!
//! The straightforward way to pick eviction victims is to enumerate every bucket, sort by
//! recency and take the coldest `batch_limit`. That is what [`super::TemporalEngine`] does when
//! this sampler is off, and its cost grows with the size of the store rather than with the
//! number of victims wanted: building the candidate list walks every live block in the shard
//! (cloning two strings per block), and the sort is `O(buckets log buckets)`. Eviction runs on a
//! background loop, so a large shard pays that repeatedly to choose a handful of victims.
//!
//! This module bounds the work instead. Each pass scans at most
//! `samples * batch_limit * scan_turns` buckets starting from where the previous pass stopped,
//! and keeps what it saw in a candidate pool that survives across passes. Cold buckets
//! therefore accumulate in the pool over successive passes rather than being rediscovered from
//! scratch each time, and a pass costs the same whether the shard holds a thousand buckets or a
//! million.
//!
//! # What it gives up
//!
//! Sampling sees part of the store, so the victims are the coldest buckets *found*, not
//! provably the coldest that exist. That is the intended trade: eviction only needs victims
//! that are cold enough, and the pool plus the resuming cursor mean a genuinely cold bucket is
//! found within a bounded number of passes.
//!
//! # A pass stops on how many candidates it holds
//!
//! The scan walks ascending routing buckets from the cursor. A pass keeps walking while it has
//! looked at fewer than `samples * batch_limit` buckets OR holds fewer than `batch_limit`
//! candidates, and the ceiling `samples * batch_limit * scan_turns` bounds it either way. Once
//! it stops it ranks what the pool holds by recency, least recently used first. A bucket is a
//! candidate when it is resident and non-empty; being in use is not a reason to skip it, only a
//! reason to rank it later.
//!
//! The ranking is over the candidates found, so a pass over a window that is warm at its head
//! returns the coldest of those, and the pool that survives across passes lets a colder bucket
//! found later displace them.
//!
//! # Staleness
//!
//! Pool entries can be several passes old, so a bucket in the pool may have been touched,
//! emptied, or dropped since it was seen. Every entry is therefore re-validated against current
//! state at selection time and its recency re-read; a stale entry is discarded rather than
//! evicted. Skipping that step would evict buckets that had since become hot.

use std::collections::HashMap;

/// Where the sampler reads bucket state from.
///
/// This is a trait rather than a slice so a caller backed by an ordered map can walk only the
/// scan window. Materializing every bucket to pick a handful of victims would reintroduce the
/// cost this module exists to remove.
pub(super) trait BucketSource {
    /// Total buckets available, used to tell "covered the store" from "ran out of budget".
    fn bucket_count(&self) -> usize;

    /// Visit buckets in ascending order from `cursor`, wrapping, until `budget` are seen or
    /// `visit` returns false.
    fn scan(
        &self,
        cursor: Option<u32>,
        budget: usize,
        visit: &mut dyn FnMut(&BucketSample) -> bool,
    ) -> ScanResult;

    /// Current state of one bucket, for re-validating a pool entry.
    fn lookup(&self, routing_bucket: u32) -> Option<BucketSample>;
}

/// Where a scan stopped.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct ScanResult {
    pub(super) scanned: usize,
    /// Bucket to resume at, or `None` if the whole store was covered.
    pub(super) next_cursor: Option<u32>,
    pub(super) wrapped: bool,
}

/// Slice-backed source, used by tests and by callers holding an ordered vector.
impl BucketSource for &[BucketSample] {
    fn bucket_count(&self) -> usize {
        self.len()
    }

    fn scan(
        &self,
        cursor: Option<u32>,
        budget: usize,
        visit: &mut dyn FnMut(&BucketSample) -> bool,
    ) -> ScanResult {
        if self.is_empty() || budget == 0 {
            return ScanResult::default();
        }
        let start = match cursor {
            Some(cursor) => self
                .iter()
                .position(|sample| sample.routing_bucket >= cursor)
                .unwrap_or(0),
            None => 0,
        };
        let mut scanned = 0usize;
        let mut wrapped = false;
        let mut index = start;
        loop {
            if !visit(&self[index]) {
                scanned += 1;
                index = (index + 1) % self.len();
                break;
            }
            scanned += 1;
            index += 1;
            if index >= self.len() {
                index = 0;
                wrapped = true;
            }
            if scanned >= budget || scanned >= self.len() {
                if scanned >= self.len() {
                    wrapped = true;
                }
                break;
            }
        }
        ScanResult {
            scanned,
            next_cursor: if wrapped && scanned >= self.len() {
                None
            } else {
                Some(self[index].routing_bucket)
            },
            wrapped,
        }
    }

    fn lookup(&self, routing_bucket: u32) -> Option<BucketSample> {
        self.iter()
            .find(|sample| sample.routing_bucket == routing_bucket)
            .copied()
    }
}

/// Tuning for a sampled pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EvictionSamplerConfig {
    /// Buckets to look at per wanted victim. Higher means better victims and more work.
    pub(crate) samples: usize,
    /// Upper bound on candidates carried between passes.
    pub(crate) pool_size: usize,
    /// Multiplier on the per-pass scan budget, bounding how far a pass may walk when most of
    /// what it sees is ineligible.
    pub(crate) scan_turns: usize,
}

/// SIXTEEN SAMPLES PER WANTED VICTIM, A POOL OF SIXTEEN, ONE SCAN TURN. With the shipped batch of
/// ten that is 160 buckets looked at per turn, and the pool keeps the sixteen coldest seen so far
/// between passes. It was 5 and 64: fewer buckets looked at per victim and a pool that kept four
/// times as many candidates, with no measurement behind either number.
impl Default for EvictionSamplerConfig {
    fn default() -> Self {
        Self {
            samples: 16,
            pool_size: 16,
            scan_turns: 1,
        }
    }
}

/// State carried between passes: where to resume, and the candidates seen so far.
#[derive(Debug, Default, Clone)]
pub(super) struct EvictionSamplerState {
    /// Bucket to resume the next scan at. `None` restarts from the beginning.
    pub(super) cursor: Option<u32>,
    /// Candidate buckets and the recency they carried when last observed.
    pub(super) pool: HashMap<u32, u64>,
    /// Wall-clock ms of the previous pass, which is the line between "cold" and "in use".
    ///
    /// A bucket is cold to this sampler when nothing has touched it since the last time victims
    /// were picked. That is a RELATIVE test and it has to be: recency carries no absolute scale,
    /// so the only thing a pass can say about a candidate is whether it has been used since the
    /// last one looked.
    ///
    /// Zero means no pass has run yet. The floor then falls back to "never touched at all",
    /// which is the one reading that is cold without a previous pass to compare against; a first
    /// pass on a shard whose buckets have all been written therefore finds no cold candidate,
    /// walks its whole budget, and ranks what it saw -- the widest window the bound allows, which
    /// is the right answer for the one pass that has no history.
    ///
    /// Ephemeral with the rest of this state: a reload starts the floor at zero again and the
    /// first pass after it pays one full budget.
    pub(super) last_pass_ms: u64,
}

/// What the sampler needs to know about a bucket. Deliberately not the bucket itself, so the
/// selection logic stays testable without building engine state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BucketSample {
    pub(super) routing_bucket: u32,
    /// Holds live objects in memory, so evicting it would actually free something.
    pub(super) eligible: bool,
    /// Wall-clock ms of the last access. Zero means never touched, which is coldest.
    pub(super) last_used_ms: u64,
}

/// Outcome of one pass, including the counters that make the bound observable.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct EvictionSampleOutcome {
    /// Chosen victims, coldest first.
    pub(super) victims: Vec<u32>,
    /// Buckets looked at this pass. This is the number the bound applies to.
    pub(super) scanned: usize,
    /// Candidates held after this pass.
    pub(super) pool_size_after: usize,
    /// Pool entries dropped at selection because they no longer qualified.
    pub(super) stale_dropped: usize,
    /// Candidates held that were NOT used since the previous pass. This is the quantity the scan
    /// keeps walking for, so it is the one that says whether a pass ranked a cold window or
    /// merely the window its cursor happened to land on.
    pub(super) cold_candidates: usize,
    /// The scan reached the end of the bucket space and restarted.
    pub(super) wrapped: bool,
}

/// Select up to `batch_limit` victims, scanning a bounded slice of `ordered_buckets`.
///
/// `ordered_buckets` must be in ascending routing-bucket order, which is how the bucket index
/// stores them; the cursor is a position in that order.
pub(super) fn select_victims<S: BucketSource>(
    state: &mut EvictionSamplerState,
    config: EvictionSamplerConfig,
    batch_limit: usize,
    source: S,
    now_ms: u64,
) -> EvictionSampleOutcome {
    if source.bucket_count() == 0 {
        return EvictionSampleOutcome {
            pool_size_after: state.pool.len(),
            ..EvictionSampleOutcome::default()
        };
    }
    // A zero limit means NO limit, the same thing it means to the exhaustive path, which reads
    // it as "do not truncate" and returns every eligible bucket. This read it as "take none" and
    // returned immediately, so the one value a caller uses to say "everything" produced opposite
    // answers depending on which path was running -- and which path runs is a default.
    //
    // Unlimited here is the whole bucket count: scan them all, keep them all. That makes the two
    // paths agree at the boundary rather than agreeing only in the middle.
    let batch_limit = if batch_limit == 0 {
        source.bucket_count()
    } else {
        batch_limit
    };

    let samples = config.samples.max(1);
    let scan_turns = config.scan_turns.max(1);
    // Enough sampling to make a reasonable choice, and a hard ceiling so a pass cannot walk the
    // whole store when most buckets it meets are ineligible.
    let min_scan = samples.saturating_mul(batch_limit);
    let scan_budget = min_scan.saturating_mul(scan_turns).max(1);

    // THE LINE BETWEEN COLD AND IN USE, and why it is `<` rather than `<=`: a bucket stamped at
    // exactly the previous pass's millisecond was touched no later than that pass, so it is cold.
    // `1` with no previous pass makes the test "never touched at all" -- see `last_pass_ms`.
    let cold_floor = if state.last_pass_ms == 0 {
        1
    } else {
        state.last_pass_ms
    };
    let mut seen = 0usize;
    let pool = &mut state.pool;
    let scan = source.scan(state.cursor, scan_budget, &mut |sample| {
        seen += 1;
        if sample.eligible {
            pool.insert(sample.routing_bucket, sample.last_used_ms);
        }
        // Stop once there has been enough sampling AND the pool holds enough candidates to fill
        // the batch. `scan_budget` is the ceiling either way, so a store of few eligible buckets
        // still ends the pass.
        !(seen >= min_scan && pool.len() >= batch_limit)
    });
    state.cursor = scan.next_cursor;
    state.last_pass_ms = now_ms;

    // Re-validate: a pool entry may be several passes old. Re-read current recency and drop
    // anything that stopped qualifying, so a bucket that turned hot is not evicted on the
    // strength of a stale observation.
    let before = state.pool.len();
    let stale = state
        .pool
        .keys()
        .copied()
        .filter_map(|routing_bucket| match source.lookup(routing_bucket) {
            Some(sample) if sample.eligible => None,
            _ => Some(routing_bucket),
        })
        .collect::<Vec<_>>();
    for routing_bucket in stale {
        state.pool.remove(&routing_bucket);
    }
    let refreshed = state
        .pool
        .keys()
        .copied()
        .filter_map(|routing_bucket| {
            source
                .lookup(routing_bucket)
                .map(|sample| (routing_bucket, sample.last_used_ms))
        })
        .collect::<Vec<_>>();
    for (routing_bucket, last_used) in refreshed {
        state.pool.insert(routing_bucket, last_used);
    }
    let stale_dropped = before - state.pool.len();

    // Coldest first; ties broken on bucket id so the choice is deterministic.
    let mut ranked = state
        .pool
        .iter()
        .map(|(routing_bucket, last_used)| (*last_used, *routing_bucket))
        .collect::<Vec<_>>();
    ranked.sort_unstable();
    let victims = ranked
        .iter()
        .take(batch_limit)
        .map(|(_, routing_bucket)| *routing_bucket)
        .collect::<Vec<_>>();

    // Keep the pool bounded, discarding the warmest entries -- they are the least likely to be
    // wanted, and dropping them leaves room for colder ones found later.
    if state.pool.len() > config.pool_size {
        let excess = state.pool.len() - config.pool_size;
        for (_, routing_bucket) in ranked.iter().rev().take(excess) {
            state.pool.remove(routing_bucket);
        }
    }

    EvictionSampleOutcome {
        victims,
        scanned: scan.scanned,
        pool_size_after: state.pool.len(),
        stale_dropped,
        // Re-read from the pool AFTER re-validation and the trim, so it describes what the
        // selection actually ranked rather than what the scan happened to meet.
        cold_candidates: state
            .pool
            .values()
            .filter(|last_used| **last_used < cold_floor)
            .count(),
        wrapped: scan.wrapped,
    }
}

#[cfg(test)]
mod tests {
    /// A zero batch limit means "no limit" here, because it means that to the path this one
    /// replaced.
    ///
    /// The exhaustive path reads a zero as "do not truncate" and hands back every eligible
    /// bucket. This one used to read the same zero as "take none" and return before scanning.
    /// One value, two opposite answers, and which one a caller got depended on a default it
    /// never set -- which is exactly how a caller asking for everything got nothing.
    #[test]
    fn a_zero_batch_limit_takes_everything_rather_than_nothing() {
        use super::*;

        struct AllEligible(usize);
        impl BucketSource for AllEligible {
            fn bucket_count(&self) -> usize {
                self.0
            }
            fn scan(
                &self,
                _cursor: Option<u32>,
                budget: usize,
                visit: &mut dyn FnMut(&BucketSample) -> bool,
            ) -> ScanResult {
                let mut scanned = 0usize;
                for routing_bucket in 0..self.0 as u32 {
                    if scanned >= budget {
                        break;
                    }
                    scanned += 1;
                    let sample = BucketSample {
                        routing_bucket,
                        eligible: true,
                        last_used_ms: routing_bucket as u64,
                    };
                    if !visit(&sample) {
                        break;
                    }
                }
                ScanResult {
                    scanned,
                    next_cursor: None,
                    wrapped: true,
                }
            }
            fn lookup(&self, routing_bucket: u32) -> Option<BucketSample> {
                (routing_bucket < self.0 as u32).then(|| BucketSample {
                    routing_bucket,
                    eligible: true,
                    last_used_ms: routing_bucket as u64,
                })
            }
        }

        let config = EvictionSamplerConfig::default();
        let mut state = EvictionSamplerState::default();
        let unlimited = select_victims(&mut state, config, 0, AllEligible(6), 0);
        assert_eq!(
            unlimited.victims.len(),
            6,
            "a zero limit must take every eligible bucket, not none"
        );

        // And a real limit still limits, or the fix would just have removed the bound.
        let mut state = EvictionSamplerState::default();
        let limited = select_victims(&mut state, config, 2, AllEligible(6), 0);
        assert_eq!(limited.victims.len(), 2, "a stated limit must still be a limit");
    }

    use super::*;

    fn buckets(count: u32) -> Vec<BucketSample> {
        (0..count)
            .map(|routing_bucket| BucketSample {
                routing_bucket,
                eligible: true,
                // Higher bucket id = more recently used, so bucket 0 is always coldest.
                last_used_ms: u64::from(routing_bucket) + 1,
            })
            .collect()
    }

    /// A PASS STOPS ONCE IT HAS LOOKED AT ENOUGH BUCKETS AND HOLDS A FULL BATCH, WHATEVER THEIR
    /// RECENCY, AND RANKS THEM LEAST RECENTLY USED FIRST.
    ///
    /// The fixture puts the recently used buckets at the head of the scan order, where the cursor
    /// starts. The pass does not walk past them looking for colder ones: it stops at the minimum
    /// scan, and the victims are the least recently used of the window it saw.
    #[test]
    fn a_pass_stops_at_its_minimum_scan_with_a_full_batch_whatever_the_recency() {
        let config = EvictionSamplerConfig {
            samples: 5,
            pool_size: 1_000,
            scan_turns: 4,
        };
        const BATCH: usize = 4;
        let min_scan = config.samples * BATCH;
        let ceiling = min_scan * config.scan_turns;
        let band = min_scan + 4;
        // Recent buckets at the head, colder ones past the minimum scan.
        let in_use_then_cold: Vec<BucketSample> = (0..200u32)
            .map(|routing_bucket| BucketSample {
                routing_bucket,
                eligible: true,
                last_used_ms: if (routing_bucket as usize) < band {
                    10 + u64::from(routing_bucket)
                } else {
                    1
                },
            })
            .collect();
        let mut state = EvictionSamplerState::default();
        let outcome = select_victims(&mut state, config, BATCH, in_use_then_cold.as_slice(), 6);
        assert_eq!(
            outcome.scanned, min_scan,
            "the pass scanned {} buckets; it holds a full batch at {min_scan}",
            outcome.scanned
        );
        assert_eq!(outcome.victims, vec![0, 1, 2, 3], "least recently used of the window first");

        // Every bucket the same age: still the minimum scan, and a full batch.
        let all_in_use: Vec<BucketSample> = (0..200u32)
            .map(|routing_bucket| BucketSample {
                routing_bucket,
                eligible: true,
                last_used_ms: 10,
            })
            .collect();
        let mut state = EvictionSamplerState::default();
        let everywhere = select_victims(&mut state, config, BATCH, all_in_use.as_slice(), 6);
        assert_eq!(everywhere.scanned, min_scan);
        assert_eq!(everywhere.victims.len(), BATCH);

        // Few eligible buckets: the pass keeps walking for candidates up to the ceiling.
        let sparse: Vec<BucketSample> = (0..200u32)
            .map(|routing_bucket| BucketSample {
                routing_bucket,
                eligible: routing_bucket % 10 == 9,
                last_used_ms: 10,
            })
            .collect();
        let mut state = EvictionSamplerState::default();
        let thin = select_victims(&mut state, config, BATCH, sparse.as_slice(), 6);
        assert!(min_scan < 40 && 40 <= ceiling);
        assert_eq!(thin.scanned, 40, "the pass walks on until it holds a full batch");
        assert_eq!(thin.victims.len(), BATCH);
    }

    /// The pass records the clock it was given, so the NEXT pass has a reference point.
    ///
    /// The cold count it is read against is reported in the outcome; no stop rule depends on it.
    #[test]
    fn a_pass_stamps_its_clock_so_the_next_one_has_a_floor() {
        let mut state = EvictionSamplerState::default();
        assert_eq!(state.last_pass_ms, 0, "a fresh sampler has no previous pass");
        select_victims(
            &mut state,
            EvictionSamplerConfig::default(),
            2,
            buckets(20).as_slice(),
            4_242,
        );
        assert_eq!(
            state.last_pass_ms, 4_242,
            "the pass did not record its clock, so the next pass cannot tell a bucket used since \
             then from one nothing has touched in hours"
        );
    }

    #[test]
    fn a_pass_scans_a_bounded_slice_not_the_whole_store() {
        // The point of the sampler: cost tracks batch_limit, not store size.
        let config = EvictionSamplerConfig {
            samples: 5,
            pool_size: 64,
            scan_turns: 4,
        };
        let small = buckets(100);
        let large = buckets(100_000);

        let mut state = EvictionSamplerState::default();
        let small_outcome = select_victims(&mut state, config, 4, small.as_slice(), 0);
        let mut state = EvictionSamplerState::default();
        let large_outcome = select_victims(&mut state, config, 4, large.as_slice(), 0);

        assert_eq!(
            small_outcome.scanned, large_outcome.scanned,
            "a 1000x larger store must not cost more to sample"
        );
        assert!(
            large_outcome.scanned <= config.samples * 4 * config.scan_turns,
            "scan must stay inside the budget"
        );
        assert_eq!(large_outcome.victims.len(), 4);
    }

    #[test]
    fn victims_are_the_coldest_candidates_seen_coldest_first() {
        let mut state = EvictionSamplerState::default();
        let outcome = select_victims(&mut state, EvictionSamplerConfig::default(), 3, buckets(50).as_slice(), 0);
        assert_eq!(outcome.victims, vec![0, 1, 2]);
    }

    #[test]
    fn the_cursor_resumes_so_successive_passes_cover_new_ground() {
        // A cursor that did not advance would resample the same head of the store forever, and
        // buckets past the first scan window would never be considered.
        let config = EvictionSamplerConfig {
            samples: 2,
            pool_size: 8,
            scan_turns: 1,
        };
        let all = buckets(100);
        let mut state = EvictionSamplerState::default();

        let first = select_victims(&mut state, config, 2, all.as_slice(), 0);
        let after_first = state.cursor;
        assert!(after_first.is_some(), "cursor must advance, not reset");
        assert!(after_first.unwrap() > 0);

        let second = select_victims(&mut state, config, 2, all.as_slice(), 0);
        assert_ne!(
            state.cursor, after_first,
            "the second pass must start where the first stopped"
        );
        assert_eq!(first.scanned, second.scanned);
    }

    #[test]
    fn the_cursor_wraps_and_restarts_once_the_store_is_covered() {
        let config = EvictionSamplerConfig {
            samples: 5,
            pool_size: 64,
            scan_turns: 4,
        };
        // 4 buckets, budget 5*2*4 = 40, so one pass covers everything and wraps.
        let mut state = EvictionSamplerState::default();
        let outcome = select_victims(&mut state, config, 2, buckets(4).as_slice(), 0);
        assert!(outcome.wrapped);
        assert_eq!(state.cursor, None, "a covered store restarts from the top");
    }

    #[test]
    fn candidates_survive_across_passes() {
        // The pool is what lets a small scan window still accumulate cold buckets.
        let config = EvictionSamplerConfig {
            samples: 1,
            pool_size: 64,
            scan_turns: 1,
        };
        let all = buckets(200);
        let mut state = EvictionSamplerState::default();

        let first = select_victims(&mut state, config, 2, all.as_slice(), 0);
        let second = select_victims(&mut state, config, 2, all.as_slice(), 0);
        assert!(
            second.pool_size_after > first.pool_size_after,
            "the second pass must build on the first, not start over"
        );
    }

    #[test]
    fn a_pool_entry_that_stopped_qualifying_is_dropped_not_evicted() {
        // Pool entries can be several passes old. Evicting on a stale observation would throw
        // out a bucket that had since been touched or emptied.
        let config = EvictionSamplerConfig::default();
        let mut all = buckets(20);
        let mut state = EvictionSamplerState::default();
        let first = select_victims(&mut state, config, 3, all.as_slice(), 0);
        assert_eq!(first.victims, vec![0, 1, 2]);

        // Bucket 0 is emptied and bucket 1 becomes the most recently used.
        all[0].eligible = false;
        all[1].last_used_ms = u64::MAX;

        let second = select_victims(&mut state, config, 3, all.as_slice(), 0);
        assert!(second.stale_dropped >= 1, "the emptied bucket must be dropped");
        assert!(
            !second.victims.contains(&0),
            "an ineligible bucket must not be evicted"
        );
        assert!(
            !second.victims.contains(&1),
            "a bucket that turned hot must not be evicted on a stale reading"
        );
    }

    /// THE SHIPPED SAMPLER: sixteen samples per wanted victim, a pool of sixteen, one scan turn, so
    /// a pass at the shipped batch of ten looks at 160 buckets.
    #[test]
    fn the_shipped_sampler_takes_sixteen_samples_into_a_pool_of_sixteen() {
        let shipped = EvictionSamplerConfig::default();
        assert_eq!(
            (shipped.samples, shipped.pool_size, shipped.scan_turns),
            (16, 16, 1),
            "the shipped sampler moved"
        );
        let batch = crate::engine::reports::DEFAULT_EVICTION_BATCH_LIMIT;
        assert_eq!(batch, 10, "the shipped eviction batch moved");
        assert_eq!(
            shipped.samples * batch * shipped.scan_turns,
            160,
            "a shipped pass no longer looks at 160 buckets"
        );
    }

    /// THE ENGINE'S SHIPPED SAMPLER, ON A REAL PASS: 16 samples, a pool of 16, one scan turn. A pass
    /// over a store of in-use buckets (none cold, so it cannot stop early) scans exactly
    /// samples x batch x scan_turns = 160 buckets at the shipped batch of 10, however large the store is.
    #[test]
    fn a_shipped_pass_over_a_store_of_in_use_buckets_scans_exactly_160() {
        let shipped = crate::engine::evict_sampler_config();
        assert_eq!(
            (shipped.samples, shipped.pool_size, shipped.scan_turns),
            (16, 16, 1),
            "the engine's shipped sampler moved"
        );
        let batch = crate::engine::reports::DEFAULT_EVICTION_BATCH_LIMIT;
        assert_eq!(batch, 10, "the shipped eviction batch moved");
        let expected = shipped.samples * batch * shipped.scan_turns;
        assert_eq!(expected, 160);
        for count in [1_000u32, 5_000] {
            // Every bucket was used since the previous pass (stamp 5), so none is cold.
            let all_in_use: Vec<BucketSample> = (0..count)
                .map(|routing_bucket| BucketSample { routing_bucket, eligible: true, last_used_ms: 10 })
                .collect();
            let mut state = EvictionSamplerState { last_pass_ms: 5, ..EvictionSamplerState::default() };
            let outcome = select_victims(&mut state, shipped, batch, all_in_use.as_slice(), 6);
            assert_eq!(outcome.scanned, expected, "a pass over {count} in-use buckets scanned {}", outcome.scanned);
        }
    }

    #[test]
    fn the_pool_stays_bounded_and_keeps_the_coldest() {
        let config = EvictionSamplerConfig {
            samples: 50,
            pool_size: 10,
            scan_turns: 10,
        };
        let all = buckets(500);
        let mut state = EvictionSamplerState::default();
        for _ in 0..5 {
            select_victims(&mut state, config, 2, all.as_slice(), 0);
        }
        assert!(
            state.pool.len() <= config.pool_size,
            "pool grew past its bound: {}",
            state.pool.len()
        );
        assert!(
            state.pool.contains_key(&0),
            "trimming must discard the warmest, keeping the coldest candidate"
        );
    }

    #[test]
    fn ineligible_buckets_are_never_selected() {
        let mut all = buckets(30);
        for sample in all.iter_mut().take(5) {
            sample.eligible = false;
        }
        let mut state = EvictionSamplerState::default();
        let outcome = select_victims(&mut state, EvictionSamplerConfig::default(), 3, all.as_slice(), 0);
        assert_eq!(outcome.victims, vec![5, 6, 7]);
    }

    /// An empty store yields no victims, whatever the limit.
    ///
    /// This used to assert a second thing: that a ZERO limit also yields nothing. It no longer
    /// does, and the change is deliberate. The exhaustive path this sampler replaced reads a
    /// zero as "do not truncate" and returns every eligible bucket, and so does every other
    /// bound in this engine -- the dump round, the index-GC round, the dump interval, the
    /// sweep threshold. The sampler was the one place where zero meant the opposite, and the
    /// caller that asked for everything got nothing.
    ///
    /// `a_zero_batch_limit_takes_everything_rather_than_nothing` now owns that half.
    #[test]
    fn an_empty_store_selects_nothing() {
        let mut state = EvictionSamplerState::default();
        let empty: Vec<BucketSample> = Vec::new();
        assert!(select_victims(&mut state, EvictionSamplerConfig::default(), 3, empty.as_slice(), 0)
            .victims
            .is_empty());
        // Zero limit, still nothing -- because there is nothing, not because the limit is zero.
        assert!(select_victims(&mut state, EvictionSamplerConfig::default(), 0, empty.as_slice(), 0)
            .victims
            .is_empty());
    }
}
