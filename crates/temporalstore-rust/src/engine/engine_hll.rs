// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Bounded approximate distinct count via a dense HyperLogLog sketch.
//!
//! Control State distinct/CHANGE counts are otherwise exact `BTreeSet` unions, whose memory
//! grows with cardinality — unbounded for high-cardinality long-window distincts. This sketch
//! gives a fixed-memory (2^P registers) approximate count, mergeable register-wise, so it can
//! back a bounded distinct mode (exact until a threshold, then sketch — the DC→LDC shape).
//!
//! Fixed, version-stable hashing (FNV-1a + splitmix64 finalizer) so a persisted sketch stays
//! valid across builds. P=12 (4096 registers, ~1.6% standard error), matching the CPC lgK.
//! Everything here is only reachable behind a config gate; the exact path is unchanged by default.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::state::ShardState;

/// ONE DISTINCT-COUNT BUCKET, IN WHICHEVER REPRESENTATION IT CURRENTLY HOLDS.
///
/// # WHY THIS IS ONE TYPE AND NOT TWO MAPS
///
/// This was `control_state_changes: HashMap<String, BTreeMap<u64, BTreeSet<Vec<u8>>>>` beside
/// `control_state_change_sketch: HashMap<String, BTreeMap<u64, Hll>>` -- two maps keyed
/// identically, holding the two representations of the same thing. [`record_change`] kept them
/// MUTUALLY EXCLUSIVE per `(key, bucket)` by removing the bucket from the first as it inserted
/// into the second, so they were already one logical map; the exclusivity was maintained by a
/// remove/insert pair rather than by the type, and a bucket in both was representable.
///
/// It is not representable now. That is the whole of what this change buys, and it is worth being
/// precise about what it does NOT buy.
///
/// # IT IS NOT A BUG FIX, AND NOBODY SHOULD LATER DECIDE THAT IT WAS
///
/// A bucket sitting in BOTH maps would still have produced the right answer. [`count_changes`]
/// folds the exact values into an HLL and merges the sketches into the same HLL, and both an
/// `Hll` and a `BTreeSet` absorb a duplicate -- so the overlap state was wasteful and
/// unrepresentable-in-principle, not wrong. The merge removes a map and makes an invariant
/// unbreakable. It repairs nothing, and a future reader should not invent a defect to explain it.
///
/// # IT ALSO COSTS FEWER LOOKUPS, WHICH IS A CONSEQUENCE AND NOT THE REASON
///
/// The old `record_change` hashed the key up to three times on the conversion path -- a `get_mut`
/// on the sketch map, an `entry` on the exact map, a `get_mut` back on the exact map, an `entry`
/// on the sketch map. One `entry` reaches the bucket now and the conversion is a variant swap in
/// place.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub(crate) enum DistinctBucket {
    /// Every distinct value, while the bucket is small enough to keep them.
    Exact(BTreeSet<Vec<u8>>),
    /// A fixed-size sketch, once the exact set passed [`DISTINCT_SKETCH_THRESHOLD`] with the
    /// `control_distinct_sketch` gate on. The exact values are gone: this is the conversion, not
    /// a cache beside them.
    Sketch(Hll),
}

impl Default for DistinctBucket {
    fn default() -> Self {
        DistinctBucket::Exact(BTreeSet::new())
    }
}

impl DistinctBucket {
    /// How many distinct values this bucket stands for: exact when it is exact, estimated when it
    /// is sketched. For reporting, never for a decision -- a caller that needs the values
    /// themselves has to match on the variant, which is the point of the variant.
    pub(crate) fn distinct_hint(&self) -> u64 {
        match self {
            DistinctBucket::Exact(set) => set.len() as u64,
            DistinctBucket::Sketch(sketch) => sketch.estimate(),
        }
    }
}

/// A bucket's exact distinct set is converted to a fixed-size HLL once it exceeds this many
/// distinct values, mirroring the control_state DC→LDC upgrade threshold.
pub(crate) const DISTINCT_SKETCH_THRESHOLD: usize = 4096;

/// A key pinned against the sketch conversion (`dont_upgrade`) still has a ceiling: past this
/// many stored exact members, a write simply stops admitting new ones rather than erroring or
/// folding into a sketch. Matches the hard-cap convention the other feature-series limits in
/// this engine already use (refuse/stop at 100,000), not the much larger limit an unrelated
/// store happens to use for its own permanently-exact mode -- this is a new bound, not a copy.
pub(crate) const DISTINCT_DONT_UPGRADE_CAP: usize = 100_000;

const P: u32 = 12;
const M: usize = 1 << P; // 4096 registers

/// Version-stable 64-bit hash: FNV-1a over the bytes, then a splitmix64 finalizer for avalanche.
fn hash64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325; // FNV offset basis
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3); // FNV prime
    }
    // splitmix64 finalizer
    let mut z = h.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Dense HyperLogLog. `registers[i]` holds the max observed rank (leftmost-1 position) for the
/// hashes that landed in register `i`.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub(crate) struct Hll {
    registers: Vec<u8>,
}

impl Default for Hll {
    fn default() -> Self {
        Self::new()
    }
}

impl Hll {
    pub(crate) fn new() -> Self {
        Self {
            registers: vec![0u8; M],
        }
    }

    /// The registers, for the one encoder that stores a sketch as bytes.
    pub(crate) fn registers(&self) -> &[u8] {
        &self.registers
    }

    /// A sketch from stored registers, refused unless there are exactly as many as this build uses:
    /// a sketch of another width is not this sketch and merging it would answer wrongly.
    pub(crate) fn from_registers(registers: Vec<u8>) -> Option<Self> {
        (registers.len() == M).then_some(Self { registers })
    }

    /// Add one element (its raw bytes) to the sketch.
    pub(crate) fn add(&mut self, bytes: &[u8]) {
        let hash = hash64(bytes);
        let index = (hash >> (64 - P)) as usize; // top P bits pick the register
        // Rank = position of the leftmost 1-bit in the remaining (64-P) bits, +1. The guard bit
        // (1 << (P-1)) bounds the rank to <= 64-P+1 when the remainder is all zeros.
        let rank = (((hash << P) | (1u64 << (P - 1))).leading_zeros() as u8) + 1;
        if rank > self.registers[index] {
            self.registers[index] = rank;
        }
    }

    /// Merge another sketch into this one (register-wise max). Both must share P (they do).
    pub(crate) fn merge(&mut self, other: &Hll) {
        for (a, b) in self.registers.iter_mut().zip(other.registers.iter()) {
            if *b > *a {
                *a = *b;
            }
        }
    }

    /// Estimated distinct cardinality.
    pub(crate) fn estimate(&self) -> u64 {
        let m = M as f64;
        // alpha_m bias constant for m >= 128.
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let sum: f64 = self
            .registers
            .iter()
            .map(|&r| 2f64.powi(-(r as i32)))
            .sum();
        let raw = alpha * m * m / sum;
        // Small-range correction via linear counting when many registers are still zero.
        if raw <= 2.5 * m {
            let zeros = self.registers.iter().filter(|&&r| r == 0).count();
            if zeros != 0 {
                return (m * (m / zeros as f64).ln()).round() as u64;
            }
        }
        // 64-bit hashes make the large-range (2^32) correction unnecessary.
        raw.round() as u64
    }
}

/// Record a CHANGE value for `(key, bucket_ms)`. If the bucket is already sketched, the value
/// goes straight into its HLL. Otherwise it goes into the exact set, and — when the gate is on —
/// a set that grows past `DISTINCT_SKETCH_THRESHOLD` is folded into a new HLL and the exact set
/// is dropped, bounding memory while keeping small buckets exact. Read via `count_changes`.
/// Convert every still-exact bucket of one key to a sketch.
///
/// The whole key moves, not the bucket that happened to tip it over, because the bound being
/// enforced is on the key: leaving the other buckets exact would leave the memory the bound exists
/// to cap still allocated.
fn sketch_whole_key(series: &mut BTreeMap<u64, DistinctBucket>) {
    for bucket in series.values_mut() {
        if let DistinctBucket::Exact(set) = bucket {
            let mut sketch = Hll::new();
            for value in set.iter() {
                sketch.add(value);
            }
            *bucket = DistinctBucket::Sketch(sketch);
        }
    }
}

/// Exact members held across all of a key's buckets. A sketched bucket holds none -- it is a
/// fixed-size register array, which is the point of having converted it.
fn exact_members(series: &BTreeMap<u64, DistinctBucket>) -> usize {
    series
        .values()
        .map(|bucket| match bucket {
            DistinctBucket::Exact(set) => set.len(),
            DistinctBucket::Sketch(_) => 0,
        })
        .sum()
}

pub(crate) fn record_change(shard: &mut ShardState, key: &str, bucket_ms: u64, value: Vec<u8>) {
    // A key pinned by `dont_upgrade` never converts, whatever the gate says, and is capped
    // instead: see `DISTINCT_DONT_UPGRADE_CAP`.
    let pinned = shard.control_state_distinct_dont_upgrade.get(key).copied().unwrap_or(false);
    let enabled = shard.control_distinct_sketch && !pinned;
    // MINTS HERE AND IS ADOPTED AFTER, which is the order every other holder uses. The block
    // this write belongs to is not filed yet at this point, so there is no handle to borrow --
    // `adopt_object_key_allocations` runs once the bucket index holds one and re-keys this map
    // onto it. Asking for the handle here is what went 0 for 40,040 the first time a sharing
    // mechanism was wired before its source existed. A key that is ALREADY here is reached through
    // a borrow: only a new one mints.
    let series = super::product_model::slot_for_write(&mut shard.control_state_changes, key);
    // A pinned key that is already at its cap simply does not admit the new member. The call
    // still succeeds -- there is no error path here, only a write that landed on nothing.
    if pinned && exact_members(series) >= DISTINCT_DONT_UPGRADE_CAP {
        return;
    }
    // Asked BEFORE the entry is taken, because `or_default()` cannot be asked afterwards whether
    // it created anything. A key's member total only grows structurally when a bucket appears, and
    // that is exactly the growth the per-bucket threshold below cannot see.
    let bucket_is_new = !series.contains_key(&bucket_ms);
    let bucket = series.entry(bucket_ms).or_default();
    match bucket {
        // Already sketched: the value joins the sketch and the exact members are long gone.
        DistinctBucket::Sketch(sketch) => sketch.add(&value),
        DistinctBucket::Exact(set) => {
            set.insert(value);
            if enabled && set.len() > DISTINCT_SKETCH_THRESHOLD {
                // THE CONVERSION IS A VARIANT SWAP IN PLACE. It used to be a `remove` from one map
                // and an `insert` into another, which is what made a bucket in both representable
                // at all. There is no window here and no second map to be inconsistent with.
                let mut sketch = Hll::new();
                for v in set.iter() {
                    sketch.add(v);
                }
                *bucket = DistinctBucket::Sketch(sketch);
            }
        }
    }

    // THE THRESHOLD IS THE KEY'S, NOT ONE BUCKET'S.
    //
    // The arm above compares one bucket's set against the threshold, which bounds a key that keeps
    // its members in a FEW buckets and does nothing at all for one that spreads them over MANY. A
    // key with a thousand buckets holding fifty members each is fifty thousand exact members and
    // not one bucket near the limit, so nothing ever converted and the memory grew without a
    // ceiling. The model this follows measures its promotion against the whole key's member total
    // and promotes the key, which is the shape here.
    //
    // CHECKED ON A NEW BUCKET, which is what makes it affordable. The total is a walk of the key's
    // buckets, so doing it per write would charge every write for the key's width; doing it when a
    // bucket is created charges it once per bucket instead, and a bucket appearing is the only way
    // this total grows that the per-bucket arm cannot already see. The model this follows amortises
    // the same check a different way -- once every hundred writes -- for the same reason.
    if enabled && bucket_is_new && exact_members(series) > DISTINCT_SKETCH_THRESHOLD {
        sketch_whole_key(series);
    }
}

/// One stretch of the distinct series to read: a precision code, and an inclusive window of
/// bucket starts within it.
type ChangeSpan = (u64, u64, u64);

/// Distinct count over `[start_ms, end_ms]` at EVERY precision.
///
/// This is the answer for a caller that cannot name a precision, which is every caller that
/// existed before a bucket carried one. Reading the series with a bare instant range would find
/// only the untagged buckets, so every member written at a named precision would go missing.
pub(crate) fn count_changes(shard: &ShardState, key: &str, start_ms: u64, end_ms: u64) -> i64 {
    let spans: Vec<ChangeSpan> = super::product_model::CONTROL_STATE_PRECISION_CODES
        .iter()
        .map(|code| (*code, start_ms, end_ms))
        .collect();
    count_changes_spans(shard, key, &spans)
}

/// Distinct count over `[start_ms, end_ms]` for a caller that NAMES a precision, covered with the
/// coarse level the write stored alongside it.
///
/// # WHY THIS IS NOT THE SAME READ WITH A FILTER
///
/// A distinct count is not a sum, so a wide window cannot be assembled by adding its fine buckets
/// -- every one of them has to be MERGED, because a member in two of them is one member. At minute
/// precision a day is 1,440 merges and a week is 10,080.
///
/// The write stores each member at its own precision and at one coarser level, so the merge can be
/// done at the coarse level instead: the aligned interior of the window is covered by coarse
/// buckets, and only the ragged edges are read at the named precision. A week becomes 7 day-level
/// reads plus at most two partial days.
///
/// Combining the levels cannot double-count, because set union is idempotent -- a member held in
/// both its minute bucket and its hour bucket is still one member in each.
pub(crate) fn count_changes_at_precision(
    shard: &ShardState,
    key: &str,
    precision_ms: u64,
    start_ms: u64,
    end_ms: u64,
) -> i64 {
    if start_ms > end_ms {
        return 0;
    }
    let levels = super::product_model::control_state_precision_levels(precision_ms);
    let Some(fine_ms) = levels.first().copied() else {
        // Not a precision the format defines, so it has no ladder and no code of its own: answer
        // it the way a caller naming no precision is answered.
        return count_changes(shard, key, start_ms, end_ms);
    };
    let code_of = |precision_ms: u64| {
        super::product_model::control_state_precision_code(precision_ms).unwrap_or(0)
    };
    let fine_code = code_of(fine_ms);

    let mut spans: Vec<ChangeSpan> = Vec::with_capacity(3);
    match levels.get(1).copied() {
        // The coarsest precision has no coarser partner, so there is nothing to cover it with.
        None => spans.push((fine_code, start_ms, end_ms)),
        Some(coarse_ms) => {
            let end_exclusive = end_ms.saturating_add(1);
            // The span of whole coarse buckets that lies ENTIRELY inside the window. A coarse
            // bucket holds its whole span, so a partially covered one would contribute members
            // from outside the window.
            // ON THE LOCAL CLOCK the coarse buckets were cut on, so an interior bucket is one the
            // write actually filed. The offset is the window start's: across a daylight-saving
            // change inside the window the coarse keys on the far side sit an hour off it, and set
            // union keeps a member found at both levels one member.
            let offset_ms = super::product_model::local_utc_offset_s((start_ms / 1_000) as i64) * 1_000;
            let interior_lo = local_align_up(start_ms, coarse_ms, offset_ms);
            let interior_hi = local_align_down(end_exclusive, coarse_ms, offset_ms);
            if interior_lo < interior_hi {
                spans.push((code_of(coarse_ms), interior_lo, interior_hi - 1));
                if start_ms < interior_lo {
                    spans.push((fine_code, start_ms, interior_lo - 1));
                }
                if interior_hi <= end_ms {
                    spans.push((fine_code, interior_hi, end_ms));
                }
            } else {
                // Narrower than one coarse bucket: the named precision is the only level that can
                // answer it without reaching outside the window.
                spans.push((fine_code, start_ms, end_ms));
            }
        }
    }
    count_changes_spans(shard, key, &spans)
}

/// The last bucket start at or before `t` on a clock `offset_ms` from UTC.
fn local_align_down(t: u64, width: u64, offset_ms: i64) -> u64 {
    let local = t as i128 + offset_ms as i128;
    let width = width as i128;
    (local - local.rem_euclid(width) - offset_ms as i128).max(0) as u64
}

/// The first bucket start at or after `t` on a clock `offset_ms` from UTC.
fn local_align_up(t: u64, width: u64, offset_ms: i64) -> u64 {
    let down = local_align_down(t, width, offset_ms);
    if down >= t {
        down
    } else {
        down.saturating_add(width)
    }
}

fn count_changes_spans(shard: &ShardState, key: &str, spans: &[ChangeSpan]) -> i64 {
    let Some(series) = shard.control_state_changes.get(key) else {
        return 0;
    };
    let buckets = || {
        spans.iter().flat_map(|(code, lo, hi)| {
            series.range(super::product_model::control_state_precision_bounds(
                *code, *lo, *hi,
            ))
        })
    };
    // EXACT WHENEVER THE WHOLE WINDOW IS EXACT, which is the behaviour this had when the two
    // representations lived in two maps: one sketched bucket anywhere in the range makes the whole
    // answer an estimate, because an HLL cannot be unmerged back into members.
    let any_sketch = buckets().any(|(_, bucket)| matches!(bucket, DistinctBucket::Sketch(_)));
    if !any_sketch {
        // THE UNION HOLDS BORROWS. Cloning every member of every bucket into a fresh set to
        // count them allocated one `Vec` per member per read; the members are already in the
        // buckets and are only compared. One bucket in the window is its own length and builds
        // nothing, which is the common read.
        let mut sets = buckets().filter_map(|(_, bucket)| match bucket {
            DistinctBucket::Exact(values) => Some(values),
            DistinctBucket::Sketch(_) => None,
        });
        let Some(first) = sets.next() else {
            return 0;
        };
        let Some(second) = sets.next() else {
            return first.len() as i64;
        };
        // SIZED ONCE FOR EVERY MEMBER THE WINDOW HOLDS, and a hash set rather than an ordered one:
        // only membership is asked of it. An ordered set allocated a node for every few members
        // and paid a comparison chain per insert (about 225 ns a member at ten thousand), where
        // the table below is one allocation and one hash per member.
        let capacity: usize = buckets()
            .map(|(_, bucket)| match bucket {
                DistinctBucket::Exact(values) => values.len(),
                DistinctBucket::Sketch(_) => 0,
            })
            .sum();
        let mut unique: std::collections::HashSet<&[u8], ahash::RandomState> =
            std::collections::HashSet::with_capacity_and_hasher(capacity, ahash::RandomState::new());
        for values in [first, second].into_iter().chain(sets) {
            unique.extend(values.iter().map(Vec::as_slice));
        }
        return unique.len() as i64;
    }
    let mut merged = Hll::new();
    for (_, bucket) in buckets() {
        match bucket {
            DistinctBucket::Exact(values) => {
                for v in values {
                    merged.add(v);
                }
            }
            DistinctBucket::Sketch(sketch) => merged.merge(sketch),
        }
    }
    merged.estimate() as i64
}

/// Distinct count AND members over `[start_ms, end_ms]` at every precision, for a `with_detail`
/// query. The count is always answered; the members come back only when `detail_available` is
/// true -- a sketch anywhere in the window has already folded its members away, and an HLL
/// cannot be unmerged back into them.
pub(crate) fn detail_changes(
    shard: &ShardState,
    key: &str,
    start_ms: u64,
    end_ms: u64,
) -> (i64, bool, Vec<Vec<u8>>) {
    let spans: Vec<ChangeSpan> = super::product_model::CONTROL_STATE_PRECISION_CODES
        .iter()
        .map(|code| (*code, start_ms, end_ms))
        .collect();
    detail_changes_spans(shard, key, &spans)
}

/// Distinct count AND members over `[start_ms, end_ms]` for a caller that NAMES a precision, with
/// the same coarse-level coverage `count_changes_at_precision` uses, so a `with_detail` query
/// named at a precision reads exactly the buckets its count-only counterpart does.
pub(crate) fn detail_changes_at_precision(
    shard: &ShardState,
    key: &str,
    precision_ms: u64,
    start_ms: u64,
    end_ms: u64,
) -> (i64, bool, Vec<Vec<u8>>) {
    if start_ms > end_ms {
        return (0, true, Vec::new());
    }
    let levels = super::product_model::control_state_precision_levels(precision_ms);
    let Some(fine_ms) = levels.first().copied() else {
        return detail_changes(shard, key, start_ms, end_ms);
    };
    let code_of = |precision_ms: u64| {
        super::product_model::control_state_precision_code(precision_ms).unwrap_or(0)
    };
    let fine_code = code_of(fine_ms);

    let mut spans: Vec<ChangeSpan> = Vec::with_capacity(3);
    match levels.get(1).copied() {
        None => spans.push((fine_code, start_ms, end_ms)),
        Some(coarse_ms) => {
            let end_exclusive = end_ms.saturating_add(1);
            let offset_ms = super::product_model::local_utc_offset_s((start_ms / 1_000) as i64) * 1_000;
            let interior_lo = local_align_up(start_ms, coarse_ms, offset_ms);
            let interior_hi = local_align_down(end_exclusive, coarse_ms, offset_ms);
            if interior_lo < interior_hi {
                spans.push((code_of(coarse_ms), interior_lo, interior_hi - 1));
                if start_ms < interior_lo {
                    spans.push((fine_code, start_ms, interior_lo - 1));
                }
                if interior_hi <= end_ms {
                    spans.push((fine_code, interior_hi, end_ms));
                }
            } else {
                spans.push((fine_code, start_ms, end_ms));
            }
        }
    }
    detail_changes_spans(shard, key, &spans)
}

fn detail_changes_spans(shard: &ShardState, key: &str, spans: &[ChangeSpan]) -> (i64, bool, Vec<Vec<u8>>) {
    let Some(series) = shard.control_state_changes.get(key) else {
        return (0, true, Vec::new());
    };
    let buckets = || {
        spans.iter().flat_map(|(code, lo, hi)| {
            series.range(super::product_model::control_state_precision_bounds(
                *code, *lo, *hi,
            ))
        })
    };
    let any_sketch = buckets().any(|(_, bucket)| matches!(bucket, DistinctBucket::Sketch(_)));
    if any_sketch {
        let mut merged = Hll::new();
        for (_, bucket) in buckets() {
            match bucket {
                DistinctBucket::Exact(values) => {
                    for v in values {
                        merged.add(v);
                    }
                }
                DistinctBucket::Sketch(sketch) => merged.merge(sketch),
            }
        }
        return (merged.estimate() as i64, false, Vec::new());
    }
    let mut unique: std::collections::HashSet<&[u8], ahash::RandomState> =
        std::collections::HashSet::default();
    for (_, bucket) in buckets() {
        if let DistinctBucket::Exact(values) = bucket {
            unique.extend(values.iter().map(Vec::as_slice));
        }
    }
    let members: Vec<Vec<u8>> = unique.iter().map(|value| value.to_vec()).collect();
    (members.len() as i64, true, members)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_sketch_estimates_zero() {
        assert_eq!(Hll::new().estimate(), 0);
    }

    #[test]
    fn small_cardinality_is_near_exact() {
        let mut h = Hll::new();
        for i in 0..100u64 {
            h.add(format!("v{i}").as_bytes());
        }
        let est = h.estimate();
        // Linear counting makes small ranges very accurate.
        assert!((est as i64 - 100).abs() <= 5, "estimate {est} not near 100");
    }

    #[test]
    fn large_cardinality_within_tolerance() {
        let mut h = Hll::new();
        let n = 100_000u64;
        for i in 0..n {
            h.add(format!("item-{i}").as_bytes());
        }
        let est = h.estimate() as f64;
        let err = (est - n as f64).abs() / n as f64;
        // P=12 → ~1.6% standard error; allow a comfortable 5% bound for a single deterministic run.
        assert!(err < 0.05, "relative error {err:.4} exceeds 5% (est {est}, n {n})");
    }

    #[test]
    fn duplicates_do_not_inflate() {
        let mut h = Hll::new();
        for _ in 0..10_000 {
            h.add(b"same-value");
        }
        assert!(h.estimate() <= 3, "duplicate-only estimate should be ~1");
    }

    #[test]
    fn merge_equals_union() {
        let mut a = Hll::new();
        let mut b = Hll::new();
        for i in 0..60_000u64 {
            a.add(format!("k{i}").as_bytes());
        }
        for i in 40_000..100_000u64 {
            b.add(format!("k{i}").as_bytes()); // 20k overlap → union is 100k distinct
        }
        a.merge(&b);
        let est = a.estimate() as f64;
        let err = (est - 100_000.0).abs() / 100_000.0;
        assert!(err < 0.05, "merged union relative error {err:.4} exceeds 5% (est {est})");
    }
}
