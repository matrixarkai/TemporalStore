// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! CHOOSING THE SHIPPED ROUTING-RANGE DEFAULT FROM A MEASUREMENT, AND WHAT IT WOULD COST.
//!
//! The shipped default is the whole 32-bit keyspace. `docs/runtime_tuning.md` then tells an
//! operator to set 1,024 buckets before the first ingest, so the shipped default is not the
//! configuration the documentation says to run. #1960 established that the fill is a property of
//! the RANGE and not of the workload, and priced 1,024 against the whole keyspace. This module
//! asks the next question -- WHICH range should ship -- and it does not assume the answer is the
//! one the documentation happens to show.
//!
//! # WHAT 1023 IS, AND WHAT IT IS NOT
//!
//! 1023 is an example in a document. It is not a measured optimum, and nothing in the tree ever
//! swept the range to find one. #1960 compared two points; two points cannot locate a crossover.
//! So the range is swept here over four candidates at two corpus sizes, and every column an
//! operator would need to choose with is reported at every point.
//!
//! # THE CROSSOVER THE SWEEP IS LOOKING FOR
//!
//! `BlockIndexMap::One` holds its block inline and allocates nothing; `Many` is a flat sorted
//! `Vec`. Filling a bucket trades one bucket node per BLOCK for one bucket node plus one vector
//! per BUCKET, so there is a fill below which the trade is a loss. That crossover is a property
//! of BLOCKS PER BUCKET, and blocks per bucket is
//!
//! ```text
//!     records x blocks-per-record / bucket-count
//! ```
//!
//! -- which contains the RECORD COUNT. A fixed bucket count therefore lands at a different fill
//! for every corpus, and the sweep is run at two corpus sizes precisely so that a candidate which
//! only looks good at one of them cannot pass as an optimum.
//! `the_fill_a_candidate_range_produces_moves_with_the_corpus_not_only_with_the_range` is the
//! assertion that this is so, and it is the finding this module exists to establish.
//!
//! # NEVER A MEAN
//!
//! #1959 published a mean of 1.98 blocks a bucket for a store containing NOT ONE bucket holding
//! two. Every distribution here is reported as a histogram with p50, p90, p99 and MAX over a
//! stated denominator, and the mean is printed only beside them.
//!
//! # ONE INSTRUMENT, BOTH COLUMNS
//!
//! `bucket_fill.rs` reports `alloc_bytes` -- what the caller ASKED the allocator for. #1967 added
//! `ALLOC_CHUNK_BYTES`, which reads `malloc_usable_size` and charges what the allocator actually
//! handed over. The two differ by the rounding, and the rounding is exactly what a change of
//! container shape moves, so every byte figure here is reported in BOTH columns.
//!
//! # THE READ PATH IS COUNTED, NOT TIMED
//!
//! `BLOCK_LOOKUP_ENTRIES_EXAMINED` counts the entries the shipped bisection touches, incremented
//! inside `find_block`, the one door every `Many`-arm lookup goes through. A deeper fill means a
//! longer list means more probes, and that is the read-path price of the fill. It is a count, so
//! it does not move with the load on the box.
//!
//! # THE CONTROL ON THE EXPLANATION
//!
//! The mechanism claimed is that the RANGE WIDTH is the modulus, so narrowing it groups keys.
//! `narrowing_the_range_changes_nothing_for_a_store_whose_blocks_share_one_object_key` is the
//! workload where that mechanism predicts NO effect: routing takes the object key and never the
//! element name, so a single key's many element name blocks sit in one bucket at every range. If the
//! sweep's effect showed up there too, the explanation would be wrong.

#![allow(clippy::all)]
use super::*;

/// The whole keyspace: what `load_shard`'s end bucket defaulted to before the default moved.
///
/// OWNED BY THIS MODULE, not by the engine. It used to be
/// `routing_range_stamp::OLD_DEFAULT_END_ROUTING_BUCKET`, a production constant justifying the arm that
/// ADOPTED this range for a store carrying no stamp. That arm is now a refusal, so the production
/// constant went with it -- keeping it would have left a named "legacy range" in the engine with
/// nothing reading it and a docstring for a decision the engine no longer takes. What the tests
/// need is only a name for the old default, and that is a fact about the tests.
const OLD_DEFAULT_END_ROUTING_BUCKET: u32 = u32::MAX;
const OLD_DEFAULT_START_ROUTING_BUCKET: u32 = 0;
use std::collections::{BTreeMap, BTreeSet};

// Imported as a NAME rather than spelled out at the call site: the counting-allocator gate in
// `alloc_probe.rs` walks back from every line quoting the probe's full path to the nearest
// `#[test]`, and a helper spelling it out would be reported as reading the probe outside a test.
#[cfg(feature = "alloc-probe")]
use crate::alloc_probe::Probe;

/// The candidate ranges swept, as END buckets. 1023 is the one `docs/runtime_tuning.md` shows;
/// the other three bracket it by a factor of four each way so a crossover between them is visible
/// rather than inferred.
const CANDIDATES: [u32; 4] = [255, 1023, 4095, 65535];

/// The shipped default, and the control every candidate is measured against.
const WIDE_END: u32 = u32::MAX;

const SMALL: usize = 4_000;
const LARGE: usize = 40_000;

/// Every arm the sweep runs: the four candidates plus the shipped default.
fn swept_ranges() -> Vec<u32> {
    let mut ranges: Vec<u32> = CANDIDATES.to_vec();
    ranges.push(WIDE_END);
    ranges
}

fn engine_on(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    )
}

fn load_on(engine: &TemporalEngine, end_routing_bucket: u32) {
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "routing-range-default".to_string(),
        shard_uri: "local://routing-range-default/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(
        response.status.ok,
        "the fixture could not load shard 1 on 0..{end_routing_bucket}: {:?}",
        response.status
    );
}

fn run_batch(engine: &TemporalEngine, commands: Vec<Command>) {
    for chunk in commands.chunks(1_000) {
        let response = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands: chunk.to_vec(),
        });
        assert!(response.status.ok, "seed must ack: {:?}", response.status);
    }
}

/// ROUTED KEYS: plain strings, one block each -- the shape every figure below is over.
fn seed_routed(engine: &TemporalEngine, count: usize) -> Vec<String> {
    let keys: Vec<String> = (0..count).map(|i| format!("fill-{i:06}")).collect();
    run_batch(
        engine,
        keys.iter()
            .map(|key| Command::StringSet {
                key: key.clone(),
                value: vec![b'v'; 32],
            })
            .collect(),
    );
    keys
}

fn read_back(engine: &TemporalEngine, keys: &[String]) -> usize {
    keys.iter()
        .filter(|key| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet {
                    key: (*key).clone(),
                },
            });
            response.status.ok
                && matches!(
                    &response.response,
                    crate::types::CommandResponse::Bytes { value: Some(_) }
                )
        })
        .count()
}

// ---------------------------------------------------------------------------------------------
// THE DISTRIBUTION: a histogram with percentiles and a MAX, over a stated denominator.
// ---------------------------------------------------------------------------------------------

/// Blocks held per routing bucket, as bucket COUNTS keyed by blocks held.
///
/// NEVER REPORTED AS A MEAN ALONE. #1959's mean of 1.98 blocks a bucket described a store holding
/// no bucket with two blocks in it. The percentiles below are taken over the BUCKET population --
/// `p50` is the blocks held by the median occupied bucket -- and the denominator is printed with
/// every row so that a percentile over four buckets cannot read as one over four thousand.
#[derive(Debug, Default, Clone)]
struct BlocksPerBucket {
    counts: BTreeMap<usize, usize>,
}

impl BlocksPerBucket {
    fn buckets(&self) -> usize {
        self.counts.values().copied().sum()
    }

    fn blocks(&self) -> usize {
        self.counts.iter().map(|(held, count)| held * count).sum()
    }

    fn mean(&self) -> f64 {
        let buckets = self.buckets();
        if buckets == 0 {
            return 0.0;
        }
        self.blocks() as f64 / buckets as f64
    }

    fn max(&self) -> usize {
        self.counts.keys().copied().next_back().unwrap_or_default()
    }

    fn min(&self) -> usize {
        self.counts.keys().copied().next().unwrap_or_default()
    }

    /// The blocks held by the bucket at `fraction` of the way through the bucket population,
    /// ordered by blocks held. A count off the histogram, not an interpolation: every value it can
    /// return is a block count some bucket actually holds.
    fn percentile(&self, fraction: f64) -> usize {
        let buckets = self.buckets();
        if buckets == 0 {
            return 0;
        }
        let target = ((buckets as f64) * fraction).ceil().max(1.0) as usize;
        let mut seen = 0usize;
        for (held, count) in &self.counts {
            seen += count;
            if seen >= target {
                return *held;
            }
        }
        self.max()
    }

    fn buckets_holding_more_than_one(&self) -> usize {
        self.counts
            .iter()
            .filter(|(held, _)| **held > 1)
            .map(|(_, count)| *count)
            .sum()
    }

    /// Every row, no collapsing. `bucket_fill.rs`'s reporter prints a row only when the block count
    /// is at most eight, a multiple of eight, or the widest -- which at a fill of 39 hides most of
    /// the distribution and makes the printed rows fail to sum to the denominator. A histogram
    /// whose rows do not add up is not one, so this prints every row and ASSERTS the sum.
    fn report(&self, label: &str) {
        let buckets = self.buckets();
        println!(
            "  {label}: {buckets} occupied buckets over {} blocks | mean {:.4} min {} p50 {} \
             p90 {} p99 {} MAX {} | buckets holding >1 block: {} of {buckets}",
            self.blocks(),
            self.mean(),
            self.min(),
            self.percentile(0.50),
            self.percentile(0.90),
            self.percentile(0.99),
            self.max(),
            self.buckets_holding_more_than_one(),
        );
        let printed: usize = self.counts.values().copied().sum();
        assert_eq!(
            printed, buckets,
            "{label}: the histogram's rows sum to {printed} buckets over a denominator of \
             {buckets}"
        );
        for (held, count) in &self.counts {
            println!(
                "        {held:>6} block(s): {count:>6} buckets ({:>7.3}% of {buckets})",
                100.0 * *count as f64 / buckets.max(1) as f64
            );
        }
    }

    /// The same line without the rows, for the sweep table.
    fn line(&self, label: &str) {
        println!(
            "  {label:<34} buckets {:>6} blocks {:>6} | mean {:>8.3} p50 {:>5} p90 {:>5} \
             p99 {:>5} MAX {:>5}",
            self.buckets(),
            self.blocks(),
            self.mean(),
            self.percentile(0.50),
            self.percentile(0.90),
            self.percentile(0.99),
            self.max(),
        );
    }
}

fn blocks_per_bucket(engine: &TemporalEngine) -> BlocksPerBucket {
    engine.shards.with_state(1, |state| {
        let shard = state.expect("shard is loaded");
        let mut hist = BlocksPerBucket::default();
        for bucket in shard.bucket_index.bucket_map.values() {
            if bucket.block_index.is_empty() {
                continue;
            }
            *hist.counts.entry(bucket.block_index.len()).or_default() += 1;
        }
        hist
    })
}

/// How many buckets sit in each arm of `BlockIndexMap`: (Empty, One, Many).
///
/// The `One` arm holds its block behind a POINTER rather than inline, so it costs eight bytes in the
/// node plus one allocation instead of the width of a whole entry. `inline_arm_trade.rs` is the
/// measurement that moved it, and this range is the reason it moved.
fn block_index_arms(engine: &TemporalEngine) -> (usize, usize, usize) {
    engine.shards.with_state(1, |state| {
        let shard = state.expect("shard is loaded");
        let mut arms = (0usize, 0usize, 0usize);
        for bucket in shard.bucket_index.bucket_map.values() {
            match &bucket.block_index {
                crate::engine::state::BlockIndexMap::Empty => arms.0 += 1,
                crate::engine::state::BlockIndexMap::One(_, _) => arms.1 += 1,
                crate::engine::state::BlockIndexMap::Many(_) => arms.2 += 1,
            }
        }
        arms
    })
}

/// The store path length every arm is held at, asserted equal across arms because allocation
/// bytes move at about six bytes a character.
fn store_path_length(dir: &std::path::Path) -> usize {
    dir.to_string_lossy().len()
}

// =============================================================================================
// 1. THE SWEEP: BLOCKS PER BUCKET AT EVERY CANDIDATE, AT TWO CORPUS SIZES
// =============================================================================================

/// THE RANGE SWEEP AS A HISTOGRAM WITH PERCENTILES AND A MAX, AT TWO CORPUS SIZES.
///
/// The question a default has to answer is "how full is a bucket", and the answer is not a
/// property of the range alone. `records x blocks-per-record / bucket-count` contains the record
/// count, so the same candidate range lands at a different fill for every corpus -- and a
/// candidate chosen at one corpus size is chosen for that size only. This reports the whole
/// distribution at each of the five arms at each of the two sizes so that the dependence is
/// visible rather than argued.
///
/// PER-ARM SAMPLE COUNTS AND THE DENOMINATOR are printed on every row. An arm with no bucket in
/// it is not a measurement, and the `Many`-arm count says whether the fill happened at all.
///
/// THE STORE PATH LENGTH is asserted equal across arms: it moves allocation bytes at about six
/// bytes a character, and while block and bucket COUNTS are immune to it, the allocator table in
/// section 3 is not and shares this fixture's shape.
///
/// rust-internal: reads the engine's own bucket index, no product behaviour
#[test]
#[ignore = "seeds ten stores up to 40,000 records each; run by name"]
fn the_blocks_a_bucket_holds_at_every_candidate_range_as_percentiles_and_max() {
    let mut observed: BTreeMap<(usize, u32), BlocksPerBucket> = BTreeMap::new();
    let mut path_lengths: BTreeSet<usize> = BTreeSet::new();

    for records in [SMALL, LARGE] {
        println!("=== {records} routed records ===");
        for end_routing_bucket in swept_ranges() {
            let dir = tempfile::tempdir().expect("tempdir");
            path_lengths.insert(store_path_length(dir.path()));
            let engine = engine_on(dir.path());
            load_on(&engine, end_routing_bucket);
            let keys = seed_routed(&engine, records);
            assert_eq!(
                records,
                read_back(&engine, &keys),
                "on 0..{end_routing_bucket} at {records} records the fixture cannot read its own \
                 store back, so the distribution below is over a store that does not work"
            );
            let hist = blocks_per_bucket(&engine);
            let arms = block_index_arms(&engine);
            assert_eq!(
                records,
                hist.blocks(),
                "on 0..{end_routing_bucket} at {records} records the index holds {} blocks for \
                 {records} one-block records; the denominator is not what it is read as",
                hist.blocks()
            );
            let label = if end_routing_bucket == WIDE_END {
                "0..u32::MAX (shipped default)".to_string()
            } else {
                format!("0..{end_routing_bucket}")
            };
            hist.line(&format!("{label} [arms E{} O{} M{}]", arms.0, arms.1, arms.2));
            observed.insert((records, end_routing_bucket), hist);
        }
    }

    assert_eq!(
        1,
        path_lengths.len(),
        "the arms ran at {} different store path lengths ({:?}); allocation bytes move at about \
         six bytes a character, so arms at different path lengths are not comparable",
        path_lengths.len(),
        path_lengths
    );
    println!(
        "  store path length held at {} characters across all {} arms",
        path_lengths.iter().next().copied().unwrap_or_default(),
        observed.len()
    );

    // THE FULL HISTOGRAM AT THE DOCUMENTED CANDIDATE, at both sizes, rows and all.
    for records in [SMALL, LARGE] {
        observed
            .get(&(records, 1023))
            .expect("the documented candidate ran")
            .report(&format!("0..1023 at {records} records"));
    }

    // THE SHIPPED DEFAULT IS ONE BLOCK A BUCKET AT BOTH SIZES, by construction and at every
    // percentile. Asserted because it is the premise of the whole campaign.
    for records in [SMALL, LARGE] {
        let wide = observed.get(&(records, WIDE_END)).expect("the wide arm ran");
        assert_eq!(
            1,
            wide.max(),
            "on the shipped default at {records} records the widest bucket holds {} blocks. Every \
             key lands alone by construction at a modulus of 4.29 billion, so a bucket holding \
             two means the fixture is not the shape every figure here is compared against",
            wide.max()
        );
        assert_eq!(
            0,
            wide.buckets_holding_more_than_one(),
            "on the shipped default at {records} records {} buckets hold more than one block",
            wide.buckets_holding_more_than_one()
        );
    }

    // EVERY CANDIDATE REACHED THE ARM IT IS BEING READ AS MEASURING. A candidate whose buckets are
    // all still single-block measures the shipped default under a different name.
    for records in [SMALL, LARGE] {
        for candidate in CANDIDATES {
            let hist = observed
                .get(&(records, candidate))
                .expect("every candidate ran");
            if (records as f64) / ((candidate as f64) + 1.0) < 1.0 {
                // Fewer records than buckets: a fill is not expected and its absence is not a
                // fixture defect. Printed rather than asserted, and named as the reason the
                // candidate is a poor one at this size.
                println!(
                    "  NOTE 0..{candidate} at {records} records: {} of {} buckets hold more than \
                     one block -- at {:.3} records a bucket this candidate is the shipped default \
                     in all but name",
                    hist.buckets_holding_more_than_one(),
                    hist.buckets(),
                    (records as f64) / ((candidate as f64) + 1.0),
                );
                continue;
            }
            assert!(
                hist.buckets_holding_more_than_one() > 0,
                "0..{candidate} at {records} records produced no bucket holding more than one \
                 block, so this arm did not fill and every figure taken from it describes the \
                 single-block shape instead"
            );
        }
    }
}

/// THE FILL A CANDIDATE PRODUCES MOVES WITH THE CORPUS, WHICH IS WHY NO FIXED DEFAULT IS RIGHT.
///
/// THIS IS THE FINDING. The crossover the container shapes have is a property of BLOCKS PER
/// BUCKET, and blocks per bucket is `records x blocks-per-record / bucket-count`. A shipped default
/// fixes the denominator and nothing else, so the fill it lands at is set by the corpus -- which
/// the engine does not know when it loads a shard. The same candidate is therefore below the
/// crossover at one corpus size and above it at another, and this asserts that it genuinely is
/// rather than leaving it as arithmetic.
///
/// Asserted as a RATIO between the two corpus sizes at each candidate, which is the form that
/// cannot be true by accident: ten times the records over the same bucket count must be about ten
/// times the fill.
///
/// rust-internal: reads the engine's own bucket index, no product behaviour
#[test]
#[ignore = "seeds eight stores up to 40,000 records each; run by name"]
fn the_fill_a_candidate_range_produces_moves_with_the_corpus_not_only_with_the_range() {
    let mut fills: BTreeMap<(usize, u32), (f64, usize)> = BTreeMap::new();

    for records in [SMALL, LARGE] {
        for candidate in CANDIDATES {
            let dir = tempfile::tempdir().expect("tempdir");
            let engine = engine_on(dir.path());
            load_on(&engine, candidate);
            let keys = seed_routed(&engine, records);
            assert_eq!(records, read_back(&engine, &keys), "the arm cannot read itself back");
            let hist = blocks_per_bucket(&engine);
            fills.insert((records, candidate), (hist.mean(), hist.buckets()));
            println!(
                "  0..{candidate} at {records} records: p50 {} blocks, MAX {} blocks over {} \
                 occupied buckets of {} in the range",
                hist.percentile(0.50),
                hist.max(),
                hist.buckets(),
                (candidate as usize) + 1
            );
        }
    }

    // THE MEAN REPORTED ABOVE IS OVER OCCUPIED BUCKETS, and that matters here. Below saturation a
    // hash leaves buckets empty, so ten times the records lands in more DISTINCT buckets as well
    // as more blocks each, and the occupied-bucket mean moves by LESS than the corpus ratio. The
    // strict prediction therefore holds only where both arms are saturated -- every bucket in the
    // range occupied -- and where they are not, the occupancy is printed and the weaker bound is
    // used. Measured: 0..4095 goes 1.452 -> 9.766 (6.72x, not 10x) precisely because its small arm
    // occupies 2,754 of 4,096 buckets.
    let corpus_ratio = LARGE as f64 / SMALL as f64;
    for candidate in CANDIDATES {
        let range_buckets = (candidate as usize) + 1;
        let (small, small_occupied) = *fills.get(&(SMALL, candidate)).expect("small arm");
        let (large, large_occupied) = *fills.get(&(LARGE, candidate)).expect("large arm");
        let ratio = large / small;
        let saturated = small_occupied == range_buckets && large_occupied == range_buckets;
        println!(
            "  0..{candidate}: fill {small:.3} -> {large:.3} blocks a bucket as the corpus goes \
             {SMALL} -> {LARGE} ({ratio:.2}x against a corpus ratio of {corpus_ratio:.2}x); \
             occupancy {small_occupied}/{range_buckets} -> {large_occupied}/{range_buckets}, \
             saturated at both sizes: {saturated}"
        );
        if saturated {
            assert!(
                ratio > corpus_ratio * 0.95,
                "0..{candidate} is saturated at both sizes ({small_occupied} and \
                 {large_occupied} of {range_buckets} buckets occupied), so the fill is exactly \
                 records over buckets and ten times the records must be ten times the fill. It \
                 moved {ratio:.2}x against {corpus_ratio:.2}x"
            );
        } else if large_occupied == range_buckets {
            // Saturated at the large corpus only. The small arm's occupied-bucket mean is over a
            // subset, which understates the ratio, so the strict prediction cannot be asserted --
            // but the fill must still move substantially with the corpus.
            assert!(
                ratio > 2.0,
                "0..{candidate} moved its fill only {ratio:.2}x for ten times the records while \
                 reaching saturation ({large_occupied} of {range_buckets}) at the large corpus. \
                 Below saturation the occupied-bucket mean understates the ratio -- occupancy \
                 {small_occupied} -> {large_occupied} -- but it must still move, or the fill does \
                 not depend on the corpus at all"
            );
        } else {
            // SATURATED AT NEITHER SIZE. This candidate has more buckets than the corpus has
            // records, so it is not filling buckets at all: it is the shipped default under
            // another name, and the honest thing to assert about it is exactly that. An occupancy
            // ratio here is not a fill measurement and must not be read as one.
            assert!(
                large < 11.0,
                "0..{candidate} is saturated at neither corpus size (occupancy {small_occupied} \
                 -> {large_occupied} of {range_buckets}) yet reached a fill of {large:.3} blocks a \
                 bucket. A candidate with more buckets than the corpus has records is supposed to \
                 stay near one block a bucket; if it does not, the classification this arm rests \
                 on is wrong"
            );
            println!(
                "        0..{candidate} is saturated at NEITHER size: {range_buckets} buckets for \
                 at most {LARGE} records, so it never fills and its fill ratio of {ratio:.2}x is \
                 occupancy growth, not a fill. It is the shipped default under another name."
            );
        }
    }

    // AND THE CONSEQUENCE, STATED AS THE ASSERTION A DEFAULT DECISION RESTS ON: at the two sizes
    // measured, no single candidate sits in the same regime. The crossover between `One` and a
    // filled `Many` is around eleven blocks; a candidate below it at 4,000 records is above it at
    // 40,000 and the reverse.
    let straddlers: Vec<u32> = CANDIDATES
        .into_iter()
        .filter(|candidate| {
            let (small, _) = *fills.get(&(SMALL, *candidate)).expect("small arm");
            let (large, _) = *fills.get(&(LARGE, *candidate)).expect("large arm");
            small < 11.0 && large >= 11.0
        })
        .collect();
    println!(
        "  candidates whose fill straddles the eleven-block crossover between {SMALL} and {LARGE} \
         records: {straddlers:?} of {:?}",
        CANDIDATES
    );
    assert!(
        !straddlers.is_empty(),
        "no candidate's fill crosses the eleven-block mark between {SMALL} and {LARGE} records. \
         The claim this module makes is that a fixed bucket count cannot hold a fill across corpus \
         sizes; if no candidate straddles, that claim is not established by this fixture and the \
         recommendation must not lean on it"
    );
}

// =============================================================================================
// 2. THE READ PATH, COUNTED
// =============================================================================================

/// WHAT MORE BLOCKS A BUCKET COSTS THE READ PATH, AS ENTRIES EXAMINED PER LOOKUP.
///
/// COUNTED, NOT TIMED. A timing-ratio instrument in this campaign read 485x idle against 11x busy
/// off identical code. `BLOCK_LOOKUP_ENTRIES_EXAMINED` is incremented inside `find_block` -- the one
/// door every `Many`-arm lookup goes through -- so this counts the entries the shipped bisection
/// actually touched on the production path.
///
/// The `One` arm is not a list and examines nothing, so the shipped default reads ZERO entries a
/// lookup and every candidate reads more. That is the price, and it is bounded: a bisection over a
/// list of `n` touches about `log2(n)` entries, so ten times the fill is between three and four
/// more probes rather than ten times the work. Reported per lookup at every candidate so the
/// bound is a measurement and not an appeal to the asymptotics.
///
/// rust-internal: reads the engine's own lookup counter, no product behaviour
#[test]
#[ignore = "seeds ten stores up to 40,000 records each; run by name"]
fn the_read_path_entries_examined_a_lookup_grow_with_the_fill_a_candidate_produces() {
    let mut observed: BTreeMap<(usize, u32), (f64, usize, usize)> = BTreeMap::new();

    for records in [SMALL, LARGE] {
        for end_routing_bucket in swept_ranges() {
            let dir = tempfile::tempdir().expect("tempdir");
            let engine = engine_on(dir.path());
            load_on(&engine, end_routing_bucket);
            let keys = seed_routed(&engine, records);
            let hist = blocks_per_bucket(&engine);

            crate::engine::state::reset_block_lookup_entries_examined();
            let readable = read_back(&engine, &keys);
            let examined = crate::engine::state::block_lookup_entries_examined();
            assert_eq!(
                records, readable,
                "on 0..{end_routing_bucket} at {records} records only {readable} records read \
                 back, so the entry count below is over a partial read"
            );

            let per_lookup = examined as f64 / records as f64;
            let label = if end_routing_bucket == WIDE_END {
                "0..u32::MAX (shipped default)".to_string()
            } else {
                format!("0..{end_routing_bucket}")
            };
            println!(
                "  {records} records {label:<30} p50 fill {:>5} MAX {:>5} | {examined:>8} \
                 entries examined over {records} lookups = {per_lookup:.4} a lookup",
                hist.percentile(0.50),
                hist.max()
            );
            observed.insert(
                (records, end_routing_bucket),
                (per_lookup, hist.percentile(0.50), hist.max()),
            );
        }
    }

    // THE SHIPPED DEFAULT EXAMINES NOTHING, because every bucket is on the inline `One` arm and
    // `find_block` is never reached. This is the denominator of the whole section and it is zero,
    // so the cost is reported as an absolute count a lookup rather than as a ratio -- a ratio
    // against zero is not a number.
    for records in [SMALL, LARGE] {
        let (wide_per_lookup, _, wide_max) =
            *observed.get(&(records, WIDE_END)).expect("the wide arm ran");
        assert_eq!(
            1, wide_max,
            "the shipped default at {records} records holds {wide_max} blocks in its widest \
             bucket, so it is not the single-block shape this section's zero is attributed to"
        );
        assert_eq!(
            0.0, wide_per_lookup,
            "the shipped default at {records} records examined {wide_per_lookup} entries a \
             lookup. The `One` arm holds its block inline and never reaches `find_block`, so a \
             non-zero here means the counter is reading a path other than the one named"
        );
    }

    // AND EVERY CANDIDATE PAYS, MONOTONICALLY IN THE FILL. Narrower range, deeper fill, more
    // probes. Asserted at the large corpus, where every candidate has filled.
    let mut previous: Option<(u32, f64)> = None;
    for candidate in CANDIDATES {
        let (per_lookup, p50, max) = *observed.get(&(LARGE, candidate)).expect("candidate ran");
        if let Some((wider_earlier, wider_cost)) = previous {
            // CANDIDATES ascends, so each successive candidate is WIDER and must be cheaper.
            assert!(
                per_lookup <= wider_cost,
                "0..{candidate} examined {per_lookup:.4} entries a lookup against \
                 0..{wider_earlier}'s {wider_cost:.4}, yet 0..{candidate} is the WIDER range and \
                 therefore the shallower fill. The read-path cost is supposed to follow the list \
                 length; if it does not, this section is not measuring the walk"
            );
        }
        println!(
            "  0..{candidate} at {LARGE} records: p50 fill {p50}, MAX {max}, \
             {per_lookup:.4} entries examined a lookup"
        );
        previous = Some((candidate, per_lookup));
    }

    let (narrowest, _, _) = *observed.get(&(LARGE, CANDIDATES[0])).expect("narrowest");
    let (widest_candidate, _, _) = *observed
        .get(&(LARGE, CANDIDATES[CANDIDATES.len() - 1]))
        .expect("widest candidate");
    println!(
        "  the read-path price of the fill at {LARGE} records: 0.0000 entries a lookup on the \
         shipped default, {widest_candidate:.4} at 0..{}, {narrowest:.4} at 0..{} -- a bisection, \
         so a 256-fold narrowing is eight more probes and not 256 times the work",
        CANDIDATES[CANDIDATES.len() - 1],
        CANDIDATES[0]
    );
}

// =============================================================================================
// 3. BOTH BYTE COLUMNS, AND THE ALLOCATION COUNT
// =============================================================================================

/// THE PLANTED MARKER FOR BOTH COLUMNS. Recovered exactly, or every figure in section 3 is noise.
///
/// The plant is a size the allocator ROUNDS -- 100 bytes, served from a 112-byte chunk -- because
/// that is the only kind of plant that can separate the two failures the two columns have:
///
///   * the request column recovers `COPIES x 100` EXACTLY, so an instrument that is not running
///     cannot report a comfortable zero; and
///   * the chunk column recovers `COPIES x documented_glibc_chunk(100)` EXACTLY, which is MORE.
///     A chunk column that merely copied the request column -- the pre-#1967 bias every byte
///     comparison in this campaign carried -- fails here rather than flattering the out-of-line
///     shapes this module measures.
///
/// A LARGE PLANT IS DELIBERATELY NOT USED. A megabyte request is served through `mmap` with its
/// own block rounding rather than from a heap chunk, so its chunk reading is larger than
/// `documented_glibc_chunk` predicts and an exact assertion over it would be an assertion about
/// the mapping granularity instead of about the instrument. Measured at 1 MiB: request 1,048,576 B
/// against chunk 1,052,664 B.
///
/// rust-internal: measures the harness's own instrument, no product behaviour
#[cfg(feature = "alloc-probe")]
#[test]
#[ignore = "the counting allocator is process-wide; run by name"]
fn both_byte_columns_recover_a_planted_size_and_the_chunk_column_is_not_the_request_column() {
    const ROUNDED: usize = 100;
    const COPIES: usize = 4_096;
    let expected_chunk = crate::alloc_probe::documented_glibc_chunk(ROUNDED);
    assert_ne!(
        ROUNDED, expected_chunk,
        "the planted size must be one the allocator rounds, or this control cannot tell a chunk \
         reading from a request reading"
    );

    // THE OUTER VECTOR IS RESERVED BEFORE THE PROBE STARTS. Reserving inside the span charges its
    // own `COPIES x 24` bytes to the plant and the request column then reads 507,904 for a planted
    // 409,600 -- an instrument that looks broken when it is the fixture that is.
    let mut held: Vec<Vec<u8>> = Vec::with_capacity(COPIES);
    let probe = Probe::start();
    for _ in 0..COPIES {
        held.push(vec![0xA5u8; ROUNDED]);
    }
    let counts = probe.stop();
    std::hint::black_box(&held);
    println!(
        "  planted {COPIES} x {ROUNDED} B: request column {} B (expected {}), chunk column {} B \
         (expected {}), {} call(s)",
        counts.alloc_bytes,
        (COPIES * ROUNDED) as u64,
        counts.chunk_bytes,
        (COPIES * expected_chunk) as u64,
        counts.allocs
    );
    assert_eq!(
        COPIES as u64, counts.allocs,
        "{COPIES} planted vectors charged {} allocations; anything else means the span caught \
         work that is not the plant",
        counts.allocs
    );
    assert_eq!(
        (COPIES * ROUNDED) as u64,
        counts.alloc_bytes,
        "the request column charged {} B for {COPIES} planted {ROUNDED}-byte requests",
        counts.alloc_bytes
    );
    assert_eq!(
        (COPIES * expected_chunk) as u64,
        counts.chunk_bytes,
        "the chunk column charged {} B for {COPIES} planted {ROUNDED}-byte requests, which glibc \
         serves from {expected_chunk}-byte chunks. If this reads {} -- the request total -- then \
         the chunk column is the request column under another name and every byte comparison in \
         this module carries the bias #1967 corrected",
        counts.chunk_bytes,
        (COPIES * ROUNDED) as u64
    );
    assert!(
        counts.chunk_bytes > counts.alloc_bytes,
        "the chunk column charged {} B and the request column {} B; the chunk is never smaller \
         and for a rounded size never equal",
        counts.chunk_bytes,
        counts.alloc_bytes
    );
    drop(held);
}

/// What the bucket map charges the allocator, in both columns and in calls.
#[cfg(feature = "alloc-probe")]
struct Arm {
    request_bytes: u64,
    chunk_bytes: u64,
    allocs: u64,
    buckets: usize,
    blocks: usize,
    records: usize,
    arms: (usize, usize, usize),
    fill_p50: usize,
    fill_max: usize,
}

#[cfg(feature = "alloc-probe")]
impl Arm {
    fn request_per_record(&self) -> f64 {
        self.request_bytes as f64 / self.records as f64
    }
    fn chunk_per_record(&self) -> f64 {
        self.chunk_bytes as f64 / self.records as f64
    }
    fn allocs_per_record(&self) -> f64 {
        self.allocs as f64 / self.records as f64
    }
}

/// BOTH BYTE COLUMNS AND THE ALLOCATION COUNT, PER RECORD, AT EVERY CANDIDATE, AT TWO SIZES.
///
/// PER RECORD and not per block, so the column is the one an operator sizing a box reads. The block
/// count is asserted equal to the record count in the fixture, so the two differ only by a name.
///
/// BOTH COLUMNS, BECAUSE THEY CAN DISAGREE IN SIGN. `alloc_bytes` charges `layout.size()`;
/// `chunk_bytes` charges `malloc_usable_size`. A container change moves the rounding, so a saving
/// the request column reports can be entirely rounding the chunk column never gave back. Every
/// comparison in this campaign before #1967 read the request column only.
///
/// ONE INSTRUMENT FOR BOTH SIDES: the counting allocator over a clone of the real `bucket_map` as
/// production built it. No `size_of` arithmetic appears in the comparison.
///
/// NEITHER DIRECTION IS ASSERTED. The arm counts are printed beside the bytes because they are
/// what explains the sign, and the sign is the thing being measured.
///
/// rust-internal: measures the engine's own bucket map, no product behaviour
#[cfg(feature = "alloc-probe")]
#[test]
#[ignore = "seeds ten stores up to 40,000 records each; run by name"]
fn both_byte_columns_and_the_allocations_a_record_at_every_candidate_range() {
    let mut observed: BTreeMap<(usize, u32), Arm> = BTreeMap::new();
    let mut path_lengths: BTreeSet<usize> = BTreeSet::new();

    for records in [SMALL, LARGE] {
        for end_routing_bucket in swept_ranges() {
            let dir = tempfile::tempdir().expect("tempdir");
            path_lengths.insert(store_path_length(dir.path()));
            let engine = engine_on(dir.path());
            load_on(&engine, end_routing_bucket);
            let keys = seed_routed(&engine, records);
            assert_eq!(records, read_back(&engine, &keys), "the arm cannot read itself back");
            let hist = blocks_per_bucket(&engine);
            let arms = block_index_arms(&engine);

            let (request_bytes, chunk_bytes, allocs) = {
                engine.shards.with_state(1, |state| {
                    let shard = state.expect("shard 1");
                    let probe = Probe::start();
                    let copy = shard.bucket_index.bucket_map.clone();
                    let counts = probe.stop();
                    std::hint::black_box(&copy);
                    drop(copy);
                    (counts.alloc_bytes, counts.chunk_bytes, counts.allocs)
                })
            };
            assert!(
                request_bytes > 0 && allocs > 0,
                "on 0..{end_routing_bucket} at {records} records the clone charged \
                 {request_bytes} B in {allocs} calls. A zero here is the instrument not running, \
                 which reads as the shape being free"
            );

            observed.insert(
                (records, end_routing_bucket),
                Arm {
                    request_bytes,
                    chunk_bytes,
                    allocs,
                    buckets: hist.buckets(),
                    blocks: hist.blocks(),
                    records,
                    arms,
                    fill_p50: hist.percentile(0.50),
                    fill_max: hist.max(),
                },
            );
        }
    }

    assert_eq!(
        1,
        path_lengths.len(),
        "the arms ran at {} different store path lengths ({:?}); bytes move at about six bytes a \
         character",
        path_lengths.len(),
        path_lengths
    );
    println!(
        "  store path length held at {} characters across all {} arms",
        path_lengths.iter().next().copied().unwrap_or_default(),
        observed.len()
    );

    for records in [SMALL, LARGE] {
        println!("=== {records} routed records: the bucket map, per record ===");
        let wide = observed.get(&(records, WIDE_END)).expect("wide arm");
        for end_routing_bucket in swept_ranges() {
            let arm = observed.get(&(records, end_routing_bucket)).expect("arm ran");
            assert_eq!(
                arm.blocks, arm.records,
                "on 0..{end_routing_bucket} at {records} records the index holds {} blocks for \
                 {records} records; a per-record figure over a different block count is two \
                 questions",
                arm.blocks
            );
            let label = if end_routing_bucket == WIDE_END {
                "0..u32::MAX (shipped)".to_string()
            } else {
                format!("0..{end_routing_bucket}")
            };
            println!(
                "  {label:<24} fill p50 {:>4} MAX {:>4} | REQUEST {:>8.1} B/rec ({:+7.1}%) \
                 CHUNK {:>8.1} B/rec ({:+7.1}%) | allocs {:>7.4}/rec ({:+8.1}%) | \
                 buckets {:>6} arms E{} O{} M{}",
                arm.fill_p50,
                arm.fill_max,
                arm.request_per_record(),
                100.0 * (arm.request_per_record() - wide.request_per_record())
                    / wide.request_per_record(),
                arm.chunk_per_record(),
                100.0 * (arm.chunk_per_record() - wide.chunk_per_record())
                    / wide.chunk_per_record(),
                arm.allocs_per_record(),
                100.0 * (arm.allocs_per_record() - wide.allocs_per_record())
                    / wide.allocs_per_record(),
                arm.buckets,
                arm.arms.0,
                arm.arms.1,
                arm.arms.2,
            );
        }
    }

    // THE ARMS MOVED, or every figure above is two readings of one shape.
    for records in [SMALL, LARGE] {
        let wide = observed.get(&(records, WIDE_END)).expect("wide arm");
        assert_eq!(
            0, wide.arms.2,
            "on the shipped default at {records} records {} buckets are already on the `Many` \
             arm; at one block a bucket none should be",
            wide.arms.2
        );
        let narrowest = observed.get(&(records, CANDIDATES[0])).expect("narrowest arm");
        assert!(
            narrowest.arms.2 > 0,
            "0..{} at {records} records put no bucket on the `Many` arm, so no candidate filled \
             and the table above compares single-block stores",
            CANDIDATES[0]
        );
    }

    // THE TWO COLUMNS ARE NOT THE SAME COLUMN, on the real measurement rather than on a plant.
    // If they were, the chunk column would be decorative and this module's claim to have settled
    // the sign would be empty.
    let mut columns_differ = 0usize;
    for ((records, end_routing_bucket), arm) in &observed {
        if arm.chunk_bytes != arm.request_bytes {
            columns_differ += 1;
        } else {
            println!(
                "  NOTE 0..{end_routing_bucket} at {records} records: the two columns agree \
                 exactly at {} B",
                arm.chunk_bytes
            );
        }
    }
    assert!(
        columns_differ > 0,
        "the request and chunk columns agreed exactly on all {} arms. On a real bucket map they \
         differ by the allocator's rounding, so agreement everywhere means the chunk column is \
         not reading `malloc_usable_size` and this table carries the pre-#1967 bias",
        observed.len()
    );
    println!(
        "  the two byte columns differ on {columns_differ} of {} arms",
        observed.len()
    );
}

// =============================================================================================
// 4. WHAT MORE BLOCKS A BUCKET COSTS THE WRITE PATH AND THE RELEASE UNIT
// =============================================================================================

/// THE DUMP UNIT, THE DIRTY DRAIN AND THE RELEASE UNIT ALL COARSEN BY THE BUCKET'S FILL.
///
/// A routing bucket is the unit of three separate things, and every one of them gets coarser as
/// the bucket fills:
///
///   * `DirtyObjectIndex::drain_buckets` is what a dump runs once its manifest is durable, and it
///     drops every dirty key of the named bucket -- so a dump of one bucket writes the bucket's
///     whole key group;
///   * `refresh_one_bucket_runtime_flags` ORs `bucket.dirty` over every block, so one dirty key
///     marks the group; and
///   * `release_bucket_blocks` frees a whole bucket's blocks at once, so the bucket is also the
///     granularity at which memory can be given back.
///
/// Measured at every candidate: the keys a one-bucket drain drops, and the blocks a one-bucket
/// release frees. Both are counts of what the engine's own functions did, not derivations from the
/// fill.
///
/// rust-internal: reads the engine's own dirty index and release pass, no product behaviour
#[test]
#[ignore = "seeds ten stores of 40,000 records each; run by name"]
fn the_dump_drain_and_the_release_unit_coarsen_by_the_blocks_a_bucket_holds() {
    let mut observed: BTreeMap<u32, (usize, usize, usize, usize)> = BTreeMap::new();

    for end_routing_bucket in swept_ranges() {
        // TWO STORES PER RANGE, because the two units want opposite states: the dirty drain is
        // only measurable while the store IS dirty, and `release_bucket_blocks` REFUSES a dirty
        // bucket on `bucket_dirty`. Measuring both on one store would flatten one of them to zero
        // at every range, which reads as the unit being range-independent.
        let (dirty_buckets_len, dirty_keys, drained, fill_p50, fill_max) = {
            let dir = tempfile::tempdir().expect("tempdir");
            let engine = engine_on(dir.path());
            load_on(&engine, end_routing_bucket);
            let keys = seed_routed(&engine, LARGE);
            let hist = blocks_per_bucket(&engine);
            engine.shards.with_state_mut(1, |state| {
                let shard = state.expect("shard 1");

                // DENOMINATOR: a freshly written store has every key dirty. Without this the drain
                // could drop nothing and report a clean zero for the wrong reason.
                let dirty_buckets: Vec<(u32, u64)> = shard.dirty_objects.bucket_counts().collect();
                let dirty_keys: usize = dirty_buckets.iter().map(|(_, count)| *count as usize).sum();
                assert_eq!(
                    dirty_keys,
                    keys.len(),
                    "on 0..{end_routing_bucket} the dirty index holds {dirty_keys} keys after writing \
                     {}",
                    keys.len()
                );

                // THE DUMP DRAIN, on the WIDEST dirty bucket -- the amplification an operator meets.
                let widest_dirty = dirty_buckets
                    .iter()
                    .max_by_key(|(_, count)| *count)
                    .map(|(routing_bucket, _)| *routing_bucket)
                    .expect("a freshly written store has a dirty bucket");
                let drained = shard.dirty_objects.drain_buckets(&[widest_dirty]);
                assert!(
                    drained > 0,
                    "on 0..{end_routing_bucket} draining bucket {widest_dirty} dropped nothing, so \
                     this arm measures the drain not running"
                );
                (
                    dirty_buckets.len(),
                    dirty_keys,
                    drained,
                    hist.percentile(0.50),
                    hist.max(),
                )
            })
        };

        // THE RELEASE UNIT, on a store RELOADED so the pass is not refused.
        //
        // `release_bucket_blocks` refuses a dirty bucket, and it is right to: the model maps carry
        // no per-block dirty bit, so a reload could not restore what a release of a dirty bucket
        // dropped. A freshly written store is entirely dirty, so without clearing it every release
        // here is refused and frees zero blocks -- identically at every range, which would read as
        // the release unit being range-independent.
        //
        // NEITHER `flush_shard_index` NOR `dump_index_catalog` CLEARS IT. Both were tried and both
        // left one `bucket_dirty` refusal: `refresh_one_bucket_runtime_flags` sets the flag as
        // `bucket.dirty() | any_block_dirty`, an OR that never clears. What does clear it is the
        // clear-dirty-on-load contract in `persistence.rs` -- a reloaded block comes back
        // `dirty = false` -- so the store is written, flushed, dropped and reopened.
        let blocks_released = {
            let dir = tempfile::tempdir().expect("tempdir");
            {
                let engine = engine_on(dir.path());
                load_on(&engine, end_routing_bucket);
                let _ = seed_routed(&engine, LARGE);
                engine.flush_shard_index(1);
                engine.unload_shard(1);
            }
            let engine = engine_on(dir.path());
            load_on(&engine, end_routing_bucket);
            engine.shards.with_state_mut(1, |state| {
                let shard = state.expect("shard 1");
                let widest_bucket = shard
                    .bucket_index
                    .bucket_map
                    .iter()
                    .max_by_key(|(_, bucket)| bucket.block_index.len())
                    .map(|(routing_bucket, _)| *routing_bucket)
                    .expect("a written store has a bucket");
                let held = shard
                    .bucket_index
                    .bucket_map
                    .get(&widest_bucket)
                    .map(|bucket| bucket.block_index.len())
                    .unwrap_or_default();
                let released = crate::engine::storage_bucket_internals::release_bucket_blocks(
                    shard,
                    &[widest_bucket],
                );
                assert_eq!(
                    0, released.refused_buckets,
                    "on 0..{end_routing_bucket} the release of bucket {widest_bucket} (holding \
                     {held} blocks) was refused {} time(s): {:?}. A refused release frees zero blocks \
                     at every range, which would read as the release unit not moving with the fill",
                    released.refused_buckets, released.refusals
                );
                released.released_blocks
            })
        };

        let label = if end_routing_bucket == WIDE_END {
            "0..u32::MAX (shipped)".to_string()
        } else {
            format!("0..{end_routing_bucket}")
        };
        println!(
            "  {label:<24} fill p50 {fill_p50:>4} MAX {fill_max:>4} | {dirty_buckets_len} dirty \
             buckets over {dirty_keys} dirty keys | a one-bucket dump drains {drained} keys | a \
             one-bucket release frees {blocks_released} blocks",
        );
        observed.insert(
            end_routing_bucket,
            (drained, blocks_released, dirty_buckets_len, fill_max),
        );
    }

    // THE SHIPPED DEFAULT IS THE FINEST UNIT THERE IS: one key, one block.
    let (wide_drained, wide_released, _, wide_max) =
        *observed.get(&WIDE_END).expect("the wide arm ran");
    assert_eq!(
        1, wide_max,
        "the shipped default's widest bucket holds {wide_max} blocks, so it is not the one-block \
         shape the rest of this test compares against"
    );
    assert_eq!(
        1, wide_drained,
        "on the shipped default a dump of one bucket drained {wide_drained} keys, not one"
    );
    assert_eq!(
        1, wide_released,
        "on the shipped default a release of one bucket freed {wide_released} blocks, not one"
    );

    // AND EVERY CANDIDATE COARSENS BOTH, monotonically: the narrower the range the deeper the
    // fill and the coarser the unit.
    let mut previous: Option<(u32, usize, usize)> = None;
    for candidate in CANDIDATES {
        let (drained, released, _, _) = *observed.get(&candidate).expect("candidate ran");
        assert!(
            drained > wide_drained && released > wide_released,
            "0..{candidate} drains {drained} keys and releases {released} blocks a bucket against \
             the shipped default's {wide_drained} and {wide_released}. If a candidate did not \
             coarsen either unit then it did not fill a bucket and this whole section is vacuous"
        );
        if let Some((wider, wider_drained, wider_released)) = previous {
            assert!(
                drained <= wider_drained && released <= wider_released,
                "0..{candidate} drains {drained} keys and releases {released} blocks against \
                 0..{wider}'s {wider_drained} and {wider_released}, yet 0..{candidate} is the \
                 WIDER range and therefore the shallower fill"
            );
        }
        previous = Some((candidate, drained, released));
    }

    let (narrow_drained, narrow_released, _, _) =
        *observed.get(&CANDIDATES[0]).expect("narrowest ran");
    println!(
        "  the write-path and release price of the fill at {LARGE} records: a one-bucket dump \
         drains {wide_drained} key and a release frees {wide_released} block on the shipped \
         default, against {narrow_drained} keys and {narrow_released} blocks at 0..{} -- both \
         units coarsen by exactly the fill",
        CANDIDATES[0]
    );
}

// =============================================================================================
// 5. THE CONTROL ON THE EXPLANATION
// =============================================================================================

/// THE WORKLOAD WHERE THE MECHANISM PREDICTS NO EFFECT, AND THERE IS NONE.
///
/// Everything above is attributed to one mechanism: the range width is the MODULUS, so narrowing
/// it maps more object keys onto one bucket. That explanation makes a falsifiable prediction in
/// the other direction -- a store whose blocks all share ONE OBJECT KEY cannot be regrouped by any
/// range, because `block_routing_bucket` takes the object key and never the element name while the
/// block handle `stable_block_object_id(shard, kind, key)` takes both. One key is one
/// bucket at every range.
///
/// So this seeds a single container key with many element name blocks and sweeps the same five ranges
/// over it. If the byte and fill figures moved here too, the mechanism named above would not be
/// the mechanism and the sweep would be measuring something else.
///
/// rust-internal: reads the engine's own placement functions, no product behaviour
#[test]
#[ignore = "seeds five container stores; run by name"]
fn narrowing_the_range_changes_nothing_for_a_store_whose_blocks_share_one_object_key() {
    const MEMBERS: usize = 2_000;
    let mut observed: BTreeMap<u32, (usize, usize, usize)> = BTreeMap::new();

    for end_routing_bucket in swept_ranges() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = engine_on(dir.path());
        load_on(&engine, end_routing_bucket);
        run_batch(
            &engine,
            (0..MEMBERS)
                .map(|f| Command::HashSet {
                    key: "one-container".to_string(),
                    field: format!("f{f}"),
                    value: vec![b'v'; 32],
                })
                .collect(),
        );
        let hist = blocks_per_bucket(&engine);
        let arms = block_index_arms(&engine);
        let label = if end_routing_bucket == WIDE_END {
            "0..u32::MAX (shipped)".to_string()
        } else {
            format!("0..{end_routing_bucket}")
        };
        println!(
            "  {label:<24} {} occupied buckets, {} blocks, p50 {} MAX {} | arms E{} O{} M{}",
            hist.buckets(),
            hist.blocks(),
            hist.percentile(0.50),
            hist.max(),
            arms.0,
            arms.1,
            arms.2
        );
        observed.insert(end_routing_bucket, (hist.buckets(), hist.blocks(), hist.max()));
    }

    // NON-VACUITY FIRST: the fixture has to have written blocks, or "no effect" is the effect of
    // an empty store.
    let (_, wide_blocks, wide_max) = *observed.get(&WIDE_END).expect("the wide arm ran");
    assert!(
        wide_blocks >= MEMBERS,
        "the container arm wrote {wide_blocks} blocks for {MEMBERS} element names; an absent effect \
         over an empty store is not a control"
    );
    assert!(
        wide_max > 1,
        "the container arm's widest bucket holds {wide_max} block, so the element names did not share \
         a bucket even on the shipped default and this control is not the shape it names"
    );

    // AND THE PREDICTION: identical at every range, element for element.
    for end_routing_bucket in swept_ranges() {
        let (buckets, blocks, max) = *observed.get(&end_routing_bucket).expect("arm ran");
        assert_eq!(
            (1, wide_blocks, wide_max),
            (buckets, blocks, max),
            "on 0..{end_routing_bucket} a store of one object key occupied {buckets} buckets \
             holding {blocks} blocks with a widest of {max}, against the shipped default's 1 \
             bucket, {wide_blocks} blocks, widest {wide_max}. Routing takes the object key and \
             never the element name, so the range cannot split one key -- if it did here, the \
             mechanism every figure in this module is attributed to is not the mechanism"
        );
    }
    println!(
        "  the control holds: one object key is one bucket holding {wide_blocks} blocks at all {} \
         ranges, so the sweep's effect is the modulus over OBJECT KEYS and nothing else",
        swept_ranges().len()
    );
}

// =============================================================================================
// 6. THE MIGRATION -- DRIVEN, NOT ARGUED
// =============================================================================================

use crate::engine::routing_range_stamp::{
    read_routing_range_stamp, routing_range_stamp_path, ROUTING_RANGE_UNSTAMPED,
};

/// The index directory `engine_on` hands the engine, and therefore where the stamp lives.
fn index_dir_of(dir: &std::path::Path) -> std::path::PathBuf {
    dir.join("indexes")
}

/// Load, returning the status rather than asserting it -- the refusal arms need to read it.
fn try_load_on(engine: &TemporalEngine, end_routing_bucket: u32) -> crate::types::Status {
    engine
        .load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "routing-range-default".to_string(),
            shard_uri: "local://routing-range-default/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        })
        .status
}

/// Every bucket that holds a block, with the block HANDLES it holds. A key set cannot see a lost
/// element name; this can.
fn bucket_handle_sets(engine: &TemporalEngine) -> BTreeMap<u32, BTreeSet<u64>> {
    engine.shards.with_state(1, |state| {
        let shard = state.expect("shard is loaded");
        let mut contents: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
        for (routing_bucket, bucket) in &shard.bucket_index.bucket_map {
            let handles: BTreeSet<u64> = bucket.block_index.iter().map(|(handle, _)| *handle).collect();
            if handles.is_empty() {
                continue;
            }
            contents.insert(*routing_bucket, handles);
        }
        contents
    })
}

/// A STORE BUILT ON THE OLD DEFAULT IS REFUSED UNDER THE NEW ONE, LOUDLY AND BEFORE THE DECODE.
///
/// THIS IS THE ASSERTION THE DEFAULT MOVE RESTS ON. Measured on the build before the stamp existed:
/// a store of 2,000 routed keys written on the whole keyspace and reopened on `0..1023` came back
/// with 2,000 of 2,000 blocks filed in buckets ABOVE the shard's own end -- every record readable,
/// and every block outside the dump's bucket selection, eviction's victim sampling, the reclaim floor
/// and the release pass. Nothing failed, nothing logged, and a per-bucket sweep simply never saw the
/// data again.
///
/// So the refusal is asserted at four levels, because "it returned an error" would hold for the
/// wrong error:
///
///   1. the load is NOT ok;
///   2. the code is exactly `routing_range_mismatch` -- a different code is a different finding;
///   3. the message names BOTH ranges and the stamp file, because an operator who cannot see which
///      two ranges disagree cannot act on it; and
///   4. the shard is NOT in the served map afterwards -- a refusal that still installed the shard
///      would be a warning wearing an error's clothes.
///
/// rust-internal: drives the engine's own load path, no product behaviour
#[test]
fn a_store_built_on_the_old_default_is_refused_under_the_new_default() {
    const RECORDS: usize = 200;
    let dir = tempfile::tempdir().expect("tempdir");

    // PHASE ONE: build it on the old default, the range every store on disk today was built on.
    let keys = {
        let engine = engine_on(dir.path());
        load_on(&engine, OLD_DEFAULT_END_ROUTING_BUCKET);
        let keys = seed_routed(&engine, RECORDS);
        assert_eq!(
            RECORDS,
            read_back(&engine, &keys),
            "the write arm cannot read its own store, so the refusal below would be over a store \
             that never worked"
        );
        engine.flush_shard_index(1);
        engine.unload_shard(1);
        keys
    };

    // THE FIXTURE'S OWN PRECONDITION: the store really was stamped with the old range. Without
    // this the refusal below could be firing for a missing stamp instead of a disagreeing one.
    let stamped = read_routing_range_stamp(&index_dir_of(dir.path()), 1)
        .expect("phase one stamped the store it created");
    assert_eq!(
        (OLD_DEFAULT_START_ROUTING_BUCKET, OLD_DEFAULT_END_ROUTING_BUCKET),
        (stamped.start_routing_bucket, stamped.end_routing_bucket),
        "phase one recorded {stamped:?}, not the old default it was loaded on"
    );

    // PHASE TWO: open it on the new default.
    let engine = engine_on(dir.path());
    let status = try_load_on(&engine, crate::DEFAULT_END_ROUTING_BUCKET);
    println!(
        "  built on 0..{OLD_DEFAULT_END_ROUTING_BUCKET}, opened on \
         0..{}: ok={} code={} message={}",
        crate::DEFAULT_END_ROUTING_BUCKET,
        status.ok,
        status.code,
        status.message
    );

    assert!(
        !status.ok,
        "a store built on 0..{OLD_DEFAULT_END_ROUTING_BUCKET} loaded successfully on \
         0..{}. Its blocks are filed under nine-figure buckets the shard does not hold; the load \
         has to refuse, because nothing re-files them and every record still reads",
        crate::DEFAULT_END_ROUTING_BUCKET
    );
    assert_eq!(
        "routing_range_mismatch", status.code,
        "the load was refused with code `{}`, not `routing_range_mismatch`. A refusal for another \
         reason is a different finding and this test would be passing on it",
        status.code
    );
    for expected in [
        OLD_DEFAULT_END_ROUTING_BUCKET.to_string(),
        crate::DEFAULT_END_ROUTING_BUCKET.to_string(),
        "routing-range.json".to_string(),
    ] {
        assert!(
            status.message.contains(&expected),
            "the refusal message does not contain `{expected}`: {}. An operator who cannot see \
             which two ranges disagree, and where the built one is recorded, cannot act on it",
            status.message
        );
    }
    assert!(
        !engine.shards.with_state(1, |state| state.is_some()),
        "the load was refused and the shard is in the served map anyway, so the refusal is a \
         warning rather than a refusal"
    );

    // AND THE STORE IS STILL LOADABLE ON ITS OWN RANGE -- the refusal is not a brick.
    let status = try_load_on(&engine, OLD_DEFAULT_END_ROUTING_BUCKET);
    assert!(
        status.ok,
        "the same store could not be reopened on the range it was built on: {status:?}. A refusal \
         that leaves no way back is worse than the silence it replaced"
    );
    assert_eq!(
        RECORDS,
        read_back(&engine, &keys),
        "reopened on its own range, the store served fewer than {RECORDS} records"
    );
}

/// A STORE BUILT ON THE NEW DEFAULT ROUND-TRIPS, WHOLE.
///
/// The partner of the refusal above, and the arm that says the new default is a working
/// configuration rather than one the refusal merely protects. Asserted at three levels: every
/// record readable, every block present HANDLE FOR HANDLE, and every occupied bucket INSIDE the
/// range -- the third because "the records are readable" held even in the silent-stranding state
/// this change exists to remove.
///
/// rust-internal: drives the engine's own restart, no product behaviour
#[test]
fn a_store_built_on_the_new_default_round_trips_whole() {
    const RECORDS: usize = 200;
    let dir = tempfile::tempdir().expect("tempdir");
    let end = crate::DEFAULT_END_ROUTING_BUCKET;

    let (keys, handles_before, buckets_before) = {
        let engine = engine_on(dir.path());
        load_on(&engine, end);
        let keys = seed_routed(&engine, RECORDS);
        assert_eq!(RECORDS, read_back(&engine, &keys), "the write arm cannot read itself back");
        let before = bucket_handle_sets(&engine);
        let handles: BTreeSet<u64> = before.values().flatten().copied().collect();
        assert_eq!(
            RECORDS,
            handles.len(),
            "the store went in holding {} blocks for {RECORDS} keys",
            handles.len()
        );
        engine.flush_shard_index(1);
        engine.unload_shard(1);
        (keys, handles, before.len())
    };

    let engine = engine_on(dir.path());
    let status = try_load_on(&engine, end);
    assert!(status.ok, "a store built on 0..{end} could not be reopened on 0..{end}: {status:?}");

    let readable = read_back(&engine, &keys);
    let after = bucket_handle_sets(&engine);
    let handles_after: BTreeSet<u64> = after.values().flatten().copied().collect();
    let outside: Vec<u32> = after.keys().copied().filter(|bucket| *bucket > end).collect();
    println!(
        "  built and reopened on 0..{end}: {readable}/{RECORDS} readable, {} block handles, \
         {buckets_before} buckets -> {} buckets, {} occupied above the shard's end",
        handles_after.len(),
        after.len(),
        outside.len()
    );

    assert_eq!(RECORDS, readable, "{readable} of {RECORDS} records came back");
    assert_eq!(
        handles_before, handles_after,
        "{} block handles went in and {} came back; {} are in one and not the other",
        handles_before.len(),
        handles_after.len(),
        handles_before.symmetric_difference(&handles_after).count()
    );
    assert!(
        outside.is_empty(),
        "{} buckets are occupied above the shard's end on a store built and read on the same \
         range: {outside:?}. Those blocks are outside every per-bucket sweep the shard runs",
        outside.len()
    );
    assert!(
        after.len() <= (end as usize) + 1,
        "the store occupies {} buckets, more than the {} the range has",
        after.len(),
        (end as usize) + 1
    );
}

/// A STORE WITH STATE AND NO ROUTING-RANGE STAMP IS REFUSED, AND THE REMEDY IN THE MESSAGE WORKS.
///
/// This arm used to ADOPT the whole keyspace instead of refusing, on the reasoning that the whole
/// keyspace "was the ONLY default a store could have been built on". True of the DEFAULT, false of
/// the CONFIGURATION: `TS_SHARD_END_ROUTING_BUCKET` is documented and `docs/runtime_tuning.md` told
/// operators to set it before the first ingest. So a store built narrow before the stamp existed was
/// adopted onto the whole keyspace and silently mis-ranged -- 600 of 600 blocks, measured.
///
/// AN INFERENCE WAS CONSIDERED AND DECLINED. A store built on `0..1023` has every bucket at or below
/// 1023 and a whole-keyspace store spreads over 4.29e9, so `max(bucket_map.keys())` separates them
/// almost always -- and ALMOST is the problem. A whole-keyspace store whose keys all fall below 1024
/// is indistinguishable from a narrow one, at about 2.4e-7 for a single key. A wrong inference is
/// silent, and silence is the defect this whole file exists to remove, so the arm refuses instead.
///
/// FOUR LEVELS, because "it returned an error" would hold for the wrong error:
///
///   1. the load is NOT ok;
///   2. the code is exactly `routing_range_unstamped` -- NOT `routing_range_mismatch`, because the
///      remedies differ: a mismatch means the range is known and the configuration is wrong;
///   3. the message names the file that would record the range, since that is the whole remedy; and
///   4. the shard is NOT in the served map -- a refusal that still installed it would be a warning.
///
/// AND TWO CONTROLS, because a gate that fires everywhere is not a gate: the same store loads and
/// serves every record with its stamp present, and a genuinely new store is still stamped and
/// served rather than refused.
///
/// rust-internal: drives the engine's own load path, no product behaviour
#[test]
fn a_store_that_predates_the_stamp_is_refused_rather_than_adopted_onto_a_guessed_range() {
    const RECORDS: usize = 200;
    let dir = tempfile::tempdir().expect("tempdir");

    // PHASE ONE: an ordinary store on the shipped default, which stamps itself.
    let keys = {
        let engine = engine_on(dir.path());
        load_on(&engine, crate::DEFAULT_END_ROUTING_BUCKET);
        let keys = seed_routed(&engine, RECORDS);
        assert_eq!(
            RECORDS,
            read_back(&engine, &keys),
            "the write arm cannot read its own store, so every verdict below is over a store that \
             never worked"
        );
        engine.flush_shard_index(1);
        engine.unload_shard(1);
        keys
    };
    let index_dir = index_dir_of(dir.path());

    // CONTROL ONE: WITH the stamp, this store loads and serves. Establishing this FIRST means a
    // refusal below cannot be the store simply being broken.
    {
        let engine = engine_on(dir.path());
        let status = try_load_on(&engine, crate::DEFAULT_END_ROUTING_BUCKET);
        assert!(
            status.ok,
            "the stamped store did not load on the range it was built on: {status:?}"
        );
        assert_eq!(
            RECORDS,
            read_back(&engine, &keys),
            "the stamped store served fewer than {RECORDS} records"
        );
        engine.unload_shard(1);
    }

    // Now make it a pre-stamp store: remove the file, which is byte-for-byte what a build older
    // than the stamp left behind.
    let stamp_path = routing_range_stamp_path(&index_dir, 1);
    let saved = std::fs::read(&stamp_path).expect("the stamp exists to be saved");
    std::fs::remove_file(&stamp_path).expect("the stamp is removable");
    assert!(
        read_routing_range_stamp(&index_dir, 1).is_none(),
        "the stamp still reads back after removal, so the refusal below would be over a stamped \
         store and would be testing nothing"
    );

    // THE REFUSAL.
    let engine = engine_on(dir.path());
    let status = try_load_on(&engine, crate::DEFAULT_END_ROUTING_BUCKET);
    println!(
        "  unstamped store with state on disk, opened on 0..{}: ok={} code={} message={}",
        crate::DEFAULT_END_ROUTING_BUCKET,
        status.ok,
        status.code,
        status.message
    );
    assert!(
        !status.ok,
        "an unstamped store with {RECORDS} records on disk loaded successfully. The load has \
         nothing on hand that establishes the range its blocks are filed under, so it must not \
         adopt one"
    );
    assert_eq!(
        ROUTING_RANGE_UNSTAMPED, status.code,
        "refused with code `{}` rather than `{ROUTING_RANGE_UNSTAMPED}`. A mismatch code would \
         tell an operator to correct a range, and there is no range here to correct to",
        status.code
    );
    assert!(
        status.message.contains("routing-range.json"),
        "the refusal does not name the file that records the range: {}. That file IS the remedy, \
         so a message without it leaves an operator nothing to do",
        status.message
    );
    assert!(
        !engine.shards.with_state(1, |state| state.is_some()),
        "the load was refused and the shard is in the served map anyway, so the refusal is a \
         warning wearing an error's clothes"
    );

    // THE REMEDY THE MESSAGE PROMISES, DRIVEN. The message tells an operator to write the stamp if
    // the range is known. If that did not actually recover the store the instruction would be a
    // lie, and this is the only place that can catch it.
    std::fs::write(&stamp_path, &saved).expect("the stamp is writable by hand");
    let status = try_load_on(&engine, crate::DEFAULT_END_ROUTING_BUCKET);
    assert!(
        status.ok,
        "after writing the stamp the message asks for, the store still did not load: {status:?}. \
         The refusal would then be a brick rather than a remedy"
    );
    assert_eq!(
        RECORDS,
        read_back(&engine, &keys),
        "the recovered store served fewer than {RECORDS} records, so the remedy restores the load \
         without restoring the data"
    );

    // CONTROL TWO: a genuinely new store -- no stamp AND no state -- is still stamped and served.
    // This is the arm that says the refusal keys on STATE, not merely on the stamp's absence.
    let fresh = tempfile::tempdir().expect("tempdir");
    let engine = engine_on(fresh.path());
    let status = try_load_on(&engine, crate::DEFAULT_END_ROUTING_BUCKET);
    assert!(
        status.ok,
        "a brand-new store with no stamp and nothing on disk was refused: {status:?}. The refusal \
         must key on having STATE whose range is unknown, or no store could ever be created"
    );
    let stamped = read_routing_range_stamp(&index_dir_of(fresh.path()), 1)
        .expect("a new store records the range it was created on");
    assert_eq!(
        (0, crate::DEFAULT_END_ROUTING_BUCKET),
        (stamped.start_routing_bucket, stamped.end_routing_bucket),
        "a new store recorded {stamped:?} rather than the range it was asked for"
    );
}

/// A FRESH STORE IS STAMPED WITH THE RANGE IT IS CREATED ON, WHATEVER THAT RANGE IS.
///
/// The fourth case, and the one that makes the other three decidable. Driven at three ranges, one
/// of which is the new default and one of which is the old, so the stamp cannot be a constant.
///
/// rust-internal: drives the engine's own load path, no product behaviour
#[test]
fn a_fresh_store_is_stamped_with_the_range_it_is_created_on() {
    for end_routing_bucket in [
        crate::DEFAULT_END_ROUTING_BUCKET,
        255,
        OLD_DEFAULT_END_ROUTING_BUCKET,
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(
            read_routing_range_stamp(&index_dir_of(dir.path()), 1).is_none(),
            "a fresh temporary directory already carries a stamp, so this arm is not over a new \
             store"
        );
        let engine = engine_on(dir.path());
        let status = try_load_on(&engine, end_routing_bucket);
        assert!(status.ok, "a new store could not be created on 0..{end_routing_bucket}: {status:?}");
        let stamped = read_routing_range_stamp(&index_dir_of(dir.path()), 1)
            .unwrap_or_else(|| panic!("a new store on 0..{end_routing_bucket} was not stamped"));
        println!("  new store on 0..{end_routing_bucket} stamped {stamped:?}");
        assert_eq!(
            (0, end_routing_bucket),
            (stamped.start_routing_bucket, stamped.end_routing_bucket),
            "a new store created on 0..{end_routing_bucket} was stamped {stamped:?}"
        );
    }
}

/// THE CONVENIENCE LOAD IS DELIBERATELY NOT THE PRODUCTION DEFAULT, AND THAT IS HELD HERE.
///
/// `Engine::load_shard` keeps the whole keyspace while `startup_load_shard_request` now defaults to
/// [`crate::DEFAULT_END_ROUTING_BUCKET`]. The divergence is intended -- several hundred fixtures
/// call the convenience and the range decides which arm of `BlockIndexMap` every one of them
/// exercises -- but an intended divergence and a forgotten one look identical in the source, so it
/// is asserted with the reason attached.
///
/// #1959 measured "almost every bucket holds exactly one block" off a fixture on the convenience
/// load and read it as a property of the workload. At the whole keyspace the modulus is 4.29
/// billion and no workload can do otherwise, which is why this is worth a guard rather than a
/// comment.
///
/// rust-internal: reads the engine's own defaults, no product behaviour
#[test]
fn the_convenience_load_is_deliberately_not_the_production_default() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = engine_on(dir.path());
    engine.load_shard(1);
    let convenience = {
        engine.shards.with_state(1, |shard| shard.expect("shard 1 is loaded").routing_range())
    };
    println!(
        "  Engine::load_shard gives {convenience:?}; the production default end is {}",
        crate::DEFAULT_END_ROUTING_BUCKET
    );
    assert_eq!(
        (OLD_DEFAULT_START_ROUTING_BUCKET, OLD_DEFAULT_END_ROUTING_BUCKET),
        convenience,
        "`Engine::load_shard` now gives {convenience:?}. If it has been moved onto the production \
         default, every fixture that calls it has changed which `BlockIndexMap` arm it exercises \
         and each one needs examining rather than retargeting -- and this guard's own doc comment, \
         and `load_shard`'s, are now wrong"
    );
    assert_ne!(
        OLD_DEFAULT_END_ROUTING_BUCKET,
        crate::DEFAULT_END_ROUTING_BUCKET,
        "the production default is still the whole keyspace, so the divergence this guard records \
         does not exist and the sweep in this module changed nothing"
    );
}

/// THE STAMP DECIDES ON THE RANGE AND NOTHING ELSE -- the unit table for the four cases.
///
/// The three tests above drive the engine end to end, which is the right level for a behaviour
/// change but a coarse one for a four-case decision: each of them exercises one case, and a case
/// that stopped being reachable would simply stop being tested. This drives
/// `decide_routing_range` directly over all four, including the one the engine tests cannot
/// easily produce -- a stamp present, disagreeing, over a store with NO on-disk state -- and
/// asserts the ORDER of the cases: a disagreeing stamp refuses whether or not there are blocks.
///
/// rust-internal: drives the engine's own decision function, no product behaviour
#[test]
fn the_routing_range_decision_covers_its_four_cases_in_the_right_order() {
    use crate::engine::routing_range_stamp::{
        decide_routing_range, store_has_on_disk_state, write_routing_range_stamp,
        RoutingRangeDecision, RoutingRangeStamp,
    };

    // CASE 4: nothing on disk at all -- a new store takes the range it is asked for.
    let dir = tempfile::tempdir().expect("tempdir");
    let index_dir = dir.path().join("indexes");
    std::fs::create_dir_all(&index_dir).expect("index dir");
    assert!(
        !store_has_on_disk_state(&index_dir, 1),
        "an empty index directory reports on-disk state, so every case below is misclassified"
    );
    assert_eq!(
        RoutingRangeDecision::Load {
            start_routing_bucket: 0,
            end_routing_bucket: 1023,
            write_stamp: true,
            index_bound: false,
        },
        decide_routing_range(&index_dir, 1, 0, 1023),
        "a new store was not given the range it asked for"
    );

    // CASE 3: on-disk state, no stamp -- REFUSED. The range is not recoverable, so the load
    // cannot be right about it and does not guess.
    std::fs::write(index_dir.join("shard-1.index.json"), b"{}").expect("write a base index");
    assert!(
        store_has_on_disk_state(&index_dir, 1),
        "a base index file on disk is not reported as on-disk state"
    );
    match decide_routing_range(&index_dir, 1, 0, 1023) {
        RoutingRangeDecision::Refuse { code, message } => {
            assert_eq!(
                ROUTING_RANGE_UNSTAMPED, code,
                "an unstamped store was refused with code `{code}`, not \
                 `{ROUTING_RANGE_UNSTAMPED}`. The mismatch code means the range is KNOWN and the \
                 configuration is wrong, which is a different remedy"
            );
            assert!(
                message.contains("routing-range.json"),
                "the refusal does not name the file that would record the range: {message}"
            );
        }
        other => panic!(
            "an unstamped store with state on disk was not refused: {other:?}. This arm used to \
             ADOPT the whole keyspace, which silently mis-ranged every store built narrow before \
             the stamp existed"
        ),
    }
    // AND ASKING FOR THE OLD DEFAULT IS REFUSED TOO, which is the half most likely to be lost in a
    // rewrite. The old behaviour treated a request for the whole keyspace as agreeing with what it
    // assumed the store was built on, so that request loaded where every other one was overridden.
    // There is nothing to agree WITH now: an absent stamp is absent whatever is asked for.
    match decide_routing_range(
        &index_dir,
        1,
        OLD_DEFAULT_START_ROUTING_BUCKET,
        OLD_DEFAULT_END_ROUTING_BUCKET,
    ) {
        RoutingRangeDecision::Refuse { code, .. } => assert_eq!(
            ROUTING_RANGE_UNSTAMPED, code,
            "refused with `{code}` rather than `{ROUTING_RANGE_UNSTAMPED}`"
        ),
        other => panic!(
            "an unstamped store asked for the OLD DEFAULT was not refused: {other:?}. A store \
             built narrow before the stamp existed would load on the whole keyspace exactly as it \
             did before this change"
        ),
    }

    // CASE 3 AGAIN, THROUGH THE OTHER DOOR: a store with NO base index but durable bucket dump
    // manifests. A load recovers from those, so such a store is not new -- and this arm exists
    // because a mutation survived without it. Replacing the manifest check with `false` passed
    // every other test in this module: the base-index half was asserted and the manifest half was
    // not, so a store recoverable only from its manifests would have been called new and stamped
    // with whatever range it was asked for.
    std::fs::remove_file(index_dir.join("shard-1.index.json")).expect("removable");
    assert!(
        !store_has_on_disk_state(&index_dir, 1),
        "with the base index removed and no manifests yet, the store still reports on-disk state, \
         so the arm below would pass for the wrong reason"
    );
    let manifest_dir = index_dir.join("slot-dumps").join("shard-1");
    std::fs::create_dir_all(&manifest_dir).expect("manifest dir");
    std::fs::write(manifest_dir.join("dump-0001.manifest"), b"{}").expect("write a manifest");
    assert!(
        store_has_on_disk_state(&index_dir, 1),
        "a shard with a durable bucket dump manifest and no base index is not reported as having \
         on-disk state. A load recovers from those manifests, so such a store is NOT new, and \
         calling it new stamps it with the range it was asked for instead of the range it was \
         built on"
    );
    match decide_routing_range(&index_dir, 1, 0, 1023) {
        RoutingRangeDecision::Refuse { code, .. } => assert_eq!(
            ROUTING_RANGE_UNSTAMPED, code,
            "a store recoverable only from its dump manifests was refused with `{code}` rather \
             than `{ROUTING_RANGE_UNSTAMPED}`"
        ),
        other => panic!(
            "a store recoverable only from its dump manifests was not refused: {other:?}. It has \
             state and no stamp, so its range is no more recoverable than one with a base index"
        ),
    }
    // Put the base index back so the cases below are over the shape they describe.
    std::fs::write(index_dir.join("shard-1.index.json"), b"{}").expect("write a base index");
    std::fs::remove_file(manifest_dir.join("dump-0001.manifest")).expect("removable");

    // CASE 1: a stamp that agrees -- load, write nothing.
    write_routing_range_stamp(
        &index_dir,
        1,
        RoutingRangeStamp {
            start_routing_bucket: 0,
            end_routing_bucket: 1023,
        },
    )
    .expect("stamp is writable");
    assert_eq!(
        RoutingRangeDecision::Load {
            start_routing_bucket: 0,
            end_routing_bucket: 1023,
            write_stamp: false,
            index_bound: false,
        },
        decide_routing_range(&index_dir, 1, 0, 1023),
        "an agreeing stamp did not load cleanly"
    );

    // CASE 2: a stamp that disagrees -- REFUSE. Both directions, because narrowing and widening
    // are not the same hazard and neither is safe: widening leaves blocks inside the new range but
    // routes every new write to a different bucket than a re-read would compute from the key.
    for (requested_start, requested_end) in [(0, 255), (0, OLD_DEFAULT_END_ROUTING_BUCKET), (1, 1023)] {
        match decide_routing_range(&index_dir, 1, requested_start, requested_end) {
            RoutingRangeDecision::Refuse { code, message } => {
                assert_eq!(
                    "routing_range_mismatch", code,
                    "a DISAGREEING stamp was refused with `{code}`; the two refusals have \
                     different remedies and must keep different codes"
                );
                assert!(
                    message.contains("1023") && message.contains(&requested_end.to_string()),
                    "the refusal for {requested_start}..{requested_end} names neither the stamped \
                     range nor the requested one: {message}"
                );
            }
            other => panic!(
                "a stamp of 0..1023 did not refuse a request for \
                 {requested_start}..{requested_end}: {other:?}"
            ),
        }
    }

    // AND A DISAGREEING STAMP REFUSES EVEN WITH NO BLOCKS ON DISK -- the order of the cases, which
    // the engine tests above cannot show. If the on-disk-state check ran first, an empty store
    // would silently adopt whatever it was asked for and lose its claim on the range.
    std::fs::remove_file(index_dir.join("shard-1.index.json")).expect("removable");
    assert!(
        !store_has_on_disk_state(&index_dir, 1),
        "the base index is still reported after being removed"
    );
    assert!(
        matches!(
            decide_routing_range(&index_dir, 1, 0, 255),
            RoutingRangeDecision::Refuse { .. }
        ),
        "with no blocks on disk a disagreeing stamp stopped refusing, so the stamp check does not \
         run before the on-disk-state check"
    );
}

// =============================================================================================
// 5. WHAT THE ROUTING BUCKET COST A RECORD, AT BOTH RANGES AND IN BOTH COLUMNS
// =============================================================================================

/// THE ADDRESSES A RECORD IS RESIDENT IN, COUNTED, AT BOTH RANGES -- AND WHAT EIGHT BYTES OFF EACH
/// IS WORTH.
///
/// `BlockAddress` went 32 bytes to 24: `routing_bucket` stopped being a field (a block's bucket is
/// `block_routing_bucket(object_key, ..)` over the range the store is stamped with) and `block_id`
/// narrowed from 32 bits to 16. NEITHER is worth anything alone -- 29 - 4 = 25 and 29 - 2 = 27, both
/// of which round back to 32 -- and together they shed six and cross to 24.
/// `block_store::address_size_tests::every_byte_of_a_block_address_is_accounted_for` asserts both
/// counterfactuals; this measures what the step is worth on a store.
///
/// # WHY A COUNT TIMES A WIDTH, AND NOT A BEFORE-AND-AFTER
///
/// One binary holds one width. So the per-record saving is reported as the COUNTED number of live
/// addresses a record is resident in, times the width the struct measurably lost -- and both factors
/// are measurements. The count comes from walking the shard, the width from `size_of`. The byte
/// columns below are what anchors it: they are what the allocator actually handed over for the map
/// those addresses live in, so an arm where the addresses were not resident could not report them.
///
/// # ONE INSTRUMENT, BOTH COLUMNS
///
/// `alloc_bytes` is what the caller asked for; `chunk_bytes` reads `malloc_usable_size` and charges
/// what the allocator handed over. A width change moves the request column by construction and the
/// chunk column only if it crosses a rounding step, so reporting one without the other would let a
/// saving that the allocator rounds straight back be published as a saving.
///
/// # THE CONTROL ON THE MECHANISM
///
/// The allocation CALL count per record must NOT move with a width change: narrowing a struct held
/// inline changes how many bytes a container asks for, never how many times it asks. That is asserted
/// against the arms of this sweep rather than against a remembered figure -- every arm at one corpus
/// size must agree on calls per record to within the bucket-count effect the sweep itself is about,
/// and the two ranges are reported side by side so a reader can see which term moved.
///
/// rust-internal: reads the engine's own index, no product behaviour
#[cfg(feature = "alloc-probe")]
#[test]
#[ignore = "seeds four stores up to 40,000 records each; run by name"]
fn what_the_narrower_address_is_worth_a_record_at_both_ranges_and_in_both_columns() {
    /// Every live address a record is resident in, counted rather than assumed to be two.
    fn resident_addresses(engine: &TemporalEngine) -> (usize, usize, usize) {
        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard 1");
            let in_model_maps = shard.strings().len()
                + shard.bucket_index.hashes.values().map(|fields| fields.len()).sum::<usize>()
                + shard.features().values().map(|series| series.len()).sum::<usize>()
                + shard.context_nodes().len()
                + shard.control_state_blocks().len();
            let in_bucket_index = shard
                .bucket_index
                .bucket_map
                .values()
                .map(|bucket| bucket.block_index.len())
                .sum::<usize>();
            (in_model_maps, in_bucket_index, in_model_maps + in_bucket_index)
        })
    }

    const OLD_WIDTH: usize = 32;
    let width = std::mem::size_of::<ElementEntry>();
    assert_eq!(
        24, width,
        "this measurement prices the step from {OLD_WIDTH} to 24; the address is {width} bytes"
    );

    let mut path_lengths: BTreeSet<usize> = BTreeSet::new();
    let mut rows: Vec<(usize, u32, usize, usize, u64, u64, u64)> = Vec::new();

    for records in [SMALL, LARGE] {
        for end_routing_bucket in [1023u32, WIDE_END] {
            let dir = tempfile::tempdir().expect("tempdir");
            path_lengths.insert(store_path_length(dir.path()));
            let engine = engine_on(dir.path());
            load_on(&engine, end_routing_bucket);
            let keys = seed_routed(&engine, records);
            assert_eq!(records, read_back(&engine, &keys), "the arm cannot read itself back");

            let (in_model_maps, in_bucket_index, addresses) = resident_addresses(&engine);
            assert!(
                in_model_maps > 0 && in_bucket_index > 0,
                "0..{end_routing_bucket} at {records} records: {in_model_maps} model-map and \
                 {in_bucket_index} index addresses. BOTH have to be non-zero -- there are two \
                 addresses per stored record and a census that saw one of them would halve every \
                 figure below"
            );

            let (request_bytes, chunk_bytes, allocs) = {
                engine.shards.with_state(1, |state| {
                    let shard = state.expect("shard 1");
                    let probe = Probe::start();
                    let copy = shard.bucket_index.bucket_map.clone();
                    let counts = probe.stop();
                    std::hint::black_box(&copy);
                    drop(copy);
                    (counts.alloc_bytes, counts.chunk_bytes, counts.allocs)
                })
            };
            assert!(
                request_bytes > 0 && chunk_bytes > 0 && allocs > 0,
                "0..{end_routing_bucket} at {records} records: the instrument charged \
                 {request_bytes}/{chunk_bytes} B in {allocs} calls; a zero reads as the shape being \
                 free"
            );
            rows.push((
                records,
                end_routing_bucket,
                addresses,
                in_bucket_index,
                request_bytes,
                chunk_bytes,
                allocs,
            ));
        }
    }

    // THE STORE PATH LENGTH, HELD AND STATED. Allocations move with it at about six bytes a
    // character, which has masqueraded as a result in this tree before.
    assert_eq!(
        1,
        path_lengths.len(),
        "the arms ran at {} different store path lengths ({path_lengths:?})",
        path_lengths.len()
    );
    println!(
        "  store path length held at {} characters across all {} arms",
        path_lengths.iter().next().copied().unwrap_or_default(),
        rows.len()
    );

    println!("=== what the narrower address is worth a record ===");
    for (records, end_routing_bucket, addresses, in_index, request_bytes, chunk_bytes, allocs) in
        &rows
    {
        let per_record = *addresses as f64 / *records as f64;
        let saved = per_record * (OLD_WIDTH - width) as f64;
        let label = if *end_routing_bucket == WIDE_END {
            "0..u32::MAX".to_string()
        } else {
            format!("0..{end_routing_bucket}")
        };
        println!(
            "  {records:>6} rec {label:<12} addresses {addresses:>7} ({per_record:>4.2}/rec, \
             {in_index} in the index) | was {:>7.2} B/rec of address, now {:>7.2} | SAVED \
             {saved:>5.2} B/rec | bucket map REQUEST {:>8.1} B/rec CHUNK {:>8.1} B/rec allocs \
             {:>7.4}/rec",
            per_record * OLD_WIDTH as f64,
            per_record * width as f64,
            *request_bytes as f64 / *records as f64,
            *chunk_bytes as f64 / *records as f64,
            *allocs as f64 / *records as f64,
        );
    }

    // TWO ADDRESSES A RECORD, asserted rather than restated: the figure above is a count times a
    // width, and the count is the half that can silently become one.
    for (records, end_routing_bucket, addresses, _, _, _, _) in &rows {
        let per_record = *addresses as f64 / *records as f64;
        assert!(
            per_record >= 2.0,
            "0..{end_routing_bucket} at {records} records: {per_record:.2} addresses a record. \
             There are two per stored record -- one in the model map a read resolves through, one \
             in the block-index entry -- so anything under two means a map was not walked"
        );
    }

    // THE BYTE COLUMNS HAVE TO BE BIG ENOUGH TO HOLD THE ADDRESSES THEY ARE BEING CREDITED FOR.
    // Without this the saving is arithmetic over a count that need not be resident anywhere.
    for (records, end_routing_bucket, _, in_index, request_bytes, chunk_bytes, _) in &rows {
        let address_bytes = (*in_index * width) as u64;
        assert!(
            *chunk_bytes >= address_bytes && *request_bytes >= address_bytes,
            "0..{end_routing_bucket} at {records} records: the bucket map charged \
             {request_bytes}/{chunk_bytes} B but holds {in_index} addresses at {width} B each \
             ({address_bytes} B). The saving is credited to bytes that are not in the measured \
             total."
        );
    }

    // THE CONTROL ON THE MECHANISM: a width change moves BYTES, not CALLS. The allocation count per
    // record is a function of the container arms -- how many buckets take a `Vec` -- and not of how
    // wide the inline entry is, so the two byte columns and the call column must not move together.
    for records in [SMALL, LARGE] {
        let narrow = rows
            .iter()
            .find(|row| row.0 == records && row.1 == 1023)
            .expect("narrow arm");
        let wide = rows
            .iter()
            .find(|row| row.0 == records && row.1 == WIDE_END)
            .expect("wide arm");
        println!(
            "  {records:>6} rec: allocs/rec narrow {:.4} wide {:.4}; the address width is the same \
             {width} B in both arms, so any difference here is the container arms and not the \
             struct",
            narrow.6 as f64 / records as f64,
            wide.6 as f64 / records as f64,
        );
        assert_eq!(
            narrow.2, wide.2,
            "{records} records: the two ranges hold {} and {} resident addresses. The RANGE cannot \
             change how many addresses a store holds -- it decides only which bucket each block is \
             filed in -- so a difference means the two arms did not store the same thing and the \
             per-record figures above are not comparable",
            narrow.2, wide.2
        );
    }
}

/// THE CONTROL ON THE EXPLANATION: A COMMAND THAT NAMES NO BLOCK DERIVES NO BUCKET.
///
/// The mechanism this change introduces on the serving path is one FNV-1a pass per block read, to
/// derive the bucket the read used to find stamped on the address. The claim is that it is paid PER
/// BLOCK NAMED -- so a command that names no block must pay exactly none, and that zero is the control.
/// `Command::LeaderEstablish` on a store holding NO blocks is such a workload: it carries no key,
/// there is no block for `execute`'s housekeeping to reach either, and the counter over a run of them
/// has to read 0 -- 0.00% of what the read arm pays. It can fail, and it did: run against the SEEDED
/// engine the same arm measured 1.00 an op over 11 key bytes, which is this module's own key length,
/// because `execute` does per-op work over keys the store already holds. The arm now has its own
/// empty engine, and that number is the reason it does.
///
/// AND THE OTHER TWO ARMS STATE WHERE THE COST ACTUALLY LANDS, which is the half a flattering control
/// would leave out. THIS DOCSTRING USED TO CLAIM THE WRITE ARM WAS THE ZERO, while three lines of the
/// body below asserted the write arm is NON-zero. The body was right: `append_value` has taken the
/// routing bucket as an ARGUMENT since it existed, so the write path always derived its own and this
/// change did not touch it. A guard whose prose contradicts its own assertion is the defect class
/// this campaign keeps finding -- `a_guard_can_encode_the_same_mistaken_belief_it_guards` -- and the
/// fix is a zero that can fail, not a sentence saying there is one.
///
/// rust-internal: reads the engine's own counters, no product behaviour
#[test]
#[ignore = "reads process-wide counters; run by name"]
fn a_command_that_names_no_block_derives_no_bucket_and_a_read_derives_two() {
    const RECORDS: usize = 500;

    let dir = tempfile::tempdir().expect("tempdir");
    let engine = engine_on(dir.path());
    load_on(&engine, 1023);
    let keys = seed_routed(&engine, RECORDS);

    // THE ZERO ARM FIRST, because it is the control and a control read after the thing it controls
    // is easy to fit to.
    //
    // ITS OWN ENGINE, WITH NOTHING SEEDED. A keyless command on the SEEDED engine measured 1.00
    // derivations an op over 11 key bytes -- and 11 characters is the length of this module's seeded
    // keys, so what it was measuring was `execute`'s per-op housekeeping reaching a key the store
    // already held, not the command. An empty store has no such key, which is what makes the zero
    // below a statement about the mechanism.
    let control_dir = tempfile::tempdir().expect("control tempdir");
    let control = engine_on(control_dir.path());
    load_on(&control, 1023);
    crate::engine::hashing::reset_routing_bucket_derivations();
    for index in 0..RECORDS {
        let response = control.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::LeaderEstablish,
        });
        assert!(response.status.ok, "keyless command {index}: {:?}", response.status);
    }
    let (keyless_derivations, keyless_key_bytes) =
        crate::engine::hashing::routing_bucket_derivations();

    // THE WRITE-ONLY ARM. Counters reset AFTER the seed, so what is counted is what the arm below
    // does and not what setting it up did.
    crate::engine::hashing::reset_routing_bucket_derivations();
    for index in 0..RECORDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: keys[index].clone(),
                value: vec![b'w'; 64],
            },
        });
        assert!(response.status.ok, "write {index}: {:?}", response.status);
    }
    let (write_derivations, _) = crate::engine::hashing::routing_bucket_derivations();

    // THE READ ARM, on the same store, so the two differ in nothing but the command.
    crate::engine::hashing::reset_routing_bucket_derivations();
    assert_eq!(RECORDS, read_back(&engine, &keys), "the reads must answer");
    let (read_derivations, read_key_bytes) = crate::engine::hashing::routing_bucket_derivations();

    println!("--- where the bucket derivation is paid ---");
    println!(
        "  {RECORDS} keyless commands: {keyless_derivations} derivations ({:.2}/op), \
         {keyless_key_bytes} key bytes hashed   <- THE CONTROL",
        keyless_derivations as f64 / RECORDS as f64
    );
    println!(
        "  {RECORDS} writes: {write_derivations} derivations ({:.2}/op)",
        write_derivations as f64 / RECORDS as f64
    );
    println!(
        "  {RECORDS} reads:  {read_derivations} derivations ({:.2}/op), {read_key_bytes} key bytes \
         hashed ({:.2}/op)",
        read_derivations as f64 / RECORDS as f64,
        read_key_bytes as f64 / RECORDS as f64,
    );

    // THE READ ARM IS THE DENOMINATOR: a zero here would make the ratio below 0/0.
    assert!(
        read_derivations >= RECORDS as u64,
        "{read_derivations} derivations over {RECORDS} reads. A read derives its block's bucket to \
         build the cache key, so this cannot be under one a read -- and if it is, the control below \
         is measuring nothing"
    );

    // AND THE WRITE PATH STILL DERIVES ITS OWN, which is the half that stops this being a claim that
    // the write path is free. It always did: `block_routing_bucket(key, start, end)` is what the
    // command arm hands `append_value`. What this control says is that the READ path's derivations
    // are the ones this change added, and the report states both rather than only the flattering one.
    println!(
        "  the write path's own derivations are {:.2}/op and predate this change -- `append_value` \
         has taken the bucket as an argument since it existed",
        write_derivations as f64 / RECORDS as f64
    );
    assert!(
        write_derivations > 0,
        "the write path derived no bucket at all, which would mean `append_value` is being handed \
         one from somewhere this test does not know about"
    );

    // THE CONTROL, ASSERTED. Exactly zero, and stated as a percentage of the read arm so the number
    // that matters is the one printed rather than one a reader has to compute.
    println!(
        "  the keyless arm is {:.2}% of the read arm ({keyless_derivations} against \
         {read_derivations}) -- the mechanism predicts nothing for a command that names no block",
        100.0 * keyless_derivations as f64 / read_derivations as f64
    );
    assert_eq!(
        0, keyless_derivations,
        "{keyless_derivations} bucket derivations over {RECORDS} commands that name no block, on a \
         store holding none. The mechanism this change introduces is one derivation per block named, \
         so this arm has to pay none -- a non-zero count means something derives a bucket on a path \
         with no block to derive one for, and the first version of this arm caught exactly that in \
         the fixture rather than in the engine"
    );
    assert_eq!(
        0, keyless_key_bytes,
        "the keyless arm hashed {keyless_key_bytes} key bytes, which cannot happen if it derived no \
         bucket; the two counters disagree and one of them is not counting what it says"
    );
}

/// A CANDIDATE RANGE CAN BE CHECKED AFTER STAMPING IT, WHICH IS WHAT MAKES THE UNKNOWN CASE
/// RECOVERABLE.
///
/// The refusal above leaves an operator two situations. If the range the store was built on is
/// KNOWN, they stamp it and load -- driven in that test. If it is NOT known, the honest answer is
/// that the store cannot be recovered safely by guessing, and re-ingesting is the reliable option.
/// But a guess is not unfalsifiable: a stamped range can be CHECKED, and this is the check.
///
/// `validate_bucket_ownership_index` recomputes every live block's bucket from the loaded range and
/// counts the blocks whose address claims a different one. An operator reaches that count as
/// `owner_mismatch_block_refs` on the recovery boundary report and as
/// `owner_mismatch_block_ref_count` on the production readiness report. So the loop is: stamp a
/// candidate, load on it, read the count. **Zero means the candidate is consistent with every block
/// in the store; nonzero names the blocks that disagree.**
///
/// THIS IS THE SAME ARITHMETIC THAT WAS REJECTED AS AN INFERENCE, AND THE DISTINCTION IS THE POINT.
/// Asking "which range was this built on?" unprompted is not answerable -- a whole-keyspace store
/// whose keys all fall below 1024 looks exactly like a narrow one. Asking "is THIS range consistent
/// with every block?" is answerable, because it has a candidate to test and every block votes. A
/// wrong candidate is caught by the blocks that do not fit; it is only the absence of a candidate
/// that cannot be resolved.
///
/// DRIVEN IN BOTH DIRECTIONS, because a check that answered zero for everything would read as a
/// confirmation of whatever was tried first.
///
/// rust-internal: drives the engine's own ownership validation, no product behaviour
#[test]
fn a_stamped_candidate_range_is_checkable_even_when_the_built_range_was_not_known() {
    const RECORDS: usize = 200;
    // Loading can checkpoint the attempted range. Give each candidate a pristine store.
    let build = || {
        let dir = tempfile::tempdir().expect("tempdir");

        // A store genuinely built on the narrow range -- the population the old adoption mis-ranged.
        let keys = {
            let engine = engine_on(dir.path());
            load_on(&engine, crate::DEFAULT_END_ROUTING_BUCKET);
            let keys = seed_routed(&engine, RECORDS);
            assert_eq!(RECORDS, read_back(&engine, &keys), "the write arm cannot read itself back");
            engine.flush_shard_index(1);
            engine.unload_shard(1);
            keys
        };
        let index_dir = index_dir_of(dir.path());
        let stamp_path = routing_range_stamp_path(&index_dir, 1);
        std::fs::remove_file(&stamp_path).expect("the stamp is removable");

        (dir, index_dir, keys)
    };
    let (dir, index_dir, keys) = build();

    /// Stamp a candidate range, load on it, and report what the check says.
    fn try_candidate(
        dir: &std::path::Path,
        index_dir: &std::path::Path,
        end_routing_bucket: u32,
        keys: &[String],
    ) -> (usize, usize) {
        use crate::engine::routing_range_stamp::{write_routing_range_stamp, RoutingRangeStamp};
        write_routing_range_stamp(index_dir, 1, RoutingRangeStamp {
            start_routing_bucket: 0, end_routing_bucket,
        }).expect("write candidate in the local binary format");
        let engine = engine_on(dir);
        let status = try_load_on(&engine, end_routing_bucket);
        assert!(
            status.ok,
            "a store stamped with 0..{end_routing_bucket} and loaded on the same range was \
             refused: {status:?}. The candidate loop needs the load to SUCCEED so the check below \
             is what rejects a wrong range, not the stamp comparison"
        );
        let boundary = engine.storage_recovery_boundary_report(1);
        let mismatches = boundary.owner_mismatch_block_refs.len();
        let readable = read_back(&engine, keys);
        engine.unload_shard(1);
        (mismatches, readable)
    }

    // THE WRONG CANDIDATE: the whole keyspace, which is exactly what the old arm adopted.
    let (wrong_mismatches, wrong_readable) =
        try_candidate(dir.path(), &index_dir, u32::MAX, &keys);
    println!(
        "  candidate 0..{}: {wrong_mismatches} blocks claim a bucket this range does not compute, \
         {wrong_readable}/{RECORDS} records still readable",
        u32::MAX
    );

    // THE RIGHT CANDIDATE: the range it was actually built on.
    let (dir, index_dir, keys) = build();
    let (right_mismatches, right_readable) =
        try_candidate(dir.path(), &index_dir, crate::DEFAULT_END_ROUTING_BUCKET, &keys);
    println!(
        "  candidate 0..{}: {right_mismatches} blocks disagree, {right_readable}/{RECORDS} records \
         readable",
        crate::DEFAULT_END_ROUTING_BUCKET
    );

    // THE CHECK DISCRIMINATES, which is the whole claim.
    assert_eq!(
        0, right_mismatches,
        "the range the store was BUILT on reports {right_mismatches} owner mismatches. If the \
         correct candidate does not come back clean the check cannot confirm anything"
    );
    assert!(
        wrong_mismatches > 0,
        "the WRONG candidate reported {wrong_mismatches} owner mismatches. A check that answers \
         zero for a range the store was not built on would confirm whatever an operator tried \
         first, which is worse than having no check at all"
    );
    // AND THE READS DO NOT DISTINGUISH THEM -- which is why the count is the instrument and
    // "the records come back" is not.
    assert_eq!(
        (RECORDS, RECORDS),
        (wrong_readable, right_readable),
        "the two candidates served {wrong_readable} and {right_readable} of {RECORDS} records. \
         Both are expected to serve everything: a mis-ranged store reads perfectly, and if reading \
         could tell them apart the silent state this whole file addresses would never have existed"
    );
    println!(
        "  the check discriminates ({wrong_mismatches} against {right_mismatches}) while reading \
         does not ({wrong_readable} against {right_readable} of {RECORDS}); `max(bucket ids)` is \
         rejected as an INFERENCE and sound as a VERIFICATION because a candidate gives every \
         block a vote"
    );
}
