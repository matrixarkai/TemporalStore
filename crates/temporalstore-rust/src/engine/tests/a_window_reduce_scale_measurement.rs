// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! MEASUREMENT APPARATUS: the Window Reducer at scale -- many keys, wide windows, tens of thousands
//! of members in one key, and many concurrent readers beside steady writers. Release build.
//!
//! This is a measurement and not a gate. It prints one `SCALE` line per case: latency percentiles,
//! operations per second, and the CPU the rest of the machine used during the case (in percent of
//! one core), so a case that ran beside another process's compile can be seen and discarded. A
//! comparison between two settings is interleaved: the settings alternate round by round.
//!
//! Every size comes from an environment variable so a tier is chosen without a rebuild:
//!   WRX_PHASES   comma list of: pilot write rank batch fanin rollup conc tails
//!                rollcap tiers truncate remove                         (default pilot)
//!   WRX_CAP_CELLS, WRX_CAP_RUNS   cells per sample and runs for `rollcap` and `tiers` and `remove`
//!                                 (default 64,256,1024 and 6)
//!   WRX_TRUNC_SAMPLES   series lengths for `truncate`                    (default 1000,4000)
//!   WRX_KEYS     keys in the shard                                        (default 200)
//!   WRX_SAMPLES  samples per key                                          (default 16)
//!   WRX_CELLS    cells per sample, at most 4096                           (default 1024)
//!   WRX_UNIVERSE distinct members per key                                 (default 20000)
//!   WRX_RUNS     timed operations per case                                (default 30)
//!   WRX_READERS  comma list of reader thread counts for `conc`            (default 1,4,16,64)
//!   WRX_WRITERS  writer threads for `conc`                                (default 2)
//!   WRX_SECS     seconds per `conc` case                                  (default 10)
//!   WRX_ROUNDS   interleaved rounds for `conc` and `batch`                (default 3)
//!   WRX_DIR      where the data directory goes                            (default /tmp)
//!   WRX_TAILS    on = cell tails on for the write and conc phases          (default off)
//!   WRX_SIZES    sample sizes for `tails`, WRX_MIX reads per write         (default 64,1024,4096 / 1,10,100)
//!
//!   WRX_PHASES=pilot cargo test --release --lib window_reduce_scale_measurement -- --ignored --nocapture --test-threads=1
//!
//! # What was measured, and how far to trust it
//!
//! Two tiers and a cap case, one shard, in process (no proxy, no network), local durability, the
//! synchronous acknowledgement default, release build, one box of 16 cores, other processes kept
//! off it where they could be (a freeze on builds; the column `other_cpu` says how well that held).
//! The cells are pseudo-random (members scattered over the universe, wide lane spreads), because a
//! formula's cells compress far better than real ones. A cell costs about 22-30 bytes on disk.
//!
//!   tier M   200 keys x 16 samples x 1024 cells   (3.3M cells; 16,384 rows a key; universe 20,000)
//!   tier L   2,000 keys x 16 samples x 4096 cells (131M cells; 65,536 rows a key; universe 50,000)
//!   cap      1 key x 64 samples x 4096 cells      (262,144 rows, the engine's window bound)
//!
//! Medians (p50) with the 99th percentile in brackets, milliseconds. 30 timed runs a case unless
//! stated; each case follows two untimed runs.
//!
//! Merge write (one request, MergeReduce, into a stored sample)       tier M            tier L
//!   64 cells, over 200 / 2,000 keys                                  0.86 (2.1)        0.87 (2.2)
//!   256 cells                                                        1.77 (4.6)        1.84 (4.6)
//!   1024 cells                                                       2.63 (5.8)        2.77 (6.2)
//!   one cell into a sample of 64 / 1024 / 4096 cells (L column)      0.78 / 2.01 / 2.99 ms (p99 1.9 / 5.8 / 6.5)
//!
//! Ranked read of one key, top 100                                    16,384 rows       65,536 rows       262,144 rows
//!   Lane                                                             2.97 (3.7)        9.58 (10.8)       44.9 (46.9)
//!   Ratio                                                            3.01 (3.2)        8.99 (9.7)        45.6 (51.2)
//!   Wilson                                                           3.19 (3.8)        9.14 (9.3)        46.4 (49.5)
//!   Decay                                                            3.08 (3.5)        9.09 (9.5)        48.4 (53.1)
//!   Lane, top 1000                                                   3.31 (3.4)        9.14 (10.1)       47.1 (51.5)
//!   members restricted to a set of 1024                              2.10 (2.4)        4.43 (4.8)        25.2 (26.0)
//!   quota (others = 10)                                              2.94 (3.4)        8.80 (10.0)       46.2 (47.9)
//!
//! A batch of 64 ranked reads against the same 64 sent one at a time (interleaved, 3 rounds)
//!   no member lists: batch / singles, one pair a round
//!     tier M 190.7 / 191.7, 193.3 / 195.0, 194.4 / 195.1             tier L 564.7 / 565.4, 551.7 / 564.9, 551.5 / 559.0
//!   1024 included + 1024 excluded members: batch / singles
//!     tier M 136.6 / 137.5, 136.9 / 136.9, 137.0 / 138.3             tier L 289.4 / 371.3, 286.5 / 370.8, 289.3 / 376.9
//!
//! A merged read over several keys on one shard (all about a quarter million cells, the engine's bound)
//!   64 keys x 16 samples x 250 cells                                 132.7 (135.6)     132.5 (136.1)
//!   16 keys x 16 samples x 1000 cells                                56.2 (60.5)       57.4 (62.1)
//!   3 keys x 16 samples x 4096 cells                                 33.7 (35.9)       33.1 (35.6)
//!
//! ONE rollup call on a key of 1024 samples of 64 cells in 32 buckets  5.2 (8.3)         5.3 (8.5)
//! (a call folds the oldest unsettled bucket, 32 samples here, and no more; the cost of settling the
//! whole key is in the next section)
//!
//! # Keeping a key bounded (`WRX_PHASES=rollcap,tiers,truncate,remove`)
//!
//! A rollup call folds ONE bucket, so a key of 1024 samples in 32 buckets is settled by 32 calls and a
//! last call that folds none. Times are the median of 6 runs, each on a key of its own, the settings
//! interleaved; the machine was not idle (other processes used 1 to 3 cores), so read a ratio between
//! two settings of one group and not an absolute figure. Milliseconds, one key of 1024 samples:
//!
//!   settling the key, 32 calls                  64 cells/sample   256 cells/sample   1024 cells/sample
//!   buckets only                                  136.7 (4.3/call)  391.8 (12.2/call)  502.3 (15.7/call)
//!   cap keeping a quarter, by lane                121.7             310.2             481.2
//!   cap by ratio / by Wilson bound                117.8 / 119.2     311.7 / 295.6     495.1 / 544.3
//!   cap with a quarter of it protected            125.4             293.6             500.3
//!   cap per label group (7 groups)                135.8             344.9             587.9
//!   cap that never fires (trigger over)           143.0             358.4             550.3
//!
//! A cap that fires costs nothing measurable over buckets alone (it leaves less to write; the cause
//! was not isolated); the three scores
//! cost the same; a cap by label group is the slowest that fires. A call's cost grows far slower than
//! the cells a sample holds (16 times the cells, 3.7 times the call).
//!
//!   settling with tiers                         64 cells/sample   256 cells/sample   samples left
//!   one tier of 32 buckets                        159.2 (32 calls)  374.6 (32 calls)  32
//!   two tiers                                     159.4 (20 calls)  339.6 (20 calls)  20
//!   three tiers                                   152.4 (19 calls)  316.0 (19 calls)  19
//!   three tiers and a catch-all                   135.7 (19 calls)  302.0 (19 calls)  19
//!   one tier, cutoff as an age                    200.8 (32 calls)  374.2 (32 calls)  34
//!
//! Tiers take fewer, wider calls for about the same total, and leave fewer samples.
//!
//!   truncating (keep the newest half)           1000 samples      4000 samples
//!   one call                                       1.3 ms            4.6 ms        (2.3 to 2.6 us per sample dropped)
//!
//!   removing, 1024 samples                      64 cells/sample   256 cells/sample
//!   the whole key (no sample read)                 0.9               1.1
//!   half the window, every member                 37.6             114.4
//!   64 named members, whole window                96.1             330.1
//!   every member but 64, whole window             90.9             270.1
//!
//! A removal that names members reads every cell of its window, so it costs the window and not what
//! it removes: 64 members out of 65,536 cells cost more than removing half the window. The
//! whole-key removal is one record and reports 0 cells removed.
//!
//! Concurrent readers beside 2 writers (one write per 5 ms each), 10 s a case, 3 rounds, the reader
//! counts alternating order. Reads a second (read p50 ms, read p99 ms):
//!   readers   tier M (other_cpu 50-230%)      tier M, earlier run (other_cpu 3-30%)    tier L (other_cpu 0-61%)
//!   1         245-250   (3.7, 7.7)            302 (3.1, 6.1)                           64-77    (12.0-12.5, 21-66)
//!   4         798-815   (4.5, 9.0)            929 (4.0, 8.2)                           218-258  (14.8-16.8, 24-48)
//!   16        1483-1509 (9.1, 24)             1757 (8.5, 15.6)                         469-530  (28.9-31.3, 50-85)
//!   64        1652-1669 (36.2-36.8, 82-85)    1745 (34, 80)                            514-535  (116-121, 226-257)
//! Writers slow as readers are added: tier L write p50 4.4-7.0 ms with one reader and 47-51 ms with 64
//! (about 140-150 writes a second down to 28-33); tier M, 3.0 ms down to 37.5-39.4 ms (230 down to 41).
//! The earlier tier M run's writers added new members to a sample, the later runs' rewrite members it
//! already holds (a 4096-cell sample refuses a new one), so write columns compare only within the later runs.
//!
//! # Against docs/WINDOW_REDUCE_SAMPLE_TAILS.md
//!
//! That note gives the cost of one cell merged into a sample of 64 / 1024 / 4096 cells as 2.3 / 4.3 /
//! 6.4 ms at the median. Measured here: 0.78 / 2.0 / 3.0 ms. The absolute figures are 2-3 times lower
//! (a different box and build), but the cost still grows with the sample's size, 3.8 times from 64 to
//! 4096 cells against the note's 2.8. Every table above is the cost without tails (the switch is off
//! in the engine, and `WRX_TAILS` is off by default); the next section is the cost with them.
//!
//! # With sample tails (`WRX_PHASES=tails`, and `WRX_TAILS=on` for `write` and `conc`)
//!
//! One shard, in process, release build, three interleaved rounds, 300 timed operations a case, the
//! box quiet (`other_cpu` at most 75%, nearly every case under 50%; a 16 GB peer job and then a peer's
//! test servers spoiled two earlier runs and are not used here). Medians, milliseconds; "off" writes
//! the whole sample, "on" appends a tail. The rounds agree to within a few percent.
//!
//! One cell merged into a stored sample              64 cells        1,024 cells     4,096 cells
//!   write p50, off -> on                            0.77 -> 0.73    2.04 -> 0.95    2.9-3.3 -> 1.0
//!   log bytes a write, off -> on                    783 -> 223      7,923 -> 267    30,344 -> 316
//!
//! A write, then m ranked reads of the key (the whole loop, p50)
//!   m = 1,   off -> on                              0.98 -> 0.90    3.0 -> 1.96     5.1 -> 4.3
//!   m = 10,  off -> on                              2.2 -> 2.1      10.6 -> 9.5     22.2 -> 21.7
//!   m = 100, off -> on                              14.3 -> 14.4    82-85 -> 82-83  186-192 -> 191
//!
//! Concurrent, tier M, 2 writers and 200 keys, off -> on
//!   16 readers   write p50 14.9 -> 10.3-11.1 ms, writes a second 92-94 -> 105-118,
//!                read p50 8.2-8.4 -> 8.5-8.7 ms, reads a second 1,770-1,847 -> 1,620-1,752
//!   1 reader     read p50 3.1 -> 3.2 ms, write p50 2.3 -> 2.2-2.5 ms (within the noise)
//!
//! What the numbers say. A write costs about the request's own size instead of the sample's, so the
//! gain and the log saving grow with the sample (about 3 times and 100 times at 4,096 cells). Reads cost
//! what they did, because a read of a tailed sample is served from a remembered fold while the tail
//! does not change. Under 16 concurrent readers reads are 3-8% slower and writes 12-26% faster; the
//! reader side of that was not chased (a hash of the stored sample and a copy of the tail's bytes on
//! each read are the likely causes).
//!
//! The first timed run of this section read the fold afresh every time (a ranked read takes a copy of
//! the key's tails and the copy started with no remembered fold), which made a loop of 100 reads 70-80%
//! slower than off at 4,096 cells; copies of a tail now share the remembered fold, and this table is
//! the run after that fix.
//!
//! # Observations to leave open
//!
//! * Throughput stops growing near 16 readers in both tiers (about 1,750 reads a second at tier M,
//!   about 530 at tier L): in single-read work that is roughly 5 cores' worth on a 16-core box. The
//!   cause is not known (a shared lock, the allocator and the host's CPU limit are all possible) and
//!   was not chased.
//! * A batch of reads with member lists is reproducibly about 22% faster than the same reads sent
//!   one at a time at tier L (289 against 371 ms, all three rounds, other_cpu 6-10%) and no faster at
//!   tier M or without lists. It is unexplained.
//! * A batch gives no saving over single reads inside the engine (no lists: equal at both tiers). Any
//!   saving would be at the wire, which this does not measure.
//!
//! # Caveats
//!
//! * No figure from another implementation exists to compare with, so none is made. Every comparison
//!   here is against this crate's own earlier note.
//! * The data is synthetic. Real cells would compress differently, repeat members differently across
//!   samples, and be read in different mixes.
//! * Everything runs in process on one shard: no proxy, no network, no replication, no routing.
//! * Other processes were on the box for part of the runs. The tier M concurrent figures in the left
//!   column were taken beside another session's compile (other_cpu 50-230%) and agree with the earlier
//!   quieter run to within 5-20%; the other cases show 0-40% unless a row says otherwise.
//! * Each case is one process and 30 runs. The concurrent cases are 3 rounds; where a range is given
//!   it is the spread of those rounds.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::the_window_reduce_bytes_are_counted_per_operation as base;
use super::*;
use crate::engine::cell_set::{
    encode_value, Cell, CellHeader, DimSpec, DimType, EntityType, KeySpec, LaneReducer, LaneSpec, Member,
    HEADER_VERSION,
};
use crate::types::{
    CellMemberFilter, CellMemberId, FeatureWritePolicy, WindowReduceCapSpec, WindowReduceQuota,
    WindowReduceRankBatchItem, WindowReduceRankSpec, WindowReduceRemoveSpec, WindowReduceRollupAnchor,
    WindowReduceRollupSpec, WindowReduceRollupTier, WindowReduceScore, WindowReduceTruncateSpec,
    WindowReduceWindow,
};
use crate::engine::sample_tail::set_tails_enabled_everywhere;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const SLOTS: u64 = 7;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok()).unwrap_or(default)
}

fn env_list(name: &str, default: &[usize]) -> Vec<usize> {
    match std::env::var(name) {
        Ok(v) => v.split(',').filter_map(|s| s.trim().parse().ok()).collect(),
        Err(_) => default.to_vec(),
    }
}

fn exec(engine: &TemporalEngine, command: Command) -> ExecuteResponse {
    engine.execute(ExecuteRequest { shard_id: 1, command })
}

fn key_spec() -> KeySpec {
    KeySpec {
        namespace: "ns".to_string(),
        entity: EntityType::U64,
        dimensions: vec![DimSpec { name: "channel".to_string(), ty: DimType::U16, required: true }],
    }
}

/// One label and three lanes: impressions and clicks (summed, clicks never above impressions, so a
/// ratio and a Wilson bound are both defined) and a peak.
fn header() -> CellHeader {
    CellHeader {
        version: HEADER_VERSION,
        key: key_spec(),
        labels: vec!["slot".to_string()],
        lanes: vec![
            LaneSpec { name: "impressions".to_string(), reducer: LaneReducer::Sum },
            LaneSpec { name: "clicks".to_string(), reducer: LaneReducer::Sum },
            LaneSpec { name: "peak".to_string(), reducer: LaneReducer::Max },
        ],
    }
}

/// `count` distinct members of a universe of `universe`, a slice of it that moves with `sample`, so
/// the samples of one key overlap and a read has to reduce a member across samples.
fn make_cells(sample: u64, count: usize, universe: u64) -> Vec<Cell> {
    assert!(count as u64 <= universe, "a sample holds distinct members, so the universe must hold them");
    // Members step through the universe by a large odd stride, so the ids a sample holds are
    // scattered (spacings differ) and not a run of consecutive numbers; the lanes are pseudo-random with
    // a wide spread. Both keep the encoded bytes close to what real traffic would compress to,
    // instead of the near-constant bytes a formula gives.
    fn mix(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }
    fn gcd(a: u64, b: u64) -> u64 {
        if b == 0 { a } else { gcd(b, a % b) }
    }
    let mut stride = (mix(sample) % universe) | 1;
    while gcd(stride, universe) != 1 {
        stride += 2;
    }
    let start = mix(sample ^ 0xABCD) % universe;
    let mut seen = std::collections::BTreeSet::new();
    let mut cells = Vec::with_capacity(count);
    let mut m = start;
    let mut guard = 0u64;
    while cells.len() < count {
        let member = m % universe;
        if seen.insert(member) {
            let r = mix(member ^ (sample << 40));
            let impressions = 10 + (r % 2000) as i64;
            let clicks = (impressions as u64 * ((r >> 20) % 90) / 100) as i64;
            cells.push(Cell {
                member: Member::U64(member),
                labels: vec![(r >> 40) % SLOTS],
                lanes: vec![impressions, clicks, ((r >> 50) % 500) as i64],
            });
        }
        m = m.wrapping_add(stride);
        guard += 1;
        assert!(guard < 64 * universe + 1024, "the stride must reach enough distinct members");
    }
    cells.sort_by_key(|c| match &c.member {
        Member::U64(m) => *m,
        _ => 0,
    });
    cells
}

fn value(sample: u64, count: usize, universe: u64) -> Vec<u8> {
    encode_value(&header(), &make_cells(sample, count, universe)).unwrap()
}

/// `samples` samples at stamps 100, 200, ... appended in groups of 16.
fn seed(engine: &TemporalEngine, key: &str, samples: usize, cells: usize, universe: u64) {
    let mut at = 0usize;
    while at < samples {
        let end = (at + 16).min(samples);
        let points: Vec<FeaturePoint> = (at..end)
            .map(|s| FeaturePoint { timestamp_ms: 100 * (s as u64 + 1), value: value(s as u64, cells, universe) })
            .collect();
        let response = exec(engine, Command::FeatureAppend { key: key.to_string(), points });
        assert!(response.status.ok, "seeding {key}: {:?}", response.status);
        at = end;
    }
}

fn merge(engine: &TemporalEngine, key: &str, stamp: u64, value: Vec<u8>) -> bool {
    exec(
        engine,
        Command::FeatureAppendWithPolicy {
            key: key.to_string(),
            points: vec![FeaturePoint { timestamp_ms: stamp, value }],
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: None,
        },
    )
    .status
    .ok
}

fn whole_window() -> WindowReduceWindow {
    WindowReduceWindow::Between { start_ms: 0, end_ms: u64::MAX }
}

fn rank(score: WindowReduceScore, top_k: usize) -> WindowReduceRankSpec {
    WindowReduceRankSpec::new(whole_window(), score, top_k)
}

fn lane(name: &str) -> WindowReduceScore {
    WindowReduceScore::Lane { lane: name.to_string() }
}

fn ratio() -> WindowReduceScore {
    WindowReduceScore::Ratio { numerator: "clicks".to_string(), denominator: "impressions".to_string() }
}

fn wilson() -> WindowReduceScore {
    WindowReduceScore::Wilson { successes: "clicks".to_string(), trials: "impressions".to_string(), z: 1.96 }
}

fn decay() -> WindowReduceScore {
    WindowReduceScore::Decay { lane: "impressions".to_string(), half_life_ms: 400 }
}

/// A read that really answered: an OK status AND no refusal AND rows. A refused read comes back as
/// an answer with `refused` set and an OK status, so the status alone would time a refusal.
fn answered(response: &ExecuteResponse) -> bool {
    use crate::types::CommandResponse;
    if !response.status.ok {
        return false;
    }
    match &response.response {
        CommandResponse::WindowReduceRanking { ranked } => ranked.refused.is_empty() && !ranked.rows.is_empty(),
        CommandResponse::WindowReduceRankings { rankings } => {
            !rankings.is_empty() && rankings.iter().all(|r| r.refused.is_empty() && !r.rows.is_empty())
        }
        _ => true,
    }
}

fn read(engine: &TemporalEngine, key: &str, spec: WindowReduceRankSpec) -> bool {
    answered(&exec(engine, Command::WindowReduceRank { key: key.to_string(), spec }))
}

fn tree_bytes(root: &std::path::Path) -> u64 {
    fn walk(path: &std::path::Path, total: &mut u64) {
        let Ok(entries) = std::fs::read_dir(path) else { return };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                walk(&entry.path(), total);
            } else {
                *total += meta.len();
            }
        }
    }
    let mut total = 0;
    walk(root, &mut total);
    total
}

fn rss_mb() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse::<f64>().ok()))
        })
        .map(|kb| kb / 1024.0)
        .unwrap_or(0.0)
}

/// (jiffies the whole machine was busy, jiffies this process used). The difference is what every
/// other process used.
fn cpu_now() -> (u64, u64) {
    let busy = std::fs::read_to_string("/proc/stat")
        .ok()
        .and_then(|s| s.lines().next().map(|l| l.to_string()))
        .map(|l| {
            let f: Vec<u64> = l.split_whitespace().skip(1).filter_map(|v| v.parse().ok()).collect();
            let at = |i: usize| f.get(i).copied().unwrap_or(0);
            at(0) + at(1) + at(2) + at(5) + at(6) + at(7)
        })
        .unwrap_or(0);
    let own = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let after = s.rsplit(')').next()?.to_string();
            let f: Vec<u64> = after.split_whitespace().skip(11).take(2).filter_map(|v| v.parse().ok()).collect();
            Some(f.iter().sum::<u64>())
        })
        .unwrap_or(0);
    (busy, own)
}

struct Probe {
    started: Instant,
    cpu: (u64, u64),
}

impl Probe {
    fn start() -> Probe {
        Probe { started: Instant::now(), cpu: cpu_now() }
    }
    /// The CPU the rest of the machine used while this probe ran, in percent of one core.
    fn other_cpu_percent(&self) -> f64 {
        let now = cpu_now();
        let wall = self.started.elapsed().as_secs_f64().max(1e-9);
        let busy = now.0.saturating_sub(self.cpu.0) as f64;
        let own = now.1.saturating_sub(self.cpu.1) as f64;
        (busy - own).max(0.0) / wall
    }
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let at = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[at.min(sorted.len() - 1)]
}

fn report(phase: &str, params: &str, mut micros: Vec<f64>, probe: &Probe) {
    micros.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let wall = probe.started.elapsed().as_secs_f64().max(1e-9);
    eprintln!(
        "SCALE {phase:<24} {params:<46} n={:<6} p50={:>11.1}us p99={:>11.1}us max={:>11.1}us ops/s={:>9.1} other_cpu={:>5.0}%",
        micros.len(),
        percentile(&micros, 0.5),
        percentile(&micros, 0.99),
        micros.last().copied().unwrap_or(0.0),
        micros.len() as f64 / wall,
        probe.other_cpu_percent()
    );
}

/// Runs `op` twice untimed, then `n` times timed.
fn timed(n: usize, mut op: impl FnMut(usize)) -> (Vec<f64>, Probe) {
    op(usize::MAX - 1);
    op(usize::MAX);
    let probe = Probe::start();
    let micros = (0..n)
        .map(|i| {
            let started = Instant::now();
            op(i);
            started.elapsed().as_nanos() as f64 / 1_000.0
        })
        .collect();
    (micros, probe)
}

/// WRX_TAILS=on turns cell tails on for every thread for the phase that asks; the answer names it.
fn tails_from_env() -> &'static str {
    let on = std::env::var("WRX_TAILS").map_or(false, |v| v.trim() == "on");
    set_tails_enabled_everywhere(on);
    if on {
        "on"
    } else {
        "off"
    }
}

/// Bytes the shard's log holds (records end), for the bytes one write costs durably.
fn log_bytes(engine: &TemporalEngine) -> u64 {
    engine.wal_store.info(1).map(|info| info.persistent_length_bytes).unwrap_or(0)
}

fn engine_in(dir: &std::path::Path) -> Arc<TemporalEngine> {
    Arc::new(base::open(dir, None))
}

/// How big is a cell, and how long does it take to load one. Sizes the other tiers.
fn pilot(dir: &std::path::Path) {
    let samples = env_usize("WRX_SAMPLES", 16);
    let cells = env_usize("WRX_CELLS", 1024);
    let universe = env_usize("WRX_UNIVERSE", 20_000) as u64;
    let keys = env_usize("WRX_KEYS", 200);
    let engine = engine_in(dir);
    let rss0 = rss_mb();
    let dir0 = tree_bytes(dir);
    let started = Instant::now();
    seed(&engine, &base::stored_key(1), samples, cells, universe);
    let one = started.elapsed().as_secs_f64();
    let total = (samples * cells) as f64;
    eprintln!(
        "SCALE pilot_one_key  samples={samples} cells={cells} universe={universe} total_cells={} seed={:.2}s ({:.0} cells/s) dir={:.1}MB ({:.0} B/cell) rss+={:.1}MB ({:.0} B/cell)",
        samples * cells,
        one,
        total / one.max(1e-9),
        (tree_bytes(dir) - dir0) as f64 / 1e6,
        (tree_bytes(dir) - dir0) as f64 / total,
        rss_mb() - rss0,
        (rss_mb() - rss0) * 1e6 / total
    );
    let rss1 = rss_mb();
    let dir1 = tree_bytes(dir);
    let started = Instant::now();
    for k in 0..keys as u64 {
        seed(&engine, &base::stored_key(100 + k), samples, cells, universe);
    }
    let many = started.elapsed().as_secs_f64();
    let total = (keys * samples * cells) as f64;
    eprintln!(
        "SCALE pilot_many_keys keys={keys} samples={samples} cells={cells} total_cells={} seed={:.2}s ({:.0} cells/s) dir={:.1}MB ({:.0} B/cell) rss+={:.1}MB ({:.0} B/cell)",
        keys * samples * cells,
        many,
        total / many.max(1e-9),
        (tree_bytes(dir) - dir1) as f64 / 1e6,
        (tree_bytes(dir) - dir1) as f64 / total,
        rss_mb() - rss1,
        (rss_mb() - rss1) * 1e6 / total
    );
    let key = base::stored_key(1);
    let (us, probe) = timed(10, |_| assert!(read(&engine, &key, rank(lane("impressions"), 100))));
    report("pilot_rank", &format!("rows={} universe={universe}", samples * cells), us, &probe);
}

/// A write is one request: many cells over many keys, and one cell into a stored sample (the figure
/// docs/WINDOW_REDUCE_SAMPLE_TAILS.md gives for samples of 64, 1024 and 4096 cells).
fn write(dir: &std::path::Path) {
    let keys = env_usize("WRX_KEYS", 200);
    let runs = env_usize("WRX_RUNS", 30);
    let tails = tails_from_env();
    let engine = engine_in(dir);
    for k in 0..keys as u64 {
        seed(&engine, &base::stored_key(1000 + k), 4, 64, 4096);
    }
    for cells in [64usize, 256, 1024] {
        let (us, probe) = timed(runs.max(keys), |i| {
            let key = base::stored_key(1000 + (i % keys) as u64);
            assert!(merge(&engine, &key, 400, value(9 + (i % 7) as u64, cells, 4096)));
        });
        report("merge_cells_over_keys", &format!("cells={cells} keys={keys} tails={tails}"), us, &probe);
    }
    for size in [64usize, 1024, 4096] {
        let key = base::stored_key(5);
        let fresh = engine_in(&dir.join(format!("one_cell_{size}")));
        seed(&fresh, &key, 1, size, 8192);
        let (us, probe) = timed(50, |i| {
            let one = encode_value(&header(), &make_cells(3, 1, 8192)).unwrap();
            assert!(merge(&fresh, &key, 100, one));
            let _ = i;
        });
        report("merge_one_cell", &format!("sample_cells={size} tails={tails}"), us, &probe);
    }
}

/// CELL TAILS AGAINST WHOLE WRITES, interleaved: for each sample size, each round runs the engine with
/// tails off and with tails on (the order alternates by round), each on a fresh data directory seeded
/// the same. The write is one cell merged into a stored sample, as in `write`; a tail folds into a new
/// sample after at most 256 writes (sooner for small samples), so the runs are long enough to carry
/// that fold in their mean and p99.
///
///   tails_write            one-cell writes in a row; the log bytes one write adds
///   tails_mix_write        the write of a write followed by `m` ranked reads of the key
///   tails_mix_first_read   the first read after that write (the one that folds the tail)
///   tails_mix_iteration    the write and its `m` reads together
fn tails_phase(dir: &std::path::Path) {
    let sizes = env_list("WRX_SIZES", &[64, 1024, 4096]);
    let runs = env_usize("WRX_RUNS", 300);
    let rounds = env_usize("WRX_ROUNDS", 3);
    let mixes = env_list("WRX_MIX", &[1, 10, 100]);
    for round in 0..rounds {
        for &size in &sizes {
            let order = if round % 2 == 0 { [false, true] } else { [true, false] };
            for on in order {
                set_tails_enabled_everywhere(on);
                let tails = if on { "on" } else { "off" };
                let engine = engine_in(&dir.join(format!("t_{round}_{size}_{tails}")));
                let key = base::stored_key(5);
                seed(&engine, &key, 4, size, 8192);
                let one = encode_value(&header(), &make_cells(3, 1, 8192)).unwrap();

                let before = log_bytes(&engine);
                let (us, probe) = timed(runs, |_| assert!(merge(&engine, &key, 100, one.clone())));
                let per_write = (log_bytes(&engine) - before) as f64 / (runs + 2) as f64;
                report("tails_write", &format!("sample_cells={size} tails={tails} log_B_per_write={per_write:.0}"), us, &probe);

                for &m in &mixes {
                    let (mut writes, mut firsts, mut totals) = (Vec::new(), Vec::new(), Vec::new());
                    let probe = Probe::start();
                    for i in 0..runs + 2 {
                        let started = Instant::now();
                        assert!(merge(&engine, &key, 100, one.clone()));
                        let written = started.elapsed();
                        let mut first = Duration::ZERO;
                        for j in 0..m {
                            let at = Instant::now();
                            assert!(read(&engine, &key, rank(lane("impressions"), 100)));
                            if j == 0 {
                                first = at.elapsed();
                            }
                        }
                        let total = started.elapsed();
                        if i >= 2 {
                            writes.push(written.as_nanos() as f64 / 1_000.0);
                            firsts.push(first.as_nanos() as f64 / 1_000.0);
                            totals.push(total.as_nanos() as f64 / 1_000.0);
                        }
                    }
                    let params = format!("sample_cells={size} tails={tails} reads_per_write={m}");
                    report("tails_mix_write", &params, writes, &probe);
                    report("tails_mix_first_read", &params, firsts, &probe);
                    report("tails_mix_iteration", &params, totals, &probe);
                }
                set_tails_enabled_everywhere(false);
            }
        }
    }
}

/// A ranked read of one key with tens of thousands of members, by score and by option.
fn rank_phase(dir: &std::path::Path) {
    let samples = env_usize("WRX_SAMPLES", 16);
    let cells = env_usize("WRX_CELLS", 4096);
    let universe = env_usize("WRX_UNIVERSE", 20_000) as u64;
    let runs = env_usize("WRX_RUNS", 30);
    let engine = engine_in(dir);
    let key = base::stored_key(1);
    seed(&engine, &key, samples, cells, universe);
    let rows = samples * cells;
    let include: Vec<CellMemberId> = (0..1024u64).map(|m| CellMemberId::U64(m * 7 % universe)).collect();
    let cases: Vec<(&str, WindowReduceRankSpec)> = vec![
        ("lane", rank(lane("impressions"), 100)),
        ("ratio", rank(ratio(), 100)),
        ("wilson", rank(wilson(), 100)),
        ("decay", rank(decay(), 100)),
        ("lane_top1000", rank(lane("impressions"), 1000)),
        ("member_set_1024", {
            let mut spec = rank(lane("impressions"), 100);
            spec.members = CellMemberFilter { include: Some(include), exclude: Vec::new() };
            spec
        }),
        ("quota_others_10", {
            let mut spec = rank(lane("impressions"), 100);
            spec.quota = WindowReduceQuota { lanes: Vec::new(), others: 10 };
            spec
        }),
    ];
    for (name, spec) in cases {
        let ok = read(&engine, &key, spec.clone());
        if !ok {
            eprintln!("SCALE rank_{name:<19} refused by the engine at rows={rows}; not measured");
            continue;
        }
        let (us, probe) = timed(runs, |_| assert!(read(&engine, &key, spec.clone())));
        report(&format!("rank_{name}"), &format!("rows={rows} universe={universe}"), us, &probe);
    }
}

/// A batch of 64 reads and a merged read over 64 keys, each against the same 64 reads sent one at
/// a time. The settings alternate round by round.
fn batch_phase(dir: &std::path::Path) {
    let samples = env_usize("WRX_SAMPLES", 16);
    let cells = env_usize("WRX_CELLS", 1024);
    let universe = env_usize("WRX_UNIVERSE", 20_000) as u64;
    let runs = env_usize("WRX_RUNS", 20);
    let rounds = env_usize("WRX_ROUNDS", 3);
    let engine = engine_in(dir);
    let keys: Vec<String> = (0..64u64).map(|k| base::stored_key(k + 1)).collect();
    for key in &keys {
        seed(&engine, key, samples, cells, universe);
    }
    let include: Vec<CellMemberId> = (0..1024u64).map(|m| CellMemberId::U64(m * 2 % universe)).collect();
    let exclude: Vec<CellMemberId> = (0..1024u64).map(|m| CellMemberId::U64((m * 2 + 1) % universe)).collect();
    let make = |lists: bool| -> WindowReduceRankSpec {
        let mut spec = rank(ratio(), 100);
        if lists {
            spec.members = CellMemberFilter { include: Some(include.clone()), exclude: exclude.clone() };
        }
        spec
    };
    for lists in [false, true] {
        let items: Vec<WindowReduceRankBatchItem> =
            keys.iter().map(|k| WindowReduceRankBatchItem { key: k.clone(), spec: make(lists) }).collect();
        if !answered(&exec(&engine, Command::WindowReduceRankBatch { queries: items.clone() })) {
            eprintln!("SCALE batch_64 lists={lists} refused or empty; not measured");
            continue;
        }
        for round in 0..rounds {
            let order: [bool; 2] = if round % 2 == 0 { [true, false] } else { [false, true] };
            for batched in order {
                let (us, probe) = if batched {
                    timed(runs, |_| assert!(answered(&exec(&engine, Command::WindowReduceRankBatch { queries: items.clone() }))))
                } else {
                    timed(runs, |_| {
                        for key in &keys {
                            assert!(read(&engine, key, make(lists)));
                        }
                    })
                };
                let how = if batched { "batch_of_64" } else { "64_singles" };
                report(&format!("{how}_r{round}"), &format!("member_lists={lists} rows/key={}", samples * cells), us, &probe);
            }
        }
    }
}

/// A merged read over several keys on one shard. The engine refuses a read that selects more than
/// 262,144 cells or 1024 samples over all its keys, so each case here sits just under that: 64 keys
/// of 16 samples x 250 cells, 16 keys of 16 x 1000, and 3 keys of 16 x 4096 are all about a quarter
/// million cells. A case the engine refuses is reported as refused and not timed.
fn fanin_phase(dir: &std::path::Path) {
    let runs = env_usize("WRX_RUNS", 20);
    let samples = 16usize;
    let engine = engine_in(dir);
    for (n_keys, cells) in [(64usize, 250usize), (16, 1000), (3, 4096)] {
        let keys: Vec<String> = (0..n_keys as u64).map(|k| base::stored_key(10_000 + k)).collect();
        for key in &keys {
            seed(&engine, key, samples, cells, 50_000);
        }
        let command = || Command::WindowReduceFanInRank { keys: keys.clone(), spec: rank(lane("impressions"), 100) };
        if !answered(&exec(&engine, command())) {
            eprintln!("SCALE fan_in keys={n_keys} cells/sample={cells} refused or empty at {} cells; not measured", n_keys * samples * cells);
            continue;
        }
        let (us, probe) = timed(runs, |_| assert!(answered(&exec(&engine, command()))));
        report("fan_in", &format!("keys={n_keys} cells_total={}", n_keys * samples * cells), us, &probe);
    }
}

/// A rollup of 1024 samples (the engine's bound), each run on a key of its own.
fn rollup_phase(dir: &std::path::Path) {
    let cells = env_usize("WRX_ROLLUP_CELLS", 64);
    let universe = env_usize("WRX_UNIVERSE", 20_000) as u64;
    let n = env_usize("WRX_RUNS", 10);
    let engine = engine_in(dir);
    let samples = 1024usize;
    for k in 0..(n + 2) as u64 {
        seed(&engine, &base::stored_key(k + 1), samples, cells, universe);
    }
    let span = 100 * (samples as u64 + 1);
    let (us, probe) = timed(n, |i| {
        let key = base::stored_key(i.min(n + 1) as u64 + 1);
        let response = exec(
            &engine,
            Command::WindowReduceRollup {
                key,
                spec: WindowReduceRollupSpec {
                    older_than_ms: span,
                    bucket_ms: span / env_usize("WRX_ROLLUP_BUCKETS", 32) as u64,
                    cap: None,
                    anchor: Default::default(),
                    coarser_tiers: Vec::new(),
                    truncate: None,
                },
            },
        );
        assert!(response.status.ok, "{:?}", response.status);
    });
    report("rollup_1024_samples", &format!("cells/sample={cells} buckets=8"), us, &probe);
}

// ------------------------------------------------------------------------------------------
// Keeping a key bounded: the cap, the tiers, the truncation and the removal
// ------------------------------------------------------------------------------------------

/// What one rollup call answered: (cells the cap dropped, samples after, buckets folded).
fn rollup_once(engine: &TemporalEngine, key: String, spec: WindowReduceRollupSpec) -> (u64, u64, u64) {
    use crate::types::CommandResponse;
    let response = exec(engine, Command::WindowReduceRollup { key, spec });
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::WindowReduceRollupReceipt { cells_dropped, samples_after, buckets_folded, .. } => {
            (cells_dropped, samples_after, buckets_folded)
        }
        other => panic!("a rollup answered {other:?}"),
    }
}

/// A call folds the OLDEST UNSETTLED bucket and no more, so a key is settled by calling until a call
/// folds none. Answers (calls that folded a bucket, cells the cap dropped in all, samples after).
fn settle(engine: &TemporalEngine, key: &str, spec: &WindowReduceRollupSpec) -> (u64, u64, u64) {
    let (mut calls, mut dropped) = (0u64, 0u64);
    loop {
        let (d, after, folded) = rollup_once(engine, key.to_string(), spec.clone());
        dropped += d;
        if folded == 0 {
            return (calls, dropped, after);
        }
        calls += 1;
    }
}

fn median(micros: &[f64]) -> f64 {
    let mut sorted = micros.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
    percentile(&sorted, 0.5)
}

/// Times each setting once per round, the settings in turn, so a slow stretch of the machine falls on
/// all of them. `op(setting, run)` works on a key of its own (a rolled key is not rolled again) and
/// answers two detail numbers for the report. Two runs per setting come first, untimed. The probe
/// spans every setting, so `ops/s` and `other_cpu` in the lines are the whole loop's.
fn interleaved(n: usize, settings: usize, mut op: impl FnMut(usize, usize) -> (u64, u64)) -> (Vec<Vec<f64>>, Vec<(u64, u64)>, Probe) {
    for s in 0..settings {
        op(s, n);
        op(s, n + 1);
    }
    let probe = Probe::start();
    let mut micros = vec![Vec::new(); settings];
    let mut detail = vec![(0u64, 0u64); settings];
    for i in 0..n {
        for s in 0..settings {
            let started = Instant::now();
            detail[s] = op(s, i);
            micros[s].push(started.elapsed().as_nanos() as f64 / 1_000.0);
        }
    }
    (micros, detail, probe)
}

/// The key of setting `s`, run `i`: every setting has its own `n + 2` keys.
fn setting_key(s: usize, i: usize) -> String {
    base::stored_key((s * 100 + i) as u64 + 1)
}

fn single_tier(span: u64, buckets: u64, cap: Option<WindowReduceCapSpec>) -> WindowReduceRollupSpec {
    WindowReduceRollupSpec {
        older_than_ms: span,
        bucket_ms: span / buckets,
        cap,
        anchor: Default::default(),
        coarser_tiers: Vec::new(),
        truncate: None,
    }
}

/// A rollup of 1024 samples into 32 buckets with and without a cap, the cap's controls and scores
/// varied. The bucket union holds about three times a sample's cells, and the cap keeps a quarter of a
/// sample's cells, so a cap that fires cuts most of each rolled sample.
fn rollcap_phase(dir: &std::path::Path) {
    let n = env_usize("WRX_CAP_RUNS", 6);
    let buckets = env_usize("WRX_ROLLUP_BUCKETS", 32) as u64;
    let samples = 1024usize;
    for cells in env_list("WRX_CAP_CELLS", &[64, 256, 1024]) {
        let universe = (cells * 3).min(4000) as u64;
        let keep = (cells / 4).max(1);
        let cap = |score: WindowReduceScore, group_by: Option<&str>, ppm: u32, over: usize| {
            Some(WindowReduceCapSpec {
                group_by: group_by.map(str::to_string),
                score,
                keep,
                protect_newest_ppm: ppm,
                trigger_over: over,
            })
        };
        let settings: Vec<(&str, Option<WindowReduceCapSpec>)> = vec![
            ("bucket_only", None),
            ("cap_lane", cap(lane("impressions"), None, 0, 0)),
            ("cap_ratio", cap(ratio(), None, 0, 0)),
            ("cap_wilson", cap(wilson(), None, 0, 0)),
            ("cap_lane_protect25", cap(lane("impressions"), None, 250_000, 0)),
            ("cap_lane_by_label", cap(lane("impressions"), Some("slot"), 0, 0)),
            ("cap_lane_not_fired", cap(lane("impressions"), None, 0, 4096)),
        ];
        let sub = dir.join(format!("cells{cells}"));
        std::fs::create_dir_all(&sub).unwrap();
        let engine = engine_in(&sub);
        for s in 0..settings.len() {
            for k in 0..n + 2 {
                seed(&engine, &setting_key(s, k), samples, cells, universe);
            }
        }
        let span = 100 * (samples as u64 + 1);
        let (micros, dropped, probe) = interleaved(n, settings.len(), |s, i| {
            let (calls, dropped, _) =
                settle(&engine, &setting_key(s, i.min(n + 1)), &single_tier(span, buckets, settings[s].1.clone()));
            (dropped, calls)
        });
        for (s, m) in micros.into_iter().enumerate() {
            let per_call = median(&m) / dropped[s].1.max(1) as f64;
            report(
                &format!("settle_{}", settings[s].0),
                &format!("cells/sample={cells} keep={keep} calls={} per_call={per_call:.0}us dropped={}", dropped[s].1, dropped[s].0),
                m,
                &probe,
            );
        }
        drop(engine);
        let _ = std::fs::remove_dir_all(&sub);
    }
}

/// A rollup of 1024 samples under one tier, two, three, three and a catch-all, and an age instead of a
/// stamp. The detail is the samples the key holds afterwards.
fn tiers_phase(dir: &std::path::Path) {
    let n = env_usize("WRX_CAP_RUNS", 6);
    let samples = 1024usize;
    for cells in env_list("WRX_CAP_CELLS", &[64, 256]) {
        let universe = (cells * 3).min(4000) as u64;
        let span = 100 * (samples as u64 + 1);
        let fine = span / 32;
        let tier = |older: u64, width: u64| WindowReduceRollupTier { older_than_ms: older, bucket_ms: width };
        let with = |tiers: Vec<WindowReduceRollupTier>| WindowReduceRollupSpec {
            coarser_tiers: tiers,
            ..single_tier(span, 32, None)
        };
        let settings: Vec<(&str, WindowReduceRollupSpec)> = vec![
            ("one_tier", single_tier(span, 32, None)),
            ("two_tiers", with(vec![tier(span / 2, fine * 4)])),
            ("three_tiers", with(vec![tier(span / 2, fine * 4), tier(span / 4, fine * 16)])),
            (
                "three_and_catch_all",
                with(vec![tier(span / 2, fine * 4), tier(span / 4, fine * 16), tier(span / 8, u64::MAX)]),
            ),
            (
                "age_anchor",
                WindowReduceRollupSpec { anchor: WindowReduceRollupAnchor::NewestMinusAge, older_than_ms: 100, ..single_tier(span, 32, None) },
            ),
        ];
        let sub = dir.join(format!("cells{cells}"));
        std::fs::create_dir_all(&sub).unwrap();
        let engine = engine_in(&sub);
        for s in 0..settings.len() {
            for k in 0..n + 2 {
                seed(&engine, &setting_key(s, k), samples, cells, universe);
            }
        }
        let (micros, after, probe) =
            interleaved(n, settings.len(), |s, i| {
                let (calls, _, samples_after) = settle(&engine, &setting_key(s, i.min(n + 1)), &settings[s].1);
                (samples_after, calls)
            });
        for (s, m) in micros.into_iter().enumerate() {
            let per_call = median(&m) / after[s].1.max(1) as f64;
            report(
                &format!("settle_tiers_{}", settings[s].0),
                &format!("cells/sample={cells} calls={} per_call={per_call:.0}us samples_after={}", after[s].1, after[s].0),
                m,
                &probe,
            );
        }
        drop(engine);
        let _ = std::fs::remove_dir_all(&sub);
    }
}

/// Like `seed`, but answers false at the first refusal instead of failing, so a series length the
/// engine does not accept is reported and skipped.
fn try_seed(engine: &TemporalEngine, key: &str, samples: usize, cells: usize, universe: u64) -> bool {
    let mut at = 0usize;
    while at < samples {
        let end = (at + 16).min(samples);
        let points: Vec<FeaturePoint> = (at..end)
            .map(|s| FeaturePoint { timestamp_ms: 100 * (s as u64 + 1), value: value(s as u64, cells, universe) })
            .collect();
        if !exec(engine, Command::FeatureAppend { key: key.to_string(), points }).status.ok {
            return false;
        }
        at = end;
    }
    true
}

/// Dropping the oldest half of a series by a truncation, at several series lengths. Nothing lies
/// below the rollup's cutoff, so the request is the truncation alone.
fn truncate_phase(dir: &std::path::Path) {
    let n = env_usize("WRX_CAP_RUNS", 6);
    let cells = 64usize;
    let universe = 192u64;
    for samples in env_list("WRX_TRUNC_SAMPLES", &[1000, 4000]) {
        let sub = dir.join(format!("samples{samples}"));
        std::fs::create_dir_all(&sub).unwrap();
        let engine = engine_in(&sub);
        let mut seeded = true;
        for k in 0..n + 2 {
            seeded &= try_seed(&engine, &setting_key(0, k), samples, cells, universe);
        }
        if !seeded {
            eprintln!("SCALE truncate samples={samples} the series was refused while seeding; not measured");
            continue;
        }
        let keep_last = samples / 2;
        let (micros, after, probe) = interleaved(n, 1, |_, i| {
            let spec = WindowReduceRollupSpec {
                older_than_ms: 0,
                bucket_ms: 1,
                truncate: Some(WindowReduceTruncateSpec { keep_last, trigger: None }),
                ..single_tier(0, 1, None)
            };
            let (_, samples_after, _) = rollup_once(&engine, setting_key(0, i.min(n + 1)), spec);
            (samples_after, 0)
        });
        for m in micros {
            report("truncate_oldest_half", &format!("samples={samples} cells/sample={cells} samples_after={}", after[0].0), m, &probe);
        }
        drop(engine);
        let _ = std::fs::remove_dir_all(&sub);
    }
}

/// Removing cells from a key of 1024 samples: the whole key, half the window, a set of included
/// members, a set of excluded members. The detail is the cells removed.
fn remove_phase(dir: &std::path::Path) {
    use crate::types::CommandResponse;
    let n = env_usize("WRX_CAP_RUNS", 6);
    let samples = 1024usize;
    for cells in env_list("WRX_CAP_CELLS", &[64, 256]) {
        let universe = (cells * 3).min(4000) as u64;
        let span = 100 * (samples as u64 + 1);
        let members = |first: u64| -> Vec<CellMemberId> { (0..64u64).map(|m| CellMemberId::U64((first + m * 3) % universe)).collect() };
        let settings: Vec<(&str, WindowReduceRemoveSpec)> = vec![
            ("remove_key", WindowReduceRemoveSpec::default()),
            ("remove_half_window", WindowReduceRemoveSpec { start_ms: Some(0), end_ms: Some(span / 2), ..Default::default() }),
            (
                "remove_64_included",
                WindowReduceRemoveSpec { members: CellMemberFilter { include: Some(members(1)), exclude: Vec::new() }, ..Default::default() },
            ),
            (
                "remove_all_but_64",
                WindowReduceRemoveSpec { members: CellMemberFilter { include: None, exclude: members(1) }, ..Default::default() },
            ),
        ];
        let sub = dir.join(format!("cells{cells}"));
        std::fs::create_dir_all(&sub).unwrap();
        let engine = engine_in(&sub);
        for s in 0..settings.len() {
            for k in 0..n + 2 {
                seed(&engine, &setting_key(s, k), samples, cells, universe);
            }
        }
        let (micros, removed, probe) = interleaved(n, settings.len(), |s, i| {
            let response = exec(
                &engine,
                Command::WindowReduceRemove { key: setting_key(s, i.min(n + 1)), spec: settings[s].1.clone() },
            );
            assert!(response.status.ok, "{:?}", response.status);
            match response.response {
                CommandResponse::WindowReduceRemoveReceipt { cells_removed, .. } => (cells_removed, 0),
                other => panic!("a removal answered {other:?}"),
            }
        });
        for (s, m) in micros.into_iter().enumerate() {
            report(settings[s].0, &format!("cells/sample={cells} cells_removed={}", removed[s].0), m, &probe);
        }
        drop(engine);
        let _ = std::fs::remove_dir_all(&sub);
    }
}

/// Many concurrent readers beside steady writers. The reader counts alternate order round by round.
fn conc_phase(dir: &std::path::Path) {
    let keys = env_usize("WRX_KEYS", 200);
    let samples = env_usize("WRX_SAMPLES", 16);
    let cells = env_usize("WRX_CELLS", 1024);
    let universe = env_usize("WRX_UNIVERSE", 20_000) as u64;
    let readers = env_list("WRX_READERS", &[1, 4, 16, 64]);
    let writers = env_usize("WRX_WRITERS", 2);
    let secs = env_usize("WRX_SECS", 10) as u64;
    let rounds = env_usize("WRX_ROUNDS", 3);
    let tails = tails_from_env();
    let engine = engine_in(dir);
    for k in 0..keys as u64 {
        seed(&engine, &base::stored_key(k + 1), samples, cells, universe);
    }
    let newest = 100 * samples as u64;
    for round in 0..rounds {
        let mut order = readers.clone();
        if round % 2 == 1 {
            order.reverse();
        }
        for r in order {
            let stop = AtomicBool::new(false);
            let probe = Probe::start();
            let (read_us, write_us) = std::thread::scope(|scope| {
                let mut read_handles = Vec::new();
                for t in 0..r {
                    let (engine, stop) = (&engine, &stop);
                    read_handles.push(scope.spawn(move || {
                        let mut us = Vec::new();
                        let mut i = t * 7919;
                        while !stop.load(Ordering::Relaxed) {
                            let key = base::stored_key((i % keys) as u64 + 1);
                            let score = if i % 2 == 0 { lane("impressions") } else { ratio() };
                            let started = Instant::now();
                            let ok = read(engine, &key, rank(score, 100));
                            us.push(started.elapsed().as_nanos() as f64 / 1_000.0);
                            assert!(ok);
                            i += 1;
                        }
                        us
                    }));
                }
                let mut write_handles = Vec::new();
                for t in 0..writers {
                    let (engine, stop) = (&engine, &stop);
                    write_handles.push(scope.spawn(move || {
                        let mut us = Vec::new();
                        let mut i = t * 104_729;
                        while !stop.load(Ordering::Relaxed) {
                            let key = base::stored_key((i % keys) as u64 + 1);
                            let started = Instant::now();
                            // The first 64 members of the newest sample's own walk: cells it already
                            // holds, so the write merges into the sample without growing it (a
                            // sample of 4096 cells refuses one more member).
                            let ok = merge(engine, &key, newest, value((samples - 1) as u64, 64, universe));
                            us.push(started.elapsed().as_nanos() as f64 / 1_000.0);
                            assert!(ok);
                            i += 1;
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        us
                    }));
                }
                std::thread::sleep(Duration::from_secs(secs));
                stop.store(true, Ordering::Relaxed);
                let reads: Vec<f64> = read_handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
                let writes: Vec<f64> = write_handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
                (reads, writes)
            });
            report(&format!("conc_reads_r{round}"), &format!("readers={r} writers={writers} keys={keys} tails={tails}"), read_us, &probe);
            report(&format!("conc_writes_r{round}"), &format!("readers={r} writers={writers} keys={keys} tails={tails}"), write_us, &probe);
        }
    }
}

#[test]
#[ignore]
fn window_reduce_scale_measurement() {
    let phases = std::env::var("WRX_PHASES").unwrap_or_else(|_| "pilot".to_string());
    let root = std::env::var("WRX_DIR").unwrap_or_else(|_| "/tmp".to_string());
    for phase in phases.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        // A data directory per phase, removed when the phase ends.
        let dir = tempfile::tempdir_in(&root).unwrap();
        eprintln!("SCALE ---- phase {phase} (rss {:.0}MB)", rss_mb());
        match phase {
            "pilot" => pilot(dir.path()),
            "write" => write(dir.path()),
            "rank" => rank_phase(dir.path()),
            "batch" => batch_phase(dir.path()),
            "fanin" => fanin_phase(dir.path()),
            "rollup" => rollup_phase(dir.path()),
            "conc" => conc_phase(dir.path()),
            "tails" => tails_phase(dir.path()),
            "rollcap" => rollcap_phase(dir.path()),
            "tiers" => tiers_phase(dir.path()),
            "truncate" => truncate_phase(dir.path()),
            "remove" => remove_phase(dir.path()),
            other => panic!("unknown phase {other}"),
        }
    }
}
