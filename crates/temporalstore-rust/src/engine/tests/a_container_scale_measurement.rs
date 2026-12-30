// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! LARGE-SCALE LATENCY OF THE HASH, SET, SORTED-SET AND LIST COMMANDS, THROUGH THE REAL `execute` PATH.
//!
//! Every case prints one `SCALE` line: p50, p99, max, ops/s and the CPU other processes used while it
//! ran (see `scale_measurement_support`). What a run does is chosen by environment, so a tier is a
//! command line, not a code change:
//!
//!   WRX_PHASES    comma list of: pilot hash set zset list conc      (default pilot)
//!   WRX_KEYS      containers per family                             (default 200)
//!   WRX_ELEMS     elements in each container                        (default 16384)
//!   WRX_RUNS      timed operations per point case                   (default 200)
//!   WRX_RUNS_WHOLE timed operations per whole-container read        (default 10)
//!   WRX_RUNS_WIDE timed operations per many-element write, remove, pop (default 50)
//!   WRX_WIDTHS    batch widths of the many-element commands         (default 64,256,1024)
//!   WRX_FAMILIES  families for `pilot` and `conc`                   (default hash,set,zset,list)
//!   WRX_READERS   reader thread counts for `conc`                   (default 1,16,64)
//!   WRX_WRITERS   writer threads for `conc`                         (default 2)
//!   WRX_SECS      seconds per `conc` case                           (default 5)
//!   WRX_ROUNDS    rounds for `conc`                                 (default 2)
//!   WRX_DIR       where the data directory goes                     (default /tmp)
//!
//!   WRX_PHASES=pilot cargo test --release --lib container_scale_measurement -- --ignored --nocapture --test-threads=1
//!
//! # Tiers
//!
//! * M: 200 containers of 16,384 elements per family.
//! * L: 8 containers of 65,536 elements per family. A fill to 262,144 elements took 10-13 minutes per
//!   family, so that size is covered by the growth curve instead (below).
//! * cap: the many-element rows at width 1,024, the most one set, sorted-set or list command takes.
//!
//! # Does latency stay flat as a container grows?
//!
//! Point reads do, and so do single-element set writes. Other writes and short range reads do not: their cost follows the size of the container
//! they touch, roughly linearly, while the bytes they add to disk stay constant. An ordered map with
//! O(log n) per-element cost would be flat here; these commands are not.
//!
//! The growth curve is one 1,024-element batch written into a container already holding N elements:
//!
//! ```text
//!   N         hash      set       zset      list
//!   1,024     14.5 ms   13.7 ms   13.6 ms   18.1 ms
//!   4,096     30.1 ms   29.2 ms   29.9 ms   27.3 ms
//!   16,384    117 ms    90.8 ms   91.8 ms   95.3 ms
//!   32,768    269 ms    194 ms    195 ms    181 ms
//! ```
//!
//! The bytes added to the directory per batch are constant (hash 196 KB, set 70 KB, zset 86 KB, list
//! 84 KB). The cost is per container, not per shard: the first batch into a fresh container takes
//! 9-10 ms with 131,072 elements already in the shard. Tracked in #4703.
//!
//! Per-op p50, tier M against tier L (4x the elements), other-process CPU about 200% in both:
//!
//! ```text
//!   case                          M          L          ratio
//!   hash_get                      16 us      17 us      1.1x   flat
//!   hash_len                      0.8 us     0.4 us     0.5x   flat
//!   hash_set_new                  3.1 ms     10.8 ms    3.5x
//!   hash_incrby                   2.4 ms     13.7 ms    5.6x
//!   hash_multiset_new (64)        9.6 ms     44 ms      4.6x
//!   hash_multiset_ttl (64)        85 ms      872 ms     10.3x  about 9x hash_multiset_new at M
//!   zset_rank                     1.2 ms     3.7 ms     3.1x
//!   zset_range_head100            1.0 ms     3.0 ms     2.9x
//!   zset_pop_min1                 2.1 ms     15.4 ms    7.3x
//!   zset_add_many_new (64)        19 ms      164 ms     8.5x
//!   list_push_right               1.6 ms     3.0 ms     1.8x
//!   list_remove_one               66 ms      280 ms     4.2x
//!   list_trim_head64              17 ms      68 ms      4.0x
//!   set_add_new                   2.4 ms     2.5 ms     1.0x   flat
//!   set_remove                    3.1 ms     3.1 ms     1.0x   flat
//!   set_is_member_present         5.5 us     3.1 us     0.6x   flat
//!   set_add_many_new (64)         10.7 ms    35.6 ms    3.3x
//!   set_add_many_new (1024)       106 ms     554 ms     5.2x
//!   set_remove_many (64)          9.7 ms     78.9 ms    8.2x
//! ```
//!
//! A single-element set write is flat; a many-element set write grows. A single-element hash write
//! (`hash_set_new`, 3.5x) does not stay flat.
//!
//! # Caveats
//!
//! * Synthetic 64-byte values, one in-process shard, no network, shared store, sync ack.
//! * The box was shared. Every line carries `other_cpu`; read a ratio only where both tiers ran at
//!   similar competing load. The set rows are tier M from a third run (100-170% other CPU) against tier
//!   L from the first (30%); the first two tier-M set runs were at about 1,500% and are not quoted.
//! * The concurrency cases (`conc`) at tier M ran under 600-780% competing CPU and are not quoted.
//! * `HashMultiSetIfTimestampOlder` is not timed: it needs a stored timestamp field in a format the
//!   harness would have to guess, and a wrong guess would time a refusal.
//! * Hash has no per-command element limit (a 1,025-field `HashMultiSet` is accepted); its cap row is
//!   still width 1,024 for comparison with the others.
//!
//! # What a case measures
//!
//! A container holds `WRX_ELEMS` elements, named so that the order of the names is the order of the
//! numbers. A reader reads elements the container holds, a writer that adds adds elements it does not,
//! and one that removes removes elements it holds, so the container the next case sees is the one the
//! last left, within the few hundred operations a case makes. Reads run first, writes next, removals
//! last.
//!
//! Every case asserts that what it timed was an answer: an OK status and at least the number of items
//! the case names. A read of an element that is not there, or a write refused, would otherwise be timed
//! and believed.
//!
//! The many-element commands (`HashMultiSet`, `HashMultiGet`, the set, sorted-set and list adds,
//! removes and pops) run at widths 64, 256 and 1024. 1,024 is the most elements one set, sorted-set or
//! list command may carry, so it is the cap case; the pilot prints whether a 1,025-element command is
//! refused. No command of these four families has a limit on how large the container may grow.
//!
//! `HashMultiSetIfTimestampOlder` is not timed: its stored timestamp is a field in a format the
//! command parses, and a fixture that guessed it would time a refusal.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::scale_measurement_support::{
    env_list, env_names, env_usize, mix, open, report, rss_mb, timed_ops, tree_bytes, Probe,
};
use super::*;
use crate::types::{CommandResponse, ZSetScoredMember};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const FAMILIES: [&str; 4] = ["hash", "set", "zset", "list"];

struct Tier {
    keys: usize,
    elems: usize,
    runs: usize,
    whole: usize,
    wide: usize,
    widths: Vec<usize>,
}

impl Tier {
    fn from_env() -> Tier {
        let elems = env_usize("WRX_ELEMS", 16_384);
        assert!(elems >= 2048, "a container of fewer than 2048 elements has no middle to read");
        Tier {
            keys: env_usize("WRX_KEYS", 200),
            elems,
            runs: env_usize("WRX_RUNS", 200),
            whole: env_usize("WRX_RUNS_WHOLE", 10),
            wide: env_usize("WRX_RUNS_WIDE", 50).min(env_usize("WRX_RUNS", 200)),
            widths: env_list("WRX_WIDTHS", &[64, 256, 1024]),
        }
    }

    fn params(&self) -> String {
        format!("keys={} elems={}", self.keys, self.elems)
    }
}

fn key_of(family: &str, k: usize) -> String {
    format!("{family}:{k:05}")
}

/// A member or an element: eleven bytes whose order is the order of `id`.
fn member(id: u64) -> Vec<u8> {
    format!("m{id:010}").into_bytes()
}

fn field(id: u64) -> String {
    format!("f{id:010}")
}

/// A 64-byte value.
fn payload(id: u64) -> Vec<u8> {
    let mut text = String::with_capacity(64);
    let mut x = mix(id);
    while text.len() < 64 {
        text.push_str(&format!("{x:016x}"));
        x = mix(x);
    }
    text.truncate(64);
    text.into_bytes()
}

fn score_of(id: u64) -> f64 {
    (mix(id) % 1_000_000) as f64
}

/// The command that fills `lo..hi` of a container of `family`.
fn fill_cmd(family: &str, key: &str, lo: usize, hi: usize) -> Command {
    let key = key.to_string();
    match family {
        "hash" => Command::HashMultiSet {
            key,
            entries: (lo..hi).map(|id| (field(id as u64), payload(id as u64))).collect(),
        },
        "set" => Command::SetAddMany { key, members: (lo..hi).map(|id| member(id as u64)).collect() },
        "zset" => Command::ZSetAddMany {
            key,
            members: (lo..hi)
                .map(|id| ZSetScoredMember { member: member(id as u64), score: score_of(id as u64) })
                .collect(),
        },
        "list" => Command::ListPushMany { key, members: (lo..hi).map(|id| member(id as u64)).collect(), left: false },
        other => panic!("unknown family {other}"),
    }
}

/// How many things an answer holds: the members, values or entries it lists, the bytes it returns, or
/// the number an integer answer states.
fn items(r: &ExecuteResponse) -> usize {
    match &r.response {
        CommandResponse::Members { members } => members.len(),
        CommandResponse::Values { values } => values.iter().filter(|v| v.is_some()).count(),
        CommandResponse::HashEntries { entries } => entries.len(),
        CommandResponse::Bytes { value } => value.as_ref().map_or(0, |v| v.len().max(1)),
        CommandResponse::Integer { value } => (*value).max(0) as usize,
        _ => 0,
    }
}

fn exec(engine: &TemporalEngine, command: Command) -> ExecuteResponse {
    engine.execute(ExecuteRequest { shard_id: 1, command })
}

/// Times `n` commands made by `make`, each of which must answer with an OK status and at least
/// `min_items` items.
fn case(
    engine: &TemporalEngine,
    label: &str,
    params: &str,
    n: usize,
    min_items: usize,
    mut make: impl FnMut(usize) -> Command,
) {
    let mut bad = 0usize;
    let mut first = String::new();
    let (us, probe) = timed_ops(n, |i| {
        let r = exec(engine, make(i));
        if !r.status.ok || items(&r) < min_items {
            bad += 1;
            if first.is_empty() {
                first = format!("{:?} {:?}", r.status, r.response).chars().take(300).collect();
            }
        }
    });
    assert!(bad == 0, "{label} {params}: {bad} of {} answers were not real answers (want ok and {min_items}+ items); first: {first}", n + 2);
    report(label, params, us, &probe);
}

/// A read that finds and a read that does not must not answer the same, or a case of either proves
/// nothing.
fn differs(engine: &TemporalEngine, what: &str, present: Command, absent: Command) {
    let (a, b) = (exec(engine, present), exec(engine, absent));
    assert!(a.status.ok && b.status.ok, "{what}: a probe was refused");
    assert_ne!(format!("{:?}", a.response), format!("{:?}", b.response), "{what}: a present and an absent element answer alike");
}

/// Ids no case has used: each case takes a span of its own.
struct Fresh(u64);

impl Fresh {
    fn take(&mut self, span: u64) -> u64 {
        let start = self.0;
        self.0 += span;
        start
    }
}

/// Fills `tier.keys` containers and prints how long it took and whether a write got slower as the
/// container grew (the first, middle and last eight batches of the first container).
fn seed_all(engine: &TemporalEngine, family: &str, tier: &Tier, dir: &std::path::Path) {
    let (rss0, dir0, started) = (rss_mb(), tree_bytes(dir), Instant::now());
    let mut first_key_batches: Vec<f64> = Vec::new();
    for k in 0..tier.keys {
        let key = key_of(family, k);
        let mut at = 0usize;
        while at < tier.elems {
            let end = (at + 1024).min(tier.elems);
            let command = fill_cmd(family, &key, at, end);
            // The batch that takes the first container past a power of two prints its own line: what
            // it took and the bytes it added to the data directory, so the growth of a write with the
            // size of the container it lands in is a curve and not two endpoints.
            let mark = k == 0 && at >= 1024 && at.is_power_of_two();
            let bytes_before = if mark { tree_bytes(dir) } else { 0 };
            let began = Instant::now();
            let r = exec(engine, command);
            let micros = began.elapsed().as_nanos() as f64 / 1_000.0;
            if mark {
                eprintln!(
                    "SCALE growth_{family:<20} elems_before={at:<8} batch1024_us={micros:>10.0} dir_added_kb={:>8.0}",
                    (tree_bytes(dir) - bytes_before) as f64 / 1024.0
                );
            }
            if k == 0 {
                first_key_batches.push(micros);
            }
            // The first batch of the last container: the same write into an empty container, with the
            // shard now holding every container before it. Equal to the first container's first batch
            // means a write costs what its own container holds, not what the shard holds.
            if k + 1 == tier.keys && tier.keys > 1 && at == 0 {
                eprintln!("SCALE lastkey_{family:<19} first_batch1024_us={micros:.0} (shard already holds {} elements)", k * tier.elems);
            }
            assert!(r.status.ok, "seeding {key}: {:?}", r.status);
            at = end;
        }
    }
    let secs = started.elapsed().as_secs_f64();
    let total = (tier.keys * tier.elems) as f64;
    let mean = |s: &[f64]| s.iter().sum::<f64>() / s.len().max(1) as f64;
    let b = &first_key_batches;
    let last8 = &b[b.len().saturating_sub(8)..];
    let mid = b.len() / 2;
    let mid8 = &b[mid.saturating_sub(4)..(mid + 4).min(b.len())];
    let first8 = &b[..8.min(b.len())];
    eprintln!(
        "SCALE seed_{family:<20} {} seed={secs:.1}s ({:.0} elems/s) batch1024_us first8={:.0} mid8={:.0} last8={:.0} dir={:.1}MB ({:.0} B/elem) rss+={:.1}MB",
        tier.params(),
        total / secs.max(1e-9),
        mean(first8),
        mean(mid8),
        mean(last8),
        (tree_bytes(dir) - dir0) as f64 / 1e6,
        (tree_bytes(dir) - dir0) as f64 / total,
        rss_mb() - rss0
    );
}

/// One container of each family, filled; whether a command one element past the cap is refused.
fn pilot(dir: &std::path::Path, families: &[String]) {
    for family in families {
        let sub = dir.join(family);
        std::fs::create_dir_all(&sub).unwrap();
        let engine = open(&sub);
        let mut tier = Tier::from_env();
        tier.keys = env_usize("WRX_PILOT_KEYS", 1);
        seed_all(&engine, family, &tier, &sub);
        let r = exec(&engine, fill_cmd(family, &key_of(family, 9999), 0, 1025));
        eprintln!("SCALE cap_check family={family} width=1025 refused={}", !r.status.ok);
        drop(engine);
        let _ = std::fs::remove_dir_all(&sub);
    }
}

fn hash_phase(dir: &std::path::Path) {
    let t = Tier::from_env();
    let e = open(dir);
    seed_all(&e, "hash", &t, dir);
    let (keys, elems, runs, whole, wide) = (t.keys, t.elems as u64, t.runs, t.whole, t.wide);
    let p = t.params();
    let key = |i: usize| key_of("hash", i % keys);
    let rid = |i: usize, salt: u64| mix(i as u64 ^ salt) % elems;
    let mut fresh = Fresh(elems);
    let max_w = *t.widths.iter().max().unwrap() as u64;

    differs(
        &e,
        "hash_get",
        Command::HashGet { key: key(0), field: field(rid(0, 1)) },
        Command::HashGet { key: key(0), field: field(elems + 99_999_999) },
    );
    case(&e, "hash_get", &p, runs, 1, |i| Command::HashGet { key: key(i), field: field(rid(i, 1)) });
    case(&e, "hash_field_exists", &p, runs, 1, |i| Command::HashFieldExists { key: key(i), field: field(rid(i, 2)) });
    case(&e, "hash_len", &p, runs, t.elems, |i| Command::HashLen { key: key(i) });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        case(&e, "hash_multiget", &format!("{p} width={w}{cap}"), runs, w, |i| Command::HashMultiGet {
            key: key(i),
            fields: (0..w as u64).map(|j| field((rid(i, 3) + j) % elems)).collect(),
        });
    }
    case(&e, "hash_getall", &p, whole, t.elems, |i| Command::HashGetAll { key: key(i) });

    case(&e, "hash_set_over", &p, runs, 0, |i| Command::HashSet {
        key: key(i),
        field: field(rid(i, 4)),
        value: payload(i as u64 ^ 0xF0F0),
    });
    let base = fresh.take((runs as u64 + 2) * 2);
    case(&e, "hash_set_new", &p, runs, 0, |i| Command::HashSet {
        key: key(i),
        field: field(base + i as u64),
        value: payload(i as u64),
    });
    differs(
        &e,
        "hash_incrby",
        Command::HashIncrBy { key: key(0), field: "ctr_probe".to_string(), increment: 1 },
        Command::HashIncrBy { key: key(0), field: "ctr_probe".to_string(), increment: 100 },
    );
    case(&e, "hash_incrby", &p, runs, 1, |i| Command::HashIncrBy {
        key: key(i),
        field: format!("ctr{}", i % 64),
        increment: 1,
    });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        let params = format!("{p} width={w}{cap}");
        case(&e, "hash_multiset_over", &params, wide, 0, |i| {
            let lo = rid(i, 5).min(elems - w as u64);
            Command::HashMultiSet {
                key: key(i),
                entries: (lo..lo + w as u64).map(|id| (field(id), payload(id ^ 0xAA))).collect(),
            }
        });
        let base = fresh.take((runs as u64 + 2) * max_w);
        case(&e, "hash_multiset_new", &params, wide, 0, |i| {
            let lo = base + i as u64 * w as u64;
            Command::HashMultiSet {
                key: key(i),
                entries: (lo..lo + w as u64).map(|id| (field(id), payload(id))).collect(),
            }
        });
    }
    let base = fresh.take((runs as u64 + 2) * 64);
    case(&e, "hash_multiset_ttl", &format!("{p} width=64"), wide, 0, |i| {
        let lo = base + i as u64 * 64;
        Command::HashMultiSetWithTtl {
            key: key(i),
            entries: (lo..lo + 64).map(|id| (field(id), payload(id))).collect(),
            ttl_ms: 3_600_000,
        }
    });
    case(&e, "hash_delete", &p, runs, 1, |i| Command::HashDelete {
        key: key(i),
        field: field((i as u64 * 7919) % elems),
    });
}

fn set_phase(dir: &std::path::Path) {
    let t = Tier::from_env();
    let e = open(dir);
    seed_all(&e, "set", &t, dir);
    let (keys, elems, runs, whole, wide) = (t.keys, t.elems as u64, t.runs, t.whole, t.wide);
    let p = t.params();
    let key = |i: usize| key_of("set", i % keys);
    let rid = |i: usize, salt: u64| mix(i as u64 ^ salt) % elems;
    let mut fresh = Fresh(elems);
    let max_w = *t.widths.iter().max().unwrap() as u64;

    differs(
        &e,
        "set_is_member",
        Command::SetIsMember { key: key(0), member: member(rid(0, 1)) },
        Command::SetIsMember { key: key(0), member: member(elems + 99_999_999) },
    );
    case(&e, "set_is_member_present", &p, runs, 1, |i| Command::SetIsMember { key: key(i), member: member(rid(i, 1)) });
    case(&e, "set_is_member_absent", &p, runs, 0, |i| Command::SetIsMember {
        key: key(i),
        member: member(elems + 50_000_000 + i as u64),
    });
    case(&e, "set_card", &p, runs, t.elems, |i| Command::SetCard { key: key(i) });
    for limit in [100usize, 1000] {
        let want = limit.min(t.elems / 2);
        case(&e, "set_scan", &format!("{p} limit={limit}"), runs, want, |i| Command::SetScan {
            key: key(i),
            after: member(rid(i, 2).min(elems - 2 * limit as u64)),
            limit,
        });
    }
    case(&e, "set_members", &p, whole, t.elems, |i| Command::SetMembers { key: key(i) });

    let base = fresh.take(runs as u64 + 2);
    case(&e, "set_add_new", &p, runs, 0, |i| Command::SetAdd { key: key(i), member: member(base + i as u64) });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        let params = format!("{p} width={w}{cap}");
        let base = fresh.take((runs as u64 + 2) * max_w);
        case(&e, "set_add_many_new", &params, wide, 0, |i| {
            let lo = base + i as u64 * w as u64;
            Command::SetAddMany { key: key(i), members: (lo..lo + w as u64).map(member).collect() }
        });
        case(&e, "set_add_many_present", &params, wide, 0, |i| {
            let lo = rid(i, 3).min(elems - w as u64);
            Command::SetAddMany { key: key(i), members: (lo..lo + w as u64).map(member).collect() }
        });
    }
    case(&e, "set_remove", &p, runs, 0, |i| Command::SetRemove { key: key(i), member: member((i as u64 * 7919) % elems) });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        case(&e, "set_remove_many", &format!("{p} width={w}{cap}"), wide, 0, |i| {
            let lo = ((i as u64 * w as u64) % (elems - w as u64)).max(1);
            Command::SetRemoveMany { key: key(i), members: (lo..lo + w as u64).map(member).collect() }
        });
    }
}

fn zset_phase(dir: &std::path::Path) {
    let t = Tier::from_env();
    let e = open(dir);
    seed_all(&e, "zset", &t, dir);
    let (keys, elems, runs, whole, wide) = (t.keys, t.elems as u64, t.runs, t.whole, t.wide);
    let p = t.params();
    let key = |i: usize| key_of("zset", i % keys);
    let rid = |i: usize, salt: u64| mix(i as u64 ^ salt) % elems;
    let mut fresh = Fresh(elems);
    let max_w = *t.widths.iter().max().unwrap() as u64;
    let head = 100usize.min(t.elems);

    differs(
        &e,
        "zset_score",
        Command::ZSetScore { key: key(0), member: member(rid(0, 1)) },
        Command::ZSetScore { key: key(0), member: member(elems + 99_999_999) },
    );
    differs(
        &e,
        "zset_rank",
        Command::ZSetRank { key: key(0), member: member(rid(0, 1)), rev: false },
        Command::ZSetRank { key: key(0), member: member(elems + 99_999_999), rev: false },
    );
    case(&e, "zset_score", &p, runs, 1, |i| Command::ZSetScore { key: key(i), member: member(rid(i, 1)) });
    case(&e, "zset_rank", &p, runs, 0, |i| Command::ZSetRank { key: key(i), member: member(rid(i, 2)), rev: false });
    case(&e, "zset_card", &p, runs, t.elems, |i| Command::ZSetCard { key: key(i) });
    case(&e, "zset_range_head100", &p, runs, head, |i| Command::ZSetRange { key: key(i), start: 0, stop: 99, rev: false });
    case(&e, "zset_range_mid100", &p, runs, head, |i| Command::ZSetRange {
        key: key(i),
        start: (elems / 2) as i64,
        stop: (elems / 2 + 99) as i64,
        rev: false,
    });
    case(&e, "zset_range_tail100", &p, runs, head, |i| Command::ZSetRange { key: key(i), start: 0, stop: 99, rev: true });
    let span = 1_000_000.0 * 100.0 / elems as f64;
    case(&e, "zset_range_by_score100", &p, runs, 1, |i| {
        let lo = (mix(i as u64 ^ 9) % 900_000) as f64;
        Command::ZSetRangeByScore { key: key(i), min: lo, max: lo + span, min_exclusive: false, max_exclusive: false, rev: false }
    });
    case(&e, "zset_scan", &format!("{p} limit=100"), runs, 100.min(t.elems / 2), |i| Command::ZSetScan {
        key: key(i),
        after: member(rid(i, 3).min(elems - 200)),
        limit: 100,
    });
    case(&e, "zset_range_whole", &p, whole, t.elems, |i| Command::ZSetRange { key: key(i), start: 0, stop: -1, rev: false });

    let base = fresh.take(runs as u64 + 2);
    case(&e, "zset_add_new", &p, runs, 0, |i| Command::ZSetAdd {
        key: key(i),
        member: member(base + i as u64),
        score: score_of(base + i as u64),
    });
    case(&e, "zset_incrby", &p, runs, 0, |i| Command::ZSetIncrBy { key: key(i), member: member(rid(i, 4)), increment: 1.0 });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        let params = format!("{p} width={w}{cap}");
        let base = fresh.take((runs as u64 + 2) * max_w);
        case(&e, "zset_add_many_new", &params, wide, 0, |i| {
            let lo = base + i as u64 * w as u64;
            Command::ZSetAddMany {
                key: key(i),
                members: (lo..lo + w as u64).map(|id| ZSetScoredMember { member: member(id), score: score_of(id) }).collect(),
            }
        });
        case(&e, "zset_add_many_rescore", &params, wide, 0, |i| {
            let lo = rid(i, 5).min(elems - w as u64);
            Command::ZSetAddMany {
                key: key(i),
                members: (lo..lo + w as u64)
                    .map(|id| ZSetScoredMember { member: member(id), score: score_of(id ^ 0x55) })
                    .collect(),
            }
        });
    }
    case(&e, "zset_remove", &p, runs, 0, |i| Command::ZSetRemove { key: key(i), member: member((i as u64 * 7919) % elems) });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        case(&e, "zset_remove_many", &format!("{p} width={w}{cap}"), wide, 0, |i| {
            let lo = ((i as u64 * w as u64) % (elems - w as u64)).max(1);
            Command::ZSetRemoveMany { key: key(i), members: (lo..lo + w as u64).map(member).collect() }
        });
    }
    case(&e, "zset_pop_min1", &p, runs, 1, |i| Command::ZSetPop { key: key(i), min: true, count: 1 });
    case(&e, "zset_pop_min100", &p, wide, 1, |i| Command::ZSetPop { key: key(i), min: true, count: 100 });
}

fn list_phase(dir: &std::path::Path) {
    let t = Tier::from_env();
    let e = open(dir);
    seed_all(&e, "list", &t, dir);
    let (keys, elems, runs, whole, wide) = (t.keys, t.elems as u64, t.runs, t.whole, t.wide);
    let p = t.params();
    let key = |i: usize| key_of("list", i % keys);
    let rid = |i: usize, salt: u64| mix(i as u64 ^ salt) % elems;
    let mut fresh = Fresh(elems);
    let head = 100usize.min(t.elems);

    case(&e, "list_len", &p, runs, t.elems, |i| Command::ListLen { key: key(i) });
    case(&e, "list_range_head100", &p, runs, head, |i| Command::ListRange { key: key(i), start: 0, stop: 99 });
    case(&e, "list_range_mid100", &p, runs, head, |i| Command::ListRange {
        key: key(i),
        start: (elems / 2) as i64,
        stop: (elems / 2 + 99) as i64,
    });
    case(&e, "list_range_tail100", &p, runs, head, |i| Command::ListRange { key: key(i), start: -100, stop: -1 });
    case(&e, "list_range_whole", &p, whole, t.elems, |i| Command::ListRange { key: key(i), start: 0, stop: -1 });

    case(&e, "list_set_mid", &p, runs, 0, |i| Command::ListSet {
        key: key(i),
        index: (elems / 2) as i64,
        member: member(i as u64 ^ 0x77),
    });
    let base = fresh.take(runs as u64 + 2);
    case(&e, "list_push_right", &p, runs, 0, |i| Command::ListPush { key: key(i), member: member(base + i as u64), left: false });
    case(&e, "list_push_left", &p, runs, 0, |i| Command::ListPush { key: key(i), member: member(base + i as u64), left: true });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        let params = format!("{p} width={w}{cap}");
        case(&e, "list_push_many_right", &params, wide, 0, |i| {
            let lo = i as u64 * w as u64;
            Command::ListPushMany { key: key(i), members: (lo..lo + w as u64).map(member).collect(), left: false }
        });
        case(&e, "list_push_many_left", &params, wide, 0, |i| {
            let lo = i as u64 * w as u64;
            Command::ListPushMany { key: key(i), members: (lo..lo + w as u64).map(member).collect(), left: true }
        });
    }
    case(&e, "list_remove_one", &p, wide, 0, |i| Command::ListRemove { key: key(i), count: 1, member: member(rid(i, 6)) });
    case(&e, "list_pop_left", &p, runs, 1, |i| Command::ListPop { key: key(i), left: true });
    case(&e, "list_pop_right", &p, runs, 1, |i| Command::ListPop { key: key(i), left: false });
    for &w in &t.widths {
        let cap = if w >= 1024 { " (cap)" } else { "" };
        case(&e, "list_pop_many_left", &format!("{p} width={w}{cap}"), wide, 1, |i| {
            Command::ListPopMany { key: key(i), left: true, count: w }
        });
    }
    case(&e, "list_trim_head64", &p, wide.min(8), 0, |i| Command::ListTrim { key: key(i), start: 64, stop: -1 });
}

fn reader_cmd(family: &str, keys: usize, elems: u64, i: usize) -> Command {
    let key = key_of(family, i % keys);
    let id = mix(i as u64) % elems;
    match (family, i % 2) {
        ("hash", 0) => Command::HashGet { key, field: field(id) },
        ("hash", _) => Command::HashMultiGet { key, fields: (0..64u64).map(|j| field((id + j) % elems)).collect() },
        ("set", 0) => Command::SetIsMember { key, member: member(id) },
        ("set", _) => Command::SetScan { key, after: member(id.min(elems.saturating_sub(300))), limit: 100 },
        ("zset", 0) => Command::ZSetScore { key, member: member(id) },
        ("zset", _) => Command::ZSetRange { key, start: 0, stop: 99, rev: false },
        ("list", 0) => Command::ListRange { key, start: 0, stop: 99 },
        ("list", _) => Command::ListLen { key },
        _ => panic!("unknown family {family}"),
    }
}

/// A write that changes nothing about the container's size: it rewrites an element it holds.
fn writer_cmd(family: &str, keys: usize, elems: u64, i: usize) -> Command {
    let key = key_of(family, i % keys);
    let id = mix(i as u64 ^ 0xDEAD) % elems;
    match family {
        "hash" => Command::HashSet { key, field: field(id), value: payload(id ^ 0x99) },
        "set" => Command::SetAdd { key, member: member(id) },
        "zset" => Command::ZSetIncrBy { key, member: member(id), increment: 1.0 },
        "list" => Command::ListSet { key, index: (elems / 2) as i64, member: member(id) },
        _ => panic!("unknown family {family}"),
    }
}

/// Many concurrent readers beside steady writers, one family at a time. The reader counts alternate
/// order round by round.
fn conc_phase(dir: &std::path::Path, families: &[String]) {
    let keys = env_usize("WRX_KEYS", 200);
    let elems = env_usize("WRX_ELEMS", 16_384) as u64;
    let readers = env_list("WRX_READERS", &[1, 16, 64]);
    let writers = env_usize("WRX_WRITERS", 2);
    let secs = env_usize("WRX_SECS", 5) as u64;
    let rounds = env_usize("WRX_ROUNDS", 2);
    for family in families {
        let sub = dir.join(family);
        std::fs::create_dir_all(&sub).unwrap();
        let engine = open(&sub);
        let tier = Tier::from_env();
        seed_all(&engine, family, &tier, &sub);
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
                                let command = reader_cmd(family, keys, elems, i);
                                let started = Instant::now();
                                let response = exec(engine, command);
                                us.push(started.elapsed().as_nanos() as f64 / 1_000.0);
                                assert!(response.status.ok && items(&response) > 0, "{family} reader: {:?} {:?}", response.status, response.response);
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
                                let command = writer_cmd(family, keys, elems, i);
                                let started = Instant::now();
                                let response = exec(engine, command);
                                us.push(started.elapsed().as_nanos() as f64 / 1_000.0);
                                assert!(response.status.ok, "{family} writer: {:?}", response.status);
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
                let params = format!("readers={r} writers={writers} keys={keys} elems={elems}");
                report(&format!("conc_{family}_reads_r{round}"), &params, read_us, &probe);
                report(&format!("conc_{family}_writes_r{round}"), &params, write_us, &probe);
            }
        }
        drop(engine);
        let _ = std::fs::remove_dir_all(&sub);
    }
}

#[test]
#[ignore]
fn container_scale_measurement() {
    let phases = std::env::var("WRX_PHASES").unwrap_or_else(|_| "pilot".to_string());
    let root = std::env::var("WRX_DIR").unwrap_or_else(|_| "/tmp".to_string());
    let families = env_names("WRX_FAMILIES", &FAMILIES);
    for phase in phases.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        // A data directory per phase, removed when the phase ends.
        let dir = tempfile::tempdir_in(&root).unwrap();
        eprintln!("SCALE ---- phase {phase} (rss {:.0}MB)", rss_mb());
        match phase {
            "pilot" => pilot(dir.path(), &families),
            "hash" => hash_phase(dir.path()),
            "set" => set_phase(dir.path()),
            "zset" => zset_phase(dir.path()),
            "list" => list_phase(dir.path()),
            "conc" => conc_phase(dir.path(), &families),
            other => panic!("unknown phase {other}"),
        }
    }
}
