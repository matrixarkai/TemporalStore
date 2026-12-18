// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CAPPED MAINTENANCE HOLD DOES NOT GROW WITH THE STORE PAST ITS CAP.
//!
//! Each capped maintenance step takes its write hold through `with_state_mut_capped` and reports
//! the entries it visited. A hold's TIME cannot gate CI; its entry COUNT can. This file runs the
//! same pass over two store sizes, five times apart, and asserts each step's largest hold stays
//! within what the step's cap allows -- a hold past it has lost its cap.
//!
//! The store is spread over 1,024 routing buckets, so a bucket holds several keys. A compaction
//! round is capped by buckets and bytes, so its hold follows the keys its buckets hold.

use super::*;
use crate::engine::shard_guard::{capped_step_report, reset_capped_steps, set_hold_probe};
use crate::engine::recovery_sweep_compact::{
    set_finish_without_image_for_test, whole_shard_finishes_on_this_thread_for_test,
};
use std::collections::BTreeSet;

/// Puts the test-build finish back to its default (records only, as in release) however the test ends.
struct FinishMode;

impl FinishMode {
    fn records_only(on: bool) -> Self {
        set_finish_without_image_for_test(on);
        FinishMode
    }
}

impl Drop for FinishMode {
    fn drop(&mut self) {
        set_finish_without_image_for_test(true);
    }
}

const ROUTING_END: u32 = 1023;
const SMALL: usize = 2_000;
const LARGE: usize = 10_000;
/// The buckets one round of these passes takes.
const ROUND_BUCKETS: usize = 200;

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: ROUTING_END, readonly: false,
        table_name: String::new(),
    }).status.ok);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: Config { version: 2, async_storage: false, ..Config::default() },
    }).ok);
    engine
}

/// The largest per-hold entry count of each capped step over one compaction pass of `keys` strings,
/// and how many finishes captured or walked the whole shard under the guard. `records_only` is the
/// release build's finish and the test build's default.
fn largest_holds_with(keys: usize, records_only: bool) -> (std::collections::BTreeMap<&'static str, u64>, u64) {
    largest_holds_with_round(keys, records_only, ROUND_BUCKETS)
}

fn largest_holds_with_round(
    keys: usize,
    records_only: bool,
    round_buckets: usize,
) -> (std::collections::BTreeMap<&'static str, u64>, u64) {
    let _mode = FinishMode::records_only(records_only);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    for chunk in (0..keys).collect::<Vec<_>>().chunks(500) {
        let commands = chunk
            .iter()
            .map(|i| Command::StringSet { key: format!("key-{i}"), value: vec![*i as u8; 64] })
            .collect();
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    }
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    engine.block_store.roll_slab_for_shard(1).unwrap();
    reset_capped_steps();
    let whole_before = whole_shard_finishes_on_this_thread_for_test();
    set_hold_probe(true);
    let result = engine.compact_shard_blocks_draining_sliced(1, drain, round_buckets);
    set_hold_probe(false);
    result.expect("the pass failed");
    let whole = whole_shard_finishes_on_this_thread_for_test() - whole_before;
    (capped_step_report().into_iter().map(|row| (row.step, row.entries_max)).collect(), whole)
}

/// The release finish: records only.
fn largest_holds(keys: usize) -> std::collections::BTreeMap<&'static str, u64> {
    let (holds, whole) = largest_holds_with(keys, true);
    assert_eq!(
        whole, 0,
        "the records-only finish captured or walked the whole shard under the guard at {keys} keys"
    );
    holds
}

/// A COMPACTION HOLD IS BOUNDED BY THE ROUND'S BUCKETS, OBJECTS AND BYTES, AND STAYS FLAT PAST THE
/// OBJECT CAP. A round stops on whichever of its three caps comes first, so a hold's entry count
/// follows the smallest of: the round's buckets' keys, [`crate::engine::COMPACTION_ROUND_OBJECTS`],
/// and its byte cap -- plus the one bucket a round can pass a cap by, since a bucket is taken whole.
/// The object cap is what keeps the hold from growing with key density past it: LARGE packs five
/// times the keys of SMALL into the same 1,024 buckets, so without the object cap its hold would
/// grow about five times too. Checked at two densities, five times apart; half again is allowed for
/// an uneven spread of keys over buckets. A hold over this bound took more buckets, objects or bytes
/// than its round's caps, or the whole shard.
#[test]
fn every_compaction_hold_is_bounded_by_the_rounds_buckets() {
    let object_cap = crate::engine::COMPACTION_ROUND_OBJECTS;
    for keys in [SMALL, LARGE] {
        let holds = largest_holds(keys);
        let per_bucket = keys.div_ceil(ROUTING_END as usize + 1);
        let bucket_objects = ROUND_BUCKETS * per_bucket;
        let bound = ((bucket_objects.min(object_cap) + per_bucket) * 3 / 2) as u64;
        for step in ["compaction_scan", "compaction_install"] {
            let largest = *holds.get(step).unwrap_or_else(|| panic!("{step} took no capped hold at {keys} keys"));
            assert!(largest > 0, "{step}: its largest hold visited nothing at {keys} keys, so this measures nothing");
            assert!(
                largest <= bound,
                "{step}: its largest hold visited {largest} entries at {keys} keys, over {bound} for \
                 {ROUND_BUCKETS} buckets of about {per_bucket} keys and an object cap of {object_cap}"
            );
            println!("{step}: largest hold {largest} entries at {keys} keys (bound {bound})");
        }
    }
}

/// The largest per-hold entry count of each capped step over one ADMIN compaction of `keys` strings:
/// the operator's compact request, which relocates every live block (`compact_shard_blocks`).
fn admin_largest_holds(keys: usize) -> std::collections::BTreeMap<&'static str, u64> {
    let _mode = FinishMode::records_only(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    for chunk in (0..keys).collect::<Vec<_>>().chunks(500) {
        let commands = chunk
            .iter()
            .map(|i| Command::StringSet { key: format!("key-{i}"), value: vec![*i as u8; 64] })
            .collect();
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    }
    engine.block_store.roll_slab_for_shard(1).unwrap();
    reset_capped_steps();
    set_hold_probe(true);
    let result = engine.compact_shard_blocks(1);
    set_hold_probe(false);
    let report = result.expect("the admin compaction failed");
    assert!(report.rewritten_block_refs > 0, "DENOMINATOR: the admin compaction moved nothing");
    for i in (0..keys).step_by(97) {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("key-{i}") },
        });
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![i as u8; 64]) }, "key-{i}");
    }
    capped_step_report().into_iter().map(|row| (row.step, row.entries_max)).collect()
}

/// THE ADMIN COMPACTION'S HOLDS ARE BOUNDED BY ITS ROUND'S BUCKETS TOO. The operator's compact
/// request relocates every live block through the same sliced pass, [`COMPACTION_ROUND_BUCKETS`] at
/// a time, so at two densities each scan and install hold stays within the entries of that many
/// buckets plus one, with half again for an uneven spread.
#[test]
fn the_admin_compactions_holds_are_bounded_by_the_rounds_buckets() {
    let round = crate::engine::COMPACTION_ROUND_BUCKETS;
    for keys in [SMALL, LARGE] {
        let holds = admin_largest_holds(keys);
        let per_bucket = keys.div_ceil(ROUTING_END as usize + 1);
        let bound = ((round + 1) * per_bucket * 3 / 2) as u64;
        for step in ["compaction_scan", "compaction_install"] {
            let largest = *holds.get(step).unwrap_or_else(|| panic!("{step} took no capped hold at {keys} keys"));
            assert!(largest > 0, "{step}: its largest hold visited nothing at {keys} keys, so this measures nothing");
            assert!(
                largest <= bound,
                "{step}: the admin compaction's largest hold visited {largest} entries at {keys} keys, \
                 over {bound} for {round} buckets of about {per_bucket} keys"
            );
            println!("admin {step}: largest hold {largest} entries at {keys} keys (bound {bound})");
        }
    }
}

/// Isolate the bucket cap below the object and byte caps, leaving both of those caps enabled.
#[test]
fn a_round_planted_to_ignore_its_buckets_breaks_the_bound() {
    const BUCKETS: usize = 8;
    let mut per_bucket = [0; ROUTING_END as usize + 1];
    for key in 0..SMALL {
        let bucket = crate::engine::hashing::block_routing_bucket(&format!("key-{key}"), 0, ROUTING_END);
        per_bucket[bucket as usize] += 1;
    }
    // One physical String entry per key. Even the densest BUCKETS in the fixture
    // cannot reach the production object cap while the bucket cap is respected.
    per_bucket.sort_unstable_by(|a, b| b.cmp(a));
    let bound = per_bucket[..BUCKETS].iter().sum::<u64>();
    assert!(bound > 0 && bound < crate::engine::COMPACTION_ROUND_OBJECTS as u64);

    let (healthy, whole) = largest_holds_with_round(SMALL, true, BUCKETS);
    assert_eq!(whole, 0, "the healthy records-only pass captured a whole image");

    let planted = &crate::engine::recovery_sweep_compact::ROUND_IGNORES_ITS_BUCKETS_FOR_PLANT;
    planted.with(|cell| cell.set(true));
    let holds = std::panic::catch_unwind(|| largest_holds_with_round(SMALL, true, BUCKETS));
    planted.with(|cell| cell.set(false));
    let (holds, whole) = holds.expect("the planted pass failed");
    assert_eq!(whole, 0, "the plant must exceed the bound without capturing a whole image");
    for step in ["compaction_scan", "compaction_install"] {
        let baseline = healthy[step];
        let largest = holds[step];
        assert!(
            baseline > 0 && baseline <= bound,
            "{step}: healthy bucket-limited hold visited {baseline} entries, expected 1..={bound}"
        );
        assert!(
            largest > bound,
            "PLANT: {step} ignored its bucket cap but visited {largest} entries, within {bound}"
        );
    }
}

/// PLANT: a round that ignores its object cap stops on its buckets and bytes only, and at the dense
/// store its largest hold must then break the flat bound the guard above holds every round to. If it
/// does not, the guard cannot tell a round that kept its object cap from one that did not.
#[test]
fn a_round_planted_to_ignore_its_objects_breaks_the_bound() {
    let planted = &crate::engine::recovery_sweep_compact::ROUND_IGNORES_ITS_OBJECTS_FOR_PLANT;
    planted.with(|cell| cell.set(true));
    let holds = std::panic::catch_unwind(|| largest_holds(LARGE));
    planted.with(|cell| cell.set(false));
    let holds = holds.expect("the planted pass failed");
    let object_cap = crate::engine::COMPACTION_ROUND_OBJECTS;
    let per_bucket = LARGE.div_ceil(ROUTING_END as usize + 1);
    let bucket_objects = ROUND_BUCKETS * per_bucket;
    let bound = ((bucket_objects.min(object_cap) + per_bucket) * 3 / 2) as u64;
    let largest = *holds.get("compaction_install").expect("the install took no capped hold");
    assert!(
        largest > bound,
        "PLANT: a round that ignored its objects installed {largest} entries, within the {bound} bound"
    );
}

/// THE IMAGE FALLBACK IS A HOLD THAT GROWS WITH THE STORE, AND IS COUNTED AS ONE. When the finish
/// captures the shard's image under the guard, the hold reports the shard's object count, so the
/// guard above would catch a release finish that took it; the counter says how often it ran.
#[test]
fn a_finish_that_captures_the_whole_shard_is_counted_as_a_store_sized_hold() {
    let (image, whole) = largest_holds_with(SMALL, false);
    assert_eq!(whole, 1, "the image finish was not counted once");
    let install = *image.get("compaction_install").expect("the install took no capped hold");
    assert!(
        install >= SMALL as u64,
        "the image finish's hold reported {install} entries, under the {SMALL} keys it captured"
    );
    let records = largest_holds(SMALL);
    let capped = *records.get("compaction_install").expect("the install took no capped hold");
    assert!(
        capped < SMALL as u64,
        "the records-only finish's largest hold reported {capped} entries, the whole shard"
    );
    println!("image finish hold {install} entries, records-only {capped}, at {SMALL} keys");
}

/// `len` pseudo-random bytes for value `seed`, the same each call: a compressor cannot shrink them.
fn incompressible_value(seed: usize, len: usize) -> Vec<u8> {
    let mut x = (seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 32) as u8
        })
        .collect()
}

/// LARGE VALUES HIT THE BYTE CAP BEFORE THE BUCKET CAP. 120 values of 48 KiB, about one a bucket:
/// the round's 200 buckets would take them all in one install, 5.6 MiB of copying. The 1 MiB byte
/// cap stops a round after about 22 of them -- one bucket over is allowed,
/// since a bucket is taken whole -- and every value still moves and reads back.
///
/// The cap counts the bytes a block takes on its slab, the bytes the round copies, and blocks are
/// stored compressed. So the values are pseudo-random: a value of one repeated byte stores in a few
/// hundred bytes, all 120 fit under 1 MiB, and the cap is never reached.
#[test]
fn large_values_hit_the_byte_cap_before_the_bucket_cap() {
    const VALUES: usize = 120;
    const VALUE_BYTES: usize = 48 * 1024;
    let _mode = FinishMode::records_only(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    for chunk in (0..VALUES).collect::<Vec<_>>().chunks(20) {
        let commands = chunk
            .iter()
            .map(|i| Command::StringSet { key: format!("large-{i}"), value: incompressible_value(*i, VALUE_BYTES) })
            .collect();
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    }
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    engine.block_store.roll_slab_for_shard(1).unwrap();
    reset_capped_steps();
    set_hold_probe(true);
    let result = engine.compact_shard_blocks_draining_sliced(1, drain, 200);
    set_hold_probe(false);
    result.expect("the pass failed");
    let report: std::collections::BTreeMap<_, _> =
        capped_step_report().into_iter().map(|row| (row.step, (row.holds, row.entries_max))).collect();
    let (holds, largest) = *report.get("compaction_install").expect("the install took no capped hold");
    let per_round = (1024 * 1024 / VALUE_BYTES) as u64 + 1;
    assert!(largest > 0, "the install moved nothing, so this measures nothing");
    assert!(
        largest <= per_round + 2,
        "a round installed {largest} values of {VALUE_BYTES} bytes: over the 1 MiB byte cap ({per_round} plus one bucket)"
    );
    assert!(holds >= 4, "{holds} installs moved {VALUES} large values: the byte cap did not split the pass");
    for i in 0..VALUES {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("large-{i}") },
        });
        match response.response {
            CommandResponse::Bytes { value: Some(bytes) } => {
                assert_eq!(bytes, incompressible_value(i, VALUE_BYTES), "large-{i} read back wrong");
            }
            other => panic!("large-{i} did not read back: {other:?}"),
        }
    }
    println!("byte cap: {holds} installs, largest {largest} values (cap {per_round} values of {VALUE_BYTES} bytes)");
}

/// HOW MANY MAINTENANCE HOLDS START WHILE ONE WRITER WAITS. One thread takes back-to-back counted
/// holds of 2 ms each, as a sliced pass does; another asks for one plain write hold while the first
/// is inside a hold, and counts the maintenance holds that STARTED between its request and its
/// grant. The hold already running was counted before the request, so with a hand-off on release
/// that count is 0 (1 when a hold ends in the instant before the writer queues); a lock that
/// lets the releasing thread take it straight back lets the maintenance loop starve the writer.
/// A measurement, not a gate: run with `--ignored --nocapture` to read the distribution.
#[test]
#[ignore]
fn maintenance_holds_started_while_one_writer_waits() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(engine_at(dir.path()));
    let mut started_while_waiting = Vec::new();
    for _ in 0..200 {
        let holds = Arc::new(AtomicU64::new(0));
        let inside = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let maintenance = {
            let (engine, holds, inside, stop) =
                (Arc::clone(&engine), Arc::clone(&holds), Arc::clone(&inside), Arc::clone(&stop));
            std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    engine.shards.with_state_mut_capped(1, "ab_maintenance", |_, _| {
                        holds.fetch_add(1, Ordering::AcqRel);
                        inside.store(true, Ordering::Release);
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    });
                }
            })
        };
        while !inside.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        let before = holds.load(Ordering::Acquire);
        let after = engine.shards.with_state_mut(1, |_| holds.load(Ordering::Acquire));
        stop.store(true, Ordering::Release);
        maintenance.join().unwrap();
        started_while_waiting.push(after - before);
    }
    started_while_waiting.sort_unstable();
    let at = |q: f64| started_while_waiting[((started_while_waiting.len() - 1) as f64 * q) as usize];
    println!(
        "maintenance holds started while one writer waited, over {} trials: p50 {} p90 {} p99 {} max {}",
        started_while_waiting.len(), at(0.5), at(0.9), at(0.99), at(1.0)
    );
}

/// THE BOUNDED EVICTION AND STALE-SLAB HOLDS ARE COUNTED, AND DO NO DURABILITY IO. Releasing a
/// list of buckets, reloading one, and discarding recorded stale slabs each take one write hold
/// whose work is the list it was handed. Each goes through `with_state_mut_capped`, so its step
/// is reported with the entries it was handed; a step row exists only if that hold was taken.
#[test]
fn the_eviction_and_stale_slab_holds_are_counted_and_do_no_io() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    let commands = (0..500)
        .map(|i| Command::StringSet { key: format!("key-{i}"), value: vec![i as u8; 64] })
        .collect();
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    let buckets: Vec<u32> = (0..64).collect();
    let stale: Vec<u64> = vec![1_000_001, 1_000_002, 1_000_003];

    reset_capped_steps();
    crate::snapshot_probe::reset();
    set_hold_probe(true);
    let _ = engine.release_bucket_index_blocks(1, buckets.clone());
    let _ = engine.reload_released_bucket_index_blocks(1, 0);
    let _ = engine.discard_recorded_stale_ranges(stale.clone());
    set_hold_probe(false);
    let io = crate::snapshot_probe::counts().io_under_shard_guard;

    let report: std::collections::BTreeMap<_, _> =
        capped_step_report().into_iter().map(|row| (row.step, (row.holds, row.entries_max))).collect();
    for (step, entries) in [
        ("evict_release", buckets.len() as u64),
        ("evict_reload", 1),
        ("stale_slab_discard", stale.len() as u64),
    ] {
        let (holds, largest) = *report
            .get(step)
            .unwrap_or_else(|| panic!("{step} took no counted hold: {report:?}"));
        assert_eq!(holds, 1, "{step} took {holds} holds for one call");
        assert_eq!(largest, entries, "{step} reported {largest} entries, handed {entries}");
    }
    assert_eq!(io, 0, "durability IO inside a counted eviction or stale-slab hold");
}

/// One maintenance expire round over a store where every key is due: its `expire_sweep` holds,
/// the buckets it walked, the keys it removed, and the durability IO done under a hold.
fn expire_round(keys: usize) -> (u64, u64, usize, usize, u64) {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    for chunk in (0..keys).collect::<Vec<_>>().chunks(500) {
        let commands = chunk
            .iter()
            .map(|i| Command::StringSetEx { key: format!("due-{i}"), value: vec![*i as u8; 16], ttl_ms: 1 })
            .collect();
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    }
    std::thread::sleep(std::time::Duration::from_millis(20));
    reset_capped_steps();
    crate::snapshot_probe::reset();
    set_hold_probe(true);
    let report = engine.sweep_expired_records_for_maintenance(crate::engine::reports::ShardExpirySweepRequest {
        shard_id: 1,
        max_hot_buckets_per_round: crate::engine::reports::DEFAULT_MAX_EXPIRE_HOT_BUCKETS_PER_ROUND,
        max_cold_buckets_per_round: 0,
        load_cold_buckets: false,
    }).expect("the expire round failed");
    set_hold_probe(false);
    let io = crate::snapshot_probe::counts().io_under_shard_guard;
    let (holds, largest) = capped_step_report()
        .into_iter()
        .find(|row| row.step == "expire_sweep")
        .map(|row| (row.holds, row.entries_max))
        .expect("the expire round took no counted hold");
    (holds, largest, report.hot_buckets_scanned, report.expired_records_removed, io)
}

/// THE EXPIRE ROUND'S HOLDS DO NOT GROW WITH THE STORE. Every key is due, so the round's 100
/// buckets hold about 100 / 1,024 of the store: about 200 due keys at the small store and about
/// 1,000 at the large one. One hold used to take them all. Each hold now takes at most
/// `EXPIRE_DUE_ENTRIES_PER_HOLD`, so the large round takes more holds of the same largest size, and
/// the round still walks all 100 buckets and removes every key in them.
#[test]
fn the_expire_rounds_holds_do_not_grow_with_the_store() {
    use crate::engine::recovery_sweep_compact::EXPIRE_DUE_ENTRIES_PER_HOLD as CAP;
    let hot = crate::engine::reports::DEFAULT_MAX_EXPIRE_HOT_BUCKETS_PER_ROUND;
    let (small_holds, small_largest, small_walked, small_removed, small_io) = expire_round(SMALL);
    let (large_holds, large_largest, large_walked, large_removed, large_io) = expire_round(LARGE);
    assert_eq!((small_walked, large_walked), (hot, hot), "a round did not walk its {hot} buckets");
    assert!(small_removed > 0, "DENOMINATOR: the small round removed nothing");
    assert!(
        large_removed > CAP,
        "DENOMINATOR: the large round removed {large_removed} keys, not more than one hold's {CAP}",
    );
    // A hold reads one entry past its cap to learn the bucket is unfinished.
    for (keys, largest) in [(SMALL, small_largest), (LARGE, large_largest)] {
        assert!(largest as usize <= CAP + 1, "an expire hold read {largest} entries at {keys} keys (cap {CAP})");
    }
    assert!(large_holds > 1, "the large round's {large_removed} due keys were taken in {large_holds} hold");
    assert_eq!((small_io, large_io), (0, 0), "durability IO inside a counted expire hold");
    println!(
        "expire: {small_holds} holds (largest {small_largest}) removing {small_removed} at {SMALL} keys, \
         {large_holds} holds (largest {large_largest}) removing {large_removed} at {LARGE}"
    );
}

/// AN EVICTION BATCH RELEASES IN COUNTED HOLDS OF AT MOST `EVICTION_RELEASE_BUCKETS_PER_HOLD`
/// VICTIMS. A batch of 40 takes one hold per 16 victims it selected, each reporting its victims.
#[test]
fn an_eviction_batch_releases_in_counted_holds_of_bounded_size() {
    use crate::engine::storage_lifecycle_methods::EVICTION_RELEASE_BUCKETS_PER_HOLD as PER_HOLD;
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    let commands = (0..2_000)
        .map(|i| Command::StringSet { key: format!("key-{i}"), value: vec![i as u8; 64] })
        .collect();
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    engine.use_sampled_eviction_for_test();
    reset_capped_steps();
    crate::snapshot_probe::reset();
    set_hold_probe(true);
    let report = engine.apply_storage_eviction(1, 0, 40, true);
    set_hold_probe(false);
    let selected = report.selected_victims.len();
    assert!(selected > 0, "DENOMINATOR: the batch selected no victim: {report:?}");
    let (holds, largest) = capped_step_report()
        .into_iter()
        .find(|row| row.step == "evict_release")
        .map(|row| (row.holds, row.entries_max))
        .expect("the release took no counted hold");
    assert_eq!(holds as usize, selected.div_ceil(PER_HOLD), "{selected} victims in {holds} holds");
    assert_eq!(largest as usize, selected.min(PER_HOLD));
    assert_eq!(crate::snapshot_probe::counts().io_under_shard_guard, 0,
        "durability IO inside a counted release hold");
}
