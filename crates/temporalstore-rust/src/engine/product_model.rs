// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Product data-model read + aggregation helpers.
//!
//! Backs the engine's higher-level model queries: decoding sequence rows from the
//! shared feature timestamped-KV storage and applying `FeatureFilter` predicates,
//! and computing control-state family aggregates (Counter sum/count/min/max/
//! first/last, Distinct cardinality, Selection first/last). Write paths live in
//! the engine's execute path; this module is the read/aggregation side.

use super::timestamped_series::TimestampedSeries as _;
use std::collections::BTreeMap;

use crate::block_store::{ElementEntry, BlockStore};
use crate::types::{
    FeatureFilter, FeatureFilterOp, ControlStateFamily,
    ControlStateSelectionType, SequenceFeatureRow, ShardId, Status, TemporalAggregateOp,
};
use matrixcache::MultiLayerCache;

use super::packed_blocks::{decode_feature_block_strict, feature_point_in_place, PointRead};
use super::state::PackedFeatureBlockDecode;
use super::hashing::BlockIdentity;
use super::{
    decode_or_count_sequence_row, note_unreadable_sequence_row, parse_i64, read_block_bytes,
    read_block_shared_keyed, BlockKeys, ShardState,
};
pub(super) fn read_sequence_row(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    timestamp_ms: u64,
    address: &ElementEntry,
    // WHICH BLOCK, stated by the caller. A packed series block holds many points and is not an
    // element of its object, so the element half is `None` -- but the OBJECT half cannot be
    // recovered here: this function is handed an address and a timestamp, and neither names a key.
    // See [`BlockIdentity`] for why it is the terms rather than an id that cross.
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
) -> Option<SequenceFeatureRow> {
    let bytes = read_block_bytes(cache, block_store, shard_id, address, identity, routing_bucket)?;
    match decode_feature_block_strict(&bytes) {
        // A value is read in whichever shape it holds and an unreadable one is COUNTED, never
        // silently dropped. See `sequence_row_value`.
        PackedFeatureBlockDecode::Packed(points) => points
            .into_iter()
            .find(|point| point.timestamp_ms == timestamp_ms)
            .and_then(|point| decode_or_count_sequence_row(timestamp_ms, &point.value)),
        PackedFeatureBlockDecode::Legacy => decode_or_count_sequence_row(timestamp_ms, &bytes),
        PackedFeatureBlockDecode::Corrupt(_) => {
            note_unreadable_sequence_row(timestamp_ms, "the block is corrupt");
            None
        }
    }
}

/// The block a run of sequence rows is being read from, kept between rows.
///
/// A write of many rows at once files them in ONE block, so a range over them meets the same
/// block row after row. The last block read is held, and an address equal to it is answered from
/// the held bytes: no block key built, no cache lookup. Only a block that was READ is held; one that
/// could not be read is asked for again, as before.
pub(super) struct SequenceBlockReader {
    keys: BlockKeys,
    last: Option<(ElementEntry, std::sync::Arc<[u8]>)>,
}

impl SequenceBlockReader {
    pub(super) fn new() -> Self {
        Self {
            keys: BlockKeys::new(),
            last: None,
        }
    }
}

/// One sequence row, decoded where it sits in the cached block.
///
/// The block's shared bytes are walked in place and the row is decoded straight from the value's
/// slice: no `Vec<FeaturePoint>`, no copy of the value, no per-block table. A damaged block is
/// still COUNTED, once for each row asked of it, and a sound block that holds no point at that
/// instant answers nothing and counts nothing -- the two cases `PointRead` keeps apart.
#[allow(clippy::too_many_arguments)]
pub(super) fn read_sequence_row_in_place(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    timestamp_ms: u64,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
    reader: &mut SequenceBlockReader,
) -> Option<SequenceFeatureRow> {
    let held = match &reader.last {
        Some((held, bytes)) if held == address => Some(std::sync::Arc::clone(bytes)),
        _ => None,
    };
    let bytes = match held {
        Some(bytes) => bytes,
        None => {
            let cache_key = reader.keys.key(shard_id, address, routing_bucket);
            let bytes =
                read_block_shared_keyed(cache, block_store, shard_id, address, identity, cache_key)?;
            reader.last = Some((address.clone(), std::sync::Arc::clone(&bytes)));
            bytes
        }
    };
    match feature_point_in_place(&bytes, timestamp_ms, |value| {
        decode_or_count_sequence_row(timestamp_ms, value)
    }) {
        PointRead::Found(row) => row,
        PointRead::Absent => None,
        PointRead::Corrupt => {
            note_unreadable_sequence_row(timestamp_ms, "the block is corrupt");
            None
        }
    }
}

pub(super) fn sequence_filter_is_unconditional(filter: &FeatureFilter) -> bool {
    filter.op == FeatureFilterOp::GreaterOrEqual
        && filter.value == 0
        && matches!(filter.field.as_str(), "gid" | "action_type" | "duration" | "author_id")
}

pub(super) fn sequence_filter_matches(row: &SequenceFeatureRow, filter: &FeatureFilter) -> bool {
    let lhs = match filter.field.as_str() {
        "gid" => row.gid,
        "action_type" => row.action_type as u64,
        "duration" => row.duration as u64,
        "author_id" => row.author_id,
        _ => return false,
    };
    filter_op_holds(&filter.op, lhs, filter.value)
}

/// Whether `lhs <op> rhs` holds: the one place the six filter operators are spelled, shared by
/// the sequence filter and the ranked cell read.
pub(super) fn filter_op_holds<T: PartialOrd>(op: &FeatureFilterOp, lhs: T, rhs: T) -> bool {
    match op {
        FeatureFilterOp::Equal => lhs == rhs,
        FeatureFilterOp::NotEqual => lhs != rhs,
        FeatureFilterOp::GreaterThan => lhs > rhs,
        FeatureFilterOp::GreaterOrEqual => lhs >= rhs,
        FeatureFilterOp::LessThan => lhs < rhs,
        FeatureFilterOp::LessOrEqual => lhs <= rhs,
    }
}

pub(super) fn sequence_rows_in_range(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    key: &str,
    start_ms: u64,
    end_ms: u64,
    count: usize,
    filters: &[FeatureFilter],
) -> Vec<SequenceFeatureRow> {
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket =
        crate::engine::hashing::block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
    let identity = BlockIdentity::of(shard_id, "feature", key, None);
    let mut reader = SequenceBlockReader::new();
    shard
        .features()
        .get(key)
        .map(|series| {
            series
                .range(crate::engine::timestamp_range_bounds(start_ms, end_ms))
                .take(count)
                .filter_map(|(timestamp_ms, address)| {
                    read_sequence_row_in_place(
                        cache,
                        block_store,
                        shard_id,
                        timestamp_ms,
                        address,
                        identity,
                        Some(routing_bucket),
                        &mut reader,
                    )
                })
                .filter(|row| {
                    filters
                        .iter()
                        .all(|filter| sequence_filter_matches(row, filter))
                })
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn aggregate_feature_values(values: &[Vec<u8>], aggregator: &str) -> i64 {
    super::window_aggregate::feature_legacy(aggregator, values.iter().map(parse_i64), values.len())
}

pub(super) fn aggregate_control_state_values(
    values: impl Iterator<Item = i64>,
    aggregator: &str,
) -> i64 {
    super::window_aggregate::counter_legacy(aggregator, values)
}

/// The entry of a `ModelKey`-keyed map for `key`, reached through a BORROW when it exists.
///
/// `entry(Arc::from(key))` mints the key's `Arc` BEFORE the lookup: `Arc::from(&str)` always
/// mallocs and copies, and `entry()` takes its key by value, so every write into a series that
/// already exists built a key, copied the text into it and dropped it again, on counter increments,
/// seen checks, token-bucket takes, distinct adds and sequence appends alike. Only a key that is
/// NOT in the map is minted, once per object instead of once per write; that costs one extra hash
/// of the key on the miss.
///
/// ONE HOME FOR THE RULE, so the borrow cannot be right in one arm and forgotten in the next.
pub(super) fn slot_for_write<'m, V: Default>(
    map: &'m mut std::collections::HashMap<super::state::ModelKey, V>,
    key: &str,
) -> &'m mut V {
    if !map.contains_key(key) {
        map.insert(std::sync::Arc::from(key), V::default());
    }
    map.get_mut(key).expect("the slot was just found or inserted")
}

/// Borrow an existing object key without allocating a replacement key on every write.
pub(super) fn object_slot_for_write<'m>(
    map: &'m mut super::state::ObjectTable,
    key: &str,
) -> &'m mut super::object_record::ObjectSlot {
    if !map.contains_key(key) {
        map.insert(std::sync::Arc::from(key), Default::default());
    }
    map.get_mut(key).expect("the object slot was just found or inserted")
}

/// Replace the value stored under `key`, minting the key's `Arc` only when the map has no entry.
/// The overwrite twin of [`slot_for_write`], for a slot whose whole value is rebuilt by the write
/// (a token bucket's state, a selection's winner).
pub(super) fn store_for_write<V>(
    map: &mut std::collections::HashMap<super::state::ModelKey, V>,
    key: &str,
    value: V,
) {
    match map.get_mut(key) {
        Some(slot) => *slot = value,
        None => {
            map.insert(std::sync::Arc::from(key), value);
        }
    }
}

/// A counter series reduced over `[start_ms, end_ms]` by `aggregator`, where it sits in the stored
/// series. A key with no series reduces the empty window, which is what an empty collected vector
/// answered.
pub(super) fn control_state_window_value(
    shard: &ShardState,
    key: &str,
    start_ms: u64,
    end_ms: u64,
    aggregator: &str,
) -> i64 {
    control_state_window_value_at(shard, key, None, start_ms, end_ms, aggregator)
}

/// The same reduction at ONE precision when `read_code` names it: only the buckets carrying that
/// code, which is how the format answers a query that names its precision. `None` reads every
/// precision in the window.
pub(super) fn control_state_window_value_at(
    shard: &ShardState,
    key: &str,
    read_code: Option<u64>,
    start_ms: u64,
    end_ms: u64,
    aggregator: &str,
) -> i64 {
    let series = shard.control_state().get(key);
    match read_code {
        Some(code) => aggregate_control_state_values(
            series.into_iter().flat_map(|series| {
                series
                    .range(control_state_precision_bounds(code, start_ms, end_ms))
                    .map(|(_, value)| *value)
            }),
            aggregator,
        ),
        None => aggregate_control_state_values(
            series.into_iter().flat_map(|series| {
                control_state_window_entries(series, start_ms, end_ms).map(|(_, value)| *value)
            }),
            aggregator,
        ),
    }
}

pub(super) fn is_control_state_change_aggregator(aggregator: &str) -> bool {
    aggregator.eq_ignore_ascii_case("change")
}

/// UUID idempotency dedup window for control-state writes (300s), matching the
/// control_state `kUUIDExpiredTime` production value.
pub(super) const CONTROL_STATE_UUID_DEDUP_MS: u64 = 300_000;

/// Soft cap on the in-memory UUID dedup ledger before a reclaiming sweep runs.
/// Expired entries are already ignored by the dedup check (an entry past its
/// expiry is treated as absent), so this sweep is purely for memory reclamation
/// and only fires when the ledger grows large — keeping per-write cost O(1)
/// amortized instead of O(n) on every write.
const CONTROL_STATE_UUID_LEDGER_SOFT_CAP: usize = 2_000_000;

/// Reclaim expired UUID dedup entries, but only once the ledger exceeds the soft
/// cap so the common path stays allocation-free and O(1).
pub(super) fn gc_control_state_uuid(shard: &mut ShardState, now_ms: u64) {
    if shard.control_state_uuid().len() > CONTROL_STATE_UUID_LEDGER_SOFT_CAP {
        shard.control_state_uuid_mut().retain(|_, expiry| *expiry > now_ms);
    }
}

pub(super) fn count_control_state_changes(shard: &ShardState, key: &str, start_ms: u64, end_ms: u64) -> i64 {
    // Exact when no bucket in the window is sketched; HLL estimate once any bucket has been
    // converted to a bounded sketch (high-cardinality distinct).
    super::hll::count_changes(shard, key, start_ms, end_ms)
}

/// Distinct count for a caller that names a precision, covered with that precision's ladder.
pub(super) fn count_control_state_changes_at_precision(
    shard: &ShardState,
    key: &str,
    precision_ms: u64,
    start_ms: u64,
    end_ms: u64,
) -> i64 {
    super::hll::count_changes_at_precision(shard, key, precision_ms, start_ms, end_ms)
}

pub(super) fn control_state_family_key(family: ControlStateFamily, key: &str) -> String {
    format!("control_state:{}:{key}", control_state_family_name(family))
}

/// A Control State bucket is identified by the PRECISION IT WAS WRITTEN AT as well as by its
/// start instant, and this is where that pair is spelled.
///
/// # WHY THE PRECISION HAS TO BE PART OF THE IDENTITY
///
/// A counter bucket used to be identified by its start instant alone: a write truncated its
/// timestamp down to a multiple of the precision it named and added its amount there. Two writes
/// that named DIFFERENT precisions then landed in the SAME bucket whenever the coarser truncation
/// happened to agree with the finer one -- a per-minute write and a per-hour write at the top of
/// an hour both reduce to the top of that hour -- and their amounts were summed into one cell with
/// nothing left to say which precision either belonged to.
///
/// That is not an exotic shape. Serving a per-minute rate and a per-day cap off one counter is the
/// ordinary way to use this model, and it is reachable from a single command:
/// `ControlStateSetAndGetWithOptions` names a precision, writes at it, and then reads a window.
/// The read summed every bucket in the window at EVERY precision, so the per-minute answer
/// included the per-day write, and a cap built on that answer admitted traffic it should have
/// refused.
///
/// The format this model implements never had that problem, because the precision is part of the
/// stored field's NAME: a field is the precision's code followed by the bucket's start, so two
/// precisions cannot occupy one field, and a query names the precision it wants and reads only
/// that precision's fields.
///
/// # HOW THE PAIR FITS WHERE ONE NUMBER USED TO
///
/// The codes below are the format's own, and they are two digits each for exactly the reason that
/// matters here: a code is SMALL. Seven bits hold the largest of them, an epoch millisecond needs
/// forty-one until the year 10889, and both fit in the `u64` a bucket key already is. So the
/// identity gains the precision WITHOUT the series changing type -- which is what keeps this
/// change out of the durable paths. `control_state` rides the index snapshot and the WAL; had the
/// key become a pair, every store holding one and every reader of those stores would have needed a
/// format migration. The key stays a `u64`, so they do not.
///
/// Data written before this change carries code `0`, which is the format's own `DISABLE` -- the
/// value it uses for a write that names no precision. Old buckets therefore read back as exactly
/// what they are, untagged, and a read that names no precision still finds them.
pub(super) const CONTROL_STATE_PRECISION_SHIFT: u32 = 48;

/// Low bits of a bucket key: the bucket's start, in epoch milliseconds.
pub(super) const CONTROL_STATE_BUCKET_MASK: u64 = (1u64 << CONTROL_STATE_PRECISION_SHIFT) - 1;

/// Every precision code a bucket key can carry, coarsest last, with `0` -- the format's `DISABLE`,
/// meaning no precision was named -- first.
///
/// A read that does not name a precision has to answer across all of them, and it does that by
/// scanning this list rather than by walking the series: nine range reads of a `BTreeMap` cost
/// `O(codes * (log n + hits))`, where iterating the series and filtering on each key's low bits
/// would cost `O(n)` and would get slower the longer a key had been counting.
pub(super) const CONTROL_STATE_PRECISION_CODES: [u64; 9] = [0, 10, 14, 19, 30, 34, 39, 50, 60];

/// The code the format files a write under, for the precisions it defines.
///
/// `None` means this precision is not one of them, and such a write keeps the untagged bucketing it
/// has always had (code `0`) rather than being given a code of our own invention -- a tag only this
/// implementation understands would be a divergence dressed up as conformance.
///
/// `OneMonth` (code 80) is deliberately absent: a month is not a fixed span of milliseconds, so it
/// cannot be expressed by the truncation this function's callers perform, and admitting it here
/// would file calendar-month writes under a code whose buckets are not months.
pub(super) fn control_state_precision_code(precision_ms: u64) -> Option<u64> {
    Some(match precision_ms {
        1_000 => 10,
        5_000 => 14,
        10_000 => 19,
        60_000 => 30,
        300_000 => 34,
        600_000 => 39,
        3_600_000 => 50,
        86_400_000 => 60,
        _ => return None,
    })
}

/// Compose a bucket key from a precision code and a bucket start.
pub(super) fn control_state_pack_bucket(code: u64, bucket_start_ms: u64) -> u64 {
    (code << CONTROL_STATE_PRECISION_SHIFT) | (bucket_start_ms & CONTROL_STATE_BUCKET_MASK)
}

/// The bucket key a write at `timestamp_ms` naming `precision_ms` belongs in.
///
/// With no precision, or one the format does not define, this is the timestamp itself under code
/// `0` -- byte-for-byte the key such a write has always produced.
pub(super) fn control_state_bucket_key(timestamp_ms: u64, precision_ms: Option<u64>) -> u64 {
    let Some(precision_ms) = precision_ms.filter(|precision_ms| *precision_ms > 0) else {
        return control_state_pack_bucket(0, timestamp_ms);
    };
    let Some(code) = control_state_precision_code(precision_ms) else {
        // Not a precision the format defines: the untagged bucket, cut in epoch time as before.
        return control_state_pack_bucket(0, timestamp_ms - timestamp_ms % precision_ms);
    };
    control_state_pack_bucket(
        code,
        control_state_local_bucket_start_ms(timestamp_ms, precision_ms, local_utc_offset_s),
    )
}

/// Where a bucket at `precision_ms` starts for a write at `timestamp_ms`, CUT ON THE SERVER'S LOCAL
/// CLOCK.
///
/// The format cuts a bucket by breaking the instant into local wall-clock fields, zeroing every
/// field finer than the precision (the seconds; the minutes too for an hour; the hours too for a
/// day), and converting the result back to an instant with the SAME daylight-saving state the
/// write had. Read as arithmetic that is: add the instant's UTC offset, truncate to a multiple of
/// the width, subtract the same offset. So an hour bucket begins on the local hour and a day bucket
/// at local midnight -- on a server east or west of UTC neither is the UTC boundary, and in a zone
/// with a half-hour offset the hour is not either.
///
/// # ACROSS A DAYLIGHT-SAVING CHANGE
///
/// The offset used to convert back is the WRITE's, not midnight's. On the day the clocks change, a
/// day bucket written after the change therefore starts at local midnight read in the NEW offset:
/// an hour before the true midnight on the day the clocks go forward, an hour after it on the day
/// they go back. That is what the format does, and it is followed exactly, because a bucket key is
/// shared with every reader of the counter and a key cut differently is a different bucket. An
/// hour bucket in the hour that repeats when the clocks go back is two buckets, one per offset.
pub(super) fn control_state_local_bucket_start_ms(
    timestamp_ms: u64,
    precision_ms: u64,
    offset_s: impl Fn(i64) -> i64,
) -> u64 {
    #[cfg(test)]
    if CUT_IN_UTC_FOR_PLANT.with(std::cell::Cell::get) {
        return timestamp_ms - timestamp_ms % precision_ms;
    }
    let width_s = (precision_ms / 1_000).max(1) as i64;
    let at_s = (timestamp_ms / 1_000).min(i64::MAX as u64) as i64;
    let offset = offset_s(at_s);
    let local = at_s.saturating_add(offset);
    let start = local - local.rem_euclid(width_s) - offset;
    (start.max(0) as u64) * 1_000
}

/// The server's UTC offset, in seconds, at `epoch_s`: `tm_gmtoff` from the C library's
/// `localtime_r`, the call the format makes, so the process time zone (`TZ`, else the system's)
/// and its daylight-saving rules are the same ones.
pub(super) fn local_utc_offset_s(epoch_s: i64) -> i64 {
    #[cfg(test)]
    if let Some(offset) = TEST_LOCAL_OFFSET.with(std::cell::Cell::get) {
        return offset(epoch_s);
    }
    local_time_sys::utc_offset_s(epoch_s)
}

#[cfg(test)]
thread_local! {
    /// A time zone for this thread's tests, so a test can pin one without changing the process's.
    pub(crate) static TEST_LOCAL_OFFSET: std::cell::Cell<Option<fn(i64) -> i64>> =
        const { std::cell::Cell::new(None) };
    /// PLANT: cut buckets in epoch (UTC) time, the shape this replaced. The local-time guard must
    /// fail with it on.
    pub(crate) static CUT_IN_UTC_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(all(any(target_os = "linux", target_os = "macos"), target_pointer_width = "64"))]
mod local_time_sys {
    use std::os::raw::{c_char, c_int, c_long};

    /// `struct tm` as glibc, musl and the BSD libc lay it out on 64-bit targets.
    #[repr(C)]
    #[allow(dead_code)] // laid out for the C library; only `tm_gmtoff` is read
    struct Tm {
        tm_sec: c_int,
        tm_min: c_int,
        tm_hour: c_int,
        tm_mday: c_int,
        tm_mon: c_int,
        tm_year: c_int,
        tm_wday: c_int,
        tm_yday: c_int,
        tm_isdst: c_int,
        tm_gmtoff: c_long,
        tm_zone: *const c_char,
    }

    extern "C" {
        fn localtime_r(time: *const i64, result: *mut Tm) -> *mut Tm;
    }

    pub(super) fn utc_offset_s(epoch_s: i64) -> i64 {
        let mut tm = std::mem::MaybeUninit::<Tm>::zeroed();
        // SAFETY: `localtime_r` is the reentrant form: it reads the one `time_t` it is given and
        // writes only the caller's `struct tm`, which is live, writable and laid out as above.
        let converted = unsafe { localtime_r(&epoch_s, tm.as_mut_ptr()) };
        if converted.is_null() {
            return 0;
        }
        // SAFETY: a non-null return means every field of `tm` was written.
        unsafe { tm.assume_init() }.tm_gmtoff as i64
    }
}

#[cfg(not(all(any(target_os = "linux", target_os = "macos"), target_pointer_width = "64")))]
mod local_time_sys {
    /// No `localtime_r` binding here: buckets are cut on UTC.
    pub(super) fn utc_offset_s(_epoch_s: i64) -> i64 {
        0
    }
}

/// The bucket START a key names, with its precision code removed.
///
/// Every path that hands a bucket key back to a caller as a timestamp, or does time arithmetic on
/// one, has to go through this: a packed key read as a timestamp is an instant in the year 10889.
pub(super) fn control_state_bucket_start_ms(bucket_key: u64) -> u64 {
    bucket_key & CONTROL_STATE_BUCKET_MASK
}

/// The precisions a DISTINCT write is stored at: its own, and one coarser.
///
/// # WHY A DISTINCT WRITE FANS OUT AND A COUNTER WRITE DOES NOT
///
/// A counter over a wide window is the SUM of the fine buckets inside it, so one stored level is
/// enough -- adding them up is cheap and exact, and `control_rollup` keeps a derived ladder in
/// memory to make it cheaper still.
///
/// A distinct count is not a sum. The number of distinct members in an hour is not the sum of the
/// distinct members of its sixty minutes, because a member appearing in two minutes must be
/// counted once. So a long window has to MERGE every fine bucket it covers: a day at minute
/// precision is 1,440 sketch merges, and a week is 10,080. Storing the member at a coarser level
/// as it arrives turns that into 7 reads of a day-level sketch.
///
/// # WHY STORING IT TWICE IS SAFE HERE AND WOULD BE WRONG FOR A COUNTER
///
/// Set union is IDEMPOTENT. A member recorded into both its minute bucket and its hour bucket is
/// still one distinct member in each, so no read can double-count it however it combines the
/// levels -- including a read that covers both. The same fan-out applied to a counter would
/// double every amount, which is exactly why the counter path writes one field and this one does
/// not.
///
/// The pairs below are the format's own ladder. Each step is a factor of sixty or twenty-four, and
/// the coarsest precision has no coarser partner to fan out to.
pub(super) fn control_state_precision_levels(precision_ms: u64) -> &'static [u64] {
    match precision_ms {
        1_000 => &[1_000, 60_000],
        5_000 => &[5_000, 300_000],
        10_000 => &[10_000, 600_000],
        60_000 => &[60_000, 3_600_000],
        300_000 => &[300_000, 3_600_000],
        600_000 => &[600_000, 3_600_000],
        3_600_000 => &[3_600_000, 86_400_000],
        86_400_000 => &[86_400_000],
        // Not a precision the format defines, so it has no ladder and keeps the single untagged
        // bucket it has always had. Returning an empty slice here would stop the write entirely.
        _ => &[],
    }
}

/// The bucket keys a window covers at ONE precision -- the format's own read shape, where a query
/// names a precision and scans the fields that carry its code.
///
/// Inverted windows are EMPTY rather than a panic, which is the contract `timestamp_range_bounds`
/// already keeps for the untagged reads: `BTreeMap::range` panics when its start exceeds its end,
/// and a caller is free to pass a window either way round.
pub(super) fn control_state_precision_bounds(
    code: u64,
    start_ms: u64,
    end_ms: u64,
) -> (std::ops::Bound<u64>, std::ops::Bound<u64>) {
    use std::ops::Bound;
    if start_ms > end_ms {
        return (Bound::Included(1), Bound::Excluded(1));
    }
    (
        Bound::Included(control_state_pack_bucket(code, start_ms)),
        Bound::Included(control_state_pack_bucket(code, end_ms)),
    )
}

/// Every bucket a window covers at EVERY precision: what a read that names no precision answers.
///
/// Yielded precision-major, so a key counting at one precision -- which is every key written
/// before this existed, and every key whose caller names one precision -- comes back in exactly
/// the time order it always did.
pub(super) fn control_state_window_entries<'a>(
    series: &'a std::collections::BTreeMap<u64, i64>,
    start_ms: u64,
    end_ms: u64,
) -> impl Iterator<Item = (&'a u64, &'a i64)> + 'a {
    CONTROL_STATE_PRECISION_CODES
        .iter()
        .flat_map(move |code| series.range(control_state_precision_bounds(*code, start_ms, end_ms)))
}

pub(super) fn control_state_family_name(family: ControlStateFamily) -> &'static str {
    match family {
        ControlStateFamily::Counter => "h",
        ControlStateFamily::Distinct => "cpc",
        ControlStateFamily::Selection => "fol",
    }
}

/// `MANAGER` op-code conformance. Accepts the numeric code or its symbolic name.
/// `None` / unknown -> the family summary (the historical default).
pub(super) fn control_state_manager_op_code(op_type: Option<&str>) -> Option<i64> {
    let value = op_type?.trim();
    value.parse::<i64>().ok().or_else(|| match value {
        "QUERY" | "query" => Some(2),
        "FIELD_LIST" | "field_list" => Some(5),
        "FIELD_COUNT" | "field_count" => Some(6),
        "ALL_DATA_VALUE" | "all_data_value" => Some(7),
        _ => None,
    })
}

/// A bucket's field name as the manager shows it: its START in milliseconds when it is untagged
/// (what it has always been), and `<precision code>:<start>` when it carries a precision code. The
/// key it is stored under packs the code into the high bits, and printing that packed number named
/// an instant in the year 10889; two precisions that cut a bucket at the same instant are also two
/// fields, which the bare start could not say.
fn control_state_manager_field_name(bucket_key: u64) -> String {
    let code = bucket_key >> CONTROL_STATE_PRECISION_SHIFT;
    let start_ms = control_state_bucket_start_ms(bucket_key);
    if code == 0 {
        start_ms.to_string()
    } else {
        format!("{code}:{start_ms}")
    }
}

/// The inverse of `control_state_manager_field_name`: the stored key a field name stands for.
fn control_state_manager_field_key(name: &str) -> Option<u64> {
    match name.split_once(':') {
        Some((code, start_ms)) => Some(control_state_pack_bucket(
            code.parse::<u64>().ok()?,
            start_ms.parse::<u64>().ok()?,
        )),
        None => Some(control_state_pack_bucket(0, name.parse::<u64>().ok()?)),
    }
}

/// A counter key's manager series, read from BOTH of its storage locations: the family-prefixed
/// key `ControlStateSet`/`ControlStateSetAndGet*` file it under, and the bare key a plain
/// `ControlStateIncrement` files it under. The two are nominally one series on one user key, but
/// they are stored under different map keys, so a manager question asked only of the
/// family-prefixed one would silently miss everything a plain increment ever wrote. A bucket key
/// present in both (a key written through both paths) keeps the family-prefixed value, which is
/// the manager's own write path and therefore the more specific of the two.
fn control_state_counter_rows_from_both_keys(shard: &ShardState, key: &str) -> BTreeMap<u64, i64> {
    let mut rows = BTreeMap::new();
    if let Some(series) = shard.control_state().get(key) {
        rows.extend(series.iter().map(|(bucket_key, value)| (*bucket_key, *value)));
    }
    if let Some(series) = shard
        .control_state()
        .get(&control_state_family_key(ControlStateFamily::Counter, key)[..])
    {
        rows.extend(series.iter().map(|(bucket_key, value)| (*bucket_key, *value)));
    }
    rows
}

/// The rows a manager question is about, in stored-key order: each bucket's key and its value.
/// A counter key's value is its sum; a distinct key's is how many members the bucket holds (the
/// estimate once the bucket is sketched). A distinct write files its members in the change store,
/// so that is where the distinct rows are read from -- the counter-family series of the same key
/// is a different store and holds nothing a distinct write put there.
fn control_state_manager_rows(shard: &ShardState, key: &str, is_distinct: bool) -> Vec<(u64, i64)> {
    use super::hll::DistinctBucket;
    if is_distinct {
        return shard
            .control_state_changes
            .get(key)
            .map(|series| {
                series
                    .iter()
                    .map(|(bucket_key, bucket)| {
                        let count = match bucket {
                            DistinctBucket::Exact(members) => members.len() as u64,
                            DistinctBucket::Sketch(sketch) => sketch.estimate(),
                        };
                        (*bucket_key, count as i64)
                    })
                    .collect()
            })
            .unwrap_or_default();
    }
    control_state_counter_rows_from_both_keys(shard, key)
        .into_iter()
        .collect()
}

/// Dispatch a Control State MANAGER request: the read op-codes QUERY(2), FIELD_LIST(5),
/// FIELD_COUNT(6), ALL_DATA_VALUE(7); any other op (or `None`) returns the cross-family summary.
pub(super) fn control_state_manager_entries(
    shard: &ShardState,
    key: &str,
    op_type: Option<&str>,
    field_list: &[(String, String)],
    start_offset: &str,
    end_offset: &str,
    is_distinct: bool,
) -> Vec<(String, Vec<u8>)> {
    match control_state_manager_op_code(op_type) {
        Some(2) => {
            let rows: BTreeMap<u64, i64> = control_state_manager_rows(shard, key, is_distinct)
                .into_iter()
                .collect();
            field_list
                .iter()
                .filter_map(|(field, _)| {
                    control_state_manager_field_key(field)
                        .and_then(|bucket_key| rows.get(&bucket_key))
                        .map(|value| (field.clone(), value.to_string().into_bytes()))
                })
                .collect()
        }
        Some(5) => {
            let start = start_offset.parse::<u64>().unwrap_or(0);
            let end = end_offset.parse::<u64>().unwrap_or(u64::MAX);
            // Bounds are on the bucket START, whatever precision the bucket carries.
            let value = control_state_manager_rows(shard, key, is_distinct)
                .into_iter()
                .filter(|(bucket_key, _)| {
                    let at = control_state_bucket_start_ms(*bucket_key);
                    at >= start && at <= end
                })
                .map(|(bucket_key, _)| control_state_manager_field_name(bucket_key))
                .collect::<Vec<_>>()
                .join(",");
            vec![("key_list".to_string(), value.into_bytes())]
        }
        Some(6) => {
            let size = control_state_manager_rows(shard, key, is_distinct).len();
            vec![("size".to_string(), size.to_string().into_bytes())]
        }
        Some(7) => control_state_manager_rows(shard, key, is_distinct)
            .into_iter()
            .map(|(bucket_key, value)| {
                (control_state_manager_field_name(bucket_key), value.to_string().into_bytes())
            })
            .collect(),
        _ => control_state_manager_summary_entries(shard, key),
    }
}

fn control_state_manager_summary_entries(shard: &ShardState, key: &str) -> Vec<(String, Vec<u8>)> {
    let mut entries = Vec::new();
    for family in [
        ControlStateFamily::Counter,
        ControlStateFamily::Distinct,
        ControlStateFamily::Selection,
    ] {
        let values = if family == ControlStateFamily::Counter {
            control_state_counter_rows_from_both_keys(shard, key)
                .into_values()
                .collect::<Vec<_>>()
        } else {
            let family_key = control_state_family_key(family, key);
            shard
                .control_state()
                .get(&family_key[..])
                .map(|series| series.values().copied().collect::<Vec<_>>())
                .unwrap_or_default()
        };
        entries.push((
            format!("{}_events", control_state_family_name(family)),
            values.len().to_string().into_bytes(),
        ));
        entries.push((
            format!("{}_sum", control_state_family_name(family)),
            values.iter().sum::<i64>().to_string().into_bytes(),
        ));
    }
    if let Some(fol) = shard.control_state_selection.get(key) {
        entries.push(("fol_value".to_string(), fol.value.clone()));
        entries.push((
            "fol_occur_time_ms".to_string(),
            fol.occur_time_ms.to_string().into_bytes(),
        ));
        entries.push((
            "fol_type".to_string(),
            match fol.selection_type {
                ControlStateSelectionType::First => b"first".to_vec(),
                ControlStateSelectionType::Last => b"last".to_vec(),
            },
        ));
    }
    entries
}

// Match the entire object, including keys containing colons. Legacy dimensions
// follow the unit separator and must not participate in the right split.
pub(super) fn aggregate_owner(series: &str) -> Option<&str> {
    if let Some(rest) = series.strip_prefix("ta2:") {
        let (len, encoded) = rest.split_once(':')?;
        let len = len.parse::<usize>().ok()?;
        return encoded.get(..len).filter(|_| encoded.as_bytes().get(len) == Some(&b':'));
    }
    let root = series.strip_prefix("ta:")?.split('\x1f').next()?;
    let (base, _) = root.rsplit_once(':')?;
    Some(base.rsplit_once(':')?.0)
}

pub(super) fn aggregate_deadline(shard: &super::ShardState, key: &str, now: u64) -> (Option<u64>, Vec<String>) {
    let mut expired = Vec::new();
    let mut live = None;
    let deadlines = shard.expires_at_ms();
    if deadlines.is_empty() {
        return (None, expired);
    }
    for prefix in [format!("ta:{key}:"), format!("ta2:{}:{key}:", key.len())] {
        for (series, deadline) in deadlines.range::<str, _>((
            std::ops::Bound::Included(prefix.as_str()), std::ops::Bound::Unbounded,
        )) {
            if !series.starts_with(&prefix) {
                break;
            }
            if aggregate_owner(series) == Some(key) {
                if *deadline <= now {
                    expired.push(series.to_string());
                } else {
                    live.get_or_insert(*deadline);
                }
            }
        }
    }
    (live, expired)
}

/// The series name a temporal-aggregate command addresses: `key`, `metric`, `bucket_width_ms`,
/// and the dimensions sorted by name so that two requests naming the same dimensions in a
/// different order land in the same series.
pub(super) fn temporal_aggregate_series_key(
    key: &str,
    metric: &str,
    dimensions: &[(String, String)],
    bucket_width_ms: u64,
) -> String {
    let mut sorted: Vec<&(String, String)> = dimensions.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    // Preserve unambiguous legacy names. A colon in the key is fine since
    // width and metric can be split from the right. Escape ambiguous inputs
    // into a disjoint namespace using C++'s byte-length framing.
    if key.contains('\x1f')
        || metric.contains([':', '\x1f'])
        || dimensions.iter().any(|(name, value)| {
            name.contains(['=', '\x1f']) || value.contains('\x1f')
        })
    {
        use std::fmt::Write;
        let mut out = format!("ta2:{}:{key}:{bucket_width_ms}:", key.len());
        let mut part = |s: &str| write!(out, "{}:{s}", s.len()).unwrap();
        part(metric);
        for (name, value) in sorted {
            part(name);
            part(value);
        }
        return out;
    }
    let mut out = format!("ta:{key}:{metric}:{bucket_width_ms}");
    for (name, value) in sorted {
        out.push('\x1f');
        out.push_str(name);
        out.push('=');
        out.push_str(value);
    }
    out
}

/// Fold `value` into `current` (absent reads as "no prior value") under `op`. `Count` and `Sum`
/// overflow-check like `StringIncrBy`; `Min`/`Max` compare, and a first write always lands.
pub(super) fn temporal_aggregate_apply(
    current: Option<i64>,
    value: i64,
    op: TemporalAggregateOp,
) -> Result<i64, Status> {
    let add = |a: i64, b: i64| -> Result<i64, Status> {
        a.checked_add(b).ok_or_else(|| {
            Status::error("out_of_range", "increment or decrement would overflow")
        })
    };
    Ok(match (op, current) {
        // A zero count denotes one event. Explicit deltas, including the first,
        // must be used unchanged (C++ temporal_aggregate::Incr).
        (TemporalAggregateOp::Count, prior) => {
            add(prior.unwrap_or(0), if value == 0 { 1 } else { value })?
        }
        (TemporalAggregateOp::Sum, None) => value,
        (TemporalAggregateOp::Sum, Some(existing)) => add(existing, value)?,
        (TemporalAggregateOp::Min, None) => value,
        (TemporalAggregateOp::Min, Some(existing)) => existing.min(value),
        (TemporalAggregateOp::Max, None) => value,
        (TemporalAggregateOp::Max, Some(existing)) => existing.max(value),
    })
}

/// Fold a run of bucket values under `op`: the read-side counterpart of `temporal_aggregate_apply`.
pub(super) fn temporal_aggregate_fold(
    op: TemporalAggregateOp,
    mut values: impl Iterator<Item = i64>,
) -> Result<Option<i64>, Status> {
    let Some(first) = values.next() else { return Ok(None) };
    // Counts here are already reduced. A zero bucket contributes zero, not an event.
    values.try_fold(first, |acc, value| match op {
        TemporalAggregateOp::Count | TemporalAggregateOp::Sum => acc.checked_add(value)
            .ok_or_else(|| Status::error("out_of_range", "aggregate value overflow")),
        TemporalAggregateOp::Min => Ok(acc.min(value)),
        TemporalAggregateOp::Max => Ok(acc.max(value)),
    }).map(Some)
}


#[cfg(test)]
mod temporal_count_regression {
    use super::{temporal_aggregate_apply, TemporalAggregateOp::Count};

    #[test]
    fn explicit_counts_do_not_get_an_extra_first_event() {
        for delta in [i64::MIN, -5, 0, 1, 3559, i64::MAX] {
            let expected = if delta == 0 { 1 } else { delta };
            for prior in [None, Some(0)] {
                assert_eq!(temporal_aggregate_apply(prior, delta, Count).unwrap(), expected);
            }
        }
        assert_eq!(temporal_aggregate_apply(Some(7), 0, Count).unwrap(), 8);
        assert!(temporal_aggregate_apply(Some(i64::MAX), 1, Count).is_err());
    }
}
