// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The merge-reduce write policy of the feature append: what the request becomes once its cells
//! are merged into the samples already stored.
//!
//! # WHERE A VIOLATION IS REFUSED
//!
//! At VALIDATION, before the command reaches the log, the same place `Block` is refused. A refused
//! request writes nothing: no block, no log record, no index entry. Validation can reach the
//! stored sample (it is handed the cache and the block store, as the hash-increment precheck
//! is), so the checks that need stored state -- the header against the newest stored header, the
//! merged sample against its cell limit, a stored value that is not a cell sample -- sit beside
//! the ones that do not.
//!
//! Execution runs the SAME planner again. It is a pure function of the command and the state the
//! command is applied to, so a follower applying the committed entry and a restart replaying it
//! reach the bytes the leader planned. The two runs differ in one step only: validation stops
//! after the merge ([`PlanOutput::CountOnly`]) because the value it would encode is thrown away,
//! execution encodes it. Replay skips validation, so a plan that fails there is a state
//! divergence, not a bad request: it writes nothing and answers a receipt of zeros, which is
//! what landed.
//!
//! # WHAT VALIDATION LEAVES FOR EXECUTION
//!
//! The two runs would decode the same stored samples and merge the same request into them, which
//! is most of what a merge write into a large sample costs, so validation leaves the merged cells
//! (not the encoded values) in a slot of its thread and the next plan on that thread may take
//! them. It does so only if the request is the same, the key and shard are the same, and every
//! sample the plan read is still at the address it was read at: block addresses are not rewritten
//! in place, so then the merge would read the same bytes and return the same cells. Anything else
//! -- a state that changed between the two, a replay with nothing left, a plan over a few thousand
//! cells -- merges again, as before. A plan is never carried past the next plan on its thread.
//!
//! # ONE ENGINE WRITE PER KEY
//!
//! The plan holds one point per distinct timestamp, ascending. Several points of the request at
//! one timestamp merge into each other in request order before the one write; the append helper is
//! called once for the command, as it is for every other feature policy.

use super::*;
use crate::engine::cell_set::{self, CellHeader};
use crate::engine::timestamped_series::TimestampedSeries;
use std::collections::BTreeMap;
use std::rc::Rc;

/// What a merge-reduce request lands.
#[derive(Debug, PartialEq)]
pub(super) struct CellMergePlan {
    /// One point per distinct timestamp, ascending, each holding the merged value. Empty for a plan
    /// that was asked only to count ([`PlanOutput::CountOnly`]).
    pub(super) points: Vec<FeaturePoint>,
    /// Cells that did not exist at their timestamp before.
    pub(super) cells_created: u64,
    /// Cells folded into a member already stored, or repeated within the request.
    pub(super) cells_merged: u64,
    /// Requests that ride as one more write of a stored sample's tail instead of rewriting it. A
    /// request point listed here is NOT in `points`.
    pub(super) tail_writes: Vec<TailWriteOp>,
    /// Stamps this plan writes whole whose sample holds a tail: the write folds the tail into the new
    /// sample, so the tail goes with it.
    pub(super) tail_clears: Vec<u64>,
}

/// One request point that rides as a tail write, with the member set built to plan it (for the
/// writer to install when the tail had none).
#[derive(Debug, PartialEq)]
pub(super) struct TailWriteOp {
    pub(super) stamp: u64,
    pub(super) write: super::sample_tail::PlannedWrite,
    pub(super) memo: Option<std::collections::BTreeSet<cell_set::Member>>,
}

fn refuse(key: &str, message: impl std::fmt::Display) -> Status {
    Status::error("invalid_argument", format!("{key}: {message}"))
}

/// The value stored at `timestamp_ms`: the one copy of it the merge keeps. It is read where it sits
/// in the cached block, so the block's other points are not decoded into vectors of their own and
/// the block is not held in a table for a second read.
fn stored_value(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    series: &impl TimestampedSeries,
    key: &str,
    timestamp_ms: u64,
    routing_bucket: u32,
    block_keys: &mut BlockKeys,
    tails: Option<&super::sample_tail::SampleTails>,
) -> Result<Option<Vec<u8>>, Status> {
    let Some(address) = series.get(timestamp_ms) else {
        return Ok(None);
    };
    read_feature_value_with(
        cache,
        block_store,
        shard_id,
        timestamp_ms,
        address,
        BlockIdentity::of(shard_id, "feature", key, None),
        Some(routing_bucket),
        block_keys,
        tails,
        |value| value.to_vec(),
    )
    .map(Some)
    .ok_or_else(|| {
        Status::error(
            "data_loss",
            format!("{key}: the sample stored at {timestamp_ms} cannot be read"),
        )
    })
}

/// Whether a plan encodes the values it would write. Validation only needs to know the request is
/// accepted, and the value it would encode is thrown away, so it stops after the merge: the encode
/// cannot refuse what the merge accepted (the header it writes was validated when it was decoded
/// or extended, and the cells were bounded while they were merged).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PlanOutput {
    /// Count what lands; write no values.
    CountOnly,
    /// Also encode the value of each sample.
    Values,
}

/// The newest stored sample of a key: where it is, its bytes, and its header read once.
struct NewestStored {
    timestamp_ms: u64,
    value: Vec<u8>,
    header: Rc<CellHeader>,
}

/// Merges `points` into the samples `series` holds. `series` is `None` for a key that does not
/// exist (or whose deadline has passed).
#[allow(clippy::too_many_arguments)]
pub(super) fn plan_cell_merge(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    series: Option<&impl TimestampedSeries>,
    tails: Option<&super::sample_tail::SampleTails>,
    key: &str,
    routing_bucket: u32,
    points: &[FeaturePoint],
    output: PlanOutput,
) -> Result<CellMergePlan, Status> {
    if points.is_empty() {
        return Err(refuse(key, "a merge-reduce append needs at least one point"));
    }
    // The plan validation left for this very command, if it did and nothing it read has changed:
    // execution takes up where the merge ended and only encodes. Any other plan, and any plan that
    // does not hold, drops what was left and merges from the stored samples as it always has.
    let carried = HANDOFF.with(|slot| slot.borrow_mut().take());
    // A tail write changes no address, so the addresses a left-over plan is checked against cannot
    // say a tail moved under it: while tails are on, no plan is carried.
    let tails_on = super::sample_tail::tails_enabled();
    let carried = carried.filter(|_| !tails_on);
    if let (PlanOutput::Values, Some(carried)) = (output, carried) {
        if carried.holds(shard_id, key, routing_bucket, points, series) {
            #[cfg(test)]
            HANDOFF_HITS.with(|hits| hits.set(hits.get() + 1));
            return finish(key, carried.merged, carried.created, carried.folded, output, Vec::new(), Vec::new());
        }
    }
    // Every read of a stored sample in this plan shares one key for the block it sits in.
    let mut block_keys = BlockKeys::new();
    // The newest stored sample is read ONCE: its header is the one every request is checked
    // against, and a request point at that timestamp merges into its cells.
    let newest_stored: Option<NewestStored> = match series.and_then(|s| s.range(..).next_back()) {
        None => None,
        Some((timestamp_ms, _)) => {
            let value = stored_value(
                cache,
                block_store,
                shard_id,
                series.expect("a newest sample implies a series"),
                key,
                timestamp_ms,
                routing_bucket,
                &mut block_keys,
                tails,
            )?
            .expect("the newest timestamp has an address");
            let (header_bytes, _) = cell_set::split_value_raw(&value).map_err(|err| {
                refuse(key, format!("the newest stored value ({timestamp_ms}) is not a cell sample: {err}"))
            })?;
            let header = CellHeader::decode(header_bytes).map_err(|err| {
                refuse(key, format!("the newest stored value ({timestamp_ms}) is not a cell sample: {err}"))
            })?;
            Some(NewestStored { timestamp_ms, value, header: Rc::new(header) })
        }
    };
    let mut newest: Option<Rc<CellHeader>> = newest_stored.as_ref().map(|stored| Rc::clone(&stored.header));

    // TAIL WRITES. A point at a stamp that already holds a stored sample, whose request declares
    // exactly the header every sample is read under, may ride as one more write of that sample's
    // tail instead of decoding, merging and rewriting the whole sample. Only a stamp the request
    // names once is a candidate (several points at one stamp merge into each other first, and that
    // stays the whole-sample path), and only while the key has a free tail slot. Everything a
    // tail write is refused for is left to the whole-sample path below, which refuses it in its own
    // words.
    let (mut created, mut folded) = (0u64, 0u64);
    let mut tail_ops: Vec<TailWriteOp> = Vec::new();
    let mut tail_stamps: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
    if let (true, Some(series), Some(stored)) = (tails_on, series, newest_stored.as_ref()) {
        let (head, _) = cell_set::split_value_raw(&stored.value).expect("the newest sample was read as one above");
        let one_header = points.iter().all(|p| cell_set::split_value_raw(&p.value).is_ok_and(|(h, _)| h == head));
        if one_header {
            let mut per_stamp: BTreeMap<u64, usize> = BTreeMap::new();
            for point in points {
                *per_stamp.entry(point.timestamp_ms).or_default() += 1;
            }
            let mut starting = 0usize;
            for point in points {
                let stamp = point.timestamp_ms;
                if per_stamp[&stamp] != 1 {
                    continue;
                }
                let held = tails.is_some_and(|t| t.tail(stamp).is_some());
                if !held && tails.map_or(0, |t| t.len()) + starting >= super::sample_tail::MAX_TAIL_STAMPS {
                    continue;
                }
                // The STORED bytes, not the fold: a tail write is planned against the base.
                let Some(base) = stored_value(
                    cache, block_store, shard_id, series, key, stamp, routing_bucket, &mut block_keys, None,
                )?
                else {
                    continue;
                };
                if let Ok(super::sample_tail::TailPlan::Tail { write, memo }) =
                    super::sample_tail::plan_tail_write(&base, tails.and_then(|t| t.tail(stamp)), &point.value)
                {
                    created += write.created as u64;
                    folded += write.merged as u64;
                    if !held {
                        starting += 1;
                    }
                    tail_stamps.insert(stamp);
                    tail_ops.push(TailWriteOp { stamp, write, memo });
                }
            }
        }
        if !tail_ops.is_empty() {
            // The stored key must be the one the declared spec builds, as for any other write.
            cell_set::decode_key(&stored.header.key, key)
                .map_err(|err| refuse(key, format!("key does not match the declared key spec: {err}")))?;
            cell_set::within(
                "cells per merge command",
                (created + folded) as usize,
                cell_set::MAX_CELLS_PER_MERGE_COMMAND,
            )
            .map_err(|err| refuse(key, err))?;
        }
    }

    // What each timestamp of the request holds so far. Several points at one timestamp merge into
    // each other in request order; the value is encoded once, after the last.
    let mut merged: BTreeMap<u64, (Rc<CellHeader>, cell_set::FlatCells)> = BTreeMap::new();
    // The header whose key spec was last checked against the key: one spec is checked once, not
    // once per point.
    let mut key_checked: Option<Rc<CellHeader>> = None;
    for point in points.iter().filter(|point| !tail_stamps.contains(&point.timestamp_ms)) {
        let timestamp_ms = point.timestamp_ms;
        // The request's own value for this timestamp merges into what is stored there -- or into
        // what an earlier point of this request already merged there -- under one entry point
        // that owns the header check, the upgrade of an older sample and the merge.
        let loaded: Option<Vec<u8>>;
        let own: CellHeader;
        let existing = match merged.remove(&timestamp_ms) {
            Some((header, cells)) => cell_set::Existing::Planned { header, cells },
            None => match series {
                None => cell_set::Existing::Nothing,
                Some(series) => match newest_stored.as_ref().filter(|n| n.timestamp_ms == timestamp_ms) {
                    Some(stored) => {
                        let (_, sample) = cell_set::split_value_raw(&stored.value)
                            .map_err(|err| refuse(key, format!("point at {timestamp_ms}: {err}")))?;
                        cell_set::Existing::Stored { header: &*stored.header, sample }
                    }
                    None => {
                        loaded = stored_value(
                            cache,
                            block_store,
                            shard_id,
                            series,
                            key,
                            timestamp_ms,
                            routing_bucket,
                            &mut block_keys,
                            tails,
                        )?;
                        match loaded.as_deref() {
                            None => cell_set::Existing::Nothing,
                            Some(value) => {
                                let (header, sample) = cell_set::split_value(value)
                                    .map_err(|err| refuse(key, format!("point at {timestamp_ms}: {err}")))?;
                                own = header;
                                cell_set::Existing::Stored { header: &own, sample }
                            }
                        }
                    }
                },
            },
        };
        // While the header in force is the newest stored one itself, its bytes are at hand: a
        // request that carries the same bytes is not decoded a second time.
        let newest_raw = match (&newest, &newest_stored) {
            (Some(in_force), Some(stored)) if Rc::ptr_eq(in_force, &stored.header) => {
                cell_set::split_value_raw(&stored.value).ok().map(|(head, _)| head)
            }
            _ => None,
        };
        let (effective, cells, counts) = cell_set::merge_point_known(newest.as_ref(), newest_raw, existing, &point.value)
            .map_err(|err| refuse(key, format!("point at {timestamp_ms}: {err}")))?;
        // The stored key must be the one the declared spec builds, or two spellings of one entity
        // would file under different keys and never merge.
        if !key_checked.as_ref().is_some_and(|checked| Rc::ptr_eq(checked, &effective)) {
            cell_set::decode_key(&effective.key, key)
                .map_err(|err| refuse(key, format!("key does not match the declared key spec: {err}")))?;
            key_checked = Some(Rc::clone(&effective));
        }
        created += counts.created as u64;
        folded += counts.merged as u64;
        // Every cell of the point was either created or merged, so the two sum to what the
        // command has carried so far. Refused here, before anything is written, and early enough
        // that the points after the one that crossed the limit are not decoded.
        cell_set::within(
            "cells per merge command",
            (created + folded) as usize,
            cell_set::MAX_CELLS_PER_MERGE_COMMAND,
        )
        .map_err(|err| refuse(key, format!("point at {timestamp_ms}: {err}")))?;
        newest = Some(Rc::clone(&effective));
        merged.insert(timestamp_ms, (effective, cells));
    }
    // A sample written whole folds its tail into itself, so its tail is cleared with it.
    let tail_clears: Vec<u64> = tails
        .map(|t| merged.keys().copied().filter(|stamp| t.tail(*stamp).is_some()).collect())
        .unwrap_or_default();
    if output == PlanOutput::CountOnly {
        if !tails_on {
            leave_for_execution(shard_id, key, routing_bucket, points, series, merged, created, folded);
        }
        return Ok(CellMergePlan {
            points: Vec::new(),
            cells_created: created,
            cells_merged: folded,
            tail_writes: tail_ops,
            tail_clears,
        });
    }
    finish(key, merged, created, folded, output, tail_ops, tail_clears)
}

/// What a plan returns once the merge is done: the counts, and for [`PlanOutput::Values`] the
/// encoded value of each sample.
fn finish(
    key: &str,
    merged: BTreeMap<u64, (Rc<CellHeader>, cell_set::FlatCells)>,
    created: u64,
    folded: u64,
    output: PlanOutput,
    tail_writes: Vec<TailWriteOp>,
    tail_clears: Vec<u64>,
) -> Result<CellMergePlan, Status> {
    let mut planned = Vec::new();
    if output == PlanOutput::Values {
        planned.reserve_exact(merged.len());
        for (timestamp_ms, (header, cells)) in merged {
            let value = cells
                .encode_value(&header)
                .map_err(|err| refuse(key, format!("point at {timestamp_ms}: {err}")))?;
            planned.push(FeaturePoint { timestamp_ms, value });
        }
    }
    Ok(CellMergePlan { points: planned, cells_created: created, cells_merged: folded, tail_writes, tail_clears })
}

// ------------------------------------------------------------------------------------------
// The plan validation leaves for execution
// ------------------------------------------------------------------------------------------

/// The most cells a left-over plan may hold. A plan past it is not kept: execution merges again, as
/// it did before a plan was left at all, so what a thread holds between the two is bounded.
const HANDOFF_MAX_CELLS: usize = 16_384;

/// What a plan read of the key's series: whether the key had one, the address of its newest sample,
/// and the address at each timestamp the request touches. Block addresses are never rewritten in
/// place, so the same addresses are the same bytes, and a sample that moved or was replaced shows as
/// a different address.
#[derive(PartialEq)]
struct Witness {
    present: bool,
    newest: Option<(u64, crate::block_store::ElementEntry)>,
    at: Vec<(u64, Option<crate::block_store::ElementEntry>)>,
}

impl Witness {
    fn of(series: Option<&impl TimestampedSeries>, stamps: impl Iterator<Item = u64>) -> Witness {
        Witness {
            present: series.is_some(),
            newest: series
                .and_then(|s| s.range(..).next_back())
                .map(|(timestamp_ms, entry)| (timestamp_ms, entry.clone())),
            at: stamps.map(|at| (at, series.and_then(|s| s.get(at)).cloned())).collect(),
        }
    }
}

/// A plan validation made and execution may take: the merged cells of each timestamp and the counts,
/// with everything they were made from.
///
/// WHY THIS IS THE SAME PLAN. The merge is a pure function of the request and the samples it reads.
/// The request is held and compared whole, the samples are held as the addresses they were read at
/// and compared with the series as it stands, and the shard and the key must be the same. When all
/// of that holds the merge would read the same bytes and return the same cells, so reusing them
/// cannot differ from planning again; when any of it differs the plan is dropped and execution
/// merges for itself. It is not carried across a restart or a thread: it lives in a slot of the
/// thread that validated, and the next plan on that thread takes it, kept or not.
struct Handoff {
    shard_id: ShardId,
    key: String,
    routing_bucket: u32,
    points: Vec<FeaturePoint>,
    witness: Witness,
    merged: BTreeMap<u64, (Rc<CellHeader>, cell_set::FlatCells)>,
    created: u64,
    folded: u64,
}

impl Handoff {
    fn holds(
        &self,
        shard_id: ShardId,
        key: &str,
        routing_bucket: u32,
        points: &[FeaturePoint],
        series: Option<&impl TimestampedSeries>,
    ) -> bool {
        self.shard_id == shard_id
            && self.routing_bucket == routing_bucket
            && self.key == key
            && self.points == points
            && self.witness == Witness::of(series, self.witness.at.iter().map(|(at, _)| *at))
    }
}

thread_local! {
    static HANDOFF: std::cell::RefCell<Option<Handoff>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Plans execution took from validation on this thread.
    pub(super) static HANDOFF_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// While set, no plan is left, so every execution merges for itself.
    pub(super) static HANDOFF_OFF: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[allow(clippy::too_many_arguments)]
fn leave_for_execution(
    shard_id: ShardId,
    key: &str,
    routing_bucket: u32,
    points: &[FeaturePoint],
    series: Option<&impl TimestampedSeries>,
    merged: BTreeMap<u64, (Rc<CellHeader>, cell_set::FlatCells)>,
    created: u64,
    folded: u64,
) {
    #[cfg(test)]
    if HANDOFF_OFF.with(|off| off.get()) {
        return;
    }
    if merged.values().map(|(_, cells)| cells.len()).sum::<usize>() > HANDOFF_MAX_CELLS {
        return;
    }
    let witness = Witness::of(series, merged.keys().copied());
    let handoff = Handoff {
        shard_id,
        key: key.to_string(),
        routing_bucket,
        points: points.to_vec(),
        witness,
        merged,
        created,
        folded,
    };
    HANDOFF.with(|slot| *slot.borrow_mut() = Some(handoff));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_store::ElementEntry;

    fn left(series: Option<&impl TimestampedSeries>, points: &[FeaturePoint]) -> Handoff {
        Handoff {
            shard_id: 1,
            key: "k".to_string(),
            routing_bucket: 7,
            points: points.to_vec(),
            witness: Witness::of(series, [100u64].into_iter()),
            merged: BTreeMap::new(),
            created: 0,
            folded: 0,
        }
    }

    fn points() -> Vec<FeaturePoint> {
        vec![FeaturePoint { timestamp_ms: 100, value: vec![1, 2, 3] }]
    }

    #[test]
    fn a_left_plan_holds_only_for_the_same_request_key_shard_and_series() {
        let mut series: BTreeMap<u64, ElementEntry> = BTreeMap::new();
        series.insert(50, ElementEntry::default());
        let plan = left(Some(&series), &points());
        assert!(plan.holds(1, "k", 7, &points(), Some(&series)), "the very state it was made against");

        assert!(!plan.holds(2, "k", 7, &points(), Some(&series)), "another shard");
        assert!(!plan.holds(1, "other", 7, &points(), Some(&series)), "another key");
        assert!(!plan.holds(1, "k", 8, &points(), Some(&series)), "another routing bucket");
        let mut changed = points();
        changed[0].value.push(4);
        assert!(!plan.holds(1, "k", 7, &changed, Some(&series)), "another request");

        series.insert(100, ElementEntry::default());
        assert!(!plan.holds(1, "k", 7, &points(), Some(&series)), "a sample appeared where the plan read none");
        let newest_moved = left(Some(&series), &points());
        series.insert(200, ElementEntry::default());
        assert!(!newest_moved.holds(1, "k", 7, &points(), Some(&series)), "a newer sample became the newest");
        assert!(!plan.holds(1, "k", 7, &points(), None::<&BTreeMap<u64, ElementEntry>>), "the key is gone");
    }

    #[test]
    fn a_plan_over_a_key_that_did_not_exist_holds_only_while_it_does_not() {
        let plan = left(None::<&BTreeMap<u64, ElementEntry>>, &points());
        assert!(plan.holds(1, "k", 7, &points(), None::<&BTreeMap<u64, ElementEntry>>));
        let mut series: BTreeMap<u64, ElementEntry> = BTreeMap::new();
        assert!(!plan.holds(1, "k", 7, &points(), Some(&series)), "an empty series is not an absent key");
        series.insert(100, ElementEntry::default());
        assert!(!plan.holds(1, "k", 7, &points(), Some(&series)));
    }
}
