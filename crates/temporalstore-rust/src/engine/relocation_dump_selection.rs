// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHICH BUCKETS A DUMP MUST STILL REFRESH AFTER A RELOCATION, AND HOW MANY A ROUND TAKES.
//!
//! A slab a relocation vacated is still live while any durable manifest names it: the collector
//! adds the slabs of every manifest on disk to its live set, and a manifest is retained while it
//! alone covers some bucket (`retained_bucket_dump_manifest_ids`). So the slab is released when
//! newer manifests cover every bucket of every manifest naming it, and not before. Those buckets
//! are what a dump must refresh -- read here from the durable manifests themselves, so the set
//! survives a restart and shrinks only as dumps are published.
//!
//! The set used to be "every bucket of the shard, in one dump", fired only while the LATEST
//! manifest named the vacated slab. Capping that dump was not enough: after one capped round the
//! latest manifest names no vacated slab, the trigger stops, and the older manifests stay retained
//! for the buckets nobody refreshed -- the slab pinned for good. Computing the set from every
//! manifest is what lets a round take a capped slice and the next round take the rest.

use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;

use super::BucketDumpManifest;
use crate::types::ShardId;

/// Dumps published while a relocation set was pending that did NOT shrink it: the set after the
/// dump was no smaller than before. Always 0 when every bucket a relocation names can be covered by
/// a dump; a value that grows is a bucket no dump covers, refreshed for nothing every round.
pub(crate) static RELOCATION_DUMP_ROUNDS_WITHOUT_PROGRESS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many dumps left a pending relocation set no smaller than they found it.
pub fn relocation_dump_rounds_without_progress() -> u64 {
    RELOCATION_DUMP_ROUNDS_WITHOUT_PROGRESS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Per shard: the newest manifest the last plan saw, and the relocation set's size then.
static LAST_RELOCATION_SET: Mutex<Option<HashMap<ShardId, (String, usize)>>> = Mutex::new(None);

/// Records one plan's relocation set. A dump happened between two plans exactly when the newest
/// manifest changed, so the plan is built as often as a round likes without counting twice: only a
/// NEW newest manifest that left the set no smaller is a round without progress.
pub(super) fn note_relocation_set(shard_id: ShardId, newest_manifest_id: Option<&str>, size: usize) {
    let Some(newest) = newest_manifest_id else { return };
    let mut table = LAST_RELOCATION_SET.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let table = table.get_or_insert_with(HashMap::new);
    if let Some((last_newest, last_size)) = table.get(&shard_id) {
        if last_newest != newest && *last_size > 0 && size >= *last_size {
            RELOCATION_DUMP_ROUNDS_WITHOUT_PROGRESS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    table.insert(shard_id, (newest.to_string(), size));
}

/// The newest manifest in retention order, `(index_log_sequence, created_unix_ms)`.
pub(super) fn newest_manifest_id<M>(manifests: &[M]) -> Option<&str>
where
    M: std::borrow::Borrow<BucketDumpManifest>,
{
    manifests
        .iter()
        .map(std::borrow::Borrow::borrow)
        .max_by_key(|manifest| (manifest.index_log_sequence, manifest.created_unix_ms))
        .map(|manifest| manifest.manifest_id.as_str())
}

/// The buckets a manifest covers.
///
/// ONE PLACE, because a dump that also carries the coverage of the buckets it skipped (#3569)
/// must count that coverage here as well: otherwise a set that one dump has fully superseded keeps
/// asking for refreshes.
fn manifest_coverage(manifest: &BucketDumpManifest) -> impl Iterator<Item = u32> + '_ {
    manifest.bucket_ids.iter().copied()
}

/// The buckets a dump must still refresh before the `vacated` slabs can be released: those of a
/// manifest naming a vacated slab that no NEWER manifest covers. Newer is the retention order,
/// `(index_log_sequence, created_unix_ms)`.
///
/// ONLY BUCKETS IN THE SHARD'S ROUTING RANGE: a dump of this shard cannot cover a bucket outside
/// it, so asking for one would repeat every round for nothing. An old manifest held back by such a
/// bucket is a retention question, not a refresh.
pub(super) fn relocation_dump_buckets<M>(
    manifests: &[M],
    vacated: &BTreeSet<u64>,
    routing_range: std::ops::RangeInclusive<u32>,
) -> BTreeSet<u32>
where
    M: std::borrow::Borrow<BucketDumpManifest>,
{
    let mut ordered = manifests.iter().map(std::borrow::Borrow::borrow).collect::<Vec<_>>();
    ordered.sort_by_key(|manifest| std::cmp::Reverse((manifest.index_log_sequence, manifest.created_unix_ms)));
    let mut covered = BTreeSet::<u32>::new();
    let mut needed = BTreeSet::<u32>::new();
    for manifest in ordered {
        if manifest.block_slab_ids.iter().any(|slab| vacated.contains(slab)) {
            needed.extend(
                manifest_coverage(manifest)
                    .filter(|bucket| !covered.contains(bucket) && routing_range.contains(bucket)),
            );
        }
        covered.extend(manifest_coverage(manifest));
    }
    needed
}

/// Adds relocation buckets to a round's selection, after the dirty ones, within `cap` (0: no cap).
/// When the set is not empty and nothing in the selection already refreshes one of its buckets, at
/// least ONE slot is given to it, taken from the last selected bucket that is not `protected` if the
/// selection is full -- so a shard that always has a full round of dirty buckets still releases its
/// vacated slabs. A `protected` bucket (another reserved slot, such as an unclaimed dirty bucket's)
/// is never taken; when every selected bucket is protected the round gives relocation no slot, and
/// the caller alternates rounds between the two.
/// Returns whether the selection refreshes any relocation bucket.
pub(super) fn add_relocation_buckets(
    selected: &mut Vec<u32>,
    relocation: &BTreeSet<u32>,
    cap: usize,
    protected: &BTreeSet<u32>,
) -> bool {
    if relocation.is_empty() {
        return false;
    }
    let already = selected.iter().copied().collect::<BTreeSet<_>>();
    let refreshes_one = already.iter().any(|bucket| relocation.contains(bucket));
    let pending = relocation.iter().copied().filter(|bucket| !already.contains(bucket)).collect::<Vec<_>>();
    if pending.is_empty() {
        return refreshes_one;
    }
    let room = if cap == 0 {
        pending.len()
    } else {
        if !refreshes_one && selected.len() >= cap {
            selected.truncate(cap);
            match selected.iter().rposition(|bucket| !protected.contains(bucket)) {
                Some(evicted) => {
                    selected.remove(evicted);
                }
                None => return false,
            }
        }
        cap.saturating_sub(selected.len())
    };
    let before = selected.len();
    selected.extend(pending.into_iter().take(room));
    refreshes_one || selected.len() > before
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(id: &str, sequence: u64, buckets: &[u32], slabs: &[u64]) -> BucketDumpManifest {
        BucketDumpManifest {
            manifest_id: id.into(),
            index_log_sequence: sequence,
            bucket_ids: buckets.to_vec(),
            block_slab_ids: slabs.to_vec(),
            ..BucketDumpManifest::default()
        }
    }

    #[test]
    fn the_set_is_the_buckets_no_newer_manifest_covers() {
        let vacated = BTreeSet::from([7u64]);
        let old = manifest("old", 1, &(0..10).collect::<Vec<_>>(), &[7, 8]);
        let newer = manifest("newer", 2, &[0, 1, 2], &[8, 9]);
        assert_eq!(relocation_dump_buckets(&[old.clone(), newer.clone()], &vacated, 0..=u32::MAX), (3..10).collect());
        assert_eq!(relocation_dump_buckets(&[old.clone(), newer.clone()], &vacated, 0..=5), (3..=5).collect(),
            "a bucket outside the shard's range is never asked for");
        let rest = manifest("rest", 3, &(3..10).collect::<Vec<_>>(), &[9]);
        assert!(relocation_dump_buckets(&[old, newer, rest], &vacated, 0..=u32::MAX).is_empty(),
            "every bucket of the manifest naming the vacated slab is covered by a newer one");
    }

    #[test]
    fn a_manifest_naming_no_vacated_slab_asks_for_nothing() {
        let vacated = BTreeSet::from([7u64]);
        assert!(relocation_dump_buckets(&[manifest("m", 1, &[0, 1], &[8])], &vacated, 0..=u32::MAX).is_empty());
    }

    #[test]
    fn a_full_round_of_dirty_buckets_still_gives_relocation_one_slot() {
        let relocation = BTreeSet::from([100u32, 101, 102]);
        let mut selected = vec![1, 2, 3, 4];
        assert!(add_relocation_buckets(&mut selected, &relocation, 4, &BTreeSet::new()));
        assert_eq!(selected, vec![1, 2, 3, 100]);
    }

    #[test]
    fn relocation_fills_the_room_left_after_the_dirty_buckets() {
        let relocation = BTreeSet::from([100u32, 101, 102]);
        let mut selected = vec![1];
        assert!(add_relocation_buckets(&mut selected, &relocation, 3, &BTreeSet::new()));
        assert_eq!(selected, vec![1, 100, 101]);
        let mut uncapped = vec![1];
        assert!(add_relocation_buckets(&mut uncapped, &relocation, 0, &BTreeSet::new()));
        assert_eq!(uncapped, vec![1, 100, 101, 102]);
    }

    #[test]
    fn a_dirty_bucket_that_is_also_a_relocation_bucket_counts_and_takes_no_slot() {
        let relocation = BTreeSet::from([2u32, 100]);
        let mut selected = vec![1, 2];
        assert!(add_relocation_buckets(&mut selected, &relocation, 2, &BTreeSet::new()));
        assert_eq!(selected, vec![1, 2]);
        let mut none = vec![1, 2];
        assert!(!add_relocation_buckets(&mut none, &BTreeSet::new(), 2, &BTreeSet::new()));
    }

    #[test]
    fn a_protected_slot_is_never_taken_for_relocation() {
        let relocation = BTreeSet::from([100u32]);
        let mut selected = vec![1, 2, 3];
        assert!(add_relocation_buckets(&mut selected, &relocation, 3, &BTreeSet::from([3u32])));
        assert_eq!(selected, vec![1, 3, 100], "the last UNPROTECTED bucket gave up its slot");
        let mut only = vec![9];
        assert!(!add_relocation_buckets(&mut only, &relocation, 1, &BTreeSet::from([9u32])),
            "at cap 1 with the slot protected, relocation waits for its turn");
        assert_eq!(only, vec![9]);
    }

    #[test]
    fn only_a_new_newest_manifest_that_did_not_shrink_the_set_counts() {
        let before = relocation_dump_rounds_without_progress();
        note_relocation_set(9_001, Some("a"), 5);
        note_relocation_set(9_001, Some("a"), 5);
        note_relocation_set(9_001, Some("b"), 3);
        assert_eq!(relocation_dump_rounds_without_progress() - before, 0, "same manifest, or the set shrank");
        note_relocation_set(9_001, Some("c"), 3);
        assert_eq!(relocation_dump_rounds_without_progress() - before, 1, "a dump that left the set as it was");
    }
}
