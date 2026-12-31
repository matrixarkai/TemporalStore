// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Storage physical-index / object-manager / feature-block layout report helpers, split from engine.rs.
use super::*;

/// The deletion total without materializing block identities or ownership reports.
/// Compaction only consumes this field of the unfiltered lifecycle report.
pub(super) fn storage_delete_marked_object_count(shard: &ShardState) -> u64 {
    shard
        .dirty_objects
        .iter()
        .filter(|key| !record_exists(shard, key))
        .count() as u64
}

#[cfg(test)]
#[path = "delete_marked_count_tests.rs"]
mod delete_marked_count_tests;

pub(super) fn storage_object_lifecycle_report(
    shard_id: ShardId,
    shard: &ShardState,
) -> StorageObjectLifecycleReport {
    storage_object_lifecycle_report_for_buckets(shard_id, shard, &BTreeSet::new(), |_| 0)
}

pub(super) fn storage_object_lifecycle_report_for_buckets(
    shard_id: ShardId,
    shard: &ShardState,
    selected_buckets: &BTreeSet<u32>,
    routing_bucket_for_key: impl Fn(&str) -> u32,
) -> StorageObjectLifecycleReport {
    let mut report = ObjectLifecycleAccumulator::default();
    visit_live_block_entries(shard, |entry| {
        let bucket = entry.filed_bucket().unwrap_or_else(|| routing_bucket_for_key(&entry.object_key));
        if selected_buckets.is_empty() || selected_buckets.contains(&bucket) {
            report.observe(shard_id, &entry);
        }
    });
    report.finish(shard, selected_buckets, routing_bucket_for_key)
}

/// WHERE THE INDEX BESIDE THESE MAPS FILES EACH KEY, so a model-map walk can be scoped by bucket.
///
/// A model-map walk knows no filing, and the bucket a key's blocks belong to is the one the bucket
/// index files them under -- NOT a hash over whatever range the reading process runs on. That
/// distinction is the whole of a cross-range manifest install: a restored dump image was written
/// under the SOURCE shard's range, so deriving the bucket from the reader's range partitions the same
/// store two different ways and the comparison finds nothing in common. The address used to carry the
/// source's bucket and answered this for free; the index that ships with the image answers it now.
fn filing_by_object_key(shard: &ShardState) -> HashMap<Arc<str>, u32> {
    let mut filed = HashMap::new();
    // THE IDENTITY COMES FROM BESIDE THE BLOCK, not off it -- one inversion of the object lookup
    // for the whole walk, which is the same order as the walk. A block whose neighbours do not name
    // it is skipped: the one such block is a tombstone whose removal named no element, and a filing
    // map keyed by object cannot state an entry for an object it cannot name.
    let identities = shard.bucket_index.block_identities();
    for (routing_bucket, bucket) in &shard.bucket_index.bucket_map {
        for (handle, block) in bucket.block_index.iter() {
            let Some(beside) = identities.identity_of(bucket, *handle, block) else {
                continue;
            };
            filed.insert(Arc::clone(beside.object_key), *routing_bucket);
        }
    }
    filed
}

/// Same object-lifecycle report, but derived from the secondary model maps
/// (strings/hashes/feature series/...) instead of the bucket index. Used to detect
/// a bucket-dump manifest whose serialized model maps disagree with its bucket index
/// (e.g. a mutated object_id): the bucket-index-derived report alone stays valid.
pub(super) fn storage_object_lifecycle_report_for_buckets_from_model_maps(
    shard_id: ShardId,
    shard: &ShardState,
    selected_buckets: &BTreeSet<u32>,
    routing_bucket_for_key: impl Fn(&str) -> u32,
) -> StorageObjectLifecycleReport {
    let filed = filing_by_object_key(shard);
    object_lifecycle_report_from_entries(
        shard_id,
        shard,
        collect_model_live_block_entries(shard),
        selected_buckets,
        |key| {
            filed
                .get(key)
                .copied()
                .unwrap_or_else(|| routing_bucket_for_key(key))
        },
    )
}

#[derive(Default)]
pub(super) struct ObjectLifecycleAccumulator {
    // Owner lookups do not use ordering. Conflict IDs are emitted in sorted order.
    owners: ahash::AHashMap<u64, u64>,
    reused: BTreeSet<u64>,
    live_block_refs: u64,
}

fn lifecycle_owner_term(kind: &str, key: &str) -> u64 {
    use super::hashing::{stable_object_hash_begin, stable_object_hash_update};

    let mut hash = stable_object_hash_begin();
    stable_object_hash_update(&mut hash, kind.as_bytes());
    stable_object_hash_update(&mut hash, b":");
    stable_object_hash_update(&mut hash, key.as_bytes());
    hash
}

impl ObjectLifecycleAccumulator {
    pub(super) fn observe(&mut self, shard_id: ShardId, entry: &LiveBlockEntry) {
        let object_id = expected_live_block_object_id(shard_id, entry);
        let term = lifecycle_owner_term(entry.kind.as_str(), &entry.object_key);
        self.observe_identity(object_id, term);
    }

    pub(super) fn observe_including_tombstones(&mut self, shard_id: ShardId, entry: &LiveBlockEntry) {
        self.observe(shard_id, entry);
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.live_block_refs += other.live_block_refs;
        self.reused.extend(other.reused);
        for (object_id, term) in other.owners {
            if self.owners.insert(object_id, term).is_some_and(|prior| prior != term) {
                self.reused.insert(object_id);
            }
        }
    }

    fn observe_identity(&mut self, object_id: u64, term: u64) {
        self.live_block_refs += 1;
        // One term plus a conflict bit is enough to answer whether an id has multiple owners.
        // Preserve the existing second hash and sorted conflict output without a tree per object.
        if *self.owners.entry(object_id).or_insert(term) != term {
            self.reused.insert(object_id);
        }
    }

    pub(super) fn finish(
        self,
        shard: &ShardState,
        selected_buckets: &BTreeSet<u32>,
        routing_bucket_for_key: impl Fn(&str) -> u32,
    ) -> StorageObjectLifecycleReport {
        let delete_marked_object_keys = shard
            .dirty_objects
            .iter()
            .filter(|key| {
                let routing_bucket = routing_bucket_for_key(key);
                (selected_buckets.is_empty() || selected_buckets.contains(&routing_bucket))
                    && !record_exists(shard, key)
            })
            .map(String::from)
            .collect::<Vec<_>>();

        StorageObjectLifecycleReport {
            live_object_ids: self.owners.len() as u64,
            live_block_refs: self.live_block_refs,
            stale_object_ids: 0,
            delete_marked_object_ids: delete_marked_object_keys.len() as u64,
            reused_object_id_conflicts: self.reused.len() as u64,
            // An address has no independent owner stamp; bucket validation remains separate.
            missing_owner_block_refs: 0,
            owner_mismatch_block_refs: 0,
            reused_object_ids: self.reused.into_iter().collect(),
            delete_marked_object_keys,
        }
    }
}

#[cfg(test)]
mod lifecycle_accumulator_tests {
    use super::*;

    #[test]
    fn streamed_owner_term_matches_the_formatted_term() {
        for (kind, key) in [("string", ""), ("hash", "a:b"), ("string", "é🦀"), ("set", "a\0b")] {
            assert_eq!(lifecycle_owner_term(kind, key), stable_object_hash(&format!("{kind}:{key}")));
        }
    }

    #[test]
    fn recovery_reports_reused_object_id_conflicts() {
        // Inject the collision at the accumulator boundary, across two reports.
        // Addresses no longer carry an independently mutable owner ID.
        for (other, expected) in [("first", vec![]), ("second", vec![42])] {
            let mut left = ObjectLifecycleAccumulator::default();
            let mut right = ObjectLifecycleAccumulator::default();
            left.observe_identity(42, lifecycle_owner_term("string", "first"));
            right.observe_identity(42, lifecycle_owner_term("string", other));
            left.merge(right);
            let report = left.finish(&ShardState::default(), &BTreeSet::new(), |_| 0);
            assert_eq!(report.live_block_refs, 2);
            assert_eq!(report.reused_object_ids, expected);
        }
    }

    #[test]
    fn compact_owner_terms_preserve_repeated_owners_collisions_and_order() {
        let terms = [(9, 1), (3, 4), (9, 1), (3, 5), (9, 2), (4, 1), (3, 4)];
        let mut old = BTreeMap::<u64, BTreeSet<u64>>::new();
        let mut report = ObjectLifecycleAccumulator::default();
        for (object, term) in terms {
            old.entry(object).or_default().insert(term);
            report.observe_identity(object, term);
        }
        let report = report.finish(&ShardState::default(), &BTreeSet::new(), |_| 0);
        let conflicts = old.iter().filter_map(|(id, terms)| (terms.len() > 1).then_some(*id)).collect::<Vec<_>>();
        assert_eq!(report.live_object_ids, old.len() as u64);
        assert_eq!(report.live_block_refs, terms.len() as u64);
        assert_eq!(report.reused_object_ids, conflicts);
        assert_eq!(report.reused_object_id_conflicts, 2);
    }
}

pub(super) fn object_lifecycle_report_from_entries(
    shard_id: ShardId,
    shard: &ShardState,
    entries: Vec<LiveBlockEntry>,
    selected_buckets: &BTreeSet<u32>,
    routing_bucket_for_key: impl Fn(&str) -> u32,
) -> StorageObjectLifecycleReport {
    object_lifecycle_report_from_entry_slice(
        shard_id,
        shard,
        &entries,
        selected_buckets,
        routing_bucket_for_key,
    )
}

/// The same report over a listing the caller keeps, so one listing can feed this and the samples
/// taken beside it.
pub(super) fn object_lifecycle_report_from_entry_slice(
    shard_id: ShardId,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    selected_buckets: &BTreeSet<u32>,
    routing_bucket_for_key: impl Fn(&str) -> u32,
) -> StorageObjectLifecycleReport {
    let mut report = ObjectLifecycleAccumulator::default();
    for entry in entries {
        // Use the container's filing, not the reading process's routing range.
        let bucket = entry.filed_bucket().unwrap_or_else(|| routing_bucket_for_key(&entry.object_key));
        if selected_buckets.is_empty() || selected_buckets.contains(&bucket) {
            report.observe(shard_id, entry);
        }
    }
    report.finish(shard, selected_buckets, routing_bucket_for_key)
}

pub(super) fn bucket_dump_entries_by_key(
    shard_id: ShardId,
    shard: &ShardState,
    selected_buckets: &BTreeSet<u32>,
    routing_bucket_for_key: impl Fn(&str) -> u32,
) -> BTreeMap<String, ElementEntry> {
    collect_live_block_entries(shard)
        .into_iter()
        .filter(|entry| {
            // The filing first -- see `object_lifecycle_report_from_entries` for why a set that came
            // from outside this shard has to be tested against the container's own answer.
            let routing_bucket = entry
                .filed_bucket()
                .unwrap_or_else(|| routing_bucket_for_key(&entry.object_key));
            selected_buckets.is_empty() || selected_buckets.contains(&routing_bucket)
        })
        .map(|entry| {
            let element_name = entry.element_name.unwrap_or_default();
            let block_id = entry.address.block_id().unwrap_or_else(|| {
                stable_block_object_id(
                    shard_id,
                    entry.kind.as_str(),
                    &entry.object_key,
                )
            });
            (
                format!(
                    "{}:{}:{}:{}",
                    entry.kind, entry.object_key, element_name, block_id
                ),
                entry.address,
            )
        })
        .collect()
}

/// How many entries the dirty half of [`bucket_storage_summaries`] looks at, across every call.
///
/// The cost of that half is not visible from outside the function, and deriving it as "one per
/// dirty object" is arithmetic about the code rather than a measurement of it. This counts what
/// actually happens, so the guard keeps being true after someone changes the loop.
pub(crate) static DIRTY_SUMMARY_VISITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// WHICH ROUTING BUCKETS RECORD DIRT ON THEIR OWN NODE -- the dirty-BUCKET question, answered
/// without the object-keyed set.
///
/// `BucketStorageSummary::dirty_object_count` is populated from one place, the
/// `dirty_objects.bucket_counts()` loop at the foot of [`bucket_storage_summaries`], and several
/// consumers only ever asked it `> 0`. That is a question about the BUCKET, and the bucket already
/// records the answer: `mark_object_dirty` CREATES the routing bucket's node when the key has none
/// and sets `dirty` on it, so even a key with no block at all leaves a node reading dirty.
///
/// The two records are independent, not one cached from the other, and that is measured rather
/// than argued: `whether_a_bucket_can_count_its_own_dirty_objects` neutralises each of the three
/// sites that maintain this flag in turn, and the arm with BOTH set-derived OR terms gone and the
/// mark kept still agrees with the set on every bucket -- including the ones carrying dirt no block
/// walk can see. So a consumer reading this survives the set being retired.
///
/// THE COUNT IS A DIFFERENT QUESTION AND IS NOT ANSWERED HERE. It is not derivable from the
/// bucket: the same measurement finds a block walk reporting 3 of 11 marks and reading 5 of 8 dirty
/// buckets as clean, at 17x the producer's work. `bucket_storage_summaries` goes on reading the
/// set for the count, and that pin is asserted there.
///
/// A bucket this set does not name reads the same either way: a summary can exist for a bucket
/// `bucket_map` does not hold, and such a bucket has no node to mark, so the set loop contributes
/// nothing to its count and `dirty_object_count > 0` was already false for it.
pub(super) fn dirty_bucket_nodes(shard: &ShardState) -> BTreeSet<u32> {
    dirty_bucket_claims(shard).into_keys().collect()
}

#[cfg(test)]
thread_local! {
    pub(super) static DIRTY_CLAIM_BUILDS_FOR_TEST: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// THE DIRTY BUCKETS AND THE LOG POSITIONS EACH ONE HOLDS, read off the map's own dirty set.
///
/// This is [`dirty_bucket_nodes`] with the two claims the callers used to fetch separately. Each of
/// them built a `HashMap` over EVERY bucket -- the dump ordering for `first_dirty_wal_sequence` and
/// the reclaim plan for both claims -- and then looked it up only for buckets this set names, so a
/// clean store paid an allocation per bucket per round for answers nobody read. A claim of a CLEAN
/// bucket is never consulted: the dump ordering sorts dirty summaries, and the reclaim plan reads a
/// claim only after the dirty test. Restricting the map to dirty buckets therefore changes no
/// answer; it changes how many nodes are looked at to get it.
///
/// The cost is the number of DIRTY buckets, not the number of buckets: the set is maintained by the
/// map (see [`BucketMap`]) and walked only when a sweep has discarded it.
///
/// `(wal, index_log)`, 0 meaning no claim recorded, exactly as the node holds them.
pub(super) fn dirty_bucket_claims(shard: &ShardState) -> BTreeMap<u32, (u64, u64, u64)> {
    dirty_bucket_claims_with_summary_state(shard).0
}

/// THE CLAIMS A CAPPED ROUND CAN REACH, and how many buckets are dirty, in O(cap).
///
/// The dirty set is kept ordered by (claim, bucket), so the oldest claimed buckets and the buckets
/// with no log claim (claim 0, which the ranking puts last) are each a range of it. A round that
/// dumps at most `per_kind` buckets ranks claimed buckets first and keeps one slot for an unclaimed
/// one, so nothing outside the first `per_kind` of each range can be selected. Taking those
/// instead of every dirty bucket's claim also keeps the two figures the plan derives from the
/// claims exact: the oldest claim is the first claimed entry, and whether any bucket has no claim
/// is whether the unclaimed range is empty.
///
/// Returns `(claims, dirty count, every captured node still marked dirty)`. The last is the full
/// capture's membership check restricted to what was captured: a node the order names that is no
/// longer marked dirty is stale membership, and the caller must then take the full capture, whose
/// answer it is.
pub(super) fn capped_dirty_bucket_claims(
    shard: &ShardState,
    per_kind: usize,
) -> (BTreeMap<u32, (u64, u64, u64)>, usize, bool) {
    #[cfg(test)]
    DIRTY_CLAIM_BUILDS_FOR_TEST.with(|count| count.set(count.get() + 1));
    let buckets = &shard.bucket_index.bucket_map;
    let ordered = buckets.dirty_buckets_by_claim();
    let mut claims = BTreeMap::new();
    let mut all_marked_dirty = true;
    let mut capture = |claims: &mut BTreeMap<u32, (u64, u64, u64)>, routing_bucket: u32| {
        if let Some(node) = buckets.get(&routing_bucket) {
            all_marked_dirty &= node.dirty();
            claims.insert(routing_bucket, (node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence, node.object_index.object_count() as u64));
        }
    };
    #[cfg(test)]
    if std::env::var_os("TS_PLANT_CAPTURE_FIRST_N_ONLY").is_some() {
        for &(_, routing_bucket) in ordered.iter().take(per_kind) {
            capture(&mut claims, routing_bucket);
        }
        return (claims, ordered.len(), all_marked_dirty);
    }
    let unclaimed = ordered.range(..(1u64, 0u32)).take(per_kind);
    let claimed = ordered.range((1u64, 0u32)..).take(per_kind);
    crate::engine::state::count_bucket_node_scan_visits(per_kind.saturating_mul(2).min(ordered.len()) as u64);
    for &(_, routing_bucket) in unclaimed.chain(claimed) {
        capture(&mut claims, routing_bucket);
    }
    (claims, ordered.len(), all_marked_dirty)
}

pub(super) fn dirty_bucket_claims_with_summary_state(
    shard: &ShardState,
) -> (BTreeMap<u32, (u64, u64, u64)>, bool) {
    #[cfg(test)]
    DIRTY_CLAIM_BUILDS_FOR_TEST.with(|count| count.set(count.get() + 1));
    let buckets = &shard.bucket_index.bucket_map;
    let dirty = buckets.dirty_buckets();
    crate::engine::state::count_bucket_node_scan_visits(dirty.len() as u64);
    let mut all_marked_dirty = true;
    let mut capture = |routing_bucket, bucket: &BucketNode| {
        all_marked_dirty &= bucket.dirty();
        (routing_bucket, (bucket.first_dirty_wal_sequence, bucket.first_dirty_index_log_sequence, bucket.object_index.object_count() as u64))
    };
    // Membership names only filed nodes; equal counts cover the map without per-key seeks.
    let claims = if dirty.len() == buckets.len() {
        buckets.iter().map(|(&key, node)| capture(key, node)).collect()
    } else {
        dirty.iter().filter_map(|key| buckets.get(key).map(|node| capture(*key, node))).collect()
    };
    (claims, all_marked_dirty)
}

/// How many times [`dirty_generations_of`] had to fall back to the whole-shard summaries, across
/// every call. A fallback is the old cost, so this is what says the fast path was taken.
pub(crate) static DIRTY_GENERATION_FALLBACK_WALKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// THE DERIVED DIRTY GENERATION OF THE NAMED BUCKETS, without walking the shard to find it.
///
/// [`bucket_storage_summaries`] reports a bucket's `dirty_generation` as the node's own plus the
/// number of dirty objects the bucket holds. The post-dump clear used to call it to read that one
/// figure for the buckets a manifest names, which is a materialisation of every live block in the
/// shard to answer a question about a few buckets.
///
/// FOR A DIRTY NODE THE WALK'S ANSWER IS TWO LOOKUPS. The summary loop over `bucket_map` takes a node
/// that is dirty whatever the block walk found, assigns the node's generation, and the dirty-object
/// loop then adds the bucket's count -- so `generation + bucket_count` is exactly that, and no
/// question about whether the bucket holds a live block has to be asked.
///
/// ANY OTHER BUCKET TAKES THE WALK. A node that is clean, or absent, is credited with its own
/// generation only if the block walk finds a live block for it -- which is a derivation (naming each
/// block, and supplementing released buckets from the model maps) that this function does not
/// repeat. Re-deriving it here is the second home for a rule that has already been wrong once, so
/// the whole answer is taken from the walk instead.
///
/// The common caller names the buckets it just dumped, which are dirty by construction, so the
/// fallback is the exception: an explicit selection, a full dump, or a bucket cleaned meanwhile.
pub(super) fn dirty_generations_of(
    shard: &ShardState,
    routing_buckets: &[u32],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> HashMap<u32, u64> {
    let mut generations = HashMap::with_capacity(routing_buckets.len());
    for routing_bucket in routing_buckets {
        let node = shard
            .bucket_index
            .bucket_map
            .get(routing_bucket)
            .filter(|node| node.dirty());
        let Some(node) = node else {
            DIRTY_GENERATION_FALLBACK_WALKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return bucket_storage_summaries(shard, start_routing_bucket, end_routing_bucket)
                .into_iter()
                .map(|summary| (summary.routing_bucket, summary.dirty_generation))
                .collect();
        };
        generations.insert(
            *routing_bucket,
            node.dirty_generation
                .saturating_add(shard.dirty_objects.bucket_count(*routing_bucket)),
        );
    }
    generations
}

pub(super) fn bucket_storage_summaries(
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> Vec<BucketStorageSummary> {
    bucket_storage_summaries_from_visit(shard, start_routing_bucket, end_routing_bucket,
        |consume| visit_live_block_entries(shard, |entry| consume(&entry)))
}

/// The summaries and, when asked, the live digests, off ONE listing of the shard's live blocks.
pub(super) fn bucket_summaries_and_digests(
    shard_id: ShardId,
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    with_digests: bool,
) -> (
    Vec<BucketStorageSummary>,
    BTreeMap<u32, BucketFingerprintDigest>,
) {
    if !with_digests {
        return (bucket_storage_summaries(shard, start_routing_bucket, end_routing_bucket), BTreeMap::new());
    }
    build_summaries_and_digests(
        shard_id,
        capture_live_listing(shard),
        start_routing_bucket,
        end_routing_bucket,
        with_digests,
    )
}

/// What the summaries read of the shard besides its live blocks: each bucket node's own record
/// and the dirty-object tallies. One row per bucket, so it is copied out while the caller holds
/// the shard and the summaries are built from the copy once the shard is released.
pub(super) struct BucketNodeFacts {
    /// `(routing_bucket, dirty, object_count, dirty_generation)` for every bucket node.
    nodes: Vec<(u32, bool, u64, u64)>,
    /// `(routing_bucket, dirty_object_count)` for every bucket holding a dirty object.
    dirty_object_counts: Vec<(u32, u64)>,
}

/// Everything a listing takes from the shard. Owned, so the caller can drop the guard on the
/// shard before the summaries and digests are built from it.
pub(super) struct LiveListing {
    entries: Vec<LiveBlockEntry>,
    facts: BucketNodeFacts,
}

impl LiveListing {
    pub(super) fn into_parts(self) -> (Vec<LiveBlockEntry>, BucketSummaryMetadata) {
        (self.entries, BucketSummaryMetadata { facts: self.facts })
    }

    pub(super) fn empty() -> Self {
        LiveListing {
            entries: Vec::new(),
            facts: BucketNodeFacts { nodes: Vec::new(), dirty_object_counts: Vec::new() },
        }
    }

    /// Append a listing of OTHER buckets, so pieces taken in separate reads add up to the listing
    /// one read would have taken. The summaries are built per routing bucket.
    pub(super) fn extend(&mut self, other: LiveListing) {
        self.entries.extend(other.entries);
        self.facts.nodes.extend(other.facts.nodes);
        self.facts.dirty_object_counts.extend(other.facts.dirty_object_counts);
    }

    /// Forget everything listed for `buckets`.
    pub(super) fn drop_buckets(&mut self, buckets: &[u32]) {
        if buckets.is_empty() {
            return;
        }
        let dropped: BTreeSet<u32> = buckets.iter().copied().collect();
        self.entries.retain(|entry| entry.filed_bucket().map_or(true, |bucket| !dropped.contains(&bucket)));
        self.facts.nodes.retain(|(routing_bucket, ..)| !dropped.contains(routing_bucket));
        self.facts.dirty_object_counts.retain(|(routing_bucket, _)| !dropped.contains(routing_bucket));
    }
}

/// Each named node's dirty generation, read off the node.
pub(super) fn dirty_generations_of_nodes(
    shard: &ShardState,
    buckets: impl Iterator<Item = u32>,
) -> BTreeMap<u32, u64> {
    buckets
        .filter_map(|routing_bucket| {
            shard.bucket_index.bucket_map.get(&routing_bucket).map(|node| (routing_bucket, node.dirty_generation))
        })
        .collect()
}

/// Copy out of `shard` everything the summaries and digests need. This is the only part of a
/// listing that has to run under the caller's read of the shard.
pub(super) fn capture_live_listing(shard: &ShardState) -> LiveListing {
    LiveListing {
        entries: collect_live_block_entries(shard),
        facts: bucket_node_facts(shard),
    }
}

/// Owned metadata reuses the existing selected-summary fold and its generation rules.
pub(super) struct BucketSummaryMetadata {
    facts: BucketNodeFacts,
}

impl BucketSummaryMetadata {
    pub(super) fn capture(shard: &ShardState) -> Self {
        Self { facts: bucket_node_facts(shard) }
    }

    pub(super) fn summaries_from_entries(
        self,
        start: u32,
        end: u32,
        entries: &[LiveBlockEntry],
    ) -> Vec<BucketStorageSummary> {
        summaries_from_listing(start, end, entries, &self.facts)
    }

    pub(super) fn summaries_from_visit(
        self,
        start: u32,
        end: u32,
        visit: impl FnOnce(&mut dyn FnMut(&LiveBlockEntry)),
    ) -> Vec<BucketStorageSummary> {
        summaries_from_visit_and_facts(start, end, visit, &self.facts, None)
    }

    #[cfg(test)]
    pub(super) fn recorded_bucket_counts(&self) -> (usize, usize) {
        (self.facts.nodes.len(), self.facts.dirty_object_counts.len())
    }
}

/// [`capture_live_listing`] for a SET of buckets: the live blocks filed under those buckets and
/// those buckets' own records, and nothing of the rest of the shard. The copy under the caller's
/// read of the shard is O(the named buckets), not O(the shard).
///
/// The blocks come from each bucket's own block list (`visit_bucket_nodes_live_block_entries`), so
/// they are the FILED blocks; a live block with no filing is not reached. The reclaim plan asks
/// this only about dirty buckets, and the differential test of the plan names any difference from
/// the whole-shard walk.
pub(super) fn capture_live_listing_for(
    shard: &ShardState,
    buckets: &BTreeSet<u32>,
) -> LiveListing {
    let nodes = buckets.iter().filter_map(|bucket| {
        shard.bucket_index.bucket_map.get(bucket).map(|node| (bucket, node))
    });
    capture_live_listing_from_nodes(shard, buckets, nodes)
}

/// List the selected nodes already captured under the current shard read guard.
pub(super) fn capture_live_listing_from_nodes<'a>(
    shard: &ShardState,
    buckets: &BTreeSet<u32>,
    nodes: impl Iterator<Item = (&'a u32, &'a super::state::BucketNode)> + Clone,
) -> LiveListing {
    let mut entries = Vec::new();
    let selected: Vec<_> = buckets.iter().copied().collect();
    super::storage_bucket_internals::visit_selected_bucket_nodes_live_block_entries(
        shard,
        nodes.clone(),
        &selected,
        |entry| entries.push(entry),
    );
    listing_with_selected_facts(shard, buckets, nodes, entries)
}

pub(super) fn listing_with_selected_facts<'a>(
    shard: &ShardState,
    buckets: &BTreeSet<u32>,
    nodes: impl Iterator<Item = (&'a u32, &'a super::state::BucketNode)>,
    entries: Vec<LiveBlockEntry>,
) -> LiveListing {
    LiveListing {
        entries,
        facts: BucketNodeFacts {
            nodes: nodes
                .map(|(routing_bucket, bucket)| {
                    (
                        *routing_bucket,
                        bucket.dirty(),
                        bucket.object_index.object_count() as u64,
                        bucket.dirty_generation,
                    )
                })
                .collect(),
            dirty_object_counts: buckets
                .iter()
                .filter_map(|bucket| shard.dirty_objects.bucket_count_if_present(*bucket)
                    .map(|count| (*bucket, count)))
                .collect(),
        },
    }
}

/// With one verified string owner and one live block per bucket, each
/// position can be named without building the general identity inversion.
pub(super) fn try_capture_single_string_live_listing(
    shard: &ShardState,
    buckets: &BTreeSet<u32>,
    nodes: &[(u32, std::sync::Arc<super::state::BucketNode>)],
) -> Result<LiveListing, &'static str> {
    use super::storage_bucket_internals::StoredModelKind;

    if nodes.len() != buckets.len() {
        return Err("missing_node");
    }
    let owners = shard.bucket_index.bucket_owners.get().ok_or("unbuilt_owners")?;
    let mut entries = Vec::with_capacity(nodes.len());
    for (bucket, node) in nodes {
        if *bucket != node.routing_bucket || node.block_index.len() != 1 {
            return Err("node_shape");
        }
        let owners = owners.owners_of(*bucket).ok_or("missing_owners")?;
        let (handle, block) = node.block_index.iter().next().ok_or("missing_block")?;
        let kind = block.model_id();
        if kind != StoredModelKind::String || block.deleted() {
            return Err("block_shape");
        }
        let mut named = None;
        for (owner_kind, key) in owners.iter() {
            if owner_kind != StoredModelKind::String {
                return Err("mixed_owner");
            }
            let slot = shard.strings().get_key_value_with_filed_hint(key, *bucket);
            let lookup = shard.bucket_index.object_block_lookup.get("string", key);
            for refs in slot.and_then(|(_, slot)| slot.refs()).into_iter().chain(lookup) {
                for reference in refs.iter() {
                    if reference.routing_bucket != *bucket {
                        if buckets.contains(&reference.routing_bucket) {
                            return Err("cross_selected_ref");
                        }
                        continue;
                    }
                    if reference.block_ref_key == *handle {
                        if named.is_some_and(|prior| prior != key) {
                            return Err("ambiguous_position");
                        }
                        named = Some(key);
                    }
                }
            }
        }
        let key = named.ok_or("missing_position")?;
        entries.push(LiveBlockEntry {
            object_key: std::sync::Arc::clone(key),
            kind,
            element_name: None,
            address: block.address.clone(),
            dirty: block.dirty(),
            deleted: false,
            log_backed: block.log_backed(),
            filed_routing_bucket: *bucket,
            filing_is_known: true,
        });
    }
    Ok(listing_with_selected_facts(shard, buckets,
        nodes.iter().map(|(bucket, node)| (bucket, node.as_ref())), entries))
}

#[cfg(test)]
thread_local! {
    static LISTING_RELEASED_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

/// Run `hook` once, on this thread, at the point a listing has released its guard on the shard.
#[cfg(test)]
pub(super) fn on_next_listing_released(hook: impl FnOnce() + 'static) {
    LISTING_RELEASED_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
pub(super) fn run_listing_released_hook() {
    if let Some(hook) = LISTING_RELEASED_HOOK.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

fn bucket_node_facts(shard: &ShardState) -> BucketNodeFacts {
    BucketNodeFacts {
        nodes: shard
            .bucket_index
            .bucket_map
            .iter()
            .map(|(routing_bucket, bucket)| {
                (
                    *routing_bucket,
                    bucket.dirty(),
                    bucket.object_index.object_count() as u64,
                    bucket.dirty_generation,
                )
            })
            .collect(),
        dirty_object_counts: shard.dirty_objects.bucket_counts().collect(),
    }
}

/// The summaries and, when asked, the digests of a listing already taken. Reads no shard state,
/// so it runs after the caller has released its guard on the shard.
pub(super) fn build_summaries_and_digests(
    shard_id: ShardId,
    listing: LiveListing,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    with_digests: bool,
) -> (
    Vec<BucketStorageSummary>,
    BTreeMap<u32, BucketFingerprintDigest>,
) {
    let summaries = summaries_from_listing(
        start_routing_bucket,
        end_routing_bucket,
        &listing.entries,
        &listing.facts,
    );
    let digests = if with_digests {
        bucket_generation_digests_from_entries(shard_id, &listing.entries)
    } else {
        BTreeMap::new()
    };
    (summaries, digests)
}

/// The summaries of a shard whose live blocks the caller has already listed.
///
/// `entries` MUST be `collect_live_block_entries(shard)` taken under the same read of the shard;
/// the function reads nothing else of the block set.
pub(super) fn bucket_storage_summaries_from_entries(
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    entries: &[LiveBlockEntry],
) -> Vec<BucketStorageSummary> {
    bucket_storage_summaries_from_visit(shard, start_routing_bucket, end_routing_bucket,
        |consume| entries.iter().for_each(consume))
}

pub(super) fn bucket_storage_summaries_from_visit(
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    visit: impl FnOnce(&mut dyn FnMut(&LiveBlockEntry)),
) -> Vec<BucketStorageSummary> {
    summaries_from_visit_and_facts(
        start_routing_bucket,
        end_routing_bucket,
        visit,
        &bucket_node_facts(shard),
        None,
    )
}

/// The summaries of a listing already taken: the live blocks as `entries` and the bucket nodes'
/// own records as `facts`. Reads no shard state.
fn summaries_from_listing(
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    entries: &[LiveBlockEntry],
    facts: &BucketNodeFacts,
) -> Vec<BucketStorageSummary> {
    summaries_from_visit_and_facts(
        start_routing_bucket,
        end_routing_bucket,
        |consume| entries.iter().for_each(consume),
        facts,
        None,
    )
}

/// Summarize selected owners from the caller's full-image traversal.
pub(super) fn selected_bucket_storage_summaries_from_visit(
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    selected: &BTreeSet<u32>,
    visit: impl FnOnce(&mut dyn FnMut(&LiveBlockEntry)),
) -> Vec<BucketStorageSummary> {
    if selected.is_empty() {
        return bucket_storage_summaries_from_visit(
            shard, start_routing_bucket, end_routing_bucket, visit,
        );
    }

    let mut facts = BucketNodeFacts {
        nodes: Vec::with_capacity(selected.len()),
        dirty_object_counts: Vec::new(),
    };
    for &routing_bucket in selected {
        #[cfg(test)]
        SELECTED_SUMMARY_WORK.with(|work| {
            let (entries, nodes, dirty) = work.get();
            work.set((entries, nodes + 1, dirty + 1));
        });
        if let Some(bucket) = shard.bucket_index.bucket_map.get(&routing_bucket) {
            facts.nodes.push((
                routing_bucket,
                bucket.dirty(),
                bucket.object_index.object_count() as u64,
                bucket.dirty_generation,
            ));
        }
        let count = shard.dirty_objects.bucket_count(routing_bucket);
        if count != 0 {
            facts.dirty_object_counts.push((routing_bucket, count));
        }
    }
    summaries_from_visit_and_facts(
        start_routing_bucket, end_routing_bucket, visit, &facts, Some(selected),
    )
}

#[cfg(test)]
thread_local! {
    // Accumulated entries, node lookups, and dirty-count lookups on the selected path.
    static SELECTED_SUMMARY_WORK: std::cell::Cell<(usize, usize, usize)> =
        const { std::cell::Cell::new((0, 0, 0)) };
}

#[cfg(test)]
pub(super) fn take_selected_summary_work() -> (usize, usize, usize) {
    SELECTED_SUMMARY_WORK.with(|work| work.replace((0, 0, 0)))
}

#[derive(Default)]
enum SummarySlabs {
    #[default]
    Empty,
    One(u64),
    Many(BTreeSet<u64>),
}

impl SummarySlabs {
    fn insert(&mut self, slab: u64) {
        match self {
            Self::Empty => *self = Self::One(slab),
            Self::One(first) if *first == slab => {}
            Self::One(first) => *self = Self::Many(BTreeSet::from([*first, slab])),
            Self::Many(slabs) => {
                slabs.insert(slab);
            }
        }
    }

    fn into_vec(self) -> Vec<u64> {
        match self {
            Self::Empty => Vec::new(),
            Self::One(slab) => vec![slab],
            Self::Many(slabs) => slabs.into_iter().collect(),
        }
    }
}

#[test]
fn summary_inline_slab_preserves_empty_repeated_and_sorted_sets() {
    for values in [&[][..], &[4, 4, 4], &[4, 9, 2, 9, 0, 4]] {
        let mut inline = SummarySlabs::Empty;
        for &value in values {
            inline.insert(value);
        }
        let expected = values.iter().copied().collect::<BTreeSet<_>>();
        assert_eq!(inline.into_vec(), expected.into_iter().collect::<Vec<_>>());
    }
}

fn summaries_from_visit_and_facts(
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    visit: impl FnOnce(&mut dyn FnMut(&LiveBlockEntry)),
    facts: &BucketNodeFacts,
    selected: Option<&BTreeSet<u32>>,
) -> Vec<BucketStorageSummary> {
    let mut buckets = BTreeMap::<u32, (BucketStorageSummary, SummarySlabs)>::new();
    let empty_bucket = |routing_bucket| (
        BucketStorageSummary { routing_bucket, ..BucketStorageSummary::default() },
        SummarySlabs::default(),
    );
    visit(&mut |entry| {
        // The shard's OWN routing range, which is what every other consumer of this fallback
        // uses -- `rebuild_bucket_first_index`, `refresh_pending_bucket_runtime_flags` and the
        // dirty-key loop at the foot of this function all reach for
        // `block_routing_bucket(key, start, end)`. This site reached for `bucket_for_object(key,
        // 0, u32::MAX)` instead, which is the same answer only while the shard spans the whole
        // range. Narrow the range -- `TS_SHARD_END_ROUTING_SLOT=1023` is the setting that cuts
        // resident memory 45% -- and the two place the same block in different buckets: this one
        // in a bucket id above the shard's own end, no other element name in agreement, and so a
        // summary for a bucket `bucket_map` does not hold while the bucket that does hold the
        // block reports no blocks at all. A dump naming that bucket then carries no slabs for it.
        //
        // THE WALK'S OWN FILING FIRST, THE DERIVATION AS THE FALLBACK -- and this site is the one
        // that proves why the order matters.
        //
        // The address used to carry the bucket and this read was
        // `address.routing_bucket().unwrap_or_else(derive)`. Replacing it with the derivation ALONE
        // drops the container's answer rather than moving to it, and for a MANIFEST INSTALL that is
        // the wrong question: the embedded index is the SOURCE shard's `bucket_map`, written under the
        // SOURCE's routing range, so deriving over the reader's range names a bucket the manifest
        // never mentions. The object-count loop below reads `bucket_map` directly, so it kept
        // answering the container's question -- which is how a summary came to read `object_count: 1`
        // beside `block_ref_count: 0` and refuse every cross-range install with
        // `slot_dump_slot_summary_mismatch`. One half of one summary asking a different question from
        // the other half.
        //
        // The fallback is for an entry from a MODEL-MAP walk, where there is no filing to read: the
        // map holds blocks by key and kind and knows nothing about buckets. That is the only shape the
        // derivation is right for here.
        let routing_bucket = entry.filed_bucket().unwrap_or_else(|| {
            block_routing_bucket(&entry.object_key, start_routing_bucket, end_routing_bucket)
        });
        if let Some(selected) = selected {
            if !selected.contains(&routing_bucket) {
                return;
            }
            #[cfg(test)]
            SELECTED_SUMMARY_WORK.with(|work| {
                let (entries, nodes, dirty) = work.get();
                work.set((entries + 1, nodes, dirty));
            });
        }
        let (summary, block_slabs) = buckets.entry(routing_bucket)
            .or_insert_with(|| empty_bucket(routing_bucket));
        summary.block_ref_count = summary.block_ref_count.saturating_add(1);
        summary.physical_bytes = summary.physical_bytes.saturating_add(entry.address.length());
        summary.logical_bytes = summary.logical_bytes.saturating_add(entry.address.length());
        // Record which block slab backs each bucket so bucket-dump manifests carry the
        // live slab set (used by manifest validation and the dump/copy path).
        block_slabs.insert(entry.address.block_slab_id());
        if let Some(stored_slab_id) = entry.address.slab_id() {
            summary.last_compacted_slab = Some(
                summary
                    .last_compacted_slab
                    .map_or(stored_slab_id, |current| current.max(stored_slab_id)),
            );
        }
    });
    for &(routing_bucket, dirty, object_count, dirty_generation) in &facts.nodes {
        // object_count and the base dirty_generation are durable-generation IDENTITY
        // fields (compared by bucket_dump_summary_matches_current_generation to anchor
        // WAL/index reclaim). They must reflect durable bucket content, not the
        // transient `dirty` flag -- so a bucket that was dumped and then had its dirty
        // flag cleared but still owns live blocks keeps its
        // reclaim fingerprint. Populate whenever the bucket is dirty OR already has a
        // live-block summary; behaviour is unchanged for every pre-clear state (a bucket
        // with content is dirty today, so the branch was always taken).
        let has_live_summary = buckets.contains_key(&routing_bucket);
        if !dirty && !has_live_summary {
            continue;
        }
        let (summary, _) = buckets.entry(routing_bucket)
            .or_insert_with(|| empty_bucket(routing_bucket));
        // object_index.object_count() is the bucket's total object count, not its dirty count;
        // assigning it to dirty_object_count double-counted (the dirty_objects loop
        // below is the authoritative per-key dirty tally).
        summary.object_count = object_count;
        summary.dirty_generation = dirty_generation;
    }
    // ONE ITERATION PER DIRTY BUCKET, where this was one per dirty OBJECT.
    //
    // The loop this replaces walked every dirty object key and hashed it to recompute a routing
    // bucket, to add 1 to a per-bucket counter. That is a fold whose group key was known when the
    // object was marked dirty and thrown away; `DirtyObjectIndex` keeps it, so the fold is
    // already done. Same arithmetic -- adding 1 N times and adding N are the same number well
    // below saturation -- over a loop bounded by the bucket count instead of the corpus.
    //
    // This function runs three times in one `apply_storage_lifecycle` and again on each metrics
    // scrape, so the per-key hash was paid four times a round over a set that grows with ingest.
    for &(routing_bucket, dirty_object_count) in &facts.dirty_object_counts {
        DIRTY_SUMMARY_VISITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (summary, _) = buckets.entry(routing_bucket)
            .or_insert_with(|| empty_bucket(routing_bucket));
        summary.dirty_object_count = summary
            .dirty_object_count
            .saturating_add(dirty_object_count);
        summary.dirty_generation = summary.dirty_generation.saturating_add(dirty_object_count);
    }
    buckets.into_values().map(|(mut summary, block_slabs)| {
        summary.block_slab_ids = block_slabs.into_vec();
        summary
    }).collect()
}

const NATIVE_PACKED_BLOCK_INDEX_SIZE: usize = 17;
const NATIVE_PACKED_BUCKET_NODE_SIZE: usize = 24;

pub(super) fn physical_address_word(address: &ElementEntry) -> u64 {
    address.block_slab_id().wrapping_shl(32) | (address.offset() & u32::MAX as u64)
}

pub(super) fn native_packed_block_index_bytes(
    block: &StoragePhysicalBlockIndex,
) -> [u8; NATIVE_PACKED_BLOCK_INDEX_SIZE] {
    let mut bytes = [0u8; NATIVE_PACKED_BLOCK_INDEX_SIZE];
    bytes[0] = block.object_id.unwrap_or_default() as u8;
    bytes[1] = model_report_code(block.model_id.as_str());
    bytes[2..4].copy_from_slice(&(block.block_id.unwrap_or_default() as u16).to_le_bytes());
    bytes[4] = u8::from(block.dirty) | (u8::from(block.log_backed) << 1);
    let page_size = if block.deleted { 0 } else { block.length as u32 };
    bytes[5..9].copy_from_slice(&page_size.to_le_bytes());
    let address = physical_address_word(&ElementEntry::from_parts(block.block_slab_id, block.offset, block.length, block.block_id, block.object_id));
    bytes[9..17].copy_from_slice(&address.to_le_bytes());
    bytes
}

pub(super) fn native_packed_bucket_node_bytes(bucket: &StoragePhysicalBucketNode) -> [u8; NATIVE_PACKED_BUCKET_NODE_SIZE] {
    let mut bytes = [0u8; NATIVE_PACKED_BUCKET_NODE_SIZE];
    let block_in_log = bucket.block_indexes.iter().any(|block| block.log_backed);
    let trivial_block = bucket.block_ref_count <= 1;
    let block_deleted = bucket.block_ref_count == 0;
    let mut flags = 0u32;
    flags |= (bucket.ttl_ms.is_some() as u32) << 1;
    flags |= (bucket.dirty as u32) << 2;
    flags |= (bucket.loading as u32) << 4;
    flags |= (bucket.in_memory as u32) << 5;
    flags |= (bucket.dirty as u32) << 6;
    flags |= (block_deleted as u32) << 7;
    flags |= (block_in_log as u32) << 8;
    flags |= (trivial_block as u32) << 9;
    let flag_bytes = flags.to_le_bytes();
    bytes[0..3].copy_from_slice(&flag_bytes[0..3]);
    bytes[3..7].copy_from_slice(&(bucket.physical_bytes as u32).to_le_bytes());
    // 0 HERE MEANS THE BUCKET NAMES NO BLOCK, and now it means only that. Every declared kind
    // packs as a non-zero code (`model_kind_registry` asserts it), and a kind the registry does
    // not declare refuses rather than landing on this value -- so a reader can tell an empty
    // bucket from one holding a zset, which it could not before.
    let model_code = bucket
        .block_indexes
        .first()
        .map(|block| model_report_code(block.model_id.as_str()))
        .unwrap_or_default();
    bytes[7] = model_code;
    bytes[8..16].copy_from_slice(&bucket.ttl_ms.unwrap_or_default().to_le_bytes());
    let address = bucket
        .block_indexes
        .first()
        .map(|block| block.block_slab_id.wrapping_shl(32) | (block.offset & u32::MAX as u64))
        .unwrap_or_default();
    bytes[16..24].copy_from_slice(&address.to_le_bytes());
    bytes
}

pub(super) fn storage_physical_index_report(
    shard_id: ShardId,
    shard: &ShardState,
    summaries: Vec<BucketStorageSummary>,
) -> StoragePhysicalIndexReport {
    let summary_by_bucket = summaries
        .into_iter()
        .map(|summary| (summary.routing_bucket, summary))
        .collect::<BTreeMap<_, _>>();
    let mut buckets = summary_by_bucket
        .iter()
        .map(|(routing_bucket, summary)| {
            (
                *routing_bucket,
                StoragePhysicalBucketNode {
                    routing_bucket: *routing_bucket,
                    layout: "empty".to_string(),
                    // THE BUCKET'S OWN FLAG, not `dirty_object_count > 0`. This report field is a
                    // dirty-BUCKET flag, and it was deriving one from a count of objects. The node
                    // records it directly -- see `dirty_bucket_nodes` for why the two are
                    // independent records of the same fact rather than one read off the other.
                    dirty: shard
                        .bucket_index
                        .bucket_map
                        .get(routing_bucket)
                        .map(|bucket| bucket.dirty())
                        .unwrap_or(false),
                    meta_loaded: true,
                    loading: false,
                    in_memory: summary.block_ref_count > 0,
                    ttl_ms: None,
                    object_count: summary.object_count,
                    block_ref_count: summary.block_ref_count,
                    logical_bytes: summary.logical_bytes,
                    physical_bytes: summary.physical_bytes,
                    dirty_generation: summary.dirty_generation,
                    last_dump_sequence: summary.last_dump_sequence,
                    native_packed_bucket_node_len: NATIVE_PACKED_BUCKET_NODE_SIZE,
                    native_packed_bucket_node_hex: String::new(),
                    block_indexes: Vec::new(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();

    // WHAT "MISSING" MEANS NOW. It used to count blocks whose ADDRESS carried no routing bucket --
    // a block rebuilt from a source that did not stamp one. An address carries none by construction
    // today, so counting that would count every block. What is still answerable, and is the same
    // question the count was asked for, is a block the INDEX cannot say the filing of: an entry from
    // a model-map walk, where there is no filing to report.
    let mut missing_routing_bucket_count = 0usize;
    for entry in collect_live_block_entries(shard) {
        if entry.filed_bucket().is_none() {
            missing_routing_bucket_count = missing_routing_bucket_count.saturating_add(1);
        }
        let routing_bucket = entry
            .filed_bucket()
            .unwrap_or_else(|| bucket_for_object(&entry.object_key, 0, u32::MAX));
        let bucket = buckets
            .entry(routing_bucket)
            .or_insert(StoragePhysicalBucketNode {
                routing_bucket,
                layout: "empty".to_string(),
                meta_loaded: true,
                in_memory: true,
                native_packed_bucket_node_len: NATIVE_PACKED_BUCKET_NODE_SIZE,
                ..StoragePhysicalBucketNode::default()
            });
        let mut block_index = StoragePhysicalBlockIndex {
            object_key: entry.object_key.clone().to_string(),
            model_id: entry.kind.clone().to_string(),
            element_name: entry.element_name.clone().map(|value| value.to_string()),
            routing_bucket,
            block_slab_id: entry.address.block_slab_id(),
            offset: entry.address.offset(),
            length: entry.address.length(),
            block_id: entry.address.block_id(),
            object_id: Some(expected_live_block_object_id(shard_id, &entry)),
            stored_slab_id: entry.address.slab_id(),
            // The index does not hold a digest; a caller wanting one reads the block.
            checksum: None,
            dirty: entry.dirty,
            deleted: entry.deleted,
            log_backed: entry.log_backed,
            native_packed_block_index_len: NATIVE_PACKED_BLOCK_INDEX_SIZE,
            native_packed_block_index_hex: String::new(),
        };
        block_index.native_packed_block_index_hex =
            hex::encode(native_packed_block_index_bytes(&block_index));
        bucket.block_indexes.push(block_index);
    }
    let identities = shard.bucket_index.block_identities();
    for (routing_bucket, runtime_bucket) in &shard.bucket_index.bucket_map {
        let bucket = buckets
            .entry(*routing_bucket)
            .or_insert(StoragePhysicalBucketNode {
                routing_bucket: *routing_bucket,
                native_packed_bucket_node_len: NATIVE_PACKED_BUCKET_NODE_SIZE,
                ..StoragePhysicalBucketNode::default()
            });
        bucket.layout = bucket_layout_name(runtime_bucket.layout).to_string();
        bucket.dirty = runtime_bucket.dirty();
        bucket.meta_loaded = runtime_bucket.meta_loaded();
        bucket.loading = runtime_bucket.loading();
        bucket.in_memory = runtime_bucket.in_memory();
        bucket.ttl_ms = runtime_bucket.ttl_ms.ms();
        bucket.object_count = runtime_bucket.object_index.object_count() as u64;
        bucket.block_ref_count = runtime_bucket.block_index.len() as u64;
        bucket.dirty_generation = runtime_bucket.dirty_generation;
        // `last_dump_sequence` IS NOT OVERWRITTEN FROM THE NODE HERE, and that is the whole of
        // this report's change. The value the row already carries came from the summary above,
        // which `merge_last_dump_sequence` fills from the NEWEST dump manifest -- so the report
        // now answers "is this bucket covered by the newest dump, and at what index-log
        // sequence", the one figure a decision in this engine actually reads (as the dump
        // ordering's tiebreaker). The node's own figure was a different number under the same
        // name, `max(manifest.wal_sequence)` over every manifest that ever named the bucket, and
        // nothing read it except this line and the bucket-store runtime report.
        //
        // WHAT IS LOST, stated rather than glossed: a bucket named by an older manifest and not
        // by the newest one reported the older manifest's WAL sequence and now reports 0. That
        // figure is not reconstructible from the newest manifest alone, and it was not readable
        // by anything that decided anything.
        for (handle, block) in runtime_bucket.block_index.iter() {
            // THE ROW NAMES AN OBJECT, so a block whose neighbours do not name one cannot produce a
            // row. The one such block is a tombstone whose removal named no element.
            let Some(beside) = identities.identity_of(runtime_bucket, *handle, block) else {
                continue;
            };
            let already_present = bucket.block_indexes.iter().any(|existing| {
                existing.object_key.as_str() == beside.object_key.as_ref()
                    && existing.model_id.as_str() == block.model_id().as_str()
                    // THE ELEMENT NAME TERM IS DROPPED AS A TAUTOLOGY. It compared
                    // `existing.element_name` against `block.element_name`; the report row's element name
                    // is filled from an index entry and an index entry has no element name, so
                    // both sides were `None` for every row and the term decided nothing. What
                    // identifies a row here is (key, kind, slab, offset) and that has not moved.
                    && existing.block_slab_id == block.address.block_slab_id()
                    && existing.offset == block.address.offset()
            });
            if already_present {
                continue;
            }
            let mut block_index = StoragePhysicalBlockIndex {
                object_key: beside.object_key.to_string(),
                model_id: block.model_id().clone().to_string(),
                // `None`, AND THE REPORT'S SLOT IS KEPT. `StoragePhysicalBlockIndex::element_name` is
                // a PUBLIC field of a serialized report, so retiring it is a schema change and not
                // part of a width step; it is filled from an index entry, and an index entry names
                // a block rather than an element, so the value it carried was already `None` for
                // every row this arm produced.
                element_name: None,
                routing_bucket: *routing_bucket,
                block_slab_id: block.address.block_slab_id(),
                offset: block.address.offset(),
                length: block.address.length(),
                block_id: block.address.block_id(),
                object_id: Some(block.object_id(shard_id, beside.object_key)),
                stored_slab_id: block.address.slab_id(),
                checksum: None,
                dirty: block.dirty(),
                deleted: block.deleted(),
                log_backed: block.log_backed(),
                native_packed_block_index_len: NATIVE_PACKED_BLOCK_INDEX_SIZE,
                native_packed_block_index_hex: String::new(),
            };
            block_index.native_packed_block_index_hex =
                hex::encode(native_packed_block_index_bytes(&block_index));
            bucket.block_indexes.push(block_index);
        }
    }
    for bucket in buckets.values_mut() {
        bucket.block_indexes.sort_by(|left, right| {
            left.object_key
                .cmp(&right.object_key)
                .then(left.model_id.cmp(&right.model_id))
                .then(left.element_name.cmp(&right.element_name))
                .then(left.block_slab_id.cmp(&right.block_slab_id))
                .then(left.offset.cmp(&right.offset))
        });
        if !shard.bucket_index.bucket_map.contains_key(&bucket.routing_bucket) {
            let object_count = bucket
                .block_indexes
                .iter()
                .filter_map(|block| block.object_id)
                .collect::<BTreeSet<_>>()
                .len();
            bucket.layout =
                bucket_layout_name(classify_bucket_layout(object_count, bucket.block_indexes.len()))
                    .to_string();
        }
        bucket.native_packed_bucket_node_len = NATIVE_PACKED_BUCKET_NODE_SIZE;
        bucket.native_packed_bucket_node_hex = hex::encode(native_packed_bucket_node_bytes(bucket));
    }
    let block_index_count = buckets
        .values()
        .map(|bucket| bucket.block_indexes.len())
        .sum::<usize>();
    let block_indexes = buckets
        .values()
        .flat_map(|bucket| bucket.block_indexes.iter())
        .collect::<Vec<_>>();
    let missing_object_id_count = block_indexes
        .iter()
        .filter(|block| block.object_id.is_none())
        .count();
    let missing_block_id_count = block_indexes
        .iter()
        .filter(|block| block.block_id.is_none())
        .count();
    let missing_checksum_count = block_indexes
        .iter()
        .filter(|block| block.checksum.is_none())
        .count();
    StoragePhysicalIndexReport {
        shard_id,
        bucket_first: true,
        bucket_index_authority: !shard.bucket_index.bucket_map.is_empty(),
        secondary_views_reconciled_from_bucket_index: !shard.bucket_index.bucket_map.is_empty(),
        bucket_count: buckets.len(),
        block_index_count,
        dirty_bucket_count: buckets.values().filter(|bucket| bucket.dirty).count(),
        missing_object_id_count,
        missing_routing_bucket_count,
        missing_block_id_count,
        missing_checksum_count,
        native_packed_block_index_size: NATIVE_PACKED_BLOCK_INDEX_SIZE,
        native_packed_bucket_node_size: NATIVE_PACKED_BUCKET_NODE_SIZE,
        native_packed_layout_compatible: true,
        bucket_nodes: buckets.into_values().collect(),
    }
}

pub(super) fn object_manager_runtime_report(
    shard_id: ShardId,
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> ObjectManagerRuntimeReport {
    object_manager_runtime_report_from_entries(
        shard_id,
        shard,
        &collect_live_block_entries(shard),
        start_routing_bucket,
        end_routing_bucket,
    )
}

/// The same report, from live-block entries the caller ALREADY has.
///
/// This walked the shard TWICE: once for the ownership report below, and once more at the very end
/// purely to COUNT entries of eight timestamped kinds. Callers that already hold the live-block
/// entries use this form to avoid repeating that walk.
pub(super) fn object_manager_runtime_report_from_entries(
    shard_id: ShardId,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> ObjectManagerRuntimeReport {
    let ownership = bucket_object_block_ownership_report_from_entries(
        shard_id,
        shard,
        entries,
        start_routing_bucket,
        end_routing_bucket,
    );
    let object_runtime = object_manager::runtime_report(shard);
    let mut report = ObjectManagerRuntimeReport {
        shard_id,
        routing_bucket_count: shard.bucket_index.bucket_map.len() as u64,
        object_count: object_runtime.live_object_count as u64,
        block_ref_count: object_runtime.live_block_ref_count as u64,
        hot_object_count: object_runtime.hot_object_count as u64,
        cold_object_count: object_runtime.cold_object_count as u64,
        mixed_residency_object_count: object_runtime.mixed_residency_object_count as u64,
        delete_marker_object_count: object_runtime.deleted_object_count as u64,
        dirty_object_count: object_runtime.dirty_object_count as u64,
        loading_object_count: object_runtime.loading_object_count as u64,
        ttl_object_count: object_runtime.ttl_object_count as u64,
        object_block_transition_count: object_runtime.object_block_transition_count as u64,
        dirty_bucket_count: shard
            .bucket_index
            .bucket_map
            .values()
            .filter(|bucket| bucket.dirty())
            .count() as u64,
        max_dirty_generation: shard
            .bucket_index
            .bucket_map
            .values()
            .map(|bucket| bucket.dirty_generation)
            .max()
            .unwrap_or_default(),
        missing_owner_block_ref_count: ownership.missing_owner_block_ref_count,
        owner_mismatch_block_ref_count: ownership.owner_mismatch_block_ref_count,
        evidence: vec![
            "runtime owns block refs in the first-class slot index".to_string(),
            "runtime tracks dirty generations and dirty routing slots in SlotNode".to_string(),
            "runtime validates owner refs before reporting ready".to_string(),
            "runtime tracks hot/cold/tombstone object state and object-block ownership transitions"
                .to_string(),
        ],
        ..ObjectManagerRuntimeReport::default()
    };

    for bucket in shard.bucket_index.bucket_map.values() {
        if let Some(state) = report
            .layout_states
            .iter_mut()
            .find(|state| state.state == bucket_layout_name(bucket.layout))
        {
            state.object_count = state
                .object_count
                .saturating_add(bucket.object_index.object_count() as u64);
        } else {
            report.layout_states.push(BucketLayoutStateCount {
                state: bucket_layout_name(bucket.layout).to_string(),
                object_count: bucket.object_index.object_count() as u64,
            });
        }
        if bucket.meta_loaded() {
            report.meta_object_count = report.meta_object_count.saturating_add(1);
        }
        match bucket.layout {
            BucketLayoutState::Empty => {}
            BucketLayoutState::SingleObject | BucketLayoutState::SingleBlockObject => {
                report.object_block_count = report.object_block_count.saturating_add(1);
            }
            BucketLayoutState::MultiBlockObject => {
                report.multi_block_object_count = report.multi_block_object_count.saturating_add(1);
            }
            BucketLayoutState::MultiObject => {}
        }
    }

    if !ownership.first_class_index_present {
        report
            .blockers
            .push("first-class slot_objects runtime index is empty".to_string());
    }
    if ownership.missing_owner_block_ref_count > 0 {
        report
            .blockers
            .push("block refs are missing object/routing-slot ownership metadata".to_string());
    }
    if ownership.owner_mismatch_block_ref_count > 0 {
        report
            .blockers
            .push("block refs disagree with expected object owners".to_string());
    }
    // Count live timestamped-kv blocks (feature/sequence and the context
    // timeline families). collect_live_block_entries already dedupes packed series
    // blocks via unique_timestamped_kv_block_addresses, so this is the packed block
    // count. Previously this field was left at its default (0).
    const TIMESTAMPED_KINDS: [&str; 8] = [
        "feature",
        "sequence",
        "context_event",
        "context_index",
        "context_audit",
        "context_child",
        "context_summary",
        "context_compression",
    ];
    report.packed_timestamped_block_count = entries
        .iter()
        .filter(|entry| TIMESTAMPED_KINDS.contains(&entry.kind.as_str()))
        .count() as u64;
    report.runtime_ready = report.blockers.is_empty();
    report
}

pub(super) fn bucket_object_block_ownership_report(
    shard_id: ShardId,
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> BucketObjectBlockOwnershipReport {
    bucket_object_block_ownership_report_from_entries(
        shard_id,
        shard,
        &collect_live_block_entries(shard),
        start_routing_bucket,
        end_routing_bucket,
    )
}

/// The same report, from live-block entries the caller ALREADY has.
pub(super) fn bucket_object_block_ownership_report_from_entries(
    shard_id: ShardId,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> BucketObjectBlockOwnershipReport {
    let mut report = BucketObjectBlockOwnershipReport {
        shard_id,
        first_class_index_present: !shard.bucket_index.bucket_map.is_empty(),
        derived_from_model_maps: shard.bucket_index.bucket_map.is_empty(),
        ..BucketObjectBlockOwnershipReport::default()
    };
    report.block_ref_count = entries.len();
    for entry in entries {
        // THE FILING FIRST HERE TOO, for the reason `bucket_storage_summaries` above spells out: this
        // report is one of the two derivations a manifest install compares, and the other is built
        // from the restored image's own `bucket_map`. Two derivations of one quantity have to ask the
        // same question, or a consistent dump refuses to install.
        let routing_bucket = entry.filed_bucket().unwrap_or_else(|| {
            block_routing_bucket(&entry.object_key, start_routing_bucket, end_routing_bucket)
        });
        // THE SAME OUT-OF-RANGE FILTER, AND THE SAME REASON IT IS GONE. This report skipped a block
        // whose explicit bucket fell outside the range; a derived bucket cannot.
        //
        // It read `if routing_bucket < start || routing_bucket > end { continue; }` and its only
        // possible input was an EXPLICIT bucket carried on the address -- a block whose stored bucket
        // fell outside the range the shard was loaded on. There are no explicit buckets: the line
        // above DERIVES the bucket as `start + FNV-1a-64(key) % (end - start + 1)`, which is inside
        // `start..=end` by construction (and `start` itself for a degenerate range).
        // `a_derived_bucket_is_always_inside_the_range_it_was_derived_on` drives that over many keys
        // and several ranges rather than leaving it as arithmetic in a comment.
        //
        // What this removes is not a check but a HAZARD: mx#1974 measured this filter dropping a
        // block from the index entirely when an explicit bucket sat outside the range, and bounded it
        // by showing the engine does not produce that state. It now cannot be produced at all.
        let expected_object_id = stable_block_object_id(
            shard_id,
            entry.kind.as_str(),
            &entry.object_key,
        );
        let Some(bucket) = shard.bucket_index.bucket_map.get(&routing_bucket) else {
            report.missing_owner_block_ref_count =
                report.missing_owner_block_ref_count.saturating_add(1);
            continue;
        };
        if !bucket.object_index.contains(&expected_object_id) {
            report.owner_mismatch_block_ref_count =
                report.owner_mismatch_block_ref_count.saturating_add(1);
        }
    }
    report
}

pub(super) struct BucketDumpSequenceAnnotation {
    dumped_buckets: BTreeSet<u32>,
    sequence: u64,
}

impl BucketDumpSequenceAnnotation {
    pub(super) fn capture(manifest: &BucketDumpManifest) -> Self {
        Self {
            dumped_buckets: manifest.bucket_ids.iter().copied().collect(),
            sequence: manifest.index_log_sequence,
        }
    }

    pub(super) fn apply(self, mut summaries: Vec<BucketStorageSummary>) -> Vec<BucketStorageSummary> {
        for summary in &mut summaries {
            if self.dumped_buckets.contains(&summary.routing_bucket) {
                summary.last_dump_sequence = self.sequence;
            }
        }
        summaries
    }
}

pub(super) fn merge_last_dump_sequence(
    summaries: Vec<BucketStorageSummary>,
    manifest: &BucketDumpManifest,
) -> Vec<BucketStorageSummary> {
    BucketDumpSequenceAnnotation::capture(manifest).apply(summaries)
}

pub(super) fn bucket_dump_manifest_comparable_summaries(
    shard: &ShardState,
    selected_buckets: &BTreeSet<u32>,
) -> Vec<BucketStorageSummary> {
    comparable_bucket_dump_summaries(
        bucket_storage_summaries(shard, 0, u32::MAX)
            .into_iter()
            .filter(|summary| {
                selected_buckets.is_empty() || selected_buckets.contains(&summary.routing_bucket)
            })
            .collect(),
    )
}

#[cfg(test)]
#[path = "streamed_bucket_summary_tests.rs"]
mod streamed_bucket_summary_tests;

pub(super) fn comparable_bucket_dump_summaries(
    mut summaries: Vec<BucketStorageSummary>,
) -> Vec<BucketStorageSummary> {
    for summary in &mut summaries {
        summary.dirty_object_count = 0;
        summary.dirty_generation = 0;
        summary.last_dump_sequence = 0;
        summary.block_slab_ids.sort_unstable();
        summary.block_slab_ids.dedup();
    }
    summaries.retain(|summary| {
        summary.object_count > 0
            || summary.block_ref_count > 0
            || summary.logical_bytes > 0
            || summary.physical_bytes > 0
    });
    summaries.sort_by_key(|summary| summary.routing_bucket);
    summaries
}

pub(super) fn bucket_dump_summary_matches_current_generation(
    manifest_summary: &BucketStorageSummary,
    current_summary: &BucketStorageSummary,
    manifest_bucket_fingerprints: &BTreeMap<u32, BucketFingerprintDigest>,
    current_bucket_fingerprints: &BTreeMap<u32, BucketFingerprintDigest>,
) -> bool {
    let mut manifest_slabs = manifest_summary.block_slab_ids.clone();
    manifest_slabs.sort_unstable();
    manifest_slabs.dedup();
    let mut current_slabs = current_summary.block_slab_ids.clone();
    current_slabs.sort_unstable();
    current_slabs.dedup();
    manifest_summary.routing_bucket == current_summary.routing_bucket
        && manifest_summary.dirty_generation == current_summary.dirty_generation
        && manifest_summary.object_count == current_summary.object_count
        && manifest_summary.block_ref_count == current_summary.block_ref_count
        && manifest_summary.logical_bytes == current_summary.logical_bytes
        && manifest_summary.physical_bytes == current_summary.physical_bytes
        && manifest_slabs == current_slabs
        && manifest_bucket_fingerprints.get(&manifest_summary.routing_bucket)
            == current_bucket_fingerprints.get(&current_summary.routing_bucket)
}

/// THE SHARD IS A PARAMETER, NOT A QUESTION PUT TO THE STATE, and the reclaim plan is why.
///
/// Each line below carries a derived object id, so this needs a shard. An earlier version asked the
/// STATE for it and returned an empty map when it had none, reasoning that an empty map is honest
/// where a guessed zero is not. Both halves of that were right and the conclusion was still wrong:
/// `storage_wal_reclaim_plan` calls this on a state produced by `decode_index_bytes` from a dump
/// manifest, and a decoded state has never passed through `install_shard_state`, which is the only
/// place `set_shard_id` is called. So every manifest fingerprinted as EMPTY, matched nothing, and the
/// durable frontier never advanced -- measured as `left: 0, right: 3` in
/// `part4::the_reclaim_plan_pairs_each_manifest_with_its_own_fingerprints`.
///
/// The caller knows the shard in both cases: it is planning for one. So it says so.
///
/// AND THE CONTENT IS ALLOWED TO MOVE, which is the question worth asking before deriving anything
/// into a fingerprint. A fingerprint is a comparison key, so it would belong on the version stamp's
/// side of the line IF it were ever compared against a STORED one. It is not: both sides are
/// recomputed by this binary -- the live shard here, the manifest's decoded state there -- so a
/// change in what the terms produce moves both sides together and compares equal. Nothing reads a
/// fingerprint off disk.
///
/// WHAT IS COMPARED IS A DIGEST OF EACH BUCKET'S LINES, NOT THE LINES. The plan compares a bucket's
/// fingerprints in the live shard against the same bucket's in every dump manifest it considers,
/// and that comparison is the only thing a fingerprint is for. Holding the lines made every plan
/// call allocate one string per live block per side, and made it impossible to keep a manifest's
/// fingerprints between calls: a retained manifest is decoded from its whole index image to
/// produce them, so the plan paid that decode again for every manifest on every call.
pub(super) fn bucket_generation_digests_by_bucket(
    shard_id: ShardId,
    shard: &ShardState,
) -> BTreeMap<u32, BucketFingerprintDigest> {
    bucket_generation_digests_from_entries(shard_id, &collect_live_block_entries(shard))
}

/// The digests of a block set the caller has already listed. `entries` is the shard's own
/// `collect_live_block_entries` (or a decoded dump state's), read once for every consumer.
pub(super) fn bucket_generation_digests_from_entries(
    shard_id: ShardId,
    entries: &[LiveBlockEntry],
) -> BTreeMap<u32, BucketFingerprintDigest> {
    let mut builder = BucketDigestBuilder::default();
    for entry in entries {
        builder.observe(shard_id, entry);
    }
    builder.finish()
}

#[derive(Default)]
pub(super) struct BucketDigestBuilder {
    lines: BTreeMap<u32, Vec<(u64, u64)>>,
}

impl BucketDigestBuilder {
    pub(super) fn observe(&mut self, shard_id: ShardId, entry: &LiveBlockEntry) {
        let routing_bucket = entry
            .filed_bucket()
            .unwrap_or_else(|| bucket_for_object(&entry.object_key, 0, u32::MAX));
        self.lines
            .entry(routing_bucket)
            .or_default()
            .push(fingerprint_fields_hash(shard_id, entry, routing_bucket));
    }

    pub(super) fn finish(self) -> BTreeMap<u32, BucketFingerprintDigest> {
        self.lines
            .into_iter()
            .map(|(routing_bucket, mut hashes)| {
                // Repeated entries do not change the bucket's fingerprint set.
                hashes.sort_unstable();
                hashes.dedup();
                (routing_bucket, BucketFingerprintDigest::of_sorted(&hashes))
            })
            .collect()
    }
}

pub(super) fn bucket_generation_digests_for_coverage(
    shard_id: ShardId,
    shard: &ShardState,
    buckets: &[u32],
) -> BTreeMap<u32, BucketFingerprintDigest> {
    let wanted = buckets.iter().copied().collect::<BTreeSet<_>>();
    let mut builder = BucketDigestBuilder::default();
    visit_live_block_entries(shard, |entry| {
        let bucket = entry.filed_bucket()
            .unwrap_or_else(|| bucket_for_object(&entry.object_key, 0, u32::MAX));
        if wanted.contains(&bucket) {
            builder.observe(shard_id, &entry);
        }
    });
    builder.finish()
}

/// The 128-bit digest of one bucket's fingerprint set. Two buckets compare equal exactly when their
/// sets of fields do, up to a collision in 128 bits of a hash over data nobody chooses against
/// it: both sides are produced by this binary a moment apart, and an unequal pair is the safe
/// direction for the reclaim plan (it declines to treat the manifest as covering the bucket).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BucketFingerprintDigest(u64, u64);

impl BucketFingerprintDigest {
    fn of_sorted(sorted_unique: &[(u64, u64)]) -> Self {
        use std::hash::Hasher;
        let mut low = std::collections::hash_map::DefaultHasher::new();
        let mut high = std::collections::hash_map::DefaultHasher::new();
        low.write_u8(0x31);
        high.write_u8(0xc7);
        low.write_usize(sorted_unique.len());
        high.write_usize(sorted_unique.len());
        for (first, second) in sorted_unique {
            low.write_u64(*first);
            low.write_u64(*second);
            high.write_u64(*second);
            high.write_u64(*first);
        }
        Self(low.finish(), high.finish())
    }
}

fn fingerprint_fields_hash(
    shard_id: ShardId,
    entry: &LiveBlockEntry,
    routing_bucket: u32,
) -> (u64, u64) {
    use std::hash::{Hash, Hasher};
    // The derived object ID depends only on shard, kind and key, already included here.
    // Keep the old empty/absent aliases and omit transient dirty/deleted/residency flags.
    let fields = (
        shard_id,
        entry.kind.as_str(),
        entry.object_key.as_ref(),
        entry.element_name.as_deref().unwrap_or_default(),
        entry.address.block_slab_id(),
        entry.address.offset(),
        entry.address.length(),
        entry.address.block_id().unwrap_or_default(),
        routing_bucket,
        entry.address.generation().unwrap_or_default(),
    );
    let mut low = std::collections::hash_map::DefaultHasher::new();
    let mut high = std::collections::hash_map::DefaultHasher::new();
    low.write_u8(0x5a);
    high.write_u8(0xa5);
    fields.hash(&mut low);
    fields.hash(&mut high);
    (low.finish(), high.finish())
}

#[cfg(test)]
fn fingerprint_line_hash(line: &str) -> (u64, u64) {
    use std::hash::Hasher;
    let mut low = std::collections::hash_map::DefaultHasher::new();
    let mut high = std::collections::hash_map::DefaultHasher::new();
    low.write_u8(0x5a);
    high.write_u8(0xa5);
    low.write(line.as_bytes());
    high.write(line.as_bytes());
    (low.finish(), high.finish())
}

/// Textual oracle for the fields the maintenance comparison includes.
#[cfg(test)]
fn write_bucket_fingerprint_line(
    out: &mut String,
    shard_id: ShardId,
    entry: &LiveBlockEntry,
    routing_bucket: u32,
) {
    use std::fmt::Write as _;
    // Derived from the entry's own terms; the element name is borrowed, not moved.
    let object_id = expected_live_block_object_id(shard_id, entry);
    let _ = write!(
        out,
        "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
        entry.kind,
        entry.object_key,
        entry.element_name.as_deref().unwrap_or_default(),
        entry.address.block_slab_id(),
        entry.address.offset(),
        entry.address.length(),
        entry.address.block_id().unwrap_or_default(),
        object_id,
        routing_bucket,
        entry.address.generation().unwrap_or_default(),
        String::new()
    );
}

#[cfg(test)]
#[path = "fingerprint_fields_tests.rs"]
mod fingerprint_fields_tests;

/// The lines themselves, as the plan compared them before it compared digests. Kept for the test
/// that holds the digest to the same answer, pair by pair.
#[cfg(test)]
pub(super) fn bucket_generation_fingerprints_by_bucket(
    shard_id: ShardId,
    shard: &ShardState,
) -> BTreeMap<u32, BTreeSet<String>> {
    let mut by_bucket = BTreeMap::<u32, BTreeSet<String>>::new();
    for entry in collect_live_block_entries(shard) {
        let routing_bucket = entry
            .filed_bucket()
            .unwrap_or_else(|| bucket_for_object(&entry.object_key, 0, u32::MAX));
        let mut line = String::new();
        write_bucket_fingerprint_line(&mut line, shard_id, &entry, routing_bucket);
        by_bucket.entry(routing_bucket).or_default().insert(line);
    }
    by_bucket
}

pub(super) fn collect_live_block_addresses(shard: &ShardState) -> Vec<ElementEntry> {
    collect_live_block_entries(shard)
        .into_iter()
        .map(|entry| entry.address)
        .collect()
}

/// GENERIC OVER THE SERIES AND NOT OVER ITS CONTAINER. The body asks for addresses and nothing
/// else, so that is all the bound asks for -- see `engine::timestamped_series` for why the trait
/// is kept to what the callers touch.
pub(super) fn unique_timestamped_kv_block_addresses(
    series: &impl super::timestamped_series::TimestampedSeries,
) -> Vec<ElementEntry> {
    // ONE COLLECTION, NOT TWO, AND NO TOTAL ORDER REQUIRED.
    //
    // This built a `HashSet` to dedup and then a `Vec` to sort -- two allocations per series,
    // measured as the whole of the features arm's cost: 2.01 allocations per walked entry against
    // 0.01 for the arms with nothing nested (`which_arm_the_last_allocation_per_entry_belongs_to`).
    //
    // I FIRST RECORDED THIS AS NEEDING AN `Ord` ON `ElementEntry` AND THAT WAS WRONG. The worry was
    // real: sorting by the three keys below leaves entries that differ in `block_id` comparing
    // Equal, so `dedup()` -- which drops only CONSECUTIVE duplicates -- can be handed `A, B, A` and
    // keep the second `A`. A hand-written total order risks missing a field, and a missed field
    // makes two distinct entries compare Equal, so dedup drops one: data loss on a walk that feeds
    // rebuilds.
    //
    // But neither is necessary. Two FULLY equal entries necessarily agree on the three sort keys,
    // so after sorting they are in the same contiguous group -- and deduping by the derived
    // `PartialEq` WITHIN each group is exactly what the `HashSet` did. The comparison stays the
    // derived one, so no field can be missed by construction.
    //
    // The scan is quadratic inside a group and linear overall, because a group is the set of
    // entries sharing slab, offset AND length: in practice one, and never large enough to matter
    // beside the sort it rides on.
    let mut addresses = series.addresses().cloned().collect::<Vec<_>>();
    addresses.sort_by(|left, right| {
        left.block_slab_id()
            .cmp(&right.block_slab_id())
            .then(left.offset().cmp(&right.offset()))
            .then(left.length().cmp(&right.length()))
    });
    let same_block = |left: &ElementEntry, right: &ElementEntry| {
        left.block_slab_id() == right.block_slab_id()
            && left.offset() == right.offset()
            && left.length() == right.length()
    };
    let mut write = 0usize;
    let mut group_start = 0usize;
    for read in 0..addresses.len() {
        // Cloning is free here and that is why this shape is available: `ElementEntry` is all
        // inline fields -- an address word, a length, a block id and flag bits -- with nothing on
        // the heap, so a copy costs no allocation.
        let candidate = addresses[read].clone();
        if write > group_start && !same_block(&addresses[write - 1], &candidate) {
            group_start = write;
        }
        if addresses[group_start..write]
            .iter()
            .any(|kept| *kept == candidate)
        {
            continue;
        }
        addresses[write] = candidate;
        write += 1;
    }
    addresses.truncate(write);
    addresses
}

pub(super) fn timestamped_kv_series<'a>(
    shard: &'a ShardState,
) -> Vec<(&'static str, &'a str, std::borrow::Cow<'a, BTreeMap<u64, ElementEntry>>)> {
    use std::borrow::Cow;
    let mut series = Vec::new();
    for (key, timeline) in shard.features() {
        // MATERIALISED, because this report is written against the stored B-tree shape and the
        // map holds the array. One allocation per series on a reporting path, not a serving one.
        series.push(("feature", &key[..], Cow::Owned(timeline.to_btree())));
    }
    // Since the event rekey, context_events is keyed by EVENT ID; the timestamps live in
    // context_event_timeline (timeline key -> event id). The validator compares index keys
    // against the timestamps packed in blocks, so it must see the TIMELINE view -- handing it
    // the id-keyed map made every context event look like a missing indexed timestamp.
    for (key, ids_by_time) in &shard.context_event_timeline {
        let Some(by_id) = shard.context_events().get(key) else {
            continue;
        };
        let timeline: BTreeMap<u64, ElementEntry> = ids_by_time
            .iter()
            .filter_map(|(timeline_key, event_id)| {
                by_id
                    .get(*event_id)
                    .map(|address| (*timeline_key, address.clone()))
            })
            .collect();
        series.push(("context_event", &**key, Cow::Owned(timeline)));
    }
    for (key, timeline) in shard.context_indexes() {
        // MATERIALISED, for the reason given over `features` above: this report is written against
        // the stored B-tree shape and the map holds the array. One allocation per series on a
        // reporting path, not a serving one.
        series.push(("context_index", &key[..], Cow::Owned(timeline.to_btree())));
    }
    for (key, timeline) in shard.context_audits() {
        // Materialised, as for `features` above: the report's type is the stored B-tree and
        // this map holds the array. A reporting path, not a serving one.
        series.push(("context_audit", &key[..], Cow::Owned(timeline.to_btree())));
    }
    for (key, timeline) in shard.context_children() {
        // Materialised, as for `features` above: the report's type is the stored B-tree and
        // this map holds the array. A reporting path, not a serving one.
        series.push(("context_child", &key[..], Cow::Owned(timeline.to_btree())));
    }
    for (key, timeline) in shard.context_summaries() {
        // Materialised, as for `features` above: the report's type is the stored B-tree and
        // this map holds the array. A reporting path, not a serving one.
        series.push(("context_summary", &key[..], Cow::Owned(timeline.to_btree())));
    }
    for (key, timeline) in shard.context_compressions() {
        // Materialised, as for `features` above: the report's type is the stored B-tree and
        // this map holds the array. A reporting path, not a serving one.
        series.push(("context_compression", &key[..], Cow::Owned(timeline.to_btree())));
    }
    series
}

pub(super) fn storage_feature_block_layout_report(
    block_store: &BlockStore,
    shard: &ShardState,
    indexed_entries: Option<&[LiveBlockEntry]>,
) -> StorageFeatureBlockLayoutReport {
    let mut report = StorageFeatureBlockLayoutReport::default();
    let mut family_reports = BTreeMap::<String, StorageTimestampedBlockFamilyReport>::new();
    let mut inspected_addresses = HashSet::<ElementEntry>::new();
    for (kind, key, series) in timestamped_kv_series(shard) {
        report.indexed_timestamped_points = report
            .indexed_timestamped_points
            .saturating_add(series.len());
        if kind == "feature" {
            report.indexed_feature_points =
                report.indexed_feature_points.saturating_add(series.len());
        }
        let family = family_reports.entry(kind.to_string()).or_insert_with(|| {
            StorageTimestampedBlockFamilyReport {
                kind: kind.to_string(),
                ..StorageTimestampedBlockFamilyReport::default()
            }
        });
        family.indexed_points = family.indexed_points.saturating_add(series.len());
        let mut timestamps_by_address = HashMap::<ElementEntry, BTreeSet<u64>>::new();
        for (timestamp_ms, address) in series.iter() {
            timestamps_by_address
                .entry(address.clone())
                .or_default()
                .insert(*timestamp_ms);
        }
        report.unique_timestamped_block_refs = report
            .unique_timestamped_block_refs
            .saturating_add(timestamps_by_address.len());
        family.unique_block_refs = family
            .unique_block_refs
            .saturating_add(timestamps_by_address.len());
        if kind == "feature" {
            report.unique_feature_block_refs = report
                .unique_feature_block_refs
                .saturating_add(timestamps_by_address.len());
        }

        for (address, indexed_timestamps) in timestamps_by_address {
            inspected_addresses.insert(address.clone());
            match block_store.read(&address) {
                Ok(bytes) => match decode_feature_block_strict(&bytes) {
                    PackedFeatureBlockDecode::Packed(points) => {
                        report.packed_timestamped_blocks =
                            report.packed_timestamped_blocks.saturating_add(1);
                        family.packed_blocks = family.packed_blocks.saturating_add(1);
                        if kind == "feature" {
                            report.packed_feature_blocks =
                                report.packed_feature_blocks.saturating_add(1);
                        }
                        let mut packed_timestamp_counts = BTreeMap::<u64, usize>::new();
                        for point in &points {
                            let count = packed_timestamp_counts
                                .entry(point.timestamp_ms)
                                .or_default();
                            if *count == 1 {
                                report.duplicate_packed_timestamps.push(
                                    feature_block_timestamp_mismatch(
                                        kind,
                                        key,
                                        point.timestamp_ms,
                                        &address,
                                    ),
                                );
                                family.mismatch_count = family.mismatch_count.saturating_add(1);
                            }
                            *count = (*count).saturating_add(1);
                        }
                        let packed_timestamps = points
                            .into_iter()
                            .map(|point| point.timestamp_ms)
                            .collect::<BTreeSet<_>>();
                        for timestamp_ms in
                            indexed_timestamps.difference(&packed_timestamps).copied()
                        {
                            report.missing_indexed_timestamps.push(
                                feature_block_timestamp_mismatch(kind, key, timestamp_ms, &address),
                            );
                            family.mismatch_count = family.mismatch_count.saturating_add(1);
                        }
                        for timestamp_ms in
                            packed_timestamps.difference(&indexed_timestamps).copied()
                        {
                            report
                                .orphan_packed_timestamps
                                .push(feature_block_timestamp_mismatch(
                                    kind,
                                    key,
                                    timestamp_ms,
                                    &address,
                                ));
                            family.mismatch_count = family.mismatch_count.saturating_add(1);
                        }
                    }
                    PackedFeatureBlockDecode::Corrupt(error) => {
                        report
                            .corrupt_packed_feature_blocks
                            .push(feature_block_error(kind, key, &address, error));
                        family.corrupt_blocks = family.corrupt_blocks.saturating_add(1);
                    }
                    PackedFeatureBlockDecode::Legacy => {
                        report.legacy_timestamped_value_blocks =
                            report.legacy_timestamped_value_blocks.saturating_add(1);
                        family.legacy_value_blocks = family.legacy_value_blocks.saturating_add(1);
                        if kind == "feature" {
                            report.legacy_feature_value_blocks =
                                report.legacy_feature_value_blocks.saturating_add(1);
                        }
                        if indexed_timestamps.len() > 1 {
                            report.corrupt_packed_feature_blocks.push(feature_block_error(
                                kind,
                                key,
                                &address,
                                "legacy timestamped value block shared by multiple timestamps",
                            ));
                            family.corrupt_blocks = family.corrupt_blocks.saturating_add(1);
                        }
                    }
                },
                Err(err) => {
                    report.corrupt_packed_feature_blocks.push(feature_block_error(
                        kind,
                        key,
                        &address,
                        err.to_string(),
                    ));
                    family.corrupt_blocks = family.corrupt_blocks.saturating_add(1);
                }
            }
        }
    }
    let fallback;
    let indexed_entries = match indexed_entries {
        Some(entries) => entries,
        None => {
            fallback = collect_bucket_index_live_block_entries(shard);
            &fallback
        }
    };
    for entry in indexed_entries {
        if entry.deleted || inspected_addresses.contains(&entry.address) {
            continue;
        }
        if !matches!(
            entry.kind.as_str(),
            "feature"
                | "sequence"
                | "context_event"
                | "context_index"
                | "context_audit"
                | "context_child"
                | "context_summary"
                | "context_compression"
        ) {
            continue;
        }
        let family = family_reports.entry(entry.kind.clone().to_string()).or_insert_with(|| {
            StorageTimestampedBlockFamilyReport {
                kind: entry.kind.clone().to_string(),
                ..StorageTimestampedBlockFamilyReport::default()
            }
        });
        report.unique_timestamped_block_refs = report.unique_timestamped_block_refs.saturating_add(1);
        family.unique_block_refs = family.unique_block_refs.saturating_add(1);
        if entry.kind.as_str() == "feature" {
            report.unique_feature_block_refs = report.unique_feature_block_refs.saturating_add(1);
        }
        match block_store.read(&entry.address) {
            Ok(bytes) => match decode_feature_block_strict(&bytes) {
                PackedFeatureBlockDecode::Packed(points) => {
                    report.packed_timestamped_blocks =
                        report.packed_timestamped_blocks.saturating_add(1);
                    family.packed_blocks = family.packed_blocks.saturating_add(1);
                    if entry.kind.as_str() == "feature" {
                        report.packed_feature_blocks = report.packed_feature_blocks.saturating_add(1);
                    }
                    for point in points {
                        report
                            .orphan_packed_timestamps
                            .push(feature_block_timestamp_mismatch(
                                entry.kind.as_str(),
                                &entry.object_key,
                                point.timestamp_ms,
                                &entry.address,
                            ));
                        family.mismatch_count = family.mismatch_count.saturating_add(1);
                    }
                }
                PackedFeatureBlockDecode::Corrupt(error) => {
                    report.corrupt_packed_feature_blocks.push(feature_block_error(
                        entry.kind.as_str(),
                        &entry.object_key,
                        &entry.address,
                        error,
                    ));
                    family.corrupt_blocks = family.corrupt_blocks.saturating_add(1);
                }
                PackedFeatureBlockDecode::Legacy => {
                    report.legacy_timestamped_value_blocks =
                        report.legacy_timestamped_value_blocks.saturating_add(1);
                    family.legacy_value_blocks = family.legacy_value_blocks.saturating_add(1);
                    if entry.kind.as_str() == "feature" {
                        report.legacy_feature_value_blocks =
                            report.legacy_feature_value_blocks.saturating_add(1);
                    }
                }
            },
            Err(err) => {
                report.corrupt_packed_feature_blocks.push(feature_block_error(
                    entry.kind.as_str(),
                    &entry.object_key,
                    &entry.address,
                    err.to_string(),
                ));
                family.corrupt_blocks = family.corrupt_blocks.saturating_add(1);
            }
        }
    }
    report.families = family_reports.into_values().collect();
    report
}

pub(super) fn feature_block_error(
    kind: &str,
    key: &str,
    address: &ElementEntry,
    error: impl Into<String>,
) -> StorageFeatureBlockError {
    StorageFeatureBlockError {
        kind: kind.to_string(),
        key: key.to_string(),
        block_slab_id: address.block_slab_id(),
        offset: address.offset(),
        length: address.length(),
        error: error.into(),
    }
}

pub(super) fn feature_block_timestamp_mismatch(
    kind: &str,
    key: &str,
    timestamp_ms: u64,
    address: &ElementEntry,
) -> StorageFeatureBlockTimestampMismatch {
    StorageFeatureBlockTimestampMismatch {
        kind: kind.to_string(),
        key: key.to_string(),
        timestamp_ms,
        block_slab_id: address.block_slab_id(),
        offset: address.offset(),
        length: address.length(),
    }
}

