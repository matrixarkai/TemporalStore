// SPDX-License-Identifier: Apache-2.0

use super::*;
use super::storage_bucket_internals::LiveBlockEntry;

pub(super) struct VerifiedDumpWal {
    pub(super) commitments: Vec<DumpWalFrameCommitment>,
    floor: u64,
    store: crate::wal::LocalWriteAheadLogStore,
    shard: ShardId,
    _leases: Vec<crate::wal::WriteAheadLogReadLease>,
    placements: BTreeSet<u64>,
    adopt: bool,
    /// The image depends on log frames even when this proof read none of them: a scoped proof of
    /// buckets that hold no resident entry still carries the whole image's floor.
    depends: bool,
}

impl VerifiedDumpWal {
    pub(super) fn floor(&self) -> Option<u64> {
        (!self.commitments.is_empty() || self.depends).then_some(self.floor)
    }

    pub(super) fn prune_capture_placements(&self, capture: &mut ShardState) -> bool {
        let before = capture.wal_resident_blocks.len();
        capture.wal_resident_blocks.retain(|key, _| self.placements.contains(key));
        before != capture.wal_resident_blocks.len()
    }

    pub(super) fn arm_adoption(&mut self) {
        self.adopt = true;
    }
}

impl Drop for VerifiedDumpWal {
    fn drop(&mut self) {
        if let Some(floor) = self.floor().filter(|_| self.adopt) {
            self.store.adopt_manifest_floor(self.shard, floor);
        }
    }
}

/// Checked original frames for Index records, never an export commitment.
pub(super) struct VerifiedDumpRecordBindings {
    source: VerifiedDumpWal,
    verified_frames: usize,
}

impl VerifiedDumpRecordBindings {
    pub(super) fn floor(&self) -> Option<u64> { self.source.floor() }

    pub(super) fn verified_frames(&self) -> usize { self.verified_frames }

    pub(super) fn prune_capture_placements(&self, capture: &mut ShardState) -> bool {
        self.source.prune_capture_placements(capture)
    }

    pub(super) fn arm_adoption(&mut self) { self.source.arm_adoption(); }
}

struct VerifiedDumpDependencies {
    proof: VerifiedDumpWal,
    verified_frames: usize,
}

#[cfg(test)]
thread_local! {
    static FRAME_DIGESTS_MADE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_frame_digests_made() -> usize {
    FRAME_DIGESTS_MADE.with(|count| count.replace(0))
}

fn frame_sha256(bytes: &[u8]) -> String {
    #[cfg(test)]
    FRAME_DIGESTS_MADE.with(|count| count.set(count.get() + 1));
    sha256_hex_bytes(bytes)
}

#[cfg(test)]
thread_local! {
    static OUTCOMES_EXAMINED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Outcomes the resident-binding check examined since the last call, on this thread.
#[cfg(test)]
pub(super) fn take_outcomes_examined() -> usize {
    OUTCOMES_EXAMINED.with(|count| count.replace(0))
}

fn examined() {
    #[cfg(test)]
    OUTCOMES_EXAMINED.with(|count| count.set(count.get() + 1));
}

/// One WAL record's outcomes, indexed once by the block address each resolves to.
///
/// The resident-binding check asks, for every resident block a record carries, which outcomes
/// claim that block's address. Filtering the whole outcome list per block cost blocks x outcomes
/// for one record, quadratic in a batch. Every outcome is placed here once, and each block reads
/// only the outcomes at its own address; the exactly-one rule is applied to that same set.
struct OutcomesByAddress<'a> {
    items: &'a [crate::wal::WalOutcomeItem],
    single_locator: Option<LiveBlockKey>,
    locators: Vec<Option<LiveBlockKey>>,
    by_locator: HashMap<LiveBlockKey, Vec<usize>>,
    list_by_name: HashMap<(&'a str, Option<&'a str>), Vec<usize>>,
}

impl<'a> OutcomesByAddress<'a> {
    fn of(items: &'a [crate::wal::WalOutcomeItem]) -> Self {
        if let [item] = items {
            return Self {
                items,
                single_locator: item.resolved_address().map(|address| live_block_key(&address)),
                locators: Vec::new(),
                by_locator: HashMap::new(),
                list_by_name: HashMap::new(),
            };
        }
        let mut locators = Vec::with_capacity(items.len());
        let mut by_locator = HashMap::<LiveBlockKey, Vec<usize>>::new();
        let mut list_by_name = HashMap::<(&'a str, Option<&'a str>), Vec<usize>>::new();
        for (index, item) in items.iter().enumerate() {
            let locator = item.resolved_address().map(|address| live_block_key(&address));
            if let Some(locator) = locator {
                by_locator.entry(locator).or_default().push(index);
            }
            if item.kind == "list" {
                list_by_name
                    .entry((item.object_key.as_str(), item.element_name.as_deref()))
                    .or_default()
                    .push(index);
            }
            locators.push(locator);
        }
        Self { items, single_locator: None, locators, by_locator, list_by_name }
    }

    /// Every outcome whose address is `locator`, in record order.
    fn at(&self, locator: &LiveBlockKey) -> impl Iterator<Item = &'a crate::wal::WalOutcomeItem> + '_ {
        let items = self.items;
        let single = (self.single_locator.as_ref() == Some(locator)).then_some(0);
        single.into_iter()
            .chain(self.by_locator.get(locator).into_iter().flatten().copied())
            .map(move |index| {
                examined();
                &items[index]
            })
    }

    /// Every List outcome naming `name` of `key`, with the address it resolves to.
    fn list_named<'lookup>(
        &'lookup self,
        key: &'lookup str,
        name: Option<&'lookup str>,
    ) -> impl Iterator<Item = (&'a crate::wal::WalOutcomeItem, Option<LiveBlockKey>)> + 'lookup {
        let items = self.items;
        let single = match items {
            [item] if item.kind == "list"
                && item.object_key == key && item.element_name.as_deref() == name =>
                Some((item, self.single_locator)),
            _ => None,
        };
        single.into_iter()
            .chain(self.list_by_name.get(&(key, name)).into_iter().flatten()
                .map(move |index| (&items[*index], self.locators[*index])))
            .inspect(|_| examined())
    }
}

/// One outcome and one staged block have no ordering or alias ambiguity.
/// Keep the resident byte-length check from the general address inventory.
fn single_carrier_binding(
    outcomes: &OutcomesByAddress<'_>, object: u64, bytes: usize,
) -> Option<(u64, LiveBlockKey)> {
    let [item] = outcomes.items else { return None };
    let locator = outcomes.single_locator?;
    (item.object_id == object
        && (!crate::wal_record::is_wal_resident(locator.0) || locator.2 == bytes as u64))
        .then_some((object, locator))
}

// Used by the Dump verifier after taking a read lease covering the group.
pub(super) fn verify_hot_tombstone(
    state: &ShardState,
    row: &super::state::TombstoneElement,
    kind: &str,
    address: &crate::block_store::ElementEntry,
) -> bool {
    use super::container_blocks::{member_from_element_name, tombstone_block};
    let key = row.object_key.as_ref();
    let name = row.element_name.as_ref();
    if row.model_id.as_str() != kind
        || row.block != super::live_block_key(address)
        || !tombstone_block(kind, name).is_some_and(|bytes| bytes.len() as u64 == address.length())
    {
        return false;
    }
    // A tombstone cannot name an element still present in the durable model.
    // This also covers a new physical block for the same element.
    match kind {
        "hash" => !state.bucket_index.hashes.get(key)
            .is_some_and(|fields| fields.contains_key(name)),
        "set" => member_from_element_name(name).is_some_and(|member| {
            !state.bucket_index.sets.get(key).is_some_and(|members| members.contains_key(&member))
        }),
        "zset" => member_from_element_name(name).is_some_and(|member| {
            !state.bucket_index.zsets.get(key).is_some_and(|members| members.contains_key(&member))
        }),
        "list" => u64::from_str_radix(name, 16).ok().is_some_and(|sequence| {
            let sequence = sequence.wrapping_add(i64::MIN as u64) as i64;
            !state.bucket_index.lists.get(key).is_some_and(|list| list.contains_key(&sequence))
        }),
        _ => false,
    }
}

fn packed_hash_selectors(bytes: &[u8])
    -> Option<(String, BTreeSet<String>)>
{
    use super::container_blocks::{decode_container_block, ContainerBlockDecode, ElementKeySpelling};
    let ContainerBlockDecode::Framed { spelling: ElementKeySpelling::Utf8, items, .. } =
        decode_container_block(bytes)
    else {
        return None;
    };
    let mut names = BTreeSet::new();
    let mut first = None;
    for item in items {
        let name = String::from_utf8(item.key.to_vec()).ok()?;
        if item.deleted || !names.insert(name.clone()) {
            return None;
        }
        if first.is_none() {
            first = Some(name);
        }
    }
    Some((first?, names))
}

struct DumpFrameDigest {
    log_id: u64,
    sha256: Option<String>,
}

#[cfg(test)]
fn verify_dump_atomic_group(
    store: &crate::wal::LocalWriteAheadLogStore,
    shard_id: ShardId,
    anchor: u64,
    carrier_id: u64,
    carrier_end: crate::wal::ReplayPosition,
    carrier_bytes: &[u8],
    carrier: &crate::wal_proto::DumpWalRecord,
    after_previous_group: Option<crate::wal::ReplayPosition>,
) -> Result<(u64, Vec<DumpWalFrameCommitment>), Status> {
    verify_dump_atomic_group_with_mode(store, shard_id, anchor, carrier_id, carrier_end,
        carrier_bytes, carrier, after_previous_group, true).map(|(floor, frames)| {
            (floor, frames.into_iter().map(|frame| DumpWalFrameCommitment {
                log_id: frame.log_id,
                sha256: frame.sha256.expect("export verification computes each frame digest"),
            }).collect())
        })
}

fn verify_dump_atomic_group_with_mode(
    store: &crate::wal::LocalWriteAheadLogStore,
    shard_id: ShardId,
    anchor: u64,
    carrier_id: u64,
    carrier_end: crate::wal::ReplayPosition,
    carrier_bytes: &[u8],
    carrier: &crate::wal_proto::DumpWalRecord,
    after_previous_group: Option<crate::wal::ReplayPosition>,
    hash_frames: bool,
) -> Result<(u64, Vec<DumpFrameDigest>), Status> {
    let bad = || Status::error(
        "slot_dump_invalid_wal_binding",
        "resident atomic WAL group is incomplete or inconsistent",
    );
    let metadata = carrier.metadata.as_ref().ok_or_else(bad)?;
    let (Some(batch_id), Some(size), Some(index)) =
        (metadata.batch_id, metadata.batch_size, metadata.batch_index)
    else {
        return Err(bad());
    };
    if size < 2 || index != size || carrier.sequence > anchor || carrier.command.is_none() {
        return Err(bad());
    }
    let first = carrier.sequence.checked_sub(u64::from(size) - 1)
        .filter(|first| *first != 0).ok_or_else(bad)?;
    if carrier_end.log_id() <= carrier_id {
        return Err(bad());
    }
    // The atomic producer rolls only after the final record, so the
    // carrier's segment contains the entire group unless it was reclaimed.
    let mut position = match after_previous_group {
        Some(position) if position.log_id() <= carrier_id => position,
        Some(_) => return Err(bad()),
        None => store.dump_segment_start_at(shard_id, carrier_id)
            .map_err(|_| bad())?.ok_or_else(bad)?,
    };
    let mut expected = first;
    let mut commitments = Vec::new();
    loop {
        let (records, more, next) = store.scan_dump_frame_window(
            shard_id, position, carrier_end.log_id(), 4 * 1024 * 1024,
        ).map_err(|_| bad())?;
        for (log_id, bytes, record) in records {
            if record.sequence < first {
                continue;
            }
            if log_id > carrier_id || record.shard_id != shard_id
                || record.sequence != expected || record.command.is_none()
            {
                return Err(bad());
            }
            let record_index = u32::try_from(expected - first + 1).map_err(|_| bad())?;
            if !record.metadata.as_ref().is_some_and(|metadata| {
                metadata.batch_id == Some(batch_id) && metadata.batch_size == Some(size)
                    && metadata.batch_index == Some(record_index)
            }) {
                return Err(bad());
            }
            commitments.push(DumpFrameDigest {
                log_id,
                sha256: hash_frames.then(|| frame_sha256(&bytes)),
            });
            if record_index == size {
                if log_id != carrier_id || bytes != carrier_bytes {
                    return Err(bad());
                }
                return Ok((first, commitments));
            }
            if !record.staged_blocks.is_empty() || !record.outcomes.is_empty() {
                return Err(bad());
            }
            expected += 1;
        }
        if !more || next.log_id() <= position.log_id() {
            return Err(bad());
        }
        position = next;
    }
}

pub(super) enum DumpWalSource<'a> {
    PortableCapture,
    RecoveryCapture,
    Committed(&'a std::collections::BTreeMap<u64, String>),
}

type DumpWalRequirement = (
    u64, u32, u64, &'static str, std::sync::Arc<str>, Option<String>, LiveBlockKey, bool,
);

struct FrameRequirement {
    log_id: u64,
    ordinal: usize,
    binding: DumpWalRequirement,
}

/// Sorted by frame position and then by original model-walk order.
struct DumpFramePlan(Vec<FrameRequirement>);

impl DumpFramePlan {
    fn with_capacity(capacity: usize) -> Self {
        Self(Vec::with_capacity(capacity))
    }

    fn push(&mut self, log_id: u64, binding: DumpWalRequirement) {
        self.0.push(FrameRequirement { log_id, ordinal: self.0.len(), binding });
    }

    fn finish(&mut self) {
        self.0.sort_unstable_by_key(|row| (row.log_id, row.ordinal));
    }

    fn groups(&self) -> impl Iterator<Item = (u64, &[FrameRequirement])> {
        self.0.chunk_by(|a, b| a.log_id == b.log_id).map(|group| (group[0].log_id, group))
    }
}

#[cfg(test)]
#[test]
fn flat_frame_plan_preserves_log_order_and_binding_order() {
    let mut plan = DumpFramePlan::with_capacity(4);
    for (log_id, sequence) in [(8, 1), (3, 2), (8, 3), (3, 4)] {
        plan.push(log_id, (sequence, 0, 0, "string", "name".into(), None, (1, 2, 3), false));
    }
    plan.finish();
    let groups: Vec<_> = plan.groups().map(|(id, rows)| {
        (id, rows.iter().map(|row| row.binding.0).collect::<Vec<_>>())
    }).collect();
    assert_eq!(groups, [(3, vec![2, 4]), (8, vec![1, 3])]);
}


type DumpSelectors<'a> = BTreeMap<
    (&'static str, &'a str, LiveBlockKey), Vec<std::borrow::Cow<'a, str>>,
>;

fn add_dump_selector<'a>(
    selectors: &mut DumpSelectors<'a>,
    kind: &'static str,
    key: &'a str,
    name: std::borrow::Cow<'a, str>,
    address: &crate::block_store::ElementEntry,
) {
    selectors.entry((kind, key, live_block_key(address)))
        .or_default().push(name);
}

/// Checked inventory and original source pins, not a verified frame or publication authority.
/// It borrows no shard state or live-entry inventory. Frame bytes are read only by `verify`.
pub(super) struct PreparedDumpWal<'a> {
    state: PreparedDumpWalState<'a>,
}

enum PreparedDumpWalState<'a> {
    Ready(Option<VerifiedDumpWal>),
    Frames {
        store: crate::wal::LocalWriteAheadLogStore,
        shard_id: ShardId,
        anchor: u64,
        floor: u64,
        leases: Vec<crate::wal::WriteAheadLogReadLease>,
        requirements: DumpFramePlan,
        zset_scores: BTreeMap<(u64, LiveBlockKey, String), [u8; 8]>,
        expected_placements: BTreeSet<u64>,
        committed_frames: Option<&'a BTreeMap<u64, String>>,
        originals: Option<Vec<(u64, Arc<crate::wal::AcceptedStringAppend>)>>,
    },
}

impl TemporalEngine {
    /// Check dependencies in the local WAL without rehydrating its registry.
    pub(super) fn read_local_dump_wal_dependencies(
        &self,
        shard_id: ShardId,
        anchor: u64,
        restored: &ShardState,
        entries: &[LiveBlockEntry],
        source: DumpWalSource<'_>,
    ) -> Result<Option<VerifiedDumpWal>, Status> {
        self.read_local_dump_wal_dependencies_scoped(shard_id, anchor, restored, entries, source, None)
    }

    /// The same proof, with the log frames it reads limited to the entries of `scope`'s buckets.
    ///
    /// EVERYTHING THAT NEEDS NO LOG READ STAYS WHOLE-SHARD: the inventory of resident rows, each
    /// row's placement, its bound against the anchor, and the floor, which is the lowest placement of
    /// the whole image. What `scope` narrows is the part that costs IO: reading, decoding, hashing
    /// and re-binding each frame. A bucket the dump does not select was proven when it was dumped,
    /// and a dump that rewrites only its own buckets does not depend on a frame it did not touch.
    /// `None` proves every frame, which a manifest that is published or installed still needs.
    pub(super) fn read_local_dump_wal_dependencies_scoped(
        &self,
        shard_id: ShardId,
        anchor: u64,
        restored: &ShardState,
        entries: &[LiveBlockEntry],
        source: DumpWalSource<'_>,
        scope: Option<&BTreeSet<u32>>,
    ) -> Result<Option<VerifiedDumpWal>, Status> {
        self.prepare_local_dump_wal_dependencies_scoped(
            shard_id, anchor, restored, entries, source, scope,
        )?.verify()
    }

    pub(super) fn prepare_local_dump_wal_dependencies_scoped<'a>(
        &self,
        shard_id: ShardId,
        anchor: u64,
        restored: &ShardState,
        entries: &[LiveBlockEntry],
        source: DumpWalSource<'a>,
        scope: Option<&BTreeSet<u32>>,
    ) -> Result<PreparedDumpWal<'a>, Status> {
        self.prepare_local_dump_wal_dependencies(
            shard_id, anchor, restored, entries, source, scope, false,
        )
    }

    /// Only the complete hot-string projection of a retained local record
    /// capture can supply the inventory this way. Imported images and
    /// partial captures always derive and check each inventory independently.
    pub(super) fn prepare_captured_hot_string_dependencies(
        &self,
        shard_id: ShardId,
        anchor: u64,
        restored: &ShardState,
        entries: &[LiveBlockEntry],
    ) -> Result<PreparedDumpWal<'static>, Status> {
        self.prepare_local_dump_wal_dependencies(
            shard_id, anchor, restored, entries, DumpWalSource::RecoveryCapture, None, true,
        )
    }

    fn prepare_local_dump_wal_dependencies<'a>(
        &self,
        shard_id: ShardId,
        anchor: u64,
        restored: &ShardState,
        entries: &[LiveBlockEntry],
        source: DumpWalSource<'a>,
        scope: Option<&BTreeSet<u32>>,
        complete_hot_string_projection: bool,
    ) -> Result<PreparedDumpWal<'a>, Status> {
        use crate::engine::{live_block_key, storage_bucket_internals::ModelWalkTally};
        use crate::wal_record::is_wal_resident;

        let (retain_tombstones, committed_frames) = match source {
            DumpWalSource::PortableCapture => (false, None),
            DumpWalSource::RecoveryCapture => (true, None),
            DumpWalSource::Committed(frames) => (true, Some(frames)),
        };
        let bad = |detail| Status::error("slot_dump_invalid_wal_binding", detail);
        // The on-disk bucket supplies the owner's filing. Never infer it using the target range.
        let mut filed = std::collections::BTreeMap::<(&str, &str, LiveBlockKey), (u32, usize, std::cell::Cell<bool>)>::new();
        let mut compact_filed = Vec::new();
        if complete_hot_string_projection {
            compact_filed.reserve(entries.len());
        }
        let mut named_tombstones = BTreeSet::new();
        for (index, entry) in entries.iter().enumerate().filter(|(_, entry)| is_wal_resident(entry.address.block_slab_id())) {
            let Some(owner) = entry.filed_bucket() else { return Err(bad("resident block has no filed owner")); };
            if entry.address.block_slab_id() != crate::engine::HOT_BLOCK_SLAB_ID {
                return Err(bad("dump contains an unsupported or inconsistent resident binding"));
            }
            let identity = (entry.kind.as_str(), entry.object_key.as_ref(), live_block_key(&entry.address));
            if entry.deleted {
                if !named_tombstones.insert((owner, identity)) {
                    return Err(bad("duplicate named resident tombstone"));
                }
                continue;
            }
            if complete_hot_string_projection {
                compact_filed.push((identity, owner, index));
            } else if filed.insert(identity, (owner, index, std::cell::Cell::new(false))).is_some_and(|(prior, _, _)| prior != owner) {
                return Err(bad("dump contains an unsupported or inconsistent resident binding"));
            }
        }
        use std::borrow::Cow;

        let mut raw_tombstones = BTreeSet::new();
        let mut tombstone_blocks = Vec::new();
        let mut zset_scores = std::collections::BTreeMap::new();
        let mut models = Vec::new();
        if complete_hot_string_projection {
            // The serving-view capture matched each listed address to its
            // only filed block and model slot. The record projection checked
            // the same one-to-one inventory before releasing the capture.
            compact_filed.sort_unstable_by_key(|&(identity, _, _)| identity);
            if compact_filed.windows(2).any(|rows| rows[0].0 == rows[1].0) {
                return Err(bad("duplicate resident binding in compact capture"));
            }
            models.extend(compact_filed.iter().map(|&((_, _, locator), owner, index)| {
                (owner, &entries[index], None, locator)
            }));
        } else {
            // The bucket walker can omit unnameable rows. Require coverage of every encoded resident
            // block before treating the manifest's sentinel as a WAL dependency.
            let mut raw = Vec::with_capacity(filed.len());
            let mut dead_addresses = BTreeSet::new();
            for (owner, node) in &restored.bucket_index.bucket_map {
                let mut rows = std::collections::BTreeMap::new();
                for row in node.tombstone_elements.iter().filter(|row| is_wal_resident(row.block.0)) {
                    if rows.insert(row.block, row).is_some() {
                        return Err(bad("duplicate resident tombstone metadata"));
                    }
                }
                for block in node.block_index.values().filter(|entry| is_wal_resident(entry.address.block_slab_id())) {
                    let address = live_block_key(&block.address);
                    let kind = block.model_id().as_str();
                    if block.address.block_slab_id() != crate::engine::HOT_BLOCK_SLAB_ID {
                        return Err(bad("unsupported direct WAL locator"));
                    }
                    if block.deleted() {
                        let row = rows.remove(&address).ok_or_else(|| bad("resident tombstone metadata is missing"))?;
                        if !verify_hot_tombstone(restored, row, kind, &block.address)
                            || !dead_addresses.insert(address)
                        {
                            return Err(bad("resident tombstone disagrees with its model, address or deletion state"));
                        }
                        raw_tombstones.insert((*owner, (kind, row.object_key.as_ref(), address)));
                        if retain_tombstones {
                            tombstone_blocks.push((*owner, kind, row, address));
                        }
                    } else {
                        raw.push((*owner, kind, address));
                    }
                }
                if !rows.is_empty() {
                    return Err(bad("resident tombstone metadata has no encoded deleted row"));
                }
            }
            raw.sort_unstable();
            if raw.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(bad("duplicate resident block address and owner"));
            }
            if raw_tombstones != named_tombstones
                || (!dead_addresses.is_empty() && raw.iter().any(|(_, _, address)| dead_addresses.contains(address)))
            {
                return Err(bad("resident live and deleted inventories disagree"));
            }
            let mut named: Vec<_> = filed.iter()
                .map(|((kind, _, address), (owner, _, _))| (*owner, *kind, *address)).collect();
            named.sort_unstable();
            named.dedup();
            if raw != named {
                return Err(bad("resident block inventory differs from named bucket rows"));
            }

            use super::timestamped_series::TimestampedSeries;
            let mut selectors = DumpSelectors::new();
            for (key, fields) in &restored.bucket_index.hashes {
                for (field, address) in fields.iter() {
                    if is_wal_resident(address.block_slab_id()) {
                        add_dump_selector(&mut selectors, "hash", key, Cow::Borrowed(field.as_ref()), address);
                    }
                }
            }
            for (key, members) in &restored.bucket_index.sets {
                for (member, address) in members.iter() {
                    if is_wal_resident(address.block_slab_id()) {
                        add_dump_selector(&mut selectors, "set", key,
                            Cow::Owned(super::execute_on_shard::set_element_name(member)), address);
                    }
                }
            }
            for (key, members) in &restored.bucket_index.zsets {
                for (member, (score, address)) in members.iter() {
                    if is_wal_resident(address.block_slab_id()) {
                        let name = super::execute_on_shard::zset_element_name(member);
                        let identity = (stable_block_object_id(shard_id, "zset", key),
                                        live_block_key(address), name.clone());
                        if zset_scores.insert(identity, score.to_be_bytes()).is_some() {
                            return Err(bad("ambiguous resident Zset member score"));
                        }
                        add_dump_selector(&mut selectors, "zset", key, Cow::Owned(name), address);
                    }
                }
            }
            for (key, elements) in &restored.bucket_index.lists {
                for (sequence, address) in elements.iter() {
                    if is_wal_resident(address.block_slab_id()) {
                        let sequence = (*sequence as u64).wrapping_sub(i64::MIN as u64);
                        add_dump_selector(&mut selectors, "list", key, Cow::Owned(format!("{sequence:016x}")), address);
                    }
                }
            }
            for (key, series) in restored.features() {
                for (timestamp, address) in series.points() {
                    if is_wal_resident(address.block_slab_id()) {
                        add_dump_selector(&mut selectors, "feature", key,
                            Cow::Owned(super::packed_blocks::timestamped_element_name(timestamp, None)), address);
                    }
                }
            }
            let mut unfiled_model = false;
            crate::engine::storage_bucket_internals::visit_model_live_blocks(
                restored, ModelWalkTally::WholeShardEntries,
                |_, address| is_wal_resident(address.block_slab_id()),
                |kind, key, field, address| {
                    let locator = live_block_key(address);
                    // Borrow the captured inventory's names rather than copying a key per resident row.
                    let Some((owner, index, matched)) = filed.get(&(kind.as_str(), key.as_str(), locator)) else {
                        unfiled_model = true;
                        return;
                    };
                    let entry = &entries[*index];
                    let (kind, key) = (entry.kind.as_str(), entry.object_key.as_ref());
                    if matches!(kind, "hash" | "set" | "zset" | "list" | "feature") {
                        if let Some(names) = selectors.remove(&(kind, key, locator)) {
                            for name in names {
                                matched.set(true);
                                models.push((*owner, entry, Some(name), locator));
                            }
                        }
                        return;
                    }
                    matched.set(true);
                    models.push((*owner, entry, field.map(|name| Cow::Owned(name.to_owned())), locator));
                },
            );
            if unfiled_model {
                return Err(bad("dump contains an unsupported or inconsistent resident binding"));
            }
            if !selectors.is_empty() {
                return Err(bad("resident model selectors are outside the block inventory"));
            }
        }
        let mut expected_placements = BTreeSet::new();
        let in_scope = |owner| scope.is_none_or(|scope| scope.contains(&owner));
        let capacity = if scope.is_none() {
            models.len() + tombstone_blocks.len()
        } else {
            models.iter().filter(|(owner, _, _, _)| in_scope(*owner)).count()
                + tombstone_blocks.iter().filter(|(owner, _, _, _)| in_scope(*owner)).count()
        };
        let mut requirements = DumpFramePlan::with_capacity(capacity);
        let mut floor = u64::MAX;
        for (owner, entry, field, locator) in models {
            let (kind, key) = (entry.kind.as_str(), entry.object_key.as_ref());
            let object = stable_block_object_id(shard_id, kind, key);
            let registration = if kind == "feature" { None } else { field.as_deref() };
            let folded = block_in_wal::wal_resident_key(object, registration);
            let logical = restored.wal_resident_blocks.get(&folded);
            let address_fold = block_in_wal::wal_resident_address_key(object, locator);
            let by_address = restored.wal_resident_blocks.get(&address_fold);
            if let (Some(logical), Some(by_address)) = (logical, by_address) {
                if logical.log_id != by_address.log_id || logical.sequence != by_address.sequence {
                    return Err(bad("logical and address-folded resident placements disagree"));
                }
            }
            if logical.is_some() {
                expected_placements.insert(folded);
            }
            if by_address.is_some() {
                expected_placements.insert(address_fold);
            }
            let placement = by_address.or(logical)
                .ok_or_else(|| Status::error("slot_dump_invalid_wal_binding", format!("resident model entry has no placement: {kind} {key} at {locator:?}")))?;
            if placement.sequence == 0 || placement.sequence > anchor {
                return Err(bad("dump contains an unsupported or inconsistent resident binding"));
            }
            floor = floor.min(placement.sequence);
            if scope.is_none_or(|scope| scope.contains(&owner)) {
                requirements.push(placement.log_id,
                    (placement.sequence, owner, object, kind,
                        std::sync::Arc::clone(&entry.object_key), field.map(Cow::into_owned), locator, false));
            }
        }
        for (owner, kind, row, locator) in tombstone_blocks {
            let key = row.object_key.as_ref();
            let field = row.element_name.as_ref();
            let object = stable_block_object_id(shard_id, kind, key);
            let logical_key = block_in_wal::wal_resident_key(object, Some(field));
            let address_key = block_in_wal::wal_resident_address_key(object, locator);
            let logical = restored.wal_resident_blocks.get(&logical_key);
            let physical = restored.wal_resident_blocks.get(&address_key);
            let Some(placement) = physical.or(logical) else {
                // Metadata-only portable images never acquire a local WAL dependency.
                continue;
            };
            if placement.sequence == 0 || placement.sequence > anchor {
                return Err(bad("resident tombstone is outside the dump anchor"));
            }
            if physical.is_some() {
                expected_placements.insert(address_key);
            }
            if logical.is_some_and(|logical| {
                logical.log_id == placement.log_id && logical.sequence == placement.sequence
            }) {
                expected_placements.insert(logical_key);
            }
            floor = floor.min(placement.sequence);
            if scope.is_none_or(|scope| scope.contains(&owner)) {
                requirements.push(placement.log_id, (
                    placement.sequence, owner, object, kind, std::sync::Arc::clone(&row.object_key),
                    Some(field.to_owned()), locator, true,
                ));
            }
        }
        if filed.values().any(|(_, _, matched)| !matched.get())
            || (committed_frames.is_some()
                && restored.wal_resident_blocks.keys().ne(expected_placements.iter()))
        {
            return Err(bad("resident placements, model entries or committed frame inventory differ"));
        }
        // No placement at all: nothing in the image lives in the log. A scope that selects none of
        // the resident rows leaves `requirements` empty but the floor set, and falls through.
        if floor == u64::MAX {
            if committed_frames.is_some_and(|frames| !frames.is_empty()) {
                return Err(bad("metadata-only image carries unexpected WAL commitments"));
            }
            return Ok(PreparedDumpWal { state: PreparedDumpWalState::Ready((!raw_tombstones.is_empty()).then(|| VerifiedDumpWal {
                commitments: Vec::new(), floor: u64::MAX, store: self.wal_store.clone(),
                shard: shard_id, _leases: Vec::new(), placements: expected_placements, adopt: false,
                depends: false,
            })) });
        }
        requirements.finish();
        // A sealed-segment GC already in flight planned its unlinks before this new lease.
        let lease = self.wal_store.try_retain_unprotected_read_sequence(shard_id, floor)
            .ok_or_else(|| Status::error("slot_dump_wal_gc_busy", "retry validation after WAL collection"))?;
        if !zset_scores.is_empty() {
            let needed: BTreeSet<_> = requirements.0.iter().map(|row| &row.binding)
                .filter_map(|(_, _, object, kind, _, field, locator, deleted)| {
                    (*kind == "zset" && !*deleted).then(|| field.as_deref()
                        .map(|name| (*object, *locator, name))).flatten()
                }).collect();
            zset_scores.retain(|(object, locator, name), _| {
                needed.contains(&(*object, *locator, name.as_str()))
            });
        }
        let originals: Vec<_> = requirements.groups().filter_map(|(log_id, wants)| {
            let [only] = wants else { return None; };
            let (sequence, owner, object, kind, key, field, locator, deleted) = &only.binding;
            if *kind != "string" || field.is_some() || *deleted { return None; }
            let identity = (*kind, key.as_ref(), *locator);
            let index = if complete_hot_string_projection {
                let row = compact_filed.binary_search_by_key(&identity, |&(key, _, _)| key).ok()?;
                compact_filed[row].2
            } else {
                filed.get(&identity)?.1
            };
            let address = &entries[index].address;
            let original = block_in_wal::original_string_append(
                &self.block_store, shard_id, *object, address)?;
            original.matches(&self.wal_store, shard_id, log_id, *sequence, *owner, *object,
                key.as_ref(), address).then_some((log_id, original))
        }).collect();
        let originals = (!originals.is_empty()).then_some(originals);
        Ok(PreparedDumpWal { state: PreparedDumpWalState::Frames {
            store: self.wal_store.clone(), shard_id, anchor, floor, leases: vec![lease],
            requirements, zset_scores, expected_placements, committed_frames, originals,
        } })
    }
}

impl PreparedDumpWal<'_> {
    /// The caller keeps this exact original-source guard through verification and publication.
    pub(super) fn bind_captured_retention(
        mut self,
        retention: &crate::wal::CapturedDumpRetention,
    ) -> Result<Self, Status> {
        if let PreparedDumpWalState::Frames { store, shard_id, floor, .. } = &mut self.state {
            if !retention.matches(store, *shard_id) {
                return Err(Status::error("slot_dump_invalid_wal_binding", "captured WAL source differs"));
            }
            let captured = retention.floor().ok_or_else(|| Status::error(
                "slot_dump_invalid_wal_binding", "resident rows have no captured source floor",
            ))?;
            *floor = (*floor).min(captured);
        }
        Ok(self)
    }

    pub(super) fn verify(self) -> Result<Option<VerifiedDumpWal>, Status> {
        self.verify_dependencies(true).map(|proof| proof.map(|verified| verified.proof))
    }

    pub(super) fn verify_record_bindings(self) -> Result<Option<VerifiedDumpRecordBindings>, Status> {
        self.verify_dependencies(false).map(|proof| proof.map(|verified| VerifiedDumpRecordBindings {
            source: verified.proof, verified_frames: verified.verified_frames,
        }))
    }

    fn verify_dependencies(self, hash_frames: bool) -> Result<Option<VerifiedDumpDependencies>, Status> {
        let (store, shard_id, anchor, mut floor, mut leases, requirements, zset_scores,
            expected_placements, committed_frames, originals) = match self.state {
            PreparedDumpWalState::Ready(proof) => return Ok(proof.map(|proof| {
                let verified_frames = proof.commitments.len();
                VerifiedDumpDependencies { verified_frames, proof }
            })),
            PreparedDumpWalState::Frames { store, shard_id, anchor, floor, leases,
                requirements, zset_scores, expected_placements, committed_frames, originals,
            } => (store, shard_id, anchor, floor, leases, requirements, zset_scores,
                expected_placements, committed_frames, originals),
        };
        let bad = |detail| Status::error("slot_dump_invalid_wal_binding", detail);
        if !hash_frames && committed_frames.is_some() {
            return Err(bad("committed image verification requires every frame digest"));
        }
        let mut original_verified = BTreeSet::new();
        if !hash_frames {
            if let Some(mut originals) = originals {
                let candidates = originals.len();
                originals.retain(|(_, original)| original.prefers_written_proof(candidates));
                let source = leases.last().ok_or_else(|| bad("resident source lease is missing"))?;
                if !originals.is_empty() && store.verify_original_string_appends(shard_id, &originals, source)
                    .map_err(|error| Status::error("slot_dump_invalid_wal_binding", error.to_string()))?
                {
                    if originals.len() == requirements.groups().count() {
                        return Ok(Some(VerifiedDumpDependencies {
                            verified_frames: originals.len(),
                            proof: VerifiedDumpWal {
                                commitments: Vec::new(), floor, store, shard: shard_id,
                                _leases: leases, placements: expected_placements, adopt: false, depends: true,
                            },
                        }));
                    }
                    original_verified.extend(originals.into_iter().map(|(id, _)| id));
                }
            }
        }
        // Requirements are ordered by log id. A proved group leaves a verified
        // physical cursor, so later groups do not rescan the same WAL prefix.
        let mut after_previous_group = None;
        let mut commitments: std::collections::BTreeMap<u64, Option<String>> =
            original_verified.iter().map(|&id| (id, None)).collect();
        let original_source = leases.pop().ok_or_else(|| bad("resident source lease is missing"))?;
        let ids: Vec<_> = requirements.groups().map(|(id, _)| id).filter(|id| !original_verified.contains(id)).collect();
        let mut requested = requirements.groups().filter(|(id, _)| !original_verified.contains(id));
        let complete = store.visit_dump_frame_inputs(shard_id, &ids, &original_source, !hash_frames, |log_id, captured, frame_end| {
                let (id, wants) = requested.next().ok_or_else(|| bad("unexpected resident frame"))?;
                if id != log_id { return Err(bad("resident frame is missing")); }
                let frame = captured.decode()
                    .map_err(|_| bad("resident frame does not decode"))?;
                let record = &frame.record;
                if record.shard_id != shard_id {
                    return Err(bad("resident frame belongs to another shard"));
                }
                let batch = record.metadata.as_ref()
                    .map(|metadata| (metadata.batch_id, metadata.batch_size, metadata.batch_index));
                if matches!(batch, None | Some((None, None, None))) {
                    commitments.insert(id, hash_frames.then(|| frame_sha256(&frame.original_bytes())));
                } else {
                    let Some((Some(_), Some(size), Some(index))) = batch else {
                        return Err(bad("resident frame has incomplete atomic metadata"));
                    };
                    if size < 2 || index != size || record.sequence > anchor {
                        return Err(bad("resident frame is not a committed atomic carrier"));
                    }
                    let first = record.sequence.checked_sub(u64::from(size) - 1)
                        .filter(|first| *first > 0)
                        .ok_or_else(|| bad("resident atomic group has an invalid start"))?;
                    if first < floor {
                        let lease = store.try_retain_unprotected_read_sequence(shard_id, first)
                            .ok_or_else(|| Status::error("slot_dump_wal_gc_busy", "retry validation after WAL collection"))?;
                        leases.push(lease);
                    }
                    let original = frame.original_bytes();
                    let (start, group) = verify_dump_atomic_group_with_mode(
                        &store, shard_id, anchor, id, frame_end, &original, record,
                        after_previous_group, hash_frames,
                    )?;
                    after_previous_group = Some(frame_end);
                    floor = floor.min(start);
                    for frame in group {
                        if commitments.insert(frame.log_id, frame.sha256).is_some() {
                            return Err(bad("resident atomic groups overlap"));
                        }
                    }
                }
                let outcomes = OutcomesByAddress::of(&record.outcomes);
                let (single, bindings) = match (record.outcomes.as_slice(), record.staged_blocks.as_slice()) {
                    ([_], [block]) => (single_carrier_binding(&outcomes, block.object_id, block.bytes.len()), None),
                    _ => (None, Some(block_in_wal::outcome_block_bindings_with(
                        &record.outcomes, &record.staged_blocks, |block| (block.object_id, block.bytes.len()),
                    ))),
                };
                let names = block_in_wal::ManifestElementNames::new(&record.outcomes);
                let mut packed_hashes = std::collections::BTreeMap::new();
                let mut feature_points = std::collections::BTreeMap::new();
                for row in wants {
                    let (sequence, owner, object, kind, key, field, locator, deleted) = &row.binding;
                    let key = &key.as_ref();
                    if record.sequence != *sequence {
                        return Err(bad("dump contains an unsupported or inconsistent resident binding"));
                    }
                    let address = (*object, *locator);
                    let row = match &bindings {
                        Some(bindings) => bindings.get(&address).copied(),
                        None => (single == Some(address)).then_some(0),
                    }
                        .ok_or_else(|| bad("resident locator has no unique carried block"))?;
                    let block = &record.staged_blocks[row];
                    if *deleted {
                        let name = field.as_deref().ok_or_else(|| bad("tombstone has no element name"))?;
                        // Removal outcomes use the unscoped routing hash. The bucket is already
                        // bound to its encoded tombstone row above.
                        let outcome_bucket = crate::engine::block_routing_bucket(key, 0, u32::MAX);
                        let matches = outcomes.at(locator).filter(|item| {
                            item.deleted && item.meta && item.object_id == *object
                                && item.routing_bucket == outcome_bucket
                                && item.kind.as_str() == *kind
                                && item.object_key == *key
                                && item.element_name.as_deref() == Some(name)
                        }).count();
                        if matches != 1 || block.element_name.as_deref() != Some(name)
                            || !super::container_blocks::tombstone_block(kind, name)
                                .is_some_and(|bytes| bytes.as_slice() == block.bytes.as_ref())
                        {
                            return Err(bad("resident tombstone has no exact WAL outcome and block"));
                        }
                        continue;
                    }
                    let packed = if *kind == "hash" && block.element_name.is_none() {
                        Some(packed_hashes.entry(row).or_insert_with(|| packed_hash_selectors(&block.bytes))
                            .as_ref().ok_or_else(|| bad("invalid packed Hash field inventory"))?)
                    } else {
                        None
                    };
                    let matches_field = if *kind == "feature" {
                        let timestamps = feature_points.entry(row).or_insert_with(|| {
                            let super::state::PackedFeatureBlockDecode::Packed(points) =
                                super::packed_blocks::decode_feature_block_strict(&block.bytes)
                            else {
                                return None;
                            };
                            let mut timestamps = BTreeSet::new();
                            for point in points {
                                if !timestamps.insert(super::packed_blocks::timestamped_element_name(
                                    point.timestamp_ms, None,
                                )) {
                                    return None;
                                }
                            }
                            Some(timestamps)
                        }).as_ref().ok_or_else(|| bad("invalid resident Feature point inventory"))?;
                        block.element_name.is_none()
                            && field.as_deref().is_some_and(|field| timestamps.contains(field))
                    } else { match packed {
                        Some((_, names)) => field.as_deref().is_some_and(|field| names.contains(field)),
                        None => names.matches(
                            block.object_id, &block.element_name, &block.bytes,
                            kind, field.as_deref(),
                        ),
                    }};
                    let score = if *kind == "zset" {
                        let name = field.as_ref().ok_or_else(|| bad("missing resident Zset member"))?;
                        Some(zset_scores.get(&(*object, *locator, name.clone()))
                            .ok_or_else(|| bad("missing resident Zset score"))?)
                    } else {
                        None
                    };
                    let mut matching_items = outcomes.at(locator).filter(|item| {
                        !item.deleted && !item.meta && item.object_id == *object
                            && item.routing_bucket == *owner && item.kind.as_str() == *kind
                            && item.object_key == *key
                            && score.is_none_or(|score| item.value.as_deref() == Some(score.as_slice()))
                            && (*kind != "feature" || item.element_name.is_some())
                            && item.element_name.as_deref().is_none_or(|name| {
                                match packed {
                                    Some((first, _)) => first == name,
                                    // An index entry filed without an element name (every context
                                    // series kind) has no name to compare. Its binding is the exact
                                    // address checked below, still required to be unique.
                                    None => field.as_deref().is_none_or(|field| field == name),
                                }
                            })
                    });
                    let first = matching_items.next();
                    let (matching, duplicates_identical) = matching_items.fold(
                        (usize::from(first.is_some()), true),
                        |(count, identical), item| (count + 1, identical && first == Some(item)),
                    );
                    // Older ListPush filed the same mutation twice. Accept
                    // only that semantically identical historical pair. An
                    // outcome claiming the same address or list position
                    // cannot hide by disagreeing on one filtered attribute.
                    let uniquely_bound = if *kind == "list" {
                        // Every outcome at the address, plus every List outcome naming the same
                        // position elsewhere: the union, so none is counted twice.
                        let candidates = outcomes.at(locator).count()
                            + outcomes.list_named(key, field.as_deref())
                                .filter(|(_, at)| *at != Some(*locator)).count();
                        candidates == matching && (matching == 1 || (matching == 2 && duplicates_identical))
                    } else {
                        matching == 1
                    };
                    if !uniquely_bound || !matches_field {
                        return Err(Status::error("slot_dump_invalid_wal_binding", format!(
                            "resident binding failed for model {kind}: selector={}, matching_outcomes={matching}, carried_selector_valid={matches_field}",
                            if field.is_some() { "named" } else { "whole" },
                        )));
                    }
                }
                drop((outcomes, bindings, packed_hashes, feature_points));
                Ok(frame.into_reusable_buffer())
        }).map_err(|error| match error {
            crate::wal::FrameVisitError::Read(_) => bad("dump contains an unsupported or inconsistent resident binding"),
            crate::wal::FrameVisitError::Visitor(status) => status,
        })?;
        if !complete || requested.next().is_some() { return Err(bad("resident frame is missing")); }
        leases.push(original_source);
        if committed_frames.is_some_and(|frames| frames.len() != commitments.len()
            || frames.iter().zip(commitments.iter()).any(|((expected_id, expected), (id, digest))|
                expected_id != id || digest.as_ref() != Some(expected))) {
            return Err(bad("resident frame commitments differ from verified coverage"));
        }
        let verified_frames = commitments.len();
        let commitments = if hash_frames {
            commitments.into_iter().map(|(log_id, sha256)| DumpWalFrameCommitment {
                log_id, sha256: sha256.expect("image verification computes every frame digest"),
            }).collect()
        } else {
            debug_assert!(commitments.values().all(Option::is_none));
            drop(commitments);
            Vec::new()
        };
        Ok(Some(VerifiedDumpDependencies {
            verified_frames,
            proof: VerifiedDumpWal {
                commitments, floor, store, shard: shard_id, _leases: leases,
                placements: expected_placements, adopt: false, depends: true,
            },
        }))
    }

}

impl TemporalEngine {
    pub(super) fn verify_committed_dump_wal(
        &self, manifest: &BucketDumpManifest, restored: &ShardState, entries: &[LiveBlockEntry],
    ) -> Result<Option<VerifiedDumpWal>, Status> {
        if manifest.version < 4 && manifest.wal_frames.is_empty() {
            return Ok(None);
        }
        if manifest.version != 4
            || manifest.wal_frames.windows(2).any(|pair| pair[0].log_id >= pair[1].log_id)
        {
            return Err(Status::error("slot_dump_invalid_wal_binding", "invalid WAL commitments"));
        }
        let commitments = manifest.wal_frames.iter()
            .map(|frame| (frame.log_id, frame.sha256.clone())).collect();
        self.read_local_dump_wal_dependencies(
            manifest.shard_id, manifest.wal_sequence, restored, entries,
            DumpWalSource::Committed(&commitments),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::{Config, SetConfigRequest};
    use crate::types::{Command, CommandResponse, ExecuteRequest};
    use std::path::Path;

    fn engine_at(root: &Path) -> TemporalEngine {
        TemporalEngine::with_local_dirs(
            1 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
        )
    }

    /// What a completing dump leaves in the shard's index log: the recorded dumped frontier (none
    /// when it was capped to 0) and the routing bucket of every bucket record, oldest first.
    fn recorded_dump_state(engine: &TemporalEngine) -> (Option<(u64, u64)>, Vec<u32>) {
        let log = &engine.index_log_store;
        let mut buckets = Vec::new();
        log.for_each_bucket_dump_record(1, |record| buckets.push(record.routing_bucket)).unwrap();
        (log.dumped_wal_sequence(1).unwrap(), buckets)
    }

    #[test]
    fn atomic_dump_proof_binds_every_record_and_rejects_a_cut_group() {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        let command = |key: &str| Command::StringSet {
            key: key.into(),
            value: vec![7; 64],
        };
        engine.wal_store.append_batch_atomic_recorded(
            1, vec![command("prefix")], true, Vec::new(), Vec::new(),
        ).unwrap();
        let (records, carrier) = engine.wal_store.append_batch_atomic_recorded(
            1, vec![command("a"), command("b")], true, Vec::new(), Vec::new(),
        ).unwrap();
        let id = carrier.unwrap();
        let last = records.last().unwrap();
        let first = records.first().unwrap().sequence;
        let read_carrier = || engine.wal_store.read_frames_with_ends(1, &[id]).unwrap()
            .pop().unwrap().unwrap();
        let (bytes, end) = read_carrier();
        let last_view = crate::wal::decode_dump_wal_record(bytes::Bytes::from(bytes.clone())).unwrap();
        assert_eq!(last_view.sequence, last.sequence);
        assert_eq!(last_view.metadata, last.metadata);
        let (floor, hashes) = verify_dump_atomic_group(
            &engine.wal_store, 1, last.sequence, id, end, &bytes, &last_view, None,
        ).unwrap();
        assert_eq!(floor, first);
        assert_eq!(hashes.len(), 2);
        assert_eq!(hashes[1].log_id, id);
        assert_eq!(hashes[1].sha256, sha256_hex_bytes(&bytes));
        assert!(verify_dump_atomic_group(
            &engine.wal_store, 1, first, id, end, &bytes, &last_view, None,
        ).is_err(), "the carrier must be within the captured anchor");
        let mut wrong = crate::wal::decode_dump_wal_record(bytes::Bytes::from(bytes.clone())).unwrap();
        wrong.metadata.as_mut().unwrap().batch_id = Some(u64::MAX);
        assert!(verify_dump_atomic_group(
            &engine.wal_store, 1, last.sequence, id, end, &bytes, &wrong, None,
        ).is_err(), "an unrelated group cannot prove this carrier");

        let anchor = crate::wal::DurableIndexAnchor::proven_durable_through(1, last.sequence);
        // No value is registered here: say so, as a loaded shard's floor starts unknown.
        engine.wal_store.clear_block_retention_floor(1);
        let report = engine.wal_store.gc_before_sequence(1, last.sequence, &anchor).unwrap();
        assert!(report.records_removed >= 2, "the preceding member must actually be removed");
        let (retained, retained_end) = read_carrier();
        assert_eq!((retained.as_slice(), retained_end), (bytes.as_slice(), end),
                   "the carrier's address and contents survive prefix reclaim");
        assert!(verify_dump_atomic_group(
            &engine.wal_store, 1, last.sequence, id, retained_end, &retained, &last_view, None,
        ).is_err(), "a retained carrier does not prove the missing prefix");
    }

    #[test]
    fn atomic_dump_proof_stops_at_the_physical_end_of_a_packed_carrier() {
        use std::io::{Read, Seek, SeekFrom, Write};
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        let command = |key: &str, mut state: u64| Command::StringSet {
            key: key.into(),
            value: (0..crate::stream_format::BLOCK_SIZE * 3).map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            }).collect(),
        };
        let (records, carrier) = engine.wal_store.append_batch_atomic_recorded(
            1, vec![command("first", 7), command("carrier", 98)], true, Vec::new(), Vec::new(),
        ).unwrap();
        let id = carrier.unwrap();
        let last = records.last().unwrap();
        let (bytes, end) = engine.wal_store.read_frames_with_ends(1, &[id]).unwrap()
            .pop().unwrap().unwrap();
        assert_eq!(bytes.first().copied(), Some(0xB4), "carrier must use packed transport");
        assert!(end.log_id() - id > crate::stream_format::BLOCK_SIZE as u64,
                "packed carrier must cross a footer");
        assert_eq!(end.log_id() - id, bytes.len() as u64, "the reader retains transport bytes");
        let last_view = crate::wal::decode_dump_wal_record(bytes::Bytes::from(bytes.clone())).unwrap();
        assert_eq!(last_view.sequence, last.sequence);
        assert_eq!(last_view.metadata, last.metadata);
        let (next_records, next_carrier) = engine.wal_store.append_batch_atomic_recorded(
            1, vec![command("next-first", 222), command("next-carrier", 444)], true,
            Vec::new(), Vec::new(),
        ).unwrap();
        let next_id = next_carrier.unwrap();
        let next_last = next_records.last().unwrap();
        let (next_bytes, next_end) = engine.wal_store.read_frames_with_ends(1, &[next_id]).unwrap()
            .pop().unwrap().unwrap();
        let next_view = crate::wal::decode_dump_wal_record(bytes::Bytes::from(next_bytes.clone())).unwrap();
        assert_eq!(next_view.sequence, next_last.sequence);
        assert_eq!(next_view.metadata, next_last.metadata);
        let (_, unrelated) = engine.wal_store.append_batch_atomic_recorded(
            1, vec![Command::StringSet { key: "later".into(), value: vec![1] }],
            true, Vec::new(), Vec::new(),
        ).unwrap();
        let unrelated = unrelated.unwrap();
        assert!(unrelated >= next_end.log_id());
        let offset = engine.wal_store.resolve_log_id(1, unrelated).unwrap().unwrap();
        let log = root.path().join("indexes/wals/shard-1.wal.bin");
        let mut writer = std::fs::OpenOptions::new().read(true).write(true).open(log).unwrap();
        writer.seek(SeekFrom::Start(offset)).unwrap();
        writer.write_all(&[0xB4, 0xff, 0xff, 0xff, 0xff]).unwrap();
        writer.sync_all().unwrap();
        let length = writer.metadata().unwrap().len();
        let (floor, hashes) = verify_dump_atomic_group(
            &engine.wal_store, 1, last.sequence, id, end, &bytes, &last_view, None,
        ).unwrap();
        assert_eq!(floor, records[0].sequence);
        assert_eq!(hashes.len(), 2);
        let before = engine.wal_store.stats_without_rescan(1).bytes_read;
        let (next_floor, next_hashes) = verify_dump_atomic_group(
            &engine.wal_store, 1, next_last.sequence, next_id, next_end, &next_bytes, &next_view,
            Some(end),
        ).unwrap();
        let forward_bytes = engine.wal_store.stats_without_rescan(1).bytes_read - before;
        assert_eq!(next_floor, next_records[0].sequence);
        assert_eq!(next_hashes.len(), 2);
        assert!(forward_bytes > 0 && forward_bytes <= next_end.log_id() - end.log_id(),
                "the second proof may only read its interval, got {forward_bytes}");
        assert_eq!(writer.metadata().unwrap().len(), length);
        writer.seek(SeekFrom::Start(offset)).unwrap();
        let mut unchanged = [0; 5];
        writer.read_exact(&mut unchanged).unwrap();
        assert_eq!(unchanged, [0xB4, 0xff, 0xff, 0xff, 0xff]);
    }

    #[test]
    fn atomic_resident_manifest_keeps_the_group_through_reclaim_and_reopen() {
        const CHILD: &str = "TS_TEST_ATOMIC_RESIDENT_DUMP_CHILD";
        const TEST: &str = "engine::dump_wal_dependencies::tests::atomic_resident_manifest_keeps_the_group_through_reclaim_and_reopen";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(CHILD, "1")
                .env("TS_WAL_DATA_ONLY", "0")
                .output().unwrap();
            assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stdout));
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let write = |key: &str, byte| Command::StringSet { key: key.into(), value: vec![byte; 64] };
        assert!(engine.execute(ExecuteRequest { shard_id: 1, command: write("prefix", 1) }).status.ok);
        assert_eq!(engine.materialize_synthetic_blocks(1), 1);
        assert!(engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1, commands: vec![write("first", 2), write("second", 3)],
        }).status.ok);
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        assert_eq!(manifest.version, 4);
        assert_eq!(manifest.wal_frames.len(), 2, "both producer group members must be committed");
        engine.install_bucket_dump_manifest(&manifest).unwrap();
        engine.refresh_wal_retention_floor(1).unwrap();
        let anchor = crate::wal::DurableIndexAnchor::proven_durable_through(1, manifest.wal_sequence);
        let report = engine.wal_store.gc_before_sequence(1, manifest.wal_sequence, &anchor).unwrap();
        assert!(report.records_removed > 0, "the earlier unreferenced prefix must be reclaimed");
        assert_eq!(report.effective_retain_from_sequence, manifest.wal_sequence - 1);
        drop(engine);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        reopened.validate_bucket_dump_manifest(&manifest).unwrap();
        for (key, byte) in [("prefix", 1), ("first", 2), ("second", 3)] {
            let response = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.into() },
            });
            assert!(response.status.ok);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![byte; 64]) });
        }
    }

    #[test]
    fn unused_direct_dump_wal_locator_is_rejected() {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        assert!(engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: "hot".into(), value: vec![5; 64] },
        }).status.ok);
        let (capture, _) = engine.capture_shard_checkpoint(1).unwrap();
        let mut entries = super::super::storage_bucket_internals::collect_live_block_entries(&capture);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].address.block_slab_id(), super::super::HOT_BLOCK_SLAB_ID);
        let rows = engine.wal_store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert_eq!(rows.len(), 1);
        let (id, bytes) = &rows[0];
        let item = crate::wal_record::WalItem::default();
        entries[0].address = crate::wal_record::block_address_from_item(
            *id, bytes.len() as u64, &item,
        ).unwrap();
        let status = engine.read_local_dump_wal_dependencies(
            1, capture.applied_wal_sequence.unwrap(), &capture, &entries, DumpWalSource::PortableCapture,
        ).err().expect("an offset into the current log is not a supported direct item");
        assert_eq!(status.code, "slot_dump_invalid_wal_binding");
        assert!(engine.list_bucket_dump_manifests(1).is_empty());
    }

    #[test]
    fn resident_feature_proof_keeps_the_live_subset_of_each_packed_frame() {
        use super::super::timestamped_series::{TimestampedSeries, TimestampedSeriesWrite};
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let point = |timestamp_ms, value| crate::types::FeaturePoint {
            timestamp_ms, value: vec![value; 64],
        };
        let append = |points| {
            assert!(engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::FeatureAppend { key: "series".into(), points },
            }).status.ok);
        };
        append(vec![point(5, 1), point(9, 2), point(15, 3)]);
        engine.shards.with_state(1, |state| {
            let shard = state.unwrap();
            let series = &shard.features()["series"];
            assert_eq!(series.get(5), series.get(9));
            assert_eq!(series.get(9), series.get(15));
            assert_eq!(series.get(5).unwrap().block_slab_id(), super::super::HOT_BLOCK_SLAB_ID);
        });
        append(vec![point(9, 4)]);
        let (mut invalid, _) = engine.capture_shard_checkpoint(1).unwrap();
        let series = invalid.features_mut().get_mut("series").unwrap();
        let address = series.get(5).unwrap().clone();
        assert_ne!(series.get(9), Some(&address));
        series.clear(5);
        series.set(500, address);
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&invalid);
        let status = engine.read_local_dump_wal_dependencies(
            1, invalid.applied_wal_sequence.unwrap(), &invalid, &entries, DumpWalSource::PortableCapture,
        ).err().expect("a live timestamp must belong to the claimed carried frame");
        assert_eq!(status.code, "slot_dump_invalid_wal_binding");
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        assert_eq!(manifest.version, 4);
        assert_eq!(manifest.wal_frames.len(), 2);
        let captured_points = engine.shards.with_state(1, |state| {
            state.unwrap().features()["series"].points()
                .map(|(at, address)| (at, address.clone())).collect::<Vec<_>>()
        });
        engine.install_bucket_dump_manifest(&manifest).unwrap();
        engine.shards.with_state(1, |state| {
            assert_eq!(state.unwrap().features()["series"].points()
                .map(|(at, address)| (at, address.clone())).collect::<Vec<_>>(),
                captured_points, "install keeps the captured page of each live timestamp");
        });
        drop(engine);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        reopened.shards.with_state(1, |state| {
            assert_eq!(state.unwrap().features()["series"].points()
                .map(|(at, address)| (at, address.clone())).collect::<Vec<_>>(),
                captured_points, "reopen cannot choose a stale packed page by generation");
        });
        let response = reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::FeatureQuery {
                key: "series".into(), start_ms: 0, end_ms: 999, count: None,
            },
        });
        assert!(response.status.ok);
        assert_eq!(response.response, CommandResponse::FeaturePoints {
            points: vec![point(5, 1), point(9, 4), point(15, 3)],
        });
    }

    #[test]
    fn resident_zset_proof_rejects_wrong_score_for_the_same_member_and_page() {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let member = vec![0xff, 0, 7];
        assert!(engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::ZSetAdd {
                key: "rank".into(), member: member.clone(), score: -7.5,
            },
        }).status.ok);
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        assert_eq!(manifest.version, 4);
        engine.validate_bucket_dump_manifest(&manifest).unwrap();
        let (mut capture, _) = engine.capture_shard_checkpoint(1).unwrap();
        let address = capture.bucket_index.zsets.get("rank").unwrap()[&member].1.clone();
        assert_eq!(address.block_slab_id(), super::super::HOT_BLOCK_SLAB_ID);
        let score = super::super::execute_on_shard::zset_score_bits(4.25);
        let name = super::super::execute_on_shard::zset_element_name(&member);
        super::super::recorded_map::install_element::<super::super::recorded_map::ZSetKind>(
            &mut capture, 1, "rank", Some(name), member.clone(), (score, address.clone()),
            false, address,
        );
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&capture);
        let status = engine.verify_committed_dump_wal(&manifest, &capture, &entries).err()
            .expect("same member and page cannot authorize a different durable score");
        assert_eq!(status.code, "slot_dump_invalid_wal_binding");
        engine.install_bucket_dump_manifest(&manifest).unwrap();
        drop(engine);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        let answer = reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::ZSetScore { key: "rank".into(), member },
        });
        assert!(answer.status.ok);
        assert_eq!(answer.response, CommandResponse::Bytes { value: Some(b"-7.5".to_vec()) });
    }

    #[test]
    fn resident_hash_tombstone_is_portable_without_its_wal_payload() {
        use super::super::storage_bucket_internals::{collect_live_block_entries, StoredModelKind};
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        for command in [
            Command::HashSet { key: "gone".into(), field: "member".into(), value: vec![7; 64] },
            Command::HashDelete { key: "gone".into(), field: "member".into() },
        ] {
            assert!(engine.execute(ExecuteRequest { shard_id: 1, command }).status.ok);
        }
        let owner = engine.routing_bucket_for_key(1, "gone");
        let durable = engine.create_bucket_dump_manifest(1, [owner]).unwrap();
        assert_eq!(durable.wal_frames.len(), 1);
        let durable_id = durable.manifest_id.clone();
        let manifest = engine.portable_bucket_dump_manifest(durable).unwrap();
        assert_ne!(manifest.manifest_id, durable_id);
        // A dump writes no manifest file, so the durable form is the in-memory value above (one
        // frame, asserted before the export); the export is what must carry none.
        assert!(engine.list_bucket_dump_manifests(1).is_empty(), "CONTROL: a dump left a manifest file");
        assert_eq!(manifest.version, 4);
        assert!(manifest.wal_frames.is_empty());
        assert_eq!(manifest.block_slab_ids, [super::super::HOT_BLOCK_SLAB_ID]);
        let mut capture = super::super::decode_index_bytes(crate::engine::installable_image(&manifest).unwrap()).unwrap();
        assert!(capture.wal_resident_blocks.is_empty());
        let entries = collect_live_block_entries(&capture);
        assert_eq!(entries.len(), 1);
        let marker = &entries[0];
        assert!(marker.deleted && marker.filed_bucket() == Some(owner));
        {
            let mut node = capture.bucket_index.bucket_map.get_mut(&owner).unwrap();
            let row = node.tombstone_element_at(&marker.address).unwrap();
            assert_eq!(row.element_name.as_ref(), "member");
            node.forget_tombstone_element(&marker.object_key, marker.kind, "member");
            node.record_tombstone_element(&marker.object_key, StoredModelKind::Set, "member", &marker.address);
        }
        let invalid = engine.verify_committed_dump_wal(&manifest, &capture, &entries)
            .err().expect("the address cannot attest a different deleted model");
        assert_eq!(invalid.code, "slot_dump_invalid_wal_binding");
        {
            let mut node = capture.bucket_index.bucket_map.get_mut(&owner).unwrap();
            node.forget_tombstone_element(&marker.object_key, StoredModelKind::Set, "member");
            let shifted = crate::block_store::ElementEntry::try_from_parts(
                marker.address.block_slab_id(), marker.address.offset() + 1,
                marker.address.length(), None, None,
            ).unwrap();
            node.record_tombstone_element(&marker.object_key, marker.kind, "member", &shifted);
        }
        assert!(engine.verify_committed_dump_wal(&manifest, &capture, &entries).is_err());
        let foreign_root = tempfile::tempdir().unwrap();
        let foreign = engine_at(foreign_root.path());
        foreign.load_shard(1);
        assert_eq!(foreign.wal_store.stats_without_rescan(1).last_sequence, 0);
        foreign.validate_bucket_dump_manifest(&manifest).unwrap();
        foreign.install_bucket_dump_manifest(&manifest).unwrap();
        assert_eq!(foreign.persisted_images_wal_floor(1).unwrap(), None);
        drop(foreign);
        let reopened = engine_at(foreign_root.path());
        reopened.load_shard(1);
        let response = reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::HashGet { key: "gone".into(), field: "member".into() },
        });
        assert!(response.status.ok);
        assert_eq!(response.response, CommandResponse::Bytes { value: None });
        let (capture, _) = reopened.capture_shard_checkpoint(1).unwrap();
        assert!(collect_live_block_entries(&capture).iter().any(|entry| {
            entry.object_key.as_ref() == "gone" && entry.deleted
                && super::super::live_block_key(&entry.address) == super::super::live_block_key(&marker.address)
        }));

        assert!(engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: "stays".into(), value: vec![4; 64] },
        }).status.ok);
        let durable_mixed = engine.create_bucket_dump_manifest(1, []).unwrap();
        assert_eq!(durable_mixed.wal_frames.len(), 2);
        let mut mixed = engine.portable_bucket_dump_manifest(durable_mixed).unwrap();
        assert_eq!(mixed.version, 4);
        assert_eq!(mixed.wal_frames.len(), 1, "only the live String frame is required");
        reopened.validate_bucket_dump_manifest(&mixed).unwrap_err();
        let state = super::super::decode_index_bytes(&mixed.index_bytes).unwrap();
        let entries = collect_live_block_entries(&state);
        mixed.wal_frames.clear();
        assert!(engine.verify_committed_dump_wal(&mixed, &state, &entries).is_err());
    }

    /// A batch files many resident blocks in ONE record. Binding them used to filter the record's
    /// whole outcome list once per block, 256 x 256 for a 256-command batch. Each block now
    /// examines only the outcomes at its own address, so the work is the batch size, not its square.
    #[test]
    fn a_batch_record_binds_its_blocks_in_work_linear_in_the_batch() {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        const N: usize = 256;
        let result = engine.batch_execute(crate::types::BatchExecuteRequest {
            shard_id: 1,
            commands: (0..N).map(|i| Command::StringSet {
                key: format!("key-{i:04}"), value: vec![i as u8; 64],
            }).collect(),
        });
        assert!(result.status.ok, "{result:?}");
        let (records, _) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        let widest = records.iter().map(|(_, record)| record.outcomes.len()).max().unwrap();
        assert!(widest >= N, "the batch must land as one wide record, widest was {widest}");
        let total_outcomes: usize = records.iter().map(|(_, record)| record.outcomes.len()).sum();

        take_outcomes_examined();
        block_in_wal::take_manifest_naming_outcomes();
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        let examined = take_outcomes_examined();
        let naming = block_in_wal::take_manifest_naming_outcomes();
        assert!(!manifest.wal_frames.is_empty(), "the values are WAL-resident, so the dump binds them");
        // At least each block's own outcome; far below the N x N of a per-block scan.
        assert!(examined >= N, "examined {examined}: some resident block was never bound");
        assert!(examined <= 2 * N, "examined {examined} outcomes for {N} blocks: not linear");
        assert!((N..=total_outcomes).contains(&naming),
            "manifest naming scanned {naming} outcomes for {total_outcomes} available outcomes");
    }

    /// A context event's index entry carries no element name, while its WAL outcome names the event.
    /// The dump binds it by exact address and still requires exactly one outcome there: a second
    /// outcome at the same address, or none at it, is refused.
    #[test]
    fn a_nameless_context_entry_binds_by_exact_address_and_only_once() {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let result = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextWriteEvent {
                tenant_hash: 7, node_hash: 42, first_write_only: true, cold_storage: false,
                event: Box::new(crate::types::ContextEvent {
                    event_id_hash: 1, event_time_ms: 1001, ingestion_time_ms: 1001, kind: 1,
                    event_type: 1, actor_hash: 42, status: 1, valid_until_ms: 0, confidence: 1.0,
                    importance: 1.0, text: "event-1".into(), source_ref: "source-1".into(),
                    related_node_hashes: vec![], compact_attrs: vec![], vector: vec![],
                    embedding_model_hash: 0,
                }),
            },
        });
        assert!(result.status.ok, "{result:?}");
        let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        let (old_id, old) = records.iter()
            .find(|(_, record)| record.outcomes.iter().any(|item| item.kind == "context_event"))
            .expect("the event write filed a context_event outcome");
        let event = old.outcomes.iter().find(|item| item.kind == "context_event").unwrap().clone();
        assert!(event.element_name.is_some(), "the outcome names the event");

        // The fixed binding: the nameless entry binds to the named outcome at its address.
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        let mut snapshot = super::super::decode_index_bytes(
            crate::engine::installable_image(&manifest).unwrap(),
        ).unwrap();
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&snapshot);
        assert!(entries.iter().any(|entry| entry.kind.as_str() == "context_event"
            && entry.element_name.is_none()), "the index files the event without a name");

        let mut rebind = |outcomes: Vec<crate::wal::WalOutcomeItem>| {
            let (record, id) = engine.wal_store.append_batch_as_one_record_at(
                1, outcomes, old.staged_blocks.clone(), true,
            ).unwrap();
            for placement in snapshot.wal_resident_blocks.values_mut() {
                if placement.log_id == *old_id {
                    placement.log_id = id;
                    placement.sequence = record.sequence;
                }
            }
            let result = engine.read_local_dump_wal_dependencies(
                1, record.sequence, &snapshot, &entries, DumpWalSource::PortableCapture,
            );
            for placement in snapshot.wal_resident_blocks.values_mut() {
                if placement.log_id == id {
                    placement.log_id = *old_id;
                    placement.sequence = old.sequence;
                }
            }
            result
        };
        // Control: the same outcomes re-filed still bind, so a refusal below is the planted fault.
        assert!(rebind(old.outcomes.clone()).unwrap().is_some());
        // Two outcomes at the one address: ambiguous, refused.
        let mut doubled = old.outcomes.clone();
        doubled.push(event.clone());
        let refused = rebind(doubled).err().expect("invalid WAL outcome must be refused");
        assert_eq!(refused.code, "slot_dump_invalid_wal_binding");
        // A second outcome at the address under ANOTHER name is just as ambiguous.
        let mut renamed = event.clone();
        renamed.element_name = Some(format!("{:032x}", 2));
        let mut doubled = old.outcomes.clone();
        doubled.push(renamed);
        assert_eq!(rebind(doubled).err().expect("invalid WAL outcome must be refused").code, "slot_dump_invalid_wal_binding");
        // No outcome at the address: refused.
        let moved: Vec<_> = old.outcomes.iter().cloned().map(|mut item| {
            if item.kind == "context_event" {
                let address = item.resolved_address().unwrap();
                item.address = Some(crate::block_store::ElementEntry::try_from_parts(
                    address.block_slab_id(), address.offset() + 1, address.length(), None, None,
                ).unwrap());
            }
            item
        }).collect();
        assert_eq!(rebind(moved).err().expect("invalid WAL outcome must be refused").code, "slot_dump_invalid_wal_binding");
    }

    #[test]
    fn resident_list_push_files_one_outcome_and_old_identical_pairs_still_bind() {
        let root = tempfile::tempdir().unwrap();
        let engine = engine_at(root.path());
        engine.load_shard(1);
        assert!(engine.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        for (member, left) in [(vec![1, 0], false), (vec![0xff, 0], true)] {
            assert!(engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::ListPush { key: "list".into(), member, left },
            }).status.ok);
        }
        let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(records.len(), 2);
        for (_, record) in &records {
            assert_eq!(record.outcomes.len(), 1);
            assert_eq!(record.staged_blocks.len(), 1);
        }
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        assert_eq!(manifest.version, 4);
        assert_eq!(manifest.wal_frames.len(), 2);
        engine.install_bucket_dump_manifest(&manifest).unwrap();
        drop(engine);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        let result = reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::ListRange { key: "list".into(), start: 0, stop: -1 },
        });
        assert!(result.status.ok);
        assert_eq!(result.response, CommandResponse::Members { members: vec![vec![0xff, 0], vec![1, 0]] });

        let old = &records[0].1;
        let item = &old.outcomes[0];
        let (record, id) = reopened.wal_store.append_batch_as_one_record_at(
            1, vec![item.clone(), item.clone()], old.staged_blocks.clone(), true,
        ).unwrap();
        let mut snapshot = super::super::decode_index_bytes(crate::engine::installable_image(&manifest).unwrap()).unwrap();
        let placement = super::super::block_in_wal::wal_resident_key(item.object_id, item.element_name.as_deref());
        snapshot.wal_resident_blocks.get_mut(&placement).unwrap().sequence = record.sequence;
        snapshot.wal_resident_blocks.get_mut(&placement).unwrap().log_id = id;
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&snapshot);
        assert!(reopened.read_local_dump_wal_dependencies(
            1, record.sequence, &snapshot, &entries, DumpWalSource::PortableCapture,
        ).unwrap().is_some());
        let mut conflicting = Vec::new();
        for change in 0..10 {
            let mut altered = item.clone();
            match change {
                0 => altered.ttl = Some(91),
                1 => altered.value = Some(vec![91]),
                2 => altered.element_name = Some("8000000000000010".into()),
                3 => altered.routing_bucket ^= 1,
                4 => altered.object_id ^= 1,
                5 => altered.deleted = true,
                6 => altered.meta = true,
                7 => altered.kind = "hash".into(),
                8 => altered.object_key = "different".into(),
                9 => {
                    let address = altered.resolved_address().unwrap();
                    altered.address = Some(crate::block_store::ElementEntry::try_from_parts(
                        address.block_slab_id(), address.offset() + 1, address.length(), None, None,
                    ).unwrap());
                }
                _ => unreachable!(),
            }
            conflicting.push(vec![item.clone(), altered]);
        }
        conflicting.push(vec![item.clone(), item.clone(), item.clone()]);
        for (case, outcomes) in conflicting.into_iter().enumerate() {
            let (record, id) = reopened.wal_store.append_batch_as_one_record_at(
                1, outcomes, old.staged_blocks.clone(), true,
            ).unwrap();
            snapshot.wal_resident_blocks.get_mut(&placement).unwrap().sequence = record.sequence;
            snapshot.wal_resident_blocks.get_mut(&placement).unwrap().log_id = id;
            assert!(reopened.read_local_dump_wal_dependencies(
                1, record.sequence, &snapshot, &entries, DumpWalSource::PortableCapture,
            ).is_err(), "invalid List outcome case {case} must be rejected");
        }
    }

    #[test]
    fn periodic_string_dump_keeps_the_wal_frame_and_writes_no_blocks() {
        use crate::data_node::{DataNodeRuntime, DataNodeRuntimeOptions, StorageManagerOptions};
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.wal_store.disable_background_flush_for_test();
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        assert!(source.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: "selected".into(), value: vec![7; 64] },
        }).status.ok);
        let resident = source.shards.with_state(1, |state| {
            state.unwrap().string_address("selected").unwrap()
        });
        assert!(crate::wal_record::is_wal_resident(resident.block_slab_id()));
        let resident_sequence = super::super::block_in_wal::min_registered_sequence(
            &source.block_store, 1, &source.wal_store,
        ).expect("the actual String frame must have a live registration");
        assert!(resident_sequence > 0);
        let runtime = DataNodeRuntime::new_without_workers_with_options(source.clone(), DataNodeRuntimeOptions {
            worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
        });
        let mut options = StorageManagerOptions::default();
        options.max_dump_buckets_per_round = 1;
        options.min_undumped_wal_bytes = 1;
        options.min_undumped_wal_records = 0;
        let before = source.block_store.stats();
        let result = runtime.run_wal_reclaim_slot_for_test(1, &options);
        let after = source.block_store.stats();
        assert!(result.status.ok && result.wal_reclaim_round.dumped);
        assert_eq!(result.wal_reclaim_round.moved_blocks, 0);
        assert_eq!((before.writes, before.bytes_written), (after.writes, after.bytes_written));
        source.shards.with_state(1, |state| {
            assert_eq!(state.unwrap().string_address("selected"), Some(resident));
        });
        // The dump left one bucket record, for the string's bucket, and a frontier that stays below
        // the log frame the string still lives in (a frontier capped to 0 reads back as none).
        let recorded = recorded_dump_state(&source);
        assert_eq!(recorded.1, [source.routing_bucket_for_key(1, "selected")]);
        let floor = source.wal_store.block_retention_floor(1);
        let floor_sequence = floor.expect("the string's log frame must pin a retention floor");
        let frontier = recorded.0.map_or(0, |(wal_sequence, _)| wal_sequence);
        // The retained floor can conservatively be zero before root discovery. It is not
        // the String's frame identity; the live registration above supplies that sequence.
        assert!(floor_sequence <= resident_sequence);
        assert!(frontier < resident_sequence,
            "the frontier {frontier} reaches the string's frame at {resident_sequence}");
        let durable = crate::wal::DurableIndexAnchor::proven_durable_through(1, frontier);
        let requested = source.wal_store.stats_without_rescan(1).last_sequence.saturating_add(1);
        let reclaim = source.wal_store.gc_before_sequence(1, requested, &durable).unwrap();
        assert_eq!(reclaim.records_removed, 0, "a retained String's frame was reclaimed");
        source.cache.invalidate_shard(1).unwrap();
        let read = source.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: "selected".into() },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![7; 64]) });
        for _ in 0..32 {
            let idle = runtime.run_wal_reclaim_slot_for_test(1, &options);
            assert!(idle.status.ok);
            assert!(!idle.wal_reclaim_round.dumped);
            assert_eq!(idle.wal_reclaim_round.moved_blocks, 0);
            assert!(idle.skipped_stages.iter().any(|stage| stage == "reclaim_wal_no_pressure"));
        }
        assert_eq!(recorded_dump_state(&source), recorded, "an idle round wrote a record or moved the frontier");
        assert_eq!(source.wal_store.block_retention_floor(1), floor);
        let idle_after = source.block_store.stats();
        assert_eq!((after.writes, after.bytes_written), (idle_after.writes, idle_after.bytes_written));
        // The inline stage needs no queue worker holding the original engine and its WAL lock.
        drop(runtime);
        drop(source);
        let reopened = engine_at(root.path());
        reopened.wal_store.disable_background_flush_for_test();
        reopened.load_shard(1);
        // The bucket record and the recorded frontier survive the reopen.
        assert_eq!(recorded_dump_state(&reopened), recorded);
        let got = reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: "selected".into() },
        });
        assert!(got.status.ok);
        assert_eq!(got.response, CommandResponse::Bytes { value: Some(vec![7; 64]) });

        let previous_tail = reopened.wal_store.stats_without_rescan(1).last_sequence;
        let write = reopened.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "later".into(), value: vec![9; 64] },
        });
        assert!(write.status.ok, "{:?}", write.status);
        reopened.shards.with_state(1, |state| {
            let later = state.unwrap().string_address("later").unwrap();
            assert!(crate::wal_record::is_wal_resident(later.block_slab_id()));
        });
        let flush = reopened.wal_store.flush(1).unwrap();
        assert!(flush.synced && flush.last_sequence > previous_tail, "{previous_tail} {flush:?}");
        assert!(
            super::super::block_in_wal::min_registered_sequence(&reopened.block_store, 1, &reopened.wal_store)
                .is_some_and(|floor| floor < flush.last_sequence),
            "the earlier block must pin a sequence before the durable tail",
        );
        let runtime = DataNodeRuntime::new_without_workers_with_options(reopened.clone(), DataNodeRuntimeOptions {
            worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
        });
        let next = runtime.run_wal_reclaim_slot_for_test(1, &options);
        assert!(next.status.ok && next.wal_reclaim_round.dumped, "{next:?}");
        // A LOG-STAGE DUMP MOVES NO STRING: both values stay in their log records, and the
        // log-piece relocation is what moves them.
        assert_eq!(next.wal_reclaim_round.moved_blocks, 0);
        reopened.shards.with_state(1, |state| {
            let shard = state.unwrap();
            let earlier = shard.string_address("selected").unwrap();
            let later = shard.string_address("later").unwrap();
            assert!(crate::wal_record::is_wal_resident(earlier.block_slab_id()));
            assert!(crate::wal_record::is_wal_resident(later.block_slab_id()));
        });
        reopened.cache.invalidate_shard(1).unwrap();
        for (key, value) in [("selected", 7), ("later", 9)] {
            let got = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.into() },
            });
            assert!(got.status.ok);
            assert_eq!(got.response, CommandResponse::Bytes { value: Some(vec![value; 64]) });
        }
    }

    #[test]
    fn resident_create_refuses_unbound_capture_without_advancing_dump() {
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let put = |field: &str, value| {
            assert!(source.execute(ExecuteRequest {
                shard_id: 1, command: Command::HashSet {
                    key: "selected".into(), field: field.into(), value: vec![value; 64],
                },
            }).status.ok);
        };
        put("base", 1);
        let owner = source.routing_bucket_for_key(1, "selected");
        let base = source.create_bucket_dump_manifest(1, [owner]).unwrap();
        assert_eq!(base.version, 4);
        // CONTROL: a completing dump of another bucket appends exactly one bucket record, so the
        // snapshot taken below is not an empty log compared with itself.
        assert!(source.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringSet { key: "other".into(), value: vec![5; 64] },
        }).status.ok);
        let other = source.routing_bucket_for_key(1, "other");
        assert_ne!(other, owner);
        source.create_bucket_dump_manifest_and_clear(1, [other], true).unwrap();
        assert_eq!(recorded_dump_state(&source).1, [other]);
        put("pending", 2);
        let object = stable_block_object_id(1, "hash", "selected");
        let folded = block_in_wal::wal_resident_key(object, Some("pending"));
        let before_dirty = source.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let placement = shard.wal_resident_blocks.get_mut(&folded)
                .expect("test must corrupt a real resident placement");
            placement.log_id = base.wal_frames[0].log_id;
            shard.dirty_objects.bucket_counts().collect::<Vec<_>>()
        });
        assert!(!before_dirty.is_empty());
        let bytes = source.wal_store.undumped_len_since_dump(1);
        let objects = source.wal_store.undumped_objects_since_dump(1);
        assert!(bytes > 0);
        // What a refused dump must not move: the recorded frontier, the bucket records and the index
        // log's last sequence (which counts a record queued but not yet written).
        let log_state = |engine: &TemporalEngine| {
            (recorded_dump_state(engine), engine.index_log_store.last_sequence_unflushed(1))
        };
        let before = log_state(&source);
        let served_index = std::fs::read(source.index_path(1)).ok();
        let error = source.create_bucket_dump_manifest(1, [owner]).unwrap_err();
        assert_eq!(error.code, "slot_dump_invalid_wal_binding");
        assert_eq!(source.wal_store.undumped_len_since_dump(1), bytes);
        assert_eq!(source.wal_store.undumped_objects_since_dump(1), objects);
        assert_eq!(log_state(&source), before, "a refused dump wrote to the index log");
        assert_eq!(std::fs::read(source.index_path(1)).ok(), served_index);
        source.shards.with_state(1, |state| {
            let after_dirty = state.unwrap().dirty_objects.bucket_counts().collect::<Vec<_>>();
            assert_eq!(after_dirty, before_dirty);
        });
        source.validate_bucket_dump_manifest(&base).unwrap();
        let read = source.execute(ExecuteRequest {
            shard_id: 1, command: Command::HashGet {
                key: "selected".into(), field: "base".into(),
            },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![1; 64]) });
    }

    #[test]
    fn resident_hash_frames_are_verified_without_registry_mutation() {
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        for (field, value) in [("old", 1), ("old", 2), ("second", 3)] {
            assert!(source.execute(ExecuteRequest { shard_id: 1, command: Command::HashSet {
                key: "selected".into(), field: field.into(), value: vec![value; 64],
            }}).status.ok);
        }
        assert!(source.execute(ExecuteRequest { shard_id: 1, command: Command::SeenCheck {
            key: "window".into(), member: b"member".to_vec(), window_ms: 3_600_000,
        }}).status.ok);
        assert!(source.execute(ExecuteRequest { shard_id: 1, command: Command::CommonExpire {
            key: "selected".into(), ttl_ms: 3_600_000,
        }}).status.ok);
        let owner = source.routing_bucket_for_key(1, "selected");
        let manifest = source.create_bucket_dump_manifest(1, [owner]).unwrap();
        assert_eq!(manifest.version, 4);
        assert_eq!(manifest.wal_frames.len(), 2);
        source.validate_bucket_dump_manifest(&manifest).unwrap();
        let state = crate::engine::decode_index_bytes(crate::engine::installable_image(&manifest).unwrap()).unwrap();
        let entries = crate::engine::storage_bucket_internals::collect_live_block_entries(&state);
        let mut commitments = std::collections::BTreeMap::new();
        for field in ["old", "second"] {
            let object = stable_block_object_id(1, "hash", "selected");
            let folded = block_in_wal::wal_resident_key(object, Some(field));
            let log_id = state.wal_resident_blocks[&folded].log_id;
            let frame = source.wal_store.read_frames_at_log_ids(1, &[log_id]).unwrap()
                .pop().flatten().expect("published resident frame");
            commitments.insert(log_id, sha256_hex_bytes(&frame));
        }
        assert!(!commitments.is_empty());
        let count = source.registration_count_for_test(1);
        let verified = source.read_local_dump_wal_dependencies(
            1, manifest.wal_sequence, &state, &entries, DumpWalSource::Committed(&commitments),
        ).unwrap().expect("resident dump must hold a WAL lease");
        assert!(verified.floor > 0);
        assert_eq!(source.registration_count_for_test(1), count);
        drop(verified);
        let mut changed = commitments.clone();
        changed.values_mut().next().unwrap().push('0');
        assert!(source.read_local_dump_wal_dependencies(
            1, manifest.wal_sequence, &state, &entries, DumpWalSource::Committed(&changed),
        ).is_err());
        let foreign_root = tempfile::tempdir().unwrap();
        let foreign = engine_at(foreign_root.path());
        assert!(foreign.read_local_dump_wal_dependencies(
            1, manifest.wal_sequence, &state, &entries, DumpWalSource::Committed(&commitments),
        ).is_err());
        assert_eq!(foreign.registration_count_for_test(1), 0);
        let status = foreign.install_bucket_dump_manifest(&manifest).unwrap_err();
        assert_eq!(status.code, "slot_dump_invalid_wal_binding");
        assert!(foreign.list_bucket_dump_manifests(1).is_empty());
        assert!(!foreign.index_path(1).exists());
        foreign.load_shard(1);
        assert!(foreign.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        for field in ["old", "old", "second"] {
            assert!(foreign.execute(ExecuteRequest { shard_id: 1, command: Command::HashSet {
                key: "selected".into(), field: field.into(), value: vec![9; 64],
            }}).status.ok);
        }
        foreign.wal_store.flush(1).unwrap();
        for (&id, expected) in &commitments {
            let bytes = foreign.wal_store.read_frames_at_log_ids(1, &[id]).unwrap()
                .pop().flatten().expect("same-shaped foreign frame exists at the same log ID");
            crate::wal::decode_wal_line(&bytes).unwrap();
            assert_ne!(sha256_hex_bytes(&bytes), *expected);
        }
        let status = foreign.install_bucket_dump_manifest(&manifest).unwrap_err();
        assert_eq!(status.code, "slot_dump_invalid_wal_binding");
        assert!(foreign.list_bucket_dump_manifests(1).is_empty());
        let value = foreign.execute(ExecuteRequest { shard_id: 1, command: Command::HashGet {
            key: "selected".into(), field: "second".into(),
        }});
        assert_eq!(value.response, CommandResponse::Bytes { value: Some(vec![9; 64]) });
        let mut wrong = manifest.clone();
        wrong.wal_frames[0].sha256.replace_range(..1, "f");
        if wrong.wal_frames == manifest.wal_frames {
            wrong.wal_frames[0].sha256.replace_range(..1, "0");
        }
        wrong.dump_generation_id = crate::engine::bucket_dump_io::bucket_dump_generation_id(&wrong);
        wrong.checksum = crate::engine::bucket_dump_io::bucket_dump_manifest_checksum(&wrong).unwrap();
        assert_eq!(source.install_bucket_dump_manifest(&wrong).unwrap_err().code,
                   "slot_dump_invalid_wal_binding");
        source.install_bucket_dump_manifest(&manifest).unwrap();
        source.refresh_wal_retention_floor(1).unwrap();
        let anchor = crate::wal::DurableIndexAnchor::proven_durable_through(1, manifest.wal_sequence);
        let report = source.wal_store.gc_before_sequence(1, manifest.wal_sequence, &anchor).unwrap();
        assert!(report.records_removed > 0, "test must reclaim an eligible prefix");
        drop(source);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        for (field, value) in [("old", 2), ("second", 3)] {
            let response = reopened.execute(ExecuteRequest { shard_id: 1, command: Command::HashGet {
                key: "selected".into(), field: field.into(),
            }});
            assert!(response.status.ok);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![value; 64]) });
        }
        reopened.shards.with_state(1, |state| {
            let shard = state.unwrap();
            assert!(shard.seen.contains_key("window"));
            assert!(shard.expires_at_ms().contains_key("selected"));
        });
        let base = reopened.index_path(1);
        let original = std::fs::read(&base).unwrap();
        drop(reopened);
        let wal = root.path().join("indexes/wals/shard-1.wal.bin");
        let file = std::fs::OpenOptions::new().write(true).open(wal).unwrap();
        file.set_len(file.metadata().unwrap().len() / 2).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let torn = engine_at(root.path());
        let result = torn.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, start_routing_bucket: 0, end_routing_bucket: u32::MAX,
            load_version: 0, readonly: false, table_name: String::new(),
            local_node_id: None, shard_uri: String::new(),
        });
        // A dump leaves no manifest to bind the log, so a torn log is refused where the load registers
        // each resident block it replays, not at a manifest check.
        assert!(!result.status.ok, "a torn log must refuse the load");
        assert_eq!(result.status.code, "wal_resident_block_missing");
        torn.shards.with_state(1, |state| assert!(state.is_none()));
        assert_eq!(std::fs::read(base).unwrap(), original);
    }

    #[test]
    fn committed_packed_hash_checks_each_field_and_reopens_exactly() {
        use crate::types::{BatchHashMultiSetRequest, BatchHashMultiSetRow, BatchHashMultiSetValue};
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let (response, completed) = source.batch_execute_shared_hash_rows(BatchHashMultiSetRequest {
            shard_id: 1, fields: vec!["a".into(), "b".into()],
            rows: vec![BatchHashMultiSetRow("packed".into(), vec![
                BatchHashMultiSetValue(vec![1; 64]), BatchHashMultiSetValue(vec![2; 64]),
            ])], ttl_ms: None,
        });
        assert!(response.status.ok);
        assert_eq!(completed, ["packed"]);
        let owner = source.routing_bucket_for_key(1, "packed");
        source.shards.with_state(1, |state| {
            let shard = state.unwrap();
            let fields = shard.bucket_index.hashes.get("packed").unwrap();
            let a = super::super::live_block_key(fields.get("a").unwrap());
            let b = super::super::live_block_key(fields.get("b").unwrap());
            assert_eq!(a, b, "the two fields must share a carried page");
            let object = super::super::stable_block_object_id(1, "hash", "packed");
            let address_key = super::super::block_in_wal::wal_resident_address_key(object, a);
            assert!(shard.wal_resident_blocks.contains_key(&address_key),
                    "the shared Hash writer must persist the address-folded placement");
        });
        let manifest = source.create_bucket_dump_manifest(1, [owner]).unwrap();
        assert_eq!(manifest.version, 4, "packed positive control must prove every field");
        assert_eq!(manifest.wal_frames.len(), 1);
        source.install_bucket_dump_manifest(&manifest).unwrap();
        drop(source);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        for (field, value) in [("a", 1), ("b", 2)] {
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::HashGet { key: "packed".into(), field: field.into() },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![value; 64]) });
        }
    }

    #[test]
    fn mixed_released_packed_dump_preserves_ttl_tombstones_and_encoded_inventory() {
        use crate::types::{BatchHashMultiSetRequest, BatchHashMultiSetRow, BatchHashMultiSetValue};
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        for (key, value) in [("released-scalar", 8), ("deleted-scalar", 9)] {
            assert!(source.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![value; 64] },
            }).status.ok);
        }
        assert_eq!(source.materialize_synthetic_blocks(1), 2);
        assert!(source.execute(ExecuteRequest {
            shard_id: 1, command: Command::CommonDelete { key: "deleted-scalar".into() },
        }).status.ok);
        let (response, completed) = source.batch_execute_shared_hash_rows(BatchHashMultiSetRequest {
            shard_id: 1, fields: vec!["a".into(), "b".into()],
            rows: vec![BatchHashMultiSetRow("packed".into(), vec![
                BatchHashMultiSetValue(vec![1; 64]), BatchHashMultiSetValue(vec![2; 64]),
            ])], ttl_ms: Some(3_600_000),
        });
        assert!(response.status.ok);
        assert_eq!(completed, ["packed"]);
        let owner = source.routing_bucket_for_key(1, "packed");
        let released = source.routing_bucket_for_key(1, "released-scalar");
        // Publish the scalar bucket for release without covering the packed
        // owner whose separate generation will be installed below.
        let clean = source.create_bucket_dump_manifest(1, [released]).unwrap();
        source.clear_dumped_bucket_dirty_state(1, &clean);
        source.shards.with_state_mut(1, |state| {
            let outcome = super::super::storage_bucket_internals::release_bucket_blocks(
                state.unwrap(), &[released],
            );
            assert_eq!(outcome.released_buckets, [released]);
        });
        assert_ne!(owner, released);
        source.shards.with_state(1, |state| {
            let shard = state.unwrap();
            let fields = shard.bucket_index.hashes.get("packed").unwrap();
            let a = super::super::live_block_key(fields.get("a").unwrap());
            let b = super::super::live_block_key(fields.get("b").unwrap());
            assert_eq!(a, b, "the two fields must share a carried page");
            let object = super::super::stable_block_object_id(1, "hash", "packed");
            let address_key = super::super::block_in_wal::wal_resident_address_key(object, a);
            assert!(shard.wal_resident_blocks.contains_key(&address_key),
                    "the shared Hash writer must persist the address-folded placement");
        });
        source.shards.with_state(1, |state| {
            assert!(state.unwrap().bucket_index.released_buckets.contains(&released));
        });
        let (capture, _) = source.capture_shard_checkpoint(1).unwrap();
        source.shards.with_state(1, |state| {
            assert!(state.unwrap().bucket_index.released_buckets.contains(&released));
        });
        assert!(!capture.bucket_index.released_buckets.contains(&released));
        let captured_rows = super::super::storage_bucket_internals::collect_live_block_entries(&capture);
        assert!(captured_rows.iter().any(|row| row.object_key.as_ref() == "released-scalar"
            && row.filed_bucket() == Some(released) && !row.deleted));
        let bytes = super::super::serialize_index(&capture);
        // A historical unreachable registration may survive in serving state.
        // The durable image must exclude it without mutating the live registry.
        let unused = source.shards.with_state_mut(1, |state| {
            let placements = &mut state.unwrap().wal_resident_blocks;
            let unused = (0..).find(|key| !placements.contains_key(key)).unwrap();
            placements.insert(unused, super::super::state::WalResidentBlock {
                log_id: u64::MAX, sequence: 1,
            });
            unused
        });
        let manifest = source.create_bucket_dump_manifest(1, [owner]).unwrap();
        assert_eq!(crate::engine::installable_image(&manifest).unwrap(), bytes.as_slice(), "completed release image must encode identically");
        source.shards.with_state(1, |state| {
            assert!(state.unwrap().bucket_index.released_buckets.contains(&released));
        });
        source.shards.with_state(1, |state| {
            assert!(state.unwrap().wal_resident_blocks.contains_key(&unused));
        });
        let decoded = super::super::decode_index_bytes(crate::engine::installable_image(&manifest).unwrap()).unwrap();
        assert!(!decoded.wal_resident_blocks.contains_key(&unused));
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&decoded);
        let slabs = entries.iter().map(|entry| entry.address.block_slab_id())
            .collect::<BTreeSet<_>>();
        assert_eq!(manifest.block_slab_ids, slabs.into_iter().collect::<Vec<_>>());
        assert!(entries.iter().any(|row| row.object_key.as_ref() == "released-scalar"
            && row.filed_bucket() == Some(released)));
        assert_eq!(manifest.version, 4, "packed positive control must prove every field");
        assert_eq!(manifest.wal_frames.len(), 1);
        let frame = source.wal_store.read_frames_at_log_ids(1, &[manifest.wal_frames[0].log_id])
            .unwrap().pop().unwrap().unwrap();
        let record = crate::wal::decode_wal_line(&frame).unwrap();
        assert_eq!(record.staged_blocks.len(), 1);
        let carried = &record.staged_blocks[0];
        for field in ["a", "b"] {
            assert!(super::super::block_in_wal::block_has_exact_manifest_element(
                &record, carried, "hash", Some(field),
            ));
        }
        assert!(!super::super::block_in_wal::block_has_exact_manifest_element(
            &record, carried, "hash", Some("wrong-field"),
        ));
        source.install_bucket_dump_manifest(&manifest).unwrap();
        drop(source);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        reopened.shards.with_state(1, |state| {
            assert!(state.unwrap().expires_at_ms().contains_key("packed"));
        });
        for (key, value) in [("released-scalar", Some(vec![8; 64])), ("deleted-scalar", None)] {
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.into() },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value });
        }
        for (field, value) in [("a", 1), ("b", 2)] {
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::HashGet { key: "packed".into(), field: field.into() },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![value; 64]) });
        }
    }

    /// Two strings in two buckets, written to the log, and the capture a dump would prove: the
    /// engine, the decoded image, its live entries, the anchor, and the two buckets.
    fn two_bucket_log_resident_capture(root: &Path) -> (TemporalEngine, ShardState, Vec<LiveBlockEntry>, u64, u32, u32) {
        let source = engine_at(root);
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let first = "scoped-a";
        let first_bucket = source.routing_bucket_for_key(1, first);
        let second = (0..256).map(|i| format!("scoped-b{i}"))
            .find(|key| source.routing_bucket_for_key(1, key) != first_bucket)
            .expect("a key in another bucket");
        for key in [first, second.as_str()] {
            assert!(source.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![7; 64] },
            }).status.ok);
        }
        source.wal_store.flush(1).unwrap();
        let manifest = source.create_bucket_dump_manifest(1, []).unwrap();
        assert_eq!(manifest.version, 4);
        let state = crate::engine::decode_index_bytes(crate::engine::installable_image(&manifest).unwrap()).unwrap();
        let entries = crate::engine::storage_bucket_internals::collect_live_block_entries(&state);
        let second_bucket = source.routing_bucket_for_key(1, &second);
        (source, state, entries, manifest.wal_sequence, first_bucket, second_bucket)
    }

    #[test]
    fn a_scoped_proof_reads_only_the_selected_buckets_frames_and_keeps_the_whole_floor() {
        let root = tempfile::tempdir().unwrap();
        let (source, state, entries, anchor, first, second) = two_bucket_log_resident_capture(root.path());
        let prove = |scope: Option<&BTreeSet<u32>>| {
            source.read_local_dump_wal_dependencies_scoped(
                1, anchor, &state, &entries, DumpWalSource::RecoveryCapture, scope,
            ).unwrap().expect("a log-resident image holds a proof")
        };
        let whole = prove(None);
        assert_eq!(whole.commitments.len(), 2, "the unscoped proof covers both buckets' frames");
        let whole_floor = whole.floor().expect("a log-resident image has a floor");
        drop(whole);
        let only_first = BTreeSet::from([first]);
        let scoped = prove(Some(&only_first));
        assert_eq!(scoped.commitments.len(), 1, "the scoped proof covers the selected bucket's frame only");
        assert_eq!(scoped.floor(), Some(whole_floor));
        drop(scoped);
        // The floor is the lowest placement of the WHOLE image, not of the selected buckets: the
        // second string's own frame is later than the first's, and selecting only it still pins the
        // first's.
        let only_second = BTreeSet::from([second]);
        let scoped = prove(Some(&only_second));
        assert_eq!(scoped.commitments.len(), 1);
        assert_eq!(scoped.floor(), Some(whole_floor));
        drop(scoped);
        // Selecting no bucket with a resident row reads no frame and still reports the floor.
        let none = BTreeSet::new();
        let scoped = prove(Some(&none));
        assert!(scoped.commitments.is_empty());
        assert_eq!(scoped.floor(), Some(whole_floor));
    }

    #[test]
    fn a_scoped_proof_still_refuses_a_replaced_frame_of_a_selected_bucket() {
        use std::io::{Seek, SeekFrom, Write};
        let root = tempfile::tempdir().unwrap();
        let (source, state, entries, anchor, first, second) = two_bucket_log_resident_capture(root.path());
        let mut log_ids: Vec<u64> = state.wal_resident_blocks.values().map(|placement| placement.log_id).collect();
        log_ids.sort_unstable();
        log_ids.dedup();
        assert_eq!(log_ids.len(), 2);
        let offset = source.wal_store.resolve_log_id(1, log_ids[1]).unwrap().unwrap();
        let log = root.path().join("indexes/wals/shard-1.wal.bin");
        let mut writer = std::fs::OpenOptions::new().read(true).write(true).open(log).unwrap();
        writer.seek(SeekFrom::Start(offset)).unwrap();
        writer.write_all(&[0xff; 16]).unwrap();
        writer.sync_all().unwrap();
        let prove = |scope: Option<&BTreeSet<u32>>| source.read_local_dump_wal_dependencies_scoped(
            1, anchor, &state, &entries, DumpWalSource::RecoveryCapture, scope,
        );
        assert!(prove(None).is_err(), "the unscoped proof reads the replaced frame");
        assert!(prove(Some(&BTreeSet::from([second]))).is_err(),
            "a scoped proof refuses a replaced frame of a selected bucket");
        assert!(prove(Some(&BTreeSet::from([first]))).is_ok(),
            "a scoped proof does not read a frame of a bucket it did not select");
    }

    #[test]
    fn a_whole_shard_completing_dump_keeps_log_pages_and_proves_every_frame() {
        let root = tempfile::tempdir().unwrap();
        let (source, state, entries, anchor, first, second) = two_bucket_log_resident_capture(root.path());
        assert_ne!(first, second);
        let addresses: Vec<_> = entries.iter().map(|entry| entry.address.clone()).collect();
        assert_eq!(addresses.len(), 2);
        assert!(addresses.iter().all(|address|
            crate::wal_record::is_wal_resident(address.block_slab_id())));
        let written = source.block_store.stats().bytes_written;
        let expected = source.read_local_dump_wal_dependencies_scoped(
            1, anchor, &state, &entries, DumpWalSource::RecoveryCapture, None,
        ).unwrap().unwrap().commitments.clone();
        assert_eq!(expected.len(), 2);
        for _ in 0..2 {
            let reads = source.wal_store.stats_without_rescan(1).reads;
            take_frame_digests_made();
            let dump = source.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
            assert!(dump.wal_frames.is_empty(), "completing reports do not export frame digests");
            assert_eq!(take_frame_digests_made(), 0);
            assert!(source.wal_store.stats_without_rescan(1).reads - reads >= expected.len() as u64,
                "every retained log page must still be read and checked");
            assert_eq!(source.block_store.stats().bytes_written, written,
                "String Dump materialized redundant physical pages");
            assert_eq!(source.wal_resident_block_count(1), 2);
            let actual: Vec<_> = source.shards.with_state(1, |state|
                crate::engine::storage_bucket_internals::collect_live_block_entries(state.unwrap())
                    .into_iter().map(|entry| entry.address).collect());
            assert_eq!(actual, addresses);
        }
        drop(source);
        let reopened = engine_at(root.path());
        reopened.load_shard(1);
        let keys = reopened.shards.with_state(1, |state|
            crate::engine::storage_bucket_internals::collect_live_block_entries(state.unwrap())
                .into_iter().map(|entry| entry.object_key.to_string()).collect::<Vec<_>>());
        assert_eq!(keys.len(), 2);
        for key in keys {
            let read = reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![7; 64]) });
        }
    }

    #[test]
    fn an_empty_bucket_selection_still_refuses_a_tampered_resident_frame() {
        use std::io::{Seek, SeekFrom, Write};
        let root = tempfile::tempdir().unwrap();
        let (source, state, _, _, _, _) = two_bucket_log_resident_capture(root.path());
        let mut ids: Vec<_> = state.wal_resident_blocks.values().map(|row| row.log_id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 2);
        let physical = source.wal_store.resolve_log_id(1, ids[1]).unwrap().unwrap();
        let path = root.path().join("indexes/wals/shard-1.wal.bin");
        let mut file = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(physical)).unwrap();
        file.write_all(&[0xff; 16]).unwrap();
        file.sync_all().unwrap();
        let (error, work) = super::super::bucket_dump_manifest_methods::measure_dump_wal_inventory(||
            source.create_bucket_dump_manifest_and_clear(1, [], true)
                .err().expect("empty selection bypassed verification of the tampered frame"));
        assert_eq!(work, (1, 0), "the refused proof must use the retained inventory");
        assert_eq!(error.code, "slot_dump_invalid_wal_binding");
        assert_eq!(source.wal_resident_block_count(1), 2);
    }

    #[test]
    fn prepared_inputs_outlive_the_capture_and_keep_original_wal_sources() {
        let root = tempfile::tempdir().unwrap();
        let (source, state, entries, anchor, _, second) = two_bucket_log_resident_capture(root.path());
        let expected_floor = state.wal_resident_blocks.values().map(|row| row.sequence).min().unwrap();
        let plan = source.prepare_local_dump_wal_dependencies_scoped(
            1, anchor, &state, &entries, DumpWalSource::RecoveryCapture,
            Some(&BTreeSet::from([second])),
        ).unwrap();
        let store = source.wal_store.clone();
        drop(entries);
        drop(state);
        drop(source);
        // The former engine's persistent-image floor is not the source under test.
        // Isolate the plan's real read lease after its last live owner has gone away.
        store.clear_block_retention_floor(1);
        let durable = crate::wal::DurableIndexAnchor::proven_durable_through(1, anchor);
        let retained = store.gc_before_sequence(1, anchor, &durable).unwrap();
        assert!(retained.effective_retain_from_sequence <= expected_floor);
        let proof = plan.verify().unwrap().unwrap();
        assert_eq!(proof.floor(), Some(expected_floor));
        assert_eq!(proof.commitments.len(), 1);
        drop(proof);
        let released = store.gc_before_sequence(1, anchor, &durable).unwrap();
        assert!(released.effective_retain_from_sequence > expected_floor);
    }

    #[test]
    fn preparation_reads_no_frames_and_verification_refuses_later_tampering() {
        use std::io::{Seek, SeekFrom, Write};
        let root = tempfile::tempdir().unwrap();
        let (source, state, entries, anchor, _, second) = two_bucket_log_resident_capture(root.path());
        let id = state.wal_resident_blocks.values().map(|row| row.log_id).max().unwrap();
        let before = source.wal_store.stats_without_rescan(1).reads;
        let plan = source.prepare_local_dump_wal_dependencies_scoped(
            1, anchor, &state, &entries, DumpWalSource::RecoveryCapture,
            Some(&BTreeSet::from([second])),
        ).unwrap();
        assert_eq!(source.wal_store.stats_without_rescan(1).reads, before);
        let offset = source.wal_store.resolve_log_id(1, id).unwrap().unwrap();
        let mut file = std::fs::OpenOptions::new().read(true).write(true)
            .open(root.path().join("indexes/wals/shard-1.wal.bin")).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&[0xff; 16]).unwrap();
        file.sync_all().unwrap();
        drop(entries);
        drop(state);
        assert_eq!(plan.verify().err().expect("preparation must not certify unread bytes").code,
            "slot_dump_invalid_wal_binding");
    }

    #[test]
    fn prepared_inputs_allow_same_owner_writes_before_frame_verification() {
        let root = tempfile::tempdir().unwrap();
        let (source, state, entries, anchor, first, _) = two_bucket_log_resident_capture(root.path());
        let source = std::sync::Arc::new(source);
        let plan = source.prepare_local_dump_wal_dependencies_scoped(
            1, anchor, &state, &entries, DumpWalSource::RecoveryCapture,
            Some(&BTreeSet::from([first])),
        ).unwrap();
        drop(entries);
        drop(state);
        let writer = std::sync::Arc::clone(&source);
        let (send, receive) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = writer.execute_durable(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: "scoped-a".into(), value: vec![55; 64] },
            });
            let _ = send.send(result);
        });
        let progress = receive.recv_timeout(std::time::Duration::from_secs(3));
        let verified = if progress.is_ok() { Some(plan.verify()) } else { drop(plan); None };
        worker.join().unwrap();
        assert!(progress.expect("prepared inputs retained a serving or file-writer guard").status.ok);
        let proof = verified.unwrap().unwrap().unwrap();
        assert_eq!(proof.commitments.len(), 1);
        let read = source.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: "scoped-a".into() },
        });
        assert!(read.status.ok);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![55; 64]) });
    }

    #[test]
    fn prepared_inputs_keep_only_selected_scores_and_share_captured_key_handles() {
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        let first = "planned-rank-a";
        let first_bucket = source.routing_bucket_for_key(1, first);
        let second = (0..256).map(|index| format!("planned-rank-b{index}"))
            .find(|key| source.routing_bucket_for_key(1, key) != first_bucket).unwrap();
        for (key, score) in [(first, -7.5), (second.as_str(), 1.25)] {
            assert!(source.execute(ExecuteRequest { shard_id: 1,
                command: Command::ZSetAdd { key: key.into(), member: b"member".to_vec(), score },
            }).status.ok);
        }
        source.wal_store.flush(1).unwrap();
        let (state, _) = source.capture_shard_checkpoint(1).unwrap();
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&state);
        let floor = state.wal_resident_blocks.values().map(|row| row.sequence).min().unwrap();
        let selected_key = &entries.iter().find(|row| row.object_key.as_ref() == second).unwrap().object_key;
        let selected_object = stable_block_object_id(1, "zset", &second);
        let plan = source.prepare_local_dump_wal_dependencies_scoped(
            1, state.checkpoint_wal_sequence().unwrap(), &state, &entries,
            DumpWalSource::RecoveryCapture, Some(&BTreeSet::from([source.routing_bucket_for_key(1, &second)])),
        ).unwrap();
        let PreparedDumpWalState::Frames { requirements, zset_scores, .. } = &plan.state else {
            panic!("selected resident rank must prepare a frame read");
        };
        assert_eq!(requirements.0.len(), 1);
        let requirement = &requirements.0.first().unwrap().binding;
        assert!(std::sync::Arc::ptr_eq(&requirement.4, selected_key));
        assert_eq!(zset_scores.len(), 1);
        assert!(zset_scores.keys().all(|(object, _, _)| *object == selected_object));
        drop(entries);
        drop(state);
        let proof = plan.verify().unwrap().unwrap();
        assert_eq!(proof.commitments.len(), 1);
        assert_eq!(proof.floor(), Some(floor));
    }

    #[test]
    fn selected_hash_names_are_owned_before_the_capture_is_dropped() {
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        let first = "selector-hash-first";
        let first_bucket = source.routing_bucket_for_key(1, first);
        let second = (0..256).map(|index| format!("selector-hash-second-{index}"))
            .find(|key| source.routing_bucket_for_key(1, key) != first_bucket).unwrap();
        let field = format!("field-{}", "f".repeat(4096));
        for key in [first, second.as_str()] {
            assert!(source.execute(ExecuteRequest { shard_id: 1,
                command: Command::HashSet { key: key.into(), field: field.clone(), value: vec![17; 64] },
            }).status.ok);
        }
        source.wal_store.flush(1).unwrap();
        let (state, _) = source.capture_shard_checkpoint(1).unwrap();
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&state);
        assert_eq!(entries.len(), 2);
        let floor = state.wal_resident_blocks.values().map(|row| row.sequence).min().unwrap();
        let selected = &entries.iter().find(|entry| entry.object_key.as_ref() == second).unwrap().object_key;
        let plan = source.prepare_local_dump_wal_dependencies_scoped(
            1, state.checkpoint_wal_sequence().unwrap(), &state, &entries,
            DumpWalSource::RecoveryCapture, Some(&BTreeSet::from([source.routing_bucket_for_key(1, &second)])),
        ).unwrap();
        let PreparedDumpWalState::Frames { requirements, .. } = &plan.state else {
            panic!("selected Hash must keep its frame requirement");
        };
        assert_eq!(requirements.0.len(), 1);
        let requirement = &requirements.0.first().unwrap().binding;
        assert!(std::sync::Arc::ptr_eq(&requirement.4, selected));
        assert_eq!(requirement.5.as_deref(), Some(field.as_str()));
        drop(entries);
        drop(state);
        drop(source);
        let proof = plan.verify().unwrap().unwrap();
        assert_eq!(proof.commitments.len(), 1);
        assert_eq!(proof.floor(), Some(floor));
    }

    #[cfg(feature = "alloc-probe")]
    #[test]
    fn container_selector_inventory_borrows_owner_and_hash_field_bytes() {
        const COUNT: usize = 256;
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        source.wal_store.disable_background_flush_for_test();
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        let field = format!("field-{}", "f".repeat(4096));
        for item in 0..COUNT {
            assert!(source.execute(ExecuteRequest { shard_id: 1,
                command: Command::HashSet {
                    key: format!("selector-{item:04}-{}", "k".repeat(4096)),
                    field: field.clone(), value: vec![7; 64],
                },
            }).status.ok);
        }
        source.wal_store.flush(1).unwrap();
        let (state, _) = source.capture_shard_checkpoint(1).unwrap();
        let entries = super::super::storage_bucket_internals::collect_live_block_entries(&state);
        assert_eq!(entries.len(), COUNT);
        assert!(entries.iter().all(|entry| entry.kind.as_str() == "hash"
            && crate::wal_record::is_wal_resident(entry.address.block_slab_id())));
        let names_bytes: usize = entries.iter().map(|entry| entry.object_key.len() + field.len()).sum();
        let control = crate::alloc_probe::ThreadAllocationProbe::start();
        let owned: Vec<_> = entries.iter().map(|entry| (entry.object_key.to_string(), field.clone())).collect();
        std::hint::black_box(&owned);
        let (_, owned_bytes) = control.stop_with_bytes();
        assert!(owned_bytes >= names_bytes as u64);
        assert_eq!(owned.len(), COUNT);
        let no_frames = BTreeSet::new();
        let before = source.wal_store.stats_without_rescan(1).reads;
        let probe = crate::alloc_probe::ThreadAllocationProbe::start();
        let plan = source.prepare_local_dump_wal_dependencies_scoped(
            1, state.checkpoint_wal_sequence().unwrap(), &state, &entries,
            DumpWalSource::RecoveryCapture, Some(&no_frames),
        ).unwrap();
        let (_, borrowed_bytes) = probe.stop_with_bytes();
        assert!(borrowed_bytes < names_bytes as u64,
            "selector preparation copied owner/field bytes: {borrowed_bytes} >= {names_bytes}");
        let PreparedDumpWalState::Frames { requirements, .. } = &plan.state else {
            panic!("unselected rows must still carry the whole-image floor");
        };
        assert!(requirements.0.is_empty());
        drop(entries);
        drop(state);
        let proof = plan.verify().unwrap().unwrap();
        assert!(proof.floor().is_some());
        assert!(proof.commitments.is_empty());
        assert_eq!(source.wal_store.stats_without_rescan(1).reads, before);
    }

    #[cfg(feature = "alloc-probe")]
    #[test]
    fn resident_inventory_validation_borrows_captured_owner_names() {
        const COUNT: usize = 512;
        let root = tempfile::tempdir().unwrap();
        let source = engine_at(root.path());
        source.load_shard(1);
        source.wal_store.disable_background_flush_for_test();
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1, config: Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        for item in 0..COUNT {
            let key = format!("resident-{item:04}-{}", "k".repeat(4096));
            assert!(source.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringSet { key, value: vec![7; 64] },
            }).status.ok);
        }
        source.wal_store.flush(1).unwrap();
        let manifest = source.create_bucket_dump_manifest(1, []).unwrap();
        let state = crate::engine::decode_index_bytes(crate::engine::installable_image(&manifest).unwrap()).unwrap();
        let entries = crate::engine::storage_bucket_internals::collect_live_block_entries(&state);
        assert_eq!(entries.len(), COUNT);
        assert!(entries.iter().all(|entry| crate::wal_record::is_wal_resident(entry.address.block_slab_id())));
        let names_bytes: usize = entries.iter().map(|entry| entry.object_key.len()).sum();
        let no_frames = BTreeSet::new();
        let before = source.wal_store.stats_without_rescan(1);
        let probe = crate::alloc_probe::ThreadAllocationProbe::start();
        let proof = source.read_local_dump_wal_dependencies_scoped(
            1, manifest.wal_sequence, &state, &entries, DumpWalSource::RecoveryCapture, Some(&no_frames),
        ).unwrap().unwrap();
        let (_, borrowed_bytes) = probe.stop_with_bytes();
        assert!(proof.commitments.is_empty());
        assert!(proof.floor().is_some());
        let after = source.wal_store.stats_without_rescan(1);
        assert_eq!(after.reads, before.reads, "inventory accounting unexpectedly read frame payloads");
        let control = crate::alloc_probe::ThreadAllocationProbe::start();
        let owned: Vec<String> = entries.iter().map(|entry| entry.object_key.to_string()).collect();
        std::hint::black_box(&owned);
        let (_, owned_bytes) = control.stop_with_bytes();
        assert!(owned_bytes >= names_bytes as u64, "the owned-name control allocated no key bytes");
        assert!(borrowed_bytes < names_bytes as u64,
            "inventory validation copied a key corpus: {borrowed_bytes} >= {names_bytes}");
        assert_eq!(owned.len(), COUNT);
    }
}

#[cfg(test)]
#[path = "dump_record_binding_tests.rs"]
mod record_binding_tests;

#[cfg(test)]
#[path = "accepted_append_dump_tests.rs"]
mod accepted_append_tests;
