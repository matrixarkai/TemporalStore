// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Serving a written block back out of the log record that carries it.
//!
//! # The hole this closes
//!
//! Under `async_storage` a written value is never handed to the block store. Its only durable
//! copy is its WAL record, and it is served from the memory cache at a synthetic address that
//! names no file. So when the cache drops that entry before a dump materializes it, the read
//! finds nothing: an acked write reads back as MISSING until a full reload replays the WAL.
//! Cache misses resolve through the carrying WAL record without creating another slab copy.
//!
//! The value was in the WAL the whole time. What was missing was a way to say *where*: the
//! synthetic address is a counter, not a position, so nothing could find the record again.
//!
//! # Staging
//!
//! A block is often derived state rather than the command's own bytes -- a serialized counter
//! series cannot be rebuilt from the command that bumped it -- so the block itself has to travel
//! with the write. As a write produces blocks it puts them aside here; the append attaches
//! whatever was staged to the record it writes and reports the log id that record landed at;
//! and a read resolves the log id and takes its block straight out of the record.
//!
//! The buffer is per thread and cleared at the start of every execute, so a command that stages
//! a block and then fails to append cannot leak it into the next command's record.
//!
//! # Addressing
//!
//! A log id survives reclaim -- the record moves when the log is compacted, but the id keeps
//! naming it -- which is what makes it usable as an address at all. Registrations are keyed on
//! the object id the write derived, which the stored address already carries, so a read finds
//! its record by identity rather than by when the write happened.
//!
//! # Lifetime
//!
//! Registrations are live-path state, like the spill redirects: on reload the WAL is replayed
//! and every block is re-derived, so they are never persisted, and a shard's entries are dropped
//! when the shard unloads.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::types::ShardId;
use crate::wal::{decode_wal_line, LocalWriteAheadLogStore, StagedBlock};

#[path = "wal_physical_blocks.rs"]
mod physical;

pub(super) fn wal_resident_address_key(object: u64, address: super::LiveBlockKey) -> u64 {
    physical::folded((object, address))
}

#[path = "wal_read_snapshot.rs"]
mod read_snapshot;
pub(super) use read_snapshot::ReadSnapshotGuard;

#[cfg(test)]
thread_local! {
    static OLDEST_REGISTERED_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static REGISTRATION_QUERY_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The most entries one registry-lock hold copied in a sliced walk, since the last reset.
    static LARGEST_PART_COPY: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn oldest_registered_scans_for_test() -> u64 {
    OLDEST_REGISTERED_SCANS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn registration_query_visits_for_test() -> usize {
    REGISTRATION_QUERY_VISITS.with(std::cell::Cell::get)
}

thread_local! {
    /// Blocks produced by the write currently executing on this thread.
    static STAGED: RefCell<Vec<StagedBlock>> = const { RefCell::new(Vec::new()) };
}

/// Start a write with nothing staged.
///
/// Called before every execute. Without it a command that staged a block and then did not append
/// -- a rejected write, a read-only command -- would leave the block for the next command to
/// attach to an unrelated record.
pub(super) fn begin_write() {
    STAGED.with(|staged| staged.borrow_mut().clear());
    OUTCOMES.with(|outcomes| outcomes.borrow_mut().clear());
}

/// Put a block aside for the record this write is about to append.
///
/// Unconditional. `TS_BLOCK_IN_WAL` used to gate it and is gone. A retired flag that
/// leaves no note behind gets cited later as though it still decided something. It was, in the
/// durability analysis at the top of `tests/wal_single_barrier_recovery.rs`, which is the file
/// somebody reads to decide what an ack promises.
pub(super) fn stage(object_id: u64, element_name: Option<&str>, bytes: &[u8]) {
    // Charge the copy where it occurs. Owned packed rows take `stage_owned` and avoid it.
    //
    // The element name's copy is charged to the same class. It is a second,
    // smaller cost of carrying the block -- a hash field name is two or three bytes, a zset member
    // is `16 + 2n` characters -- and it belongs beside the block copy it travels with rather than
    // against whichever caller happened to render the name.
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CarriedBlock, || {
        stage_inner(object_id, element_name, bytes.to_vec());
    });
}

pub(super) fn stage_owned(object_id: u64, element_name: Option<&str>, bytes: Vec<u8>) {
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CarriedBlock, || {
        stage_inner(object_id, element_name, bytes);
    });
}

fn stage_inner(object_id: u64, element_name: Option<&str>, bytes: Vec<u8>) {
    STAGED.with(|staged| {
        staged.borrow_mut().push(StagedBlock {
            object_id,
            element_name: element_name.map(std::sync::Arc::from),
            bytes,
        })
    });
}

thread_local! {
    /// Index outcomes produced by the write currently executing on this thread.
    static OUTCOMES: RefCell<Vec<crate::wal::WalOutcomeItem>> =
        const { RefCell::new(Vec::new()) };
    static OUTCOME_CAPACITY_HINT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct OutcomeCapacityHint(usize);

impl OutcomeCapacityHint {
    pub(super) fn set(rows: usize) -> Self {
        Self(OUTCOME_CAPACITY_HINT.with(|hint| hint.replace(rows.min(256))))
    }
}

impl Drop for OutcomeCapacityHint {
    fn drop(&mut self) {
        OUTCOME_CAPACITY_HINT.with(|hint| hint.set(self.0));
    }
}

/// Put aside what this write DID: which object, and where its block now lives.
///
/// Staged for the same reason blocks are -- the record does not exist yet, so there is nowhere
/// to put it until the append.
/// PROOF THAT AN OUTCOME HAS BEEN STAGED FOR THE RECORD.
///
/// Private field, so only this module constructs it. A recorded container whose record IS a staged
/// outcome -- a context node, which is never filed in the bucket index -- requires one of these, so
/// deleting the staging call stops the install from compiling.
#[must_use = "a staged outcome whose witness is dropped recorded something nothing will apply"]
pub(super) struct OutcomeStaged(());

impl OutcomeStaged {
    /// A STAGED OUTCOME IS A FILED RECORD, so it satisfies a recorded container's witness.
    ///
    /// A context node's record IS the staged outcome and nothing else -- it is deliberately never
    /// filed in the bucket index, because recording it as a `hash` there would have a rebuild add
    /// an entry the write never made. So this is the one conversion between the two witnesses, and
    /// it goes one way only: a filed block does NOT imply a staged outcome, because
    /// `upsert_bucket_index_block_with(.., stage: false)` exists precisely to file without staging.
    pub(super) fn into_block_filed(self) -> super::storage_bucket_internals::BlockFiled {
        super::storage_bucket_internals::BlockFiled::from_staged_outcome(self)
    }
}

/// [`stage_outcome`], returning the witness.
pub(super) fn stage_outcome_attested(item: crate::wal::WalOutcomeItem) -> OutcomeStaged {
    stage_outcome(item);
    OutcomeStaged(())
}

pub(super) fn stage_outcome(item: crate::wal::WalOutcomeItem) {
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::StagedOutcome, || {
        stage_outcome_inner(item)
    })
}

/// The staging itself, so the class above covers the opt-out return as well as the push.
///
/// This charge sees the outcome BUFFER. Each item's own strings are built by the caller, before it
/// gets here, and are charged to whatever class that caller is in -- for a block upsert the
/// bucket-index primitive re-enters this class around the item it builds, so that one path is
/// whole; a future caller that does not will have its item counted as its own class's cost.
fn stage_outcome_inner(item: crate::wal::WalOutcomeItem) {
    // Recovery installs already-durable input and never appends an outgoing record.
    if super::replaying_wal() {
        #[cfg(test)]
        super::replay_scratch::observe_suppressed_outcome();
        return;
    }
    // Asked here rather than by each caller. Six of them asked it immediately before calling,
    // which is six chances to write a seventh that does not -- and the answer belongs with the
    // table that holds the result, not with the code that produced it.
    //
    // The cost of asking late is that a caller now builds the item before learning it is not
    // wanted. That lands only on the opted-out path: recording results is the default, and the
    // variable exists to write records an older build can still replay.
    if !crate::wal::wal_outcome_items_enabled() {
        return;
    }
    OUTCOMES.with(|outcomes| {
        let mut outcomes = outcomes.borrow_mut();
        if outcomes.capacity() == 0 {
            let capacity = OUTCOME_CAPACITY_HINT.with(std::cell::Cell::get);
            outcomes.reserve_exact(capacity);
        }
        outcomes.push(item);
    });
}

/// How many outcomes this write has staged so far, without consuming them.
pub(super) fn staged_outcome_count() -> usize {
    OUTCOMES.with(|outcomes| outcomes.borrow().len())
}

/// Take what this write recorded doing, leaving nothing behind.
pub(super) fn take_outcomes() -> Vec<crate::wal::WalOutcomeItem> {
    OUTCOMES.with(|outcomes| std::mem::take(&mut *outcomes.borrow_mut()))
}

pub(super) fn visit_outcomes_for_key_since(
    start: usize,
    key: &str,
    mut visit: impl FnMut(&crate::wal::WalOutcomeItem),
) {
    OUTCOMES.with(|outcomes| {
        let outcomes = outcomes.borrow();
        for item in outcomes.get(start..).unwrap_or(&[]).iter().filter(|item| item.object_key == key) {
            visit(item);
        }
    });
}

/// Take what this write staged, leaving nothing behind.
pub(super) fn take_staged() -> Vec<StagedBlock> {
    STAGED.with(|staged| std::mem::take(&mut *staged.borrow_mut()))
}

pub(super) fn staged_block_count() -> usize {
    STAGED.with(|staged| staged.borrow().len())
}

/// (shard, object id) -> the log holding that block, where in it, and the WAL sequence of the
/// record carrying it.
///
/// The log handle is stored per entry rather than once per process: two engines in one process
/// have separate logs, and a single shared handle would resolve one engine's addresses against
/// the other's log -- reading the wrong bytes, silently.
///
/// The sequence is what lets WAL reclaim coexist with these registrations: a registered block's
/// only durable copy is its record, so reclaim must never truncate below the lowest registered
/// sequence (see [`min_registered_sequence`]).
// Locator-only metadata; payload bytes belong to the byte-bounded cache or a temporary read.
// The count is zero when an index-only registration has not read its carrying record.
// (log, log id, sequence, expected count, block index in the record, block length in bytes)
// The length is what the log's live-bytes tally counts; an index-only registration has not
// read its block and records 0.
// The optional final field comes from the original live append, never a reload.
type Registration = std::sync::Arc<(LocalWriteAheadLogStore, u64, u64, usize, Option<usize>, u64,
    Option<Arc<crate::wal::AcceptedStringAppend>>)>;

fn track_location(owner: usize, shard: ShardId, location: &Registration, previous: Option<&Registration>) {
    location.0.replace_block_location(owner, shard, location.2, location.3, location.5,
        previous.map(|old| (&old.0, old.2, old.3, old.5)));
}

fn untrack_location(owner: usize, shard: ShardId, location: &Registration) {
    location.0.remove_block_location(owner, shard, location.2, location.3, location.5);
}

fn packed_objects(outcomes: &[crate::wal::WalOutcomeItem]) -> std::collections::HashSet<u64> {
    inspect_registration_outcomes(outcomes, true)
}

fn inspect_registration_outcomes(
    outcomes: &[crate::wal::WalOutcomeItem],
    collect_packed: bool,
) -> std::collections::HashSet<u64> {
    let mut maximum: Option<u64> = None;
    let mut packed = std::collections::HashSet::new();
    for item in outcomes {
        if collect_packed && item.kind == "hash" && !item.deleted {
            packed.insert(item.object_id);
        }
        if let Some(address) = item.resolved_address() {
            if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                maximum = Some(maximum.unwrap_or(0).max(address.offset()));
            }
        }
    }
    if let Some(maximum) = maximum {
        super::HOT_BLOCK_OFFSET.fetch_max(maximum.saturating_add(1), std::sync::atomic::Ordering::Relaxed);
    }
    packed
}

/// Apply the same element naming rules as rehydration without making a registration.
pub(super) fn block_has_exact_manifest_element(
    record: &crate::wal::WriteAheadLogRecord,
    block: &StagedBlock,
    kind: &str,
    expected: Option<&str>,
) -> bool {
    ManifestElementNames::new(&record.outcomes).matches(
        block.object_id, &block.element_name, &block.bytes, kind, expected,
    )
}

#[cfg(test)]
thread_local! {
    static MANIFEST_NAMING_OUTCOMES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_manifest_naming_outcomes() -> usize {
    MANIFEST_NAMING_OUTCOMES.with(|count| count.replace(0))
}

/// Reuse the original registration naming rules for all bindings in one frame.
pub(super) struct ManifestElementNames<'a> {
    outcomes: &'a [crate::wal::WalOutcomeItem],
    packed: std::cell::OnceCell<std::collections::HashSet<u64>>,
}

impl<'a> ManifestElementNames<'a> {
    pub(super) fn new(outcomes: &'a [crate::wal::WalOutcomeItem]) -> Self {
        Self { outcomes, packed: std::cell::OnceCell::new() }
    }

    pub(super) fn matches(
        &self,
        object_id: u64,
        element_name: &Option<std::sync::Arc<str>>,
        bytes: &[u8],
        kind: &str,
        expected: Option<&str>,
    ) -> bool {
        use super::container_blocks::{
            decode_container_block, element_name_from_element_key, ContainerBlockDecode, ElementKeySpelling,
        };
        let matches_name = if let Some(name) = element_name {
            Some(name.as_ref()) == expected
        } else {
            let packed = self.packed.get_or_init(|| self.outcomes.iter()
                .filter(|item| {
                    #[cfg(test)]
                    MANIFEST_NAMING_OUTCOMES.with(|count| count.set(count.get() + 1));
                    item.kind == "hash" && !item.deleted
                })
                .map(|item| item.object_id)
                .collect());
            if packed.contains(&object_id) {
                let names = registration_names_from_parts(object_id, element_name, bytes, packed,
                    &mut std::collections::HashSet::new());
                names.iter().filter(|name| name.as_deref() == expected).count() == 1
            } else {
                expected.is_none()
            }
        };
        if !matches_name {
            return false;
        }
        if let Some(spelling) = ElementKeySpelling::for_kind(kind) {
            let Some(expected) = expected else { return false; };
            let ContainerBlockDecode::Framed { spelling: actual, items, .. } =
                decode_container_block(bytes)
            else { return false; };
            return spelling == actual && items.iter().filter(|item| {
                !item.deleted && element_name_from_element_key(spelling, &item.key).as_deref() == Some(expected)
            }).count() == 1;
        }
        true
    }
}

fn registration_names(
    block: &StagedBlock,
    packed: &std::collections::HashSet<u64>,
    pool: &mut std::collections::HashSet<std::sync::Arc<str>>,
) -> Vec<Option<std::sync::Arc<str>>> {
    registration_names_from_parts(block.object_id, &block.element_name, &block.bytes, packed, pool)
}

fn registration_names_from_parts(
    object_id: u64,
    element_name: &Option<std::sync::Arc<str>>,
    bytes: &[u8],
    packed: &std::collections::HashSet<u64>,
    pool: &mut std::collections::HashSet<std::sync::Arc<str>>,
) -> Vec<Option<std::sync::Arc<str>>> {
    let mut names = vec![element_name.clone()];
    if element_name.is_none() && packed.contains(&object_id) {
        if let super::container_blocks::ContainerBlockDecode::Framed { spelling, items, .. } =
            super::container_blocks::decode_container_block(bytes)
        {
            for item in items.iter().filter(|item| !item.deleted) {
                let name = if spelling == super::container_blocks::ElementKeySpelling::Utf8 {
                    std::str::from_utf8(&item.key).ok().map(std::borrow::Cow::Borrowed)
                } else {
                    super::container_blocks::element_name_from_element_key(spelling, &item.key)
                        .map(std::borrow::Cow::Owned)
                };
                if let Some(name) = name {
                    let shared = match pool.get(name.as_ref()) {
                        Some(shared) => shared.clone(),
                        None => {
                            let shared: std::sync::Arc<str> = std::sync::Arc::from(name.as_ref());
                            pool.insert(shared.clone());
                            shared
                        }
                    };
                    names.push(Some(shared));
                }
            }
            if names.len() > 1 {
                names.remove(0);
            }
        }
    }
    names
}

enum RegistrationNames<'a> {
    Shared(&'a [std::sync::Arc<str>]),
    Owned(Vec<Option<std::sync::Arc<str>>>),
}

impl RegistrationNames<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Shared(names) => names.len(),
            Self::Owned(names) => names.len(),
        }
    }
}

fn select_registration_names<'a>(
    block: &StagedBlock,
    packed: &std::collections::HashSet<u64>,
    projection: Option<&'a [std::sync::Arc<str>]>,
    pool: &mut std::collections::HashSet<std::sync::Arc<str>>,
) -> RegistrationNames<'a> {
    if block.element_name.is_none() && packed.contains(&block.object_id) {
        if let Some(fields) = projection.filter(|fields| !fields.is_empty()) {
            if super::container_blocks::matches_utf8_projection(&block.bytes, fields) {
                return RegistrationNames::Shared(fields);
            }
        }
    }
    RegistrationNames::Owned(registration_names(block, packed, pool))
}

pub(super) fn outcome_block_bindings(
    outcomes: &[crate::wal::WalOutcomeItem],
    blocks: &[StagedBlock],
) -> HashMap<(u64, super::LiveBlockKey), usize> {
    outcome_block_bindings_with(outcomes, blocks, |block| (block.object_id, block.bytes.len()))
}

pub(super) fn outcome_block_bindings_with<B>(
    outcomes: &[crate::wal::WalOutcomeItem],
    blocks: &[B],
    info: impl Fn(&B) -> (u64, usize),
) -> HashMap<(u64, super::LiveBlockKey), usize> {
    // Appends stage blocks and their outcomes in the same order. Older records can repeat
    // an address per field, so pair only distinct addresses with the carried frames.
    let mut addresses = HashMap::<u64, Vec<(super::LiveBlockKey, bool)>>::new();
    let mut seen = std::collections::HashSet::new();
    for item in outcomes {
        if let Some(address) = item.resolved_address() {
            let key = super::live_block_key(&address);
            if seen.insert((item.object_id, key)) {
                addresses.entry(item.object_id).or_default().push((key,
                    crate::wal_record::is_wal_resident(address.block_slab_id())));
            }
        }
    }
    let mut staged = HashMap::<u64, Vec<usize>>::new();
    for (index, block) in blocks.iter().enumerate() {
        let (object_id, _) = info(block);
        if addresses.contains_key(&object_id) {
            staged.entry(object_id).or_default().push(index);
        }
    }
    let mut bindings = HashMap::new();
    for (object_id, addresses) in addresses {
        let Some(staged) = staged.get(&object_id) else { continue };
        if addresses.len() != staged.len()
            || addresses.iter().zip(staged).any(|((address, synthetic), index)|
                *synthetic && address.2 != info(&blocks[*index]).1 as u64)
        {
            continue;
        }
        for ((address, _), index) in addresses.into_iter().zip(staged) {
            bindings.insert((object_id, address), *index);
        }
    }
    bindings
}

/// Which block this table is about: the object, and which element of it.
///
/// The second term is the whole point of this type existing rather than a bare `u64`. An object id
/// resolves a RECORD, and one record carries many blocks; without the element beside it the last
/// block of a key to be written owns that key's entry and every earlier one becomes unreachable.
pub(super) type BlockKey = (u64, Option<std::sync::Arc<str>>);

/// Build a key without owning the element name until the map needs it.
fn block_key(object_id: u64, element_name: Option<&str>) -> BlockKey {
    (object_id, element_name.map(std::sync::Arc::from))
}

/// The same block identity, folded into ONE `u64`, for the persisted map that survives a reload.
///
/// `ShardState::wal_resident_blocks` is part of the SERVED INDEX, so widening its key would be a
/// change to a stored shape and would need `SHARD_INDEX_FORMAT_VERSION` to move -- and there is one
/// such bump available in this campaign, held elsewhere. Folding instead keeps the stored type
/// exactly as it is.
///
/// A WHOLE-OBJECT BLOCK KEEPS ITS OLD KEY EXACTLY. That is the property that makes this safe without
/// a version bump rather than merely cheap: `None` returns the object id unchanged, so every entry
/// an older build wrote for a string or a control state still matches. An older build's entry for a
/// container ELEMENT was written under the element's own object id and will not match the folded
/// key, so it is simply not found -- and not-found is the direction this field's own documentation
/// calls safe ("a stale entry costs a miss, never wrong bytes"), because the read falls through to
/// the block store and, failing that, to a WAL replay that re-derives the block.
///
/// FNV-1a over the id's bytes and then the element name's, which is the mixing `stable_block_object_id`
/// uses one level up, so an element name that distinguishes two blocks there distinguishes them here.
pub(super) fn wal_resident_key(object_id: u64, element_name: Option<&str>) -> u64 {
    let Some(element_name) = element_name else {
        return object_id;
    };
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    for byte in object_id.to_le_bytes().iter().chain(b":").chain(element_name.as_bytes()) {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Keyed by the STORE as well as the shard, the object AND THE ELEMENT.
///
/// An object id is derived from kind + key, not from who wrote it, and every embedded engine in
/// a process serves shard 1. Keyed on (shard, object) alone, the last engine to write a key owned
/// that key for the whole process and handed its own log to whoever asked next -- so one engine
/// served another engine's bytes for any key they happened to share.
///
/// The element term is here for the same shape of reason one level down: two blocks of one object
/// are two entries, not one, and which of them a read wants is a question the object id cannot be
/// asked. It is not sufficient on its own -- the map resolves a record and the block is then chosen
/// INSIDE that record -- which is why [`StagedBlock::element_name`] exists as well.
// Hash randomization is process-local; persisted block identities keep their stable hash.
/// How many parts one shard's registrations are split into. A walk over the whole shard takes the
/// registry lock once per part, so a registering writer waits for at most one part's worth of
/// entries (a 64th of the shard) instead of for the whole walk.
const REGISTRATION_PARTS: usize = 64;

type RegistrationPart = HashMap<BlockKey, Registration, ahash::RandomState>;

struct ShardRegistrations {
    owner: usize,
    shard: ShardId,
    parts: Vec<RegistrationPart>,
    /// Picks a key's part. Fixed for the life of the shard so a key always lands in the same part.
    split: ahash::RandomState,
    len: usize,
    folded_counts: Option<HashMap<u64, usize, ahash::RandomState>>,
}

impl Default for ShardRegistrations {
    fn default() -> Self { Self::new(0, 0) }
}

impl ShardRegistrations {
    fn new(owner: usize, shard: ShardId) -> Self {
        Self {
            owner,
            shard,
            parts: (0..REGISTRATION_PARTS).map(|_| RegistrationPart::default()).collect(),
            split: ahash::RandomState::new(),
            len: 0,
            folded_counts: None,
        }
    }

    fn part_of(&self, key: &BlockKey) -> usize {
        use std::hash::BuildHasher;
        (self.split.hash_one(key) >> 58) as usize % REGISTRATION_PARTS
    }

    fn len(&self) -> usize { self.len }

    fn is_empty(&self) -> bool { self.len == 0 }

    fn capacity(&self) -> usize { self.parts.iter().map(|part| part.capacity()).sum() }

    fn get(&self, key: &BlockKey) -> Option<&Registration> {
        self.parts[self.part_of(key)].get(key)
    }

    fn iter(&self) -> impl Iterator<Item = (&BlockKey, &Registration)> {
        self.parts.iter().flat_map(|part| part.iter())
    }

    /// One part's registrations, cloned, so the caller can drop the registry lock before doing
    /// anything with them. The clone is one reference-count bump per entry.
    fn part_snapshot(&self, part: usize) -> Vec<(BlockKey, Registration)> {
        let part = &self.parts[part];
        let mut out = Vec::with_capacity(part.len());
        for (key, location) in part {
            #[cfg(test)]
            REGISTRATION_QUERY_VISITS.with(|count| count.set(count.get() + 1));
            out.push((key.clone(), location.clone()));
        }
        #[cfg(test)]
        LARGEST_PART_COPY.with(|largest| largest.set(largest.get().max(out.len())));
        out
    }

    fn enable_fold_tracking(&mut self) {
        if self.folded_counts.is_none() {
            let mut counts = HashMap::<_, _, ahash::RandomState>::default();
            for (key, _) in self.iter() {
                *counts.entry(wal_resident_key(key.0, key.1.as_deref())).or_default() += 1;
            }
            self.folded_counts = Some(counts);
        }
    }

    fn has_fold(&self, key: &u64) -> bool {
        self.folded_counts.as_ref().is_some_and(|counts| counts.contains_key(key))
    }

    fn release_empty_capacity(&mut self) {
        if self.is_empty() {
            for part in &mut self.parts { part.shrink_to_fit(); }
            if let Some(counts) = self.folded_counts.as_mut() { counts.shrink_to_fit(); }
        }
    }

    fn insert(&mut self, key: BlockKey, location: Registration) -> Option<Registration> {
        let at = self.part_of(&key);
        track_location(self.owner, self.shard, &location, self.parts[at].get(&key));
        match self.parts[at].entry(key) {
            std::collections::hash_map::Entry::Occupied(mut entry) => Some(entry.insert(location)),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let key = entry.key();
                if let Some(counts) = self.folded_counts.as_mut() {
                    *counts.entry(wal_resident_key(key.0, key.1.as_deref())).or_default() += 1;
                }
                entry.insert(location);
                self.len += 1;
                None
            }
        }
    }

    fn remove(&mut self, key: &BlockKey) -> Option<Registration> {
        let removed = self.detach(key);
        if let Some(location) = &removed {
            untrack_location(self.owner, self.shard, location);
        }
        removed
    }

    fn detach(&mut self, key: &BlockKey) -> Option<Registration> {
        let at = self.part_of(key);
        let removed = self.parts[at].remove(key);
        if removed.is_some() {
            self.len -= 1;
        }
        if let (Some(_), Some(counts)) = (&removed, self.folded_counts.as_mut()) {
            let folded = wal_resident_key(key.0, key.1.as_deref());
            let count = counts.get_mut(&folded).expect("registered fold exists");
            *count -= 1;
            if *count == 0 { counts.remove(&folded); }
        }
        removed
    }
}

impl Drop for ShardRegistrations {
    fn drop(&mut self) {
        for part in &self.parts {
            for location in part.values() { untrack_location(self.owner, self.shard, location); }
        }
    }
}

/// ONE CELL PER (BLOCK STORE, SHARD), EACH UNDER ITS OWN LOCK -- the logical locator.
///
/// Every shard's registrations sat in one process-wide `Mutex`, taken on every write that stages a
/// named block and on every WAL-resident read that misses the physical locator, inside the shard
/// write guard. Every operation names one (store, shard), so each now locks that cell alone; the
/// cell map is published whole and read with no lock, and a cell is added under `structure` the
/// first time its shard registers a block.
///
/// A CELL IS NEVER DROPPED BEFORE ITS STORE CLOSES (as with the physical locator): an emptied
/// shard keeps its empty cell and `clear_shard` empties the cell in place, so a writer that fetched
/// a cell never registers into one that left the map. Only `clear_logical_store` removes cells,
/// emptying each under its lock first. Lock order where both are taken: logical cell, then
/// physical cell -- the order the two process-wide locks had.
struct LogicalCells {
    map: arc_swap::ArcSwap<HashMap<(usize, ShardId), Arc<Mutex<ShardRegistrations>>>>,
    structure: Mutex<()>,
}

fn logical_cells() -> &'static LogicalCells {
    static CELLS: OnceLock<LogicalCells> = OnceLock::new();
    CELLS.get_or_init(|| LogicalCells { map: arc_swap::ArcSwap::from_pointee(HashMap::new()), structure: Mutex::new(()) })
}

/// The shard's logical cell, if it ever registered a block. No lock.
fn logical_cell(owner: usize, shard: ShardId) -> Option<Arc<Mutex<ShardRegistrations>>> {
    logical_cells().map.load().get(&(owner, shard)).cloned()
}

fn logical_cell_or_insert(owner: usize, shard: ShardId) -> Arc<Mutex<ShardRegistrations>> {
    if let Some(cell) = logical_cell(owner, shard) {
        return cell;
    }
    let cells = logical_cells();
    let _structure = cells.structure.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(cell) = cells.map.load().get(&(owner, shard)) {
        return cell.clone();
    }
    let cell = Arc::new(Mutex::new(ShardRegistrations::new(owner, shard)));
    let mut next = HashMap::clone(&cells.map.load());
    next.insert((owner, shard), cell.clone());
    cells.map.store(Arc::new(next));
    cell
}

fn clear_logical_store(owner: usize) {
    let cells = logical_cells();
    let removed: Vec<_> = {
        let _structure = cells.structure.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = cells.map.load();
        let removed: Vec<_> = current.iter()
            .filter(|((store, _), _)| *store == owner)
            .map(|(key, cell)| (*key, cell.clone()))
            .collect();
        if !removed.is_empty() {
            let mut next = HashMap::clone(&current);
            next.retain(|(store, _), _| *store != owner);
            cells.map.store(Arc::new(next));
        }
        removed
    };
    for ((_, shard), cell) in removed {
        let emptied = match cell.lock() {
            Ok(mut entries) => std::mem::replace(&mut *entries, ShardRegistrations::new(owner, shard)),
            Err(_) => continue,
        };
        drop(emptied);
    }
}

/// A shard's registrations, counted per visit in tests (the walk the retirement pass pays for).
fn counted_entries(entries: &ShardRegistrations) -> impl Iterator<Item = (&BlockKey, &Registration)> {
    entries.iter().inspect(|_| {
        #[cfg(test)]
        REGISTRATION_QUERY_VISITS.with(|count| count.set(count.get() + 1));
    })
}

/// A test-only view with the old table's shape: `shard` locks one cell, and reports a cell holding
/// nothing a reader could see (empty, no fold tracking -- what the table used to drop) as absent.
#[cfg(test)]
struct RegistryView {
    cells: Arc<HashMap<(usize, ShardId), Arc<Mutex<ShardRegistrations>>>>,
}

#[cfg(test)]
impl RegistryView {
    fn shard(&self, owner: usize, shard: ShardId) -> Option<std::sync::MutexGuard<'_, ShardRegistrations>> {
        let guard = self.cells.get(&(owner, shard))?.lock().unwrap();
        (!(guard.is_empty() && guard.folded_counts.is_none())).then_some(guard)
    }

    fn entries(&self, owner: usize, shard: ShardId) -> std::vec::IntoIter<(BlockKey, Registration)> {
        self.shard(owner, shard)
            .map(|entries| counted_entries(&entries).map(|(key, location)| (key.clone(), location.clone())).collect::<Vec<_>>())
            .unwrap_or_default()
            .into_iter()
    }

    fn has_store(&self, owner: usize) -> bool {
        self.cells.keys().any(|(store, shard)| *store == owner && self.shard(owner, *shard).is_some())
    }
}

#[cfg(test)]
struct TestRegistry;

#[cfg(test)]
impl TestRegistry {
    fn lock(&self) -> Result<RegistryView, std::convert::Infallible> {
        Ok(RegistryView { cells: logical_cells().map.load_full() })
    }
}

#[cfg(test)]
fn registry() -> TestRegistry {
    TestRegistry
}

#[cfg(test)]
#[path = "registration_scope_tests.rs"]
mod registration_scope_tests;

#[cfg(test)]
#[path = "a_registry_walk_copies_one_part_at_a_time.rs"]
mod a_registry_walk_copies_one_part_at_a_time;

#[cfg(test)]
#[path = "registry_walk_measure.rs"]
mod registry_walk_measure;

#[cfg(test)]
#[path = "registration_hash_tests.rs"]
mod registration_hash_tests;

/// Note that the blocks in `record` live in the record at `log_id`, carried by the WAL record
/// at `sequence`.
///
/// A later write of the same object replaces its entry, so a registration always names the
/// record holding the current block rather than a superseded one.
pub(super) fn register_record(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    staged_blocks: &[StagedBlock],
    log_id: u64,
    sequence: u64,
    store: &LocalWriteAheadLogStore,
) {
    let _ = register_record_with_outcomes(block_store, shard_id, staged_blocks, &[], log_id, sequence, store);
}

pub(super) fn register_record_with_outcomes(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    staged_blocks: &[StagedBlock],
    outcomes: &[crate::wal::WalOutcomeItem],
    log_id: u64,
    sequence: u64,
    store: &LocalWriteAheadLogStore,
) -> Vec<u64> {
    register_record_locations(block_store, shard_id, staged_blocks, outcomes, log_id, sequence, store, None, false, None, None, None)
}

pub(super) fn register_record_with_original(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    record: &crate::wal::WriteAheadLogRecord,
    log_id: u64,
    store: &LocalWriteAheadLogStore,
    original: Option<&Arc<crate::wal::AcceptedStringAppend>>,
) -> Vec<u64> {
    register_record_locations(block_store, shard_id, &record.staged_blocks, &record.outcomes,
        log_id, record.sequence, store, None, false, None, None, original)
}

/// Clone one current immutable append token, never scan another shard or retain a payload.
pub(super) fn original_string_append(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    object_id: u64,
    address: &crate::block_store::ElementEntry,
) -> Option<Arc<crate::wal::AcceptedStringAppend>> {
    if let Some(Some(location)) = physical::lookup(block_store, shard_id, object_id, super::live_block_key(address)) {
        return location.6.clone();
    }
    let cell = logical_cell(block_store.store_id(), shard_id)?;
    let entries = cell.lock().ok()?;
    entries.get(&(object_id, None))?.6.clone()
}

pub(super) fn register_shared_hash_record(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    staged_blocks: &[StagedBlock],
    outcomes: &[crate::wal::WalOutcomeItem],
    log_id: u64,
    sequence: u64,
    store: &LocalWriteAheadLogStore,
    projection: &[std::sync::Arc<str>],
    shard: &mut crate::engine::ShardState,
) -> Vec<u64> {
    let bindings = physical::bindings(outcomes, staged_blocks, true);
    let eligible = !staged_blocks.is_empty() && outcomes.iter().all(|item| item.kind == "hash" || item.resolved_address().is_none())
        && bindings.len() == staged_blocks.len();
    if eligible { physical::enable_fold_tracking(block_store, shard_id); }
    let mut retired_logical = Vec::new();
    let mut folded = register_record_locations(block_store, shard_id, staged_blocks, outcomes, log_id, sequence, store, Some(projection), eligible, Some(&mut retired_logical), eligible.then_some(bindings), None);
    if eligible {
        physical::retire_logical_hints(block_store, shard_id, shard, &retired_logical);
        let retired = physical::prune_hash_frames(block_store, shard_id, store, shard, outcomes);
        folded.retain(|key| !retired.contains(key));
    }
    folded
}

enum PhysicalIndexCoverage {
    All(usize),
    Selected(std::collections::HashSet<usize>),
}

impl PhysicalIndexCoverage {
    fn new(bindings: &[(physical::PhysicalKey, usize)], block_count: usize) -> Self {
        if bindings.len() == block_count
            && bindings.iter().enumerate().all(|(index, (_, selected))| index == *selected)
        {
            Self::All(block_count)
        } else {
            Self::Selected(bindings.iter().map(|(_, index)| *index).collect())
        }
    }

    fn contains(&self, index: usize) -> bool {
        match self {
            Self::All(count) => index < *count,
            Self::Selected(indices) => indices.contains(&index),
        }
    }

    fn covers_all(&self, block_count: usize) -> bool {
        match self {
            Self::All(count) => *count == block_count,
            Self::Selected(indices) => indices.len() == block_count
                && indices.iter().all(|index| *index < block_count),
        }
    }
}

fn register_record_locations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    staged_blocks: &[StagedBlock],
    outcomes: &[crate::wal::WalOutcomeItem],
    log_id: u64,
    sequence: u64,
    store: &LocalWriteAheadLogStore,
    projection: Option<&[std::sync::Arc<str>]>,
    shared_hash_frames: bool,
    mut retired_logical: Option<&mut Vec<(u64, Registration)>>,
    prepared_bindings: Option<Vec<(physical::PhysicalKey, usize)>>,
    original: Option<&Arc<crate::wal::AcceptedStringAppend>>,
) -> Vec<u64> {
    if staged_blocks.is_empty() {
        return Vec::new();
    }
    let physical_blocks = prepared_bindings.unwrap_or_else(|| physical::bindings(outcomes, staged_blocks, shared_hash_frames));
    let physical_indices = PhysicalIndexCoverage::new(&physical_blocks, staged_blocks.len());
    let all_physical = physical_indices.covers_all(staged_blocks.len());
    // Recovery must advance synthetic offsets even when no logical name plan is needed.
    let packed = inspect_registration_outcomes(outcomes, !all_physical);
    let build_names = || {
        let fallback_packed;
        let packed = if all_physical {
            fallback_packed = packed_objects(outcomes);
            &fallback_packed
        } else { &packed };
        let mut pool = std::collections::HashSet::new();
        staged_blocks.iter().enumerate().map(|(index, block)| {
            if physical_indices.contains(index) && !shared_hash_frames {
                RegistrationNames::Owned(Vec::new())
            } else { select_registration_names(block, packed, projection, &mut pool) }
        }).collect::<Vec<_>>()
    };
    let names = (!all_physical).then(|| build_names());
    let expected = names.as_ref().map_or(0, |names| names.iter().enumerate()
        .filter(|(index, _)| !physical_indices.contains(*index))
        .map(|(_, names)| names.len()).sum::<usize>()) + physical_blocks.len();
    let mut folded = physical::install_many(block_store, shard_id, physical_blocks.into_iter().map(|(key, index)| {
        let bytes = staged_blocks.get(index).map_or(0, |block| block.bytes.len() as u64);
        let location = Arc::new((store.clone(), log_id, sequence, expected, Some(index), bytes, original.cloned()));
        (key, location)
    }));
    folded.reserve(expected - folded.len());
    if all_physical
        && logical_cell(block_store.store_id(), shard_id)
            .is_none_or(|cell| cell.lock().is_ok_and(|entries| entries.is_empty()))
    {
        return folded;
    }
    let names = names.unwrap_or_else(build_names);
    let cell = logical_cell_or_insert(block_store.store_id(), shard_id);
    if let Ok(mut guard) = cell.lock() {
        if all_physical && guard.is_empty() {
            return folded;
        }
        let entries = &mut *guard;
        for (index, (block, names)) in staged_blocks.iter().zip(names).enumerate() {
            if names.len() == 0 { continue; }
            if physical_indices.contains(index) {
                if !entries.is_empty() {
                    let mut retire = |name| {
                        let key = (block.object_id, name);
                        if let Some(location) = entries.remove(&key) {
                            if let Some(retired) = retired_logical.as_deref_mut() {
                                retired.push((wal_resident_key(key.0, key.1.as_deref()), location));
                            }
                        }
                    };
                    match names {
                        RegistrationNames::Shared(fields) => {
                            for field in fields { retire(Some(field.clone())); }
                        }
                        RegistrationNames::Owned(names) => {
                            for name in names { retire(name); }
                        }
                    }
                }
                continue;
            }
            let location = std::sync::Arc::new((
                store.clone(), log_id, sequence, expected, Some(index), block.bytes.len() as u64, original.cloned(),
            ));
            let mut install = |name: Option<std::sync::Arc<str>>| {
                folded.push(wal_resident_key(block.object_id, name.as_deref()));
                entries.insert((block.object_id, name), location.clone());
            };
            match names {
                RegistrationNames::Shared(fields) => {
                    for name in fields { install(Some(name.clone())); }
                }
                RegistrationNames::Owned(names) => {
                    for name in names { install(name); }
                }
            }
        }
        // An emptied shard keeps its (empty) cell: see `LogicalCells`.
        if entries.is_empty() {
            entries.release_empty_capacity();
        }
    }
    folded
}

/// Register a block whose location came from the index rather than from an append.
///
/// The append path learns the log id by writing the record; a reload learns it by reading the
/// index. Same fact, different source, so it lands in the same table -- which is what lets the
/// read path stay exactly as it was.
pub(super) fn register_at(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    object_id: u64,
    element_name: Option<&str>,
    log_id: u64,
    sequence: u64,
    store: &LocalWriteAheadLogStore,
) {
    let cell = logical_cell_or_insert(block_store.store_id(), shard_id);
    // A statement, not the tail: the guard must drop before `cell` does.
    if let Ok(mut entries) = cell.lock() {
        entries.insert(
            block_key(object_id, element_name),
            std::sync::Arc::new((store.clone(), log_id, sequence, 0, None, 0, None)),
        );
    };
}

/// Recover the identity of a block that has no live model-map element, such as a tombstone.
///
/// Takes the framed record already read from `log_id` (a load reads them in batches, resolving
/// the segment layout once, rather than listing the log's segments for every value). `None` is an
/// id the log no longer holds.
pub(super) fn register_from_record(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    log_id: u64,
    frame: Option<Vec<u8>>,
    placements: &[(u64, u64)],
    store: &LocalWriteAheadLogStore,
) -> bool {
    let Some(bytes) = frame else {
        return false;
    };
    let Ok(record) = decode_wal_line(&bytes) else {
        return false;
    };
    if placements.iter().any(|(_, sequence)| *sequence != record.sequence) {
        return false;
    }
    let mut wanted = placements
        .iter()
        .map(|(folded, _)| *folded)
        .collect::<std::collections::BTreeSet<_>>();
    let recovered = physical::recover(block_store, shard_id, store, log_id, &record, &wanted);
    for folded in recovered { wanted.remove(&folded); }
    let packed = packed_objects(&record.outcomes);
    let mut pool = std::collections::HashSet::new();
    let names: Vec<_> = record.staged_blocks.iter().map(|block| {
        let mut names = registration_names(block, &packed, &mut pool);
        // Older indexes registered packed frames under the whole-object slot.
        if block.element_name.is_none() && wanted.contains(&wal_resident_key(block.object_id, None))
            && !names.iter().any(Option::is_none)
        {
            names.push(None);
        }
        names
    }).collect();
    let expected = names.iter().map(Vec::len).sum();
    let cell = logical_cell_or_insert(block_store.store_id(), shard_id);
    let Ok(mut entries) = cell.lock() else { return false };
    let mut found = std::collections::BTreeSet::new();
    for (index, (block, names)) in record.staged_blocks.iter().zip(names).enumerate() {
        let location = std::sync::Arc::new((
            store.clone(), log_id, record.sequence, expected, Some(index), block.bytes.len() as u64, None,
        ));
        for name in names {
            let folded = wal_resident_key(block.object_id, name.as_deref());
            if wanted.contains(&folded) {
                found.insert(folded);
                entries.insert((block.object_id, name), location.clone());
            }
        }
    }
    for folded in found { wanted.remove(&folded); }
    wanted.is_empty()
}

/// The lowest WAL sequence any of this shard's registrations IN THIS LOG still depends on, or
/// `None` when nothing is registered. WAL reclaim uses this as the block-retention floor: a
/// record at or above it may hold the only copy of a block the served index still points at, so
/// truncating it would turn an acked write into a MISSING read.
///
/// Filtered by log identity, not just shard id: the registry is process-wide and every
/// embedded engine serves shard 1, so without the filter one engine's registrations would pin
/// every other engine's reclaim floor forever.
pub(super) fn min_registered_sequence(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    store: &LocalWriteAheadLogStore,
) -> Option<u64> {
    #[cfg(test)]
    if FLOOR_IGNORES_REGISTRATIONS.with(|cell| cell.get()) {
        return None;
    }
    store.registered_block_floor(block_store.store_id(), shard_id)
}

#[cfg(test)]
thread_local! {
    /// Planted: the reclaim floor forgets every registration, so the only copy of a log-resident
    /// value can be truncated under a served index that still names it.
    pub(crate) static FLOOR_IGNORES_REGISTRATIONS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A necessary relocation-pressure signal, not permission to reclaim any record.
/// If every record between the oldest and newest live registrations is still needed,
/// relocating those blocks only exchanges live WAL bytes for live slab bytes.
pub(super) fn registered_record_span_has_holes(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    store: &LocalWriteAheadLogStore,
) -> bool {
    store.registered_block_span_has_holes(block_store.store_id(), shard_id)
}

/// How many registrations this shard is holding.
///
/// The registry resolves a synthetic address to the record carrying its bytes, and it is process
/// static: one entry per distinct object, held until the shard unloads. A test needs to see the
/// count to say anything about whether it grows with the log.
/// The objects this shard has registered, oldest WAL sequence first.
///
/// Oldest first because that is the order in which they stop being worth holding: the lowest
/// registered sequence is the one pinning the log's retention floor, so retiring it is what lets
/// reclaim move at all. Newest are kept because a block written a moment ago is the one a read is
/// most likely to want, and it is already in the record the writer just wrote.
/// Answers with the BLOCK, not the object: two elements of one object are two entries here and
/// retiring one of them does not retire the other, so a caller handed only the object id would
/// deregister a block it never looked at.
pub(super) fn oldest_registered_objects(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
) -> Vec<(u64, BlockKey)> {
    #[cfg(test)]
    OLDEST_REGISTERED_SCANS.with(|scans| scans.set(scans.get() + 1));
    let mut entries: Vec<(u64, BlockKey)> = Vec::new();
    for_each_registration_sliced(block_store.store_id(), shard_id, |block, location| {
        entries.push((location.2, block));
    });
    entries.sort_unstable();
    entries
}

pub(super) fn registration_count(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
) -> usize {
    let owner = block_store.store_id();
    let logical = match logical_cell(owner, shard_id) {
        Some(cell) => match cell.lock() {
            Ok(entries) => entries.len(),
            Err(_) => return 0,
        },
        None => 0,
    };
    logical + physical::count(block_store, shard_id)
}

pub(super) struct RegistrationRetirement {
    pub folded_key: u64,
    pub log_id: u64,
    pub sequence: u64,
    block: RetirementKey,
    location: Registration,
}

impl RegistrationRetirement {
    pub(super) fn object_id(&self) -> u64 {
        match &self.block {
            RetirementKey::Logical((object, _)) | RetirementKey::Physical((object, _)) => *object,
        }
    }
}

enum RetirementKey {
    Logical(BlockKey),
    Physical(physical::PhysicalKey),
}

/// Whether this shard holds any block-in-WAL registration, logical or physical. Deciding which
/// registrations to retire starts with a walk of every live block; with none registered there is
/// nothing to retire and the walk can be skipped. An unreadable registry reads as "yes".
pub(super) fn has_registrations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
) -> bool {
    let logical = match logical_cell(block_store.store_id(), shard_id) {
        None => false,
        Some(cell) => cell.lock().map(|entries| counted_entries(&entries).next().is_some()).unwrap_or(true),
    };
    logical || physical::has_entries(block_store, shard_id)
}

/// Try-only admission; an unknown answer cannot qualify the selected capture.
pub(super) fn try_has_physical_registrations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
) -> Option<bool> {
    physical::try_has_entries(block_store, shard_id)
}

/// A false answer makes the physical retirement pass empty. Unknown keeps the pass.
pub(super) fn has_physical_registrations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
) -> bool {
    physical::has_entries(block_store, shard_id)
}

pub(super) fn unreferenced_physical_registrations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    store: &LocalWriteAheadLogStore,
    shard: &super::ShardState,
    retain_live_real_frames: bool,
) -> Vec<RegistrationRetirement> {
    #[cfg(test)]
    crate::engine::compaction::ShardGuardHeldForTest::note_registry_walk();
    physical::retirements(block_store, shard_id, store, shard, retain_live_real_frames)
}

/// Visit every registration of a shard one part at a time, taking the registry lock for ONE part's
/// copy and releasing it before `visit` sees any entry. A registering writer therefore waits for a
/// 64th of the shard, not for the whole walk. Entries written or removed between parts may be seen
/// or missed; every caller either re-checks identity before acting (`Arc::ptr_eq`) or acts under
/// a guard that already refuses a shard that changed.
fn for_each_registration_sliced(
    owner: usize,
    shard_id: ShardId,
    mut visit: impl FnMut(BlockKey, Registration),
) {
    for part in 0..REGISTRATION_PARTS {
        let slice = {
            let Some(cell) = logical_cell(owner, shard_id) else { return };
            let Ok(entries) = cell.lock() else { return };
            entries.part_snapshot(part)
        };
        for (key, location) in slice { visit(key, location); }
        // Let a waiting writer take the lock before the next part's copy.
        std::thread::yield_now();
    }
}

/// Propose removals; the caller must publish an image that no longer needs them first.
pub(super) fn unreferenced_registrations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    store: &LocalWriteAheadLogStore,
    retained_objects: &std::collections::HashSet<u64>,
) -> Vec<RegistrationRetirement> {
    #[cfg(test)]
    crate::engine::compaction::ShardGuardHeldForTest::note_registry_walk();
    let owner = block_store.store_id();
    let mut candidates = Vec::new();
    // Folded placement keys are hashes. Preserve a collision with any retained object.
    let mut protected = std::collections::HashSet::<u64>::new();
    for_each_registration_sliced(owner, shard_id, |block, location| {
        let folded_key = wal_resident_key(block.0, block.1.as_deref());
        if retained_objects.contains(&block.0) {
            protected.insert(folded_key);
        } else if location.0.same_log(store) {
            candidates.push(RegistrationRetirement {
                folded_key, log_id: location.1, sequence: location.2,
                block: RetirementKey::Logical(block), location,
            });
        }
    });
    if !candidates.is_empty() {
        protected.extend(physical::folded_keys(block_store, shard_id));
        candidates.retain(|candidate| !protected.contains(&candidate.folded_key));
    }
    candidates
}

/// Called under the shard guard after durable publication. Never remove a replacement.
pub(super) fn retire_unchanged_registrations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    retirements: &[RegistrationRetirement],
) {
    let owner = block_store.store_id();
    let cell = logical_cell(owner, shard_id);
    let logical = match cell.as_ref().map(|cell| cell.lock()) {
        Some(Ok(guard)) => Some(guard),
        // Preserves the original behavior: a poisoned cell skips this chunk entirely.
        Some(Err(_)) => return,
        None => None,
    };
    apply_unchanged_registrations(
        retirements, logical,
        |retirement| {
            physical::retire(block_store, shard_id, retirement);
            None
        },
        |location| untrack_location(owner, shard_id, &location),
    );
}

/// A detached locator still contributes to the retention floor until its owner settles it.
/// Create this outside the serving guard and settle it after the guard is released.
pub(super) struct CheckpointRetirements<'a> {
    blocks: &'a crate::block_store::BlockStore,
    shard: ShardId,
    detached: Vec<Registration>,
}

impl<'a> CheckpointRetirements<'a> {
    pub(super) fn new(
        blocks: &'a crate::block_store::BlockStore, shard: ShardId, max_chunk: usize,
    ) -> Self {
        Self { blocks, shard, detached: Vec::with_capacity(max_chunk) }
    }

    pub(super) fn settle(&mut self) {
        let owner = self.blocks.store_id();
        for location in self.detached.drain(..) {
            untrack_location(owner, self.shard, &location);
        }
    }
}

impl Drop for CheckpointRetirements<'_> {
    fn drop(&mut self) {
        // Do not attempt another ledger operation during unwind. An unsettled count safely
        // retains its source rather than crediting a removal that did not finish.
        if !std::thread::panicking() {
            self.settle();
        }
    }
}

/// Like retire_unchanged_registrations, but never blocks on the block store's logical-cell
/// mutex: a contended cell declines the whole chunk (false) so the caller can leave it for a
/// later dump, instead of extending whatever guard it holds for as long as the cell is held
/// elsewhere. Mirrors the "never wait while owning a serving view" discipline the WAL writer's
/// own dump-input capture already uses.
#[cfg(test)]
pub(super) fn try_retire_unchanged_registrations(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    retirements: &[RegistrationRetirement],
) -> bool {
    let mut detached = CheckpointRetirements::new(block_store, shard_id, retirements.len());
    let applied = try_detach_checkpoint_registrations(&mut detached, retirements);
    detached.settle();
    applied
}

pub(super) fn try_detach_checkpoint_registrations(
    detached: &mut CheckpointRetirements<'_>,
    retirements: &[RegistrationRetirement],
) -> bool {
    let block_store = detached.blocks;
    let shard_id = detached.shard;
    let owner = block_store.store_id();
    let cell = logical_cell(owner, shard_id);
    let logical = match cell.as_ref().map(|cell| cell.try_lock()) {
        Some(Ok(guard)) => Some(guard),
        Some(Err(_)) => return false,
        None => None,
    };
    if retirements.iter().any(|r| matches!(&r.block, RetirementKey::Physical(_))) {
        // Admit both cells before changing either half of a mixed chunk.
        physical::try_with_retirement_cell(block_store, shard_id, |retire_physical| {
            apply_unchanged_registrations(retirements, logical, retire_physical, |location| {
                detached.detached.push(location);
            });
        })
    } else {
        apply_unchanged_registrations(retirements, logical, |_| None, |location| {
            detached.detached.push(location);
        });
        true
    }
}

fn apply_unchanged_registrations(
    retirements: &[RegistrationRetirement],
    mut logical: Option<std::sync::MutexGuard<'_, ShardRegistrations>>,
    mut retire_physical: impl FnMut(&RegistrationRetirement) -> Option<Registration>,
    mut after_detach: impl FnMut(Registration),
) {
    for retirement in retirements {
        let RetirementKey::Logical(block) = &retirement.block else {
            if let Some(location) = retire_physical(retirement) {
                after_detach(location);
            }
            continue;
        };
        let Some(entries) = logical.as_deref_mut() else { continue };
        let unchanged = entries.get(block)
            .is_some_and(|current| std::sync::Arc::ptr_eq(current, &retirement.location));
        if unchanged {
            if let Some(location) = entries.detach(block) {
                after_detach(location);
            }
            entries.release_empty_capacity();
        }
    }
}

/// Retire one object's registration.
///
/// Called when its block stops being log-resident -- materialised into the block store, so the
/// index now names a real slab. Keeping it would pin the WAL retention floor to a record nothing
/// needs, which is not a leak of bytes but of RECLAIM: the floor is the lowest live registration,
/// so one stale entry holds the whole log.
pub(super) fn deregister(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    object_id: u64,
    element_name: Option<&str>,
) {
    if let Some(cell) = logical_cell(block_store.store_id(), shard_id) {
        if let Ok(mut entries) = cell.lock() {
            entries.remove(&block_key(object_id, element_name));
            entries.release_empty_capacity();
        };
    }
}


/// Forget a shard's registrations. Called when the shard unloads; a reload replays the WAL and
/// re-derives whatever it needs.
pub(super) fn clear_shard(block_store: &crate::block_store::BlockStore, shard_id: ShardId) {
    physical::clear_shard(block_store.store_id(), shard_id);
    let owner = block_store.store_id();
    if let Some(cell) = logical_cell(owner, shard_id) {
        let emptied = match cell.lock() {
            Ok(mut entries) => Some(std::mem::replace(&mut *entries, ShardRegistrations::new(owner, shard_id))),
            Err(_) => None,
        };
        drop(emptied);
    }
}

pub(crate) fn clear_store_registrations(owner: usize) {
    physical::clear_store(owner);
    clear_logical_store(owner);
}

#[cfg(test)]
#[test]
fn registrations_live_until_the_final_store_owner_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
    let clone = blocks.clone();
    let owner = blocks.store_id();
    let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
    register_at(&blocks, 1, 42, None, 1, 1, &wal);
    assert_eq!(registration_count(&clone, 1), 1);
    drop(blocks);
    assert_eq!(registration_count(&clone, 1), 1);
    drop(clone);
    assert!(!registry().lock().unwrap().has_store(owner));
    let next = crate::block_store::BlockStore::new(dir.path().join("next"));
    assert_ne!(next.store_id(), owner);
    assert_eq!(registration_count(&next, 1), 0);
}

#[cfg(test)]
mod shared_registration_tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Arc;
    use crate::engine::container_blocks::{encode_utf8_container_block, select_container_element, ContainerElementRead};

    #[test]
    fn shared_registration_checks_hints_and_pools_fallback_names() {
        let block = StagedBlock {
            object_id: 42,
            element_name: None,
            bytes: encode_utf8_container_block(&[("first", b"one"), ("second", b"two")]),
        };
        let packed = HashSet::from([42]);
        let fields: Vec<Arc<str>> = ["first", "second"].into_iter().map(Arc::from).collect();
        let mut pool = HashSet::new();
        let RegistrationNames::Shared(names) = select_registration_names(&block, &packed, Some(&fields), &mut pool)
            else { panic!("matching frames must reuse the projection") };
        assert!(std::ptr::eq(names.as_ptr(), fields.as_ptr()));
        assert!(pool.is_empty());
        let wrong = [Arc::from("second"), Arc::from("first")];
        let RegistrationNames::Owned(first) = select_registration_names(&block, &packed, Some(&wrong), &mut pool)
            else { panic!("mismatched projections must decode the actual frame") };
        let RegistrationNames::Owned(second) = select_registration_names(&block, &packed, None, &mut pool)
            else { panic!("no projection") };
        assert_eq!(pool.len(), 2);
        for (index, field) in fields.iter().enumerate() {
            assert_eq!(first[index].as_deref(), Some(field.as_ref()));
            assert!(Arc::ptr_eq(first[index].as_ref().unwrap(), second[index].as_ref().unwrap()));
        }
        let RegistrationNames::Owned(scalar) = select_registration_names(&block, &HashSet::new(), Some(&fields), &mut pool)
            else { panic!("non-hash payloads cannot use hash aliases") };
        assert_eq!(scalar, [None]);
    }

    #[test]
    fn shared_registration_preserves_empty_and_corrupt_fallbacks() {
        let packed = HashSet::from([42]);
        let mut pool = HashSet::new();
        let fields = [Arc::from("first")];
        for bytes in [Vec::new(), b"not framed".to_vec(),
            encode_utf8_container_block(&[("first", b"one")])[..10].to_vec(),
            encode_utf8_container_block::<&str, &[u8]>(&[])] {
            let block = StagedBlock { object_id: 42, element_name: None, bytes };
            let RegistrationNames::Owned(names) = select_registration_names(&block, &packed, Some(&fields), &mut pool)
                else { panic!("invalid or empty frames must retain generic behavior") };
            assert_eq!(names, [None]);
        }
        assert!(pool.is_empty());
    }

    fn assert_shared_rows(engine: &crate::engine::TemporalEngine) {
        let owner = engine.block_store.store_id();
        assert_eq!(registry().lock().unwrap().entries(owner, 1).count(), 0);
        assert_eq!(physical::count(&engine.block_store, 1), 8);
        engine.shards.with_state(1, |state| {
            let shard = state.unwrap();
            assert_eq!(shard.wal_resident_blocks.len(), 8);
            let mut allocations = HashSet::new();
            for row in 0..8u8 {
                let key = format!("row-{row}");
                let object = crate::engine::stable_block_object_id(1, "hash", &key);
                let fields = shard.bucket_index.hashes.get(&key).unwrap();
                for name in fields.keys() { allocations.insert(Arc::as_ptr(name) as *const () as usize); }
                for field in 0..3u8 {
                    let name = format!("field-{field}");
                    let address = fields.get(&name).unwrap();
                    let location = physical::lookup(&engine.block_store, 1, object,
                        crate::engine::live_block_key(address)).unwrap().unwrap();
                    assert_eq!(location.4, Some(row as usize));
                    let frame = read_block_at(&engine.block_store, 1, object, Some(&name), address).unwrap();
                    let ContainerElementRead::Found(value) = select_container_element(&frame, &name)
                        else { panic!("registered field must select a value") };
                    assert_eq!(value, vec![row * 3 + field; 48]);
                }
            }
            assert_eq!(allocations.len(), 3, "one field-name allocation per column, not per row");
        });
    }

    #[test]
    fn shared_registration_reuses_names_on_commit_and_recovery() {
        use crate::types::{BatchHashMultiSetRequest, BatchHashMultiSetRow, BatchHashMultiSetValue};
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            let engine = crate::engine::TemporalEngine::with_local_dirs(64 * 1024 * 1024,
                dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"));
            engine.load_shard(1);
            engine
        };
        let engine = open();
        let (response, completed) = engine.batch_execute_shared_hash_rows(BatchHashMultiSetRequest {
            shard_id: 1,
            fields: (0..3).map(|field| format!("field-{field}")).collect(),
            rows: (0..8u8).map(|row| BatchHashMultiSetRow(format!("row-{row}"),
                (0..3u8).map(|field| BatchHashMultiSetValue(vec![row * 3 + field; 48])).collect())).collect(),
            ttl_ms: None,
        });
        assert!(response.status.ok, "{:?}", response.status);
        assert_eq!(response.applied, 8);
        assert_eq!(completed.len(), 8);
        assert_shared_rows(&engine);
        engine.write_ahead_log_store().flush(1).unwrap();
        drop(engine);
        let recovered = open();
        assert_shared_rows(&recovered);
    }
}

/// Read the block for `object_id` back out of the record carrying it.
///
/// `None` means the object was never registered, its record has been reclaimed, or the record
/// does not carry that block -- in every case the caller falls through to the behaviour it had
/// before, so this can only turn a miss into a hit.
pub(super) fn read_block(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    object_id: u64,
    element_name: Option<&str>,
) -> Option<Vec<u8>> {
    let location = {
        let cell = logical_cell(block_store.store_id(), shard_id)?;
        let entries = cell.lock().ok()?;
        entries.get(&block_key(object_id, element_name))
            .or_else(|| entries.get(&block_key(object_id, None)))?
            .clone()
    };
    read_registration(&location, shard_id, object_id, element_name)
}

pub(super) fn read_block_at(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    object_id: u64,
    element_name: Option<&str>,
    address: &crate::block_store::ElementEntry,
) -> Option<Vec<u8>> {
    if let Some(value) = read_snapshot::try_read(
        block_store, shard_id, object_id, element_name, address,
    ) {
        return value;
    }
    match physical::lookup(block_store, shard_id, object_id, super::live_block_key(address)) {
        Some(Some(location)) => read_registration(&location, shard_id, object_id, element_name),
        Some(None) => read_logical_block_at(block_store, shard_id, object_id, element_name, address),
        None => read_block(block_store, shard_id, object_id, element_name),
    }
}

fn read_logical_block_at(
    block_store: &crate::block_store::BlockStore,
    shard_id: ShardId,
    object_id: u64,
    element_name: Option<&str>,
    address: &crate::block_store::ElementEntry,
) -> Option<Vec<u8>> {
    let location = {
        let cell = logical_cell(block_store.store_id(), shard_id)?;
        let entries = cell.lock().ok()?;
        entries.get(&block_key(object_id, element_name))
            .or_else(|| entries.get(&block_key(object_id, None)))?.clone()
    };
    read_logical_registration_at(&location, shard_id, object_id, element_name, address)
}

fn read_logical_registration_at(
    location: &Registration,
    shard_id: ShardId,
    object_id: u64,
    element_name: Option<&str>,
    address: &crate::block_store::ElementEntry,
) -> Option<Vec<u8>> {
    let (store, log_id, sequence, _, selected, _, _) = &**location;
    read_block_from_checkpoint_record(store, shard_id, *log_id, *sequence, *selected, object_id, element_name, address)
}

pub(super) fn read_block_from_checkpoint_record(
    store: &LocalWriteAheadLogStore,
    shard_id: ShardId,
    log_id: u64,
    sequence: u64,
    selected: Option<usize>,
    object_id: u64,
    element_name: Option<&str>,
    address: &crate::block_store::ElementEntry,
) -> Option<Vec<u8>> {
    let bytes = store.read_frame_at_log_id(shard_id, log_id).ok()??;
    let record = decode_wal_line(&bytes).ok()?;
    if record.sequence != sequence { return None; }
    let bindings = outcome_block_bindings(&record.outcomes, &record.staged_blocks);
    let index = *bindings.get(&(object_id, super::live_block_key(address)))?;
    if selected.is_some_and(|selected| selected != index) { return None; }
    let block = record.staged_blocks.get(index)?;
    (names_block(block, object_id, element_name) || names_block(block, object_id, None))
        .then(|| block.bytes.clone())
}

fn read_registration(
    location: &Registration,
    shard_id: ShardId,
    object_id: u64,
    element_name: Option<&str>,
) -> Option<Vec<u8>> {
    let (store, log_id, sequence, _, index, _, _) = &**location;
    // One batch record carries many blocks, and an ingest reads several of the fields its own
    // batch just wrote -- so the same record used to be pread and re-parsed once per block. WAL
    // records are immutable once written (append-only), so a small decoded-record LRU cannot go
    // stale: a superseding write registers a NEWER log_id and old entries simply age out.
    let cached = cached_record(store, shard_id, *log_id);
    if let Some(blocks) = cached {
        if let Some(index) = index {
            return blocks.get(*index).filter(|block| block.object_id == object_id)
                .map(|block| block.bytes.clone());
        }
        if let Some(block) = blocks
            .iter()
            .find(|block| names_block(block, object_id, element_name))
            .or_else(|| blocks.iter().find(|block| names_block(block, object_id, None)))
        {
            return Some(block.bytes.clone());
        }
    }
    // Read the carrying frame once, without fetching unrelated records after it or retrying
    // overlapping windows when a large record exceeds the initial read size.
    let bytes = if let Some(index) = index {
        match store.read_carried_block_at_log_id(shard_id, *log_id, *sequence, *index,
                                               object_id, element_name).ok()?? {
            crate::wal::CarriedBlockRead::Block(bytes) => return Some(bytes),
            crate::wal::CarriedBlockRead::Record(bytes) => bytes,
        }
    } else {
        store.read_frame_at_log_id(shard_id, *log_id).ok()??
    };
    let blocks = crate::wal::decode_carried_blocks(&bytes).ok()?;
    let blocks = cache_record(store, shard_id, *log_id, blocks);
    if let Some(index) = index {
        return blocks.get(*index).filter(|block| block.object_id == object_id)
            .map(|block| block.bytes.clone());
    }
    blocks
        .iter()
        .find(|block| names_block(block, object_id, element_name))
        .or_else(|| blocks.iter().find(|block| names_block(block, object_id, None)))
        .map(|block| block.bytes.clone())
}

/// Whether this carried block is the one the read asked for.
///
/// BOTH TERMS, and that is the change this module exists for. `find` returns the first match and
/// cannot see an ambiguity, so a predicate that tests less than the block's full identity does not
/// answer "not found" when two blocks match -- it answers with whichever one it reached first. On
/// this path that is not a miss the caller falls through on; it is a plausible block of the right
/// object served for an element nobody asked about, which the caller then caches and serves.
///
/// Written once and used at both sites deliberately. The two were separate copies of a one-line
/// predicate, which is how one of them would come to test one term while the other tested two.
fn names_block(block: &StagedBlock, object_id: u64, element_name: Option<&str>) -> bool {
    block.object_id == object_id && block.element_name.as_deref() == element_name
}

/// Decoded staged blocks of recently read records, keyed by (log identity, shard, log id).
/// Tiny on purpose: the working set is "the record(s) the current request's batch just wrote".
/// Entries cannot go stale: WAL records are immutable, a superseding write registers a newer
/// log id, and the post-dump WAL sweep never truncates a registered record (its floor).
type SharedRecordBlocks = Arc<Vec<StagedBlock>>;
type CachedRecord = (crate::wal::WriteAheadLogIdentity, ShardId, u64, SharedRecordBlocks);

fn cached_record(store: &LocalWriteAheadLogStore, shard_id: ShardId, log_id: u64) -> Option<SharedRecordBlocks> {
    let cache = record_lru().lock().ok()?;
    cache.iter().find(|(s, shard, l, _)|
        *shard == shard_id && *l == log_id && s.same_log(store))
        .map(|(_, _, _, blocks)| Arc::clone(blocks))
}

fn cache_record(
    store: &LocalWriteAheadLogStore,
    shard_id: ShardId,
    log_id: u64,
    blocks: Vec<StagedBlock>,
) -> SharedRecordBlocks {
    let blocks = Arc::new(blocks);
    let mut retired = None;
    if let Ok(mut cache) = record_lru().lock() {
        if let Some((_, _, _, existing)) = cache.iter().find(|(s, shard, l, _)|
            *shard == shard_id && *l == log_id && s.same_log(store))
        {
            return Arc::clone(existing);
        }
        if cache.len() >= 8 {
            retired = Some(cache.remove(0));
        }
        cache.push((store.weak_identity(), shard_id, log_id, Arc::clone(&blocks)));
    }
    // Releasing a full decoded batch can free many payloads; keep it outside the cache lock.
    drop(retired);
    blocks
}

fn record_lru() -> &'static Mutex<Vec<CachedRecord>> {
    static LRU: OnceLock<Mutex<Vec<CachedRecord>>> = OnceLock::new();
    LRU.get_or_init(|| Mutex::new(Vec::new()))
}

#[cfg(test)]
pub(super) fn decoded_record_cache_shape_for_test() -> (usize, usize) {
    let cache = record_lru().lock().unwrap();
    (cache.len(), cache.iter().flat_map(|(_, _, _, blocks)| blocks.iter())
        .map(|block| block.bytes.len()).sum())
}

#[cfg(test)]
#[path = "tests/shared_wal_record_cache.rs"]
mod shared_wal_record_cache_tests;

#[cfg(test)]
mod logical_cell_tests {
    use super::*;

    /// ONE SHARD'S REGISTRATIONS DO NOT WAIT FOR ANOTHER'S. Shard 2's logical cell is held, as a
    /// write registering blocks on shard 2 holds it, while another thread registers a block on
    /// shard 1 and counts it: both must finish. The process-wide registry this replaces made them
    /// wait.
    #[test]
    fn a_shard_registers_blocks_while_another_shards_logical_cell_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
        let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
        register_at(&blocks, 2, 7, None, 1, 1, &wal);
        let held_cell = logical_cell(blocks.store_id(), 2).expect("shard 2 has a logical cell");
        let held = held_cell.lock().unwrap();
        let (done, finished) = std::sync::mpsc::channel();
        let worker_blocks = blocks.clone();
        let worker_wal = wal.clone();
        let handle = std::thread::spawn(move || {
            register_at(&worker_blocks, 1, 42, None, 2, 2, &worker_wal);
            let _ = done.send(registration_count(&worker_blocks, 1));
        });
        let result = finished.recv_timeout(std::time::Duration::from_secs(10));
        drop(held);
        handle.join().expect("the shard 1 thread panicked");
        assert_eq!(result, Ok(1), "shard 1's registration waited for shard 2's logical cell");
    }

    /// A LOGICAL CELL IS NEVER DROPPED BEFORE ITS STORE CLOSES. After `clear_shard` the shard still
    /// has the SAME cell, now empty, and it still takes new registrations.
    #[test]
    fn clearing_a_shard_empties_its_logical_cell_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
        let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
        register_at(&blocks, 1, 42, None, 1, 1, &wal);
        let before = logical_cell(blocks.store_id(), 1).expect("shard 1 has a logical cell");
        clear_shard(&blocks, 1);
        let after = logical_cell(blocks.store_id(), 1).expect("clearing a shard removed its logical cell");
        assert!(Arc::ptr_eq(&before, &after), "clearing a shard replaced its logical cell");
        assert_eq!(registration_count(&blocks, 1), 0, "clearing a shard left a registration");
        register_at(&blocks, 1, 43, None, 2, 2, &wal);
        assert_eq!(registration_count(&blocks, 1), 1);
    }
}
