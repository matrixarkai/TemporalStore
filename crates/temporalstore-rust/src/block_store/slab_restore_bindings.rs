// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::{BTreeMap, BTreeSet};
use crate::served_storage::MaintenanceOwner;
use std::io::{self, ErrorKind};
use std::path::Path;

use super::record::{encode_slab_owner, slab_owner, OWNED_SLAB_HEADER_LEN};
use super::{make_block_address_word, BlockAddress, ElementEntry, MAX_ADDRESSABLE_BLOCK_SLAB_ID};
use super::{BlockStoreError, catalog_publication::CatalogGuard};

const MAGIC: &[u8; 8] = b"TSBIND02";
const MAX_IDENTITY_BYTES: usize = 4096;
const WATERMARK_FORMAT: &[u8; 8] = b"TSRANGE2";
const WATERMARK_NAME: &str = "slab-restore-watermark";

pub(super) fn read_restore_watermark(root: &Path) -> io::Result<Option<(u64, u64)>> {
    let bytes = match crate::served_storage::read(root.join(WATERMARK_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let (body, checksum) = bytes
        .split_last_chunk::<4>()
        .ok_or_else(|| invalid("truncated slab restore watermark"))?;
    let range = body
        .strip_prefix(WATERMARK_FORMAT)
        .filter(|range| range.len() == 16)
        .ok_or_else(|| invalid("invalid slab restore watermark"))?;
    let high = u64::from_le_bytes(range[..8].try_into().unwrap());
    let legacy_cursor = u64::from_le_bytes(range[8..].try_into().unwrap());
    if high > MAX_ADDRESSABLE_BLOCK_SLAB_ID
        || legacy_cursor >= high
        || crate::checksum::crc32c(body) != u32::from_le_bytes(*checksum)
    {
        return Err(invalid("invalid slab restore watermark"));
    }
    Ok(Some((high, legacy_cursor)))
}

pub(super) fn persist_restore_watermark(
    owner: &MaintenanceOwner,
    root: &Path,
    high: u64,
    legacy_cursor: u64,
) -> io::Result<()> {
    let mut bytes = [0u8; 28];
    bytes[..8].copy_from_slice(WATERMARK_FORMAT);
    bytes[8..16].copy_from_slice(&high.to_le_bytes());
    bytes[16..24].copy_from_slice(&legacy_cursor.to_le_bytes());
    let checksum = crate::checksum::crc32c(&bytes[..24]);
    bytes[24..].copy_from_slice(&checksum.to_le_bytes());
    persist_restore_metadata(owner, &root.join(WATERMARK_NAME), &bytes)
}

fn persist_restore_metadata(owner: &MaintenanceOwner, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temp = path.with_extension("tmp");
    crate::served_storage::write_restore_metadata(owner, &temp, path, bytes)?;
    super::sync_parent_dir(path)
}

fn valid_generation(generation: &str) -> bool {
    generation.len() == 64 && generation.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(super) fn persist_lazy_manifest(owner: &MaintenanceOwner, root: &Path, generation: &str, bytes: &[u8]) -> io::Result<()> {
    if !valid_generation(generation) {
        return Err(invalid("invalid checkpoint generation fingerprint"));
    }
    let path = root.join(format!("lazy-checkpoint-{generation}.manifest"));
    owner.check(&path)?;
    match crate::served_storage::read(&path) {
        Ok(existing) if existing == bytes => owner.check(&path),
        Ok(_) => Err(invalid("saved lazy checkpoint manifest changed")),
        Err(error) if error.kind() == ErrorKind::NotFound => persist_restore_metadata(owner, &path, bytes),
        Err(error) => Err(error),
    }
}

pub(super) fn lazy_manifest_reads(
    root: &Path,
) -> io::Result<impl Iterator<Item = io::Result<(String, Vec<u8>)>>> {
    Ok(lazy_manifest_paths(root)?.into_iter().map(|(generation, path)| {
        Ok((generation, crate::served_storage::read(path)?))
    }))
}

fn lazy_manifest_paths(root: &Path) -> io::Result<Vec<(String, std::path::PathBuf)>> {
    let entries = match crate::served_storage::list(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut manifests = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(generation) = name
            .to_str()
            .and_then(|name| name.strip_prefix("lazy-checkpoint-"))
            .and_then(|name| name.strip_suffix(".manifest"))
        else {
            continue;
        };
        if !valid_generation(generation) {
            return Err(invalid("invalid saved lazy checkpoint name"));
        }
        manifests.push((generation.to_owned(), entry.path()));
    }
    Ok(manifests)
}

pub(super) fn has_lazy_manifests(root: &Path) -> io::Result<bool> {
    let entries = match crate::served_storage::list(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let name = entry?.file_name();
        if name
            .to_str()
            .is_some_and(|name| name.starts_with("lazy-checkpoint-") && name.ends_with(".manifest"))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn ordered_source_ids(ids: &[u32]) -> std::borrow::Cow<'_, [u32]> {
    if ids.windows(2).all(|pair| pair[0] < pair[1]) {
        return std::borrow::Cow::Borrowed(ids);
    }
    let mut sorted = ids.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    std::borrow::Cow::Owned(sorted)
}

#[cfg(test)]
thread_local! {
    static BINDING_PROBE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn binding_probe() {
    let check = BINDING_PROBE.with(|probe| probe.borrow_mut().take());
    if let Some(check) = check { check(); }
}

impl super::BlockStore {
    // A retry may find this destination's earlier transfers recorded in the
    // same Index. Only checked allocator bindings can explain those slab IDs.
    pub(crate) fn prior_transfer_ids(&self) -> io::Result<BTreeSet<u64>> {
        let root = &self.read_view.root;
        self.manifest_owner.check(root)?;
        let mut ids = BTreeSet::new();
        let Some((high, _)) = read_restore_watermark(root)? else { return Ok(ids) };
        for entry in crate::served_storage::list(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(lineage) = name.to_str().and_then(|name| name.strip_prefix("slab-restore-"))
                .and_then(|name| name.strip_suffix(".bindings")) else { continue };
            if !valid_generation(lineage) { return Err(invalid("invalid restore lineage")); }
            let bytes = crate::served_storage::read(entry.path())?;
            let bindings = SlabRestoreBindings::decode(&bytes, MAX_ADDRESSABLE_BLOCK_SLAB_ID as u32)?;
            if bindings.by_source.len() != 1 { return Err(invalid("ambiguous restore lineage")); }
            for id in bindings.local_slab_ids(lineage)? {
                if id > high || !ids.insert(id) { return Err(invalid("invalid restore allocation")); }
            }
        }
        self.manifest_owner.check(root)?;
        Ok(ids)
    }
}

pub(super) fn load_or_bind_checkpoint(
    inner: &mut CatalogGuard<'_>,
    generation: &str,
    source_ids: &[u32],
    allow_reserve: bool,
) -> Result<SlabRestoreBindings, BlockStoreError> {
    inner.check_owned_recovery()?;
    if !valid_generation(generation) {
        return Err(invalid("invalid checkpoint generation fingerprint").into());
    }
    let max = MAX_ADDRESSABLE_BLOCK_SLAB_ID as u32;
    if source_ids.is_empty() {
        return Ok(SlabRestoreBindings::default());
    }
    let owner = inner.store().manifest_owner.clone();
    let path = inner.root.join(format!("slab-restore-{generation}.bindings"));
    owner.check(&path)?;
    // The caller holds the legacy writer across both unlocked sections.
    // Sorting, checksum verification and map construction need no catalog.
    let (ids, existing) = inner.unlocked(|| {
        let ids = ordered_source_ids(source_ids);
        if ids.last().is_some_and(|&id| id > max) {
            return Err(invalid("invalid source slab ID").into());
        }
        let bytes = match crate::served_storage::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound && allow_reserve => {
                return Ok((ids, None));
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Err(io::Error::new(ErrorKind::NotFound, "checkpoint bindings not found").into());
            }
            Err(error) => return Err(error.into()),
        };
        #[cfg(test)]
        binding_probe();
        let bindings = SlabRestoreBindings::decode(&bytes, max)?;
        if bindings.by_source.len() != 1 || !bindings.by_source.get(generation)
            .is_some_and(|slabs| slabs.keys().copied().eq(ids.iter().copied()))
        {
            return Err(invalid("stored bindings disagree with checkpoint generation").into());
        }
        Ok((ids, Some(bindings)))
    })?;
    inner.check_owned_recovery()?;
    owner.check(&path)?;
    if let Some(bindings) = existing {
        if bindings.destination_ids.last().is_some_and(|&id| u64::from(id) > inner.owned_highest_id) {
            return Err(invalid("stored bindings disagree with checkpoint generation").into());
        }
        return Ok(bindings);
    }
    let reserved = inner.reserve_checkpoint_slab_ids(ids.len() as u64)?;
    let bindings = inner.unlocked(|| {
        #[cfg(test)]
        binding_probe();
        let mut bindings = SlabRestoreBindings::default();
        let mut slabs = BTreeMap::new();
        for (source, local) in ids.iter().copied().zip(reserved) {
            let local = u32::try_from(local).map_err(|_| invalid("invalid physical slab binding"))?;
            bindings.insert_ordered(&mut slabs, source, local, max)?;
        }
        if slabs.len() != ids.len() {
            return Err(invalid("incomplete slab reservation").into());
        }
        bindings.by_source.insert(generation.to_owned(), slabs);
        persist_restore_metadata(&owner, &path, &bindings.encode())?;
        Ok(bindings)
    })?;
    inner.check_owned_recovery()?;
    Ok(bindings)
}

/// Exact durable identity of a source allocation lineage. This value must come
/// from the producer's durable metadata, rather than from a shard number alone.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SourceSlab {
    pub lineage: String,
    pub slab_id: u32,
}

/// A restore plan owns no allocator state. Register only IDs reserved by the
/// destination allocator. Persist the encoded plan inside the checked recovery
/// transaction before publishing any address that uses it.
#[derive(Debug, Default)]
pub struct SlabRestoreBindings {
    by_source: BTreeMap<String, BTreeMap<u32, u32>>,
    destination_ids: BTreeSet<u32>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

/// The allocator reserves consecutive local IDs even when source IDs
/// are sparse. Keep only the original ID at each local offset after restore.
#[derive(Debug)]
pub(crate) struct CheckpointSlabIds {
    first: u32,
    originals: Box<[u32]>,
}

impl CheckpointSlabIds {
    pub(crate) fn bounds(&self) -> (u64, u64) {
        let first = u64::from(self.first);
        (first, first + self.originals.len() as u64 - 1)
    }

    pub(crate) fn original(&self, local: u64) -> Option<u32> {
        let offset = usize::try_from(local.checked_sub(u64::from(self.first))?).ok()?;
        self.originals.get(offset).copied()
    }

    pub(crate) fn translate(
        &self, local: u64, bytes: &mut [u8], owner: Option<u64>,
    ) -> Result<(), BlockStoreError> {
        let original = self.original(local).ok_or_else(|| invalid("missing physical slab binding"))?;
        retarget_slab(original, local, bytes, owner)
    }
}

fn retarget_slab(
    original: u32, local: u64, bytes: &mut [u8], owner: Option<u64>,
) -> Result<(), BlockStoreError> {
    if let Some(owner) = owner {
        if slab_owner(bytes, u64::from(original))? != Some(owner) {
            return Err(invalid("slab does not match the declared transfer owner").into());
        }
        bytes[..OWNED_SLAB_HEADER_LEN].copy_from_slice(&encode_slab_owner(local, owner));
    }
    Ok(())
}

impl SlabRestoreBindings {
    pub(crate) fn translate_entry(
        &self,
        lineage: &str,
        entry: &mut ElementEntry,
    ) -> io::Result<()> {
        let local_id = self.translate_slab_id(lineage, entry.block_slab_id())?;
        entry.address =
            BlockAddress::from_word(make_block_address_word(local_id, entry.offset() as u32));
        Ok(())
    }

    pub(crate) fn translate_slab_id(&self, lineage: &str, source_id: u64) -> io::Result<u32> {
        if crate::wal_record::is_wal_resident(source_id) {
            return Err(invalid("synthetic address requires WAL translation"));
        }
        let source_id = u32::try_from(source_id).map_err(|_| invalid("invalid source slab ID"))?;
        self.resolve_physical(lineage, source_id)
    }

    // Used only while constructing a new table. The caller validates and
    // stores the lineage once for the entire run of ordered source IDs.
    fn insert_ordered(
        &mut self, slabs: &mut BTreeMap<u32, u32>, source: u32, local: u32, limit: u32,
    ) -> io::Result<()> {
        let limit = limit.min(MAX_ADDRESSABLE_BLOCK_SLAB_ID as u32);
        if source > limit || local > limit {
            return Err(invalid("invalid physical slab binding"));
        }
        if slabs.last_key_value().is_some_and(|(&prior, _)| prior >= source) {
            return Err(invalid("source slabs must be unique and ordered"));
        }
        if !self.destination_ids.insert(local) {
            return Err(invalid("destination slab already belongs to a different source"));
        }
        slabs.insert(source, local);
        Ok(())
    }

    pub fn bind(&mut self, source: SourceSlab, local_id: u32, max_id: u32) -> io::Result<()> {
        let max_id = max_id.min(MAX_ADDRESSABLE_BLOCK_SLAB_ID as u32);
        if source.lineage.is_empty()
            || source.lineage.len() > MAX_IDENTITY_BYTES
            || source.slab_id > max_id
            || local_id > max_id
        {
            return Err(invalid("invalid physical slab binding"));
        }
        if let Some(previous) = self
            .by_source
            .get(&source.lineage)
            .and_then(|slabs| slabs.get(&source.slab_id))
        {
            if *previous == local_id {
                return Ok(());
            }
            return Err(invalid("source slab already has a different destination"));
        }
        if !self.destination_ids.insert(local_id) {
            return Err(invalid(
                "destination slab already belongs to a different source",
            ));
        }
        self.by_source
            .entry(source.lineage)
            .or_default()
            .insert(source.slab_id, local_id);
        Ok(())
    }

    pub fn resolve(&self, source: &SourceSlab) -> io::Result<u32> {
        self.resolve_physical(&source.lineage, source.slab_id)
    }

    /// Resolve the slab half only. Callers retain the original offset and
    /// block metadata, and handle synthetic WAL addresses before this lookup.
    pub fn resolve_physical(&self, lineage: &str, source_id: u32) -> io::Result<u32> {
        self.by_source
            .get(lineage)
            .and_then(|slabs| slabs.get(&source_id))
            .copied()
            .ok_or_else(|| invalid("missing physical slab binding"))
    }

    /// Retarget already integrity-checked transfer bytes to their reserved local ID.
    /// Record offsets and payload checksums remain valid because the slab header
    /// keeps its size and the records do not encode a physical slab ID.
    pub(crate) fn translate_slab(
        &self,
        source: &SourceSlab,
        bytes: &mut [u8],
        owner: Option<u64>,
    ) -> Result<u32, BlockStoreError> {
        let local = self.resolve(source)?;
        retarget_slab(source.slab_id, u64::from(local), bytes, owner)?;
        Ok(local)
    }

    pub(crate) fn local_slab_ids(&self, lineage: &str) -> io::Result<impl Iterator<Item = u64> + '_> {
        let mappings = self.by_source.get(lineage).ok_or_else(|| invalid("missing source lineage"))?;
        Ok(mappings.values().copied().map(u64::from))
    }

    pub(crate) fn local_sources(&self, lineage: &str) -> io::Result<CheckpointSlabIds> {
        let mappings = self.by_source.get(lineage).ok_or_else(|| invalid("missing source lineage"))?;
        let first = *mappings.values().min().ok_or_else(|| invalid("empty source lineage"))?;
        // bind rejects duplicate destinations, including during decode.
        // If every offset is in bounds, each position is filled exactly once.
        let mut originals = vec![0; mappings.len()].into_boxed_slice();
        for (&source, &local) in mappings {
            let slot = originals.get_mut((local - first) as usize)
                .ok_or_else(|| invalid("saved lazy checkpoint has a noncontiguous allocation"))?;
            *slot = source;
        }
        Ok(CheckpointSlabIds { first, originals })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&(self.by_source.len() as u64).to_le_bytes());
        for (lineage, slabs) in &self.by_source {
            bytes.extend_from_slice(&(lineage.len() as u16).to_le_bytes());
            bytes.extend_from_slice(lineage.as_bytes());
            bytes.extend_from_slice(&(slabs.len() as u64).to_le_bytes());
            for (source_id, local_id) in slabs {
                bytes.extend_from_slice(&source_id.to_le_bytes());
                bytes.extend_from_slice(&local_id.to_le_bytes());
            }
        }
        let checksum = crate::checksum::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    pub fn decode(bytes: &[u8], max_id: u32) -> io::Result<Self> {
        let (bytes, checksum) = bytes
            .split_last_chunk::<4>()
            .ok_or_else(|| invalid("missing slab binding checksum"))?;
        if crate::checksum::crc32c(bytes) != u32::from_le_bytes(*checksum) {
            return Err(invalid("invalid slab binding checksum"));
        }
        let mut bytes = bytes
            .strip_prefix(MAGIC)
            .ok_or_else(|| invalid("unsupported slab binding format"))?;
        let count = u64::from_le_bytes(take(&mut bytes)?);
        if count > (bytes.len() / 19) as u64 {
            return Err(invalid("incomplete slab binding table"));
        }
        let mut bindings = Self::default();
        for _ in 0..count {
            let length = u16::from_le_bytes(take(&mut bytes)?) as usize;
            if length == 0 || length > MAX_IDENTITY_BYTES || length > bytes.len() {
                return Err(invalid("invalid source lineage length"));
            }
            let (lineage, remaining) = bytes.split_at(length);
            bytes = remaining;
            let lineage =
                std::str::from_utf8(lineage).map_err(|_| invalid("invalid source lineage"))?;
            if bindings
                .by_source
                .last_key_value()
                .is_some_and(|(previous, _)| previous.as_str() >= lineage)
            {
                return Err(invalid("source lineages must be unique and ordered"));
            }
            let slab_count = u64::from_le_bytes(take(&mut bytes)?);
            if slab_count == 0 || slab_count > (bytes.len() / 8) as u64 {
                return Err(invalid("invalid source slab count"));
            }
            let mut slabs = BTreeMap::new();
            for _ in 0..slab_count {
                let slab_id = u32::from_le_bytes(take(&mut bytes)?);
                let local_id = u32::from_le_bytes(take(&mut bytes)?);
                bindings.insert_ordered(&mut slabs, slab_id, local_id, max_id)?;
            }
            bindings.by_source.insert(lineage.to_owned(), slabs);
        }
        if !bytes.is_empty() {
            return Err(invalid("trailing bytes in slab binding table"));
        }
        Ok(bindings)
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> io::Result<[u8; N]> {
    let prefix = bytes
        .get(..N)
        .ok_or_else(|| invalid("truncated slab binding"))?;
    *bytes = &bytes[N..];
    Ok(prefix.try_into().expect("checked binding field length"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_store::BlockStore;

    const MAX: u32 = u32::MAX - 2;

    #[test]
    fn damaged_restore_watermark_refuses_writes_without_modifying_slab_bytes() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = store.append(b"first").unwrap();
        store.sync_durable().unwrap();
        store.reserve_checkpoint_slab_ids(2).unwrap();
        let before = store.read_slab(first.block_slab_id()).unwrap();
        drop(store);
        let path = root.path().join(WATERMARK_NAME);
        let mut damaged = std::fs::read(&path).unwrap();
        *damaged.last_mut().unwrap() ^= 1;
        std::fs::write(&path, &damaged).unwrap();

        let reopened = BlockStore::new(root.path());
        assert!(reopened.append(b"cannot publish").is_err());
        assert!(reopened
            .append_block_of_object_for_shard(0, b"cannot publish", None, None, 0)
            .is_err());
        assert_eq!(reopened.read_slab(first.block_slab_id()).unwrap(), before);
        assert_eq!(std::fs::read(path).unwrap(), damaged);
    }

    #[test]
    fn reserved_destination_ids_survive_a_restart_before_any_import() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let active = store.current_block_slab_id();
        let first = store.reserve_checkpoint_slab_ids(3).unwrap();
        assert_eq!(store.current_block_slab_id(), active);
        assert_eq!(first.clone().count(), 3);
        assert!(store.reserve_checkpoint_slab_ids(0).is_err());
        assert!(store.reserve_checkpoint_slab_ids(u64::MAX).is_err());
        drop(store);

        let store = BlockStore::new(root.path());
        let legacy = store.append(b"legacy").unwrap();
        let owned = store
            .append_block_of_object_for_shard(0, b"owned", None, None, 0)
            .unwrap();
        let second = store.reserve_checkpoint_slab_ids(2).unwrap();
        assert!(legacy.block_slab_id() > *first.end());
        assert!(owned.block_slab_id() > *first.end());
        assert!(*second.start() > owned.block_slab_id());
    }

    fn source(lineage: &str, slab_id: u32) -> SourceSlab {
        SourceSlab {
            lineage: lineage.to_owned(),
            slab_id,
        }
    }

    #[test]
    fn lazy_validation_reads_one_body_at_a_time_and_reports_a_lost_generation() {
        let dir = tempfile::tempdir().unwrap();
        for id in ["a".repeat(64), "b".repeat(64)] {
            persist_lazy_manifest(&MaintenanceOwner::capture(dir.path()), dir.path(), &id, id.as_bytes()).unwrap();
        }
        let mut reads = lazy_manifest_reads(dir.path()).unwrap();
        let (first, bytes) = reads.next().unwrap().unwrap();
        assert_eq!(bytes.as_slice(), first.as_bytes());
        let other = if first == "a".repeat(64) { "b".repeat(64) } else { "a".repeat(64) };
        std::fs::remove_file(dir.path().join(format!("lazy-checkpoint-{other}.manifest"))).unwrap();
        assert_eq!(reads.next().unwrap().unwrap_err().kind(), ErrorKind::NotFound);
        assert!(reads.next().is_none());
    }

    #[test]
    fn checkpoint_binding_build_and_decode_release_the_catalog_but_keep_the_writer() {
        let root = tempfile::tempdir().unwrap();
        let generation = "a".repeat(64);
        let ids = (0..4096u32).rev().chain([7, 5]).collect::<Vec<_>>();
        let mut wire = Vec::new();
        for reserve in [true, false] {
            let store = BlockStore::new(root.path());
            let held = store.clone();
            BINDING_PROBE.with(|probe| {
                *probe.borrow_mut() = Some(Box::new(move || {
                    assert!(held.inner.inner.try_lock().is_ok());
                    assert!(matches!(held.legacy_writer.try_lock(), Err(std::sync::TryLockError::WouldBlock)));
                }));
            });
            let binding = store.bind_checkpoint_slab_ids(&generation, &ids, reserve).unwrap();
            BINDING_PROBE.with(|probe| assert!(probe.borrow().is_none()));
            let dense = binding.local_sources(&generation).unwrap();
            let (first, last) = dense.bounds();
            assert_eq!(last - first + 1, 4096);
            assert_eq!(dense.original(first), Some(0));
            assert_eq!(dense.original(last), Some(4095));
            if reserve { wire = binding.encode(); } else { assert_eq!(binding.encode(), wire); }
            assert!(store.bind_checkpoint_slab_ids(&generation, &[0, 1], false).is_err());
        }
    }

    #[test]
    fn ordered_checkpoint_ids_borrow_input_and_local_ids_stay_in_their_lineage() {
        let ids: Vec<u32> = (0..65_536).collect();
        assert!(matches!(ordered_source_ids(&ids), std::borrow::Cow::Borrowed(_)));
        assert_eq!(ordered_source_ids(&[9, 8, 9, 1]).as_ref(), &[1, 8, 9]);
        assert!(ordered_source_ids(&[]).is_empty());
        let mut map = SlabRestoreBindings::default();
        map.bind(source("one", 1), 11, MAX).unwrap();
        map.bind(source("two", 1), 12, MAX).unwrap();
        map.bind(source("one", 2), 10, MAX).unwrap();
        let reopened = SlabRestoreBindings::decode(&map.encode(), MAX).unwrap();
        assert_eq!(reopened.local_slab_ids("one").unwrap().collect::<Vec<_>>(), [11, 10]);
        assert_eq!(reopened.local_slab_ids("two").unwrap().collect::<Vec<_>>(), [12]);
        assert!(reopened.local_slab_ids("missing").is_err());
        let dense = reopened.local_sources("one").unwrap();
        assert_eq!(dense.bounds(), (10, 11));
        assert_eq!(dense.original(10), Some(2));
        assert_eq!(dense.original(11), Some(1));
        assert_eq!(reopened.local_sources("two").unwrap().original(12), Some(1));
        assert!(reopened.local_sources("missing").is_err());
        let mut bytes = encode_slab_owner(2, 42).to_vec();
        bytes.extend_from_slice(b"payload");
        let original = bytes.clone();
        for id in [0, 9, 12, u64::MAX] {
            assert_eq!(dense.original(id), None);
            assert!(dense.translate(id, &mut bytes, Some(42)).is_err());
        }
        assert!(dense.translate(11, &mut bytes, Some(42)).is_err());
        assert!(dense.translate(10, &mut bytes, Some(43)).is_err());
        assert_eq!(bytes, original);
        dense.translate(10, &mut bytes, Some(42)).unwrap();
        assert_eq!(slab_owner(&bytes, 10).unwrap(), Some(42));
        assert_eq!(&bytes[OWNED_SLAB_HEADER_LEN..], b"payload");
        map.bind(source("one", 0), 14, MAX).unwrap();
        assert!(map.local_sources("one").is_err());
    }

    #[test]
    fn independent_lineages_with_equal_ids_survive_reopen() {
        let first = source("root-a/epoch-1", 1);
        let second = source("root-b/epoch-1", 1);
        let mut map = SlabRestoreBindings::default();
        map.bind(second.clone(), 9, MAX).unwrap();
        map.bind(first.clone(), 8, MAX).unwrap();
        let bytes = map.encode();
        let restored = SlabRestoreBindings::decode(&bytes, MAX).unwrap();
        assert_eq!(restored.resolve(&first).unwrap(), 8);
        assert_eq!(restored.resolve(&second).unwrap(), 9);
        assert_eq!(bytes, restored.encode());
    }

    #[test]
    fn retries_preserve_bindings_and_conflicts_change_nothing() {
        let first = source("root-a", 1);
        let mut map = SlabRestoreBindings::default();
        map.bind(first.clone(), MAX, MAX).unwrap();
        let before = map.encode();
        map.bind(first.clone(), MAX, MAX).unwrap();
        assert!(map.bind(first, 2, MAX).is_err());
        assert!(map.bind(source("root-b", 1), MAX, MAX).is_err());
        assert!(map.bind(source("root-b", MAX + 1), 2, MAX).is_err());
        assert!(map.bind(source("root-b", 1), MAX + 1, MAX).is_err());
        assert!(map.resolve(&source("root-b", 1)).is_err());
        assert_eq!(map.encode(), before);
    }

    #[test]
    fn decode_refuses_partial_duplicate_or_out_of_range_records() {
        let mut map = SlabRestoreBindings::default();
        map.bind(source("root-a", 1), 8, MAX).unwrap();
        let bytes = map.encode();
        for length in 0..bytes.len() {
            assert!(SlabRestoreBindings::decode(&bytes[..length], MAX).is_err());
        }
        let mut duplicate = bytes.clone();
        duplicate.truncate(duplicate.len() - 4);
        let repeated = duplicate[16..].to_vec();
        duplicate[8..16].copy_from_slice(&2u64.to_le_bytes());
        duplicate.extend_from_slice(&repeated);
        duplicate.extend_from_slice(&crate::checksum::crc32c(&duplicate).to_le_bytes());
        assert!(SlabRestoreBindings::decode(&duplicate, MAX).is_err());
        assert!(SlabRestoreBindings::decode(&bytes, 7).is_err());
    }

    #[test]
    fn physical_translation_preserves_non_slab_bits() {
        let mut map = SlabRestoreBindings::default();
        map.bind(source("root-a", 1), 8, MAX).unwrap();
        let mut entry = ElementEntry::try_from_parts(1, 27, 12, Some(3), None).unwrap();
        entry.set_holder_bits(93);
        let mut expected = entry.clone();
        expected.address = BlockAddress::from_word(make_block_address_word(8, 27));
        map.translate_entry("root-a", &mut entry).unwrap();
        assert_eq!(entry, expected);
        assert_eq!(entry.holder_bits(), 93);
        assert!(map.translate_entry("missing", &mut entry).is_err());
        assert_eq!(entry, expected);

        let mut wal =
            ElementEntry::try_from_parts(crate::wal_record::WAL_LOG_SLAB_ID, 27, 12, Some(3), None)
                .unwrap();
        let original = wal.clone();
        assert!(map.translate_entry("root-a", &mut wal).is_err());
        assert_eq!(wal, original);
    }

    #[test]
    fn physical_limit_applies_even_with_an_overlarge_bound() {
        let mut map = SlabRestoreBindings::default();
        for reserved in [MAX + 1, MAX + 2] {
            assert!(map.bind(source("root-a", reserved), 1, u32::MAX).is_err());
            assert!(map.bind(source("root-a", 1), reserved, u32::MAX).is_err());
        }
    }

    #[test]
    fn only_declared_owned_slab_headers_are_translated() {
        let mut map = SlabRestoreBindings::default();
        let source = source("root-a", 1);
        map.bind(source.clone(), 8, MAX).unwrap();
        let mut bytes = encode_slab_owner(1, 42).to_vec();
        bytes.extend_from_slice(b"record bytes");
        let original = bytes.clone();
        assert_eq!(map.translate_slab(&source, &mut bytes, None).unwrap(), 8);
        assert_eq!(bytes, original);
        assert!(map.translate_slab(&source, &mut bytes, Some(7)).is_err());
        assert_eq!(bytes, original);
        assert_eq!(
            map.translate_slab(&source, &mut bytes, Some(42)).unwrap(),
            8
        );
        assert_eq!(slab_owner(&bytes, 8).unwrap(), Some(42));
        assert_eq!(&bytes[OWNED_SLAB_HEADER_LEN..], b"record bytes");
    }

    #[test]
    fn encoded_lineage_cost_is_paid_once() {
        let mut map = SlabRestoreBindings::default();
        let lineage = "a".repeat(MAX_IDENTITY_BYTES);
        for id in 0..128 {
            map.bind(source(&lineage, id), id + 128, MAX).unwrap();
        }
        let bytes = map.encode();
        assert_eq!(bytes.len(), 16 + 2 + lineage.len() + 8 + 128 * 8 + 4);
        assert_eq!(
            SlabRestoreBindings::decode(&bytes, MAX).unwrap().encode(),
            bytes
        );
    }
}
