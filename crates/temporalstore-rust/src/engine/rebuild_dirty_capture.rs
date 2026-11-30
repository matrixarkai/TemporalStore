// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::engine) enum DirtyRebuildFailure {
    /// A dirty, undeleted block no object's refs name. The model and address say WHICH block was
    /// left behind, so a refused load names the orphan instead of only its position.
    Unresolved { bucket: u32, handle: u64, model: StoredModelKind, address: ElementEntry },
    Conflicting { bucket: u32, handle: u64 },
    Invalid { bucket: u32, handle: u64 },
    UnmatchedCurrentModel,
    ConflictingCurrentModel,
}

impl DirtyRebuildFailure {
    pub(in crate::engine) fn into_status(self) -> Status {
        Status::error("dirty_block_identity_unresolved", format!("rebuild refused: {self:?}"))
    }
}

struct PendingDirty {
    model: StoredModelKind,
    address: ElementEntry,
    owner: Option<(StoredModelKind, Arc<str>)>,
}

#[derive(Default)]
pub(super) struct DirtyPositions {
    positions: BTreeMap<(u32, u64), PendingDirty>,
}

pub(super) struct QualifiedDirty {
    // Full ElementEntry equality/hash excludes holder bits but preserves presence bits.
    entries: HashMap<(StoredModelKind, Arc<str>, ElementEntry), bool>,
}

impl DirtyPositions {
    pub(super) fn observe(&mut self, bucket: u32, handle: u64, block: &BlockIndex) {
        if block.dirty() && !block.deleted() {
            self.positions.insert((bucket, handle), PendingDirty { model: block.model_id(), address: block.address.clone(), owner: None });
        }
    }

    pub(super) fn qualify(mut self, index: &CoreIndex, dirty_objects: &DirtyObjectIndex) -> Result<QualifiedDirty, DirtyRebuildFailure> {
        let mut entries = HashMap::with_capacity(self.positions.len());
        if !self.positions.is_empty() || !dirty_objects.is_empty() {
            // Both actual ref homes, once; no per-model-entry object-ref scan.
            for (model, key, refs) in index.every_object_with_refs() {
                let logical_dirty = dirty_objects.contains(key);
                let mut canonical = None;
                for at in refs.iter() {
                    let bucket = at.routing_bucket;
                    let handle = at.block_ref_key;
                    let Some(pending) = self.positions.get_mut(&(bucket, handle)) else {
                        if logical_dirty {
                            if let Some(held) = index.bucket_map.get(&bucket).and_then(|node| node.block_index.get(&handle)) {
                                if !held.dirty() && !held.deleted() {
                                    if held.model_id().as_str() != model || crate::engine::state::block_index_handle(key, held) != handle {
                                        return Err(DirtyRebuildFailure::Invalid { bucket, handle });
                                    }
                                    let owner = canonical.get_or_insert_with(|| index.shared_object_key(model, key)
                                        .unwrap_or_else(|| Arc::from(key)));
                                    entries.entry((held.model_id(), Arc::clone(owner), held.address.clone())).or_insert(false);
                                }
                            }
                        }
                        continue;
                    };
                    if pending.owner.as_ref().is_some_and(|(kind, owner)| kind.as_str() != model || owner.as_ref() != key) {
                        return Err(DirtyRebuildFailure::Conflicting { bucket, handle });
                    }
                    if pending.model.as_str() != model
                        || crate::engine::state::block_index_handle(key, &BlockIndex::new(pending.model, pending.address.clone(), false, false)) != handle
                    { return Err(DirtyRebuildFailure::Invalid { bucket, handle }); }
                    if pending.owner.is_none() {
                        let owner = canonical.get_or_insert_with(|| index.shared_object_key(model, key)
                            .unwrap_or_else(|| Arc::from(key)));
                        pending.owner = Some((pending.model, Arc::clone(owner)));
                    }
                }
            }
        }
        for ((bucket, handle), pending) in self.positions {
            let Some((kind, key)) = pending.owner else {
                return Err(DirtyRebuildFailure::Unresolved {
                    bucket,
                    handle,
                    model: pending.model,
                    address: pending.address,
                });
            };
            entries.insert((kind, key, pending.address), true);
        }
        Ok(QualifiedDirty { entries })
    }
}

impl QualifiedDirty {
    pub(super) fn apply_for_first_index(self, entries: &mut [LiveBlockEntry], start: u32, end: u32)
        -> Result<HashSet<(StoredModelKind, Arc<str>, ElementEntry)>, DirtyRebuildFailure>
    {
        self.apply_inner(entries, start, end, &[], true)
    }

    /// The caller supplies only its still-owner-held physical mover's records,
    /// before any Index admission. A record is not assumed installed: only an
    /// exact current model address below can witness its destination. Keeping
    /// the source alternative also handles staged-but-not-installed outputs and
    /// partially moved folded pages without inventing relocation authority.
    pub(super) fn apply_after_owned_moves(
        self, entries: &mut [LiveBlockEntry], start: u32, end: u32,
        moved: &[super::super::compaction::MovedBlock],
    ) -> Result<(), DirtyRebuildFailure> {
        self.apply_inner(entries, start, end, moved, false).map(|_| ())
    }

    fn apply_inner(self, entries: &mut [LiveBlockEntry], start: u32, end: u32,
        moved: &[super::super::compaction::MovedBlock], keep_clean: bool)
        -> Result<HashSet<(StoredModelKind, Arc<str>, ElementEntry)>, DirtyRebuildFailure>
    {
        let originals: Vec<_> = self.entries.into_iter().collect();
        let sources: HashMap<_, _> = originals.iter().enumerate().map(|(index, ((kind, key, address), _))|
            ((kind.as_str(), key.as_ref(), address.clone()), index)).collect();
        let mut alternatives: HashMap<_, BTreeSet<usize>> = originals.iter().enumerate()
            .map(|(index, (identity, _))| (identity.clone(), std::iter::once(index).collect())).collect();
        for movement in moved {
            let Some(&source) = sources.get(&(movement.model_id.as_str(), movement.object_key.as_str(), movement.old.clone())) else { continue; };
            let ((kind, key, _), _) = &originals[source];
            let target = (*kind, Arc::clone(key), movement.new.clone());
            alternatives.entry(target).or_default().insert(source);
        }
        let mut matched = vec![false; originals.len()];
        let mut destinations = HashMap::with_capacity(alternatives.len());
        for (identity, classes) in &alternatives {
            if !classes.iter().any(|class| originals[*class].1) { continue; }
            let (kind, key, address) = identity;
            let block = BlockIndex::new(*kind, address.clone(), false, false);
            let position = (block_routing_bucket(key, start, end), crate::engine::state::block_index_handle(key, &block));
            if destinations.insert(position, identity.clone()).is_some_and(|previous| previous != *identity) {
                return Err(DirtyRebuildFailure::ConflictingCurrentModel);
            }
        }
        let mut known_clean = HashSet::new();
        for entry in entries {
            if !entry.deleted {
                let identity = (entry.kind, Arc::clone(&entry.object_key), entry.address.clone());
                let block = BlockIndex::new(entry.kind, entry.address.clone(), false, false);
                let position = (block_routing_bucket(&entry.object_key, start, end), crate::engine::state::block_index_handle(&entry.object_key, &block));
                if destinations.get(&position).is_some_and(|expected| expected != &identity) {
                    return Err(DirtyRebuildFailure::ConflictingCurrentModel);
                }
                if let Some(classes) = alternatives.get(&identity) {
                    let actual_dirty = classes.iter().any(|class| originals[*class].1);
                    entry.dirty |= actual_dirty;
                    if keep_clean && !actual_dirty { known_clean.insert(identity); }
                    for &class in classes { matched[class] = true; }
                }
            }
        }
        if matched.iter().enumerate().any(|(class, matched)| originals[class].1 && !matched) {
            return Err(DirtyRebuildFailure::UnmatchedCurrentModel);
        }
        Ok(known_clean)
    }
}
