// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The slab catalog's own rows for one shard, read without opening a file or listing a directory.
//!
//! The maintenance loop asks what the store holds on every tick. The answer used to come from the
//! directories (a readdir of the slab root, a walk of the trash directory, one `stat` per slab).
//! Every figure it reads is already kept in the catalog: the state, the owner, the physical length
//! and the stored bytes of each slab. One lock, O(the store's slabs), no IO.

use super::*;

/// One slab as the catalog records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CatalogSlabRow {
    pub(crate) block_slab_id: u64,
    pub(crate) state: BlockStoreSlabState,
    /// Owned by the asking shard. A row with no owner at all is `owned == false` and `unowned`.
    pub(crate) owned: bool,
    pub(crate) unowned: bool,
    /// The slab a writer is filling: never a candidate, never collected.
    pub(crate) writer: bool,
    pub(crate) physical_bytes: u64,
    /// What the records on the slab total, in the unit the live tally counts (stored length).
    pub(crate) stored_record_bytes: u64,
}

impl BlockStore {
    /// Every slab the asking shard owns, plus those with no owner, as the catalog has them.
    pub(crate) fn catalog_slab_rows(&self, shard_id: u64) -> Vec<CatalogSlabRow> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner
            .slabs
            .iter()
            .filter(|(_, slab)| slab.owner_shard_id.is_none_or(|owner| owner == shard_id))
            .map(|(id, slab)| CatalogSlabRow {
                block_slab_id: *id,
                state: slab.state,
                owned: slab.owner_shard_id == Some(shard_id),
                unowned: slab.owner_shard_id.is_none(),
                writer: inner.protects_writer_slab(*id),
                physical_bytes: slab.physical_bytes,
                stored_record_bytes: stored_record_bytes_of(slab.owner_shard_id, slab.physical_bytes),
            })
            .collect()
    }
}

/// The bytes a slab holds for its records: the file length less the owner header an owned slab
/// starts with. This is the unit the live tally counts (each record's stored length).
fn stored_record_bytes_of(owner: Option<u64>, physical_bytes: u64) -> u64 {
    let header = owner.map_or(0, |_| super::block_store_record::OWNED_SLAB_HEADER_LEN as u64);
    physical_bytes.saturating_sub(header)
}
