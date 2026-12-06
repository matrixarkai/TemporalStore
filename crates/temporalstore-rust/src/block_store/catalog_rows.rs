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
    /// Every slab in the store, as the catalog has it, with whether the asking shard owns it.
    pub(crate) fn catalog_slab_rows(&self, shard_id: u64) -> Vec<CatalogSlabRow> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner
            .slabs
            .iter()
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
    let header = owner.map_or(0, |_| super::record::OWNED_SLAB_HEADER_LEN as u64);
    physical_bytes.saturating_sub(header)
}

// PLANT for `the_quarantine_totals_count_every_slab_whoever_owns_it`: restore the owner filter the
// first version of the in-memory figures had, so the test can be shown to fail by name.
#[cfg(test)]
thread_local! {
    pub(crate) static PLANT_THE_QUARANTINE_TOTALS_COUNT_ONLY_OWNED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// The quarantine as the store's trash lists it: every slab in it, whoever owns it, and the bytes
/// they hold. The block-collection trigger reads the bytes, so a slab with no owner, or one
/// another shard owns, must count the same as one the asking shard owns.
pub(crate) fn delayed_destroy_totals(rows: &[CatalogSlabRow]) -> (usize, u64) {
    #[cfg(test)]
    let only_owned = PLANT_THE_QUARANTINE_TOTALS_COUNT_ONLY_OWNED.with(std::cell::Cell::get);
    #[cfg(not(test))]
    let only_owned = false;
    rows.iter()
        .filter(|row| row.state == BlockStoreSlabState::DelayedDestroy && (!only_owned || row.owned))
        .fold((0, 0), |(count, bytes), row| (count + 1, bytes + row.physical_bytes))
}

/// Whether any quarantined slab's catalog row records no bytes. The trash directory sizes a slab by
/// its file, and the block-collection trigger reads those bytes, so a quarantine whose rows say
/// zero cannot be summed from the catalog: the caller takes the file census instead.
pub(crate) fn delayed_destroy_bytes_unknown(rows: &[CatalogSlabRow]) -> bool {
    rows.iter()
        .any(|row| row.state == BlockStoreSlabState::DelayedDestroy && row.physical_bytes == 0)
}

#[cfg(test)]
mod quarantine_totals_tests {
    use super::*;

    fn row(id: u64, state: BlockStoreSlabState, owned: bool, unowned: bool, physical_bytes: u64) -> CatalogSlabRow {
        CatalogSlabRow {
            block_slab_id: id,
            state,
            owned,
            unowned,
            writer: false,
            physical_bytes,
            stored_record_bytes: physical_bytes,
        }
    }

    /// A QUARANTINE WHOSE ROWS RECORD NO BYTES CANNOT BE SUMMED FROM THE CATALOG. One quarantined slab
    /// with a zero row is enough; rows that all record bytes, or no quarantine at all, are not.
    #[test]
    fn a_quarantine_with_a_row_of_no_bytes_is_unknown() {
        let sealed = row(4, BlockStoreSlabState::Sealed, true, false, 0);
        let known = row(1, BlockStoreSlabState::DelayedDestroy, true, false, 10);
        let unknown = row(2, BlockStoreSlabState::DelayedDestroy, false, true, 0);
        assert!(!delayed_destroy_bytes_unknown(&[sealed, known]));
        assert!(delayed_destroy_bytes_unknown(&[sealed, known, unknown]));
        assert!(!delayed_destroy_bytes_unknown(&[]));
    }

    /// A QUARANTINED SLAB COUNTS WHOEVER OWNS IT. One the asking shard owns, one with no owner and
    /// one another shard owns are all in the trash, and the plan's figure counts all three; a sealed
    /// slab that is not in quarantine counts for none. CONTROL: with the owner filter restored the
    /// total falls to the owned slab alone, so a count that quietly dropped the others would show.
    #[test]
    fn the_quarantine_totals_count_every_slab_whoever_owns_it() {
        let rows = [
            row(1, BlockStoreSlabState::DelayedDestroy, true, false, 10),
            row(2, BlockStoreSlabState::DelayedDestroy, false, true, 20),
            row(3, BlockStoreSlabState::DelayedDestroy, false, false, 30),
            row(4, BlockStoreSlabState::Sealed, true, false, 999),
        ];
        assert_eq!(delayed_destroy_totals(&rows), (3, 60));
        PLANT_THE_QUARANTINE_TOTALS_COUNT_ONLY_OWNED.with(|plant| plant.set(true));
        let planted = delayed_destroy_totals(&rows);
        PLANT_THE_QUARANTINE_TOTALS_COUNT_ONLY_OWNED.with(|plant| plant.set(false));
        assert_eq!(planted, (1, 10), "CONTROL: the plant must restore the owner filter");
    }
}
