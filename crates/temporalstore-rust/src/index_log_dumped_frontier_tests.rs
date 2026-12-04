// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The dumped log id, as one meta record in the shard's index log.
//!
//! A dump records its frontier by appending the WHOLE index meta as one record; recovery reads it
//! back by replaying the index log, where each meta record replaces the last, and the dumped
//! frontier is answered from it. Every test here reopens a fresh store on the
//! same directory, so what it reads is what the log holds and not what a cache remembered.

use super::{LocalIndexLogStore, MetaItem, SlabCatalogEntry, SlabCatalogState};

const SHARD: u64 = 7;

fn catalog(version: u64) -> MetaItem {
    MetaItem {
        version,
        start_wal_sequence: version,
        timestamp_ms: version,
        slab_version: version,
        slabs: vec![SlabCatalogEntry { owner_shard_id: None,
            block_slab_id: 3,
            state: SlabCatalogState::Active,
            physical_bytes: version,
            logical_bytes: version,
            created_unix_ms: None,
            updated_unix_ms: None,
            first_block_id: None,
            last_block_id: None,
            version,
        }],
        dumped_wal_sequence: 0,
        dumped_index_sequence: 0,
    }
}

fn last_meta_record(store: &LocalIndexLogStore) -> MetaItem {
    store
        .read_delta_records(SHARD, 0)
        .unwrap()
        .into_iter()
        .filter_map(|record| record.meta)
        .last()
        .expect("a meta record")
}

#[test]
fn a_shard_with_no_dump_recorded_reports_none() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    store.append_delta(SHARD, Vec::new(), Vec::new(), Some(4), None, false, true).unwrap();
    assert_eq!(store.dumped_wal_sequence(SHARD).unwrap(), None);
}

/// The plant for this one: leave the fields unset in `set_dumped_wal_sequence`'s change.
#[test]
fn the_dumped_wal_sequence_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = LocalIndexLogStore::new(dir.path());
        store.append_delta(SHARD, Vec::new(), Vec::new(), Some(40), None, false, true).unwrap();
        store.set_dumped_wal_sequence(SHARD, 31, 1).unwrap();
        assert_eq!(store.dumped_wal_sequence(SHARD).unwrap(), Some((31, 1)));
        store.set_dumped_wal_sequence(SHARD, 38, 2).unwrap();
    }
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(
        reopened.dumped_wal_sequence(SHARD).unwrap(),
        Some((38, 2)),
        "the LAST meta record decides: each one replaces the one before",
    );
}

/// A dump's meta record is a whole copy: it must keep the slab catalog the last record held,
/// or the catalog read at open (`latest_slab_catalog`) would fall back to an older one.
#[test]
fn the_dumped_meta_carries_the_slab_catalog_forward() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let prior = store.append_delta(SHARD, Vec::new(), Vec::new(), Some(1), None, false, true).unwrap();
    store.append_catalog_for_gc(SHARD, catalog(5), prior).unwrap();
    store.set_dumped_wal_sequence(SHARD, 4, prior).unwrap();

    let reopened = LocalIndexLogStore::new(dir.path());
    let last = last_meta_record(&reopened);
    assert_eq!(last.slabs, catalog(5).slabs);
    assert_eq!(last.slab_version, 5);
    assert_eq!(last.start_wal_sequence, 5);
    assert_eq!((last.dumped_wal_sequence, last.dumped_index_sequence), (4, prior));
    assert!(last.version > 5, "each meta update bumps the version");
}

/// And the other direction: the catalog dump writes a meta record of its own, and that record
/// must not reset the dumped frontier to "none recorded".
#[test]
fn a_catalog_meta_carries_the_dumped_frontier_forward() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = LocalIndexLogStore::new(dir.path());
        let prior = store.append_delta(SHARD, Vec::new(), Vec::new(), Some(1), None, false, true).unwrap();
        let dumped_at = store.set_dumped_wal_sequence(SHARD, 9, prior).unwrap();
        store.append_catalog_for_gc(SHARD, catalog(12), dumped_at).unwrap();
    }
    // A cold store: the carry must hold in the log, not only in the writer's cache.
    let reopened = LocalIndexLogStore::new(dir.path());
    let last = last_meta_record(&reopened);
    assert_eq!(last.slabs, catalog(12).slabs);
    assert_eq!(last.dumped_wal_sequence, 9);
    assert_eq!(reopened.dumped_wal_sequence(SHARD).unwrap().map(|(wal, _)| wal), Some(9));
}

/// The same carry when the catalog is the first meta write after an open: the cache is cold,
/// so the writer must seed it from the log rather than start from an empty meta.
#[test]
fn a_cold_writer_seeds_its_meta_from_the_log_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let dumped_at = {
        let store = LocalIndexLogStore::new(dir.path());
        let prior = store.append_delta(SHARD, Vec::new(), Vec::new(), Some(1), None, false, true).unwrap();
        store.set_dumped_wal_sequence(SHARD, 6, prior).unwrap()
    };
    let reopened = LocalIndexLogStore::new(dir.path());
    reopened.append_catalog_for_gc(SHARD, catalog(20), dumped_at).unwrap();
    assert_eq!(last_meta_record(&reopened).dumped_wal_sequence, 6);
}

#[test]
fn a_slab_record_carries_the_dumped_frontier_and_bumps_the_slab_version() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    store.set_dumped_wal_sequence(SHARD, 40, 9).unwrap();
    let entry = catalog(1).slabs[0].clone();
    store.set_slabs(SHARD, vec![entry.clone()]).unwrap();
    store.set_slabs(SHARD, vec![entry]).unwrap();
    let reopened = LocalIndexLogStore::new(dir.path());
    let meta = last_meta_record(&reopened);
    assert_eq!(meta.slab_version, 2);
    assert_eq!((meta.dumped_wal_sequence, meta.dumped_index_sequence), (40, 9));
    assert_eq!(meta.slabs.len(), 1);
    assert_eq!(meta.slabs[0].version, 2);
    assert_eq!(reopened.latest_slab_catalog(SHARD).unwrap().unwrap().slab_version, 2);
}

#[test]
fn an_engine_roll_records_the_new_slab_in_the_shards_meta() {
    let engine = crate::engine::TemporalEngine::default();
    engine.load_shard(SHARD);
    let rolled = engine.block_store().roll_slab_for_shard(SHARD).unwrap();
    let meta = engine
        .index_log_store()
        .latest_slab_catalog(SHARD)
        .unwrap()
        .expect("the roll wrote a slab record");
    assert!(
        meta.slabs.iter().any(|slab| slab.block_slab_id == rolled.new_block_slab_id
            && slab.state == SlabCatalogState::Active),
        "{meta:?}"
    );
}

#[test]
fn a_shards_slab_record_keeps_the_unowned_slabs_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let mut unowned = catalog(1).slabs[0].clone();
    unowned.block_slab_id = 900;
    unowned.owner_shard_id = None;
    let mut owned = catalog(1).slabs[0].clone();
    owned.block_slab_id = 901;
    owned.owner_shard_id = Some(SHARD as u64);
    store.set_slabs(SHARD, vec![unowned]).unwrap();
    store.set_slabs(SHARD, vec![owned]).unwrap();
    let reopened = LocalIndexLogStore::new(dir.path());
    let meta = reopened.latest_slab_catalog(SHARD).unwrap().expect("a slab record");
    let mut listed: Vec<(u64, Option<u64>)> =
        meta.slabs.iter().map(|slab| (slab.block_slab_id, slab.owner_shard_id)).collect();
    listed.sort();
    assert_eq!(listed, vec![(900, None), (901, Some(SHARD as u64))], "{meta:?}");
}

/// A PROBE, NOT A GUARD: what one periodic meta refresh costs the log, by the number of slabs the
/// meta lists. Prints `META_REFRESH_PROBE` lines: bytes per refresh record, total growth, and what
/// a reader of the whole log costs after that many refreshes. Run `--ignored --nocapture`.
#[test]
#[ignore = "a probe: prints META_REFRESH_PROBE"]
fn what_a_meta_refresh_costs_by_slab_count() {
    for slab_count in [1u64, 50, 500] {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        let slabs: Vec<SlabCatalogEntry> = (0..slab_count)
            .map(|id| {
                let mut entry = catalog(1).slabs[0].clone();
                entry.block_slab_id = id + 1;
                entry.owner_shard_id = Some(SHARD);
                entry
            })
            .collect();
        store.set_slabs(SHARD, slabs).unwrap();
        let base_len = store.log_len_bytes(SHARD);
        let mut done = 0u64;
        for target in [100u64, 1000] {
            while done < target {
                store.refresh_meta(SHARD).unwrap();
                done += 1;
            }
            let len = store.log_len_bytes(SHARD);
            let started = std::time::Instant::now();
            let records = store.read_delta_records(SHARD, 0).unwrap().len();
            let read_us = started.elapsed().as_micros();
            let started = std::time::Instant::now();
            let _ = store.log_len_bytes_unflushed(SHARD);
            let len_us = started.elapsed().as_micros();
            println!(
                "META_REFRESH_PROBE slabs={slab_count} refreshes={done} bytes_per_refresh={} total_growth={} \
                 records={records} read_all_us={read_us} log_len_unflushed_us={len_us}",
                (len - base_len) / done,
                len - base_len,
            );
        }
    }
}

/// THE RUN OF META-ONLY RECORDS AT THE TAIL is known from sequence contiguity alone: a record of
/// any other kind takes a sequence and so breaks it, whether or not the run's bookkeeping sees it.
#[test]
fn a_run_of_meta_records_is_known_until_another_record_breaks_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    store.append_delta(SHARD, Vec::new(), Vec::new(), Some(40), None, false, true).unwrap();
    assert_eq!(store.meta_only_tail_run(SHARD), None, "no meta record has been written");
    let first = store.refresh_meta(SHARD).unwrap();
    store.refresh_meta(SHARD).unwrap();
    let last = store.refresh_meta(SHARD).unwrap();
    assert_eq!(last, first + 2);
    assert_eq!(store.meta_only_tail_run(SHARD), Some((first, last)));
    // Another record breaks it: no run is reported for a tail that is not a meta record.
    store.append_delta(SHARD, Vec::new(), Vec::new(), Some(41), None, false, true).unwrap();
    assert_eq!(store.meta_only_tail_run(SHARD), None);
    // The next meta record starts a NEW run, not one reaching back over the other record.
    let again = store.refresh_meta(SHARD).unwrap();
    assert_eq!(store.meta_only_tail_run(SHARD), Some((again, again)));
}

/// A reopened store has appended nothing yet, so it knows no run; the next meta record begins one.
#[test]
fn a_reopened_store_knows_no_meta_run_until_its_next_meta_record() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = LocalIndexLogStore::new(dir.path());
        store.refresh_meta(SHARD).unwrap();
        store.refresh_meta(SHARD).unwrap();
    }
    let reopened = LocalIndexLogStore::new(dir.path());
    assert_eq!(reopened.meta_only_tail_run(SHARD), None);
    let next = reopened.refresh_meta(SHARD).unwrap();
    assert_eq!(reopened.meta_only_tail_run(SHARD), Some((next, next)));
}

/// TRUNCATING UP TO THE NEWEST META KEEPS THE FULL META: after N refreshes and a collection to the
/// run's last record, a reopened store reads that meta with its slab list intact and the older
/// refresh records are gone from what a reader sees.
#[test]
fn truncating_to_the_newest_meta_keeps_the_slab_list() {
    let dir = tempfile::tempdir().unwrap();
    let slab = {
        let mut entry = catalog(1).slabs[0].clone();
        entry.block_slab_id = 77;
        entry.owner_shard_id = Some(SHARD);
        entry
    };
    let (last, before) = {
        let store = LocalIndexLogStore::new(dir.path());
        store.set_slabs(SHARD, vec![slab.clone()]).unwrap();
        for _ in 0..20 {
            store.refresh_meta(SHARD).unwrap();
        }
        let (first, last) = store.meta_only_tail_run(SHARD).expect("a run of refreshes");
        assert!(last - first >= 19, "the refreshes must form one run: {first}..{last}");
        let before = last_meta_record(&store);
        store.gc_before_sequence(SHARD, last).unwrap();
        (last, before)
    };
    let reopened = LocalIndexLogStore::new(dir.path());
    let metas: Vec<MetaItem> = reopened
        .read_delta_records(SHARD, 0)
        .unwrap()
        .into_iter()
        .filter_map(|record| record.meta)
        .collect();
    assert_eq!(metas.len(), 1, "only the newest meta record is left (last {last}): {metas:?}");
    assert_eq!(metas[0], before, "the surviving meta is the newest, with its slab list");
    assert_eq!(metas[0].slabs, vec![{
        let mut expected = slab.clone();
        expected.version = 1;
        expected
    }]);
}
