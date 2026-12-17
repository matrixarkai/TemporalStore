// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

#[cfg_attr(test, test)]
pub(crate) fn real_dump_refuses_a_changed_shared_receipt_without_advancing_index() {
    use crate::engine::reports::StorageLifecycleRequest;

    #[cfg(test)]
    struct ResetRoll;
    #[cfg(test)]
    impl Drop for ResetRoll {
        fn drop(&mut self) { crate::wal::set_wal_segment_bytes_for_test(None); }
    }
    #[cfg(test)]
    let _roll = {
        crate::wal::set_wal_segment_bytes_for_test(Some(1));
        ResetRoll
    };

    let mut f = Fixture::new(true);
    let first = "shared-fault-left";
    let second = "shared-fault-right";
    f.write(first, 7);
    f.engine().wal_store.flush(1).unwrap();
    let first_object = f.store.written.lock().unwrap().last().unwrap().0.clone();
    f.write(second, 9);
    let prepared = f.prepare();
    let (object, start, length) = f.store.written.lock().unwrap().last().unwrap().clone();
    assert_ne!(first_object, object, "force distinct carrier objects");
    match &prepared.state {
        PreparedDumpWalState::Frames { originals: Some(originals), .. } => {
            assert_eq!(originals.len(), 2);
            assert!(originals.iter().all(|(_, evidence)| evidence.has_written_proof()
                && evidence.prefers_written_proof(originals.len())));
        }
        _ => panic!("real writes did not retain their original receipt evidence"),
    }
    drop(prepared);

    let engine = f.engine();
    let cut = engine.wal_store.stats_without_rescan(1).last_flushed_sequence;
    assert!(cut >= 2);
    let buckets = std::collections::BTreeSet::from([
        engine.routing_bucket_for_key(1, first), engine.routing_bucket_for_key(1, second),
    ]);
    let request = StorageLifecycleRequest {
        shard_id: 1, selected_dump_buckets: buckets.iter().copied().collect(),
        max_dump_buckets_per_round: buckets.len(), ..Default::default()
    };
    let index = engine.index_log_store();
    let before_sequence = index.last_sequence_unflushed(1);
    let before_frontier = index.dumped_wal_sequence(1).unwrap();
    let before_dirty = engine.dirty_bucket_count(1);
    assert_eq!(before_dirty, buckets.len() as u64);
    let path = f.store.inner.object_path(&object).unwrap();
    let original = std::fs::read(&path).unwrap();
    assert!(length > 16);
    let mut changed = original.clone();
    changed[(start + length / 2) as usize] ^= 1;
    std::fs::write(&path, changed).unwrap();
    let before_verified = f.store.verified.load(Ordering::SeqCst);
    let rejected = engine.apply_storage_lifecycle(request.clone());
    std::fs::write(path, original).unwrap();

    assert_eq!(f.store.verified.load(Ordering::SeqCst) - before_verified, 2,
        "the real Dump must settle both original receipts, including the changed one");
    assert!(rejected.dump_manifest.is_none(), "changed source authorized a Dump");
    assert!(rejected.storage_lifecycle_metrics.contains_key("timing_dump_phase_wal_dependency_proof_us"));
    assert_eq!(index.last_sequence_unflushed(1), before_sequence);
    assert_eq!(index.dumped_wal_sequence(1).unwrap(), before_frontier);
    assert_eq!(engine.dirty_bucket_count(1), before_dirty);

    let completed = engine.apply_storage_lifecycle(request).dump_manifest.expect("retry with restored source");
    assert_eq!(completed.bucket_ids.into_iter().collect::<std::collections::BTreeSet<_>>(), buckets);
    assert!(completed.index_bytes.is_empty());
    assert_eq!(engine.dirty_bucket_count(1), 0);
    assert!(index.last_sequence_unflushed(1) > before_sequence);
    let mut durable = std::collections::BTreeSet::new();
    index.for_each_bucket_dump_record(1, |record| {
        if record.dumped_wal_sequence >= cut {
            durable.insert(record.routing_bucket);
        }
    }).unwrap();
    assert_eq!(durable, buckets);
    drop(f.engine.take());
    f.open();
    f.engine().cache().invalidate_shard(1).expect("fresh cache generation");
    f.read(first, 7);
    f.read(second, 9);
}
