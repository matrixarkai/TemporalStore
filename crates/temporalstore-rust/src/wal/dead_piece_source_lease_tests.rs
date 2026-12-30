// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

const HELD_SHARD: ShardId = 9;

fn bytes(seed: u64) -> Vec<u8> {
    let mut state = seed;
    (0..512 * 1024).map(|_| {
        state ^= state << 13; state ^= state >> 7; state ^= state << 17;
        state as u8
    }).collect()
}

fn seed(store: &LocalWriteAheadLogStore) {
    for item in 1..=4u64 {
        assert_eq!(store.append_with_sync(HELD_SHARD, Command::StringSet {
            key: format!("held-{item}"), value: bytes(item),
        }, false).unwrap().sequence,item);
    }
    store.flush(HELD_SHARD).unwrap();
    assert!(store.sealed_wal_pieces(HELD_SHARD).len()>=3,
        "the source control requires real separately sealed pieces");
    exact(store,1);
}

fn exact(store: &LocalWriteAheadLogStore, first: u64) {
    let (rows,truncated) = store.scan_decoded(HELD_SHARD,0,u64::MAX,u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(rows.len(),(5-first) as usize);
    for ((_,row),item) in rows.iter().zip(first..=4) {
        assert_eq!(row.sequence,item);
        assert_eq!(row.command,Some(Command::StringSet {
            key: format!("held-{item}"),value:bytes(item),
        }));
    }
}

#[test]
fn an_accepted_source_lease_keeps_dead_sealed_pieces_readable() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    seed(&store);
    let lease = store.retain_read_sequence(HELD_SHARD,1);
    let before = store.sealed_wal_pieces(HELD_SHARD);
    assert_eq!(store.drop_sealed_pieces_with_no_live_value(HELD_SHARD,u64::MAX).unwrap(),(0,0));
    assert_eq!(store.sealed_wal_pieces(HELD_SHARD),before);
    exact(&store,1);
    drop(lease);
    let (dropped,freed) = store.drop_sealed_pieces_with_no_live_value(HELD_SHARD,u64::MAX).unwrap();
    assert!(dropped>0 && freed>0,"released source must permit productive collection");
    exact(&store,4);
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(root.path());
    exact(&reopened,4);
    assert_eq!(reopened.append(HELD_SHARD,Command::StringSet {
        key:"next".into(),value:b"next".to_vec(),
    }).unwrap().sequence,5);
}

#[test]
fn a_later_source_lease_allows_only_the_unprotected_prefix_to_go() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    seed(&store);
    let pieces = store.sealed_wal_pieces(HELD_SHARD);
    assert_eq!(pieces[0].last_sequence,1);
    assert_eq!(pieces[1].first_sequence,2);
    let lease = store.retain_read_sequence(HELD_SHARD,2);
    let (dropped,freed) = store.drop_sealed_pieces_with_no_live_value(HELD_SHARD,u64::MAX).unwrap();
    assert_eq!(dropped,1);
    assert_eq!(freed,pieces[0].bytes);
    exact(&store,2);
    drop(lease);
    let (dropped,_) = store.drop_sealed_pieces_with_no_live_value(HELD_SHARD,u64::MAX).unwrap();
    assert!(dropped>0);
    exact(&store,4);
}

#[test]
fn another_shards_retention_lock_does_not_stop_dead_piece_collection() {
    use std::sync::mpsc;
    use std::time::Duration;
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    seed(&store);
    let other = store.group_commit_coordinator(HELD_SHARD+1);
    let held = other.read_retention.lock().unwrap();
    std::thread::scope(|scope| {
        let (sent,done) = mpsc::channel();
        let target = store.clone();
        let worker = scope.spawn(move || {
            sent.send(target.drop_sealed_pieces_with_no_live_value(HELD_SHARD,u64::MAX)).unwrap();
        });
        let observed = done.recv_timeout(Duration::from_secs(3));
        drop(held);
        worker.join().unwrap();
        let (dropped,freed) = observed.expect("peer stream lock must not stop this stream").unwrap();
        assert!(dropped>0 && freed>0);
    });
    exact(&store,4);
}

#[test]
fn a_preexisting_collector_refuses_the_dead_piece_walk_without_unlink() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    seed(&store);
    let coordinator = store.group_commit_coordinator(HELD_SHARD);
    let held = GcRunning::begin(coordinator.clone()).unwrap();
    assert_eq!(store.drop_sealed_pieces_with_no_live_value(HELD_SHARD,u64::MAX).unwrap(),(0,0));
    assert!(store.try_retain_unprotected_read_sequence(HELD_SHARD,1).is_none());
    exact(&store,1);
    drop(held);
    let lease = store.try_retain_unprotected_read_sequence(HELD_SHARD,1).unwrap();
    assert_eq!(store.drop_sealed_pieces_with_no_live_value(HELD_SHARD,u64::MAX).unwrap(),(0,0));
    exact(&store,1);
    drop(lease);
}

#[test]
fn the_exact_old_dead_piece_body_demonstrates_the_source_lease_loss() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(root.path());
    seed(&store);
    let lease = store.retain_read_sequence(HELD_SHARD,1);
    let (dropped,freed) = store.legacy_dead_piece_drop_for_control(HELD_SHARD,u64::MAX).unwrap();
    assert!(dropped>0 && freed>0,"negative control must actually unlink source pieces");
    assert!(store.scan(HELD_SHARD,0,u64::MAX,u64::MAX).unwrap().len()<4,
        "the exact old body must expose loss of records despite its live source lease");
    drop(lease);
}

impl LocalWriteAheadLogStore {
    fn legacy_dead_piece_drop_for_control(
        &self,
        shard_id: ShardId,
        frontier: u64,
    ) -> Result<(usize, u64), WriteAheadLogError> {
        let root = self.inner.root.clone();
        let paths = wal_segments(&root, shard_id)
            .into_iter()
            .filter_map(|piece| piece.starts_at.map(|base| (base, piece.path)))
            .collect::<BTreeMap<u64, PathBuf>>();
        // WHILE THE FLOOR IS UNKNOWN THE REGISTRATIONS MAY NOT BE EITHER: drop nothing.
        if let Some(writer) = self.existing_shard_writer(shard_id) {
            if block_retention_floor_is_unknown(&writer.lock_inner_raw(), shard_id) {
                return Ok((0, 0));
            }
        }
        let limit = wal_reclaim_max_segments_per_pass();
        let mut dropped = 0usize;
        let mut freed = 0u64;
        for (piece, live) in self.sealed_wal_piece_live_values(shard_id) {
            if limit > 0 && dropped >= limit {
                break;
            }
            #[cfg(test)]
            let live = if std::env::var_os("TS_PLANT_DEAD_PIECE_DROP_IGNORES_LIVE").is_some()
                || DEAD_PIECE_DROP_IGNORES_LIVE.with(std::cell::Cell::get)
            {
                0
            } else {
                live
            };
            if live > 0 || piece.last_sequence >= frontier {
                break;
            }
            // The piece's own name from the listing; a piece gone since the listing stops the walk,
            // so nothing after it can go out of order.
            let Some(path) = paths.get(&piece.base) else { break };
            match crate::served_storage::remove(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                Err(error) => return Err(error.into()),
            }
            dropped += 1;
            freed = freed.saturating_add(piece.bytes);
        }
        if dropped > 0 {
            sync_parent_dir(&write_ahead_log_path(&root, shard_id))?;
            crate::durability_metrics::record_scan("wal_sealed_pieces_with_no_live_value_dropped", dropped as u64);
        }
        Ok((dropped, freed))
    }

}

#[test]
fn matrixobject_oldest_piece_gate_reuses_only_a_stable_tail() {
    use crate::served_storage as storage;
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            storage::stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_owned());
    let backend = storage::tests::matrixobject();
    let mount = || storage::serve_root_from_object_store_batched(root, backend.clone(), "coverage/").unwrap();
    mount();
    let store = LocalWriteAheadLogStore::new(root);
    seed(&store);
    let pieces = store.sealed_wal_pieces(HELD_SHARD);
    let end = pieces[0].last_sequence;
    let check_prefix = || {
        assert_eq!(store.sealed_wal_pieces_starting_through(HELD_SHARD, end), &pieces[..1]);
    };
    MAINTENANCE_HEAD_READS.with(|n| n.set(0));
    for _ in 0..8 { check_prefix(); }
    MAINTENANCE_HEAD_READS.with(|n| assert_eq!(n.get(), 2));
    COVERAGE_TAIL_READS.with(|count| count.set(0));
    for _ in 0..8 {
        assert!(!store.oldest_sealed_piece_is_covered(HELD_SHARD, end));
        assert!(store.oldest_sealed_piece_is_covered(HELD_SHARD, end + 1));
    }
    COVERAGE_TAIL_READS.with(|count| assert_eq!(count.get(), 1));
    let peer = root.join("peer");
    storage::create(&peer).unwrap().sync_all().unwrap();
    assert!(!store.oldest_sealed_piece_is_covered(HELD_SHARD, end));
    COVERAGE_TAIL_READS.with(|count| assert_eq!(count.get(), 1));
    check_prefix();
    MAINTENANCE_HEAD_READS.with(|n| assert_eq!(n.get(), 2));
    mount();
    check_prefix();
    MAINTENANCE_HEAD_READS.with(|n| assert_eq!(n.get(), 4));
    assert!(!store.oldest_sealed_piece_is_covered(HELD_SHARD, end));
    COVERAGE_TAIL_READS.with(|count| assert_eq!(count.get(), 2));
    drop(store);
    let reopened = LocalWriteAheadLogStore::new(root);
    exact(&reopened, 1);
    let through = pieces[1].last_sequence;
    let prefix = || reopened.sealed_wal_pieces_starting_through(HELD_SHARD, through);
    assert_eq!(prefix(), &pieces[..2]);
    assert_eq!(reopened.drop_dead_prefix_in(HELD_SHARD, 5, 0, Some(1)).unwrap().0, 1);
    assert_eq!(prefix(), &pieces[1..2]);
    exact(&reopened, 2);
}

#[test]
fn matrixobject_dead_prefix_shares_the_cap_and_rejects_remounted_names() {
    use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            REGISTER_AT_UNLINK.with(|slot| slot.set(None));
            set_wal_reclaim_max_segments_for_test(None);
            stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_path_buf());
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store_batched(root, backend.clone(), "prefix/").unwrap();
    let store = LocalWriteAheadLogStore::new(root);
    seed(&store);
    let before = store.sealed_wal_pieces(HELD_SHARD);
    set_wal_reclaim_max_segments_for_test(Some(2));
    PIECE_HEADER_PROBES.with(|n| n.set(0));
    assert_eq!(store.drop_dead_prefix_after(HELD_SHARD, 5, 2).unwrap(), (0, 0));
    PIECE_HEADER_PROBES.with(|n| assert_eq!(n.get(), 0));
    // A registration arrives after header discovery, at the last record
    // of the oldest piece. No later piece may pass it.
    REGISTER_AT_UNLINK.with(|slot| slot.set(Some(17)));
    assert_eq!(store.drop_dead_prefix_after(HELD_SHARD, 5, 1).unwrap(), (0, 0));
    REGISTER_AT_UNLINK.with(|slot| assert_eq!(slot.get(), None));
    assert_eq!(store.sealed_wal_pieces(HELD_SHARD), before);
    exact(&store, 1);
    let end = before[0].last_sequence;
    store.replace_block_location(18, HELD_SHARD, end, 1, 1, None);
    store.remove_block_location(17, HELD_SHARD, end, 1, 1);
    assert_eq!(store.drop_dead_prefix_after(HELD_SHARD, 5, 1).unwrap(), (0, 0));
    store.remove_block_location(18, HELD_SHARD, end, 1, 1);
    PIECE_HEADER_PROBES.with(|n| n.set(0));
    assert_eq!(store.drop_dead_prefix_after(HELD_SHARD, 5, 1).unwrap(), (1, before[0].bytes));
    PIECE_HEADER_PROBES.with(|n| assert_eq!(n.get(), 2));
    exact(&store, 2);
    let lease = store.retain_read_sequence(HELD_SHARD, 2);
    assert_eq!(store.drop_dead_prefix_after(HELD_SHARD, 5, 0).unwrap(), (0, 0));
    drop(lease);
    stop_serving_root(root);
    serve_root_from_object_store_batched(root, backend, "prefix/").unwrap();
    assert!(store.drop_dead_prefix_after(HELD_SHARD, 5, 0).is_err());
    let reopened = LocalWriteAheadLogStore::new(root);
    exact(&reopened, 2);
    assert_eq!(reopened.sealed_wal_pieces(HELD_SHARD), &before[1..]);
}

#[test]
fn matrixobject_busy_piece_retries_both_passes_without_advancing_the_cut() {
    use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            set_wal_reclaim_max_segments_for_test(None);
            stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_path_buf());
    serve_root_from_object_store_batched(root, crate::served_storage::tests::matrixobject(), "busy/").unwrap();
    let store = LocalWriteAheadLogStore::new(root);
    seed(&store);
    set_wal_reclaim_max_segments_for_test(Some(1));
    let before = store.sealed_wal_pieces(HELD_SHARD);
    let paths = wal_segments(root, HELD_SHARD);
    let swaps = || crate::served_storage::served_storage_root_counters(root).unwrap().directory_swaps;
    let pending = || store.drop_dead_prefix_in(HELD_SHARD, 5, 0, Some(1)).unwrap();
    let initial = swaps();
    let collection = GcRunning::begin(store.shard_writer(HELD_SHARD).coordinator.clone()).unwrap();
    assert_eq!(pending(), (0, 0, true));
    assert_eq!(store.drop_dead_prefix_in(HELD_SHARD, 5, 0, Some(0)).unwrap(), (0, 0, false));
    drop(collection);
    for segment in &paths[..2] {
        let gate = crate::served_storage::tests::piece_gate(&segment.path);
        let turn = gate.lock().unwrap();
        let covered = store.gc_before_sequence_in(HELD_SHARD, 4, Some(1)).unwrap();
        assert!(covered.skipped_raced);
        assert_eq!((covered.dropped_segments, covered.dropped_segment_bytes), (0, 0));
        assert_eq!(pending(), (0, 0, true));
        drop(turn);
        assert_eq!(swaps(), initial);
        assert_eq!(store.sealed_wal_pieces(HELD_SHARD), before);
        exact(&store, 1);
    }
    let covered = store.gc_before_sequence_in(HELD_SHARD, 4, Some(1)).unwrap();
    assert!(!covered.skipped_raced);
    assert_eq!((covered.dropped_segments, covered.dropped_segment_bytes), (1, before[0].bytes));
    assert_eq!(pending(), (1, before[1].bytes, false));
    assert_eq!(swaps() - initial, 2);
    exact(&store, 3);
}

#[test]
fn matrixobject_covered_prefix_rechecks_a_lease_lowered_after_planning() {
    use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            set_wal_reclaim_max_segments_for_test(None);
            GC_PHASE_HOOK.with(|hook| *hook.borrow_mut() = None);
            stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_path_buf());
    serve_root_from_object_store_batched(root, crate::served_storage::tests::matrixobject(), "lease/").unwrap();
    let store = LocalWriteAheadLogStore::new(root);
    seed(&store);
    let before = store.sealed_wal_pieces(HELD_SHARD);
    let mut lease = store.retain_read_sequence(HELD_SHARD, 4);
    let reached = std::rc::Rc::new(std::cell::Cell::new(false));
    let marker = reached.clone();
    GC_PHASE_HOOK.with(|hook| *hook.borrow_mut() = Some(Box::new(move |phase| {
        if phase == "planned" {
            lease.retain_earlier(1);
            marker.set(true);
        }
    })));
    let report = store.gc_before_sequence_in(HELD_SHARD, 4, Some(usize::MAX)).unwrap();
    assert!(reached.get());
    assert!(report.skipped_raced);
    assert_eq!((report.dropped_segments, report.dropped_segment_bytes), (0, 0));
    assert_eq!(store.sealed_wal_pieces(HELD_SHARD), before);
    exact(&store, 1);
    GC_PHASE_HOOK.with(|hook| *hook.borrow_mut() = None);
    set_wal_reclaim_max_segments_for_test(Some(2));
    let swaps = || crate::served_storage::served_storage_root_counters(root).unwrap().directory_swaps;
    let prior = swaps();
    let retry = store.gc_before_sequence_in(HELD_SHARD, 4, Some(usize::MAX)).unwrap();
    assert!(!retry.skipped_raced);
    assert_eq!(retry.dropped_segments, 2);
    assert_eq!(swaps() - prior, 1);
    exact(&store, 1 + retry.dropped_segments as u64);
}

#[test]
fn matrixobject_dead_prefix_publishes_one_directory_cut_before_a_live_piece() {
    use crate::served_storage::{serve_root_from_object_store_batched, served_storage_root_counters, stop_serving_root};
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            set_wal_reclaim_max_segments_for_test(None);
            stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_path_buf());
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store_batched(root, backend.clone(), "cut/").unwrap();
    let store = LocalWriteAheadLogStore::new(root);
    seed(&store);
    let pieces = store.sealed_wal_pieces(HELD_SHARD);
    set_wal_reclaim_max_segments_for_test(Some(3));
    store.replace_block_location(7, HELD_SHARD, 3, 1, 1, None);
    let swaps = || served_storage_root_counters(root).unwrap().directory_swaps;
    let before = swaps();
    let progress = store.drop_dead_prefix_after(HELD_SHARD, 5, 0).unwrap();
    assert_eq!(progress, (2, pieces[0].bytes + pieces[1].bytes));
    assert_eq!(swaps() - before, 1);
    exact(&store, 3);
    store.remove_block_location(7, HELD_SHARD, 3, 1, 1);
    drop(store);
    stop_serving_root(root);
    serve_root_from_object_store_batched(root, backend, "cut/").unwrap();
    exact(&LocalWriteAheadLogStore::new(root), 3);
}

#[test]
fn matrixobject_extent_retry_does_not_republish_the_wal_cut() {
    use crate::served_storage::{serve_root_from_object_store_batched, served_storage_root_counters,
        stop_serving_root, FAIL_PIECE_DELETE};
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            FAIL_PIECE_DELETE.with(|flag| flag.set(false));
            set_wal_reclaim_max_segments_for_test(None);
            stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_path_buf());
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store_batched(root, backend.clone(), "retry/").unwrap();
    let store = LocalWriteAheadLogStore::new(root);
    seed(&store);
    set_wal_reclaim_max_segments_for_test(Some(1));
    let pieces = store.sealed_wal_pieces(HELD_SHARD);
    let swaps = || served_storage_root_counters(root).unwrap().directory_swaps;
    let prior = swaps();
    FAIL_PIECE_DELETE.with(|flag| flag.set(true));
    assert_eq!(store.drop_dead_prefix_after(HELD_SHARD, 5, 0).unwrap(), (1, pieces[0].bytes));
    assert!(store.piece_cleanup_pending(HELD_SHARD));
    assert!(store.drop_dead_prefix_after(HELD_SHARD, 5, 0).is_err());
    assert!(store.piece_cleanup_pending(HELD_SHARD));
    assert_eq!(swaps() - prior, 1);
    exact(&store, 2);
    FAIL_PIECE_DELETE.with(|flag| flag.set(false));
    assert!(!store.retry_piece_cleanup(HELD_SHARD, || false).unwrap());
    assert!(store.piece_cleanup_pending(HELD_SHARD));
    assert!(store.retry_piece_cleanup(HELD_SHARD, || true).unwrap());
    assert!(!store.piece_cleanup_pending(HELD_SHARD));
    assert_eq!(swaps() - prior, 1);
    drop(store);
    stop_serving_root(root);
    serve_root_from_object_store_batched(root, backend, "retry/").unwrap();
    exact(&LocalWriteAheadLogStore::new(root), 2);
}

#[test]
fn matrixobject_periodic_wal_passes_share_one_directory_cut() {
    use crate::served_storage::{serve_root_from_object_store_batched, served_storage_root_counters,
        stop_serving_root};
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            set_wal_reclaim_max_segments_for_test(None);
            set_wal_segment_bytes_for_test(None);
            stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_path_buf());
    let backend = crate::served_storage::tests::matrixobject();
    serve_root_from_object_store_batched(root, backend.clone(), "periodic/").unwrap();
    let store = LocalWriteAheadLogStore::new(root);
    let cold_swaps = served_storage_root_counters(root).unwrap().directory_swaps;
    let cold_anchor = DurableIndexAnchor::proven_durable_through(HELD_SHARD, 3);
    let zero = store.gc_whole_sealed_pieces_limited(HELD_SHARD, 40, &cold_anchor, 0).unwrap();
    assert_eq!(zero.retain_from_sequence, 40);
    assert_eq!(zero.effective_retain_from_sequence, 4);
    assert!(zero.clamped_by_durable_index);
    assert!(!zero.skipped_raced);
    assert_eq!(zero.dropped_segments, 0);
    assert!(store.existing_shard_writer(HELD_SHARD).is_none());
    assert_eq!(served_storage_root_counters(root).unwrap().directory_swaps, cold_swaps);
    set_wal_segment_bytes_for_test(Some(4096));
    let command = |n: u64| {
        let mut x = n;
        let value = (0..8192).map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        }).collect();
        Command::StringSet { key: format!("cut-{n}"), value }
    };
    for n in 1..=40 {
        assert_eq!(store.append_with_sync(HELD_SHARD, command(n), false).unwrap().sequence, n);
    }
    store.flush(HELD_SHARD).unwrap();
    let pieces = store.sealed_wal_pieces(HELD_SHARD);
    assert!(pieces.len() >= 38);
    let swaps = || served_storage_root_counters(root).unwrap().directory_swaps;
    let before = swaps();
    let anchor = DurableIndexAnchor::proven_durable_through(HELD_SHARD, 40);
    set_wal_reclaim_max_segments_for_test(Some(1024));
    let cut = store.gc_whole_sealed_pieces_before_sequence(HELD_SHARD, 40, &anchor).unwrap();
    assert_eq!(cut.dropped_segments, 16);
    assert!(store.periodic_cut_needs_followup(HELD_SHARD, cut.dropped_segments));
    assert_eq!(store.drop_dead_prefix_in(HELD_SHARD, 40, cut.dropped_segments, Some(usize::MAX)).unwrap(), (0, 0, false));
    assert_eq!(swaps() - before, 1);
    // A short cut also consumes the swap, even with room under the cap.
    use crate::served_storage::FAIL_PIECE_DELETE;
    FAIL_PIECE_DELETE.with(|flag| flag.set(true));
    let short = store.gc_whole_sealed_pieces_before_sequence(
        HELD_SHARD, pieces[17].first_sequence, &anchor,
    );
    FAIL_PIECE_DELETE.with(|flag| flag.set(false));
    let short = short.unwrap();
    assert_eq!(short.dropped_segments, 1);
    assert_eq!(store.drop_dead_prefix_in(HELD_SHARD, 40, 1, Some(usize::MAX)).unwrap(), (0, 0, false));
    assert_eq!(swaps() - before, 2);
    // Model a cleanup left between the stage's initial probe and its cut.
    // Neither periodic entry point may spend the retry outside the budget.
    for allowance in [0, 1, usize::MAX] {
        let deferred = store.gc_whole_sealed_pieces_limited(
            HELD_SHARD, 40, &anchor, allowance,
        ).unwrap();
        assert!(deferred.skipped_raced);
        assert_eq!(deferred.dropped_segments, 0);
        assert!(store.piece_cleanup_pending(HELD_SHARD));
        assert_eq!(store.drop_dead_prefix_in(HELD_SHARD, 40, 0, Some(allowance)).unwrap(),
            (0, 0, allowance != 0));
        assert!(store.piece_cleanup_pending(HELD_SHARD));
        assert_eq!(swaps() - before, 2);
    }
    let mut attempts = 0;
    assert!(store.retry_piece_cleanup(HELD_SHARD, || {
        attempts += 1;
        true
    }).unwrap());
    assert_eq!(attempts, 1);
    assert!(!store.piece_cleanup_pending(HELD_SHARD));
    set_wal_reclaim_max_segments_for_test(Some(0));
    let (count, _, raced) = store.drop_dead_prefix_in(HELD_SHARD, 40, 0, Some(usize::MAX)).unwrap();
    assert_eq!(count, 16);
    assert!(!raced);
    assert_eq!(swaps() - before, 3);
    set_wal_reclaim_max_segments_for_test(Some(2));
    assert_eq!(store.drop_dead_prefix_in(HELD_SHARD, 40, 0, Some(usize::MAX)).unwrap().0, 2);
    assert_eq!(swaps() - before, 4);
    assert_eq!(store.drop_dead_prefix_in(HELD_SHARD, 40, 0, Some(0)).unwrap(), (0, 0, false));
    assert_eq!(store.gc_whole_sealed_pieces_limited(HELD_SHARD, 40, &anchor, 0).unwrap().dropped_segments, 0);
    assert_eq!(swaps() - before, 4);
    assert_eq!(store.gc_whole_sealed_pieces_limited(HELD_SHARD, 40, &anchor, 1).unwrap().dropped_segments, 1);
    assert_eq!(swaps() - before, 5);
    assert_eq!(store.drop_dead_prefix_in(HELD_SHARD, 40, 0, Some(1)).unwrap().0, 1);
    assert_eq!(swaps() - before, 6);
    let first = pieces[37].first_sequence;
    drop(store);
    stop_serving_root(root);
    serve_root_from_object_store_batched(root, backend, "periodic/").unwrap();
    let fresh = LocalWriteAheadLogStore::new(root);
    let (rows, truncated) = fresh.scan_decoded(HELD_SHARD, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert_eq!(rows.len() as u64, 41 - first);
    for ((_, row), n) in rows.iter().zip(first..=40) {
        assert_eq!(row.sequence, n);
        assert_eq!(row.command, Some(command(n)));
    }
}

#[test]
fn matrixobject_repeated_cut_defers_only_while_the_observed_piece_is_retained() {
    use crate::served_storage as storage;
    struct Reset(PathBuf);
    impl Drop for Reset {
        fn drop(&mut self) {
            storage::stop_serving_root(&self.0);
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let _reset = Reset(root.to_owned());
    let backend = storage::tests::matrixobject();
    let mount = || storage::serve_root_from_object_store_batched(root, backend.clone(), "cut/").unwrap();
    mount();
    let store = LocalWriteAheadLogStore::new(root);
    seed(&store);
    let pieces = store.sealed_wal_pieces(HELD_SHARD);
    let end = pieces[0].last_sequence;
    let cut = |floor| store.gc_before_sequence_in(HELD_SHARD, floor, Some(1)).unwrap();
    COVERAGE_TAIL_READS.with(|count| count.set(0));
    assert_eq!(cut(end).dropped_segments, 0);
    COVERAGE_TAIL_READS.with(|count| assert_eq!(count.get(), 1));
    for _ in 0..4 {
        let report = cut(end);
        assert!(!report.skipped_raced);
        assert_eq!(report.dropped_segments, 0);
    }
    COVERAGE_TAIL_READS.with(|count| assert_eq!(count.get(), 1));
    exact(&store, 1);
    let paths = wal_segments(root, HELD_SHARD);
    let gate = storage::tests::piece_gate(&paths[1].path);
    let held = gate.lock().unwrap();
    let blocked = cut(end + 1);
    assert!(blocked.skipped_raced);
    assert_eq!(blocked.dropped_segments, 0);
    drop(held);
    exact(&store, 1);
    mount();
    assert!(!store.oldest_sealed_piece_is_covered(HELD_SHARD, end));
    COVERAGE_TAIL_READS.with(|count| assert_eq!(count.get(), 2));
    assert!(store.gc_before_sequence_in(HELD_SHARD, end + 1, Some(1)).is_err());
    drop(store);
    let store = LocalWriteAheadLogStore::new(root);
    exact(&store, 1);
    let successful = store.gc_before_sequence_in(HELD_SHARD, end + 1, Some(1)).unwrap();
    assert_eq!((successful.dropped_segments, successful.dropped_segment_bytes), (1, pieces[0].bytes));
    exact(&store, end + 1);
}
