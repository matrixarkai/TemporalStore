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
        let paths = wal_segment_pieces(&root, shard_id)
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
