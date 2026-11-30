// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

struct Appended {
    current_sequence: u64,
    size: u64,
}

fn append(store: &LocalWriteAheadLogStore, shard: ShardId, n: u64) -> Appended {
    let before = store.undumped_len_since_dump(shard);
    let record = store
        .append_with_sync(
            shard,
            Command::StringSet {
                key: format!("growth-{n}"),
                value: n.to_le_bytes().to_vec(),
            },
            false,
        )
        .unwrap();
    Appended {
        current_sequence: record.sequence,
        size: store.undumped_len_since_dump(shard) - before,
    }
}

#[test]
fn dump_fence_keeps_later_appends_and_other_shards_owed() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let first = append(&store, 1, 1);
    let fence = store.capture_dump_fence(1, first.current_sequence).unwrap();
    let tail = append(&store, 1, 2);
    let unrelated = append(&store, 2, 3);
    assert!(store.mark_dumped_through(&fence));
    assert_eq!(store.undumped_len_since_dump(1), tail.size);
    assert_eq!(store.undumped_objects_since_dump(1), 1);
    assert_eq!(store.undumped_len_since_dump(2), unrelated.size);
    assert!(store.mark_dumped_through(&fence));
    assert_eq!(store.undumped_len_since_dump(1), tail.size);
    // Control: retiring the current tail would hide the write absent from the image.
    store.mark_dumped(1);
    assert_eq!(store.undumped_len_since_dump(1), 0);
    assert_eq!(store.undumped_objects_since_dump(1), 0);
}

#[test]
fn dump_fences_are_idempotent_out_of_order_and_across_successive_rounds() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let first = append(&store, 1, 1);
    let older = store.capture_dump_fence(1, first.current_sequence).unwrap();
    let second = append(&store, 1, 2);
    let newer = store
        .capture_dump_fence(1, second.current_sequence)
        .unwrap();
    let third = append(&store, 1, 3);
    for fence in [&newer, &older, &newer] {
        assert!(store.mark_dumped_through(fence));
        assert_eq!(store.undumped_len_since_dump(1), third.size);
        assert_eq!(store.undumped_objects_since_dump(1), 1);
    }
    let third_fence = store.capture_dump_fence(1, third.current_sequence).unwrap();
    let fourth = append(&store, 1, 4);
    assert!(store.mark_dumped_through(&third_fence));
    assert_eq!(store.undumped_len_since_dump(1), fourth.size);
    assert_eq!(store.undumped_objects_since_dump(1), 1);
}

#[test]
fn dump_fence_refuses_a_stale_image_and_a_foreign_namespace() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(a.path());
    let foreign = LocalWriteAheadLogStore::new(b.path());
    let report = append(&store, 1, 1);
    let other = append(&foreign, 1, 1);
    assert!(store.capture_dump_fence(1, 0).is_none());
    let fence = store
        .capture_dump_fence(1, report.current_sequence)
        .unwrap();
    assert!(!foreign.mark_dumped_through(&fence));
    assert_eq!(foreign.undumped_len_since_dump(1), other.size);
    assert_eq!(store.undumped_len_since_dump(1), report.size);
}

#[test]
fn dump_fence_does_not_scan_history_or_store_one_row_per_record() {
    fn io_counts() -> ((u64, u64), u64, u64) {
        (
            wal_piece_read_counts_on_this_thread(),
            WAL_READ_FILE_OPENS.with(std::cell::Cell::get),
            WAL_SEGMENT_LISTINGS.with(std::cell::Cell::get),
        )
    }
    for count in [64, 4096] {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalWriteAheadLogStore::new(dir.path());
        let mut sequence = 0;
        for n in 0..count {
            sequence = append(&store, 1, n).current_sequence;
        }
        let scans = store.stats_without_rescan(1).stats_full_scans;
        let control = io_counts();
        store.probe_all_segment_bytes(1);
        assert!(
            io_counts().2 > control.2,
            "a real listing must move the I/O control"
        );
        let before = io_counts();
        let fence = store.capture_dump_fence(1, sequence).unwrap();
        assert_eq!(
            io_counts(),
            before,
            "fence capture must not read or list WAL files"
        );
        let tail = append(&store, 1, count);
        let before = io_counts();
        assert!(store.mark_dumped_through(&fence));
        assert_eq!(
            io_counts(),
            before,
            "fence publication must not read or list WAL files"
        );
        assert_eq!(store.stats_without_rescan(1).stats_full_scans, scans);
        assert_eq!(store.undumped_len_since_dump(1), tail.size);
        let writer = store.existing_shard_writer(1).unwrap();
        assert_eq!(writer.lock_inner_raw().dumped_growth.objects, u128::from(count));
    }
}

#[test]
fn a_seed_increase_invalidates_an_earlier_growth_fence() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    append(&store, 1, 1);
    store.mark_dumped(1);
    let later = append(&store, 1, 2);
    let fence = store.capture_dump_fence(1, later.current_sequence).unwrap();
    let before = store.undumped_len_since_dump(1);
    store.seed_undumped_from_sequence(1, 0);
    let seeded = store.undumped_len_since_dump(1);
    assert!(seeded > before, "the real disk seed must increase the pending counter");
    assert!(!store.mark_dumped_through(&fence));
    assert_eq!(store.undumped_len_since_dump(1), seeded);
    let fresh = store.capture_dump_fence(1, later.current_sequence).unwrap();
    assert!(store.mark_dumped_through(&fresh));
    assert_eq!(store.undumped_len_since_dump(1), 0);
}

#[test]
fn delayed_growth_completion_keeps_byte_marks_sorted_at_the_captured_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let first = append(&store, 1, 1);
    let fence = store.capture_dump_fence(1, first.current_sequence).unwrap();
    let mut seed = 0x1234_5678_9abc_def0_u64;
    let value = (0..BYTE_MARK_STRIDE as usize + 4096).map(|_| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed as u8
    }).collect();
    let record = store.append_with_sync(1, Command::StringSet {
        key: "large-tail".into(), value,
    }, false).unwrap();
    let writer = store.existing_shard_writer(1).unwrap();
    {
        let inner = writer.lock_inner_raw();
        assert!(inner.byte_marks_by_shard[&1].back().unwrap().0 > fence.sequence);
    }
    assert!(store.mark_dumped_through(&fence));
    let inner = writer.lock_inner_raw();
    let marks = &inner.byte_marks_by_shard[&1];
    assert!(marks.iter().zip(marks.iter().skip(1)).all(|(a, b)| a.0 < b.0 && a.1 <= b.1));
    assert!(marks.contains(&(fence.sequence, fence.appended_bytes)));
    assert_eq!(marks.back().unwrap().0, record.sequence);
    let owed = inner.undumped_bytes_by_shard[&1];
    drop(inner);
    assert_eq!(store.appended_len_since_sequence(1, fence.sequence), Some(owed));
    assert!(owed > 0);
}

#[test]
fn an_unknown_tail_gets_no_fence_and_explicit_reset_keeps_old_fences_harmless() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    assert!(store.capture_dump_fence(1, u64::MAX).is_none());
    assert!(store.existing_shard_writer(1).is_none());
    let first = append(&store, 1, 1);
    let old = store.capture_dump_fence(1, first.current_sequence).unwrap();
    let writer = store.existing_shard_writer(1).unwrap();
    writer.lock_inner_raw().last_sequence_by_shard.remove(&1);
    assert!(store.capture_dump_fence(1, u64::MAX).is_none());
    store.mark_dumped(1);
    assert_eq!(store.undumped_len_since_dump(1), 0);
    let tail = append(&store, 1, 2);
    assert!(store.mark_dumped_through(&old));
    assert_eq!(store.undumped_len_since_dump(1), tail.size);
}

/// A DIRTY BUCKET'S OWN RECORD IS OWED. Asked from a claim, the count includes the claim's record:
/// with the oldest dirty bucket holding the newest record it is that record's size, not 0, which is
/// what left a capped drain's last bucket undumped behind a gate that read nothing owed. The
/// planted fault `TS_PLANT_UNDUMPED_EXCLUSIVE` restores the exclusive bound and must turn this red.
#[test]
fn bytes_owed_from_a_claim_include_the_claims_own_record() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalWriteAheadLogStore::new(dir.path());
    let first = append(&store, 1, 1);
    let second = append(&store, 1, 2);
    let last = append(&store, 1, 3);
    // The newest record alone: owed, so never 0.
    let newest = store.appended_len_from_sequence(1, last.current_sequence).unwrap();
    assert!(newest >= last.size && last.size > 0, "owed {newest} from the newest record of {} bytes", last.size);
    // From the first: every record, the first included.
    let all = store.appended_len_from_sequence(1, first.current_sequence).unwrap();
    assert!(all >= first.size + second.size + last.size, "owed {all}");
    // CONTROL: the dumped-through count is still exclusive, so the two answer different questions.
    assert_eq!(store.appended_len_since_sequence(1, last.current_sequence), Some(0));
}
