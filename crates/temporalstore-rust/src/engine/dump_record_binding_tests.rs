// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::control::{Config, SetConfigRequest};
use crate::types::{Command, ExecuteRequest};

fn source(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
    );
    engine.load_shard(1);
    assert!(engine.set_config(SetConfigRequest {
        shard_id: 1, config: Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    for key in ["record-a", "record-b"] {
        assert!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: key.into(), value: vec![31; 4096] },
        }).status.ok);
    }
    engine.wal_store.flush(1).unwrap();
    engine.refresh_wal_retention_floor(1).unwrap();
    engine
}

#[test]
fn a_single_outcome_does_not_build_address_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let engine = source(dir.path());
    let (records, _) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
    let mut item = records.iter().find_map(|(_, record)| match record.outcomes.as_slice() {
        [item] if item.kind == "string" && item.object_key == "record-a" => Some(item.clone()),
        _ => None,
    }).expect("the String write must emit one outcome");
    let locator = live_block_key(&item.resolved_address().unwrap());
    let elsewhere = (locator.0, locator.1, locator.2.saturating_add(1));
    {
        let index = OutcomesByAddress::of(std::slice::from_ref(&item));
        assert_eq!(index.at(&locator).collect::<Vec<_>>(), vec![&item]);
        assert_eq!(index.at(&elsewhere).count(), 0);
        assert!(index.locators.capacity() == 0 && index.by_locator.capacity() == 0
            && index.list_by_name.capacity() == 0);
        assert_eq!(index.list_named("record-a", None).count(), 0);
    }
    item.kind = "list".into();
    item.element_name = Some("7".into());
    let index = OutcomesByAddress::of(std::slice::from_ref(&item));
    assert_eq!(index.list_named("record-a", Some("7")).collect::<Vec<_>>(), vec![(&item, Some(locator))]);
    assert_eq!(index.list_named("record-a", Some("8")).count(), 0);
    let duplicated = [item.clone(), item];
    let index = OutcomesByAddress::of(&duplicated);
    assert_eq!(index.at(&locator).count(), 2);
    assert_eq!(index.list_named("record-a", Some("7")).count(), 2);
}

#[test]
fn a_single_carrier_binding_matches_the_full_address_inventory() {
    let dir = tempfile::tempdir().unwrap();
    let engine = source(dir.path());
    let (records, _) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
    let (item, block) = records.iter().find_map(|(_, record)| {
        let ([item], [block]) = (record.outcomes.as_slice(), record.staged_blocks.as_slice()) else {
            return None;
        };
        (item.kind == "string" && item.object_key == "record-a").then_some((item, block))
    }).expect("the real String append must carry exactly one outcome and one block");
    let items = std::slice::from_ref(item);
    let outcomes = OutcomesByAddress::of(items);
    let locator = live_block_key(&item.resolved_address().unwrap());
    assert!(crate::wal_record::is_wal_resident(locator.0));
    let object = block.object_id;
    let length = block.bytes.len();
    for (block, expected) in [
        ((object, length), Some((object, locator))),
        ((object ^ 1, length), None),
        ((object, length + 1), None),
    ] {
        let reference = block_in_wal::outcome_block_bindings_with(items, &[block], |block| *block);
        assert_eq!(reference.len(), usize::from(expected.is_some()));
        assert_eq!(reference.get(&(object, locator)).copied(), expected.map(|_| 0));
        assert_eq!(single_carrier_binding(&outcomes, block.0, block.1), expected);
    }
    assert!(single_carrier_binding(&OutcomesByAddress::of(&[]), object, length).is_none());
    #[cfg(feature = "alloc-probe")]
    {
        let probe = crate::alloc_probe::ThreadAllocationProbe::start();
        let bound = std::hint::black_box(single_carrier_binding(&outcomes, object, length));
        let (_, bytes) = probe.stop_with_bytes();
        assert_eq!(bound, Some((object, locator)));
        assert_eq!(bytes, 0, "the singleton does not allocate an address inventory");
    }
}

#[test]
fn record_bindings_verify_real_frames_without_export_digests() {
    let dir = tempfile::tempdir().unwrap();
    let engine = source(dir.path());
    let (image, _) = engine.capture_shard_checkpoint(1).unwrap();
    let entries = super::super::storage_bucket_internals::collect_live_block_entries(&image);
    let prepare = || engine.prepare_local_dump_wal_dependencies_scoped(
        1, image.applied_wal_sequence.unwrap(), &image, &entries,
        DumpWalSource::RecoveryCapture, None,
    ).unwrap();
    take_frame_digests_made();
    let exported = prepare().verify().unwrap().expect("the fixture must use WAL frames");
    assert_eq!(exported.commitments.len(), 2);
    assert_eq!(take_frame_digests_made(), 2);
    let floor = exported.floor();
    assert!(floor.is_some_and(|floor| floor > 0));
    drop(exported);
    let records = prepare().verify_record_bindings().unwrap().expect("actual record dependencies");
    assert_eq!(records.verified_frames(), 2);
    assert_eq!(records.floor(), floor);
    assert_eq!(take_frame_digests_made(), 0);
    drop(records);
    let exported_again = prepare().verify().unwrap().unwrap();
    assert_eq!(exported_again.commitments.len(), 2);
    assert_eq!(take_frame_digests_made(), 2);
}

#[test]
fn record_bindings_still_refuse_a_replaced_physical_frame() {
    use std::io::{Read, Seek, SeekFrom, Write};
    let dir = tempfile::tempdir().unwrap();
    let engine = source(dir.path());
    let (image, _) = engine.capture_shard_checkpoint(1).unwrap();
    let entries = super::super::storage_bucket_internals::collect_live_block_entries(&image);
    let prepare = || engine.prepare_local_dump_wal_dependencies_scoped(
        1, image.applied_wal_sequence.unwrap(), &image, &entries,
        DumpWalSource::RecoveryCapture, None,
    ).unwrap();
    let control = prepare().verify_record_bindings().unwrap().unwrap();
    assert_eq!(control.verified_frames(), 2);
    drop(control);
    let log_id = image.wal_resident_blocks.values().map(|placement| placement.log_id).min().unwrap();
    let offset = engine.wal_store.resolve_log_id(1, log_id).unwrap().unwrap();
    let prepared = prepare();
    let mut file = std::fs::OpenOptions::new().read(true).write(true)
        .open(dir.path().join("indexes/wals/shard-1.wal.bin")).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut original = [0; 16];
    file.read_exact(&mut original).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[0xff; 16]).unwrap();
    file.sync_all().unwrap();
    let refused = prepared.verify_record_bindings();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&original).unwrap();
    file.sync_all().unwrap();
    let error = refused.err().expect("record bindings must reread and check the frame");
    assert_eq!(error.code, "slot_dump_invalid_wal_binding");
    assert_eq!(prepare().verify_record_bindings().unwrap().unwrap().verified_frames(), 2);
}

#[test]
fn committed_image_proof_cannot_use_record_only_verification() {
    let dir = tempfile::tempdir().unwrap();
    let engine = source(dir.path());
    let (image, _) = engine.capture_shard_checkpoint(1).unwrap();
    let entries = super::super::storage_bucket_internals::collect_live_block_entries(&image);
    let exported = engine.read_local_dump_wal_dependencies(
        1, image.applied_wal_sequence.unwrap(), &image, &entries, DumpWalSource::RecoveryCapture,
    ).unwrap().unwrap();
    let expected = exported.commitments.iter().map(|frame| (frame.log_id, frame.sha256.clone())).collect();
    let refused = engine.prepare_local_dump_wal_dependencies_scoped(
        1, image.applied_wal_sequence.unwrap(), &image, &entries,
        DumpWalSource::Committed(&expected), None,
    ).unwrap().verify_record_bindings();
    assert_eq!(refused.err().expect("installed commitments cannot be downgraded").code,
        "slot_dump_invalid_wal_binding");
    let full = engine.read_local_dump_wal_dependencies(
        1, image.applied_wal_sequence.unwrap(), &image, &entries, DumpWalSource::Committed(&expected),
    ).unwrap().unwrap();
    assert_eq!(full.commitments, exported.commitments);
}

#[test]
fn atomic_record_bindings_check_every_group_member_without_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let engine = source(dir.path());
    let command = |key: &str| Command::StringSet { key: key.into(), value: vec![19; 64] };
    let (records, carrier) = engine.wal_store.append_batch_atomic_recorded(
        1, vec![command("atomic-a"), command("atomic-b")], true, Vec::new(), Vec::new(),
    ).unwrap();
    let id = carrier.unwrap();
    let (bytes, end) = engine.wal_store.read_frames_with_ends(1, &[id]).unwrap()
        .pop().unwrap().unwrap();
    let mut view = crate::wal::decode_dump_wal_record(bytes::Bytes::from(bytes.clone())).unwrap();
    let anchor = records.last().unwrap().sequence;
    take_frame_digests_made();
    let (floor, frames) = verify_dump_atomic_group_with_mode(
        &engine.wal_store, 1, anchor, id, end, &bytes, &view, None, false,
    ).unwrap();
    assert_eq!(floor, records[0].sequence);
    assert_eq!(frames.len(), 2);
    assert!(frames.iter().all(|frame| frame.sha256.is_none()));
    assert_eq!(frames.last().unwrap().log_id, id);
    assert_eq!(take_frame_digests_made(), 0);
    assert!(verify_dump_atomic_group_with_mode(
        &engine.wal_store, 1, anchor - 1, id, end, &bytes, &view, None, false,
    ).is_err(), "a record-only proof must refuse an uncommitted carrier");
    view.metadata.as_mut().unwrap().batch_size = Some(3);
    assert!(verify_dump_atomic_group_with_mode(
        &engine.wal_store, 1, anchor, id, end, &bytes, &view, None, false,
    ).is_err(), "record-only verification must validate every atomic member");
}
