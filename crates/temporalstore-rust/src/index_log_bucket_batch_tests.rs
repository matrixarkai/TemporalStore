// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::mpsc;
use std::time::Duration;

const SHARD: ShardId = 17;

struct Roll;
impl Drop for Roll {
    fn drop(&mut self) { set_index_log_segment_bytes_for_test(None); }
}

fn rolling(bytes: u64) -> Roll {
    set_index_log_segment_bytes_for_test(Some(bytes));
    Roll
}

fn dump(bucket: u32, width: usize) -> BucketDump {
    let key = format!("bucket-{bucket:05}-{}", "x".repeat(width));
    BucketDump { routing_bucket: bucket, dumped_wal_sequence: 100 + bucket as u64,
        items: vec![IndexItem { kind: IndexItemKind::Block, routing_bucket: bucket,
            block_ref_key: key.clone(), object_key: key.into(), model_id: "m".into(),
            object_id: bucket as u64, entry: None, deleted: false }], key_states: Vec::new() }
}

fn records(store: &LocalIndexLogStore) -> Vec<BucketDumpRecord> {
    let mut rows = Vec::new();
    store.for_each_bucket_dump_record(SHARD, |record| rows.push(record)).unwrap();
    rows
}

fn ordinary(store: &LocalIndexLogStore, shard: ShardId, durable: bool) -> u64 {
    store.append_delta(shard, Vec::new(), Vec::new(), Some(99), None, true, durable).unwrap()
}

fn assert_records(store: &LocalIndexLogStore, count: usize, first: u64) {
    let rows = records(store);
    assert_eq!(rows.len(), count);
    for (position, row) in rows.iter().enumerate() {
        assert_eq!(row.sequence, first + position as u64);
        assert_eq!(row.routing_bucket, position as u32);
        assert_eq!(row.dumped_wal_sequence, 100 + position as u64);
        assert_eq!(row.applied_wal_sequence, None);
        assert_eq!(row.items.len(), 1);
        assert_eq!(row.items[0].object_id, position as u64);
    }
}

#[test]
fn bucket_dump_batches_preserve_exact_frames_and_reopen() {
    let _roll = rolling(0);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let sequences = store.append_bucket_dumps(SHARD, (0..600).map(|i| dump(i, 2000)).collect()).unwrap();
    assert_eq!(sequences, (1..=600).collect::<Vec<_>>());
    let writes = store.aggregate_stats().writes;
    assert!(writes > 1 && writes < 12, "600 records must use bounded aggregate writes: {writes}");
    let rows = records(&store);
    let exact: Vec<u8> = rows.iter().flat_map(|row|
        crate::log_framing::encode_record(&encode_index_payload(row).unwrap())).collect();
    assert_eq!(crate::served_storage::read(active_index_log(dir.path(), SHARD).0).unwrap(), exact);
    assert_records(&store, 600, 1);
    assert_eq!(store.latest_noted_bucket_record(SHARD, 599), Some(600));
    drop(store);
    assert_records(&LocalIndexLogStore::new(dir.path()), 600, 1);
}

#[test]
fn served_bucket_dump_uses_aggregate_append_requests() {
    let _roll = rolling(0);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("index");
    crate::served_storage::serve_root_from_object_store(
        &root, crate::served_storage::tests::matrixobject(), "bucket-batches/",
    ).unwrap();
    struct Served(PathBuf);
    impl Drop for Served {
        fn drop(&mut self) { crate::served_storage::stop_serving_root(&self.0); }
    }
    let _served = Served(root.clone());
    let store = LocalIndexLogStore::new(&root);
    let before = crate::served_storage::served_storage_root_counters(&root).unwrap().append_requests;
    store.append_bucket_dumps(SHARD, (0..600).map(|i| dump(i, 2000)).collect()).unwrap();
    let after = crate::served_storage::served_storage_root_counters(&root).unwrap().append_requests;
    assert_eq!(after - before, store.aggregate_stats().writes);
    assert!((2..12).contains(&(after - before)), "actual append requests, not a logical counter");
    assert_records(&store, 600, 1);
    drop(store);
    crate::served_storage::stop_serving_root(&root);
    assert!(!root.exists(), "there must be no local data mirror");
}

fn parked_dump(encode: bool, plant: bool) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    let (arrive, parked) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    struct Release(Option<mpsc::Sender<()>>);
    impl Drop for Release {
        fn drop(&mut self) { if let Some(sender) = self.0.take() { let _ = sender.send(()); } }
    }
    let early = std::thread::scope(|scope| {
        let mut release = Release(Some(resume));
        let borrowed = &store;
        let worker = scope.spawn(move || {
            if encode {
                BEFORE_PENDING_INDEX_ENCODE.with(|slot| *slot.borrow_mut() = Some((arrive, proceed)));
                ENCODE_UNDER_THE_LOCK.with(|flag| flag.set(plant));
            } else {
                BEFORE_INDEX_BATCH_WRITE.with(|slot| *slot.borrow_mut() = Some((arrive, proceed)));
                WRITE_UNDER_THE_LOCK.with(|flag| flag.set(plant));
            }
            borrowed.append_bucket_dumps(SHARD, (0..8).map(|i| dump(i, 0)).collect())
        });
        parked.recv_timeout(Duration::from_secs(3)).expect("actual batch boundary");
        assert_eq!(store.stream(SHARD).try_lock().is_ok(), !plant);
        let (done, received) = mpsc::channel();
        let queued = &store;
        let writer = scope.spawn(move || {
            let _group = group_write_in_test(true);
            let sequence = ordinary(queued, SHARD, false);
            done.send(sequence).unwrap();
        });
        assert_eq!(ordinary(&store, SHARD + 1, true), 1, "peer durable write must finish while parked");
        let result = received.recv_timeout(if plant { Duration::from_millis(200) } else { Duration::from_secs(3) });
        release.0.take().unwrap().send(()).unwrap();
        assert_eq!(worker.join().unwrap().unwrap(), (1..=8).collect::<Vec<_>>());
        writer.join().unwrap();
        let early = result.is_ok();
        assert_eq!(result.unwrap_or_else(|_| received.recv().unwrap()), 9);
        early
    });
    assert_records(&store, 8, 1);
    assert_eq!(store.read_delta_records(SHARD, 0).unwrap().iter().map(|row| row.sequence).collect::<Vec<_>>(), [9]);
    drop(store);
    assert_records(&LocalIndexLogStore::new(dir.path()), 8, 1);
    early
}

#[test]
fn dump_encoding_and_writes_release_the_selected_writer() {
    for encode in [true, false] {
        assert!(parked_dump(encode, false));
        assert!(!parked_dump(encode, true), "the held-lock control must detect a stalled same-stream writer");
    }
}

#[test]
fn bucket_batches_keep_existing_roll_boundaries() {
    let threshold = 1024;
    let _roll = rolling(threshold);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    store.append_bucket_dumps(SHARD, (0..80).map(|i| dump(i, 100)).collect()).unwrap();
    let mut expected = Vec::<Vec<u8>>::new();
    let mut active = Vec::new();
    for row in records(&store) {
        if active.len() as u64 >= threshold { expected.push(std::mem::take(&mut active)); }
        active.extend(crate::log_framing::encode_record(&encode_index_payload(&row).unwrap()));
    }
    expected.push(active);
    assert!(expected.len() > 10);
    let actual: Vec<_> = index_log_segment_paths(dir.path(), SHARD).iter().map(|path| crate::served_storage::read(path).unwrap()).collect();
    assert_eq!(actual, expected, "batching must not enlarge the retained piece granularity");
    drop(store);
    assert_records(&LocalIndexLogStore::new(dir.path()), 80, 1);
}

#[test]
fn partial_bucket_write_restores_the_prefix_and_keeps_reserved_order() {
    let _roll = rolling(0);
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    assert_eq!(ordinary(&store, SHARD, true), 1);
    let path = active_index_log(dir.path(), SHARD).0;
    let prefix = crate::served_storage::read(&path).unwrap();
    FAIL_PARTIAL_FRAME_WRITE.with(|fault| fault.set(Some(17)));
    let error = store.append_bucket_dumps(SHARD, (0..8).map(|i| dump(i, 0)).collect()).unwrap_err();
    assert!(error.to_string().contains("write stopped part-way"));
    assert_eq!(crate::served_storage::read(&path).unwrap(), prefix);
    assert!(records(&store).is_empty());
    assert_eq!(ordinary(&store, SHARD, true), 10);
    drop(store);
    let reopened = LocalIndexLogStore::new(dir.path());
    assert!(records(&reopened).is_empty());
    assert_eq!(reopened.read_delta_records(SHARD, 0).unwrap().iter().map(|row| row.sequence).collect::<Vec<_>>(), [1, 10]);
}

#[test]
fn failed_bucket_barrier_never_publishes_the_ledger_and_repairs_before_new_writes() {
    for failed_rollback in [false, true] {
        let _roll = rolling(0);
        let dir = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(dir.path());
        FAIL_INDEX_APPEND_BARRIER.with(|fault| fault.set(true));
        FAIL_INDEX_TAIL_TRUNCATE.with(|fault| fault.set(failed_rollback));
        let error = store.append_bucket_dumps(SHARD, (0..8).map(|i| dump(i, 0)).collect()).unwrap_err();
        assert!(error.to_string().contains("Index append barrier failure"));
        assert_eq!(store.latest_noted_bucket_record(SHARD, 0), None);
        {
            let stream = store.stream(SHARD);
            let inner = stream.lock().unwrap();
            assert!(!inner.flushing);
            assert_eq!(inner.failed_append.is_some(), failed_rollback);
            assert_eq!(inner.check_append_fence().is_err(), failed_rollback);
        }
        assert_eq!(ordinary(&store, SHARD + 1, true), 1);
        assert_eq!(ordinary(&store, SHARD, true), 9);
        assert!(records(&store).is_empty());
        drop(store);
        let reopened = LocalIndexLogStore::new(dir.path());
        assert!(records(&reopened).is_empty());
        assert_eq!(reopened.read_delta_records(SHARD, 0).unwrap()[0].sequence, 9);
    }
}

#[test]
fn conditional_bucket_append_still_compares_the_completed_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    assert_eq!(store.append_bucket_dump_if_latest(SHARD, dump(0, 0), None).unwrap(), Some(1));
    let _group = group_write_in_test(true);
    assert_eq!(ordinary(&store, SHARD, false), 2);
    assert_eq!(store.append_bucket_dump_if_latest(SHARD, dump(0, 0), Some(1)).unwrap(), Some(3));
    let before = store.aggregate_stats().writes;
    assert_eq!(store.append_bucket_dump_if_latest(SHARD, dump(0, 0), Some(1)).unwrap(), None);
    assert_eq!(store.aggregate_stats().writes, before);
    assert_eq!(store.latest_noted_bucket_record(SHARD, 0), Some(3));
    assert_eq!(records(&store).iter().map(|row| row.sequence).collect::<Vec<_>>(), [1, 3]);
}

#[test]
fn bucket_sequence_exhaustion_refuses_before_reservation_or_write() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalIndexLogStore::new(dir.path());
    store.stream(SHARD).lock().unwrap().last_sequence_by_shard.insert(SHARD, u64::MAX - 1);
    let error = store.append_bucket_dumps(SHARD, vec![dump(0, 0), dump(1, 0)]).unwrap_err();
    assert!(error.to_string().contains("sequence range exhausted"));
    let stream = store.stream(SHARD);
    let inner = stream.lock().unwrap();
    assert!(!inner.flushing);
    assert_eq!(inner.last_sequence_by_shard[&SHARD], u64::MAX - 1);
    assert_eq!(store.aggregate_stats().writes, 0);
}

#[test]
fn bucket_dump_barrier_survives_process_kill() {
    const CHILD_ROOT: &str = "INDEX_BUCKET_BATCH_CHILD_ROOT";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let _roll = rolling(0);
        let store = LocalIndexLogStore::new(PathBuf::from(root));
        let sequences = store.append_bucket_dumps(SHARD, (0..600).map(|i| dump(i, 2000)).collect()).unwrap();
        assert_eq!(sequences.last(), Some(&600));
        println!("BUCKET_BATCH_COMMITTED");
        std::io::stdout().flush().unwrap();
        loop { std::thread::park(); }
    }
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) { let _ = self.0.kill(); let _ = self.0.wait(); }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Child(std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "index_log::index_log_bucket_batch_tests::bucket_dump_barrier_survives_process_kill",
            "--nocapture", "--test-threads=1"])
        .env(CHILD_ROOT, dir.path()).stdout(std::process::Stdio::piped()).spawn().unwrap());
    let output = child.0.stdout.take().unwrap();
    let (sent, received) = mpsc::channel();
    let observer = std::thread::spawn(move || {
        let mut total = 0;
        for line in std::io::BufReader::new(output).lines() {
            let line = line.unwrap();
            total += line.len();
            assert!(total < 65536);
            if line.contains("BUCKET_BATCH_COMMITTED") { let _ = sent.send(()); return; }
        }
    });
    let committed = received.recv_timeout(Duration::from_secs(15));
    child.0.kill().unwrap();
    assert!(!child.0.wait().unwrap().success());
    observer.join().unwrap();
    committed.expect("the child must acknowledge the real final barrier before being killed");
    assert_records(&LocalIndexLogStore::new(dir.path()), 600, 1);
}
