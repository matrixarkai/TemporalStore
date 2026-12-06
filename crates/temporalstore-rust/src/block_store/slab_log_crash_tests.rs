// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CHILD: &str = "block_store::slab_log_crash_tests::slab_log_crash_child";
const KEYS: usize = 16;

fn options() -> BlockStoreOptions {
    BlockStoreOptions {
        slab_log: true,
        compression_enabled: false,
        ..BlockStoreOptions::default()
    }
}

fn value(i: usize) -> Vec<u8> {
    vec![i as u8 + 1; 1024]
}

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "subprocess entrypoint for the process-kill controls"]
fn slab_log_crash_child() {
    let root = std::env::var_os("TS_TEST_SLAB_KILL_ROOT").expect("a parent supplies the test root");
    let root = std::path::PathBuf::from(root);
    let sync_tail = std::env::var("TS_TEST_SLAB_KILL_SYNC").unwrap() == "1";
    let store = BlockStore::with_options(&root, options());
    let mut addresses = Vec::new();
    for i in 0..KEYS {
        addresses.push(store.append(&value(i)).unwrap());
    }
    store.sync_durable().unwrap();
    let tail = store.append(b"pending tail").unwrap();
    assert_eq!(store.read(&tail).unwrap(), b"pending tail");
    if sync_tail {
        store.sync_durable().unwrap();
    }
    // A second read-only log sees only the storage prefix, not this writer's buffer.
    let logs = crate::durable_log::DurableLogs::open(&format!(
        "file://{}",
        root.join("slab-logs").display()
    ))
    .unwrap();
    let disk = logs
        .open_log(
            &crate::durable_log::LogFence::default(),
            &crate::durable_log::ShardLogNames::new(0).slab(tail.block_slab_id()),
            crate::durable_log::LogOptions {
                read_only: true,
                flush_interval: None,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        disk.read_record(tail.offset()).is_ok(),
        sync_tail,
        "the kill must be at the requested storage barrier, not after an accidental flush"
    );
    addresses.push(tail);
    std::fs::write(
        root.join("kill-ready.tmp"),
        serde_json::to_vec(&addresses).unwrap(),
    )
    .unwrap();
    std::fs::rename(root.join("kill-ready.tmp"), root.join("kill-ready.json")).unwrap();
    loop {
        std::thread::sleep(Duration::from_secs(1));
        std::hint::black_box(&store);
    }
}

fn kill_and_reopen(sync_tail: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    std::fs::create_dir(&root).unwrap();
    let log_path = dir.path().join("child.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                CHILD,
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("TS_TEST_SLAB_KILL_ROOT", &root)
            .env("TS_TEST_SLAB_KILL_SYNC", if sync_tail { "1" } else { "0" })
            .env("TS_WAL_LEGACY_RECOVERY", "0")
            .env("MATRIXARK_BULK_INGEST", "0")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let ready = root.join("kill-ready.json");
    loop {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "child exited before kill: {}",
            std::fs::read_to_string(&log_path).unwrap_or_default()
        );
        if ready.exists() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "child did not reach the barrier: {}",
            std::fs::read_to_string(&log_path).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    child.0.kill().unwrap();
    let status = child.0.wait().unwrap();
    assert_eq!(
        status.signal(),
        Some(9),
        "the writer was killed, not gracefully dropped"
    );
    let addresses: Vec<ElementEntry> =
        serde_json::from_slice(&std::fs::read(ready).unwrap()).unwrap();
    assert_eq!(addresses.len(), KEYS + 1);
    let store = BlockStore::with_options(&root, options());
    for (i, address) in addresses[..KEYS].iter().enumerate() {
        assert_eq!(
            store.read(address).unwrap(),
            value(i),
            "durable key {i} after SIGKILL"
        );
    }
    let recovered = store.read(addresses.last().unwrap());
    if sync_tail {
        assert_eq!(
            recovered.unwrap(),
            b"pending tail",
            "the completed barrier survives SIGKILL"
        );
    } else {
        assert!(
            recovered.is_err(),
            "the controlled unflushed tail was never stored"
        );
    }
    let after = store.append(b"after the kill").unwrap();
    store.sync_durable().unwrap();
    drop(store);
    let store = BlockStore::with_options(&root, options());
    assert_eq!(store.read(&after).unwrap(), b"after the kill");
    for (i, address) in addresses[..KEYS].iter().enumerate() {
        assert_eq!(
            store.read(address).unwrap(),
            value(i),
            "durable key {i} after continuation"
        );
    }
    assert!(
        slab_ids_at(&root).unwrap().is_empty(),
        "no file-shaped slab fallback"
    );
}

#[test]
fn a_killed_slab_writer_keeps_its_durable_prefix_without_flushing_its_buffer_on_drop() {
    kill_and_reopen(false);
}

#[test]
fn a_killed_slab_writer_keeps_every_record_after_the_completed_sync() {
    kill_and_reopen(true);
}

#[test]
fn a_slab_store_reopens_every_address_after_an_incomplete_log_record() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let addresses: Vec<ElementEntry> = {
        let store = BlockStore::with_options(&root, options());
        let addresses = (0..KEYS)
            .map(|i| store.append(&value(i)).unwrap())
            .collect();
        store.sync_durable().unwrap();
        addresses
    };
    let logs = crate::durable_log::DurableLogs::open(&format!(
        "file://{}",
        root.join("slab-logs").display()
    ))
    .unwrap();
    let name = crate::durable_log::ShardLogNames::new(0).slab(addresses[0].block_slab_id());
    let mut segments = logs.storage().list(&name).unwrap();
    segments.retain(|name| name.starts_with("segment-") && name.ends_with(".log"));
    segments.sort();
    assert!(
        !segments.is_empty(),
        "the tear must hit an actual installed log segment"
    );
    logs.storage()
        .append(
            &format!("{name}{}", segments.last().unwrap()),
            &[0x90, 0x4e, 1, 2, 3, 4, 9, 9],
        )
        .unwrap();
    let store = BlockStore::with_options(&root, options());
    for (i, address) in addresses.iter().enumerate() {
        assert_eq!(
            store.read(address).unwrap(),
            value(i),
            "key {i} before continuation"
        );
    }
    let next = store.append(b"after torn tail").unwrap();
    store.sync_durable().unwrap();
    drop(store);
    let store = BlockStore::with_options(&root, options());
    for (i, address) in addresses.iter().enumerate() {
        assert_eq!(
            store.read(address).unwrap(),
            value(i),
            "key {i} after continuation"
        );
    }
    assert_eq!(store.read(&next).unwrap(), b"after torn tail");
    assert!(slab_ids_at(&root).unwrap().is_empty());
}
