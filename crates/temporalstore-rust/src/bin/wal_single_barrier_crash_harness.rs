// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WAL-replay recovery harness. Exercises the single write-path durability barrier (the DEFAULT:
//! only the WAL takes a synchronous fdatasync per write; the data-block fdatasync and the
//! served-index delta fdatasync are both deferred, and recovery is base-only) and proves the WAL
//! alone is self-sufficient: the WAL record embeds the full command payload, so startup replay
//! from the last durable watermark rebuilds the served index and the block state.
//!
//! A plain SIGKILL / process::abort preserves the OS page cache, so un-fsync'd bytes survive it
//! and would not exercise recovery. To faithfully model real power loss this harness also drops
//! state (up to and including the blocks, beyond what the relaxed mode actually defers), then
//! asserts that every acked write is reconstructed by WAL replay.
//!
//! Modes:
//!   populate   --root R --keys N [--flush-at F]
//!                write keys 0..N (each ack'd); at write F force a durable dump
//!                (flush_shard_index) and record the durable block-slab lengths; then abort.
//!   powerloss  --root R --scope <wipe-nondurable|truncate-tail|torn-tail>
//!                simulate loss of the never-fsync'd state.
//!   recover    --root R --keys N
//!                load the shard (forces WAL replay) and assert every acked key is present
//!                with the exact value; print a JSON report.

use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;
use temporalstore_rust::{
    LoadShardRequest,
    Command, CommandResponse, Config, ExecuteRequest, FeaturePoint, SetConfigRequest,
    TemporalEngine,
};

fn key_of(i: u64) -> String {
    format!("sbk-{i:010}")
}
fn value_of(i: u64) -> Vec<u8> {
    // Non-trivial, sequence-dependent payload so a stale/duplicate block cannot pass.
    format!("sbv-{i:010}-{}", "x".repeat(48)).into_bytes()
}

fn open_engine(root: &Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        256,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    )
}

fn write_key(engine: &TemporalEngine, i: u64) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet {
            key: key_of(i),
            value: value_of(i),
        },
    });
    assert!(response.status.ok, "ack failed for {i}: {}", response.status.message);
}

fn read_key(engine: &TemporalEngine, i: u64) -> Option<Vec<u8>> {
    match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: key_of(i) },
        })
        .response
    {
        CommandResponse::Bytes { value: Some(bytes) } => Some(bytes),
        _ => None,
    }
}

fn durable_lengths_path(root: &Path) -> PathBuf {
    root.join("durable_lengths.txt")
}

fn slab_paths(blocks: &Path) -> Vec<PathBuf> {
    let mut slabs = Vec::new();
    let mut directories = vec![blocks.to_path_buf()];
    while let Some(dir) = directories.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if dir == blocks && error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("list slabs in {}: {error}", dir.display()),
        };
        for entry in entries {
            let entry = entry.expect("read slab directory entry");
            let file_type = entry.file_type().expect("read slab directory entry type");
            if file_type.is_dir()
                && dir == blocks
                && entry.file_name().to_string_lossy().starts_with("shard-")
            {
                directories.push(entry.path());
            } else if file_type.is_file()
                && entry.path().extension().is_some_and(|ext| ext == "seg")
            {
                slabs.push(entry.path());
            }
        }
    }
    slabs.sort_unstable();
    slabs
}

fn record_durable_slab_lengths(root: &Path) {
    let blocks = root.join("blocks");
    let mut lines = String::new();
    for path in slab_paths(&blocks) {
        let relative = path.strip_prefix(&blocks).expect("slab under block root");
        let length = fs::metadata(&path).expect("read durable slab length").len();
        lines.push_str(&format!("{}\t{length}\n", relative.display()));
    }
    fs::write(durable_lengths_path(root), lines).expect("record durable lengths");
}

fn populate(root: PathBuf, keys: u64, flush_at: Option<u64>) -> ! {
    let engine = open_engine(&root);
    engine.load_shard(1);
    for i in 0..keys {
        write_key(&engine, i);
        if Some(i) == flush_at {
            // Background threshold dump: fsync blocks + persist the anchored base index, then
            // record the durable frontier (post-dump slab lengths) for the power-loss step.
            engine.flush_shard_index(1);
            record_durable_slab_lengths(&root);
        }
    }
    if flush_at.is_none() {
        // No dump happened: nothing but the WAL is durable. Record empty frontier.
        fs::write(durable_lengths_path(&root), "").expect("record durable lengths");
    }
    // Abrupt process loss AFTER the acks (block/index fsyncs were deferred).
    std::process::abort();
}

fn powerloss(root: PathBuf, scope: &str) {
    match scope {
        // No dump occurred: the ONLY durable state is the fsync'd WAL. Drop everything else,
        // exactly as a power cut would drop the never-fsync'd blocks + served index.
        "wipe-nondurable" => {
            // THE CUT HAS TO CUT SOMETHING. "Every acked key recovered" is also what this harness
            // reports when the directory it wiped was already empty -- the writes would simply
            // never have reached a block -- and the two are indistinguishable in the recovery
            // line. So count the slabs FIRST and refuse to call it a power cut otherwise.
            let slabs = slab_paths(&root.join("blocks")).len();
            assert!(
                slabs > 0,
                "wipe-nondurable found NO block slabs to lose, so whatever recovery reports next is not a statement about surviving a power cut"
            );
            let _ = fs::remove_dir_all(root.join("blocks"));
            let _ = fs::remove_dir_all(root.join("indexes").join("indexlogs"));
            // Drop any base index snapshot (only the WAL survives a power cut here).
            if let Ok(entries) = fs::read_dir(root.join("indexes")) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.starts_with("shard-") && name.ends_with(".index.json") {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }
            assert!(
                root.join("indexes").join("wals").exists(),
                "WAL must survive a power cut -- it is the single durable barrier"
            );
        }
        // A dump made blocks durable up to the recorded frontier; the post-dump tail blocks were
        // appended but never fsync'd. Truncate each slab back to its recorded durable length,
        // modelling loss of exactly the un-synced tail. The (durable) base index + WAL remain.
        "truncate-tail" => {
            let lengths = fs::read_to_string(durable_lengths_path(&root)).unwrap_or_default();
            let mut durable: std::collections::HashMap<String, u64> = Default::default();
            for line in lengths.lines() {
                if let Some((name, len)) = line.split_once('\t') {
                    durable.insert(name.to_string(), len.parse().unwrap_or(0));
                }
            }
            let blocks = root.join("blocks");
            for path in slab_paths(&blocks) {
                let relative = path.strip_prefix(&blocks).expect("slab under block root");
                let keep = durable
                    .get(relative.to_str().expect("UTF-8 slab path"))
                    .copied()
                    .unwrap_or(0);
                let cur = fs::metadata(&path).expect("read current slab length").len();
                if cur > keep {
                    let f = fs::OpenOptions::new().write(true).open(&path).unwrap();
                    f.set_len(keep).expect("truncate un-synced slab tail");
                }
            }
        }
        // Realistic power loss for the index-log-defer-sync (3->2) mode: the ONLY relaxation is
        // the deferred delta-log fdatasync, so the loss it can cause is an un-synced delta tail.
        // Drop the entire delta index-log (worst case) while the durable blocks + WAL + base index
        // remain. Recovery must fold the (durable) base + replay the WAL tail to restore every
        // acked write; the durable blocks are never referenced through a lost delta.
        "drop-indexlog" => {
            let _ = fs::remove_dir_all(root.join("indexes").join("indexlogs"));
        }
        // A block write was torn by the crash: lop a few bytes off the newest slab (partial
        // record). Reconcile-on-open must drop the torn record and replay must rebuild it.
        "torn-tail" => {
            let mut newest: Option<(PathBuf, std::time::SystemTime)> = None;
            for path in slab_paths(&root.join("blocks")) {
                let modified = fs::metadata(&path)
                    .and_then(|metadata| metadata.modified())
                    .expect("read slab modification time");
                if newest.as_ref().is_none_or(|(_, time)| modified > *time) {
                    newest = Some((path, modified));
                }
            }
            if let Some((path, _)) = newest {
                let len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
                if len > 7 {
                    let f = fs::OpenOptions::new().write(true).open(&path).unwrap();
                    f.set_len(len - 7).expect("tear newest slab tail");
                }
            }
        }
        other => panic!("unknown powerloss scope {other}"),
    }
}

#[derive(Serialize)]
struct RecoverReport {
    keys: u64,
    recovered: u64,
    missing: Vec<u64>,
    mismatched: Vec<u64>,
    ok: bool,
}

fn recover(root: PathBuf, keys: u64) {
    let engine = open_engine(&root);
    // Load through the checked entry point and SAY what it answered.
    //
    // `load_shard` discards the status. Replay refuses a load it cannot honour -- a recorded
    // outcome that will not install returns an error rather than serving a shard missing it --
    // and discarding that turns a refusal into a shard that reads as empty. Every key then
    // reports missing, which is the report a log that never held them would produce too, so the
    // one number this harness exists to produce could not tell "lost" from "refused".
    let load = engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    if !load.status.ok {
        eprintln!(
            "load refused: code={} message={}",
            load.status.code, load.status.message
        );
    }
    // What replay actually did, so "recovered 0" can be told apart from "replayed nothing".
    let stats = engine.write_ahead_log_store().stats(1);
    let recovery = engine.storage_recovery_report(1);
    eprintln!(
        "log: last_sequence={} | recovery: {recovery:?}",
        stats.last_sequence,
    );
    // AND SO "recovered N" can be told apart from "never read the log". A shard that came back
    // from a surviving base index with no record replayed reports the same N as one rebuilt from
    // the log, and only one of those is the thing this harness exists to prove.
    assert!(
        recovery.wal_records > 0,
        "recovery read {} log records, so nothing below is evidence that the log rebuilt anything",
        recovery.wal_records
    );
    let mut missing = Vec::new();
    let mut mismatched = Vec::new();
    let mut recovered = 0u64;
    for i in 0..keys {
        match read_key(&engine, i) {
            Some(v) if v == value_of(i) => recovered += 1,
            Some(_) => mismatched.push(i),
            None => missing.push(i),
        }
    }
    let report = RecoverReport {
        keys,
        recovered,
        ok: missing.is_empty() && mismatched.is_empty(),
        missing,
        mismatched,
    };
    println!("{}", serde_json::to_string(&report).expect("serialize report"));
    if !report.ok {
        std::process::exit(2);
    }
}

/// DECISIVE single-barrier case: evict (feature_max_size trim) BEFORE any dump, then crash.
/// One FeatureAppend of 5 points with feature_max_size=3 keeps the newest 3 in the series but
/// leaves all 5 physically in the block. The trim decision is config-driven; the config is made
/// durable + WAL-ordered by the single-barrier config-log. After the crash only the fsync'd WAL
/// and config-log survive (no dump), so recovery must re-derive the trim and NOT resurrect the
/// two evicted points.
fn populate_feature(root: PathBuf) -> ! {
    let engine = open_engine(&root);
    engine.load_shard(1);
    let applied = engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            feature_max_size: 3,
            ..Config::default()
        },
    });
    assert!(applied.ok, "set_config failed: {applied:?}");
    let points: Vec<FeaturePoint> = (1..=5u64)
        .map(|i| FeaturePoint {
            timestamp_ms: i * 10,
            value: vec![i as u8],
        })
        .collect();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppend {
            key: "f".to_string(),
            points,
        },
    });
    assert!(response.status.ok, "feature append ack failed");
    // No dump: only the fsync'd WAL + config-log are durable.
    fs::write(durable_lengths_path(&root), "").expect("record durable lengths");
    std::process::abort();
}

fn recover_feature(root: PathBuf) {
    let engine = open_engine(&root);
    // Say what the load answered, for the same reason `recover` does: a refused load and an empty
    // series produce the same report otherwise.
    let load = engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    if !load.status.ok {
        eprintln!(
            "load refused: code={} message={}",
            load.status.code, load.status.message
        );
    }
    let stats = engine.write_ahead_log_store().stats(1);
    eprintln!(
        "log: last_sequence={} | recovery: {:?}",
        stats.last_sequence,
        engine.storage_recovery_report(1)
    );
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureQuery {
            key: "f".to_string(),
            start_ms: 0,
            end_ms: u64::MAX,
            count: Some(100),
        },
    });
    if !response.status.ok {
        eprintln!(
            "feature query refused: code={} message={}",
            response.status.code, response.status.message,
        );
        std::process::exit(3);
    }
    let CommandResponse::FeaturePoints { points } = response.response else {
        eprintln!("unexpected feature query response: {:?}", response.response);
        std::process::exit(3);
    };
    let got: Vec<u64> = points.iter().map(|point| point.timestamp_ms).collect();
    let expected = [30, 40, 50];
    let expected_values = [3, 4, 5];
    let values_ok = points.len() == expected_values.len()
        && points.iter().zip(expected_values).all(|(point, value)| point.value == [value]);
    let ok = got == expected && values_ok;
    println!(
        "{{\"feature_timestamps\":{got:?},\"expected\":{expected:?},\"values_ok\":{values_ok},\"ok\":{ok}}}"
    );
    if !ok {
        std::process::exit(2);
    }
}

/// Exactly-once proof for a NON-idempotent command under base-only recovery. Increment one hash
/// counter `keys` times (each a WAL command), dump halfway, then crash. Base-only replay applies
/// each post-dump record EXACTLY ONCE (no delta fold that would re-apply the tail on top of the
/// base), so the recovered counter must equal `keys`, never 2x.
fn populate_counter(root: PathBuf, keys: u64, flush_at: Option<u64>) -> ! {
    let engine = open_engine(&root);
    engine.load_shard(1);
    for i in 0..keys {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::HashIncrBy {
                key: "counter".to_string(),
                field: "n".to_string(),
                increment: 1,
            },
        });
        assert!(response.status.ok, "incr ack failed at {i}");
        if Some(i) == flush_at {
            engine.flush_shard_index(1);
            record_durable_slab_lengths(&root);
        }
    }
    if flush_at.is_none() {
        fs::write(durable_lengths_path(&root), "").expect("record durable lengths");
    }
    std::process::abort();
}

fn recover_counter(root: PathBuf, expected: i64) {
    let engine = open_engine(&root);
    engine.load_shard(1); // forces WAL replay from the durable watermark
    let got: i64 = match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::HashGet {
                key: "counter".to_string(),
                field: "n".to_string(),
            },
        })
        .response
    {
        CommandResponse::Bytes { value: Some(bytes) } => {
            String::from_utf8_lossy(&bytes).trim().parse::<i64>().unwrap_or(-1)
        }
        other => {
            eprintln!("unexpected counter response: {other:?}");
            std::process::exit(3);
        }
    };
    let ok = got == expected;
    println!("{{\"counter\":{got},\"expected\":{expected},\"ok\":{ok}}}");
    if !ok {
        std::process::exit(2);
    }
}

fn main() {
    let mut root = None;
    let mut mode = None;
    let mut keys = 0u64;
    let mut flush_at: Option<u64> = None;
    let mut scope = String::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--root" => root = args.next().map(PathBuf::from),
            "--mode" => mode = args.next(),
            "--keys" => keys = args.next().and_then(|s| s.parse().ok()).unwrap_or(0),
            "--flush-at" => flush_at = args.next().and_then(|s| s.parse().ok()),
            "--scope" => scope = args.next().unwrap_or_default(),
            other => panic!("unknown argument {other}"),
        }
    }
    let root = root.expect("--root required");
    fs::create_dir_all(&root).expect("create root");
    match mode.as_deref() {
        Some("populate") => populate(root, keys, flush_at),
        Some("powerloss") => powerloss(root, &scope),
        Some("recover") => recover(root, keys),
        Some("populate-feature") => populate_feature(root),
        Some("recover-feature") => recover_feature(root),
        Some("populate-counter") => populate_counter(root, keys, flush_at),
        Some("recover-counter") => recover_counter(root, keys as i64),
        other => panic!(
            "--mode must be populate|powerloss|recover|populate-feature|recover-feature|populate-counter|recover-counter, got {other:?}"
        ),
    }
}
