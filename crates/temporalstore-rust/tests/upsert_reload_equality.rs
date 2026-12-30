// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Scale reload-equality for upsert index-log delta records. `TS_INDEXLOG_UPSERT_DELTAS`
//! names the feature and no longer gates it -- nothing reads that variable.
//!
//! A ~45K-record production store built through batch-committing ingest reconstructed
//! EMPTY on reload while the small-store proofs passed, so this drives the same shape at
//! a scale the unit tests never reach: thousands of hash batches (every batch emits one
//! upsert delta record), a durably-logged config (config-log present), threshold dumps
//! mid-stream, SIGKILL-grade restarts between generations, and reload-equality asserted
//! over the full served view -- under base-only recovery plus WAL replay. Every phase runs in
//! its own subprocess so no env ever leaks into the rest of the suite.

use std::path::Path;
use std::process::Command;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_upsert_reload_harness")
}

const GEN1_BATCHES: u64 = 2600;
const GEN2_BATCHES: u64 = 400;

fn run(mode: &str, root: &Path, batches: u64, extend: Option<u64>) -> (bool, String) {
    let mut cmd = Command::new(bin());
    cmd.args([
        "--mode",
        mode,
        "--root",
        root.to_str().unwrap(),
        "--batches",
        &batches.to_string(),
    ]);
    if let Some(extend) = extend {
        cmd.args(["--extend", &extend.to_string()]);
    }
    let out = cmd.output().expect("harness should run");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr);
    (
        out.status.success(),
        format!("stdout={stdout} stderr={stderr}"),
    )
}

#[test]
fn upsert_delta_store_reloads_to_the_view_it_acked() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    std::fs::create_dir_all(&root).unwrap();

    // Generation 1: thousands of upsert batches, threshold dumps, then abort.
    let (ok, log) = run("build", &root, GEN1_BATCHES, None);
    assert!(!ok, "build must end in the simulated crash, not exit cleanly: {log}");
    assert!(
        log.contains("\"ok\":true"),
        "generation-1 pre-crash view must verify before the crash counts: {log}"
    );

    // Generation 2: reload (verifies gen 1 inside), extend, abort. This is where the
    // production stores lived: upsert records interleaved across restart generations.
    let (ok, log) = run("extend", &root, GEN1_BATCHES, Some(GEN2_BATCHES));
    assert!(!ok, "extend must end in the simulated crash: {log}");
    assert!(
        log.contains("\"ok\":true"),
        "reload equality failed inside the extend generation: {log}"
    );

    // Default recovery: base-only checkpoint + WAL tail replay.
    let (ok, log) = run("verify", &root, GEN1_BATCHES + GEN2_BATCHES, None);
    assert!(
        ok,
        "default (base + WAL replay) recovery lost acked writes: {log}"
    );
}
