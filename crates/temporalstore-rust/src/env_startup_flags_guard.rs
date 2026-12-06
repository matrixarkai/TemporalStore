// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A FLAG READ ONCE PER PROCESS IS NEVER SET LATER.
//!
//! `env_flag::startup_value` keeps the first value it reads, in release builds. That is correct only
//! while no production code changes the variable afterwards: a later `set_var` would be ignored.
//! This scans every non-test source file for a `set_var` of any flag read that way and fails if one
//! appears, so a new runtime toggle cannot silently stop working.

const CACHED: &[&str] = &[
    "TS_WAL_LEGACY_RECOVERY",
    "TS_WAL_GROUP_WRITE",
    "TS_WAL_GROUP_FLUSH_BYTES",
    "TS_WAL_SEGMENT_BYTES",
    "TS_SLOW_REQUEST_THRESHOLD_US",
    "TS_LOG_SAMPLE_COUNT",
    "TS_SERVER_HEARTBEAT_TIMEOUT_MS",
];

fn sources(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            sources(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if !name.ends_with("_tests.rs") && name != "tests.rs" && name != "env_startup_flags_guard.rs" {
                out.push(path);
            }
        }
    }
}

#[test]
fn no_production_code_sets_a_flag_read_once_per_process() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    sources(&root, &mut files);
    assert!(files.len() > 50, "found only {} source files, so this scans nothing", files.len());
    let mut found = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file).unwrap();
        // THE WHOLE FILE: cutting at the first test module left most files unread, since many
        // declare theirs near the top, and a production set_var below one went unseen.
        let code = &text;
        for flag in CACHED {
            for pattern in [format!("set_var(\"{flag}\""), format!("set_var( \"{flag}\"")] {
                if code.contains(&pattern) {
                    found.push(format!("{}: {flag}", file.display()));
                }
            }
        }
    }
    assert!(found.is_empty(), "production code sets a flag read once per process: {found:?}");
}
