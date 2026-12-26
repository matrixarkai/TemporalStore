// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

/// Runs one runtime process over `dir`, feeds it the lines and returns its replies.
fn session(dir: &Path, requests: &[Value]) -> Vec<Value> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_temporal-service-local"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    writeln!(input, "{}", json!({ "data_dir": dir })).unwrap();
    for request in requests {
        writeln!(input, "{request}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn reserve(id: &str, fingerprint: &str) -> Value {
    json!({
        "cmd": "apply", "service": "inventory", "tenant": "acme", "key": "x", "route": "/reserve",
        "request_id": id, "fingerprint": fingerprint,
        "now_ms": 1_000, "initial": 2, "dedup_max": 10, "dedup_ttl_ms": 60_000,
        "event": "reserved", "ops": [{ "op": "reserve", "amount": 1 }]
    })
}

#[test]
fn receipts_replay_after_the_process_restarts() {
    let dir = std::env::temp_dir().join(format!("tsstudio-session-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let first = session(&dir, &[reserve("a", "f1")]);
    assert_eq!(first[0]["ready"], true);
    assert_eq!(first[1]["receipt"]["value"], 1);
    assert_eq!(first[1]["duplicate"], false);

    let second = session(&dir, &[reserve("a", "f1"), reserve("a", "f2"), reserve("b", "f1")]);
    assert_eq!(second[1]["duplicate"], true);
    assert_eq!(second[1]["receipt"]["value"], 1);
    assert_eq!(second[2]["code"], "fingerprint_mismatch");
    assert_eq!(second[3]["receipt"]["value"], 0);

    std::fs::remove_dir_all(&dir).unwrap();
}
