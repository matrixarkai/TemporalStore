// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use std::io::Write;
use std::process::{Command, Stdio};

#[test]
fn local_protocol_rejects_unknown_tenants_and_replays_receipts() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_temporal-service-local"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let config = json!({"service":"inventory", "initial":2, "tenants":["acme"]});
    writeln!(input, "{config}").unwrap();
    for (tenant, id) in [("other", "a"), ("acme", "a"), ("acme", "a"), ("acme", "b")] {
        let req = json!({
            "path":"/reserve", "key":"x", "request_id":id, "tenant":tenant,
            "ops":[{"reserve":1}], "event":"updated"
        });
        writeln!(input, "{req}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let replies: Vec<Value> = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(replies.len(), 5);
    assert_eq!(replies[0]["ready"], true);
    assert_eq!(replies[1]["error"], "unknown tenant");
    assert_eq!(replies[2]["receipt"]["value"], 1);
    assert_eq!(replies[3]["duplicate"], true);
    assert_eq!(replies[4]["receipt"]["value"], 0);
}
