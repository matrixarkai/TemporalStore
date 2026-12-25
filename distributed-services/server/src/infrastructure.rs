// SPDX-License-Identifier: Apache-2.0
//! Infrastructure blocks: the engine modules a graph is deployed on. Studio does not start
//! them; it checks how they are wired and writes the files that do.
use crate::util::Fail;
use serde_json::{json, Value};

const CATALOG: &str = include_str!("blocks.json");
const MAX_NODES: usize = 32;
const RAFT_MEMBERS: usize = 3;

pub fn catalog() -> Vec<Value> {
    serde_json::from_str(CATALOG).expect("blocks.json is valid")
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn list(value: &Value) -> impl Iterator<Item = &str> {
    value.as_array().into_iter().flatten().filter_map(Value::as_str)
}

fn manifest<'a>(catalog: &'a [Value], node: &Value) -> Option<&'a Value> {
    catalog.iter().find(|m| m["block"] == node["block"])
}

/// Check names and wiring, and return the nodes in name order with only their known fields.
pub fn normalize(nodes: &Value) -> Result<Vec<Value>, Fail> {
    let nodes = nodes.as_array().ok_or_else(|| Fail::invalid("infrastructure must be a list"))?;
    if nodes.len() > MAX_NODES {
        return Err(Fail::invalid(format!("at most {MAX_NODES} infrastructure blocks")));
    }
    let catalog = catalog();
    let mut clean: Vec<Value> = Vec::new();
    for node in nodes {
        let name = text(&node["name"]);
        // Names go into shell scripts, file paths and dashboards, so the alphabet is small.
        let plain = name.len() <= 32
            && name.starts_with(|c: char| c.is_ascii_lowercase())
            && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
        if !plain {
            return Err(Fail::invalid("a block name is up to 32 lower-case letters, digits and dashes"));
        }
        if manifest(&catalog, node).is_none() {
            return Err(Fail::invalid(format!("{name}: unknown block {}", text(&node["block"]))));
        }
        if clean.iter().any(|other| other["name"] == name) {
            return Err(Fail::invalid(format!("{name} is listed twice")));
        }
        let mut uses: Vec<&str> = list(&node["uses"]).collect();
        uses.sort_unstable();
        uses.dedup();
        clean.push(json!({"name": name, "block": node["block"], "uses": uses}));
    }
    clean.sort_by(|a, b| text(&a["name"]).cmp(text(&b["name"])));
    for node in &clean {
        let own = manifest(&catalog, node).expect("checked above");
        let mut provided: Vec<&str> = Vec::new();
        for used in list(&node["uses"]) {
            let found = clean.iter().find(|n| n["name"] == used);
            let gives = found.and_then(|n| manifest(&catalog, n)).map(|m| text(&m["provides"]));
            let gives = gives.ok_or_else(|| Fail::invalid(format!("{}: there is no block {used}", text(&node["name"]))))?;
            if !list(&own["requires"]).chain(list(&own["accepts"])).any(|wanted| wanted == gives) {
                return Err(Fail::invalid(format!("{}: cannot use {used}", text(&node["name"]))));
            }
            provided.push(gives);
        }
        if let Some(missing) = list(&own["requires"]).find(|wanted| !provided.contains(wanted)) {
            return Err(Fail::invalid(format!("{} needs {missing}: wire it to a block that provides it",
                                             text(&node["name"]))));
        }
    }
    for raft in clean.iter().filter(|n| n["block"] == "matrixraft") {
        let members = clean.iter().filter(|n| list(&n["uses"]).any(|u| u == text(&raft["name"]))).count();
        if members < RAFT_MEMBERS {
            return Err(Fail::invalid(format!("{} needs at least {RAFT_MEMBERS} data nodes using it",
                                             text(&raft["name"]))));
        }
    }
    Ok(clean)
}

/// The changes from one set of nodes to another, as plan entries.
pub fn differences(before: &[Value], after: &[Value], breaking: &str) -> Vec<Value> {
    let catalog = catalog();
    let mut changes = Vec::new();
    for old in before.iter().filter(|old| !after.iter().any(|new| new["name"] == old["name"])) {
        changes.push(json!({"level": breaking, "text": format!("{} is removed from the graph", text(&old["name"]))}));
    }
    for new in after {
        let name = text(&new["name"]);
        match before.iter().find(|old| old["name"] == new["name"]) {
            Some(old) if old == new => continue,
            Some(old) if old["block"] != new["block"] => {
                changes.push(json!({"level": breaking, "text": format!("{name} becomes a different block")}));
            }
            Some(_) => changes.push(json!({"level": "behavior_change", "text": format!("{name}: wiring changes")})),
            None => changes.push(json!({"level": "compatible", "text": format!("{name}: new block")})),
        }
        if let Some(found) = manifest(&catalog, new).filter(|m| m["runnable"] == false) {
            let text = format!("{name} is planned only. {}", text(&found["note"]));
            changes.push(json!({"level": "compatible", "text": text}));
        }
    }
    changes
}

struct Process {
    name: String,
    block: String,
    binary: String,
    port: u64,
    grpc_port: u64,
}

/// Process blocks in the order they must start, with a port for each instance.
fn processes(nodes: &[Value], catalog: &[Value]) -> Vec<Process> {
    let mut found = Vec::new();
    for block in ["metaserver", "datanode", "proxy"] {
        let manifest = catalog.iter().find(|m| m["block"] == block).expect("in the catalog");
        for (index, node) in nodes.iter().filter(|n| n["block"] == block).enumerate() {
            let port = manifest["port"].as_u64().unwrap_or(0) + 100 * index as u64;
            found.push(Process {
                name: text(&node["name"]).to_string(),
                block: block.to_string(),
                binary: text(&manifest["binary"]).to_string(),
                port,
                // Far above every HTTP port, so no number of instances makes the two meet.
                grpc_port: port + 10_000,
            });
        }
    }
    found
}

fn script(nodes: &[Value], processes: &[Process]) -> String {
    let mut out = String::from(
        "#!/usr/bin/env bash\n\
         # Written by TemporalStore Studio from the applied graph. For one trusted machine:\n\
         # these services have no tenant isolation. Set TS_BIN to the built engine binaries.\n\
         set -euo pipefail\n\
         TS_BIN=\"${TS_BIN:-target/release}\"\n\
         RUN=\"${RUN:-./studio-run}\"\n\
         mkdir -p \"$RUN\"\n\
         RAFT_TOKEN=\"$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \\n')\"\n\
         \n\
         start() {  # name port binary VAR=value...\n\
         \x20 local name=$1 port=$2 binary=$3; shift 3\n\
         \x20 env \"$@\" \"$TS_BIN/$binary\" >\"$RUN/$name.log\" 2>&1 &\n\
         \x20 echo $! >\"$RUN/$name.pid\"\n\
         \x20 for _ in $(seq 60); do\n\
         \x20   curl -fsS \"http://127.0.0.1:$port/health\" >/dev/null 2>&1 && { echo \"$name up on $port\"; return; }\n\
         \x20   kill -0 \"$(cat \"$RUN/$name.pid\")\" 2>/dev/null || break\n\
         \x20   sleep 1\n\
         \x20 done\n\
         \x20 echo \"$name did not become healthy; see $RUN/$name.log\" >&2; exit 1\n\
         }\n\n",
    );
    let meta = processes.iter().find(|p| p.block == "metaserver");
    let uses = |name: &str, block: &str| -> Option<String> {
        let node = nodes.iter().find(|n| n["name"] == name)?;
        list(&node["uses"])
            .find(|used| nodes.iter().any(|n| n["name"] == *used && n["block"] == block))
            .map(str::to_string)
    };
    let mut server_id = 0;
    for process in processes {
        let mut env: Vec<String> = Vec::new();
        match process.block.as_str() {
            "metaserver" => {
                env.push(format!("TS_META_BIND_ADDR=127.0.0.1:{}", process.port));
                env.push(format!("TS_META_GRPC_BIND_ADDR=127.0.0.1:{}", process.grpc_port));
            }
            "datanode" => {
                server_id += 1;
                env.push(format!("TS_SERVER_BIND_ADDR=127.0.0.1:{}", process.port));
                env.push(format!("TS_SERVER_GRPC_BIND_ADDR=127.0.0.1:{}", process.grpc_port));
                env.push(format!("TS_SERVER_NODE_ID={server_id}"));
                env.push("TS_SHARD_ID=1".to_string());
                for (var, part) in [("TS_CACHE_DIR", "cache"), ("TS_BLOCK_STORE_DIR", "blocks"), ("TS_INDEX_DIR", "indexes")] {
                    env.push(format!("{var}=\"$RUN/{}/{part}\"", process.name));
                }
                if uses(&process.name, "matrixcache").is_some() {
                    env.push("TS_CACHE_MEMORY_BYTES=268435456".to_string());
                }
                if let Some(raft) = uses(&process.name, "matrixraft") {
                    let members = processes.iter().filter(|p| uses(&p.name, "matrixraft").as_ref() == Some(&raft));
                    let peers: Vec<String> = members
                        .enumerate()
                        .map(|(index, p)| format!("{}=127.0.0.1:{}", index + 1, p.port))
                        .collect();
                    let own = processes
                        .iter()
                        .filter(|p| uses(&p.name, "matrixraft").as_ref() == Some(&raft))
                        .position(|p| p.name == process.name)
                        .map_or(1, |index| index + 1);
                    env.push("TS_SERVER_RAFT=true".to_string());
                    env.push(format!("TS_RAFT_NODE_ID={own}"));
                    env.push("TS_RAFT_SHARD_ID=1".to_string());
                    env.push(format!("TS_RAFT_NODES={}", peers.join(",")));
                    env.push(format!("TS_RAFT_WAL_DIR=\"$RUN/{}/raft\"", process.name));
                    env.push("TS_RAFT_AUTH_TOKEN=\"$RAFT_TOKEN\"".to_string());
                }
            }
            _ => {
                env.push(format!("TS_PROXY_BIND_ADDR=127.0.0.1:{}", process.port));
                env.push(format!("TS_PROXY_GRPC_BIND_ADDR=127.0.0.1:{}", process.grpc_port));
            }
        }
        if let Some(meta) = meta.filter(|_| process.block != "metaserver") {
            env.push(format!("TS_META_ADDR=127.0.0.1:{}", meta.port));
            env.push(format!("TS_META_GRPC_TARGET=127.0.0.1:{}", meta.grpc_port));
        }
        out.push_str(&format!("start {} {} {} {}\n", process.name, process.port, process.binary, env.join(" ")));
    }
    out.push_str("\necho \"Stop with: kill \\$(cat $RUN/*.pid)\"\n");
    out
}

fn scrape_config(processes: &[Process], studio_port: u16) -> String {
    let mut out = format!(
        "global:\n  scrape_interval: 5s\nscrape_configs:\n  - job_name: studio\n    metrics_path: /admin/metrics\n    \
         authorization:\n      credentials_file: /etc/prometheus/studio-token\n    static_configs:\n      \
         - targets: ['127.0.0.1:{studio_port}']\n"
    );
    for process in processes {
        out.push_str(&format!(
            "  - job_name: {}\n    static_configs:\n      - targets: ['127.0.0.1:{}']\n",
            process.name, process.port
        ));
    }
    out
}

fn panel(id: usize, title: String, kind: &str, x: usize, y: usize, width: usize, queries: &[(&str, String)]) -> Value {
    let targets: Vec<Value> = queries
        .iter()
        .enumerate()
        .map(|(i, (legend, expr))| json!({"refId": char::from(b'A' + i as u8).to_string(), "expr": expr,
                                          "legendFormat": legend, "datasource": {"type": "prometheus", "uid": "studio"}}))
        .collect();
    json!({"id": id, "title": title, "type": kind, "gridPos": {"x": x, "y": y, "w": width, "h": 7},
           "datasource": {"type": "prometheus", "uid": "studio"}, "targets": targets})
}

/// A row for each service, one for each wire and one for each process.
fn dashboard(services: &[Value], links: &[Value], processes: &[Process]) -> Value {
    let mut panels = Vec::new();
    let mut y = 0;
    for service in services {
        let name = text(&service["name"]);
        panels.push(panel(panels.len() + 1, format!("{name}: requests by status"), "timeseries", 0, y, 12,
            &[("{{status}}", format!("sum by (status) (rate(tsstudio_requests_total{{service=\"{name}\"}}[1m]))"))]));
        panels.push(panel(panels.len() + 1, format!("{name}: p99 latency"), "timeseries", 12, y, 12,
            &[("p99", format!("histogram_quantile(0.99, sum by (le) \
               (rate(tsstudio_request_duration_seconds_bucket{{service=\"{name}\"}}[5m])))"))]));
        y += 7;
    }
    for link in links {
        let id = link["id"].as_i64().unwrap_or(0);
        let title = format!("wire {}.{} to {}{}", text(&link["source"]), text(&link["event"]),
                            text(&link["target"]), text(&link["route"]));
        panels.push(panel(panels.len() + 1, title, "timeseries", 0, y, 24, &[
            ("delivered", format!("tsstudio_link_delivered{{link=\"{id}\"}}")),
            ("rejected", format!("tsstudio_link_rejected{{link=\"{id}\"}}")),
        ]));
        y += 7;
    }
    for (index, process) in processes.iter().enumerate() {
        let (x, row) = ((index % 4) * 6, y + (index / 4) * 7);
        panels.push(panel(panels.len() + 1, format!("{} up", process.name), "stat", x, row, 6,
            &[("up", format!("up{{job=\"{}\"}}", process.name))]));
    }
    json!({"title": "TemporalStore Studio graph", "uid": "studio-graph", "schemaVersion": 39,
           "time": {"from": "now-30m", "to": "now"}, "refresh": "5s", "panels": panels})
}

/// The files that start and observe the applied graph, and the blocks they leave out.
pub fn files(document: &Value, studio_port: u16) -> Value {
    let catalog = catalog();
    let empty = Vec::new();
    let nodes = document["infrastructure"].as_array().unwrap_or(&empty);
    let processes = processes(nodes, &catalog);
    let skipped: Vec<Value> = nodes
        .iter()
        .filter_map(|node| {
            let found = manifest(&catalog, node).filter(|m| m["runnable"] == false)?;
            Some(json!({"name": node["name"], "reason": found["note"]}))
        })
        .collect();
    let services = document["services"].as_array().unwrap_or(&empty);
    let links = document["links"].as_array().unwrap_or(&empty);
    let board = serde_json::to_string_pretty(&dashboard(services, links, &processes)).unwrap_or_default();
    json!({"skipped": skipped, "files": {
        "launch.sh": script(nodes, &processes),
        "prometheus.yml": scrape_config(&processes, studio_port),
        "grafana/dashboards/studio-graph.json": board,
        "grafana/provisioning/datasources/studio-datasource.yml":
            "apiVersion: 1\ndatasources:\n  - name: Studio\n    uid: studio\n    type: prometheus\n    \
             url: http://127.0.0.1:9090\n    isDefault: true\n",
        "grafana/provisioning/dashboards/studio-dashboards.yml":
            "apiVersion: 1\nproviders:\n  - name: studio\n    type: file\n    options:\n      path: /var/lib/grafana/dashboards\n",
        "docker-compose.yml":
            "# Linux host networking. Copy the Studio admin-token file here as studio-token first.\n\
             services:\n  prometheus:\n    image: prom/prometheus:v2.54.1\n    network_mode: host\n    volumes:\n      \
             - ./prometheus.yml:/etc/prometheus/prometheus.yml:ro\n      - ./studio-token:/etc/prometheus/studio-token:ro\n    \
             command: [--config.file=/etc/prometheus/prometheus.yml, --web.listen-address=127.0.0.1:9090]\n  \
             grafana:\n    image: grafana/grafana:11.2.0\n    network_mode: host\n    environment:\n      \
             GF_SERVER_HTTP_ADDR: 127.0.0.1\n    volumes:\n      - ./grafana/provisioning:/etc/grafana/provisioning:ro\n      \
             - ./grafana/dashboards:/var/lib/grafana/dashboards:ro\n",
    }})
}
