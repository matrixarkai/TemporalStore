// SPDX-License-Identifier: Apache-2.0
//! Infrastructure blocks: the engine modules a graph is deployed on. Studio does not start
//! them; it checks how they are wired and writes the files that do.
use crate::manifest::{catalog, PLACEHOLDERS};
use crate::util::Fail;
use serde_json::{json, Value};

const MAX_NODES: usize = 32;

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
        if manifest(catalog, node).is_none() {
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
        let own = manifest(catalog, node).expect("checked above");
        let mut provided: Vec<&str> = Vec::new();
        for used in list(&node["uses"]) {
            let found = clean.iter().find(|n| n["name"] == used);
            let gives = found.and_then(|n| manifest(catalog, n)).map(|m| text(&m["provides"]));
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
    for node in &clean {
        let own = manifest(catalog, node).expect("checked above");
        let name = text(&node["name"]);
        if let Some(least) = own["min_members"].as_u64() {
            let members = clean.iter().filter(|n| list(&n["uses"]).any(|u| u == name)).count();
            if (members as u64) < least {
                return Err(Fail::invalid(format!("{name} needs at least {least} data nodes using it")));
            }
        }
        if let Some(most) = own["max_instances"].as_u64() {
            if clean.iter().filter(|n| n["block"] == node["block"]).count() as u64 > most {
                return Err(Fail::invalid(format!("at most {most} of {}", text(&node["block"]))));
            }
        }
    }
    if start_order(&clean).len() < clean.len() {
        return Err(Fail::invalid("the infrastructure wires form a circle"));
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
        if let Some(found) = manifest(catalog, new).filter(|m| m["runnable"] == false) {
            let text = format!("{name} is planned only. {}", text(&found["note"]));
            changes.push(json!({"level": "compatible", "text": text}));
        }
    }
    changes
}

/// Nodes with each one after everything it uses; a node in a circle is left out.
fn start_order(nodes: &[Value]) -> Vec<&Value> {
    let catalog = catalog();
    let rank = |node: &Value| catalog.iter().position(|m| m["block"] == node["block"]);
    let mut waiting: Vec<&Value> = nodes.iter().collect();
    waiting.sort_by_key(|node| (rank(node), text(&node["name"]).to_string()));
    let mut ordered: Vec<&Value> = Vec::new();
    while let Some(next) = waiting.iter().position(|node| {
        list(&node["uses"]).all(|used| ordered.iter().any(|done| done["name"] == used))
    }) {
        ordered.push(waiting.remove(next));
    }
    ordered
}

struct Process<'a> {
    node: &'a Value,
    manifest: &'a Value,
    name: String,
    port: u64,
    index: usize,
}

/// Blocks that run on their own, in the order they must start, with a port for each.
fn processes<'a>(nodes: &'a [Value], catalog: &'a [Value], studio_port: u16) -> Vec<Process<'a>> {
    // Studio, Prometheus and Grafana are already on these.
    let mut taken = vec![u64::from(studio_port), 9090, 3000];
    let mut found: Vec<Process> = Vec::new();
    for node in start_order(nodes) {
        let Some(manifest) = manifest(catalog, node) else { continue };
        if manifest["kind"] == "option" || manifest["runnable"] != true {
            continue;
        }
        let index = found.iter().filter(|p| p.manifest["block"] == manifest["block"]).count();
        let mut port = manifest["port"].as_u64().unwrap_or(0) + 100 * index as u64;
        while taken.contains(&port) {
            port += 1;
        }
        taken.push(port);
        found.push(Process { node, manifest, name: text(&node["name"]).to_string(), port, index: index + 1 });
    }
    found
}

/// One variable as a shell word. The manifest check leaves only {dir} and {secret} needing quotes.
fn assignment(name: &str, template: &str, process: &Process, member: usize, peers: &str) -> String {
    let mut value = template.to_string();
    // gRPC ports are far above every HTTP port, so no number of instances makes the two meet.
    let filled = [process.port.to_string(), (process.port + 10_000).to_string(), process.index.to_string(),
                  member.to_string(), peers.to_string(), format!("$RUN/{}", process.name), "$RAFT_TOKEN".into()];
    for (placeholder, filled) in PLACEHOLDERS.iter().zip(filled) {
        value = value.replace(placeholder, &filled);
    }
    if value.contains('$') { format!("{name}=\"{value}\"") } else { format!("{name}={value}") }
}

/// The block's own variables, then what each block it uses gives it.
fn environment(process: &Process, nodes: &[Value], processes: &[Process], catalog: &[Value]) -> Vec<String> {
    let mut env = Vec::new();
    for (name, value) in process.manifest["env"].as_object().into_iter().flatten() {
        env.push(assignment(name, text(value), process, 1, ""));
    }
    for used in list(&process.node["uses"]) {
        let Some(node) = nodes.iter().find(|n| n["name"] == used) else { continue };
        let Some(provider) = manifest(catalog, node) else { continue };
        let members: Vec<&Process> = processes.iter()
            .filter(|p| list(&p.node["uses"]).any(|u| u == used))
            .collect();
        let member = members.iter().position(|p| p.name == process.name).map_or(1, |i| i + 1);
        let peers: Vec<String> = members.iter().enumerate()
            .map(|(i, p)| format!("{}=127.0.0.1:{}", i + 1, p.port))
            .collect();
        // A provider with a port of its own gives its address; an option has none.
        let source = processes.iter().find(|p| p.name == used).unwrap_or(process);
        for (name, value) in provider["gives"].as_object().into_iter().flatten() {
            env.push(assignment(name, text(value), source_or_self(source, process, text(value)),
                                member, &peers.join(",")));
        }
    }
    env
}

/// {port}, {grpc_port} and {index} name the provider; {dir} names the block being started.
fn source_or_self<'a>(source: &'a Process<'a>, own: &'a Process<'a>, template: &str) -> &'a Process<'a> {
    if template.contains("{dir}") { own } else { source }
}

fn script(nodes: &[Value], processes: &[Process], catalog: &[Value]) -> String {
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
         start() {  # name port health binary VAR=value...\n\
         \x20 local name=$1 port=$2 health=$3 binary=$4; shift 4\n\
         \x20 env \"$@\" \"$TS_BIN/$binary\" >\"$RUN/$name.log\" 2>&1 &\n\
         \x20 echo $! >\"$RUN/$name.pid\"\n\
         \x20 wait_for \"$name\" \"$port\" \"$health\" kill -0 \"$(cat \"$RUN/$name.pid\")\"\n\
         }\n\
         \n\
         container() {  # name port container_port health image VAR=value...\n\
         \x20 local name=$1 port=$2 inside=$3 health=$4 image=$5; shift 5\n\
         \x20 local vars=(); for var in \"$@\"; do vars+=(-e \"$var\"); done\n\
         \x20 docker run -d --name \"studio-$name\" -p \"127.0.0.1:$port:$inside\" \"${vars[@]}\" \"$image\" >/dev/null\n\
         \x20 wait_for \"$name\" \"$port\" \"$health\" docker inspect \"studio-$name\"\n\
         }\n\
         \n\
         wait_for() {  # name port health command-that-fails-once-it-is-gone...\n\
         \x20 local name=$1 port=$2 health=$3; shift 3\n\
         \x20 for _ in $(seq 60); do\n\
         \x20   if [ \"$health\" = tcp ]; then (exec 3<>\"/dev/tcp/127.0.0.1/$port\") 2>/dev/null && ok=1 || ok=\n\
         \x20   else curl -fsS \"http://127.0.0.1:$port$health\" >/dev/null 2>&1 && ok=1 || ok=; fi\n\
         \x20   [ -n \"$ok\" ] && { echo \"$name up on $port\"; return; }\n\
         \x20   \"$@\" >/dev/null 2>&1 || break\n\
         \x20   sleep 1\n\
         \x20 done\n\
         \x20 echo \"$name did not become healthy; see $RUN or docker logs\" >&2; exit 1\n\
         }\n\n",
    );
    let mut containers = Vec::new();
    for process in processes {
        let manifest = process.manifest;
        let env = environment(process, nodes, processes, catalog).join(" ");
        let health = match text(&manifest["health"]) { "" => "tcp", path => path };
        let line = if manifest["kind"] == "external" {
            containers.push(format!("studio-{}", process.name));
            format!("container {} {} {} {health} {} {env}", process.name, process.port,
                    manifest["container_port"], text(&manifest["image"]))
        } else {
            format!("start {} {} {health} {} {env}", process.name, process.port, text(&manifest["binary"]))
        };
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out.push_str("\necho \"Stop with: kill \\$(cat $RUN/*.pid)\"\n");
    if !containers.is_empty() {
        out.push_str(&format!("echo \"and: docker rm -f {}\"\n", containers.join(" ")));
    }
    out
}

fn scrape_config(processes: &[Process], studio_port: u16) -> String {
    let mut out = format!(
        "global:\n  scrape_interval: 5s\nscrape_configs:\n  - job_name: studio\n    metrics_path: /admin/metrics\n    \
         authorization:\n      credentials_file: /etc/prometheus/studio-token\n    static_configs:\n      \
         - targets: ['127.0.0.1:{studio_port}']\n"
    );
    for process in processes.iter().filter(|p| p.manifest["metrics"].is_string()) {
        out.push_str(&format!(
            "  - job_name: {}\n    metrics_path: {}\n    static_configs:\n      - targets: ['127.0.0.1:{}']\n",
            process.name, text(&process.manifest["metrics"]), process.port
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
    for (index, process) in processes.iter().filter(|p| p.manifest["metrics"].is_string()).enumerate() {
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
    let processes = processes(nodes, catalog, studio_port);
    let skipped: Vec<Value> = nodes
        .iter()
        .filter_map(|node| {
            let reason = match manifest(catalog, node) {
                Some(found) if found["runnable"] != false => return None,
                Some(found) => found["note"].clone(),
                None => json!("Its manifest is not loaded."),
            };
            Some(json!({"name": node["name"], "reason": reason}))
        })
        .collect();
    let services = document["services"].as_array().unwrap_or(&empty);
    let links = document["links"].as_array().unwrap_or(&empty);
    let board = serde_json::to_string_pretty(&dashboard(services, links, &processes)).unwrap_or_default();
    json!({"skipped": skipped, "files": {
        "launch.sh": script(nodes, &processes, catalog),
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
