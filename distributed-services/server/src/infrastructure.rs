// SPDX-License-Identifier: Apache-2.0
//! Infrastructure blocks: the engine modules a graph is deployed on. Studio does not start
//! them; it checks how they are wired and writes the files that do.
use crate::manifest::{catalog, setting_text, PLACEHOLDERS};
use crate::topology::{self, Copy};
use crate::util::Fail;
use serde_json::{json, Value};

const MAX_NODES: usize = 32;
const MAX_COUNT: u64 = 16;
const NODE_FIELDS: &[&str] = &["name", "block", "uses", "count", "settings", "hosts"];

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn list(value: &Value) -> impl Iterator<Item = &str> {
    value.as_array().into_iter().flatten().filter_map(Value::as_str)
}

fn manifest<'a>(catalog: &'a [Value], node: &Value) -> Option<&'a Value> {
    catalog.iter().find(|m| m["block"] == node["block"])
}

fn count(node: &Value) -> u64 {
    node["count"].as_u64().unwrap_or(1)
}

/// What one copy of a node is called: the node's name, numbered when there is more than one.
fn instance_name(node: &Value, copy: u64) -> String {
    if count(node) == 1 { text(&node["name"]).to_string() } else { format!("{}-{copy}", text(&node["name"])) }
}

/// The node as stored: known fields only, and nothing that only repeats a default.
fn clean_node(node: &Value, own: &Value, mut uses: Vec<&str>) -> Result<Value, Fail> {
    let name = text(&node["name"]);
    let fail = |why: String| Fail::invalid(format!("{name}: {why}"));
    if let Some(unknown) = node.as_object().into_iter().flatten().map(|(key, _)| key)
        .find(|key| !NODE_FIELDS.contains(&key.as_str())) {
        return Err(fail(format!("unknown field {unknown}")));
    }
    uses.sort_unstable();
    uses.dedup();
    let mut clean = json!({"name": name, "block": node["block"], "uses": uses});
    if !node["count"].is_null() {
        let copies = node["count"].as_u64().filter(|n| (1..=MAX_COUNT).contains(n))
            .ok_or_else(|| fail(format!("count is from 1 to {MAX_COUNT}")))?;
        if copies > 1 {
            if own["kind"] == "option" || own["kind"] == "data" {
                return Err(fail("only a service has copies of its own".into()));
            }
            clean["count"] = json!(copies);
        }
    }
    if !node["settings"].is_null() {
        let given = node["settings"].as_object().ok_or_else(|| fail("settings is an object".into()))?;
        for (key, value) in given.iter().filter(|_| own["kind"] == "data") {
            let declared = own["policy"].get(key)
                .ok_or_else(|| fail(format!("{} has no setting {key}", text(&node["block"]))))?;
            let same = declared.is_u64() && value.is_u64() || declared.is_boolean() && value.is_boolean()
                || declared.is_string() && value.as_str().is_some_and(|v| !v.is_empty() && v.len() <= 40
                    && v.chars().all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c)));
            if !same {
                return Err(fail(format!("{key} takes a value like {declared}")));
            }
        }
        for (key, value) in given.iter().filter(|_| own["kind"] != "data") {
            let declared = own["settings"].as_array().into_iter().flatten().find(|s| s["name"] == key.as_str())
                .ok_or_else(|| fail(format!("{} has no setting {key}", text(&node["block"]))))?;
            setting_text(declared, value).map_err(|why| fail(format!("{key} {why}")))?;
        }
        if !given.is_empty() {
            clean["settings"] = node["settings"].clone();
        }
    }
    if !node["hosts"].is_null() {
        let mut named: Vec<&str> = node["hosts"].as_array()
            .and_then(|all| all.iter().map(Value::as_str).collect())
            .ok_or_else(|| fail("hosts is a list of host names".into()))?;
        if (own["kind"] == "option" || own["kind"] == "data") && !named.is_empty() {
            return Err(fail(if own["kind"] == "data" {
                "data is placed by what holds it".into()
            } else {
                "an option runs where the blocks using it run".into()
            }));
        }
        named.sort_unstable();
        named.dedup();
        if !named.is_empty() {
            clean["hosts"] = json!(named);
        }
    }
    Ok(clean)
}

/// Ready-made sets of blocks the canvas offers, one per use of the engine.
pub fn use_cases() -> Value {
    serde_json::from_str(include_str!("usecases.json")).expect("usecases.json is valid")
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
        let own = manifest(catalog, node)
            .ok_or_else(|| Fail::invalid(format!("{name}: unknown block {}", text(&node["block"]))))?;
        if clean.iter().any(|other| other["name"] == name) {
            return Err(Fail::invalid(format!("{name} is listed twice")));
        }
        clean.push(clean_node(node, own, list(&node["uses"]).collect())?);
    }
    clean.sort_by(|a, b| text(&a["name"]).cmp(text(&b["name"])));
    let mut running: Vec<String> = clean.iter()
        .flat_map(|node| (1..=count(node)).map(|copy| instance_name(node, copy)))
        .collect();
    if running.len() > MAX_NODES {
        return Err(Fail::invalid(format!("at most {MAX_NODES} copies of blocks in all")));
    }
    running.sort();
    if let Some(twice) = running.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(Fail::invalid(format!("{} would name two processes", twice[0])));
    }
    for node in &clean {
        let own = manifest(catalog, node).expect("checked above");
        if let Some(missing) = own["settings"].as_array().into_iter().flatten()
            .filter(|s| s["required"] == true && s.get("default").is_none())
            .find(|s| node["settings"].get(text(&s["name"])).is_none()) {
            return Err(Fail::invalid(format!("{}: set {}", text(&node["name"]), text(&missing["name"]))));
        }
        let mut provided: Vec<&str> = Vec::new();
        for used in list(&node["uses"]) {
            let found = clean.iter().find(|n| n["name"] == used);
            let gives = found.and_then(|n| manifest(catalog, n)).map(|m| &m["provides"]);
            let gives = gives.ok_or_else(|| Fail::invalid(format!("{}: there is no block {used}", text(&node["name"]))))?;
            let before = provided.len();
            provided.extend(list(gives).filter(|gives| {
                list(&own["requires"]).chain(list(&own["accepts"])).any(|wanted| wanted == *gives)
            }));
            if provided.len() == before {
                return Err(Fail::invalid(format!("{}: cannot use {used}", text(&node["name"]))));
            }
        }
        if let Some(missing) = list(&own["requires"]).find(|wanted| !provided.contains(wanted)) {
            return Err(Fail::invalid(format!("{} needs {missing}: wire it to a block that provides it",
                                             text(&node["name"]))));
        }
    }
    let is_data = |node: &Value| manifest(catalog, node).is_some_and(|m| m["kind"] == "data");
    for node in &clean {
        let own = manifest(catalog, node).expect("checked above");
        let name = text(&node["name"]);
        // Data is only placed if something in the graph stores that kind of data.
        if is_data(node) && !clean.iter().any(|n| manifest(catalog, n)
            .is_some_and(|m| list(&m["holds"]).any(|held| node["block"] == held))) {
            return Err(Fail::invalid(format!("{name}: nothing in the graph holds {}", text(&node["block"]))));
        }
        if let Some(least) = own["min_members"].as_u64() {
            let members: u64 = clean.iter()
                .filter(|n| !is_data(n) && list(&n["uses"]).any(|u| u == name)).map(count).sum();
            if members < least {
                return Err(Fail::invalid(format!("{name} needs at least {least} copies using it")));
            }
        }
        // Copies that replicate each other are one instance, so the limit is not theirs.
        let replicated = replication(node, &clean, catalog).is_some();
        if let Some(most) = own["max_instances"].as_u64().filter(|_| !replicated) {
            if clean.iter().filter(|n| n["block"] == node["block"]).map(count).sum::<u64>() > most {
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
            Some(old) => {
                for (key, what) in [("uses", "wiring changes"), ("count", "number of copies changes"),
                                    ("settings", "settings change"), ("hosts", "allowed hosts change")] {
                    if old[key] != new[key] {
                        changes.push(json!({"level": "behavior_change", "text": format!("{name}: {what}")}));
                    }
                }
            }
            None => changes.push(json!({"level": "compatible", "text": format!("{name}: new block")})),
        }
        // A container cannot reach a service that listens on this machine's loopback address.
        if let Some(own) = manifest(catalog, new).filter(|m| m["kind"] == "external") {
            for used in list(&new["uses"]) {
                let other = after.iter().find(|n| n["name"] == used).and_then(|n| manifest(catalog, n));
                if other.is_some_and(|m| m["kind"] == "process" && list(&m["provides"]).any(|c| !own["binds"][c].is_null())) {
                    let text = format!("{name} runs in a container and cannot reach {used}, a process on this machine");
                    changes.push(json!({"level": "behavior_change", "text": text}));
                }
            }
        }
        if let Some(found) = manifest(catalog, new).filter(|m| m["runnable"] == false && m["kind"] != "data") {
            let text = format!("{name} is planned only. {}", text(&found["note"]));
            changes.push(json!({"level": "compatible", "text": text}));
        }
    }
    for change in &mut changes {
        let words = text(&change["text"]);
        let name = words.split([' ', ':']).next().unwrap_or_default();
        if let Some(cost) = cost(name, before, after, catalog) {
            change["cost"] = cost.into();
        }
    }
    changes
}

/// What applying a change to one node takes: processes to start, restart or stop. Data has none of
/// its own, because whatever holds it moves it while running.
fn cost(name: &str, before: &[Value], after: &[Value], catalog: &[Value]) -> Option<String> {
    let find = |nodes: &[Value]| nodes.iter().find(|n| n["name"] == name).cloned();
    let (old, new) = (find(before), find(after));
    let (verb, node, nodes) = match (&old, &new) {
        (_, None) => ("stops", old.as_ref()?, before),
        (None, Some(node)) => ("starts", node, after),
        (Some(_), Some(node)) => ("restarts", node, after),
    };
    let own = manifest(catalog, node)?;
    let copies = |n: &Value| n["count"].as_u64().unwrap_or(1);
    let processes: u64 = match own["kind"].as_str()? {
        "data" => return Some("no process changes".into()),
        _ if own["runnable"] != true => return None,
        // A module has no process of its own: its users are the ones touched.
        "option" => nodes.iter().filter(|n| list(&n["uses"]).any(|used| used == name)
            && manifest(catalog, n).is_some_and(|m| m["kind"] != "data")).map(copies).sum(),
        _ => copies(node),
    };
    Some(format!("{verb} {processes} {}", if processes == 1 { "process" } else { "processes" }))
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
    /// Empty when the graph has no hosts: everything then shares this machine's loopback.
    host: String,
    address: String,
    zone: String,
}

/// The module that replicates a node's copies, if one is wired to it.
fn replication<'a>(node: &Value, nodes: &[Value], catalog: &'a [Value]) -> Option<&'a Value> {
    list(&node["uses"]).find_map(|used| nodes.iter().find(|n| n["name"] == used)
        .and_then(|n| manifest(catalog, n)).filter(|m| m["quorum"] == true))
}

/// The replication group a node's copies belong to: what they have to be spread across.
fn group<'a>(node: &'a Value, nodes: &'a [Value], catalog: &[Value]) -> &'a str {
    let quorum = list(&node["uses"]).find(|used| nodes.iter()
        .any(|n| n["name"] == *used && manifest(catalog, n).is_some_and(|m| m["quorum"] == true)));
    quorum.unwrap_or_else(|| text(&node["name"]))
}

/// Blocks that run on their own, in the order they must start, with a port and a host for each.
fn processes<'a>(nodes: &'a [Value], hosts: &[Value], catalog: &'a [Value], studio_port: u16) -> Vec<Process<'a>> {
    // Studio, Prometheus and Grafana are already on these.
    let mut taken = vec![u64::from(studio_port), 9090, 3000];
    let mut found: Vec<Process> = Vec::new();
    for node in start_order(nodes) {
        let Some(manifest) = manifest(catalog, node) else { continue };
        if manifest["kind"] == "option" || manifest["runnable"] != true {
            continue;
        }
        for copy in 1..=count(node) {
            let index = found.iter().filter(|p| p.manifest["block"] == manifest["block"]).count();
            let mut port = manifest["port"].as_u64().unwrap_or(0) + 100 * index as u64;
            while taken.contains(&port) {
                port += 1;
            }
            taken.push(port);
            found.push(Process { node, manifest, name: instance_name(node, copy), port, index: index + 1,
                                 host: String::new(), address: "127.0.0.1".into(), zone: String::new() });
        }
    }
    if !hosts.is_empty() {
        let copies: Vec<Copy> = found.iter()
            .map(|p| Copy { group: group(p.node, nodes, catalog), allowed: &p.node["hosts"] })
            .collect();
        for (process, at) in found.iter_mut().zip(topology::place(&copies, hosts)) {
            process.host = text(&hosts[at]["name"]).into();
            process.address = text(&hosts[at]["address"]).into();
            process.zone = text(&hosts[at]["zone"]).into();
        }
    }
    found
}

/// Every setting of every node with the value it will have: the node's own, or the block's default.
pub fn filled(nodes: &[Value]) -> Value {
    let catalog = catalog();
    let mut found = serde_json::Map::new();
    for node in nodes {
        let Some(own) = manifest(catalog, node) else { continue };
        let mut values = serde_json::Map::new();
        for setting in own["settings"].as_array().into_iter().flatten() {
            values.insert(text(&setting["name"]).into(), setting["default"].clone());
        }
        for (name, value) in own["policy"].as_object().into_iter().flatten() {
            values.insert(name.clone(), value.clone());
        }
        for (name, value) in node["settings"].as_object().into_iter().flatten() {
            values.insert(name.clone(), value.clone());
        }
        if !values.is_empty() {
            found.insert(text(&node["name"]).into(), values.into());
        }
    }
    found.into()
}

/// Where each copy runs.
pub fn placement(nodes: &[Value], hosts: &[Value]) -> Value {
    let placed: Vec<Value> = processes(nodes, hosts, catalog(), 0)
        .iter()
        .map(|p| json!({"name": p.name, "node": p.node["name"], "host": p.host, "zone": p.zone, "port": p.port}))
        .collect();
    json!(placed)
}

/// What one failure would stop, and what will not work as placed.
pub fn findings(nodes: &[Value], hosts: &[Value]) -> Vec<String> {
    let catalog = catalog();
    let processes = processes(nodes, hosts, catalog, 0);
    let mut found = Vec::new();
    if hosts.is_empty() {
        return found;
    }
    for node in nodes {
        if manifest(catalog, node).is_none_or(|m| m["quorum"] != true) {
            continue;
        }
        let name = text(&node["name"]);
        let members: Vec<usize> = processes.iter()
            .filter(|p| p.node["name"] == node["name"] || list(&p.node["uses"]).any(|u| u == name))
            .filter_map(|p| hosts.iter().position(|h| h["name"] == p.host.as_str()))
            .collect();
        found.extend(topology::majority_risks(name, &members, hosts));
    }
    // A manifest that writes out the loopback address cannot be reached from another host.
    for process in processes.iter().filter(|p| p.address != "127.0.0.1") {
        let fixed = ["env", "gives", "for_users", "args"].iter().any(|key| process.manifest[*key].to_string().contains("127.0.0.1"));
        if fixed {
            let block = text(&process.manifest["block"]);
            let text = format!("{}: the {block} manifest writes 127.0.0.1; use {{host}} to run it on {}",
                               process.name, process.host);
            found.push(text);
        }
    }
    found
}

/// Copies that would start somewhere else. Their files stay on the host they leave.
pub fn moves(before: &[Value], old_hosts: &[Value], after: &[Value], new_hosts: &[Value], breaking: &str) -> Vec<Value> {
    let mut changes = Vec::new();
    if old_hosts != new_hosts {
        let text = if new_hosts.is_empty() { "hosts are removed; everything runs on this machine" } else { "hosts change" };
        changes.push(json!({"level": "behavior_change", "text": text}));
    }
    if old_hosts.is_empty() && new_hosts.is_empty() {
        return changes;
    }
    let catalog = catalog();
    let now = processes(after, new_hosts, catalog, 0);
    for old in processes(before, old_hosts, catalog, 0) {
        let Some(new) = now.iter().find(|new| new.name == old.name) else { continue };
        if new.address != old.address {
            let place = |p: &Process| if p.host.is_empty() { "this machine".to_string() } else { p.host.clone() };
            let text = format!("{} moves from {} to {}; its files do not move with it", old.name, place(&old), place(new));
            changes.push(json!({"level": breaking, "text": text}));
        }
    }
    changes
}

/// One variable as a shell word. The manifest check leaves only {dir} and {secret} needing quotes.
fn assignment(name: &str, template: &str, process: &Process, member: usize, peers: &str, endpoints: &str) -> String {
    let value = fill(template, process, member, peers, &process.address, process.port)
        .replace("{endpoints}", endpoints);
    if value.contains('$') { format!("{name}=\"{value}\"") } else { format!("{name}={value}") }
}

/// An argument or a variable as a shell word.
fn word(value: String) -> String {
    if value.contains('$') { format!("\"{value}\"") } else { value }
}

fn fill(template: &str, process: &Process, member: usize, peers: &str, host: &str, port: u64) -> String {
    let mut value = template.to_string();
    // gRPC ports are far above every HTTP port, so no number of instances makes the two meet.
    let filled = [port.to_string(), (process.port + 10_000).to_string(), process.index.to_string(),
                  member.to_string(), peers.to_string(), format!("$RUN/{}", process.name), "$RAFT_TOKEN".into(),
                  host.to_string()];
    for (placeholder, filled) in PLACEHOLDERS.iter().zip(filled) {
        value = value.replace(placeholder, &filled);
    }
    value
}

/// Two containers reach each other by name on a shared network, on the port inside the container.
fn linked(user: &Value, provider: &Value) -> bool {
    user["kind"] == "external" && provider["kind"] == "external"
        && list(&provider["provides"]).any(|capability| !user["binds"][capability].is_null())
}

/// The block's own variables, then what each block it uses gives it.
fn environment(process: &Process, nodes: &[Value], processes: &[Process], catalog: &[Value]) -> Vec<String> {
    let mut env = Vec::new();
    for (name, value) in process.manifest["env"].as_object().into_iter().flatten() {
        env.push(assignment(name, text(value), process, 1, "", ""));
    }
    for used in list(&process.node["uses"]) {
        let Some(node) = nodes.iter().find(|n| n["name"] == used) else { continue };
        let Some(provider) = manifest(catalog, node) else { continue };
        let members: Vec<&Process> = processes.iter()
            .filter(|p| list(&p.node["uses"]).any(|u| u == used))
            .collect();
        let member = members.iter().position(|p| p.name == process.name).map_or(1, |i| i + 1);
        let peers: Vec<String> = members.iter().enumerate()
            .map(|(i, p)| format!("{}={}:{}", i + 1, p.address, p.port))
            .collect();
        // A provider with a port of its own gives its address; an option has none.
        // With several copies, one on the same host is preferred, then the first.
        let source = source(process, used, processes).unwrap_or(process);
        // A replicated provider is reached through any of its copies, so its module says what users
        // are given.
        let given = replication(node, nodes, catalog).map(|m| &m["for_users"]).filter(|v| v.is_object())
            .unwrap_or(&provider["gives"]);
        let endpoints: Vec<String> = processes.iter()
            .filter(|p| p.node["name"] == used)
            .map(|p| format!("{}:{}", p.address, p.port))
            .collect();
        for (name, value) in given.as_object().into_iter().flatten() {
            env.push(assignment(name, text(value), source_or_self(source, process, text(value)),
                                member, &peers.join(","), &endpoints.join(",")));
        }
        // A provider that asks for a token from its callers has it from a module it uses itself.
        let token = list(&node["uses"])
            .filter_map(|name| nodes.iter().find(|n| n["name"] == name).and_then(|n| manifest(catalog, n)))
            .find_map(|module| module["gives"]["TS_META_ADMIN_TOKEN"].as_str());
        if let Some(token) = token {
            env.push(assignment("TS_META_ADMIN_TOKEN", token, source, member, "", ""));
        }
        // What this block asked to be told about a capability, filled with the provider's address.
        if provider["kind"] != "option" {
            let (host, port) = if linked(process.manifest, provider) && source.host == process.host {
                (format!("studio-{}", source.name), provider["container_port"].as_u64().unwrap_or(source.port))
            } else {
                (source.address.clone(), source.port)
            };
            for capability in list(&provider["provides"]) {
                for (name, value) in process.manifest["binds"][capability].as_object().into_iter().flatten() {
                    let value = fill(text(value), source, member, &peers.join(","), &host, port);
                    env.push(format!("{name}={}", word(value)));
                }
            }
        }
        // An option has no process, so what its node changes lands on the blocks that use it.
        if provider["kind"] == "option" {
            env.extend(changed(node, provider));
        }
    }
    env.extend(changed(process.node, process.manifest));
    // The last word on a variable wins, so a setting replaces what a manifest wrote.
    let named = |line: &str| line.split('=').next().unwrap_or_default().to_string();
    let mut last: Vec<String> = Vec::new();
    for line in env {
        last.retain(|earlier| named(earlier) != named(&line));
        last.push(line);
    }
    last
}

/// The copy of a used node that a process talks to.
fn source<'a, 'b>(process: &Process, used: &str, processes: &'b [Process<'a>]) -> Option<&'b Process<'a>> {
    let mut copies = processes.iter().filter(|p| p.node["name"] == used);
    copies.clone().find(|p| p.host == process.host).or_else(|| copies.next())
}

/// The variables for the settings this node changes. Values were checked when the graph was taken.
fn changed(node: &Value, manifest: &Value) -> Vec<String> {
    manifest["settings"].as_array().into_iter().flatten()
        .filter(|setting| setting["env"].is_string())
        .filter_map(|setting| {
            let value = node["settings"].get(text(&setting["name"]))?;
            Some(format!("{}={}", text(&setting["env"]), word(setting_text(setting, value).ok()?)))
        })
        .collect()
}

/// The block's arguments, then those of the settings this node changes.
fn arguments(process: &Process) -> Vec<String> {
    let mut args: Vec<String> = list(&process.manifest["args"])
        .map(|arg| word(fill(arg, process, 1, "", &process.address, process.port)))
        .collect();
    for setting in process.manifest["settings"].as_array().into_iter().flatten().filter(|s| s["arg"].is_string()) {
        let value = process.node["settings"].get(text(&setting["name"]));
        if let Some(value) = value.and_then(|value| setting_text(setting, value).ok()) {
            args.push(text(&setting["arg"]).to_string());
            args.push(word(value));
        }
    }
    args
}

/// {port}, {grpc_port} and {index} name the provider; {dir} names the block being started.
fn source_or_self<'a>(source: &'a Process<'a>, own: &'a Process<'a>, template: &str) -> &'a Process<'a> {
    if template.contains("{dir}") { own } else { source }
}

/// The launch script for one host, or for this machine when the graph has no hosts.
fn script(nodes: &[Value], processes: &[Process], catalog: &[Value], host: &str, address: &str) -> String {
    let mine = || processes.iter().filter(|p| p.host == host);
    let mut out = String::from(
        "#!/usr/bin/env bash\n\
         # Written by TemporalStore Studio from the applied graph. For trusted machines on a private\n\
         # network: these services have no tenant isolation. Set TS_BIN to the built engine binaries.\n\
         set -euo pipefail\n\
         TS_BIN=\"${TS_BIN:-target/release}\"\n\
         RUN=\"${RUN:-./studio-run}\"\n\
         mkdir -p \"$RUN\"\n\
         \n\
         start() {  # name port health binary VAR=value... [-- argument...]\n\
         \x20 local name=$1 port=$2 health=$3 binary=$4; shift 4\n\
         \x20 local vars=(); while [ $# -gt 0 ] && [ \"$1\" != -- ]; do vars+=(\"$1\"); shift; done\n\
         \x20 [ $# -gt 0 ] && shift\n\
         \x20 env \"${vars[@]}\" \"$TS_BIN/$binary\" \"$@\" >\"$RUN/$name.log\" 2>&1 &\n\
         \x20 echo $! >\"$RUN/$name.pid\"\n\
         \x20 wait_for \"$name\" \"$port\" \"$health\" kill -0 \"$(cat \"$RUN/$name.pid\")\"\n\
         }\n\
         \n\
         container() {  # name port container_port health image VAR=value... [-- argument...]\n\
         \x20 local name=$1 port=$2 inside=$3 health=$4 image=$5; shift 5\n\
         \x20 local vars=(); while [ $# -gt 0 ] && [ \"$1\" != -- ]; do vars+=(-e \"$1\"); shift; done\n\
         \x20 [ $# -gt 0 ] && shift\n\
         \x20 docker run -d --name \"studio-$name\" -p \"$HOST:$port:$inside\" \"${NETWORK[@]}\" \"${vars[@]}\" \\\n\
         \x20   \"$image\" \"$@\" >/dev/null\n\
         \x20 wait_for \"$name\" \"$port\" \"$health\" docker inspect \"studio-$name\"\n\
         \x20 # Docker accepts connections on a published port before the program inside does.\n\
         \x20 sleep 2\n\
         \x20 [ \"$(docker inspect -f '{{.State.Running}}' \"studio-$name\")\" = true ] ||\n\
         \x20   { echo \"$name stopped; see docker logs studio-$name\" >&2; exit 1; }\n\
         }\n\
         \n\
         wait_for() {  # name port health command-that-fails-once-it-is-gone...\n\
         \x20 local name=$1 port=$2 health=$3; shift 3\n\
         \x20 for _ in $(seq 60); do\n\
         \x20   if [ \"$health\" = tcp ]; then (exec 3<>\"/dev/tcp/$HOST/$port\") 2>/dev/null && ok=1 || ok=\n\
         \x20   else curl -fsS \"http://$HOST:$port$health\" >/dev/null 2>&1 && ok=1 || ok=; fi\n\
         \x20   [ -n \"$ok\" ] && { echo \"$name up on $port\"; return; }\n\
         \x20   \"$@\" >/dev/null 2>&1 || break\n\
         \x20   sleep 1\n\
         \x20 done\n\
         \x20 echo \"$name did not become healthy; see $RUN or docker logs\" >&2; exit 1\n\
         }\n\n",
    );
    out.push_str(&format!("HOST={address}\n"));
    // Replication members prove themselves to each other with a token they all share.
    let secret = |p: &Process| list(&p.node["uses"]).any(|used| nodes.iter()
        .any(|n| n["name"] == used && (manifest(catalog, n).is_some_and(|m| m["gives"].to_string().contains("{secret}"))
            || list(&n["uses"]).any(|under| nodes.iter().any(|x| x["name"] == under
                && manifest(catalog, x).is_some_and(|m| m["gives"]["TS_META_ADMIN_TOKEN"].is_string()))))));
    if host.is_empty() {
        out.push_str("RAFT_TOKEN=\"$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \\n')\"\n");
    } else if mine().any(secret) {
        out.push_str("RAFT_TOKEN=\"${RAFT_TOKEN:?set the same RAFT_TOKEN on every host}\"\n");
    }
    // A block on another host has to be started there first.
    if !host.is_empty() {
        out.push_str("\nneed() {  # name address port: wait for a block started on another host\n\
                      \x20 echo \"waiting for $1 on $2:$3\"\n\
                      \x20 for _ in $(seq 600); do (exec 3<>\"/dev/tcp/$2/$3\") 2>/dev/null && return; sleep 1; done\n\
                      \x20 echo \"$1 is not reachable; run its launch script\" >&2; exit 1\n\
                      }\n\n");
    }
    // Containers that talk to each other on one host share a network.
    let network = mine().any(|p| list(&p.node["uses"]).any(|used| {
        mine().any(|other| other.node["name"] == used && linked(p.manifest, other.manifest))
    }));
    out.push_str(if network {
        "NETWORK=(--network studio)\ndocker network create studio >/dev/null 2>&1 || true\n\n"
    } else {
        "NETWORK=()\n\n"
    });
    let mut containers = Vec::new();
    let mut waited: Vec<&str> = Vec::new();
    for process in mine() {
        let manifest = process.manifest;
        for used in list(&process.node["uses"]) {
            let Some(other) = source(process, used, processes).filter(|other| other.host != host) else { continue };
            if !waited.contains(&other.name.as_str()) {
                out.push_str(&format!("need {} {} {}\n", other.name, other.address, other.port));
                waited.push(&other.name);
            }
        }
        let mut env = environment(process, nodes, processes, catalog).join(" ");
        let args = arguments(process);
        if !args.is_empty() {
            env = format!("{env} -- {}", args.join(" ")).trim_start().to_string();
        }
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
    // The metadata service keeps the graph it was started from, so it survives losing Studio.
    let metadata: Vec<&Process> = processes.iter()
        .filter(|p| list(&p.manifest["provides"]).any(|c| c == "metadata"))
        .collect();
    if metadata.first().is_some_and(|first| first.host == host) {
        let admin = if out.contains("TS_META_ADMIN_TOKEN=") { "$RAFT_TOKEN" } else { "" };
        let addresses: Vec<String> = metadata.iter().map(|p| format!("{}:{}", p.address, p.port)).collect();
        out.push_str(&store_graph(nodes, admin, &addresses));
    }
    out.push_str("\necho \"Stop with: kill \\$(cat $RUN/*.pid)\"\n");
    if !containers.is_empty() {
        let shared = if network { "; docker network rm studio" } else { "" };
        out.push_str(&format!("echo \"and: docker rm -f {}{shared}\"\n", containers.join(" ")));
    }
    out
}

/// Shell that writes the graph's nodes to the metadata service as the document `studio-graph`. Only
/// the leader takes the write, and a write names the version it replaces, which a refusal tells.
/// A metadata service without documents is warned about, not a failure.
fn store_graph(nodes: &[Value], admin: &str, addresses: &[String]) -> String {
    let body = json!({"infrastructure": nodes}).to_string();
    let request = json!({"name": "studio-graph", "body": body}).to_string();
    // The closing brace is printed after the version.
    let open = &request[..request.len() - 1];
    format!(r#"
GRAPH=$(cat <<'STUDIO_GRAPH'
{open}
STUDIO_GRAPH
)
ADMIN="{admin}"
store_graph() {{  # address...
  local version=0 address answer
  for _ in $(seq 20); do
    for address in "$@"; do
      answer=$(printf '%s,"if_version":%s}}' "$GRAPH" "$version" | curl -fsS ${{ADMIN:+-H "Authorization: Bearer $ADMIN"}} \
        -H 'Content-Type: application/json' --data-binary @- "http://$address/meta/documents" 2>/dev/null) || continue
      case $answer in
        *'"ok":true'*) echo "graph stored in the metaserver"; return ;;
        *'at version '*) version=$(printf '%s' "$answer" | grep -o 'at version [0-9]*' | grep -o '[0-9]*') ;;
      esac
    done
    sleep 1
  done
  echo "the graph was not stored in the metaserver" >&2
}}
store_graph {addresses}
"#, addresses = addresses.join(" "))
}

fn scrape_config(processes: &[Process], studio_port: u16) -> String {
    let mut out = format!(
        "global:\n  scrape_interval: 5s\nscrape_configs:\n  - job_name: studio\n    metrics_path: /admin/metrics\n    \
         authorization:\n      credentials_file: /etc/prometheus/studio-token\n    static_configs:\n      \
         - targets: ['127.0.0.1:{studio_port}']\n"
    );
    for process in processes.iter().filter(|p| p.manifest["metrics"].is_string()) {
        out.push_str(&format!(
            "  - job_name: {}\n    metrics_path: {}\n    static_configs:\n      - targets: ['{}:{}']\n",
            process.name, text(&process.manifest["metrics"]), process.address, process.port
        ));
        if !process.host.is_empty() {
            let zone = if process.zone.is_empty() { String::new() } else { format!(", zone: {}", process.zone) };
            out.push_str(&format!("        labels: {{host: {}{zone}}}\n", process.host));
        }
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
    let hosts = document["hosts"].as_array().unwrap_or(&empty);
    let processes = processes(nodes, hosts, catalog, studio_port);
    let skipped: Vec<Value> = nodes
        .iter()
        .filter_map(|node| {
            let reason = match manifest(catalog, node) {
                Some(found) if found["runnable"] != false || found["kind"] == "data" => return None,
                Some(found) => found["note"].clone(),
                None => json!("Its manifest is not loaded."),
            };
            Some(json!({"name": node["name"], "reason": reason}))
        })
        .collect();
    let services = document["services"].as_array().unwrap_or(&empty);
    let links = document["links"].as_array().unwrap_or(&empty);
    let board = serde_json::to_string_pretty(&dashboard(services, links, &processes)).unwrap_or_default();
    let mut answer = json!({"skipped": skipped, "placement": placement(nodes, hosts),
                            "findings": findings(nodes, hosts), "files": {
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
    }});
    // One script for this machine, or one for each host that has something to run.
    if hosts.is_empty() {
        answer["files"]["launch.sh"] = json!(script(nodes, &processes, catalog, "", "127.0.0.1"));
    }
    for host in hosts {
        let [name, address] = ["name", "address"].map(|field| text(&host[field]));
        if processes.iter().any(|p| p.host == name) {
            answer["files"][format!("launch-{name}.sh")] = json!(script(nodes, &processes, catalog, name, address));
        }
    }
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_use_case_is_a_graph_that_would_be_accepted() {
        for case in use_cases().as_array().unwrap() {
            if !case["nodes"].is_null() {
                normalize(&case["nodes"]).unwrap_or_else(|_| panic!("{} is refused", case["name"]));
            }
        }
    }
}
