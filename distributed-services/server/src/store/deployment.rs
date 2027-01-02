// SPDX-License-Identifier: Apache-2.0
//! Several services and their links, reviewed as one plan and applied in one transaction.
//!
//! A document lists definitions to deploy and the complete set of links. Services it does
//! not list are left as they are; links it does not list are removed. A link is the same
//! link while its source, event, target and route are unchanged, so it keeps its ID and
//! delivery cursors, and no undelivered event is lost.
use super::{audit, definitions, links, rows, run, services, Store};
use crate::definition::validate;
use crate::infrastructure;
use crate::topology;
use crate::review::{check_link, compare, has_cycle, Definitions, BREAKING, REFUSED};
use crate::util::{now, python_json, sha256_hex, Fail};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use serde_json::{json, Value};

const MAX_SERVICES: usize = 100;
const MAX_LINKS: usize = 200;
const KEPT_PLANS: i64 = 100;
const ENDS: [&str; 4] = ["source", "event", "target", "route"];

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn same_ends(a: &Value, b: &Value) -> bool {
    ENDS.iter().all(|end| a[*end] == b[*end])
}

fn label(link: &Value) -> String {
    let [source, event, target, route] = ENDS.map(|end| text(&link[end]));
    format!("{source}.{event} to {target}{route}")
}

fn stored_nodes(db: &Connection) -> Result<Vec<Value>, Fail> {
    let found = rows(db, "SELECT name, block, uses, count, settings, hosts FROM infrastructure ORDER BY name", &[])?;
    Ok(found
        .into_iter()
        .map(|row| {
            let uses: Value = serde_json::from_str(text(&row["uses"])).unwrap_or_else(|_| json!([]));
            let mut node = json!({"name": row["name"], "block": row["block"], "uses": uses});
            // Present only when they differ from one copy with default settings, as in the document.
            if let Some(count) = row["count"].as_i64().filter(|count| *count > 1) {
                node["count"] = json!(count);
            }
            if let Some(settings) = row["settings"].as_str().and_then(|s| serde_json::from_str::<Value>(s).ok()) {
                node["settings"] = settings;
            }
            if let Some(hosts) = row["hosts"].as_str().and_then(|s| serde_json::from_str::<Value>(s).ok()) {
                node["hosts"] = hosts;
            }
            node
        })
        .collect())
}

fn stored_hosts(db: &Connection) -> Result<Vec<Value>, Fail> {
    let found = rows(db, "SELECT name, address, zone FROM hosts ORDER BY name", &[])?;
    Ok(found
        .into_iter()
        .map(|row| {
            let mut host = json!({"name": row["name"], "address": row["address"]});
            if row["zone"].is_string() {
                host["zone"] = row["zone"].clone();
            }
            host
        })
        .collect())
}

/// Changes whenever a service or link does, by whichever API made the change.
fn revision(db: &Connection) -> Result<String, Fail> {
    let active = rows(db, "SELECT name, version FROM active ORDER BY name", &[])?;
    let active: Vec<Value> = active.into_iter().map(Value::Object).collect();
    let mut state = vec![json!(active), json!(links(db, None)?)];
    let nodes = stored_nodes(db)?;
    if !nodes.is_empty() {
        state.push(json!(nodes));
    }
    let hosts = stored_hosts(db)?;
    if !hosts.is_empty() {
        state.push(json!({ "hosts": hosts }));
    }
    let state = Value::Array(state);
    Ok(format!("rev_{}", &sha256_hex(&python_json(&state, true))[..24]))
}

/// Definitions normalized and links with their mappings filled in.
fn normalize(db: &Connection, document: &Value) -> Result<Value, Fail> {
    let empty = Vec::new();
    let wanted = match &document["services"] {
        Value::Null => &empty,
        value => value.as_array().ok_or_else(|| Fail::invalid("services must be a list of definitions"))?,
    };
    // Required, so that leaving it out cannot remove every link.
    let wires = document["links"].as_array().ok_or_else(|| Fail::invalid("links must list every link to keep"))?;
    if wanted.len() > MAX_SERVICES || wires.len() > MAX_LINKS {
        return Err(Fail::invalid(format!("at most {MAX_SERVICES} services and {MAX_LINKS} links")));
    }
    let mut all = definitions(db)?;
    let mut listed = Definitions::new();
    for definition in wanted {
        let clean = validate(definition)?;
        let name = text(&clean["name"]).to_string();
        if listed.insert(name.clone(), clean.clone()).is_some() {
            return Err(Fail::invalid(format!("{name} is listed twice")));
        }
        all.insert(name, clean);
    }
    let mut clean_links: Vec<Value> = Vec::new();
    for wire in wires {
        if ENDS.iter().any(|end| !wire[*end].is_string()) {
            return Err(Fail::invalid("source, event, target and route must be text"));
        }
        let mut mapping = wire["mapping"].clone();
        if mapping.is_null() {
            let routes = all.get(text(&wire["target"])).and_then(|d| d["routes"].as_array());
            let found = routes.and_then(|r| r.iter().find(|r| r["path"] == wire["route"]));
            mapping = match found.and_then(|r| r["key"].as_str()) {
                Some(key) => json!({ key: "$key" }),
                None => json!({}),
            };
        }
        let link = json!({"source": wire["source"], "event": wire["event"], "target": wire["target"],
                          "route": wire["route"], "mapping": mapping});
        if let Some(problem) = check_link(&link, &all) {
            return Err(Fail::invalid(format!("link {}: {problem}", label(&link))));
        }
        if clean_links.iter().any(|other| same_ends(other, &link)) {
            return Err(Fail::invalid(format!("link {} is listed twice", label(&link))));
        }
        clean_links.push(link);
    }
    if has_cycle(&clean_links) {
        return Err(Fail::invalid("these links would let events travel in a circle"));
    }
    let mut clean = json!({"services": listed.into_values().collect::<Vec<_>>(), "links": clean_links});
    // Left out, the infrastructure stays as it is; listed, it is the complete set.
    if !document["infrastructure"].is_null() {
        clean["infrastructure"] = json!(infrastructure::normalize(&document["infrastructure"])?);
    }
    if !document["hosts"].is_null() {
        clean["hosts"] = json!(topology::normalize(&document["hosts"])?);
    }
    let (nodes, hosts) = after_applying(db, &clean)?;
    topology::check_nodes(&nodes, &hosts)?;
    Ok(clean)
}

/// The nodes and hosts that would be live once a normalized document is applied.
fn after_applying(db: &Connection, document: &Value) -> Result<(Vec<Value>, Vec<Value>), Fail> {
    let nodes = match document["infrastructure"].as_array() {
        Some(listed) => listed.clone(),
        None => stored_nodes(db)?,
    };
    let hosts = match document["hosts"].as_array() {
        Some(listed) => listed.clone(),
        None => stored_hosts(db)?,
    };
    Ok((nodes, hosts))
}

/// What applying a normalized document would change.
fn differences(db: &Connection, document: &Value) -> Result<Value, Fail> {
    let mut changes: Vec<Value> = Vec::new();
    let current = definitions(db)?;
    for definition in document["services"].as_array().into_iter().flatten() {
        let name = text(&definition["name"]);
        if current.get(name) == Some(definition) {
            continue;
        }
        let compared = compare(current.get(name), definition);
        for change in compared["changes"].as_array().into_iter().flatten() {
            let message = format!("{name}: {}", text(&change["text"]));
            changes.push(json!({"level": change["level"], "text": message}));
        }
    }
    let before = links(db, None)?;
    let after = document["links"].as_array().cloned().unwrap_or_default();
    for old in before.iter().filter(|old| !after.iter().any(|new| same_ends(old, new))) {
        let message = format!("link {} is removed; its undelivered events are dropped", label(old));
        changes.push(json!({"level": BREAKING, "text": message}));
    }
    for new in &after {
        match before.iter().find(|old| same_ends(old, new)) {
            None => changes.push(json!({"level": "compatible", "text": format!("link {} is added", label(new))})),
            Some(old) if old["mapping"] != new["mapping"] => {
                let message = format!("link {}: mapping changes", label(new));
                changes.push(json!({"level": "behavior_change", "text": message}));
            }
            Some(_) => {}
        }
    }
    if let Some(nodes) = document["infrastructure"].as_array() {
        changes.extend(infrastructure::differences(&stored_nodes(db)?, nodes, BREAKING));
    }
    let (nodes, hosts) = after_applying(db, document)?;
    changes.extend(infrastructure::moves(&stored_nodes(db)?, &stored_hosts(db)?, &nodes, &hosts, BREAKING));
    let has = |level: &str| changes.iter().any(|c| c["level"] == level);
    let verdict = [REFUSED, BREAKING, "behavior_change"].into_iter().find(|l| has(l)).unwrap_or("compatible");
    Ok(json!({"verdict": verdict, "changes": changes}))
}

/// Write a reviewed document. The caller holds the transaction.
fn write(db: &Connection, document: &Value) -> Result<(), Fail> {
    let current = definitions(db)?;
    for definition in document["services"].as_array().into_iter().flatten() {
        let name = text(&definition["name"]);
        if current.get(name) == Some(definition) {
            continue;
        }
        let found = rows(db, "SELECT MAX(version) AS v FROM services WHERE name=?", &[&name])?;
        let version = found[0]["v"].as_i64().unwrap_or(0) + 1;
        run(db, "INSERT INTO services VALUES(?,?,?,?)", &[&name, &version, &definition.to_string(), &now()])?;
        run(db, "INSERT OR REPLACE INTO active VALUES(?,?)", &[&name, &version])?;
        audit(db, "deploy", json!({"service": name, "version": version}))?;
    }
    let before = links(db, None)?;
    let after = document["links"].as_array().cloned().unwrap_or_default();
    for old in before.iter().filter(|old| !after.iter().any(|new| same_ends(old, new))) {
        let id = old["id"].as_i64().unwrap_or(0);
        run(db, "DELETE FROM links WHERE id=?", &[&id])?;
        run(db, "DELETE FROM cursors WHERE link_id=?", &[&id])?;
        audit(db, "link.delete", json!({"link_id": id}))?;
    }
    for new in &after {
        let [source, event, target, route] = ENDS.map(|end| text(&new[end]));
        let mapping = new["mapping"].to_string();
        match before.iter().find(|old| same_ends(old, new)) {
            None => {
                run(db, "INSERT INTO links(source, event, target, route, mapping, created_at) VALUES(?,?,?,?,?,?)",
                    &[&source, &event, &target, &route, &mapping, &now()])?;
                let id = db.last_insert_rowid();
                audit(db, "link.create",
                      json!({"link_id": id, "source": source, "event": event, "target": target}))?;
            }
            Some(old) if old["mapping"] != new["mapping"] => {
                let id = old["id"].as_i64().unwrap_or(0);
                run(db, "UPDATE links SET mapping=? WHERE id=?", &[&mapping, &id])?;
                audit(db, "link.update", json!({"link_id": id}))?;
            }
            Some(_) => {}
        }
    }
    if let Some(hosts) = document["hosts"].as_array() {
        if hosts != &stored_hosts(db)? {
            run(db, "DELETE FROM hosts", &[])?;
            for host in hosts {
                let [name, address] = ["name", "address"].map(|field| text(&host[field]));
                let zone = host["zone"].as_str();
                run(db, "INSERT INTO hosts(name, address, zone) VALUES(?,?,?)", &[&name, &address, &zone])?;
            }
            audit(db, "hosts.apply", json!({"hosts": hosts.len()}))?;
        }
    }
    if let Some(nodes) = document["infrastructure"].as_array() {
        if nodes != &stored_nodes(db)? {
            run(db, "DELETE FROM infrastructure", &[])?;
            for node in nodes {
                let [name, block] = ["name", "block"].map(|field| text(&node[field]));
                let uses = node["uses"].to_string();
                let count = node["count"].as_i64().unwrap_or(1);
                let settings = node.get("settings").map(Value::to_string);
                let hosts = node.get("hosts").map(Value::to_string);
                run(db, "INSERT INTO infrastructure(name, block, uses, count, settings, hosts) VALUES(?,?,?,?,?,?)",
                    &[&name, &block, &uses, &count, &settings, &hosts])?;
            }
            audit(db, "infrastructure.apply", json!({"blocks": nodes.len()}))?;
        }
    }
    Ok(())
}

impl Store {
    /// The live services and links, in the shape `plan_graph` accepts.
    pub fn graph_document(&self) -> Result<Value, Fail> {
        let db = self.db();
        let all: Vec<Value> = services(&db)?.into_iter().map(|s| s["definition"].clone()).collect();
        let wires: Vec<Value> = links(&db, None)?
            .into_iter()
            .map(|l| json!({"id": l["id"], "source": l["source"], "event": l["event"], "target": l["target"],
                            "route": l["route"], "mapping": l["mapping"]}))
            .collect();
        let mut document = json!({"revision": revision(&db)?, "services": all, "links": wires,
                                  "infrastructure": stored_nodes(&db)?});
        let hosts = stored_hosts(&db)?;
        if !hosts.is_empty() {
            document["hosts"] = json!(hosts);
        }
        Ok(document)
    }

    /// Say what a document would change, and store it so exactly that can be applied.
    pub fn plan_graph(&self, document: &Value) -> Result<Value, Fail> {
        let db = self.db();
        let base = revision(&db)?;
        if document["base_revision"] != base.as_str() {
            return Err(Fail::invalid(format!("base_revision is not the live revision, {base}; read it again")));
        }
        let clean = normalize(&db, document)?;
        let mut result = differences(&db, &clean)?;
        let id = format!("graph_{}", &sha256_hex(&python_json(&json!([base, clean]), true))[..24]);
        run(&db, "INSERT OR REPLACE INTO graph_plans(id, base, document, created_at) VALUES(?,?,?,?)",
            &[&id, &base, &clean.to_string(), &now()])?;
        run(&db, "DELETE FROM graph_plans WHERE rowid <= (SELECT MAX(rowid) FROM graph_plans) - ?",
            &[&KEPT_PLANS])?;
        let (nodes, hosts) = after_applying(&db, &clean)?;
        result["values"] = infrastructure::filled(&nodes);
        if !hosts.is_empty() {
            result["placement"] = infrastructure::placement(&nodes, &hosts);
            result["findings"] = json!(infrastructure::findings(&nodes, &hosts));
        }
        result["plan_id"] = json!(id);
        result["base_revision"] = json!(base);
        Ok(result)
    }

    /// Apply a stored plan, all of it or none of it. Repeating a successful apply answers
    /// with the same revision while nothing else has changed since.
    pub fn apply_graph(&self, id: &Value, allow_breaking: bool) -> Result<String, Fail> {
        let unknown = || Fail::invalid("unknown plan_id; plan again");
        let id = id.as_str().ok_or_else(unknown)?;
        let db = self.db();
        // Dropping the transaction on any early return rolls every write back.
        let transaction = Transaction::new_unchecked(&db, TransactionBehavior::Immediate)?;
        let found = rows(&transaction, "SELECT base, document, applied FROM graph_plans WHERE id=?", &[&id])?;
        let plan = found.into_iter().next().ok_or_else(unknown)?;
        let live = revision(&transaction)?;
        if plan["applied"] == live.as_str() {
            return Ok(live);
        }
        if plan["base"] != live.as_str() {
            return Err(Fail::invalid("the graph changed since this plan was made; plan again"));
        }
        let document: Value = serde_json::from_str(text(&plan["document"])).map_err(|_| unknown())?;
        let result = differences(&transaction, &document)?;
        let blocking: Vec<&str> = result["changes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|c| c["level"] == REFUSED || (c["level"] == BREAKING && !allow_breaking))
            .map(|c| text(&c["text"]))
            .collect();
        if !blocking.is_empty() {
            let hint = if result["verdict"] == REFUSED {
                "deploy it under a new name"
            } else {
                "allow breaking changes to apply"
            };
            return Err(Fail::invalid(format!("{}. {hint}", blocking.join("; "))));
        }
        write(&transaction, &document)?;
        let applied = revision(&transaction)?;
        run(&transaction, "UPDATE graph_plans SET applied=? WHERE id=?", &[&applied, &id])?;
        // The values are kept with the record: a block's defaults may differ later.
        let values = infrastructure::filled(&stored_nodes(&transaction)?);
        audit(&transaction, "graph.apply", json!({"plan_id": id, "revision": applied, "values": values}))?;
        transaction.commit()?;
        Ok(applied)
    }
}
