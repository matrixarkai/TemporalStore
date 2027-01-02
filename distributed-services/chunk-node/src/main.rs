// SPDX-License-Identifier: Apache-2.0
//! A node that keeps objects as erasure-coded chunks. Which nodes form each chunk group is the
//! only placement record, and it lives in the metaserver: an object's group follows from its name,
//! so there is nothing to record per object. Every node watches the others and, when a member of a
//! group stays silent, rebuilds its chunks on another node and then changes the group.
//!
//! Limits: no authentication between nodes, objects up to 8 MiB held in memory, and a node that a
//! checker cannot reach is replaced even if others can reach it.
mod code;
mod net;

use net::{request, Reply};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Registered node addresses.
const NODES: &str = "chunk-nodes";
/// `{"k", "m", "groups": [[address, ...], ...]}`; a node's place in a group is its chunk's index.
const TABLE: &str = "chunk-table";
const GROUPS: usize = 8;
/// Written by `split_documents.py`: which metaserver group holds which names.
const PARTITION_MAP: &str = "0-partition-map";

struct Config {
    address: String,
    directory: PathBuf,
    metaservers: Vec<String>,
    token: Option<String>,
    k: usize,
    m: usize,
    down_after: u32,
    /// Nodes that must be registered before the first table is written.
    first_table_nodes: usize,
}

struct Node {
    config: Config,
    /// The last table read from the metaserver. Requests are served from it.
    table: Mutex<Option<Value>>,
}

fn setting(name: &str, fallback: &str) -> String {
    std::env::var(name).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| fallback.into())
}

fn plain(name: &str) -> bool {
    !name.is_empty() && name.len() <= 128 && !name.starts_with('.')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c))
}

fn group_of(name: &str, groups: usize) -> usize {
    // FNV-1a: the same on every node and in every build.
    let hash = name.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100000001b3));
    (hash % groups as u64) as usize
}

fn members(table: &Value, group: usize) -> Vec<String> {
    table["groups"][group].as_array().into_iter().flatten()
        .filter_map(|address| address.as_str().map(String::from))
        .collect()
}

impl Node {
    // The metaserver. Only its leader takes a write; each address is tried in turn.

    fn documents(&self, group: &[String]) -> Option<Value> {
        group.iter().find_map(|address| {
            let reply = request("GET", address, "/meta/documents", &[], self.config.token.as_deref()).ok()?;
            let answer = serde_json::from_slice::<Value>(&reply.body).ok()?;
            (answer["status"]["ok"] == true).then_some(answer)
        })
    }

    /// The metaserver group that holds a name, and its documents. The configured group is asked
    /// first: once names have been split off it, its partition map says where they went.
    fn holder(&self, name: &str) -> Option<(Vec<String>, Value)> {
        let first = self.documents(&self.config.metaservers)?;
        let elsewhere = first["documents"][PARTITION_MAP]["body"].as_str()
            .and_then(|body| serde_json::from_str::<Value>(body).ok())
            .and_then(|map| {
                let range = map["ranges"].as_array()?.iter()
                    .rfind(|range| name >= range["from"].as_str().unwrap_or_default())?;
                serde_json::from_value::<Vec<String>>(range["group"].clone()).ok()
            })
            // The map names the configured group by some or all of the same addresses.
            .filter(|group| !group.iter().any(|address| self.config.metaservers.contains(address)));
        match elsewhere {
            Some(group) => self.documents(&group).map(|answer| (group, answer)),
            None => Some((self.config.metaservers.clone(), first)),
        }
    }

    /// A document and its version; version 0 when there is none.
    fn document(&self, name: &str) -> Option<(Value, u64)> {
        let (_, answer) = self.holder(name)?;
        let found = &answer["documents"][name];
        let body = found["body"].as_str().and_then(|body| serde_json::from_str(body).ok());
        Some((body.unwrap_or(Value::Null), found["version"].as_u64().unwrap_or(0)))
    }

    /// Replace the version read; false when somebody else wrote first or no leader answered.
    fn store(&self, name: &str, body: &Value, version: u64) -> bool {
        let Some((group, _)) = self.holder(name) else { return false };
        let write = json!({"name": name, "body": body.to_string(), "if_version": version}).to_string();
        group.iter().any(|address| {
            request("POST", address, "/meta/documents", write.as_bytes(), self.config.token.as_deref())
                .ok()
                .and_then(|reply| serde_json::from_slice::<Value>(&reply.body).ok())
                .is_some_and(|answer| answer["status"]["ok"] == true)
        })
    }

    fn refresh(&self) -> Option<Value> {
        let (table, version) = self.document(TABLE)?;
        if version == 0 {
            return None;
        }
        let mut table = table;
        table["version"] = version.into();
        *self.table.lock().unwrap() = Some(table.clone());
        Some(table)
    }

    fn cached(&self) -> Option<Value> {
        self.table.lock().unwrap().clone()
    }

    // Keeping the table: register, create it once there are enough nodes, and replace the silent.

    fn tend(&self, misses: &mut HashMap<String, u32>) {
        let Some((registered, version)) = self.document(NODES) else { return };
        let mut nodes: BTreeSet<String> = serde_json::from_value(registered).unwrap_or_default();
        if !nodes.contains(&self.config.address) {
            nodes.insert(self.config.address.clone());
            self.store(NODES, &json!(nodes), version);
            return;
        }
        let Some(table) = self.refresh() else {
            let width = self.config.k + self.config.m;
            // A node that registers after this is in no group until one of theirs is lost.
            if nodes.len() >= width.max(self.config.first_table_nodes) {
                let all: Vec<&String> = nodes.iter().collect();
                let groups: Vec<Vec<&String>> =
                    (0..GROUPS).map(|g| (0..width).map(|i| all[(g + i) % all.len()]).collect()).collect();
                self.store(TABLE, &json!({"k": self.config.k, "m": self.config.m, "groups": groups}), 0);
            }
            return;
        };
        for address in nodes.iter().filter(|a| **a != self.config.address) {
            let up = request("GET", address, "/health", &[], None).is_ok_and(|reply| reply.code == 200);
            let missed = misses.entry(address.clone()).or_insert(0);
            *missed = if up { 0 } else { *missed + 1 };
        }
        let down = |address: &str| misses.get(address).is_some_and(|n| *n >= self.config.down_after);
        // One group at a time; the next tick takes the next.
        for group in 0..GROUPS {
            let held = members(&table, group);
            let Some(position) = held.iter().position(|a| down(a)) else { continue };
            // Every node chooses the same replacement: the one in the fewest groups.
            let load = |address: &String| (0..GROUPS).filter(|g| members(&table, *g).contains(address)).count();
            let Some(target) = nodes.iter()
                .filter(|a| !held.contains(a) && !down(a))
                .min_by_key(|a| (load(a), (*a).clone()))
            else {
                continue;
            };
            if self.rebuild(&table, group, position, target) {
                let mut changed = table.clone();
                changed["groups"][group][position] = target.clone().into();
                let version = table["version"].as_u64().unwrap_or(0);
                changed.as_object_mut().expect("a table is an object").remove("version");
                if self.store(TABLE, &changed, version) {
                    println!("group {group}: {} replaced by {target}", held[position]);
                }
                return;
            }
        }
    }

    /// Put onto `target` the chunk that the member at `position` held, for every object of the
    /// group. False when any could not be, so the group is left as it was and tried again.
    fn rebuild(&self, table: &Value, group: usize, position: usize, target: &str) -> bool {
        let held = members(table, group);
        let mut names = BTreeSet::new();
        let mut answered = 0;
        for (index, address) in held.iter().enumerate().filter(|(i, _)| *i != position) {
            let found = request("GET", address, &format!("/chunks/{group}"), &[], None)
                .ok()
                .filter(|reply| reply.code == 200)
                .and_then(|reply| serde_json::from_slice::<Vec<String>>(&reply.body).ok());
            match found {
                Some(found) => {
                    answered += 1;
                    names.extend(found);
                }
                None => println!("group {group}: member {index} did not list its chunks"),
            }
        }
        if answered < self.config.k {
            return false;
        }
        names.iter().all(|name| {
            let Some(object) = self.gather(&held, group, name) else { return false };
            let chunk = code::encode(&object, self.config.k, self.config.m).swap_remove(position);
            self.send_chunk(target, group, name, position, object.len(), &chunk, &table["version"])
        })
    }

    // Objects.

    fn send_chunk(&self, address: &str, group: usize, name: &str, index: usize, size: usize, chunk: &[u8],
                  version: &Value) -> bool {
        let mut body = vec![index as u8];
        body.extend((size as u64).to_be_bytes());
        body.extend(chunk);
        let path = format!("/chunk/{group}/{name}?table={}", version.as_u64().unwrap_or(0));
        request("PUT", address, &path, &body, None).is_ok_and(|reply| reply.code == 200)
    }

    /// The object, from whichever members answer.
    fn gather(&self, held: &[String], group: usize, name: &str) -> Option<Vec<u8>> {
        let mut found = Vec::new();
        let mut size = None;
        for (index, address) in held.iter().enumerate() {
            let Ok(reply) = request("GET", address, &format!("/chunk/{group}/{name}"), &[], None) else { continue };
            // A chunk says its own index; one left from an earlier place in the group is not used.
            if reply.code != 200 || reply.body.len() < 9 || usize::from(reply.body[0]) != index {
                continue;
            }
            let this = u64::from_be_bytes(reply.body[1..9].try_into().ok()?) as usize;
            if *size.get_or_insert(this) == this {
                found.push((index, reply.body[9..].to_vec()));
            }
            if found.len() == self.config.k {
                break;
            }
        }
        code::decode(&found, self.config.k, size?)
    }

    fn serve(&self, method: &str, path: &str, body: &[u8]) -> Reply {
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let chunk_path = |group: &str, name: &str| {
            let group: usize = group.parse().ok().filter(|g| *g < GROUPS)?;
            plain(name).then(|| (group, self.config.directory.join(group.to_string()).join(name)))
        };
        match (method, parts.as_slice()) {
            ("GET", ["health"]) => Reply::new(200, "ok"),
            ("GET", ["table"]) => match self.cached() {
                Some(table) => Reply::new(200, table.to_string()),
                None => Reply::new(503, "no chunk table yet"),
            },
            ("PUT", ["object", name]) if plain(name) => {
                let Some(table) = self.cached() else { return Reply::new(503, "no chunk table yet") };
                let group = group_of(name, GROUPS);
                let chunks = code::encode(body, self.config.k, self.config.m);
                let stored = members(&table, group).iter().zip(&chunks).enumerate()
                    .filter(|(i, (address, chunk))| {
                        self.send_chunk(address, group, name, *i, body.len(), chunk, &table["version"])
                    })
                    .count();
                // Every member, or the object would start out short of its redundancy.
                if stored == chunks.len() {
                    Reply::new(200, "stored")
                } else {
                    Reply::new(503, format!("only {stored} of {} chunks were stored", chunks.len()))
                }
            }
            ("GET", ["object", name]) if plain(name) => {
                let Some(table) = self.cached() else { return Reply::new(503, "no chunk table yet") };
                let group = group_of(name, GROUPS);
                match self.gather(&members(&table, group), group, name) {
                    Some(object) => Reply::new(200, object),
                    None => Reply::new(404, "not enough chunks"),
                }
            }
            ("PUT", ["chunk", group, name]) => {
                let Some((_, file)) = chunk_path(group, name) else { return Reply::new(400, "bad chunk name") };
                // A writer working from an older table could be writing to a node that has left.
                let theirs: u64 = query.strip_prefix("table=").and_then(|v| v.parse().ok()).unwrap_or(0);
                let mine = |table: Option<Value>| table.and_then(|t| t["version"].as_u64()).unwrap_or(0);
                if theirs != mine(self.cached()) && theirs != mine(self.refresh()) {
                    return Reply::new(409, "the chunk table changed");
                }
                let written = file.parent().is_some_and(|dir| fs::create_dir_all(dir).is_ok()) && {
                    let temporary = file.with_file_name(format!(".{name}"));
                    fs::write(&temporary, body).and_then(|()| fs::rename(&temporary, &file)).is_ok()
                };
                if written { Reply::new(200, "stored") } else { Reply::new(500, "could not write") }
            }
            ("GET", ["chunk", group, name]) => {
                match chunk_path(group, name).and_then(|(_, file)| fs::read(file).ok()) {
                    Some(bytes) => Reply::new(200, bytes),
                    None => Reply::new(404, "no such chunk"),
                }
            }
            ("GET", ["chunks", group]) => {
                let Some(group) = group.parse::<usize>().ok().filter(|g| *g < GROUPS) else {
                    return Reply::new(400, "bad group");
                };
                let names: Vec<String> = fs::read_dir(self.config.directory.join(group.to_string()))
                    .into_iter()
                    .flatten()
                    .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                    .filter(|name| plain(name))
                    .collect();
                Reply::new(200, json!(names).to_string())
            }
            _ => Reply::new(404, "not found"),
        }
    }
}

fn main() -> std::io::Result<()> {
    let number = |name: &str, fallback: &str| setting(name, fallback).parse::<usize>().unwrap_or(0);
    let endpoints = setting("TS_META_HTTP_ENDPOINTS", &setting("TS_META_ADDR", "127.0.0.1:17001"));
    let config = Config {
        address: setting("TS_CHUNK_BIND", "127.0.0.1:17300"),
        directory: PathBuf::from(setting("TS_CHUNK_DIR", "chunks")),
        metaservers: endpoints.split(',').map(|a| a.trim().to_string()).filter(|a| !a.is_empty()).collect(),
        token: std::env::var("TS_META_ADMIN_TOKEN").ok().filter(|t| !t.is_empty()),
        k: number("TS_CHUNK_DATA", "2"),
        m: number("TS_CHUNK_PARITY", "1"),
        down_after: number("TS_CHUNK_DOWN_AFTER_CHECKS", "5") as u32,
        first_table_nodes: number("TS_CHUNK_FIRST_TABLE_NODES", "0"),
    };
    if !(1..=16).contains(&config.k) || !(1..=8).contains(&config.m) || config.down_after == 0 {
        return Err(std::io::Error::other("TS_CHUNK_DATA is 1 to 16, TS_CHUNK_PARITY 1 to 8"));
    }
    fs::create_dir_all(&config.directory)?;
    let listener = TcpListener::bind(&config.address)?;
    let node = Arc::new(Node { config, table: Mutex::new(None) });
    let keeper = Arc::clone(&node);
    std::thread::spawn(move || {
        let mut misses = HashMap::new();
        loop {
            keeper.tend(&mut misses);
            std::thread::sleep(Duration::from_secs(1));
        }
    });
    for stream in listener.incoming().flatten() {
        let node = Arc::clone(&node);
        std::thread::spawn(move || net::answer(stream, |method, path, body| node.serve(method, path, body)));
    }
    Ok(())
}
