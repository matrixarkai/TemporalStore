// SPDX-License-Identifier: Apache-2.0
//! Keyed state with replay-safe mutations.
//!
//! Value, limit windows, receipts and outbox live in one record, so a single
//! engine write publishes all of them or none of them.
use super::{Failure, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use temporalstore_rust::{Command, CommandResponse};

const OUTBOX_MAX: usize = 100;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Reserve { amount: i64 },
    Put { amount: i64 },
    Increment { amount: i64 },
    /// Admit `amount` units if the current fixed window stays within `max`.
    Limit { amount: i64, max: i64, window_ms: u64 },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Apply {
    service: String,
    tenant: String,
    key: String,
    route: String,
    request_id: String,
    /// Hash of what the caller sent; a reused request ID must match it.
    fingerprint: String,
    initial: i64,
    ops: Vec<Op>,
    event: Option<String>,
    /// Kept on the event, so a delivery stays in the trace of the request that caused it.
    #[serde(default)]
    trace: Option<String>,
    now_ms: u64,
    dedup_max: usize,
    dedup_ttl_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Get {
    service: String,
    tenant: String,
    key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    service: String,
    tenant: String,
    key: String,
    /// Remove outbox events up to and including this sequence number.
    upto: u64,
}

#[derive(Serialize, Deserialize, Clone)]
struct Receipt {
    status: u16,
    value: i64,
    event: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    token: String,
    fingerprint: String,
    at_ms: u64,
    receipt: Receipt,
}

#[derive(Serialize, Deserialize, Clone, Copy)]
struct Window {
    start_ms: u64,
    used: i64,
}

#[derive(Serialize, Deserialize)]
struct Event {
    seq: u64,
    name: String,
    request_id: String,
    at_ms: u64,
    #[serde(default)]
    trace: Option<String>,
}

#[derive(Serialize, Deserialize, Default)]
struct Record {
    value: i64,
    limits: BTreeMap<String, Window>,
    receipts: VecDeque<Stored>,
    outbox: VecDeque<Event>,
    next_seq: u64,
}

/// JSON tuple encoding keeps separators inside customer identifiers unambiguous.
fn storage_key(service: &str, tenant: &str, key: &str) -> String {
    json!(["versioned", service, tenant, key]).to_string()
}

/// Where records were kept, as plain strings, before they carried a version.
fn unversioned_key(service: &str, tenant: &str, key: &str) -> String {
    json!(["record", service, tenant, key]).to_string()
}

const DATA: &str = "data";
const VERSION: &str = "version";
/// Another writer moving the same record this many times in a row is not contention to wait out.
const ATTEMPTS: usize = 16;

/// The protobuf timestamp the engine compares, with the version as its seconds.
fn version_bytes(version: i64) -> Vec<u8> {
    let mut bytes = vec![0x08];
    let mut rest = version as u64;
    while rest >= 0x80 {
        bytes.push(rest as u8 | 0x80);
        rest >>= 7;
    }
    bytes.push(rest as u8);
    bytes
}

fn parse_version(bytes: &[u8]) -> Option<i64> {
    let (&0x08, rest) = bytes.split_first()? else { return None };
    let mut value = 0u64;
    for (index, byte) in rest.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            return i64::try_from(value).ok();
        }
    }
    None
}

fn decode(bytes: &[u8]) -> Result<Record, Failure> {
    serde_json::from_slice(bytes).map_err(|error| Failure::internal(format!("unreadable record: {error}")))
}

fn contended() -> Failure {
    Failure::internal("the record kept changing under this write; retry with the same request_id")
}

impl Runtime {
    /// The record and the version it was read at; version 0 has never been written as versioned.
    fn load(&self, service: &str, tenant: &str, key: &str) -> Result<(Option<Record>, i64), Failure> {
        let command = Command::HashMultiGet {
            key: storage_key(service, tenant, key),
            fields: vec![DATA.to_string(), VERSION.to_string()],
        };
        let CommandResponse::Values { values } = self.execute(command)? else {
            return Err(Failure::internal("unexpected HashMultiGet response"));
        };
        if let [Some(data), Some(version)] = values.as_slice() {
            let version = parse_version(version).ok_or_else(|| Failure::internal("unreadable record version"))?;
            return Ok((Some(decode(data)?), version));
        }
        match self.execute(Command::StringGet { key: unversioned_key(service, tenant, key) })? {
            CommandResponse::Bytes { value: Some(bytes) } => Ok((Some(decode(&bytes)?), 0)),
            CommandResponse::Bytes { value: None } => Ok((None, 0)),
            _ => Err(Failure::internal("unexpected StringGet response")),
        }
    }

    /// Write only if the record is still at `read_version`. The engine compares and writes in one
    /// command, so two writers cannot both succeed from the same read.
    fn save(&self, service: &str, tenant: &str, key: &str, record: &Record, read_version: i64) -> Result<bool, Failure> {
        let next = read_version + 1;
        let data = serde_json::to_vec(record).map_err(|error| Failure::internal(error.to_string()))?;
        let command = Command::HashMultiSetIfTimestampOlder {
            key: storage_key(service, tenant, key),
            timestamp_field: VERSION.to_string(),
            timestamp_seconds: next,
            timestamp_nanos: 0,
            ttl_ms: None,
            entries: vec![(DATA.to_string(), data), (VERSION.to_string(), version_bytes(next))],
        };
        match self.execute(command)? {
            CommandResponse::Integer { value } => Ok(value == 1),
            _ => Err(Failure::internal("unexpected conditional write response")),
        }
    }

    pub(super) fn get(&mut self, request: Get) -> Result<Value, Failure> {
        Ok(match self.load(&request.service, &request.tenant, &request.key)?.0 {
            None => json!({"exists": false}),
            Some(record) => json!({
                "exists": true,
                "value": record.value,
                "receipts": record.receipts.len(),
                "limits": record.limits,
                "events": record.outbox,
            }),
        })
    }

    pub(super) fn ack(&mut self, request: Ack) -> Result<Value, Failure> {
        let Ack { service, tenant, key, upto } = &request;
        for _ in 0..ATTEMPTS {
            let (Some(mut record), version) = self.load(service, tenant, key)? else {
                return Ok(json!({"removed": 0}));
            };
            let before = record.outbox.len();
            record.outbox.retain(|event| event.seq > *upto);
            let removed = before - record.outbox.len();
            if removed == 0 || self.save(service, tenant, key, &record, version)? {
                return Ok(json!({"removed": removed}));
            }
        }
        Err(contended())
    }

    pub(super) fn apply(&mut self, request: Apply) -> Result<Value, Failure> {
        if request.key.is_empty() || request.request_id.is_empty() || request.ops.is_empty() {
            return Err(Failure::invalid("missing key, request ID or operations"));
        }
        let (service, tenant, key) = (&request.service, &request.tenant, &request.key);
        for _ in 0..ATTEMPTS {
            let (stored, version) = self.load(service, tenant, key)?;
            let record = stored.unwrap_or_else(|| Record { value: request.initial, ..Record::default() });
            let (answer, changed) = mutate(record, &request)?;
            match changed {
                Some(record) if !self.save(service, tenant, key, &record, version)? => continue,
                _ => return Ok(answer),
            }
        }
        Err(contended())
    }
}

/// The answer to `request` against `record`, and the record to store if it changed.
fn mutate(mut record: Record, request: &Apply) -> Result<(Value, Option<Record>), Failure> {
        let now = request.now_ms;
        record
            .receipts
            .retain(|stored| stored.at_ms.saturating_add(request.dedup_ttl_ms) > now);
        let token = json!([request.route, request.request_id]).to_string();
        if let Some(stored) = record.receipts.iter().find(|stored| stored.token == token) {
            if stored.fingerprint != request.fingerprint {
                return Err(Failure {
                    code: "fingerprint_mismatch",
                    message: "request_id was already used with a different body".into(),
                });
            }
            return Ok((json!({"receipt": stored.receipt, "duplicate": true}), None));
        }

        let mut value = record.value;
        let mut limits = record.limits.clone();
        let mut status = 200;
        for (index, op) in request.ops.iter().enumerate() {
            match *op {
                Op::Reserve { amount } | Op::Increment { amount } if amount <= 0 => {
                    return Err(Failure::invalid("expected a positive quantity"));
                }
                Op::Reserve { amount } if amount > value => status = 409,
                Op::Reserve { amount } => value -= amount,
                Op::Put { amount } => value = amount,
                Op::Increment { amount } => {
                    value = value
                        .checked_add(amount)
                        .ok_or_else(|| Failure::invalid("integer overflow"))?;
                }
                Op::Limit { amount, max, window_ms } => {
                    if amount <= 0 || window_ms == 0 {
                        return Err(Failure::invalid("limit needs a positive amount and window"));
                    }
                    let start_ms = now - now % window_ms;
                    let window = limits
                        .entry(format!("{}#{index}", request.route))
                        .or_insert(Window { start_ms, used: 0 });
                    // Only a later window resets: a writer with a slow clock must not reopen one.
                    if start_ms > window.start_ms {
                        *window = Window { start_ms, used: 0 };
                    }
                    if amount > max.saturating_sub(window.used) {
                        status = 429;
                    } else {
                        window.used += amount;
                    }
                }
            }
            if status != 200 {
                break;
            }
        }
        // A limit rejection is not remembered: the same request may succeed in
        // the next window.
        if status == 429 {
            let receipt = Receipt { status, value: record.value, event: None };
            return Ok((json!({"receipt": receipt, "duplicate": false}), None));
        }
        let mut event = None;
        if status == 200 {
            record.value = value;
            record.limits = limits;
            if let Some(name) = request.event.clone() {
                record.next_seq += 1;
                record.outbox.push_back(Event {
                    seq: record.next_seq,
                    name: name.clone(),
                    request_id: request.request_id.clone(),
                    at_ms: now,
                    trace: request.trace.clone(),
                });
                while record.outbox.len() > OUTBOX_MAX {
                    record.outbox.pop_front();
                }
                event = Some(name);
            }
        }
        let receipt = Receipt { status, value: record.value, event };
        record.receipts.push_back(Stored {
            token,
            fingerprint: request.fingerprint.clone(),
            at_ms: now,
            receipt: receipt.clone(),
        });
        while record.receipts.len() > request.dedup_max.max(1) {
            record.receipts.pop_front();
        }
        Ok((json!({"receipt": receipt, "duplicate": false}), Some(record)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime(name: &str) -> (Runtime, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!("tsstudio-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        (Runtime::open(&root).expect("open"), root)
    }

    fn of(value: i64) -> Record {
        Record { value, ..Record::default() }
    }

    #[test]
    fn only_one_of_two_writers_from_the_same_read_succeeds() {
        let (runtime, root) = runtime("cas");
        let (first, second) = (
            runtime.load("s", "t", "k").unwrap().1,
            runtime.load("s", "t", "k").unwrap().1,
        );
        assert!(runtime.save("s", "t", "k", &of(1), first).unwrap());
        assert!(!runtime.save("s", "t", "k", &of(2), second).unwrap());
        // Past one byte of varint, where an encoding mistake would show.
        for _ in 0..200 {
            let version = runtime.load("s", "t", "k").unwrap().1;
            assert!(runtime.save("s", "t", "k", &of(version), version).unwrap());
            assert!(!runtime.save("s", "t", "k", &of(-1), version).unwrap());
        }
        let (record, version) = runtime.load("s", "t", "k").unwrap();
        assert_eq!((record.unwrap().value, version), (200, 201));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_record_written_before_versions_is_read_and_carried_over() {
        let (runtime, root) = runtime("carry");
        let value = serde_json::to_vec(&of(7)).unwrap();
        runtime
            .execute(Command::StringSet { key: unversioned_key("s", "t", "k"), value })
            .unwrap();
        let (record, version) = runtime.load("s", "t", "k").unwrap();
        assert_eq!((record.unwrap().value, version), (7, 0));
        assert!(runtime.save("s", "t", "k", &of(8), 0).unwrap());
        assert_eq!(runtime.load("s", "t", "k").unwrap().0.unwrap().value, 8);
        std::fs::remove_dir_all(root).unwrap();
    }
}
