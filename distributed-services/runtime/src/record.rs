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
    json!(["record", service, tenant, key]).to_string()
}

impl Runtime {
    fn load(&self, key: &str) -> Result<Option<Record>, Failure> {
        match self.execute(Command::StringGet { key: key.to_string() })? {
            CommandResponse::Bytes { value: Some(bytes) } => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|error| Failure::internal(format!("unreadable record: {error}"))),
            CommandResponse::Bytes { value: None } => Ok(None),
            _ => Err(Failure::internal("unexpected StringGet response")),
        }
    }

    pub(super) fn get(&mut self, request: Get) -> Result<Value, Failure> {
        let key = storage_key(&request.service, &request.tenant, &request.key);
        Ok(match self.load(&key)? {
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
        let key = storage_key(&request.service, &request.tenant, &request.key);
        let Some(mut record) = self.load(&key)? else {
            return Ok(json!({"removed": 0}));
        };
        let before = record.outbox.len();
        record.outbox.retain(|event| event.seq > request.upto);
        let removed = before - record.outbox.len();
        if removed > 0 {
            let bytes = serde_json::to_vec(&record).map_err(|error| Failure::internal(error.to_string()))?;
            self.execute(Command::StringSet { key, value: bytes })?;
        }
        Ok(json!({"removed": removed}))
    }

    pub(super) fn apply(&mut self, request: Apply) -> Result<Value, Failure> {
        if request.key.is_empty() || request.request_id.is_empty() || request.ops.is_empty() {
            return Err(Failure::invalid("missing key, request ID or operations"));
        }
        let key = storage_key(&request.service, &request.tenant, &request.key);
        let mut record = self.load(&key)?.unwrap_or_else(|| Record {
            value: request.initial,
            ..Record::default()
        });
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
            return Ok(json!({"receipt": stored.receipt, "duplicate": true}));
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
                    if window.start_ms != start_ms {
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
            return Ok(json!({"receipt": receipt, "duplicate": false}));
        }
        let mut event = None;
        if status == 200 {
            record.value = value;
            record.limits = limits;
            if let Some(name) = request.event {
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
            fingerprint: request.fingerprint,
            at_ms: now,
            receipt: receipt.clone(),
        });
        while record.receipts.len() > request.dedup_max.max(1) {
            record.receipts.pop_front();
        }
        let bytes = serde_json::to_vec(&record).map_err(|error| Failure::internal(error.to_string()))?;
        self.execute(Command::StringSet { key, value: bytes })?;
        Ok(json!({"receipt": receipt, "duplicate": false}))
    }
}
