// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! High-level `/context/*` routing for the service proxy (the "direct network
//! path"), split fast-ack / batched:
//!
//! * `POST /context/ingest`  -- FAST raw store. Each message is written as a
//!   lightweight `raw_event` hash record via the datanode's `/ingest/batch`
//!   (a plain command store, ~3ms), with NO inline extraction. This is the hot
//!   path `/v1/ingest` uses so ingest QPS is bounded by a raw write, not by
//!   embedding + summary generation (~218ms).
//! * `POST /context/extract` -- BATCHED extraction. Builds a
//!   `ContextIngestExtractRequest` and forwards to the datanode's
//!   `/context/ingest_extract` (full node/event/summary/embedding fanout). Used
//!   on commit / finalize. When the request carries no messages/sources it reads
//!   the buffered `raw_event` records back (HGETALL over `/execute`) and extracts
//!   those, then clears the buffer.
//! * `POST /context/retrieve` -- forwards a `ContextRetrieveRequest`.
//!
//! In every case the proxy computes `tenant_hash` + `shard_id` reusing the SAME
//! routing `/execute` uses (`crate::client::shard_id_for_key`) and looks up the
//! owning datanode through the metaserver topology. The `/v1` gateway sends raw
//! identifiers only -- the proxy owns all hashing.
use std::borrow::Cow;
use std::fmt::Write as _;
use super::*;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::client::shard_id_for_key;
use crate::http::{post_json_with_options, request_bytes_with_options};
use crate::types::{Command, CommandResponse, ExecuteRequest, ExecuteResponse};

/// Tenant scope carried in a high-level `/context/*` request. The proxy owns
/// hashing; callers (the `/v1` gateway) send raw identifiers only.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ProxyContextScope {
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default)]
    pub account_id: String,
    // Reserved for future user-scoped routing; accepted on the wire today so the
    // gateway can forward it unchanged, but tenant hashing keys on account+tenant.
    #[allow(dead_code)]
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub session_id: String,
}

/// Deserialises `Option<String>`-shaped JSON while still pointing at the body.
///
/// `#[serde(borrow)]` borrows a bare `Cow<'a, str>`, but NOT one inside an `Option`: serde's own
/// `Deserialize` for `Option<T>` delegates to `T`, and that path always allocates. A titled
/// message therefore copied its title out of the body even though every other field pointed at
/// it. `a_message_borrows_the_body_unless_it_needs_unescaping` asserts both arms of this too.
///
/// `null` and an absent field both stay `None`, which is what `Option` accepted before.
fn optional_borrowed_str<'de: 'a, 'a, D>(deserializer: D) -> Result<Option<Cow<'a, str>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Inner<'a>(std::marker::PhantomData<&'a ()>);

    impl<'de: 'a, 'a> serde::de::Visitor<'de> for Inner<'a> {
        type Value = Cow<'a, str>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string")
        }

        /// The whole point: the body outlives the request, so this hands back a pointer into it.
        fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E> {
            Ok(Cow::Borrowed(value))
        }

        /// Reached when the string needed unescaping, so there is nothing in the body to point at.
        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Cow::Owned(value.to_string()))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
            Ok(Cow::Owned(value))
        }
    }

    struct Outer<'a>(std::marker::PhantomData<&'a ()>);

    impl<'de: 'a, 'a> serde::de::Visitor<'de> for Outer<'a> {
        type Value = Option<Cow<'a, str>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string or null")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            deserializer
                .deserialize_str(Inner(std::marker::PhantomData))
                .map(Some)
        }
    }

    deserializer.deserialize_option(Outer(std::marker::PhantomData))
}

/// One inbound message, borrowed from the request body.
///
/// `Cow` rather than `String`: serde hands back a borrow of the body whenever the JSON string
/// needs no unescaping, which is the ordinary case, and falls back to an owned copy when it
/// does. Every message used to cost two allocations here -- role and content -- before the
/// proxy looked at it.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ProxyContextMessage<'a> {
    #[serde(default, borrow)]
    pub role: Cow<'a, str>,
    #[serde(default, borrow)]
    pub content: Cow<'a, str>,
    #[serde(default)]
    pub timestamp_ms: Option<u64>,
    #[serde(default, borrow, deserialize_with = "optional_borrowed_str")]
    pub title: Option<Cow<'a, str>>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ProxyContextIngestRequest<'a> {
    #[serde(default)]
    pub scope: ProxyContextScope,
    #[serde(default, borrow)]
    pub messages: Vec<ProxyContextMessage<'a>>,
    /// Pre-shaped low-level sources (`ContextExtractRequest` json). `shard_id`
    /// and `tenant_hash` are re-stamped by the proxy.
    #[serde(default)]
    pub sources: Vec<Value>,
    /// Alias for `sources` accepted from `/v1` callers who post `records`.
    #[serde(default)]
    pub records: Vec<Value>,
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub start_time_ms: u64,
    #[serde(default)]
    pub end_time_ms: u64,
    #[serde(default)]
    pub max_events: Option<usize>,
    #[serde(default)]
    pub provider: Option<Value>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ProxyContextRetrieveRequest {
    #[serde(default)]
    pub scope: ProxyContextScope,
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub start_time_ms: u64,
    #[serde(default)]
    pub end_time_ms: u64,
    #[serde(default)]
    pub max_events: Option<usize>,
    #[serde(default)]
    pub node_hashes: Vec<u64>,
    #[serde(default)]
    pub provider: Option<Value>,
    /// Forward retrieval diagnostics only when the caller explicitly requests them.
    #[serde(default)]
    pub include_debug: bool,
}

/// Scope hash used for context tenancy. Matches the Python control-plane
/// `identity_hashes` (`tools/matrixark_mcp_core_identity.py`): the low 8 bytes
/// of `sha256("{account_id}:{tenant_id}")`, masked to a positive i63.
pub(super) fn context_tenant_hash(scope: &ProxyContextScope) -> u64 {
    let account_id = if scope.account_id.is_empty() {
        "acct_local"
    } else {
        scope.account_id.as_str()
    };
    let tenant_id = if scope.tenant_id.is_empty() {
        "tenant_local_agent"
    } else {
        scope.tenant_id.as_str()
    };
    stable_scope_hash(&format!("{account_id}:{tenant_id}"))
}

pub(super) fn stable_scope_hash(value: &str) -> u64 {
    let digest = Sha256::digest(value.as_bytes());
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    u64::from_be_bytes(bytes) & 0x7FFF_FFFF_FFFF_FFFF
}

fn wide_window_end(now: u64) -> u64 {
    now.saturating_add(86_400_000)
}

fn scope_session(scope: &ProxyContextScope) -> &str {
    // Borrowed, not owned. Every caller uses this as a `&str` -- `rawlog_key` takes one, the rest
    // interpolate it or pass it on -- so the `String` existed only to be pointed at: a clone of
    // the caller's session id, or a fresh allocation of the constant "default", once per context
    // request.
    if scope.session_id.is_empty() {
        "default"
    } else {
        &scope.session_id
    }
}

/// The retrieve request as it goes on the wire, borrowed from the caller's own request.
///
/// ALPHABETICAL, and that is load-bearing. `json!` renders through a `serde_json::Map`, which is a
/// `BTreeMap`, so its output is key-sorted; a serde struct renders in DECLARATION order. Declaring
/// these out of order changes the bytes this proxy sends. The optional two are skipped when absent,
/// which is what `json!` did by only inserting them when present.
#[derive(serde::Serialize)]
struct RetrievePayload<'a> {
    end_time_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    include_debug: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_events: Option<usize>,
    node_hashes: &'a [u64],
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<&'a Value>,
    query: &'a str,
    shard_id: ShardId,
    start_time_ms: u64,
    tenant_hash: u64,
}

/// Buffer key holding the per-scope `raw_event` records awaiting extraction.
fn rawlog_key(tenant_hash: u64, session: &str) -> String {
    // Sized up front rather than left to `format!`, which grows into its buffer. A u64 is at
    // most 20 digits, and the two literals are 15 and 1.
    let mut key = String::with_capacity(16 + 20 + 1 + session.len());
    key.push_str("context:rawlog:");
    push_fixed_width(&mut key, tenant_hash, 0);
    key.push(':');
    key.push_str(session);
    key
}

/// Append `value` zero-padded to `width`, the way `{value:0width$}` would.
///
/// Fixed width is what makes lexicographic order equal arrival order for these keys, so the
/// padding is part of the contract rather than cosmetic.
fn push_fixed_width(out: &mut String, value: u64, width: usize) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    let mut rest = value;
    loop {
        i -= 1;
        buf[i] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    let digits = &buf[i..];
    for _ in digits.len()..width {
        out.push('0');
    }
    // ASCII digits by construction.
    out.push_str(std::str::from_utf8(digits).unwrap_or("0"));
}

fn source_from_fields(
    shard_id: ShardId,
    tenant_hash: u64,
    source_id: String,
    title: String,
    body: String,
    timestamp_ms: u64,
) -> Value {
    json!({
        "shard_id": shard_id,
        "tenant_hash": tenant_hash,
        "source_kind": "chat",
        "source_id": source_id,
        "title": title,
        "body": body,
        "timestamp_ms": timestamp_ms,
    })
}

/// One chat source, borrowed from the request that already owns every part.
///
/// Fields are declared ALPHABETICALLY on purpose. `json!` renders through a `serde_json::Map`,
/// which is a `BTreeMap` and therefore key-sorted; a serde struct renders in declaration order.
/// Declaring these out of order would move the bytes on the wire without changing the value, so
/// `a_chat_source_is_the_same_bytes_either_way` compares the two renderings byte for byte.
#[derive(serde::Serialize)]
pub(super) struct ChatSource<'a> {
    body: &'a str,
    shard_id: ShardId,
    source_id: &'a str,
    source_kind: &'static str,
    tenant_hash: u64,
    timestamp_ms: u64,
    title: &'a str,
}

/// The prefix every chat source id in one request shares.
///
/// `format!` sizes its buffer from the literal parts and grows as it writes, so building each
/// id with it costs about two allocations. The tenant hash and session are the same for every
/// message, so the prefix is built once and each id reserves room for its index on top: one
/// allocation per id. `the_chat_source_ids_are_what_format_produced` holds the result to the
/// exact bytes `format!` produced, because these ids are stored and read back.
fn chat_id_prefix(tenant_hash: u64, session: &str) -> String {
    // "chat:" plus a u64 at its widest, plus the two separators.
    let mut prefix = String::with_capacity(27 + session.len());
    let _ = write!(prefix, "chat:{tenant_hash}:{session}:");
    prefix
}

/// One chat source id: the shared prefix followed by the message index.
fn chat_id_at(prefix: &str, idx: usize) -> String {
    let mut id = String::with_capacity(prefix.len() + 8);
    id.push_str(prefix);
    let _ = write!(id, "{idx}");
    id
}

/// Builds a borrowed chat source. Mirrors `source_from_fields`, which builds the owned form.
pub(super) fn chat_source<'a>(
    shard_id: ShardId,
    tenant_hash: u64,
    source_id: &'a str,
    title: &'a str,
    body: &'a str,
    timestamp_ms: u64,
) -> ChatSource<'a> {
    ChatSource {
        body,
        shard_id,
        source_id,
        source_kind: "chat",
        tenant_hash,
        timestamp_ms,
        title,
    }
}

/// A source is either one we build from a message, or one the caller supplied as-is.
///
/// `untagged` so the `Raw` arm renders the caller's value exactly as it arrived; a tag would
/// corrupt every pre-shaped source.
#[derive(serde::Serialize)]
#[serde(untagged)]
pub(super) enum SourceItem<'a> {
    Chat(ChatSource<'a>),
    Raw(&'a Value),
}

/// The extract request body, borrowed. Alphabetical for the same reason as `ChatSource`.
#[derive(serde::Serialize)]
pub(super) struct ExtractPayload<'a> {
    end_time_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_events: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<&'a Value>,
    query: &'a str,
    shard_id: ShardId,
    sources: &'a [SourceItem<'a>],
    start_time_ms: u64,
    tenant_hash: u64,
}

/// One buffered raw event, as it is stored.
///
/// Field names and order match what `json!` produced here before, and what every reader
/// downstream expects. Borrowed so serialising copies nothing that the request already owns.
#[derive(serde::Serialize)]
struct RawEventRecord<'a> {
    // ALPHABETICAL, and that is load-bearing. `json!` renders through a `serde_json::Map`,
    // which is a BTreeMap, so its output is key-sorted; serde renders a struct in DECLARATION
    // order. Declaring these out of order silently changes the stored bytes of every buffered
    // event. `a_raw_event_serialises_exactly_as_it_did_when_it_went_through_a_value` fails if
    // this order is disturbed.
    body: &'a str,
    record_type: &'a str,
    role: &'a str,
    timestamp_ms: u64,
    title: &'a str,
}

impl ProxyService {
    /// Route a tenant to its owning shard using the same key hashing as
    /// `/execute` (`shard_id_for_key`). The tenant hash string is the routing
    /// key so every request for a tenant lands on one shard.
    pub(super) fn context_shard_id(&self, tenant_hash: u64) -> ShardId {
        let first = self.with_options(|options| options.context_first_shard_id);
        shard_id_for_key(
            &tenant_hash.to_string(),
            first,
            self.effective_context_shard_count(),
            first,
        )
    }

    /// Connect floor (ms) for forwarding a `/context/*` request, applied over
    /// `ProxyOptions::connect_timeout_ms`.
    ///
    /// Five times the shipped default, and written as a bare `.max(1_000)` with no comment saying
    /// what made 200 ms insufficient here, so the reason is not recoverable from the tree. What can
    /// be said is that the tree asserts both: either this floor is unnecessary, or the default it
    /// overrides is too tight for a data-node hop. `default_backend_connect_timeout_ms` carries the
    /// other half of that.
    ///
    /// The neighbouring IO budget diverges for a RECORDED reason -- extraction and embedding run
    /// inline on the data node, so `context_io_timeout_ms` is 30,000. That reason is about response
    /// time and does not explain a CONNECT floor, so it cannot be borrowed for this one.
    const CONTEXT_CONNECT_FLOOR_MS: u64 = 1_000;

    /// The connect budget a `/context/*` forward actually travels with.
    ///
    /// Separated from `context_http_options` so the floor can be exercised without standing up a
    /// `ProxyService`. The test named for this invariant in `proxy.rs`,
    /// `the_context_path_floors_the_connect_timeout_well_above_the_default`, asserts the IO
    /// timeouts instead -- its body compares `context_io_timeout_ms` against `io_timeout_ms` -- so
    /// nothing covered the connect floor its name describes.
    fn context_connect_timeout_ms(configured_ms: u64) -> u64 {
        configured_ms.max(Self::CONTEXT_CONNECT_FLOOR_MS)
    }

    fn context_http_options(&self) -> HttpRequestOptions {
        self.with_options(|options| HttpRequestOptions {
            connect_timeout_ms: Self::context_connect_timeout_ms(options.connect_timeout_ms),
            io_timeout_ms: options.context_io_timeout_ms,
            max_retries: options.max_retries,
        })
    }

    /// Resolve the datanode that owns `shard_id` through the client's route cache, or
    /// an HTTP error response ready to return.
    fn context_shard_addr(&self, shard_id: ShardId) -> Result<String, (u16, Vec<u8>)> {
        // Drop routes the metaserver has moved, then resolve through the proxy's shared
        // client: the same route cache, topology invalidation and continuous-failure check
        // that every command entry point uses.
        //
        // This used to be a direct `/shards/{id}` GET, which is the one routing path in the
        // proxy that was written by hand, and so the one that had none of the above. The
        // invalidation is not optional here: a proxy fronting the context gateway serves
        // only these three routes and never calls `execute`, so nothing else on it would
        // ever notice a shard had moved.
        self.invalidate_cached_routes_if_meta_changed();
        match self.client().shard_primary_addr(shard_id, false) {
            Ok(server_addr) => Ok(server_addr),
            Err(err) => {
                self.inner
                    .stats
                    .write()
                    .expect("proxy stats lock poisoned")
                    .metaserver_errors += 1;
                Err(crate::http::json_response(
                    502,
                    &Status::error(
                        "metaserver_error",
                        format!("shard {shard_id} route lookup failed: {err}"),
                    ),
                ))
            }
        }
    }

    fn context_forward_to(&self, server_addr: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
        self.context_forward_encoded(server_addr, path, body, "application/json")
    }

    fn context_forward_encoded(&self, server_addr: &str, path: &str, body: &[u8], content_type: &str) -> (u16, Vec<u8>) {
        match request_bytes_with_options(
            server_addr,
            "POST",
            path,
            body,
            content_type,
            self.context_http_options(),
        ) {
            Ok(raw) => (200, raw),
            Err(err) => {
                self.inner
                    .stats
                    .write()
                    .expect("proxy stats lock poisoned")
                    .backend_errors += 1;
                // Report the failure against the address so a datanode that keeps failing
                // stops being served from the route cache. Forwarding by hand means this
                // accounting has to be done by hand too -- without it the continuous-failure
                // check only ever saw command traffic, and never the gateway's.
                self.client().note_backend_failure(server_addr);
                crate::http::json_response(
                    502,
                    &Status::error(
                        "backend_error",
                        format!("context forward to {server_addr}{path} failed: {err}"),
                    ),
                )
            }
        }
    }

    /// Persist explicit memories through the protobuf encoder-only endpoint.
    pub(super) fn context_store_explicit(
        &self,
        scope: &ProxyContextScope,
        request: crate::context_workflow::ContextIngestExtractRequest,
    ) -> Result<(), (u16, Vec<u8>)> {
        let _admitted = self.admit_context(scope, true)?;
        self.inner.context_ingest_requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let server_addr = self.context_shard_addr(request.shard_id)?;
        let expected = request.sources.len();
        let body = crate::context_workflow::ingest_wire::encode_request(request)
            .map_err(|status| crate::http::json_response(400, &status))?;
        let response = self.context_forward_encoded(
            &server_addr, "/context/ingest_explicit", &body, "application/x-protobuf",
        );
        if response.0 != 200 { return Err(response); }
        crate::context_workflow::ingest_wire::validate_response(&response.1, expected)
            .map_err(|status| crate::http::json_response(502, &status))
    }

    /// Extract inferred memories with a protobuf source request and compact fact receipt.
    pub(super) fn context_extract_facts(
        &self, scope: &ProxyContextScope,
        request: crate::context_workflow::ContextIngestExtractRequest,
    ) -> Result<Vec<u8>, (u16, Vec<u8>)> {
        let _admitted = self.admit_context(scope, true)?;
        self.inner.context_extract_requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let server_addr = self.context_shard_addr(request.shard_id)?;
        let body = crate::context_workflow::ingest_wire::encode_request(request)
            .map_err(|status| crate::http::json_response(400, &status))?;
        let response = self.context_forward_encoded(
            &server_addr, "/context/ingest_facts", &body, "application/x-protobuf");
        if response.0 != 200 { return Err(response); }
        Ok(response.1)
    }

    /// FAST path: buffer messages as raw events in one write, without model calls.
    pub(super) fn context_ingest(&self, request: ProxyContextIngestRequest<'_>) -> (u16, Vec<u8>) {
        self.inner
            .context_ingest_requests
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _admitted = match self.admit_context(&request.scope, true) {
            Ok(guard) => guard,
            Err(response) => return response,
        };
        let tenant_hash = context_tenant_hash(&request.scope);
        let shard_id = self.context_shard_id(tenant_hash);
        let session = scope_session(&request.scope);
        let key = rawlog_key(tenant_hash, session);
        let now = now_ms();
        // Kept inside 8 digits so the field stays fixed-width and lexicographic order
        // remains arrival order. Wrapping needs a hundred million ingests AND a same-
        // millisecond collision with the exact sequence a wrap apart.
        let call = self
            .inner
            .context_ingest_sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            % 100_000_000;

        // One entry per message, and the count is known before the loop starts.
        let mut entries: Vec<(String, Vec<u8>)> = Vec::with_capacity(request.messages.len());
        for (idx, message) in request.messages.iter().enumerate() {
            let timestamp_ms = message.timestamp_ms.unwrap_or(now);
            // Borrowed in all three cases. The record this feeds takes `title: &str`, so the owned
            // title only ever existed to be pointed at: a clone of the caller's title, a clone of
            // the role, or a fresh allocation of the constant "message" -- one per message, every
            // message. The other site keeps its `String`, because it hands ownership on.
            let title: std::borrow::Cow<'_, str> = match message.title.as_deref() {
                Some(value) if !value.is_empty() => std::borrow::Cow::Borrowed(value),
                _ if !message.role.is_empty() => std::borrow::Cow::Borrowed(message.role.as_ref()),
                _ => std::borrow::Cow::Borrowed("message"),
            };
            // Orders raw events by (timestamp, call, index within the call), all
            // fixed-width so lexicographic order is arrival order. The call element name is
            // what stops two ingests in the same millisecond writing the same field and
            // one silently overwriting the other; `{idx}` alone restarts at zero per call.
            // 20 + 1 + 8 + 1 + 6 -- every part is fixed width, so the length is known and the
            // string is built in one allocation instead of grown into.
            let mut field = String::with_capacity(36);
            push_fixed_width(&mut field, timestamp_ms, 20);
            field.push(':');
            push_fixed_width(&mut field, call, 8);
            field.push(':');
            push_fixed_width(&mut field, idx as u64, 6);
            // Serialised straight from a borrowed view rather than through `json!`, which
            // builds a whole `Value` -- a map, a `String` for each of the five keys, and a
            // `Value::String` copy of role, title and body -- only to render it and drop it.
            // The field names and their order are the same, because these records are read
            // back by everything downstream.
            // Written into a buffer sized for this record. `to_string` starts from serde_json's
            // own 128 and grows, which a raw event clears often enough to cost a second
            // allocation on a third of them; the field names and punctuation below are 88 bytes.
            let mut value =
                Vec::with_capacity(96 + message.content.len() + message.role.len() + title.len());
            if serde_json::to_writer(
                &mut value,
                &RawEventRecord {
                    body: message.content.as_ref(),
                    record_type: "raw_event",
                    role: message.role.as_ref(),
                    timestamp_ms,
                    title: &title,
                },
            )
            .is_err()
            {
                // What `to_string(..).unwrap_or_default()` did: an unserialisable record becomes
                // an empty value rather than a partial one.
                value.clear();
            }
            entries.push((field, value));
        }
        if entries.is_empty() {
            // Nothing to buffer (e.g. pre-shaped records only) -- still a fast ack.
            return crate::http::json_response(200, &Status::ok());
        }
        let server_addr = match self.context_shard_addr(shard_id) {
            Ok(addr) => addr,
            Err(resp) => return resp,
        };
        // Forward the raw store straight to the owning datanode's /execute
        // (bypassing the proxy's command admission policy, exactly as the
        // extract/retrieve context routes forward) so a single HashMultiSet
        // write is the whole cost of a fast-ack ingest.
        let request = ExecuteRequest {
            shard_id,
            command: Command::HashMultiSet { key, entries },
        };
        let body = serde_json::to_vec(&request).unwrap_or_default();
        self.context_forward_to(&server_addr, "/execute", &body)
    }

    /// BATCHED path: build a `ContextIngestExtractRequest` and forward to the
    /// datanode's `/context/ingest_extract` (full extraction). Used on commit /
    /// finalize. When no messages/sources are supplied, replay the buffered
    /// `raw_event` records for the scope and extract those.
    pub(super) fn context_extract(&self, request: ProxyContextIngestRequest<'_>) -> (u16, Vec<u8>) {
        self.inner
            .context_extract_requests
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _admitted = match self.admit_context(&request.scope, true) {
            Ok(guard) => guard,
            Err(response) => return response,
        };
        let tenant_hash = context_tenant_hash(&request.scope);
        let shard_id = self.context_shard_id(tenant_hash);
        let session = scope_session(&request.scope);
        let now = now_ms();
        let server_addr = match self.context_shard_addr(shard_id) {
            Ok(addr) => addr,
            Err(resp) => return resp,
        };

        // Borrowed end to end: the request owns every string, so the only allocations left per
        // message are the source id and the source slot itself.
        let prefix = chat_id_prefix(tenant_hash, session);
        let ids: Vec<String> = (0..request.messages.len())
            .map(|idx| chat_id_at(&prefix, idx))
            .collect();
        let titles: Vec<&str> = request
            .messages
            .iter()
            .map(|message| {
                match message.title.as_deref().filter(|value| !value.is_empty()) {
                    Some(title) => title,
                    None if message.role.is_empty() => "message",
                    None => message.role.as_ref(),
                }
            })
            .collect();

        // Declared before `sources` so a replayed buffer outlives the slice that borrows it.
        let replayed: Vec<Value>;
        let mut sources: Vec<SourceItem<'_>> =
            Vec::with_capacity(request.messages.len() + request.sources.len() + request.records.len());
        for (idx, message) in request.messages.iter().enumerate() {
            sources.push(SourceItem::Chat(chat_source(
                shard_id,
                tenant_hash,
                &ids[idx],
                titles[idx],
                message.content.as_ref(),
                message.timestamp_ms.unwrap_or(now + idx as u64),
            )));
        }
        for extra in request.sources.iter().chain(request.records.iter()) {
            sources.push(SourceItem::Raw(extra));
        }

        // Commit with no inline messages: replay the buffered raw events.
        let mut replayed_buffer = false;
        if sources.is_empty() {
            replayed = self.context_replay_rawlog(&server_addr, shard_id, tenant_hash, session);
            replayed_buffer = !replayed.is_empty();
            sources = replayed.iter().map(SourceItem::Raw).collect();
        }

        let end_time_ms = if request.end_time_ms == 0 {
            wide_window_end(now)
        } else {
            request.end_time_ms
        };
        let payload = ExtractPayload {
            end_time_ms,
            max_events: request.max_events,
            provider: request.provider.as_ref(),
            query: &request.query,
            shard_id,
            sources: &sources,
            start_time_ms: request.start_time_ms,
            tenant_hash,
        };
        let body = serde_json::to_vec(&payload).unwrap_or_default();
        let response = self.context_forward_to(&server_addr, "/context/ingest_extract", &body);
        // Clear the buffer only after a successful replay-driven extraction.
        if replayed_buffer && response.0 == 200 {
            self.context_clear_rawlog(&server_addr, shard_id, tenant_hash, session);
        }
        response
    }

    /// Forward a `ContextRetrieveRequest` to the owning datanode.
    pub(super) fn context_retrieve(&self, request: ProxyContextRetrieveRequest) -> (u16, Vec<u8>) {
        self.context_retrieve_candidates(request, false)
    }

    pub(super) fn context_retrieve_from_nodes(
        &self,
        request: ProxyContextRetrieveRequest,
    ) -> (u16, Vec<u8>) {
        self.context_retrieve_candidates(request, true)
    }

    fn context_retrieve_candidates(
        &self,
        request: ProxyContextRetrieveRequest,
        restrict_nodes: bool,
    ) -> (u16, Vec<u8>) {
        self.inner
            .context_retrieve_requests
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _admitted = match self.admit_context(&request.scope, false) {
            Ok(guard) => guard,
            Err(response) => return response,
        };
        let tenant_hash = context_tenant_hash(&request.scope);
        let shard_id = self.context_shard_id(tenant_hash);
        let now = now_ms();
        let end_time_ms = if request.end_time_ms == 0 {
            wide_window_end(now)
        } else {
            request.end_time_ms
        };
        // Serialised from a borrowed view rather than through `json!`, which builds a whole
        // `Value` first -- a map, a `String` for every key, a `Value::String` copy of the query and
        // a `Value::Array` of the node hashes -- only to render it and drop it. This is the path
        // the live hook calls on every retrieve.
        let payload = RetrievePayload {
            end_time_ms,
            include_debug: request.include_debug.then_some(true),
            max_events: request.max_events,
            node_hashes: &request.node_hashes,
            provider: request.provider.as_ref(),
            query: &request.query,
            shard_id,
            start_time_ms: request.start_time_ms,
            tenant_hash,
        };
        let body = serde_json::to_vec(&payload).unwrap_or_default();
        let server_addr = match self.context_shard_addr(shard_id) {
            Ok(addr) => addr,
            Err(resp) => return resp,
        };
        let path = if restrict_nodes {
            "/context/retrieve/nodes"
        } else {
            "/context/retrieve"
        };
        self.context_forward_to(&server_addr, path, &body)
    }

    /// Read the buffered `raw_event` records (HGETALL) back into extract sources.
    /// Forwards straight to the owning datanode (bypassing admission policy).
    fn context_replay_rawlog(
        &self,
        server_addr: &str,
        shard_id: ShardId,
        tenant_hash: u64,
        session: &str,
    ) -> Vec<Value> {
        let request = ExecuteRequest {
            shard_id,
            command: Command::HashGetAll {
                key: rawlog_key(tenant_hash, session),
            },
        };
        let response: ExecuteResponse = match post_json_with_options(
            server_addr,
            "/execute",
            &request,
            self.context_http_options(),
        ) {
            Ok(response) => response,
            Err(_) => return Vec::new(),
        };
        let CommandResponse::HashEntries { mut entries } = response.response else {
            return Vec::new();
        };
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let mut sources = Vec::new();
        for (field, value) in entries {
            let parsed: Value = match serde_json::from_slice(&value) {
                Ok(parsed) => parsed,
                Err(_) => continue,
            };
            let body = parsed
                .get("body")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if body.is_empty() {
                continue;
            }
            let title = parsed
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("message")
                .to_string();
            let timestamp_ms = parsed
                .get("timestamp_ms")
                .and_then(Value::as_u64)
                .unwrap_or_else(now_ms);
            sources.push(source_from_fields(
                shard_id,
                tenant_hash,
                format!("chat:{tenant_hash}:{session}:{field}"),
                title,
                body,
                timestamp_ms,
            ));
        }
        sources
    }

    /// Best-effort clear of the per-scope raw-event buffer after extraction.
    fn context_clear_rawlog(
        &self,
        server_addr: &str,
        shard_id: ShardId,
        tenant_hash: u64,
        session: &str,
    ) {
        let request = ExecuteRequest {
            shard_id,
            command: Command::CommonDelete {
                key: rawlog_key(tenant_hash, session),
            },
        };
        let _ = post_json_with_options::<ExecuteRequest, ExecuteResponse>(
            server_addr,
            "/execute",
            &request,
            self.context_http_options(),
        );
    }
}

#[cfg(test)]
mod raw_event_record_tests {
    use super::*;
    use serde_json::json;

    /// The borrowed form serialises byte-for-byte what `json!` did.
    ///
    /// These records are stored and read back by everything downstream, so the shape is a
    /// contract, not an implementation detail. `json!` built a whole `Value` to render it;
    /// this asserts the cheaper path produces the identical string, including field ORDER,
    /// which serde takes from declaration order and a `json!` object takes from its literal.
    #[test]
    fn a_raw_event_serialises_exactly_as_it_did_when_it_went_through_a_value() {
        let cases: [(&str, &str, &str, u64); 4] = [
            ("user", "message", "hello", 1_700_000_000_000),
            ("", "", "", 0),
            // Characters that force escaping, so this covers the encoder and not just ASCII.
            ("assistant", "a \"quoted\" title", "line\nbreak \\ backslash", 42),
            ("tool", "check \u{2713} and \u{1F600}", "tab\there", u64::MAX),
        ];
        for (role, title, body, ts) in cases {
            let borrowed = serde_json::to_string(&RawEventRecord {
                record_type: "raw_event",
                role,
                title,
                body,
                timestamp_ms: ts,
            })
            .expect("borrowed form serialises");

            let through_value = json!({
                "record_type": "raw_event",
                "role": role,
                "title": title,
                "body": body,
                "timestamp_ms": ts,
            })
            .to_string();

            assert_eq!(
                borrowed, through_value,
                "the stored shape changed for role={role:?} title={title:?}
  borrowed: {borrowed}
  value:    {through_value}"
            );
        }
    }
}

#[cfg(test)]
mod ingest_key_tests {
    use super::*;

    /// The hand-built keys are byte-identical to the `format!` they replaced.
    ///
    /// Both are ordering contracts, not cosmetics: raw events are read back in lexicographic
    /// order and that is only arrival order while every element name stays fixed width. A key that
    /// merely looks right would reorder history.
    /// An absent session reads as "default", and a present one is used as given.
    ///
    /// `scope_session` borrows now instead of returning an owned `String` -- every caller wanted a
    /// `&str`, so the allocation existed only to be pointed at. The fallback is the part a change
    /// like that can quietly invert, and the session lands in the buffer KEY: getting it wrong
    /// files a scope's records under someone else's key.
    /// The retrieve body is byte-identical to the `json!` it replaced.
    ///
    /// `json!` renders through a `serde_json::Map`, which is a `BTreeMap`, so its output is
    /// key-sorted; a serde struct renders in DECLARATION order. That is why `RetrievePayload` is
    /// declared alphabetically, and why this compares BYTES rather than parsed values: a body that
    /// differs only in field order still parses, so a value comparison would pass while the wire
    /// changed underneath.
    ///
    /// Covers both optional fields present and absent, because `skip_serializing_if` has to match
    /// `json!` only inserting them when they were there.
    #[test]
    fn the_retrieve_body_is_what_json_produced() {
        let provider = serde_json::json!({"name": "openai", "model": "x"});
        let cases: [(Option<usize>, Option<&Value>, &[u64], &str); 4] = [
            (None, None, &[], ""),
            (Some(32), None, &[7, 9], "what did we decide"),
            (None, Some(&provider), &[], "a query"),
            (Some(1), Some(&provider), &[1, 2, 3], r#"quotes " and \ backslash"#),
        ];

        for (max_events, prov, node_hashes, query) in cases {
            let shard_id: ShardId = 3;
            let tenant_hash: u64 = 12_345;
            let start_time_ms: u64 = 111;
            let end_time_ms: u64 = 222;

            let mut expected = serde_json::json!({
                "shard_id": shard_id,
                "tenant_hash": tenant_hash,
                "query": query,
                "node_hashes": node_hashes,
                "start_time_ms": start_time_ms,
                "end_time_ms": end_time_ms,
            });
            if let Some(max_events) = max_events {
                expected["max_events"] = serde_json::json!(max_events);
            }
            if let Some(prov) = prov {
                expected["provider"] = prov.clone();
            }
            let through_value = serde_json::to_vec(&expected).expect("the json! form serialises");

            let borrowed = serde_json::to_vec(&RetrievePayload {
                end_time_ms,
                include_debug: None,
                max_events,
                node_hashes,
                provider: prov,
                query,
                shard_id,
                start_time_ms,
                tenant_hash,
            })
            .expect("the borrowed form serialises");

            assert_eq!(
                String::from_utf8_lossy(&borrowed),
                String::from_utf8_lossy(&through_value),
                "the retrieve body moved for max_events={max_events:?} provider={} query={query:?}",
                prov.is_some()
            );
        }
    }

    /// A message points at the body when it can, and copies only when it must.
    ///
    /// This is the whole point of the `Cow`: serde hands back a borrow of the request body
    /// whenever the JSON string needs no unescaping, and an owned copy when it does. Both arms
    /// are asserted, because a change that quietly stopped borrowing would still be CORRECT and
    /// would give back every allocation this saved without failing anything else.
    #[test]
    fn a_message_borrows_the_body_unless_it_needs_unescaping() {
        let plain = br#"{"messages":[{"role":"user","content":"plain text"}]}"#;
        let parsed: ProxyContextIngestRequest =
            serde_json::from_slice(plain).expect("the plain body parses");
        assert_eq!(parsed.messages[0].content, "plain text");
        assert!(
            matches!(parsed.messages[0].content, Cow::Borrowed(_)),
            "a message needing no unescaping was still copied out of the body"
        );

        let escaped = br#"{"messages":[{"role":"user","content":"a \"quoted\" and \\ backslash"}]}"#;
        let parsed: ProxyContextIngestRequest =
            serde_json::from_slice(escaped).expect("the escaped body parses");
        assert_eq!(
            parsed.messages[0].content,
            r#"a "quoted" and \ backslash"#,
            "an escaped message did not come back as the text it stands for"
        );
        assert!(
            matches!(parsed.messages[0].content, Cow::Owned(_)),
            "an escaped message cannot be a borrow of the body it was unescaped from"
        );
        // `title` is the awkward one: Option<Cow<'a, str>> with both `default` and `borrow`, so
        // it has to borrow through the Option, own through it when unescaping is needed, and
        // still be None when the field is absent.
        let titled = br#"{"messages":[{"role":"user","content":"c","title":"a plain title"}]}"#;
        let parsed: ProxyContextIngestRequest =
            serde_json::from_slice(titled).expect("the titled body parses");
        let title = parsed.messages[0].title.as_ref().expect("the title parsed");
        assert_eq!(title, "a plain title");
        assert!(
            matches!(title, Cow::Borrowed(_)),
            "a title needing no unescaping was still copied out of the body"
        );

        let titled = br#"{"messages":[{"role":"user","content":"c","title":"a \"quoted\" title"}]}"#;
        let parsed: ProxyContextIngestRequest =
            serde_json::from_slice(titled).expect("the escaped-title body parses");
        let title = parsed.messages[0].title.as_ref().expect("the title parsed");
        assert_eq!(title, r#"a "quoted" title"#);
        assert!(
            matches!(title, Cow::Owned(_)),
            "an escaped title cannot be a borrow of the body"
        );

        let untitled = br#"{"messages":[{"role":"user","content":"c"}]}"#;
        let parsed: ProxyContextIngestRequest =
            serde_json::from_slice(untitled).expect("the untitled body parses");
        assert!(
            parsed.messages[0].title.is_none(),
            "an absent title must stay absent, not become an empty string"
        );

        // An explicit null, which `Option` accepted before the borrowing visitor replaced it.
        let nulled = br#"{"messages":[{"role":"user","content":"c","title":null}]}"#;
        let parsed: ProxyContextIngestRequest =
            serde_json::from_slice(nulled).expect("a null title parses");
        assert!(
            parsed.messages[0].title.is_none(),
            "an explicit null title must still read as absent"
        );
    }
    /// A chat source is byte-identical however it is built.
    ///
    /// The extract path renders sources straight from borrowed parts; the replay path still
    /// builds them as `Value`s, because its strings are owned already. Both land in the same
    /// array, so the two forms have to render identically -- and `json!` sorts its keys while a
    /// struct renders in declaration order, which is why `ChatSource` is declared alphabetically.
    ///
    /// Compares BYTES: a source differing only in field order still parses, so comparing values
    /// would pass while the wire moved. Verified to discriminate by reordering a field.
    #[test]
    fn a_chat_source_is_the_same_bytes_either_way() {
        let cases: [(&str, &str, &str); 4] = [
            ("chat:1:s:0", "user", "hello"),
            ("chat:0:default:9", "message", ""),
            ("chat:7:s:1", r#"a "quoted" title"#, "line\nbreak"),
            ("chat:7:s:2", r#"back\slash"#, "tab\tsep"),
        ];
        for (source_id, title, body) in cases {
            let borrowed = serde_json::to_vec(&SourceItem::Chat(chat_source(
                3, 12_345, source_id, title, body, 1_700_000_000_000,
            )))
            .expect("the borrowed source serialises");
            let owned = serde_json::to_vec(&source_from_fields(
                3,
                12_345,
                source_id.to_string(),
                title.to_string(),
                body.to_string(),
                1_700_000_000_000,
            ))
            .expect("the owned source serialises");
            assert_eq!(
                String::from_utf8_lossy(&borrowed),
                String::from_utf8_lossy(&owned),
                "a chat source moved for id={source_id}"
            );
        }
    }

    /// A source the caller supplied passes through untouched.
    ///
    /// `SourceItem` is untagged, so the `Raw` arm must render the value exactly as it arrived.
    #[test]
    fn a_callers_source_passes_through_untouched() {
        let supplied = json!({
            "source_kind": "resource",
            "nested": {"a": [1, 2, {"b": null}]},
            "text": "as given"
        });
        assert_eq!(
            serde_json::to_vec(&SourceItem::Raw(&supplied)).expect("raw serialises"),
            serde_json::to_vec(&supplied).expect("value serialises"),
            "the untagged Raw arm changed the source"
        );
    }
    #[test]
    fn an_absent_session_reads_as_default() {
        let empty = ProxyContextScope {
            session_id: String::new(),
            ..Default::default()
        };
        assert_eq!(scope_session(&empty), "default");

        let named = ProxyContextScope {
            session_id: "s-42".to_string(),
            ..Default::default()
        };
        assert_eq!(scope_session(&named), "s-42");

        // And the key built from each differs, which is the reason the fallback matters.
        assert_ne!(
            rawlog_key(7, scope_session(&empty)),
            rawlog_key(7, scope_session(&named)),
            "two scopes must not share a buffer key"
        );
    }

    /// The chat source ids are the exact bytes `format!` produced.
    ///
    /// These ids are stored and read back, so a build that is merely equivalent is not enough --
    /// it has to be identical. Covers an empty session, a long one, and the u64 extremes.
    #[test]
    fn the_chat_source_ids_are_what_format_produced() {
        for tenant_hash in [0u64, 1, 42, 9_999_999, u64::MAX] {
            for session in ["default", "", "s1", "a-longer-session-id"] {
                let prefix = chat_id_prefix(tenant_hash, session);
                for idx in [0usize, 5, 31, 999_999] {
                    assert_eq!(
                        chat_id_at(&prefix, idx),
                        format!("chat:{tenant_hash}:{session}:{idx}"),
                        "the chat source id changed for hash={tenant_hash} session={session:?} idx={idx}"
                    );
                }
            }
        }
    }

    #[test]
    fn the_ingest_keys_are_what_format_produced() {
        for tenant_hash in [0u64, 1, 42, 9_999_999, u64::MAX] {
            for session in ["default", "", "s1", "a-longer-session-id"] {
                assert_eq!(
                    rawlog_key(tenant_hash, session),
                    format!("context:rawlog:{tenant_hash}:{session}"),
                    "rawlog key changed for hash={tenant_hash} session={session:?}"
                );
            }
        }

        for timestamp_ms in [0u64, 1, 1_700_000_000_000, u64::MAX] {
            for call in [0u64, 7, 99_999_999] {
                for idx in [0usize, 5, 999_999] {
                    let mut built = String::with_capacity(36);
                    push_fixed_width(&mut built, timestamp_ms, 20);
                    built.push(':');
                    push_fixed_width(&mut built, call, 8);
                    built.push(':');
                    push_fixed_width(&mut built, idx as u64, 6);

                    assert_eq!(
                        built,
                        format!("{timestamp_ms:020}:{call:08}:{idx:06}"),
                        "ordering field changed for ts={timestamp_ms} call={call} idx={idx}"
                    );
                }
            }
        }

        // A value wider than its field is NOT truncated -- `{:020}` does not truncate either,
        // and silently dropping high digits would collapse distinct keys onto one.
        let mut wide = String::new();
        push_fixed_width(&mut wide, u64::MAX, 3);
        assert_eq!(wide, u64::MAX.to_string(), "a wide value must keep every digit");
    }
}

#[cfg(test)]
mod context_connect_floor_tests {
    use super::*;

    #[test]
    fn the_context_connect_budget_is_floored_above_the_shipped_default() {
        let shipped = crate::proxy::ProxyOptions::default();
        let floored = ProxyService::context_connect_timeout_ms(shipped.connect_timeout_ms);
        assert!(
            floored > shipped.connect_timeout_ms,
            "the context path is supposed to raise the connect budget: shipped {}, floored {}",
            shipped.connect_timeout_ms,
            floored
        );
        assert_eq!(
            floored,
            ProxyService::CONTEXT_CONNECT_FLOOR_MS,
            "a shipped default below the floor must come up to exactly the floor"
        );
    }

    #[test]
    fn a_configured_value_above_the_floor_is_left_alone() {
        // The floor raises; it does not clamp. An operator asking for a longer connect budget on a
        // slow link has to keep it.
        let generous = ProxyService::CONTEXT_CONNECT_FLOOR_MS * 4;
        assert_eq!(ProxyService::context_connect_timeout_ms(generous), generous);
    }
}
