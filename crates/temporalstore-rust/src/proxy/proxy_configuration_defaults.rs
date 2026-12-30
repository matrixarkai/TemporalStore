// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::client::{ClientOptions, TemporalStoreClient};

use super::ProxyOptions;

pub(super) fn default_proxy_addr() -> String {
    "127.0.0.1:17000".to_string()
}

pub(super) fn default_service_registry_ttl_ms() -> u64 {
    30_000
}

pub(super) fn default_pin_primary_reads() -> bool {
    true
}

pub(super) fn default_context_first_shard_id() -> crate::types::ShardId {
    1
}

pub(super) fn default_context_shard_count() -> u64 {
    // 0 = follow the cluster. See `ProxyOptions::context_shard_count`.
    0
}

pub(super) fn default_heartbeat_interval_ms() -> u64 {
    // Unchanged from what `main` passed before this became configuration.
    10_000
}

pub(super) fn default_heartbeat_timeout_ms() -> u64 {
    5_000
}

pub(super) fn default_context_io_timeout_ms() -> u64 {
    30_000
}

/// Connect budget (ms) for a backend data-node hop, and for control-plane calls to the
/// metaserver, which share it (`ProxyOptions::control_http_options`).
///
/// WHERE THIS CAME FROM, since it was a bare literal in `Default` until now and read as unchosen:
/// `heartbeat_timeout_ms` describes it, in the doc explaining why IT departs from it -- the command
/// timeouts are "sized for a data-path hop". That is the whole of the recorded reasoning, and it was
/// attached to the field that differs rather than to the fields it describes.
///
/// WHAT IT ASSUMES, unverified: that a data node accepts a connection well inside 200 ms at the
/// shapes this proxy targets. Nobody has measured proxy-to-data-node connect latency against it.
///
/// AND IT IS CONTRADICTED on the one path where someone looked. `proxy_context.rs` floors this
/// same value at `.max(1_000)` for context forwarding -- five times this default -- with no comment
/// saying what made 200 insufficient there. Either the floor is unnecessary or this default is too
/// tight; the tree currently asserts both. Raising it is a tuning decision with a real cost (an
/// unreachable data node would take up to the new value to be declared unreachable, delaying route
/// refresh by that much), so it is not made here.
pub(super) fn default_backend_connect_timeout_ms() -> u64 {
    200
}

/// Read budget (ms) for a backend data-node request, for proxy-mediated table operations.
///
/// Same provenance as the connect budget above: "sized for a data-path hop", recorded only in
/// `heartbeat_timeout_ms`'s explanation of why a control-plane call must not use it.
///
/// WHAT IT BUYS AN OPERATOR, so the number can be reasoned about: with `max_read_retries` 1,
/// `max_write_retries` 0 and `retry_backoff_ms` 2, a read gets two attempts and a write one, so the
/// proxy gives up on a data node after about 402 ms for a read and 200 ms for a write. Note that
/// those retry counts come from the metaserver's table serving options, NOT from `ProxyOptions`,
/// which exposes only the transport-level `max_retries`.
///
/// WHAT IT ASSUMES, unverified: that a data node's p99 for a table operation is well under 200 ms.
/// The proxy's own tests all override this upward, to 3,000 or 30,000 -- but a test picks a value
/// that will not flake under a loaded CI runner, which is not evidence about production. Settling
/// it needs the backend latency distribution under load, which nobody has recorded.
pub(super) fn default_backend_io_timeout_ms() -> u64 {
    200
}

pub(super) fn default_topology_check_interval_ms() -> u64 {
    50
}

pub(super) fn default_auto_register_min_interval_ms() -> u64 {
    60_000
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

pub(super) fn proxy_client_from_options(options: &ProxyOptions) -> TemporalStoreClient {
    TemporalStoreClient::with_options(ClientOptions {
        proxy_addr: options.proxy_addr.clone(),
        meta_addr: Some(options.meta_addr.clone()),
        meta_grpc_target: options.meta_grpc_target.clone(),
        connect_timeout_ms: options.connect_timeout_ms,
        io_timeout_ms: options.io_timeout_ms,
        max_retries: options.max_retries,
        route_cache_ttl_ms: options.route_cache_ttl_ms,
        topo_error_retry_interval_ms: options.backend_continuous_failed_time_ms,
        drop_percent: options.drop_percent.min(100),
        // Previously never passed through: the proxy accepted this option, defaulted it,
        // read it from TS_PROXY_REFRESH_ROUTE_ON_BACKEND_ERROR and folded it into the config
        // hash, while the client refreshed unconditionally. Setting it to false changed
        // nothing and said nothing.
        refresh_route_on_backend_error: options.refresh_route_on_backend_error,
        // Where this proxy is. The client falls back to it when a table does not name its
        // own `preferred_location`, and that value is what `choose_cached_route` uses to
        // pick a replica -- so without it a proxy configured with a location got no locality
        // preference at all and read cross-zone. The proxy already reported this location to
        // the metaserver and in its own status; it just never reached the thing that routes.
        local_location: options.location.clone(),
        ..ClientOptions::default()
    })
}

pub(super) fn proxy_config_version(options: &ProxyOptions) -> u64 {
    if options.config_version != 0 {
        return options.config_version;
    }
    // Derived from the WHOLE options document, not from a hand-listed subset of it.
    //
    // Whether a pushed config is applied at all is decided by comparing this version to
    // the running one. The list this used to hash left five fields out -- among them
    // `context_shard_count` and `context_first_shard_id`, which decide where every
    // tenant's context is routed -- so a push that changed only one of those hashed to
    // the same number, and `update_options_report` answered "unchanged" and dropped it.
    // The operator was told, in the report, that their change was a no-op.
    //
    // Hashing the document covers every field, including ones added after this was
    // written, which a list cannot do: the list was already five fields behind when this
    // was found, and nothing said so.
    //
    // `config_version` is removed first -- it is this function's answer, not an input.
    let mut document = serde_json::to_value(options).unwrap_or(serde_json::Value::Null);
    if let serde_json::Value::Object(fields) = &mut document {
        fields.remove("config_version");
    }
    let mut version = 1469598103934665603u64;
    for byte in serde_json::to_vec(&document).unwrap_or_default() {
        version ^= byte as u64;
        version = version.wrapping_mul(1099511628211);
    }
    version
}

