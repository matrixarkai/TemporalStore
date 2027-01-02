// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::RwLock;
use temporalstore_rust::client::{ClientOptions, TemporalStoreClient};

#[derive(Clone)]
enum DatanodeMetadata {
    Grpc {
        client: TemporalStoreClient,
        target: String,
    },
    Http {
        /// Replaced when a metaserver says this node moved to another group.
        endpoints: Arc<RwLock<Vec<String>>>,
        preferred: Arc<AtomicUsize>,
    },
}

/// The wait for a registration or heartbeat call to the metaserver, read once from
/// `TS_SERVER_HEARTBEAT_TIMEOUT_MS` (default 3,000 ms), connect included.
fn heartbeat_request_options() -> HttpRequestOptions {
    static TIMEOUT_MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let timeout_ms = *TIMEOUT_MS.get_or_init(|| {
        temporalstore_rust::data_node::server_heartbeat_timeout_ms(
            std::env::var("TS_SERVER_HEARTBEAT_TIMEOUT_MS").ok().as_deref(),
        )
    });
    HttpRequestOptions {
        connect_timeout_ms: timeout_ms,
        io_timeout_ms: timeout_ms,
        max_retries: 0,
    }
}

fn datanode_metadata(http_addr: &str) -> DatanodeMetadata {
    let target = temporalstore_rust::env_flag::env_value("TS_META_GRPC_TARGET")
        .or_else(|| (http_addr == "127.0.0.1:17001").then(|| "127.0.0.1:17201".to_owned()));
    match target {
        Some(target) => {
            let options = heartbeat_request_options();
            let client = TemporalStoreClient::with_options(ClientOptions {
                connect_timeout_ms: options.connect_timeout_ms,
                io_timeout_ms: options.io_timeout_ms,
                ..ClientOptions::direct(target.as_str())
            });
            DatanodeMetadata::Grpc { client, target }
        }
        None => DatanodeMetadata::http(http_addr),
    }
}

impl DatanodeMetadata {
    fn http(addr: &str) -> Self {
        let mut endpoints = vec![addr.to_owned()];
        if let Ok(config) = std::env::var("TS_META_HTTP_ENDPOINTS") {
            for endpoint in config
                .split(',')
                .map(str::trim)
                .filter(|addr| !addr.is_empty())
            {
                if !endpoints.iter().any(|existing| existing == endpoint) {
                    endpoints.push(endpoint.to_owned());
                }
            }
        }
        Self::Http {
            endpoints: Arc::new(RwLock::new(endpoints)),
            preferred: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Send to the group this node belongs to, following it if it has moved.
    fn http_request<Req: Serialize, Res: serde::de::DeserializeOwned>(
        endpoints: &RwLock<Vec<String>>,
        preferred: &AtomicUsize,
        path: &str,
        request: &Req,
        status: impl Fn(&Res) -> &Status,
    ) -> Result<Res, String> {
        let current = endpoints.read().expect("metadata endpoints lock poisoned").clone();
        let reply = Self::group_request(&current, preferred, path, request, &status)?;
        let moved = status(&reply);
        if moved.code != temporalstore_rust::meta::MOVED_STATUS {
            return Ok(reply);
        }
        let next: Vec<String> = moved
            .message
            .split(',')
            .map(str::trim)
            .filter(|addr| !addr.is_empty())
            .map(str::to_owned)
            .collect();
        if next.is_empty() || next == current {
            return Ok(reply);
        }
        tracing::info!(endpoints = %next.join(","), "this node moved to another metadata group");
        preferred.store(0, Ordering::Relaxed);
        *endpoints.write().expect("metadata endpoints lock poisoned") = next.clone();
        Self::group_request(&next, preferred, path, request, &status)
    }

    fn group_request<Req: Serialize, Res: serde::de::DeserializeOwned>(
        endpoints: &[String],
        preferred: &AtomicUsize,
        path: &str,
        request: &Req,
        status: impl Fn(&Res) -> &Status,
    ) -> Result<Res, String> {
        let first = preferred.load(Ordering::Relaxed);
        let headers = temporalstore_rust::meta::admin_auth_header();
        let mut last = Err("no metadata endpoint configured".to_owned());
        for offset in 0..endpoints.len() {
            let seed = (first + offset) % endpoints.len();
            let index = if offset == 0 {
                seed
            } else {
                let leader = temporalstore_rust::http::get_json_with_options::<
                    temporalstore_rust::meta::MetaRaftLeaderResponse,
                >(
                    &endpoints[seed],
                    "/meta/raft/leader",
                    heartbeat_request_options(),
                )
                .ok();
                leader
                    .filter(|leader| leader.status.ok)
                    .and_then(|leader| {
                        endpoints
                            .iter()
                            .position(|endpoint| *endpoint == leader.addr)
                    })
                    .filter(|index| *index != first)
                    .unwrap_or(seed)
            };
            last = post_json_with_options_and_headers::<_, Res>(
                &endpoints[index],
                path,
                request,
                &headers,
                heartbeat_request_options(),
            )
            .map_err(|error| error.to_string());
            if let Ok(response) = &last {
                let status = status(response);
                if !matches!(
                    status.code.as_str(),
                    "not_leader" | "leader_unavailable" | "raft_error"
                ) {
                    preferred.store(index, Ordering::Relaxed);
                    break;
                }
            }
        }
        last
    }

    fn address(&self) -> String {
        match self {
            Self::Grpc { target, .. } => target.clone(),
            Self::Http {
                endpoints,
                preferred,
            } => endpoints.read().expect("metadata endpoints lock poisoned")
                [preferred.load(Ordering::Relaxed)]
            .clone(),
        }
    }

    fn register_server(&self, request: &RegisterServerRequest) -> Result<Status, String> {
        match self {
            Self::Grpc { client, target } => client
                .register_datanode_grpc(target, request)
                .map_err(|error| error.to_string()),
            Self::Http {
                endpoints,
                preferred,
            } => Self::http_request::<_, AckResponse>(
                endpoints,
                preferred,
                "/servers/register",
                request,
                |response| &response.status,
            )
            .map(|response| response.status),
        }
    }

    fn register_shard(&self, request: &RegisterShardRequest) -> Result<Status, String> {
        match self {
            Self::Grpc { client, target } => client
                .register_datanode_shard_grpc(target, request)
                .map_err(|error| error.to_string()),
            Self::Http {
                endpoints,
                preferred,
            } => Self::http_request::<_, RegisterShardResponse>(
                endpoints,
                preferred,
                "/register_shard",
                request,
                |response| &response.status,
            )
            .map(|response| response.status),
        }
    }

    fn heartbeat(
        &self,
        request: &ServerHeartbeatRequest,
    ) -> Result<ServerHeartbeatResponse, String> {
        match self {
            Self::Grpc { client, target } => client
                .datanode_heartbeat_grpc(target, request)
                .map_err(|error| error.to_string()),
            Self::Http {
                endpoints,
                preferred,
            } => Self::http_request::<_, ServerHeartbeatResponse>(
                endpoints,
                preferred,
                "/servers/heartbeat",
                request,
                |response| &response.status,
            ),
        }
    }
}
