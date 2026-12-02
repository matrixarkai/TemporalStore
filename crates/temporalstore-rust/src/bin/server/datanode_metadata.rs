// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::sync::atomic::{AtomicUsize, Ordering};
use temporalstore_rust::client::{ClientOptions, TemporalStoreClient};

#[derive(Clone)]
enum DatanodeMetadata {
    Grpc {
        client: TemporalStoreClient,
        target: String,
    },
    Http {
        endpoints: Arc<[String]>,
        preferred: Arc<AtomicUsize>,
    },
}

fn datanode_metadata(http_addr: &str) -> DatanodeMetadata {
    let target = temporalstore_rust::env_flag::env_value("TS_META_GRPC_TARGET")
        .or_else(|| (http_addr == "127.0.0.1:17001").then(|| "127.0.0.1:17201".to_owned()));
    match target {
        Some(target) => {
            let options = HttpRequestOptions::default();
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
            endpoints: endpoints.into(),
            preferred: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn http_request<Req: Serialize, Res: serde::de::DeserializeOwned>(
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
                    HttpRequestOptions::default(),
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
                HttpRequestOptions::default(),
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

    fn address(&self) -> &str {
        match self {
            Self::Grpc { target, .. } => target,
            Self::Http {
                endpoints,
                preferred,
            } => &endpoints[preferred.load(Ordering::Relaxed)],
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
