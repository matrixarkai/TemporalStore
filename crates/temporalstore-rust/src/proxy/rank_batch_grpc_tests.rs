// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A ranked read over several keys routes each query by its own key, and answers in request order.

use super::*;
use crate::meta::{MetaEntityState, ServerEndpoint, TableMetaInfo, TableShard, TableTopologyResponse};
use crate::sdk::{TemporalStoreSdkExecutor, TemporalStoreTonicAdapter};
use crate::types::{RankedCells, WindowReduceRankSpec, WindowReduceScore, WindowReduceWindow};
use std::sync::Mutex;

const FIRST_SHARD: u64 = 75;
const SHARDS: u64 = 2;

/// Answers every rank read with a `RankedCells` whose `samples` is the number after the `q` in the key, and whose
/// `keys` is the shard that served it, and remembers (shard, key) for each read it served.
struct Marking {
    served: Arc<Mutex<Vec<(u64, String)>>>,
}

impl Marking {
    fn answer(&self, shard_id: u64, command: Command) -> ExecuteResponse {
        let Command::WindowReduceRank { key, .. } = command else {
            panic!("a rank batch must reach the datanode as single-key rank reads");
        };
        let marker: usize = key.rsplit('q').next().unwrap().parse().unwrap();
        self.served.lock().unwrap().push((shard_id, key));
        ExecuteResponse {
            status: Status::ok(),
            response: crate::types::CommandResponse::WindowReduceRanking {
                ranked: RankedCells { samples: marker, keys: shard_id as usize, ..Default::default() },
            },
        }
    }
}

impl TemporalStoreSdkExecutor for Marking {
    fn execute_sdk(&self, _request: ExecuteRequest) -> ExecuteResponse {
        panic!("expected generation-fenced execution");
    }

    fn execute_checked_sdk(&self, request: ExecuteRequest, load_version: u64) -> ExecuteResponse {
        assert_eq!(load_version, 17);
        self.answer(request.shard_id, request.command)
    }

    fn batch_execute_checked_sdk(&self, request: BatchExecuteRequest, load_version: u64) -> BatchExecuteResponse {
        assert_eq!(load_version, 17);
        BatchExecuteResponse {
            status: Status::ok(),
            responses: request.commands.into_iter().map(|command| self.answer(request.shard_id, command)).collect(),
        }
    }
}

/// A key named `<prefix>q<index>` that the table's two shards split between them: the first one found for each.
fn key_on(shard: u64, index: usize) -> String {
    (0..)
        .map(|n| format!("cells{n}q{index}"))
        .find(|key| crate::client::shard_id_for_key(key, FIRST_SHARD, SHARDS, FIRST_SHARD) == shard)
        .unwrap()
}

fn spec() -> WindowReduceRankSpec {
    WindowReduceRankSpec::new(WindowReduceWindow::LastN { n: 4 }, WindowReduceScore::Time, 3)
}

#[tokio::test]
async fn a_rank_batch_routes_each_query_by_its_own_key_and_answers_in_request_order() {
    let served = Arc::new(Mutex::new(Vec::new()));
    let datanode = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = datanode.local_addr().unwrap().to_string();
    let backend = tokio::spawn(
        Server::builder()
            .add_service(v1::temporal_store_service_server::TemporalStoreServiceServer::new(
                TemporalStoreTonicAdapter::new(Marking { served: served.clone() }),
            ))
            .serve_with_incoming(TcpIncoming::from_listener(datanode, true, None).unwrap()),
    );
    let meta = TcpListener::bind("127.0.0.1:0").unwrap();
    let meta_addr = meta.local_addr().unwrap().to_string();
    let endpoint = ServerEndpoint { server_addr: address.clone(), grpc_addr: Some(address), location: String::new() };
    let shard = move |shard_id: u64, bucket: u64| TableShard {
        shard_id,
        start_bucket: bucket,
        end_bucket: bucket + 1,
        primary: None,
        replicas: Vec::new(),
        primary_endpoint: Some(endpoint.clone()),
        replica_endpoints: Vec::new(),
        load_version: 17,
        raft_route: None,
    };
    thread::spawn(move || {
        crate::http::serve_listener(meta, move |request| match request.path.as_str() {
            "/tables/topology" => crate::http::json_response(
                200,
                &TableTopologyResponse {
                    status: Status::ok(),
                    table: Some(TableMetaInfo {
                        table_id: 1,
                        namespace: "cells".to_owned(),
                        table_name: "ranked".to_owned(),
                        state: MetaEntityState::Normal,
                        topology_version: 3,
                        first_shard_id: FIRST_SHARD,
                        shard_count: SHARDS,
                        replica_count: 1,
                        partition_version: 0,
                        serving_options: Default::default(),
                    }),
                    shards: vec![shard(FIRST_SHARD, 0), shard(FIRST_SHARD + 1, 1)],
                    unchanged: false,
                },
            ),
            "/meta/topology_version" => crate::http::json_response(
                200,
                &serde_json::json!({
                    "status": Status::ok(), "current_topology_version": 3, "old_topology_version": 0,
                    "unchanged": false, "server_count": 1, "proxy_count": 0, "table_count": 1,
                    "shard_route_count": 2, "normal_servers": 1, "frozen_servers": 0, "dropped_servers": 0,
                    "normal_proxies": 0, "frozen_proxies": 0, "dropped_proxies": 0,
                    "normal_tables": 1, "frozen_tables": 0, "dropped_tables": 0, "changed_tables": [],
                }),
            ),
            _ => crate::http::json_response(404, &Status::error("not_found", request.path)),
        })
        .unwrap()
    });
    let proxy = ProxyService::new(ProxyOptions {
        meta_addr,
        serving_mode: crate::proxy::ProxyServingMode::Readonly,
        ingestion_account: "cells".to_owned(),
        enforce_ingestion_account: true,
        io_timeout_ms: 3000,
        connect_timeout_ms: 3000,
        ..Default::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = listener.local_addr().unwrap();
    let relay = tokio::spawn(
        Server::builder()
            .add_service(relay_service(proxy))
            .serve_with_incoming(TcpIncoming::from_listener(listener, true, None).unwrap()),
    );
    let mut client =
        v1::proxy_service_client::ProxyServiceClient::connect(format!("http://{proxy_address}")).await.unwrap();

    // Queries alternate between the two shards, so the answer order cannot be the order the shards were visited.
    let keys: Vec<String> = (0..6).map(|i| key_on(FIRST_SHARD + (i as u64 % 2), i)).collect();
    let batch = |keys: &[String]| {
        let command = Command::WindowReduceRankBatch {
            queries: keys
                .iter()
                .map(|key| crate::types::WindowReduceRankBatchItem { key: key.clone(), spec: spec() })
                .collect(),
        };
        v1::ProxyStreamRequest {
            namespace_name: "cells".to_owned(),
            table_name: "ranked".to_owned(),
            kind: Some(v1::proxy_stream_request::Kind::Execute(v1::ExecuteRequest {
                command: crate::shared_store::command_to_sdk_proto(&command),
                ..Default::default()
            })),
            ..Default::default()
        }
    };
    let mut replies = client
        .proxy_execute_stream(tonic::codegen::tokio_stream::iter([batch(&keys), batch(&[])]))
        .await
        .unwrap()
        .into_inner();

    let full = replies.message().await.unwrap().unwrap();
    assert!(full.status.as_ref().unwrap().ok, "{:?}", full.status);
    let response = full.execute.unwrap().response.unwrap();
    assert_eq!(response.result_kind, v1::CommandResultKind::WindowReduceRankings as i32);
    assert_eq!(response.rankings.len(), 6);
    for (index, ranked) in response.rankings.iter().enumerate() {
        assert_eq!(ranked.samples as usize, index, "answer {index} is out of request order");
        assert_eq!(
            ranked.keys as u64,
            FIRST_SHARD + (index as u64 % 2),
            "query {index} was served by the shard that does not own its key"
        );
    }
    let mut seen = served.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen.len(), 6, "every query is read exactly once");
    for (shard_id, key) in &seen {
        assert_eq!(*shard_id, crate::client::shard_id_for_key(key, FIRST_SHARD, SHARDS, FIRST_SHARD));
    }
    assert!(seen.iter().any(|(shard, _)| *shard == FIRST_SHARD));
    assert!(seen.iter().any(|(shard, _)| *shard == FIRST_SHARD + 1));

    // An empty batch is an empty answer, and reaches no datanode.
    let empty = replies.message().await.unwrap().unwrap();
    assert!(empty.status.as_ref().unwrap().ok, "{:?}", empty.status);
    let response = empty.execute.unwrap().response.unwrap();
    assert_eq!(response.result_kind, v1::CommandResultKind::WindowReduceRankings as i32);
    assert!(response.rankings.is_empty());
    assert_eq!(served.lock().unwrap().len(), 6, "an empty batch must not reach a datanode");
    relay.abort();
    backend.abort();
}
