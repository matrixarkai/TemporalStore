// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Ranked reads over several keys through the proxy.
//!
//! A batch routes each query by its own key and answers in request order. A fan-in read is merged across its keys by
//! the shard that holds them, so the proxy forwards it unchanged when one shard holds every key and refuses it, with
//! a name for the reason, when they are spread over several.

use super::*;
use crate::meta::{MetaEntityState, ServerEndpoint, TableMetaInfo, TableShard, TableTopologyResponse};
use crate::sdk::{TemporalStoreSdkExecutor, TemporalStoreTonicAdapter};
use crate::types::{RankedCells, WindowReduceRankSpec, WindowReduceScore, WindowReduceWindow};
use std::sync::Mutex;

const FIRST_SHARD: u64 = 75;
const SHARDS: u64 = 2;

/// What a datanode was asked: (shard, first key, how many keys the read named).
type Served = Arc<Mutex<Vec<(u64, String, usize)>>>;

/// Answers every rank read with a `RankedCells` whose `samples` is the number after the `q` in its (first) key, and
/// whose `keys` is the shard that served it, and remembers what it was asked.
struct Marking {
    served: Served,
}

impl Marking {
    fn answer(&self, shard_id: u64, command: Command) -> ExecuteResponse {
        let (key, named) = match command {
            Command::WindowReduceRank { key, .. } => (key, 1),
            Command::WindowReduceFanInRank { keys, .. } => (keys[0].clone(), keys.len()),
            other => panic!("a ranked read must reach the datanode as a rank read, got {other:?}"),
        };
        let marker: usize = key.rsplit('q').next().unwrap().parse().unwrap();
        self.served.lock().unwrap().push((shard_id, key, named));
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

fn owner(key: &str) -> u64 {
    crate::client::shard_id_for_key(key, FIRST_SHARD, SHARDS, FIRST_SHARD)
}

/// A key named `cells<n>q<index>` that the table's two shards split between them: the first one found for `shard`.
fn key_on(shard: u64, index: usize) -> String {
    (0..).map(|n| format!("cells{n}q{index}")).find(|key| owner(key) == shard).unwrap()
}

fn spec() -> WindowReduceRankSpec {
    WindowReduceRankSpec::new(WindowReduceWindow::LastN { n: 4 }, WindowReduceScore::Time, 3)
}

struct Fixture {
    served: Served,
    client: v1::proxy_service_client::ProxyServiceClient<tonic::transport::Channel>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Fixture {
    async fn send(&mut self, command: Command) -> v1::ProxyStreamEvent {
        self.send_in("cells", command).await
    }

    async fn send_in(&mut self, namespace: &str, command: Command) -> v1::ProxyStreamEvent {
        let request = v1::ProxyStreamRequest {
            namespace_name: namespace.to_owned(),
            table_name: "ranked".to_owned(),
            kind: Some(v1::proxy_stream_request::Kind::Execute(v1::ExecuteRequest {
                command: crate::shared_store::command_to_sdk_proto(&command),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut replies =
            self.client.proxy_execute_stream(tonic::codegen::tokio_stream::iter([request])).await.unwrap().into_inner();
        replies.message().await.unwrap().unwrap()
    }

    fn served(&self) -> Vec<(u64, String, usize)> {
        self.served.lock().unwrap().clone()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// A proxy over a table of two shards that one datanode serves, and a client of that proxy.
async fn fixture() -> Fixture {
    let served: Served = Arc::new(Mutex::new(Vec::new()));
    let datanode = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = datanode.local_addr().unwrap().to_string();
    let backend_served = served.clone();
    let backend = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(v1::temporal_store_service_server::TemporalStoreServiceServer::new(
                TemporalStoreTonicAdapter::new(Marking { served: backend_served }),
            ))
            .serve_with_incoming(TcpIncoming::from_listener(datanode, true, None).unwrap())
            .await;
    });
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
    let relay = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(relay_service(proxy))
            .serve_with_incoming(TcpIncoming::from_listener(listener, true, None).unwrap())
            .await;
    });
    let client =
        v1::proxy_service_client::ProxyServiceClient::connect(format!("http://{proxy_address}")).await.unwrap();
    Fixture { served, client, tasks: vec![backend, relay] }
}

fn batch_of(keys: &[String]) -> Command {
    Command::WindowReduceRankBatch {
        queries: keys
            .iter()
            .map(|key| crate::types::WindowReduceRankBatchItem { key: key.clone(), spec: spec() })
            .collect(),
    }
}

#[tokio::test]
async fn a_rank_batch_routes_each_query_by_its_own_key_and_answers_in_request_order() {
    let mut fixture = fixture().await;
    // Queries alternate between the two shards, so the answer order cannot be the order the shards were visited.
    let keys: Vec<String> = (0..6).map(|i| key_on(FIRST_SHARD + (i as u64 % 2), i)).collect();

    let full = fixture.send(batch_of(&keys)).await;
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
    let mut seen = fixture.served();
    seen.sort();
    assert_eq!(seen.len(), 6, "every query is read exactly once");
    for (shard_id, key, _) in &seen {
        assert_eq!(*shard_id, owner(key));
    }
    assert!(seen.iter().any(|(shard, ..)| *shard == FIRST_SHARD));
    assert!(seen.iter().any(|(shard, ..)| *shard == FIRST_SHARD + 1));

    // An empty batch is an empty answer, and reaches no datanode.
    let empty = fixture.send(batch_of(&[])).await;
    assert!(empty.status.as_ref().unwrap().ok, "{:?}", empty.status);
    let response = empty.execute.unwrap().response.unwrap();
    assert_eq!(response.result_kind, v1::CommandResultKind::WindowReduceRankings as i32);
    assert!(response.rankings.is_empty());
    assert_eq!(fixture.served().len(), 6, "an empty batch must not reach a datanode");

    // Nothing to route is not nothing to admit: an empty batch with no namespace is refused like any other request.
    let refused = fixture.send_in("", batch_of(&[])).await;
    let status = refused.status.unwrap();
    assert!(!status.ok);
    assert_eq!(status.code, "invalid_request");
    assert!(refused.execute.is_none());
}

#[tokio::test]
async fn a_fan_in_over_keys_one_shard_holds_is_forwarded_whole_to_that_shard() {
    let mut fixture = fixture().await;
    for shard in [FIRST_SHARD, FIRST_SHARD + 1] {
        let keys: Vec<String> = (3..6).map(|i| key_on(shard, i)).collect();
        let reply = fixture.send(Command::WindowReduceFanInRank { keys: keys.clone(), spec: spec() }).await;
        assert!(reply.status.as_ref().unwrap().ok, "{:?}", reply.status);
        let response = reply.execute.unwrap().response.unwrap();
        assert_eq!(response.result_kind, v1::CommandResultKind::WindowReduceRanking as i32);
        let ranked = response.ranked.unwrap();
        assert_eq!(ranked.keys as u64, shard, "the read must be served by the shard that holds the keys");
        assert_eq!(ranked.samples, 3, "the read must reach the shard with its first key");
    }
    let seen = fixture.served();
    assert_eq!(seen.len(), 2, "one datanode call per fan-in");
    assert!(seen.iter().all(|(_, _, named)| *named == 3), "the shard must receive every key, not a share of them");
}

#[tokio::test]
async fn a_fan_in_over_keys_on_different_shards_is_refused_by_name_and_reaches_no_datanode() {
    let mut fixture = fixture().await;
    let keys = vec![key_on(FIRST_SHARD, 0), key_on(FIRST_SHARD + 1, 1)];
    let reply = fixture.send(Command::WindowReduceFanInRank { keys, spec: spec() }).await;
    let status = reply.status.unwrap();
    assert!(!status.ok);
    assert_eq!(status.code, "cross_shard_fan_in_unsupported");
    assert!(status.message.contains("one shard"), "{}", status.message);
    assert!(reply.execute.is_none());
    assert!(fixture.served().is_empty(), "a refused fan-in must not reach a datanode");

    let none = fixture.send(Command::WindowReduceFanInRank { keys: Vec::new(), spec: spec() }).await;
    let status = none.status.unwrap();
    assert!(!status.ok);
    assert_eq!(status.code, "invalid_request");
    assert!(fixture.served().is_empty());
}
