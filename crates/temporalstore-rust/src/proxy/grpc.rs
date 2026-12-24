// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::client::{
    protobuf_command_key, window_reduce_fan_in_keys, window_reduce_rank_batch_queries, ClientError,
    ProtobufBatchExecuteReply, ProtobufExecuteReply, TemporalStoreTable,
};
use crate::sdk::v1;
use bytes::Bytes;
use prost::Message;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::pin::Pin;
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{server::TcpIncoming, Server};
use tonic::{Request, Response, Status as RpcStatus, Streaming};

const MESSAGE_LIMIT: usize = 40 * 1024 * 1024;

include!(concat!(
    env!("OUT_DIR"),
    "/temporalstore.v1.ProxyService.rs"
));

// The public message fields are embedded protobufs. Prost decodes these
// fields as byte slices so the relay can inspect keys and forward the payload.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RelayRequest {
    #[prost(oneof = "RelayOperation", tags = "1, 2, 3")]
    operation: Option<RelayOperation>,
    #[prost(string, tag = "4")]
    namespace: String,
    #[prost(string, tag = "5")]
    table_name: String,
    #[prost(bool, tag = "6")]
    acknowledge_only: bool,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum RelayOperation {
    #[prost(message, tag = "1")]
    Execute(RelayExecute),
    #[prost(message, tag = "2")]
    Batch(RelayBatch),
    #[prost(message, tag = "3")]
    Sync(v1::SyncTopologyRequest),
}

#[derive(Clone, PartialEq, prost::Message)]
struct RelayExecute {
    #[prost(uint64, tag = "2")]
    trace_id: u64,
    #[prost(bytes = "bytes", optional, tag = "3")]
    command: Option<Bytes>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RelayBatch {
    #[prost(uint64, tag = "2")]
    trace_id: u64,
    #[prost(bytes = "bytes", repeated, tag = "3")]
    commands: Vec<Bytes>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct CommandReplyStatus {
    #[prost(message, optional, tag = "1")]
    status: Option<CommandReplySuccess>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct CommandReplySuccess {
    #[prost(bool, tag = "1")]
    ok: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct RelayEvent {
    #[prost(message, optional, tag = "1")]
    status: Option<v1::Status>,
    #[prost(uint64, tag = "2")]
    topology_version: u64,
    #[prost(message, optional, tag = "3")]
    execute: Option<ProtobufExecuteReply>,
    #[prost(message, optional, tag = "4")]
    batch: Option<ProtobufBatchExecuteReply>,
    #[prost(string, repeated, tag = "5")]
    route_refreshes: Vec<String>,
}

type ReplyStream<T> = ReceiverStream<Result<T, RpcStatus>>;
type RelayStream<T> = Pin<Box<dyn futures_util::Stream<Item = Result<T, RpcStatus>> + Send>>;

fn wire_status(status: Status) -> v1::Status {
    v1::Status {
        ok: status.ok,
        code: status.code,
        message: status.message,
    }
}

fn client_status(error: ClientError) -> Status {
    Status::error(proxy_client_error_code(&error), error.to_string())
}

fn retryable_read_status(status: Option<&v1::Status>) -> bool {
    status.is_some_and(|status| {
        matches!(status.code.as_str(), "status_error" | "raft_not_leader" | "load_version_mismatch")
    })
}

fn relay_batch_event(
    mut reply: ProtobufBatchExecuteReply, count: usize, acknowledge_only: bool,
) -> RelayEvent {
    if acknowledge_only
        && reply.status.as_ref().is_some_and(|status| status.ok)
        && reply.responses.len() == count
        && reply.responses.iter().all(|response| {
            CommandReplyStatus::decode(response.as_ref())
                .is_ok_and(|reply| reply.status.is_some_and(|status| status.ok))
        })
    {
        reply.acknowledged_count = Some(count as u64);
        reply.responses.clear();
    }
    RelayEvent {
        status: reply.status.clone(),
        topology_version: reply.topology_version,
        batch: Some(reply),
        ..Default::default()
    }
}

async fn blocking<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, Status> + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| Status::error("server_error", error.to_string()))?
}

fn relay_stream<A, B, F>(
    requests: Streaming<A>,
    handle: impl FnMut(A) -> F + Send + 'static,
) -> RelayStream<B>
where
    A: Send + 'static,
    B: Send + 'static,
    F: std::future::Future<Output = B> + Send + 'static,
{
    // Poll one inbound frame and its reply together with the outbound stream.
    // Dropping the outbound stream also cancels its pending relay operation.
    Box::pin(futures_util::stream::unfold(Some((requests, handle)), |state| async move {
        let (mut requests, mut handle) = state?;
        match requests.message().await {
            Ok(Some(request)) => Some((Ok(handle(request).await), Some((requests, handle)))),
            Ok(None) => None,
            Err(error) => Some((Err(error), None)),
        }
    }))
}

impl ProxyService {
    /// Start the protobuf proxy on an explicitly configured address.
    pub fn start_grpc(&self, addr: &str) -> io::Result<SocketAddr> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        // Keep the relay and the upstream gRPC channels on the same runtime.
        let runtime = crate::client::grpc_runtime().map_err(io::Error::other)?;
        let incoming = {
            let _runtime = runtime.enter();
            let listener = tokio::net::TcpListener::from_std(listener)?;
            TcpIncoming::from_listener(listener, true, None).map_err(io::Error::other)?
        };
        let proxy = self.clone();
        runtime.spawn(async move {
            if let Err(error) = Server::builder()
                .add_service(relay_service(proxy))
                .serve_with_incoming(incoming)
                .await
            {
                tracing::error!(%address, %error, "temporalstore proxy gRPC listener failed");
            }
        });
        Ok(address)
    }

    fn admit_relay<'a>(
        &'a self,
        namespace: &str,
        keys: &[(&str, bool)],
    ) -> Result<ProxyInflightGuard<'a>, Status> {
        if namespace.is_empty() {
            return Err(Status::error("invalid_request", "namespace is required"));
        }
        let is_write = keys.iter().any(|(_, read)| !read);
        let (rejection, max_requests, max_writes) = self.with_options(|options| {
            let rejection = proxy_account_rejection(options, namespace)
                .map(|status| (status, ProxyRejectionKind::Account))
                .or_else(|| {
                    proxy_serving_rejection(options, is_write)
                        .map(|status| (status, ProxyRejectionKind::Policy))
                })
                .or_else(|| {
                    keys.iter()
                        .find_map(|(key, _)| proxy_drop_rejection(options, key))
                        .map(|status| (status, ProxyRejectionKind::Policy))
                });
            (
                rejection,
                options.max_inflight_requests,
                options.max_inflight_write_requests,
            )
        });
        if let Some((status, kind)) = rejection {
            return Err(self.reject(status, kind));
        }
        self.inner
            .inflight
            .try_acquire(is_write, max_requests, max_writes)
            .map_err(|error| self.reject(error.status(), ProxyRejectionKind::Inflight))
    }

    async fn relay_table(
        &self,
        namespace: String,
        table_name: String,
    ) -> Result<TemporalStoreTable, Status> {
        if table_name.is_empty() || table_name.contains('/') || namespace.contains('/') {
            return Err(Status::error(
                "invalid_request",
                "invalid namespace or table",
            ));
        }
        let names = self.with_client(|client| client.cached_table_or_names(namespace, table_name));
        match names {
            Ok(table) => Ok(table),
            Err((namespace, table_name)) => {
                let proxy = self.clone();
                blocking(move || {
                    proxy
                        .table_for_request(namespace, table_name)
                        .map_err(client_status)
                })
                .await
            }
        }
    }

    async fn relay_execute(&self, request: RelayRequest) -> RelayEvent {
        let result = match request.operation {
            Some(RelayOperation::Execute(execute)) => {
                self.relay_single(request.namespace, request.table_name, execute)
                    .await
            }
            Some(RelayOperation::Batch(batch)) => {
                self.relay_batch(
                    request.namespace, request.table_name, batch, request.acknowledge_only,
                ).await
            }
            Some(RelayOperation::Sync(sync)) => {
                self.relay_sync(request.namespace, request.table_name, sync)
                    .await
            }
            None => Err(Status::error(
                "invalid_request",
                "proxy operation is required",
            )),
        };
        result.unwrap_or_else(|status| RelayEvent {
            status: Some(wire_status(status)),
            ..Default::default()
        })
    }

    async fn relay_single(
        &self,
        namespace: String,
        table_name: String,
        request: RelayExecute,
    ) -> Result<RelayEvent, Status> {
        self.inner.execute_requests.fetch_add(1, Ordering::Relaxed);
        let command = request
            .command
            .ok_or_else(|| Status::error("invalid_request", "command is required"))?;
        if let Some(queries) = window_reduce_rank_batch_queries(&command)
            .map_err(|error| Status::error("invalid_request", error.to_string()))?
        {
            return self.relay_rank_batch(namespace, table_name, queries, request.trace_id).await;
        }
        // A fan-in read names several keys and is merged across them by the shard that holds them, so it is routed
        // by its first key and must find every key on that shard (checked below, once the table is known).
        let fan_in = window_reduce_fan_in_keys(&command)
            .map_err(|error| Status::error("invalid_request", error.to_string()))?;
        let routing = match &fan_in {
            Some(keys) => (
                keys.first()
                    .map(String::as_str)
                    .ok_or_else(|| Status::error("invalid_request", "a fan-in read must name at least one key"))?,
                true,
            ),
            None => relay_routing(&command)?,
        };
        let _admitted = self.admit_relay(&namespace, &[routing])?;
        let table = self.relay_table(namespace, table_name).await?;
        if let Some(keys) = &fan_in {
            let first = table.shard_id_for_key(&keys[0]);
            if let Some(other) = keys.iter().find(|key| table.shard_id_for_key(key) != first) {
                return Err(Status::error(
                    "cross_shard_fan_in_unsupported",
                    format!(
                        "a fan-in read must name keys held by one shard, but {:?} and {:?} are held by different shards",
                        keys[0], other
                    ),
                ));
            }
        }
        let mut response = table
            .execute_routed_protobuf(&command, routing, request.trace_id)
            .await;
        if routing.1
            && match &response {
                Ok(reply) => retryable_read_status(reply.status.as_ref()),
                Err(error) => matches!(error, ClientError::Status(_)),
            }
            && self.with_options(|options| options.refresh_route_on_backend_error)
            && table.refresh_protobuf_topology_after_backend_error().await.is_ok()
        {
            response = table
                .execute_routed_protobuf(&command, routing, request.trace_id)
                .await;
        }
        let response = response.map_err(client_status)?;
        Ok(RelayEvent {
            status: response.status.clone(),
            topology_version: response.topology_version,
            execute: Some(response),
            ..Default::default()
        })
    }

    /// A ranked read over several keys, answered by routing each query by its OWN key. The queries are
    /// independent reads, so the proxy sends them as one routed batch of single-key rank reads, which the
    /// existing batch path already splits by owning shard and returns in request order, and rebuilds the one
    /// `rankings` answer the caller asked for. A query for a key the shard does not hold answers empty, and a
    /// query that cannot be served carries its reason inside its own `RankedCells`; neither touches the others.
    async fn relay_rank_batch(
        &self,
        namespace: String,
        table_name: String,
        queries: Vec<Bytes>,
        trace_id: u64,
    ) -> Result<RelayEvent, Status> {
        let ok = || v1::Status { ok: true, code: "ok".to_string(), message: String::new() };
        let answer = |rankings: Vec<v1::RankedCells>, topology_version: u64| {
            let response = v1::CommandResponse {
                result_kind: v1::CommandResultKind::WindowReduceRankings as i32,
                status: Some(ok()),
                rankings,
                ..Default::default()
            };
            RelayEvent {
                status: Some(ok()),
                topology_version,
                execute: Some(ProtobufExecuteReply {
                    status: Some(ok()),
                    response: Some(Bytes::from(response.encode_to_vec())),
                    topology_version,
                }),
                ..Default::default()
            }
        };
        if queries.is_empty() {
            // Nothing to route, but the request is still admitted (namespace, account, in-flight) like any other.
            let _admitted = self.admit_relay(&namespace, &[])?;
            return Ok(answer(Vec::new(), 0));
        }
        let routing = queries.iter().map(relay_routing).collect::<Result<Vec<_>, _>>()?;
        let _admitted = self.admit_relay(&namespace, &routing)?;
        let table = self.relay_table(namespace, table_name).await?;
        let execute = || {
            table.execute_routed_protobuf_batch(&queries, &routing, trace_id, MESSAGE_LIMIT, true, false)
        };
        let mut reply = execute().await;
        if reply.as_ref().is_ok_and(|reply| retryable_read_status(reply.status.as_ref()))
            && self.with_options(|options| options.refresh_route_on_backend_error)
            && table.refresh_protobuf_topology_after_backend_error().await.is_ok()
        {
            reply = execute().await;
        }
        let reply = reply.map_err(client_status)?;
        if reply.status.as_ref().is_some_and(|status| !status.ok) {
            return Ok(RelayEvent {
                status: reply.status.clone(),
                topology_version: reply.topology_version,
                ..Default::default()
            });
        }
        if reply.responses.len() != queries.len() {
            return Err(Status::error("invalid_batch", "datanode returned an incomplete batch"));
        }
        let mut rankings = Vec::with_capacity(queries.len());
        for response in &reply.responses {
            let response = v1::CommandResponse::decode(response.as_ref())
                .map_err(|error| Status::error("invalid_response", error.to_string()))?;
            if response.status.as_ref().is_some_and(|status| !status.ok) {
                return Ok(RelayEvent {
                    status: response.status.clone(),
                    topology_version: reply.topology_version,
                    ..Default::default()
                });
            }
            rankings.push(response.ranked.unwrap_or_default());
        }
        Ok(answer(rankings, reply.topology_version))
    }

    async fn relay_batch(
        &self,
        namespace: String,
        table_name: String,
        request: RelayBatch,
        acknowledge_only: bool,
    ) -> Result<RelayEvent, Status> {
        self.inner
            .batch_execute_requests
            .fetch_add(1, Ordering::Relaxed);
        if request.commands.is_empty() {
            return Err(Status::error(
                "invalid_request",
                "batch must contain commands",
            ));
        }
        let routing = request
            .commands
            .iter()
            .map(relay_routing)
            .collect::<Result<Vec<_>, _>>()?;
        if acknowledge_only && routing.iter().any(|(_, read)| *read) {
            return Err(Status::error(
                "invalid_request",
                "write acknowledgement requires a write-only batch",
            ));
        }
        let _admitted = self.admit_relay(&namespace, &routing)?;
        let table = self.relay_table(namespace, table_name).await?;
        let execute = || {
            table.execute_routed_protobuf_batch(
                &request.commands,
                &routing,
                request.trace_id,
                MESSAGE_LIMIT,
                true,
                acknowledge_only,
            )
        };
        let mut reply = execute().await;
        if reply.as_ref().is_ok_and(|reply| retryable_read_status(reply.status.as_ref()))
            && routing.iter().all(|(_, read)| *read)
            && self.with_options(|options| options.refresh_route_on_backend_error)
            && table.refresh_protobuf_topology_after_backend_error().await.is_ok()
        {
            reply = execute().await;
        }
        Ok(relay_batch_event(reply.map_err(client_status)?, request.commands.len(), acknowledge_only))
    }

    async fn relay_hash_write(
        &self,
        namespace: String,
        table_name: String,
        write: &v1::proxy_hash_batch_write_request::Write,
        routing: &[(&str, bool)],
        acknowledge_only: bool,
    ) -> Result<RelayEvent, Status> {
        self.inner.batch_execute_requests.fetch_add(1, Ordering::Relaxed);
        let _admitted = self.admit_relay(&namespace, routing)?;
        let table = self.relay_table(namespace, table_name).await?;
        let reply = table.execute_routed_protobuf_hash_write(write, routing, MESSAGE_LIMIT, acknowledge_only)
            .await.map_err(client_status)?;
        Ok(relay_batch_event(reply, routing.len(), acknowledge_only))
    }

    async fn relay_hash_projection(
        &self, request: v1::ProxyHashBatchGetRequest,
    ) -> Result<RelayEvent, Status> {
        self.inner.batch_execute_requests.fetch_add(1, Ordering::Relaxed);
        if request.keys.is_empty() || request.keys.iter().any(String::is_empty) {
            return Err(Status::error("invalid_request", "projection must contain nonempty keys"));
        }
        // Older datanodes may require expanded commands. Bound that fallback before dispatch.
        let projection = v1::HashMultiGet { key: String::new(), fields: request.fields };
        let field_bytes = projection.encoded_len();
        let expanded = request.keys.iter().try_fold(0usize, |bytes, key| {
            bytes.checked_add(field_bytes)?.checked_add(key.len())?.checked_add(20)
        });
        if expanded.is_none_or(|size| size > MESSAGE_LIMIT) {
            return Err(Status::error("resource_exhausted", "expanded projection exceeds the proxy batch limit"));
        }
        let routing: Vec<_> = request.keys.iter().map(|key| (key.as_str(), true)).collect();
        let _admitted = self.admit_relay(&request.namespace_name, &routing)?;
        let table = self.relay_table(request.namespace_name, request.table_name).await?;
        let execute = || table.execute_routed_protobuf_projection(&routing, &projection.fields, MESSAGE_LIMIT);
        let mut reply = execute().await;
        if reply.as_ref().is_ok_and(|reply| retryable_read_status(reply.status.as_ref()))
            && self.with_options(|options| options.refresh_route_on_backend_error)
            && table.refresh_protobuf_topology_after_backend_error().await.is_ok()
        {
            reply = execute().await;
        }
        let reply = reply.map_err(client_status)?;
        Ok(RelayEvent {
            status: reply.status.clone(),
            topology_version: reply.topology_version,
            batch: Some(reply),
            ..Default::default()
        })
    }

    async fn relay_sync(
        &self,
        namespace: String,
        table_name: String,
        request: v1::SyncTopologyRequest,
    ) -> Result<RelayEvent, Status> {
        let mut tables = request.table_keys;
        if tables.is_empty() && !namespace.is_empty() && !table_name.is_empty() {
            tables.push(format!("{namespace}/{table_name}"));
        }
        if tables.is_empty() {
            return Err(Status::error("invalid_request", "table is required"));
        }
        let proxy = self.clone();
        let sync = blocking(move || {
            let _admitted = proxy.admit_topology_refresh()?;
            // Validate the complete scope before making control-plane requests.
            for table in &tables {
                let (ns, _) = split_table_key(table)?;
                if let Some(status) =
                    proxy.with_options(|options| proxy_account_rejection(options, ns))
                {
                    return Err(status);
                }
            }
            let topology = proxy.fetch_meta_topology_version(request.min_topology_version)?;
            let client = proxy.client();
            for table in &tables {
                let (ns, name) = split_table_key(table)?;
                client
                    .sync_table_topology(ns, name)
                    .map_err(client_status)?;
            }
            Ok(RelayEvent {
                status: Some(wire_status(topology.status)),
                topology_version: topology.current_topology_version,
                route_refreshes: tables,
                ..Default::default()
            })
        });
        if request.deadline_ms == 0 {
            sync.await
        } else {
            tokio::time::timeout(Duration::from_millis(request.deadline_ms), sync)
                .await
                .map_err(|_| Status::error("deadline_exceeded", "topology refresh timed out"))?
        }
    }

    async fn relay_callback(&self, request: v1::ProxyRouteCallback) -> v1::ProxyRouteAck {
        let table_key = request.table_key.clone();
        let shard_id = request.shard_id;
        let result = self
            .relay_sync(
                String::new(),
                String::new(),
                v1::SyncTopologyRequest {
                    table_keys: vec![request.table_key],
                    min_topology_version: request.topology_version,
                    deadline_ms: 0,
                },
            )
            .await;
        let (status, topology_version) = match result {
            Ok(event) => (event.status, event.topology_version),
            Err(status) => (Some(wire_status(status)), 0),
        };
        v1::ProxyRouteAck {
            status,
            table_key,
            shard_id,
            topology_version,
        }
    }
}

fn relay_routing(command: &Bytes) -> Result<(&str, bool), Status> {
    protobuf_command_key(command)
        .map_err(|error| Status::error("invalid_request", error.to_string()))
}

fn hash_write_routes(
    write: &v1::proxy_hash_batch_write_request::Write,
) -> Result<(Vec<(&str, bool)>, bool), RpcStatus> {
    use v1::proxy_hash_batch_write_request::Write;

    fn checked_routes<'a>(
        fields: &[String],
        rows: impl ExactSizeIterator<Item = (&'a str, usize)> + Clone,
        metadata_bytes: usize,
        wire_bytes: usize,
    ) -> Result<Vec<(&'a str, bool)>, RpcStatus> {
        let count = rows.len();
        if count == 0 {
            return Err(RpcStatus::invalid_argument("batch must contain commands"));
        }
        // Reserve room for old datanodes that need expanded protobuf commands.
        let field_bytes = fields.iter().fold(metadata_bytes + 40, |bytes, field| {
            bytes.saturating_add(field.len() + 14)
        });
        if wire_bytes.saturating_add(field_bytes.saturating_mul(count)) > MESSAGE_LIMIT {
            return Err(RpcStatus::resource_exhausted("expanded proxy hash write exceeds the batch limit"));
        }
        crate::sdk::check_shared_hash_write_shape(fields, count, rows.clone().map(|(_, size)| size), metadata_bytes)?;
        Ok(rows.map(|(key, _)| (key, false)).collect())
    }

    match write {
        Write::Unconditional(write) => Ok((checked_routes(
            &write.fields,
            write.rows.iter().map(|row| (row.key.as_str(), row.values.len())),
            0,
            write.encoded_len(),
        )?, write.acknowledge_only)),
        Write::Conditional(write) => Ok((checked_routes(
            &write.fields,
            write.rows.iter().map(|row| (row.key.as_str(), row.values.len())),
            write.timestamp_field.len(),
            write.encoded_len(),
        )?, false)),
    }
}

#[cfg(test)]
#[test]
fn compact_proxy_hash_write_preserves_field_order_and_explicit_zero_ttl() {
    use v1::command::Kind;
    use v1::proxy_hash_batch_write_request::Write;

    let request = |values| v1::ProxyHashBatchWriteRequest {
        namespace_name: "feast".into(),
        table_name: "features".into(),
        write: Some(Write::Conditional(v1::HashBatchTimestampRequest {
            fields: vec!["time".into(), "score".into()],
            timestamp_field: "time".into(),
            ttl_ms: Some(0),
            rows: vec![v1::HashBatchTimestampRow {
                key: "row".into(), timestamp_seconds: -1, timestamp_nanos: 7, values,
            }],
            ..Default::default()
        })),
    };
    let malformed = request(vec![b"ts".to_vec()]).write.unwrap();
    assert!(hash_write_routes(&malformed).is_err());
    let compact = request(vec![b"ts".to_vec(), b"7".to_vec()]).write.unwrap();
    assert_eq!(hash_write_routes(&compact).unwrap(), (vec![("row", false)], false));
    let expanded = crate::client::encode_legacy_hash_write(&compact, 0);
    let Some(Kind::HashMultiSetIfTimestampOlder(write)) =
        v1::Command::decode(expanded.as_ref()).unwrap().kind else {
        panic!("expected timestamp-conditioned write");
    };
    assert_eq!(write.timestamp_field, "time");
    assert_eq!((write.timestamp_seconds, write.timestamp_nanos, write.ttl_ms), (-1, 7, Some(0)));
    assert_eq!(write.entries.iter().map(|entry| entry.field.as_str()).collect::<Vec<_>>(), ["time", "score"]);
    assert_eq!(write.entries[1].value, b"7");
}

fn split_table_key(table: &str) -> Result<(&str, &str), Status> {
    table
        .split_once('/')
        .filter(|(namespace, table)| {
            !namespace.is_empty() && !table.is_empty() && !table.contains('/')
        })
        .ok_or_else(|| Status::error("invalid_request", "expected namespace/table"))
}

const PREFLIGHT_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Clone)]
struct GrpcRelay {
    proxy: ProxyService,
    preflight: Arc<tokio::sync::Mutex<Option<(std::time::Instant, Arc<ProxyPreflightReport>)>>>,
}

impl GrpcRelay {
    async fn preflight(&self) -> Result<Arc<ProxyPreflightReport>, Status> {
        let mut cached = self.preflight.lock().await;
        if let Some((observed, report)) = cached.as_ref() {
            if observed.elapsed() < PREFLIGHT_INTERVAL {
                return Ok(report.clone());
            }
        }
        let proxy = self.proxy.clone();
        let report = Arc::new(blocking(move || Ok(proxy.preflight_report())).await?);
        *cached = Some((std::time::Instant::now(), report.clone()));
        Ok(report)
    }
}

fn relay_service(proxy: ProxyService) -> proxy_service_server::ProxyServiceServer<GrpcRelay> {
    proxy_service_server::ProxyServiceServer::new(GrpcRelay {
        proxy,
        preflight: Default::default(),
    })
    .max_decoding_message_size(MESSAGE_LIMIT)
    .max_encoding_message_size(MESSAGE_LIMIT)
}

#[tonic::async_trait]
impl proxy_service_server::ProxyService for GrpcRelay {
    type ProxyExecuteStreamStream = RelayStream<RelayEvent>;
    type RouteCallbacksStream = RelayStream<v1::ProxyRouteAck>;
    type WatchProxyPreflightStream = ReplyStream<v1::ProxyPreflightEvent>;

    async fn proxy_execute(
        &self,
        request: Request<RelayRequest>,
    ) -> Result<Response<RelayEvent>, RpcStatus> {
        Ok(Response::new(self.proxy.relay_execute(request.into_inner()).await))
    }

    async fn proxy_batch_hash_multi_get(
        &self,
        request: Request<v1::ProxyHashBatchGetRequest>,
    ) -> Result<Response<RelayEvent>, RpcStatus> {
        let reply = self.proxy.relay_hash_projection(request.into_inner()).await
            .unwrap_or_else(|status| RelayEvent {
                status: Some(wire_status(status)),
                ..Default::default()
            });
        Ok(Response::new(reply))
    }

    async fn proxy_batch_hash_write(
        &self,
        request: Request<v1::ProxyHashBatchWriteRequest>,
    ) -> Result<Response<RelayEvent>, RpcStatus> {
        let request = request.into_inner();
        let write = request.write.ok_or_else(|| RpcStatus::invalid_argument("hash write is required"))?;
        let (routing, acknowledge_only) = hash_write_routes(&write)?;
        let event = self.proxy.relay_hash_write(
            request.namespace_name, request.table_name, &write, &routing, acknowledge_only,
        ).await.unwrap_or_else(|status| RelayEvent {
            status: Some(wire_status(status)),
            ..Default::default()
        });
        Ok(Response::new(event))
    }

    async fn proxy_execute_stream(
        &self,
        request: Request<Streaming<RelayRequest>>,
    ) -> Result<Response<Self::ProxyExecuteStreamStream>, RpcStatus> {
        let proxy = self.proxy.clone();
        Ok(Response::new(relay_stream(
            request.into_inner(),
            move |request| {
                let proxy = proxy.clone();
                async move { proxy.relay_execute(request).await }
            },
        )))
    }

    async fn route_callbacks(
        &self,
        request: Request<Streaming<v1::ProxyRouteCallback>>,
    ) -> Result<Response<Self::RouteCallbacksStream>, RpcStatus> {
        let proxy = self.proxy.clone();
        Ok(Response::new(relay_stream(
            request.into_inner(),
            move |request| {
                let proxy = proxy.clone();
                async move { proxy.relay_callback(request).await }
            },
        )))
    }

    async fn watch_proxy_preflight(
        &self,
        request: Request<v1::ProxyPreflightWatchRequest>,
    ) -> Result<Response<Self::WatchProxyPreflightStream>, RpcStatus> {
        let request = request.into_inner();
        let relay = self.clone();
        let (send, receive) = mpsc::channel(1);
        tokio::spawn(async move {
            let mut last = None;
            let mut ticks = tokio::time::interval(PREFLIGHT_INTERVAL);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = send.closed() => break,
                    _ = ticks.tick() => {}
                }
                let report = match relay.preflight().await {
                    Ok(report) => report,
                    Err(status) => {
                        let _ = send.send(Err(RpcStatus::unavailable(status.message))).await;
                        break;
                    }
                };
                let topology_version = report.authoritative_topology_version;
                let degraded = !report.degraded_reasons.is_empty();
                let mut warnings = report.degraded_reasons.clone();
                if request.include_routes && topology_version < request.min_topology_version {
                    warnings.push("requested topology is not available".to_string());
                }
                if request.include_policy && !report.policy.serving_writes {
                    warnings.push("proxy is refusing writes".to_string());
                }
                let event = v1::ProxyPreflightEvent {
                    status: Some(wire_status(report.status.clone())),
                    topology_version,
                    degraded,
                    warnings,
                };
                if last.as_ref() != Some(&event) {
                    last = Some(event.clone());
                    if send.send(Ok(event)).await.is_err() {
                        break;
                    }
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(receive)))
    }
}

#[cfg(test)]
#[path = "feature_reduce_grpc_tests.rs"]
mod feature_reduce_grpc_tests;

#[cfg(test)]
#[path = "rank_batch_grpc_tests.rs"]
mod rank_batch_grpc_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::{
        MetaEntityState, ServerEndpoint, TableMetaInfo, TableShard, TableTopologyResponse,
    };
    use crate::sdk::{TemporalStoreSdkExecutor, TemporalStoreTonicAdapter};

    struct Echo {
        batch_calls: Arc<std::sync::atomic::AtomicUsize>,
        read_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TemporalStoreSdkExecutor for Echo {
        fn execute_sdk(&self, _request: ExecuteRequest) -> ExecuteResponse {
            panic!("expected generation-fenced execution");
        }

        fn execute_checked_sdk(
            &self,
            request: ExecuteRequest,
            load_version: u64,
        ) -> ExecuteResponse {
            assert_eq!((request.shard_id, load_version), (75, 17));
            if let Command::StringGet { key } = &request.command {
                assert_eq!(key, "chunk");
                let status = if self.read_calls.fetch_add(1, Ordering::Relaxed) == 0 {
                    Status::error("load_version_mismatch", "stale test route")
                } else {
                    Status::ok()
                };
                return ExecuteResponse {
                    status,
                    response: crate::types::CommandResponse::Bytes { value: None },
                };
            }
            let Command::StringSet { key, value } = request.command else {
                panic!("expected binary StringSet");
            };
            assert_eq!(key, "chunk");
            ExecuteResponse {
                status: Status::ok(),
                response: crate::types::CommandResponse::Bytes { value: Some(value) },
            }
        }
        fn batch_execute_checked_sdk(
            &self,
            request: BatchExecuteRequest,
            load_version: u64,
        ) -> BatchExecuteResponse {
            assert_eq!(request.commands.len(), 2);
            self.batch_calls.fetch_add(1, Ordering::Relaxed);
            BatchExecuteResponse {
                status: Status::ok(),
                responses: request
                    .commands
                    .into_iter()
                    .map(|command| {
                        self.execute_checked_sdk(
                            ExecuteRequest {
                                shard_id: request.shard_id,
                                command,
                            },
                            load_version,
                        )
                    })
                    .collect(),
            }
        }
    }

    #[tokio::test]
    async fn typed_proxy_stream_routes_binary_payloads_with_account_admission() {
        let primary_available = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let meta_primary_available = primary_available.clone();
        let batch_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let read_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let datanode = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let datanode_addr = datanode.local_addr().unwrap().to_string();
        let datanode = tokio::spawn(
            Server::builder()
                .add_service(
                    v1::temporal_store_service_server::TemporalStoreServiceServer::new(
                        TemporalStoreTonicAdapter::new(Echo {
                            batch_calls: batch_calls.clone(),
                            read_calls: read_calls.clone(),
                        }),
                    ),
                )
                .serve_with_incoming(TcpIncoming::from_listener(datanode, true, None).unwrap()),
        );
        let meta = TcpListener::bind("127.0.0.1:0").unwrap();
        let meta_addr = meta.local_addr().unwrap().to_string();
        let endpoint = ServerEndpoint {
            server_addr: datanode_addr.clone(),
            grpc_addr: Some(datanode_addr),
            location: String::new(),
        };
        let version = serde_json::json!({
            "status": Status::ok(), "current_topology_version": 3, "old_topology_version": 0,
            "unchanged": false, "server_count": 1, "proxy_count": 0, "table_count": 1,
            "shard_route_count": 1, "normal_servers": 1, "frozen_servers": 0, "dropped_servers": 0,
            "normal_proxies": 0, "frozen_proxies": 0, "dropped_proxies": 0,
            "normal_tables": 1, "frozen_tables": 0, "dropped_tables": 0, "changed_tables": [],
        });
        thread::spawn(move || {
            crate::http::serve_listener(meta, move |request| match request.path.as_str() {
                "/tables/topology" => crate::http::json_response(
                    200,
                    &TableTopologyResponse {
                        status: Status::ok(),
                        table: Some(TableMetaInfo {
                            table_id: 1,
                            namespace: "kvcache".to_string(),
                            table_name: "model".to_string(),
                            state: MetaEntityState::Normal,
                            topology_version: 3,
                            first_shard_id: 75,
                            shard_count: 1,
                            replica_count: 1,
                            partition_version: 0,
                            serving_options: Default::default(),
                        }),
                        shards: vec![TableShard {
                            shard_id: 75,
                            start_bucket: 0,
                            end_bucket: 1,
                            primary: None,
                            replicas: Vec::new(),
                            primary_endpoint: meta_primary_available
                                .load(Ordering::Relaxed)
                                .then(|| endpoint.clone()),
                            replica_endpoints: Vec::new(),
                            load_version: 17,
                            raft_route: None,
                        }],
                        unchanged: false,
                    },
                ),
                "/meta/topology_version" => crate::http::json_response(200, &version),
                _ => crate::http::json_response(404, &Status::error("not_found", request.path)),
            })
            .unwrap();
        });
        let proxy = ProxyService::new(ProxyOptions {
            meta_addr,
            ingestion_account: "kvcache".to_string(),
            enforce_ingestion_account: true,
            io_timeout_ms: 3_000,
            connect_timeout_ms: 3_000,
            ..Default::default()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let listener = tokio::spawn(
            Server::builder()
                .add_service(relay_service(proxy))
                .serve_with_incoming(TcpIncoming::from_listener(listener, true, None).unwrap()),
        );
        let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .timeout(Duration::from_secs(5));
        let mut client = v1::proxy_service_client::ProxyServiceClient::new(endpoint.connect_lazy());
        let first = b"\x00\xff\xa1\x00";
        let second = b"\x80\x00\x9f";
        let command = |value: &[u8]| v1::Command {
            kind: Some(v1::command::Kind::StringSet(v1::StringSet {
                key: "chunk".to_string(),
                value: value.to_vec(),
                ttl_ms: 0,
            })),
        };
        let single = |namespace: &str| v1::ProxyStreamRequest {
            namespace_name: namespace.to_string(),
            table_name: "model".to_string(),
            kind: Some(v1::proxy_stream_request::Kind::Execute(
                v1::ExecuteRequest {
                    shard_id: 999,
                    trace_id: 17,
                    command: Some(command(first)),
                    load_version: Some(999),
                },
            )),
            ..Default::default()
        };
        let batch = v1::ProxyStreamRequest {
            namespace_name: "kvcache".to_string(),
            table_name: "model".to_string(),
            kind: Some(v1::proxy_stream_request::Kind::BatchExecute(
                v1::BatchExecuteRequest {
                    commands: vec![command(first), command(second)],
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let denied = client
            .proxy_execute(single("denied"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(denied.status.unwrap().code, "proxy_account_denied");
        let reply = client
            .proxy_execute(single("kvcache"))
            .await
            .unwrap()
            .into_inner();
        assert!(reply.status.unwrap().ok);
        assert_eq!(reply.execute.unwrap().response.unwrap().value, first);
        let frames = tonic::codegen::tokio_stream::iter([
            single("denied"),
            single("kvcache"),
            batch.clone(),
        ]);
        let mut stream = client
            .proxy_execute_stream(frames)
            .await
            .unwrap()
            .into_inner();
        let event = stream.message().await.unwrap().unwrap();
        assert_eq!(event.status.unwrap().code, "proxy_account_denied");
        let event = stream.message().await.unwrap().unwrap();
        assert!(event.status.unwrap().ok);
        assert_eq!(event.execute.unwrap().response.unwrap().value, first);
        let event = stream.message().await.unwrap().unwrap();
        assert!(event.status.unwrap().ok);
        let responses = event.batch_execute.unwrap().responses;
        assert_eq!(responses[0].value, first);
        assert_eq!(responses[1].value, second);
        assert_eq!(batch_calls.load(Ordering::Relaxed), 1);
        assert!(stream.message().await.unwrap().is_none());

        let acknowledgement = client.proxy_execute(v1::ProxyStreamRequest {
            acknowledge_only: true,
            ..batch.clone()
        }).await.unwrap().into_inner();
        assert!(acknowledgement.status.unwrap().ok);
        let acknowledged = acknowledgement.batch_execute.unwrap();
        assert_eq!(acknowledged.acknowledged_count, Some(2));
        assert!(acknowledged.responses.is_empty());
        assert_eq!(batch_calls.load(Ordering::Relaxed), 2);

        let mut frame = single("kvcache");
        if let Some(v1::proxy_stream_request::Kind::Execute(request)) = frame.kind.as_mut() {
            request.command = Some(v1::Command {
                kind: Some(v1::command::Kind::StringGet(v1::StringGet {
                    key: "chunk".to_string(),
                })),
            });
        }
        let frames = tonic::codegen::tokio_stream::iter([frame]);
        let mut read = client.proxy_execute_stream(frames).await.unwrap().into_inner();
        assert!(read.message().await.unwrap().unwrap().status.unwrap().ok);
        assert_eq!(read_calls.load(Ordering::Relaxed), 2);

        let callback = v1::ProxyRouteCallback {
            table_key: "kvcache/model".to_string(),
            shard_id: 75,
            topology_version: 2,
            ..Default::default()
        };
        let replies = tonic::codegen::tokio_stream::iter([callback.clone()]);
        let mut callbacks = client.route_callbacks(replies).await.unwrap().into_inner();
        let response = callbacks.message().await.unwrap().unwrap();
        assert!(response.status.unwrap().ok);
        assert_eq!((response.topology_version, response.shard_id), (3, 75));
        let mut preflight = client
            .watch_proxy_preflight(v1::ProxyPreflightWatchRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert!(preflight.message().await.unwrap().unwrap().status.is_some());
        primary_available.store(false, Ordering::Relaxed);
        let replies = tonic::codegen::tokio_stream::iter([callback]);
        let mut callbacks = client.route_callbacks(replies).await.unwrap().into_inner();
        assert!(
            callbacks
                .message()
                .await
                .unwrap()
                .unwrap()
                .status
                .unwrap()
                .ok
        );
        let frames = tonic::codegen::tokio_stream::iter([single("kvcache"), batch]);
        let mut unavailable = client
            .proxy_execute_stream(frames)
            .await
            .unwrap()
            .into_inner();
        for _ in 0..2 {
            let status = unavailable
                .message()
                .await
                .unwrap()
                .unwrap()
                .status
                .unwrap();
            assert_eq!(status.code, "raft_write_not_started");
        }
        assert_eq!(batch_calls.load(Ordering::Relaxed), 2);
        listener.abort();
        datanode.abort();
    }
}
