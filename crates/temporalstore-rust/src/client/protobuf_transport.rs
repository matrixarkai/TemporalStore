// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::sdk::v1;
use crate::sdk::v1::proxy_hash_batch_write_request::Write as SharedHashWrite;
use bytes::Bytes;
use futures_util::{stream, StreamExt};
use prost::encoding::{decode_key, decode_varint, skip_field, DecodeContext, WireType};
use prost::Message;
use tonic::client::Grpc;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};

const MESSAGE_LIMIT: usize = 40 * 1024 * 1024;
const MAX_CONCURRENT_SHARD_BATCHES: usize = 8;

pub(super) struct PointReadStream {
    requests: tokio::sync::mpsc::Sender<EncodedPointReadFrame>,
    replies: tonic::Streaming<EncodedPointReadEvent>,
}

impl std::fmt::Debug for PointReadStream {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("PointReadStream")
    }
}

// Embedded protobuf messages and byte strings use the same wire type. Keep
// the command serialized so relays can forward the original nested message.
#[derive(Clone, PartialEq, prost::Message)]
struct EncodedExecuteRequest {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    trace_id: u64,
    #[prost(bytes = "bytes", tag = "3")]
    command: Bytes,
    #[prost(uint64, optional, tag = "4")]
    load_version: Option<u64>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct EncodedPointReadFrame {
    #[prost(message, optional, tag = "1")]
    execute: Option<EncodedExecuteRequest>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct EncodedPointReadEvent {
    #[prost(message, optional, tag = "3")]
    execute: Option<ProtobufExecuteReply>,
}

/// The datanode's gRPC reply with its command response still serialized.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtobufExecuteReply {
    #[prost(message, optional, tag = "1")]
    pub status: Option<crate::sdk::v1::Status>,
    #[prost(bytes = "bytes", optional, tag = "2")]
    pub response: Option<Bytes>,
    #[prost(uint64, tag = "3")]
    pub topology_version: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct EncodedBatchExecuteRequest {
    #[prost(uint64, tag = "1")]
    shard_id: u64,
    #[prost(uint64, tag = "2")]
    trace_id: u64,
    #[prost(bytes = "bytes", repeated, tag = "3")]
    commands: Vec<Bytes>,
    #[prost(uint64, optional, tag = "4")]
    load_version: Option<u64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ProtobufBatchExecuteReply {
    #[prost(message, optional, tag = "1")]
    pub status: Option<crate::sdk::v1::Status>,
    #[prost(bytes = "bytes", repeated, tag = "2")]
    pub responses: Vec<Bytes>,
    #[prost(uint64, tag = "3")]
    pub topology_version: u64,
    #[prost(uint64, optional, tag = "4")]
    pub acknowledged_count: Option<u64>,
}

struct ProtobufShardBatch {
    shard_id: u64,
    route: Option<Arc<CachedGrpcPrimaryRoute>>,
    positions: Vec<usize>,
    read_only: bool,
}

#[derive(Clone, Copy)]
enum BatchSource<'a> {
    Commands(&'a [Bytes]),
    Projection(&'a [String]),
    HashWrite(&'a SharedHashWrite),
}

pub(crate) fn encode_legacy_hash_write(write: &SharedHashWrite, index: usize) -> Bytes {
    use v1::command::Kind;
    let entries = |fields: &[String], values: &[Vec<u8>]| {
        fields.iter().cloned().zip(values.iter().cloned())
            .map(|(field, value)| v1::HashEntry { field, value }).collect()
    };
    let kind = match write {
        SharedHashWrite::Unconditional(write) => {
            let row = &write.rows[index];
            let key = row.key.clone();
            let entries = entries(&write.fields, &row.values);
            match write.ttl_ms {
                Some(ttl_ms) => Kind::HashMultiSetWithTtl(v1::HashMultiSetWithTtl { key, entries, ttl_ms }),
                None => Kind::HashMultiSet(v1::HashMultiSet { key, entries }),
            }
        }
        SharedHashWrite::Conditional(write) => {
            let row = &write.rows[index];
            Kind::HashMultiSetIfTimestampOlder(v1::HashMultiSetIfTimestampOlder {
                key: row.key.clone(),
                timestamp_field: write.timestamp_field.clone(),
                timestamp_seconds: row.timestamp_seconds,
                timestamp_nanos: row.timestamp_nanos,
                entries: entries(&write.fields, &row.values),
                ttl_ms: write.ttl_ms,
            })
        }
    };
    Bytes::from(v1::Command { kind: Some(kind) }.encode_to_vec())
}

fn length_delimited<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], prost::DecodeError> {
    let size = usize::try_from(decode_varint(input)?)
        .map_err(|_| prost::DecodeError::new("field length overflows usize"))?;
    let (value, rest) = input
        .split_at_checked(size)
        .ok_or_else(|| prost::DecodeError::new("truncated field"))?;
    *input = rest;
    Ok(value)
}

/// The field number of the command variant a serialized `Command` selects, or `None` if the bytes do not start
/// with a length-delimited field.
pub(crate) fn protobuf_command_field(mut input: &[u8]) -> Option<u32> {
    match decode_key(&mut input) {
        Ok((field, WireType::LengthDelimited)) => Some(field),
        _ => None,
    }
}

/// The `Command` field number of a ranked read over several keys, named once so the proxy and its tests agree.
pub(crate) const WINDOW_REDUCE_RANK_BATCH_FIELD: u32 = 140;

/// The `Command` field number of a ranked read over several keys that is merged into one answer.
pub(crate) const WINDOW_REDUCE_FAN_IN_RANK_FIELD: u32 = 138;

/// The keys a serialized `WindowReduceFanInRank` command names, in request order. `Ok(None)` when the bytes are some
/// other command.
pub(crate) fn window_reduce_fan_in_keys(command: &[u8]) -> Result<Option<Vec<String>>, prost::DecodeError> {
    if protobuf_command_field(command) != Some(WINDOW_REDUCE_FAN_IN_RANK_FIELD) {
        return Ok(None);
    }
    match v1::Command::decode(command)?.kind {
        Some(v1::command::Kind::WindowReduceFanInRank(fan_in)) => Ok(Some(fan_in.keys)),
        _ => Err(prost::DecodeError::new("expected a window reducer fan-in rank")),
    }
}

/// Take a serialized `WindowReduceRankBatch` command apart into one serialized `WindowReduceRank` command per
/// query, in request order, so each can be routed by its own key. `Ok(None)` when the bytes are some other command.
pub(crate) fn window_reduce_rank_batch_queries(command: &[u8]) -> Result<Option<Vec<Bytes>>, prost::DecodeError> {
    if protobuf_command_field(command) != Some(WINDOW_REDUCE_RANK_BATCH_FIELD) {
        return Ok(None);
    }
    let decoded = v1::Command::decode(command)?;
    let Some(v1::command::Kind::WindowReduceRankBatch(batch)) = decoded.kind else {
        return Err(prost::DecodeError::new("expected a window reducer rank batch"));
    };
    Ok(Some(
        batch
            .queries
            .into_iter()
            .map(|query| {
                Bytes::from(
                    v1::Command {
                        kind: Some(v1::command::Kind::WindowReduceRank(v1::WindowReduceRank {
                            key: query.key,
                            spec: query.spec,
                        })),
                    }
                    .encode_to_vec(),
                )
            })
            .collect(),
    ))
}

pub(crate) fn protobuf_command_key(mut input: &[u8]) -> Result<(&str, bool), prost::DecodeError> {
    let (kind, wire) = decode_key(&mut input)?;
    // Keyed string, hash, common, list, set, sorted-set and feature
    // commands carry the key at field 1 of the selected message.
    //
    // 139 (WindowReduceRank) joins them: one key, at field 1, same as every other single-key read
    // here. 138 (WindowReduceFanInRank) and 140 (WindowReduceRankBatch) are deliberately left out --
    // a fan-in read names several keys and a batch names one key PER QUERY, nested inside each
    // query rather than at field 1 of this message, so neither fits the one-key-at-field-1 shape
    // this fast path assumes. The proxy takes a batch apart before it gets here (see
    // `window_reduce_rank_batch_queries`); a wrong guess for either (first key, last key) would pick a
    // shard silently rather than refuse.
    let allowed = matches!(kind, 1..=13 | 20..=30 | 38..=42 | 44 | 63..=88 | 139);
    if !allowed || wire != WireType::LengthDelimited {
        return Err(prost::DecodeError::new(
            "expected a key-routed protobuf command",
        ));
    }
    let mut body = length_delimited(&mut input)?;
    if !input.is_empty() {
        return Err(prost::DecodeError::new(
            "expected exactly one command variant",
        ));
    }
    let mut key = "";
    while !body.is_empty() {
        let (tag, wire) = decode_key(&mut body)?;
        if tag == 1 {
            if wire != WireType::LengthDelimited {
                return Err(prost::DecodeError::new("invalid key field"));
            }
            key = std::str::from_utf8(length_delimited(&mut body)?)
                .map_err(|_| prost::DecodeError::new("key is not UTF-8"))?;
        } else {
            skip_field(wire, tag, &mut body, DecodeContext::default())?;
        }
    }
    let read = matches!(kind, 2 | 5 | 7 | 9 | 11 | 13 | 21 | 64 | 68 | 82..=88 | 139);
    Ok((key, read))
}

fn protobuf_status(code: &str, message: impl Into<String>) -> v1::Status {
    v1::Status {
        ok: code == "ok",
        code: code.to_owned(),
        message: message.into(),
    }
}

fn incomplete_batch(read_only: bool) -> v1::Status {
    let code = if read_only {
        "invalid_batch"
    } else {
        "write_outcome_unknown"
    };
    protobuf_status(code, "datanode returned an incomplete batch")
}

fn before_protobuf_dispatch(error: ClientError, read_only: bool) -> ClientError {
    if read_only || matches!(error, ClientError::InvalidRequest(_)) {
        return error;
    }
    ClientError::WriteNotStarted(error.to_string())
}

impl TemporalStoreClient {
    fn grpc_channel(&self, address: &str) -> Result<Channel, ClientError> {
        if let Some(channel) = self
            .inner
            .grpc_channels
            .read()
            .expect("gRPC channel lock poisoned")
            .get(address)
            .cloned()
        {
            return Ok(channel);
        }
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .map_err(|error| ClientError::InvalidRequest(error.to_string()))?
            .connect_timeout(Duration::from_millis(self.inner.options.connect_timeout_ms))
            .timeout(Duration::from_millis(self.inner.options.io_timeout_ms));
        let runtime = super::metadata_grpc::runtime()?;
        let _guard = runtime.enter();
        let mut channels = self
            .inner
            .grpc_channels
            .write()
            .expect("gRPC channel lock poisoned");
        Ok(channels
            .entry(address.to_string())
            .or_insert_with(|| endpoint.connect_lazy())
            .clone())
    }
}

impl TemporalStoreTable {
    pub(crate) async fn refresh_protobuf_topology_after_backend_error(
        &self,
    ) -> Result<(), ClientError> {
        let table = self.clone();
        tokio::task::spawn_blocking(move || {
            table.client.sync_table_topology_after_backend_error(
                table.namespace,
                table.table_name,
            )
        })
        .await
        .map_err(|error| ClientError::Status(error.to_string()))?
        .map(|_| ())
    }

    fn invalidate_grpc_route(&self, route: &GrpcPrimaryRoute) {
        let mut routes = self
            .client
            .inner
            .grpc_routes
            .write()
            .expect("gRPC route cache lock poisoned");
        if let Some(table) = routes.get_mut(&self.combined_name) {
            if table.shards.get(&route.shard_id).map(|cached| &cached.route) == Some(route) {
                table.refreshed_at = None;
            }
        }
    }

    /// Execute one serialized, key-routed command over the shard's gRPC channel.
    /// Data-plane RPC failures are returned to the caller without replay.
    pub async fn execute_protobuf(
        &self,
        command: Bytes,
    ) -> Result<ProtobufExecuteReply, ClientError> {
        let routing = protobuf_command_key(&command)
            .map_err(|error| ClientError::InvalidRequest(error.to_string()))?;
        self.execute_routed_protobuf(&command, routing, 0).await
    }

    /// Execute a typed command against the table's elected gRPC primary.
    /// Read-only requests can re-resolve a Raft route during an election.
    pub async fn execute_grpc(
        &self,
        command: v1::Command,
    ) -> Result<v1::ExecuteResponse, ClientError> {
        if let Some(v1::command::Kind::StringGet(get)) = command.kind.as_ref() {
            return self.execute_point_read(&command, &get.key).await;
        }
        let command = Bytes::from(command.encode_to_vec());
        let routing = protobuf_command_key(&command)
            .map_err(|error| ClientError::InvalidRequest(error.to_string()))?;
        let deadline = tokio::time::Instant::now()
            + Duration::from_millis(self.client.inner.options.io_timeout_ms);
        let mut reply = self.execute_routed_protobuf_once(&command, routing, 0).await;
        let mut backoff = Duration::from_millis(25);
        while routing.1 && (match &reply {
            Ok(reply) => reply.status.as_ref().is_some_and(|status| {
                matches!(status.code.as_str(), "raft_not_leader" | "load_version_mismatch")
            }),
            Err((_, retryable)) => *retryable,
        }) && self.uses_raft_grpc_route(routing.0) {
            reply = tokio::time::timeout_at(deadline, async {
                tokio::time::sleep(backoff).await;
                self.execute_routed_protobuf_once(&command, routing, 0).await
            })
            .await
            .map_err(|_| ClientError::Status("gRPC read deadline expired during leader election".into()))?;
            backoff = (backoff * 2).min(Duration::from_millis(200));
        }
        Self::decode_typed_reply(reply.map_err(|(error, _)| error)?)
    }

    fn decode_typed_reply(reply: ProtobufExecuteReply) -> Result<v1::ExecuteResponse, ClientError> {
        Ok(v1::ExecuteResponse {
            status: reply.status,
            response: reply
                .response
                .map(v1::CommandResponse::decode)
                .transpose()
                .map_err(|error| ClientError::Status(error.to_string()))?,
            topology_version: reply.topology_version,
        })
    }

    /// Batch typed commands by primary and return the results in input order.
    /// Read-only Raft shard batches can recover independently during elections.
    pub async fn batch_execute_grpc(
        &self,
        commands: impl IntoIterator<Item = v1::Command>,
    ) -> Result<v1::BatchExecuteResponse, ClientError> {
        let commands: Vec<_> = commands
            .into_iter()
            .map(|command| Bytes::from(command.encode_to_vec()))
            .collect();
        let routing = commands
            .iter()
            .map(|command| {
                protobuf_command_key(command)
                    .map_err(|error| ClientError::InvalidRequest(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let deadline = routing.iter().all(|(_, read)| *read).then(|| {
            tokio::time::Instant::now() + Duration::from_millis(self.client.inner.options.io_timeout_ms)
        });
        let reply = self
            .execute_protobuf_batches(BatchSource::Commands(&commands), &routing, 0, usize::MAX, false, deadline, false)
            .await?;
        let responses = reply
            .responses
            .into_iter()
            .map(v1::CommandResponse::decode)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ClientError::Status(error.to_string()))?;
        Ok(v1::BatchExecuteResponse {
            status: reply.status,
            responses,
            topology_version: reply.topology_version,
            acknowledged_count: None,
            aggregate_values: Vec::new(),
        })
    }

    pub(crate) async fn execute_routed_protobuf(
        &self,
        command: &Bytes,
        routing: (&str, bool),
        trace_id: u64,
    ) -> Result<ProtobufExecuteReply, ClientError> {
        self.execute_routed_protobuf_once(command, routing, trace_id).await
            .map_err(|(error, _)| error)
    }

    async fn resolve_protobuf_route(
        &self,
        key: &str,
        read: bool,
    ) -> Result<Arc<CachedGrpcPrimaryRoute>, (ClientError, bool)> {
        match self.cached_grpc_primary(key, true) {
            Some(cached) => cached,
            None => {
                let table = self.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || table.resolve_shared_grpc_primary(&key))
                    .await
                    .map_err(|error| ClientError::Status(error.to_string()))
                    .and_then(|result| result)
            }
        }
        .map_err(|error| {
            let missing_primary = read && self.cached_grpc_primary(key, false)
                .is_some_and(|route| route.is_err());
            (before_protobuf_dispatch(error, read), missing_primary)
        })
    }

    async fn execute_routed_protobuf_once(
        &self, command: &Bytes, (key, read): (&str, bool), trace_id: u64,
    ) -> Result<ProtobufExecuteReply, (ClientError, bool)> {
        let route = self.resolve_protobuf_route(key, read).await?;
        // Field 2 is StringGet. Keep other commands on the existing path.
        if read && command.first() == Some(&0x12) {
            let deadline = tokio::time::Instant::now()
                + Duration::from_millis(self.client.inner.options.io_timeout_ms);
            if let Some(reply) = self.try_point_read_stream(&route, command, trace_id, deadline).await {
                return reply;
            }
        }
        self.send_unary_execute(&route, command.clone(), trace_id, read).await
    }

    async fn send_unary_execute(
        &self, route: &CachedGrpcPrimaryRoute, command: Bytes, trace_id: u64, read: bool,
    ) -> Result<ProtobufExecuteReply, (ClientError, bool)> {
        let checked = route.route.load_version != 0;
        let path = if checked {
            "/temporalstore.v1.TemporalStoreService/ExecuteChecked"
        } else {
            "/temporalstore.v1.TemporalStoreService/Execute"
        };
        let request = EncodedExecuteRequest {
            shard_id: route.route.shard_id,
            trace_id,
            command,
            load_version: checked.then_some(route.route.load_version),
        };
        self.send_protobuf(
            route,
            request,
            path,
            read,
            |reply: &ProtobufExecuteReply| reply.status.as_ref(),
        )
        .await
    }

    async fn execute_point_read(
        &self, command: &v1::Command, key: &str,
    ) -> Result<v1::ExecuteResponse, ClientError> {
        let deadline = tokio::time::Instant::now()
            + Duration::from_millis(self.client.inner.options.io_timeout_ms);
        let command = Bytes::from(command.encode_to_vec());
        let execute = || async {
            let route = self.resolve_protobuf_route(key, true).await?;
            let reply = match self.try_point_read_stream(&route, &command, 0, deadline).await {
                Some(reply) => reply?,
                None => self.send_unary_execute(&route, command.clone(), 0, true).await?,
            };
            Self::decode_typed_reply(reply).map_err(|error| (error, false))
        };
        let mut reply = execute().await;
        let mut backoff = Duration::from_millis(25);
        while (match &reply {
            Ok(reply) => reply.status.as_ref().is_some_and(|status| {
                matches!(status.code.as_str(), "raft_not_leader" | "load_version_mismatch")
            }),
            Err((_, retryable)) => *retryable,
        }) && self.uses_raft_grpc_route(key) {
            reply = tokio::time::timeout_at(deadline, async {
                tokio::time::sleep(backoff).await;
                execute().await
            }).await.map_err(|_| ClientError::Status("gRPC read deadline expired during leader election".into()))?;
            backoff = (backoff * 2).min(Duration::from_millis(200));
        }
        reply.map_err(|(error, _)| error)
    }

    async fn try_point_read_stream(
        &self,
        route: &CachedGrpcPrimaryRoute,
        command: &Bytes,
        trace_id: u64,
        deadline: tokio::time::Instant,
    ) -> Option<Result<ProtobufExecuteReply, (ClientError, bool)>> {
        if route.read_stream_unsupported.load(Ordering::Relaxed) {
            return None;
        }
        // A reply belongs to the caller holding that stream's slot. If every
        // stream is busy, the caller can still use the unary path.
        let mut cached = route.read_streams.iter().find_map(|slot| slot.try_lock().ok())?;
        // Keep the stream out of the cache until its reply is consumed. If
        // this future is cancelled, the next read must open a fresh stream.
        let previous = cached.take();
        let exchange = tokio::time::timeout_at(deadline, async {
            let mut stream = match previous {
                Some(stream) => stream,
                None => {
                    let channel = self.client.grpc_channel(&route.route.address)
                        .map_err(|error| tonic::Status::unavailable(error.to_string()))?;
                    let mut remote = tonic::client::Grpc::new(channel)
                        .max_decoding_message_size(MESSAGE_LIMIT)
                        .max_encoding_message_size(MESSAGE_LIMIT);
                    remote.ready().await
                        .map_err(|error| tonic::Status::unavailable(error.to_string()))?;
                    let (requests, receiver) = tokio::sync::mpsc::channel(1);
                    let input = stream::unfold(receiver, |mut receiver| async {
                        receiver.recv().await.map(|request| (request, receiver))
                    });
                    let replies = remote.streaming(
                        tonic::Request::new(input),
                        tonic::codegen::http::uri::PathAndQuery::from_static(
                            "/temporalstore.v1.DataNodeService/ExecuteStream",
                        ),
                        tonic::codec::ProstCodec::<EncodedPointReadFrame, EncodedPointReadEvent>::default(),
                    ).await?.into_inner();
                    PointReadStream { requests, replies }
                }
            };
            stream.requests.send(EncodedPointReadFrame {
                execute: Some(EncodedExecuteRequest {
                    shard_id: route.route.shard_id,
                    trace_id,
                    command: command.clone(),
                    load_version: (route.route.load_version != 0).then_some(route.route.load_version),
                }),
            }).await.map_err(|_| tonic::Status::unavailable("point read stream closed"))?;
            let reply = stream.replies.message().await?.and_then(|event| event.execute)
                .ok_or_else(|| tonic::Status::unavailable("point read stream ended without a reply"))?;
            Ok::<_, tonic::Status>((stream, reply))
        }).await;
        match exchange {
            Ok(Ok((stream, reply))) => {
                if reply.status.as_ref().is_some_and(|status| {
                    matches!(status.code.as_str(), "raft_not_leader" | "load_version_mismatch" | "raft_error")
                }) {
                    self.invalidate_grpc_route(&route.route);
                } else {
                    *cached = Some(stream);
                }
                Some(Ok(reply))
            }
            Ok(Err(error)) if error.code() == tonic::Code::Unimplemented => {
                route.read_stream_unsupported.store(true, Ordering::Relaxed);
                None
            }
            Ok(Err(error)) => {
                self.invalidate_grpc_route(&route.route);
                Some(Err((ClientError::Status(error.to_string()), error.code() == tonic::Code::Unavailable)))
            }
            Err(_) => Some(Err((ClientError::Status("gRPC point read deadline expired".into()), false))),
        }
    }

    pub(crate) async fn execute_routed_protobuf_batch(
        &self,
        commands: &[Bytes],
        routing: &[(&str, bool)],
        trace_id: u64,
        response_limit: usize,
        preserve_unrouted_reads: bool,
        acknowledge_only: bool,
    ) -> Result<ProtobufBatchExecuteReply, ClientError> {
        self.execute_protobuf_batches(BatchSource::Commands(commands), routing, trace_id, response_limit, preserve_unrouted_reads, None, acknowledge_only)
            .await
    }

    pub(crate) async fn execute_routed_protobuf_projection(
        &self,
        keys: &[(&str, bool)],
        fields: &[String],
        response_limit: usize,
    ) -> Result<ProtobufBatchExecuteReply, ClientError> {
        self.execute_protobuf_batches(BatchSource::Projection(fields), keys, 0, response_limit, true, None, false).await
    }

    pub(crate) async fn execute_routed_protobuf_hash_write(
        &self,
        write: &SharedHashWrite,
        routing: &[(&str, bool)],
        response_limit: usize,
        acknowledge_only: bool,
    ) -> Result<ProtobufBatchExecuteReply, ClientError> {
        self.execute_protobuf_batches(
            BatchSource::HashWrite(write), routing, 0, response_limit, true, None, acknowledge_only,
        ).await
    }

    async fn execute_protobuf_batches(
        &self,
        source: BatchSource<'_>,
        routing: &[(&str, bool)],
        trace_id: u64,
        response_limit: usize,
        preserve_unrouted_reads: bool,
        deadline: Option<tokio::time::Instant>,
        acknowledge_only: bool,
    ) -> Result<ProtobufBatchExecuteReply, ClientError> {
        if routing.is_empty() {
            return Ok(ProtobufBatchExecuteReply {
                status: Some(protobuf_status("ok", "")),
                ..Default::default()
            });
        }
        let groups = self
            .route_protobuf_batch(routing, preserve_unrouted_reads || deadline.is_some())
            .await?;
        if deadline.is_some() {
            for group in groups.iter().filter(|group| group.route.is_none()) {
                if !self.uses_raft_grpc_route(routing[group.positions[0]].0) {
                    return Err(ClientError::Status(format!("shard {} has no gRPC primary", group.shard_id)));
                }
            }
        }
        let mut reply = ProtobufBatchExecuteReply {
            status: Some(protobuf_status("ok", "")),
            responses: vec![Bytes::new(); routing.len()],
            ..Default::default()
        };
        let shard_batches = stream::iter(groups).map(|group| async move {
            let mut result = if let Some(route) = &group.route {
                self.execute_protobuf_shard_batch(route, &group, source, trace_id, routing, acknowledge_only)
                    .await
            } else {
                Ok(ProtobufBatchExecuteReply {
                    status: Some(protobuf_status(
                        "no_grpc_primary",
                        &format!("shard {} has no gRPC primary", group.shard_id),
                    )),
                    ..Default::default()
                })
            };
            if let Some(deadline) = deadline {
                let key = routing[group.positions[0]].0;
                let mut delay = Duration::from_millis(25);
                while (match &result {
                    Ok(reply) => reply.status.as_ref().is_some_and(|status| {
                        matches!(status.code.as_str(), "no_grpc_primary" | "raft_not_leader" | "load_version_mismatch")
                    }),
                    Err((_, retryable)) => *retryable,
                }) && self.uses_raft_grpc_route(key) {
                    let attempt = tokio::time::timeout_at(deadline, async {
                        tokio::time::sleep(delay).await;
                        let keys: Vec<_> = group.positions.iter().map(|&position| routing[position]).collect();
                        let mut refreshed = self.route_protobuf_batch(&keys, true).await
                            .map_err(|error| (error, false))?;
                        if refreshed.len() != 1 {
                            return Err((ClientError::Status("read batch changed shard assignment during failover".into()), false));
                        }
                        let group_route = refreshed.pop().and_then(|batch| batch.route);
                        let Some(route) = group_route else {
                            return Err((ClientError::Status("shard has no gRPC primary".into()), true));
                        };
                        self.execute_protobuf_shard_batch(&route, &group, source, trace_id, routing, acknowledge_only).await
                    }).await;
                    result = attempt.unwrap_or_else(|_| {
                        Err((ClientError::Status("gRPC read deadline expired during leader election".into()), false))
                    });
                    delay = (delay * 2).min(Duration::from_millis(200));
                }
            }
            (group, result.map_err(|(error, _)| error))
        });
        let shard_batches = shard_batches.buffered(MAX_CONCURRENT_SHARD_BATCHES);
        futures_util::pin_mut!(shard_batches);
        let mut response_bytes = 0usize;
        let mut reply_too_large = false;
        let mut acknowledged = 0usize;
        let mut success_response = None;
        while let Some((group, result)) = shard_batches.next().await {
            // Drain every dispatched shard even when the aggregate reply cannot
            // fit, so the reply size does not determine which writes execute.
            if reply_too_large {
                continue;
            }
            let (status, responses) = match result {
                Ok(result) => {
                    reply.topology_version = reply.topology_version.max(result.topology_version);
                    if let Some(count) = result.acknowledged_count {
                        if acknowledge_only && count == group.positions.len() as u64
                            && result.responses.is_empty()
                            && result.status.as_ref().is_some_and(|status| status.ok)
                        {
                            acknowledged += group.positions.len();
                            // Keep ordered successes available if a different shard refuses.
                            let success = success_response.get_or_insert_with(|| Bytes::from(
                                v1::CommandResponse {
                                    status: Some(protobuf_status("ok", "")),
                                    ..Default::default()
                                }.encode_to_vec(),
                            ));
                            for index in group.positions {
                                reply.responses[index] = success.clone();
                            }
                            continue;
                        }
                        (protobuf_status("write_outcome_unknown", "invalid datanode write acknowledgement"), Vec::new())
                    } else {
                        let status = result
                            .status
                            .unwrap_or_else(|| incomplete_batch(group.read_only));
                        let status = if result.responses.len() == group.positions.len()
                            || (result.responses.is_empty() && !status.ok)
                        {
                            status
                        } else {
                            incomplete_batch(group.read_only)
                        };
                        (status, result.responses)
                    }
                }
                Err(error) => (
                    protobuf_status(crate::sdk::client_error_code(&error), error.to_string()),
                    Vec::new(),
                ),
            };
            if !status.ok
                && (status.code == "write_outcome_unknown"
                    || reply
                        .status
                        .as_ref()
                        .is_some_and(|status| status.ok || status.code == "no_grpc_primary"))
            {
                reply.status = Some(status.clone());
            }
            let mut responses = responses.into_iter();
            for index in group.positions {
                let response = responses.next().unwrap_or_else(|| {
                    Bytes::from(
                        v1::CommandResponse {
                            status: Some(status.clone()),
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    )
                });
                response_bytes += response.len() + 8;
                if response_bytes > response_limit.saturating_sub(1024) {
                    reply_too_large = true;
                    reply.responses.clear();
                    break;
                }
                reply.responses[index] = response;
            }
        }
        if acknowledged == routing.len() {
            reply.acknowledged_count = Some(acknowledged as u64);
            reply.responses.clear();
        } else if reply_too_large || response_bytes.saturating_add(
            acknowledged.saturating_mul(success_response.as_ref().map_or(0, |success| success.len() + 8))
        ) > response_limit.saturating_sub(1024) {
            reply.responses.clear();
            reply.status = Some(protobuf_status(
                "resource_exhausted",
                "batch reply exceeds message limit after executing commands",
            ));
        }
        Ok(reply)
    }

    async fn route_protobuf_batch(
        &self,
        keys: &[(&str, bool)],
        preserve_unrouted_reads: bool,
    ) -> Result<Vec<ProtobufShardBatch>, ClientError> {
        let read_only = keys.iter().all(|(_, read)| *read);
        let preserve_unrouted_reads = preserve_unrouted_reads && read_only;
        let groups = match self.cached_protobuf_batches(keys, true, preserve_unrouted_reads) {
            Some(cached) => cached,
            None => {
                self.refresh_protobuf_batches(keys, preserve_unrouted_reads)
                    .await
            }
        };
        groups.map_err(|error| before_protobuf_dispatch(error, read_only))
    }

    async fn refresh_protobuf_batches(
        &self,
        keys: &[(&str, bool)],
        preserve_unrouted_reads: bool,
    ) -> Result<Vec<ProtobufShardBatch>, ClientError> {
        let table = self.clone();
        tokio::task::spawn_blocking(move || {
            table
                .client
                .sync_table_topology(&table.namespace, &table.table_name)
        })
        .await
        .map_err(|error| ClientError::Status(error.to_string()))??;
        self.cached_protobuf_batches(keys, false, preserve_unrouted_reads)
            .unwrap_or_else(|| {
                Err(ClientError::Status(
                    "table has no gRPC topology".to_string(),
                ))
            })
    }

    fn cached_protobuf_batches(
        &self,
        keys: &[(&str, bool)],
        require_fresh: bool,
        preserve_unrouted_reads: bool,
    ) -> Option<Result<Vec<ProtobufShardBatch>, ClientError>> {
        let tables = self
            .client
            .inner
            .grpc_routes
            .read()
            .expect("gRPC route cache lock poisoned");
        let table = tables.get(&self.combined_name)?;
        let route_ttl = self.client.inner.options.route_cache_ttl_ms;
        let age = table.refreshed_at.map(|at| at.elapsed());
        if require_fresh && age.is_none_or(|age| age > Duration::from_millis(route_ttl)) {
            return None;
        }
        let mut groups = std::collections::BTreeMap::new();
        for (position, (key, read)) in keys.iter().enumerate() {
            let shard_id = table.shard_for_key(key, self.shard_id);
            let route = table.shards.get(&shard_id);
            if route.is_none() {
                if require_fresh
                    && age.is_none_or(|age| age > Duration::from_millis(route_ttl.min(250)))
                {
                    return None;
                }
                if !preserve_unrouted_reads {
                    return Some(Err(ClientError::Status(format!(
                        "shard {shard_id} has no gRPC primary"
                    ))));
                }
            }
            let batch = groups
                .entry(shard_id)
                .or_insert_with(|| ProtobufShardBatch {
                    shard_id,
                    route: route.cloned(),
                    positions: Vec::new(),
                    read_only: true,
                });
            batch.positions.push(position);
            batch.read_only &= *read;
        }
        Some(Ok(groups.into_values().collect()))
    }

    async fn execute_protobuf_shard_batch(
        &self,
        route: &CachedGrpcPrimaryRoute,
        group: &ProtobufShardBatch,
        source: BatchSource<'_>,
        trace_id: u64,
        routing: &[(&str, bool)],
        acknowledge_only: bool,
    ) -> Result<ProtobufBatchExecuteReply, (ClientError, bool)> {
        let checked = route.route.load_version != 0;
        if let BatchSource::Projection(fields) = source {
            let keys = group.positions.iter().map(|&index| routing[index].0.to_owned()).collect();
            fn status(reply: &ProtobufBatchExecuteReply) -> Option<&v1::Status> {
                reply.status.as_ref()
            }
            let reply = if checked {
                self.try_send_protobuf(
                    route,
                    v1::CheckedHashBatchGetRequest {
                        shard_id: route.route.shard_id, keys, fields: fields.to_vec(),
                        load_version: Some(route.route.load_version),
                    },
                    "/temporalstore.v1.TemporalStoreService/BatchHashMultiGetChecked",
                    true, status, true,
                ).await
            } else {
                self.try_send_protobuf(
                    route,
                    v1::HashBatchGetRequest { shard_id: route.route.shard_id, keys, fields: fields.to_vec() },
                    "/temporalstore.v1.TemporalStoreService/BatchHashMultiGet",
                    true, status, true,
                ).await
            }?;
            if let Some(reply) = reply {
                return Ok(reply);
            }
        }
        if let BatchSource::HashWrite(write) = source {
            if let Some(reply) = self.try_send_shared_hash_write(route, group, write, acknowledge_only).await? {
                return Ok(reply);
            }
        }
        let path = if checked {
            "/temporalstore.v1.TemporalStoreService/BatchExecuteChecked"
        } else {
            "/temporalstore.v1.TemporalStoreService/BatchExecute"
        };
        let request = EncodedBatchExecuteRequest {
            shard_id: route.route.shard_id,
            trace_id,
            commands: match source {
                BatchSource::Commands(commands) => group.positions.iter().map(|&index| commands[index].clone()).collect(),
                BatchSource::HashWrite(write) => group.positions.iter().map(|&index| encode_legacy_hash_write(write, index)).collect(),
                BatchSource::Projection(fields) => {
                    let mut command = v1::Command {
                        kind: Some(v1::command::Kind::HashMultiGet(v1::HashMultiGet {
                            key: String::new(), fields: fields.to_vec(),
                        })),
                    };
                    group.positions.iter().map(|&index| {
                        let Some(v1::command::Kind::HashMultiGet(read)) = command.kind.as_mut() else {
                            unreachable!("command stays a hash projection");
                        };
                        routing[index].0.clone_into(&mut read.key);
                        Bytes::from(command.encode_to_vec())
                    }).collect()
                }
            },
            load_version: checked.then_some(route.route.load_version),
        };
        if acknowledge_only && !route.write_ack_unsupported.load(Ordering::Relaxed) {
            if let Some(reply) = self.try_send_protobuf(
                route, request.clone(),
                "/temporalstore.v1.TemporalStoreService/BatchExecuteForWrite",
                false, |reply: &ProtobufBatchExecuteReply| reply.status.as_ref(), true,
            ).await? {
                return Ok(reply);
            }
            route.write_ack_unsupported.store(true, Ordering::Relaxed);
        }
        self.send_protobuf(
            route,
            request,
            path,
            group.read_only,
            |reply: &ProtobufBatchExecuteReply| reply.status.as_ref(),
        )
        .await
    }

    async fn try_send_shared_hash_write(
        &self,
        route: &CachedGrpcPrimaryRoute,
        group: &ProtobufShardBatch,
        write: &SharedHashWrite,
        acknowledge_only: bool,
    ) -> Result<Option<ProtobufBatchExecuteReply>, (ClientError, bool)> {
        let unsupported = &route.shared_hash_write_unsupported[usize::from(matches!(write, SharedHashWrite::Conditional(_)))];
        if unsupported.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let shard_id = route.route.shard_id;
        let load_version = (route.route.load_version != 0).then_some(route.route.load_version);
        fn status(reply: &ProtobufBatchExecuteReply) -> Option<&v1::Status> {
            reply.status.as_ref()
        }
        let reply = match write {
            SharedHashWrite::Unconditional(write) => self.try_send_protobuf(
                route,
                v1::SharedHashBatchSetRequest {
                    shard_id, load_version, acknowledge_only, fields: write.fields.clone(),
                    rows: group.positions.iter().map(|&index| write.rows[index].clone()).collect(),
                    ttl_ms: write.ttl_ms,
                },
                "/temporalstore.v1.TemporalStoreService/BatchHashMultiSet",
                false, status, true,
            ).await?,
            SharedHashWrite::Conditional(write) => self.try_send_protobuf(
                route,
                v1::HashBatchTimestampRequest {
                    shard_id, load_version, fields: write.fields.clone(),
                    timestamp_field: write.timestamp_field.clone(),
                    rows: group.positions.iter().map(|&index| write.rows[index].clone()).collect(),
                    ttl_ms: write.ttl_ms,
                },
                "/temporalstore.v1.TemporalStoreService/BatchHashTimestampSet",
                false, status, true,
            ).await?,
        };
        if reply.is_none() {
            unsupported.store(true, Ordering::Relaxed);
        }
        Ok(reply)
    }

    async fn send_protobuf<E, D>(
        &self,
        route: &CachedGrpcPrimaryRoute,
        request: E,
        path: &'static str,
        read_only: bool,
        status: impl Fn(&D) -> Option<&crate::sdk::v1::Status>,
    ) -> Result<D, (ClientError, bool)>
    where
        E: prost::Message + Send + 'static,
        D: prost::Message + Default + Send + 'static,
    {
        self.try_send_protobuf(route, request, path, read_only, status, false)
            .await
            .map(|reply| reply.expect("ordinary RPC returns a reply"))
    }

    async fn try_send_protobuf<E, D>(
        &self,
        route: &CachedGrpcPrimaryRoute,
        request: E,
        path: &'static str,
        read_only: bool,
        status: impl Fn(&D) -> Option<&crate::sdk::v1::Status>,
        allow_unimplemented: bool,
    ) -> Result<Option<D>, (ClientError, bool)>
    where
        E: prost::Message + Send + 'static,
        D: prost::Message + Default + Send + 'static,
    {
        let channel = match route.channel.get() {
            Some(channel) => channel.clone(),
            None => {
                let channel = self.client.grpc_channel(&route.route.address)
                    .map_err(|error| (error, false))?;
                let _ = route.channel.set(channel.clone());
                channel
            }
        };
        let mut client = Grpc::new(channel)
            .max_decoding_message_size(MESSAGE_LIMIT)
            .max_encoding_message_size(MESSAGE_LIMIT);
        if let Err(error) = client.ready().await {
            self.invalidate_grpc_route(&route.route);
            return Err((before_protobuf_dispatch(
                ClientError::Status(error.to_string()), read_only,
            ), read_only));
        }
        let response = client
            .unary(
                tonic::Request::new(request),
                PathAndQuery::from_static(path),
                tonic::codec::ProstCodec::<E, D>::default(),
            )
            .await;
        if allow_unimplemented
            && response.as_ref().is_err_and(|error| error.code() == tonic::Code::Unimplemented)
        {
            return Ok(None);
        }
        let invalidate = response.as_ref().map_or(true, |reply| {
            status(reply.get_ref()).is_some_and(|status| {
                matches!(
                    status.code.as_str(),
                    "load_version_mismatch"
                        | "raft_write_not_started"
                        | "raft_not_leader"
                        | "raft_error"
                )
            })
        });
        if invalidate {
            self.invalidate_grpc_route(&route.route);
        }
        response.map(|reply| Some(reply.into_inner())).map_err(|error| {
            if read_only {
                let unavailable = error.code() == tonic::Code::Unavailable;
                (ClientError::Status(error.to_string()), unavailable)
            } else {
                (ClientError::WriteOutcomeUnknown(error.to_string()), false)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::{MetaEntityState, TableMetaInfo, TableShard};
    use crate::sdk::{v1, TemporalStoreSdkExecutor, TemporalStoreTonicAdapter};
    use prost::Message;
    use tonic::transport::{server::TcpIncoming, Server};

    #[test]
    fn point_read_stream_frames_match_the_service_wire_format() {
        let command = v1::Command {
            kind: Some(v1::command::Kind::StringGet(v1::StringGet {
                key: "point".to_owned(),
            })),
        };
        let request = EncodedPointReadFrame {
            execute: Some(EncodedExecuteRequest {
                shard_id: 75,
                trace_id: 91,
                command: Bytes::from(command.encode_to_vec()),
                load_version: Some(17),
            }),
        };
        let frame = v1::DataNodeStreamRequest::decode(request.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            frame.kind,
            Some(v1::data_node_stream_request::Kind::Execute(v1::ExecuteRequest {
                shard_id: 75,
                trace_id: 91,
                command: Some(command),
                load_version: Some(17),
            })),
        );

        let response = v1::CommandResponse { value: b"matched".to_vec(), ..Default::default() };
        let event = v1::DataNodeStreamEvent {
            execute: Some(v1::ExecuteResponse {
                status: Some(protobuf_status("ok", "")),
                response: Some(response.clone()),
                topology_version: 24,
            }),
            ..Default::default()
        };
        let encoded = EncodedPointReadEvent::decode(event.encode_to_vec().as_slice()).unwrap();
        let reply = encoded.execute.unwrap();
        assert!(reply.status.unwrap().ok);
        assert_eq!(reply.topology_version, 24);
        assert_eq!(reply.response.unwrap(), Bytes::from(response.encode_to_vec()));

        // A newer datanode can add fields the proxy's generated messages do not know.
        let mut response_with_extension = response.encode_to_vec();
        response_with_extension.extend_from_slice(&[0xa0, 0x06, 0x01]); // Field 100, varint 1.
        let response_with_extension = Bytes::from(response_with_extension);
        let event = EncodedPointReadEvent {
            execute: Some(ProtobufExecuteReply {
                status: Some(protobuf_status("ok", "")),
                response: Some(response_with_extension.clone()),
                topology_version: 24,
            }),
        };
        let frame = event.encode_to_vec();
        let typed = v1::DataNodeStreamEvent::decode(frame.as_slice()).unwrap();
        assert_eq!(typed.execute.unwrap().response.unwrap(), response);
        let relayed = EncodedPointReadEvent::decode(frame.as_slice()).unwrap();
        assert_eq!(relayed.execute.unwrap().response, Some(response_with_extension));
    }

    type TestReplies<T> = std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<T, tonic::Status>> + Send>>;

    struct PointReadEcho(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    #[tonic::async_trait]
    impl v1::data_node_service_server::DataNodeService for PointReadEcho {
        type ExecuteStreamStream = TestReplies<v1::DataNodeStreamEvent>;
        type LifecycleCallbacksStream = TestReplies<v1::DataNodeLifecycleAck>;
        type WatchJobStatusStream = TestReplies<v1::DataNodeJobStatusEvent>;

        async fn execute_stream(
            &self,
            request: tonic::Request<tonic::Streaming<v1::DataNodeStreamRequest>>,
        ) -> Result<tonic::Response<Self::ExecuteStreamStream>, tonic::Status> {
            self.0.fetch_add(1, Ordering::Relaxed);
            let replies = request.into_inner().map(|frame| {
                let Some(v1::data_node_stream_request::Kind::Execute(execute)) = frame?.kind else {
                    return Err(tonic::Status::invalid_argument("expected an execute frame"));
                };
                assert_eq!((execute.shard_id, execute.load_version), (75, Some(17)));
                assert!(matches!(execute.command.unwrap().kind, Some(v1::command::Kind::StringGet(_))));
                Ok(v1::DataNodeStreamEvent {
                    execute: Some(v1::ExecuteResponse {
                        status: Some(protobuf_status("ok", "")),
                        response: Some(v1::CommandResponse {
                            value: execute.trace_id.to_le_bytes().to_vec(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            });
            Ok(tonic::Response::new(Box::pin(replies)))
        }

        async fn lifecycle_callbacks(
            &self,
            _: tonic::Request<tonic::Streaming<v1::DataNodeLifecycleCallback>>,
        ) -> Result<tonic::Response<Self::LifecycleCallbacksStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("test service"))
        }

        async fn watch_job_status(
            &self,
            _: tonic::Request<v1::DataNodeJobStatusRequest>,
        ) -> Result<tonic::Response<Self::WatchJobStatusStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("test service"))
        }
    }

    #[tokio::test]
    async fn point_read_stream_reuses_connection_and_preserves_trace_ids() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let opened = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let worker = tokio::spawn(Server::builder()
            .add_service(v1::data_node_service_server::DataNodeServiceServer::new(
                PointReadEcho(opened.clone()),
            ))
            .serve_with_incoming(TcpIncoming::from_listener(listener, true, None).unwrap()));
        let client = TemporalStoreClient::with_options(ClientOptions::proxy("127.0.0.1:17003"));
        let table = client.open_table("test", "points", TableOptions::default());
        let route = CachedGrpcPrimaryRoute::new(GrpcPrimaryRoute { shard_id: 75, address, load_version: 17 });
        let command = Bytes::from(v1::Command {
            kind: Some(v1::command::Kind::StringGet(v1::StringGet { key: "point".to_owned() })),
        }.encode_to_vec());

        for trace_id in [91_u64, 92] {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            let reply = table.try_point_read_stream(&route, &command, trace_id, deadline)
                .await.expect("the stream path must be used").unwrap();
            assert!(reply.status.unwrap().ok);
            let response = v1::CommandResponse::decode(reply.response.unwrap()).unwrap();
            assert_eq!(response.value, trace_id.to_le_bytes());
        }
        assert_eq!(opened.load(Ordering::Relaxed), 1);
        worker.abort();
    }

    struct CheckedEcho {
        batches: std::sync::Arc<std::sync::Mutex<Vec<(u64, u64, usize)>>>,
        rendezvous: std::sync::Arc<(std::sync::Mutex<Option<u8>>, std::sync::Condvar)>,
    }

    impl TemporalStoreSdkExecutor for CheckedEcho {
        fn execute_sdk(&self, _request: ExecuteRequest) -> ExecuteResponse {
            panic!("expected checked gRPC execution");
        }

        fn execute_checked_sdk(
            &self,
            request: ExecuteRequest,
            load_version: u64,
        ) -> ExecuteResponse {
            let count = match (request.shard_id, load_version) {
                (75, 17) => 42,
                (76, 23) => 73,
                pair => panic!("unexpected shard generation {pair:?}"),
            };
            let response = match request.command {
                Command::StringSet { key, value } => {
                    assert!(key == "chunk" || key.starts_with("test-key-"));
                    if value == b"reject" {
                        return ExecuteResponse {
                            status: Status::error("refused", "test refusal"),
                            response: CommandResponse::Bytes { value: None },
                        };
                    }
                    CommandResponse::Bytes { value: Some(value) }
                }
                Command::StringLen { .. } => CommandResponse::Integer { value: count },
                Command::HashMultiSetWithTtl { entries, ttl_ms: 0, .. } => {
                    assert_eq!(entries, [("feature".to_owned(), b"v".to_vec())]);
                    CommandResponse::Integer { value: 1 }
                }
                Command::HashMultiSetIfTimestampOlder {
                    timestamp_field, timestamp_seconds, timestamp_nanos, entries, ttl_ms, ..
                } => {
                    assert_eq!(timestamp_field, "feature");
                    assert_eq!((timestamp_seconds, timestamp_nanos, ttl_ms), (-3, 7, Some(0)));
                    assert_eq!(entries, [("feature".to_owned(), b"v".to_vec())]);
                    CommandResponse::Integer { value: i64::from(request.shard_id == 76) }
                }
                _ => panic!("unexpected command"),
            };
            ExecuteResponse {
                status: Status::ok(),
                response,
            }
        }
        fn batch_execute_checked_sdk(
            &self,
            request: BatchExecuteRequest,
            load_version: u64,
        ) -> BatchExecuteResponse {
            let (arrivals, ready) = &*self.rendezvous;
            let mut arrivals = arrivals.lock().unwrap();
            if let Some(count) = arrivals.as_mut() {
                *count += 1;
                ready.notify_all();
                let (_arrivals, timeout) = ready
                    .wait_timeout_while(arrivals, std::time::Duration::from_secs(2), |arrivals| {
                        *arrivals == Some(1)
                    })
                    .unwrap();
                assert!(!timeout.timed_out(), "shard batches must overlap");
            } else {
                drop(arrivals);
            }
            self.batches.lock().unwrap().push((
                request.shard_id,
                load_version,
                request.commands.len(),
            ));
            let responses = request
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
                .collect();
            BatchExecuteResponse {
                status: Status::ok(),
                responses,
            }
        }
    }

    #[tokio::test]
    async fn serialized_command_uses_checked_grpc_and_preserves_response_bytes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let batches = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let rendezvous = std::sync::Arc::new((std::sync::Mutex::new(None), std::sync::Condvar::new()));
        let worker = tokio::spawn(
            Server::builder()
                .add_service(
                    v1::temporal_store_service_server::TemporalStoreServiceServer::new(
                        TemporalStoreTonicAdapter::new(CheckedEcho {
                            batches: batches.clone(),
                            rendezvous: rendezvous.clone(),
                        }),
                    ),
                )
                .serve_with_incoming(TcpIncoming::from_listener(listener, true, None).unwrap()),
        );
        let client = TemporalStoreClient::with_options(ClientOptions {
            meta_grpc_target: Some("127.0.0.1:1".to_owned()),
            io_timeout_ms: 3_000,
            connect_timeout_ms: 3_000,
            ..ClientOptions::proxy("127.0.0.1:17003")
        });
        let table = client.open_table("kvcache", "model", TableOptions::default());
        client.update_grpc_routes(
            "kvcache/model",
            &TableMetaInfo {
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
            },
            &[TableShard {
                shard_id: 75,
                start_bucket: 0,
                end_bucket: 1,
                primary: None,
                replicas: Vec::new(),
                primary_endpoint: Some(ServerEndpoint {
                    server_addr: String::new(),
                    grpc_addr: Some(address),
                    location: String::new(),
                }),
                replica_endpoints: Vec::new(),
                load_version: 17,
                raft_route: None,
            }],
            false,
        );
        let payload = b"\x00\xff\x7f\x00";
        let encoded = Bytes::from(
            v1::Command {
                kind: Some(v1::command::Kind::StringSet(v1::StringSet {
                    key: "chunk".to_string(),
                    value: payload.to_vec(),
                    ttl_ms: 0,
                })),
            }
            .encode_to_vec(),
        );
        assert_eq!(protobuf_command_key(&encoded).unwrap(), ("chunk", false));
        for _ in 0..2 {
            let response = table.execute_protobuf(encoded.clone()).await.unwrap();
            assert!(response.status.unwrap().ok);
            let response = v1::CommandResponse::decode(response.response.unwrap()).unwrap();
            assert_eq!(response.value, payload);
        }
        let command = v1::Command::decode(encoded).unwrap();
        let single = table.execute_grpc(command.clone()).await.unwrap();
        assert_eq!(single.response.unwrap().value, payload);
        let batch = table
            .batch_execute_grpc([command.clone(), command])
            .await
            .unwrap();
        assert!(batch.status.unwrap().ok);
        assert_eq!(batch.responses.len(), 2);
        assert!(batch
            .responses
            .iter()
            .all(|response| response.value == payload));
        assert_eq!(client.inner.grpc_channels.read().unwrap().len(), 1);
        {
            let mut routes = client.inner.grpc_routes.write().unwrap();
            routes.get_mut("kvcache/model").unwrap().shard_count = 2;
        }
        let keys: Vec<_> = (0..2)
            .map(|offset| {
                (0..128)
                    .map(|i| format!("test-key-{i}"))
                    .find(|key| shard_id_for_key(key, 75, 2, table.shard_id) == 75 + offset)
                    .unwrap()
            })
            .collect();
        let commands: Vec<_> = keys
            .iter()
            .rev()
            .map(|key| {
                Bytes::from(
                    v1::Command {
                        kind: Some(v1::command::Kind::StringLen(v1::StringLen {
                            key: key.clone(),
                        })),
                    }
                    .encode_to_vec(),
                )
            })
            .collect();
        let routing = [(keys[1].as_str(), true), (keys[0].as_str(), true)];
        let partial = table
            .execute_routed_protobuf_batch(&commands, &routing, 0, usize::MAX, true, false)
            .await
            .unwrap();
        assert_eq!(partial.status.unwrap().code, "no_grpc_primary");
        let replies: Vec<_> = partial
            .responses
            .into_iter()
            .map(|response| v1::CommandResponse::decode(response).unwrap())
            .collect();
        assert_eq!(replies[0].status.as_ref().unwrap().code, "no_grpc_primary");
        assert!(replies[1].status.as_ref().unwrap().ok);
        assert_eq!(replies[1].count, 42);
        assert!(table
            .execute_routed_protobuf_batch(&commands, &routing, 0, usize::MAX, false, false)
            .await
            .is_err());
        let mixed = [(keys[1].as_str(), true), (keys[0].as_str(), false)];
        assert!(table
            .execute_routed_protobuf_batch(&commands, &mixed, 0, usize::MAX, true, false)
            .await
            .is_err());
        let second_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second_address = second_listener.local_addr().unwrap().to_string();
        let second_worker = tokio::spawn(
            Server::builder()
                .add_service(
                    v1::temporal_store_service_server::TemporalStoreServiceServer::new(
                        TemporalStoreTonicAdapter::new(CheckedEcho {
                            batches: batches.clone(),
                            rendezvous: rendezvous.clone(),
                        }),
                    ),
                )
                .serve_with_incoming(TcpIncoming::from_listener(second_listener, true, None).unwrap()),
        );
        {
            let mut routes = client.inner.grpc_routes.write().unwrap();
            let routes = routes.get_mut("kvcache/model").unwrap();
            let mut second = routes.shards[&75].route.clone();
            second.shard_id = 76;
            second.load_version = 23;
            second.address = second_address;
            assert!(routes.shards.insert(76, Arc::new(CachedGrpcPrimaryRoute::new(second))).is_none());
            routes.refreshed_at = Some(std::time::Instant::now());
        }

        batches.lock().unwrap().clear();
        let both = [
            commands[0].clone(), commands[1].clone(),
            commands[0].clone(), commands[1].clone(),
        ];
        let routing = [routing[0], routing[1], routing[0], routing[1]];
        *rendezvous.0.lock().unwrap() = Some(0);
        let reply = table
            .execute_routed_protobuf_batch(&both, &routing, 0, usize::MAX, false, false)
            .await
            .unwrap();
        assert_eq!(rendezvous.0.lock().unwrap().take(), Some(2));
        assert!(reply.status.unwrap().ok);
        let count_by_position: Vec<_> = reply.responses.into_iter().map(|response| {
            let response = v1::CommandResponse::decode(response).unwrap();
            assert!(response.status.unwrap().ok);
            response.count
        }).collect();
        assert_eq!(count_by_position, [73, 42, 73, 42]);
        let mut dispatched = std::mem::take(&mut *batches.lock().unwrap());
        dispatched.sort_unstable();
        assert_eq!(dispatched, [(75, 17, 2), (76, 23, 2)]);

        let writes = [(keys[1].as_str(), false), (keys[0].as_str(), false)];
        let command = |index: usize, value: &[u8]| {
            Bytes::from(v1::Command {
                kind: Some(v1::command::Kind::StringSet(v1::StringSet {
                    key: writes[index].0.to_owned(), value: value.to_vec(), ttl_ms: 0,
                })),
            }.encode_to_vec())
        };
        let reply = table.execute_routed_protobuf_batch(
            &[command(0, b"v"), command(1, b"v")], &writes, 0, usize::MAX, true, true,
        ).await.unwrap();
        assert_eq!(reply.acknowledged_count, Some(2));
        assert!(reply.responses.is_empty());
        let reply = table.execute_routed_protobuf_batch(
            &[command(0, b"v"), command(1, b"reject")], &writes, 0, usize::MAX, true, true,
        ).await.unwrap();
        assert!(reply.acknowledged_count.is_none());
        let statuses: Vec<_> = reply.responses.into_iter().map(|response| {
            v1::CommandResponse::decode(response).unwrap().status.unwrap().code
        }).collect();
        assert_eq!(statuses, ["ok", "refused"]);
        let mut dispatched = std::mem::take(&mut *batches.lock().unwrap());
        dispatched.sort_unstable();
        assert_eq!(dispatched, [(75, 17, 1), (75, 17, 1), (76, 23, 1), (76, 23, 1)]);

        let shared = SharedHashWrite::Unconditional(v1::SharedHashBatchSetRequest {
            fields: vec!["feature".to_owned()], ttl_ms: Some(0),
            rows: writes.iter().map(|(key, _)| v1::HashBatchSetRow {
                key: (*key).to_owned(), values: vec![b"v".to_vec()],
            }).collect(),
            ..Default::default()
        });
        let reply = table.execute_routed_protobuf_hash_write(&shared, &writes, usize::MAX, true)
            .await.unwrap();
        assert_eq!(reply.acknowledged_count, Some(2));
        let shared = SharedHashWrite::Conditional(v1::HashBatchTimestampRequest {
            fields: vec!["feature".to_owned()], timestamp_field: "feature".to_owned(), ttl_ms: Some(0),
            rows: writes.iter().map(|(key, _)| v1::HashBatchTimestampRow {
                key: (*key).to_owned(), timestamp_seconds: -3, timestamp_nanos: 7,
                values: vec![b"v".to_vec()],
            }).collect(),
            ..Default::default()
        });
        let reply = table.execute_routed_protobuf_hash_write(&shared, &writes, usize::MAX, false)
            .await.unwrap();
        assert!(reply.acknowledged_count.is_none());
        let results: Vec<_> = reply.responses.into_iter().map(|response| {
            v1::CommandResponse::decode(response).unwrap().integer.unwrap()
        }).collect();
        assert_eq!(results, [1, 0]);
        {
            let routes = client.inner.grpc_routes.read().unwrap();
            for route in routes["kvcache/model"].shards.values() {
                assert!(route.shared_hash_write_unsupported.iter().all(|flag| !flag.load(Ordering::Relaxed)));
            }
        }
        let mut dispatched = std::mem::take(&mut *batches.lock().unwrap());
        dispatched.sort_unstable();
        assert_eq!(dispatched, [(75, 17, 1), (75, 17, 1), (76, 23, 1), (76, 23, 1)]);

        let oversized = table
            .execute_routed_protobuf_batch(&both, &routing, 0, 1024, false, false)
            .await
            .unwrap();
        assert_eq!(oversized.status.unwrap().code, "resource_exhausted");
        assert!(oversized.responses.is_empty());
        let mut dispatched = std::mem::take(&mut *batches.lock().unwrap());
        dispatched.sort_unstable();
        assert_eq!(dispatched, [(75, 17, 2), (76, 23, 2)]);

        {
            let mut routes = client.inner.grpc_routes.write().unwrap();
            let routes = routes.get_mut("kvcache/model").unwrap();
            assert!(routes.shards.remove(&76).is_some());
            routes.shard_count = 1;
        }
        tokio::task::spawn_blocking(move || {
            let command = Command::StringSet {
                key: "chunk".to_string(),
                value: payload.to_vec(),
            };
            let expected = CommandResponse::Bytes {
                value: Some(payload.to_vec()),
            };
            assert_eq!(table.execute(command.clone()).unwrap().response, expected);
            let batch = table.batch_execute(vec![command.clone(), command]).unwrap();
            assert!(batch.status.ok);
            assert_eq!(batch.responses.len(), 2);
            assert!(batch
                .responses
                .iter()
                .all(|reply| reply.response == expected));
        })
        .await
        .unwrap();
        second_worker.abort();
        worker.abort();
    }

    #[test]
    fn serialized_routing_rejects_an_ambiguous_or_truncated_command() {
        let command = v1::Command {
            kind: Some(v1::command::Kind::StringGet(v1::StringGet {
                key: String::new(),
            })),
        }
        .encode_to_vec();
        assert_eq!(protobuf_command_key(&command).unwrap(), ("", true));
        let mut duplicate = command.clone();
        duplicate.extend_from_slice(&command);
        assert!(protobuf_command_key(&duplicate).is_err());
        assert!(protobuf_command_key(&command[..1]).is_err());
    }

    /// A window reducer rollup (69) and removal (75) carry their key at field 1 like their neighbours, and both
    /// are writes. Neither was routable before: the allowed range skipped exactly those two numbers.
    #[test]
    fn a_window_reducer_rollup_and_remove_route_by_their_key_as_writes() {
        let rollup = v1::Command {
            kind: Some(v1::command::Kind::WindowReduceRollup(v1::WindowReduceRollup {
                key: "cells:rollup".to_string(),
                older_than_ms: 60_000,
                bucket_ms: 1_000,
                ..Default::default()
            })),
        }
        .encode_to_vec();
        assert_eq!(protobuf_command_key(&rollup).unwrap(), ("cells:rollup", false));

        let remove = v1::Command {
            kind: Some(v1::command::Kind::WindowReduceRemove(v1::WindowReduceRemove {
                key: "cells:remove".to_string(),
                start_ms: Some(1),
                end_ms: Some(2),
                ..Default::default()
            })),
        }
        .encode_to_vec();
        assert_eq!(protobuf_command_key(&remove).unwrap(), ("cells:remove", false));
    }
}
