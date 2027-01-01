// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::io;
use std::net::{SocketAddr, TcpListener};
use std::pin::Pin;
use std::sync::Arc;

use futures_util::{Stream, StreamExt};
use temporalstore_rust::sdk::{
    v1::{self, data_node_service_server::{DataNodeService, DataNodeServiceServer}},
    v1::temporal_store_service_server::TemporalStoreService,
    v1::temporal_store_service_server::TemporalStoreServiceServer, TemporalStoreSdkExecutor,
    SegmentedStringReads, TemporalStoreTonicAdapter,
};
use temporalstore_rust::types::{
    BatchExecuteResponse, BatchHashMultiSetRequest, BatchHashMultiSetRow,
    BatchHashMultiSetValue, BatchHashTimestampSetRequest, BatchHashTimestampSetRow,
    BatchWriteResponse,
};
use tonic::{Request, Response, Status as RpcStatus, Streaming, transport::{server::TcpIncoming, Server}};

use super::{
    is_raft_read_command, BatchExecuteRequest, Command, CommandResponse, DataNodeRuntime,
    DataRaftReadMode, ExecuteRequest, ExecuteResponse, ServerRaftGroups, ServerRaftState, Status,
    StringSetConditionalBatchItem,
};

const MAX_MESSAGE_BYTES: usize = 40 * 1024 * 1024;
const TRANSPORT_WORKERS: usize = 2;

#[derive(Clone)]
pub(super) struct DataNodeExecutor {
    pub(super) runtime: DataNodeRuntime,
    pub(super) raft: Option<Arc<ServerRaftGroups>>,
}

type Replies<T> = Pin<Box<dyn Stream<Item = Result<T, RpcStatus>> + Send>>;

struct ReadStream(Arc<TemporalStoreTonicAdapter>);

#[tonic::async_trait]
impl DataNodeService for ReadStream {
    type ExecuteStreamStream = Replies<v1::DataNodeStreamEvent>;
    type LifecycleCallbacksStream = Replies<v1::DataNodeLifecycleAck>;
    type WatchJobStatusStream = Replies<v1::DataNodeJobStatusEvent>;

    async fn execute_stream(&self, request: Request<Streaming<v1::DataNodeStreamRequest>>)
        -> Result<Response<Self::ExecuteStreamStream>, RpcStatus>
    {
        let adapter = self.0.clone();
        let replies = request.into_inner().then(move |request| {
            let adapter = adapter.clone();
            async move {
                let Some(v1::data_node_stream_request::Kind::Execute(execute)) = request?.kind else {
                    return Err(RpcStatus::invalid_argument("expected a point read"));
                };
                if !matches!(execute.command.as_ref().and_then(|command| command.kind.as_ref()),
                    Some(v1::command::Kind::StringGet(_)))
                {
                    return Err(RpcStatus::invalid_argument("expected a point read"));
                }
                let checked = if execute.load_version.is_some() {
                    adapter.execute_checked(Request::new(execute)).await?
                } else {
                    adapter.execute(Request::new(execute)).await?
                }.into_inner();
                Ok(v1::DataNodeStreamEvent { execute: Some(checked), ..Default::default() })
            }
        });
        Ok(Response::new(Box::pin(replies)))
    }

    async fn lifecycle_callbacks(&self, _: Request<Streaming<v1::DataNodeLifecycleCallback>>)
        -> Result<Response<Self::LifecycleCallbacksStream>, RpcStatus>
    {
        Err(RpcStatus::unimplemented("lifecycle callbacks are unavailable"))
    }

    async fn watch_job_status(&self, _: Request<v1::DataNodeJobStatusRequest>)
        -> Result<Response<Self::WatchJobStatusStream>, RpcStatus>
    {
        Err(RpcStatus::unimplemented("job status streaming is unavailable"))
    }
}

fn sdk_read_target(
    state: &ServerRaftState,
) -> Result<(temporalstore_rust::RaftCluster, Option<u64>), temporalstore_rust::RaftError> {
    let cluster = state.runtime.cluster();
    let node_id = state.local_node_id;
    let primary_only = matches!(
        state.read_policy.mode,
        DataRaftReadMode::Leader | DataRaftReadMode::Linearizable
    );
    // Leader-mode admission already checks the identity before waiting; the
    // final engine lookup checks the role and term. Keep the earlier role
    // check for ReadIndex so a stepped-down replica skips quorum accounting.
    if matches!(state.read_policy.mode, DataRaftReadMode::Linearizable)
        && !cluster.is_local_leader(node_id)
    {
        return Err(temporalstore_rust::RaftError::NotLeader { node_id });
    }
    let read = cluster.check_data_raft_read_policy(node_id, state.read_policy)?;
    cluster.wait_for_applied_index(
        node_id,
        read.read_index,
        state.read_policy.read_index_timeout_ms,
    )?;
    Ok((cluster, primary_only.then_some(read.term)))
}

fn sdk_read_error(error: temporalstore_rust::RaftError) -> Status {
    let code = if matches!(&error, temporalstore_rust::RaftError::NotLeader { .. }) {
        "raft_not_leader"
    } else {
        "raft_error"
    };
    Status::error(code, error.to_string())
}

pub(super) fn execute_raft_sdk_command(
    raft: &ServerRaftState,
    request: ExecuteRequest,
) -> ExecuteResponse {
    if is_raft_read_command(&request.command) {
        let mut command = request.command;
        if raft.read_policy.mode == DataRaftReadMode::Leader {
            match raft.runtime.cluster().try_read_point_from_ready_leader(raft.local_node_id, command) {
                Ok(response) => return response,
                Err(deferred) => command = deferred,
            }
        }
        return match sdk_read_target(raft)
            .and_then(|(cluster, term)| {
                cluster.read_from_replica_with_term(raft.local_node_id, command, term)
            })
        {
            Ok(response) => response,
            Err(error) => ExecuteResponse {
                status: sdk_read_error(error),
                response: CommandResponse::Empty,
            },
        };
    }
    let increment = matches!(&request.command, super::Command::TemporalAggregateIncr { .. });
    match raft.runtime.propose_with_admission(request.command) {
        Ok(response) => ExecuteResponse {
            status: super::raft_write_status(increment, &response),
            response,
        },
        Err(error) => {
            let code = if matches!(
                &error,
                temporalstore_rust::RaftError::ProposalNotStarted { .. }
            ) {
                "raft_write_not_started"
            } else {
                "raft_error"
            };
            ExecuteResponse {
                status: Status::error(code, error.to_string()),
                response: CommandResponse::Empty,
            }
        }
    }
}

// The serving shard owns the operator configuration. The replica engine
// has its own scratch state and can be replaced on snapshot installation.
impl DataNodeExecutor {
    pub(super) fn serve_raft(&self, raft: &ServerRaftState, mut request: ExecuteRequest) -> ExecuteResponse {
        if raft.read_policy.mode == DataRaftReadMode::Leader
            && matches!(&request.command, Command::StringGet { .. } | Command::StringLen { .. }
                | Command::StringSetConditional { .. })
        {
            let policy = self.runtime.engine();
            if policy.async_cache_enabled(request.shard_id) {
                if let Some(response) = raft.runtime.resident_cache_read(&policy, &request.command) {
                    return response;
                }
                request.command = match raft.runtime.try_resident_insert(&policy, request.command) {
                    Ok(response) => return ExecuteResponse { status: Status::ok(), response },
                    Err(command) => command,
                };
            }
        }
        execute_raft_sdk_command(raft, request)
    }
}

impl TemporalStoreSdkExecutor for DataNodeExecutor {
    fn batch_hash_multi_set_ack_sdk(
        &self,
        request: v1::SharedHashBatchSetRequest,
    ) -> Result<BatchWriteResponse, v1::SharedHashBatchSetRequest> {
        if self.raft.is_some() || !self.runtime.supports_packed_hash_writes()
            || request.fields.is_empty() || request.rows.is_empty()
            || request.fields.iter().collect::<std::collections::BTreeSet<_>>().len()
                != request.fields.len()
        {
            return Err(request);
        }
        let shard_id = request.shard_id;
        let load_version = request.load_version;
        let write = || self.runtime.batch_hash_multi_set(BatchHashMultiSetRequest {
            shard_id,
            fields: request.fields,
            ttl_ms: request.ttl_ms,
            rows: request.rows.into_iter().map(|row| {
                BatchHashMultiSetRow(
                    row.key,
                    row.values.into_iter().map(BatchHashMultiSetValue).collect(),
                )
            }).collect(),
        });
        Ok(match load_version {
            Some(version) => self.runtime.with_load_version(shard_id, version, write)
                .unwrap_or_else(|status| BatchWriteResponse {
                    status,
                    applied: 0,
                    errors: Vec::new(),
                }),
            None => write(),
        })
    }


    fn batch_hash_timestamp_set_sdk(
        &self,
        request: v1::HashBatchTimestampRequest,
    ) -> BatchExecuteResponse {
        if self.raft.is_some() || !self.runtime.supports_packed_hash_writes()
            || !request.fields.contains(&request.timestamp_field)
        {
            return self.batch_hash_timestamp_set_expanded_sdk(request);
        }
        let shard_id = request.shard_id;
        let load_version = request.load_version;
        let write = || self.runtime.batch_hash_timestamp_set_ordered(BatchHashTimestampSetRequest {
            shard_id,
            fields: request.fields,
            timestamp_field: request.timestamp_field,
            ttl_ms: request.ttl_ms,
            rows: request.rows.into_iter().map(|row| {
                BatchHashTimestampSetRow(
                    row.key, row.timestamp_seconds, row.timestamp_nanos,
                    row.values.into_iter().map(BatchHashMultiSetValue).collect(),
                )
            }).collect(),
        });
        match load_version {
            Some(version) => self.runtime.with_load_version(shard_id, version, write)
                .unwrap_or_else(|status| BatchExecuteResponse {
                    status,
                    responses: Vec::new(),
                }),
            None => write(),
        }
    }

    fn batch_hash_bitmap_projection_sdk(
        &self,
        request: temporalstore_rust::types::BatchHashMultiGetRequest,
        load_version: Option<u64>,
    ) -> Result<Vec<u8>, tonic::Status> {
        if self.raft.is_some() {
            return Err(tonic::Status::unimplemented("bitmap projection requires a local read"));
        }
        let shard_id = request.shard_id;
        let read = || self.runtime.batch_hash_multi_get_bitmap_protobuf(request);
        Ok(match load_version {
            Some(version) => self.runtime.with_load_version(shard_id, version, read)
                .unwrap_or_else(|status| temporalstore_rust::hash_lane_wire::encode_get_response(
                    &temporalstore_rust::types::BatchHashMultiGetResponse {
                        status,
                        rows: Vec::new(),
                        errors: Vec::new(),
                    },
                )),
            None => read(),
        })
    }

    fn execute_checked_sdk(&self, request: ExecuteRequest, load_version: u64) -> ExecuteResponse {
        self.runtime
            .with_load_version(request.shard_id, load_version, || self.execute_sdk(request))
            .unwrap_or_else(|status| ExecuteResponse {
                status,
                response: CommandResponse::Empty,
            })
    }

    fn batch_execute_checked_sdk(
        &self,
        request: BatchExecuteRequest,
        load_version: u64,
    ) -> BatchExecuteResponse {
        self.runtime
            .with_load_version(request.shard_id, load_version, || {
                self.batch_execute_sdk(request)
            })
            .unwrap_or_else(|status| BatchExecuteResponse {
                status,
                responses: Vec::new(),
            })
    }

    fn commit_cache_upload_sdk(
        &self,
        request: BatchExecuteRequest,
        load_version: Option<u64>,
        omitted: Vec<usize>,
    ) -> temporalstore_rust::sdk::CacheUploadCommit {
        use temporalstore_rust::sdk::CacheUploadCommit;
        if omitted.is_empty() {
            return CacheUploadCommit::Complete(match load_version {
                Some(version) => self.batch_execute_checked_sdk(request, version),
                None => self.batch_execute_sdk(request),
            });
        }
        match load_version {
            Some(version) if self.raft.is_none() => self.runtime.commit_cache_upload(request, version, omitted),
            _ => CacheUploadCommit::NeedValues { request, indexes: omitted },
        }
    }

    fn batch_read_strings_sdk(
        &self,
        request: BatchExecuteRequest,
        load_version: Option<u64>,
    ) -> (BatchExecuteResponse, Vec<(usize, bytes::Bytes)>) {
        let shard_id = request.shard_id;
        let read = || {
            if self.raft.is_none() {
                self.runtime.batch_read_strings(request)
            } else {
                (self.batch_execute_sdk(request), Vec::new())
            }
        };
        match load_version {
            None => read(),
            Some(version) => self.runtime.with_load_version(shard_id, version, read)
                .unwrap_or_else(|status| (BatchExecuteResponse { status, responses: Vec::new() }, Vec::new())),
        }
    }

    fn execute_sdk(&self, request: ExecuteRequest) -> ExecuteResponse {
        let Some(groups) = &self.raft else {
            return self.runtime.execute(request);
        };
        match groups.for_shard(request.shard_id).and_then(|raft| {
            self.runtime.validate_foreground_write_allowed(
                request.shard_id, std::slice::from_ref(&request.command),
            )?;
            Ok(raft)
        }) {
            Ok(raft) => self.serve_raft(&raft, request),
            Err(status) => ExecuteResponse {
                status,
                response: CommandResponse::Empty,
            },
        }
    }

    fn batch_execute_sdk(&self, request: BatchExecuteRequest) -> BatchExecuteResponse {
        let Some(groups) = &self.raft else {
            return self.runtime.batch_execute(request);
        };
        let raft = match groups.for_shard(request.shard_id).and_then(|raft| {
            self.runtime.validate_foreground_write_allowed(request.shard_id, &request.commands)?;
            Ok(raft)
        }) {
            Ok(raft) => raft,
            Err(status) => return BatchExecuteResponse { status, responses: Vec::new() },
        };
        if raft.read_policy.mode == DataRaftReadMode::Leader
            && self.runtime.engine().async_cache_enabled(request.shard_id)
            && request.commands.iter().all(|command| matches!(command,
                Command::StringGet { .. } | Command::StringLen { .. } | Command::StringSetConditional { .. }
            ))
        {
            let mut commands = request.commands;
            let policy = self.runtime.engine();
            if let Some(responses) = raft.runtime.resident_cache_reads(&policy, &commands)
                .or_else(|| raft.runtime.try_resident_batch(&policy, &mut commands))
            {
                return BatchExecuteResponse { status: Status::ok(), responses };
            }
            let responses: Vec<_> = commands.into_iter().map(|command| {
                self.serve_raft(&raft, ExecuteRequest { shard_id: request.shard_id, command })
            }).collect();
            let status = responses.iter().find(|r| !r.status.ok)
                .map_or_else(Status::ok, |r| r.status.clone());
            return BatchExecuteResponse { status, responses };
        }
        if request.commands.len() > 1 && request.commands.iter().all(is_raft_read_command) {
            let count = request.commands.len();
            let result = sdk_read_target(&raft).and_then(|(cluster, term)| {
                cluster.read_batch_from_replica_with_term(raft.local_node_id, request.commands, term)
            });
            return match result {
                Ok(responses) => BatchExecuteResponse {
                    status: Status::ok(),
                    responses,
                },
                Err(error) => {
                    let status = sdk_read_error(error);
                    BatchExecuteResponse {
                        responses: vec![
                            ExecuteResponse {
                                status: status.clone(),
                                response: CommandResponse::Empty,
                            };
                            count
                        ],
                        status,
                    }
                }
            };
        }

        // ONE PROPOSAL FOR THE WHOLE BATCH, when every command in it is something the engine
        // can apply as a single packed write (today: StringSetConditional only) AND the batch's
        // total value bytes stay small. Packing N items into one Command::StringSetConditionalBatch
        // means ONE Raft log entry, so N writes pay the leader-propose/engine-WAL fsync pair ONCE
        // instead of N times -- the same win a thread-per-command fan-out was tried for, but with
        // no new threads and no new concurrency to reason about: this is still exactly one
        // synchronous call.
        //
        // THE SIZE CAP IS LOAD-BEARING, not a nicety. Measured end to end: batching 16 small
        // (~1 KB) items is a ~10x win (one fsync instead of sixteen), but batching 16 LARGE
        // (~1 MiB) items -- turning 16 medium writes into one ~16 MiB write -- was measured
        // SLOWER than the unbatched sequential loop, not faster, on this storage layer. The
        // fsync-count theory that motivates batching does not explain that regression by
        // itself; what's confirmed is that collapsing many medium writes into one giant write
        // can cost more than it saves. BATCH_VALUE_BYTES_LIMIT keeps this path to the small-write
        // case it was built and measured for (LMCache's per-key cache-ack/metadata writes), and
        // anything bigger takes the unchanged, already-safe sequential path below.
        const BATCH_VALUE_BYTES_LIMIT: usize = 256 * 1024;
        if request.commands.len() > 1
            && request
                .commands
                .iter()
                .all(|command| matches!(command, Command::StringSetConditional { .. }))
            && request
                .commands
                .iter()
                .map(|command| match command {
                    Command::StringSetConditional { value, .. } => value.len(),
                    _ => 0,
                })
                .sum::<usize>()
                <= BATCH_VALUE_BYTES_LIMIT
        {
            let items = request
                .commands
                .into_iter()
                .map(|command| match command {
                    Command::StringSetConditional {
                        key,
                        value,
                        ttl_ms,
                        condition,
                        return_old,
                        keep_ttl,
                    } => StringSetConditionalBatchItem {
                        key,
                        value,
                        ttl_ms,
                        condition,
                        return_old,
                        keep_ttl,
                    },
                    _ => unreachable!("checked above: every command is StringSetConditional"),
                })
                .collect();
            let response = execute_raft_sdk_command(
                &raft,
                ExecuteRequest {
                    shard_id: request.shard_id,
                    command: Command::StringSetConditionalBatch { items },
                },
            );
            return match response.response {
                CommandResponse::StringSetConditionalBatchResult { responses } => {
                    BatchExecuteResponse { status: response.status, responses }
                }
                other => BatchExecuteResponse {
                    status: response.status.clone(),
                    responses: vec![ExecuteResponse { status: response.status, response: other }],
                },
            };
        }

        let responses: Vec<ExecuteResponse> = request
            .commands
            .into_iter()
            .map(|command| {
                execute_raft_sdk_command(
                    &raft,
                    ExecuteRequest { shard_id: request.shard_id, command },
                )
            })
            .collect();
        let status = responses
            .iter()
            .find(|response| !response.status.ok)
            .map_or_else(Status::ok, |response| response.status.clone());
        BatchExecuteResponse { status, responses }
    }
}

pub(super) fn start(
    addr: &str,
    runtime: DataNodeRuntime,
    raft: Option<Arc<ServerRaftGroups>>,
) -> io::Result<SocketAddr> {
    let listener = TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    let address = listener.local_addr()?;
    let executor = DataNodeExecutor { runtime, raft };
    let transport = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(TRANSPORT_WORKERS)
        .thread_name("ts-grpc-io")
        .enable_all()
        .build()?;
    std::thread::Builder::new()
        .name("ts-grpc".to_string())
        .spawn(move || {
            if let Err(error) = transport.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)?;
                let incoming = TcpIncoming::from_listener(listener, true, None)?;
                let adapter = Arc::new(TemporalStoreTonicAdapter::new(executor)
                    .with_point_read_slots(TRANSPORT_WORKERS));
                let service = TemporalStoreServiceServer::from_arc(adapter.clone())
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES);
                tracing::info!(%address, "temporalstore gRPC listener ready");
                let mut server = Server::builder();
                if std::env::var("TS_GRPC_LARGE_RECEIVE_WINDOWS").as_deref() == Ok("1") {
                    server = server
                        .initial_stream_window_size(16 * 1024 * 1024)
                        .initial_connection_window_size(32 * 1024 * 1024);
                }
                server
                    .add_service(SegmentedStringReads::new(service, MAX_MESSAGE_BYTES))
                    .add_service(DataNodeServiceServer::new(ReadStream(adapter))
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES))
                    .serve_with_incoming(incoming)
                    .await?;
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            }) {
                tracing::error!(%address, %error, "temporalstore gRPC listener failed");
            }
        })?;
    Ok(address)
}

#[cfg(test)]
#[path = "typed_read_status_tests.rs"]
mod typed_read_status_tests;
