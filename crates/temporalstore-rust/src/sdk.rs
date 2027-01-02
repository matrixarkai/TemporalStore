// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

pub mod v1 {
    tonic::include_proto!("temporalstore.v1");
}

pub(crate) use batch_response_codec::BatchResponseCodec;
mod batch_response_codec;
mod cache_upload;
mod cache_upload_client;
pub use cache_upload_client::{upload_cache_rows, CacheUploadRow};
mod segmented_string_response;
#[doc(hidden)]
pub use segmented_string_response::SegmentedStringReads;

use std::sync::Arc;

use tonic::{Request, Response, Status as TonicStatus};

use crate::client::TemporalStoreTable;
use crate::engine::TemporalEngine;
use crate::types;
use crate::{ClientError, TableOptions, TemporalStoreClient};

#[doc(hidden)]
pub enum CacheUploadCommit {
    Complete(types::BatchExecuteResponse),
    NeedValues { request: types::BatchExecuteRequest, indexes: Vec<usize> },
}

pub trait TemporalStoreSdkExecutor: Send + Sync + 'static {
    fn execute_sdk(&self, request: types::ExecuteRequest) -> types::ExecuteResponse;

    #[doc(hidden)]
    fn commit_cache_upload_sdk(
        &self,
        request: types::BatchExecuteRequest,
        load_version: Option<u64>,
        omitted: Vec<usize>,
    ) -> CacheUploadCommit {
        if !omitted.is_empty() {
            return CacheUploadCommit::NeedValues { request, indexes: omitted };
        }
        CacheUploadCommit::Complete(match load_version {
            Some(version) => self.batch_execute_checked_sdk(request, version),
            None => self.batch_execute_sdk(request),
        })
    }

    fn batch_read_strings_sdk(
        &self,
        request: types::BatchExecuteRequest,
        load_version: Option<u64>,
    ) -> (types::BatchExecuteResponse, Vec<(usize, bytes::Bytes)>) {
        let result = match load_version {
            Some(version) => self.batch_execute_checked_sdk(request, version),
            None => self.batch_execute_sdk(request),
        };
        (result, Vec::new())
    }

    fn execute_checked_sdk(
        &self,
        _request: types::ExecuteRequest,
        _load_version: u64,
    ) -> types::ExecuteResponse {
        types::ExecuteResponse {
            status: types::Status::error("fencing_unsupported", "executor cannot check load version"),
            response: types::CommandResponse::Empty,
        }
    }

    fn batch_execute_checked_sdk(
        &self,
        _request: types::BatchExecuteRequest,
        _load_version: u64,
    ) -> types::BatchExecuteResponse {
        types::BatchExecuteResponse {
            status: types::Status::error("fencing_unsupported", "executor cannot check load version"),
            responses: Vec::new(),
        }
    }

    fn batch_execute_sdk(
        &self,
        request: types::BatchExecuteRequest,
    ) -> types::BatchExecuteResponse {
        let responses = request
            .commands
            .into_iter()
            .map(|command| {
                self.execute_sdk(types::ExecuteRequest {
                    shard_id: request.shard_id,
                    command,
                })
            })
            .collect::<Vec<_>>();
        let status = responses
            .iter()
            .find(|response| !response.status.ok)
            .map(|response| response.status.clone())
            .unwrap_or_else(types::Status::ok);
        types::BatchExecuteResponse { status, responses }
    }

    fn batch_hash_bitmap_projection_sdk(
        &self,
        _request: types::BatchHashMultiGetRequest,
        _load_version: Option<u64>,
    ) -> Result<Vec<u8>, TonicStatus> {
        Err(TonicStatus::unimplemented("bitmap hash projection is unavailable"))
    }

    /// Return the untouched request when the executor cannot use the packed writer.
    fn batch_hash_multi_set_ack_sdk(
        &self,
        request: v1::SharedHashBatchSetRequest,
    ) -> Result<types::BatchWriteResponse, v1::SharedHashBatchSetRequest> {
        Err(request)
    }

    fn batch_hash_timestamp_set_sdk(
        &self,
        request: v1::HashBatchTimestampRequest,
    ) -> types::BatchExecuteResponse {
        self.batch_hash_timestamp_set_expanded_sdk(request)
    }

    fn batch_hash_timestamp_set_expanded_sdk(
        &self,
        request: v1::HashBatchTimestampRequest,
    ) -> types::BatchExecuteResponse {
        let commands = request.rows.into_iter().map(|row| {
            types::Command::HashMultiSetIfTimestampOlder {
                key: row.key,
                timestamp_field: request.timestamp_field.clone(),
                timestamp_seconds: row.timestamp_seconds,
                timestamp_nanos: row.timestamp_nanos,
                ttl_ms: request.ttl_ms,
                entries: request.fields.iter().cloned().zip(row.values).collect(),
            }
        }).collect();
        let batch = types::BatchExecuteRequest { shard_id: request.shard_id, commands };
        match request.load_version {
            Some(version) => self.batch_execute_checked_sdk(batch, version),
            None => self.batch_execute_sdk(batch),
        }
    }

    fn open_table_sdk(&self, _request: v1::OpenTableRequest) -> v1::OpenTableResponse {
        v1::OpenTableResponse {
            status: Some(error_status(
                "not_implemented",
                "open_table tonic adapter is not wired to metaserver yet",
            )),
            topology: None,
        }
    }

    fn sync_topology_sdk(&self, _request: v1::SyncTopologyRequest) -> v1::SyncTopologyResponse {
        v1::SyncTopologyResponse {
            status: Some(error_status(
                "not_implemented",
                "sync_topology tonic adapter is not wired to metaserver yet",
            )),
            topologies: Vec::new(),
            topology_version: 0,
        }
    }

    fn client_preflight_sdk(
        &self,
        _request: v1::ClientPreflightRequest,
    ) -> v1::ClientPreflightResponse {
        v1::ClientPreflightResponse {
            status: Some(types_status_to_sdk(types::Status::ok())),
            route_cache_entries: 0,
            table_cache_entries: 0,
            backend_failure_entries: 0,
            topology_version: 0,
            degraded: false,
            warnings: Vec::new(),
        }
    }
}

impl TemporalStoreSdkExecutor for TemporalEngine {
    fn execute_sdk(&self, request: types::ExecuteRequest) -> types::ExecuteResponse {
        self.execute(request)
    }

    fn batch_execute_sdk(
        &self,
        request: types::BatchExecuteRequest,
    ) -> types::BatchExecuteResponse {
        self.batch_execute(request)
    }
}

impl TemporalStoreSdkExecutor for TemporalStoreClient {
    fn execute_sdk(&self, request: types::ExecuteRequest) -> types::ExecuteResponse {
        match self.execute_with_options(request, crate::RequestOptions::default()) {
            Ok(response) => response,
            Err(err) => client_error_execute_response(err),
        }
    }

    fn batch_execute_sdk(
        &self,
        request: types::BatchExecuteRequest,
    ) -> types::BatchExecuteResponse {
        match self.batch_execute_with_options(request, crate::RequestOptions::default()) {
            Ok(response) => response,
            Err(err) => types::BatchExecuteResponse {
                status: client_error_status(err),
                responses: Vec::new(),
            },
        }
    }

    fn open_table_sdk(&self, request: v1::OpenTableRequest) -> v1::OpenTableResponse {
        let namespace = request.namespace_name;
        let table_name = request.table_name;
        let table = match self.open_table_from_meta(namespace.clone(), table_name.clone()) {
            Ok(table) => table,
            Err(ClientError::Status(message)) if message.contains("meta_addr is required") => self
                .open_table(
                    namespace.clone(),
                    table_name.clone(),
                    TableOptions::default(),
                ),
            Err(err) => {
                return v1::OpenTableResponse {
                    status: Some(client_error_status_to_sdk(err)),
                    topology: None,
                };
            }
        };
        v1::OpenTableResponse {
            status: Some(types_status_to_sdk(types::Status::ok())),
            topology: Some(table_to_sdk_topology(self, &table)),
        }
    }

    fn sync_topology_sdk(&self, request: v1::SyncTopologyRequest) -> v1::SyncTopologyResponse {
        let table_keys = if request.table_keys.is_empty() {
            self.open_table_keys()
        } else {
            request.table_keys
        };
        let mut topologies = Vec::new();
        let mut failures = Vec::new();
        for key in table_keys {
            let Some((namespace, table_name)) = split_table_key(&key) else {
                failures.push(format!("{key}:invalid_table_key"));
                continue;
            };
            match self.sync_table_topology(namespace.clone(), table_name.clone()) {
                Ok(_) => {
                    if let Some(table) = self.cached_table(namespace, table_name) {
                        topologies.push(table_to_sdk_topology(self, &table));
                    }
                }
                Err(err) => {
                    if let Some(table) = self.cached_table(namespace, table_name) {
                        topologies.push(table_to_sdk_topology(self, &table));
                    } else {
                        failures.push(format!("{key}:{}", client_error_code(&err)));
                    }
                }
            }
        }
        let topology_version = self.topology_cache_report().max_topology_version;
        let status = if failures.is_empty() {
            types::Status::ok()
        } else {
            types::Status::error("partial_sync_topology", failures.join(","))
        };
        v1::SyncTopologyResponse {
            status: Some(types_status_to_sdk(status)),
            topologies,
            topology_version,
        }
    }

    fn client_preflight_sdk(
        &self,
        _request: v1::ClientPreflightRequest,
    ) -> v1::ClientPreflightResponse {
        let report = self.preflight_report();
        v1::ClientPreflightResponse {
            status: Some(types_status_to_sdk(report.status)),
            route_cache_entries: report.route_cache_size as u64,
            table_cache_entries: report.table_cache_size as u64,
            backend_failure_entries: report.backend_failure_count as u64,
            topology_version: report.topology_cache.max_topology_version,
            degraded: !report.degraded_reasons.is_empty(),
            warnings: report.degraded_reasons,
        }
    }
}

#[derive(Clone)]
pub struct TemporalStoreTonicAdapter {
    executor: Arc<dyn TemporalStoreSdkExecutor>,
    point_read_slots: Option<Arc<tokio::sync::Semaphore>>,
    allow_point_writes: bool,
}

impl TemporalStoreTonicAdapter {
    pub fn new(executor: impl TemporalStoreSdkExecutor) -> Self {
        Self {
            executor: Arc::new(executor),
            point_read_slots: None,
            allow_point_writes: false,
        }
    }

    pub fn from_arc(executor: Arc<dyn TemporalStoreSdkExecutor>) -> Self {
        Self { executor, point_read_slots: None, allow_point_writes: false }
    }

    /// Allow point reads to skip the blocking-pool handoff on a multi-threaded runtime.
    pub fn with_point_read_slots(mut self, slots: usize) -> Self {
        self.point_read_slots = Some(Arc::new(tokio::sync::Semaphore::new(slots)));
        self
    }
    /// Share one bounded blocking-in-place budget between point reads and writes.
    pub fn with_point_operation_slots(mut self, slots: usize) -> Self {
        self.allow_point_writes = true;
        self.with_point_read_slots(slots)
    }


    async fn execute_command(
        &self,
        request: v1::ExecuteRequest,
        load_version: Option<u64>,
    ) -> Result<Response<v1::ExecuteResponse>, TonicStatus> {
        let request = sdk_execute_request_to_types(request)?;
        if let Some(slots) = &self.point_read_slots {
            if (matches!(&request.command, types::Command::StringGet { .. })
                || (self.allow_point_writes && matches!(&request.command, types::Command::StringSet { .. })))
                && tokio::runtime::Handle::current().runtime_flavor()
                    == tokio::runtime::RuntimeFlavor::MultiThread
            {
                // Disk-backed operations may block. Limit the number of replaced I/O workers and
                // send excess point operations through the same blocking pool used for other calls.
                if let Ok(_permit) = slots.try_acquire() {
                    let response = tokio::task::block_in_place(|| match load_version {
                        Some(version) => self.executor.execute_checked_sdk(request, version),
                        None => self.executor.execute_sdk(request),
                    });
                    return Ok(Response::new(types_execute_response_to_sdk(response)));
                }
            }
        }
        let executor = Arc::clone(&self.executor);
        let response = tokio::task::spawn_blocking(move || match load_version {
            Some(version) => executor.execute_checked_sdk(request, version),
            None => executor.execute_sdk(request),
        })
        .await
        .map_err(|_| TonicStatus::internal("command execution failed"))?;
        Ok(Response::new(types_execute_response_to_sdk(response)))
    }

    async fn execute_batch(
        &self,
        request: v1::BatchExecuteRequest,
        load_version: Option<u64>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = sdk_batch_request_to_types(request)?;
        // Small groups from concurrent writers share the unary admission limit.
        // Never queue waiting for a slot on the transport runtime.
        if self.allow_point_writes
            && (1..=8).contains(&request.commands.len())
            && request.commands.iter().all(|command| matches!(command,
                types::Command::StringSet { key, value, .. } if key.len() + value.len() <= 16 * 1024))
            && tokio::runtime::Handle::current().runtime_flavor()
                == tokio::runtime::RuntimeFlavor::MultiThread
        {
            if let Some(_permit) = self.point_read_slots.as_ref().and_then(|slots| slots.try_acquire().ok()) {
                let response = tokio::task::block_in_place(|| match load_version {
                    Some(version) => self.executor.batch_execute_checked_sdk(request, version),
                    None => self.executor.batch_execute_sdk(request),
                });
                return Ok(Response::new(sdk_batch_reply(response, None)));
            }
        }
        self.execute_typed_batch(request, load_version).await
    }

    async fn execute_typed_batch(
        &self,
        request: types::BatchExecuteRequest,
        load_version: Option<u64>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        self.execute_batch_with(move || request, load_version, None, None).await
    }

    async fn execute_batch_with(
        &self,
        build: impl FnOnce() -> types::BatchExecuteRequest + Send + 'static,
        load_version: Option<u64>,
        acknowledge_count: Option<usize>,
        upload: Option<crate::wal_proto::CacheUploadActivity<'static>>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let response = self.execute_batch_response(build, load_version, upload).await?;
        Ok(Response::new(sdk_batch_reply(response, acknowledge_count)))
    }

    async fn execute_batch_response(
        &self,
        build: impl FnOnce() -> types::BatchExecuteRequest + Send + 'static,
        load_version: Option<u64>,
        upload: Option<crate::wal_proto::CacheUploadActivity<'static>>,
    ) -> Result<types::BatchExecuteResponse, TonicStatus> {
        let executor = Arc::clone(&self.executor);
        tokio::task::spawn_blocking(move || {
            let _upload = upload;
            match load_version {
                Some(version) => executor.batch_execute_checked_sdk(build(), version),
                None => executor.batch_execute_sdk(build()),
            }
        })
        .await
        .map_err(|_| TonicStatus::internal("batch execution failed"))
    }

    async fn execute_hash_projection(
        &self,
        shard_id: u64,
        keys: Vec<String>,
        fields: Vec<String>,
        load_version: Option<u64>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        // Bound the allocation from cloning the shared fields per key.
        const MAX_EXPANDED_PROJECTION_BYTES: usize = 32 * 1024 * 1024;
        let projection_bytes = fields.iter().fold(
            std::mem::size_of::<types::Command>(),
            |size, field| {
                size.saturating_add(field.len())
                    .saturating_add(std::mem::size_of::<String>())
            },
        );
        if projection_bytes.saturating_mul(keys.len()) > MAX_EXPANDED_PROJECTION_BYTES {
            return Err(TonicStatus::resource_exhausted("expanded hash projection is too large"));
        }
        let executor = Arc::clone(&self.executor);
        let response = tokio::task::spawn_blocking(move || {
            let commands = keys.into_iter().map(|key| types::Command::HashMultiGet {
                key,
                fields: fields.clone(),
            }).collect();
            let request = types::BatchExecuteRequest { shard_id, commands };
            match load_version {
                Some(version) => executor.batch_execute_checked_sdk(request, version),
                None => executor.batch_execute_sdk(request),
            }
        })
        .await
        .map_err(|_| TonicStatus::internal("hash projection failed"))?;
        Ok(Response::new(types_batch_response_to_sdk(response)))
    }
}

pub(crate) fn check_shared_hash_write_shape(
    fields: &[String],
    row_count: usize,
    mut value_counts: impl Iterator<Item = usize>,
    extra_row_bytes: usize,
) -> Result<(), TonicStatus> {
    if value_counts.any(|count| count != fields.len()) {
        return Err(TonicStatus::invalid_argument("hash write rows must match the shared fields"));
    }
    const MAX_EXPANDED_HASH_WRITE_METADATA: usize = 32 * 1024 * 1024;
    let row_overhead = fields.iter().fold(
        std::mem::size_of::<types::Command>().saturating_add(extra_row_bytes),
        |size, field| {
            size.saturating_add(field.len())
                .saturating_add(std::mem::size_of::<(String, Vec<u8>)>())
        },
    );
    if row_overhead.saturating_mul(row_count) > MAX_EXPANDED_HASH_WRITE_METADATA {
        return Err(TonicStatus::resource_exhausted("expanded hash write metadata is too large"));
    }
    Ok(())
}

#[tonic::async_trait]
impl v1::temporal_store_service_server::TemporalStoreService for TemporalStoreTonicAdapter {
    async fn execute(
        &self,
        request: Request<v1::ExecuteRequest>,
    ) -> Result<Response<v1::ExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        if request.load_version.is_some() {
            return Err(TonicStatus::invalid_argument("use ExecuteChecked with load_version"));
        }
        self.execute_command(request, None).await
    }

    async fn batch_execute(
        &self,
        request: Request<v1::BatchExecuteRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        if request.load_version.is_some() {
            return Err(TonicStatus::invalid_argument("use BatchExecuteChecked with load_version"));
        }
        self.execute_batch(request, None).await
    }

    async fn execute_checked(
        &self,
        request: Request<v1::ExecuteRequest>,
    ) -> Result<Response<v1::ExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        let version = request.load_version
            .ok_or_else(|| TonicStatus::invalid_argument("load_version is required"))?;
        self.execute_command(request, Some(version)).await
    }

    async fn batch_execute_checked(
        &self,
        request: Request<v1::BatchExecuteRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        let version = request.load_version
            .ok_or_else(|| TonicStatus::invalid_argument("load_version is required"))?;
        self.execute_batch(request, Some(version)).await
    }

    async fn batch_execute_for_write(
        &self,
        request: Request<v1::BatchExecuteRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        let version = request.load_version;
        let request = sdk_batch_request_to_types(request)?;
        let count = request.commands.len();
        self.execute_batch_with(move || request, version, Some(count), None).await
    }

    async fn batch_feature_aggregate(
        &self,
        request: Request<v1::SharedFeatureAggregateRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        let version = request.load_version;
        let packed = request.packed_reply;
        let request = sdk_shared_feature_aggregate_request_to_types(request)?;
        let response = self.execute_batch_response(move || request, version, None).await?;
        let reply = if packed {
            sdk_packed_aggregate_reply(&response)
        } else {
            None
        };
        Ok(Response::new(reply.unwrap_or_else(|| types_batch_response_to_sdk(response))))
    }

    async fn batch_insert_cache_stream(
        &self,
        request: Request<tonic::Streaming<v1::BatchExecuteRequest>>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        use prost::Message;
        const MAX_BATCH_BYTES: usize = 40 * 1024 * 1024;
        const MAX_STREAM_COMMANDS: usize = 256;

        let mut stream = request.into_inner();
        let mut part = stream.message().await?
            .ok_or_else(|| TonicStatus::invalid_argument("cache insert stream is empty"))?;
        let upload = crate::wal_proto::observe_cache_upload();
        let (shard_id, trace_id, load_version) = (part.shard_id, part.trace_id, part.load_version);
        let mut encoded_bytes = 0;
        let mut commands = Vec::new();
        loop {
            if (part.shard_id, part.trace_id, part.load_version)
                != (shard_id, trace_id, load_version)
            {
                return Err(TonicStatus::invalid_argument("cache insert stream routing changed"));
            }
            if !matches!(part.commands.as_slice(), [v1::Command {
                kind: Some(v1::command::Kind::StringSetConditional(command)),
            }] if command.condition == v1::StringSetCondition::IfNotExists as i32) {
                return Err(TonicStatus::invalid_argument("expected one conditional cache insert"));
            }
            encoded_bytes += part.encoded_len();
            if encoded_bytes > MAX_BATCH_BYTES || commands.len() == MAX_STREAM_COMMANDS {
                return Err(TonicStatus::resource_exhausted("cache insert stream is too large"));
            }
            commands.append(&mut part.commands);
            let Some(next) = stream.message().await? else { break };
            part = next;
        }
        let request = sdk_batch_request_to_types(
            v1::BatchExecuteRequest { shard_id, trace_id, load_version, commands },
        )?;
        self.execute_batch_with(move || request, load_version, None, upload).await
    }

    async fn batch_insert_cache_chunks(
        &self,
        request: Request<tonic::Streaming<v1::CacheUploadFrame>>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        use v1::cache_upload_frame::Part;
        const CHUNK_BYTES: usize = 512 * 1024;
        const MAX_BATCH_BYTES: usize = 40 * 1024 * 1024;
        const MAX_COMMANDS: usize = 256;
        let mut stream = request.into_inner();
        let Some(Part::Route(route)) = stream.message().await?.and_then(|frame| frame.part) else {
            return Err(TonicStatus::invalid_argument("missing cache upload route"));
        };
        let upload = crate::wal_proto::observe_cache_upload();
        let mut commands = Vec::new();
        let mut declared_bytes = 0usize;
        while let Some(frame) = stream.message().await? {
            let Some(Part::Insert(insert)) = frame.part else {
                return Err(TonicStatus::invalid_argument("expected cache insert header"));
            };
            let length = insert.value_bytes as usize;
            declared_bytes = declared_bytes.saturating_add(insert.key.len()).saturating_add(length);
            if declared_bytes > MAX_BATCH_BYTES || commands.len() == MAX_COMMANDS {
                return Err(TonicStatus::resource_exhausted("cache upload is too large"));
            }
            let mut value = Vec::new();
            while value.len() < length {
                let Some(Part::Data(data)) = stream.message().await?.and_then(|frame| frame.part) else {
                    return Err(TonicStatus::invalid_argument("incomplete cache insert"));
                };
                if data.len() != (length - value.len()).min(CHUNK_BYTES) {
                    return Err(TonicStatus::invalid_argument("invalid cache fragment size"));
                }
                if value.is_empty() {
                    value.reserve_exact(length);
                }
                value.extend_from_slice(&data);
            }
            commands.push(types::Command::StringSetConditional {
                key: insert.key,
                value,
                ttl_ms: insert.ttl_ms,
                condition: types::StringSetCondition::IfNotExists,
                return_old: false,
                keep_ttl: false,
            });
        }
        if commands.is_empty() {
            return Err(TonicStatus::invalid_argument("cache upload is empty"));
        }
        self.execute_batch_with(move || types::BatchExecuteRequest {
            shard_id: route.shard_id,
            commands,
        }, route.load_version, None, upload).await
    }

    type NegotiateCacheUploadStream = std::pin::Pin<Box<
        dyn futures_util::Stream<Item = Result<v1::CacheUploadResponse, TonicStatus>> + Send,
    >>;

    async fn negotiate_cache_upload(
        &self,
        request: Request<tonic::Streaming<v1::CacheUploadRequest>>,
    ) -> Result<Response<Self::NegotiateCacheUploadStream>, TonicStatus> {
        let adapter = self.clone();
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = sender.closed() => return,
                result = cache_upload::receive(&adapter, request.into_inner(), &sender) => result,
            };
            let _ = sender.send(result).await;
        });
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        });
        Ok(Response::new(Box::pin(stream)))
    }

    async fn batch_read_strings(
        &self,
        request: Request<v1::BatchExecuteRequest>,
    ) -> Result<Response<v1::RetainedStringBatchResponse>, TonicStatus> {
        let segmented = request.extensions().get::<segmented_string_response::SegmentedLimit>().copied();
        let request = request.into_inner();
        let load_version = request.load_version;
        let request = sdk_batch_request_to_types(request)?;
        if !request.commands.iter().all(|command| matches!(command, types::Command::StringGet { .. })) {
            return Err(TonicStatus::invalid_argument("expected string reads"));
        }
        let executor = Arc::clone(&self.executor);
        let (response, retained) = tokio::task::spawn_blocking(move || {
            executor.batch_read_strings_sdk(request, load_version)
        }).await.map_err(|_| TonicStatus::internal("batch execution failed"))?;
        let mut retained = retained.into_iter().peekable();
        let responses = response.responses.into_iter().enumerate().map(|(index, row)| {
            let value = if retained.peek().is_some_and(|(position, _)| *position == index) {
                retained.next().map(|(_, value)| value)
            } else if let types::CommandResponse::Bytes { value } = row.response {
                value.map(bytes::Bytes::from)
            } else {
                return v1::RetainedStringResponse {
                    status: Some(types_status_to_sdk(row.status)),
                    ..Default::default()
                };
            };
            v1::RetainedStringResponse {
                status: Some(types_status_to_sdk(row.status)),
                value_present: Some(value.is_some()),
                result_kind: v1::CommandResultKind::Bytes as i32,
                value: value.unwrap_or_default(),
            }
        }).collect();
        let mut reply = Response::new(v1::RetainedStringBatchResponse {
            status: Some(types_status_to_sdk(response.status)),
            responses,
        });
        if let Some(limit) = segmented {
            if let Some(body) = segmented_string_response::encode(reply.get_ref(), limit) {
                reply.extensions_mut().insert(body);
            }
        }
        Ok(reply)
    }

    type BatchReadStringChunksStream = std::pin::Pin<Box<
        dyn futures_util::Stream<Item = Result<v1::StringReadChunk, TonicStatus>> + Send,
    >>;

    async fn batch_read_string_chunks(
        &self,
        mut request: Request<v1::BatchExecuteRequest>,
    ) -> Result<Response<Self::BatchReadStringChunksStream>, TonicStatus> {
        use v1::string_read_chunk::{Part, Row};
        const CHUNK_BYTES: usize = 512 * 1024;
        const MAX_RESPONSE_BYTES: usize = 40 * 1024 * 1024;
        let limit = request.extensions_mut().remove::<segmented_string_response::SegmentedLimit>();
        let response = self.batch_read_strings(request).await?.into_inner();
        if prost::Message::encoded_len(&response) > MAX_RESPONSE_BYTES {
            return Err(TonicStatus::resource_exhausted("string read batch exceeds response limit"));
        }
        let segmented = limit.and_then(|limit| {
            segmented_string_response::encode_chunks(&response, limit, CHUNK_BYTES)
        });
        let status = Part::Status(response.status.unwrap_or_default());
        let parts = std::iter::once(status).chain(response.responses.into_iter().flat_map(|row| {
            let header = Part::Row(Row {
                status: row.status,
                value_present: row.value_present.unwrap_or_default(),
                value_bytes: row.value.len() as u32,
            });
            let length = row.value.len();
            let data = (0..length).step_by(CHUNK_BYTES).map(move |first| {
                Part::Data(row.value.slice(first..(first + CHUNK_BYTES).min(length)))
            });
            std::iter::once(header).chain(data)
        }));
        let stream = futures_util::stream::iter(
            parts.map(|part| Ok(v1::StringReadChunk { part: Some(part) })),
        );
        let mut reply: Response<Self::BatchReadStringChunksStream> = Response::new(Box::pin(stream));
        if let Some(segmented) = segmented {
            reply.extensions_mut().insert(segmented);
        }
        Ok(reply)
    }

    async fn batch_hash_multi_get(
        &self,
        request: Request<v1::HashBatchGetRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        self.execute_hash_projection(request.shard_id, request.keys, request.fields, None).await
    }

    async fn batch_hash_multi_get_checked(
        &self,
        request: Request<v1::CheckedHashBatchGetRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        let version = request.load_version
            .ok_or_else(|| TonicStatus::invalid_argument("load_version is required"))?;
        self.execute_hash_projection(request.shard_id, request.keys, request.fields, Some(version)).await
    }

    async fn batch_hash_multi_get_bitmap(
        &self,
        request: Request<v1::CheckedHashBatchGetRequest>,
    ) -> Result<Response<v1::BitmapHashProjectionWire>, TonicStatus> {
        let request = request.into_inner();
        if request.keys.len() > 4096 || request.fields.len() > 4096
            || request.keys.len().saturating_mul(request.fields.len()) > 1_000_000
        {
            return Err(TonicStatus::resource_exhausted("bitmap hash projection is too large"));
        }
        let executor = Arc::clone(&self.executor);
        let bytes = tokio::task::spawn_blocking(move || {
            executor.batch_hash_bitmap_projection_sdk(
                types::BatchHashMultiGetRequest {
                    shard_id: request.shard_id,
                    keys: request.keys,
                    fields: request.fields,
                },
                request.load_version,
            )
        }).await.map_err(|_| TonicStatus::internal("bitmap hash projection failed"))??;
        Ok(Response::new(v1::BitmapHashProjectionWire { projection: bytes.into() }))
    }

    async fn batch_hash_multi_set(
        &self,
        request: Request<v1::SharedHashBatchSetRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        check_shared_hash_write_shape(
            &request.fields,
            request.rows.len(),
            request.rows.iter().map(|row| row.values.len()),
            0,
        )?;
        let executor = Arc::clone(&self.executor);
        let response = tokio::task::spawn_blocking(move || {
            let acknowledge_count = request.acknowledge_only.then_some(request.rows.len());
            let request = if let Some(count) = acknowledge_count {
                match executor.batch_hash_multi_set_ack_sdk(request) {
                    Ok(response) => return shared_hash_ack_response(response, count),
                    Err(request) => request,
                }
            } else {
                request
            };
            let commands = request.rows.into_iter().map(|row| {
                let entries = request.fields.iter().cloned().zip(row.values).collect();
                match request.ttl_ms {
                    Some(ttl_ms) => types::Command::HashMultiSetWithTtl { key: row.key, entries, ttl_ms },
                    None => types::Command::HashMultiSet { key: row.key, entries },
                }
            }).collect();
            let batch = types::BatchExecuteRequest { shard_id: request.shard_id, commands };
            let response = match request.load_version {
                Some(version) => executor.batch_execute_checked_sdk(batch, version),
                None => executor.batch_execute_sdk(batch),
            };
            sdk_batch_reply(response, acknowledge_count)
        })
        .await
        .map_err(|_| TonicStatus::internal("batch execution failed"))?;
        Ok(Response::new(response))
    }

    async fn batch_hash_timestamp_set(
        &self,
        request: Request<v1::HashBatchTimestampRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        check_shared_hash_write_shape(
            &request.fields,
            request.rows.len(),
            request.rows.iter().map(|row| row.values.len()),
            request.timestamp_field.len(),
        )?;
        let executor = Arc::clone(&self.executor);
        let response = tokio::task::spawn_blocking(move || executor.batch_hash_timestamp_set_sdk(request))
            .await
            .map_err(|_| TonicStatus::internal("batch execution failed"))?;
        Ok(Response::new(types_batch_response_to_sdk(response)))
    }

    async fn batch_hash_timestamp_set_compact(
        &self,
        request: Request<v1::HashBatchTimestampRequest>,
    ) -> Result<Response<v1::BatchConditionalOutcome>, TonicStatus> {
        let request = request.into_inner();
        check_shared_hash_write_shape(
            &request.fields,
            request.rows.len(),
            request.rows.iter().map(|row| row.values.len()),
            request.timestamp_field.len(),
        )?;
        let executor = Arc::clone(&self.executor);
        let response = tokio::task::spawn_blocking(move || {
            let response = executor.batch_hash_timestamp_set_sdk(request);
            let mut outcome = v1::BatchConditionalOutcome {
                status: Some(types_status_to_sdk(response.status)),
                ..Default::default()
            };
            for (index, response) in response.responses.into_iter().enumerate() {
                if !response.status.ok {
                    outcome.errors.push(v1::BatchRowError {
                        index: index as u64,
                        status: Some(types_status_to_sdk(response.status)),
                    });
                } else if matches!(response.response, types::CommandResponse::Integer { value: 1 }) {
                    outcome.applied += 1;
                } else {
                    outcome.skipped += 1;
                }
            }
            outcome
        })
        .await
        .map_err(|_| TonicStatus::internal("batch execution failed"))?;
        Ok(Response::new(response))
    }

    async fn batch_delete(
        &self,
        request: Request<v1::CompactDeleteBatchRequest>,
    ) -> Result<Response<v1::BatchExecuteResponse>, TonicStatus> {
        let request = request.into_inner();
        let mut expanded_bytes = 0usize;
        for row in &request.rows {
            if row.key_parts.is_empty() || row.key_parts.len() > 3 {
                return Err(TonicStatus::invalid_argument("invalid compact delete key shape"));
            }
            expanded_bytes = expanded_bytes.saturating_add(
                std::mem::size_of::<types::Command>() + row.key_parts.len() - 1,
            );
            for index in row.key_parts.iter().copied().chain(row.hash_field) {
                let part = request.parts.get(index as usize)
                    .ok_or_else(|| TonicStatus::invalid_argument("unknown compact delete part"))?;
                expanded_bytes = expanded_bytes.saturating_add(part.len());
            }
        }
        if expanded_bytes > 32 * 1024 * 1024 {
            return Err(TonicStatus::resource_exhausted("expanded delete batch is too large"));
        }
        let version = request.load_version;
        let acknowledge_count = request.acknowledge_only.then_some(request.rows.len());
        self.execute_batch_with(move || {
            let commands = request.rows.into_iter().map(|row| {
                let mut key = String::new();
                for (position, index) in row.key_parts.into_iter().enumerate() {
                    if position != 0 {
                        key.push(':');
                    }
                    key.push_str(&request.parts[index as usize]);
                }
                match row.hash_field {
                    Some(index) => types::Command::HashDelete {
                        key, field: request.parts[index as usize].clone(),
                    },
                    None => types::Command::FeatureDelete { key },
                }
            }).collect();
            types::BatchExecuteRequest { shard_id: request.shard_id, commands }
        }, version, acknowledge_count, None).await
    }

    async fn open_table(
        &self,
        request: Request<v1::OpenTableRequest>,
    ) -> Result<Response<v1::OpenTableResponse>, TonicStatus> {
        Ok(Response::new(
            self.executor.open_table_sdk(request.into_inner()),
        ))
    }

    async fn sync_topology(
        &self,
        request: Request<v1::SyncTopologyRequest>,
    ) -> Result<Response<v1::SyncTopologyResponse>, TonicStatus> {
        Ok(Response::new(
            self.executor.sync_topology_sdk(request.into_inner()),
        ))
    }

    async fn get_client_preflight(
        &self,
        request: Request<v1::ClientPreflightRequest>,
    ) -> Result<Response<v1::ClientPreflightResponse>, TonicStatus> {
        Ok(Response::new(
            self.executor.client_preflight_sdk(request.into_inner()),
        ))
    }
}

pub fn sdk_execute_request_to_types(
    request: v1::ExecuteRequest,
) -> Result<types::ExecuteRequest, TonicStatus> {
    Ok(types::ExecuteRequest {
        shard_id: request.shard_id,
        command: sdk_command_to_types(required_command(request.command)?)?,
    })
}

pub fn sdk_batch_request_to_types(
    request: v1::BatchExecuteRequest,
) -> Result<types::BatchExecuteRequest, TonicStatus> {
    let commands = request
        .commands
        .into_iter()
        .map(sdk_command_to_types)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(types::BatchExecuteRequest {
        shard_id: request.shard_id,
        commands,
    })
}

pub fn sdk_shared_feature_aggregate_request_to_types(
    request: v1::SharedFeatureAggregateRequest,
) -> Result<types::BatchExecuteRequest, TonicStatus> {
    use v1::shared_feature_aggregate_request::Projection;
    let validate_size = |count: usize, key_bytes: usize| {
        let expanded = count
            .saturating_mul(std::mem::size_of::<types::Command>() + request.aggregator.len())
            .saturating_add(key_bytes);
        if count > 4096 || expanded > 32 * 1024 * 1024 {
            return Err(TonicStatus::resource_exhausted(
                "shared feature aggregate exceeds the expansion limit",
            ));
        }
        Ok(())
    };
    let make_command = |key: String, window: &v1::FeatureAggregateWindow| -> Result<types::Command, TonicStatus> {
        let v1::FeatureAggregateWindow { start_ms, end_ms, count } = *window;
        let count = count.map(|value| platform_usize(value, "count")).transpose()?;
        let aggregator = request.aggregator.clone();
        Ok(if request.protobuf_values {
            types::Command::FeatureProtoAggQuery { key, start_ms, end_ms, aggregator, count }
        } else {
            types::Command::FeatureAggQuery { key, start_ms, end_ms, aggregator, count }
        })
    };
    let commands = match request.projection {
        Some(Projection::Keys(query)) => {
            let window = query.window.ok_or_else(|| TonicStatus::invalid_argument("missing window"))?;
            let key_bytes = query.keys.iter().fold(0usize, |total, key| total.saturating_add(key.len()));
            validate_size(query.keys.len(), key_bytes)?;
            query.keys.into_iter().map(|key| make_command(key, &window)).collect::<Result<Vec<_>, _>>()?
        }
        Some(Projection::Windows(query)) => {
            validate_size(query.windows.len(), query.key.len().saturating_mul(query.windows.len()))?;
            query.windows.iter().map(|window| make_command(query.key.clone(), window))
                .collect::<Result<Vec<_>, _>>()?
        }
        Some(Projection::Indexed(query)) => {
            let rows = query.rows.chunks_exact(2);
            if !rows.remainder().is_empty() {
                return Err(TonicStatus::invalid_argument("incomplete aggregate index pair"));
            }
            validate_size(rows.len(), 0)?;
            let resolve = |pair: &[u32]| {
                let key = query.keys.get(pair[0] as usize)
                    .ok_or_else(|| TonicStatus::invalid_argument("invalid aggregate key index"))?;
                let window = query.windows.get(pair[1] as usize)
                    .ok_or_else(|| TonicStatus::invalid_argument("invalid aggregate window index"))?;
                Ok::<_, TonicStatus>((key, window))
            };
            let key_bytes = rows.clone().try_fold(0usize, |total, pair| {
                resolve(pair).map(|(key, _)| total.saturating_add(key.len()))
            })?;
            validate_size(rows.len(), key_bytes)?;
            rows.map(|pair| {
                let (key, window) = resolve(pair)?;
                make_command(key.clone(), window)
            }).collect::<Result<Vec<_>, _>>()?
        }
        None => return Err(TonicStatus::invalid_argument("missing projection")),
    };
    Ok(types::BatchExecuteRequest { shard_id: request.shard_id, commands })
}

fn required_command(command: Option<v1::Command>) -> Result<v1::Command, TonicStatus> {
    command.ok_or_else(|| TonicStatus::invalid_argument("missing command"))
}

pub fn sdk_command_to_types(command: v1::Command) -> Result<types::Command, TonicStatus> {
    let kind = command
        .kind
        .ok_or_else(|| TonicStatus::invalid_argument("missing command kind"))?;
    Ok(match kind {
        v1::command::Kind::StringSet(command) => {
            if command.ttl_ms > 0 {
                types::Command::StringSetEx {
                    key: command.key,
                    value: command.value,
                    ttl_ms: command.ttl_ms,
                }
            } else {
                types::Command::StringSet {
                    key: command.key,
                    value: command.value,
                }
            }
        }
        v1::command::Kind::StringGetRange(command) => types::Command::StringGetRange {
            key: command.key,
            start: command.start,
            end: command.end,
        },
        v1::command::Kind::StringLen(command) => {
            types::Command::StringLen { key: command.key }
        }
        v1::command::Kind::StringGet(command) => types::Command::StringGet { key: command.key },
        v1::command::Kind::HashDelete(command) => types::Command::HashDelete {
            key: command.key,
            field: command.field,
        },
        v1::command::Kind::HashIncrBy(command) => types::Command::HashIncrBy {
            key: command.key,
            field: command.field,
            increment: command.increment,
        },
        v1::command::Kind::ListPush(command) => types::Command::ListPush {
            key: command.key,
            member: command.member,
            left: command.left,
        },
        v1::command::Kind::ListSet(command) => types::Command::ListSet {
            key: command.key,
            index: command.index,
            member: command.member,
        },
        v1::command::Kind::ListRemove(command) => types::Command::ListRemove {
            key: command.key,
            count: command.count,
            member: command.member,
        },
        v1::command::Kind::ListTrim(command) => types::Command::ListTrim {
            key: command.key,
            start: command.start,
            stop: command.stop,
        },
        v1::command::Kind::ListPop(command) => types::Command::ListPop {
            key: command.key,
            left: command.left,
        },
        v1::command::Kind::ListPushMany(command) => types::Command::ListPushMany {
            key: command.key,
            members: command.members,
            left: command.left,
        },
        v1::command::Kind::ListPopMany(command) => types::Command::ListPopMany {
            key: command.key,
            left: command.left,
            count: usize::try_from(command.count).unwrap_or(usize::MAX),
        },
        v1::command::Kind::SetRemove(command) => types::Command::SetRemove {
            key: command.key,
            member: command.member,
        },
        v1::command::Kind::SetRemoveMany(command) => types::Command::SetRemoveMany {
            key: command.key,
            members: command.members,
        },
        v1::command::Kind::ZsetAdd(command) => types::Command::ZSetAdd {
            key: command.key,
            member: command.member,
            score: command.score,
        },
        v1::command::Kind::ZsetRemove(command) => types::Command::ZSetRemove {
            key: command.key,
            member: command.member,
        },
        v1::command::Kind::ZsetAddMany(command) => types::Command::ZSetAddMany {
            key: command.key,
            members: command
                .members
                .into_iter()
                .map(|member| types::ZSetScoredMember { member: member.member, score: member.score })
                .collect(),
        },
        v1::command::Kind::ZsetRemoveMany(command) => types::Command::ZSetRemoveMany {
            key: command.key,
            members: command.members,
        },
        v1::command::Kind::ZsetIncrBy(command) => types::Command::ZSetIncrBy {
            key: command.key,
            member: command.member,
            increment: command.increment,
        },
        v1::command::Kind::ZsetCountAdjust(command) => types::Command::ZSetCountAdjust {
            key: command.key,
            member: command.member,
            increment: command.increment,
        },
        v1::command::Kind::ZsetPop(command) => types::Command::ZSetPop {
            key: command.key,
            min: command.min,
            count: command.count,
        },
        v1::command::Kind::StringDelete(command) => {
            types::Command::StringDelete { key: command.key }
        }
        v1::command::Kind::HashSet(command) => types::Command::HashSet {
            key: command.key,
            field: command.field,
            value: command.value,
        },
        v1::command::Kind::HashGetAll(command) => types::Command::HashGetAll { key: command.key },
        v1::command::Kind::HashGet(command) => types::Command::HashGet {
            key: command.key,
            field: command.field,
        },
        v1::command::Kind::HashMultiSet(command) => types::Command::HashMultiSet {
            key: command.key,
            entries: command
                .entries
                .into_iter()
                .map(|entry| (entry.field, entry.value))
                .collect(),
        },
        v1::command::Kind::HashMultiSetWithTtl(command) => types::Command::HashMultiSetWithTtl {
            key: command.key,
            entries: command
                .entries
                .into_iter()
                .map(|entry| (entry.field, entry.value))
                .collect(),
            ttl_ms: command.ttl_ms,
        },
        v1::command::Kind::HashMultiSetIfTimestampOlder(command) => {
            types::Command::HashMultiSetIfTimestampOlder {
                key: command.key,
                timestamp_field: command.timestamp_field,
                timestamp_seconds: command.timestamp_seconds,
                timestamp_nanos: command.timestamp_nanos,
                ttl_ms: command.ttl_ms,
                entries: command
                    .entries
                    .into_iter()
                    .map(|entry| (entry.field, entry.value))
                    .collect(),
            }
        }
        v1::command::Kind::HashMultiGet(command) => types::Command::HashMultiGet {
            key: command.key,
            fields: command.fields,
        },
        v1::command::Kind::SetAdd(command) => types::Command::SetAdd {
            key: command.key,
            member: command.member,
        },
        v1::command::Kind::SetAddMany(command) => types::Command::SetAddMany {
            key: command.key,
            members: command.members,
        },
        v1::command::Kind::SetMembers(command) => types::Command::SetMembers { key: command.key },
        v1::command::Kind::SetScan(command) => types::Command::SetScan {
            key: command.key,
            after: command.after,
            limit: usize::try_from(command.limit)
                .map_err(|_| TonicStatus::invalid_argument("set scan limit is too large"))?,
        },
        v1::command::Kind::ZsetScan(command) => types::Command::ZSetScan {
            key: command.key,
            after: command.after,
            limit: usize::try_from(command.limit)
                .map_err(|_| TonicStatus::invalid_argument("zset scan limit is too large"))?,
        },
        v1::command::Kind::FeatureAppend(command) => types::Command::FeatureAppend {
            key: command.key,
            points: command
                .points
                .into_iter()
                .map(sdk_feature_point_to_types)
                .collect(),
        },
        v1::command::Kind::FeatureAppendWithTtl(command) => {
            types::Command::FeatureAppendWithTtl {
                key: command.key,
                points: command
                    .points
                    .into_iter()
                    .map(sdk_feature_point_to_types)
                    .collect(),
                ttl_ms: command.ttl_ms,
            }
        }
        v1::command::Kind::FeatureQuery(command) => types::Command::FeatureQuery {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            count: nonzero_limit(command.limit),
        },
        v1::command::Kind::SequenceAppend(command) => types::Command::SequenceAdd {
            key: command.key,
            rows: command
                .rows
                .into_iter()
                .map(|row| types::SequenceFeatureRow {
                    timestamp_ms: row.timestamp_ms,
                    gid: row.gid,
                    action_type: row.action_type,
                    duration: row.duration,
                    author_id: row.author_id,
                })
                .collect(),
        },
        v1::command::Kind::SequenceQuery(command) => types::Command::SequenceQuery {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            count: command.limit.max(1) as usize,
            filters: Vec::new(),
        },
        v1::command::Kind::ControlStateIncrement(command) => types::Command::ControlStateIncrement {
            key: command.key,
            timestamp_ms: command.timestamp_ms,
            amount: command.delta,
        },
        v1::command::Kind::ControlStateQuery(command) => types::Command::ControlStateQuery {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            aggregator: command.family,
            // 0 is the wire's "no precision named", which is not the same request as precision 0.
            precision_ms: (command.precision_ms != 0).then_some(command.precision_ms),
            with_detail: command.with_detail.unwrap_or(false),
        },
        v1::command::Kind::ContextNodeUpsert(command) => {
            let node = command
                .node
                .ok_or_else(|| TonicStatus::invalid_argument("context node missing"))?;
            types::Command::ContextUpsertNode {
                tenant_hash: stable_hash(&command.key),
                node: Box::new(sdk_context_node_to_types(node)),
            }
        }
        v1::command::Kind::ContextNodeGet(command) => types::Command::ContextGetNode {
            tenant_hash: stable_hash(&command.key),
            node_hash: stable_hash(&command.node_id),
        },
        v1::command::Kind::CommonExpire(command) => types::Command::CommonExpire {
            key: command.key,
            ttl_ms: command.ttl_ms,
        },
        v1::command::Kind::CommonTtl(command) => types::Command::CommonTtl { key: command.key },
        v1::command::Kind::CommonExists(command) => {
            types::Command::CommonExists { key: command.key }
        }
        v1::command::Kind::ControlStateIncrementWithOptions(command) => {
            types::Command::ControlStateIncrementWithOptions {
                key: command.key,
                timestamp_ms: command.timestamp_ms,
                amount: command.amount,
                precision_ms: command.precision_ms,
                ttl_ms: command.ttl_ms,
                uuid: command.uuid,
            }
        }
        v1::command::Kind::TemporalAggregateIncr(command) => {
            let op = match v1::TemporalAggregateOp::try_from(command.op) {
                Ok(v1::TemporalAggregateOp::Count) => types::TemporalAggregateOp::Count,
                Ok(v1::TemporalAggregateOp::Sum) => types::TemporalAggregateOp::Sum,
                Ok(v1::TemporalAggregateOp::Min) => types::TemporalAggregateOp::Min,
                Ok(v1::TemporalAggregateOp::Max) => types::TemporalAggregateOp::Max,
                _ => {
                    return Err(TonicStatus::invalid_argument(
                        "temporal aggregate op is missing or unknown",
                    ))
                }
            };
            types::Command::TemporalAggregateIncr {
                key: command.key,
                metric: command.metric,
                dimensions: command
                    .dimensions
                    .into_iter()
                    .map(|dimension| (dimension.name, dimension.value))
                    .collect(),
                timestamp_ms: command.timestamp_ms,
                bucket_width_ms: command.bucket_width_ms,
                value: command.value,
                op,
                ttl_ms: command.ttl_ms,
            }
        }
        v1::command::Kind::TemporalAggregateQuery(command) => {
            let op = match v1::TemporalAggregateOp::try_from(command.op) {
                Ok(v1::TemporalAggregateOp::Count) => types::TemporalAggregateOp::Count,
                Ok(v1::TemporalAggregateOp::Sum) => types::TemporalAggregateOp::Sum,
                Ok(v1::TemporalAggregateOp::Min) => types::TemporalAggregateOp::Min,
                Ok(v1::TemporalAggregateOp::Max) => types::TemporalAggregateOp::Max,
                _ => {
                    return Err(TonicStatus::invalid_argument(
                        "temporal aggregate op is missing or unknown",
                    ))
                }
            };
            types::Command::TemporalAggregateQuery {
                key: command.key,
                metric: command.metric,
                dimensions: command
                    .dimensions
                    .into_iter()
                    .map(|dimension| (dimension.name, dimension.value))
                    .collect(),
                bucket_width_ms: command.bucket_width_ms,
                start_ms: command.start_ms,
                end_ms: command.end_ms,
                op,
            }
        }
        v1::command::Kind::HashLen(command) => types::Command::HashLen { key: command.key },
        v1::command::Kind::SetCard(command) => types::Command::SetCard { key: command.key },
        v1::command::Kind::ListLen(command) => types::Command::ListLen { key: command.key },
        v1::command::Kind::BucketPeek(command) => types::Command::BucketPeek {
            key: command.key,
            tokens: command.tokens,
            capacity: command.capacity,
            refill_per_sec: command.refill_per_sec,
        },
        v1::command::Kind::ContextGetEntity(command) => types::Command::ContextGetEntity {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            entity_hash: command.entity_hash,
        },
        v1::command::Kind::ContextGetNode(command) => types::Command::ContextGetNode {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
        },
        v1::command::Kind::ContextGetNodes(command) => types::Command::ContextGetNodes {
            tenant_hash: command.tenant_hash,
            node_hashes: command.node_hashes,
        },
        v1::command::Kind::ContextQueryChildren(command) => types::Command::ContextQueryChildren {
            tenant_hash: command.tenant_hash,
            parent_hash: command.parent_hash,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQueryCompressionEvents(command) => types::Command::ContextQueryCompressionEvents {
            tenant_hash: command.tenant_hash,
            node_hashes: command.node_hashes,
            start_time_ms: command.start_time_ms,
            end_time_ms: command.end_time_ms,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQueryEmbeddingDirty(command) => types::Command::ContextQueryEmbeddingDirty {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            start_time_ms: command.start_time_ms,
            end_time_ms: command.end_time_ms,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQueryEntities(command) => types::Command::ContextQueryEntities {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            entity_hashes: command.entity_hashes,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQueryEvents(command) => types::Command::ContextQueryEvents {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            start_time_ms: command.start_time_ms,
            end_time_ms: command.end_time_ms,
            limit: request_opt_usize(command.limit, "limit")?,
            max_scan: request_opt_usize(command.max_scan, "max_scan")?,
            current_valid_only: command.current_valid_only,
            as_of_ms: command.as_of_ms,
            kinds: command.kinds,
            statuses: command.statuses,
            min_confidence: command.min_confidence,
            min_importance: command.min_importance,
        },
        v1::command::Kind::ContextQueryEventsByIds(command) => types::Command::ContextQueryEventsByIds {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            event_id_hashes: command.event_id_hashes,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQueryIndex(command) => types::Command::ContextQueryIndex {
            tenant_hash: command.tenant_hash,
            index_name: command.index_name,
            index_value_hash: command.index_value_hash,
            scope_hash: command.scope_hash,
            start_time_ms: command.start_time_ms,
            end_time_ms: command.end_time_ms,
            limit: request_opt_usize(command.limit, "limit")?,
            time_bucket_ms: command.time_bucket_ms,
        },
        v1::command::Kind::ContextQueryIndexIntersection(command) => types::Command::ContextQueryIndexIntersection {
            tenant_hash: command.tenant_hash,
            predicates: command.predicates.into_iter().map(context_index_lookup_from_proto).collect::<Result<Vec<_>, _>>()?,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQueryNodeContext(command) => types::Command::ContextQueryNodeContext {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            summary_level: command.summary_level,
            as_of_ms: command.as_of_ms,
            cold_start_time_ms: command.cold_start_time_ms,
            cold_end_time_ms: command.cold_end_time_ms,
            compression_limit: request_opt_usize(command.compression_limit, "compression_limit")?,
        },
        v1::command::Kind::ContextQueryNodeEmbeddings(command) => types::Command::ContextQueryNodeEmbeddings {
            tenant_hash: command.tenant_hash,
            node_hashes: command.node_hashes,
        },
        v1::command::Kind::ContextQueryNodeVectorProjections(command) => types::Command::ContextQueryNodeVectorProjections {
            tenant_hash: command.tenant_hash,
            node_hashes: command.node_hashes,
        },
        v1::command::Kind::ContextQueryPackAudit(command) => types::Command::ContextQueryPackAudit {
            tenant_hash: command.tenant_hash,
            session_hash: command.session_hash,
            start_time_ms: command.start_time_ms,
            end_time_ms: command.end_time_ms,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQuerySummaries(command) => types::Command::ContextQuerySummaries {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            level: command.level,
            as_of_ms: command.as_of_ms,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQuerySummaryDirty(command) => types::Command::ContextQuerySummaryDirty {
            tenant_hash: command.tenant_hash,
            node_hash: command.node_hash,
            start_time_ms: command.start_time_ms,
            end_time_ms: command.end_time_ms,
            limit: request_opt_usize(command.limit, "limit")?,
        },
        v1::command::Kind::ContextQuerySummaryVectors(command) => types::Command::ContextQuerySummaryVectors {
            tenant_hash: command.tenant_hash,
            node_hashes: command.node_hashes,
            level: command.level,
            as_of_ms: command.as_of_ms,
        },
        v1::command::Kind::ContextResourceBlobFetch(command) => types::Command::ContextResourceBlobFetch {
            uri: command.uri,
            offset: command.offset,
            length: command.length,
        },
        v1::command::Kind::ContextTraverseTree(command) => types::Command::ContextTraverseTree {
            tenant_hash: command.tenant_hash,
            start_node_hash: command.start_node_hash,
            query_vector: command.query_vector,
            max_depth: command.max_depth,
            top_k_per_depth: request_opt_usize(command.top_k_per_depth, "top_k_per_depth")?,
            max_children_scored_per_parent: request_opt_usize(command.max_children_scored_per_parent, "max_children_scored_per_parent")?,
            max_candidate_nodes: request_opt_usize(command.max_candidate_nodes, "max_candidate_nodes")?,
            leaf_only: command.leaf_only,
        },
        v1::command::Kind::ControlStateCount(command) => types::Command::ControlStateCount {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
        },
        v1::command::Kind::ControlStateDebug(command) => types::Command::ControlStateDebug {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
        },
        v1::command::Kind::ControlStateDetail(command) => types::Command::ControlStateDetail {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            count: request_opt_usize(command.count, "count")?,
        },
        v1::command::Kind::ControlStateFamilyQuery(command) => types::Command::ControlStateFamilyQuery {
            family: control_state_family_from_proto(command.family)?,
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            aggregator: command.aggregator,
        },
        v1::command::Kind::ControlStateManager(command) => types::Command::ControlStateManager {
            key: command.key,
            op_type: command.op_type,
            field_list: command.field_list.into_iter().map(kv_pair_from_proto).collect::<Result<Vec<_>, _>>()?,
            start_offset: command.start_offset,
            end_offset: command.end_offset,
            is_distinct: command.is_distinct,
        },
        v1::command::Kind::ControlStateSelectionQuery(command) => types::Command::ControlStateSelectionQuery {
            key: command.key,
        },
        v1::command::Kind::FeatureQueryFiltered(command) => types::Command::FeatureQueryFiltered {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            count: request_opt_usize(command.count, "count")?,
            filters: command.filters.into_iter().map(feature_filter_from_proto).collect::<Result<Vec<_>, _>>()?,
        },
        v1::command::Kind::HashFieldExists(command) => types::Command::HashFieldExists {
            key: command.key,
            field: command.field,
        },
        v1::command::Kind::SeenCard(command) => types::Command::SeenCard {
            key: command.key,
        },
        v1::command::Kind::SequenceBatchQuery(command) => types::Command::SequenceBatchQuery {
            queries: command.queries.into_iter().map(sequence_query_spec_from_proto).collect::<Result<Vec<_>, _>>()?,
        },
        v1::command::Kind::ZsetCard(command) => types::Command::ZSetCard {
            key: command.key,
        },
        v1::command::Kind::ZsetRange(command) => types::Command::ZSetRange {
            key: command.key,
            start: command.start,
            stop: command.stop,
            rev: command.rev,
        },
        v1::command::Kind::ZsetRangeByScore(command) => types::Command::ZSetRangeByScore {
            key: command.key,
            min: command.min,
            max: command.max,
            min_exclusive: command.min_exclusive,
            max_exclusive: command.max_exclusive,
            rev: command.rev,
        },
        v1::command::Kind::ZsetRank(command) => types::Command::ZSetRank {
            key: command.key,
            member: command.member,
            rev: command.rev,
        },
        v1::command::Kind::ZsetScore(command) => types::Command::ZSetScore {
            key: command.key,
            member: command.member,
        },
        v1::command::Kind::ListRange(command) => types::Command::ListRange {
            key: command.key,
            start: command.start,
            stop: command.stop,
        },
        v1::command::Kind::SetIsMember(command) => types::Command::SetIsMember {
            key: command.key,
            member: command.member,
        },
        v1::command::Kind::ControlStateManagerWrite(command) => types::Command::ControlStateManagerWrite {
            key: command.key,
            op_type: command.op_type,
            field_list: command.field_list,
            is_distinct: command.is_distinct,
        },
        v1::command::Kind::ControlStateChangeCountWrite(command) => {
            types::Command::ControlStateChangeCountWrite {
                key: command.key,
                timestamp_ms: command.timestamp_ms,
                value: command.value,
                precision_ms: command.precision_ms,
                ttl_ms: command.ttl_ms,
                uuid: command.uuid,
            }
        }
        v1::command::Kind::ControlStateExtremumWrite(command) => {
            types::Command::ControlStateExtremumWrite {
                key: command.key,
                timestamp_ms: command.timestamp_ms,
                value: command.value,
                mode: if command.keep_max {
                    types::ControlStateExtremum::Max
                } else {
                    types::ControlStateExtremum::Min
                },
                precision_ms: command.precision_ms,
                ttl_ms: command.ttl_ms,
                uuid: command.uuid,
            }
        }
        v1::command::Kind::ControlStateChangeAdd(command) => {
            types::Command::ControlStateChangeAdd {
                key: command.key,
                timestamp_ms: command.timestamp_ms,
                value: command.value,
                precision_ms: command.precision_ms,
                ttl_ms: command.ttl_ms,
                uuid: command.uuid,
                values: command.values,
                dont_upgrade: command.dont_upgrade,
            }
        }
        v1::command::Kind::ControlStateSet(command) => types::Command::ControlStateSet {
            family: control_state_family_from_proto(command.family)?,
            key: command.key,
            timestamp_ms: command.timestamp_ms,
            amount: command.amount,
        },
        v1::command::Kind::ControlStateSetAndGet(command) => {
            types::Command::ControlStateSetAndGet {
                family: control_state_family_from_proto(command.family)?,
                key: command.key,
                timestamp_ms: command.timestamp_ms,
                amount: command.amount,
                start_ms: command.start_ms,
                end_ms: command.end_ms,
                aggregator: command.aggregator,
            }
        }
        v1::command::Kind::ControlStateSetAndGetWithOptions(command) => {
            types::Command::ControlStateSetAndGetWithOptions {
                family: control_state_family_from_proto(command.family)?,
                key: command.key,
                timestamp_ms: command.timestamp_ms,
                amount: command.amount,
                start_ms: command.start_ms,
                end_ms: command.end_ms,
                aggregator: command.aggregator,
                precision_ms: command.precision_ms,
                ttl_ms: command.ttl_ms,
                uuid: command.uuid,
            }
        }
        v1::command::Kind::ControlStateSelectionSet(command) => {
            types::Command::ControlStateSelectionSet {
                key: command.key,
                value: command.value,
                occur_time_ms: command.occur_time_ms,
                ttl_ms: command.ttl_ms,
                selection_type: control_state_selection_type_from_proto(command.selection_type)?,
            }
        }
        v1::command::Kind::BucketTake(command) => types::Command::BucketTake {
            key: command.key,
            tokens: command.tokens,
            capacity: command.capacity,
            refill_per_sec: command.refill_per_sec,
        },
        v1::command::Kind::CommonDelete(command) => {
            types::Command::CommonDelete { key: command.key }
        }
        v1::command::Kind::CommonPersist(command) => {
            types::Command::CommonPersist { key: command.key }
        }
        v1::command::Kind::FeatureAggQuery(command) => types::Command::FeatureAggQuery {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            aggregator: command.aggregator,
            count: command.count.map(|value| platform_usize(value, "count")).transpose()?,
        },
        v1::command::Kind::FeatureProtoAggQuery(command) => types::Command::FeatureProtoAggQuery {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            aggregator: command.aggregator,
            count: command.count.map(|value| platform_usize(value, "count")).transpose()?,
        },
        v1::command::Kind::FeatureReduceQuery(command) => feature_reduce_from_proto(command)?,
        v1::command::Kind::FeatureDelete(command) => {
            types::Command::FeatureDelete { key: command.key }
        }
        v1::command::Kind::FeatureReplace(command) => types::Command::FeatureReplace {
            key: command.key,
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            points: command
                .points
                .into_iter()
                .map(sdk_feature_point_to_types)
                .collect(),
        },
        v1::command::Kind::FeatureAppendWithPolicy(command) => {
            types::Command::FeatureAppendWithPolicy {
                key: command.key,
                points: command
                    .points
                    .into_iter()
                    .map(sdk_feature_point_to_types)
                    .collect(),
                policy: feature_write_policy_from_proto(command.policy)?,
                retry_token: command.retry_token,
            }
        }
        v1::command::Kind::WindowReduceRemove(command) => {
            let (key, spec) = window_reduce_remove_from_proto(command)?;
            types::Command::WindowReduceRemove { key, spec }
        }
        v1::command::Kind::WindowReduceRollup(command) => {
            let (key, spec) = window_reduce_rollup_from_proto(command)?;
            types::Command::WindowReduceRollup { key, spec }
        }
        v1::command::Kind::WindowReduceRank(command) => {
            let (key, spec) = window_reduce_rank_from_proto(command)?;
            types::Command::WindowReduceRank { key, spec }
        }
        v1::command::Kind::WindowReduceFanInRank(command) => {
            let (keys, spec) = window_reduce_fan_in_rank_from_proto(command)?;
            types::Command::WindowReduceFanInRank { keys, spec }
        }
        v1::command::Kind::WindowReduceRankBatch(command) => {
            types::Command::WindowReduceRankBatch { queries: window_reduce_rank_batch_from_proto(command)? }
        }
        v1::command::Kind::SeenCheck(command) => types::Command::SeenCheck {
            key: command.key,
            member: command.member,
            window_ms: command.window_ms,
        },
        v1::command::Kind::StringSetConditional(command) => {
            types::Command::StringSetConditional {
                key: command.key,
                value: command.value,
                // Straight across: `None` means discard the deadline, `Some(0)` means arm zero.
                ttl_ms: command.ttl_ms,
                condition: string_set_condition_from_proto(command.condition)?,
                return_old: command.return_old,
                // Absent decodes to false, which is what every record written before this field
                // existed was recorded with. Reading absent as "leave the deadline alone" would
                // change those records' meaning on replay.
                keep_ttl: command.keep_ttl,
            }
        }
        v1::command::Kind::StringSetConditionalBatch(command) => {
            types::Command::StringSetConditionalBatch {
                items: command
                    .items
                    .into_iter()
                    .map(|item| -> Result<_, TonicStatus> {
                        Ok(types::StringSetConditionalBatchItem {
                            key: item.key,
                            value: item.value,
                            ttl_ms: item.ttl_ms,
                            condition: string_set_condition_from_proto(item.condition)?,
                            return_old: item.return_old,
                            keep_ttl: item.keep_ttl,
                        })
                    })
                    .collect::<Result<Vec<_>, TonicStatus>>()?,
            }
        }
        v1::command::Kind::StringIncrBy(command) => types::Command::StringIncrBy {
            key: command.key,
            increment: command.increment,
        },
        v1::command::Kind::StringAppend(command) => types::Command::StringAppend {
            key: command.key,
            value: command.value,
        },
        v1::command::Kind::ContextResourceBlobBegin(command) => {
            types::Command::ContextResourceBlobBegin {
                tenant_hash: command.tenant_hash,
            }
        }
        v1::command::Kind::ContextResourceBlobAppend(command) => {
            types::Command::ContextResourceBlobAppend {
                tenant_hash: command.tenant_hash,
                upload_token: command.upload_token,
                payload: command.payload,
            }
        }
        v1::command::Kind::ContextResourceBlobCommit(command) => {
            types::Command::ContextResourceBlobCommit {
                tenant_hash: command.tenant_hash,
                upload_token: command.upload_token,
            }
        }
        v1::command::Kind::ContextResourceBlobPut(command) => {
            types::Command::ContextResourceBlobPut {
                tenant_hash: command.tenant_hash,
                payload: command.payload,
            }
        }
        v1::command::Kind::ContextResourceBlobSweep(command) => {
            types::Command::ContextResourceBlobSweep {
                tenant_hash: command.tenant_hash,
                referenced_content_hashes: command.referenced_content_hashes,
                min_age_ms: command.min_age_ms,
            }
        }
        v1::command::Kind::ContextMarkEmbeddingDirty(command) => {
            types::Command::ContextMarkEmbeddingDirty {
                tenant_hash: command.tenant_hash,
                node_hash: command.node_hash,
                event_time_ms: command.event_time_ms,
                reason: command.reason,
                propagate_depth: command.propagate_depth,
                clear: command.clear,
            }
        }
        v1::command::Kind::ContextMarkSummaryDirty(command) => {
            types::Command::ContextMarkSummaryDirty {
                tenant_hash: command.tenant_hash,
                node_hash: command.node_hash,
                event_time_ms: command.event_time_ms,
                reason: command.reason,
                propagate_depth: command.propagate_depth,
            }
        }
        v1::command::Kind::ContextCompressEvents(command) => {
            types::Command::ContextCompressEvents {
                tenant_hash: command.tenant_hash,
                node_hash: command.node_hash,
                source_start_ms: command.source_start_ms,
                source_end_ms: command.source_end_ms,
                compressed_time_ms: command.compressed_time_ms,
                // Absent stays absent: "no cap" must not arrive as a cap of zero.
                max_source_events: command.max_source_events.map(|count| count as usize),
                min_confidence: command.min_confidence,
                min_importance: command.min_importance,
            }
        }
        v1::command::Kind::ContextUpsertChildRef(command) => {
            // A nested message is always optional on the wire, so an absent one is REFUSED by
            // name. The write has no meaning without the record it is upserting, and defaulting
            // it would file a child ref of all zeros.
            let child_ref = command
                .child_ref
                .ok_or_else(|| TonicStatus::invalid_argument("context child ref missing"))?;
            types::Command::ContextUpsertChildRef {
                tenant_hash: command.tenant_hash,
                child_ref: types::ContextChildRef {
                    parent_hash: child_ref.parent_hash,
                    child_hash: child_ref.child_hash,
                    updated_at_ms: child_ref.updated_at_ms,
                },
            }
        }
        v1::command::Kind::ContextUpsertNode(command) => {
            // Refused rather than defaulted: an upsert with no node would file a record of all
            // zeros, and a fabricated zero on disk cannot be told from a real one.
            let node = command
                .node
                .ok_or_else(|| TonicStatus::invalid_argument("context node record missing"))?;
            types::Command::ContextUpsertNode {
                tenant_hash: command.tenant_hash,
                node: Box::new(context_node_record_from_proto(node)),
            }
        }
        v1::command::Kind::ContextSetNodeEmbedding(command) => {
            types::Command::ContextSetNodeEmbedding {
                tenant_hash: command.tenant_hash,
                node_hash: command.node_hash,
                model_hash: command.model_hash,
                vector: command.vector,
                updated_at_ms: command.updated_at_ms,
            }
        }
        v1::command::Kind::ContextWriteEvent(command) => {
            // Refused rather than defaulted: a write with no event would file a record of all
            // zeros, and a fabricated zero on disk cannot be told from a real one.
            let event = command
                .event
                .ok_or_else(|| TonicStatus::invalid_argument("context event record missing"))?;
            types::Command::ContextWriteEvent {
                tenant_hash: command.tenant_hash,
                node_hash: command.node_hash,
                event: Box::new(context_event_record_from_proto(event)),
                first_write_only: command.first_write_only,
                cold_storage: command.cold_storage,
            }
        }
        v1::command::Kind::ContextUpsertEntity(command) => {
            // Refused rather than defaulted: an upsert with no entity would file a record of all
            // zeros, and a fabricated zero on disk cannot be told from a real one.
            let entity = command
                .entity
                .ok_or_else(|| TonicStatus::invalid_argument("context entity record missing"))?;
            types::Command::ContextUpsertEntity {
                tenant_hash: command.tenant_hash,
                entity: context_entity_record_from_proto(entity),
            }
        }
        v1::command::Kind::ContextUpsertSummary(command) => {
            let summary = command
                .summary
                .ok_or_else(|| TonicStatus::invalid_argument("context summary record missing"))?;
            types::Command::ContextUpsertSummary {
                tenant_hash: command.tenant_hash,
                summary: context_summary_record_from_proto(summary),
            }
        }
        v1::command::Kind::ContextWriteCompressionEvent(command) => {
            let event = command.event.ok_or_else(|| {
                TonicStatus::invalid_argument("context compression event record missing")
            })?;
            types::Command::ContextWriteCompressionEvent {
                tenant_hash: command.tenant_hash,
                event: context_compression_event_record_from_proto(event),
            }
        }
        v1::command::Kind::ContextWritePackAudit(command) => {
            let audit = command
                .audit
                .ok_or_else(|| TonicStatus::invalid_argument("context pack audit record missing"))?;
            types::Command::ContextWritePackAudit {
                tenant_hash: command.tenant_hash,
                audit: context_pack_audit_record_from_proto(audit),
            }
        }
        v1::command::Kind::ContextWriteExtractedEvent(command) => {
            let event = command
                .event
                .ok_or_else(|| TonicStatus::invalid_argument("context event record missing"))?;
            // DEFAULTED, not refused, and the difference is read off the Rust declaration rather
            // than decided here: `indexes` is `#[serde(default)]` over a type with a `Default`, so
            // the JSON reader this replaces already takes an absent block as the empty default.
            // `event` above has no default and no absence the JSON form accepts.
            let indexes = match command.indexes {
                Some(indexes) => context_extracted_event_indexes_from_proto(indexes)?,
                None => types::ContextExtractedEventIndexes::default(),
            };
            types::Command::ContextWriteExtractedEvent {
                tenant_hash: command.tenant_hash,
                node_hash: command.node_hash,
                event: Box::new(context_event_record_from_proto(event)),
                indexes,
                first_write_only: command.first_write_only,
                cold_storage: command.cold_storage,
            }
        }
        v1::command::Kind::ContextWriteIndexRef(command) => {
            let index_ref = command
                .index_ref
                .ok_or_else(|| TonicStatus::invalid_argument("context index ref missing"))?;
            types::Command::ContextWriteIndexRef {
                tenant_hash: command.tenant_hash,
                index_name: command.index_name,
                index_value_hash: command.index_value_hash,
                scope_hash: command.scope_hash,
                event_time_ms: command.event_time_ms,
                index_ref: types::ContextIndexRef {
                    primary_node_hash: index_ref.primary_node_hash,
                    primary_event_time_ms: index_ref.primary_event_time_ms,
                    event_id_hash: index_ref.event_id_hash,
                },
                time_bucket_ms: command.time_bucket_ms,
            }
        }
    })
}

/// THE DURABLE ENTITY, RUST TO WIRE. ALL ELEVEN FIELDS.
pub(crate) fn context_entity_record_to_proto(
    entity: &types::ContextEntity,
) -> v1::ContextEntityRecord {
    v1::ContextEntityRecord {
        entity_hash: entity.entity_hash,
        node_hash: entity.node_hash,
        entity_type: entity.entity_type,
        name: entity.name.clone(),
        value: entity.value.clone(),
        updated_at_ms: entity.updated_at_ms,
        valid_from_ms: entity.valid_from_ms,
        confidence: entity.confidence,
        source_event_hashes: entity.source_event_hashes.clone(),
        vector: entity.vector.clone(),
        embedding_model_hash: entity.embedding_model_hash,
    }
}

/// THE DURABLE ENTITY, WIRE TO RUST. ALL ELEVEN FIELDS.
pub(crate) fn context_entity_record_from_proto(
    entity: v1::ContextEntityRecord,
) -> types::ContextEntity {
    types::ContextEntity {
        entity_hash: entity.entity_hash,
        node_hash: entity.node_hash,
        entity_type: entity.entity_type,
        name: entity.name,
        value: entity.value,
        updated_at_ms: entity.updated_at_ms,
        valid_from_ms: entity.valid_from_ms,
        confidence: entity.confidence,
        source_event_hashes: entity.source_event_hashes,
        vector: entity.vector,
        embedding_model_hash: entity.embedding_model_hash,
    }
}

/// THE DURABLE SUMMARY, RUST TO WIRE. ALL SIX FIELDS, GUARD INCLUDED.
///
/// `embedding_model_hash` travels with the vector it describes and is its OWN field, not shared
/// with the node's two or with `ContextSetNodeEmbedding.model_hash`. Zeroing it would disarm the
/// check that stops this summary being scored under a replaced encoder.
pub(crate) fn context_summary_record_to_proto(
    summary: &types::ContextSummary,
) -> v1::ContextSummaryRecord {
    v1::ContextSummaryRecord {
        node_hash: summary.node_hash,
        level: summary.level,
        text: summary.text.clone(),
        valid_from_ms: summary.valid_from_ms,
        vector: summary.vector.clone(),
        embedding_model_hash: summary.embedding_model_hash,
    }
}

/// THE DURABLE SUMMARY, WIRE TO RUST. ALL SIX FIELDS, GUARD INCLUDED.
pub(crate) fn context_summary_record_from_proto(
    summary: v1::ContextSummaryRecord,
) -> types::ContextSummary {
    types::ContextSummary {
        node_hash: summary.node_hash,
        level: summary.level,
        text: summary.text,
        valid_from_ms: summary.valid_from_ms,
        vector: summary.vector,
        embedding_model_hash: summary.embedding_model_hash,
    }
}

/// The durable compression event, Rust to wire.
pub(crate) fn context_compression_event_record_to_proto(
    event: &types::ContextCompressionEvent,
) -> v1::ContextCompressionEventRecord {
    v1::ContextCompressionEventRecord {
        compression_id_hash: event.compression_id_hash,
        node_hash: event.node_hash,
        source_start_ms: event.source_start_ms,
        source_end_ms: event.source_end_ms,
        compressed_time_ms: event.compressed_time_ms,
        summary: event.summary.clone(),
    }
}

/// The durable compression event, wire to Rust.
pub(crate) fn context_compression_event_record_from_proto(
    event: v1::ContextCompressionEventRecord,
) -> types::ContextCompressionEvent {
    types::ContextCompressionEvent {
        compression_id_hash: event.compression_id_hash,
        node_hash: event.node_hash,
        source_start_ms: event.source_start_ms,
        source_end_ms: event.source_end_ms,
        compressed_time_ms: event.compressed_time_ms,
        summary: event.summary,
    }
}

/// One audit ref, Rust to wire.
fn context_audit_ref_to_proto(audit_ref: &types::ContextAuditRef) -> v1::ContextAuditRefRecord {
    v1::ContextAuditRefRecord {
        node_hash: audit_ref.node_hash,
        event_time_ms: audit_ref.event_time_ms,
        reason: audit_ref.reason.clone(),
    }
}

/// One audit ref, wire to Rust.
fn context_audit_ref_from_proto(audit_ref: v1::ContextAuditRefRecord) -> types::ContextAuditRef {
    types::ContextAuditRef {
        node_hash: audit_ref.node_hash,
        event_time_ms: audit_ref.event_time_ms,
        reason: audit_ref.reason,
    }
}

/// THE DURABLE PACK AUDIT, RUST TO WIRE. ALL EIGHT FIELDS.
///
/// The two ref lists stay separate all the way through. Selected and blocked are the two halves of
/// the verdict, and a crossing would reverse every decision the audit records while every field
/// still round-tripped.
pub(crate) fn context_pack_audit_record_to_proto(
    audit: &types::ContextPackAudit,
) -> v1::ContextPackAuditRecord {
    v1::ContextPackAuditRecord {
        query_id: audit.query_id.clone(),
        session_hash: audit.session_hash,
        request_time_ms: audit.request_time_ms,
        query_hash: audit.query_hash,
        max_prompt_tokens: audit.max_prompt_tokens,
        selected_tokens: audit.selected_tokens,
        selected_refs: audit
            .selected_refs
            .iter()
            .map(context_audit_ref_to_proto)
            .collect(),
        blocked_refs: audit
            .blocked_refs
            .iter()
            .map(context_audit_ref_to_proto)
            .collect(),
    }
}

/// THE DURABLE PACK AUDIT, WIRE TO RUST. ALL EIGHT FIELDS.
pub(crate) fn context_pack_audit_record_from_proto(
    audit: v1::ContextPackAuditRecord,
) -> types::ContextPackAudit {
    types::ContextPackAudit {
        query_id: audit.query_id,
        session_hash: audit.session_hash,
        request_time_ms: audit.request_time_ms,
        query_hash: audit.query_hash,
        max_prompt_tokens: audit.max_prompt_tokens,
        selected_tokens: audit.selected_tokens,
        selected_refs: audit
            .selected_refs
            .into_iter()
            .map(context_audit_ref_from_proto)
            .collect(),
        blocked_refs: audit
            .blocked_refs
            .into_iter()
            .map(context_audit_ref_from_proto)
            .collect(),
    }
}

/// THE DURABLE EVENT, RUST TO WIRE. ALL SIXTEEN FIELDS.
///
/// There is no client projection of `ContextEvent` to be tempted by, but the rule is the one
/// `context_node_record_to_proto` below follows: a durable record gets its own message. Seven of
/// the sixteen are `skip_serializing` in the JSON form and are carried anyway, because the WAL's
/// contract is to reproduce the COMMAND rather than the JSON form's write policy.
///
/// `vector` passes through unchanged -- no quantisation.
#[allow(deprecated)]
pub(crate) fn context_event_record_to_proto(
    event: &types::ContextEvent,
) -> v1::ContextEventRecord {
    v1::ContextEventRecord {
        event_id_hash: event.event_id_hash,
        event_time_ms: event.event_time_ms,
        ingestion_time_ms: event.ingestion_time_ms,
        kind: event.kind,
        event_type: event.event_type,
        actor_hash: event.actor_hash,
        status: event.status,
        valid_until_ms: event.valid_until_ms,
        confidence: event.confidence,
        importance: event.importance,
        text: event.text.clone(),
        source_ref: event.source_ref.clone(),
        related_node_hashes: event.related_node_hashes.clone(),
        compact_attrs: event.compact_attrs.clone(),
        vector: event.vector.clone(),
        embedding_model_hash: event.embedding_model_hash,
    }
}

/// THE DURABLE EVENT, WIRE TO RUST. ALL SIXTEEN FIELDS.
#[allow(deprecated)]
pub(crate) fn context_event_record_from_proto(
    event: v1::ContextEventRecord,
) -> types::ContextEvent {
    types::ContextEvent {
        event_id_hash: event.event_id_hash,
        event_time_ms: event.event_time_ms,
        ingestion_time_ms: event.ingestion_time_ms,
        kind: event.kind,
        event_type: event.event_type,
        actor_hash: event.actor_hash,
        status: event.status,
        valid_until_ms: event.valid_until_ms,
        confidence: event.confidence,
        importance: event.importance,
        text: event.text,
        source_ref: event.source_ref,
        related_node_hashes: event.related_node_hashes,
        compact_attrs: event.compact_attrs,
        vector: event.vector,
        embedding_model_hash: event.embedding_model_hash,
    }
}

/// One of the five internal secondary indexes, Rust to wire.
fn internal_context_index_to_proto(
    index: types::InternalContextIndex,
) -> v1::InternalContextIndex {
    match index {
        types::InternalContextIndex::EventKind => v1::InternalContextIndex::EventKind,
        types::InternalContextIndex::Entity => v1::InternalContextIndex::Entity,
        types::InternalContextIndex::Status => v1::InternalContextIndex::Status,
        types::InternalContextIndex::Source => v1::InternalContextIndex::Source,
        types::InternalContextIndex::EventTimeBucket => {
            v1::InternalContextIndex::EventTimeBucket
        }
    }
}

/// One of the five, wire to Rust, with every other number REFUSED.
///
/// A repeated proto enum is open and arrives as `i32`. Mapping an unknown number onto the first
/// variant would switch off whichever index happens to sort first rather than the one asked for,
/// and UNSPECIFIED -- which exists only because proto3 requires a zero value -- is not one of the
/// five at all.
fn internal_context_index_from_proto(
    index: i32,
) -> Result<types::InternalContextIndex, TonicStatus> {
    match v1::InternalContextIndex::try_from(index) {
        Ok(v1::InternalContextIndex::EventKind) => Ok(types::InternalContextIndex::EventKind),
        Ok(v1::InternalContextIndex::Entity) => Ok(types::InternalContextIndex::Entity),
        Ok(v1::InternalContextIndex::Status) => Ok(types::InternalContextIndex::Status),
        Ok(v1::InternalContextIndex::Source) => Ok(types::InternalContextIndex::Source),
        Ok(v1::InternalContextIndex::EventTimeBucket) => {
            Ok(types::InternalContextIndex::EventTimeBucket)
        }
        Ok(v1::InternalContextIndex::Unspecified) | Err(_) => Err(
            TonicStatus::invalid_argument(format!("unknown internal context index {index}")),
        ),
    }
}

/// The extracted-event index block, Rust to wire.
pub(crate) fn context_extracted_event_indexes_to_proto(
    indexes: &types::ContextExtractedEventIndexes,
) -> v1::ContextExtractedEventIndexesRecord {
    v1::ContextExtractedEventIndexesRecord {
        scope_hash: indexes.scope_hash,
        entity_hashes: indexes.entity_hashes.clone(),
        status_hash: indexes.status_hash,
        source_hash: indexes.source_hash,
        event_time_bucket_ms: indexes.event_time_bucket_ms,
        disabled_indexes: indexes
            .disabled_indexes
            .iter()
            .map(|index| internal_context_index_to_proto(*index) as i32)
            .collect(),
    }
}

/// The extracted-event index block, wire to Rust.
pub(crate) fn context_extracted_event_indexes_from_proto(
    indexes: v1::ContextExtractedEventIndexesRecord,
) -> Result<types::ContextExtractedEventIndexes, TonicStatus> {
    let mut disabled_indexes = Vec::with_capacity(indexes.disabled_indexes.len());
    for index in indexes.disabled_indexes {
        disabled_indexes.push(internal_context_index_from_proto(index)?);
    }
    Ok(types::ContextExtractedEventIndexes {
        scope_hash: indexes.scope_hash,
        entity_hashes: indexes.entity_hashes,
        status_hash: indexes.status_hash,
        source_hash: indexes.source_hash,
        event_time_bucket_ms: indexes.event_time_bucket_ms,
        disabled_indexes,
    })
}

/// THE DURABLE NODE, RUST TO WIRE. ALL FIFTEEN FIELDS.
///
/// NOT `sdk_context_node_to_types`, which converts the four-field CLIENT projection and
/// fabricates the rest. This one is field for field, including the three the JSON form no longer
/// writes -- `status`, `l1_ref`, `raw_metadata_ref` are `skip_serializing` but still read for
/// legacy inputs, and the WAL's contract is to reproduce the COMMAND rather than to re-apply the
/// JSON form's write policy.
///
/// Both vectors keep their own model hash. A vector read under the wrong encoder yields no error,
/// only a cosine across two vector spaces, so the hash is the check and dropping it disarms it.
pub(crate) fn context_node_record_to_proto(node: &types::ContextNode) -> v1::ContextNodeRecord {
    v1::ContextNodeRecord {
        node_hash: node.node_hash,
        parent_hash: node.parent_hash,
        kind: node.kind,
        canonical_name: node.canonical_name.clone(),
        l0: node.l0.clone(),
        status: node.status,
        last_event_time_ms: node.last_event_time_ms,
        l1_ref: node.l1_ref.clone(),
        raw_metadata_ref: node.raw_metadata_ref.clone(),
        vector: node.vector.clone(),
        embedding_model_hash: node.embedding_model_hash,
        embedding_updated_at_ms: node.embedding_updated_at_ms,
        summary_vector: node.summary_vector.clone(),
        summary_vector_valid_from_ms: node.summary_vector_valid_from_ms,
        summary_vector_model_hash: node.summary_vector_model_hash,
    }
}

pub(crate) fn context_node_record_from_proto(node: v1::ContextNodeRecord) -> types::ContextNode {
    types::ContextNode {
        node_hash: node.node_hash,
        parent_hash: node.parent_hash,
        kind: node.kind,
        canonical_name: node.canonical_name,
        l0: node.l0,
        status: node.status,
        last_event_time_ms: node.last_event_time_ms,
        l1_ref: node.l1_ref,
        raw_metadata_ref: node.raw_metadata_ref,
        vector: node.vector,
        embedding_model_hash: node.embedding_model_hash,
        embedding_updated_at_ms: node.embedding_updated_at_ms,
        summary_vector: node.summary_vector,
        summary_vector_valid_from_ms: node.summary_vector_valid_from_ms,
        summary_vector_model_hash: node.summary_vector_model_hash,
    }
}

pub(crate) fn string_set_condition_to_proto(
    condition: types::StringSetCondition,
) -> v1::StringSetCondition {
    match condition {
        types::StringSetCondition::Always => v1::StringSetCondition::Always,
        types::StringSetCondition::IfExists => v1::StringSetCondition::IfExists,
        types::StringSetCondition::IfNotExists => v1::StringSetCondition::IfNotExists,
    }
}

/// REFUSED, NOT DEFAULTED. Guessing `Always` would turn a create-only write into one that
/// overwrites a value somebody else put there.
pub(crate) fn string_set_condition_from_proto(
    condition: i32,
) -> Result<types::StringSetCondition, TonicStatus> {
    match v1::StringSetCondition::try_from(condition) {
        Ok(v1::StringSetCondition::Always) => Ok(types::StringSetCondition::Always),
        Ok(v1::StringSetCondition::IfExists) => Ok(types::StringSetCondition::IfExists),
        Ok(v1::StringSetCondition::IfNotExists) => Ok(types::StringSetCondition::IfNotExists),
        Ok(v1::StringSetCondition::Unspecified) | Err(_) => {
            Err(TonicStatus::invalid_argument(format!(
                "string-set condition {condition} is not one this build can apply"
            )))
        }
    }
}

pub(crate) fn feature_write_policy_to_proto(
    policy: types::FeatureWritePolicy,
) -> v1::FeatureWritePolicy {
    match policy {
        types::FeatureWritePolicy::Upsert => v1::FeatureWritePolicy::Upsert,
        types::FeatureWritePolicy::InsertIfAbsent => v1::FeatureWritePolicy::InsertIfAbsent,
        types::FeatureWritePolicy::ReplaceExisting => v1::FeatureWritePolicy::ReplaceExisting,
        types::FeatureWritePolicy::Block => v1::FeatureWritePolicy::Block,
        types::FeatureWritePolicy::MergeReduce => v1::FeatureWritePolicy::MergeReduce,
    }
}

/// REFUSED, NOT DEFAULTED. `Block` and `Upsert` are opposite answers to the same question, so a
/// default would silently pick one of them for a record written by a build that knew better.
pub(crate) fn feature_write_policy_from_proto(
    policy: i32,
) -> Result<types::FeatureWritePolicy, TonicStatus> {
    match v1::FeatureWritePolicy::try_from(policy) {
        Ok(v1::FeatureWritePolicy::Upsert) => Ok(types::FeatureWritePolicy::Upsert),
        Ok(v1::FeatureWritePolicy::InsertIfAbsent) => {
            Ok(types::FeatureWritePolicy::InsertIfAbsent)
        }
        Ok(v1::FeatureWritePolicy::ReplaceExisting) => {
            Ok(types::FeatureWritePolicy::ReplaceExisting)
        }
        Ok(v1::FeatureWritePolicy::Block) => Ok(types::FeatureWritePolicy::Block),
        Ok(v1::FeatureWritePolicy::MergeReduce) => Ok(types::FeatureWritePolicy::MergeReduce),
        Ok(v1::FeatureWritePolicy::Unspecified) | Err(_) => {
            Err(TonicStatus::invalid_argument(format!(
                "feature write policy {policy} is not one this build can apply"
            )))
        }
    }
}

pub(crate) fn window_reduce_rollup_score_to_proto(score: &types::WindowReduceScore) -> v1::WindowReduceRollupScore {
    use v1::window_reduce_rollup_score::Kind;
    let kind = match score {
        types::WindowReduceScore::Lane { lane } => Kind::Lane(lane.clone()),
        types::WindowReduceScore::Ratio { numerator, denominator } => Kind::Ratio(v1::WindowReduceRollupRatio {
            numerator: numerator.clone(),
            denominator: denominator.clone(),
        }),
        types::WindowReduceScore::Wilson { successes, trials, z } => Kind::Wilson(v1::WindowReduceRollupWilson {
            successes: successes.clone(),
            trials: trials.clone(),
            z: *z,
        }),
        types::WindowReduceScore::Member => Kind::Member(true),
        types::WindowReduceScore::Time => Kind::Time(true),
        types::WindowReduceScore::Weighted { lanes, weights } => Kind::Weighted(v1::WindowReduceRollupWeighted {
            lanes: lanes.clone(),
            weights: weights.clone(),
        }),
        // A decay reads a member's samples and a rollup cap scores one folded cell, so the rollup has no
        // such kind. Sending none is refused by `window_reduce_rollup_score_from_proto`, never defaulted.
        // A recent read answers stored cells, which no cap scores: the same refusal.
        types::WindowReduceScore::Decay { .. } | types::WindowReduceScore::Recent => return v1::WindowReduceRollupScore { kind: None },
    };
    v1::WindowReduceRollupScore { kind: Some(kind) }
}

/// REFUSED, NOT DEFAULTED: a score with no kind, or a flag kind that is not `true`, is not a
/// score this build can apply.
pub(crate) fn window_reduce_rollup_score_from_proto(
    score: Option<v1::WindowReduceRollupScore>,
) -> Result<types::WindowReduceScore, TonicStatus> {
    use v1::window_reduce_rollup_score::Kind;
    match score.and_then(|score| score.kind) {
        Some(Kind::Lane(lane)) => Ok(types::WindowReduceScore::Lane { lane }),
        Some(Kind::Ratio(r)) => Ok(types::WindowReduceScore::Ratio { numerator: r.numerator, denominator: r.denominator }),
        Some(Kind::Wilson(w)) => Ok(types::WindowReduceScore::Wilson { successes: w.successes, trials: w.trials, z: w.z }),
        Some(Kind::Member(true)) => Ok(types::WindowReduceScore::Member),
        Some(Kind::Time(true)) => Ok(types::WindowReduceScore::Time),
        Some(Kind::Weighted(w)) => Ok(types::WindowReduceScore::Weighted { lanes: w.lanes, weights: w.weights }),
        // Decay and Recent exist only for ranked reads; a rollup cap never applies them.
        Some(Kind::Member(false)) | Some(Kind::Time(false)) | Some(Kind::Decay(_)) | Some(Kind::Recent(_)) | None => {
            Err(TonicStatus::invalid_argument("a cell rollup score names no kind this build can apply"))
        }
    }
}

pub(crate) fn window_reduce_rollup_to_proto(key: &str, spec: &types::WindowReduceRollupSpec) -> v1::WindowReduceRollup {
    v1::WindowReduceRollup {
        key: key.to_string(),
        older_than_ms: spec.older_than_ms,
        bucket_ms: spec.bucket_ms,
        cap: spec.cap.as_ref().map(|cap| v1::WindowReduceRollupCap {
            group_by: cap.group_by.clone(),
            score: Some(window_reduce_rollup_score_to_proto(&cap.score)),
            keep: cap.keep as u64,
            protect_newest_ppm: cap.protect_newest_ppm,
            trigger_over: cap.trigger_over as u64,
        }),
        anchor: match spec.anchor {
            types::WindowReduceRollupAnchor::Request => v1::WindowReduceRollupAnchor::Request,
            types::WindowReduceRollupAnchor::NewestMinusAge => v1::WindowReduceRollupAnchor::NewestMinusAge,
        } as i32,
        coarser_tiers: spec
            .coarser_tiers
            .iter()
            .map(|tier| v1::WindowReduceRollupTier { older_than_ms: tier.older_than_ms, bucket_ms: tier.bucket_ms })
            .collect(),
        truncate: spec.truncate.map(|truncate| v1::WindowReduceRollupTruncate {
            keep_last: truncate.keep_last as u64,
            trigger: truncate.trigger.map(|trigger| trigger as u64),
        }),
    }
}

fn platform_usize(value: u64, what: &str) -> Result<usize, TonicStatus> {
    usize::try_from(value).map_err(|_| TonicStatus::invalid_argument(format!("cell rollup {what} does not fit this platform")))
}

/// REFUSED, NOT DEFAULTED: an anchor this build does not know is not the request's anchor.
pub(crate) fn window_reduce_rollup_from_proto(command: v1::WindowReduceRollup) -> Result<(String, types::WindowReduceRollupSpec), TonicStatus> {
    let anchor = match v1::WindowReduceRollupAnchor::try_from(command.anchor) {
        Ok(v1::WindowReduceRollupAnchor::Request) => types::WindowReduceRollupAnchor::Request,
        Ok(v1::WindowReduceRollupAnchor::NewestMinusAge) => types::WindowReduceRollupAnchor::NewestMinusAge,
        Err(_) => {
            return Err(TonicStatus::invalid_argument(format!(
                "cell rollup anchor {} is not one this build can apply",
                command.anchor
            )))
        }
    };
    let cap = match command.cap {
        None => None,
        Some(cap) => Some(types::WindowReduceCapSpec {
            group_by: cap.group_by,
            score: window_reduce_rollup_score_from_proto(cap.score)?,
            keep: platform_usize(cap.keep, "keep")?,
            protect_newest_ppm: cap.protect_newest_ppm,
            trigger_over: platform_usize(cap.trigger_over, "trigger_over")?,
        }),
    };
    let truncate = match command.truncate {
        None => None,
        Some(truncate) => Some(types::WindowReduceTruncateSpec {
            keep_last: platform_usize(truncate.keep_last, "keep_last")?,
            trigger: truncate.trigger.map(|trigger| platform_usize(trigger, "trigger")).transpose()?,
        }),
    };
    Ok((
        command.key,
        types::WindowReduceRollupSpec {
            older_than_ms: command.older_than_ms,
            bucket_ms: command.bucket_ms,
            cap,
            anchor,
            coarser_tiers: command
                .coarser_tiers
                .into_iter()
                .map(|tier| types::WindowReduceRollupTier { older_than_ms: tier.older_than_ms, bucket_ms: tier.bucket_ms })
                .collect(),
            truncate,
        },
    ))
}

fn cell_member_to_proto(member: &types::CellMemberId) -> v1::CellMember {
    use v1::cell_member::Kind;
    v1::CellMember {
        kind: Some(match member {
            types::CellMemberId::U64(id) => Kind::Id(*id),
            types::CellMemberId::Bytes(bytes) => Kind::Bytes(bytes.clone()),
        }),
    }
}

/// REFUSED, NOT DEFAULTED: a member with no kind is not member 0.
fn cell_member_from_proto(member: v1::CellMember) -> Result<types::CellMemberId, TonicStatus> {
    use v1::cell_member::Kind;
    match member.kind {
        Some(Kind::Id(id)) => Ok(types::CellMemberId::U64(id)),
        Some(Kind::Bytes(bytes)) => Ok(types::CellMemberId::Bytes(bytes)),
        None => Err(TonicStatus::invalid_argument("a cell member names neither an id nor bytes")),
    }
}

fn cell_predicate_op_to_proto(op: &types::FeatureFilterOp) -> v1::CellPredicateOp {
    match op {
        types::FeatureFilterOp::Equal => v1::CellPredicateOp::Equal,
        types::FeatureFilterOp::NotEqual => v1::CellPredicateOp::NotEqual,
        types::FeatureFilterOp::GreaterThan => v1::CellPredicateOp::GreaterThan,
        types::FeatureFilterOp::GreaterOrEqual => v1::CellPredicateOp::GreaterOrEqual,
        types::FeatureFilterOp::LessThan => v1::CellPredicateOp::LessThan,
        types::FeatureFilterOp::LessOrEqual => v1::CellPredicateOp::LessOrEqual,
    }
}

pub(crate) fn window_reduce_remove_to_proto(key: &str, spec: &types::WindowReduceRemoveSpec) -> v1::WindowReduceRemove {
    v1::WindowReduceRemove {
        key: key.to_string(),
        start_ms: spec.start_ms,
        end_ms: spec.end_ms,
        include: spec
            .members
            .include
            .as_ref()
            .map(|set| v1::CellMemberSet { members: set.iter().map(cell_member_to_proto).collect() }),
        exclude: spec.members.exclude.iter().map(cell_member_to_proto).collect(),
        filters: spec
            .filters
            .iter()
            .map(|filter| v1::CellPredicate {
                field: filter.field.clone(),
                op: cell_predicate_op_to_proto(&filter.op) as i32,
                value: filter.value,
            })
            .collect(),
    }
}

/// REFUSED, NOT DEFAULTED: an operator this build does not know is not equality, and a member of
/// no kind is not member 0.
pub(crate) fn window_reduce_remove_from_proto(command: v1::WindowReduceRemove) -> Result<(String, types::WindowReduceRemoveSpec), TonicStatus> {
    let include = command
        .include
        .map(|set| set.members.into_iter().map(cell_member_from_proto).collect::<Result<Vec<_>, _>>())
        .transpose()?;
    let exclude = command.exclude.into_iter().map(cell_member_from_proto).collect::<Result<Vec<_>, _>>()?;
    let filters = command
        .filters
        .into_iter()
        .map(|filter| {
            let op = match v1::CellPredicateOp::try_from(filter.op) {
                Ok(v1::CellPredicateOp::Equal) => types::FeatureFilterOp::Equal,
                Ok(v1::CellPredicateOp::NotEqual) => types::FeatureFilterOp::NotEqual,
                Ok(v1::CellPredicateOp::GreaterThan) => types::FeatureFilterOp::GreaterThan,
                Ok(v1::CellPredicateOp::GreaterOrEqual) => types::FeatureFilterOp::GreaterOrEqual,
                Ok(v1::CellPredicateOp::LessThan) => types::FeatureFilterOp::LessThan,
                Ok(v1::CellPredicateOp::LessOrEqual) => types::FeatureFilterOp::LessOrEqual,
                Err(_) => {
                    return Err(TonicStatus::invalid_argument(format!(
                        "cell predicate operator {} is not one this build can apply",
                        filter.op
                    )))
                }
            };
            Ok(types::FeatureFilter { field: filter.field, op, value: filter.value })
        })
        .collect::<Result<Vec<_>, TonicStatus>>()?;
    Ok((
        command.key,
        types::WindowReduceRemoveSpec {
            start_ms: command.start_ms,
            end_ms: command.end_ms,
            members: types::CellMemberFilter { include, exclude },
            filters,
        },
    ))
}

fn cell_predicate_op_from_proto(op: i32) -> Result<types::FeatureFilterOp, TonicStatus> {
    match v1::CellPredicateOp::try_from(op) {
        Ok(v1::CellPredicateOp::Equal) => Ok(types::FeatureFilterOp::Equal),
        Ok(v1::CellPredicateOp::NotEqual) => Ok(types::FeatureFilterOp::NotEqual),
        Ok(v1::CellPredicateOp::GreaterThan) => Ok(types::FeatureFilterOp::GreaterThan),
        Ok(v1::CellPredicateOp::GreaterOrEqual) => Ok(types::FeatureFilterOp::GreaterOrEqual),
        Ok(v1::CellPredicateOp::LessThan) => Ok(types::FeatureFilterOp::LessThan),
        Ok(v1::CellPredicateOp::LessOrEqual) => Ok(types::FeatureFilterOp::LessOrEqual),
        Err(_) => Err(TonicStatus::invalid_argument(format!(
            "cell predicate operator {op} is not one this build can apply"
        ))),
    }
}

fn cell_predicates_to_proto(filters: &[types::FeatureFilter]) -> Vec<v1::CellPredicate> {
    filters
        .iter()
        .map(|filter| v1::CellPredicate {
            field: filter.field.clone(),
            op: cell_predicate_op_to_proto(&filter.op) as i32,
            value: filter.value,
        })
        .collect()
}

fn cell_predicates_from_proto(filters: Vec<v1::CellPredicate>) -> Result<Vec<types::FeatureFilter>, TonicStatus> {
    filters
        .into_iter()
        .map(|filter| {
            Ok(types::FeatureFilter { field: filter.field, op: cell_predicate_op_from_proto(filter.op)?, value: filter.value })
        })
        .collect()
}

fn cell_member_filter_to_proto(members: &types::CellMemberFilter) -> (Option<v1::CellMemberSet>, Vec<v1::CellMember>) {
    (
        members.include.as_ref().map(|set| v1::CellMemberSet { members: set.iter().map(cell_member_to_proto).collect() }),
        members.exclude.iter().map(cell_member_to_proto).collect(),
    )
}

fn cell_member_filter_from_proto(
    include: Option<v1::CellMemberSet>,
    exclude: Vec<v1::CellMember>,
) -> Result<types::CellMemberFilter, TonicStatus> {
    Ok(types::CellMemberFilter {
        include: include
            .map(|set| set.members.into_iter().map(cell_member_from_proto).collect::<Result<Vec<_>, _>>())
            .transpose()?,
        exclude: exclude.into_iter().map(cell_member_from_proto).collect::<Result<Vec<_>, _>>()?,
    })
}

fn window_reduce_window_to_proto(window: &types::WindowReduceWindow) -> v1::WindowReduceWindowSpec {
    use v1::window_reduce_window_spec::Kind;
    let kind = match window {
        types::WindowReduceWindow::Between { start_ms, end_ms } => {
            Kind::Between(v1::WindowReduceWindowBetween { start_ms: *start_ms, end_ms: *end_ms })
        }
        types::WindowReduceWindow::Last { duration_ms } => Kind::Last(v1::WindowReduceWindowLast { duration_ms: *duration_ms }),
        types::WindowReduceWindow::Since { start_ms } => Kind::Since(v1::WindowReduceWindowSince { start_ms: *start_ms }),
        types::WindowReduceWindow::LastN { n } => Kind::LastN(*n as u64),
        types::WindowReduceWindow::NewestRows { n } => Kind::NewestRows(*n as u64),
    };
    v1::WindowReduceWindowSpec { kind: Some(kind) }
}

/// REFUSED, NOT DEFAULTED: a window with no kind is not the whole series.
fn window_reduce_window_from_proto(window: Option<v1::WindowReduceWindowSpec>) -> Result<types::WindowReduceWindow, TonicStatus> {
    use v1::window_reduce_window_spec::Kind;
    match window.and_then(|window| window.kind) {
        Some(Kind::Between(between)) => Ok(types::WindowReduceWindow::Between { start_ms: between.start_ms, end_ms: between.end_ms }),
        Some(Kind::Last(last)) => Ok(types::WindowReduceWindow::Last { duration_ms: last.duration_ms }),
        Some(Kind::Since(since)) => Ok(types::WindowReduceWindow::Since { start_ms: since.start_ms }),
        Some(Kind::LastN(n)) => Ok(types::WindowReduceWindow::LastN { n: platform_usize(n, "window last_n")? }),
        Some(Kind::NewestRows(n)) => Ok(types::WindowReduceWindow::NewestRows { n: platform_usize(n, "window newest_rows")? }),
        None => Err(TonicStatus::invalid_argument("a cell read window names no kind this build can apply")),
    }
}

/// THE FULL SCORE, over all seven [`types::WindowReduceScore`] kinds -- a superset of
/// `window_reduce_rollup_score_to_proto`/`_from_proto`, which only cover the five a rollup cap can
/// use. `decay` and `recent` ride the same `WindowReduceRollupScore` message (see its doc), so one
/// wire shape serves both a cap and a ranked read; only a ranked read's converter accepts them.
fn window_reduce_score_to_proto(score: &types::WindowReduceScore) -> v1::WindowReduceRollupScore {
    use v1::window_reduce_rollup_score::Kind;
    let kind = match score {
        types::WindowReduceScore::Decay { lane, half_life_ms } => {
            Kind::Decay(v1::WindowReduceRankDecay { lane: lane.clone(), half_life_ms: *half_life_ms })
        }
        types::WindowReduceScore::Recent => Kind::Recent(true),
        _ => return window_reduce_rollup_score_to_proto(score),
    };
    v1::WindowReduceRollupScore { kind: Some(kind) }
}

/// REFUSED, NOT DEFAULTED: see `window_reduce_rollup_score_from_proto`.
fn window_reduce_score_from_proto(score: Option<v1::WindowReduceRollupScore>) -> Result<types::WindowReduceScore, TonicStatus> {
    use v1::window_reduce_rollup_score::Kind;
    match score.as_ref().and_then(|score| score.kind.as_ref()) {
        Some(Kind::Decay(decay)) => {
            Ok(types::WindowReduceScore::Decay { lane: decay.lane.clone(), half_life_ms: decay.half_life_ms })
        }
        Some(Kind::Recent(true)) => Ok(types::WindowReduceScore::Recent),
        Some(Kind::Recent(false)) => Err(TonicStatus::invalid_argument(
            "a cell read score names no kind this build can apply",
        )),
        _ => window_reduce_rollup_score_from_proto(score),
    }
}

fn window_reduce_quota_to_proto(quota: &types::WindowReduceQuota) -> Option<v1::WindowReduceQuotaSpec> {
    if quota.is_none() {
        return None;
    }
    Some(v1::WindowReduceQuotaSpec {
        lanes: quota.lanes.iter().map(|lane| v1::WindowReduceLaneQuota { lane: lane.lane.clone(), count: lane.count as u64 }).collect(),
        others: quota.others as u64,
    })
}

fn window_reduce_quota_from_proto(quota: Option<v1::WindowReduceQuotaSpec>) -> Result<types::WindowReduceQuota, TonicStatus> {
    let Some(quota) = quota else { return Ok(types::WindowReduceQuota::default()) };
    let lanes = quota
        .lanes
        .into_iter()
        .map(|lane| Ok(types::WindowReduceLaneQuota { lane: lane.lane, count: platform_usize(lane.count, "quota count")? }))
        .collect::<Result<Vec<_>, TonicStatus>>()?;
    Ok(types::WindowReduceQuota { lanes, others: platform_usize(quota.others, "quota others")? })
}

pub(crate) fn window_reduce_rank_spec_to_proto(spec: &types::WindowReduceRankSpec) -> v1::WindowReduceRankSpec {
    let (members_include, members_exclude) = cell_member_filter_to_proto(&spec.members);
    v1::WindowReduceRankSpec {
        window: Some(window_reduce_window_to_proto(&spec.window)),
        filters: cell_predicates_to_proto(&spec.filters),
        score: Some(window_reduce_score_to_proto(&spec.score)),
        top_k: spec.top_k as u64,
        project: spec.project.clone(),
        members_include,
        members_exclude,
        anchor: match spec.anchor {
            types::WindowReduceAnchor::Request => v1::WindowReduceReadAnchor::Request,
            types::WindowReduceAnchor::Newest => v1::WindowReduceReadAnchor::Newest,
        } as i32,
        quota: window_reduce_quota_to_proto(&spec.quota),
        sample_info: spec.sample_info,
    }
}

/// REFUSED, NOT DEFAULTED: an anchor this build does not know is not the request's anchor.
pub(crate) fn window_reduce_rank_spec_from_proto(spec: v1::WindowReduceRankSpec) -> Result<types::WindowReduceRankSpec, TonicStatus> {
    let anchor = match v1::WindowReduceReadAnchor::try_from(spec.anchor) {
        Ok(v1::WindowReduceReadAnchor::Request) => types::WindowReduceAnchor::Request,
        Ok(v1::WindowReduceReadAnchor::Newest) => types::WindowReduceAnchor::Newest,
        Err(_) => {
            return Err(TonicStatus::invalid_argument(format!(
                "cell read anchor {} is not one this build can apply",
                spec.anchor
            )))
        }
    };
    Ok(types::WindowReduceRankSpec {
        window: window_reduce_window_from_proto(spec.window)?,
        filters: cell_predicates_from_proto(spec.filters)?,
        score: window_reduce_score_from_proto(spec.score)?,
        top_k: platform_usize(spec.top_k, "top_k")?,
        project: spec.project,
        members: cell_member_filter_from_proto(spec.members_include, spec.members_exclude)?,
        anchor,
        quota: window_reduce_quota_from_proto(spec.quota)?,
        sample_info: spec.sample_info,
    })
}

pub(crate) fn window_reduce_rank_to_proto(key: &str, spec: &types::WindowReduceRankSpec) -> v1::WindowReduceRank {
    v1::WindowReduceRank { key: key.to_string(), spec: Some(window_reduce_rank_spec_to_proto(spec)) }
}

pub(crate) fn window_reduce_rank_from_proto(command: v1::WindowReduceRank) -> Result<(String, types::WindowReduceRankSpec), TonicStatus> {
    let spec = command.spec.ok_or_else(|| TonicStatus::invalid_argument("a ranked cell read carries no spec"))?;
    Ok((command.key, window_reduce_rank_spec_from_proto(spec)?))
}

pub(crate) fn window_reduce_fan_in_rank_to_proto(keys: &[String], spec: &types::WindowReduceRankSpec) -> v1::WindowReduceFanInRank {
    v1::WindowReduceFanInRank { keys: keys.to_vec(), spec: Some(window_reduce_rank_spec_to_proto(spec)) }
}

pub(crate) fn window_reduce_fan_in_rank_from_proto(
    command: v1::WindowReduceFanInRank,
) -> Result<(Vec<String>, types::WindowReduceRankSpec), TonicStatus> {
    let spec = command.spec.ok_or_else(|| TonicStatus::invalid_argument("a fan-in cell read carries no spec"))?;
    Ok((command.keys, window_reduce_rank_spec_from_proto(spec)?))
}

pub(crate) fn window_reduce_rank_batch_to_proto(queries: &[types::WindowReduceRankBatchItem]) -> v1::WindowReduceRankBatch {
    v1::WindowReduceRankBatch {
        queries: queries
            .iter()
            .map(|item| v1::WindowReduceRankBatchItem { key: item.key.clone(), spec: Some(window_reduce_rank_spec_to_proto(&item.spec)) })
            .collect(),
    }
}

pub(crate) fn window_reduce_rank_batch_from_proto(
    command: v1::WindowReduceRankBatch,
) -> Result<Vec<types::WindowReduceRankBatchItem>, TonicStatus> {
    command
        .queries
        .into_iter()
        .map(|item| {
            let spec = item.spec.ok_or_else(|| TonicStatus::invalid_argument("a batched cell read carries no spec"))?;
            Ok(types::WindowReduceRankBatchItem { key: item.key, spec: window_reduce_rank_spec_from_proto(spec)? })
        })
        .collect()
}

fn ranked_cell_row_to_proto(row: &types::RankedCellRow) -> v1::RankedCellRow {
    v1::RankedCellRow {
        member: Some(cell_member_to_proto(&row.member)),
        score: row.score,
        last_ms: row.last_ms,
        labels: row.labels.clone(),
        lanes: row.lanes.clone(),
    }
}

fn ranked_cell_row_from_proto(row: v1::RankedCellRow) -> Result<types::RankedCellRow, TonicStatus> {
    let member = row.member.ok_or_else(|| TonicStatus::invalid_argument("a ranked cell row names no member"))?;
    Ok(types::RankedCellRow { member: cell_member_from_proto(member)?, score: row.score, last_ms: row.last_ms, labels: row.labels, lanes: row.lanes })
}

pub(crate) fn ranked_cells_to_proto(ranked: &types::RankedCells) -> v1::RankedCells {
    v1::RankedCells {
        label_columns: ranked.label_columns.clone(),
        lane_columns: ranked.lane_columns.clone(),
        samples: ranked.samples as u64,
        window_first_ms: ranked.window_first_ms,
        window_last_ms: ranked.window_last_ms,
        matched_first_ms: ranked.matched_first_ms,
        matched_last_ms: ranked.matched_last_ms,
        keys: ranked.keys as u64,
        unscored: ranked.unscored,
        rows: ranked.rows.iter().map(ranked_cell_row_to_proto).collect(),
        refused: ranked.refused.clone(),
        sample_info: ranked
            .sample_info
            .iter()
            .map(|info| v1::WindowReduceSampleInfo { timestamp_ms: info.timestamp_ms, cells: info.cells as u64 })
            .collect(),
    }
}

pub(crate) fn ranked_cells_from_proto(ranked: v1::RankedCells) -> Result<types::RankedCells, TonicStatus> {
    Ok(types::RankedCells {
        label_columns: ranked.label_columns,
        lane_columns: ranked.lane_columns,
        samples: platform_usize(ranked.samples, "ranked samples")?,
        window_first_ms: ranked.window_first_ms,
        window_last_ms: ranked.window_last_ms,
        matched_first_ms: ranked.matched_first_ms,
        matched_last_ms: ranked.matched_last_ms,
        keys: platform_usize(ranked.keys, "ranked keys")?,
        unscored: ranked.unscored,
        rows: ranked.rows.into_iter().map(ranked_cell_row_from_proto).collect::<Result<Vec<_>, _>>()?,
        refused: ranked.refused,
        sample_info: ranked
            .sample_info
            .into_iter()
            .map(|info| Ok(types::WindowReduceSampleInfo { timestamp_ms: info.timestamp_ms, cells: platform_usize(info.cells, "sample info cells")? }))
            .collect::<Result<Vec<_>, TonicStatus>>()?,
    })
}

pub(crate) fn feature_reduce_to_proto(
    key: &str,
    start_ms: u64,
    end_ms: u64,
    reducer: &types::FeatureReducer,
    rounding: types::FeatureRounding,
    scale: u64,
    count: Option<usize>,
) -> v1::FeatureReduceQuery {
    use types::FeatureReducer as R;
    use v1::feature_reduce_query::Reducer as W;
    let reducer = match reducer {
        R::Mean => W::Mean(v1::FeatureReduceUnit {}),
        R::Variance { sample } => W::Variance(v1::FeatureReduceSample { sample: *sample }),
        R::StdDev { sample } => W::StdDev(v1::FeatureReduceSample { sample: *sample }),
        R::DecayedSum { half_life_ms, as_of_ms } => W::DecayedSum(v1::FeatureReduceDecay {
            half_life_ms: *half_life_ms, as_of_ms: *as_of_ms,
        }),
        R::Ewma { alpha } => W::Ewma(*alpha),
        R::Rate => W::Rate(v1::FeatureReduceUnit {}),
        R::Ratio { at_least } => W::Ratio(*at_least),
        R::Wilson { at_least, z } => W::Wilson(v1::FeatureReduceWilson { at_least: *at_least, z: *z }),
        R::Weighted { weights } => W::Weighted(v1::FeatureReduceWeighted { weights: weights.clone() }),
    };
    let rounding = match rounding {
        types::FeatureRounding::Nearest => v1::FeatureReduceRounding::Nearest,
        types::FeatureRounding::Floor => v1::FeatureReduceRounding::Floor,
        types::FeatureRounding::Ceil => v1::FeatureReduceRounding::Ceil,
    };
    v1::FeatureReduceQuery {
        key: key.to_owned(), start_ms, end_ms, count: count.map(|value| value as u64),
        scale: Some(scale), rounding: rounding as i32, reducer: Some(reducer),
    }
}

fn feature_reduce_from_proto(command: v1::FeatureReduceQuery) -> Result<types::Command, TonicStatus> {
    use types::FeatureReducer as R;
    use v1::feature_reduce_query::Reducer as W;
    let reducer = match command.reducer.ok_or_else(|| TonicStatus::invalid_argument("missing reducer"))? {
        W::Mean(_) => R::Mean,
        W::Variance(value) => R::Variance { sample: value.sample },
        W::StdDev(value) => R::StdDev { sample: value.sample },
        W::DecayedSum(value) => R::DecayedSum { half_life_ms: value.half_life_ms, as_of_ms: value.as_of_ms },
        W::Ewma(alpha) => R::Ewma { alpha },
        W::Rate(_) => R::Rate,
        W::Ratio(at_least) => R::Ratio { at_least },
        W::Wilson(value) => R::Wilson { at_least: value.at_least, z: value.z },
        W::Weighted(value) => R::Weighted { weights: value.weights },
    };
    let rounding = match v1::FeatureReduceRounding::try_from(command.rounding) {
        Ok(v1::FeatureReduceRounding::Nearest) => types::FeatureRounding::Nearest,
        Ok(v1::FeatureReduceRounding::Floor) => types::FeatureRounding::Floor,
        Ok(v1::FeatureReduceRounding::Ceil) => types::FeatureRounding::Ceil,
        Err(_) => return Err(TonicStatus::invalid_argument("unknown rounding")),
    };
    Ok(types::Command::FeatureReduceQuery {
        key: command.key, start_ms: command.start_ms, end_ms: command.end_ms,
        reducer, rounding, scale: command.scale.unwrap_or(1),
        count: command.count.map(|value| platform_usize(value, "count")).transpose()?,
    })
}

/// THE FAMILY TAG, RUST SPELLING TO WIRE NUMBER.
///
/// Infallible in this direction on purpose: every Rust variant has a number, so an encoder cannot
/// fail here and `command_to_sdk_proto` keeps its `Option` for "no mapping exists" alone rather
/// than overloading it with "the mapping broke".
pub(crate) fn control_state_family_to_proto(
    family: types::ControlStateFamily,
) -> v1::ControlStateFamily {
    match family {
        types::ControlStateFamily::Counter => v1::ControlStateFamily::Counter,
        types::ControlStateFamily::Distinct => v1::ControlStateFamily::Distinct,
        types::ControlStateFamily::Selection => v1::ControlStateFamily::Selection,
    }
}

/// THE FAMILY TAG BACK, AND IT REFUSES RATHER THAN GUESSING.
///
/// Zero is UNSPECIFIED and is not a family. A record carrying it was written by a build that did
/// not know the family, and defaulting it to Counter would file somebody else's distinct-count
/// write under the counter family silently. An unknown number is the same case from the other
/// side -- a record from a NEWER build -- and gets the same refusal, by number, so the message
/// says what was actually on the wire.
pub(crate) fn control_state_family_from_proto(
    family: i32,
) -> Result<types::ControlStateFamily, TonicStatus> {
    match v1::ControlStateFamily::try_from(family) {
        Ok(v1::ControlStateFamily::Counter) => Ok(types::ControlStateFamily::Counter),
        Ok(v1::ControlStateFamily::Distinct) => Ok(types::ControlStateFamily::Distinct),
        Ok(v1::ControlStateFamily::Selection) => Ok(types::ControlStateFamily::Selection),
        Ok(v1::ControlStateFamily::Unspecified) | Err(_) => {
            Err(TonicStatus::invalid_argument(format!(
                "control-state family {family} is not a family this build can file a write under"
            )))
        }
    }
}

pub(crate) fn control_state_selection_type_to_proto(
    selection_type: types::ControlStateSelectionType,
) -> v1::ControlStateSelectionType {
    match selection_type {
        types::ControlStateSelectionType::First => v1::ControlStateSelectionType::First,
        types::ControlStateSelectionType::Last => v1::ControlStateSelectionType::Last,
    }
}

/// Same refusal rule as the family tag: UNSPECIFIED and unknown are both "this build cannot say
/// which end of the window the write keeps", and keeping the wrong end is a silent wrong answer.
pub(crate) fn control_state_selection_type_from_proto(
    selection_type: i32,
) -> Result<types::ControlStateSelectionType, TonicStatus> {
    match v1::ControlStateSelectionType::try_from(selection_type) {
        Ok(v1::ControlStateSelectionType::First) => Ok(types::ControlStateSelectionType::First),
        Ok(v1::ControlStateSelectionType::Last) => Ok(types::ControlStateSelectionType::Last),
        Ok(v1::ControlStateSelectionType::Unspecified) | Err(_) => {
            Err(TonicStatus::invalid_argument(format!(
                "control-state selection type {selection_type} is not one this build can keep"
            )))
        }
    }
}

fn request_usize(value: u64, what: &str) -> Result<usize, TonicStatus> {
    usize::try_from(value)
        .map_err(|_| TonicStatus::invalid_argument(format!("{what} does not fit this platform")))
}

fn request_opt_usize(value: Option<u64>, what: &str) -> Result<Option<usize>, TonicStatus> {
    value.map(|v| request_usize(v, what)).transpose()
}

pub(crate) fn feature_filter_to_proto(filter: &types::FeatureFilter) -> v1::FeatureFilter {
    let op = match filter.op {
        types::FeatureFilterOp::Equal => v1::FeatureFilterOp::Equal,
        types::FeatureFilterOp::NotEqual => v1::FeatureFilterOp::NotEqual,
        types::FeatureFilterOp::GreaterThan => v1::FeatureFilterOp::GreaterThan,
        types::FeatureFilterOp::GreaterOrEqual => v1::FeatureFilterOp::GreaterOrEqual,
        types::FeatureFilterOp::LessThan => v1::FeatureFilterOp::LessThan,
        types::FeatureFilterOp::LessOrEqual => v1::FeatureFilterOp::LessOrEqual,
    };
    v1::FeatureFilter {
        field: filter.field.clone(),
        op: op as i32,
        value: filter.value,
    }
}

fn feature_filter_from_proto(filter: v1::FeatureFilter) -> Result<types::FeatureFilter, TonicStatus> {
    let op = match v1::FeatureFilterOp::try_from(filter.op) {
        Ok(v1::FeatureFilterOp::Equal) => types::FeatureFilterOp::Equal,
        Ok(v1::FeatureFilterOp::NotEqual) => types::FeatureFilterOp::NotEqual,
        Ok(v1::FeatureFilterOp::GreaterThan) => types::FeatureFilterOp::GreaterThan,
        Ok(v1::FeatureFilterOp::GreaterOrEqual) => types::FeatureFilterOp::GreaterOrEqual,
        Ok(v1::FeatureFilterOp::LessThan) => types::FeatureFilterOp::LessThan,
        Ok(v1::FeatureFilterOp::LessOrEqual) => types::FeatureFilterOp::LessOrEqual,
        Ok(v1::FeatureFilterOp::Unspecified) | Err(_) => {
            return Err(TonicStatus::invalid_argument(format!(
                "feature filter operator {} is not known",
                filter.op
            )))
        }
    };
    Ok(types::FeatureFilter {
        field: filter.field,
        op,
        value: filter.value,
    })
}

pub(crate) fn sequence_query_spec_to_proto(spec: &types::SequenceQuerySpec) -> v1::SequenceQuerySpec {
    v1::SequenceQuerySpec {
        key: spec.key.clone(),
        start_ms: spec.start_ms,
        end_ms: spec.end_ms,
        count: spec.count as u64,
        filters: spec.filters.iter().map(feature_filter_to_proto).collect(),
    }
}

fn sequence_query_spec_from_proto(
    spec: v1::SequenceQuerySpec,
) -> Result<types::SequenceQuerySpec, TonicStatus> {
    Ok(types::SequenceQuerySpec {
        key: spec.key,
        start_ms: spec.start_ms,
        end_ms: spec.end_ms,
        count: request_usize(spec.count, "sequence query count")?,
        filters: spec
            .filters
            .into_iter()
            .map(feature_filter_from_proto)
            .collect::<Result<Vec<_>, _>>()?,
    })
}

pub(crate) fn context_index_lookup_to_proto(
    lookup: &types::ContextIndexLookup,
) -> v1::ContextIndexLookup {
    v1::ContextIndexLookup {
        index_name: lookup.index_name.clone(),
        index_value_hash: lookup.index_value_hash,
        scope_hash: lookup.scope_hash,
        start_time_ms: lookup.start_time_ms,
        end_time_ms: lookup.end_time_ms,
    }
}

fn context_index_lookup_from_proto(
    lookup: v1::ContextIndexLookup,
) -> Result<types::ContextIndexLookup, TonicStatus> {
    Ok(types::ContextIndexLookup {
        index_name: lookup.index_name,
        index_value_hash: lookup.index_value_hash,
        scope_hash: lookup.scope_hash,
        start_time_ms: lookup.start_time_ms,
        end_time_ms: lookup.end_time_ms,
    })
}

pub(crate) fn kv_pair_to_proto(pair: &(String, String)) -> v1::KvPair {
    v1::KvPair {
        name: pair.0.clone(),
        value: pair.1.clone(),
    }
}

fn kv_pair_from_proto(pair: v1::KvPair) -> Result<(String, String), TonicStatus> {
    Ok((pair.name, pair.value))
}

fn nonzero_limit(limit: u32) -> Option<usize> {
    (limit > 0).then_some(limit as usize)
}

fn sdk_feature_point_to_types(point: v1::FeaturePoint) -> types::FeaturePoint {
    types::FeaturePoint {
        timestamp_ms: point.timestamp_ms,
        value: point.value,
    }
}

fn types_feature_point_to_sdk(point: types::FeaturePoint) -> v1::FeaturePoint {
    v1::FeaturePoint {
        timestamp_ms: point.timestamp_ms,
        value: point.value,
    }
}

fn sdk_context_node_to_types(node: v1::ContextNode) -> types::ContextNode {
    types::ContextNode {
        node_hash: stable_hash(&node.node_id),
        parent_hash: 0,
        kind: 0,
        canonical_name: node.node_id,
        l0: node.model,
        status: 0,
        last_event_time_ms: node.updated_at_ms,
        l1_ref: String::new(),
        raw_metadata_ref: String::from_utf8_lossy(&node.payload).into_owned(),
        vector: Vec::new(),
        embedding_model_hash: 0,
        embedding_updated_at_ms: 0,
        summary_vector: Vec::new(),
        summary_vector_valid_from_ms: 0,
        summary_vector_model_hash: 0,
    }
}

fn types_context_node_to_sdk(node: types::ContextNode) -> v1::ContextNode {
    v1::ContextNode {
        node_id: node.canonical_name,
        model: node.l0,
        payload: node.raw_metadata_ref.into_bytes(),
        updated_at_ms: node.last_event_time_ms,
    }
}

pub fn types_execute_response_to_sdk(response: types::ExecuteResponse) -> v1::ExecuteResponse {
    v1::ExecuteResponse {
        status: Some(types_status_to_sdk(response.status)),
        response: Some(types_command_response_to_sdk(response.response)),
        topology_version: 0,
    }
}

fn sdk_batch_reply(
    response: types::BatchExecuteResponse,
    acknowledge_count: Option<usize>,
) -> v1::BatchExecuteResponse {
    if let Some(count) = acknowledge_count {
        if response.status.ok && response.responses.len() == count
            && response.responses.iter().all(|entry| entry.status.ok)
        {
            return v1::BatchExecuteResponse {
                status: Some(types_status_to_sdk(response.status)),
                acknowledged_count: Some(count as u64),
                ..Default::default()
            };
        }
    }
    types_batch_response_to_sdk(response)
}

fn shared_hash_ack_response(
    response: types::BatchWriteResponse,
    count: usize,
) -> v1::BatchExecuteResponse {
    let acknowledged = response.status.ok && response.applied == count && response.errors.is_empty();
    let responses = if response.status.ok && !acknowledged {
        let mut rows = vec![types_command_response_to_sdk(types::CommandResponse::Empty); count];
        for error in response.errors {
            rows[error.index].status = Some(types_status_to_sdk(error.status));
        }
        rows
    } else {
        Vec::new()
    };
    v1::BatchExecuteResponse {
        status: Some(types_status_to_sdk(response.status)),
        responses,
        acknowledged_count: acknowledged.then_some(count as u64),
        ..Default::default()
    }
}

pub fn sdk_packed_aggregate_reply(response: &types::BatchExecuteResponse) -> Option<v1::BatchExecuteResponse> {
    if !response.status.ok || response.responses.is_empty() {
        return None;
    }
    let aggregate_values = response.responses.iter().map(|row| {
        match row.response {
            types::CommandResponse::Aggregate { value } if row.status.ok => Some(value),
            _ => None,
        }
    }).collect::<Option<Vec<_>>>()?;
    Some(v1::BatchExecuteResponse {
        status: Some(types_status_to_sdk(response.status.clone())),
        aggregate_values,
        ..Default::default()
    })
}

pub fn types_batch_response_to_sdk(
    response: types::BatchExecuteResponse,
) -> v1::BatchExecuteResponse {
    v1::BatchExecuteResponse {
        status: Some(types_status_to_sdk(response.status)),
        responses: response
            .responses
            .into_iter()
            .map(|response| {
                let mut payload = types_command_response_to_sdk(response.response);
                if !response.status.ok {
                    payload.status = Some(types_status_to_sdk(response.status));
                }
                payload
            })
            .collect(),
        topology_version: 0,
        acknowledged_count: None,
        aggregate_values: Vec::new(),
    }
}

pub fn types_command_response_to_sdk(response: types::CommandResponse) -> v1::CommandResponse {
    use v1::CommandResultKind as Kind;
    match response {
        types::CommandResponse::Empty => v1::CommandResponse {
            result_kind: Kind::Empty as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            ..Default::default()
        },
        types::CommandResponse::Bytes { value } => v1::CommandResponse {
            result_kind: Kind::Bytes as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            value_present: Some(value.is_some()),
            value: value.unwrap_or_default(),
            ..Default::default()
        },
        types::CommandResponse::Integer { value } => sdk_integer_response(value, Kind::Integer),
        types::CommandResponse::Aggregate { value } => sdk_integer_response(value, Kind::Aggregate),
        types::CommandResponse::CellMergeReceipt {
            samples_written,
            cells_created,
            cells_merged,
            replayed,
        } => v1::CommandResponse {
            result_kind: Kind::CellMergeReceipt as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            count: samples_written,
            cells_created,
            cells_merged,
            replayed,
            ..Default::default()
        },
        types::CommandResponse::WindowReduceRollupReceipt {
            samples_before,
            samples_after,
            cells_before,
            cells_after,
            cells_dropped,
            buckets_folded,
            buckets_remaining,
        } => v1::CommandResponse {
            result_kind: Kind::WindowReduceRollupReceipt as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            count: samples_after,
            samples_before,
            cells_before,
            cells_after,
            cells_dropped,
            buckets_folded,
            buckets_remaining,
            ..Default::default()
        },
        types::CommandResponse::WindowReduceRemoveReceipt {
            samples_before,
            samples_after,
            cells_before,
            cells_removed,
        } => v1::CommandResponse {
            result_kind: Kind::WindowReduceRemoveReceipt as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            count: samples_after,
            samples_before,
            cells_before,
            cells_removed,
            ..Default::default()
        },
        types::CommandResponse::WindowReduceRanking { ranked } => v1::CommandResponse {
            result_kind: Kind::WindowReduceRanking as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            ranked: Some(ranked_cells_to_proto(&ranked)),
            ..Default::default()
        },
        types::CommandResponse::WindowReduceRankings { rankings } => v1::CommandResponse {
            result_kind: Kind::WindowReduceRankings as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            rankings: rankings.iter().map(ranked_cells_to_proto).collect(),
            ..Default::default()
        },
        types::CommandResponse::Members { members } => v1::CommandResponse {
            result_kind: Kind::Members as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            values: members,
            ..Default::default()
        },
        types::CommandResponse::DistinctDetail { count, members, detail_available } => v1::CommandResponse {
            result_kind: Kind::DistinctDetail as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            count: count as u64,
            values: members,
            distinct_detail_available: Some(detail_available),
            ..Default::default()
        },
        types::CommandResponse::Values { values } => {
            let mut present = vec![0; values.len().div_ceil(8)];
            let values = values
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    if value.is_some() {
                        present[index / 8] |= 1 << (index % 8);
                    }
                    value.unwrap_or_default()
                })
                .collect();
            v1::CommandResponse {
                result_kind: Kind::Values as i32,
                status: Some(types_status_to_sdk(types::Status::ok())),
                values,
                values_present: Some(present),
                ..Default::default()
            }
        }
        types::CommandResponse::HashEntries { entries } => {
            let (entry_names, values) = entries.into_iter().unzip();
            v1::CommandResponse {
                result_kind: Kind::HashEntries as i32,
                status: Some(types_status_to_sdk(types::Status::ok())),
                values,
                entry_names,
                ..Default::default()
            }
        }
        types::CommandResponse::FeaturePoints { points } => v1::CommandResponse {
            result_kind: Kind::FeaturePoints as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            feature_points: points.into_iter().map(types_feature_point_to_sdk).collect(),
            ..Default::default()
        },
        types::CommandResponse::SequenceRows { rows } => v1::CommandResponse {
            result_kind: Kind::SequenceRows as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            sequence_rows: rows
                .into_iter()
                .map(|row| v1::SequenceFeatureRow {
                    timestamp_ms: row.timestamp_ms,
                    gid: row.gid,
                    action_type: row.action_type,
                    duration: row.duration,
                    author_id: row.author_id,
                })
                .collect(),
            ..Default::default()
        },
        types::CommandResponse::ContextNode { node, .. } => v1::CommandResponse {
            status: Some(types_status_to_sdk(types::Status::ok())),
            context_nodes: node.into_iter().map(types_context_node_to_sdk).collect(),
            ..Default::default()
        },
        types::CommandResponse::ContextNodes { nodes } => context_result_response(
            Kind::ContextNodes,
            v1::command_response::ContextResult::Nodes(v1::ContextNodesResult { nodes: nodes.iter().map(context_node_record_to_proto).collect() }),
        ),
        types::CommandResponse::ContextEvents { object_key, events } => context_result_response(
            Kind::ContextEvents,
            v1::command_response::ContextResult::Events(v1::ContextEventsResult { object_key, events: events.iter().map(context_event_record_to_proto).collect() }),
        ),
        types::CommandResponse::ContextIndexRefs { object_key, refs } => context_result_response(
            Kind::ContextIndexRefs,
            v1::command_response::ContextResult::IndexRefs(v1::ContextIndexRefsResult { object_key, refs: refs.iter().map(context_index_ref_to_proto).collect() }),
        ),
        types::CommandResponse::ContextIndexIntersection { refs, matched_index_count, scanned_ref_count, deduped_ref_count } => context_result_response(
            Kind::ContextIndexIntersection,
            v1::command_response::ContextResult::IndexIntersection(v1::ContextIndexIntersectionResult { refs: refs.iter().map(context_index_ref_to_proto).collect(), matched_index_count: matched_index_count as u64, scanned_ref_count: scanned_ref_count as u64, deduped_ref_count: deduped_ref_count as u64 }),
        ),
        types::CommandResponse::ContextPackAudits { object_key, audits } => context_result_response(
            Kind::ContextPackAudits,
            v1::command_response::ContextResult::PackAudits(v1::ContextPackAuditsResult { object_key, audits: audits.iter().map(context_pack_audit_record_to_proto).collect() }),
        ),
        types::CommandResponse::ContextSummaryDirtyNodes { object_key, nodes } => context_result_response(
            Kind::ContextSummaryDirtyNodes,
            v1::command_response::ContextResult::SummaryDirtyNodes(v1::ContextSummaryDirtyNodesResult { object_key, nodes: nodes.iter().map(context_dirty_node_to_proto).collect() }),
        ),
        types::CommandResponse::ContextEmbeddingDirtyNodes { object_key, nodes, tenant_hashes } => context_result_response(
            Kind::ContextEmbeddingDirtyNodes,
            v1::command_response::ContextResult::EmbeddingDirtyNodes(v1::ContextEmbeddingDirtyNodesResult { object_key, nodes: nodes.iter().map(context_dirty_node_to_proto).collect(), tenant_hashes }),
        ),
        types::CommandResponse::ContextEntity { object_key, entity } => context_result_response(
            Kind::ContextEntity,
            v1::command_response::ContextResult::Entity(v1::ContextEntityResult { object_key, entity: entity.as_ref().map(context_entity_record_to_proto) }),
        ),
        types::CommandResponse::ContextEntities { object_key, entities } => context_result_response(
            Kind::ContextEntities,
            v1::command_response::ContextResult::Entities(v1::ContextEntitiesResult { object_key, entities: entities.iter().map(context_entity_record_to_proto).collect() }),
        ),
        types::CommandResponse::ContextChildRefs { object_key, refs, created } => context_result_response(
            Kind::ContextChildRefs,
            v1::command_response::ContextResult::ChildRefs(v1::ContextChildRefsResult { object_key, refs: refs.iter().map(context_child_ref_to_proto).collect(), created }),
        ),
        types::CommandResponse::ContextNodeEmbeddings { embeddings } => context_result_response(
            Kind::ContextNodeEmbeddings,
            v1::command_response::ContextResult::NodeEmbeddings(v1::ContextNodeEmbeddingsResult { embeddings: embeddings.into_iter().map(|(node_hash, vector)| v1::ContextNodeEmbedding { node_hash, vector }).collect() }),
        ),
        types::CommandResponse::ContextNodeVectorProjections { projections } => context_result_response(
            Kind::ContextNodeVectorProjections,
            v1::command_response::ContextResult::NodeVectorProjections(v1::ContextNodeVectorProjectionsResult { projections: projections.into_iter().map(|p| v1::ContextNodeVectorProjection { node_hash: p.node_hash, vector: p.vector, embedding_model_hash: p.embedding_model_hash, summary_vector: p.summary_vector, summary_vector_same_as_node: p.summary_vector_same_as_node, summary_vector_valid_from_ms: p.summary_vector_valid_from_ms, summary_vector_model_hash: p.summary_vector_model_hash }).collect() }),
        ),
        types::CommandResponse::ContextTraversedNodes { nodes, children_dropped_before_scoring } => context_result_response(
            Kind::ContextTraversedNodes,
            v1::command_response::ContextResult::TraversedNodes(v1::ContextTraversedNodesResult { nodes: nodes.into_iter().map(|n| v1::ContextTraversedNode { node_hash: n.node_hash, depth: n.depth, score: n.score }).collect(), children_dropped_before_scoring: children_dropped_before_scoring as u64 }),
        ),
        types::CommandResponse::ContextSummaries { object_key, summaries } => context_result_response(
            Kind::ContextSummaries,
            v1::command_response::ContextResult::Summaries(v1::ContextSummariesResult { object_key, summaries: summaries.iter().map(context_summary_record_to_proto).collect() }),
        ),
        types::CommandResponse::ContextSummaryVectors { vectors } => context_result_response(
            Kind::ContextSummaryVectors,
            v1::command_response::ContextResult::SummaryVectors(v1::ContextSummaryVectorsResult { vectors: vectors.into_iter().map(|v| v1::ContextSummaryVector { node_hash: v.node_hash, vector: v.vector, embedding_model_hash: v.embedding_model_hash }).collect() }),
        ),
        types::CommandResponse::ContextCompressionEvents { object_key, events, source_event_count, truncated_source_events } => context_result_response(
            Kind::ContextCompressionEvents,
            v1::command_response::ContextResult::CompressionEvents(v1::ContextCompressionEventsResult { object_key, events: events.iter().map(context_compression_event_record_to_proto).collect(), source_event_count, truncated_source_events }),
        ),
        types::CommandResponse::ContextResourceBlobChunk { payload_base64, total_size, eof } => context_result_response(
            Kind::ContextResourceBlobChunk,
            v1::command_response::ContextResult::ResourceBlobChunk(v1::ContextResourceBlobChunkResult { payload_base64, total_size, eof }),
        ),
        types::CommandResponse::ContextNodeContext { node_exists, node, overall_summary_exists, overall_summary, cold_window_summaries } => context_result_response(
            Kind::ContextNodeContext,
            v1::command_response::ContextResult::NodeContext(v1::ContextNodeContextResult { node_exists, node: node.as_ref().map(context_node_record_to_proto), overall_summary_exists, overall_summary: overall_summary.as_ref().map(context_summary_record_to_proto), cold_window_summaries: cold_window_summaries.iter().map(context_compression_event_record_to_proto).collect() }),
        ),
        types::CommandResponse::ContextObjectKey { object_key } => write_result_response(
            Kind::ContextObjectKey,
            v1::command_response::WriteResult::ObjectKeyResult(v1::ContextObjectKeyResult { object_key }),
        ),
        types::CommandResponse::ContextExtractedEventWrite { event_object_key, index_object_keys, written_index_count } => write_result_response(
            Kind::ContextExtractedEventWrite,
            v1::command_response::WriteResult::ExtractedEventWrite(v1::ContextExtractedEventWriteResult { event_object_key, index_object_keys, written_index_count: written_index_count as u64 }),
        ),
        types::CommandResponse::ContextResourceBlobUpload { upload_token, bytes_total } => write_result_response(
            Kind::ContextResourceBlobUpload,
            v1::command_response::WriteResult::ResourceBlobUpload(v1::ContextResourceBlobUploadResult { upload_token, bytes_total }),
        ),
        types::CommandResponse::ContextResourceBlobCommitted { uri, size_bytes, content_hash } => write_result_response(
            Kind::ContextResourceBlobCommitted,
            v1::command_response::WriteResult::ResourceBlobCommitted(v1::ContextResourceBlobCommittedResult { uri, size_bytes, content_hash }),
        ),
        types::CommandResponse::ContextResourceBlobSwept { scanned, deleted } => write_result_response(
            Kind::ContextResourceBlobSwept,
            v1::command_response::WriteResult::ResourceBlobSwept(v1::ContextResourceBlobSweptResult { scanned, deleted }),
        ),
        types::CommandResponse::SequenceRowGroups { groups } => v1::CommandResponse {
            result_kind: Kind::SequenceRowGroups as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            sequence_row_groups: groups
                .into_iter()
                .map(|(key, rows)| v1::SequenceFeatureRowGroup {
                    key,
                    rows: rows
                        .into_iter()
                        .map(|row| v1::SequenceFeatureRow {
                            timestamp_ms: row.timestamp_ms,
                            gid: row.gid,
                            action_type: row.action_type,
                            duration: row.duration,
                            author_id: row.author_id,
                        })
                        .collect(),
                })
                .collect(),
            ..Default::default()
        },
        types::CommandResponse::TemporalAggregate { value, bucket_start_ms, has_value, truncated } => v1::CommandResponse {
            result_kind: Kind::TemporalAggregate as i32,
            status: Some(types_status_to_sdk(types::Status::ok())),
            temporal_aggregate_value: value,
            temporal_aggregate_bucket_start_ms: bucket_start_ms,
            temporal_aggregate_has_value: has_value,
            temporal_aggregate_truncated: truncated,
            ..Default::default()
        },
        other => v1::CommandResponse {
            status: Some(types_status_to_sdk(types::Status::error(
                "unsupported_sdk_response",
                format!("SDK response conversion missing for {other:?}"),
            ))),
            ..Default::default()
        },
    }
}

/// A context read's answer: the result kind, and the one message that carries it.
fn context_result_response(
    kind: v1::CommandResultKind,
    result: v1::command_response::ContextResult,
) -> v1::CommandResponse {
    v1::CommandResponse {
        result_kind: kind as i32,
        status: Some(types_status_to_sdk(types::Status::ok())),
        context_result: Some(result),
        ..Default::default()
    }
}

/// A context write's answer: the result kind, and the one message that carries it. Same shape as
/// `context_result_response` above, in the sibling `write_result` oneof.
fn write_result_response(
    kind: v1::CommandResultKind,
    result: v1::command_response::WriteResult,
) -> v1::CommandResponse {
    v1::CommandResponse {
        result_kind: kind as i32,
        status: Some(types_status_to_sdk(types::Status::ok())),
        write_result: Some(result),
        ..Default::default()
    }
}

fn context_index_ref_to_proto(item: &types::ContextIndexRef) -> v1::ContextIndexRef {
    v1::ContextIndexRef {
        primary_node_hash: item.primary_node_hash,
        primary_event_time_ms: item.primary_event_time_ms,
        event_id_hash: item.event_id_hash,
    }
}

fn context_index_ref_from_proto(item: v1::ContextIndexRef) -> types::ContextIndexRef {
    types::ContextIndexRef {
        primary_node_hash: item.primary_node_hash,
        primary_event_time_ms: item.primary_event_time_ms,
        event_id_hash: item.event_id_hash,
    }
}

fn context_child_ref_to_proto(item: &types::ContextChildRef) -> v1::ContextChildRef {
    v1::ContextChildRef {
        parent_hash: item.parent_hash,
        child_hash: item.child_hash,
        updated_at_ms: item.updated_at_ms,
    }
}

fn context_child_ref_from_proto(item: v1::ContextChildRef) -> types::ContextChildRef {
    types::ContextChildRef {
        parent_hash: item.parent_hash,
        child_hash: item.child_hash,
        updated_at_ms: item.updated_at_ms,
    }
}

fn context_dirty_node_to_proto(item: &types::ContextDirtyNode) -> v1::ContextDirtyNode {
    v1::ContextDirtyNode {
        node_hash: item.node_hash,
        first_event_time_ms: item.first_event_time_ms,
        last_event_time_ms: item.last_event_time_ms,
        reason: item.reason,
        propagate_depth: item.propagate_depth,
        mark_count: item.mark_count,
    }
}

fn context_dirty_node_from_proto(item: v1::ContextDirtyNode) -> types::ContextDirtyNode {
    types::ContextDirtyNode {
        node_hash: item.node_hash,
        first_event_time_ms: item.first_event_time_ms,
        last_event_time_ms: item.last_event_time_ms,
        reason: item.reason,
        propagate_depth: item.propagate_depth,
        mark_count: item.mark_count,
    }
}

/// The reverse of `types_command_response_to_sdk` for the context reads. `None` when the result
/// kind and the message it carries disagree, or a count does not fit this platform: the caller
/// refuses the response rather than guess.
pub(crate) fn context_response_from_sdk(
    kind: v1::CommandResultKind,
    result: Option<v1::command_response::ContextResult>,
) -> Option<types::CommandResponse> {
    use v1::command_response::ContextResult;
    use v1::CommandResultKind as Kind;
    Some(match (kind, result?) {
        (Kind::ContextNodes, ContextResult::Nodes(r)) => types::CommandResponse::ContextNodes { nodes: r.nodes.into_iter().map(context_node_record_from_proto).collect() },
        (Kind::ContextEvents, ContextResult::Events(r)) => types::CommandResponse::ContextEvents { object_key: r.object_key, events: r.events.into_iter().map(context_event_record_from_proto).collect() },
        (Kind::ContextIndexRefs, ContextResult::IndexRefs(r)) => types::CommandResponse::ContextIndexRefs { object_key: r.object_key, refs: r.refs.into_iter().map(context_index_ref_from_proto).collect() },
        (Kind::ContextIndexIntersection, ContextResult::IndexIntersection(r)) => types::CommandResponse::ContextIndexIntersection { refs: r.refs.into_iter().map(context_index_ref_from_proto).collect(), matched_index_count: usize::try_from(r.matched_index_count).ok()?, scanned_ref_count: usize::try_from(r.scanned_ref_count).ok()?, deduped_ref_count: usize::try_from(r.deduped_ref_count).ok()? },
        (Kind::ContextPackAudits, ContextResult::PackAudits(r)) => types::CommandResponse::ContextPackAudits { object_key: r.object_key, audits: r.audits.into_iter().map(context_pack_audit_record_from_proto).collect() },
        (Kind::ContextSummaryDirtyNodes, ContextResult::SummaryDirtyNodes(r)) => types::CommandResponse::ContextSummaryDirtyNodes { object_key: r.object_key, nodes: r.nodes.into_iter().map(context_dirty_node_from_proto).collect() },
        (Kind::ContextEmbeddingDirtyNodes, ContextResult::EmbeddingDirtyNodes(r)) => types::CommandResponse::ContextEmbeddingDirtyNodes { object_key: r.object_key, nodes: r.nodes.into_iter().map(context_dirty_node_from_proto).collect(), tenant_hashes: r.tenant_hashes },
        (Kind::ContextEntity, ContextResult::Entity(r)) => types::CommandResponse::ContextEntity { object_key: r.object_key, entity: r.entity.map(context_entity_record_from_proto) },
        (Kind::ContextEntities, ContextResult::Entities(r)) => types::CommandResponse::ContextEntities { object_key: r.object_key, entities: r.entities.into_iter().map(context_entity_record_from_proto).collect() },
        (Kind::ContextChildRefs, ContextResult::ChildRefs(r)) => types::CommandResponse::ContextChildRefs { object_key: r.object_key, refs: r.refs.into_iter().map(context_child_ref_from_proto).collect(), created: r.created },
        (Kind::ContextNodeEmbeddings, ContextResult::NodeEmbeddings(r)) => types::CommandResponse::ContextNodeEmbeddings { embeddings: r.embeddings.into_iter().map(|e| (e.node_hash, e.vector)).collect() },
        (Kind::ContextNodeVectorProjections, ContextResult::NodeVectorProjections(r)) => types::CommandResponse::ContextNodeVectorProjections { projections: r.projections.into_iter().map(|p| types::ContextNodeVectorProjection { node_hash: p.node_hash, vector: p.vector, embedding_model_hash: p.embedding_model_hash, summary_vector: p.summary_vector, summary_vector_same_as_node: p.summary_vector_same_as_node, summary_vector_valid_from_ms: p.summary_vector_valid_from_ms, summary_vector_model_hash: p.summary_vector_model_hash }).collect() },
        (Kind::ContextTraversedNodes, ContextResult::TraversedNodes(r)) => types::CommandResponse::ContextTraversedNodes { nodes: r.nodes.into_iter().map(|n| types::ContextTraversedNode { node_hash: n.node_hash, depth: n.depth, score: n.score }).collect(), children_dropped_before_scoring: usize::try_from(r.children_dropped_before_scoring).ok()? },
        (Kind::ContextSummaries, ContextResult::Summaries(r)) => types::CommandResponse::ContextSummaries { object_key: r.object_key, summaries: r.summaries.into_iter().map(context_summary_record_from_proto).collect() },
        (Kind::ContextSummaryVectors, ContextResult::SummaryVectors(r)) => types::CommandResponse::ContextSummaryVectors { vectors: r.vectors.into_iter().map(|v| types::ContextSummaryVector { node_hash: v.node_hash, vector: v.vector, embedding_model_hash: v.embedding_model_hash }).collect() },
        (Kind::ContextCompressionEvents, ContextResult::CompressionEvents(r)) => types::CommandResponse::ContextCompressionEvents { object_key: r.object_key, events: r.events.into_iter().map(context_compression_event_record_from_proto).collect(), source_event_count: r.source_event_count, truncated_source_events: r.truncated_source_events },
        (Kind::ContextResourceBlobChunk, ContextResult::ResourceBlobChunk(r)) => types::CommandResponse::ContextResourceBlobChunk { payload_base64: r.payload_base64, total_size: r.total_size, eof: r.eof },
        (Kind::ContextNodeContext, ContextResult::NodeContext(r)) => types::CommandResponse::ContextNodeContext { node_exists: r.node_exists, node: r.node.map(context_node_record_from_proto), overall_summary_exists: r.overall_summary_exists, overall_summary: r.overall_summary.map(context_summary_record_from_proto), cold_window_summaries: r.cold_window_summaries.into_iter().map(context_compression_event_record_from_proto).collect() },
        _ => return None,
    })
}

/// The reverse of `types_command_response_to_sdk` for the context writes. Same refusal rule as
/// `context_response_from_sdk`: a kind/message mismatch, or a count that does not fit this
/// platform, is refused rather than guessed.
pub(crate) fn write_response_from_sdk(
    kind: v1::CommandResultKind,
    result: Option<v1::command_response::WriteResult>,
) -> Option<types::CommandResponse> {
    use v1::command_response::WriteResult;
    use v1::CommandResultKind as Kind;
    Some(match (kind, result?) {
        (Kind::ContextObjectKey, WriteResult::ObjectKeyResult(r)) => types::CommandResponse::ContextObjectKey { object_key: r.object_key },
        (Kind::ContextExtractedEventWrite, WriteResult::ExtractedEventWrite(r)) => types::CommandResponse::ContextExtractedEventWrite {
            event_object_key: r.event_object_key,
            index_object_keys: r.index_object_keys,
            written_index_count: usize::try_from(r.written_index_count).ok()?,
        },
        (Kind::ContextResourceBlobUpload, WriteResult::ResourceBlobUpload(r)) => types::CommandResponse::ContextResourceBlobUpload { upload_token: r.upload_token, bytes_total: r.bytes_total },
        (Kind::ContextResourceBlobCommitted, WriteResult::ResourceBlobCommitted(r)) => types::CommandResponse::ContextResourceBlobCommitted { uri: r.uri, size_bytes: r.size_bytes, content_hash: r.content_hash },
        (Kind::ContextResourceBlobSwept, WriteResult::ResourceBlobSwept(r)) => types::CommandResponse::ContextResourceBlobSwept { scanned: r.scanned, deleted: r.deleted },
        _ => return None,
    })
}

fn sdk_integer_response(value: i64, kind: v1::CommandResultKind) -> v1::CommandResponse {
    v1::CommandResponse {
        status: Some(types_status_to_sdk(types::Status::ok())),
        count: value.max(0) as u64,
        integer: Some(value),
        result_kind: kind as i32,
        ..Default::default()
    }
}

fn types_status_to_sdk(status: types::Status) -> v1::Status {
    v1::Status {
        ok: status.ok,
        code: status.code,
        message: status.message,
    }
}

fn error_status(code: impl Into<String>, message: impl Into<String>) -> v1::Status {
    types_status_to_sdk(types::Status::error(code, message))
}

fn stable_hash(value: &str) -> u64 {
    crate::client::stable_key_hash(value)
}

fn table_to_sdk_topology(
    client: &TemporalStoreClient,
    table: &TemporalStoreTable,
) -> v1::TableTopology {
    let options = table.options();
    let cache = client.topology_cache_report();
    let mut shards = Vec::new();
    for index in 0..options.shard_count {
        let shard_id = options.first_shard_id.saturating_add(index);
        let route = cache.routes.iter().find(|route| route.shard_id == shard_id);
        shards.push(v1::ShardTopology {
            shard_id,
            primary: route.and_then(|route| sdk_endpoint_from_addr(&route.primary_addr)),
            replicas: Vec::new(),
            load_generation: route
                .map(|route| route.topology_version)
                .unwrap_or_default(),
            lifecycle_state: "serving".to_string(),
        });
    }
    v1::TableTopology {
        namespace_name: table.namespace().to_string(),
        table_name: table.table_name().to_string(),
        state: "serving".to_string(),
        readonly: false,
        write_disabled: false,
        drop_percent: options.drop_percent as u32,
        topology_version: cache.max_topology_version,
        shards,
    }
}

fn sdk_endpoint_from_addr(addr: &str) -> Option<v1::ServerEndpoint> {
    let (host, port) = addr.rsplit_once(':')?;
    Some(v1::ServerEndpoint {
        server_id: addr.to_string(),
        host: host.to_string(),
        port: port.parse::<u32>().unwrap_or_default(),
        location: String::new(),
    })
}

fn split_table_key(key: &str) -> Option<(String, String)> {
    key.split_once('/')
        .or_else(|| key.split_once('.'))
        .map(|(namespace, table_name)| (namespace.to_string(), table_name.to_string()))
}

fn client_error_execute_response(err: ClientError) -> types::ExecuteResponse {
    types::ExecuteResponse {
        status: client_error_status(err),
        response: types::CommandResponse::Empty,
    }
}

fn client_error_status_to_sdk(err: ClientError) -> v1::Status {
    types_status_to_sdk(client_error_status(err))
}

fn client_error_status(err: ClientError) -> types::Status {
    let code = client_error_code(&err);
    types::Status::error(code, err.to_string())
}

pub(crate) fn client_error_code(err: &ClientError) -> &'static str {
    match err {
        ClientError::Http(_) => "http_error",
        ClientError::Status(_) => "status_error",
        ClientError::InvalidRequest(_) => "invalid_request",
        ClientError::UnexpectedResponse { .. } => "unexpected_response",
        // Distinct on purpose: the caller has to be able to tell a write that provably did not
        // apply from one that may have. Retrying the first is free; retrying the second is how
        // a write gets applied twice.
        ClientError::WriteOutcomeUnknown(_) => "write_outcome_unknown",
        ClientError::WriteNotStarted(_) => "raft_write_not_started",
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn shared_aggregate_lowers_to_the_existing_commands_in_order() {
        use super::*;
        use v1::shared_feature_aggregate_request::{Indexed, Keys, Projection, Windows};
        let window = |start_ms, count| v1::FeatureAggregateWindow { start_ms, end_ms: 100, count };
        let request = |projection, protobuf_values| v1::SharedFeatureAggregateRequest {
            shard_id: 7,
            aggregator: "sum".to_owned(),
            projection: Some(projection),
            protobuf_values,
            ..Default::default()
        };
        let keys = sdk_shared_feature_aggregate_request_to_types(request(
            Projection::Keys(Keys {
                keys: vec!["b".into(), "a".into()],
                window: Some(window(1, Some(0))),
            }),
            false,
        )).unwrap();
        assert_eq!(keys.shard_id, 7);
        assert!(matches!(&keys.commands[..], [
            types::Command::FeatureAggQuery { key: first, count: Some(0), .. },
            types::Command::FeatureAggQuery { key: second, count: Some(0), .. },
        ] if first == "b" && second == "a"));

        let windows = sdk_shared_feature_aggregate_request_to_types(request(
            Projection::Windows(Windows {
                key: "a".into(),
                windows: vec![window(4, None), window(0, Some(0))],
            }),
            true,
        )).unwrap();
        assert!(matches!(&windows.commands[..], [
            types::Command::FeatureProtoAggQuery { start_ms: 4, count: None, .. },
            types::Command::FeatureProtoAggQuery { start_ms: 0, count: Some(0), .. },
        ]));

        let indexed = |rows| request(Projection::Indexed(Indexed {
            keys: vec!["a".into(), "b".into()],
            windows: vec![window(4, None), window(0, Some(0))],
            rows,
        }), true);
        let decoded = sdk_shared_feature_aggregate_request_to_types(indexed(vec![1, 0, 0, 1, 1, 0])).unwrap();
        assert!(matches!(&decoded.commands[..], [
            types::Command::FeatureProtoAggQuery { key: first, start_ms: 4, count: None, .. },
            types::Command::FeatureProtoAggQuery { key: second, start_ms: 0, count: Some(0), .. },
            types::Command::FeatureProtoAggQuery { key: third, start_ms: 4, count: None, .. },
        ] if first == "b" && second == "a" && third == "b"));
        for rows in [vec![0], vec![2, 0], vec![0, 2]] {
            assert!(matches!(sdk_shared_feature_aggregate_request_to_types(indexed(rows)),
                Err(error) if error.code() == tonic::Code::InvalidArgument));
        }
    }

    use tonic::Request;

    use crate::engine::TemporalEngine;
    use matrixcache::MultiLayerCache;

    use super::v1::{
        temporal_store_service_client::TemporalStoreServiceClient,
        temporal_store_service_server::TemporalStoreService, BatchExecuteRequest,
        ClientPreflightRequest, Command, ExecuteRequest, OpenTableRequest, SyncTopologyRequest,
    };
    use super::*;

    #[test]
    fn packed_hash_ack_preserves_partial_write_errors() {
        let success = shared_hash_ack_response(
            types::BatchWriteResponse {
                status: types::Status::ok(),
                applied: 3,
                errors: Vec::new(),
            },
            3,
        );
        assert_eq!(success.acknowledged_count, Some(3));
        assert!(success.responses.is_empty());

        let partial = shared_hash_ack_response(
            types::BatchWriteResponse {
                status: types::Status::ok(),
                applied: 2,
                errors: vec![types::BatchWriteError {
                    index: 1,
                    status: types::Status::error("invalid_key", "test failure"),
                }],
            },
            3,
        );
        assert_eq!(partial.acknowledged_count, None);
        assert!(partial.status.unwrap().ok);
        assert_eq!(partial.responses.len(), 3);
        assert_eq!(partial.responses[1].status.as_ref().unwrap().code, "invalid_key");
        assert!(partial.responses[0].status.as_ref().unwrap().ok);
        assert!(partial.responses[2].status.as_ref().unwrap().ok);
    }


    #[test]
    fn binary_responses_preserve_empty_and_missing_values() {
        for (value, present) in [(None, false), (Some(vec![]), true)] {
            let response = types_command_response_to_sdk(types::CommandResponse::Bytes { value });
            assert_eq!(response.value_present, Some(present));
            assert!(response.value.is_empty());
        }
        let mut values = vec![None; 10];
        values[0] = Some(vec![]);
        values[2] = Some(vec![0, 255]);
        values[9] = Some(vec![]);
        let response = types_command_response_to_sdk(types::CommandResponse::Values { values });
        assert_eq!(response.values_present, Some(vec![5, 2]));
        assert!(response.values[0].is_empty());
        assert_eq!(response.values[2], vec![0, 255]);
        let empty_projection = types_command_response_to_sdk(types::CommandResponse::Values {
            values: Vec::new(),
        });
        assert_eq!(empty_projection.values_present, Some(vec![]));
        let response = types_command_response_to_sdk(types::CommandResponse::HashEntries {
            entries: vec![("empty".into(), vec![]), ("other".into(), vec![255])],
        });
        assert_eq!(response.entry_names, ["empty", "other"]);
        assert_eq!(response.values, [vec![], vec![255]]);
    }

    #[test]
    fn integer_responses_preserve_negative_values() {
        for (input, expected) in [
            (types::CommandResponse::Integer { value: -2 }, -2),
            (types::CommandResponse::Aggregate { value: -4 }, -4),
        ] {
            let response = types_command_response_to_sdk(input);
            assert_eq!(response.integer, Some(expected));
            assert_eq!(response.count, 0);
        }
    }

    #[test]
    fn generated_sdk_bindings_cover_required_client_surface() {
        let execute = ExecuteRequest {
            shard_id: 7,
            trace_id: 42,
            load_version: None,
            command: Some(Command {
                kind: Some(super::v1::command::Kind::StringGet(super::v1::StringGet {
                    key: "sdk-key".to_string(),
                })),
            }),
        };
        assert_eq!(execute.shard_id, 7);
        assert!(execute.command.is_some());

        let batch = BatchExecuteRequest {
            shard_id: 7,
            trace_id: 43,
            load_version: None,
            commands: vec![execute.command.expect("command")],
        };
        assert_eq!(batch.commands.len(), 1);

        let open = OpenTableRequest {
            namespace_name: "default".to_string(),
            table_name: "table".to_string(),
            local_location: "local".to_string(),
        };
        assert_eq!(open.table_name, "table");

        let sync = SyncTopologyRequest {
            table_keys: vec!["default.table".to_string()],
            min_topology_version: 3,
            deadline_ms: 200,
        };
        assert_eq!(sync.deadline_ms, 200);

        let preflight = ClientPreflightRequest {
            include_routes: true,
            include_backend_failures: true,
        };
        assert!(preflight.include_backend_failures);

        let _client_type =
            std::any::type_name::<TemporalStoreServiceClient<tonic::transport::Channel>>();
        let _server_trait = std::any::type_name::<dyn TemporalStoreService<
            NegotiateCacheUploadStream = <TemporalStoreTonicAdapter as TemporalStoreService>::NegotiateCacheUploadStream,
            BatchReadStringChunksStream = std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<v1::StringReadChunk, TonicStatus>> + Send>>,
        >>();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tonic_adapter_delegates_execute_to_engine_path() {
        let engine = TemporalEngine::new(MultiLayerCache::default());
        engine.load_shard(1);
        let adapter = TemporalStoreTonicAdapter::new(engine).with_point_operation_slots(1);
        let set = ExecuteRequest {
            shard_id: 1,
            trace_id: 10,
            load_version: None,
            command: Some(Command {
                kind: Some(v1::command::Kind::StringSet(v1::StringSet {
                    key: "sdk-adapter-key".to_string(),
                    value: b"value".to_vec(),
                    ttl_ms: 0,
                })),
            }),
        };
        let set_response = adapter
            .execute(Request::new(set.clone()))
            .await
            .expect("set response")
            .into_inner();
        assert!(set_response.status.expect("status").ok);

        let get = ExecuteRequest {
            shard_id: 1,
            trace_id: 11,
            load_version: None,
            command: Some(Command {
                kind: Some(v1::command::Kind::StringGet(v1::StringGet {
                    key: "sdk-adapter-key".to_string(),
                })),
            }),
        };
        let get_response = adapter
            .execute(Request::new(get.clone()))
            .await
            .expect("get response")
            .into_inner();
        assert_eq!(get_response.response.expect("response").value, b"value");
        let small_group = BatchExecuteRequest {
            shard_id: 1,
            commands: vec![set.command.clone().unwrap(); 4],
            ..Default::default()
        };
        let group = adapter.batch_execute(Request::new(small_group.clone())).await.unwrap().into_inner();
        assert!(group.status.unwrap().ok);
        assert_eq!(group.responses.len(), 4);
        assert!(group.responses.into_iter().all(|r| r.status.unwrap().ok));
        let _busy = adapter.point_read_slots.as_ref().unwrap().try_acquire().unwrap();
        let queued = adapter.batch_execute(Request::new(small_group)).await.unwrap().into_inner();
        assert!(queued.status.unwrap().ok);
        assert_eq!(queued.responses.len(), 4);
        assert!(queued.responses.into_iter().all(|r| r.status.unwrap().ok));
        let write = adapter.execute(Request::new(set)).await.unwrap().into_inner();
        assert!(write.status.unwrap().ok);
        let fallback = adapter.execute(Request::new(get)).await.unwrap().into_inner();
        assert_eq!(fallback.response.expect("response").value, b"value");
    }

    #[tokio::test]
    async fn tonic_adapter_delegates_batch_execute_to_engine_path() {
        let engine = TemporalEngine::new(MultiLayerCache::default());
        engine.load_shard(1);
        let adapter = TemporalStoreTonicAdapter::new(engine);
        let response = adapter
            .batch_execute(Request::new(BatchExecuteRequest {
                shard_id: 1,
                trace_id: 12,
                load_version: None,
                commands: vec![
                    Command {
                        kind: Some(v1::command::Kind::StringSet(v1::StringSet {
                            key: "sdk-batch-key".to_string(),
                            value: b"batch".to_vec(),
                            ttl_ms: 0,
                        })),
                    },
                    Command {
                        kind: Some(v1::command::Kind::StringGet(v1::StringGet {
                            key: "sdk-batch-key".to_string(),
                        })),
                    },
                ],
            }))
            .await
            .expect("batch response")
            .into_inner();
        assert!(response.status.expect("status").ok);
        assert_eq!(response.responses.len(), 2);
        assert_eq!(response.responses[1].value, b"batch");
    }

    #[tokio::test]
    async fn tonic_adapter_exposes_client_open_sync_and_preflight_paths() {
        let client = TemporalStoreClient::with_options(crate::ClientOptions {
            default_shard_id: 9,
            ..crate::ClientOptions::proxy("127.0.0.1:1")
        });
        client.insert_cached_route_for_test(1, "127.0.0.1:19009");
        let adapter = TemporalStoreTonicAdapter::new(client);

        let open = adapter
            .open_table(Request::new(OpenTableRequest {
                namespace_name: "default".to_string(),
                table_name: "sdk_table".to_string(),
                local_location: "local".to_string(),
            }))
            .await
            .expect("open table")
            .into_inner();
        assert!(open.status.expect("open status").ok);
        let topology = open.topology.expect("open topology");
        assert_eq!(topology.namespace_name, "default");
        assert_eq!(topology.table_name, "sdk_table");
        assert_eq!(topology.shards[0].shard_id, 1);
        assert_eq!(
            topology.shards[0]
                .primary
                .as_ref()
                .expect("primary endpoint")
                .port,
            19009
        );

        let sync = adapter
            .sync_topology(Request::new(SyncTopologyRequest {
                table_keys: vec!["default/sdk_table".to_string()],
                min_topology_version: 0,
                deadline_ms: 100,
            }))
            .await
            .expect("sync topology")
            .into_inner();
        assert!(sync.status.expect("sync status").ok);
        assert_eq!(sync.topologies.len(), 1);

        let preflight = adapter
            .get_client_preflight(Request::new(ClientPreflightRequest {
                include_routes: true,
                include_backend_failures: true,
            }))
            .await
            .expect("client preflight")
            .into_inner();
        assert_eq!(preflight.route_cache_entries, 1);
        assert_eq!(preflight.table_cache_entries, 1);
    }
}

#[cfg(test)]
#[path = "sdk_window_reduce_wire_tests.rs"]
mod window_reduce_wire_tests;

#[cfg(test)]
#[path = "sdk_window_reduce_rank_wire_tests.rs"]
mod window_reduce_rank_wire_tests;
