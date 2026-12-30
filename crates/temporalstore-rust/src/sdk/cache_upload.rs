// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::{sdk_batch_reply, types, v1, CacheUploadCommit, TemporalStoreTonicAdapter, TonicStatus};
use std::collections::HashSet;
use std::time::Instant;
use tonic::Streaming;
use tokio::sync::{mpsc, Semaphore};

pub(super) const CHUNK_BYTES: usize = 512 * 1024;
pub(super) const MAX_BATCH_BYTES: usize = 40 * 1024 * 1024;
pub(super) const MAX_ROWS: usize = 256;
pub(super) const MAX_WHOLE_ROW_BYTES: usize = 1024 * 1024;
const MIN_PIPELINED_ROW_BYTES: usize = 4 * 1024 * 1024;
static ROW_COPY_WORKERS: Semaphore = Semaphore::const_new(2);

type Reply = Result<v1::CacheUploadResponse, TonicStatus>;

struct Row {
    insert: v1::cache_upload_frame::Insert,
    value: Option<Vec<u8>>,
}

enum ReceivedValue {
    Ready(Vec<u8>),
    WholeFrame(bytes::Bytes),
}

async fn receive_row(
    stream: &mut Streaming<v1::CacheUploadRequest>,
    rows: &mut [Row],
    index: usize,
    whole_row_frames: bool,
    pipeline: bool,
    pending: &mut Option<(usize, bytes::Bytes)>,
) -> Result<(), TonicStatus> {
    let received = receive_value(
        stream,
        index,
        rows[index].insert.value_bytes as usize,
        whole_row_frames,
        pipeline,
    ).await?;
    finish_pending_row(rows, pending);
    match received {
        ReceivedValue::Ready(value) => rows[index].value = Some(value),
        ReceivedValue::WholeFrame(frame) => *pending = Some((index, frame)),
    }
    Ok(())
}

fn finish_pending_row(rows: &mut [Row], pending: &mut Option<(usize, bytes::Bytes)>) {
    if let Some((index, frame)) = pending.take() {
        rows[index].value = Some(frame.into());
    }
}

fn validate_offer(offer: v1::cache_upload_request::Offer) -> Result<ValidatedOffer, TonicStatus> {
    let route = offer.route.ok_or_else(|| TonicStatus::invalid_argument("missing cache upload route"))?;
    if offer.rows.is_empty() || offer.rows.len() > MAX_ROWS {
        return Err(TonicStatus::invalid_argument("invalid cache upload row count"));
    }
    let mut keys = HashSet::with_capacity(offer.rows.len());
    let mut total_bytes = 0usize;
    for row in &offer.rows {
        let insert = row.insert.as_ref()
            .ok_or_else(|| TonicStatus::invalid_argument("missing cache upload row"))?;
        if !keys.insert(insert.key.as_str()) {
            return Err(TonicStatus::invalid_argument("duplicate cache upload key"));
        }
        total_bytes = total_bytes.saturating_add(insert.key.len())
            .saturating_add(insert.value_bytes as usize);
        if total_bytes > MAX_BATCH_BYTES {
            return Err(TonicStatus::resource_exhausted("cache upload is too large"));
        }
    }
    let rows = offer.rows.into_iter().map(|row| {
        let insert = row.insert.expect("validated row");
        // An empty buffer reserves an inline value's slot until its fragments arrive.
        let value = (row.inline_value || insert.value_bytes == 0).then(Vec::new);
        Row { insert, value }
    }).collect();
    Ok(ValidatedOffer { route, rows })
}

struct ValidatedOffer {
    route: v1::cache_upload_frame::Route,
    rows: Vec<Row>,
}

async fn receive_fragment(
    stream: &mut Streaming<v1::CacheUploadRequest>,
    index: usize,
) -> Result<bytes::Bytes, TonicStatus> {
    use v1::cache_upload_request::Part;
    let Some(Part::Payload(payload)) = stream.message().await?.and_then(|frame| frame.part) else {
        return Err(TonicStatus::invalid_argument("incomplete cache upload payload"));
    };
    if payload.row_index as usize != index {
        return Err(TonicStatus::invalid_argument("invalid cache upload fragment"));
    }
    Ok(payload.data)
}

async fn receive_pipelined_row(
    stream: &mut Streaming<v1::CacheUploadRequest>,
    index: usize,
    length: usize,
    permit: tokio::sync::SemaphorePermit<'static>,
) -> Result<ReceivedValue, TonicStatus> {
    let (send, mut receive) = mpsc::channel::<bytes::Bytes>(4);
    let worker = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut value = Vec::with_capacity(length);
        while let Some(fragment) = receive.blocking_recv() {
            value.extend_from_slice(&fragment);
        }
        value
    });
    let mut remaining = length;
    while remaining != 0 {
        let payload = receive_fragment(stream, index).await?;
        if payload.len() != remaining.min(CHUNK_BYTES) {
            return Err(TonicStatus::invalid_argument("invalid cache upload fragment"));
        }
        remaining -= payload.len();
        send.send(payload).await
            .map_err(|_| TonicStatus::internal("cache upload copy worker closed"))?;
    }
    drop(send);
    worker.await.map(ReceivedValue::Ready)
        .map_err(|_| TonicStatus::internal("cache upload copy worker failed"))
}

async fn receive_value(
    stream: &mut Streaming<v1::CacheUploadRequest>,
    index: usize,
    length: usize,
    whole_row_frames: bool,
    pipeline: bool,
) -> Result<ReceivedValue, TonicStatus> {
    if pipeline && length >= MIN_PIPELINED_ROW_BYTES {
        if let Ok(permit) = ROW_COPY_WORKERS.try_acquire() {
            return receive_pipelined_row(stream, index, length, permit).await;
        }
    }
    let mut value = Vec::new();
    while value.len() < length {
        let payload = receive_fragment(stream, index).await?;
        let whole_row = whole_row_frames
            && value.is_empty()
            && length <= MAX_WHOLE_ROW_BYTES
            && payload.len() == length;
        if !whole_row && payload.len() != (length - value.len()).min(CHUNK_BYTES) {
            return Err(TonicStatus::invalid_argument("invalid cache upload fragment"));
        }
        if whole_row {
            // Receiving the next row can release Tonic's reference before conversion.
            return Ok(ReceivedValue::WholeFrame(payload));
        }
        if value.is_empty() {
            value.reserve_exact(length);
        }
        value.extend_from_slice(&payload);
    }
    Ok(ReceivedValue::Ready(value))
}

pub(super) async fn receive(
    adapter: &TemporalStoreTonicAdapter,
    mut stream: Streaming<v1::CacheUploadRequest>,
    replies: &mpsc::Sender<Reply>,
) -> Reply {
    use v1::{cache_upload_request, cache_upload_response};
    let Some(cache_upload_request::Part::Offer(offer)) =
        stream.message().await?.and_then(|frame| frame.part)
    else {
        return Err(TonicStatus::invalid_argument("missing cache upload offer"));
    };
    let ValidatedOffer { route, mut rows } = validate_offer(offer)?;
    let whole_row_frames = crate::env_flag::env_bool("TS_KV_CACHE_UPLOAD_WHOLE_ROW", false);
    let pipeline = crate::env_flag::env_bool("TS_KV_CACHE_UPLOAD_PIPELINE", false);
    let mut upload = crate::wal_proto::observe_cache_upload();
    let trace_phases = tracing::enabled!(target: "temporalstore::cache_upload", tracing::Level::DEBUG);
    let mut receive_started = trace_phases.then(Instant::now);
    let mut attempt_number = 1;
    let mut pending = None;
    for index in 0..rows.len() {
        let row = &rows[index];
        if row.value.is_some() && row.insert.value_bytes != 0 {
            receive_row(&mut stream, &mut rows, index, whole_row_frames, pipeline, &mut pending).await?;
        }
    }
    finish_pending_row(&mut rows, &mut pending);
    loop {
        let received = trace_phases.then(Instant::now);
        let omitted: Vec<_> = rows.iter().enumerate()
            .filter_map(|(index, row)| row.value.is_none().then_some(index))
            .collect();
        let commands = rows.iter_mut().map(|row| types::Command::StringSetConditional {
            key: std::mem::take(&mut row.insert.key),
            // Move the buffer while retaining whether the client supplied the row.
            value: row.value.as_mut().map(std::mem::take).unwrap_or_default(),
            ttl_ms: row.insert.ttl_ms,
            condition: types::StringSetCondition::IfNotExists,
            return_old: false,
            keep_ttl: false,
        }).collect();
        let executor = adapter.executor.clone();
        let request = types::BatchExecuteRequest { shard_id: route.shard_id, commands };
        let row_count = rows.len();
        let current_attempt = attempt_number;
        let queued = trace_phases.then(Instant::now);
        let (attempt, upload_activity) = tokio::task::spawn_blocking(move || {
            let started = trace_phases.then(Instant::now);
            let attempt = executor.commit_cache_upload_sdk(request, route.load_version, omitted);
            if let (Some(receive_started), Some(received), Some(queued), Some(started)) =
                (receive_started, received, queued, started)
            {
                tracing::debug!(
                    target: "temporalstore::cache_upload",
                    shard_id = route.shard_id,
                    rows = row_count,
                    attempt = current_attempt,
                    needs_values = matches!(&attempt, CacheUploadCommit::NeedValues { .. }),
                    receive_us = received.duration_since(receive_started).as_micros() as u64,
                    prepare_us = queued.duration_since(received).as_micros() as u64,
                    blocking_queue_us = started.duration_since(queued).as_micros() as u64,
                    commit_us = started.elapsed().as_micros() as u64,
                    "cache upload commit attempt"
                );
            }
            (attempt, upload)
        }).await.map_err(|_| TonicStatus::internal("cache upload commit failed"))?;
        upload = upload_activity;
        match attempt {
            CacheUploadCommit::Complete(result) => {
                drop(upload);
                return Ok(v1::CacheUploadResponse {
                    part: Some(cache_upload_response::Part::Result(sdk_batch_reply(result, None))),
                });
            }
            CacheUploadCommit::NeedValues { request, indexes } => {
                for (row, command) in rows.iter_mut().zip(request.commands) {
                    let types::Command::StringSetConditional { key, value, .. } = command else {
                        unreachable!("cache upload uses conditional string inserts");
                    };
                    row.insert.key = key;
                    if row.value.is_some() {
                        row.value = Some(value);
                    }
                }
                let part = cache_upload_response::Part::NeedValues(cache_upload_response::NeedValues {
                    row_indexes: indexes.iter().map(|&index| index as u32).collect(),
                });
                receive_started = trace_phases.then(Instant::now);
                attempt_number += 1;
                replies.send(Ok(v1::CacheUploadResponse { part: Some(part) })).await
                    .map_err(|_| TonicStatus::cancelled("cache upload response closed"))?;
                for index in indexes {
                    receive_row(&mut stream, &mut rows, index, whole_row_frames, pipeline, &mut pending).await?;
                }
                finish_pending_row(&mut rows, &mut pending);
            }
        }
    }
}
