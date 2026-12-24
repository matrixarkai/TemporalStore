// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::{sdk_batch_reply, types, v1, CacheUploadCommit, TemporalStoreTonicAdapter, TonicStatus};
use std::collections::HashSet;
use tonic::Streaming;
use tokio::sync::mpsc;

const CHUNK_BYTES: usize = 512 * 1024;
const MAX_BATCH_BYTES: usize = 40 * 1024 * 1024;
const MAX_ROWS: usize = 256;

type Reply = Result<v1::CacheUploadResponse, TonicStatus>;

struct Row {
    insert: v1::cache_upload_frame::Insert,
    value: Option<Vec<u8>>,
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
    let mut inline = Vec::new();
    let rows = offer.rows.into_iter().enumerate().map(|(index, row)| {
        let insert = row.insert.expect("validated row");
        let value = (insert.value_bytes == 0).then(Vec::new);
        if row.inline_value && value.is_none() {
            inline.push(index);
        }
        Row { insert, value }
    }).collect();
    Ok(ValidatedOffer { route, rows, inline })
}

struct ValidatedOffer {
    route: v1::cache_upload_frame::Route,
    rows: Vec<Row>,
    inline: Vec<usize>,
}

async fn receive_payloads(
    stream: &mut Streaming<v1::CacheUploadRequest>,
    rows: &mut [Row],
    positions: impl IntoIterator<Item = usize>,
) -> Result<(), TonicStatus> {
    use v1::cache_upload_request::Part;
    for index in positions {
        let row = &mut rows[index];
        let length = row.insert.value_bytes as usize;
        let mut value = Vec::new();
        while value.len() < length {
            let Some(Part::Payload(payload)) = stream.message().await?.and_then(|frame| frame.part) else {
                return Err(TonicStatus::invalid_argument("incomplete cache upload payload"));
            };
            if payload.row_index as usize != index
                || payload.data.len() != (length - value.len()).min(CHUNK_BYTES)
            {
                return Err(TonicStatus::invalid_argument("invalid cache upload fragment"));
            }
            if value.is_empty() {
                value.reserve_exact(length);
            }
            value.extend_from_slice(&payload.data);
        }
        row.value = Some(value);
    }
    Ok(())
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
    let ValidatedOffer { route, mut rows, inline } = validate_offer(offer)?;
    let mut upload = crate::wal_proto::observe_cache_upload();
    receive_payloads(&mut stream, &mut rows, inline).await?;
    loop {
        let omitted: Vec<_> = rows.iter().enumerate()
            .filter_map(|(index, row)| row.value.is_none().then_some(index))
            .collect();
        let commands = rows.iter_mut().map(|row| types::Command::StringSetConditional {
            key: std::mem::take(&mut row.insert.key),
            value: row.value.take().unwrap_or_default(),
            ttl_ms: row.insert.ttl_ms,
            condition: types::StringSetCondition::IfNotExists,
            return_old: false,
            keep_ttl: false,
        }).collect();
        let executor = adapter.executor.clone();
        let request = types::BatchExecuteRequest { shard_id: route.shard_id, commands };
        let (attempt, omitted, upload_activity) = tokio::task::spawn_blocking(move || {
            let attempt = executor.commit_cache_upload_sdk(request, route.load_version, omitted.clone());
            (attempt, omitted, upload)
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
                for (index, (row, command)) in rows.iter_mut().zip(request.commands).enumerate() {
                    let types::Command::StringSetConditional { key, value, .. } = command else {
                        unreachable!("cache upload uses conditional string inserts");
                    };
                    row.insert.key = key;
                    if omitted.binary_search(&index).is_err() {
                        row.value = Some(value);
                    }
                }
                let part = cache_upload_response::Part::NeedValues(cache_upload_response::NeedValues {
                    row_indexes: indexes.iter().map(|&index| index as u32).collect(),
                });
                replies.send(Ok(v1::CacheUploadResponse { part: Some(part) })).await
                    .map_err(|_| TonicStatus::cancelled("cache upload response closed"))?;
                receive_payloads(&mut stream, &mut rows, indexes).await?;
            }
        }
    }
}
