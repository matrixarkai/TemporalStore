// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::{collections::HashSet, time::Duration};

use bytes::Bytes;
use futures_util::{stream, StreamExt};
use tokio::sync::mpsc;
use tonic::{transport::Channel, Request, Status};

use super::{
    cache_upload::{CHUNK_BYTES, MAX_BATCH_BYTES, MAX_ROWS, MAX_WHOLE_ROW_BYTES},
    v1::{
        self,
        cache_upload_frame::{Insert, Route},
        cache_upload_request::{Offer, Part, Payload, Row},
        cache_upload_response,
        temporal_store_service_client::TemporalStoreServiceClient,
    },
};

/// A conditional cache insert in a negotiated write to one shard.
pub struct CacheUploadRow {
    pub key: String,
    pub value: Bytes,
    pub ttl_ms: Option<u64>,
    /// Send this value with the offer. Set to false for a key likely already cached.
    /// The server may still ask for its value on the same RPC.
    pub inline: bool,
}

/// Insert cache rows using one bidirectional RPC. Values use reference-counted
/// slices until the gRPC codec serializes them. This method does not retry writes.
pub async fn upload_cache_rows(
    client: &mut TemporalStoreServiceClient<Channel>,
    route: Route,
    rows: &[CacheUploadRow],
    timeout: Duration,
) -> Result<v1::BatchExecuteResponse, Status> {
    // Opt in only against a server configured to accept whole rows.
    let whole_rows = crate::env_flag::env_bool("TS_KV_CACHE_UPLOAD_WHOLE_ROW", false);
    upload_cache_rows_with_frames(client, route, rows, timeout, whole_rows).await
}

async fn upload_cache_rows_with_frames(
    client: &mut TemporalStoreServiceClient<Channel>,
    route: Route,
    rows: &[CacheUploadRow],
    timeout: Duration,
    whole_rows: bool,
) -> Result<v1::BatchExecuteResponse, Status> {
    if rows.is_empty() || rows.len() > MAX_ROWS {
        return Err(Status::invalid_argument("invalid cache upload row count"));
    }
    let mut keys = HashSet::with_capacity(rows.len());
    let mut bytes = 0usize;
    for row in rows {
        if !keys.insert(row.key.as_str()) {
            return Err(Status::invalid_argument("duplicate cache upload key"));
        }
        bytes = bytes
            .saturating_add(row.key.len())
            .saturating_add(row.value.len());
        if bytes > MAX_BATCH_BYTES {
            return Err(Status::resource_exhausted("cache upload is too large"));
        }
    }
    drop(keys);

    let offer = v1::CacheUploadRequest {
        part: Some(Part::Offer(Offer {
            route: Some(route),
            rows: rows
                .iter()
                .map(|row| Row {
                    insert: Some(Insert {
                        key: row.key.clone(),
                        ttl_ms: row.ttl_ms,
                        value_bytes: row.value.len() as u32,
                    }),
                    inline_value: row.inline,
                })
                .collect(),
        })),
    };
    let mut supplied_rows = [false; MAX_ROWS];
    let supplied = &mut supplied_rows[..rows.len()];
    for (sent, row) in supplied.iter_mut().zip(rows) {
        *sent = row.inline || row.value.is_empty();
    }
    let initial = payloads(
        rows,
        supplied
            .iter()
            .enumerate()
            .filter_map(|(i, sent)| sent.then_some(i)),
        whole_rows,
    );
    let (send, receive) = mpsc::channel::<Vec<v1::CacheUploadRequest>>(1);
    let repairs = stream::unfold(receive, |mut receive| async {
        receive
            .recv()
            .await
            .map(|frames| (stream::iter(frames), receive))
    })
    .flatten();
    let frames = stream::iter(std::iter::once(offer).chain(initial)).chain(repairs);
    let mut request = Request::new(frames);
    request.set_timeout(timeout);
    let mut response = client.negotiate_cache_upload(request).await?.into_inner();

    while let Some(message) = response.message().await? {
        match message.part {
            Some(cache_upload_response::Part::NeedValues(needed)) => {
                let indexes = needed.row_indexes;
                if indexes.is_empty()
                    || indexes.windows(2).any(|pair| pair[0] >= pair[1])
                    || indexes
                        .iter()
                        .any(|&i| supplied.get(i as usize).copied() != Some(false))
                {
                    return Err(Status::internal(
                        "invalid negotiated cache upload payload request",
                    ));
                }
                for &index in &indexes {
                    supplied[index as usize] = true;
                }
                let frames = payloads(rows, indexes.iter().map(|&index| index as usize), whole_rows);
                send.send(frames)
                    .await
                    .map_err(|_| Status::internal("negotiated cache upload request closed"))?;
            }
            Some(cache_upload_response::Part::Result(result)) => {
                drop(send);
                if response.message().await?.is_some() {
                    return Err(Status::internal(
                        "extra response after negotiated cache upload result",
                    ));
                }
                return Ok(result);
            }
            None => return Err(Status::internal("invalid negotiated cache upload response")),
        }
    }
    Err(Status::internal("missing negotiated cache upload result"))
}

fn payloads(
    rows: &[CacheUploadRow],
    indexes: impl Iterator<Item = usize> + Clone,
    whole_rows: bool,
) -> Vec<v1::CacheUploadRequest> {
    let frame_bytes = |length| {
        if whole_rows && length == MAX_WHOLE_ROW_BYTES { length } else { CHUNK_BYTES }
    };
    let frame_count = indexes
        .clone()
        .map(|index| {
            let length = rows[index].value.len();
            length.div_ceil(frame_bytes(length))
        })
        .sum();
    let mut frames = Vec::with_capacity(frame_count);
    for index in indexes {
        let value = &rows[index].value;
        let fragment = frame_bytes(value.len());
        for start in (0..value.len()).step_by(fragment) {
            frames.push(v1::CacheUploadRequest {
                part: Some(Part::Payload(Payload {
                    row_index: index as u32,
                    data: value.slice(start..(start + fragment).min(value.len())),
                })),
            });
        }
    }
    frames
}

#[cfg(test)]
#[tokio::test]
async fn cache_upload_repairs_an_omitted_value_on_one_rpc() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use tonic::transport::{server::TcpIncoming, Server};

    use super::TemporalStoreTonicAdapter;
    use crate::engine::TemporalEngine;
    use v1::temporal_store_service_server::TemporalStoreServiceServer;

    let directory = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 << 20,
        directory.path().join("cache"),
        directory.path().join("blocks"),
        directory.path().join("indexes"),
    );
    engine.load_shard(1);
    let whole_rows = crate::env_flag::env_bool("TS_KV_CACHE_UPLOAD_WHOLE_ROW", false);
    // The explicit 0 and 1 runs use the same large payloads for both copy paths.
    let large_rows = std::env::var_os("TS_KV_CACHE_UPLOAD_PIPELINE").is_some();
    let row_length = if large_rows { 4 * MAX_WHOLE_ROW_BYTES } else { MAX_WHOLE_ROW_BYTES };
    use crate::control::{Config, SetConfigRequest};
    let status = engine.set_config(SetConfigRequest {
        shard_id: 1,
        config: Config {
            version: 2,
            async_storage: true,
            ..Config::default()
        },
    });
    assert!(status.ok, "{status:?}");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let rpc_count = Arc::new(AtomicUsize::new(0));
    let server_count = rpc_count.clone();
    let service = TemporalStoreServiceServer::with_interceptor(
        TemporalStoreTonicAdapter::new(engine),
        move |request: Request<()>| {
            server_count.fetch_add(1, Ordering::Relaxed);
            Ok(request)
        },
    );
    let worker = tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpIncoming::from_listener(listener, true, None).unwrap()),
    );
    let mut client = TemporalStoreServiceClient::connect(format!("http://{address}"))
        .await
        .unwrap();
    let mut rows = Vec::with_capacity(MAX_ROWS);
    rows.push(CacheUploadRow {
        key: "inline".to_owned(),
        value: if whole_rows || large_rows { Bytes::from(vec![72; row_length]) } else { Bytes::from_static(b"inline value") },
        ttl_ms: None,
        inline: true,
    });
    rows.push(CacheUploadRow {
        key: "inline-next".to_owned(),
        value: Bytes::from(vec![73; if whole_rows || large_rows { row_length } else { CHUNK_BYTES }]),
        ttl_ms: None,
        inline: true,
    });
    rows.extend((2..MAX_ROWS - 2).map(|index| CacheUploadRow {
        key: format!("empty-{index}"),
        value: Bytes::new(),
        ttl_ms: None,
        // Empty rows need no fragment under either offer flag.
        inline: index % 2 == 0,
    }));
    rows.push(CacheUploadRow {
        key: "repair-first".to_owned(),
        value: Bytes::from(vec![86; if whole_rows || large_rows { row_length } else { CHUNK_BYTES }]),
        ttl_ms: None,
        inline: false,
    });
    // Exercise repair of the last legal index in the supplied-row table.
    rows.push(CacheUploadRow {
        key: "repair".to_owned(),
        value: Bytes::from(vec![87; if whole_rows || large_rows { row_length } else { CHUNK_BYTES + 17 }]),
        ttl_ms: None,
        inline: false,
    });
    let result = upload_cache_rows(
        &mut client,
        Route {
            shard_id: 1,
            load_version: None,
        },
        &rows,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(rpc_count.load(Ordering::Relaxed), 1);
    assert!(result.status.unwrap().ok);
    assert_eq!(
        result
            .responses
            .iter()
            .map(|row| row.count)
            .collect::<Vec<_>>(),
        vec![1; MAX_ROWS]
    );
    for row in &rows {
        let reply = client
            .execute(v1::ExecuteRequest {
                shard_id: 1,
                command: Some(v1::Command {
                    kind: Some(v1::command::Kind::StringGet(v1::StringGet {
                        key: row.key.clone(),
                    })),
                }),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(reply.status.unwrap().ok);
        assert_eq!(reply.response.unwrap().value.as_slice(), row.value.as_ref());
    }
    worker.abort();
}
