// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::{collections::HashSet, time::Duration};

use bytes::Bytes;
use futures_util::{stream, StreamExt};
use tokio::sync::mpsc;
use tonic::{transport::Channel, Request, Status};

use super::{
    cache_upload::{CHUNK_BYTES, MAX_BATCH_BYTES, MAX_ROWS},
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
    let mut supplied: Vec<_> = rows
        .iter()
        .map(|row| row.inline || row.value.is_empty())
        .collect();
    let initial = payloads(
        rows,
        supplied
            .iter()
            .enumerate()
            .filter_map(|(i, sent)| sent.then_some(i)),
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
                let indexes: Vec<_> = needed.row_indexes.into_iter().map(|i| i as usize).collect();
                if indexes.is_empty()
                    || indexes.windows(2).any(|pair| pair[0] >= pair[1])
                    || indexes
                        .iter()
                        .any(|&i| supplied.get(i).copied() != Some(false))
                {
                    return Err(Status::internal(
                        "invalid negotiated cache upload payload request",
                    ));
                }
                for &index in &indexes {
                    supplied[index] = true;
                }
                send.send(payloads(rows, indexes))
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
    indexes: impl IntoIterator<Item = usize>,
) -> Vec<v1::CacheUploadRequest> {
    let mut frames = Vec::new();
    for index in indexes {
        let value = &rows[index].value;
        for start in (0..value.len()).step_by(CHUNK_BYTES) {
            frames.push(v1::CacheUploadRequest {
                part: Some(Part::Payload(Payload {
                    row_index: index as u32,
                    data: value.slice(start..(start + CHUNK_BYTES).min(value.len())),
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
    let rows = [
        CacheUploadRow {
            key: "inline".to_owned(),
            value: Bytes::from_static(b"inline value"),
            ttl_ms: None,
            inline: true,
        },
        CacheUploadRow {
            key: "repair".to_owned(),
            value: Bytes::from(vec![87; CHUNK_BYTES + 17]),
            ttl_ms: None,
            inline: false,
        },
        CacheUploadRow {
            key: "empty".to_owned(),
            value: Bytes::new(),
            ttl_ms: None,
            inline: false,
        },
    ];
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
        [1, 1, 1]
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
