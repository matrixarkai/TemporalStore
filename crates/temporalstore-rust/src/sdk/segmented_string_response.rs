// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{BufMut, Bytes, BytesMut};
use http_body::{Body, Frame};
use prost::encoding::{self, WireType};
use prost::Message;
use tonic::body::{self, BoxBody};
use tonic::codegen::{http, BoxFuture, Service};
use tonic::server::NamedService;
use tonic::Status;

use super::v1::RetainedStringBatchResponse;

const STRING_READ_PATH: &str = "/temporalstore.v1.TemporalStoreService/BatchReadStrings";
const MIN_SEGMENTED_RESPONSE_BYTES: usize = 256 * 1024;

#[derive(Clone, Copy)]
pub(super) struct SegmentedLimit(usize);

#[derive(Clone)]
pub(super) struct Segments(Vec<Bytes>);

pub(super) fn encode(
    response: &RetainedStringBatchResponse,
    limit: SegmentedLimit,
) -> Option<Segments> {
    let encoded_len = response.encoded_len();
    if encoded_len < MIN_SEGMENTED_RESPONSE_BYTES || encoded_len > limit.0 {
        return None;
    }
    let mut chunks = Vec::with_capacity(response.responses.len().saturating_mul(2) + 1);
    let mut metadata = BytesMut::with_capacity(128);
    // One uncompressed gRPC message can span multiple HTTP/2 DATA frames.
    metadata.put_u8(0);
    metadata.put_u32(u32::try_from(encoded_len).ok()?);
    if let Some(status) = response.status.as_ref() {
        encoding::message::encode(1, status, &mut metadata);
    }
    for row in &response.responses {
        encoding::encode_key(2, WireType::LengthDelimited, &mut metadata);
        encoding::encode_varint(row.encoded_len() as u64, &mut metadata);
        if let Some(status) = row.status.as_ref() {
            encoding::message::encode(1, status, &mut metadata);
        }
        if !row.value.is_empty() {
            encoding::encode_key(2, WireType::LengthDelimited, &mut metadata);
            encoding::encode_varint(row.value.len() as u64, &mut metadata);
            chunks.push(metadata.split().freeze());
            chunks.push(row.value.clone());
        }
        if let Some(present) = row.value_present {
            encoding::bool::encode(19, &present, &mut metadata);
        }
        if row.result_kind != 0 {
            encoding::int32::encode(23, &row.result_kind, &mut metadata);
        }
    }
    if !metadata.is_empty() {
        chunks.push(metadata.freeze());
    }
    debug_assert_eq!(
        chunks.iter().map(Bytes::len).sum::<usize>(),
        5 + encoded_len
    );
    Some(Segments(chunks))
}

struct SegmentedBody {
    chunks: std::vec::IntoIter<Bytes>,
    sent_trailers: bool,
}

impl Body for SegmentedBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let body = self.get_mut();
        if let Some(chunk) = body.chunks.next() {
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        if std::mem::replace(&mut body.sent_trailers, true) {
            return Poll::Ready(None);
        }
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        Poll::Ready(Some(Ok(Frame::trailers(trailers))))
    }

    fn is_end_stream(&self) -> bool {
        self.sent_trailers
    }
}

#[derive(Clone)]
pub struct SegmentedStringReads<S> {
    service: S,
    limit: SegmentedLimit,
}

impl<S> SegmentedStringReads<S> {
    pub fn new(service: S, max_message_size: usize) -> Self {
        Self {
            service,
            limit: SegmentedLimit(max_message_size),
        }
    }
}

impl<S: NamedService> NamedService for SegmentedStringReads<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B, E: 'static> Service<http::Request<B>> for SegmentedStringReads<S>
where
    S: Service<
        http::Request<B>,
        Response = http::Response<BoxBody>,
        Error = E,
        Future = BoxFuture<http::Response<BoxBody>, E>,
    >,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.service.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        if request.uri().path() != STRING_READ_PATH {
            return self.service.call(request);
        }
        request.extensions_mut().insert(self.limit);
        let pending = self.service.call(request);
        Box::pin(async move {
            let mut response = pending.await?;
            if let Some(segments) = response.extensions_mut().remove::<Segments>() {
                let uses_compression = response
                    .headers()
                    .get("grpc-encoding")
                    .is_some_and(|encoding| encoding != "identity");
                if !uses_compression {
                    *response.body_mut() = body::boxed(SegmentedBody {
                        chunks: segments.0.into_iter(),
                        sent_trailers: false,
                    });
                }
            }
            Ok(response)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sdk::v1::{RetainedStringResponse, Status as RowStatus};

    #[test]
    fn segmented_frame_matches_prost_and_reuses_payload_storage() {
        let value = Bytes::from(vec![42; 1024 * 1024]);
        let response = RetainedStringBatchResponse {
            status: Some(RowStatus {
                ok: true,
                ..Default::default()
            }),
            responses: vec![
                RetainedStringResponse {
                    value: value.clone(),
                    value_present: Some(true),
                    result_kind: 2,
                    ..Default::default()
                },
                RetainedStringResponse {
                    value_present: Some(false),
                    ..Default::default()
                },
                RetainedStringResponse {
                    value_present: Some(true),
                    ..Default::default()
                },
            ],
        };
        let body = encode(&response, SegmentedLimit(2 * 1024 * 1024)).unwrap();
        assert!(body.0.iter().any(|chunk| chunk.as_ptr() == value.as_ptr()));
        let actual: Vec<u8> = body.0.into_iter().flatten().collect();
        assert_eq!(actual[0], 0);
        assert_eq!(
            u32::from_be_bytes(actual[1..5].try_into().unwrap()) as usize,
            response.encoded_len()
        );
        assert_eq!(actual[5..], response.encode_to_vec());
        assert!(encode(&response, SegmentedLimit(1024 * 1024)).is_none());
    }
}
