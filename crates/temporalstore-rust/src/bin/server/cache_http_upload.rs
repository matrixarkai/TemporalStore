// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::{
    hash_lane_wire, write_stream_json, DataNodeRuntime, Status, StreamAction, StreamTransfer,
};
use prost::Message;
use std::collections::HashSet;
use std::io::{self, Read};
use temporalstore_rust::sdk::v1::cache_upload_request::Offer;
use temporalstore_rust::types::{BatchExecuteRequest, Command, StringSetCondition};

const MAX_BODY: usize = 40 * 1024 * 1024;
const MAX_OFFER: usize = 1024 * 1024;
const MAX_ROWS: usize = 256;

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

struct TransferReader<'a, 'b>(&'a mut StreamTransfer<'b>);

impl Read for TransferReader<'_, '_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.0.read_body(bytes)
    }
}

struct BodyReader<R> {
    source: R,
    remaining: usize,
}

impl<R: Read> BodyReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| invalid("cache upload is truncated"))?;
        self.source.read_exact(bytes)
    }

    fn field_size(&mut self, tag: u8) -> io::Result<usize> {
        let mut byte = [0];
        self.read(&mut byte)?;
        if byte[0] != tag {
            return Err(invalid("unexpected cache upload field"));
        }
        let mut size = 0usize;
        for shift in (0..28).step_by(7) {
            self.read(&mut byte)?;
            size |= usize::from(byte[0] & 127) << shift;
            if byte[0] < 128 {
                if size > self.remaining {
                    return Err(invalid("cache upload field exceeds its body"));
                }
                return Ok(size);
            }
        }
        Err(invalid("invalid cache upload field length"))
    }
}

fn parse(source: impl Read, remaining: usize) -> io::Result<(BatchExecuteRequest, u64)> {
    let mut reader = BodyReader { source, remaining };
    let length = reader.field_size(10)?;
    if length > MAX_OFFER {
        return Err(invalid("cache upload offer is too large"));
    }
    let mut bytes = vec![0; length];
    reader.read(&mut bytes)?;
    let offer = Offer::decode(bytes.as_slice()).map_err(io::Error::other)?;
    let route = offer
        .route
        .ok_or_else(|| invalid("missing cache upload route"))?;
    let version = route
        .load_version
        .ok_or_else(|| invalid("missing shard load version"))?;
    if offer.rows.is_empty() || offer.rows.len() > MAX_ROWS {
        return Err(invalid("invalid cache upload row count"));
    }
    let mut keys = HashSet::with_capacity(offer.rows.len());
    for row in &offer.rows {
        let insert = row
            .insert
            .as_ref()
            .ok_or_else(|| invalid("missing cache upload row"))?;
        if !row.inline_value || !keys.insert(insert.key.as_str()) {
            return Err(invalid("cache upload requires distinct inline rows"));
        }
    }
    let mut commands = Vec::with_capacity(offer.rows.len());
    for row in offer.rows {
        let insert = row.insert.expect("validated cache insert header");
        let length = reader.field_size(18)?;
        if length != insert.value_bytes as usize {
            return Err(invalid(
                "cache upload value length does not match its offer",
            ));
        }
        let mut value = vec![0; length];
        reader.read(&mut value)?;
        commands.push(Command::StringSetConditional {
            key: insert.key,
            value,
            ttl_ms: insert.ttl_ms,
            condition: StringSetCondition::IfNotExists,
            return_old: false,
            keep_ttl: false,
        });
    }
    if reader.remaining != 0 {
        return Err(invalid("unexpected cache upload data after final value"));
    }
    Ok((
        BatchExecuteRequest {
            shard_id: route.shard_id,
            commands,
        },
        version,
    ))
}

pub(super) fn handle(
    runtime: &DataNodeRuntime,
    head: &temporalstore_rust::http::RequestHead,
    transfer: &mut StreamTransfer,
) -> StreamAction {
    if head.method != "POST" || head.path != "/batch_insert_cache_protobuf" {
        return StreamAction::Declined;
    }
    if head.content_length > MAX_BODY {
        write_stream_json(
            transfer,
            413,
            &Status::error("body_too_large", "cache upload is too large"),
        );
        transfer.abort_response();
        return StreamAction::Handled;
    }
    let committed = temporalstore_rust::sdk::with_cache_upload(|| {
        let (request, version) = parse(TransferReader(transfer), head.content_length)?;
        let shard_id = request.shard_id;
        Ok::<_, io::Error>(
            runtime
                .with_load_version(shard_id, version, || runtime.batch_execute(request))
                .unwrap_or_else(|status| temporalstore_rust::types::BatchExecuteResponse {
                    status,
                    responses: Vec::new(),
                }),
        )
    });
    match committed {
        Ok(response) => {
            let response = hash_lane_wire::encode_batch_response(response);
            if transfer
                .send_head(200, "application/x-protobuf", response.len())
                .and_then(|_| transfer.write_chunk(&response))
                .and_then(|_| transfer.flush())
                .is_err()
            {
                transfer.abort_response();
            }
        }
        Err(error) => {
            write_stream_json(
                transfer,
                400,
                &Status::error("bad_request", error.to_string()),
            );
            transfer.abort_response();
        }
    }
    StreamAction::Handled
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporalstore_rust::sdk::v1::{
        cache_upload_frame, cache_upload_request, CacheInlineHttpUpload,
    };

    fn request() -> CacheInlineHttpUpload {
        CacheInlineHttpUpload {
            offer: Some(Offer {
                route: Some(cache_upload_frame::Route {
                    shard_id: 3,
                    load_version: Some(0),
                }),
                rows: vec![row("first", 1024, Some(100)), row("empty", 0, None)],
            }),
            values: vec![vec![0x61; 1024], Vec::new()],
        }
    }

    fn row(key: &str, value_bytes: u32, ttl_ms: Option<u64>) -> cache_upload_request::Row {
        cache_upload_request::Row {
            insert: Some(cache_upload_frame::Insert {
                key: key.into(),
                ttl_ms,
                value_bytes,
            }),
            inline_value: true,
        }
    }

    struct Fragmented<'a>(&'a [u8]);

    impl Read for Fragmented<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let length = buffer.len().min(7);
            self.0.read(&mut buffer[..length])
        }
    }

    #[test]
    fn fragmented_http_upload_preserves_value_bytes_and_load_version() {
        let wire = request().encode_to_vec();
        let (batch, version) = parse(Fragmented(&wire), wire.len()).unwrap();
        assert_eq!(batch.shard_id, 3);
        assert_eq!(version, 0);
        assert_eq!(batch.commands.len(), 2);
        for (command, value, expected_ttl) in [
            (&batch.commands[0], &[0x61; 1024][..], Some(100)),
            (&batch.commands[1], &[][..], None),
        ] {
            let Command::StringSetConditional {
                value: actual,
                ttl_ms,
                condition,
                return_old,
                keep_ttl,
                ..
            } = command
            else {
                panic!("expected cache insert")
            };
            assert_eq!(actual, value);
            assert_eq!(*ttl_ms, expected_ttl);
            assert_eq!(*condition, StringSetCondition::IfNotExists);
            assert!(!return_old && !keep_ttl);
        }
    }

    #[test]
    fn invalid_http_uploads_never_produce_a_partial_batch() {
        let mut request = request();
        let wire = request.encode_to_vec();
        assert!(parse(&wire[..wire.len() - 1], wire.len()).is_err());
        let mut tail = wire;
        tail.push(0);
        assert!(parse(tail.as_slice(), tail.len()).is_err());

        let mut bad_length = request.clone();
        bad_length.values[0].pop();
        let wire = bad_length.encode_to_vec();
        assert!(parse(wire.as_slice(), wire.len()).is_err());

        let offer = request.offer.as_mut().unwrap();
        offer.rows[1] = row("first", 0, None);
        let wire = request.encode_to_vec();
        assert!(parse(wire.as_slice(), wire.len()).is_err());

        let offer = request.offer.as_mut().unwrap();
        offer.rows[1] = row("empty", 0, None);
        offer.route.as_mut().unwrap().load_version = None;
        let wire = request.encode_to_vec();
        assert!(parse(wire.as_slice(), wire.len()).is_err());
    }
}
