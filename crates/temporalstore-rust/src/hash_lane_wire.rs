// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Protobuf bodies for the data node's shared-field hash lanes.
//!
//! A batch names its fields once and every row carries only values, positionally. Four of the six
//! bodies are plain messages and go through the generated types. Two are written by hand because
//! the generated ones would cost a copy the lane exists to avoid:
//!
//! * the timestamp-conditioned write is READ by [`decode_timestamp_request`], which hands back
//!   slices of the request body instead of an owned `Vec<u8>` per value; a row that is then
//!   refused never pays for its payload;
//! * the shared-field read is WRITTEN row by row by the engine from frames it still holds
//!   (`push_get_row`), so a projected value is copied once, into the response, and not first into
//!   an owned row.
//!
//! Both are pinned against the generated types in the tests below, so a field renumbered in the
//! `.proto` fails here rather than on the wire.

use std::borrow::Cow;

use prost::Message;

use crate::sdk::v1;
use crate::types::{
    BatchConditionalWriteResponse, BatchHashMultiGetError, BatchHashMultiGetRequest,
    BatchHashMultiGetResponse, BatchHashMultiGetRow, BatchHashMultiSetRequest,
    BatchHashMultiSetRow, BatchHashMultiSetValue, BatchHashTimestampSetRequest,
    BatchHashTimestampSetRow, BatchWriteError, BatchWriteResponse, BorrowedHashTimestampRequest,
    BorrowedHashTimestampRow, BorrowedHashValue, Status,
};

/// The media type of every body this module writes.
pub const CONTENT_TYPE: &str = "application/x-protobuf";

/// A route that answers in protobuf says so in its name, and the server labels its reply by that.
pub const ROUTE_SUFFIX: &str = "_protobuf";

fn status_to_wire(status: &Status) -> v1::Status {
    v1::Status {
        ok: status.ok,
        code: status.code.clone(),
        message: status.message.clone(),
    }
}

fn status_from_wire(status: Option<v1::Status>) -> Status {
    let status = status.unwrap_or_default();
    Status {
        ok: status.ok,
        code: status.code,
        message: status.message,
    }
}

fn decode<M: Message + Default>(body: &[u8]) -> Result<M, String> {
    M::decode(body).map_err(|error| format!("invalid protobuf body: {error}"))
}

// ---------------------------------------------------------------------------------- reads

pub fn encode_get_request(request: &BatchHashMultiGetRequest) -> Vec<u8> {
    v1::HashBatchGetRequest {
        shard_id: request.shard_id,
        keys: request.keys.clone(),
        fields: request.fields.clone(),
    }
    .encode_to_vec()
}

pub fn decode_get_request(body: &[u8]) -> Result<BatchHashMultiGetRequest, String> {
    let request: v1::HashBatchGetRequest = decode(body)?;
    Ok(BatchHashMultiGetRequest {
        shard_id: request.shard_id,
        keys: request.keys,
        fields: request.fields,
    })
}

pub fn encode_get_response(response: &BatchHashMultiGetResponse) -> Vec<u8> {
    v1::HashBatchGetResponse {
        status: Some(status_to_wire(&response.status)),
        rows: response
            .rows
            .iter()
            .map(|row| v1::HashBatchGetRow {
                cells: row
                    .0
                    .iter()
                    .map(|cell| v1::HashCell { value: cell.clone() })
                    .collect(),
            })
            .collect(),
        errors: response
            .errors
            .iter()
            .map(|error| v1::BatchRowError {
                index: error.index as u64,
                status: Some(status_to_wire(&error.status)),
            })
            .collect(),
    }
    .encode_to_vec()
}

pub fn decode_get_response(body: &[u8]) -> Result<BatchHashMultiGetResponse, String> {
    let response: v1::HashBatchGetResponse = decode(body)?;
    Ok(BatchHashMultiGetResponse {
        status: status_from_wire(response.status),
        rows: response
            .rows
            .into_iter()
            .map(|row| {
                BatchHashMultiGetRow(row.cells.into_iter().map(|cell| cell.value).collect())
            })
            .collect(),
        errors: response
            .errors
            .into_iter()
            .map(|error| BatchHashMultiGetError {
                index: error.index as usize,
                status: status_from_wire(error.status),
            })
            .collect(),
    })
}

const FIELD_STATUS: u8 = 0x0a; // HashBatchGetResponse.status, field 1, length-delimited
const FIELD_ROWS: u8 = 0x12; // HashBatchGetResponse.rows, field 2
const FIELD_ERRORS: u8 = 0x1a; // HashBatchGetResponse.errors, field 3
const FIELD_CELLS: u8 = 0x0a; // HashBatchGetRow.cells, field 1
const FIELD_VALUE: u8 = 0x0a; // HashCell.value, field 1

pub(crate) fn put_varint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

fn varint_len(value: u64) -> usize {
    prost::encoding::encoded_len_varint(value)
}

/// The response's leading status, written once before any row.
pub(crate) fn push_get_status(body: &mut Vec<u8>, status: &Status) {
    let status = status_to_wire(status);
    body.push(FIELD_STATUS);
    put_varint(body, status.encoded_len() as u64);
    status.encode_raw(body);
}

/// One positional row of a read, written straight from the values the caller still borrows.
///
/// `cell(i)` is the value of the i-th requested field, or `None` when the field is not there.
/// A missing field and an empty value are different cells on the wire: the first has no `value`,
/// the second has a `value` of length zero.
///
/// Each cell is asked for ONCE. The row's length is not known until its cells are written, so a
/// one-byte slot is reserved and widened afterwards when the row turns out to need more; a
/// second walk over the values would make a read cost two visits of every projected value.
pub(crate) fn push_get_row<'a>(
    body: &mut Vec<u8>,
    count: usize,
    cell: impl Fn(usize) -> Option<&'a [u8]>,
) {
    body.push(FIELD_ROWS);
    let slot = body.len();
    body.push(0);
    for index in 0..count {
        body.push(FIELD_CELLS);
        match cell(index) {
            Some(value) => {
                put_varint(body, (1 + varint_len(value.len() as u64) + value.len()) as u64);
                body.push(FIELD_VALUE);
                put_varint(body, value.len() as u64);
                body.extend_from_slice(value);
            }
            None => body.push(0),
        }
    }
    let row_len = body.len() - slot - 1;
    if row_len < 0x80 {
        body[slot] = row_len as u8;
    } else {
        let mut width = Vec::with_capacity(5);
        put_varint(&mut width, row_len as u64);
        body.splice(slot..=slot, width);
    }
}

/// A positional row with a presence bitmap and only the bytes of present fields.
pub(crate) fn push_bitmap_get_row<'a>(
    body: &mut Vec<u8>,
    count: usize,
    cell: impl Fn(usize) -> Option<&'a [u8]>,
) {
    body.push(FIELD_ROWS);
    let slot = body.len();
    body.push(0);
    let bitmap_len = count.div_ceil(8);
    body.push(0x0a);
    put_varint(body, bitmap_len as u64);
    let bitmap_start = body.len();
    body.resize(bitmap_start + bitmap_len, 0);
    for index in 0..count {
        if let Some(value) = cell(index) {
            body[bitmap_start + index / 8] |= 1 << (index % 8);
            body.push(0x12);
            put_varint(body, value.len() as u64);
            body.extend_from_slice(value);
        }
    }
    let row_len = body.len() - slot - 1;
    if row_len < 0x80 {
        body[slot] = row_len as u8;
    } else {
        let mut width = [0u8; 10];
        let length = varint_len(row_len as u64);
        prost::encoding::encode_varint(row_len as u64, &mut &mut width[..]);
        body.splice(slot..=slot, width[..length].iter().copied());
    }
}

/// The sparse errors of a read, written after the rows because they are only known once every
/// row has been visited.
pub(crate) fn push_get_errors(body: &mut Vec<u8>, errors: &[BatchHashMultiGetError]) {
    for error in errors {
        let error = v1::BatchRowError {
            index: error.index as u64,
            status: Some(status_to_wire(&error.status)),
        };
        body.push(FIELD_ERRORS);
        put_varint(body, error.encoded_len() as u64);
        error.encode_raw(body);
    }
}

// ---------------------------------------------------------------------------------- writes

pub fn encode_set_request(request: &BatchHashMultiSetRequest) -> Vec<u8> {
    v1::HashBatchSetRequest {
        shard_id: request.shard_id,
        fields: request.fields.clone(),
        rows: request
            .rows
            .iter()
            .map(|row| v1::HashBatchSetRow {
                key: row.0.clone(),
                values: row.1.iter().map(|value| value.0.clone()).collect(),
            })
            .collect(),
        ttl_ms: request.ttl_ms,
    }
    .encode_to_vec()
}

pub fn decode_set_request(body: &[u8]) -> Result<BatchHashMultiSetRequest, String> {
    let request: v1::HashBatchSetRequest = decode(body)?;
    Ok(BatchHashMultiSetRequest {
        shard_id: request.shard_id,
        fields: request.fields,
        rows: request
            .rows
            .into_iter()
            .map(|row| {
                BatchHashMultiSetRow(
                    row.key,
                    row.values.into_iter().map(BatchHashMultiSetValue).collect(),
                )
            })
            .collect(),
        ttl_ms: request.ttl_ms,
    })
}

fn errors_to_wire(errors: &[BatchWriteError]) -> Vec<v1::BatchRowError> {
    errors
        .iter()
        .map(|error| v1::BatchRowError {
            index: error.index as u64,
            status: Some(status_to_wire(&error.status)),
        })
        .collect()
}

fn errors_from_wire(errors: Vec<v1::BatchRowError>) -> Vec<BatchWriteError> {
    errors
        .into_iter()
        .map(|error| BatchWriteError {
            index: error.index as usize,
            status: status_from_wire(error.status),
        })
        .collect()
}

pub fn encode_write_response(response: &BatchWriteResponse) -> Vec<u8> {
    v1::BatchWriteOutcome {
        status: Some(status_to_wire(&response.status)),
        applied: response.applied as u64,
        errors: errors_to_wire(&response.errors),
    }
    .encode_to_vec()
}

pub fn decode_write_response(body: &[u8]) -> Result<BatchWriteResponse, String> {
    let outcome: v1::BatchWriteOutcome = decode(body)?;
    Ok(BatchWriteResponse {
        status: status_from_wire(outcome.status),
        applied: outcome.applied as usize,
        errors: errors_from_wire(outcome.errors),
    })
}

pub fn encode_conditional_response(response: &BatchConditionalWriteResponse) -> Vec<u8> {
    v1::BatchConditionalOutcome {
        status: Some(status_to_wire(&response.status)),
        applied: response.applied as u64,
        skipped: response.skipped as u64,
        errors: errors_to_wire(&response.errors),
    }
    .encode_to_vec()
}

pub fn decode_conditional_response(body: &[u8]) -> Result<BatchConditionalWriteResponse, String> {
    let outcome: v1::BatchConditionalOutcome = decode(body)?;
    Ok(BatchConditionalWriteResponse {
        status: status_from_wire(outcome.status),
        applied: outcome.applied as usize,
        skipped: outcome.skipped as usize,
        errors: errors_from_wire(outcome.errors),
    })
}

pub fn encode_timestamp_request(request: &BatchHashTimestampSetRequest) -> Vec<u8> {
    v1::HashBatchTimestampRequest {
        load_version: None,
        shard_id: request.shard_id,
        fields: request.fields.clone(),
        timestamp_field: request.timestamp_field.clone(),
        ttl_ms: request.ttl_ms,
        rows: request
            .rows
            .iter()
            .map(|row: &BatchHashTimestampSetRow| v1::HashBatchTimestampRow {
                key: row.0.clone(),
                timestamp_seconds: row.1,
                timestamp_nanos: row.2,
                values: row.3.iter().map(|value| value.0.clone()).collect(),
            })
            .collect(),
    }
    .encode_to_vec()
}

// ------------------------------------------------------------------------- generic batches

/// A batch of any commands, in the same messages the gRPC surface uses.
pub fn decode_batch_request(body: &[u8]) -> Result<crate::types::BatchExecuteRequest, String> {
    let request: v1::BatchExecuteRequest = decode(body)?;
    crate::sdk::sdk_batch_request_to_types(request)
        .map_err(|status| status.message().to_string())
}

pub fn encode_batch_response(response: crate::types::BatchExecuteResponse) -> Vec<u8> {
    crate::sdk::types_batch_response_to_sdk(response).encode_to_vec()
}

// ------------------------------------------------------------- the zero-copy request reader

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn done(&self) -> bool {
        self.pos >= self.buf.len()
    }

    fn varint(&mut self) -> Result<u64, String> {
        let mut result = 0_u64;
        for shift in (0..70).step_by(7) {
            let byte = *self
                .buf
                .get(self.pos)
                .ok_or_else(|| "invalid protobuf body: truncated varint".to_string())?;
            self.pos += 1;
            if shift == 63 && byte > 1 {
                return Err("invalid protobuf body: varint overflows 64 bits".to_string());
            }
            result |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(result);
            }
        }
        Err("invalid protobuf body: varint longer than 10 bytes".to_string())
    }

    fn tag(&mut self) -> Result<(u64, u8), String> {
        let key = self.varint()?;
        if key >> 3 == 0 {
            return Err("invalid protobuf body: field number 0".to_string());
        }
        Ok((key >> 3, (key & 7) as u8))
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|end| *end <= self.buf.len())
            .ok_or_else(|| "invalid protobuf body: field runs past the end".to_string())?;
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.varint()?;
        let len = usize::try_from(len)
            .map_err(|_| "invalid protobuf body: length does not fit".to_string())?;
        self.take(len)
    }

    fn skip(&mut self, wire_type: u8) -> Result<(), String> {
        match wire_type {
            0 => self.varint().map(|_| ()),
            1 => self.take(8).map(|_| ()),
            2 => self.bytes().map(|_| ()),
            5 => self.take(4).map(|_| ()),
            other => Err(format!("invalid protobuf body: wire type {other}")),
        }
    }
}

fn expect(wire_type: u8, wanted: u8, field: u64) -> Result<(), String> {
    if wire_type == wanted {
        Ok(())
    } else {
        Err(format!(
            "invalid protobuf body: field {field} has wire type {wire_type}, expected {wanted}"
        ))
    }
}

fn text(bytes: &[u8]) -> Result<String, String> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| "invalid protobuf body: string is not UTF-8".to_string())
}

fn decode_timestamp_row(body: &[u8]) -> Result<BorrowedHashTimestampRow<'_>, String> {
    let mut reader = Reader::new(body);
    let mut key = String::new();
    let mut seconds = 0_i64;
    let mut nanos = 0_i32;
    let mut values = Vec::new();
    while !reader.done() {
        let (field, wire_type) = reader.tag()?;
        match field {
            1 => {
                expect(wire_type, 2, field)?;
                key = text(reader.bytes()?)?;
            }
            2 => {
                expect(wire_type, 0, field)?;
                seconds = reader.varint()? as i64;
            }
            3 => {
                expect(wire_type, 0, field)?;
                nanos = reader.varint()? as i32;
            }
            4 => {
                expect(wire_type, 2, field)?;
                values.push(BorrowedHashValue(Cow::Borrowed(reader.bytes()?)));
            }
            _ => reader.skip(wire_type)?,
        }
    }
    Ok(BorrowedHashTimestampRow(key, seconds, nanos, values))
}

/// Read a timestamp-conditioned write, keeping every value as a slice of `body`.
pub fn decode_timestamp_request(
    body: &[u8],
) -> Result<BorrowedHashTimestampRequest<'_>, String> {
    let mut reader = Reader::new(body);
    let mut request = BorrowedHashTimestampRequest {
        shard_id: 0,
        fields: Vec::new(),
        timestamp_field: String::new(),
        ttl_ms: None,
        rows: Vec::new(),
    };
    while !reader.done() {
        let (field, wire_type) = reader.tag()?;
        match field {
            1 => {
                expect(wire_type, 0, field)?;
                request.shard_id = reader.varint()?;
            }
            2 => {
                expect(wire_type, 2, field)?;
                request.fields.push(text(reader.bytes()?)?);
            }
            3 => {
                expect(wire_type, 2, field)?;
                request.timestamp_field = text(reader.bytes()?)?;
            }
            4 => {
                expect(wire_type, 0, field)?;
                request.ttl_ms = Some(reader.varint()?);
            }
            5 => {
                expect(wire_type, 2, field)?;
                request.rows.push(decode_timestamp_row(reader.bytes()?)?);
            }
            _ => reader.skip(wire_type)?,
        }
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(code: &str) -> Status {
        Status::error(code, format!("{code} happened"))
    }

    #[test]
    fn a_read_request_round_trips() {
        let request = BatchHashMultiGetRequest {
            shard_id: 7,
            keys: vec!["a".into(), "b".into(), "ключ".into()],
            fields: vec!["f1".into(), "f2".into()],
        };
        assert_eq!(decode_get_request(&encode_get_request(&request)).unwrap(), request);
    }

    #[test]
    fn a_write_request_round_trips_with_and_without_a_ttl() {
        for ttl_ms in [None, Some(0), Some(60_000)] {
            let request = BatchHashMultiSetRequest {
                shard_id: 3,
                fields: vec!["f1".into(), "f2".into()],
                rows: vec![
                    BatchHashMultiSetRow(
                        "row-1".into(),
                        vec![
                            BatchHashMultiSetValue(vec![0, 1, 255]),
                            BatchHashMultiSetValue(Vec::new()),
                        ],
                    ),
                    BatchHashMultiSetRow("row-2".into(), Vec::new()),
                ],
                ttl_ms,
            };
            assert_eq!(decode_set_request(&encode_set_request(&request)).unwrap(), request);
        }
    }

    #[test]
    fn a_missing_field_and_an_empty_value_stay_different_cells() {
        let response = BatchHashMultiGetResponse {
            status: Status::ok(),
            rows: vec![BatchHashMultiGetRow(vec![
                None,
                Some(Vec::new()),
                Some(vec![9, 9]),
            ])],
            errors: vec![BatchHashMultiGetError { index: 0, status: status("row_failed") }],
        };
        let decoded = decode_get_response(&encode_get_response(&response)).unwrap();
        assert_eq!(decoded, response);
        assert_eq!(decoded.rows[0].0[0], None);
        assert_eq!(decoded.rows[0].0[1], Some(Vec::new()));
    }

    /// The hand-written row writer must say exactly what the generated encoder says.
    #[test]
    fn the_streamed_read_response_is_what_the_generated_encoder_writes() {
        let rows: Vec<Vec<Option<Vec<u8>>>> = vec![
            vec![Some(vec![1, 2, 3]), None, Some(Vec::new())],
            vec![None, None, None],
            vec![Some(vec![7; 300]), Some(vec![8; 20_000]), None],
            Vec::new(),
        ];
        let errors = vec![
            BatchHashMultiGetError { index: 1, status: status("unavailable") },
            BatchHashMultiGetError { index: 3, status: status("expired") },
        ];
        let mut streamed = Vec::new();
        push_get_status(&mut streamed, &Status::ok());
        for row in &rows {
            push_get_row(&mut streamed, row.len(), |index| row[index].as_deref());
        }
        push_get_errors(&mut streamed, &errors);

        let owned = BatchHashMultiGetResponse {
            status: Status::ok(),
            rows: rows.iter().cloned().map(BatchHashMultiGetRow).collect(),
            errors,
        };
        assert_eq!(streamed, encode_get_response(&owned));
        assert_eq!(decode_get_response(&streamed).unwrap(), owned);
    }

    #[test]
    fn write_outcomes_round_trip() {
        let write = BatchWriteResponse {
            status: Status::ok(),
            applied: 41,
            errors: vec![BatchWriteError { index: 5, status: status("bad_value") }],
        };
        assert_eq!(decode_write_response(&encode_write_response(&write)).unwrap(), write);
        let conditional = BatchConditionalWriteResponse {
            status: status("partial"),
            applied: 10,
            skipped: 3,
            errors: Vec::new(),
        };
        assert_eq!(
            decode_conditional_response(&encode_conditional_response(&conditional)).unwrap(),
            conditional
        );
    }

    fn timestamp_request() -> BatchHashTimestampSetRequest {
        BatchHashTimestampSetRequest {
            shard_id: 9,
            fields: vec!["f1".into(), "f2".into()],
            timestamp_field: "event_ts".into(),
            ttl_ms: Some(1234),
            rows: vec![
                BatchHashTimestampSetRow(
                    "r1".into(),
                    1_700_000_000,
                    500,
                    vec![
                        BatchHashMultiSetValue(vec![1, 2, 3]),
                        BatchHashMultiSetValue(Vec::new()),
                    ],
                ),
                // A timestamp before the epoch and a negative nanosecond both take the
                // ten-byte sign-extended varint, which is where a hand reader goes wrong.
                BatchHashTimestampSetRow(
                    "r2".into(),
                    -86_400,
                    -1,
                    vec![BatchHashMultiSetValue(vec![255; 40]), BatchHashMultiSetValue(vec![0])],
                ),
            ],
        }
    }

    #[test]
    fn the_borrowed_reader_agrees_with_the_generated_decoder() {
        let owned = timestamp_request();
        let wire = encode_timestamp_request(&owned);
        let borrowed = decode_timestamp_request(&wire).unwrap();
        assert_eq!(borrowed.into_owned(), owned);

        let mut without_ttl = owned;
        without_ttl.ttl_ms = None;
        let wire = encode_timestamp_request(&without_ttl);
        assert_eq!(decode_timestamp_request(&wire).unwrap().ttl_ms, None);
    }

    /// The point of the hand reader: values are views into the request body, not copies.
    #[test]
    fn the_borrowed_reader_points_into_the_body() {
        let wire = encode_timestamp_request(&timestamp_request());
        let range = wire.as_ptr_range();
        let borrowed = decode_timestamp_request(&wire).unwrap();
        let mut borrowed_values = 0;
        for row in &borrowed.rows {
            for value in &row.3 {
                let Cow::Borrowed(slice) = &value.0 else {
                    panic!("a value was copied out of the body");
                };
                if !slice.is_empty() {
                    assert!(range.contains(&slice.as_ptr()), "value is outside the body");
                }
                borrowed_values += 1;
            }
        }
        assert_eq!(borrowed_values, 4);
    }

    #[test]
    fn unknown_fields_are_skipped_in_every_wire_type() {
        let mut wire = encode_timestamp_request(&timestamp_request());
        // field 15 varint, field 14 fixed64, field 13 fixed32, field 12 length-delimited
        wire.extend_from_slice(&[0x78, 0x05]);
        wire.extend_from_slice(&[0x71, 1, 2, 3, 4, 5, 6, 7, 8]);
        wire.extend_from_slice(&[0x6d, 1, 2, 3, 4]);
        wire.extend_from_slice(&[0x62, 0x02, b'h', b'i']);
        assert_eq!(decode_timestamp_request(&wire).unwrap().into_owned(), timestamp_request());
    }

    #[test]
    fn a_malformed_body_is_an_error_not_a_panic() {
        let good = encode_timestamp_request(&timestamp_request());
        // Every strict prefix either ends on a field boundary (a shorter valid request) or is
        // refused; none may panic or read past the end.
        for cut in 0..good.len() {
            let _ = decode_timestamp_request(&good[..cut]);
        }
        // A length that runs past the end.
        assert!(decode_timestamp_request(&[0x1a, 0x7f, b'x']).is_err());
        // A varint with no terminator, and one that overflows 64 bits.
        assert!(decode_timestamp_request(&[0x08, 0x80]).is_err());
        let mut overflow = vec![0x08];
        overflow.extend_from_slice(&[0xff; 9]);
        overflow.push(0x7f);
        assert!(decode_timestamp_request(&overflow).is_err());
        // Field number 0, an unknown wire type, and a known field with the wrong wire type.
        assert!(decode_timestamp_request(&[0x00]).is_err());
        assert!(decode_timestamp_request(&[0x0f]).is_err());
        assert!(decode_timestamp_request(&[0x0a, 0x00]).is_err());
        // A string that is not UTF-8.
        assert!(decode_timestamp_request(&[0x1a, 0x01, 0xff]).is_err());
    }

    #[test]
    fn the_generated_decoders_refuse_garbage_by_name() {
        assert!(decode_get_request(&[0x0a, 0x7f]).unwrap_err().starts_with("invalid protobuf body"));
        assert!(decode_set_request(&[0x1a]).is_err());
    }

    // Bodies produced by the protobuf compiler's own encoder from the schema in
    // `proto/temporalstore/v1/temporalstore.proto`, so these tests agree with the schema and not
    // merely with the code under test. The Feast command client's `tests/test_wire.py` holds the
    // same bytes and checks the Python encoders against them.
    const GOLDEN_GET_REQUEST: &str = "0807120161120262621a0266311a026632";
    const GOLDEN_SET_REQUEST: &str =
        "080312026631120266321a0e0a05726f772d3112030001ff12001a070a05726f772d322000";
    const GOLDEN_SET_REQUEST_NO_TTL: &str = "0803120266311a060a016b120176";
    const GOLDEN_TIMESTAMP_REQUEST: &str = "080912026631120266321a086576656e745f747320d2092a140a0272311080e2cfaa0618f403220301020322002a200a0272321080ddfaffffffffffff0118ffffffffffffffffff01220178220100";
    const GOLDEN_GET_RESPONSE: &str = "0a06080112026f6b120d0a050a036162630a000a020a0012020a001a1708011213120b756e617661696c61626c651a04626f6f6d";
    const GOLDEN_WRITE_OUTCOME: &str = "0a06080112026f6b10291a130805120f12096261645f76616c75651a026e6f";
    const GOLDEN_CONDITIONAL_OUTCOME: &str = "0a06080112026f6b100a1803";

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn the_read_request_is_the_schemas_encoding() {
        let request = BatchHashMultiGetRequest {
            shard_id: 7,
            keys: vec!["a".into(), "bb".into()],
            fields: vec!["f1".into(), "f2".into()],
        };
        assert_eq!(hex(&encode_get_request(&request)), GOLDEN_GET_REQUEST);
        assert_eq!(decode_get_request(&unhex(GOLDEN_GET_REQUEST)).unwrap(), request);
    }

    #[test]
    fn the_write_requests_are_the_schemas_encoding() {
        let with_ttl = BatchHashMultiSetRequest {
            shard_id: 3,
            fields: vec!["f1".into(), "f2".into()],
            rows: vec![
                BatchHashMultiSetRow(
                    "row-1".into(),
                    vec![
                        BatchHashMultiSetValue(vec![0, 1, 255]),
                        BatchHashMultiSetValue(Vec::new()),
                    ],
                ),
                BatchHashMultiSetRow("row-2".into(), Vec::new()),
            ],
            ttl_ms: Some(0),
        };
        assert_eq!(hex(&encode_set_request(&with_ttl)), GOLDEN_SET_REQUEST);
        assert_eq!(decode_set_request(&unhex(GOLDEN_SET_REQUEST)).unwrap(), with_ttl);

        let without = BatchHashMultiSetRequest {
            shard_id: 3,
            fields: vec!["f1".into()],
            rows: vec![BatchHashMultiSetRow("k".into(), vec![BatchHashMultiSetValue(b"v".to_vec())])],
            ttl_ms: None,
        };
        assert_eq!(hex(&encode_set_request(&without)), GOLDEN_SET_REQUEST_NO_TTL);
        assert_eq!(decode_set_request(&unhex(GOLDEN_SET_REQUEST_NO_TTL)).unwrap(), without);
    }

    #[test]
    fn the_timestamp_request_is_the_schemas_encoding_and_reads_zero_copy() {
        let request = BatchHashTimestampSetRequest {
            shard_id: 9,
            fields: vec!["f1".into(), "f2".into()],
            timestamp_field: "event_ts".into(),
            ttl_ms: Some(1234),
            rows: vec![
                BatchHashTimestampSetRow(
                    "r1".into(),
                    1_700_000_000,
                    500,
                    vec![
                        BatchHashMultiSetValue(vec![1, 2, 3]),
                        BatchHashMultiSetValue(Vec::new()),
                    ],
                ),
                BatchHashTimestampSetRow(
                    "r2".into(),
                    -86_400,
                    -1,
                    vec![BatchHashMultiSetValue(b"x".to_vec()), BatchHashMultiSetValue(vec![0])],
                ),
            ],
        };
        assert_eq!(hex(&encode_timestamp_request(&request)), GOLDEN_TIMESTAMP_REQUEST);
        let wire = unhex(GOLDEN_TIMESTAMP_REQUEST);
        assert_eq!(decode_timestamp_request(&wire).unwrap().into_owned(), request);
    }

    #[test]
    fn the_responses_are_the_schemas_encoding() {
        let response = BatchHashMultiGetResponse {
            status: Status::ok(),
            rows: vec![
                BatchHashMultiGetRow(vec![Some(b"abc".to_vec()), None, Some(Vec::new())]),
                BatchHashMultiGetRow(vec![None]),
            ],
            errors: vec![BatchHashMultiGetError {
                index: 1,
                status: Status::error("unavailable", "boom"),
            }],
        };
        let golden = unhex(GOLDEN_GET_RESPONSE);
        assert_eq!(encode_get_response(&response), golden);
        assert_eq!(decode_get_response(&golden).unwrap(), response);

        // And the row-by-row writer the engine uses produces the very same bytes.
        let mut streamed = Vec::new();
        push_get_status(&mut streamed, &Status::ok());
        for row in &response.rows {
            push_get_row(&mut streamed, row.0.len(), |index| row.0[index].as_deref());
        }
        push_get_errors(&mut streamed, &response.errors);
        assert_eq!(streamed, golden);

        let write = BatchWriteResponse {
            status: Status::ok(),
            applied: 41,
            errors: vec![BatchWriteError {
                index: 5,
                status: Status { ok: false, code: "bad_value".into(), message: "no".into() },
            }],
        };
        let golden = unhex(GOLDEN_WRITE_OUTCOME);
        assert_eq!(encode_write_response(&write), golden);
        assert_eq!(decode_write_response(&golden).unwrap(), write);

        let conditional = BatchConditionalWriteResponse {
            status: Status::ok(),
            applied: 10,
            skipped: 3,
            errors: Vec::new(),
        };
        let golden = unhex(GOLDEN_CONDITIONAL_OUTCOME);
        assert_eq!(encode_conditional_response(&conditional), golden);
        assert_eq!(decode_conditional_response(&golden).unwrap(), conditional);
    }
}
