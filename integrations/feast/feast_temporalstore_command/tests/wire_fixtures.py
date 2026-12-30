# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""The other end of the data node's protobuf hash routes, for the offline tests.

``feast_temporalstore_command._wire`` WRITES the requests and READS the responses. A test that
decoded a request with the same module that encoded it would pass whatever the module did, so the
tests decode requests and build responses with this file, which is written separately and works
from the field numbers in ``proto/temporalstore/v1/temporalstore.proto``:

    HashBatchGetRequest        1 shard_id  2 keys*  3 fields*
    HashBatchGetResponse       1 status  2 rows* (1 cells* (1 value?))  3 errors* (1 index  2 status)
    HashBatchSetRequest        1 shard_id  2 fields*  3 rows* (1 key  2 values*)  4 ttl_ms?
    HashBatchTimestampRequest  1 shard_id  2 fields*  3 timestamp_field  4 ttl_ms?
                               5 rows* (1 key  2 seconds  3 nanos  4 values*)
    BatchWriteOutcome          1 status  2 applied  3 errors*
    BatchConditionalOutcome    1 status  2 applied  3 skipped  4 errors*
    Status                     1 ok  2 code  3 message
"""
from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


def _varint(value: int) -> bytes:
    value &= (1 << 64) - 1
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _field(number: int, wire_type: int, payload: bytes) -> bytes:
    key = _varint((number << 3) | wire_type)
    if wire_type == 2:
        return key + _varint(len(payload)) + payload
    return key + payload


def _scalar(number: int, value: int) -> bytes:
    return _field(number, 0, _varint(value)) if value else b""


def _status(ok: bool, code: str, message: str) -> bytes:
    return b"".join(
        (
            _field(1, 0, _varint(1)) if ok else b"",
            _field(2, 2, code.encode()) if code else b"",
            _field(3, 2, message.encode()) if message else b"",
        )
    )


def _row_error(error: Dict[str, Any]) -> bytes:
    status = error["status"]
    return _scalar(1, error["index"]) + _field(
        2, 2, _status(status.get("ok", False), status.get("code", ""), status.get("message", ""))
    )


# ----------------------------------------------------------------------------- response builders


def get_response(
    rows: Sequence[Sequence[Optional[bytes]]],
    errors: Iterable[Dict[str, Any]] = (),
    ok: bool = True,
    code: str = "ok",
    message: str = "",
) -> bytes:
    parts = [_field(1, 2, _status(ok, code, message))]
    for row in rows:
        cells = b"".join(
            _field(1, 2, b"" if cell is None else _field(1, 2, bytes(cell))) for cell in row
        )
        parts.append(_field(2, 2, cells))
    parts.extend(_field(3, 2, _row_error(error)) for error in errors)
    return b"".join(parts)


def command_projection_response(values: Sequence[bytes], present: bytes, topology: int) -> bytes:
    """Construct a BatchExecuteResponse containing one positional projection."""
    status = _field(1, 2, _status(True, "ok", ""))
    row = (
        status
        + b"".join(_field(3, 2, value) for value in values)
        + _field(20, 2, present)
        + _scalar(23, 5)  # COMMAND_RESULT_KIND_VALUES
    )
    return status + _field(2, 2, row) + _scalar(3, topology)


def proxy_projection_event(batch_response: bytes, topology: int, refresh: str = "") -> bytes:
    """Wrap the response in a ProxyStreamEvent, optionally requesting a route refresh."""
    status = _field(1, 2, _status(True, "ok", ""))
    event = status + _scalar(2, topology) + _field(4, 2, batch_response)
    return event + _field(5, 2, refresh.encode()) if refresh else event


def write_outcome(
    applied: int,
    errors: Iterable[Dict[str, Any]] = (),
    ok: bool = True,
    code: str = "ok",
    message: str = "",
) -> bytes:
    return b"".join(
        (
            _field(1, 2, _status(ok, code, message)),
            _scalar(2, applied),
            *(_field(3, 2, _row_error(error)) for error in errors),
        )
    )


def conditional_outcome(
    applied: int,
    skipped: int,
    errors: Iterable[Dict[str, Any]] = (),
    ok: bool = True,
    code: str = "ok",
    message: str = "",
) -> bytes:
    return b"".join(
        (
            _field(1, 2, _status(ok, code, message)),
            _scalar(2, applied),
            _scalar(3, skipped),
            *(_field(4, 2, _row_error(error)) for error in errors),
        )
    )


def refusal(code: str, message: str = "injected") -> bytes:
    """A response whose top-level status is not ok, valid for every response message."""
    return _field(1, 2, _status(False, code, message))


# ------------------------------------------------------------------------------ request parsers


def _walk(buf: bytes) -> Iterable[Tuple[int, int, Any]]:
    pos = 0
    while pos < len(buf):
        key, pos = _read_varint(buf, pos)
        number, wire_type = key >> 3, key & 7
        if wire_type == 0:
            value, pos = _read_varint(buf, pos)
        elif wire_type == 2:
            length, pos = _read_varint(buf, pos)
            value = buf[pos : pos + length]
            if len(value) != length:
                raise ValueError("truncated field")
            pos += length
        else:
            raise ValueError(f"unexpected wire type {wire_type}")
        yield number, wire_type, value


def _read_varint(buf: bytes, pos: int) -> Tuple[int, int]:
    result = shift = 0
    while True:
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


def _signed(value: int, bits: int) -> int:
    value &= (1 << bits) - 1
    return value - (1 << bits) if value >> (bits - 1) else value


def decode_get_request(body: bytes) -> Dict[str, Any]:
    out: Dict[str, Any] = {"shard_id": 0, "keys": [], "fields": []}
    for number, _wire_type, value in _walk(body):
        if number == 1:
            out["shard_id"] = value
        elif number == 2:
            out["keys"].append(value.decode())
        elif number == 3:
            out["fields"].append(value.decode())
    return out


def decode_set_request(body: bytes) -> Dict[str, Any]:
    out: Dict[str, Any] = {"shard_id": 0, "fields": [], "rows": [], "ttl_ms": None}
    for number, _wire_type, value in _walk(body):
        if number == 1:
            out["shard_id"] = value
        elif number == 2:
            out["fields"].append(value.decode())
        elif number == 3:
            key, values = "", []
            for inner, _t, item in _walk(value):
                if inner == 1:
                    key = item.decode()
                elif inner == 2:
                    values.append(bytes(item))
            out["rows"].append((key, values))
        elif number == 4:
            out["ttl_ms"] = value
    return out


def decode_timestamp_request(body: bytes) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "shard_id": 0, "fields": [], "timestamp_field": "", "ttl_ms": None, "rows": [],
    }
    for number, _wire_type, value in _walk(body):
        if number == 1:
            out["shard_id"] = value
        elif number == 2:
            out["fields"].append(value.decode())
        elif number == 3:
            out["timestamp_field"] = value.decode()
        elif number == 4:
            out["ttl_ms"] = value
        elif number == 5:
            key, seconds, nanos, values = "", 0, 0, []
            for inner, _t, item in _walk(value):
                if inner == 1:
                    key = item.decode()
                elif inner == 2:
                    seconds = _signed(item, 64)
                elif inner == 3:
                    nanos = _signed(item, 32)
                elif inner == 4:
                    values.append(bytes(item))
            out["rows"].append((key, seconds, nanos, values))
    return out


# ----------------------------------------------------------------------------- route-level helpers

GET_ROUTE = "/batch_hash_multi_get_protobuf"
SET_ROUTE = "/batch_hash_multi_set_protobuf"
TIMESTAMP_ROUTE = "/batch_hash_timestamp_set_protobuf"
INTERLEAVED_ROUTE = "/batch_hash_timestamp_set_interleaved_protobuf"
CONTENT_TYPE = "application/x-protobuf"


def decode_request(path: str, body: bytes) -> Dict[str, Any]:
    """The request body of one of the four routes, as a plain dictionary."""
    if path == GET_ROUTE:
        return decode_get_request(body)
    if path == SET_ROUTE:
        return decode_set_request(body)
    if path in (TIMESTAMP_ROUTE, INTERLEAVED_ROUTE):
        return decode_timestamp_request(body)
    raise AssertionError(f"not a protobuf hash route: {path}")


def acknowledge(path: str, body: bytes, skipped: int = 0) -> Tuple[Dict[str, Any], bytes]:
    """Decode a request and answer it the way a healthy node would.

    Reads are answered with each key's own bytes in one cell, writes with every row applied
    (less ``skipped`` for the timestamp-conditioned routes).
    """
    document = decode_request(path, body)
    if path == GET_ROUTE:
        return document, get_response([[key.encode()] for key in document["keys"]])
    if path == SET_ROUTE:
        return document, write_outcome(len(document["rows"]))
    rows = len(document["rows"])
    return document, conditional_outcome(rows - skipped, skipped)