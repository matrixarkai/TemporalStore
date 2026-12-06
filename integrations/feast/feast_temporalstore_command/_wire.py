# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Protobuf bodies for a TemporalStore data node's shared-field hash routes.

The node serves ``POST /batch_hash_multi_get_protobuf``, ``/batch_hash_multi_set_protobuf``,
``/batch_hash_timestamp_set_protobuf`` and ``/batch_hash_timestamp_set_interleaved_protobuf``. A
batch names its fields once and each row carries only values, positionally, so a wide read or write
does not repeat field names per entity. The messages are ``HashBatchGetRequest``,
``HashBatchGetResponse``, ``HashBatchSetRequest``, ``BatchWriteOutcome``,
``HashBatchTimestampRequest`` and ``BatchConditionalOutcome`` in
``proto/temporalstore/v1/temporalstore.proto``.

They are written here by hand rather than through generated classes. The messages are a handful of
flat fields and a repeated row, a request is assembled by joining pre-encoded rows (which is what
lets a producer bound a chunk's size before it commits to it), and a feature-serving process should
not need a protobuf toolchain to read a feature. ``tests/test_wire.py`` pins every encoder against
bytes the node's generated encoder produced, so a field renumbered in the schema fails there.

Encoders follow proto3: a scalar, string or bytes field at its default is omitted, a repeated
element is always written, and an ``optional`` field is written whenever it is set.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

__all__ = [
    "WireError",
    "encode_get_request",
    "decode_get_response",
    "encode_set_row",
    "encode_set_request",
    "encode_timestamp_row",
    "encode_timestamp_request",
    "decode_write_outcome",
    "decode_conditional_outcome",
]

_MASK64 = (1 << 64) - 1


class WireError(ValueError):
    """A body that is not the message it was expected to be."""


def _varint(value: int) -> bytes:
    if value < 0:
        # int32 and int64 fields carry a negative number as ten bytes of two's complement.
        value &= _MASK64
    if value < 0x80:
        return bytes((value,))
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _varint_field(number: int, value: int) -> bytes:
    return _varint(number << 3) + _varint(value)


def _bytes_field(number: int, value: bytes) -> bytes:
    return _varint((number << 3) | 2) + _varint(len(value)) + value


def _text_field(number: int, value: str) -> bytes:
    return _bytes_field(number, value.encode("utf-8"))


def _optional_text(number: int, value: str) -> bytes:
    return _text_field(number, value) if value else b""


def _optional_varint(number: int, value: int) -> bytes:
    return _varint_field(number, value) if value else b""


def _fields(numbers: int, values: Iterable[str]) -> bytes:
    return b"".join(_text_field(numbers, value) for value in values)


# --------------------------------------------------------------------------------- requests


def encode_get_request(shard_id: int, keys: Sequence[str], fields: Sequence[str]) -> bytes:
    return (
        _optional_varint(1, shard_id) + _fields(2, keys) + _fields(3, fields)
    )


def encode_set_row(key: str, values: Sequence[bytes]) -> bytes:
    """One ``HashBatchSetRow``, already wrapped as element 3 of the request."""
    body = _optional_text(1, key) + b"".join(_bytes_field(2, bytes(v)) for v in values)
    return _bytes_field(3, body)


def encode_set_request(
    shard_id: int,
    fields: Sequence[str],
    encoded_rows: Iterable[bytes],
    ttl_ms: Optional[int] = None,
) -> bytes:
    return b"".join(
        (
            _optional_varint(1, shard_id),
            _fields(2, fields),
            b"".join(encoded_rows),
            _varint_field(4, ttl_ms) if ttl_ms is not None else b"",
        )
    )


def encode_timestamp_row(
    key: str, seconds: int, nanos: int, values: Sequence[bytes]
) -> bytes:
    """One ``HashBatchTimestampRow``, already wrapped as element 5 of the request."""
    body = (
        _optional_text(1, key)
        + _optional_varint(2, seconds)
        + _optional_varint(3, nanos)
        + b"".join(_bytes_field(4, bytes(v)) for v in values)
    )
    return _bytes_field(5, body)


def encode_timestamp_request(
    shard_id: int,
    fields: Sequence[str],
    timestamp_field: str,
    encoded_rows: Iterable[bytes],
    ttl_ms: Optional[int] = None,
) -> bytes:
    return b"".join(
        (
            _optional_varint(1, shard_id),
            _fields(2, fields),
            _optional_text(3, timestamp_field),
            _varint_field(4, ttl_ms) if ttl_ms is not None else b"",
            b"".join(encoded_rows),
        )
    )


# -------------------------------------------------------------------------------- responses


class _Reader:
    __slots__ = ("buf", "pos", "end")

    def __init__(self, buf: bytes, pos: int = 0, end: Optional[int] = None) -> None:
        self.buf = buf
        self.pos = pos
        self.end = len(buf) if end is None else end

    def done(self) -> bool:
        return self.pos >= self.end

    def varint(self) -> int:
        buf, pos, end = self.buf, self.pos, self.end
        result = 0
        shift = 0
        while True:
            if pos >= end:
                raise WireError("truncated varint")
            byte = buf[pos]
            pos += 1
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
            if shift > 63:
                raise WireError("varint longer than 10 bytes")
        self.pos = pos
        return result & _MASK64

    def tag(self) -> Tuple[int, int]:
        key = self.varint()
        number = key >> 3
        if number == 0:
            raise WireError("field number 0")
        return number, key & 7

    def span(self) -> Tuple[int, int]:
        length = self.varint()
        start = self.pos
        stop = start + length
        if stop > self.end:
            raise WireError("field runs past the end")
        self.pos = stop
        return start, stop

    def bytes_(self) -> bytes:
        start, stop = self.span()
        return self.buf[start:stop]

    def skip(self, wire_type: int) -> None:
        if wire_type == 0:
            self.varint()
        elif wire_type == 1:
            self._advance(8)
        elif wire_type == 2:
            self.span()
        elif wire_type == 5:
            self._advance(4)
        else:
            raise WireError(f"wire type {wire_type}")

    def _advance(self, count: int) -> None:
        if self.pos + count > self.end:
            raise WireError("field runs past the end")
        self.pos += count


def _expect(wire_type: int, wanted: int, number: int) -> None:
    if wire_type != wanted:
        raise WireError(f"field {number} has wire type {wire_type}, expected {wanted}")


def _text(raw: bytes) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise WireError("string is not UTF-8") from error


def _decode_status(raw: bytes) -> Dict[str, Any]:
    reader = _Reader(raw)
    status: Dict[str, Any] = {"ok": False, "code": "", "message": ""}
    while not reader.done():
        number, wire_type = reader.tag()
        if number == 1:
            _expect(wire_type, 0, number)
            status["ok"] = reader.varint() != 0
        elif number == 2:
            _expect(wire_type, 2, number)
            status["code"] = _text(reader.bytes_())
        elif number == 3:
            _expect(wire_type, 2, number)
            status["message"] = _text(reader.bytes_())
        else:
            reader.skip(wire_type)
    return status


def _decode_row_error(raw: bytes) -> Dict[str, Any]:
    reader = _Reader(raw)
    error: Dict[str, Any] = {"index": 0, "status": _decode_status(b"")}
    while not reader.done():
        number, wire_type = reader.tag()
        if number == 1:
            _expect(wire_type, 0, number)
            error["index"] = reader.varint()
        elif number == 2:
            _expect(wire_type, 2, number)
            error["status"] = _decode_status(reader.bytes_())
        else:
            reader.skip(wire_type)
    return error


def _decode_cells(buf: bytes, start: int, stop: int) -> List[Optional[bytes]]:
    reader = _Reader(buf, start, stop)
    cells: List[Optional[bytes]] = []
    while not reader.done():
        number, wire_type = reader.tag()
        if number == 1:
            _expect(wire_type, 2, number)
            cell_start, cell_stop = reader.span()
            cell = _Reader(buf, cell_start, cell_stop)
            value: Optional[bytes] = None
            while not cell.done():
                inner, inner_type = cell.tag()
                if inner == 1:
                    _expect(inner_type, 2, inner)
                    value = cell.bytes_()
                else:
                    cell.skip(inner_type)
            cells.append(value)
        else:
            reader.skip(wire_type)
    return cells


def decode_get_response(raw: bytes) -> Dict[str, Any]:
    """``{"status": {...}, "rows": [[bytes | None, ...], ...], "errors": [{...}, ...]}``.

    A missing field is ``None`` and an empty value is ``b""``; they are different cells on the wire.
    """
    reader = _Reader(raw)
    status = _decode_status(b"")
    rows: List[List[Optional[bytes]]] = []
    errors: List[Dict[str, Any]] = []
    while not reader.done():
        number, wire_type = reader.tag()
        if number == 1:
            _expect(wire_type, 2, number)
            status = _decode_status(reader.bytes_())
        elif number == 2:
            _expect(wire_type, 2, number)
            start, stop = reader.span()
            rows.append(_decode_cells(raw, start, stop))
        elif number == 3:
            _expect(wire_type, 2, number)
            errors.append(_decode_row_error(reader.bytes_()))
        else:
            reader.skip(wire_type)
    return {"status": status, "rows": rows, "errors": errors}


def _decode_outcome(raw: bytes, error_number: int, counts: Dict[int, str]) -> Dict[str, Any]:
    reader = _Reader(raw)
    outcome: Dict[str, Any] = {"status": _decode_status(b""), "errors": []}
    for name in counts.values():
        outcome[name] = 0
    while not reader.done():
        number, wire_type = reader.tag()
        if number == 1:
            _expect(wire_type, 2, number)
            outcome["status"] = _decode_status(reader.bytes_())
        elif number in counts:
            _expect(wire_type, 0, number)
            outcome[counts[number]] = reader.varint()
        elif number == error_number:
            _expect(wire_type, 2, number)
            outcome["errors"].append(_decode_row_error(reader.bytes_()))
        else:
            reader.skip(wire_type)
    return outcome


def decode_write_outcome(raw: bytes) -> Dict[str, Any]:
    """``{"status", "applied", "errors"}`` of a write batch."""
    return _decode_outcome(raw, 3, {2: "applied"})


def decode_conditional_outcome(raw: bytes) -> Dict[str, Any]:
    """``{"status", "applied", "skipped", "errors"}`` of a timestamp-conditioned write batch."""
    return _decode_outcome(raw, 4, {2: "applied", 3: "skipped"})
