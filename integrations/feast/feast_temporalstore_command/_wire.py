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

from io import BytesIO
from itertools import chain
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, Union, cast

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
_HTTP_BODY_CHUNK_BYTES = 256 * 1024
_SET_VALUE_TAG = b"\x12"
_TIMESTAMP_VALUE_TAG = b"\x22"
_SET_VALUE_HEADERS = tuple(_SET_VALUE_TAG + bytes((size,)) for size in range(128))
_TIMESTAMP_VALUE_HEADERS = tuple(_TIMESTAMP_VALUE_TAG + bytes((size,)) for size in range(128))


class ChunkedProtobufBody:
    """A replayable, fixed-length HTTP body backed by existing value bytes."""

    def __init__(self, parts: Iterable[bytes]):
        self._parts = tuple(part for part in parts if part)
        self._length = sum(map(len, self._parts))

    def __len__(self) -> int:
        return self._length

    def __iter__(self):
        pending = []
        size = 0
        for part in self._parts:
            if pending and size + len(part) > _HTTP_BODY_CHUNK_BYTES:
                yield b"".join(pending)
                pending = []
                size = 0
            if len(part) >= _HTTP_BODY_CHUNK_BYTES:
                yield part
            else:
                pending.append(part)
                size += len(part)
        if pending:
            yield b"".join(pending)


class WireError(ValueError):
    """A body that is not the message it was expected to be."""


def _varint(value: int) -> bytes:
    if value < 0:
        # int32 and int64 fields carry a negative number as ten bytes of two's complement.
        value &= _MASK64
    if value < 0x80:
        return bytes((value,))
    if value < 0x4000:
        return bytes(((value & 0x7F) | 0x80, value >> 7))
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _varint_field(number: int, value: int) -> bytes:
    return _varint(number << 3) + _varint(value)


def _bytes_field(number: int, value: bytes) -> bytes:
    tag = (number << 3) | 2
    length = len(value)
    if 0 <= tag < 128 and length < 128:
        return bytes((tag, length)) + value
    return _varint(tag) + _varint(length) + value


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
        _optional_varint(1, shard_id)
        + b"".join(map(encode_get_key, keys))
        + b"".join(_get_text_field(26, field) for field in fields)
    )


def encode_get_key(key: str) -> bytes:
    return _get_text_field(18, key)


def _get_text_field(tag: int, value: str) -> bytes:
    encoded = value.encode("utf-8")
    length = len(encoded)
    if length < 128:
        return bytes((tag, length)) + encoded
    return bytes((tag,)) + _varint(length) + encoded


def _encode_row_values(values: Sequence[bytes], headers: Tuple[bytes, ...], tag: bytes) -> bytes:
    parts = []
    for value in values:
        value = bytes(value)
        length = len(value)
        if length < len(headers):
            parts.append(headers[length] + value)
        else:
            parts.append(tag + _varint(length) + value)
    return b"".join(parts)


def encode_set_row(key: str, values: Sequence[bytes]) -> bytes:
    """One ``HashBatchSetRow``, already wrapped as element 3 of the request."""
    body = _optional_text(1, key) + _encode_row_values(values, _SET_VALUE_HEADERS, _SET_VALUE_TAG)
    return _bytes_field(3, body)


def _set_row_parts(key: str, values: Sequence[bytes]) -> List[bytes]:
    return _value_row_parts(3, 2, [_optional_text(1, key)], values)


def _value_row_parts(
    row_number: int, value_number: int, parts: List[bytes], values: Sequence[bytes]
) -> List[bytes]:
    # Join the row header and original payloads together, avoiding an
    # intermediate copy of each value and another copy of the whole row.
    value_tag = _varint((value_number << 3) | 2)
    size = sum(map(len, parts))
    for value in values:
        value = bytes(value)
        header = value_tag + _varint(len(value))
        parts.extend((header, value))
        size += len(header) + len(value)
    parts.insert(0, _varint((row_number << 3) | 2) + _varint(size))
    return parts


def encode_set_request(
    shard_id: int,
    fields: Sequence[str],
    encoded_rows: Iterable[bytes],
    ttl_ms: Optional[int] = None,
) -> bytes:
    return b"".join(_set_request_parts(shard_id, fields, encoded_rows, ttl_ms))


def _set_request_parts(shard_id, fields, encoded_rows, ttl_ms):
    prefix = (_optional_varint(1, shard_id), _fields(2, fields))
    suffix = (_varint_field(4, ttl_ms),) if ttl_ms is not None else ()
    return chain(prefix, encoded_rows, suffix)


def encode_set_rows_request(shard_id, fields, rows, ttl_ms=None, *, chunked=False):
    if chunked:
        parts = chain.from_iterable(_set_row_parts(*row) for row in rows)
        return ChunkedProtobufBody(_set_request_parts(shard_id, fields, parts, ttl_ms))
    return encode_set_request(
        shard_id, fields, chain.from_iterable(_batch_row_parts(_set_row_parts(*row)) for row in rows), ttl_ms,
    )


def encode_buffered_shared_set_rows_request(shard_id, fields, rows, ttl_ms=None):
    """Encode a SharedHashBatchSetRequest with acknowledge_only enabled."""
    parts = chain.from_iterable(_set_row_parts(*row) for row in rows)
    output = BytesIO()
    output.writelines(_set_request_parts(shard_id, fields, parts, ttl_ms))
    output.write(_varint_field(6, 1))
    return output.getvalue()


def encode_timestamp_row(
    key: str, seconds: int, nanos: int, values: Sequence[bytes]
) -> bytes:
    """One ``HashBatchTimestampRow``, already wrapped as element 5 of the request."""
    body = (
        _optional_text(1, key)
        + _optional_varint(2, seconds)
        + _optional_varint(3, nanos)
        + _encode_row_values(values, _TIMESTAMP_VALUE_HEADERS, _TIMESTAMP_VALUE_TAG)
    )
    return _bytes_field(5, body)


def _timestamp_row_parts(key: str, seconds: int, nanos: int, values: Sequence[bytes]) -> List[bytes]:
    parts = [_optional_text(1, key), _optional_varint(2, seconds), _optional_varint(3, nanos)]
    return _value_row_parts(5, 4, parts, values)


def encode_timestamp_request(
    shard_id: int,
    fields: Sequence[str],
    timestamp_field: str,
    encoded_rows: Iterable[bytes],
    ttl_ms: Optional[int] = None,
) -> bytes:
    return b"".join(_timestamp_request_parts(shard_id, fields, timestamp_field, encoded_rows, ttl_ms))


def _timestamp_request_parts(shard_id, fields, timestamp_field, encoded_rows, ttl_ms):
    prefix = (
        _optional_varint(1, shard_id),
        _fields(2, fields),
        _optional_text(3, timestamp_field),
        _varint_field(4, ttl_ms) if ttl_ms is not None else b"",
    )
    return chain(prefix, encoded_rows)


def encode_timestamp_rows_request(shard_id, fields, timestamp_field, rows, ttl_ms=None, *, chunked=False):
    if chunked:
        parts = chain.from_iterable(_timestamp_row_parts(*row) for row in rows)
        return ChunkedProtobufBody(_timestamp_request_parts(shard_id, fields, timestamp_field, parts, ttl_ms))
    return encode_timestamp_request(
        shard_id, fields, timestamp_field,
        chain.from_iterable(_batch_row_parts(_timestamp_row_parts(*row)) for row in rows), ttl_ms,
    )


def encode_buffered_timestamp_rows_request(shard_id, fields, timestamp_field, rows, ttl_ms=None):
    """Build the contiguous body required by a unary gRPC write."""
    parts = chain.from_iterable(_timestamp_row_parts(*row) for row in rows)
    output = BytesIO()
    output.writelines(_timestamp_request_parts(shard_id, fields, timestamp_field, parts, ttl_ms))
    return output.getvalue()


def _batch_row_parts(parts: List[bytes]) -> Sequence[bytes]:
    # Small values cost less to copy than retaining a bytes header and join
    # slot for every field in the request.
    if sum(map(len, parts)) < 256 * len(parts):
        return (b"".join(parts),)
    return parts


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
    reader = None
    cells: List[Optional[bytes]] = []
    offset = start
    while offset < stop:
        if offset + 1 < stop and buf[offset] == 10 and (length := buf[offset + 1]) < 128:
            cell_start = offset + 2
            cell_stop = cell_start + length
            if cell_stop > stop:
                raise WireError("field runs past the end")
            offset = cell_stop
        elif (
            offset + 2 < stop and buf[offset] == 10
            and buf[offset + 1] >= 128 and (high := buf[offset + 2]) < 128
        ):
            cell_start = offset + 3
            cell_stop = cell_start + ((buf[offset + 1] & 127) | (high << 7))
            if cell_stop > stop:
                raise WireError("field runs past the end")
            offset = cell_stop
        else:
            if reader is None:
                reader = _Reader(buf, offset, stop)
            else:
                reader.pos = offset
            number, wire_type = reader.tag()
            if number != 1:
                reader.skip(wire_type)
                offset = reader.pos
                continue
            _expect(wire_type, 2, number)
            cell_start, cell_stop = reader.span()
            offset = cell_stop
        size = cell_stop - cell_start
        if size == 0:
            cells.append(None)
            continue
        if 2 <= size <= 129 and buf[cell_start] == 10 and buf[cell_start + 1] == size - 2:
            cells.append(buf[cell_start + 2:cell_stop])
            continue
        if 131 <= size <= 16386 and buf[cell_start] == 10:
            # A single value with a two-byte length occupies three header bytes.
            length = size - 3
            if buf[cell_start + 1] == (128 | (length & 127)) and buf[cell_start + 2] == length >> 7:
                cells.append(buf[cell_start + 3:cell_stop])
                continue
        cell = _Reader(buf, cell_start, cell_stop)
        value: Optional[bytes] = None
        if buf[cell_start] == 10:
            cell.pos += 1
            value = cell.bytes_()
        while not cell.done():
            inner, inner_type = cell.tag()
            if inner == 1:
                _expect(inner_type, 2, inner)
                value = cell.bytes_()
            else:
                cell.skip(inner_type)
        cells.append(value)
    return cells


# HashBatchGetResponse with exactly one successful Status(ok=True, code="ok").
_OK_GET_PREFIX = b"\x0a\x06\x08\x01\x12\x02ok"
_FULL_BITMAP_BYTE = b"\xff"


def _canonical_message_span(reader: _Reader, tag: int) -> Tuple[int, int]:
    raw, offset, limit = reader.buf, reader.pos, reader.end
    if offset + 1 >= limit or raw[offset] != tag:
        raise WireError("noncanonical projection field")
    first = raw[offset + 1]
    if first < 128:
        start = offset + 2
        end = start + first
    elif offset + 2 < limit and 0 < (second := raw[offset + 2]) < 128:
        start = offset + 3
        end = start + ((first & 127) | (second << 7))
    else:
        reader.pos = offset + 1
        start, end = reader.span()
        if start - offset - 1 != max(1, ((end - start).bit_length() + 6) // 7):
            raise WireError("noncanonical projection length")
        return start, end
    if end > limit:
        raise WireError("field runs past the end")
    reader.pos = end
    return start, end


def decode_canonical_get_rows(
    raw: Union[bytes, bytearray], count: int, *, borrow_large: bool = False,
) -> Optional[List[List[Optional[Union[bytes, memoryview]]]]]:
    """Decode canonical rows, optionally borrowing large values for internal consumers."""
    if not raw.startswith(_OK_GET_PREFIX):
        return None
    envelope = _Reader(raw, len(_OK_GET_PREFIX))
    cell = _Reader(raw)
    mutable = isinstance(raw, bytearray)
    view = memoryview(raw).toreadonly() if borrow_large or mutable else None
    rows = []
    try:
        while not envelope.done() and len(rows) < count:
            start, end = _canonical_message_span(envelope, 18)
            row = _Reader(raw, start, end)
            cells = []
            while not row.done():
                start, end = _canonical_message_span(row, 10)
                if start == end:
                    cells.append(None)
                    continue
                size = end - start
                if not mutable and 2 <= size <= 129 and raw[start] == 10 and raw[start + 1] == size - 2:
                    cells.append(raw[start + 2:end])
                    continue
                if not mutable and not borrow_large and 131 <= size <= 16386 and raw[start] == 10:
                    length = size - 3
                    if raw[start + 1] == (128 | (length & 127)) and raw[start + 2] == length >> 7:
                        cells.append(raw[start + 3:end])
                        continue
                cell = _Reader(raw, start, end)
                start, end = _canonical_message_span(cell, 10)
                if not cell.done():
                    return None
                if borrow_large and end - start >= 512:
                    cells.append(view[start:end])
                else:
                    cells.append(bytes(view[start:end]) if mutable else raw[start:end])
            rows.append(cells)
    except WireError:
        return None
    return rows if envelope.done() and len(rows) == count else None


def _canonical_projection_values(
    raw: bytes, start: int, end: int, view: Optional[memoryview],
) -> Optional[List[Optional[Union[bytes, memoryview]]]]:
    row = _Reader(raw, start, end)
    if not raw.startswith(_OK_GET_PREFIX, start, end):
        return None
    row.pos += len(_OK_GET_PREFIX)
    spans = []
    present = None
    while not row.done():
        tag = raw[row.pos]
        if tag == 26:  # repeated values, field 3
            spans.append(_canonical_message_span(row, tag))
        elif tag == 162 and present is None:  # values_present, field 20
            if row.tag() != (20, 2):
                return None
            present = row.bytes_()
        elif row.tag() == (23, 0) and row.varint() == 5:  # result_kind = VALUES
            continue
        else:
            return None
    if present is None or len(present) != (len(spans) + 7) // 8:
        return None
    if view is not None:
        return [
            (view[start:end] if end - start >= 512 else raw[start:end])
            if present[i // 8] & (1 << (i % 8)) else None
            for i, (start, end) in enumerate(spans)
        ]
    if len(spans) >= 32:
        full_bytes, remaining = divmod(len(spans), 8)
        tail_mask = (1 << remaining) - 1
        if (present.count(_FULL_BITMAP_BYTE, 0, full_bytes) == full_bytes
                and (not remaining or present[-1] & tail_mask == tail_mask)):
            return [raw[start:end] for start, end in spans]
    return [
        raw[start:end] if present[i // 8] & (1 << (i % 8)) else None
        for i, (start, end) in enumerate(spans)
    ]


def decode_canonical_grpc_rows(
    raw: bytes, count: int, start: int = 0, end: Optional[int] = None, *, borrow_large: bool = False,
) -> Optional[List[List[Optional[Union[bytes, memoryview]]]]]:
    """Read a successful batch, optionally borrowing large values for internal consumers."""
    if not raw.startswith(_OK_GET_PREFIX, start, end):
        return None
    batch = _Reader(raw, start + len(_OK_GET_PREFIX), end)
    view = memoryview(raw) if borrow_large and len(raw) >= 1024 * 1024 else None
    rows = []
    try:
        while not batch.done():
            if raw[batch.pos] == 24:  # topology_version, field 3
                batch.pos += 1
                batch.varint()
                continue
            if len(rows) == count:
                return None
            start, end = _canonical_message_span(batch, 18)
            values = _canonical_projection_values(raw, start, end, view)
            if values is None:
                return None
            rows.append(values)
    except WireError:
        return None
    return rows if len(rows) == count else None


def decode_canonical_proxy_rows(
    raw: bytes, count: int, decode_batch=decode_canonical_grpc_rows,
) -> Optional[List[List[Optional[Union[bytes, memoryview]]]]]:
    """Read a plain successful ProxyStreamEvent without copying its nested batch."""
    if not raw.startswith(_OK_GET_PREFIX):
        return None
    event = _Reader(raw, len(_OK_GET_PREFIX))
    try:
        if not event.done() and raw[event.pos] == 16:  # topology_version, field 2
            event.pos += 1
            event.varint()
        start, end = _canonical_message_span(event, 34)  # batch_execute, field 4
        if event.done():
            return decode_batch(raw, count, start, end)
    except WireError:
        return None
    return None


def decode_get_response(raw: bytes) -> Dict[str, Any]:
    """``{"status": {...}, "rows": [[bytes | None, ...], ...], "errors": [{...}, ...]}``.

    A missing field is ``None`` and an empty value is ``b""``; they are different cells on the wire.
    """
    reader = _Reader(raw)
    status = _decode_status(b"")
    rows: List[List[Optional[bytes]]] = []
    errors: List[Dict[str, Any]] = []
    end = len(raw)
    while reader.pos < end:
        offset = reader.pos
        if raw[offset] == 18:
            # Canonical row tag. The generic reader still handles other encodings.
            length_offset = offset + 1
            if length_offset < end and (size := raw[length_offset]) < 128:
                start = length_offset + 1
                stop = start + size
                if stop > end:
                    raise WireError("field runs past the end")
                reader.pos = stop
            else:
                reader.pos = length_offset
                start, stop = reader.span()
            rows.append(_decode_cells(raw, start, stop))
            continue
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
