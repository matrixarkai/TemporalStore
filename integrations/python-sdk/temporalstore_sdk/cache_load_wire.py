# SPDX-License-Identifier: Apache-2.0
"""Internal views over gRPC replies for large string loads."""

from ctypes import addressof, c_char
from dataclasses import dataclass
from itertools import islice

from temporalstore.v1 import temporalstore_pb2 as pb


@dataclass(frozen=True, slots=True)
class LoadReply:
    status: pb.Status
    value: memoryview
    value_present: bool


@dataclass(frozen=True, slots=True)
class LoadBatch:
    status: pb.Status
    responses: list[LoadReply]


_batch_fields = pb.BatchExecuteResponse.DESCRIPTOR.fields_by_name
_reply_fields = pb.CommandResponse.DESCRIPTOR.fields_by_name
_batch_status = _batch_fields["status"].number
_responses = _batch_fields["responses"].number
_reply_status = _reply_fields["status"].number
_value = _reply_fields["value"].number
_value_present = _reply_fields["value_present"].number
_result_kind = _reply_fields["result_kind"].number


def _varint(data, offset, end):
    value = 0
    for shift in range(0, 70, 7):
        if offset >= end:
            raise ValueError("truncated protobuf field")
        byte = data[offset]
        offset += 1
        if shift == 63 and byte > 1:
            raise ValueError("protobuf integer exceeds 64 bits")
        value |= (byte & 127) << shift
        if byte < 128:
            return value, offset
    raise ValueError("invalid protobuf integer")


def _length_fields(data, offset, end, *, varint_fields=()):
    while offset < end:
        tag, offset = _varint(data, offset, end)
        number, wire = divmod(tag, 8)
        if number in varint_fields and wire == 0:
            value, offset = _varint(data, offset, end)
            yield number, value
        elif wire == 2:
            length, offset = _varint(data, offset, end)
            limit = offset + length
            if limit > end:
                raise ValueError("truncated length-delimited field")
            yield number, data[offset:limit]
            offset = limit
        else:
            raise ValueError("non-load response field")


def _read_reply(data):
    status = pb.Status()
    value = data[:0]
    present = False
    for field, contents in _length_fields(data, 0, len(data), varint_fields=(_value_present, _result_kind)):
        if field == _reply_status:
            status.MergeFromString(contents)
        elif field == _value:
            value = contents
        elif field == _value_present and isinstance(contents, int):
            present = bool(contents)
        elif field == _result_kind and contents == pb.COMMAND_RESULT_KIND_BYTES:
            continue
        else:
            raise ValueError("non-load response field")
    return LoadReply(status, value, present)


def decode_load_batch(encoded: bytes) -> LoadBatch | pb.BatchExecuteResponse:
    """Use views for ordinary load replies and the generated decoder for other shapes."""
    data = memoryview(encoded)
    status = pb.Status()
    replies = []
    try:
        for field, contents in _length_fields(data, 0, len(data)):
            if field == _batch_status:
                status.MergeFromString(contents)
            elif field == _responses:
                replies.append(_read_reply(contents))
            else:
                raise ValueError("non-load batch field")
    except ValueError:
        return pb.BatchExecuteResponse.FromString(encoded)
    return LoadBatch(status, replies)


def nonoverlapping_destinations(buffers):
    ranges = []
    try:
        for buffer in buffers:
            if buffer.nbytes:
                start = addressof(c_char.from_buffer(buffer))
                ranges.append((start, start + buffer.nbytes))
    except (TypeError, BufferError):
        return False
    ranges.sort()
    return all(end <= start for (_, end), (start, _) in zip(ranges, islice(ranges, 1, None)))


def copy_string_chunks(replies, destinations, *, grouped=False):
    """Copy complete rows into caller-owned destinations as fragments arrive."""
    from .metadata import MetadataError

    def check(status):
        if not status.ok:
            raise MetadataError(status.code, status.message)

    def header(kind):
        encoded = next(replies, None)
        if encoded is None:
            raise ValueError("incomplete string read stream")
        frame = pb.StringReadChunk.FromString(encoded)
        if frame.WhichOneof("part") != kind:
            raise ValueError("unexpected string read frame")
        return getattr(frame, kind)

    replies = iter(replies)
    check(header("status"))
    hits = []
    for destination in destinations:
        row = header("row")
        check(row.status)
        length = row.value_bytes
        if length and not row.value_present:
            raise ValueError("string read supplied bytes for a missing value")
        present = row.value_present and length > 0
        if grouped:
            found = [present and length == len(target) for target in destination]
            matching = [target for target, hit in zip(destination, found) if hit]
            hits.extend(found)
        else:
            found = present and length == len(destination)
            hits.append(found)
        offset = 0
        while offset < length:
            encoded = next(replies, None)
            if encoded is None:
                raise ValueError("incomplete string read value")
            body = memoryview(encoded)
            ((field, data),) = _length_fields(body, 0, len(body))
            if field != 3 or len(data) != min(512 * 1024, length - offset):
                raise ValueError("invalid string read fragment")
            end = offset + len(data)
            if grouped:
                for target in matching:
                    target[offset:end] = data
            elif found:
                destination[offset:end] = data
            offset = end
            del data, body, encoded
    if next(replies, None) is not None:
        raise ValueError("unexpected trailing string read frame")
    return hits
