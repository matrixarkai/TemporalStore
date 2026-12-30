# SPDX-License-Identifier: Apache-2.0
"""Internal cache inserts that keep a borrowed tensor until gRPC serialization."""

from dataclasses import dataclass
from typing import Iterable

from temporalstore.v1 import temporalstore_pb2 as pb


@dataclass(frozen=True, slots=True)
class CacheInsert:
    """Insert an immutable cache value. Keep the C-contiguous buffer valid until the RPC starts."""

    key: str
    value: memoryview
    ttl_ms: int | None


@dataclass(frozen=True, slots=True)
class HashWrite:
    """A positional hash write whose field tuple can be shared across rows."""

    fields: tuple[str, ...]
    row: pb.HashBatchSetRow | pb.HashBatchTimestampRow
    ttl_ms: int | None
    timestamp_field: str | None = None

    def legacy_command(self) -> pb.Command:
        command = pb.Command()
        if self.timestamp_field is not None:
            write = command.hash_multi_set_if_timestamp_older
            write.timestamp_field = self.timestamp_field
            write.timestamp_seconds = self.row.timestamp_seconds
            write.timestamp_nanos = self.row.timestamp_nanos
            if self.ttl_ms is not None:
                write.ttl_ms = self.ttl_ms
        elif self.ttl_ms is None:
            write = command.hash_multi_set
        else:
            write = command.hash_multi_set_with_ttl
            write.ttl_ms = self.ttl_ms
        write.key = self.row.key
        for field, value in zip(self.fields, self.row.values, strict=True):
            write.entries.add(field=field, value=value)
        return command


@dataclass(frozen=True, slots=True)
class HashRead:
    """Project shared fields for one key in a routed batch."""

    key: str
    fields: tuple[str, ...]

    def legacy_command(self) -> pb.Command:
        return pb.Command(hash_multi_get=pb.HashMultiGet(key=self.key, fields=self.fields))


@dataclass(frozen=True, slots=True)
class DeleteCommand:
    """Delete one feature history or hash field using a routed key."""

    key: str
    field: str | None
    expanded_size: int

    def ByteSize(self) -> int:
        return self.expanded_size

    def legacy_command(self) -> pb.Command:
        if self.field is None:
            return pb.Command(feature_delete=pb.FeatureDelete(key=self.key))
        return pb.Command(hash_delete=pb.HashDelete(key=self.key, field=self.field))


@dataclass(frozen=True, slots=True)
class WrappedHashField:
    """Set one hash field containing an immutable nested protobuf bytes value."""

    key: str
    field: str
    nested_field: int
    payload: bytes
    ttl_ms: int | None

    def legacy_command(self) -> pb.Command:
        encoded = _length_field(self.nested_field, len(self.payload)) + self.payload
        entry = pb.HashEntry(field=self.field, value=encoded)
        if self.ttl_ms is None:
            return pb.Command(hash_multi_set=pb.HashMultiSet(key=self.key, entries=[entry]))
        return pb.Command(hash_multi_set_with_ttl=pb.HashMultiSetWithTtl(
            key=self.key, entries=[entry], ttl_ms=self.ttl_ms,
        ))


BatchCommand = pb.Command | CacheInsert | DeleteCommand | HashRead | HashWrite | WrappedHashField

_batch = pb.BatchExecuteRequest.DESCRIPTOR.fields_by_name
_insert = pb.StringSetConditional.DESCRIPTOR.fields_by_name
_commands = _batch["commands"].number
_insert_kind = pb.Command.DESCRIPTOR.fields_by_name["string_set_conditional"].number
_key = _insert["key"].number
_value = _insert["value"].number


def _varint(value: int) -> bytes:
    result = bytearray()
    while value > 127:
        result.append(128 | (value & 127))
        value >>= 7
    result.append(value)
    return bytes(result)


def _length_field(number: int, length: int) -> bytes:
    return _varint((number << 3) | 2) + _varint(length)


def _wide_hash_write(rows) -> bool:
    if not rows:
        return False
    count = len(rows)
    threshold = 3 * 1024 * 1024
    sampled = (rows[0].ByteSize(), rows[count // 2].ByteSize(), rows[-1].ByteSize())
    if min(sampled) * count >= threshold:
        return True
    if max(sampled) * count < threshold:
        return False
    # The samples disagree. Size the batch so that a single wide row cannot
    # make an otherwise small request take the large-body path.
    return sum(row.ByteSize() for row in rows) >= threshold


def _shared_hash_write_parts(request_type, rows, fields):
    """Serialize rows without copying them into a second protobuf message."""
    descriptors = request_type.DESCRIPTOR.fields_by_name
    row_number = descriptors["rows"].number
    prefix = {name: value for name, value in fields.items() if descriptors[name].number < row_number}
    suffix = {name: value for name, value in fields.items() if descriptors[name].number > row_number}
    yield request_type(**prefix).SerializeToString()
    for row in rows:
        encoded = row.SerializeToString()
        yield _length_field(row_number, len(encoded))
        yield encoded
    if suffix:
        yield request_type(**suffix).SerializeToString()


def encode_cache_batch(
    shard_id: int, commands: Iterable[BatchCommand], load_version: int | None,
) -> bytes:
    # Let protobuf validate the scalar fields. Their encodings are tiny.
    parts = [pb.BatchExecuteRequest(shard_id=shard_id).SerializeToString()]
    for command in commands:
        if isinstance(command, WrappedHashField):
            body = _wrapped_hash_command_parts(command)
            parts.append(_length_field(_commands, sum(map(len, body))))
            parts.extend(body)
            continue
        if not isinstance(command, CacheInsert):
            body = command.SerializeToString()
            parts.extend((_length_field(_commands, len(body)), body))
            continue
        key = command.key.encode("utf-8")
        key_field = (_length_field(_key, len(key)) + key) if key else b""
        flags = pb.StringSetConditional(condition=pb.STRING_SET_CONDITION_IF_NOT_EXISTS)
        if command.ttl_ms is not None:
            flags.ttl_ms = command.ttl_ms
        suffix = flags.SerializeToString()
        value_size = command.value.nbytes
        value_head = _length_field(_value, value_size) if value_size else b""
        insert_size = len(key_field) + len(value_head) + value_size + len(suffix)
        insert_head = _length_field(_insert_kind, insert_size)
        parts.append(_length_field(_commands, len(insert_head) + insert_size)
                     + insert_head + key_field + value_head)
        if value_size:
            parts.append(command.value)
        parts.append(suffix)
    if load_version is not None:
        parts.append(pb.BatchExecuteRequest(load_version=load_version).SerializeToString())
    return b"".join(parts)


def encode_cache_chunks(shard_id, commands, load_version):
    chunk_bytes = 512 * 1024
    route = pb.CacheUploadFrame.Route(shard_id=shard_id)
    if load_version is not None:
        route.load_version = load_version
    yield pb.CacheUploadFrame(route=route).SerializeToString()
    for command in commands:
        value = command.value.cast("B")
        insert = pb.CacheUploadFrame.Insert(key=command.key, value_bytes=value.nbytes)
        if command.ttl_ms is not None:
            insert.ttl_ms = command.ttl_ms
        yield pb.CacheUploadFrame(insert=insert).SerializeToString()
        for start in range(0, value.nbytes, chunk_bytes):
            part = value[start:start + chunk_bytes]
            yield b"".join((_length_field(3, part.nbytes), part))


def _wrapped_hash_command_parts(command: WrappedHashField) -> tuple[bytes, ...]:
    if command.ttl_ms is None:
        kind = "hash_multi_set"
        write = pb.HashMultiSet(key=command.key)
    else:
        kind = "hash_multi_set_with_ttl"
        write = pb.HashMultiSetWithTtl(key=command.key, ttl_ms=command.ttl_ms)
    command_field = pb.Command.DESCRIPTOR.fields_by_name[kind].number
    entries_field = write.DESCRIPTOR.fields_by_name["entries"].number
    value_field = pb.HashEntry.DESCRIPTOR.fields_by_name["value"].number
    write_prefix = write.SerializeToString()
    entry_prefix = pb.HashEntry(field=command.field).SerializeToString()
    nested_prefix = _length_field(command.nested_field, len(command.payload))
    nested_size = len(nested_prefix) + len(command.payload)
    entry_value_prefix = _length_field(value_field, nested_size)
    entry_size = len(entry_prefix) + len(entry_value_prefix) + nested_size
    entry_header = _length_field(entries_field, entry_size)
    command_size = len(write_prefix) + len(entry_header) + entry_size
    return (
        _length_field(command_field, command_size), write_prefix, entry_header,
        entry_prefix, entry_value_prefix, nested_prefix, command.payload,
    )


def encode_wrapped_hash_write(shard_id, key, field, nested_field, payload, ttl_ms):
    """Frame a hash field containing one nested protobuf bytes field."""
    return encode_cache_batch(shard_id, [WrappedHashField(key, field, nested_field, payload, ttl_ms)], None)


def encode_proxy_wrapped_hash_write(
    namespace: str, table: str, command: WrappedHashField, *, acknowledge_only: bool = False,
) -> bytes:
    request = pb.ProxyStreamRequest(namespace_name=namespace, table_name=table)
    if acknowledge_only and hasattr(request, "acknowledge_only"):
        request.acknowledge_only = True
    prefix = request.SerializeToString()
    body = _wrapped_hash_command_parts(command)
    command_size = sum(map(len, body))
    command_header = _length_field(_commands, command_size)
    batch_field = pb.ProxyStreamRequest.DESCRIPTOR.fields_by_name["batch_execute"].number
    batch_header = _length_field(batch_field, len(command_header) + command_size)
    return b"".join((prefix, batch_header, command_header, *body))
