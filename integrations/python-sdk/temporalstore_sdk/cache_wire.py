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


BatchCommand = pb.Command | CacheInsert | DeleteCommand | HashRead | HashWrite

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


def encode_cache_batch(
    shard_id: int, commands: Iterable[BatchCommand], load_version: int | None,
) -> bytes:
    # Let protobuf validate the scalar fields. Their encodings are tiny.
    parts = [pb.BatchExecuteRequest(shard_id=shard_id).SerializeToString()]
    for command in commands:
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


def encode_wrapped_hash_write(shard_id, key, field, nested_field, payload, ttl_ms):
    """Frame a hash field containing one nested protobuf bytes field."""
    if ttl_ms is None:
        kind = "hash_multi_set"
        write = pb.HashMultiSet(key=key)
    else:
        kind = "hash_multi_set_with_ttl"
        write = pb.HashMultiSetWithTtl(key=key, ttl_ms=ttl_ms)
    command_field = pb.Command.DESCRIPTOR.fields_by_name[kind].number
    entries_field = write.DESCRIPTOR.fields_by_name["entries"].number
    value_field = pb.HashEntry.DESCRIPTOR.fields_by_name["value"].number
    write_prefix = write.SerializeToString()
    entry_prefix = pb.HashEntry(field=field).SerializeToString()
    nested_prefix = _length_field(nested_field, len(payload))
    nested_size = len(nested_prefix) + len(payload)
    entry_value_prefix = _length_field(value_field, nested_size)
    entry_size = len(entry_prefix) + len(entry_value_prefix) + nested_size
    entry_header = _length_field(entries_field, entry_size)
    command_size = len(write_prefix) + len(entry_header) + entry_size
    command_header = _length_field(command_field, command_size)
    return b"".join((
        pb.BatchExecuteRequest(shard_id=shard_id).SerializeToString(),
        _length_field(_commands, len(command_header) + command_size),
        command_header, write_prefix, entry_header, entry_prefix, entry_value_prefix,
        nested_prefix, payload,
    ))
