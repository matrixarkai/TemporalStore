# SPDX-License-Identifier: Apache-2.0
"""Feast commands through the shared table-routed Python SDK."""

import asyncio
import os
from collections import deque
from dataclasses import dataclass
from functools import partial
from itertools import chain, islice
from time import monotonic

from google.protobuf.message import DecodeError

import temporalstore_sdk
from temporalstore_sdk import (
    CommandClient, MetadataClient, ProxyCommandClient, ProxyTableClient, TableClient, commands as pb, decode_hash_entries, decode_integer,
    decode_value, decode_values,
)

from temporalstore_sdk.values import decode_bitmap_projection
from temporalstore_sdk.cache_wire import HashRead, HashWrite, WrappedHashField, encode_cache_batch, _wide_hash_write, _shared_hash_write_parts, _length_field

from . import _wire
from .client import TemporalStoreClient, TemporalStoreCommandError, _BinaryProjectionRows, _required_binary

_BATCH_COMMAND_OVERHEAD = 8
_EXPANDED_PROJECTION_OVERHEAD = 11
_WIDE_WRITE_PAYLOAD_BYTES = 1024 * 1024
_WIDE_WRITE_MEAN_CELL_BYTES = 512


def _wide_projection_payload(rows, columns):
    if sum(map(len, rows[0][-1])) < columns * _WIDE_WRITE_MEAN_CELL_BYTES:
        return False
    return sum(len(value) for row in rows for value in row[-1]) >= max(
        _WIDE_WRITE_PAYLOAD_BYTES, len(rows) * columns * _WIDE_WRITE_MEAN_CELL_BYTES,
    )


def _validate_projection_rows(rows, columns):
    if any(len(row[-1]) != columns for row in rows):
        raise ValueError("feature fields and values must have matching lengths")


class _SerializedFeatureValues(list):
    """An internal row whose values came from protobuf serialization."""

    __slots__ = ()


def _append_entries(entries, fields, values):
    if len(fields) != len(values):
        raise ValueError("feature fields and values must have matching lengths")
    for field, value in zip(fields, values):
        entries.add(field=field, value=_required_binary(value))


def _hash_set_command(key, fields, values, ttl_ms):
    command = pb.Command()
    if ttl_ms is None:
        write = command.hash_multi_set
    else:
        write = command.hash_multi_set_with_ttl
        write.ttl_ms = ttl_ms
    write.key = key
    _append_entries(write.entries, fields, values)
    return command


def _command(document):
    kind = document["kind"]
    if (
        (kind == "feature_append" and len(document) == 3)
        or (kind == "feature_append_with_ttl" and len(document) == 4 and "ttl_ms" in document)
    ):
        points = document.get("points")
        # Materialization commonly emits one point per series.
        if type(points) is list and len(points) == 1 and type(points[0]) is dict and "key" in document:
            point = points[0]
            value = point["value"]
            if type(value) is not bytes:
                points = [{**point, "value": _required_binary(value)}]
            if kind == "feature_append":
                return pb.Command(feature_append={"key": document["key"], "points": points})
            return pb.Command(feature_append_with_ttl={
                "key": document["key"], "points": points, "ttl_ms": document["ttl_ms"],
            })
    fields = dict(document)
    del fields["kind"]
    descriptor = pb.Command.DESCRIPTOR.fields_by_name.get(kind)
    if descriptor is None:
        raise ValueError(f"command {kind} is unavailable over gRPC")
    if "entries" in fields:
        fields["entries"] = [
            {"field": name, "value": _required_binary(value)} for name, value in fields["entries"]
        ]
    for name in ("value", "member", "after"):
        if name in fields:
            field = descriptor.message_type.fields_by_name.get(name)
            if field is not None and field.type == field.TYPE_BYTES:
                fields[name] = _required_binary(fields[name])
    if "points" in fields:
        points = fields["points"]
        if not isinstance(points, (list, tuple)) or not all(type(point["value"]) is bytes for point in points):
            fields["points"] = [{**point, "value": _required_binary(point["value"])} for point in points]
    if kind == "set_add_many":
        members = fields["members"]
        if not isinstance(members, (list, tuple)) or not all(type(member) is bytes for member in members):
            fields["members"] = [_required_binary(member) for member in members]
    return pb.Command(**{kind: fields})


def _response(command, response):
    if not response.status.ok:
        raise TemporalStoreCommandError(response.status.code, response.status.message)
    if response.HasField("values_present"):
        return {"kind": "values", "values": decode_values(response)}
    if response.HasField("value_present"):
        return {"kind": "bytes", "value": decode_value(response)}
    kind = command.WhichOneof("kind")
    if kind == "hash_get_all":
        return {"kind": "hash_entries", "entries": decode_hash_entries(response)}
    if kind in {"feature_agg_query", "feature_proto_agg_query"}:
        return {"kind": "aggregate", "value": decode_integer(response)}
    if response.HasField("integer"):
        return {"kind": "integer", "value": decode_integer(response)}
    return {"kind": "members", "members": list(response.values)}


@dataclass(frozen=True, slots=True)
class _SingleHistoryWrite:
    key: str
    timestamp_ms: int
    value: bytes
    ttl_ms: int | None

    def command(self):
        point = {"timestamp_ms": self.timestamp_ms, "value": self.value}
        if self.ttl_ms is None:
            return pb.Command(feature_append={"key": self.key, "points": [point]})
        return pb.Command(feature_append_with_ttl={
            "key": self.key, "points": [point], "ttl_ms": self.ttl_ms,
        })


def _prepare_write(document):
    kind = document.get("kind")
    if (type(document) is dict and
            ((kind == "feature_append" and len(document) == 3)
             or (kind == "feature_append_with_ttl" and len(document) == 4 and "ttl_ms" in document))):
        key, points = document.get("key"), document.get("points")
        if (type(key) is str and key.isascii() and type(points) is list
                and len(points) == 1 and type(points[0]) is dict and len(points[0]) == 2):
            timestamp, value = points[0].get("timestamp_ms"), points[0].get("value")
            ttl_ms = document.get("ttl_ms")
            if (type(timestamp) is int and 0 <= timestamp < (1 << 64) and type(value) is bytes
                    and (kind == "feature_append" or (type(ttl_ms) is int and 0 <= ttl_ms < (1 << 64)))):
                return _SingleHistoryWrite(key, timestamp, value, ttl_ms)
    return _command(document)


class TableFeastClient(TemporalStoreClient):
    """Use TemporalStore table placement for Feast reads and writes."""

    def __init__(
        self, meta_url, namespace, table_name, *limits, proxy_target=None, max_async_read_batch_commands=None,
    ):
        super().__init__(*limits, max_async_read_batch_commands=max_async_read_batch_commands)
        self._metadata = MetadataClient(
            meta_url, credential_provider=lambda: os.environ.get("TS_META_ADMIN_TOKEN"),
            require_grpc=True,
            timeout_seconds=self.timeout_seconds,
        )
        self._proxy = ProxyCommandClient(proxy_target) if proxy_target else None
        if self._proxy is None:
            self._table = TableClient(
                self._metadata, namespace, table_name, timeout_seconds=self.timeout_seconds, parallel_reads=True,
            )
        else:
            self._table = _ProxyGrpcCommands(ProxyTableClient(
                self._metadata, self._proxy, namespace, table_name, timeout_seconds=self.timeout_seconds,
            ))
        self._interleaved_conditional_write_supported = False

    def _request_encoded(self, path, body, content_type="application/json"):
        raise RuntimeError("Feast command operations require the protobuf transport")

    def _groups(self, commands, max_commands, size_of=None):
        group, size = [], 0
        for command in commands:
            command_bytes = (
                command.ByteSize() if size_of is None else size_of(command)
            ) + _BATCH_COMMAND_OVERHEAD
            if group and (len(group) == max_commands or
                          size + command_bytes > self.max_batch_request_bytes):
                yield group
                group, size = [], 0
            group.append(command)
            size += command_bytes
        if group:
            yield group

    def _batch(self, documents, max_commands):
        commands = [_command(document) for document in documents]
        return [
            _response(command, response)
            for group in self._groups(commands, max_commands)
            for command, response in zip(group, self._table.batch_execute(group))
        ]

    def batch_execute(self, commands):
        return self._batch(commands, self.max_batch_commands)

    def batch_feature_aggregates(self, documents):
        return self._read_aggregate_commands(_command(document) for document in documents)

    @property
    def batch_feature_aggregate_windows(self):
        if (
            getattr(self.batch_execute, "__func__", None) is TableFeastClient.batch_execute
            and getattr(self.batch_feature_aggregates, "__func__", None) is TableFeastClient.batch_feature_aggregates
        ):
            return self._read_aggregate_windows
        return None

    def _read_aggregate_windows(self, windows):
        def commands(group):
            for key, kind, start_ms, end_ms, aggregator, count in group:
                command = pb.Command()
                query = getattr(command, kind)
                query.key = key
                query.start_ms = start_ms
                query.end_ms = end_ms
                query.aggregator = aggregator
                if count is not None:
                    query.count = count
                yield command

        if len(windows) == 1 and type(self._table) is _DirectGrpcCommands:
            return [self._decode_aggregate_value(self._table.execute(next(commands(windows))))]

        routed_read = (
            self._table.routed_shared_feature_aggregate
            if getattr(type(self._table), "routed_shared_feature_aggregate", None) is not None else None
        )
        shared_read = (
            self._table.shared_feature_aggregate
            if getattr(type(self._table), "shared_feature_aggregate", None) is not None else None
        )
        shared_request = getattr(pb, "SharedFeatureAggregateRequest", None)
        if (
            len(windows) > 1 and (shared_read is not None or routed_read is not None)
            and shared_request is not None
            and getattr(self._table, "_shared_aggregate_supported", None) is not False
        ):
            key, kind, start_ms, end_ms, aggregator, count = windows[0]
            same_key = all(
                row[0] == key and row[1] == kind and row[4] == aggregator
                for row in windows
            )
            shared_options = windows[0][1:]
            same_window = not same_key and all(row[1:] == shared_options for row in windows)
            can_index = (
                hasattr(shared_request, "Indexed")
                and getattr(self._table, "_indexed_aggregate_supported", None) is not False
                and all(row[1] == kind and row[4] == aggregator for row in windows)
            )
            if same_key or same_window or can_index:
                max_rows = min(4096, self.max_batch_commands)
                result = []
                for start in range(0, len(windows), max_rows):
                    group = windows[start:start + max_rows]
                    key_chars = len(key) * len(group) if same_key else sum(len(row[0]) for row in group)
                    # Bound expansion on the server even when a shared key is large.
                    if 4 * key_chars + 4096 * len(group) > 32 * 1024 * 1024:
                        result.extend(self._read_aggregate_commands(commands(group)))
                        continue
                    request = shared_request(
                        shard_id=self.shard_id, aggregator=aggregator,
                        protobuf_values=kind == "feature_proto_agg_query",
                    )
                    if "packed_reply" in request.DESCRIPTOR.fields_by_name:
                        request.packed_reply = True
                    if same_key:
                        request.windows.key = key
                        for _, _, start_at, end_at, _, limit in group:
                            window = request.windows.windows.add(start_ms=start_at, end_ms=end_at)
                            if limit is not None:
                                window.count = limit
                    elif same_window:
                        request.keys.keys.extend(row[0] for row in group)
                        request.keys.window.start_ms = start_ms
                        request.keys.window.end_ms = end_ms
                        if count is not None:
                            request.keys.window.count = count
                    else:
                        keys = {}
                        coordinates = {}
                        rows = []
                        for key_at, _, start_at, end_at, _, limit in group:
                            rows.append(keys.setdefault(key_at, len(keys)))
                            window = (start_at, end_at, limit)
                            rows.append(coordinates.setdefault(window, len(coordinates)))
                        if len(keys) + len(coordinates) >= len(group):
                            result.extend(self._read_aggregate_commands(commands(group)))
                            continue
                        request.indexed.keys.extend(keys)
                        for start_at, end_at, limit in coordinates:
                            window = request.indexed.windows.add(start_ms=start_at, end_ms=end_at)
                            if limit is not None:
                                window.count = limit
                        request.indexed.rows.extend(rows)
                    responses = None
                    if request.ByteSize() <= self.max_batch_request_bytes:
                        if routed_read is not None:
                            response = routed_read(request)
                            if response is not None:
                                responses = _validated_aggregate_responses(response, len(group))
                        else:
                            responses = shared_read(request, len(group))
                    if responses is None:
                        if getattr(self._table, "_shared_aggregate_supported", None) is False:
                            result.extend(self._read_aggregate_commands(commands(windows[start:])))
                            break
                        result.extend(self._read_aggregate_commands(commands(group)))
                    else:
                        result.extend(self._decode_aggregate_value(response) for response in responses)
                return result
        return self._read_aggregate_commands(commands(windows))

    @staticmethod
    def _decode_aggregate_value(response):
        if type(response) is int:
            return response
        if not response.status.ok:
            raise TemporalStoreCommandError(response.status.code, response.status.message)
        if response.HasField("values_present") or response.HasField("value_present"):
            raise ValueError("unexpected feature aggregate response")
        return decode_integer(response)

    def _read_aggregate_commands(self, commands):
        return [
            self._decode_aggregate_value(response)
            for group in self._groups(commands, self.max_batch_commands)
            for response in self._table.batch_execute(group)
        ]

    def execute(self, command):
        return self.batch_execute([command])[0]

    def batch_write(self, commands):
        # Validate all commands before sending the first mutating batch.
        delete_command = getattr(temporalstore_sdk, "DeleteCommand", None)
        if delete_command is None or not commands or (
            isinstance(commands, list)
            and commands[0].get("kind") not in ("hash_delete", "feature_delete")
        ):
            prepared = [_prepare_write(document) for document in commands]
            self._write_commands(
                (row.command() if type(row) is _SingleHistoryWrite else row for row in prepared),
                acknowledge_only=True,
            )
            return
        prepared = []
        for document in commands:
            key = document.get("key")
            kind = document.get("kind")
            field = document.get("field")
            if type(key) is str and (
                (kind == "feature_delete" and len(document) == 2)
                or (kind == "hash_delete" and len(document) == 3 and type(field) is str)
            ):
                key_bytes = len(key) if key.isascii() else len(key.encode("utf-8"))
                field_bytes = 0 if field is None else (
                    len(field) if field.isascii() else len(field.encode("utf-8"))
                )
                prepared.append(delete_command(key, field, key_bytes + field_bytes + 20))
            else:
                prepared.append(_command(document))
        self._write_commands(prepared, acknowledge_only=True)

    def _write_commands(self, commands, size_of=None, *, acknowledge_only=False):
        for group in self._groups(commands, self.max_write_batch_commands, size_of):
            self._write_batch(group, acknowledge_only=acknowledge_only)

    def _write_batch(self, group, *, acknowledge_only):
        write_failures = getattr(type(self._table), "batch_write_failures", None)
        first = group[0]
        if write_failures is not None and (acknowledge_only
                or type(first) is getattr(temporalstore_sdk, "DeleteCommand", None) or (
            isinstance(first, pb.Command)
            and first.WhichOneof("kind") in ("hash_delete", "feature_delete")
        )):
            responses = write_failures(self._table, group)
        else:
            responses = self._table.batch_execute(group)
        for response in responses:
            if not response.status.ok:
                raise TemporalStoreCommandError(response.status.code, response.status.message)

    def _projection(self, keys, fields):
        if not keys:
            return
        template = pb.Command(hash_multi_get=pb.HashMultiGet(fields=fields))
        for key in keys:
            command = pb.Command()
            command.CopyFrom(template)
            command.hash_multi_get.key = key
            yield command

    def _projection_groups(self, keys, fields, max_commands=None):
        if max_commands is None:
            max_commands = self.max_batch_commands
        else:
            max_commands = min(max_commands, self.max_batch_commands)
        if not keys:
            return iter(())
        hash_read = getattr(temporalstore_sdk, "HashRead", None)
        if hash_read is None or max_commands == 1:
            return self._groups(self._projection(keys, fields), max_commands)
        template = pb.HashMultiGet(fields=fields)
        shared_fields = tuple(template.fields)
        # Bound the expanded request as well, for fallback to older peers.
        row_overhead = template.ByteSize() + _EXPANDED_PROJECTION_OVERHEAD

        def size_of(command):
            return row_overhead + self._projection_key_size(command.key)

        commands = (
            hash_read(key if type(key) is str else pb.HashMultiGet(key=key).key, shared_fields)
            for key in keys
        )
        return self._groups(commands, max_commands, size_of)

    @staticmethod
    def _projection_key_size(key):
        if type(key) is not str:
            key = pb.HashMultiGet(key=key).key
        return len(key) if key.isascii() else len(key.encode("utf-8"))

    def async_projection_spans_batches(self, keys, fields):
        return self.projection_spans_batches(keys, fields, self.max_async_read_batch_commands)

    def projection_spans_batches(self, keys, fields, max_commands=None):
        count = len(keys)
        if max_commands is None:
            max_commands = self.max_batch_commands
        else:
            max_commands = min(max_commands, self.max_batch_commands)
        if count > max_commands:
            return True
        if count < 2:
            return False
        if getattr(temporalstore_sdk, "HashRead", None) is None:
            sizes = (
                command.ByteSize() + _BATCH_COMMAND_OVERHEAD
                for command in self._projection(keys, fields)
            )
            remaining = self.max_batch_request_bytes
        else:
            # Use the same expanded-request budget as _projection_groups.
            row_overhead = (
                pb.HashMultiGet(fields=fields).ByteSize()
                + _EXPANDED_PROJECTION_OVERHEAD
                + _BATCH_COMMAND_OVERHEAD
            )
            remaining = self.max_batch_request_bytes - count * row_overhead
            sizes = map(self._projection_key_size, keys)
        for size in sizes:
            remaining -= size
            if remaining < 0:
                return True
        return False

    _projection_rows_type = _BinaryProjectionRows

    def _iter_projection(self, commands):
        yield from self._projection_rows(self._table.batch_execute(commands))

    @staticmethod
    def _projection_rows(responses):
        for response in responses:
            if type(response) is list:
                yield response
                continue
            if not response.status.ok:
                raise TemporalStoreCommandError(response.status.code, response.status.message)
            yield decode_values(response)

    def _read_projection(self, commands):
        return _BinaryProjectionRows(self._iter_projection(commands))

    def _iter_shared_hash_reads(self, keys, fields):
        for group in self._projection_groups(keys, fields):
            yield from self._iter_projection(group)

    async def batch_hash_multi_get_async(self, keys, fields):
        return await self._read_projection_batches_async(keys, fields, self._read_projection_async, _BinaryProjectionRows)

    async def _read_projection_async(self, group, decode=None, *, borrow_large=False):
        decode_wire = _wire.decode_canonical_grpc_rows
        if borrow_large:
            decode_wire = partial(decode_wire, borrow_large=True)
        project = getattr(type(self._table), "batch_project_async", None)
        if project is not None:
            project_wire = getattr(type(self._table), "batch_project_bitmap_wire_async", None)
            if project_wire is None:
                project_wire = getattr(type(self._table), "batch_project_wire_async", None)
            if project_wire is not None:
                responses = await project_wire(self._table, group, decode_wire)
            else:
                responses = await project(self._table, group)
            if isinstance(responses, bytes):
                def finish_wire():
                    rows = decode_wire(responses, len(group))
                    if rows is None:
                        batch = pb.BatchExecuteResponse.FromString(responses)
                        rows = self._projection_rows(_validated_batch_responses(batch, len(group)))
                    return _BinaryProjectionRows(rows) if decode is None else decode(rows)

                return await asyncio.to_thread(finish_wire)

            def finish():
                rows = self._projection_rows(responses)
                return _BinaryProjectionRows(rows) if decode is None else decode(rows)

            first = group[0]
            fields = first.fields if isinstance(first, HashRead) else first.hash_multi_get.fields
            if decode is not None and any(type(response) is list for response in responses):
                return await asyncio.to_thread(finish)
            if responses and type(responses[0]) is list and all(type(response) is list for response in responses):
                return finish()
            if len(group) * len(fields) > 256 or sum(
                response.ByteSize() for response in responses if type(response) is not list
            ) > 256 * 1024:
                return await asyncio.to_thread(finish)
            return finish()
        if decode is None:
            return await asyncio.to_thread(self._read_projection, group)
        return await asyncio.to_thread(lambda: decode(self._iter_projection(group)))

    @property
    def supports_async_projection_stream(self):
        return (
            getattr(self.batch_hash_multi_get_async, "__func__", None)
            is TableFeastClient.batch_hash_multi_get_async
        )

    def _iter_online_projection_batches_async(self, keys, fields):
        read = self._read_online_projection_async if self.max_async_read_batches > 1 else None
        return self.iter_projection_batches_async(keys, fields, _read_group=read)

    async def iter_projection_batches_async(self, keys, fields, *, _read_group=None):
        read = _read_group or self._read_projection_async
        groups = self._projection_groups(keys, fields, self.max_async_read_batch_commands)
        if self.max_async_read_batches == 1:
            for group in groups:
                yield await read(group)
            return

        # Keep only the configured number of RPCs ahead of the ordered consumer.
        pending = deque()
        try:
            pending.extend(
                asyncio.create_task(read(group))
                for group in islice(groups, self.max_async_read_batches)
            )
            while pending:
                yield await pending.popleft()
                group = next(groups, None)
                if group is not None:
                    pending.append(asyncio.create_task(read(group)))
        finally:
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    async def decode_hash_multi_get_async(self, keys, fields, decode, *, _read_group=None):
        if (
            not self.supports_async_projection_stream
            or getattr(self.batch_hash_multi_get, "__func__", None)
            is not TemporalStoreClient.batch_hash_multi_get
        ):
            return None

        project = _read_group or self._read_projection_async

        async def read(group):
            return await project(group, decode)

        return await self._read_projection_batches_async(keys, fields, read, list)

    async def _read_online_projection_async(self, group, decode=None):
        return await self._read_projection_async(group, decode, borrow_large=True)

    async def _batch_online_projection_async(self, keys, fields):
        if not self.supports_async_projection_stream:
            return await self.batch_hash_multi_get_async(keys, fields)
        return await self._read_projection_batches_async(
            keys, fields, self._read_online_projection_async, _BinaryProjectionRows,
        )

    async def _decode_online_projection_async(self, keys, fields, decode):
        return await self.decode_hash_multi_get_async(
            keys, fields, decode, _read_group=self._read_online_projection_async,
        )

    async def _read_projection_batches_async(self, keys, fields, read, result_type):
        groups = self._projection_groups(keys, fields, self.max_async_read_batch_commands)
        initial = list(islice(groups, self.max_async_read_batches))
        if not initial:
            return []
        if len(initial) == 1:
            results = await read(initial[0])
            for group in groups:
                results.extend(await read(group))
            return results

        batches = [None] * len(initial)

        async def read_batches(index, group):
            while group is not None:
                batches[index] = await read(group)
                group = next(groups, None)
                if group is not None:
                    index = len(batches)
                    batches.append(None)

        workers = [asyncio.create_task(read_batches(index, group)) for index, group in enumerate(initial)]
        try:
            await asyncio.gather(*workers)
        except BaseException:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise
        return result_type(chain.from_iterable(batches))

    @property
    def write_prepared_history(self):
        if getattr(self.batch_write, "__func__", None) is TableFeastClient.batch_write:
            return self._write_prepared_history
        return None

    def _write_prepared_history(self, latest, series_groups, tracking, ttl_ms):
        # Check the unsigned protobuf fields before a partial write can occur.
        if ttl_ms is not None and not 0 <= ttl_ms < 1 << 64:
            raise ValueError("invalid history TTL")
        for series in series_groups:
            for points in series.values():
                if any(not 0 <= timestamp < 1 << 64 for timestamp, _ in points):
                    raise ValueError("invalid history timestamp")

        def commands():
            latest.reverse()
            while latest:
                key, fields, values = latest.pop()
                yield _hash_set_command(key, fields, values, ttl_ms)
            for series in series_groups:
                for key in tuple(series):
                    points = series.pop(key)
                    command = pb.Command()
                    if ttl_ms is None:
                        append = command.feature_append
                    else:
                        append = command.feature_append_with_ttl
                        append.ttl_ms = ttl_ms
                    append.key = key
                    for timestamp, value in points:
                        encoded = value if type(value) is bytes else value.SerializeToString()
                        append.points.add(timestamp_ms=timestamp, value=encoded)
                    yield command
            for document in tracking:
                yield _command(document)

        self._write_commands(commands(), acknowledge_only=True)

    def write_latest_projection(
        self, fields, timestamps, feature_rows, *, conditional, ttl_ms, interleaved=False,
    ):
        write = self.batch_hash_timestamp_set if conditional else self.batch_hash_multi_set
        stock_writer = (
            TableFeastClient.batch_hash_timestamp_set if conditional else TableFeastClient.batch_hash_multi_set
        )
        if getattr(write, "__func__", None) is not stock_writer:
            return None
        if conditional and interleaved:
            write = self.batch_hash_timestamp_set_interleaved
        use_wide_http = isinstance(self._table, _DirectHttpCommands) and (
            not (conditional and interleaved)
            or getattr(write, "__func__", None) is DirectHttpFeastClient.batch_hash_timestamp_set_interleaved
        )
        wide_grpc_writer = None
        if isinstance(self._table, _DirectGrpcCommands):
            if conditional and not interleaved:
                wide_grpc_writer = self._table.wide_timestamp_writer
            elif not conditional:
                wide_grpc_writer = self._table.wide_set_writer

        def encode_rows():
            previous_stamp = None
            encoded_stamp = b""
            for key, stamp in timestamps.items():
                if stamp is not previous_stamp:
                    encoded_stamp = stamp.SerializeToString()
                    previous_stamp = stamp
                values = _SerializedFeatureValues([encoded_stamp])
                values += [value.SerializeToString() for value in feature_rows[key].values()]
                if conditional:
                    yield key, stamp.seconds, stamp.nanos, values
                else:
                    yield key, values

        field_overhead = 160 + sum(4 * len(field) + 8 for field in fields)

        def size_of(row):
            key, values = row[0], row[-1]
            return field_overhead + 4 * len(key) + 33 + sum(map(len, values)) + 5 * len(values)

        skipped = 0
        for group in self._groups(encode_rows(), self.max_write_batch_commands, size_of):
            if use_wide_http:
                counts = self._table.write_wide_projection(
                    fields, group, ttl_ms, conditional=conditional, interleaved=interleaved,
                )
                self._interleaved_conditional_write_supported = self._table._interleaved_conditional_write_supported
                if counts is not None:
                    skipped += counts[1]
                    continue
            if wide_grpc_writer is not None and _wide_projection_payload(group, len(fields)):
                counts = wide_grpc_writer(fields, group, ttl_ms)
                if counts is None:
                    if conditional:
                        _, batch_skipped = self._write_timestamp_rows(
                            fields, fields[0], group, ttl_ms, interleaved=False, compact=False,
                        )
                        skipped += batch_skipped
                    else:
                        self._write_hash_rows(fields, group, ttl_ms, shared=False)
                else:
                    skipped += counts[1]
                continue
            if conditional:
                _, batch_skipped = write(fields, fields[0], group, ttl_ms=ttl_ms)
                skipped += batch_skipped
            else:
                write(fields, group, ttl_ms=ttl_ms)
        return skipped

    def batch_hash_multi_set(self, fields, rows, request_upper_bound=None, ttl_ms=None):
        self._write_hash_rows(fields, rows, ttl_ms)

    def _write_hash_rows(self, fields, rows, ttl_ms, *, shared=True):
        hash_write = getattr(temporalstore_sdk, "HashWrite", None)
        if (shared and hash_write is not None and hasattr(pb, "SharedHashBatchSetRequest")
                and (len(fields) >= 4 or isinstance(self._table, _DirectHttpCommands))):
            template = pb.SharedHashBatchSetRequest(fields=fields, ttl_ms=ttl_ms)
            shared_fields = tuple(template.fields)
            packed_rows = []
            for key, values in rows:
                if len(values) != len(shared_fields):
                    raise ValueError("feature fields and values must have matching lengths")
                encoded = values if type(values) is _SerializedFeatureValues else map(_required_binary, values)
                row = pb.HashBatchSetRow(key=key, values=encoded)
                packed_rows.append(row)
            # Validate every row up front but keep wrappers only for the active batch.
            commands = (hash_write(shared_fields, row, ttl_ms) for row in packed_rows)
            # Keep the same limit when a server requires the expanded encoding.
            legacy_overhead = template.ByteSize() + 6 * len(shared_fields) + 5
            self._write_commands(
                commands, lambda command: command.row.ByteSize() + legacy_overhead,
                acknowledge_only=True,
            )
            return
        commands = [_hash_set_command(key, fields, values, ttl_ms) for key, values in rows]
        self._write_commands(commands, acknowledge_only=True)

    def batch_hash_timestamp_set(
        self, fields, timestamp_field, rows, request_upper_bound=None, ttl_ms=None,
    ):
        return self._write_timestamp_rows(fields, timestamp_field, rows, ttl_ms, interleaved=False)

    def _write_timestamp_rows(self, fields, timestamp_field, rows, ttl_ms, *, interleaved, compact=True):
        hash_write = getattr(temporalstore_sdk, "HashWrite", None)
        compact_counts = getattr(type(self._table), "batch_timestamp_counts", None)
        if (hash_write is not None
                and (len(fields) >= 4 or compact_counts is not None
                     or isinstance(self._table, _DirectGrpcCommands))
                and "load_version" in pb.HashBatchTimestampRequest.DESCRIPTOR.fields_by_name):
            template = pb.HashBatchTimestampRequest(
                fields=fields, timestamp_field=timestamp_field, ttl_ms=ttl_ms,
            )
            shared_fields = tuple(template.fields)
            packed_rows = []
            for key, seconds, nanos, values in rows:
                if len(values) != len(shared_fields):
                    raise ValueError("feature fields and values must have matching lengths")
                encoded = values if type(values) is _SerializedFeatureValues else map(_required_binary, values)
                row = pb.HashBatchTimestampRow(
                    key=key, timestamp_seconds=seconds, timestamp_nanos=nanos, values=encoded,
                )
                packed_rows.append(row)
            commands = (
                hash_write(shared_fields, row, ttl_ms, timestamp_field) for row in packed_rows
            )
            legacy_overhead = template.ByteSize() + 6 * len(shared_fields) + 5
            applied = total = 0
            for group in self._groups(
                commands, self.max_write_batch_commands,
                lambda command: command.row.ByteSize() + legacy_overhead,
            ):
                if compact and compact_counts is not None:
                    counts = compact_counts(self._table, group, interleaved=interleaved)
                    if counts is not None:
                        applied += counts[0]
                        total += sum(counts)
                        continue
                for response in self._table.batch_execute(group):
                    if not response.status.ok:
                        raise TemporalStoreCommandError(response.status.code, response.status.message)
                    applied += response.HasField("integer") and response.integer == 1
                    total += 1
            return applied, total - applied
        commands = []
        for key, seconds, nanos, values in rows:
            command = pb.Command()
            write = command.hash_multi_set_if_timestamp_older
            write.key = key
            write.timestamp_field = timestamp_field
            write.timestamp_seconds = seconds
            write.timestamp_nanos = nanos
            if ttl_ms is not None:
                write.ttl_ms = ttl_ms
            _append_entries(write.entries, fields, values)
            commands.append(command)
        applied = total = 0
        for group in self._groups(commands, self.max_write_batch_commands):
            for response in self._table.batch_execute(group):
                if not response.status.ok:
                    raise TemporalStoreCommandError(response.status.code, response.status.message)
                applied += decode_integer(response) == 1
                total += 1
        return applied, total - applied

    def write_wrapped_hash_field(self, key, field, nested_field, payload, ttl_ms):
        if getattr(self.batch_hash_multi_set, "__func__", None) is not TableFeastClient.batch_hash_multi_set:
            return False
        self._write_batch(
            [WrappedHashField(key, field, nested_field, payload, ttl_ms)],
            acknowledge_only=True,
        )
        return True

    def close(self):
        self._table.close()
        self._metadata.close()
        if self._proxy is not None:
            self._proxy.close()
        super().close()


class _ProxyGrpcCommands:
    def __init__(self, table):
        self._table = table

    @staticmethod
    def _proxy_commands(commands):
        return (
            command if isinstance(command, (pb.Command, temporalstore_sdk.HashRead, HashWrite, WrappedHashField)) else command.legacy_command()
            for command in commands
        )

    def batch_execute(self, commands):
        return self._table.batch_execute(self._proxy_commands(commands))

    async def batch_project_wire_async(self, commands, decode_wire):
        project_wire = getattr(type(self._table), "batch_project_wire_async", None)
        if project_wire is None:
            return await self._table.batch_project_async(commands)
        decode_proxy = partial(_wire.decode_canonical_proxy_rows, decode_batch=decode_wire)
        return await project_wire(self._table, commands, decode_proxy)

    async def batch_project_async(self, commands):
        return await self._table.batch_project_async(commands)

    def batch_write_failures(self, commands):
        return self._table.batch_write_failures(self._proxy_commands(commands))

    def close(self):
        self._table.close()


def _validated_aggregate_responses(response, count):
    values = getattr(response, "aggregate_values", ())
    if values and response.status.ok:
        if response.responses or response.HasField("acknowledged_count") or len(values) != count:
            raise TemporalStoreCommandError("invalid_batch", "invalid packed aggregate values")
        return values
    return _validated_batch_responses(response, count)


def _validated_batch_responses(response, count, *, acknowledge_only=False):
    if not response.status.ok:
        raise TemporalStoreCommandError(response.status.code, response.status.message)
    if response.HasField("acknowledged_count"):
        if not acknowledge_only or response.responses or response.acknowledged_count != count:
            raise TemporalStoreCommandError("invalid_batch", "invalid write acknowledgement")
        return ()
    if len(response.responses) != count:
        raise TemporalStoreCommandError("batch_length_mismatch", "datanode returned the wrong response count")
    return response.responses


def _decode_bitmap_projection(raw, row_count, width):
    try:
        result = decode_bitmap_projection(raw, row_count, width)
    except (DecodeError, ValueError) as error:
        raise TemporalStoreCommandError("invalid_binary_response", str(error)) from error
    if isinstance(result, list):
        return result
    if not result.status.ok:
        raise TemporalStoreCommandError(result.status.code or "unknown", result.status.message)
    for index, row in enumerate(result.responses):
        if not row.status.ok:
            raise TemporalStoreCommandError(row.status.code or "unknown", f"read {index}: {row.status.message}")
    return [decode_values(row) for row in result.responses]


class _DirectGrpcCommands:
    """The table command interface routed to one explicitly configured shard."""

    def __init__(self, target, shard_id, timeout_seconds):
        self._client = CommandClient(target, timeout_seconds=timeout_seconds)
        self._shard_id = shard_id
        self._timeout_seconds = timeout_seconds

    def _run(self, commands, *, acknowledge_only):
        response = self._client.batch_execute(
            self._shard_id, commands, acknowledge_only=acknowledge_only,
        )
        return _validated_batch_responses(response, len(commands), acknowledge_only=acknowledge_only)

    def execute(self, command):
        response = self._client.execute(self._shard_id, command)
        if not response.status.ok:
            raise TemporalStoreCommandError(response.status.code, response.status.message)
        return response.response

    def batch_execute(self, commands):
        return self._run(commands, acknowledge_only=False)

    def shared_feature_aggregate(self, request, count):
        read = getattr(self._client, "shared_feature_aggregate", None)
        response = read(request) if read is not None else None
        if response is None:
            if request.WhichOneof("projection") == "indexed":
                self._indexed_aggregate_supported = False
            else:
                self._shared_aggregate_supported = False
            return None
        return _validated_aggregate_responses(response, count)

    async def batch_project_async(self, commands):
        fallback_options = {}
        if getattr(self._client, "supports_bitmap_projection", False):
            request = self._client.bitmap_projection_request(self._shard_id, commands)
            if request is not None:
                deadline = monotonic() + self._timeout_seconds
                raw = await self._client.batch_project_bitmap_async(request)
                if raw is not None:
                    count, width = len(commands), len(request.fields)
                    if len(raw) > 256 * 1024 or count * width > 256:
                        return await asyncio.to_thread(_decode_bitmap_projection, raw, count, width)
                    return _decode_bitmap_projection(raw, count, width)
                fallback_options["timeout_seconds"] = max(0.0, deadline - monotonic())

        project_wire = getattr(type(self._client), "batch_project_wire_async", None)
        if project_wire is not None:
            response = await project_wire(self._client, self._shard_id, commands, **fallback_options)
            if isinstance(response, bytes):
                return response
        else:
            response = await self._client.batch_project_async(self._shard_id, commands, **fallback_options)
        return _validated_batch_responses(response, len(commands))

    def batch_write_failures(self, commands):
        return (item for item in self._run(commands, acknowledge_only=True) if not item.status.ok)

    def batch_timestamp_counts(self, commands, *, interleaved=False):
        write = getattr(type(self._client), "compact_timestamp_write", None)
        if write is None or interleaved:
            return None
        first = commands[0]
        request = pb.HashBatchTimestampRequest(
            shard_id=self._shard_id, fields=first.fields, timestamp_field=first.timestamp_field,
            ttl_ms=first.ttl_ms, rows=[command.row for command in commands],
        )
        return self._timestamp_outcome(write(self._client, request), len(commands))

    @property
    def wide_timestamp_writer(self):
        if getattr(type(self._client), "compact_timestamp_write_wire", None) is not None:
            return self.write_wide_timestamp_rows
        return None

    @property
    def wide_set_writer(self):
        request = getattr(pb, "SharedHashBatchSetRequest", None)
        if (request is not None and "acknowledge_only" in request.DESCRIPTOR.fields_by_name
                and getattr(type(self._client), "shared_hash_write_wire", None) is not None):
            return self.write_wide_set_rows
        return None

    def write_wide_set_rows(self, fields, rows, ttl_ms):
        _validate_projection_rows(rows, len(fields))
        head = pb.SharedHashBatchSetRequest(shard_id=self._shard_id, fields=fields, ttl_ms=ttl_ms)
        body = _wire.encode_buffered_shared_set_rows_request(head.shard_id, head.fields, rows, ttl_ms=ttl_ms)
        outcome = self._client.shared_hash_write_wire(body)
        if outcome is None:
            return None
        for response in _validated_batch_responses(outcome, len(rows), acknowledge_only=True):
            if not response.status.ok:
                raise TemporalStoreCommandError(response.status.code, response.status.message)
        return len(rows), 0

    def write_wide_timestamp_rows(self, fields, rows, ttl_ms):
        _validate_projection_rows(rows, len(fields))
        head = pb.HashBatchTimestampRequest(
            shard_id=self._shard_id, fields=fields, timestamp_field=fields[0], ttl_ms=ttl_ms,
        )
        body = _wire.encode_buffered_timestamp_rows_request(
            head.shard_id, head.fields, head.timestamp_field, rows, ttl_ms=ttl_ms,
        )
        return self._timestamp_outcome(self._client.compact_timestamp_write_wire(body), len(rows))

    @staticmethod
    def _timestamp_outcome(outcome, count):
        if outcome is None:
            return None
        if not outcome.status.ok:
            raise TemporalStoreCommandError(outcome.status.code or "unknown", outcome.status.message)
        if outcome.applied + outcome.skipped + len(outcome.errors) != count:
            raise TemporalStoreCommandError("batch_length_mismatch", "invalid conditional write outcome")
        if outcome.errors:
            first_error = outcome.errors[0]
            raise TemporalStoreCommandError(first_error.status.code or "unknown",
                                            f"write {first_error.index}: {first_error.status.message}")
        return outcome.applied, outcome.skipped

    def close(self):
        self._client.close()


class DirectGrpcFeastClient(TableFeastClient):
    """Use the typed protobuf command service without a metadata server."""

    def __init__(self, host, port, shard_id, timeout_seconds, *limits, max_async_read_batch_commands=None):
        TemporalStoreClient.__init__(
            self, host, port, shard_id, timeout_seconds, *limits,
            max_async_read_batch_commands=max_async_read_batch_commands,
        )
        authority = f"[{host}]" if ":" in host and not host.startswith("[") else host
        self._table = _DirectGrpcCommands(f"{authority}:{port}", shard_id, timeout_seconds)
        self._interleaved_conditional_write_supported = False

    def close(self):
        self._table.close()


class _WideHashWriteBody:
    def __init__(self, request_type, rows, fields):
        self._request_type = request_type
        self._rows = rows
        self._fields = fields
        row_number = request_type.DESCRIPTOR.fields_by_name["rows"].number
        size = request_type(**fields).ByteSize()
        for row in rows:
            row_size = row.ByteSize()
            size += len(_length_field(row_number, row_size)) + row_size
        self._size = size

    def __len__(self):
        return self._size

    def __iter__(self):
        # A fresh iterator also supports the 404 capability fallback.
        return _shared_hash_write_parts(self._request_type, self._rows, self._fields)


def _http_hash_write_body(request_type, rows, **fields):
    if not _wide_hash_write(rows):
        return request_type(rows=rows, **fields).SerializeToString()

    return _WideHashWriteBody(request_type, rows, fields)


class _DirectHttpCommands(TemporalStoreClient):
    def write_wide_projection(self, fields, rows, ttl_ms, *, conditional, interleaved):
        count = len(rows)
        columns = len(fields)
        if not self._hash_batch_fits(count, columns) or not _wide_projection_payload(rows, columns):
            return None
        _validate_projection_rows(rows, columns)
        if conditional:
            if (self._conditional_shared_field_write_supported is False
                    and (not interleaved or self._interleaved_conditional_write_supported is False)):
                return None
            head = pb.HashBatchTimestampRequest(
                shard_id=self.shard_id, fields=fields, timestamp_field=fields[0], ttl_ms=ttl_ms,
            )
            body = _wire.encode_timestamp_rows_request(
                head.shard_id, head.fields, head.timestamp_field, rows, ttl_ms=ttl_ms, chunked=True,
            )
            return self._send_timestamp_body(body, count, interleaved=interleaved)
        if self._shared_field_write_supported is False:
            return None
        head = pb.HashBatchSetRequest(shard_id=self.shard_id, fields=fields, ttl_ms=ttl_ms)
        body = _wire.encode_set_rows_request(head.shard_id, head.fields, rows, ttl_ms=ttl_ms, chunked=True)
        return self._write_outcome(
            "/batch_hash_multi_set_protobuf", body, pb.BatchWriteOutcome,
            "_shared_field_write_supported", count,
        )

    def _batch_body(self, commands):
        commands = [
            command if isinstance(command, (pb.Command, WrappedHashField)) else command.legacy_command()
            for command in commands
        ]
        if any(isinstance(command, WrappedHashField) for command in commands):
            return encode_cache_batch(self.shard_id, commands, None)
        return pb.BatchExecuteRequest(shard_id=self.shard_id, commands=commands).SerializeToString()

    def batch_execute(self, commands):
        body = self._batch_body(commands)
        raw = self._request_encoded("/batch_execute_protobuf", body, "application/x-protobuf")
        return _validated_batch_responses(pb.BatchExecuteResponse.FromString(raw), len(commands))

    def shared_feature_aggregate(self, request, count):
        if getattr(self, "_shared_aggregate_supported", None) is False:
            return None
        indexed = request.WhichOneof("projection") == "indexed"
        if indexed and getattr(self, "_indexed_aggregate_supported", None) is False:
            return None
        try:
            raw = self._request_read_encoded(
                "/batch_feature_aggregate_protobuf", request.SerializeToString(), "application/x-protobuf"
            )
        except TemporalStoreCommandError as error:
            # Older nodes return a binary bad_request with this message.
            if indexed and error.code == "http_400" and error.message.endswith("missing projection"):
                self._indexed_aggregate_supported = False
                return None
            if error.code != "http_404":
                raise
            self._shared_aggregate_supported = False
            return None
        return _validated_aggregate_responses(pb.BatchExecuteResponse.FromString(raw), count)

    @staticmethod
    def _hash_batch_fits(count, field_count):
        return count <= 4096 and field_count <= 4096 and count * field_count <= 1_000_000

    def _write_outcome(self, path, body, response_type, capability, count):
        if getattr(self, capability) is False:
            return None
        try:
            raw = self._request_encoded(path, body, "application/x-protobuf")
        except TemporalStoreCommandError as error:
            if error.code != "http_404":
                raise
            setattr(self, capability, False)
            return None
        try:
            outcome = response_type.FromString(raw)
        except DecodeError as error:
            raise TemporalStoreCommandError("invalid_binary_response", str(error)) from error
        if not outcome.status.ok:
            raise TemporalStoreCommandError(outcome.status.code or "unknown", outcome.status.message)
        skipped = getattr(outcome, "skipped", 0)
        if outcome.applied + skipped + len(outcome.errors) != count:
            raise TemporalStoreCommandError("batch_length_mismatch", f"invalid outcome for {count} writes")
        if outcome.errors:
            first = outcome.errors[0]
            raise TemporalStoreCommandError(first.status.code or "unknown", f"write {first.index}: {first.status.message}")
        return outcome.applied, skipped

    def batch_write_failures(self, commands):
        first = commands[0]
        count = len(commands)
        if (
            self._shared_field_write_supported is not False
            and isinstance(first, HashWrite) and first.timestamp_field is None
            and self._hash_batch_fits(count, len(first.fields))
            and all(isinstance(command, HashWrite) and command.timestamp_field is None
                    and command.fields == first.fields and command.ttl_ms == first.ttl_ms
                    for command in commands)
        ):
            body = _http_hash_write_body(
                pb.HashBatchSetRequest, [command.row for command in commands],
                shard_id=self.shard_id, fields=first.fields, ttl_ms=first.ttl_ms,
            )
            if self._write_outcome(
                "/batch_hash_multi_set_protobuf", body, pb.BatchWriteOutcome,
                "_shared_field_write_supported", count,
            ) is not None:
                return ()
        if self._batch_write_supported is not False and self._write_outcome(
            "/batch_write_protobuf", self._batch_body(commands), pb.BatchWriteOutcome,
            "_batch_write_supported", count,
        ) is not None:
            return ()
        return (item for item in self.batch_execute(commands) if not item.status.ok)

    def batch_timestamp_counts(self, commands, *, interleaved=False):
        first = commands[0]
        count = len(commands)
        if not self._hash_batch_fits(count, len(first.fields)):
            return None
        if (self._conditional_shared_field_write_supported is False
                and (not interleaved or self._interleaved_conditional_write_supported is False)):
            return None
        body = _http_hash_write_body(
            pb.HashBatchTimestampRequest, [command.row for command in commands],
            shard_id=self.shard_id, fields=first.fields, timestamp_field=first.timestamp_field,
            ttl_ms=first.ttl_ms,
        )
        return self._send_timestamp_body(body, count, interleaved=interleaved)

    def _send_timestamp_body(self, body, count, *, interleaved):
        if interleaved and self._interleaved_conditional_write_supported is not False:
            outcome = self._write_outcome(
                "/batch_hash_timestamp_set_interleaved_protobuf", body, pb.BatchConditionalOutcome,
                "_interleaved_conditional_write_supported", count,
            )
            if outcome is not None:
                return outcome
        return self._write_outcome(
            "/batch_hash_timestamp_set_protobuf", body, pb.BatchConditionalOutcome,
            "_conditional_shared_field_write_supported", count,
        )

    def _projection_body(self, commands):
        first = commands[0]
        if self._shared_field_read_supported is False or not isinstance(first, HashRead):
            return None
        fields = first.fields
        if not self._hash_batch_fits(len(commands), len(fields)):
            return None
        return pb.HashBatchGetRequest(
            shard_id=self.shard_id, keys=[command.key for command in commands], fields=fields,
        ).SerializeToString()

    def read_projection(self, commands, *, borrow_large=False):
        body = self._projection_body(commands)
        if body is None:
            return None
        try:
            raw = self._request_read_encoded("/batch_hash_multi_get_protobuf", body, "application/x-protobuf")
        except TemporalStoreCommandError as error:
            if error.code != "http_404":
                raise
            self._shared_field_read_supported = False
            return None
        return self._iter_decoded_projection(raw, len(commands), borrow_large=borrow_large)

    async def read_projection_wire_async(self, commands, *, use_body_buffer=False):
        from .async_transport import AsyncReadClosedError, AsyncReadHttpError, AsyncReadLimitError

        body = self._projection_body(commands)
        if body is None:
            return None
        transport = self._get_async_read_transport()
        if transport is None:
            return None
        try:
            if use_body_buffer:
                return await transport.read("/batch_hash_multi_get_protobuf", body, use_body_buffer=True)
            return await transport.read("/batch_hash_multi_get_protobuf", body)
        except AsyncReadHttpError as error:
            if error.status != 404:
                raise TemporalStoreCommandError(f"http_{error.status}", str(error)) from error
            self._shared_field_read_supported = False
            return None
        except AsyncReadLimitError as error:
            raise TemporalStoreCommandError("async_read_overloaded", str(error)) from error
        except AsyncReadClosedError as error:
            raise TemporalStoreCommandError("client_closed", str(error)) from error

    @staticmethod
    def _iter_decoded_projection(raw, count, *, borrow_large=False):
        if len(raw) >= 1024 * 1024:
            rows = _wire.decode_canonical_get_rows(raw, count, borrow_large=borrow_large)
            if rows is not None:
                return iter(rows)
        try:
            response = pb.HashBatchGetResponse.FromString(raw)
        except DecodeError as error:
            raise TemporalStoreCommandError("invalid_binary_response", str(error)) from error
        del raw
        if not response.status.ok:
            raise TemporalStoreCommandError(response.status.code or "unknown", response.status.message)
        if len(response.rows) != count:
            raise TemporalStoreCommandError(
                "batch_length_mismatch", f"sent {count} reads, got {len(response.rows)} rows",
            )
        if response.errors:
            first = response.errors[0]
            raise TemporalStoreCommandError(first.status.code or "unknown", f"read {first.index}: {first.status.message}")
        # Bind the descriptor once instead of creating a bound method for each cell.
        has_field = pb.HashCell.HasField
        return (
            [cell.value if has_field(cell, "value") else None for cell in row.cells]
            for row in response.rows
        )


class DirectHttpFeastClient(TableFeastClient):
    """Use the protobuf HTTP endpoint of an explicitly configured datanode."""

    streams_large_async_projections = True

    def __init__(self, host, port, shard_id, timeout_seconds, *limits, max_async_read_batch_commands=None):
        TemporalStoreClient.__init__(
            self, host, port, shard_id, timeout_seconds, *limits,
            max_async_read_batch_commands=max_async_read_batch_commands,
        )
        self._table = _DirectHttpCommands(host, port, shard_id, timeout_seconds, *limits)

    def batch_hash_timestamp_set_interleaved(
        self, fields, timestamp_field, rows, request_upper_bound=None, ttl_ms=None,
    ):
        try:
            return self._write_timestamp_rows(fields, timestamp_field, rows, ttl_ms, interleaved=True)
        finally:
            self._interleaved_conditional_write_supported = self._table._interleaved_conditional_write_supported

    def _iter_projection(self, commands, *, borrow_large=False):
        rows = self._table.read_projection(commands, borrow_large=borrow_large)
        if rows is None:
            yield from super()._iter_projection(commands)
        else:
            yield from rows

    def _iter_online_projection(self, keys, fields):
        for group in self._projection_groups(keys, fields):
            yield from self._iter_projection(group, borrow_large=True)

    def _iter_online_projection_batches_async(self, keys, fields):
        return self.iter_projection_batches_async(keys, fields)

    async def _read_projection_async(self, group, decode=None, *, borrow_large=False):
        raw = (await self._table.read_projection_wire_async(group, use_body_buffer=True)
               if borrow_large else await self._table.read_projection_wire_async(group))
        if raw is None:
            return await super()._read_projection_async(group, decode)
        def finish():
            rows = self._table._iter_decoded_projection(raw, len(group), borrow_large=borrow_large)
            return _BinaryProjectionRows(rows) if decode is None else decode(rows)

        if len(raw) > 256 * 1024 or len(group) * len(group[0].fields) > 256:
            return await asyncio.to_thread(finish)
        return finish()

    def close(self):
        self._table.close()

    async def aclose(self):
        await self._table.aclose()
