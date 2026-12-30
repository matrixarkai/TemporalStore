# SPDX-License-Identifier: Apache-2.0
"""gRPC transport for one TemporalStore endpoint."""

import asyncio
from io import BytesIO
import os
from time import monotonic
from typing import Iterable, Optional

import grpc
from temporalstore.v1 import temporalstore_pb2 as pb

from .native_cache_read import NativeCacheRead
from .cache_upload import NegotiatedCacheUpload
from .cache_load_wire import LoadBatch, copy_string_chunks, decode_load_batch
from .cache_wire import BatchCommand, CacheInsert, DeleteCommand, HashRead, HashWrite, WrappedHashField, encode_cache_batch, encode_cache_chunks, encode_wrapped_hash_write, _wide_hash_write, _shared_hash_write_parts
from temporalstore.v1.temporalstore_pb2_grpc import TemporalStoreServiceStub


def write_outcome_is_unknown(error: grpc.RpcError) -> bool:
    """Identify transport failures that may have interrupted an accepted write."""
    code = error.code()
    if code in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
        return True
    # The server's timeout layer can report its deadline as CANCELLED.
    return code == grpc.StatusCode.CANCELLED and error.details() in {
        "Timeout expired", "Timeout%20expired",
    }


class _ProjectionFuture:
    """Retry a rejected compact read when the shard pipeline consumes it."""

    def __init__(self, future, fallback):
        self._future = future
        self._fallback = fallback

    def result(self):
        try:
            return self._future.result()
        except grpc.RpcError as error:
            fallback, self._fallback = self._fallback, None
            if fallback is None:
                raise
            self._future = fallback(error)
        return self._future.result()

    def cancel(self):
        return self._future.cancel()


async def _await_rpc(call):
    loop = asyncio.get_running_loop()
    ready = loop.create_future()

    def complete():
        if not ready.done():
            ready.set_result(None)

    def notify(_):
        try:
            loop.call_soon_threadsafe(complete)
        except RuntimeError:
            # A thread-safe completion can race event loop shutdown.
            if not loop.is_closed():
                raise

    call.add_done_callback(notify)
    try:
        await ready
    except asyncio.CancelledError:
        call.cancel()
        raise
    return call.result()


def command_channel(target: str, credentials: Optional[grpc.ChannelCredentials]) -> grpc.Channel:
    limit = 40 * 1024 * 1024
    options = (
        ("grpc.max_send_message_length", limit),
        ("grpc.max_receive_message_length", limit),
    )
    if credentials is None:
        return grpc.insecure_channel(target, options=options)
    return grpc.secure_channel(target, credentials, options=options)


class CommandClient:
    """Send typed commands over one reusable, thread-safe gRPC channel."""

    def __init__(
        self,
        target: str,
        *,
        timeout_seconds: float = 10.0,
        credentials: Optional[grpc.ChannelCredentials] = None,
    ):
        self._native_cache_read = NativeCacheRead.create(target, credentials)
        self._channel = command_channel(target, credentials)
        self._service = TemporalStoreServiceStub(self._channel)
        self._raw_shared_write = {}
        self._timeout = timeout_seconds
        self._raw_batch = {}
        self._string_chunk_read = None
        self._string_chunk_read_supported = hasattr(pb, "StringReadChunk")
        self._stream_cache_inserts = None
        stream_mode = os.getenv("TEMPORALSTORE_STREAM_CACHE_INSERTS")
        self._chunk_cache_inserts = stream_mode in ("chunks", "negotiated")
        self._negotiated_cache = None
        if stream_mode == "negotiated" and hasattr(self._service, "NegotiateCacheUpload"):
            self._negotiated_cache = NegotiatedCacheUpload(self._channel)
        if stream_mode in ("1", "chunks", "negotiated"):
            service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
            method = "BatchInsertCacheChunks" if self._chunk_cache_inserts else "BatchInsertCacheStream"
            self._stream_cache_inserts = self._channel.stream_unary(
                f"/{service.full_name}/{method}",
                response_deserializer=pb.BatchExecuteResponse.FromString,
            )
        self._raw_projection = {}
        self._borrowed_load = {}
        self._retained_string_load = None
        self._retained_string_load_supported = hasattr(self._service, "BatchReadStrings")
        self._hash_projection = getattr(self._service, "BatchHashMultiGet", None)
        self._bitmap_projection = getattr(self._service, "BatchHashMultiGetBitmap", None)
        self._checked_hash_projection = getattr(self._service, "BatchHashMultiGetChecked", None)
        self._shared_hash_write = getattr(self._service, "BatchHashMultiSet", None)
        self._shared_timestamp_write = getattr(self._service, "BatchHashTimestampSet", None)
        self._compact_timestamp_write = getattr(self._service, "BatchHashTimestampSetCompact", None)
        self._prepared_write_calls = {}
        self._compact_delete = getattr(self._service, "BatchDelete", None)
        self._acknowledged_write = getattr(self._service, "BatchExecuteForWrite", None)

    def execute(
        self, shard_id: int, command: pb.Command, *, load_version: Optional[int] = None,
        timeout_seconds: Optional[float] = None,
    ) -> pb.ExecuteResponse:
        request = pb.ExecuteRequest(shard_id=shard_id, command=command)
        timeout = self._timeout if timeout_seconds is None else timeout_seconds
        if load_version is not None:
            request.load_version = load_version
            return self._service.ExecuteChecked(request, timeout=timeout)
        return self._service.Execute(request, timeout=timeout)

    def _batch_call(self, shard_id, commands, load_version, *, borrowed_load=False):
        if borrowed_load:
            checked = load_version is not None
            call = self._borrowed_load.get(checked)
            if call is None:
                method = "BatchExecuteChecked" if checked else "BatchExecute"
                service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
                call = self._channel.unary_unary(
                    f"/{service.full_name}/{method}",
                    request_serializer=pb.BatchExecuteRequest.SerializeToString,
                    response_deserializer=decode_load_batch,
                )
                self._borrowed_load[checked] = call
            request = pb.BatchExecuteRequest(shard_id=shard_id, commands=commands)
            if checked:
                request.load_version = load_version
            return call, request
        if not isinstance(commands, list):
            commands = list(commands)
        if any(isinstance(command, (DeleteCommand, HashRead, HashWrite)) for command in commands):
            commands = [
                command.legacy_command() if isinstance(command, (DeleteCommand, HashRead, HashWrite)) else command
                for command in commands
            ]
        stream = self._stream_cache_inserts
        if (
            stream is not None and 1 < len(commands) <= 256
            and all(isinstance(command, CacheInsert) for command in commands)
            and sum(command.value.nbytes for command in commands) >= 8 * 1024 * 1024
        ):
            if self._chunk_cache_inserts:
                return stream, encode_cache_chunks(shard_id, commands, load_version)
            return stream, (
                encode_cache_batch(shard_id, [command], load_version) for command in commands
            )
        if any(isinstance(command, (CacheInsert, WrappedHashField)) for command in commands):
            checked = load_version is not None
            return self._raw_batch_call(checked), encode_cache_batch(shard_id, commands, load_version)
        request = pb.BatchExecuteRequest(shard_id=shard_id, commands=commands)
        if load_version is not None:
            request.load_version = load_version
            return self._service.BatchExecuteChecked, request
        return self._service.BatchExecute, request

    def _raw_batch_call(self, checked, *, acknowledge_only=False):
        method = "BatchExecuteChecked" if checked else "BatchExecute"
        if acknowledge_only:
            method = "BatchExecuteForWrite"
        call = self._raw_batch.get(method)
        if call is None:
            service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
            call = self._channel.unary_unary(
                f"/{service.full_name}/{method}",
                response_deserializer=pb.BatchExecuteResponse.FromString,
            )
            self._raw_batch[method] = call
        return call

    def write_wrapped_hash_field(self, shard_id, key, field, nested_field, payload, ttl_ms=None):
        request = encode_wrapped_hash_write(shard_id, key, field, nested_field, payload, ttl_ms)
        return self._raw_batch_call(False)(request, timeout=self._timeout)

    def _shared_aggregate_call(self, request):
        call = getattr(self._service, "BatchFeatureAggregate", None)
        if call is None or getattr(self, "_shared_aggregate_supported", None) is False:
            return None
        if (request.WhichOneof("projection") == "indexed"
                and getattr(self, "_indexed_aggregate_supported", None) is False):
            return None
        return call

    def _shared_aggregate_refusal(self, request, error):
        if (request.WhichOneof("projection") == "indexed"
                and error.code() == grpc.StatusCode.INVALID_ARGUMENT
                and error.details() == "missing projection"):
            self._indexed_aggregate_supported = False
        elif error.code() == grpc.StatusCode.UNIMPLEMENTED:
            self._shared_aggregate_supported = False
        else:
            raise error

    def shared_feature_aggregate(self, request, *, timeout_seconds=None):
        call = self._shared_aggregate_call(request)
        if call is None:
            return None
        try:
            return call(request, timeout=self._timeout if timeout_seconds is None else timeout_seconds)
        except grpc.RpcError as error:
            self._shared_aggregate_refusal(request, error)
            return None

    def _start_shared_aggregate(self, request, timeout_seconds):
        call = self._shared_aggregate_call(request)
        return call.future(request, timeout=timeout_seconds) if call is not None else None

    def read_string_chunks_into(self, shard_id, commands, destinations, *, load_version, timeout_seconds, grouped=False):
        replies = self._start_string_chunks(shard_id, commands, load_version, timeout_seconds)
        if replies is None:
            return None
        try:
            return self._copy_string_chunks(replies, destinations, grouped=grouped)
        finally:
            replies.cancel()

    def _start_string_chunks(self, shard_id, commands, load_version, timeout_seconds):
        if not self._string_chunk_read_supported:
            return None
        call = self._string_chunk_read
        if call is None:
            service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
            call = self._channel.unary_stream(
                f"/{service.full_name}/BatchReadStringChunks",
                request_serializer=pb.BatchExecuteRequest.SerializeToString,
            )
            self._string_chunk_read = call
        request = pb.BatchExecuteRequest(shard_id=shard_id, commands=commands)
        if load_version is not None:
            request.load_version = load_version
        return call(request, timeout=timeout_seconds)

    def _copy_string_chunks(self, replies, destinations, *, grouped):
        try:
            return copy_string_chunks(replies, destinations, grouped=grouped)
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                raise
            self._string_chunk_read_supported = False
            return None

    def _retained_string_batch_call(self, request):
        if not self._retained_string_load_supported or not all(
            command.WhichOneof("kind") == "string_get" for command in request.commands
        ):
            return None
        if self._retained_string_load is None:
            service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
            self._retained_string_load = self._channel.unary_unary(
                f"/{service.full_name}/BatchReadStrings",
                request_serializer=pb.BatchExecuteRequest.SerializeToString,
                response_deserializer=decode_load_batch,
            )
        return self._retained_string_load

    def _retained_string_fallback(self, error):
        if error.code() != grpc.StatusCode.UNIMPLEMENTED:
            raise error
        self._retained_string_load_supported = False

    def _prepare_projection(self, shard_id, commands, load_version, borrowed_load):
        checked = load_version is not None
        compact = self._checked_hash_projection if checked else self._hash_projection
        if compact is None or borrowed_load:
            return commands, None, None
        if not isinstance(commands, list):
            commands = list(commands)
        if len(commands) < 2:
            return commands, None, None
        first = commands[0]
        keys = []
        if isinstance(first, HashRead):
            fields = first.fields
            for command in commands:
                if not isinstance(command, HashRead) or command.fields != fields:
                    return commands, None, None
                keys.append(command.key)
        else:
            if not isinstance(first, pb.Command) or not first.HasField("hash_multi_get"):
                return commands, None, None
            fields = first.hash_multi_get.fields
            for command in commands:
                if (not isinstance(command, pb.Command) or not command.HasField("hash_multi_get")
                        or command.hash_multi_get.fields != fields):
                    return commands, None, None
                keys.append(command.hash_multi_get.key)
        if checked:
            request = pb.CheckedHashBatchGetRequest(
                shard_id=shard_id, load_version=load_version, keys=keys, fields=fields,
            )
        else:
            request = pb.HashBatchGetRequest(shard_id=shard_id, keys=keys, fields=fields)
        return commands, compact, request

    def _projection_fallback(self, error, load_version):
        if error.code() == grpc.StatusCode.UNIMPLEMENTED:
            if load_version is None:
                self._hash_projection = None
            else:
                self._checked_hash_projection = None
        elif (error.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
              or error.details() != "expanded hash projection is too large"):
            raise error

    def _prepare_compact_delete(self, shard_id, commands, load_version, acknowledge_only=False):
        call = self._compact_delete
        if call is None or len(commands) < 8:
            return None, None
        first = commands[0]
        if not isinstance(first, DeleteCommand) and (
            not isinstance(first, pb.Command)
            or first.WhichOneof("kind") not in ("hash_delete", "feature_delete")
        ):
            return None, None
        parts = {}
        request = pb.CompactDeleteBatchRequest(shard_id=shard_id, load_version=load_version)
        if acknowledge_only and "acknowledge_only" in request.DESCRIPTOR.fields_by_name:
            request.acknowledge_only = True
        legacy_lower_bound = 0
        for command in commands:
            if isinstance(command, DeleteCommand):
                key, field = command.key, command.field
            elif isinstance(command, pb.Command):
                kind = command.WhichOneof("kind")
                if kind == "feature_delete":
                    key, field = command.feature_delete.key, None
                elif kind == "hash_delete":
                    delete = command.hash_delete
                    key, field = delete.key, delete.field
                else:
                    return None, None
            else:
                return None, None
            legacy_lower_bound += len(key)
            if field is None:
                key_parts = key.rsplit(":", 2)
                field_index = None
            else:
                key_parts = (key,)
                legacy_lower_bound += len(field)
                field_index = parts.setdefault(field, len(parts))
            request.rows.add(
                key_parts=[parts.setdefault(part, len(parts)) for part in key_parts],
                hash_field=field_index,
            )
        request.parts.extend(parts)
        # UTF-8 payloads and protobuf framing can only add to this bound.
        if request.ByteSize() >= legacy_lower_bound:
            return None, None
        return ("_compact_delete", call, "expanded delete batch is too large"), request

    def _prepare_shared_write(self, shard_id, commands, load_version, acknowledge_only):
        if len(commands) < 2:
            return None, None
        first = commands[0]
        if not isinstance(first, HashWrite):
            return self._prepare_compact_delete(shard_id, commands, load_version, acknowledge_only)
        timestamp_field = first.timestamp_field
        if timestamp_field is None:
            method = "_shared_hash_write"
            request_type = pb.SharedHashBatchSetRequest
            options = {}
            if acknowledge_only and "acknowledge_only" in request_type.DESCRIPTOR.fields_by_name:
                options["acknowledge_only"] = True
        else:
            method = "_shared_timestamp_write"
            request_type = pb.HashBatchTimestampRequest
            options = {"timestamp_field": timestamp_field}
        call = getattr(self, method)
        if call is None or not all(
            isinstance(command, HashWrite) and command.fields == first.fields
            and command.ttl_ms == first.ttl_ms and command.timestamp_field == timestamp_field
            for command in commands
        ):
            return None, None
        rows = [command.row for command in commands]
        fields = dict(shard_id=shard_id, fields=first.fields, ttl_ms=first.ttl_ms,
                      load_version=load_version, **options)
        if _wide_hash_write(rows):
            raw_call = self._raw_shared_write.get(method)
            if raw_call is None:
                service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
                endpoint = "BatchHashMultiSet" if timestamp_field is None else "BatchHashTimestampSet"
                raw_call = self._channel.unary_unary(
                    f"/{service.full_name}/{endpoint}",
                    response_deserializer=pb.BatchExecuteResponse.FromString,
                )
                self._raw_shared_write[method] = raw_call
            call = raw_call
            with BytesIO() as wire:
                for part in _shared_hash_write_parts(request_type, rows, fields):
                    wire.write(part)
                request = wire.getvalue()
        else:
            request = request_type(rows=rows, **fields)
        return (method, call, "expanded hash write metadata is too large"), request

    def compact_timestamp_write(self, request: pb.HashBatchTimestampRequest):
        """Return compact counts, or None after a rejection that preceded all writes."""
        return self._call_prepared_write("_compact_timestamp_write", self._compact_timestamp_write, request)

    def compact_timestamp_write_wire(self, body: bytes):
        """Send a serialized HashBatchTimestampRequest on the command channel."""
        return self._prepared_write_wire(
            "_compact_timestamp_write", "BatchHashTimestampSetCompact", pb.BatchConditionalOutcome, body,
        )

    def shared_hash_write_wire(self, body: bytes):
        """Send a serialized SharedHashBatchSetRequest on the command channel."""
        return self._prepared_write_wire("_shared_hash_write", "BatchHashMultiSet", pb.BatchExecuteResponse, body)

    def _prepared_write_wire(self, capability, method, response, body):
        if getattr(self, capability) is None:
            return None
        call = self._prepared_write_calls.get(method)
        if call is None:
            service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]
            call = self._channel.unary_unary(
                f"/{service.full_name}/{method}",
                response_deserializer=response.FromString,
            )
            self._prepared_write_calls[method] = call
        return self._call_prepared_write(capability, call, body)

    def _call_prepared_write(self, capability, call, request):
        if call is None:
            return None
        try:
            return call(request, timeout=self._timeout)
        except grpc.RpcError as error:
            if error.code() == grpc.StatusCode.UNIMPLEMENTED:
                setattr(self, capability, None)
                return None
            if (error.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
                    and error.details() == "expanded hash write metadata is too large"):
                return None
            raise

    def batch_execute(
        self, shard_id: int, commands: Iterable[BatchCommand], *,
        load_version: Optional[int] = None, timeout_seconds: Optional[float] = None,
        borrowed_load: bool = False, acknowledge_only: bool = False,
    ) -> pb.BatchExecuteResponse | LoadBatch:
        timeout = self._timeout if timeout_seconds is None else timeout_seconds
        commands, compact, request = self._prepare_projection(shard_id, commands, load_version, borrowed_load)
        if compact is not None:
            deadline = monotonic() + timeout
            try:
                return compact(request, timeout=timeout)
            except grpc.RpcError as error:
                self._projection_fallback(error, load_version)
            timeout = max(0.0, deadline - monotonic())
        elif not borrowed_load and (
            self._shared_hash_write is not None or self._shared_timestamp_write is not None
            or self._compact_delete is not None
        ):
            if not isinstance(commands, list):
                commands = list(commands)
            write_rpc, request = self._prepare_shared_write(
                shard_id, commands, load_version, acknowledge_only,
            )
            if write_rpc is not None:
                method, shared_write, size_error = write_rpc
                deadline = monotonic() + timeout
                try:
                    return shared_write(request, timeout=timeout)
                except grpc.RpcError as error:
                    # Only these two refusals precede execution of every row.
                    if error.code() == grpc.StatusCode.UNIMPLEMENTED:
                        setattr(self, method, None)
                    elif (error.code() != grpc.StatusCode.RESOURCE_EXHAUSTED
                          or error.details() != size_error):
                        raise
                timeout = max(0.0, deadline - monotonic())
        negotiated = self._negotiated_cache
        plan = None
        if negotiated is not None and not borrowed_load and not acknowledge_only:
            if not isinstance(commands, list):
                commands = list(commands)
            plan = negotiated.plan(shard_id, load_version, commands)
            if plan is not None and plan[2]:
                keys, inline, _ = plan
                deadline = monotonic() + timeout
                try:
                    result = negotiated.upload(shard_id, load_version, commands, inline, timeout)
                except grpc.RpcError as error:
                    if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                        raise
                    self._negotiated_cache = None
                    plan = None
                    timeout = max(0.0, deadline - monotonic())
                else:
                    negotiated.remember(keys, result)
                    return result
        call, request = self._batch_call(shard_id, commands, load_version, borrowed_load=borrowed_load)
        retained_read = self._retained_string_batch_call(request) if borrowed_load else None
        if retained_read is not None:
            deadline = monotonic() + timeout
            try:
                return retained_read(request, timeout=timeout)
            except grpc.RpcError as error:
                self._retained_string_fallback(error)
            timeout = max(0.0, deadline - monotonic())
        acknowledged_write = self._acknowledged_write
        if (acknowledge_only and not borrowed_load and acknowledged_write is not None
                and call is not self._stream_cache_inserts):
            if isinstance(request, bytes):
                acknowledged_write = self._raw_batch_call(load_version is not None, acknowledge_only=True)
            deadline = monotonic() + timeout
            try:
                return acknowledged_write(request, timeout=timeout)
            except grpc.RpcError as error:
                if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                    raise
                self._acknowledged_write = None
            timeout = max(0.0, deadline - monotonic())
        result = call(request, timeout=timeout)
        if plan is not None:
            negotiated.remember(plan[0], result)
        return result

    def _large_projection_call(self, request):
        request_type = type(request)
        call = self._raw_projection.get(request_type)
        if call is None:
            method = ("BatchHashMultiGetChecked" if request_type is pb.CheckedHashBatchGetRequest
                      else "BatchHashMultiGet")
            service = pb.DESCRIPTOR.services_by_name["TemporalStoreService"]

            def deserialize(payload):
                if len(payload) >= 1024 * 1024:
                    return payload
                return pb.BatchExecuteResponse.FromString(payload)

            call = self._channel.unary_unary(
                f"/{service.full_name}/{method}",
                request_serializer=request_type.SerializeToString,
                response_deserializer=deserialize,
            )
            self._raw_projection[request_type] = call
        return call

    @property
    def supports_bitmap_projection(self):
        return self._bitmap_projection is not None

    def bitmap_projection_request(self, shard_id, commands, *, load_version=None):
        if not self.supports_bitmap_projection or not commands or len(commands) > 4096:
            return None
        first = commands[0]
        if not isinstance(first, HashRead):
            return None
        fields = first.fields
        width = len(fields)
        if width > 4096 or len(commands) * width > 1_000_000:
            return None
        if not all(isinstance(row, HashRead) and row.fields == fields for row in commands):
            return None
        return pb.CheckedHashBatchGetRequest(
            shard_id=shard_id, keys=[row.key for row in commands], fields=fields,
            load_version=load_version,
        )

    async def batch_project_bitmap_async(self, request, *, timeout_seconds=None):
        """Read a shared hash projection, or return None on older servers."""
        call = self._bitmap_projection
        if call is None:
            return None
        timeout = self._timeout if timeout_seconds is None else timeout_seconds
        try:
            return (await _await_rpc(call.future(request, timeout=timeout))).projection
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                raise
            self._bitmap_projection = None
            return None

    async def batch_project_wire_async(self, shard_id, commands, *, load_version=None, timeout_seconds=None):
        """Return large shared-projection replies as protobuf wire bytes."""
        return await self.batch_project_async(
            shard_id, commands, load_version=load_version, timeout_seconds=timeout_seconds,
            _retain_large_wire=True,
        )

    async def batch_project_async(
        self, shard_id, commands, *, load_version=None, timeout_seconds=None, _retain_large_wire=False,
    ):
        """Project hash fields without reserving a Python worker while gRPC waits."""
        commands = list(commands)
        if not all(
            isinstance(command, HashRead)
            or isinstance(command, pb.Command) and command.HasField("hash_multi_get")
            for command in commands
        ):
            raise ValueError("async hash projection requires read commands")
        timeout = self._timeout if timeout_seconds is None else timeout_seconds
        deadline = monotonic() + timeout
        commands, compact, request = self._prepare_projection(shard_id, commands, load_version, False)
        if compact is not None:
            if _retain_large_wire:
                compact = self._large_projection_call(request)
            try:
                return await _await_rpc(compact.future(request, timeout=timeout))
            except grpc.RpcError as error:
                self._projection_fallback(error, load_version)
        call, request = self._batch_call(shard_id, commands, load_version)
        return await _await_rpc(call.future(request, timeout=max(0.0, deadline - monotonic())))

    def _start_batch(self, shard_id, commands, *, load_version, timeout_seconds=None, borrowed_load=False):
        timeout = self._timeout if timeout_seconds is None else timeout_seconds
        commands, compact, request = self._prepare_projection(shard_id, commands, load_version, borrowed_load)
        if compact is not None:
            deadline = monotonic() + timeout

            def fallback(error):
                self._projection_fallback(error, load_version)
                call, standard = self._batch_call(shard_id, commands, load_version)
                return call.future(standard, timeout=max(0.0, deadline - monotonic()))

            return _ProjectionFuture(compact.future(request, timeout=timeout), fallback)
        call, request = self._batch_call(shard_id, commands, load_version, borrowed_load=borrowed_load)
        retained_read = self._retained_string_batch_call(request) if borrowed_load else None
        if retained_read is not None:
            deadline = monotonic() + timeout

            def fallback(error):
                self._retained_string_fallback(error)
                return call.future(request, timeout=max(0.0, deadline - monotonic()))

            return _ProjectionFuture(retained_read.future(request, timeout=timeout), fallback)
        return call.future(request, timeout=timeout)

    def open_table(self, namespace: str, table: str, location: str = "") -> pb.OpenTableResponse:
        request = pb.OpenTableRequest(
            namespace_name=namespace, table_name=table, local_location=location,
        )
        return self._service.OpenTable(request, timeout=self._timeout)

    def sync_topology(self, tables: Iterable[str]) -> pb.SyncTopologyResponse:
        request = pb.SyncTopologyRequest(table_keys=tables)
        return self._service.SyncTopology(request, timeout=self._timeout)

    def preflight(self) -> pb.ClientPreflightResponse:
        return self._service.GetClientPreflight(
            pb.ClientPreflightRequest(), timeout=self._timeout,
        )

    def close(self) -> None:
        if self._native_cache_read is not None:
            self._native_cache_read.close()
        self._channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
