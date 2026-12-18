# SPDX-License-Identifier: Apache-2.0
"""Table-scoped commands through a TemporalStore protobuf proxy."""

import asyncio
from time import monotonic
from typing import Iterable, Iterator

import grpc
from temporalstore.v1 import temporalstore_pb2 as pb
from temporalstore.v1.temporalstore_pb2_grpc import ProxyServiceStub

from .cache_wire import HashRead, HashWrite, WrappedHashField, encode_proxy_wrapped_hash_write
from .client import _await_rpc, command_channel
from .metadata import MetadataClient, MetadataError
from .table import TableClient


_PROJECTION_REQUEST = getattr(pb, "ProxyHashBatchGetRequest", None)
_HASH_WRITE_REQUEST = getattr(pb, "ProxyHashBatchWriteRequest", None)


class ProxyCommandClient:
    """Share one gRPC channel across tables and command streams."""

    def __init__(
        self, target: str, *, credentials: grpc.ChannelCredentials | None = None,
    ) -> None:
        self._channel = command_channel(target, credentials)
        self._service = ProxyServiceStub(self._channel)
        self._use_unary = True
        self._raw_unary = None
        self._raw_hash_projection = None
        self._hash_projection = getattr(self._service, "ProxyBatchHashMultiGet", None)
        self._hash_write = getattr(self._service, "ProxyBatchHashWrite", None)

    def stream(self, requests: Iterable[pb.ProxyStreamRequest], *, timeout_seconds: float):
        """Return the live reply stream. Cancel it when leaving before EOF."""
        return self._service.ProxyExecuteStream(iter(requests), timeout=timeout_seconds)

    def exchange(self, request: pb.ProxyStreamRequest, *, timeout_seconds: float) -> pb.ProxyStreamEvent:
        if self._use_unary:
            deadline = monotonic() + timeout_seconds
            try:
                return self._service.ProxyExecute(request, timeout=timeout_seconds)
            except grpc.RpcError as error:
                if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                    raise
                self._use_unary = False
                timeout_seconds = max(0, deadline - monotonic())
        replies = self.stream((request,), timeout_seconds=timeout_seconds)
        try:
            try:
                return next(replies)
            except StopIteration as error:
                raise MetadataError("invalid_batch", "proxy closed the stream without a reply") from error
        finally:
            replies.cancel()

    async def exchange_read_async(self, request, *, timeout_seconds):
        deadline = monotonic() + timeout_seconds
        if self._use_unary:
            try:
                return await _await_rpc(self._service.ProxyExecute.future(request, timeout=timeout_seconds))
            except grpc.RpcError as error:
                if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                    raise
                self._use_unary = False
        return await asyncio.to_thread(self.exchange, request, timeout_seconds=max(0, deadline - monotonic()))

    def write_wrapped(self, namespace, table, command, *, timeout_seconds, acknowledge_only=False):
        if not self._use_unary:
            return None
        if self._raw_unary is None:
            service = pb.DESCRIPTOR.services_by_name["ProxyService"]
            self._raw_unary = self._channel.unary_unary(
                f"/{service.full_name}/ProxyExecute",
                response_deserializer=pb.ProxyStreamEvent.FromString,
            )
        request = encode_proxy_wrapped_hash_write(namespace, table, command, acknowledge_only=acknowledge_only)
        try:
            return self._raw_unary(request, timeout=timeout_seconds)
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                raise
            self._use_unary = False
            return None

    def project(
        self, namespace: str, table: str, commands: list[HashRead], *, timeout_seconds: float,
    ) -> pb.ProxyStreamEvent | None:
        call = self._hash_projection
        if call is not None and _PROJECTION_REQUEST is not None:
            request = self._projection_request(namespace, table, commands)
            try:
                return call(request, timeout=timeout_seconds)
            except grpc.RpcError as error:
                if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                    raise
                self._hash_projection = None
        return None

    @staticmethod
    def _projection_request(namespace, table, commands):
        return _PROJECTION_REQUEST(
            namespace_name=namespace, table_name=table,
            keys=[command.key for command in commands], fields=commands[0].fields,
        )

    def _large_projection_call(self):
        if self._raw_hash_projection is None:
            service = pb.DESCRIPTOR.services_by_name["ProxyService"]

            def deserialize(payload):
                if len(payload) >= 1024 * 1024:
                    return payload
                return pb.ProxyStreamEvent.FromString(payload)

            self._raw_hash_projection = self._channel.unary_unary(
                f"/{service.full_name}/ProxyBatchHashMultiGet",
                request_serializer=_PROJECTION_REQUEST.SerializeToString,
                response_deserializer=deserialize,
            )
        return self._raw_hash_projection

    async def project_async(self, namespace, table, commands, *, timeout_seconds, retain_large_wire=False):
        call = self._hash_projection
        if call is not None and _PROJECTION_REQUEST is not None:
            request = self._projection_request(namespace, table, commands)
            if retain_large_wire:
                call = self._large_projection_call()
            try:
                return await _await_rpc(call.future(request, timeout=timeout_seconds))
            except grpc.RpcError as error:
                if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                    raise
                self._hash_projection = None
        return None

    def write_hash_rows(self, namespace, table, commands, *, timeout_seconds, acknowledge_only=False):
        call = self._hash_write
        if call is None or _HASH_WRITE_REQUEST is None:
            return None
        first = commands[0]
        if not all(
            isinstance(command, HashWrite)
            and command.fields == first.fields
            and command.ttl_ms == first.ttl_ms
            and command.timestamp_field == first.timestamp_field
            for command in commands
        ):
            return None
        request = _HASH_WRITE_REQUEST(namespace_name=namespace, table_name=table)
        if first.timestamp_field is None:
            write = request.unconditional
            write.acknowledge_only = acknowledge_only
        else:
            write = request.conditional
            write.timestamp_field = first.timestamp_field
        write.fields.extend(first.fields)
        write.rows.extend(command.row for command in commands)
        if first.ttl_ms is not None:
            write.ttl_ms = first.ttl_ms
        try:
            return call(request, timeout=timeout_seconds)
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                raise
            self._hash_write = None
            return None

    def close(self) -> None:
        self._channel.close()


class ProxyTableClient(TableClient):
    """Use metadata for table identity and an existing proxy channel for commands."""

    def __init__(
        self, metadata: MetadataClient, proxy: ProxyCommandClient, namespace: str, table: str,
        *, timeout_seconds: float = 10.0,
    ) -> None:
        super().__init__(metadata, namespace, table, timeout_seconds=timeout_seconds)
        self._proxy = proxy

    def _exchange(
        self, frame: pb.ProxyStreamRequest, timeout_seconds: float | None = None,
    ) -> pb.ProxyStreamEvent:
        with self._lock:
            if self._closed:
                raise RuntimeError("table client is closed")
        frame.namespace_name = self._namespace
        frame.table_name = self._table
        return self._proxy.exchange(
            frame, timeout_seconds=self._timeout if timeout_seconds is None else timeout_seconds,
        )

    def execute(self, command: pb.Command) -> pb.ExecuteResponse:
        frame = pb.ProxyStreamRequest()
        frame.execute.command.CopyFrom(command)
        event = self._exchange(frame)
        if event.HasField("execute"):
            return event.execute
        if event.HasField("status") and not event.status.ok:
            return pb.ExecuteResponse(status=event.status)
        raise MetadataError("invalid_response", "proxy did not return an execute reply")

    def iter_batch_responses(
        self, commands: Iterable[pb.Command | HashRead | HashWrite | WrappedHashField], *,
        timeout_seconds: float | None = None,
        acknowledge_only: bool = False,
    ) -> Iterator[tuple[int, pb.CommandResponse]]:
        commands = list(commands)
        if not commands:
            return
        timeout = self._timeout if timeout_seconds is None else timeout_seconds
        deadline = monotonic() + timeout
        first = commands[0]
        event = None
        if len(commands) > 1 and isinstance(first, HashRead) and all(
            isinstance(command, HashRead) and command.fields == first.fields for command in commands
        ):
            with self._lock:
                if self._closed:
                    raise RuntimeError("table client is closed")
            event = self._proxy.project(
                self._namespace, self._table, commands, timeout_seconds=timeout,
            )
        if len(commands) == 1 and isinstance(first, WrappedHashField):
            with self._lock:
                if self._closed:
                    raise RuntimeError("table client is closed")
            event = self._proxy.write_wrapped(
                self._namespace, self._table, first, timeout_seconds=timeout,
                acknowledge_only=acknowledge_only,
            )
        if len(commands) > 1 and isinstance(first, HashWrite):
            with self._lock:
                if self._closed:
                    raise RuntimeError("table client is closed")
            event = self._proxy.write_hash_rows(
                self._namespace, self._table, commands, timeout_seconds=timeout,
                acknowledge_only=acknowledge_only,
            )
        if event is None:
            frame = pb.ProxyStreamRequest()
            if acknowledge_only and hasattr(frame, "acknowledge_only"):
                frame.acknowledge_only = True
            frame.batch_execute.commands.extend(
                command.legacy_command() if isinstance(command, (HashRead, HashWrite, WrappedHashField)) else command
                for command in commands
            )
            event = self._exchange(frame, max(0, deadline - monotonic()))
        yield from enumerate(self._batch_results(event, len(commands), acknowledge_only=acknowledge_only))

    @staticmethod
    def _batch_results(event, count, *, acknowledge_only=False):
        batch = event.batch_execute
        results = batch.responses
        if hasattr(batch, "acknowledged_count") and batch.HasField("acknowledged_count"):
            if (
                not acknowledge_only or not batch.status.ok or results
                or batch.acknowledged_count != count
                or (event.HasField("status") and not event.status.ok)
            ):
                raise MetadataError("invalid_batch", "invalid proxy write acknowledgement")
            return ()
        if len(results) != count:
            if event.HasField("status") and not event.status.ok:
                raise MetadataError(event.status.code, event.status.message)
            raise MetadataError("invalid_batch", "proxy returned the wrong response count")
        return results

    async def batch_project_wire_async(self, commands, decode_wire):
        """Decode large successful proxy projections without retaining a protobuf message."""
        return await self.batch_project_async(commands, _decode_wire=decode_wire)

    async def batch_project_async(self, commands, *, timeout_seconds=None, _decode_wire=None):
        commands = list(commands)
        if not commands:
            return ()
        if not all(
            isinstance(command, HashRead)
            or isinstance(command, pb.Command) and command.HasField("hash_multi_get")
            for command in commands
        ):
            raise ValueError("async hash projection requires read commands")
        with self._lock:
            if self._closed:
                raise RuntimeError("table client is closed")
        timeout = self._timeout if timeout_seconds is None else timeout_seconds
        deadline = monotonic() + timeout
        first = commands[0]
        event = None
        if len(commands) > 1 and isinstance(first, HashRead) and all(
            isinstance(command, HashRead) and command.fields == first.fields for command in commands
        ):
            options = {"retain_large_wire": True} if _decode_wire is not None else {}
            event = await self._proxy.project_async(
                self._namespace, self._table, commands, timeout_seconds=timeout, **options,
            )
            if isinstance(event, bytes):
                def decode_or_parse():
                    rows = _decode_wire(event, len(commands))
                    if rows is not None:
                        return rows
                    return self._batch_results(pb.ProxyStreamEvent.FromString(event), len(commands))

                return await asyncio.to_thread(decode_or_parse)
        if event is None:
            frame = pb.ProxyStreamRequest(namespace_name=self._namespace, table_name=self._table)
            frame.batch_execute.commands.extend(
                command.legacy_command() if isinstance(command, HashRead) else command for command in commands
            )
            event = await self._proxy.exchange_read_async(frame, timeout_seconds=max(0, deadline - monotonic()))
        return self._batch_results(event, len(commands))

    def batch_write_failures(self, commands):
        return [
            response for _, response in self.iter_batch_responses(commands, acknowledge_only=True)
            if not response.status.ok
        ]
