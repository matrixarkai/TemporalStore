# SPDX-License-Identifier: Apache-2.0
"""Table-scoped data routing through the metaserver."""

import asyncio
import os
from contextlib import closing, contextmanager, ExitStack
from itertools import chain, count, islice
from math import isfinite
from operator import itemgetter
from threading import Lock
from time import monotonic, sleep
from typing import Iterable, Iterator

import grpc
from temporalstore.v1 import temporalstore_pb2 as pb

from .cache_load_wire import LoadReply, nonoverlapping_destinations
from .cache_wire import BatchCommand, CacheInsert, DeleteCommand, HashRead, HashWrite, WrappedHashField
from .client import CommandClient, write_outcome_is_unknown
from .metadata import MetadataClient, MetadataError, RaftPrimaryUnavailable, Shard, TableTopology
from .native_cache_read import read_window
from .values import decode_bitmap_projection


_ELECTION_TOPOLOGY_TTL_SECONDS = 0.25
_ROUTE_ERROR_CODES = {"load_version_mismatch", "raft_error", "raft_write_not_started", "raft_not_leader"}

# The KV and Feast read paths can overlap independent shards. Writes and other
# commands retain their existing dispatch order.
_PARALLEL_READ_KINDS = frozenset({
    "common_exists", "common_ttl", "feature_agg_query", "feature_proto_agg_query",
    "hash_get", "hash_get_all", "hash_multi_get", "string_get", "string_get_range",
    "string_len",
})
_READ_ROUTE_ERRORS = frozenset({"load_version_mismatch", "raft_not_leader"})
_INSERT_ROUTE_ERRORS = frozenset({
    "load_version_mismatch", "raft_write_not_started", "raft_error", "write_outcome_unknown",
})
_TRANSIENT_RPC_ERRORS = frozenset({grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED})
_MAX_INFLIGHT_READ_SHARDS = 8




def _remaining_batch_timeout(deadline: float) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise MetadataError("deadline_exceeded", "table batch deadline expired")
    return remaining


def _wait_for_election(attempt: int, deadline: float) -> None:
    sleep(min(0.025 * 2 ** min(attempt, 3), max(0.0, deadline - monotonic())))


def _undispatched_reads(group) -> pb.BatchExecuteResponse:
    status = pb.Status(code="read_unavailable", message="table read deadline expired before dispatch")
    return pb.BatchExecuteResponse(
        responses=(pb.CommandResponse(status=status) for _ in group),
    )


class TableClient:
    """Route keyed protobuf commands to a table's advertised primary."""

    def __init__(
        self,
        metadata: MetadataClient,
        namespace: str,
        table: str,
        *,
        location: str = "",
        topology_ttl_seconds: float = 5.0,
        timeout_seconds: float = 10.0,
        parallel_reads: bool = False,
        preserve_insert_outcomes: bool = False,
        lookup_failure_cooldown_seconds: float = 0.0,
    ):
        if not namespace or not table:
            raise ValueError("namespace and table are required")
        if not isfinite(topology_ttl_seconds) or topology_ttl_seconds <= 0:
            raise ValueError("topology TTL must be finite and positive")
        if not isfinite(lookup_failure_cooldown_seconds) or lookup_failure_cooldown_seconds < 0:
            raise ValueError("lookup failure cooldown must be finite and nonnegative")
        self._metadata = metadata
        self._namespace = namespace
        self._table = table
        self._location = location
        self._topology_ttl = topology_ttl_seconds
        self._timeout = timeout_seconds
        self._parallel_reads = parallel_reads
        self._native_cache_reads = bool(os.environ.get("TEMPORALSTORE_NATIVE_CACHE_READER"))
        self._preserve_insert_outcomes = preserve_insert_outcomes
        self._lookup_failure_cooldown = lookup_failure_cooldown_seconds
        self._lookup_cooldowns: dict[tuple[int, int, str | None], float] = {}
        self._route_state_lock = Lock()
        self._topology = None
        self._expires_at = 0.0
        self._channels: dict[str, CommandClient] = {}
        self._lock = Lock()
        self._closed = False

    @contextmanager
    def _timed_route_lock(self, deadline: float):
        if not self._lock.acquire(timeout=_remaining_batch_timeout(deadline)):
            raise MetadataError("deadline_exceeded", "table routing wait exceeded the batch deadline")
        try:
            yield
        finally:
            self._lock.release()

    def _current_topology(self, deadline: float | None = None) -> TableTopology:
        with self._lock if deadline is None else self._timed_route_lock(deadline):
            if self._closed:
                raise RuntimeError("table client is closed")
            with self._route_state_lock:
                if self._topology is not None and monotonic() < self._expires_at:
                    return self._topology
                previous = self._topology if self._expires_at else None
            while True:
                options = {} if deadline is None else {"timeout_seconds": _remaining_batch_timeout(deadline)}
                if self._location:
                    options["location"] = self._location
                if previous is not None:
                    options["previous"] = previous
                topology = self._metadata.table_topology(self._namespace, self._table, **options)
                ttl = self._topology_ttl
                if any(shard.uses_raft_route and not shard.primary_grpc for shard in topology.shards):
                    ttl = min(ttl, _ELECTION_TOPOLOGY_TTL_SECONDS)
                with self._route_state_lock:
                    if previous is not None and topology is previous and self._expires_at == 0.0:
                        # A failed route requires a full refresh even if its version still matches.
                        previous = None
                        continue
                    self._topology = topology
                    self._expires_at = monotonic() + ttl
                    return topology

    def table_identity(self) -> tuple[int | None, int | None]:
        """Identify this table across route changes and distinguish a recreated table."""
        topology = self._current_topology()
        if topology.table_id is None:
            return None, topology.version
        return topology.table_id, None

    @staticmethod
    def _shard_for_command(topology: TableTopology, command: BatchCommand) -> Shard:
        if isinstance(command, (CacheInsert, DeleteCommand, HashRead, WrappedHashField)):
            return topology.shard_for_key(command.key)
        if isinstance(command, HashWrite):
            return topology.shard_for_key(command.row.key)
        kind = command.WhichOneof("kind")
        body = getattr(command, kind) if kind is not None else None
        key = getattr(body, "key", None)
        if not isinstance(key, str):
            raise ValueError("table routing requires a single-key command")
        return topology.shard_for_key(key)

    def _channel_for(self, shard: Shard, deadline: float | None = None) -> CommandClient:
        if not shard.primary_grpc:
            if shard.uses_raft_route and shard.primary is None:
                raise RaftPrimaryUnavailable(shard.shard_id)
            raise MetadataError("no_grpc_primary", f"shard {shard.shard_id} has no gRPC primary")
        with self._lock if deadline is None else self._timed_route_lock(deadline):
            if self._closed:
                raise RuntimeError("table client is closed")
            channel = self._channels.get(shard.primary_grpc)
            if channel is None:
                channel = CommandClient(shard.primary_grpc, timeout_seconds=self._timeout)
                self._channels[shard.primary_grpc] = channel
            return channel

    def _invalidate_route(self, topology: TableTopology) -> None:
        # RPC completion need not wait for metadata or channel creation.
        with self._route_state_lock:
            if self._topology is topology:
                self._expires_at = 0.0

    def routed_shared_feature_aggregate(self, request):
        """Send compact projections to their owners and preserve result order."""
        projection = request.WhichOneof("projection")
        if projection == "windows":
            keys = (request.windows.key,)
        elif projection == "keys" and request.keys.keys:
            keys = request.keys.keys
        elif projection == "indexed" and request.indexed.keys:
            keys = request.indexed.keys
        else:
            return None

        deadline = monotonic() + self._timeout
        topology = self._current_topology(deadline)
        shard = topology.shard_for_key(keys[0])
        remaining = islice(keys, 1, None)
        for position, key in enumerate(remaining, 1):
            owner = topology.shard_for_key(key)
            if owner != shard:
                owners = [shard] * position
                owners.append(owner)
                owners.extend(map(topology.shard_for_key, remaining))
                return self._shared_aggregate_across_shards(request, projection, owners, topology, deadline)
        routed = type(request)()
        routed.CopyFrom(request)
        routed.shard_id = shard.shard_id
        routed.ClearField("load_version")
        if shard.load_version:
            routed.load_version = shard.load_version
        try:
            response = self._channel_for(shard, deadline).shared_feature_aggregate(
                routed, timeout_seconds=_remaining_batch_timeout(deadline),
            )
        except RaftPrimaryUnavailable:
            self._invalidate_route(topology)
            return None
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.UNAVAILABLE:
                raise
            self._invalidate_route(topology)
            return None
        if response is not None and (
            response.status.code in _READ_ROUTE_ERRORS
            or any(item.status.code in _READ_ROUTE_ERRORS for item in response.responses)
        ):
            self._invalidate_route(topology)
            return None
        return response

    def _shared_aggregate_across_shards(self, request, projection, owners, topology, deadline):
        groups = {}
        if projection == "keys":
            if not request.keys.HasField("window"):
                return None
            for position, owner in enumerate(owners):
                groups.setdefault(owner, []).append((position, position, None))
        else:
            indexed = request.indexed
            indexes = indexed.rows
            if len(indexes) % 2:
                return None
            for offset in range(0, len(indexes), 2):
                key, window = indexes[offset], indexes[offset + 1]
                if key >= len(owners) or window >= len(indexed.windows):
                    return None
                groups.setdefault(owners[key], []).append((offset // 2, key, window))
        if not groups:
            return None

        def project(shard, group):
            part = type(request)(
                shard_id=shard.shard_id, aggregator=request.aggregator,
                protobuf_values=request.protobuf_values,
            )
            if "packed_reply" in request.DESCRIPTOR.fields_by_name:
                part.packed_reply = request.packed_reply
            if shard.load_version:
                part.load_version = shard.load_version
            if projection == "keys":
                part.keys.keys.extend(request.keys.keys[key] for _, key, _ in group)
                part.keys.window.CopyFrom(request.keys.window)
            else:
                remap_keys = {}
                remap_windows = {}
                for _, key, window in group:
                    part.indexed.rows.append(remap_keys.setdefault(key, len(remap_keys)))
                    part.indexed.rows.append(remap_windows.setdefault(window, len(remap_windows)))
                part.indexed.keys.extend(request.indexed.keys[key] for key in remap_keys)
                part.indexed.windows.extend(request.indexed.windows[window] for window in remap_windows)
            return part

        ordered = [None] * sum(map(len, groups.values()))
        pending = iter(groups.items())
        width = _MAX_INFLIGHT_READ_SHARDS if self._parallel_reads else 1
        while window := list(islice(pending, width)):
            calls = []
            try:
                for shard, group in window:
                    part = project(shard, group)
                    channel = self._channel_for(shard, deadline)
                    call = channel._start_shared_aggregate(part, _remaining_batch_timeout(deadline))
                    if call is None:
                        return None
                    calls.append((group, channel, part, call))
                for group, channel, part, call in calls:
                    try:
                        response = call.result()
                    except grpc.RpcError as error:
                        channel._shared_aggregate_refusal(part, error)
                        return None
                    if (response.status.code in _READ_ROUTE_ERRORS
                            or any(row.status.code in _READ_ROUTE_ERRORS for row in response.responses)):
                        self._invalidate_route(topology)
                        return None
                    if not response.status.ok:
                        return response
                    values = getattr(response, "aggregate_values", ())
                    if values and (response.responses or response.HasField("acknowledged_count")):
                        raise MetadataError("invalid_batch", "invalid packed aggregate values")
                    rows = values or response.responses
                    if len(rows) != len(group):
                        raise MetadataError("invalid_batch", "datanode returned the wrong response count")
                    for (position, _, _), row in zip(group, rows):
                        ordered[position] = row
            except RaftPrimaryUnavailable:
                self._invalidate_route(topology)
                return None
            except grpc.RpcError as error:
                if error.code() != grpc.StatusCode.UNAVAILABLE:
                    raise
                self._invalidate_route(topology)
                return None
            finally:
                for _, _, _, call in calls:
                    call.cancel()
        status = pb.Status(ok=True)
        if all(type(row) is int for row in ordered):
            return pb.BatchExecuteResponse(status=status, aggregate_values=ordered)
        return pb.BatchExecuteResponse(status=status, responses=[
            pb.CommandResponse(status=status, integer=row, count=max(0, row),
                               result_kind=pb.COMMAND_RESULT_KIND_AGGREGATE)
            if type(row) is int else row
            for row in ordered
        ])

    def read_string_chunks_into(self, commands, destinations, *, grouped=False):
        """Read into caller-owned buffers using one stream per shard."""
        if not commands:
            return []
        deadline = monotonic() + self._timeout
        topology = self._current_topology(deadline)
        shard = self._shard_for_command(topology, commands[0])
        try:
            for index, command in enumerate(islice(commands, 1, None), 1):
                owner = self._shard_for_command(topology, command)
                if owner != shard:
                    return self._read_string_chunk_shards(
                        topology, commands, destinations, index, shard, owner, deadline, grouped,
                    )
            channel = self._channel_for(shard, deadline)
            if self._native_cache_reads and channel._native_cache_read is not None:
                buffers = chain.from_iterable(destinations) if grouped else destinations
                if nonoverlapping_destinations(buffers):
                    result = channel._native_cache_read.read(
                        shard.shard_id, commands, destinations, shard.load_version, deadline, grouped=grouped,
                    )
                    if result is not None:
                        return result
            return channel.read_string_chunks_into(
                shard.shard_id, commands, destinations, load_version=shard.load_version,
                timeout_seconds=_remaining_batch_timeout(deadline), grouped=grouped,
            )
        except RaftPrimaryUnavailable:
            self._invalidate_route(topology)
            return None
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.UNAVAILABLE:
                raise
            self._invalidate_route(topology)
            return None
        except MetadataError as error:
            if error.code not in _READ_ROUTE_ERRORS:
                raise
            self._invalidate_route(topology)
            return None

    def _read_string_chunk_shards(
        self, topology, commands, destinations, split, first_shard, next_shard, deadline, grouped,
    ):
        # Owners may be drained in a different order from the caller's rows.
        # Preserve the ordinary read path for destination buffers that alias.
        buffers = chain.from_iterable(destinations) if grouped else destinations
        if not nonoverlapping_destinations(buffers):
            return None

        owners = chain(
            (first_shard for _ in range(split)), (next_shard,),
            (self._shard_for_command(topology, command) for command in islice(commands, split + 1, None)),
        )
        groups = {}
        offset = 0
        for owner, command, destination in zip(owners, commands, destinations, strict=True):
            end = offset + (len(destination) if grouped else 1)
            groups.setdefault(owner, []).append((command, destination, offset, end))
            offset = end

        if self._native_cache_reads:
            result = self._read_native_chunk_shards(groups, offset, deadline, grouped)
            if result is not None:
                return result
        hits = [False] * offset
        pending = iter(groups.items())
        width = _MAX_INFLIGHT_READ_SHARDS if self._parallel_reads else 1
        while window := list(islice(pending, width)):
            with ExitStack() as inflight:
                streams = []
                for shard, rows in window:
                    channel = self._channel_for(shard, deadline)
                    replies = channel._start_string_chunks(
                        shard.shard_id, (row[0] for row in rows),
                        shard.load_version, _remaining_batch_timeout(deadline),
                    )
                    if replies is None:
                        return None
                    inflight.callback(replies.cancel)
                    streams.append((channel, replies, rows))
                for channel, replies, rows in streams:
                    result = channel._copy_string_chunks(
                        replies, [row[1] for row in rows], grouped=grouped,
                    )
                    if result is None:
                        return None
                    local = 0
                    for _, _, start, end in rows:
                        following = local + end - start
                        hits[start:end] = result[local:following]
                        local = following
        return hits

    def _read_native_chunk_shards(self, groups, count, deadline, grouped):
        channels = {shard: self._channel_for(shard, deadline)._native_cache_read for shard in groups}
        if None in channels.values() or len(set(channels.values())) != len(channels):
            # A native reader serializes calls on its connection. Let gRPC
            # multiplex streams when several logical shards share an endpoint.
            return None

        def read_shard(shard, rows):
            return channels[shard].read(
                shard.shard_id, [row[0] for row in rows], [row[1] for row in rows],
                shard.load_version, deadline, grouped=grouped,
            )

        hits = [False] * count
        pending = iter(groups.items())
        width = _MAX_INFLIGHT_READ_SHARDS if self._parallel_reads else 1
        while window := list(islice(pending, width)):
            results = read_window(window, read_shard, parallel=self._parallel_reads)
            for (_, rows), result in zip(window, results):
                if result is None:
                    return None
                local = 0
                for _, _, start, end in rows:
                    following = local + end - start
                    hits[start:end] = result[local:following]
                    local = following
        return hits

    def execute(self, command: pb.Command) -> pb.ExecuteResponse:
        is_read = command.WhichOneof("kind") in _PARALLEL_READ_KINDS
        deadline = monotonic() + self._timeout if is_read else None
        for attempt in count():
            topology = self._current_topology(deadline)
            shard = self._shard_for_command(topology, command)
            try:
                channel = self._channel_for(shard, deadline)
                options = {} if deadline is None else {"timeout_seconds": _remaining_batch_timeout(deadline)}
                response = channel.execute(shard.shard_id, command,
                                           load_version=shard.load_version or None, **options)
            except RaftPrimaryUnavailable:
                if deadline is None or monotonic() >= deadline:
                    raise
                self._invalidate_route(topology)
            except grpc.RpcError as error:
                if error.code() != grpc.StatusCode.UNAVAILABLE:
                    raise
                self._invalidate_route(topology)
                if deadline is None or (attempt and not shard.uses_raft_route) or monotonic() >= deadline:
                    raise
            else:
                if response.status.code in _ROUTE_ERROR_CODES:
                    self._invalidate_route(topology)
                if (deadline is None or response.status.code not in _READ_ROUTE_ERRORS
                        or (attempt and not shard.uses_raft_route) or monotonic() >= deadline):
                    return response
            if shard.uses_raft_route:
                # A route refresh can precede the new leader's first heartbeat.
                # Keep read retries inside the caller's deadline during that gap.
                _wait_for_election(attempt, deadline)

    def _retry_raft_read_batch(self, topology, group, response, deadline, borrowed_load):
        for attempt in count():
            if isinstance(response, grpc.RpcError):
                if response.code() != grpc.StatusCode.UNAVAILABLE:
                    raise response
            elif not isinstance(response, RaftPrimaryUnavailable) and (
                response.status.code not in _READ_ROUTE_ERRORS
                and not any(item.status.code in _READ_ROUTE_ERRORS for item in response.responses)
            ):
                return response
            self._invalidate_route(topology)
            _wait_for_election(attempt, deadline)
            topology = self._current_topology(deadline)
            shard = self._shard_for_command(topology, group[0][1])
            if any(self._shard_for_command(topology, command) != shard for _, command in group[1:]):
                raise MetadataError("route_changed", "the read batch changed shard assignment during failover")
            try:
                channel = self._channel_for(shard, deadline)
                response = channel.batch_execute(
                    shard.shard_id, (command for _, command in group),
                    load_version=shard.load_version or None,
                    timeout_seconds=_remaining_batch_timeout(deadline),
                    **({"borrowed_load": True} if borrowed_load else {}),
                )
            except (grpc.RpcError, RaftPrimaryUnavailable) as error:
                response = error

    def _cached_projection_routes(self, commands):
        # The regular routing lock can be held during a metaserver RPC.
        if not self._lock.acquire(blocking=False):
            return None
        try:
            if self._closed:
                raise RuntimeError("table client is closed")
            with self._route_state_lock:
                topology = self._topology
                if topology is None or monotonic() >= self._expires_at:
                    return None
            groups = {}
            for position, command in enumerate(commands):
                shard = self._shard_for_command(topology, command)
                group = groups.get(shard)
                if group is None:
                    channel = self._channels.get(shard.primary_grpc)
                    if channel is None:
                        return None
                    group = groups[shard] = (channel, [])
                group[1].append((position, command))
            return topology, groups
        finally:
            self._lock.release()

    async def batch_project_wire_async(self, commands, decode_wire):
        """Decode large, successful projected rows before merging shard order."""
        return await self.batch_project_async(commands, _decode_wire=decode_wire)

    async def batch_project_bitmap_wire_async(self, commands, decode_wire):
        """Use bitmap rows on eligible nodes and preserve the expanded fallback."""
        return await self.batch_project_async(commands, _decode_wire=decode_wire, _prefer_bitmap=True)

    async def batch_project_async(self, commands, *, _decode_wire=None, _prefer_bitmap=False):
        """Use native gRPC completion while table routes and channels are warm."""
        commands = list(commands)
        if not all(
            isinstance(command, HashRead)
            or isinstance(command, pb.Command) and command.HasField("hash_multi_get")
            for command in commands
        ):
            raise ValueError("async hash projection requires read commands")
        if not commands:
            return []
        deadline = monotonic() + self._timeout

        async def load_or_refresh():
            return await asyncio.to_thread(
                self.batch_execute, commands, timeout_seconds=_remaining_batch_timeout(deadline),
            )

        routes = self._cached_projection_routes(commands)
        if routes is None:
            return await load_or_refresh()
        topology, groups = routes
        ordered = [None] * len(commands)

        async def read(shard, channel, group):
            try:
                projection = None
                load_version = shard.load_version or None
                if _prefer_bitmap and getattr(channel, "supports_bitmap_projection", False) is True:
                    projection = channel.bitmap_projection_request(
                        shard.shard_id, [command for _, command in group], load_version=shard.load_version,
                    )
                response = None
                if projection is not None:
                    raw = await channel.batch_project_bitmap_async(
                        projection, timeout_seconds=_remaining_batch_timeout(deadline),
                    )
                    if raw is not None:
                        width = len(projection.fields)
                        if len(raw) > 256 * 1024 or len(group) * width > 256:
                            response = await asyncio.to_thread(decode_bitmap_projection, raw, len(group), width)
                        else:
                            response = decode_bitmap_projection(raw, len(group), width)
                if response is None:
                    project_wire = getattr(type(channel), "batch_project_wire_async", None)
                    project = (
                        channel.batch_project_wire_async if _decode_wire is not None and project_wire is not None
                        else channel.batch_project_async
                    )
                    response = await project(
                        shard.shard_id, (command for _, command in group),
                        load_version=load_version,
                        timeout_seconds=_remaining_batch_timeout(deadline),
                    )
            except grpc.RpcError as error:
                if error.code() == grpc.StatusCode.UNAVAILABLE:
                    self._invalidate_route(topology)
                    if shard.uses_raft_route:
                        return False
                raise
            if isinstance(response, bytes):
                def decode_or_parse():
                    rows = _decode_wire(response, len(group))
                    return pb.BatchExecuteResponse.FromString(response) if rows is None else rows

                response = await asyncio.to_thread(decode_or_parse)
            if isinstance(response, list):
                for (position, _), row in zip(group, response, strict=True):
                    ordered[position] = row
                return True
            statuses = {response.status.code}
            statuses.update(item.status.code for item in response.responses)
            if statuses & _ROUTE_ERROR_CODES:
                self._invalidate_route(topology)
            if shard.uses_raft_route and statuses & _READ_ROUTE_ERRORS:
                return False
            if len(response.responses) != len(group):
                status = response.status
                if not status.ok:
                    raise MetadataError(status.code, status.message)
                raise MetadataError("invalid_batch", "datanode returned the wrong response count")
            for (position, _), item in zip(group, response.responses):
                ordered[position] = item
            return True

        pending = iter(groups.items())
        width = _MAX_INFLIGHT_READ_SHARDS if self._parallel_reads else 1
        while window := list(islice(pending, width)):
            if len(window) == 1:
                shard, (channel, group) = window[0]
                if not await read(shard, channel, group):
                    return await load_or_refresh()
                continue
            tasks = [asyncio.create_task(read(shard, channel, group)) for shard, (channel, group) in window]
            try:
                accepted = await asyncio.gather(*tasks)
            finally:
                remaining = [task for task in tasks if not task.done()]
                for task in remaining:
                    task.cancel()
                if remaining:
                    await asyncio.gather(*remaining, return_exceptions=True)
            if not all(accepted):
                return await load_or_refresh()
        return ordered

    def batch_execute(
        self, commands: Iterable[BatchCommand], *, timeout_seconds: float | None = None,
        allow_partial_reads: bool = False, borrowed_load: bool = False,
    ) -> list[pb.CommandResponse | LoadReply]:
        """Return results in request order.

        A read-only batch can opt in to per-shard errors for temporary routing
        and transport failures. Other failures are propagated to the caller.
        An explicit read timeout is shared by route discovery and shard RPCs.
        """
        options = {"allow_partial_reads": True} if allow_partial_reads else {}
        if borrowed_load:
            options["borrowed_load"] = True
        indexed = self.iter_batch_responses(commands, timeout_seconds=timeout_seconds, **options)
        ordered = []
        for expected, (position, result) in enumerate(indexed):
            if position != expected:
                # A contiguous prefix is already in place. Reorder the
                # remaining results when shards return interleaved positions.
                tail = sorted(chain(((position, result),), indexed), key=itemgetter(0))
                ordered.extend(map(itemgetter(1), tail))
                break
            ordered.append(result)
        return ordered

    def batch_write_failures(self, commands: Iterable[BatchCommand]) -> list[pb.CommandResponse]:
        """Complete the batch and return refusals in input order."""
        failures = sorted(
            self.iter_batch_responses(commands, acknowledge_only=True), key=itemgetter(0),
        )
        return [response for _, response in failures]

    def iter_batch_responses(
        self, commands: Iterable[BatchCommand], *, timeout_seconds: float | None = None,
        allow_partial_reads: bool = False, borrowed_load: bool = False,
        acknowledge_only: bool = False,
    ) -> Iterator[tuple[int, pb.CommandResponse | LoadReply]]:
        """Yield indexed shard results, including opted-in read or insert failures."""
        commands = list(commands)
        if not commands:
            return
        read_only = all(
            isinstance(command, HashRead) or (
                isinstance(command, pb.Command)
                and command.WhichOneof("kind") in _PARALLEL_READ_KINDS
            ) for command in commands
        )
        if allow_partial_reads and not read_only:
            raise ValueError("partial results require a read-only batch")
        if borrowed_load and not (read_only and all(isinstance(c, pb.Command) and c.HasField("string_get") for c in commands)):
            raise ValueError("borrowed load replies require string_get commands")
        recoverable_inserts = self._preserve_insert_outcomes and all(
            isinstance(command, CacheInsert) or (
                isinstance(command, pb.Command)
                and command.HasField("string_set_conditional")
                and command.string_set_conditional.condition == pb.STRING_SET_CONDITION_IF_NOT_EXISTS
            )
            for command in commands
        )
        deadline = None
        if (read_only or recoverable_inserts) and timeout_seconds is not None:
            if not isfinite(timeout_seconds) or timeout_seconds <= 0:
                raise ValueError("batch timeout must be finite and positive")
            deadline = monotonic() + timeout_seconds
        topology = self._current_topology(deadline)
        groups: dict[Shard, list[tuple[int, pb.Command]]] = {}
        for position, command in enumerate(commands):
            shard = self._shard_for_command(topology, command)
            groups.setdefault(shard, []).append((position, command))
        raft_reads = {
            group[0][0] for shard, group in groups.items() if shard.uses_raft_route
        } if read_only and not allow_partial_reads else set()
        if raft_reads and deadline is None:
            deadline = monotonic() + self._timeout
        # A write batch validates all routes before it can dispatch any command.
        channels = {}
        missing = []
        waiting_for_election = []
        lookup_cooldown = self._lookup_failure_cooldown if allow_partial_reads else 0.0
        cooling_routes = None
        if lookup_cooldown and self._lookup_cooldowns:
            with self._route_state_lock:
                now = monotonic()
                self._lookup_cooldowns = {
                    route: until for route, until in self._lookup_cooldowns.items() if until > now
                }
                cooling_routes = set(self._lookup_cooldowns)
        cooled = False
        for shard, group in groups.items():
            if cooling_routes and (shard.shard_id, shard.load_version, shard.primary_grpc) in cooling_routes:
                status = pb.Status(code="read_peer_cooldown", message="lookup peer is cooling down")
                missing.extend((position, pb.CommandResponse(status=status)) for position, _ in group)
                cooled = True
                continue
            try:
                channels[shard] = self._channel_for(shard, deadline)
            except RaftPrimaryUnavailable as error:
                if group[0][0] in raft_reads:
                    waiting_for_election.append((group, error))
                    continue
                if not allow_partial_reads:
                    raise
                status = pb.Status(code=error.code, message=str(error))
                missing.extend((position, pb.CommandResponse(status=status)) for position, _ in group)
        if cooled:
            # The next lookup may already have a different primary or load version.
            self._invalidate_route(topology)
        if missing or waiting_for_election:
            groups = {shard: groups[shard] for shard in channels}
            yield from missing
        parallel = len(groups) > 1 and self._parallel_reads and read_only
        try:
            response_options = {"borrowed_load": True} if borrowed_load else {}
            if acknowledge_only:
                response_options["acknowledge_only"] = True
            responses = self._batch_responses(
                groups, channels, parallel, timeout_seconds, allow_partial_reads or recoverable_inserts or bool(raft_reads),
                deadline, recoverable_inserts=recoverable_inserts, retry_raft_reads=bool(raft_reads),
                **response_options,
            )
            with closing(responses) as batches:
                for group, response in chain(batches, waiting_for_election):
                    if group[0][0] in raft_reads:
                        response = self._retry_raft_read_batch(topology, group, response, deadline, borrowed_load)
                    if isinstance(response, grpc.RpcError):
                        if not allow_partial_reads and not recoverable_inserts:
                            raise response
                        if response.code() not in _TRANSIENT_RPC_ERRORS and not (
                            recoverable_inserts and write_outcome_is_unknown(response)
                        ):
                            raise response
                        if lookup_cooldown and response.code() == grpc.StatusCode.UNAVAILABLE:
                            failed = self._shard_for_command(topology, group[0][1])
                            route = (failed.shard_id, failed.load_version, failed.primary_grpc)
                            with self._route_state_lock:
                                self._lookup_cooldowns[route] = monotonic() + lookup_cooldown
                        if recoverable_inserts or response.code() == grpc.StatusCode.UNAVAILABLE:
                            self._invalidate_route(topology)
                        code = "read_unavailable"
                        if recoverable_inserts:
                            shard = self._shard_for_command(topology, group[0][1])
                            code = (
                                "write_outcome_unknown" if shard.uses_raft_route
                                else "write_durability_unconfirmed"
                            )
                        status = pb.Status(code=code, message=response.details() or "")
                    elif acknowledge_only and getattr(response, "acknowledged_count", 0):
                        if (not response.status.ok or response.responses
                                or response.acknowledged_count != len(group)):
                            raise MetadataError("invalid_batch", "invalid write acknowledgement")
                        continue
                    elif len(response.responses) != len(group):
                        status = (response.status if not response.status.ok else pb.Status(
                            code="invalid_batch", message="datanode returned the wrong response count",
                        ))
                        if status.code in _ROUTE_ERROR_CODES:
                            self._invalidate_route(topology)
                        if not ((allow_partial_reads and status.code in _READ_ROUTE_ERRORS)
                                or (recoverable_inserts and status.code in _INSERT_ROUTE_ERRORS)):
                            raise MetadataError(status.code, status.message)
                    else:
                        status = None
                        if response.status.code in _ROUTE_ERROR_CODES:
                            self._invalidate_route(topology)
                    results = (
                        response.responses if status is None
                        else (pb.CommandResponse(status=status) for _ in group)
                    )
                    for (position, _), result in zip(group, results):
                        if result.status.code in _ROUTE_ERROR_CODES:
                            self._invalidate_route(topology)
                        if not acknowledge_only or not result.status.ok:
                            yield position, result
        except grpc.RpcError as error:
            if error.code() == grpc.StatusCode.UNAVAILABLE:
                self._invalidate_route(topology)
            raise

    @staticmethod
    def _batch_responses(groups, channels, parallel, timeout_seconds, preserve_rpc_error, deadline,
                         *, borrowed_load=False, recoverable_inserts=False, retry_raft_reads=False,
                         acknowledge_only=False):
        options = {} if timeout_seconds is None else {"timeout_seconds": timeout_seconds}
        if borrowed_load:
            options["borrowed_load"] = True
        if not parallel:
            if acknowledge_only:
                options["acknowledge_only"] = True
            for shard, group in groups.items():
                if deadline is not None:
                    try:
                        options["timeout_seconds"] = _remaining_batch_timeout(deadline)
                    except MetadataError:
                        if not preserve_rpc_error or retry_raft_reads:
                            raise
                        if recoverable_inserts:
                            status = pb.Status(
                                code="deadline_exceeded",
                                message="cache insert deadline expired before dispatch",
                            )
                            yield group, pb.BatchExecuteResponse(
                                responses=(pb.CommandResponse(status=status) for _ in group),
                            )
                        else:
                            yield group, _undispatched_reads(group)
                        continue
                try:
                    channel = channels[shard]
                    checked_cache = recoverable_inserts and getattr(channel, "_negotiated_cache", None) is not None
                    response = channel.batch_execute(
                        shard.shard_id, (command for _, command in group),
                        load_version=shard.load_version if checked_cache else (shard.load_version or None),
                        **options,
                    )
                except grpc.RpcError as error:
                    if not preserve_rpc_error:
                        raise
                    response = error
                yield group, response
            return

        pending = iter(groups.items())
        while window := list(islice(pending, _MAX_INFLIGHT_READ_SHARDS)):
            with ExitStack() as inflight:
                futures = []
                pending_deadline = []
                for shard, group in window:
                    if deadline is not None:
                        try:
                            options["timeout_seconds"] = _remaining_batch_timeout(deadline)
                        except MetadataError:
                            if not preserve_rpc_error or retry_raft_reads:
                                raise
                            pending_deadline.append(group)
                            continue
                    future = channels[shard]._start_batch(
                        shard.shard_id, (command for _, command in group),
                        load_version=shard.load_version or None,
                        **options,
                    )
                    inflight.callback(future.cancel)
                    futures.append((group, future))
                for group, future in futures:
                    try:
                        response = future.result()
                    except grpc.RpcError as error:
                        if not preserve_rpc_error:
                            raise
                        response = error
                    yield group, response
                for group in pending_deadline:
                    yield group, _undispatched_reads(group)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            channels, self._channels = self._channels, {}
        for channel in channels.values():
            channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
