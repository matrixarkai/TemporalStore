# SPDX-License-Identifier: Apache-2.0
"""Concurrent string writes for one shard on an asyncio channel."""

import asyncio

from temporalstore.v1 import temporalstore_pb2 as pb
from temporalstore.v1.temporalstore_pb2_grpc import TemporalStoreServiceStub


class AsyncStringWriter:
    """Group concurrent sets in one event loop turn. The caller owns the channel."""

    def __init__(self, channel, shard_id, *, timeout_seconds=10):
        self._rpc = TemporalStoreServiceStub(channel).BatchExecute
        self._shard = shard_id
        self._timeout = timeout_seconds
        self._pending = []
        self._size = 0
        self._tasks = set()

    async def set(self, key, value):
        """Return the command response. Cancellation cannot retract a submitted write."""
        loop = asyncio.get_running_loop()
        command = pb.Command(string_set=pb.StringSet(key=key, value=value))
        size = command.ByteSize() + 6
        if self._pending and (len(self._pending) >= 4 or self._size + size > 1024 * 1024):
            self._dispatch()
        if not self._pending:
            loop.call_soon(self._dispatch)
        result = loop.create_future()
        self._pending.append((command, result))
        self._size += size
        return await result

    def _dispatch(self):
        if not self._pending:
            return
        group, self._pending = self._pending, []
        self._size = 0
        task = asyncio.create_task(self._send(group))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _send(self, group):
        try:
            request = pb.BatchExecuteRequest(shard_id=self._shard, commands=[c for c, _ in group])
            reply = await self._rpc(request, timeout=self._timeout)
            if not reply.status.ok or len(reply.responses) != len(group):
                raise RuntimeError(reply.status.message or "incomplete batch response")
            for (_, future), response in zip(group, reply.responses):
                if not future.done():
                    future.set_result(response)
        except asyncio.CancelledError:
            for _, future in group:
                future.cancel()
            raise
        except Exception as error:
            for _, future in group:
                if not future.done():
                    future.set_exception(error)
