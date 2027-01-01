# SPDX-License-Identifier: Apache-2.0
import asyncio
import unittest
from unittest.mock import patch

from temporalstore_sdk import AsyncStringWriter, commands as pb


class WriterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        stub = patch("temporalstore_sdk.async_writer.TemporalStoreServiceStub")
        self.addCleanup(stub.stop)
        stub.start().return_value.BatchExecute = self.send
        self.writer = AsyncStringWriter(None, 7, timeout_seconds=3)
        self.groups = []

    async def send(self, request, timeout):
        self.assertEqual((request.shard_id, timeout), (7, 3))
        keys = [command.string_set.key for command in request.commands]
        self.groups.append(keys)
        if keys[0] == "offline":
            raise ConnectionError()
        if keys[0] == "short":
            return pb.BatchExecuteResponse(status=pb.Status(ok=True))
        return pb.BatchExecuteResponse(
            status=pb.Status(ok=True),
            responses=[pb.CommandResponse(status=pb.Status(ok=k != "bad", message=k)) for k in keys],
        )

    async def test_order_bounds_and_item_errors(self):
        keys = ["a", "bad", "a", "c", "d"]
        replies = await asyncio.gather(*(self.writer.set(k, b"v") for k in keys))
        self.assertEqual(self.groups, [keys[:4], keys[4:]])
        self.assertEqual([r.status.message for r in replies], keys)
        self.assertFalse(replies[1].status.ok)

    async def test_large_values_split(self):
        await asyncio.gather(*(self.writer.set(k, b"x" * 600000) for k in "ab"))
        self.assertEqual(self.groups, [["a"], ["b"]])

    async def test_errors_reach_all_waiters(self):
        for key, error in [("offline", ConnectionError), ("short", RuntimeError)]:
            results = await asyncio.gather(
                self.writer.set(key, b"x"), self.writer.set("a", b"y"), return_exceptions=True,
            )
            for result in results:
                self.assertIsInstance(result, error)

    async def test_cancelled_waiter_does_not_cancel_peer(self):
        first = asyncio.create_task(self.writer.set("a", b"x"))
        second = asyncio.create_task(self.writer.set("b", b"y"))
        await asyncio.sleep(0)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.assertEqual((await second).status.message, "b")
