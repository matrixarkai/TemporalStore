# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Focused HTTP, cancellation, and loop-lifetime checks for async reads."""

import asyncio
import errno
import gc
import queue
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
import sys
import threading
from types import SimpleNamespace
import unittest
from unittest import mock
import weakref

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import wire_fixtures
from feast_temporalstore_command import _wire
from feast_temporalstore_command.async_transport import AsyncReadClosedError, AsyncReadLimitError, AsyncReadTransport
from feast_temporalstore_command.client import TemporalStoreClient, TemporalStoreCommandError

try:
    import aiohttp
    AVAILABLE = True
except ModuleNotFoundError:
    AVAILABLE = False


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        document = wire_fixtures.decode_get_request(body)
        with self.server.lock:
            self.server.requests.append((self.path, document, self.client_address))
            action = self.server.actions.pop(0) if self.server.actions else "ok"
        if action == "delay":
            self.server.arrived.set()
            self.server.release.wait(timeout=5)
        if action == "disconnect":
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        status = int(action) if action in {"404", "500"} else 200
        if action == "long_error":
            status = 500
        rows = [[None if field == "missing" else key.encode() + b"/" + field.encode()
                 for field in document["fields"]] for key in document["keys"]]
        payload = wire_fixtures.get_response(rows)
        if action == "invalid":
            payload = b"\x0a\x7f"
        if action == "long_error":
            payload = ("🌾" * 512).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", wire_fixtures.CONTENT_TYPE)
        self.send_header("Content-Length", str(len(payload) + (65536 if action == "long_error" else 0)))
        self.end_headers()
        try:
            if action == "partial":
                self.wfile.write(payload[:3])
                self.wfile.flush()
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
            elif action == "pause_body":
                self.wfile.write(payload[:4096])
                self.wfile.flush()
                self.server.arrived.set()
                self.server.release.wait(timeout=5)
                self.wfile.write(payload[4096:])
            elif action == "long_error":
                self.wfile.write(payload)
                self.wfile.flush()
                self.server.release.wait(timeout=5)
                self.close_connection = True
            else:
                self.wfile.write(payload)
        except OSError:
            pass


@unittest.skipUnless(AVAILABLE, "aiohttp is required for native async HTTP checks")
class AsyncReadTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.daemon_threads = True
        self.server.actions, self.server.requests = [], []
        self.server.lock = threading.Lock()
        self.server.arrived, self.server.release = threading.Event(), threading.Event()
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
        self.thread.start()
        self.client = TemporalStoreClient(port=self.server.server_port)
        self.transports = []

    async def asyncTearDown(self):
        self.server.release.set()
        await self.client.aclose()
        for transport in self.transports:
            await transport.aclose()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        self.assertFalse(self.thread.is_alive())

    def transport(self, **kwargs):
        transport = AsyncReadTransport("127.0.0.1", self.server.server_port, 2, **kwargs)
        self.transports.append(transport)
        return transport

    async def test_empty_read_opens_no_pool(self):
        with mock.patch.object(self.client, "_get_async_read_transport", side_effect=AssertionError):
            self.assertEqual(await self.client.batch_hash_multi_get_async([], []), [])

    async def test_binary_rows_keep_order_missing_fields_and_repeated_keys(self):
        rows = await self.client.batch_hash_multi_get_async(["a", "b", "a"], ["f", "missing", "f"])
        self.assertEqual(rows, [[b"a/f", None, b"a/f"], [b"b/f", None, b"b/f"], [b"a/f", None, b"a/f"]])
        self.assertIsNotNone(self.client._async_read_transport)

    async def test_known_length_buffer_retries_truncated_body(self):
        self.server.actions[:] = ["partial", "ok"]
        transport = self.transport()
        field = "x" * (1024 * 1024)
        request = _wire.encode_get_request(1, ["a"], [field])
        raw = await transport.read("/batch_hash_multi_get_protobuf", request, use_body_buffer=True)
        self.assertEqual(len(self.server.requests), 2)
        self.assertEqual((transport._requests, transport._bytes), (0, 0))
        self.assertIs(type(raw), bytearray)
        copied = _wire.decode_canonical_get_rows(raw, 1)
        borrowed = _wire.decode_canonical_get_rows(raw, 1, borrow_large=True)
        expected = [[b"a/" + field.encode()]]
        self.assertEqual(copied, expected)
        self.assertEqual(borrowed, expected)
        self.assertIs(type(copied[0][0]), bytes)
        self.assertTrue(borrowed[0][0].readonly)

    async def test_cancel_known_length_body_releases_admission(self):
        self.server.actions[:] = ["pause_body", "ok"]
        transport = self.transport(max_requests=1)
        route = "/batch_hash_multi_get_protobuf"
        field = "x" * (1024 * 1024)
        request = _wire.encode_get_request(1, ["a"], [field])
        reading = asyncio.Event()
        read_body = AsyncReadTransport._read_known_length

        async def observe(response, length):
            reading.set()
            return await read_body(response, length)

        try:
            with mock.patch.object(AsyncReadTransport, "_read_known_length", staticmethod(observe)):
                pending = asyncio.create_task(transport.read(route, request, use_body_buffer=True))
                try:
                    await asyncio.wait_for(reading.wait(), 2)
                    self.assertTrue(await asyncio.to_thread(self.server.arrived.wait, 2))
                    self.assertFalse(pending.done())
                finally:
                    pending.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await pending
            self.assertEqual((transport._requests, transport._bytes), (0, 0))
        finally:
            self.server.release.set()
        raw = await transport.read(route, request, use_body_buffer=True)
        self.assertEqual(_wire.decode_canonical_get_rows(raw, 1), [[b"a/" + field.encode()]])
        self.assertEqual(len(self.server.requests), 2)

    async def test_bounded_chunks_reuse_the_loop_connection(self):
        self.client.max_batch_commands = 1
        self.client.max_async_read_batches = 1
        self.assertEqual(await self.client.batch_hash_multi_get_async(["a", "b", "c"], ["f"]),
                         [[b"a/f"], [b"b/f"], [b"c/f"]])
        await self.client.batch_hash_multi_get_async(["d"], ["f"])
        self.assertEqual(len(self.server.requests), 4)
        self.assertEqual(len({request[2] for request in self.server.requests}), 1)
        transport = self.client._async_read_transport
        self.assertEqual(len(transport._sessions), 1)
        self.assertEqual((transport._requests, transport._bytes), (0, 0))

    async def test_socket_timeout_keeps_progressing_large_reads_eligible(self):
        await self.client.batch_hash_multi_get_async(["a"], ["f"])
        entry = next(iter(self.client._async_read_transport._sessions.values()))
        self.assertIsNone(entry.session.timeout.total)
        self.assertEqual(entry.session.timeout.connect, self.client.timeout_seconds)
        self.assertEqual(entry.session.timeout.sock_connect, self.client.timeout_seconds)
        self.assertEqual(entry.session.timeout.sock_read, self.client.timeout_seconds)

    async def test_warm_chunks_use_multiple_connections_and_release_admission(self):
        self.client.max_batch_commands = 1
        self.client.max_async_read_batches = 3
        self.client._shared_field_read_supported = True
        self.server.actions = ["delay", "delay", "delay"]
        pending = asyncio.create_task(self.client.batch_hash_multi_get_async(["a", "b", "c", "d"], ["f"]))

        async def window_arrived():
            while len(self.server.requests) < 3:
                await asyncio.sleep(.001)

        try:
            await asyncio.wait_for(window_arrived(), 5)
            self.assertEqual(len({request[2] for request in self.server.requests}), 3)
            self.assertEqual(self.client._async_read_transport._requests, 3)
            self.server.release.set()
            self.assertEqual(await pending, [[key + b"/f"] for key in (b"a", b"b", b"c", b"d")])
            self.assertEqual(len(self.server.requests), 4)
            self.assertEqual((self.client._async_read_transport._requests, self.client._async_read_transport._bytes), (0, 0))
        finally:
            self.server.release.set()
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    async def test_closed_connection_retries_one_read(self):
        self.server.actions = ["disconnect", "ok"]
        self.assertEqual(await self.client.batch_hash_multi_get_async(["a"], ["f"]), [[b"a/f"]])
        self.assertEqual(len(self.server.requests), 2)

    async def test_incomplete_body_retries_one_read(self):
        self.server.actions = ["partial", "ok"]
        self.assertEqual(await self.client.batch_hash_multi_get_async(["a"], ["f"]), [[b"a/f"]])
        self.assertEqual(len(self.server.requests), 2)

    async def test_repeated_disconnect_stops_after_two_attempts(self):
        self.server.actions = ["disconnect", "disconnect"]
        with self.assertRaises(aiohttp.ClientConnectionError):
            await self.client.batch_hash_multi_get_async(["a"], ["f"])
        self.assertEqual(len(self.server.requests), 2)

    async def test_http_error_does_not_retry(self):
        self.server.actions = ["500"]
        with self.assertRaises(TemporalStoreCommandError) as caught:
            await self.client.batch_hash_multi_get_async(["a"], ["f"])
        self.assertEqual(caught.exception.code, "http_500")
        self.assertEqual(len(self.server.requests), 1)

    async def test_the_read_route_is_the_protobuf_route(self):
        await self.client.batch_hash_multi_get_async(["a"], ["f"])
        self.assertEqual([row[0] for row in self.server.requests], [wire_fixtures.GET_ROUTE])

    async def test_sync_and_async_errors_do_not_wait_for_the_tail(self):
        self.server.actions = ["long_error", "long_error", "ok"]
        try:
            for method in (
                lambda: self.client.batch_hash_multi_get_async(["a"], ["f"]),
                lambda: asyncio.to_thread(self.client.batch_hash_multi_get, ["a"], ["f"]),
            ):
                with self.assertRaises(TemporalStoreCommandError) as caught:
                    await asyncio.wait_for(method(), timeout=2)
                self.assertEqual(caught.exception.code, "http_500")
                self.assertEqual(str(caught.exception), "http_500: " + "🌾" * 512)
            self.assertEqual(await self.client.batch_hash_multi_get_async(["a"], ["f"]), [[b"a/f"]])
        finally:
            self.server.release.set()

    async def test_a_missing_shared_route_falls_back_to_the_blocking_client_once(self):
        self.server.actions = ["404"]
        with mock.patch.object(self.client, "batch_hash_multi_get", return_value=[[b"legacy"]]) as fallback:
            for _ in range(2):
                self.assertEqual(await self.client.batch_hash_multi_get_async(["a"], ["f"]), [[b"legacy"]])
        self.assertEqual(fallback.call_count, 2)
        self.assertFalse(self.client._shared_field_read_supported)
        self.assertEqual(len(self.server.requests), 1)

    async def test_a_partial_prefix_never_falls_back_or_duplicates_rows(self):
        self.server.actions = ["ok", "404"]
        self.client.max_batch_commands = 1
        with mock.patch.object(self.client, "batch_hash_multi_get", side_effect=AssertionError):
            with self.assertRaises(TemporalStoreCommandError) as caught:
                await self.client.batch_hash_multi_get_async(["a", "b"], ["f"])
        self.assertEqual(caught.exception.code, "http_404")
        self.assertEqual(len(self.server.requests), 2)

    async def test_invalid_binary_does_not_retry(self):
        self.server.actions = ["invalid"]
        with self.assertRaises(TemporalStoreCommandError) as caught:
            await self.client.batch_hash_multi_get_async(["a"], ["f"])
        self.assertEqual(caught.exception.code, "invalid_binary_response")
        self.assertEqual(len(self.server.requests), 1)

    async def test_request_budget_and_cancellation_release_admission(self):
        transport = self.transport(max_requests=1)
        self.server.actions = ["delay", "ok"]
        body = _wire.encode_get_request(1, ["a"], ["f"])
        pending = asyncio.create_task(transport.read("/batch_hash_multi_get_protobuf", body))
        self.assertTrue(await asyncio.to_thread(self.server.arrived.wait, 2))
        with self.assertRaises(AsyncReadLimitError):
            await transport.read("/batch_hash_multi_get_protobuf", body)
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertEqual((transport._requests, transport._bytes), (0, 0))
        self.server.release.set()
        await transport.read("/batch_hash_multi_get_protobuf", body)
        self.assertEqual(len(self.server.requests), 2)

    async def test_body_budget_rejects_before_opening_a_session(self):
        transport = self.transport(max_pending_bytes=2)
        with self.assertRaises(AsyncReadLimitError):
            await transport.read("/batch_hash_multi_get_protobuf", b"abc")
        self.assertEqual(len(transport._sessions), 0)
        self.assertEqual((transport._requests, transport._bytes), (0, 0))

    async def test_close_fences_retry_and_awaits_pool_cleanup(self):
        self.server.actions = ["delay"]
        pending = asyncio.create_task(self.client.batch_hash_multi_get_async(["a"], ["f"]))
        self.assertTrue(await asyncio.to_thread(self.server.arrived.wait, 2))
        transport = self.client._async_read_transport
        entry = next(iter(transport._sessions.values()))
        await asyncio.wait_for(self.client.aclose(), 2)
        with self.assertRaises(Exception):
            await pending
        self.assertTrue(entry.session.closed)
        self.assertFalse(transport._sessions)
        self.assertFalse(transport._closing)
        self.assertEqual(len(self.server.requests), 1)

    async def test_asyncio_run_closes_pools_even_without_explicit_close(self):
        def run_loops():
            for _ in range(3):
                self.assertEqual(asyncio.run(self.client.batch_hash_multi_get_async(["a"], ["f"])), [[b"a/f"]])
                self.assertFalse(self.client._async_read_transport._sessions)
        await asyncio.to_thread(run_loops)
        self.assertEqual(len(self.server.requests), 3)

    async def test_sync_close_initiates_cleanup_on_the_owning_loop(self):
        await self.client.batch_hash_multi_get_async(["a"], ["f"])
        transport = self.client._async_read_transport
        entry = next(iter(transport._sessions.values()))
        self.assertIsNone(self.client.close())
        await asyncio.wait_for(asyncio.wrap_future(entry.close_future), 2)
        self.assertTrue(entry.session.closed)
        self.assertFalse(transport._closing)

    async def test_closed_transport_cannot_reopen_an_untracked_pool(self):
        transport = self.transport()
        transport.close()
        with self.assertRaises(AsyncReadClosedError):
            await transport.read("/batch_hash_multi_get_protobuf", b"body")
        self.assertFalse(transport._sessions)
        self.assertFalse(self.server.requests)

    async def test_shutdown_between_admission_and_session_creation_is_fenced(self):
        transport = self.transport()
        original = transport._get_session
        admitted, proceed = asyncio.Event(), asyncio.Event()
        async def delayed():
            admitted.set()
            await proceed.wait()
            return await original()
        with mock.patch.object(transport, "_get_session", new=delayed):
            pending = asyncio.create_task(transport.read("/batch_hash_multi_get_protobuf", b"body"))
            await admitted.wait()
            transport.close()
            proceed.set()
            with self.assertRaises(AsyncReadClosedError):
                await pending
        self.assertFalse(transport._sessions)
        self.assertFalse(self.server.requests)
        self.assertEqual((transport._requests, transport._bytes), (0, 0))

    async def test_client_reuse_after_close_creates_a_new_owned_transport(self):
        await self.client.batch_hash_multi_get_async(["a"], ["f"])
        old = self.client._async_read_transport
        await self.client.aclose()
        self.assertEqual(await self.client.batch_hash_multi_get_async(["b"], ["f"]), [[b"b/f"]])
        self.assertIsNot(self.client._async_read_transport, old)
        self.assertTrue(old._closed)
        self.assertFalse(old._sessions)

    async def test_manual_loop_shutdown_closes_a_stopped_loops_pool(self):
        def run_loop():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(self.client.batch_hash_multi_get_async(["a"], ["f"]))
                transport = self.client._async_read_transport
                entry = next(iter(transport._sessions.values()))
                self.client.close()
                loop.run_until_complete(loop.shutdown_asyncgens())
                loop.run_until_complete(loop.shutdown_default_executor())
                self.assertTrue(entry.session.closed)
                self.assertFalse(transport._closing)
            finally:
                loop.close()
        await asyncio.to_thread(run_loop)

    async def test_async_close_awaits_cleanup_on_another_running_loop(self):
        shared = queue.Queue()
        def run_loop():
            async def read():
                answer = await self.client.batch_hash_multi_get_async(["a"], ["f"])
                stop = asyncio.Event()
                transport = self.client._async_read_transport
                entry = next(iter(transport._sessions.values()))
                shared.put((asyncio.get_running_loop(), stop, entry))
                await stop.wait()
                return answer
            return asyncio.run(read())
        worker = asyncio.create_task(asyncio.to_thread(run_loop))
        loop, stop, entry = await asyncio.to_thread(shared.get, True, 5)
        try:
            await asyncio.wait_for(self.client.aclose(), 2)
            self.assertTrue(entry.session.closed)
        finally:
            loop.call_soon_threadsafe(stop.set)
            self.assertEqual(await worker, [[b"a/f"]])

    async def test_connection_pool_bounds_active_socket_requests(self):
        transport = self.transport(max_connections=1)
        body = _wire.encode_get_request(1, ["a"], ["f"])
        self.server.actions = ["delay", "ok"]
        first = asyncio.create_task(transport.read("/batch_hash_multi_get_protobuf", body))
        self.assertTrue(await asyncio.to_thread(self.server.arrived.wait, 2))
        second = asyncio.create_task(transport.read("/batch_hash_multi_get_protobuf", body))
        await asyncio.sleep(0)
        self.assertEqual(len(self.server.requests), 1)
        self.assertFalse(second.done())
        self.server.release.set()
        await asyncio.gather(first, second)
        self.assertEqual(len(self.server.requests), 2)

    async def test_one_client_supports_two_simultaneous_event_loops(self):
        ready, checked = threading.Barrier(2, timeout=5), threading.Barrier(2, timeout=5)
        def run_loop(key):
            async def read():
                answer = await self.client.batch_hash_multi_get_async([key], ["f"])
                ready.wait()
                self.assertEqual(len(self.client._async_read_transport._sessions), 2)
                checked.wait()
                return answer
            return asyncio.run(read())
        answers = await asyncio.gather(asyncio.to_thread(run_loop, "a"), asyncio.to_thread(run_loop, "b"))
        self.assertEqual(answers, [[[b"a/f"]], [[b"b/f"]]])
        self.assertFalse(self.client._async_read_transport._sessions)

    async def test_missing_async_dependency_uses_the_worker_fallback(self):
        self.client._async_read_available = False
        with mock.patch.object(self.client, "batch_hash_multi_get", return_value=[[b"legacy"]]) as fallback:
            self.assertEqual(await self.client.batch_hash_multi_get_async(["a"], ["f"]), [[b"legacy"]])
        fallback.assert_called_once_with(["a"], ["f"])

    async def test_timeouts_and_connection_refusals_are_not_retryable(self):
        self.assertFalse(AsyncReadTransport._disconnected(asyncio.TimeoutError()))
        self.assertFalse(AsyncReadTransport._disconnected(aiohttp.ClientOSError(errno.ECONNREFUSED, "refused")))
        self.assertTrue(AsyncReadTransport._disconnected(aiohttp.ClientOSError(errno.ECONNRESET, "reset")))

    async def test_partial_response_is_released_before_retrying(self):
        transport = self.transport()
        references, calls = [], []
        class Response:
            status = 200
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                pass
            async def read(self):
                if len(calls) == 1:
                    self.partial = bytearray(1024 * 1024)
                    raise aiohttp.ClientPayloadError("partial")
                return b"ok"
        class Session:
            def post(self, *args, **kwargs):
                if calls:
                    gc.collect()
                    self_test.assertIsNone(references[0]())
                calls.append(1)
                response = Response()
                references.append(weakref.ref(response))
                return response
        self_test = self
        with mock.patch.object(transport, "_get_session", new=mock.AsyncMock(return_value=SimpleNamespace(session=Session()))):
            self.assertEqual(await transport.read("/batch_hash_multi_get_protobuf", b"body"), b"ok")
        self.assertEqual(len(calls), 2)

    async def test_write_routes_and_invalid_limits_are_refused(self):
        transport = self.transport()
        with self.assertRaises(ValueError):
            await transport.read("/execute", b"write")
        for name in ("max_connections", "max_requests", "max_pending_bytes"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                AsyncReadTransport("localhost", 1, 1, **{name: 0})


if __name__ == "__main__":
    if not AVAILABLE:
        raise SystemExit("Native async HTTP checks require aiohttp")
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(AsyncReadTransportTests)
    expected = suite.countTestCases()
    assert expected >= 28
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(0 if result.wasSuccessful() and result.testsRun == expected and not result.skipped else 1)
