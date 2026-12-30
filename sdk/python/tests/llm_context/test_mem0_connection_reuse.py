#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""How the client's HTTP connection is reused, and what happens when it is not usable."""

from __future__ import annotations

import json
import socket
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from temporalstore.llm_context import mem0


class _Handler(BaseHTTPRequestHandler):
    """Answers over keep-alive and counts how many connections were opened."""

    protocol_version = "HTTP/1.1"
    connections = 0
    status_for_next = 200

    def log_message(self, _format: str, *_args: object) -> None:
        pass

    def setup(self) -> None:
        type(self).connections += 1
        super().setup()

    def do_GET(self) -> None:
        payload = json.dumps({"ok": True, "path": self.path}).encode("utf-8")
        self.send_response(type(self).status_for_next)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class ConnectionReuseTest(unittest.TestCase):
    def setUp(self) -> None:
        mem0.close_connections()
        _Handler.connections = 0
        _Handler.status_for_next = 200
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self) -> None:
        mem0.close_connections()
        self.server.shutdown()
        self.server.server_close()

    def test_a_run_of_calls_opens_one_connection(self):
        """Ten calls used to be ten TCP handshakes, which dominates a small request."""
        for index in range(10):
            self.assertEqual(
                mem0._get_json(self.base, None, f"/v1/thing/{index}", 2.0)["path"],
                f"/v1/thing/{index}",
            )
        self.assertEqual(_Handler.connections, 1,
                         "ten calls should share one connection")

    def test_a_404_still_returns_its_body(self):
        """A 404 was never an error here: its body is the answer."""
        _Handler.status_for_next = 404
        self.assertEqual(mem0._get_json(self.base, None, "/v1/missing", 2.0)["ok"], True)

    def test_a_server_error_still_raises(self):
        _Handler.status_for_next = 500
        with self.assertRaises(RuntimeError) as caught:
            mem0._get_json(self.base, None, "/v1/boom", 2.0)
        self.assertIn("HTTP 500", str(caught.exception))

    def test_a_redirect_is_reported_rather_than_followed(self):
        """Stated change: urlopen followed these, and the Rust client refuses them outright."""
        _Handler.status_for_next = 302
        with self.assertRaises(RuntimeError) as caught:
            mem0._get_json(self.base, None, "/v1/moved", 2.0)
        self.assertIn("HTTP 302", str(caught.exception))


class StaleConnectionTest(unittest.TestCase):
    """A pooled connection the server has since closed must not lose the next request."""

    def setUp(self) -> None:
        mem0.close_connections()
        self.accepted = 0
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(8)
        self.base = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        mem0.close_connections()
        try:
            self.listener.close()
        except OSError:
            pass

    def _serve(self) -> None:
        payload = b'{"ok":true}'
        head = (b"HTTP/1.1 200 OK" + b"\r\n"
                + b"Content-Length: " + str(len(payload)).encode() + b"\r\n"
                + b"Connection: keep-alive" + b"\r\n" + b"\r\n")
        while True:
            try:
                conn, _ = self.listener.accept()
            except OSError:
                return
            self.accepted += 1
            try:
                conn.recv(65536)
                conn.sendall(head + payload)
            except OSError:
                pass
            # Says keep-alive, then drops it anyway -- what an idle timeout looks like.
            try:
                conn.close()
            except OSError:
                pass

    def test_a_connection_the_server_dropped_is_retried_once(self):
        first = mem0._get_json(self.base, None, "/v1/one", 2.0)
        self.assertEqual(first["ok"], True)
        # The pooled connection is dead now. The next call must notice and send again.
        second = mem0._get_json(self.base, None, "/v1/two", 2.0)
        self.assertEqual(second["ok"], True, "the retry should have delivered the request")
        self.assertGreaterEqual(self.accepted, 2, "a fresh connection should have been opened")


if __name__ == "__main__":
    unittest.main()
