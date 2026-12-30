# SPDX-License-Identifier: Apache-2.0
"""Run the HTTP tests against the Rust server: set TSSTUDIO_SERVER to its binary.

`RustPlatform` stands in for the few things tests ask of the Python `Platform` object,
using the server's own HTTP API.
"""
import json
import sqlite3
import subprocess
import urllib.parse
import urllib.request
from pathlib import Path


class _Engine:
    def __init__(self, platform):
        self.platform = platform

    def call(self, command, **fields):
        assert command == "get", command
        return self.platform.admin("record?" + urllib.parse.urlencode(fields))


class _Metadata:
    """Tests age rows directly, to avoid waiting for expiry."""

    def __init__(self, path):
        self.path = path

    def _run(self, sql):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        try:
            db.execute(sql)
        finally:
            db.close()


class RustPlatform:
    def __init__(self, binary, home):
        self.process = subprocess.Popen([binary, "serve", "--home", str(home), "--port", "0"],
                                        stdout=subprocess.PIPE, text=True)
        line = self.process.stdout.readline()
        if not line.startswith("Studio: "):
            self.close()
            raise RuntimeError("the Rust server did not start")
        url, self.admin_token = line.split()[1].split("/#token=")
        self.url = url
        self.port = int(url.rsplit(":", 1)[1])
        self.engine = _Engine(self)
        self.metadata = _Metadata(Path(home) / "metadata.sqlite")
        self._wake = self._delivery = self
        self._paused = False

    def admin(self, action, body=None):
        request = urllib.request.Request(
            f"{self.url}/admin/{action}", None if body is None else json.dumps(body).encode(),
            {"Authorization": "Bearer " + self.admin_token, "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)

    def deliver_pending(self):
        return self.admin("delivery", {"run": True})["handled"]

    # Tests stop the background pass by setting `_stopping`, waking it and joining it.
    @property
    def _stopping(self):
        return self._paused

    @_stopping.setter
    def _stopping(self, value):
        self._paused = value
        self.admin("delivery", {"paused": value})

    def set(self):
        pass

    def join(self):
        pass

    def close(self):
        self.process.kill()
        self.process.wait()
        self.process.stdout.close()
