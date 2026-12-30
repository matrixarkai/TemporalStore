# SPDX-License-Identifier: Apache-2.0
"""Client for the long-lived Rust runtime process that owns one TemporalStore shard."""
import json
import os
import subprocess
import threading
import time
from pathlib import Path


class EngineError(RuntimeError):
    def __init__(self, message, code="internal"):
        super().__init__(message)
        self.code = code


def binary_path():
    override = os.environ.get("TEMPORAL_SERVICE_BIN")
    if override:
        return override
    target = os.environ.get("CARGO_TARGET_DIR", Path(__file__).resolve().parents[2] / "target")
    # A release build is several times faster; use it when it has been built.
    release = Path(target) / "release" / "temporal-service-local"
    return release if release.is_file() else Path(target) / "debug" / "temporal-service-local"


class Engine:
    """One child process, one writer. Restarts the child after it exits unexpectedly.

    With a data directory the shard survives restarts. Without one it is temporary.
    """

    def __init__(self, data_dir=None):
        self._data_dir = None if data_dir is None else str(Path(data_dir).resolve())
        self._lock = threading.Lock()
        self._child = None
        self._closed = False
        self.calls = self.failures = self.restarts = 0
        self.seconds = 0.0
        with self._lock:
            self._start()

    def _start(self):
        self._child = subprocess.Popen(
            [str(binary_path())], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            text=True, encoding="utf-8",
        )
        reply = self._exchange({"data_dir": self._data_dir})
        if not reply.get("ready"):
            self._stop()
            raise EngineError(reply.get("error", "unexpected runtime handshake"))

    def _exchange(self, message):
        try:
            self._child.stdin.write(json.dumps(message, allow_nan=False) + "\n")
            self._child.stdin.flush()
            line = self._child.stdout.readline()
        except (BrokenPipeError, OSError) as error:
            self._stop()
            raise EngineError("runtime exited; the request outcome is unknown, retry with the same request_id") from error
        if not line:
            self._stop()
            raise EngineError("runtime exited; the request outcome is unknown, retry with the same request_id")
        return json.loads(line)

    def _stop(self):
        child, self._child = self._child, None
        if child is None:
            return
        try:
            child.stdin.close()
        except OSError:
            pass
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        child.stdout.close()

    def call(self, command, **fields):
        with self._lock:
            if self._closed:
                raise EngineError("engine is closed")
            if self._child is None:
                self.restarts += 1
                self._start()
            began = time.perf_counter()
            try:
                reply = self._exchange(dict(fields, cmd=command))
            except EngineError:
                self.failures += 1
                raise
            finally:
                self.calls += 1
                self.seconds += time.perf_counter() - began
        if "error" in reply:
            raise EngineError(reply["error"], reply.get("code", "internal"))
        return reply

    @property
    def alive(self):
        child = self._child
        return child is not None and child.poll() is None

    @property
    def pid(self):
        return None if self._child is None else self._child.pid

    def close(self):
        with self._lock:
            self._closed = True
            self._stop()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
