# SPDX-License-Identifier: Apache-2.0
"""Python operation builder and Rust client for trusted Studio-style Python services."""

import json
import os
from pathlib import Path
import subprocess
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Lock


class Service:
    def __init__(self, name):
        self.name = name
        self.routes = {}

    def post(self, path):
        def register(handler):
            if path in self.routes:
                raise ValueError("duplicate route")
            self.routes[path] = handler
            return handler
        return register


@dataclass(frozen=True)
class Receipt:
    status: int
    value: int
    event: str | None = None



class _Plan:
    def __init__(self):
        self.ops = []
        self.event = None

    def reserve(self, amount):
        self.ops.append({"reserve": amount})

    def increment(self, amount):
        self.ops.append({"increment": amount})

    def put(self, value):
        self.ops.append({"put": value})

    def emit(self, event):
        self.event = event

    def receipt(self):
        return self


class _Context:
    def __init__(self, key, request_id):
        self.key = key
        self.request_id = request_id
        self.authorized = False
        self.tx = None

    def authorize_tenant(self):
        self.authorized = True

    @contextmanager
    def atomic(self, *, key, dedup):
        if not self.authorized:
            raise PermissionError("call authorize_tenant first")
        if self.tx is not None or (key, dedup) != (self.key, self.request_id):
            raise ValueError("expected one mutation on the requested key")
        self.tx = _Plan()
        yield self.tx


class Runtime:
    """One Rust child owns one service and temporary TemporalStore shard."""

    def __init__(self, service, tenants, *, initial=0):
        self.service = service
        self.tenants = frozenset(tenants)
        self.outbox = []
        self._lock = Lock()
        target = Path(__file__).resolve().parents[1] / "target" / "debug"
        binary = os.environ.get("TEMPORAL_SERVICE_BIN", target / "temporal-service-local")
        self._child = subprocess.Popen(
            [binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            text=True, encoding="utf-8",
        )
        try:
            reply = self._send(dict(service=service.name, tenants=list(self.tenants), initial=initial))
            if not reply.get("ready"):
                raise RuntimeError("unexpected runtime handshake")
        except BaseException:
            self.close()
            raise

    def _send(self, message):
        self._child.stdin.write(json.dumps(message, allow_nan=False) + "\n")
        self._child.stdin.flush()
        line = self._child.stdout.readline()
        if not line:
            raise RuntimeError("Rust runtime exited without a response")
        reply = json.loads(line)
        if "error" in reply:
            raise RuntimeError(reply["error"])
        return reply

    def close(self):
        with self._lock:
            self._child.stdin.close()
            self._child.wait()
            self._child.stdout.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def call(self, path, tenant, key, request_id):
        if tenant not in self.tenants:
            raise PermissionError("unknown tenant")
        if not all(isinstance(x, str) and x.strip() for x in (key, request_id)):
            raise ValueError("key and request_id must be nonempty strings")
        ctx = _Context(key, request_id)
        plan = self.service.routes[path](ctx, key, request_id)
        if ctx.tx is None or plan is not ctx.tx:
            raise ValueError("handler must return its transaction receipt")
        with self._lock:
            reply = self._send(dict(
                path=path, tenant=tenant, key=key, request_id=request_id,
                ops=plan.ops, event=plan.event,
            ))
            result = Receipt(**reply["receipt"])
            if not reply["duplicate"] and result.event:
                self.outbox.append((tenant, key, request_id, result.event))
            return result

    def cells(self, tenant, *, user, channel, kind):
        if tenant not in self.tenants:
            raise PermissionError("unknown tenant")
        return CellWindow(self, dict(tenant=tenant, user=user, channel=channel, kind=kind))


class CellWindow:
    """Click ranking profile. Each append adds a delta, even on retry."""

    def __init__(self, runtime, entity):
        self._runtime = runtime
        self._entity = entity

    def _request(self, action):
        with self._runtime._lock:
            return self._runtime._send(dict(self._entity, action=action))

    def add(self, timestamp_ms, *, item, impressions, clicks):
        return self._request({"append": dict(
            timestamp_ms=timestamp_ms, item=item, impressions=impressions, clicks=clicks,
        )})

    def rank(self, *, seconds=60, top_k=3, score="wilson"):
        return self._request({"rank": dict(seconds=seconds, top_k=top_k, score=score)})
