# SPDX-License-Identifier: Apache-2.0
"""Tiny local interpreter for trusted Studio-style Python services."""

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


class _Mutation:
    def __init__(self, value):
        self.value = value
        self.status = 200
        self.event = None

    def reserve(self, amount):
        if type(amount) is not int or amount <= 0:
            raise ValueError("expected a positive integer")
        if self.value < amount:
            self.status = 409
        else:
            self.value -= amount

    def increment(self, amount):
        self.value += amount

    def put(self, value):
        self.value = value

    def emit(self, event):
        self.event = event

    def receipt(self):
        return Receipt(self.status, self.value, self.event if self.status == 200 else None)


class _Context:
    def __init__(self, key, request_id, value):
        self.key = key
        self.request_id = request_id
        self.value = value
        self.authorized = False
        self.tx = None

    def authorize_tenant(self):
        # Runtime already validated the caller-supplied local tenant.
        self.authorized = True

    @contextmanager
    def atomic(self, *, key, dedup):
        if not self.authorized:
            raise PermissionError("call authorize_tenant first")
        if self.tx is not None or (key, dedup) != (self.key, self.request_id):
            raise ValueError("expected one mutation on the requested key")
        self.tx = _Mutation(self.value)
        yield self.tx


class Runtime:
    """One service per process-local store. Serialize calls for the demo."""

    def __init__(self, service, tenants, *, initial=0):
        self.service = service
        self.tenants = frozenset(tenants)
        self.initial = initial
        self._values = {}
        self._receipts = {}
        self._lock = Lock()
        self.outbox = []

    def call(self, path, tenant, key, request_id):
        if tenant not in self.tenants:
            raise PermissionError("unknown tenant")
        if not all(isinstance(x, str) and x.strip() for x in (key, request_id)):
            raise ValueError("key and request_id must be nonempty strings")
        handler = self.service.routes[path]
        record = (tenant, key)
        token = (path, record, request_id)
        with self._lock:
            if token in self._receipts:
                return self._receipts[token]
            value = self._values.get(record, self.initial)
            ctx = _Context(key, request_id, value)
            result = handler(ctx, key, request_id)
            if ctx.tx is None or result != ctx.tx.receipt():
                raise ValueError("handler must return its transaction receipt")
            if result.status == 200:
                self._values[record] = result.value
                if result.event:
                    self.outbox.append((tenant, key, request_id, result.event))
            else:
                result = Receipt(result.status, value)
            self._receipts[token] = result
            return result
