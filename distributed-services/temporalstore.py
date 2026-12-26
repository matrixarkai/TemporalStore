# SPDX-License-Identifier: Apache-2.0
"""Python DSL for TemporalStore services.

A Service can run in two ways. `Runtime` executes the handler on your machine
against a temporary shard. `Service.definition()` compiles the handlers into the
data-only definition that Studio deploys; deployed services never run your Python.
"""
import inspect
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Lock
from time import time_ns

from tsstudio.definition import Invalid, validate
from tsstudio.engine import Engine


class Service:
    def __init__(self, name, *, initial=0):
        self.name = name
        self.initial = initial
        self.routes = {}

    def post(self, path):
        def register(handler):
            if path in self.routes:
                raise ValueError("duplicate route")
            self.routes[path] = handler
            return handler
        return register

    def definition(self):
        """Compile every handler by running it once with symbolic arguments.

        A handler is `def name(ctx, key, request_id, extra=default, ...)`. Extra
        parameters become request arguments. A handler that branches on a value
        cannot be compiled, because the value is unknown until a request arrives.
        """
        routes = []
        for path, handler in self.routes.items():
            parameters = list(inspect.signature(handler).parameters.values())
            if len(parameters) < 3 or parameters[2].name != "request_id":
                raise Invalid(f"{path}: handler must accept (ctx, <key>, request_id, ...)")
            key_name = parameters[1].name
            args = {}
            symbols = []
            for parameter in parameters[3:]:
                rule = {"min": 1, "max": 1_000_000}
                if parameter.default is not inspect.Parameter.empty:
                    rule["default"] = parameter.default
                args[parameter.name] = rule
                symbols.append(_Argument(parameter.name))
            key, request_id = _Symbol(key_name), _Symbol("request_id")
            context = _Context(key, request_id)
            result = handler(context, key, request_id, *symbols)
            if context.tx is None or result is not context.tx:
                raise Invalid(f"{path}: handler must return its transaction receipt")
            routes.append({"path": path, "key": key_name, "args": args,
                           "ops": context.tx.ops, "emit": context.tx.event})
        return validate({"name": self.name, "kind": "record", "initial": self.initial, "routes": routes})


class _Symbol:
    """A request value that does not exist yet. Using it in a decision is an error."""

    def __init__(self, name):
        self.name = name

    def _refuse(self, *_):
        raise Invalid(f"a deployable handler cannot inspect {self.name}; pass it to an operation instead")

    __bool__ = __str__ = __int__ = __index__ = __iter__ = __len__ = _refuse
    __eq__ = __lt__ = __gt__ = __le__ = __ge__ = __add__ = __sub__ = __mul__ = _refuse
    __hash__ = object.__hash__


class _Argument(_Symbol):
    pass


def _amount(value):
    return {"arg": value.name} if isinstance(value, _Argument) else value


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
        self.ops.append({"op": "reserve", "amount": _amount(amount)})

    def increment(self, amount):
        self.ops.append({"op": "increment", "amount": _amount(amount)})

    def put(self, value):
        self.ops.append({"op": "put", "amount": _amount(value)})

    def limit(self, amount, *, max, window_seconds):
        """Admit `amount` units while the current window stays within `max`."""
        self.ops.append({"op": "limit", "amount": _amount(amount), "max": max,
                         "window_seconds": window_seconds})

    def emit(self, event):
        self.event = event

    def receipt(self):
        return self


class _Context:
    def __init__(self, key, request_id):
        self.key = key
        self.request_id = request_id
        self.authorized = True
        self.tx = None

    def authorize_tenant(self):
        """Kept for readability. The tenant is always enforced outside the handler."""

    @contextmanager
    def atomic(self, *, key, dedup):
        if self.tx is not None or key is not self.key and key != self.key \
                or dedup is not self.request_id and dedup != self.request_id:
            raise ValueError("expected one mutation on the requested key")
        self.tx = _Plan()
        yield self.tx


class Runtime:
    """Run handlers in this process against a temporary TemporalStore shard."""

    def __init__(self, service, tenants, *, initial=None):
        self.service = service
        self.tenants = frozenset(tenants)
        self.initial = service.initial if initial is None else initial
        self.outbox = []
        self._lock = Lock()
        self._engine = Engine()

    def close(self):
        self._engine.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def call(self, path, tenant, key, request_id):
        if tenant not in self.tenants:
            raise PermissionError("unknown tenant")
        if not all(isinstance(x, str) and x.strip() for x in (key, request_id)):
            raise ValueError("key and request_id must be nonempty strings")
        context = _Context(key, request_id)
        plan = self.service.routes[path](context, key, request_id)
        if context.tx is None or plan is not context.tx:
            raise ValueError("handler must return its transaction receipt")
        ops = [dict(op) for op in plan.ops]
        for op in ops:
            if op["op"] == "limit":
                op["window_ms"] = op.pop("window_seconds") * 1000
        with self._lock:
            reply = self._engine.call(
                "apply", service=self.service.name, tenant=tenant, key=key, route=path,
                request_id=request_id, fingerprint="", initial=self.initial, ops=ops,
                event=plan.event, now_ms=time_ns() // 1_000_000, dedup_max=1000,
                dedup_ttl_ms=86_400_000)
            result = Receipt(**reply["receipt"])
            if not reply["duplicate"] and result.event:
                self.outbox.append((tenant, key, request_id, result.event))
            return result

    def cells(self, tenant, *, user, channel, kind):
        if tenant not in self.tenants:
            raise PermissionError("unknown tenant")
        return CellWindow(self, dict(service=self.service.name, tenant=tenant,
                                     user=user, channel=channel, kind=kind))


class CellWindow:
    """Click ranking profile. Each append adds a delta, even on retry."""

    def __init__(self, runtime, entity):
        self._runtime = runtime
        self._entity = entity

    def add(self, timestamp_ms, *, item, impressions, clicks):
        reply = self._runtime._engine.call(
            "append", timestamp_ms=timestamp_ms, item=item, impressions=impressions,
            clicks=clicks, **self._entity)
        return {"created": reply["created"], "merged": reply["merged"]}

    def rank(self, *, seconds=60, top_k=3, score="wilson"):
        return self._runtime._engine.call(
            "rank", seconds=seconds, top_k=top_k, score=score, **self._entity)
