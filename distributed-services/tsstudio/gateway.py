# SPDX-License-Identifier: Apache-2.0
"""Local gateway: tenant API, admin API and the Studio console.

The tenant of a request comes from its API key and from nothing else. This server
binds to loopback and speaks plain HTTP; it is a development server.
"""
import hashlib
import json
import logging
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from . import management
from .cli import TEMPLATES, template
from .definition import Invalid, check_text, plan, validate
from .engine import Engine, EngineError
from .links import RETRY, deliver
from .metadata import Metadata
from .observe import Metrics, new_trace, trace_from
from .openapi import describe
from .review import graph, platform_graph

ROOT = Path(__file__).resolve().parents[1]
STATIC = {
    "/": (ROOT / "studio" / "console.html", "text/html"),
    "/console.js": (ROOT / "studio" / "console.js", "text/javascript"),
    "/console.css": (ROOT / "studio" / "console.css", "text/css"),
    "/preview": (ROOT / "studio" / "index.html", "text/html"),
    "/cells.html": (ROOT / "studio" / "cells.html", "text/html"),
}
MAX_BODY = 65_536
CSP = "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self'; frame-ancestors 'none'"
# The offline previews rely on inline scripts. The sandbox gives them an opaque origin and
# default-src 'none' leaves no network, so they cannot reach the console's token or the API.
PREVIEW_CSP = ("sandbox allow-scripts allow-modals allow-downloads; default-src 'none'; "
               "script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; frame-ancestors 'none'")
PREVIEWS = {"/preview", "/cells.html"}


class Reply(Exception):
    def __init__(self, status, body, headers=None, content_type="application/json"):
        super().__init__(status)
        self.status, self.body, self.headers = status, body, headers or {}
        self.content_type = content_type


def error(status, code, message, headers=None):
    return Reply(status, {"error": {"code": code, "message": message}}, headers)


class RateLimiter:
    """Token bucket per tenant: a burst of one second, refilled at rps."""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets = {}

    def take(self, tenant, rps):
        """Return 0 when admitted, else the seconds until a token is available."""
        with self._lock:
            now = self._clock()
            tokens, then = self._buckets.get(tenant, (rps, now))
            tokens = min(rps, tokens + (now - then) * rps)
            if tokens >= 1:
                self._buckets[tenant] = (tokens - 1, now)
                return 0
            self._buckets[tenant] = (tokens, now)
            return (1 - tokens) / rps


class Platform:
    """Everything behind the HTTP layer, usable directly by tests and the CLI."""

    def __init__(self, home):
        home = Path(home)
        home.mkdir(parents=True, exist_ok=True)
        self.metadata = Metadata(home / "metadata.sqlite")
        self.engine = Engine(home / "shard")
        self.limiter = RateLimiter()
        self.metrics, self.started = Metrics(), time.time()
        self._key_locks = [threading.Lock() for _ in range(64)]
        self._plans, self._plans_lock = {}, threading.Lock()
        token_file = home / "admin-token"
        if not token_file.exists():
            # Written aside and renamed, so a crash cannot leave a partial token behind.
            partial = home / "admin-token.tmp"
            partial.unlink(missing_ok=True)
            partial.touch(mode=0o600)
            partial.write_text("tsa_" + secrets.token_urlsafe(32), encoding="utf-8")
            partial.replace(token_file)
        self.admin_token = token_file.read_text(encoding="utf-8").strip()
        if len(self.admin_token) < 32:
            self.metadata.close()
            self.engine.close()
            raise Invalid(f"{token_file} is empty or too short; delete it to issue a new token")
        self._delivery_lock = threading.Lock()
        self._wake, self._stopping = threading.Event(), False
        self._delivery = threading.Thread(target=self._deliver_forever, daemon=True)
        self._delivery.start()

    def close(self):
        self._stopping = True
        self._wake.set()
        self._delivery.join()
        self.engine.close()
        self.metadata.close()

    # Links

    def deliver_pending(self):
        """Deliver linked events now, following chains. Returns how many were handled."""
        total = 0
        with self._delivery_lock:
            while True:
                handled = deliver(self)
                total += handled
                # Steady traffic must not keep close() waiting for an idle moment.
                if not handled or self._stopping:
                    return total

    def _deliver_forever(self):
        while True:
            self._wake.wait(1.0)  # the timeout retries events that were rate limited
            self._wake.clear()
            if self._stopping:
                return
            try:
                self.deliver_pending()
            except Exception:  # an event stays pending; the next pass retries it
                logging.getLogger("tsstudio").exception("event delivery failed")

    # Observability

    def health(self):
        """`ok`, or `degraded` when something needs a person even though requests may still work."""
        backlog = self.metadata.backlog()
        checks = {"runtime": self.engine.alive, "delivery": self._delivery.is_alive(),
                  "links": backlog["oldest_blocked_seconds"] < 60}
        return {"status": "ok" if all(checks.values()) else "degraded", "checks": checks,
                "uptime_seconds": int(time.time() - self.started), "backlog": backlog}

    def prometheus(self):
        backlog = self.metadata.backlog()
        return self.metrics.render([
            ("tsstudio_runtime_up", "gauge", "Whether the runtime process is running.", int(self.engine.alive)),
            ("tsstudio_runtime_calls_total", "counter", "Commands sent to the runtime.", self.engine.calls),
            ("tsstudio_runtime_call_failures_total", "counter", "Commands with no answer.", self.engine.failures),
            ("tsstudio_runtime_call_seconds_total", "counter", "Time waiting on the runtime.",
             round(self.engine.seconds, 6)),
            ("tsstudio_runtime_restarts_total", "counter", "Runtime restarts.", self.engine.restarts),
            ("tsstudio_link_pending_records", "gauge", "Records with events to deliver.", backlog["pending"]),
            ("tsstudio_link_blocked_records", "gauge", "Records whose delivery is backing off.",
             backlog["blocked"]),
            ("tsstudio_link_oldest_blocked_seconds", "gauge", "Age of the oldest blocked record.",
             backlog["oldest_blocked_seconds"]),
        ])

    # Deployment review

    def plan_deploy(self, definition):
        """Say what deploying would change, and remember it so exactly that can be applied."""
        clean = validate(definition)
        current = self.metadata.service(clean["name"])
        base = current["version"] if current else 0
        result = self.metadata.review(clean)
        canonical = json.dumps([base, clean], sort_keys=True)
        plan_id = "plan_" + hashlib.sha256(canonical.encode()).hexdigest()[:24]
        with self._plans_lock:
            self._plans[plan_id] = (clean, base)
            while len(self._plans) > 100:
                del self._plans[next(iter(self._plans))]
        return dict(result, plan_id=plan_id, service=clean["name"], base_version=base)

    def apply_plan(self, plan_id, allow_breaking=False):
        with self._plans_lock:
            stored = self._plans.get(plan_id) if isinstance(plan_id, str) else None
        if stored is None:
            raise Invalid("unknown plan_id; plan again")
        definition, base = stored
        return self.metadata.deploy(definition, allow_breaking, expected_version=base)

    # Tenant requests

    def run(self, tenant, service_name, route_path, body, **context):
        """Like invoke, but a refusal is returned instead of raised."""
        try:
            return self.invoke(tenant, service_name, route_path, body, **context)
        except Reply as reply:
            return reply.status, reply.body

    def invoke(self, tenant, service_name, route_path, body, delivery=False, trace=None, link_id=None):
        """Run one request as an authenticated tenant. Returns (status, body), and logs and counts it."""
        trace = trace or new_trace()
        start = time.perf_counter()
        service = self.metadata.service(service_name)
        if service is None:
            raise error(404, "unknown_service", "no such service")
        definition = service["definition"]
        key = request_id = None
        try:
            if definition["kind"] == "ranking":
                key, request_id, status, result = self._ranking(tenant, definition, route_path, body)
            else:
                key, request_id, status, result = self._record(tenant, definition, route_path, body, trace)
        except Invalid as problem:
            status, result = 400, {"error": {"code": "invalid_request", "message": str(problem)}}
        except EngineError as problem:
            status, code = {"fingerprint_mismatch": (422, "request_id_reused"),
                            "invalid": (400, "invalid_request")}.get(problem.code, (503, "unavailable"))
            result = {"error": {"code": code, "message": str(problem)}}
        except Reply as reply:
            status, result = reply.status, reply.body
        declared = (("/observe", "/rank") if definition["kind"] == "ranking"
                    else [r["path"] for r in definition["routes"]])
        # Text a caller made up must not reach metrics, the console or an agent.
        shown = route_path if route_path in declared else "<unknown>"
        elapsed = time.perf_counter() - start
        self.metrics.request(service_name, shown, status, elapsed, delivery)
        # A delivery that will be retried is not logged, or one blocked link would fill the shared log.
        if delivery and status in RETRY:
            return status, result
        self.metadata.log(
            ts=time.time(), service=service_name, version=service["version"], tenant=tenant,
            route=shown, key=key, request_id=request_id, status=status,
            duplicate=int(bool(result.get("duplicate"))), latency_us=int(elapsed * 1e6),
            trace_id=trace, link_id=link_id)
        return status, result

    def _key_lock(self, service, tenant, key):
        """Held while a key is admitted and written, so releasing a new key cannot race."""
        return self._key_locks[hash((service, tenant, key)) % len(self._key_locks)]

    def _record(self, tenant, definition, route_path, body, trace):
        route = next((r for r in definition["routes"] if r["path"] == route_path), None)
        if route is None:
            raise error(404, "unknown_route", "no such route")
        key, request_id, ops, fingerprint = plan(route, body)
        name = definition["name"]
        with self._key_lock(name, tenant, key):
            added = self._remember(name, tenant, key) == "new"
            # Marked before the write so a crash cannot strand an event, and again after it so a
            # delivery pass that ran in between cannot clear the mark.
            if route["emit"] is not None:
                self.metadata.mark_pending(name, tenant, key)
            try:
                reply = self.engine.call(
                    "apply", service=name, tenant=tenant, key=key, route=route_path, request_id=request_id,
                    fingerprint=fingerprint, initial=definition["initial"], ops=ops, event=route["emit"],
                    trace=trace, now_ms=int(time.time() * 1000), dedup_max=definition["dedup"]["max"],
                    dedup_ttl_ms=definition["dedup"]["ttl_seconds"] * 1000)
            except EngineError as problem:
                if added and problem.code == "invalid":
                    self.metadata.forget_key(name, tenant, key)
                raise
            if route["emit"] is not None and self.metadata.mark_pending(name, tenant, key):
                self._wake.set()
            receipt = reply["receipt"]
            if added and receipt["status"] == 429:
                self.metadata.forget_key(name, tenant, key)  # a limit rejection stores nothing
        result = {"value": receipt["value"], "event": receipt["event"], "duplicate": reply["duplicate"]}
        if receipt["status"] != 200:
            result["error"] = {
                409: {"code": "insufficient", "message": "not enough remaining; nothing changed"},
                429: {"code": "limit_reached", "message": "route limit reached; nothing changed"},
            }[receipt["status"]]
        return key, request_id, receipt["status"], result

    def _ranking(self, tenant, definition, route_path, body):
        if route_path not in ("/observe", "/rank"):
            raise error(404, "unknown_route", "no such route")
        entity_fields = ("user", "channel", "kind")
        extra = () if route_path == "/rank" else ("request_id", "item", "impressions", "clicks", "timestamp_ms")
        if not isinstance(body, dict):
            raise Invalid("body must be a JSON object")
        unknown = [k for k in body if k not in entity_fields + extra]
        if unknown:
            raise Invalid(f"unknown fields: {', '.join(unknown)}")

        def number(field, high=2**53, default=None):
            value = body.get(field, default)
            if type(value) is not int or not 0 <= value <= high:
                raise Invalid(f"{field} must be an integer from 0 to {high}")
            return value

        entity = {"user": number("user"), "channel": number("channel", 65_535), "kind": number("kind", 65_535)}
        key = f"{entity['user']}/{entity['channel']}/{entity['kind']}"
        name = definition["name"]
        common = dict(service=name, tenant=tenant, **entity)
        if route_path == "/rank":
            reply = self.engine.call("rank", seconds=definition["window_seconds"], top_k=definition["top_k"],
                                     score=definition["score"], **common)
            return key, None, 200, reply
        request_id = check_text(body.get("request_id"), "request_id")
        digest = hashlib.sha256(json.dumps([name, tenant, key, request_id]).encode()).digest()
        token = int.from_bytes(digest[:8], "big") or 1
        now = int(time.time() * 1000)
        sent = {k: v for k, v in body.items() if k != "request_id"}
        fingerprint = hashlib.sha256(json.dumps(sent, sort_keys=True).encode()).hexdigest()
        earlier = self.metadata.ranking_receipt(name, tenant, key, request_id)
        if earlier is not None:
            if earlier[0] != fingerprint:
                return key, request_id, 422, {"error": {
                    "code": "request_id_reused", "message": "request_id was already used with a different body"}}
            return key, request_id, 200, dict(earlier[1], duplicate=True)
        observed = dict(item=number("item"), impressions=number("impressions", 1_000_000_000),
                        clicks=number("clicks", 1_000_000_000), timestamp_ms=number("timestamp_ms", default=now))
        if observed["clicks"] > observed["impressions"]:
            raise Invalid("clicks cannot exceed impressions")
        with self._key_lock(name, tenant, key):
            added = self._remember(name, tenant, key) == "new"
            try:
                reply = self.engine.call("append", retry_token=token, **observed, **common)
            except EngineError as problem:
                if added and problem.code == "invalid":
                    self.metadata.forget_key(name, tenant, key)
                raise
        self.metadata.keep_ranking_receipt(name, tenant, key, request_id, fingerprint, reply)
        return key, request_id, 200, reply

    def _remember(self, service, tenant, key):
        remembered = self.metadata.remember_key(service, tenant, key)
        if remembered is None:
            raise error(429, "key_quota", "this tenant has reached its stored key quota")
        return remembered

    def state(self, service_name, tenant=None):
        service = self.metadata.service(service_name)
        if service is None:
            raise error(404, "unknown_service", "no such service")
        rows = self.metadata.state_keys(service_name, tenant)
        if service["definition"]["kind"] == "record":
            for row in rows:
                record = self.engine.call("get", service=service_name, tenant=row["tenant"], key=row["key"])
                row.update(record)
            rows = [row for row in rows if row["exists"]]
        return rows


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "tsstudio"
    sys_version = ""
    # Headers and body are separate writes. With Nagle on, a client that reuses its
    # connection waits for a delayed ACK, about 40 ms, on every request.
    disable_nagle_algorithm = True

    @property
    def platform(self):
        return self.server.platform

    def setup(self):
        super().setup()
        self.connection.settimeout(15)

    def log_message(self, *args):
        pass  # requests are recorded in the metadata database, without secrets

    def send(self, status, data, content_type, headers=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        preview = self.command == "GET" and status == 200 and self.path.partition("?")[0] in PREVIEWS
        self.send_header("Content-Security-Policy", PREVIEW_CSP if preview else CSP)
        self.send_header("Referrer-Policy", "no-referrer")
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def handle_request(self, method):
        try:
            port = self.server.server_port
            # Reject DNS rebinding: a hostile name resolving to 127.0.0.1 keeps its own Host.
            if self.headers.get("Host") not in (f"127.0.0.1:{port}", f"localhost:{port}"):
                self.close_connection = True
                raise error(403, "bad_host", "unexpected Host header")
            try:
                url = urlsplit(self.path)
            except ValueError:
                self.close_connection = True
                raise error(400, "bad_path", "malformed request path") from None
            body = self.read_body() if method in ("POST", "PUT") else None
            if method == "DELETE" and self.headers.get("Content-Length", "0") != "0":
                self.close_connection = True  # an unread body must not be parsed as the next request
            if method == "GET" and url.path in STATIC:
                path, content_type = STATIC[url.path]
                return self.send(200, path.read_bytes(), content_type)
            query = {k: v[0] for k, v in parse_qs(url.query).items()}
            raise self.route(method, url.path, query, body)
        except Reply as reply:
            text = reply.body if reply.content_type != "application/json" else json.dumps(reply.body)
            self.send(reply.status, text.encode(), reply.content_type, reply.headers)
        except Invalid as problem:
            self.send(400, json.dumps({"error": {"code": "invalid_request", "message": str(problem)}}).encode(),
                      "application/json")
        except EngineError as problem:
            self.send(503, json.dumps({"error": {"code": "unavailable", "message": str(problem)}}).encode(),
                      "application/json")
        except ConnectionError:
            self.close_connection = True
        except Exception:  # answer, rather than drop the connection; details stay in the server log
            logging.getLogger("tsstudio").exception("request failed")
            self.close_connection = True
            self.send(500, json.dumps({"error": {"code": "internal", "message": "request failed"}}).encode(),
                      "application/json")

    def read_body(self):
        length = self.headers.get("Content-Length", "")
        if not (length.isascii() and length.isdigit() and len(length) <= 6 and int(length) <= MAX_BODY):
            self.close_connection = True
            raise error(413, "bad_length", f"send a body of at most {MAX_BODY} bytes with Content-Length")
        data = self.rfile.read(int(length))
        if self.headers.get_content_type() != "application/json":
            raise error(415, "bad_content_type", "send application/json")
        try:
            return json.loads(data)
        except (ValueError, RecursionError):
            raise error(400, "bad_json", "body is not valid JSON") from None

    def bearer(self):
        scheme, _, token = self.headers.get("Authorization", "").partition(" ")
        return token.strip() if scheme.lower() == "bearer" else ""

    def route(self, method, path, query, body):
        if path.startswith("/v1/") and method == "POST":
            return self.tenant_route(path, body)
        # A leading underscore cannot be a service name, so these cannot collide with one.
        if method == "GET" and path in ("/v1/_catalog", "/v1/_usage"):
            return self.tenant_read(path)
        if method == "GET" and path == "/healthz":  # liveness only; details need the admin token
            status = self.platform.health()["status"]
            return Reply(200 if status == "ok" else 503, {"status": status})
        if path.startswith(management.PREFIX):
            return self.management_route(method, path, body)
        if path.startswith("/admin/") and method in ("GET", "POST"):
            if not secrets.compare_digest(self.bearer().encode(), self.platform.admin_token.encode()):
                raise error(401, "unauthorized", "admin token required")
            if method == "GET" and path == "/admin/metrics":
                return Reply(200, self.platform.prometheus(), content_type="text/plain")
            return Reply(200, self.admin(method, path[len("/admin/"):], query, body))
        return error(404, "not_found", "not found")

    def identify(self):
        """Authenticate the tenant key and charge its rate limit."""
        identity = self.platform.metadata.authenticate(self.bearer()) if self.bearer() else None
        if identity is None:
            self.platform.metrics.refused("unauthorized")
            raise error(401, "unauthorized", "a valid API key is required")
        wait = self.platform.limiter.take(identity["id"], identity["rps"])
        if wait:
            self.platform.metrics.refused("rate_limited")
            raise error(429, "rate_limited", "tenant rate limit reached", {"Retry-After": str(max(1, round(wait)))})
        return identity

    def tenant_read(self, path):
        identity = self.identify()
        meta = self.platform.metadata
        if path == "/v1/_usage":
            return Reply(200, meta.usage(identity["id"])[0])
        visible = [s for s in meta.services() if identity["scopes"] is None or s["name"] in identity["scopes"]]
        blocks = platform_graph(visible, [])["blocks"]
        return Reply(200, {"services": blocks})

    def tenant_route(self, path, body):
        identity = self.identify()
        service, _, route = path[len("/v1/"):].partition("/")
        if identity["scopes"] is not None and service not in identity["scopes"]:
            self.platform.metrics.refused("forbidden")
            raise error(403, "forbidden", "this key is not allowed to use that service")
        trace = trace_from(self.headers.get("traceparent"))
        status, result = self.platform.invoke(identity["id"], service, "/" + route, body, trace=trace)
        return Reply(status, result, {"X-Trace-Id": trace})

    def management_route(self, method, path, body):
        token = self.bearer()
        if token and secrets.compare_digest(token.encode(), self.platform.admin_token.encode()):
            caller = {"name": "admin", "role": "admin"}
        else:
            caller = self.platform.metadata.management_token(token) if token else None
        if caller is None:
            raise error(401, "unauthorized", "a management token is required")
        if method == "GET" and path == management.PREFIX + "openapi.json":
            return Reply(200, management.openapi())
        if method == "GET" and path == management.PREFIX + "metrics":
            return Reply(200, self.platform.prometheus(), content_type="text/plain")
        found = management.find(method, path)
        if found is None:
            raise error(404, "not_found", "no such resource or method")
        handler, args, needed, status = found
        if not management.allowed(caller["role"], needed):
            raise error(403, "forbidden", f"this needs the {needed} role")
        if method in ("POST", "PUT") and not isinstance(body, dict):
            raise Invalid("body must be a JSON object")
        actor = self.platform.metadata.actor
        actor.name = caller["name"]
        try:
            return Reply(status, handler(self.platform, args, body, caller["role"]))
        except management.Missing as problem:
            raise error(404, "not_found", str(problem)) from None
        finally:
            actor.name = None  # this thread serves the connection's next request too

    def admin(self, method, action, query, body):
        meta, platform = self.platform.metadata, self.platform
        if method == "GET":
            if action == "overview":
                return {"services": [dict(s, stats=meta.stats(s["name"])) for s in meta.services()],
                        "tenants": meta.tenants()}
            if action == "versions":
                return {"versions": meta.versions(query.get("service", ""))}
            if action == "keys":
                return {"keys": meta.keys()}
            if action == "state":
                return {"rows": platform.state(query.get("service", ""), query.get("tenant"))}
            if action == "logs":
                return {"rows": meta.logs(query.get("service"), query.get("tenant"))}
            if action == "audit":
                return {"rows": meta.audit_log()}
            if action == "health":
                return platform.health()
            if action == "observe":
                chosen = query.get("service") or None
                return {"health": platform.health(), "series": meta.series(chosen),
                        "links": meta.link_health(), "failures": meta.failures(),
                        "recent": meta.logs(chosen, limit=20)}
            if action == "trace":
                return {"trace_id": query.get("id", ""), "spans": meta.trace(query.get("id", ""))}
            if action == "platform-graph":
                return platform_graph(meta.services(), meta.links())
            if action == "deliveries":
                return {"rows": meta.deliveries()}
            if action == "usage":
                return {"rows": meta.usage()}
            if action == "templates":
                return {"templates": [template(p.stem) for p in sorted(TEMPLATES.glob("*.json"))]}
            if action == "graph":
                service = meta.service(query.get("service", ""))
                if service is None:
                    raise error(404, "unknown_service", "no such service")
                return dict(graph(service["definition"]), version=service["version"])
            if action == "openapi":
                service = meta.service(query.get("service", ""))
                if service is None:
                    raise error(404, "unknown_service", "no such service")
                return describe(service["definition"], service["version"],
                                f"http://127.0.0.1:{self.server.server_port}")
        elif isinstance(body, dict):
            if action == "plan":
                return platform.plan_deploy(body.get("definition"))
            if action == "apply":
                return {"version": platform.apply_plan(body.get("plan_id"), body.get("allow_breaking") is True)}
            if action == "deploy":
                return {"version": meta.deploy(body.get("definition"), body.get("allow_breaking") is True)}
            if action == "rollback":
                meta.rollback(body.get("service"), body.get("version"), body.get("allow_breaking") is True)
                return {}
            if action == "tenants":
                meta.put_tenant(body.get("id"), body.get("rps"), body.get("max_keys"), body.get("status"))
                return {}
            if action == "keys":
                return meta.create_key(body.get("tenant"), body.get("services"), body.get("ttl_seconds"))
            if action == "connect":
                return {"id": meta.connect(body.get("source"), body.get("event"), body.get("target"),
                                           body.get("route"), body.get("mapping"))}
            if action == "disconnect":
                meta.disconnect(body.get("id"))
                return {}
            if action == "revoke":
                meta.revoke_key(body.get("id"))
                return {}
            if action == "invoke":
                tenant = body.get("tenant")
                if tenant not in {t["id"] for t in meta.tenants()}:
                    raise Invalid("unknown tenant")
                meta.audit("playground.invoke", tenant=tenant, service=str(body.get("service")))
                status, result = platform.invoke(tenant, str(body.get("service")), str(body.get("route")),
                                                 body.get("body"))
                return {"status": status, "body": result}
        raise error(404, "not_found", "not found")

    def do_GET(self):
        self.handle_request("GET")

    def do_POST(self):
        self.handle_request("POST")

    def do_PUT(self):
        self.handle_request("PUT")

    def do_DELETE(self):
        self.handle_request("DELETE")


class Server(ThreadingHTTPServer):
    daemon_threads = True
    # The default accept queue of 5 resets connections when a few dozen clients arrive at once.
    request_queue_size = 128

    def __init__(self, platform, port=8787):
        super().__init__(("127.0.0.1", port), Handler)
        self.platform = platform
