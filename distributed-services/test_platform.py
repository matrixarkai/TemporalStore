# SPDX-License-Identifier: Apache-2.0
"""End-to-end tests of the local platform against the real Rust runtime."""
import http.client
import json
import os
import signal
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from rust_server import RustPlatform
from temporalstore import Service
from tsstudio.cli import template
from tsstudio.definition import Invalid, validate
from tsstudio.engine import Engine, EngineError
from tsstudio.gateway import Platform, RateLimiter, Server


RUST = os.environ.get("TSSTUDIO_SERVER")


class Running:
    """A server on an ephemeral port over a data directory that outlives it."""

    def __init__(self, home):
        if RUST:
            self.platform = RustPlatform(RUST, home)
            self.server = self.platform  # only its port is read
            self.server.server_port = self.platform.port
            return
        self.platform = Platform(home)
        self.server = Server(self.platform, 0)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        if not RUST:
            self.server.shutdown()
            self.server.server_close()
            self.thread.join()
        self.platform.close()

    def request(self, method, path, token=None, body=None, headers=None, raw=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=30)
        sent = dict(headers or {})
        if token:
            sent["Authorization"] = "Bearer " + token
        data = raw
        if body is not None:
            data = json.dumps(body).encode()
            sent.setdefault("Content-Type", "application/json")
        connection.request(method, path, body=data, headers=sent)
        response = connection.getresponse()
        payload = response.read()
        connection.close()
        if response.getheader("Content-Type", "").startswith("application/json"):
            payload = json.loads(payload)
        return response.status, payload, response

    def admin(self, action, body=None):
        status, payload, _ = self.request("GET" if body is None else "POST", "/admin/" + action,
                                          self.platform.admin_token, body)
        if status != 200:
            raise AssertionError((status, payload))
        return payload

    def key_for(self, tenant, rps=1000):
        self.admin("tenants", {"id": tenant, "rps": rps})
        return self.admin("keys", {"tenant": tenant})["secret"]


class PlatformTests(unittest.TestCase):
    def setUp(self):
        self.home = tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        self.app = Running(self.home.name)
        self.addCleanup(lambda: self.app.close())
        for name in ("inventory", "quota", "ranking"):
            self.app.admin("deploy", {"definition": template(name)})
        self.acme = self.app.key_for("acme")
        self.orbit = self.app.key_for("orbit")

    def call(self, key, path, **body):
        status, payload, _ = self.app.request("POST", "/v1/" + path, key, body)
        return status, payload

    def reserve(self, key, request_id, sku="sku-1", **extra):
        return self.call(key, "inventory/reserve", sku=sku, request_id=request_id, **extra)

    def test_retry_replays_and_reused_id_is_refused(self):
        first = self.reserve(self.acme, "a", quantity=2)
        self.assertEqual(first, (200, {"value": 8, "event": "reserved", "duplicate": False}))
        self.assertEqual(self.reserve(self.acme, "a", quantity=2),
                         (200, {"value": 8, "event": "reserved", "duplicate": True}))
        status, payload = self.reserve(self.acme, "a", quantity=3)
        self.assertEqual((status, payload["error"]["code"]), (422, "request_id_reused"))
        status, payload = self.reserve(self.acme, "b", quantity=9)
        self.assertEqual((status, payload["value"]), (409, 8))
        self.assertEqual(self.call(self.acme, "inventory/restock", sku="sku-1", request_id="a", quantity=1)[1]["value"], 9)

    def test_tenants_are_isolated_and_cannot_name_each_other(self):
        self.reserve(self.acme, "a", quantity=4)
        self.assertEqual(self.reserve(self.orbit, "a")[1]["value"], 9)
        status, payload = self.reserve(self.orbit, "x", tenant="acme")
        self.assertEqual((status, payload["error"]["code"]), (400, "invalid_request"))
        rows = self.app.admin("state?service=inventory")["rows"]
        self.assertEqual({(r["tenant"], r["value"]) for r in rows}, {("acme", 6), ("orbit", 9)})
        only = self.app.admin("state?service=inventory&tenant=orbit")["rows"]
        self.assertEqual([r["tenant"] for r in only], ["orbit"])

    def test_state_receipts_keys_and_versions_survive_restart(self):
        self.reserve(self.acme, "a", quantity=3)
        self.app.close()
        self.app = Running(self.home.name)
        self.assertEqual(self.reserve(self.acme, "a", quantity=3)[1],
                         {"value": 7, "event": "reserved", "duplicate": True})
        self.assertEqual(self.reserve(self.acme, "b")[1]["value"], 6)
        self.assertEqual(self.app.admin("versions?service=inventory")["versions"][0]["version"], 1)

    def test_acknowledged_writes_survive_a_killed_runtime(self):
        for n in range(5):
            self.assertEqual(self.reserve(self.acme, f"r{n}")[0], 200)
        if RUST:  # the engine is in the server process, so kill that and start again
            self.app.platform.close()
            self.app = Running(self.home.name)
        else:
            os.kill(self.app.platform.engine.pid, signal.SIGKILL)
        # The first call notices the dead child and reports an unknown outcome.
        status, payload = self.reserve(self.acme, "after")
        if status == 503:
            status, payload = self.reserve(self.acme, "after")
        self.assertEqual((status, payload["value"]), (200, 4))
        self.assertTrue(self.reserve(self.acme, "r0")[1]["duplicate"])

    def test_concurrent_reservations_never_oversell(self):
        with ThreadPoolExecutor(8) as workers:
            results = list(workers.map(lambda n: self.reserve(self.acme, f"c{n}")[0], range(40)))
        self.assertEqual((results.count(200), results.count(409)), (10, 30))

    def test_route_limit_is_enforced_and_rejections_are_not_remembered(self):
        for n in range(5):
            self.assertEqual(self.call(self.acme, "quota/consume", subject="u1", request_id=f"q{n}")[0], 200)
        status, payload = self.call(self.acme, "quota/consume", subject="u1", request_id="q5")
        self.assertEqual((status, payload["error"]["code"], payload["value"]), (429, "limit_reached", 5))
        self.assertEqual(self.call(self.acme, "quota/consume", subject="u2", request_id="q0")[0], 200)
        self.assertEqual(self.call(self.orbit, "quota/consume", subject="u1", request_id="q0")[0], 200)

    def test_ranking_deduplicates_and_isolates(self):
        entity = dict(user=42, channel=3, kind=2)
        observe = dict(entity, item=2, impressions=100, clicks=80, request_id="o1")
        self.assertEqual(self.call(self.acme, "ranking/observe", **observe)[1]["duplicate"], False)
        self.assertEqual(self.call(self.acme, "ranking/observe", **observe)[1]["duplicate"], True)
        status, ranked = self.call(self.acme, "ranking/rank", **entity)
        self.assertEqual(status, 200)
        self.assertEqual([(r["item"], r["impressions"], r["clicks"]) for r in ranked["rows"]], [(2, 100, 80)])
        self.assertEqual(self.call(self.orbit, "ranking/rank", **entity)[1]["rows"], [])
        self.assertEqual(self.call(self.acme, "ranking/observe", **dict(observe, clicks=101, request_id="o2"))[0], 400)

    def test_keys_are_required_hashed_and_revocable(self):
        self.assertEqual(self.reserve(None, "a")[0], 401)
        self.assertEqual(self.reserve("tsk_wrong", "a")[0], 401)
        self.assertEqual(self.reserve(self.app.platform.admin_token, "a")[0], 401)
        self.assertEqual(self.app.request("GET", "/admin/overview", self.acme)[0], 401)
        self.assertNotIn(self.acme, json.dumps(self.app.admin("keys")))
        acme_key = next(k for k in self.app.admin("keys")["keys"] if k["tenant"] == "acme")
        self.app.admin("revoke", {"id": acme_key["id"]})
        self.assertEqual(self.reserve(self.acme, "a")[0], 401)
        self.assertEqual(self.reserve(self.orbit, "a")[0], 200)

    def test_tenant_rate_limit(self):
        slow = self.app.key_for("slow", rps=2)
        statuses = [self.reserve(slow, f"s{n}")[0] for n in range(6)]
        self.assertEqual(statuses[:2], [200, 200])
        self.assertIn(429, statuses)
        self.assertEqual(self.reserve(self.acme, "a")[0], 200)

    def test_malformed_requests(self):
        post = lambda **kw: self.app.request("POST", "/v1/inventory/reserve", self.acme, **kw)[0]
        self.assertEqual(post(raw=b"{", headers={"Content-Type": "application/json"}), 400)
        self.assertEqual(post(raw=b"[1]", headers={"Content-Type": "application/json"}), 400)
        self.assertEqual(post(raw=b"{}", headers={"Content-Type": "text/plain"}), 415)
        self.assertEqual(post(raw=b"x" * 70_000, headers={"Content-Type": "application/json"}), 413)
        for bad in [dict(sku=""), dict(sku="a\n"), dict(sku=5), dict(quantity=0), dict(quantity=True),
                    dict(quantity=101), dict(extra=1)]:
            body = dict({"sku": "s", "request_id": "m"}, **bad)
            self.assertEqual(post(body=body), 400, bad)
        self.assertEqual(self.call(self.acme, "missing/reserve", sku="s", request_id="m")[0], 404)
        self.assertEqual(self.call(self.acme, "inventory/missing", sku="s", request_id="m")[0], 404)
        self.assertEqual(self.app.request("GET", "/admin/overview", self.app.platform.admin_token,
                                          headers={"Host": "attacker.example"})[0], 403)
        self.assertEqual(self.app.request("GET", "/../temporalstore.py")[0], 404)

    def test_deploy_rollback_and_openapi(self):
        changed = template("inventory")
        changed["initial"] = 50
        self.assertEqual(self.app.admin("deploy", {"definition": changed})["version"], 2)
        self.assertEqual(self.app.admin("deploy", {"definition": changed})["version"], 2)
        self.assertEqual(self.reserve(self.acme, "a", sku="new")[1]["value"], 49)
        self.app.admin("rollback", {"service": "inventory", "version": 1})
        self.assertEqual(self.reserve(self.acme, "a", sku="other")[1]["value"], 9)
        # A retry that straddles a deployment still replays.
        self.assertTrue(self.reserve(self.acme, "a", sku="new")[1]["duplicate"])
        spec = self.app.admin("openapi?service=inventory")
        self.assertEqual(sorted(spec["paths"]), ["/v1/inventory/reserve", "/v1/inventory/restock"])
        status, payload, _ = self.app.request("POST", "/admin/deploy", self.app.platform.admin_token,
                                              {"definition": {"name": "Bad"}})
        self.assertEqual(status, 400)
        actions = [row["action"] for row in self.app.admin("audit")["rows"]]
        self.assertIn("activate", actions)

    def test_console_is_served_with_a_content_policy(self):
        status, page, response = self.app.request("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn(b"/console.js", page)
        self.assertIn("script-src 'self'", response.getheader("Content-Security-Policy"))
        self.assertNotIn(self.app.platform.admin_token.encode(), page)

    def test_previews_run_inline_scripts_only_inside_a_sandbox(self):
        for path in ("/preview", "/cells.html"):
            policy = self.app.request("GET", path)[2].getheader("Content-Security-Policy")
            self.assertIn("sandbox allow-scripts", policy)
            self.assertIn("default-src 'none'", policy)
            self.assertNotIn("allow-same-origin", policy)
        self.assertNotIn("unsafe-inline'; style", self.app.request("GET", "/")[2].getheader("Content-Security-Policy"))


class DslTests(unittest.TestCase):
    def test_handlers_compile_to_a_definition(self):
        app = Service("shop", initial=5)

        @app.post("/buy")
        def buy(ctx, sku, request_id, quantity=1):
            with ctx.atomic(key=sku, dedup=request_id) as tx:
                tx.limit(1, max=3, window_seconds=10)
                tx.reserve(quantity)
                tx.emit("bought")
                return tx.receipt()

        definition = app.definition()
        self.assertEqual(definition["initial"], 5)
        route = definition["routes"][0]
        self.assertEqual(route["key"], "sku")
        self.assertEqual(route["ops"][1], {"op": "reserve", "amount": {"arg": "quantity"}})
        self.assertEqual(validate(definition), definition)

    def test_handlers_that_branch_on_input_are_refused(self):
        app = Service("shop")

        @app.post("/buy")
        def buy(ctx, sku, request_id, quantity=1):
            with ctx.atomic(key=sku, dedup=request_id) as tx:
                if quantity > 3:
                    tx.put(0)
                return tx.receipt()

        with self.assertRaises(Invalid):
            app.definition()


class UnitTests(unittest.TestCase):
    def test_token_bucket(self):
        now = [0.0]
        limiter = RateLimiter(lambda: now[0])
        self.assertEqual([limiter.take("t", 2) for _ in range(2)], [0, 0])
        self.assertAlmostEqual(limiter.take("t", 2), 0.5)
        now[0] = 0.5
        self.assertEqual(limiter.take("t", 2), 0)

    def test_two_runtimes_cannot_share_a_data_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            with Engine(directory):
                with self.assertRaises(EngineError):
                    Engine(directory)


if __name__ == "__main__":
    unittest.main()
