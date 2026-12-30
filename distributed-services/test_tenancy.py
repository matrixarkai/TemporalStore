# SPDX-License-Identifier: Apache-2.0
"""Tenant controls, links between blocks, tenant-scoped MCP and hostile input."""
import http.client
import json
import socket
import tempfile
import unittest
from pathlib import Path

from rust_server import RustPlatform
from test_platform import RUST, Running
from tsstudio.cli import Client, template
from tsstudio.definition import Invalid
from tsstudio.gateway import Platform
from tsstudio.mcp import Developer, TenantAgent

LEDGER = {"name": "ledger", "routes": [
    {"path": "/count", "key": "item", "args": {}, "ops": [{"op": "increment", "amount": 1}], "emit": "counted"}]}
TOTALS = {"name": "totals", "routes": [
    {"path": "/add", "key": "bucket", "args": {}, "ops": [{"op": "increment", "amount": 1}]}]}


class Base(unittest.TestCase):
    def setUp(self):
        self.home = tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        self.app = Running(self.home.name)
        self.addCleanup(self.app.close)
        for definition in (template("inventory"), LEDGER, TOTALS):
            self.app.admin("deploy", {"definition": definition})
        self.key = self.app.key_for("acme")
        self.url = f"http://127.0.0.1:{self.app.server.server_port}"

    def post(self, path, body, key=None):
        return self.app.request("POST", "/v1/" + path, key or self.key, body)[:2]

    def value(self, service, tenant, key):
        return self.app.platform.engine.call("get", service=service, tenant=tenant, key=key)


class TenancyTests(Base):
    def test_a_scoped_key_reaches_only_its_services(self):
        key = self.app.admin("keys", {"tenant": "acme", "services": ["totals"]})["secret"]
        self.assertEqual(self.post("totals/add", {"bucket": "a", "request_id": "1"}, key)[0], 200)
        self.assertEqual(self.post("ledger/count", {"item": "a", "request_id": "1"}, key)[0], 403)
        catalog = self.app.request("GET", "/v1/_catalog", key)[1]
        self.assertEqual([s["id"] for s in catalog["services"]], ["totals"])

    def test_expired_and_suspended_keys_are_refused(self):
        key = self.app.admin("keys", {"tenant": "acme", "ttl_seconds": 60})["secret"]
        self.app.platform.metadata._run("UPDATE api_keys SET expires_at=1 WHERE expires_at IS NOT NULL")
        self.assertEqual(self.post("totals/add", {"bucket": "a", "request_id": "1"}, key)[0], 401)
        self.app.admin("tenants", {"id": "acme", "status": "suspended"})
        self.assertEqual(self.post("totals/add", {"bucket": "a", "request_id": "1"})[0], 401)
        self.app.admin("tenants", {"id": "acme", "status": "active"})
        self.assertEqual(self.post("totals/add", {"bucket": "a", "request_id": "1"})[0], 200)

    def test_the_key_quota_stops_new_keys_only(self):
        self.app.admin("tenants", {"id": "acme", "max_keys": 1})
        self.assertEqual(self.post("totals/add", {"bucket": "a", "request_id": "1"})[0], 200)
        status, body = self.post("totals/add", {"bucket": "b", "request_id": "2"})
        self.assertEqual((status, body["error"]["code"]), (429, "key_quota"))
        self.assertEqual(self.post("totals/add", {"bucket": "a", "request_id": "3"})[0], 200)
        usage = self.app.request("GET", "/v1/_usage", self.key)[1]
        self.assertEqual((usage["tenant"], usage["keys"], usage["max_keys"]), ("acme", 1, 1))


class LinkTests(Base):
    def connect(self, **edit):
        link = {"source": "ledger", "event": "counted", "target": "totals", "route": "/add",
                "mapping": {"bucket": "all"}}
        return self.app.admin("connect", dict(link, **edit))

    def test_an_event_reaches_the_target_once_and_stays_in_its_tenant(self):
        self.connect()
        other = self.app.key_for("globex")
        for key in (self.key, self.key, other):  # the second call replays the first
            self.post("ledger/count", {"item": "a", "request_id": "1"}, key)
        self.app.platform.deliver_pending()
        self.app.platform.deliver_pending()
        self.assertEqual(self.value("totals", "acme", "all")["value"], 1)
        self.assertEqual(self.value("totals", "globex", "all")["value"], 1)
        self.assertEqual(self.value("ledger", "acme", "a")["events"], [])

    def test_a_link_without_a_mapping_uses_the_source_key(self):
        self.connect(mapping=None)
        self.post("ledger/count", {"item": "sku-9", "request_id": "1"})
        self.app.platform.deliver_pending()
        self.assertEqual(self.value("totals", "acme", "sku-9")["value"], 1)

    def test_a_suspended_tenant_holds_its_events(self):
        self.connect()
        self.app.platform._stopping = True  # stop the background pass so the order is known
        self.app.platform._wake.set()
        self.app.platform._delivery.join()
        self.post("ledger/count", {"item": "a", "request_id": "1"})
        self.app.admin("tenants", {"id": "acme", "status": "suspended"})
        self.app.platform.deliver_pending()
        self.assertFalse(self.value("totals", "acme", "all")["exists"])
        self.app.admin("tenants", {"id": "acme", "status": "active"})
        self.app.platform.deliver_pending()
        self.assertEqual(self.value("totals", "acme", "all")["value"], 1)

    def test_bad_links_and_link_breaking_deploys_are_refused(self):
        for edit in ({"event": "nothing"}, {"route": "/nope"}, {"mapping": {"bucket": "a", "extra": 1}}):
            with self.assertRaises(AssertionError):
                self.connect(**edit)
        link = self.connect()["id"]
        silent = dict(LEDGER, routes=[dict(LEDGER["routes"][0], emit=None)])
        self.assertEqual(self.app.admin("plan", {"definition": silent})["verdict"], "breaking")
        with self.assertRaises(AssertionError):
            self.app.admin("deploy", {"definition": silent})
        self.app.admin("disconnect", {"id": link})
        self.app.admin("deploy", {"definition": silent})

    def test_events_cannot_travel_in_a_circle(self):
        echo = dict(TOTALS, routes=[dict(TOTALS["routes"][0], emit="added")])
        self.app.admin("deploy", {"definition": echo})
        self.connect()
        with self.assertRaises(AssertionError):
            self.app.admin("connect", {"source": "totals", "event": "added", "target": "ledger", "route": "/count"})
        graph = self.app.admin("platform-graph")
        self.assertEqual(len(graph["links"]), 1)
        self.assertEqual({b["id"] for b in graph["blocks"]}, {"inventory", "ledger", "totals"})


class DeliveryTests(Base):
    LIMITED = {"name": "slow", "routes": [
        {"path": "/add", "key": "bucket", "args": {},
         "ops": [{"op": "limit", "amount": 1, "max": 1, "window_seconds": 3600}]}]}

    def wire(self, target):
        return self.app.admin("connect", {"source": "ledger", "event": "counted", "target": target,
                                          "route": "/add", "mapping": {"bucket": "all"}})

    def emit(self, count, key=None):
        for n in range(count):
            self.post("ledger/count", {"item": "a", "request_id": f"e{n}"}, key)
        self.app.platform.deliver_pending()

    def test_a_blocked_link_does_not_hold_back_the_others(self):
        self.app.admin("deploy", {"definition": self.LIMITED})
        self.wire("slow")
        self.wire("totals")
        self.emit(150)
        self.assertEqual(self.value("totals", "acme", "all")["value"], 150)
        refused = [r for r in self.app.admin("logs?service=slow")["rows"] if r["status"] == 429]
        self.assertEqual(refused, [])

    def test_a_stuck_delivery_is_visible(self):
        self.app.admin("deploy", {"definition": self.LIMITED})
        self.wire("slow")
        self.emit(2)
        statuses = [r["status"] for r in self.app.admin("deliveries")["rows"]]
        self.assertIn(429, statuses)

    @unittest.skipIf(RUST, "patches the Python engine to make one record unreadable")
    def test_one_failing_record_does_not_stop_the_rest(self):
        self.wire("totals")
        self.app.platform._stopping = True
        self.app.platform._wake.set()
        self.app.platform._delivery.join()
        for item in ("a", "b"):
            self.post("ledger/count", {"item": item, "request_id": item})
        real = self.app.platform.engine.call

        def broken(command, **fields):
            if command == "get" and fields.get("key") == "a":
                raise RuntimeError("unreadable")
            return real(command, **fields)

        self.app.platform.engine.call = broken
        with self.assertLogs("tsstudio", "ERROR"):
            self.app.platform.deliver_pending()
        self.app.platform.engine.call = real
        self.assertEqual(self.value("totals", "acme", "all")["value"], 1)

    def test_a_blocked_tenant_does_not_delay_another(self):
        self.app.admin("deploy", {"definition": self.LIMITED})
        self.wire("slow")
        self.emit(3)
        other = self.app.key_for("globex")
        self.emit(1, other)
        self.assertEqual(self.value("slow", "globex", "all")["exists"], True)

    def test_rollback_will_not_break_a_link_unasked(self):
        newer = dict(TOTALS, routes=TOTALS["routes"] + [dict(TOTALS["routes"][0], path="/new")])
        self.app.admin("deploy", {"definition": newer})
        self.app.admin("connect", {"source": "ledger", "event": "counted", "target": "totals", "route": "/new"})
        with self.assertRaises(AssertionError):
            self.app.admin("rollback", {"service": "totals", "version": 1})
        self.app.admin("rollback", {"service": "totals", "version": 1, "allow_breaking": True})

    def test_a_link_that_could_never_succeed_is_refused(self):
        greedy = {"name": "greedy", "routes": [
            {"path": "/add", "key": "bucket", "args": {"units": {"min": 1, "max": 9}},
             "ops": [{"op": "limit", "amount": {"arg": "units"}, "max": 2, "window_seconds": 60}]}]}
        self.app.admin("deploy", {"definition": greedy})
        with self.assertRaises(AssertionError):
            self.app.admin("connect", {"source": "ledger", "event": "counted", "target": "greedy",
                                       "route": "/add", "mapping": {"bucket": "$key", "units": 3}})

    def test_rejected_requests_do_not_use_the_key_quota(self):
        self.app.admin("deploy", {"definition": template("ranking")})
        self.app.admin("tenants", {"id": "acme", "max_keys": 1})
        entity = {"user": 1, "channel": 1, "kind": 1, "request_id": "a"}
        self.assertEqual(self.post("ranking/observe", entity)[0], 400)
        self.assertEqual(self.post("ranking/observe", dict(entity, item=1, impressions=1, clicks=2))[0], 400)
        good = dict(entity, user=2, item=1, impressions=1, clicks=1)
        self.assertEqual(self.post("ranking/observe", good)[0], 200)


class ObservabilityTests(Base):
    TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"

    def test_a_trace_follows_an_event_into_the_linked_service(self):
        self.app.admin("connect", {"source": "ledger", "event": "counted", "target": "totals", "route": "/add"})
        parent = f"00-{self.TRACE}-00f067aa0ba902b7-01"
        status, _, headers = self.app.request("POST", "/v1/ledger/count", self.key,
                                              {"item": "a", "request_id": "1"}, {"traceparent": parent})[:3]
        self.assertEqual((status, headers.getheader("X-Trace-Id")), (200, self.TRACE))
        self.app.platform.deliver_pending()
        spans = self.app.admin("trace?id=" + self.TRACE)["spans"]
        self.assertEqual([(s["service"], s["link_id"] is None) for s in spans], [("ledger", True), ("totals", False)])
        agent = Developer(Client(self.url, self.app.platform.admin_token), allow_write=False)
        self.assertNotIn('"key": "a"', json.dumps(agent.run("get_trace", {"trace_id": self.TRACE})))

    def test_metrics_count_requests_and_refusals_without_tenant_labels(self):
        self.post("totals/add", {"bucket": "a", "request_id": "1"})
        self.post("totals/add", {"bucket": "a", "request_id": "1"}, "tsk_wrong")
        connection = http.client.HTTPConnection("127.0.0.1", self.app.server.server_port, timeout=30)
        self.addCleanup(connection.close)
        connection.request("GET", "/admin/metrics", headers={"Authorization": "Bearer " + self.app.platform.admin_token})
        text = connection.getresponse().read().decode()
        self.assertIn('tsstudio_requests_total{service="totals",route="/add",status="200",source="api"} 1', text)
        self.assertIn('tsstudio_refused_total{reason="unauthorized"} 1', text)
        self.assertIn("tsstudio_runtime_up 1", text)
        self.assertNotIn("acme", text)
        connection.request("GET", "/admin/metrics")
        self.assertEqual(connection.getresponse().status, 401)

    def test_health_turns_degraded_when_a_delivery_stays_blocked(self):
        self.assertEqual(self.app.request("GET", "/healthz")[:2], (200, {"status": "ok"}))
        self.app.admin("deploy", {"definition": DeliveryTests.LIMITED})
        self.app.admin("connect", {"source": "ledger", "event": "counted", "target": "slow", "route": "/add",
                                   "mapping": {"bucket": "all"}})
        for n in range(2):
            self.post("ledger/count", {"item": "a", "request_id": str(n)})
        self.app.platform.deliver_pending()
        self.assertEqual(self.app.admin("health")["backlog"]["blocked"], 1)
        self.app.platform.metadata._run("UPDATE pending SET blocked_since=1")
        self.assertEqual(self.app.request("GET", "/healthz")[:2], (503, {"status": "degraded"}))
        seen = self.app.admin("observe")
        self.assertEqual(seen["links"][0]["delivered"], 1)
        self.assertEqual(sum(b["ok"] + b["failed"] for b in seen["series"]), 3)


class ManagementTests(Base):
    def call(self, method, path, token=None, body=None):
        return self.app.request(method, "/manage/v1/" + path, token or self.app.platform.admin_token, body)[:2]

    def token(self, role):
        return self.call("POST", "tokens", body={"name": "ci-" + role, "role": role})[1]["secret"]

    def test_roles_limit_what_a_token_can_do(self):
        viewer, operator = self.token("viewer"), self.token("operator")
        self.assertEqual(self.call("GET", "services", viewer)[0], 200)
        self.assertEqual(self.call("PUT", "tenants/globex", viewer, {})[0], 403)
        self.assertEqual(self.call("PUT", "tenants/globex", operator, {"rps": 5})[1]["rps"], 5)
        self.assertEqual(self.call("POST", "tokens", operator, {"name": "x", "role": "operator"})[0], 403)
        for wrong in ("tsm_wrong", self.key):
            self.assertEqual(self.call("GET", "services", wrong)[0], 401)
        self.assertEqual(self.app.request("GET", "/admin/overview", operator)[0], 401)

    def test_a_revoked_token_stops_working_and_changes_name_their_author(self):
        operator = self.token("operator")
        self.call("PUT", "tenants/globex", operator, {})
        self.assertIn('"actor": "ci-operator"', self.call("GET", "audit")[1]["entries"][0]["detail"])
        listed = self.call("GET", "tokens")[1]["tokens"]
        self.assertNotIn("secret", listed[0])
        self.assertEqual(self.call("DELETE", f"tokens/{listed[0]['id']}")[0], 200)
        self.assertEqual(self.call("GET", "services", operator)[0], 401)

    def test_resources_can_be_managed_end_to_end(self):
        operator = self.token("operator")
        status, service = self.call("PUT", "services/totals", operator, {"definition": dict(TOTALS, initial=5)})
        self.assertEqual((status, service["version"]), (200, 2))
        self.assertEqual(self.call("PUT", "services/other", operator, {"definition": TOTALS})[0], 400)
        self.assertEqual(self.call("POST", "services/totals/rollback", operator, {"version": 1})[1]["version"], 1)
        status, link = self.call("POST", "links", operator,
                                 {"source": "ledger", "event": "counted", "target": "totals", "route": "/add"})
        self.assertEqual(status, 201)
        self.assertEqual(self.call("DELETE", f"links/{link['id']}", operator)[0], 200)
        status, key = self.call("POST", "tenants/acme/keys", operator, {"services": ["totals"]})
        self.assertEqual(status, 201)
        self.assertEqual(self.call("DELETE", f"keys/{key['id']}", operator)[0], 200)
        self.assertEqual(self.call("GET", "services/nothing")[0], 404)
        self.assertEqual(self.call("POST", "tenants/nobody/keys", operator, {})[0], 404)
        self.assertIn("/manage/v1/links/{id}", self.call("GET", "openapi.json")[1]["paths"])

    def test_viewers_do_not_see_customer_identifiers(self):
        headers = {"traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"}
        self.app.request("POST", "/v1/totals/add", self.key, {"bucket": "secret-bucket", "request_id": "1"}, headers)
        spans = self.call("GET", "traces/" + "a" * 32, self.token("viewer"))[1]["spans"]
        self.assertEqual(len(spans), 1)
        self.assertNotIn("secret-bucket", json.dumps(spans))


class AgentTests(Base):
    def test_a_tenant_agent_has_only_that_tenants_rights(self):
        key = self.app.admin("keys", {"tenant": "acme", "services": ["totals"]})["secret"]
        reader = TenantAgent(Client(self.url, key), allow_write=False)
        self.assertEqual(set(reader.tools), {"list_services", "get_usage"})
        agent = TenantAgent(Client(self.url, key), allow_write=True)
        done = agent.run("call_route", {"service": "totals", "route": "/add",
                                        "body": {"bucket": "a", "request_id": "1"}})
        self.assertEqual(done["status"], 200)
        for service, route in (("ledger", "/count"), ("totals", "/../admin/keys")):
            with self.assertRaises(Invalid):
                agent.run("call_route", {"service": service, "route": route, "body": {}})

    def test_a_malformed_tool_call_is_answered(self):
        developer = Developer(Client(self.url, self.app.platform.admin_token), allow_write=False)
        reply = developer.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": []}})
        self.assertTrue(reply["result"]["isError"])


class HostileInputTests(Base):
    def send(self, request):
        with socket.create_connection(("127.0.0.1", self.app.server.server_port), timeout=10) as connection:
            connection.sendall(request)
            return connection.recv(4096).split(b"\r\n")[0]

    def test_malformed_requests_get_an_answer(self):
        host = f"Host: 127.0.0.1:{self.app.server.server_port}\r\n".encode()
        # The Rust server's HTTP library rejects an unreadable length as a bad request.
        self.assertIn(b" 400 " if RUST else b" 413 ",
                      self.send(b"POST /v1/a/b HTTP/1.1\r\n" + host + b"Content-Length: \xb2\r\n\r\n"))
        self.assertIn(b" 400 ", self.send(b"GET http://[ HTTP/1.1\r\n" + host + b"\r\n"))
        for action, body in (("keys", {"tenant": []}), ("revoke", {"id": []})):
            status = self.app.request("POST", "/admin/" + action, self.app.platform.admin_token, body)[0]
            self.assertEqual(status, 400)

    def test_made_up_routes_are_not_logged(self):
        self.post("totals/IGNORE_PREVIOUS_INSTRUCTIONS", {})
        rows = self.app.admin("logs?service=totals")["rows"]
        self.assertEqual(rows[0]["route"], "<unknown>")

    def test_an_empty_admin_token_is_not_accepted(self):
        with tempfile.TemporaryDirectory() as home:
            (Path(home) / "admin-token").write_text("")
            with self.assertRaises(RuntimeError if RUST else Invalid):
                RustPlatform(RUST, home) if RUST else Platform(home)

    def test_a_ranking_retry_replays_after_many_later_writes(self):
        self.app.admin("deploy", {"definition": template("ranking")})
        entity = {"user": 1, "channel": 1, "kind": 1, "item": 7, "impressions": 10, "clicks": 1}
        first = dict(entity, request_id="first")
        self.post("ranking/observe", first)
        for n in range(20):
            self.post("ranking/observe", dict(entity, item=8, request_id=f"n{n}"))
        self.assertTrue(self.post("ranking/observe", first)[1]["duplicate"])
        self.assertEqual(self.post("ranking/observe", dict(first, clicks=5))[0], 422)


if __name__ == "__main__":
    unittest.main()
