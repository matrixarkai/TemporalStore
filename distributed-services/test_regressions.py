# SPDX-License-Identifier: Apache-2.0
"""Regressions from reviewing the Rust port: upgrades, quota, identifiers and health."""
import contextlib
import tempfile
import unittest

from test_platform import RUST, Running
from tsstudio.cli import template

COUNTER = {"name": "counter", "routes": [
    {"path": "/add", "key": "item", "args": {"n": {"min": 0, "max": 5}},
     "ops": [{"op": "increment", "amount": {"arg": "n"}}]}]}


class RegressionTests(unittest.TestCase):
    def setUp(self):
        self.home = tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        self.app = Running(self.home.name)
        self.addCleanup(lambda: self.app.close())
        self.app.admin("deploy", {"definition": COUNTER})
        self.key = self.app.key_for("acme")

    def post(self, path, body):
        return self.app.request("POST", "/v1/" + path, self.key, body)[:2]

    def test_a_refused_request_does_not_use_key_quota(self):
        self.app.admin("tenants", {"id": "acme", "max_keys": 1})
        self.assertEqual(self.post("counter/add", {"item": "a", "request_id": "1", "n": 0})[0], 400)
        self.assertEqual(self.post("counter/add", {"item": "b", "request_id": "2", "n": 1})[0], 200)

    def test_identifiers_that_reorder_text_are_refused(self):
        for hidden in ("a\u202eb", "a\u200bb", "a\u2028b", "a\xa0b"):
            status = self.post("counter/add", {"item": hidden, "request_id": "1", "n": 1})[0]
            self.assertEqual(status, 400, repr(hidden))

    def test_an_event_survives_a_metadata_failure_during_delivery(self):
        source = {"name": "source", "routes": [
            {"path": "/add", "key": "item", "args": {}, "ops": [{"op": "increment", "amount": 1}],
             "emit": "added"}]}
        self.app.admin("deploy", {"definition": source})
        self.app.admin("connect", {"source": "source", "event": "added", "target": "counter", "route": "/add",
                                   "mapping": {"item": "$key", "n": 1}})
        store = self.app.platform.metadata
        # The target cannot record its key, as when the database is briefly unwritable.
        store._run("CREATE TRIGGER broken BEFORE INSERT ON state_keys WHEN NEW.service='counter' "
                   "BEGIN SELECT RAISE(ABORT, 'broken'); END")
        self.assertEqual(self.post("source/add", {"item": "a", "request_id": "1"})[0], 200)
        with self.assertLogs("tsstudio", "ERROR") if not RUST else contextlib.nullcontext():
            self.app.platform.deliver_pending()
        store._run("DROP TRIGGER broken")
        store._run("UPDATE pending SET next_at=0")
        self.app.platform.deliver_pending()
        self.app.platform.deliver_pending()
        record = self.app.platform.engine.call("get", service="counter", tenant="acme", key="a")
        self.assertEqual(record["value"], 1)

    def test_suspended_tenants_do_not_degrade_health(self):
        self.app.platform.metadata._run("INSERT INTO pending(service, tenant, key, gen, blocked_since) "
                                        "VALUES('counter','acme','a',1,1)")
        self.assertEqual(self.app.admin("health")["status"], "degraded")
        self.app.admin("tenants", {"id": "acme", "status": "suspended"})
        self.assertEqual(self.app.admin("health")["status"], "ok")


@unittest.skipUnless(RUST, "set TSSTUDIO_SERVER to check upgrading from the Python server")
class UpgradeTests(unittest.TestCase):
    def test_retries_still_replay_after_moving_to_the_rust_server(self):
        import test_platform
        with tempfile.TemporaryDirectory() as home:
            entity = {"user": 1, "channel": 1, "kind": 1, "item": 7, "impressions": 10, "clicks": 1,
                      "request_id": "r\u00e9-1"}
            add = {"item": "caf\u00e9 \U0001f600", "request_id": "r\u00e9-2", "n": 2}

            test_platform.RUST = None
            try:
                old = Running(home)
            finally:
                test_platform.RUST = RUST
            old.admin("deploy", {"definition": COUNTER})
            old.admin("deploy", {"definition": template("ranking")})
            key = old.key_for("acme")
            for path, body in (("ranking/observe", entity), ("counter/add", add)):
                self.assertEqual(old.request("POST", "/v1/" + path, key, body)[0], 200)
            old.close()

            new = Running(home)
            try:
                for path, body in (("ranking/observe", entity), ("counter/add", add)):
                    status, reply, _ = new.request("POST", "/v1/" + path, key, body)
                    self.assertEqual((status, reply.get("duplicate")), (200, True), (path, reply))
            finally:
                new.close()


if __name__ == "__main__":
    unittest.main()