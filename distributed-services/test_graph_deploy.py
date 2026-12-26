# SPDX-License-Identifier: Apache-2.0
"""Whole-graph plan and apply. Only the Rust server has it: set TSSTUDIO_SERVER."""
import unittest

from test_platform import RUST, Running
from test_tenancy import LEDGER, TOTALS, Base

WIRE = {"source": "ledger", "event": "counted", "target": "totals", "route": "/add",
        "mapping": {"bucket": "all"}}
ECHO = dict(TOTALS, routes=[dict(TOTALS["routes"][0], emit="added")])
AUDIT = dict(TOTALS, name="audit-log")


@unittest.skipUnless(RUST, "graph deploy exists only in the Rust server")
class GraphDeployTests(Base):
    def document(self):
        return self.app.admin("graph-document")

    def plan(self, links, services=(), base=None):
        return self.app.admin("graph-plan", {"base_revision": base or self.document()["revision"],
                                             "services": list(services), "links": links})

    def apply(self, plan, **extra):
        return self.app.admin("graph-apply", dict(extra, plan_id=plan["plan_id"]))

    def refused(self, call, *args, **kwargs):
        with self.assertRaises(AssertionError) as caught:
            call(*args, **kwargs)
        status, body = caught.exception.args[0]
        return status, body["error"]["message"]

    def pause_delivery(self):
        self.app.platform._stopping = True

    def versions(self):
        return {s["name"]: s["version"] for s in self.app.admin("overview")["services"]}

    def test_a_new_service_and_its_link_arrive_together(self):
        plan = self.plan([WIRE, dict(WIRE, target="audit-log")], [AUDIT])
        self.assertEqual(plan["verdict"], "compatible")
        self.assertNotIn("audit-log", self.versions())  # planning changes nothing
        self.assertEqual(self.document()["links"], [])
        self.apply(plan)
        self.post("ledger/count", {"item": "a", "request_id": "1"})
        self.app.platform.deliver_pending()
        for name in ("totals", "audit-log"):
            self.assertEqual(self.value(name, "acme", "all")["value"], 1)

    def test_a_document_read_back_changes_nothing(self):
        self.apply(self.plan([WIRE]))
        before = self.document()
        plan = self.plan(before["links"], before["services"])
        self.assertEqual((plan["verdict"], plan["changes"]), ("compatible", []))
        self.assertEqual(self.apply(plan)["revision"], before["revision"])
        self.assertEqual(self.versions()["totals"], 1)

    def test_a_kept_link_keeps_its_id_and_undelivered_events(self):
        self.apply(self.plan([WIRE]))
        first = self.document()["links"][0]["id"]
        self.pause_delivery()
        self.post("ledger/count", {"item": "a", "request_id": "1"})
        plan = self.plan([dict(WIRE, mapping={"bucket": "other"})], [ECHO])
        self.assertEqual(plan["verdict"], "behavior_change")
        self.apply(plan)
        self.assertEqual(self.document()["links"][0]["id"], first)
        self.app.platform.deliver_pending()
        self.assertEqual(self.value("totals", "acme", "other")["value"], 1)

    def test_an_event_already_delivered_is_not_delivered_again(self):
        self.apply(self.plan([WIRE]))
        self.post("ledger/count", {"item": "a", "request_id": "1"})
        self.app.platform.deliver_pending()
        self.apply(self.plan([dict(WIRE, mapping={"bucket": "other"})]))
        self.app.platform.deliver_pending()
        self.assertFalse(self.value("totals", "acme", "other")["exists"])

    def test_a_failure_part_way_leaves_the_old_graph_whole(self):
        before = self.document()
        plan = self.plan([WIRE], [ECHO, AUDIT])
        self.app.platform.metadata._run(
            "CREATE TRIGGER fail_link BEFORE INSERT ON links BEGIN SELECT RAISE(ABORT, 'injected'); END")
        self.assertEqual(self.refused(self.apply, plan)[0], 500)
        self.assertEqual(self.document(), before)
        self.assertNotIn("audit-log", self.versions())
        self.app.platform.metadata._run("DROP TRIGGER fail_link")
        self.apply(plan)  # the same plan still applies
        self.assertEqual((self.versions()["totals"], self.versions()["audit-log"]), (2, 1))

    def test_a_plan_survives_a_restart(self):
        plan = self.plan([WIRE])
        self.app.close()
        self.app = Running(self.home.name)
        self.addCleanup(self.app.close)
        applied = self.apply(plan)
        self.assertEqual(self.apply(plan), applied)  # a lost reply can be retried
        self.assertEqual(len(self.document()["links"]), 1)

    def test_a_change_made_another_way_makes_a_plan_stale(self):
        base = self.document()["revision"]
        plan = self.plan([WIRE])
        self.app.admin("deploy", {"definition": ECHO})
        self.assertIn("plan again", self.refused(self.apply, plan)[1])
        self.assertIn("live revision", self.refused(self.plan, [WIRE], base=base)[1])
        self.assertEqual(self.document()["links"], [])

    def test_removing_a_link_must_be_allowed(self):
        self.apply(self.plan([WIRE]))
        plan = self.plan([])
        self.assertEqual(plan["verdict"], "breaking")
        self.assertIn("undelivered events", self.refused(self.apply, plan)[1])
        self.assertEqual(len(self.document()["links"]), 1)
        self.apply(plan, allow_breaking=True)
        self.assertEqual(self.document()["links"], [])

    def test_links_must_be_listed(self):
        body = {"base_revision": self.document()["revision"]}
        self.assertIn("links", self.refused(self.app.admin, "graph-plan", body)[1])

    def test_graphs_that_cannot_work_are_refused(self):
        silent = dict(LEDGER, routes=[dict(LEDGER["routes"][0], emit=None)])
        back = {"source": "totals", "event": "added", "target": "ledger", "route": "/count"}
        for links, services, word in (
                ([WIRE], [silent], "does not emit"),
                ([WIRE, back], [ECHO], "circle"),
                ([WIRE, WIRE], [], "twice"),
                ([WIRE], [AUDIT, AUDIT], "twice"),
                ([dict(WIRE, target="nowhere")], [], "deployed")):
            self.assertIn(word, self.refused(self.plan, links, services)[1])

    def test_a_changed_key_is_refused_even_when_breaking_is_allowed(self):
        moved = dict(TOTALS, routes=[dict(TOTALS["routes"][0], key="other")])
        plan = self.plan([], [moved, AUDIT])
        self.assertEqual(plan["verdict"], "refused")
        self.assertIn("new name", self.refused(self.apply, plan, allow_breaking=True)[1])
        self.assertNotIn("audit-log", self.versions())

    def test_management_roles_and_audit(self):
        def token(role):
            return self.app.request("POST", "/manage/v1/tokens", self.app.platform.admin_token,
                                    {"name": role, "role": role})[1]["secret"]

        viewer, operator = token("viewer"), token("operator")
        status, live, _ = self.app.request("GET", "/manage/v1/deployment", viewer)
        self.assertEqual(status, 200)
        body = {"base_revision": live["revision"], "links": [WIRE]}
        status, plan, _ = self.app.request("POST", "/manage/v1/deployment/plan", viewer, body)
        self.assertEqual(status, 200)
        send = {"plan_id": plan["plan_id"]}
        self.assertEqual(self.app.request("POST", "/manage/v1/deployment/apply", viewer, send)[0], 403)
        self.assertEqual(self.app.request("POST", "/manage/v1/deployment/apply", operator, send)[0], 200)
        entries = self.app.request("GET", "/manage/v1/audit", viewer)[1]["entries"]
        applied = [e for e in entries if e["action"] == "graph.apply"]
        self.assertIn("operator", str(applied))


if __name__ == "__main__":
    unittest.main()
