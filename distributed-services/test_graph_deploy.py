# SPDX-License-Identifier: Apache-2.0
"""Whole-graph plan and apply. Only the Rust server has it: set TSSTUDIO_SERVER."""
import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from test_platform import RUST, Running
from test_tenancy import LEDGER, TOTALS, Base

WIRE = {"source": "ledger", "event": "counted", "target": "totals", "route": "/add",
        "mapping": {"bucket": "all"}}
ECHO = dict(TOTALS, routes=[dict(TOTALS["routes"][0], emit="added")])
AUDIT = dict(TOTALS, name="audit-log")


def node(name, block, *uses):
    return {"name": name, "block": block, "uses": list(uses)}


META = node("meta", "metaserver")
RAFT = node("raft", "matrixraft")
DATA = [node(f"data-{i}", "datanode", "meta", "raft") for i in (1, 2, 3)]
CLUSTER = [META, RAFT, *DATA, node("edge", "proxy", "meta", "data-1", "data-2", "data-3")]


@unittest.skipUnless(RUST, "graph deploy exists only in the Rust server")
class GraphDeployTests(Base):
    def plan_nodes(self, nodes):
        live = self.document()
        return self.app.admin("graph-plan", {"base_revision": live["revision"], "links": live["links"],
                                             "infrastructure": nodes})

    def test_infrastructure_is_refused_until_its_wiring_is_complete(self):
        for nodes, words in [([node("edge", "proxy")], "needs metadata"),
                             ([META, node("d", "datanode", "ghost")], "there is no block ghost"),
                             ([META, node("d", "datanode", "meta"), node("m", "metaserver", "d")], "cannot use"),
                             ([META, RAFT, DATA[0]], "at least 3"),
                             ([node("a b", "metaserver")], "lower-case")]:
            self.assertIn(words, self.refused(self.plan_nodes, nodes)[1])

    def test_applied_infrastructure_reads_back_and_leaving_it_out_keeps_it(self):
        self.apply(self.plan_nodes(CLUSTER))
        names = [n["name"] for n in self.document()["infrastructure"]]
        self.assertEqual(names, sorted(n["name"] for n in CLUSTER))
        self.apply(self.plan([WIRE]))
        self.assertEqual(len(self.document()["infrastructure"]), len(CLUSTER))
        emptied = self.plan_nodes([])
        self.assertEqual(emptied["verdict"], "breaking")
        self.assertIn("allow breaking", self.refused(self.apply, emptied)[1])

    def test_generated_files_cover_the_applied_graph(self):
        self.apply(self.plan([WIRE]))
        self.apply(self.plan_nodes(CLUSTER + [node("store", "ceph")]))
        made = self.app.admin("graph-files")
        files = made["files"]
        self.assertEqual([s["name"] for s in made["skipped"]], ["store"])
        starts = [line.split()[1] for line in files["launch.sh"].splitlines() if line.startswith("start ")
                  and not line.startswith("start()")]
        self.assertEqual(starts, ["meta", "data-1", "data-2", "data-3", "edge"])
        self.assertIn("TS_RAFT_NODES=1=127.0.0.1:17002,2=127.0.0.1:17102,3=127.0.0.1:17202", files["launch.sh"])
        ports = re.findall(r"(?:BIND_ADDR=127\.0\.0\.1:)(\d+)", files["launch.sh"])
        self.assertEqual(len(ports), len(set(ports)), "two processes would bind the same port")
        board = json.loads(files["grafana/dashboards/studio-graph.json"])
        titles = [p["title"] for p in board["panels"]]
        self.assertIn("ledger: p99 latency", titles)
        self.assertIn("wire ledger.counted to totals/add", titles)
        self.assertIn("edge up", titles)
        self.assertIn("job_name: data-2", files["prometheus.yml"])

    def test_open_source_blocks_start_as_containers(self):
        self.apply(self.plan_nodes([node("cache", "redis"), node("log", "kafka")]))
        files = self.app.admin("graph-files")["files"]
        self.assertIn("container cache 6379 6379 tcp redis:7.2-alpine", files["launch.sh"])
        self.assertIn("container log 9092 9092 tcp apache/kafka:3.8.0", files["launch.sh"])
        self.assertIn("docker rm -f studio-cache studio-log", files["launch.sh"])
        self.assertNotIn("job_name: cache", files["prometheus.yml"])  # it has no metrics endpoint
        second = [node("log", "kafka"), node("log-2", "kafka")]
        self.assertIn("at most 1", self.refused(self.plan_nodes, second)[1])

    def test_an_operator_can_add_a_block_with_a_file(self):
        manifest = {"block": "valkey", "title": "Valkey", "kind": "external", "provides": "redis",
                    "image": "valkey/valkey:8-alpine", "port": 6379, "container_port": 6379,
                    "health": "tcp", "env": {"VALKEY_EXTRA_FLAGS": "--appendonly"}, "runnable": True}
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "valkey.json").write_text(json.dumps(manifest))
            with mock.patch.dict(os.environ, TSSTUDIO_BLOCKS=directory):
                self.app.close()
                self.app = Running(self.home.name)
                self.addCleanup(self.app.close)
            blocks = self.app.admin("blocks")["blocks"]
            self.assertIn("valkey", [b["block"] for b in blocks])
            # The canvas reads both lists of every block, written in its manifest or not.
            self.assertTrue(all(isinstance(b[key], list) for b in blocks for key in ("requires", "accepts")))
            # Both want 6379, so the second takes the next port.
            self.apply(self.plan_nodes([node("a", "redis"), node("b", "valkey")]))
            script = self.app.admin("graph-files")["files"]["launch.sh"]
        self.assertIn("container b 6380 6379 tcp valkey/valkey:8-alpine VALKEY_EXTRA_FLAGS=--appendonly", script)

    def test_a_replicated_metaserver_is_wired_to_all_its_copies(self):
        meta = dict(node("meta", "metaserver", "raft"), count=3)
        self.apply(self.plan_nodes([node("raft", "meta-raft"), meta, node("data", "datanode", "meta")]))
        script = self.app.admin("graph-files")["files"]["launch.sh"]
        lines = {line.split()[1]: line for line in script.splitlines()
                 if line.startswith("start ") and not line.startswith("start()")}
        copies = "127.0.0.1:17010,127.0.0.1:17110,127.0.0.1:17210"
        for number in (1, 2, 3):
            self.assertIn(f"TS_META_RAFT_NODE_ID={number}", lines[f"meta-{number}"])
        self.assertIn("TS_META_RAFT_NODES=1=127.0.0.1:17010,2=127.0.0.1:17110,3=127.0.0.1:17210", lines["meta-2"])
        self.assertIn(f"TS_META_HTTP_ENDPOINTS={copies}", lines["data"])
        self.assertNotIn("TS_META_GRPC_TARGET", lines["data"])  # one gRPC target could not follow the leader
        one = [node("raft", "meta-raft"), node("meta", "metaserver", "raft")]
        self.assertIn("at least 3", self.refused(self.plan_nodes, one)[1])
        bare = [dict(node("meta", "metaserver"), count=3)]
        self.assertIn("at most 1", self.refused(self.plan_nodes, bare)[1])

    def test_data_needs_its_modules_and_something_that_holds_it(self):
        meta, raft = node("meta", "metaserver"), node("raft", "matrixraft")
        data = [node(f"d{i}", "datanode", "meta", "raft") for i in (1, 2, 3)]
        shard = node("orders", "temporalstore-shard", "meta", "raft")
        self.assertIn("needs replication", self.refused(
            self.plan_nodes, [meta, node("d", "datanode", "meta"), node("orders", "temporalstore-shard", "meta")])[1])
        early = dict(shard, name="a-orders")  # checked before the raft group's size
        self.assertIn("nothing in the graph holds", self.refused(self.plan_nodes, [meta, raft, early])[1])
        # The data block is not one of the three copies the raft group needs.
        self.assertIn("at least 3", self.refused(self.plan_nodes, [meta, raft, *data[:2], shard])[1])
        for extra, words in [(dict(shard, count=2), "only a service"),
                             (dict(shard, settings={"max-down": "two"}), "takes a value like"),
                             (dict(shard, settings={"colour": 1}), "no setting")]:
            self.assertIn(words, self.refused(self.plan_nodes, [meta, raft, *data, extra])[1])
        self.apply(self.plan_nodes([meta, raft, *data, dict(shard, settings={"max-down": 2})]))
        made = self.app.admin("graph-files")
        self.assertEqual(made["skipped"], [])
        self.assertNotIn("start orders", made["files"]["launch.sh"])  # data is not started

    def test_a_plan_says_what_each_change_costs(self):
        graph = [node("meta", "metaserver"), node("data", "datanode", "meta")]
        costs = {c["text"]: c.get("cost") for c in self.plan_nodes(graph)["changes"]}
        self.assertEqual(costs, {"data: new block": "starts 1 process", "meta: new block": "starts 1 process"})
        self.apply(self.plan_nodes(graph))
        changed = [graph[0], dict(graph[1], count=3)]
        self.assertEqual([c["cost"] for c in self.plan_nodes(changed)["changes"]], ["restarts 3 processes"])
        self.assertEqual([c["cost"] for c in self.plan_nodes(graph[:1])["changes"]], ["stops 1 process"])

    def test_a_plan_fills_in_every_value(self):
        meta = dict(node("meta", "metaserver"), settings={"stale-after-ms": 5000})
        values = self.plan_nodes([meta, node("data", "datanode", "meta")])["values"]
        self.assertEqual(values["meta"], {"stale-after-ms": 5000, "auto-rebalance": True})
        self.assertNotIn("data", values)  # a block with no settings has nothing to fill

    def test_wire_counts_are_exported_as_metrics(self):
        self.apply(self.plan([WIRE]))
        self.post("ledger/count", {"item": "a", "request_id": "1"})
        self.app.platform.deliver_pending()
        link = self.document()["links"][0]["id"]
        text = self.app.request("GET", "/admin/metrics", self.app.platform.admin_token)[1].decode()
        self.assertIn(f'tsstudio_link_delivered{{link="{link}"}} 1', text)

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


class GraphSettingsTest(unittest.TestCase):
    """A node writes only what it changes; copies stand in for repeated entries."""

    def setUp(self):
        self.home = tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        self.app = Running(self.home.name)
        self.addCleanup(self.app.close)
        if not os.environ.get("TSSTUDIO_SERVER"):
            self.skipTest("infrastructure blocks are in the Rust server")

    def plan(self, infrastructure):
        live = self.app.admin("graph-document")
        return self.app.admin("graph-plan", {"base_revision": live["revision"], "links": [],
                                             "infrastructure": infrastructure})

    def test_copies_and_settings_reach_the_launch_file(self):
        graph = [node("meta", "metaserver"), node("raft", "matrixraft"), node("cache", "matrixcache"),
                 dict(node("data", "datanode", "meta", "raft", "cache"), count=3),
                 dict(node("edge", "proxy", "meta", "data"), settings={"max-retries": 2})]
        graph[1]["settings"] = {"heartbeat-ms": 250}
        graph[2]["settings"] = {"memory-bytes": 2097152}
        self.app.admin("graph-apply", {"plan_id": self.plan(graph)["plan_id"]})
        script = self.app.admin("graph-files")["files"]["launch.sh"]
        lines = [line for line in script.splitlines() if line.startswith("start data-")]
        self.assertEqual([line.split()[1] for line in lines], ["data-1", "data-2", "data-3"])
        for line in lines:
            self.assertIn("TS_RAFT_HEARTBEAT_INTERVAL_MS=250", line)
            self.assertEqual(line.count("TS_CACHE_MEMORY_BYTES="), 1)
            self.assertIn("TS_CACHE_MEMORY_BYTES=2097152", line)
        self.assertIn("TS_PROXY_MAX_RETRIES=2", script)
        self.assertNotIn("TS_PROXY_IO_TIMEOUT_MS", script)  # an unchanged setting is not written

    def test_values_that_do_not_fit_are_refused(self):
        meta = node("meta", "metaserver")
        for bad, word in ((dict(meta, settings={"nope": 1}), "no setting"),
                          (dict(meta, settings={"stale-after-ms": 1}), "from 1000"),
                          (dict(meta, settings={"auto-rebalance": "yes"}), "true or false"),
                          (dict(meta, count=2), "at most 1"),
                          (dict(meta, count=0), "count is"),
                          (dict(meta, replicas=2), "unknown field")):
            with self.assertRaises(Exception) as caught:
                self.plan([bad])
            self.assertIn(word, str(caught.exception))

    def test_arguments_secrets_and_the_address_a_block_asks_for(self):
        graph = [dict(node("store", "redis"), settings={"max-memory": "64MiB", "eviction": "allkeys-lru",
                                                        "password": "STORE_PASSWORD"}),
                 dict(node("watch", "redis-exporter", "store"), settings={"password": "STORE_PASSWORD"})]
        self.app.admin("graph-apply", {"plan_id": self.plan(graph)["plan_id"]})
        script = self.app.admin("graph-files")["files"]["launch.sh"]
        lines = {line.split()[1]: line for line in script.splitlines() if line.startswith("container ")
                 and not line.startswith("container()")}
        self.assertIn("-- --maxmemory 67108864 --maxmemory-policy allkeys-lru --requirepass "
                      '"${STORE_PASSWORD:?set STORE_PASSWORD}"', lines["store"])
        # Two containers meet by name on a shared network, on the port inside the container.
        self.assertIn("REDIS_ADDR=redis://studio-store:6379", lines["watch"])
        self.assertIn('REDIS_PASSWORD="${STORE_PASSWORD:?set STORE_PASSWORD}"', lines["watch"])
        self.assertIn("docker network create studio", script)
        self.assertIn("docker network rm studio", script)
        self.assertIn("{{.State.Running}}", script)  # an open port alone does not mean it started

    def test_a_secret_is_named_not_written(self):
        with self.assertRaises(Exception) as caught:
            self.plan([dict(node("store", "redis"), settings={"password": "hunter2"})])
        self.assertIn("name of an environment variable", str(caught.exception))

    HOSTS = [{"name": name, "address": f"10.0.0.{at}", "zone": f"z{at}"} for at, name in enumerate("abc", 1)]
    CLUSTER = [node("meta", "metaserver"), node("raft", "matrixraft"),
               dict(node("data", "datanode", "meta", "raft"), count=3)]

    def plan_on(self, hosts, infrastructure):
        live = self.app.admin("graph-document")
        return self.app.admin("graph-plan", {"base_revision": live["revision"], "links": [],
                                             "hosts": hosts, "infrastructure": infrastructure})

    def test_copies_spread_across_zones_and_each_host_gets_a_script(self):
        plan = self.plan_on(self.HOSTS, self.CLUSTER)
        placed = {row["name"]: row["zone"] for row in plan["placement"] if row["node"] == "data"}
        self.assertEqual(sorted(placed.values()), ["z1", "z2", "z3"])
        self.assertEqual(plan["findings"], [])
        self.app.admin("graph-apply", {"plan_id": plan["plan_id"]})
        self.assertEqual(self.app.admin("graph-document")["hosts"], self.HOSTS)
        files = self.app.admin("graph-files")["files"]
        self.assertNotIn("launch.sh", files)
        script = files["launch-b.sh"]
        self.assertIn("HOST=10.0.0.2", script)
        self.assertIn("set the same RAFT_TOKEN on every host", script)
        self.assertIn("need meta 10.0.0.1 ", script)  # started elsewhere, waited for here
        self.assertEqual(len([line for line in script.splitlines() if line.startswith("start data-")]), 1)
        self.assertIn("1=10.0.0.", script)  # members are told each other's host
        self.assertIn("zone: z2", files["prometheus.yml"])

    def test_a_group_that_one_zone_would_stop_is_reported(self):
        crowded = [dict(self.HOSTS[0]), dict(self.HOSTS[1], zone="z1"), self.HOSTS[2]]
        plan = self.plan_on(crowded, self.CLUSTER)
        self.assertEqual(plan["findings"], ["raft: losing zone z1 takes 2 of 3 members, so writes stop"])

    def test_moving_a_copy_must_be_allowed(self):
        self.app.admin("graph-apply", {"plan_id": self.plan_on(self.HOSTS, self.CLUSTER)["plan_id"]})
        pinned = [dict(self.CLUSTER[0], hosts=["c"])] + self.CLUSTER[1:]
        plan = self.plan_on(self.HOSTS, pinned)
        self.assertEqual(plan["verdict"], "breaking")
        self.assertIn("meta moves from a to c; its files do not move with it",
                      [change["text"] for change in plan["changes"]])
        with self.assertRaises(Exception):
            self.app.admin("graph-apply", {"plan_id": plan["plan_id"]})

    def test_hosts_that_cannot_be_used_are_refused(self):
        for hosts, nodes, word in (
                ([{"name": "a", "address": "8.8.8.8"}], self.CLUSTER, "private"),
                (self.HOSTS, [dict(self.CLUSTER[0], hosts=["d"])], "no host d"),
                (self.HOSTS, self.CLUSTER[:1] + [dict(self.CLUSTER[1], hosts=["a"])] + self.CLUSTER[2:], "option")):
            with self.assertRaises(Exception) as caught:
                self.plan_on(hosts, nodes)
            self.assertIn(word, str(caught.exception))


if __name__ == "__main__":
    unittest.main()
