# SPDX-License-Identifier: Apache-2.0
"""What a deployment would change, and a service as a graph of nodes and edges."""

COMPATIBLE, BEHAVIOR, BREAKING, REFUSED = "compatible", "behavior_change", "breaking", "refused"
_ORDER = (COMPATIBLE, BEHAVIOR, BREAKING, REFUSED)


def compare(old, new):
    """Compare two normalized definitions. `old` is None for a new service."""
    changes = []

    def note(level, text):
        changes.append({"level": level, "text": text})

    if old is None:
        note(COMPATIBLE, "new service")
    elif old["kind"] != new["kind"]:
        note(REFUSED, "the service kind changes, which changes how data is stored")
    elif new["kind"] == "ranking":
        for field in ("window_seconds", "top_k", "score"):
            if old[field] != new[field]:
                note(BEHAVIOR, f"{field}: {old[field]} to {new[field]}")
    else:
        if old["initial"] != new["initial"]:
            note(BEHAVIOR, f"initial value for new keys: {old['initial']} to {new['initial']}")
        if old["dedup"] != new["dedup"]:
            note(BEHAVIOR, "receipt retention changes; a late retry may apply twice if it shrinks")
        _routes(old["routes"], new["routes"], note)
    verdict = max((c["level"] for c in changes), key=_ORDER.index, default=COMPATIBLE)
    return {"verdict": verdict, "changes": changes}


def _routes(old, new, note):
    before = {r["path"]: r for r in old}
    after = {r["path"]: r for r in new}
    for path in before.keys() - after.keys():
        note(BREAKING, f"route {path} is removed")
    for path in after.keys() - before.keys():
        note(COMPATIBLE, f"route {path} is added")
    for path in before.keys() & after.keys():
        a, b = before[path], after[path]
        if a["key"] != b["key"]:
            note(REFUSED, f"{path}: the key changes from {a['key']} to {b['key']}, which changes where data lives")
        for name in a["args"].keys() - b["args"].keys():
            note(BREAKING, f"{path}: argument {name} is removed")
        for name, rule in b["args"].items():
            previous = a["args"].get(name)
            if previous is None:
                level = COMPATIBLE if "default" in rule else BREAKING
                note(level, f"{path}: argument {name} is added{'' if 'default' in rule else ' and required'}")
                continue
            if rule["min"] > previous["min"] or rule["max"] < previous["max"]:
                note(BREAKING, f"{path}: argument {name} accepts a narrower range")
            elif (rule["min"], rule["max"]) != (previous["min"], previous["max"]):
                note(COMPATIBLE, f"{path}: argument {name} accepts a wider range")
            if "default" in previous and "default" not in rule:
                note(BREAKING, f"{path}: argument {name} is now required")
            elif previous.get("default") != rule.get("default"):
                note(BEHAVIOR, f"{path}: default of {name} changes")
        if a["ops"] != b["ops"]:
            note(BEHAVIOR, f"{path}: operations change")
        if a["emit"] != b["emit"]:
            note(BEHAVIOR, f"{path}: emitted event changes from {a['emit']} to {b['emit']}")


def platform_graph(services, links):
    """Every deployed service as a block with its ports, and the links between them."""
    blocks = []
    for service in services:
        definition = service["definition"]
        if definition["kind"] == "ranking":
            routes = [{"path": p, "emit": None} for p in ("/observe", "/rank")]
        else:
            routes = [{"path": r["path"], "emit": r["emit"], "key": r["key"], "args": r["args"]}
                      for r in definition["routes"]]
        blocks.append({"id": service["name"], "kind": definition["kind"], "version": service["version"],
                       "routes": routes, "events": sorted({r["emit"] for r in routes if r["emit"]})})
    keys = ("id", "source", "event", "target", "route", "mapping")
    return {"blocks": blocks, "links": [{k: link[k] for k in keys} for link in links]}


def graph(definition):
    """Nodes and edges for one service. Every edge is declared by the definition."""
    name = definition["name"]
    nodes = [{"id": "caller", "type": "caller", "label": "tenant API key"}]
    edges = []

    def node(identifier, kind, label):
        if not any(n["id"] == identifier for n in nodes):
            nodes.append({"id": identifier, "type": kind, "label": label})
        return identifier

    def edge(source, target, label):
        edges.append({"from": source, "to": target, "label": label})

    if definition["kind"] == "ranking":
        state = node(f"state:{name}", "window", f"{definition['window_seconds']} s window")
        for path, label in (("/observe", "append"), ("/rank", f"top {definition['top_k']} by {definition['score']}")):
            route = node(f"route:{path}", "route", f"POST {path}")
            edge("caller", route, "calls")
            edge(route, state, label)
    else:
        for item in definition["routes"]:
            route = node(f"route:{item['path']}", "route", f"POST {item['path']}")
            # Routes of one service share state by key value, whatever the argument is called.
            state = node(f"state:{name}", "state", f"{name} by tenant and key")
            edge("caller", route, "calls")
            operations = ", ".join(
                f"{op['op']} {op['amount']['arg'] if isinstance(op['amount'], dict) else op['amount']}"
                for op in item["ops"])
            edge(route, state, operations)
            if item["emit"]:
                event = node(f"event:{item['emit']}", "event", item["emit"])
                edge(state, event, "emits")
    return {"service": name, "nodes": nodes, "edges": edges}
