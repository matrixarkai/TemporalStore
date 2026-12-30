# SPDX-License-Identifier: Apache-2.0
"""Links wire one block's event to another block's route, inside one tenant.

Delivery reads the source record's outbox, calls the target with a request_id derived
from the event, and only then removes the event. A repeated delivery therefore replays
the target's receipt, as long as that receipt is still retained: at least once, and
applied once within the target's dedup window.
"""
import hashlib
import json
import logging

from .definition import Invalid, check_text

RETRY = (429, 503)
log = logging.getLogger("tsstudio")


def check(link, services):
    """Return why this link cannot work against these definitions, or None.

    `services` maps a service name to its active definition. `link["mapping"]` gives each
    field of the target request: "$key" is the source record's key, anything else is literal.
    """
    source, target = services.get(link["source"]), services.get(link["target"])
    if source is None or target is None:
        return "both services must be deployed"
    if source["kind"] != "record" or target["kind"] != "record":
        return "only record services can be linked"
    if not any(r["emit"] == link["event"] for r in source["routes"]):
        return f"{link['source']} does not emit {link['event']}"
    route = next((r for r in target["routes"] if r["path"] == link["route"]), None)
    if route is None:
        return f"{link['target']} has no route {link['route']}"
    mapping = link["mapping"]
    if not isinstance(mapping, dict):
        return "mapping must be an object"
    unknown = [k for k in mapping if k != route["key"] and k not in route["args"]]
    if unknown:
        return f"mapping has fields the route does not take: {', '.join(map(str, unknown))}"
    key = mapping.get(route["key"])
    try:
        if key != "$key":
            check_text(key, route["key"])
    except Invalid as problem:
        return str(problem)
    for name, rule in route["args"].items():
        value = mapping.get(name, rule.get("default"))
        if type(value) is not int or not rule["min"] <= value <= rule["max"]:
            return f"mapping needs {name} as an integer from {rule['min']} to {rule['max']}"
    for op in route["ops"]:
        if op["op"] == "limit":
            amount = op["amount"]
            if isinstance(amount, dict):
                amount = mapping.get(amount["arg"], route["args"][amount["arg"]].get("default"))
            if amount > op["max"]:
                return f"each delivery would ask for {amount}, above the route limit of {op['max']}"
    return None


def has_cycle(links):
    """Events must not be able to travel in a circle."""
    targets = {}
    for link in links:
        targets.setdefault(link["source"], set()).add(link["target"])
    done, active = set(), set()

    def visit(name):
        if name in active:
            return True
        if name in done:
            return False
        active.add(name)
        found = any(visit(n) for n in targets.get(name, ()))
        active.discard(name)
        done.add(name)
        return found

    return any(visit(name) for name in targets)


def deliver(platform):
    """Deliver every pending event that can be delivered now. Returns how many were handled."""
    handled = 0
    for mark in platform.metadata.pending():
        try:
            handled += _deliver_record(platform, mark)
        except Exception:  # one unreadable record must not stop everyone else's deliveries
            log.exception("delivery failed for one record of %s", mark["service"])
            platform.metadata.defer(mark)
    return handled


def _deliver_record(platform, mark):
    """Each link keeps its own position in the outbox, so a blocked link does not hold back
    the others. An event leaves the outbox once every link has passed it."""
    metadata, handled = platform.metadata, 0
    service, tenant, key = mark["service"], mark["tenant"], mark["key"]
    events = platform.engine.call("get", service=service, tenant=tenant, key=key).get("events", [])
    # Read after the events: a link added in between must not miss one of them.
    links = metadata.links(service)
    cursors = metadata.cursors(tenant, key)
    blocked, passed = False, events[-1]["seq"] if events else 0
    for link in links:
        start = done = cursors.get(link["id"], 0)
        for event in events:
            if event["seq"] <= done:
                continue
            if link["event"] == event["name"] and event["at_ms"] >= int(link["created_at"] * 1000):
                source = json.dumps([link["id"], tenant, service, key, event["seq"], event["at_ms"]])
                request_id = "evt_" + hashlib.sha256(source.encode()).hexdigest()[:32]
                body = {k: key if v == "$key" else v for k, v in link["mapping"].items()}
                body["request_id"] = request_id
                status, result = platform.run(tenant, link["target"], link["route"], body, delivery=True,
                                              trace=event.get("trace"), link_id=link["id"])
                if status in RETRY:
                    blocked = True
                    # Show that it is stuck: once per write to the record, not once per retry.
                    if not mark["delay"]:
                        metadata.delivered(link["id"], tenant, key, status)
                    break
                if not result.get("duplicate"):
                    metadata.delivered(link["id"], tenant, key, status)
                    handled += 1
            done = event["seq"]
        if done != start:
            metadata.set_cursor(link["id"], tenant, key, done)
        passed = min(passed, done)
    if events and passed >= events[0]["seq"]:
        platform.engine.call("ack", service=service, tenant=tenant, key=key, upto=passed)
    if blocked:
        metadata.defer(mark)
    else:
        metadata.unblocked(mark)
        metadata.clear_pending(mark)
    return handled
