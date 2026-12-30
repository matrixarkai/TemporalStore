# SPDX-License-Identifier: Apache-2.0
"""Service definitions: the versioned contract between Studio, the gateway and the runtime."""
import hashlib
import json
import re

NAME = re.compile(r"[a-z][a-z0-9-]{0,29}")
PATH = re.compile(r"/[a-z][a-z0-9-]{0,29}")
IDENT = re.compile(r"[a-z][a-z0-9_]{0,29}")
RESERVED = {"request_id", "tenant"}
MAX_INT = 1_000_000_000
RECORD_OPS = ("reserve", "increment", "put", "limit")
SCORES = ("wilson", "ratio")


class Invalid(ValueError):
    """A definition or a request that breaks the contract. The message is safe to show."""


def _require(condition, message):
    if not condition:
        raise Invalid(message)


def _integer(value, low, high, what):
    _require(type(value) is int and low <= value <= high, f"{what} must be an integer from {low} to {high}")
    return value


def _fields(obj, required, optional, what):
    _require(isinstance(obj, dict), f"{what} must be an object")
    missing = [k for k in required if k not in obj]
    unknown = [k for k in obj if k not in required and k not in optional]
    _require(not missing, f"{what} is missing {', '.join(missing)}")
    _require(not unknown, f"{what} has unknown fields: {', '.join(map(str, unknown))}")


def _match(pattern, value, what):
    _require(isinstance(value, str) and pattern.fullmatch(value) is not None, f"invalid {what}: {value!r}")
    return value


def validate(definition):
    """Return a normalized copy of a definition, or raise Invalid."""
    _require(isinstance(definition, dict), "definition must be an object")
    kind = definition.get("kind", "record")
    if kind == "ranking":
        _fields(definition, ["name", "kind"], ["window_seconds", "top_k", "score"], "definition")
        score = definition.get("score", "wilson")
        _require(score in SCORES, f"score must be one of {', '.join(SCORES)}")
        return {
            "name": _match(NAME, definition["name"], "service name"),
            "kind": "ranking",
            "window_seconds": _integer(definition.get("window_seconds", 60), 1, 2_592_000, "window_seconds"),
            "top_k": _integer(definition.get("top_k", 3), 1, 100, "top_k"),
            "score": score,
        }
    _require(kind == "record", "kind must be record or ranking")
    _fields(definition, ["name", "routes"], ["kind", "initial", "dedup"], "definition")
    dedup = definition.get("dedup", {})
    _fields(dedup, [], ["max", "ttl_seconds"], "dedup")
    routes = definition["routes"]
    _require(isinstance(routes, list) and 1 <= len(routes) <= 16, "routes must list 1 to 16 routes")
    seen = set()
    result = []
    for route in routes:
        _fields(route, ["path", "key", "ops"], ["args", "emit"], "route")
        path = _match(PATH, route["path"], "route path")
        _require(path not in seen, f"duplicate route {path}")
        seen.add(path)
        key = _match(IDENT, route["key"], "key name")
        _require(key not in RESERVED, f"{key} is reserved")
        args = route.get("args", {})
        _require(isinstance(args, dict) and len(args) <= 8, "args must be an object with at most 8 entries")
        clean_args = {}
        for name, rule in args.items():
            _match(IDENT, name, "argument name")
            _require(name not in RESERVED and name != key, f"argument {name} is reserved")
            _fields(rule, [], ["min", "max", "default"], f"argument {name}")
            low = _integer(rule.get("min", 1), 0, MAX_INT, f"{name}.min")
            high = _integer(rule.get("max", 1_000_000), low, MAX_INT, f"{name}.max")
            clean_args[name] = {"min": low, "max": high}
            if "default" in rule:
                clean_args[name]["default"] = _integer(rule["default"], low, high, f"{name}.default")
        ops = route["ops"]
        _require(isinstance(ops, list) and 1 <= len(ops) <= 8, "ops must list 1 to 8 operations")
        clean_ops = []
        for op in ops:
            _require(isinstance(op, dict) and op.get("op") in RECORD_OPS,
                     f"op must be one of {', '.join(RECORD_OPS)}")
            extra = ["max", "window_seconds"] if op["op"] == "limit" else []
            _fields(op, ["op", "amount"] + extra, [], "operation")
            amount = op["amount"]
            if isinstance(amount, dict):
                _fields(amount, ["arg"], [], "amount")
                _require(isinstance(amount["arg"], str) and amount["arg"] in clean_args,
                         f"unknown argument {amount['arg']!r}")
                amount = {"arg": amount["arg"]}
            else:
                _integer(amount, 0 if op["op"] == "put" else 1, MAX_INT, "amount")
            clean = {"op": op["op"], "amount": amount}
            if op["op"] == "limit":
                clean["max"] = _integer(op["max"], 1, MAX_INT, "limit.max")
                clean["window_seconds"] = _integer(op["window_seconds"], 1, 2_592_000, "limit.window_seconds")
            clean_ops.append(clean)
        emit = route.get("emit")
        if emit is not None:
            _match(NAME, emit, "event name")
        result.append({"path": path, "key": key, "args": clean_args, "ops": clean_ops, "emit": emit})
    return {
        "name": _match(NAME, definition["name"], "service name"),
        "kind": "record",
        "initial": _integer(definition.get("initial", 0), 0, MAX_INT, "initial"),
        "dedup": {
            "max": _integer(dedup.get("max", 200), 1, 1000, "dedup.max"),
            "ttl_seconds": _integer(dedup.get("ttl_seconds", 86_400), 1, 2_592_000, "dedup.ttl_seconds"),
        },
        "routes": result,
    }


def check_text(value, what):
    """Customer-supplied identifiers: non-empty, bounded, printable."""
    _require(isinstance(value, str) and 0 < len(value) <= 128 and value.strip() != "" and value.isprintable(),
             f"{what} must be 1 to 128 printable characters")
    return value


def plan(route, body):
    """Turn a request body into (key, request_id, operations, fingerprint).

    The fingerprint covers what the caller sent, not the definition, so a retry that
    straddles a compatible deployment still replays its original receipt. The body is
    validated first, so after a breaking deployment an old retry is rejected instead.
    """
    _require(isinstance(body, dict), "body must be a JSON object")
    key_name = route["key"]
    allowed = {key_name, "request_id", *route["args"]}
    unknown = [k for k in body if k not in allowed]
    _require(not unknown, f"unknown fields: {', '.join(map(str, unknown))}")
    key = check_text(body.get(key_name), key_name)
    request_id = check_text(body.get("request_id"), "request_id")
    values = {}
    for name, rule in route["args"].items():
        value = body.get(name, rule.get("default"))
        _require(value is not None, f"{name} is required")
        values[name] = _integer(value, rule["min"], rule["max"], name)
    ops = []
    for op in route["ops"]:
        amount = op["amount"]
        if isinstance(amount, dict):
            amount = values[amount["arg"]]
        clean = {"op": op["op"], "amount": amount}
        if op["op"] == "limit":
            clean.update(max=op["max"], window_ms=op["window_seconds"] * 1000)
        ops.append(clean)
    sent = {k: v for k, v in body.items() if k != "request_id"}
    canonical = json.dumps([route["path"], sent], sort_keys=True, separators=(",", ":"))
    return key, request_id, ops, hashlib.sha256(canonical.encode()).hexdigest()
