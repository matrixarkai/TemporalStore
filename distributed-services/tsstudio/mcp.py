# SPDX-License-Identifier: Apache-2.0
"""MCP developer server over stdio, built on the local admin API.

Read-only unless started with --allow-write. It offers no free-form query and no tool
that returns keys or secrets. Customer identifiers in logs are masked, because text a
customer chose must not reach an agent as if it were trusted.

This speaks the initialize handshake that current clients use. The stateless
2026-07-28 revision is not implemented.
"""
import hashlib
import json
import sys
from urllib.parse import urlencode, urlsplit

from .definition import NAME, PATH, Invalid

PROTOCOL_VERSION = "2025-06-18"

_SERVICE = {"service": {"type": "string", "description": "Service name"}}
_DEFINITION = {"definition": {"type": "object", "description": "Service definition as JSON"}}


def _tool(name, description, properties=None, required=(), write=False):
    return {
        "name": name,
        "description": description,
        "inputSchema": {"type": "object", "properties": properties or {}, "required": list(required),
                        "additionalProperties": False},
        "annotations": {"readOnlyHint": not write, "destructiveHint": write},
        "write": write,
    }


TOOLS = [
    _tool("list_services", "List deployed services with their active versions."),
    _tool("get_definition", "Get the active definition of a service.", _SERVICE, ["service"]),
    _tool("get_service_graph", "Get a service as nodes and edges.", _SERVICE, ["service"]),
    _tool("validate_definition", "Check a definition and report what deploying it would change.",
          _DEFINITION, ["definition"]),
    _tool("plan_deploy", "Plan a deployment. Returns a plan_id, a verdict and the changes.",
          _DEFINITION, ["definition"]),
    _tool("get_metrics", "Request counts and latency for a service.", _SERVICE, ["service"]),
    _tool("get_logs", "Recent requests of a service, with keys and request IDs masked.", _SERVICE, ["service"]),
    _tool("deploy", "Apply a plan returned by plan_deploy.",
          {"plan_id": {"type": "string"}, "allow_breaking": {"type": "boolean"}}, ["plan_id"], write=True),
    _tool("rollback", "Make an earlier version active.",
          {**_SERVICE, "version": {"type": "integer"}}, ["service", "version"], write=True),
    _tool("invoke_route", "Call a route as a tenant. This changes data.",
          {**_SERVICE, "route": {"type": "string"}, "tenant": {"type": "string"}, "body": {"type": "object"}},
          ["service", "route", "tenant", "body"], write=True),
    _tool("get_platform_graph", "All services as blocks, with the links that wire their events."),
    _tool("get_usage", "Keys, quota and request counts per tenant."),
    _tool("get_health", "Platform health, link backlog and recent failures."),
    _tool("get_trace", "Every request of one trace, across linked services, with identifiers masked.",
          {"trace_id": {"type": "string"}}, ["trace_id"]),
    _tool("connect_blocks", "Deliver a service's event to another service's route, within each tenant. "
          "In mapping, \"$key\" means the source record's key.",
          {"source": {"type": "string"}, "event": {"type": "string"}, "target": {"type": "string"},
           "route": {"type": "string"}, "mapping": {"type": "object"}},
          ["source", "event", "target", "route"], write=True),
    _tool("disconnect_blocks", "Remove a link.", {"id": {"type": "integer"}}, ["id"], write=True),
]

# What an agent holding one tenant's API key can do. It never sees the admin token.
TENANT_TOOLS = [
    _tool("list_services", "Services this key may call, with their routes."),
    _tool("get_usage", "This tenant's keys, quota and request counts."),
    _tool("call_route", "Call a route. This changes data. Reuse request_id only to retry the same request.",
          {**_SERVICE, "route": {"type": "string"}, "body": {"type": "object"}},
          ["service", "route", "body"], write=True),
]


def _mask(value):
    return None if value is None else "id_" + hashlib.sha256(value.encode()).hexdigest()[:10]


class Developer:
    catalog = TOOLS

    def __init__(self, client, allow_write):
        if urlsplit(client.url).hostname not in ("127.0.0.1", "localhost"):
            raise Invalid("the MCP server only talks to a local platform")
        self.client = client
        self.tools = {t["name"]: t for t in self.catalog if allow_write or not t["write"]}

    def _get(self, action, **query):
        return self.client.admin(action + ("?" + urlencode(query) if query else ""))

    def _active(self, name):
        for service in self._get("overview")["services"]:
            if service["name"] == name:
                return service
        raise Invalid("no such service")

    def check(self, name, args):
        tool = self.tools.get(name) if isinstance(name, str) else None
        if tool is None:
            raise Invalid("unknown tool, or it needs --allow-write")
        schema = tool["inputSchema"]
        missing = [k for k in schema["required"] if k not in args]
        unknown = [k for k in args if k not in schema["properties"]]
        if missing or unknown:
            raise Invalid(f"missing: {missing}; unknown: {unknown}")
        if "service" in args and not (isinstance(args["service"], str) and NAME.fullmatch(args["service"])):
            raise Invalid("invalid service name")

    def run(self, name, args):
        self.check(name, args)
        if name == "get_platform_graph":
            return self._get("platform-graph")
        if name == "get_usage":
            return self._get("usage")["rows"]
        if name == "get_health":
            seen = self._get("observe")
            return {k: seen[k] for k in ("health", "links", "failures")}
        if name == "get_trace":
            spans = self._get("trace", id=str(args["trace_id"]))["spans"]
            return [dict(s, key=_mask(s["key"]), request_id=_mask(s["request_id"])) for s in spans]
        if name == "connect_blocks":
            return self.client.admin("connect", args)
        if name == "disconnect_blocks":
            return self.client.admin("disconnect", {"id": args["id"]})
        if name == "list_services":
            return [{"name": s["name"], "version": s["version"], "kind": s["definition"]["kind"]}
                    for s in self._get("overview")["services"]]
        if name == "get_definition":
            service = self._active(args["service"])
            return {"version": service["version"], "definition": service["definition"]}
        if name == "get_service_graph":
            return self._get("graph", service=args["service"])
        if name == "validate_definition":
            result = self.client.admin("plan", {"definition": args["definition"]})
            return {k: result[k] for k in ("verdict", "changes")}
        if name == "plan_deploy":
            return self.client.admin("plan", {"definition": args["definition"]})
        if name == "get_metrics":
            return self._active(args["service"])["stats"]
        if name == "get_logs":
            rows = self._get("logs", service=args["service"])["rows"]
            return [dict(row, key=_mask(row["key"]), request_id=_mask(row["request_id"])) for row in rows]
        if name == "deploy":
            return self.client.admin("apply", {"plan_id": args["plan_id"],
                                               "allow_breaking": args.get("allow_breaking") is True})
        if name == "rollback":
            self.client.admin("rollback", {"service": args["service"], "version": args["version"]})
            return {"active_version": args["version"]}
        return self.client.admin("invoke", {k: args[k] for k in ("service", "route", "tenant", "body")})

    def handle(self, message):
        """Return the reply for one JSON-RPC message, or None for a notification."""
        if not isinstance(message, dict) or not isinstance(message.get("method"), str):
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "invalid request"}}
        if "id" not in message:
            return None
        reply = {"jsonrpc": "2.0", "id": message["id"]}
        method, params = message["method"], message.get("params") or {}
        if method == "initialize":
            reply["result"] = {"protocolVersion": PROTOCOL_VERSION, "capabilities": {"tools": {}},
                               "serverInfo": {"name": "tsstudio", "version": "0.1.0"}}
        elif method == "ping":
            reply["result"] = {}
        elif method == "tools/list":
            reply["result"] = {"tools": [{k: v for k, v in t.items() if k != "write"} for t in self.tools.values()]}
        elif method == "tools/call" and isinstance(params, dict):
            try:
                arguments = params.get("arguments") or {}
                if not isinstance(arguments, dict):
                    raise Invalid("arguments must be an object")
                text, failed = json.dumps(self.run(params.get("name"), arguments)), False
            except (Invalid, OSError) as problem:
                text, failed = str(problem), True
            except Exception as problem:  # one bad call must not end the server
                text, failed = f"the tool failed ({type(problem).__name__})", True
            reply["result"] = {"content": [{"type": "text", "text": text}], "isError": failed}
        else:
            reply["error"] = {"code": -32601, "message": "method not found"}
        return reply


class TenantAgent(Developer):
    """The same protocol over the tenant API: the key decides the tenant and the services."""

    catalog = TENANT_TOOLS

    def _tenant(self, path, body=None):
        status, result = self.client.request(path, body)
        if status in (401, 403):
            raise Invalid(result.get("error", {}).get("message", "not allowed"))
        return status, result

    def run(self, name, args):
        self.check(name, args)
        if name == "list_services":
            return self._tenant("/v1/_catalog")[1]
        if name == "get_usage":
            return self._tenant("/v1/_usage")[1]
        route = args["route"]
        if not (isinstance(route, str) and PATH.fullmatch(route)):
            raise Invalid("invalid route")
        status, result = self._tenant(f"/v1/{args['service']}{route}", args["body"])
        return {"status": status, "body": result}


def serve(client, allow_write=False, stdin=None, stdout=None, tenant=False):
    stdin, stdout = stdin or sys.stdin, stdout or sys.stdout
    developer = (TenantAgent if tenant else Developer)(client, allow_write)
    for line in stdin:
        if not line.strip():
            continue
        try:
            reply = developer.handle(json.loads(line))
        except (ValueError, RecursionError):
            reply = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}
        if reply is not None:
            stdout.write(json.dumps(reply) + "\n")
            stdout.flush()
