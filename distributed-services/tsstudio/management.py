# SPDX-License-Identifier: Apache-2.0
"""Management API, version 1: one resource path per thing, and tokens with a role.

A viewer reads; an operator also changes services, tenants, keys and links; only the
admin token issues or revokes management tokens.
"""
import hashlib
import re

from .definition import Invalid
from .review import graph, platform_graph

PREFIX = "/manage/v1/"
ROLES = ("viewer", "operator", "admin")


class Missing(LookupError):
    pass


ROUTES = []


def route(method, template, role, summary, status=200):
    pattern = re.compile(re.sub(r"\{(\w+)\}", r"(?P<\1>[A-Za-z0-9_-]{1,64})", template))

    def register(handler):
        ROUTES.append((method, pattern, template, role, summary, status, handler))
        return handler
    return register


def _service(platform, name):
    service = platform.metadata.service(name)
    if service is None:
        raise Missing("no such service")
    return dict(service, name=name)


def _number(text):
    if not text.isdigit():
        raise Missing("no such resource")
    return int(text)


def _masked(rows, role):
    """A viewer sees that requests happened, not the customers' keys and request IDs."""
    if role != "viewer":
        return rows

    def mask(value):
        return None if value is None else "id_" + hashlib.sha256(value.encode()).hexdigest()[:10]

    return [dict(row, key=mask(row["key"]), request_id=mask(row["request_id"])) for row in rows]


@route("GET", "services", "viewer", "List services")
def list_services(p, args, body, role):
    return {"services": p.metadata.services()}


@route("GET", "services/{name}", "viewer", "Get the active definition")
def get_service(p, args, body, role):
    return _service(p, args["name"])


@route("PUT", "services/{name}", "operator", "Deploy a definition: {definition, allow_breaking?}")
def put_service(p, args, body, role):
    definition = body.get("definition")
    if not isinstance(definition, dict) or definition.get("name") != args["name"]:
        raise Invalid("definition.name must match the service in the path")
    p.metadata.deploy(definition, body.get("allow_breaking") is True)
    return _service(p, args["name"])


@route("POST", "services/{name}/plan", "viewer", "Say what deploying would change: {definition}")
def plan_service(p, args, body, role):
    definition = body.get("definition")
    if not isinstance(definition, dict) or definition.get("name") != args["name"]:
        raise Invalid("definition.name must match the service in the path")
    return p.plan_deploy(definition)


@route("GET", "services/{name}/versions", "viewer", "List versions")
def list_versions(p, args, body, role):
    _service(p, args["name"])
    return {"versions": p.metadata.versions(args["name"])}


@route("POST", "services/{name}/rollback", "operator", "Activate a version: {version, allow_breaking?}")
def rollback(p, args, body, role):
    _service(p, args["name"])
    p.metadata.rollback(args["name"], body.get("version"), body.get("allow_breaking") is True)
    return _service(p, args["name"])


@route("GET", "services/{name}/graph", "viewer", "One service as nodes and edges")
def service_graph(p, args, body, role):
    return graph(_service(p, args["name"])["definition"])


@route("GET", "graph", "viewer", "All services and links")
def whole_graph(p, args, body, role):
    return platform_graph(p.metadata.services(), p.metadata.links())


@route("GET", "links", "viewer", "List links with their delivery counts")
def list_links(p, args, body, role):
    return {"links": p.metadata.link_health()}


@route("POST", "links", "operator", "Connect: {source, event, target, route, mapping?}", 201)
def create_link(p, args, body, role):
    return {"id": p.metadata.connect(body.get("source"), body.get("event"), body.get("target"),
                                     body.get("route"), body.get("mapping"))}


@route("DELETE", "links/{id}", "operator", "Remove a link")
def delete_link(p, args, body, role):
    p.metadata.disconnect(_number(args["id"]))
    return {}


def _tenant(p, tenant):
    rows = p.metadata.usage(tenant)
    if not rows:
        raise Missing("no such tenant")
    return rows[0]


@route("GET", "tenants", "viewer", "List tenants with usage")
def list_tenants(p, args, body, role):
    return {"tenants": p.metadata.usage()}


@route("GET", "tenants/{id}", "viewer", "Get a tenant and its usage")
def get_tenant(p, args, body, role):
    return _tenant(p, args["id"])


@route("PUT", "tenants/{id}", "operator", "Create or change: {rps?, max_keys?, status?}")
def put_tenant(p, args, body, role):
    p.metadata.put_tenant(args["id"], body.get("rps"), body.get("max_keys"), body.get("status"))
    return _tenant(p, args["id"])


@route("POST", "tenants/{id}/keys", "operator", "Issue an API key: {services?, ttl_seconds?}", 201)
def create_key(p, args, body, role):
    _tenant(p, args["id"])
    return p.metadata.create_key(args["id"], body.get("services"), body.get("ttl_seconds"))


@route("GET", "keys", "viewer", "List API keys, without secrets")
def list_keys(p, args, body, role):
    return {"keys": p.metadata.keys()}


@route("DELETE", "keys/{id}", "operator", "Revoke an API key")
def delete_key(p, args, body, role):
    p.metadata.revoke_key(_number(args["id"]))
    return {}


@route("GET", "health", "viewer", "Health and link backlog")
def health(p, args, body, role):
    return p.health()


@route("GET", "traces/{id}", "viewer", "Every request of a trace")
def trace(p, args, body, role):
    return {"trace_id": args["id"], "spans": _masked(p.metadata.trace(args["id"]), role)}


@route("GET", "audit", "viewer", "Recent changes and who made them")
def audit(p, args, body, role):
    return {"entries": p.metadata.audit_log()}


@route("GET", "tokens", "admin", "List management tokens, without secrets")
def list_tokens(p, args, body, role):
    return {"tokens": p.metadata.management_tokens()}


@route("POST", "tokens", "admin", "Issue a management token: {name, role, ttl_seconds?}", 201)
def create_token(p, args, body, role):
    return p.metadata.create_management_token(body.get("name"), body.get("role"), body.get("ttl_seconds"))


@route("DELETE", "tokens/{id}", "admin", "Revoke a management token")
def delete_token(p, args, body, role):
    p.metadata.revoke_management_token(_number(args["id"]))
    return {}


def openapi():
    paths = {}
    for method, _, template, role, summary, status, _ in ROUTES:
        operation = {"summary": summary, "x-minimum-role": role, "security": [{"token": []}],
                     "responses": {str(status): {"description": "OK"}}}
        names = re.findall(r"\{(\w+)\}", template)
        if names:
            operation["parameters"] = [{"name": n, "in": "path", "required": True, "schema": {"type": "string"}}
                                       for n in names]
        paths.setdefault(PREFIX + template, {})[method.lower()] = operation
    return {"openapi": "3.1.0", "info": {"title": "TemporalStore Studio management API", "version": "1"},
            "components": {"securitySchemes": {"token": {"type": "http", "scheme": "bearer"}}}, "paths": paths}


def find(method, path):
    """Return (handler, path arguments, minimum role, status), or None."""
    name = path[len(PREFIX):]
    for found, pattern, _, role, _, status, handler in ROUTES:
        match = pattern.fullmatch(name)
        if match and found == method:
            return handler, match.groupdict(), role, status
    return None


def allowed(role, needed):
    return ROLES.index(role) >= ROLES.index(needed)
