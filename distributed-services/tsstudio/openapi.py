# SPDX-License-Identifier: Apache-2.0
"""OpenAPI 3.1 description generated from a service definition."""


def _integer(low=0, high=None, default=None):
    schema = {"type": "integer", "minimum": low}
    if high is not None:
        schema["maximum"] = high
    if default is not None:
        schema["default"] = default
    return schema


TEXT = {"type": "string", "minLength": 1, "maxLength": 128}


def _operation(summary, properties, required, responses):
    return {"post": {
        "summary": summary,
        "security": [{"apiKey": []}],
        "requestBody": {"required": True, "content": {"application/json": {"schema": {
            "type": "object", "additionalProperties": False,
            "properties": properties, "required": required}}}},
        "responses": {code: {"description": text} for code, text in responses.items()},
    }}


def describe(definition, version, server_url):
    name = definition["name"]
    paths = {}
    common = {"401": "Missing or revoked API key", "429": "Tenant rate limit or route limit reached"}
    if definition["kind"] == "ranking":
        entity = {field: _integer() for field in ("user", "channel", "kind")}
        observe = dict(entity, request_id=TEXT, item=_integer(), impressions=_integer(1), clicks=_integer(),
                       timestamp_ms=_integer())
        paths[f"/v1/{name}/observe"] = _operation(
            "Add impressions and clicks for one item", observe,
            [*entity, "request_id", "item", "impressions", "clicks"], {"200": "Recorded", **common})
        paths[f"/v1/{name}/rank"] = _operation(
            "Rank items over the trailing window", entity, list(entity), {"200": "Ranking", **common})
    else:
        for route in definition["routes"]:
            properties = {route["key"]: TEXT, "request_id": TEXT}
            required = [route["key"], "request_id"]
            for arg, rule in route["args"].items():
                properties[arg] = _integer(rule["min"], rule["max"], rule.get("default"))
                if "default" not in rule:
                    required.append(arg)
            summary = ", ".join(op["op"] for op in route["ops"])
            paths[f"/v1/{name}{route['path']}"] = _operation(summary, properties, required, {
                "200": "Applied, or replayed from an earlier request with this request_id",
                "409": "Insufficient value; nothing changed",
                "422": "request_id was already used with a different body",
                **common,
            })
    return {
        "openapi": "3.1.0",
        "info": {"title": name, "version": str(version)},
        "servers": [{"url": server_url}],
        "components": {"securitySchemes": {"apiKey": {"type": "http", "scheme": "bearer"}}},
        "paths": paths,
    }
