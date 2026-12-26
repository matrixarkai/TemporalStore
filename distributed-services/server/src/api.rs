// SPDX-License-Identifier: Apache-2.0
//! The HTTP surface: tenant API, management API, the console's admin API and static files.
use crate::infrastructure;
use crate::definition::is_name;
use crate::observe::trace_from;
use crate::platform::{Origin, Platform};
use crate::review::{describe, graph, platform_graph};
use crate::store::{acting_as, Identity};
use crate::util::{mask, random_hex, same_secret, Fail};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::Ordering;

const CSP: &str = "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self'; frame-ancestors 'none'";
/// The offline previews rely on inline scripts. The sandbox gives them an opaque origin and
/// default-src 'none' leaves no network, so they cannot reach the console's token or the API.
const PREVIEW_CSP: &str = "sandbox allow-scripts allow-modals allow-downloads; default-src 'none'; \
                           script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; frame-ancestors 'none'";
const TEMPLATES: [&str; 4] = [
    include_str!("../../tsstudio/templates/inventory.json"),
    include_str!("../../tsstudio/templates/quota.json"),
    include_str!("../../tsstudio/templates/ranking.json"),
    include_str!("../../tsstudio/templates/tally.json"),
];

pub fn template(name: &str) -> Option<Value> {
    TEMPLATES.iter().filter_map(|t| serde_json::from_str::<Value>(t).ok()).find(|t| t["name"] == name)
}

fn asset(path: &str) -> Option<(&'static str, &'static str, &'static str)> {
    Some(match path {
        "/" => (include_str!("../../studio/console.html"), "text/html", CSP),
        "/console.js" => (include_str!("../../studio/console.js"), "text/javascript", CSP),
        "/console.css" => (include_str!("../../studio/console.css"), "text/css", CSP),
        "/preview" => (include_str!("../../studio/index.html"), "text/html", PREVIEW_CSP),
        "/cells.html" => (include_str!("../../studio/cells.html"), "text/html", PREVIEW_CSP),
        _ => return None,
    })
}

pub struct Request {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub host: String,
    pub authorization: String,
    pub content_type: String,
    pub traceparent: Option<String>,
    pub body: Vec<u8>,
}

pub struct Response {
    pub status: u16,
    pub body: Vec<u8>,
    pub content_type: &'static str,
    pub policy: &'static str,
    pub headers: Vec<(&'static str, String)>,
}

impl Response {
    pub fn json(status: u16, body: &Value) -> Self {
        Response {
            status,
            body: body.to_string().into_bytes(),
            content_type: "application/json",
            policy: CSP,
            headers: Vec::new(),
        }
    }

    fn text(status: u16, body: String, content_type: &'static str) -> Self {
        Response { status, body: body.into_bytes(), content_type, policy: CSP, headers: Vec::new() }
    }
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut result = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let escaped = (bytes[at] == b'%')
            .then(|| text.get(at + 1..at + 3).and_then(|h| u8::from_str_radix(h, 16).ok()))
            .flatten();
        match escaped {
            Some(byte) => {
                result.push(byte);
                at += 3;
            }
            None => {
                result.push(if bytes[at] == b'+' { b' ' } else { bytes[at] });
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&result).into_owned()
}

pub fn query(text: &str) -> HashMap<String, String> {
    text.split('&')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (percent_decode(k), percent_decode(v)))
        .filter(|(_, v)| !v.is_empty())
        .collect()
}

pub struct Api {
    pub platform: std::sync::Arc<Platform>,
    pub port: u16,
}

impl Api {
    pub fn handle(&self, request: Request) -> Response {
        self.route(&request).unwrap_or_else(|fail| Response::json(fail.status, &fail.body()))
    }

    fn route(&self, request: &Request) -> Result<Response, Fail> {
        // Reject DNS rebinding: a hostile name resolving to 127.0.0.1 keeps its own Host.
        let port = self.port;
        if request.host != format!("127.0.0.1:{port}") && request.host != format!("localhost:{port}") {
            return Err(Fail::new(403, "bad_host", "unexpected Host header"));
        }
        let (method, path) = (request.method.as_str(), request.path.as_str());
        let body = if method == "POST" || method == "PUT" {
            if request.content_type.split(';').next().map(str::trim) != Some("application/json") {
                return Err(Fail::new(415, "bad_content_type", "send application/json"));
            }
            serde_json::from_slice(&request.body).map_err(|_| Fail::new(400, "bad_json", "body is not valid JSON"))?
        } else {
            Value::Null
        };
        if method == "GET" {
            if let Some((content, kind, policy)) = asset(path) {
                let mut response = Response::text(200, content.to_string(), kind);
                response.policy = policy;
                return Ok(response);
            }
            if path == "/healthz" {
                // Liveness only; details need a token.
                let status = self.platform.health()?["status"].clone();
                let code = if status == "ok" { 200 } else { 503 };
                return Ok(Response::json(code, &json!({ "status": status })));
            }
            if path == "/v1/_catalog" || path == "/v1/_usage" {
                return self.tenant_read(request);
            }
        }
        if method == "POST" && path.starts_with("/v1/") {
            return self.tenant_call(request, &body);
        }
        if let Some(rest) = path.strip_prefix("/manage/v1/") {
            return self.management(request, rest, &body);
        }
        if let Some(action) = path.strip_prefix("/admin/") {
            if !same_secret(bearer(request), &self.platform.admin_token) {
                return Err(Fail::new(401, "unauthorized", "admin token required"));
            }
            return match method {
                "GET" if action == "metrics" => {
                    Ok(Response::text(200, self.platform.prometheus()?, "text/plain"))
                }
                "GET" => Ok(Response::json(200, &self.admin_read(action, &request.query)?)),
                "POST" if body.is_object() => Ok(Response::json(200, &self.admin_write(action, &body)?)),
                _ => Err(Fail::missing("not found")),
            };
        }
        Err(Fail::missing("not found"))
    }

    // Tenant API

    /// Authenticate the tenant key and charge its rate limit.
    fn identify(&self, request: &Request) -> Result<Result<Identity, Response>, Fail> {
        let token = bearer(request);
        let identity = if token.is_empty() { None } else { self.platform.store.authenticate(token)? };
        let Some(identity) = identity else {
            self.platform.metrics.refused("unauthorized");
            return Err(Fail::new(401, "unauthorized", "a valid API key is required"));
        };
        let wait = self.platform.limiter.take(&identity.tenant, identity.rps);
        if wait > 0.0 {
            self.platform.metrics.refused("rate_limited");
            let fail = Fail::new(429, "rate_limited", "tenant rate limit reached");
            let mut response = Response::json(429, &fail.body());
            response.headers.push(("retry-after", (wait.round() as u64).max(1).to_string()));
            return Ok(Err(response));
        }
        Ok(Ok(identity))
    }

    fn tenant_read(&self, request: &Request) -> Result<Response, Fail> {
        let identity = match self.identify(request)? {
            Ok(identity) => identity,
            Err(response) => return Ok(response),
        };
        let store = &self.platform.store;
        if request.path == "/v1/_usage" {
            let rows = store.usage(Some(&identity.tenant))?;
            return Ok(Response::json(200, rows.first().unwrap_or(&Value::Null)));
        }
        let visible: Vec<Value> = store
            .services()?
            .into_iter()
            .filter(|s| identity.scopes.as_ref().is_none_or(|a| a.iter().any(|n| s["name"] == n.as_str())))
            .collect();
        let blocks = platform_graph(&visible, &[])["blocks"].clone();
        Ok(Response::json(200, &json!({ "services": blocks })))
    }

    fn tenant_call(&self, request: &Request, body: &Value) -> Result<Response, Fail> {
        let identity = match self.identify(request)? {
            Ok(identity) => identity,
            Err(response) => return Ok(response),
        };
        let rest = &request.path["/v1/".len()..];
        let (service, route) = rest.split_once('/').unwrap_or((rest, ""));
        if identity.scopes.as_ref().is_some_and(|allowed| !allowed.iter().any(|s| s == service)) {
            self.platform.metrics.refused("forbidden");
            return Err(Fail::new(403, "forbidden", "this key is not allowed to use that service"));
        }
        let trace = trace_from(request.traceparent.as_deref());
        let origin = Origin { trace: trace.clone(), link: None };
        let (status, result) =
            self.platform.invoke(&identity.tenant, service, &format!("/{route}"), body, &origin);
        let mut response = Response::json(status, &result);
        response.headers.push(("x-trace-id", trace));
        Ok(response)
    }

    // The console's admin API

    fn service(&self, name: &str) -> Result<Value, Fail> {
        self.platform.store.service(name)?.ok_or_else(|| Fail::new(404, "unknown_service", "no such service"))
    }

    fn admin_read(&self, action: &str, query: &HashMap<String, String>) -> Result<Value, Fail> {
        let platform = &self.platform;
        let store = &platform.store;
        let get = |name: &str| query.get(name).map(String::as_str);
        let service = get("service");
        Ok(match action {
            "overview" => {
                let mut services = store.services()?;
                for found in &mut services {
                    found["stats"] = store.stats(found["name"].as_str().unwrap_or_default())?;
                }
                json!({"services": services, "tenants": store.tenants()?})
            }
            "versions" => json!({"versions": store.versions(service.unwrap_or_default())?}),
            "keys" => json!({"keys": store.keys()?}),
            "state" => json!({"rows": platform.state(service.unwrap_or_default(), get("tenant"))?}),
            "logs" => json!({"rows": store.logs(service, get("tenant"), 100)?}),
            "audit" => json!({"rows": store.audit_log()?}),
            "health" => platform.health()?,
            "observe" => json!({"health": platform.health()?, "series": store.series(service)?,
                                "links": store.link_health()?, "failures": store.failures()?,
                                "recent": store.logs(service, None, 20)?}),
            "trace" => {
                let id = get("id").unwrap_or_default();
                json!({"trace_id": id, "spans": store.trace(id)?})
            }
            "platform-graph" => platform_graph(&store.services()?, &store.links(None)?),
            "deliveries" => json!({"rows": store.deliveries()?}),
            "graph-document" => store.graph_document()?,
            "blocks" => json!({"blocks": crate::manifest::catalog(), "use_cases": infrastructure::use_cases()}),
            "graph-files" => infrastructure::files(&store.graph_document()?, self.port),
            "usage" => json!({"rows": store.usage(None)?}),
            "templates" => {
                let all: Vec<Value> = TEMPLATES.iter().filter_map(|t| serde_json::from_str(t).ok()).collect();
                json!({ "templates": all })
            }
            "record" => {
                let part = |name: &str| get(name).unwrap_or_default();
                platform.call("get", json!({"service": part("service"), "tenant": part("tenant"),
                                            "key": part("key")}))?
            }
            "graph" => {
                let found = self.service(service.unwrap_or_default())?;
                let mut result = graph(&found["definition"]);
                result["version"] = found["version"].clone();
                result
            }
            "openapi" => {
                let found = self.service(service.unwrap_or_default())?;
                describe(&found["definition"], &found["version"], &format!("http://127.0.0.1:{}", self.port))
            }
            _ => return Err(Fail::missing("not found")),
        })
    }

    fn admin_write(&self, action: &str, body: &Value) -> Result<Value, Fail> {
        let platform = &self.platform;
        let store = &platform.store;
        let allow = body["allow_breaking"] == true;
        let text = |field: &str| body[field].as_str().unwrap_or_default();
        Ok(match action {
            "plan" => platform.plan_deploy(&body["definition"])?,
            "graph-plan" => store.plan_graph(body)?,
            "graph-apply" => json!({"revision": platform.apply_graph(&body["plan_id"], allow)?}),
            "apply" => json!({"version": platform.apply_plan(&body["plan_id"], allow)?}),
            "deploy" => json!({"version": store.deploy(&body["definition"], allow, None)?}),
            "rollback" => {
                let version = body["version"].as_i64().ok_or_else(|| Fail::invalid("no such version"))?;
                store.rollback(text("service"), version, allow)?;
                json!({})
            }
            "tenants" => {
                store.put_tenant(text("id"), &body["rps"], &body["max_keys"], &body["status"])?;
                json!({})
            }
            "keys" => store.create_key(&body["tenant"], &body["services"], &body["ttl_seconds"])?,
            "connect" => json!({"id": store.connect(&body["source"], &body["event"], &body["target"],
                                                    &body["route"], &body["mapping"])?}),
            "disconnect" => {
                store.disconnect(body["id"].as_i64().ok_or_else(|| Fail::invalid("no such link"))?)?;
                json!({})
            }
            "revoke" => {
                store.revoke_key(body["id"].as_i64().ok_or_else(|| Fail::invalid("no such active key"))?)?;
                json!({})
            }
            "delivery" => {
                // Lets an operator hold deliveries, or run a pass now.
                if let Some(paused) = body["paused"].as_bool() {
                    platform.delivery_paused.store(paused, Ordering::Relaxed);
                }
                let handled = if body["run"] == true { platform.deliver_pending()? } else { 0 };
                json!({ "handled": handled })
            }
            "invoke" => {
                let tenant = text("tenant");
                if !store.tenants()?.iter().any(|t| t["id"] == tenant) {
                    return Err(Fail::invalid("unknown tenant"));
                }
                store.record_audit("playground.invoke", json!({"tenant": tenant, "service": text("service")}))?;
                let origin = Origin { trace: random_hex(16), link: None };
                let (status, result) =
                    platform.invoke(tenant, text("service"), text("route"), &body["body"], &origin);
                json!({"status": status, "body": result})
            }
            _ => return Err(Fail::missing("not found")),
        })
    }

    // Management API, version 1

    fn management(&self, request: &Request, rest: &str, body: &Value) -> Result<Response, Fail> {
        let token = bearer(request);
        let caller = if same_secret(token, &self.platform.admin_token) {
            Some(("admin".to_string(), "admin".to_string()))
        } else if token.is_empty() {
            None
        } else {
            self.platform.store.token(token)?
        };
        let (name, role) = caller.ok_or_else(|| Fail::new(401, "unauthorized", "a management token is required"))?;
        let method = request.method.as_str();
        if method == "GET" && rest == "openapi.json" {
            return Ok(Response::json(200, &management_openapi()));
        }
        if method == "GET" && rest == "metrics" {
            return Ok(Response::text(200, self.platform.prometheus()?, "text/plain"));
        }
        let segments: Vec<&str> = rest.split('/').collect();
        let found = MANAGEMENT.iter().enumerate().find(|(_, r)| r.0 == method && matches(r.1, &segments));
        let Some((_, &(_, template, needed, _, status))) = found else {
            return Err(Fail::missing("no such resource or method"));
        };
        if rank(&role) < rank(needed) {
            return Err(Fail::new(403, "forbidden", format!("this needs the {needed} role")));
        }
        if (method == "POST" || method == "PUT") && !body.is_object() {
            return Err(Fail::invalid("body must be a JSON object"));
        }
        // The only variable part of any path is its second segment.
        let id = if template.contains("{}") { segments[1] } else { "" };
        let result = acting_as(&name, || self.resource(method, template, id, body, &role))?;
        Ok(Response::json(status, &result))
    }

    fn resource(&self, method: &str, template: &str, id: &str, body: &Value, role: &str) -> Result<Value, Fail> {
        let platform = &self.platform;
        let store = &platform.store;
        let missing = || Fail::missing("no such service");
        let service = || store.service(id)?.ok_or_else(missing);
        let number = || id.parse::<i64>().map_err(|_| Fail::missing("no such resource"));
        let tenant = || -> Result<Value, Fail> {
            let rows = if is_name(id) { store.usage(Some(id))? } else { Vec::new() };
            rows.into_iter().next().ok_or_else(|| Fail::missing("no such tenant"))
        };
        let definition = || -> Result<&Value, Fail> {
            let definition = &body["definition"];
            if definition["name"] != id {
                return Err(Fail::invalid("definition.name must match the service in the path"));
            }
            Ok(definition)
        };
        Ok(match (method, template) {
            ("GET", "deployment") => store.graph_document()?,
            ("GET", "deployment/files") => infrastructure::files(&store.graph_document()?, self.port),
            ("POST", "deployment/plan") => store.plan_graph(body)?,
            ("POST", "deployment/apply") => {
                let allow = body["allow_breaking"] == true;
                json!({"revision": platform.apply_graph(&body["plan_id"], allow)?})
            }
            ("GET", "services") => json!({"services": store.services()?}),
            ("GET", "services/{}") => service()?,
            ("PUT", "services/{}") => {
                store.deploy(definition()?, body["allow_breaking"] == true, None)?;
                service()?
            }
            ("POST", "services/{}/plan") => platform.plan_deploy(definition()?)?,
            ("GET", "services/{}/versions") => {
                service()?;
                json!({"versions": store.versions(id)?})
            }
            ("POST", "services/{}/rollback") => {
                service()?;
                let version = body["version"].as_i64().ok_or_else(|| Fail::invalid("no such version"))?;
                store.rollback(id, version, body["allow_breaking"] == true)?;
                service()?
            }
            ("GET", "services/{}/graph") => graph(&service()?["definition"]),
            ("GET", "graph") => platform_graph(&store.services()?, &store.links(None)?),
            ("GET", "links") => json!({"links": store.link_health()?}),
            ("POST", "links") => json!({"id": store.connect(&body["source"], &body["event"], &body["target"],
                                                            &body["route"], &body["mapping"])?}),
            ("DELETE", "links/{}") => {
                store.disconnect(number()?)?;
                json!({})
            }
            ("GET", "tenants") => json!({"tenants": store.usage(None)?}),
            ("GET", "tenants/{}") => tenant()?,
            ("PUT", "tenants/{}") => {
                store.put_tenant(id, &body["rps"], &body["max_keys"], &body["status"])?;
                tenant()?
            }
            ("POST", "tenants/{}/keys") => {
                tenant()?;
                store.create_key(&json!(id), &body["services"], &body["ttl_seconds"])?
            }
            ("GET", "keys") => json!({"keys": store.keys()?}),
            ("DELETE", "keys/{}") => {
                store.revoke_key(number()?)?;
                json!({})
            }
            ("GET", "health") => platform.health()?,
            ("GET", "traces/{}") => {
                let mut spans = store.trace(id)?;
                // A viewer sees that requests happened, not the customers' identifiers.
                if role == "viewer" {
                    for span in &mut spans {
                        span["key"] = mask(&span["key"]);
                        span["request_id"] = mask(&span["request_id"]);
                    }
                }
                json!({"trace_id": id, "spans": spans})
            }
            ("GET", "audit") => json!({"entries": store.audit_log()?}),
            ("GET", "tokens") => json!({"tokens": store.tokens()?}),
            ("POST", "tokens") => store.create_token(&body["name"], &body["role"], &body["ttl_seconds"])?,
            ("DELETE", "tokens/{}") => {
                store.revoke_token(number()?)?;
                json!({})
            }
            _ => return Err(Fail::missing("no such resource or method")),
        })
    }
}

/// (method, path with `{}` for an identifier, least role, summary, success status)
const MANAGEMENT: [(&str, &str, &str, &str, u16); 30] = [
    ("GET", "deployment", "viewer", "Live services and links, with their revision", 200),
    ("POST", "deployment/plan", "viewer", "Review a whole graph: {base_revision, services?, links}", 200),
    ("POST", "deployment/apply", "operator", "Apply a graph plan: {plan_id, allow_breaking?}", 200),
    ("GET", "deployment/files", "viewer", "Files that start and observe the applied graph", 200),
    ("GET", "services", "viewer", "List services", 200),
    ("GET", "services/{}", "viewer", "Get the active definition", 200),
    ("PUT", "services/{}", "operator", "Deploy a definition: {definition, allow_breaking?}", 200),
    ("POST", "services/{}/plan", "viewer", "Say what deploying would change: {definition}", 200),
    ("GET", "services/{}/versions", "viewer", "List versions", 200),
    ("POST", "services/{}/rollback", "operator", "Activate a version: {version, allow_breaking?}", 200),
    ("GET", "services/{}/graph", "viewer", "One service as nodes and edges", 200),
    ("GET", "graph", "viewer", "All services and links", 200),
    ("GET", "links", "viewer", "List links with their delivery counts", 200),
    ("POST", "links", "operator", "Connect: {source, event, target, route, mapping?}", 201),
    ("DELETE", "links/{}", "operator", "Remove a link", 200),
    ("GET", "tenants", "viewer", "List tenants with usage", 200),
    ("GET", "tenants/{}", "viewer", "Get a tenant and its usage", 200),
    ("PUT", "tenants/{}", "operator", "Create or change: {rps?, max_keys?, status?}", 200),
    ("POST", "tenants/{}/keys", "operator", "Issue an API key: {services?, ttl_seconds?}", 201),
    ("GET", "keys", "viewer", "List API keys, without secrets", 200),
    ("DELETE", "keys/{}", "operator", "Revoke an API key", 200),
    ("GET", "health", "viewer", "Health and link backlog", 200),
    ("GET", "traces/{}", "viewer", "Every request of a trace", 200),
    ("GET", "audit", "viewer", "Recent changes and who made them", 200),
    ("GET", "tokens", "admin", "List management tokens, without secrets", 200),
    ("POST", "tokens", "admin", "Issue a management token: {name, role, ttl_seconds?}", 201),
    ("DELETE", "tokens/{}", "admin", "Revoke a management token", 200),
    ("GET", "metrics", "viewer", "Prometheus metrics", 200),
    ("GET", "openapi.json", "viewer", "This description", 200),
    ("GET", "usage", "viewer", "Usage per tenant", 200),
];

fn matches(template: &str, segments: &[&str]) -> bool {
    let parts: Vec<&str> = template.split('/').collect();
    parts.len() == segments.len()
        && parts.iter().zip(segments).all(|(part, segment)| {
            if *part == "{}" {
                !segment.is_empty()
                    && segment.len() <= 64
                    && segment.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            } else {
                part == segment
            }
        })
}

fn rank(role: &str) -> u8 {
    match role {
        "admin" => 2,
        "operator" => 1,
        _ => 0,
    }
}

fn management_openapi() -> Value {
    let mut paths = serde_json::Map::new();
    for (method, template, role, summary, status) in MANAGEMENT {
        let path = format!("/manage/v1/{}", template.replace("{}", "{id}"));
        let mut operation = json!({"summary": summary, "x-minimum-role": role, "security": [{"token": []}],
                                   "responses": { status.to_string(): {"description": "OK"} }});
        if template.contains("{}") {
            operation["parameters"] =
                json!([{"name": "id", "in": "path", "required": true, "schema": {"type": "string"}}]);
        }
        let entry = paths.entry(path).or_insert_with(|| json!({}));
        entry[method.to_lowercase()] = operation;
    }
    json!({"openapi": "3.1.0", "info": {"title": "TemporalStore Studio management API", "version": "1"},
           "components": {"securitySchemes": {"token": {"type": "http", "scheme": "bearer"}}}, "paths": paths})
}

fn bearer(request: &Request) -> &str {
    match request.authorization.split_once(' ') {
        Some((scheme, token)) if scheme.eq_ignore_ascii_case("bearer") => token.trim(),
        _ => "",
    }
}
