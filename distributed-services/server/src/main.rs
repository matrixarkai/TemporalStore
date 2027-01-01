// SPDX-License-Identifier: Apache-2.0
//! `tsstudio-server serve`: the local platform in one process, on loopback only.
mod api;
mod definition;
mod infrastructure;
mod manifest;
mod observe;
mod platform;
mod review;
mod schema;
mod store;
mod topology;
mod util;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use std::path::PathBuf;
use std::sync::Arc;

const MAX_BODY: usize = 65_536;

async fn serve_request(State(api): State<Arc<api::Api>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let text = |name: header::HeaderName| parts.headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let Ok(body) = axum::body::to_bytes(body, MAX_BODY).await else {
        let fail = util::Fail::new(413, "bad_length", format!("send a body of at most {MAX_BODY} bytes"));
        let mut response = respond(api::Response::json(413, &fail.body()));
        response.headers_mut().insert(header::CONNECTION, HeaderValue::from_static("close"));
        return response;
    };
    let incoming = api::Request {
        method: parts.method.as_str().to_string(),
        path: parts.uri.path().to_string(),
        query: api::query(parts.uri.query().unwrap_or_default()),
        host: text(header::HOST).to_string(),
        authorization: text(header::AUTHORIZATION).to_string(),
        content_type: text(header::CONTENT_TYPE).to_string(),
        traceparent: parts.headers.get("traceparent").and_then(|v| v.to_str().ok()).map(String::from),
        body: body.to_vec(),
    };
    // The store and the engine block, so requests run off the async threads.
    let outcome = tokio::task::spawn_blocking(move || api.handle(incoming)).await;
    respond(outcome.unwrap_or_else(|_| {
        api::Response::json(500, &util::Fail::new(500, "internal", "request failed").body())
    }))
}

fn respond(reply: api::Response) -> Response {
    let mut response = Response::new(Body::from(reply.body));
    *response.status_mut() = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers_mut();
    let kind = format!("{}; charset=utf-8", reply.content_type);
    let fixed = [
        ("content-type", kind.as_str()),
        ("cache-control", "no-store"),
        ("x-content-type-options", "nosniff"),
        ("content-security-policy", reply.policy),
        ("referrer-policy", "no-referrer"),
    ];
    let extra = reply.headers.iter().map(|(name, value)| (*name, value.as_str()));
    for (name, value) in fixed.into_iter().chain(extra) {
        if let Ok(value) = HeaderValue::from_str(value) {
            headers.insert(HeaderName::from_static(name), value);
        }
    }
    response
}

fn option(args: &[String], name: &str) -> Option<String> {
    args.iter().position(|a| a == name).and_then(|i| args.get(i + 1).cloned())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) != Some("serve") {
        eprintln!("usage: tsstudio-server serve [--home DIR] [--port N] [--template NAME]...");
        std::process::exit(2);
    }
    if let Some(directory) = std::env::var_os("TSSTUDIO_BLOCKS") {
        manifest::load(std::path::Path::new(&directory))?;
    }
    let home = match option(&args, "--home").or_else(|| std::env::var("TSSTUDIO_HOME").ok()) {
        Some(path) => PathBuf::from(path),
        // The same place the Python server uses. Never the current directory.
        None => {
            let user = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" });
            PathBuf::from(user.ok_or("no home directory; pass --home")?).join(".tsstudio")
        }
    };
    let port: u16 = option(&args, "--port").map_or(Ok(8787), |p| p.parse())?;
    let platform = platform::Platform::open(&home)?;
    for (index, flag) in args.iter().enumerate() {
        if flag == "--template" {
            let name = args.get(index + 1).map(String::as_str).unwrap_or_default();
            let definition = api::template(name).ok_or_else(|| format!("unknown template {name}"))?;
            platform.store.deploy(&definition, false, None).map_err(|f| f.message)?;
        }
    }
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let port = listener.local_addr()?.port();
    println!("Studio: http://127.0.0.1:{port}/#token={}", platform.admin_token);
    let api = Arc::new(api::Api { platform, port });
    let app = axum::Router::new().fallback(serve_request).with_state(api);
    axum::serve(listener, app).await?;
    Ok(())
}
