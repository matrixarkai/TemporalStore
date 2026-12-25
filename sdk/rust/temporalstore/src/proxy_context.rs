// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Context retrieval over the proxy.
//!
//! The proxy answers `/context/retrieve`, and until now only the `direct` client could ask it --
//! and that one links a C ABI this repository does not build, so from here the route was reachable
//! by hand-rolled HTTP and nothing else.
//!
//! The answer comes back as a `serde_json::Value` rather than a mirrored report type, on purpose:
//! the other clients that already expose this take and return JSON, the report carries retrieval
//! diagnostics whose shape moves with the retriever, and mirroring it here would pin a second copy
//! of it in a crate that cannot import the first. Typing it is a decision worth making
//! deliberately rather than as a side effect of adding the call.

use crate::proxy_client::ProxyClient;
use crate::Result;

/// Who a context request belongs to. `tenant_id` and `account_id` are what the tenancy hash keys
/// on; `user_id` is accepted on the wire and forwarded unchanged.
#[cfg(feature = "proxy")]
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ContextScope {
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default)]
    pub account_id: String,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub session_id: String,
}

/// What `/context/retrieve` takes. Every field has a default on the proxy side, so a request with
/// only a scope and a query is a valid one.
#[cfg(feature = "proxy")]
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ContextRetrieveRequest {
    pub scope: ContextScope,
    pub query: String,
    pub start_time_ms: u64,
    pub end_time_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_events: Option<usize>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub node_hashes: Vec<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<serde_json::Value>,
    /// Retrieval diagnostics are only forwarded when this is set, which is why it is not on by
    /// default here either.
    pub include_debug: bool,
}

#[cfg(feature = "proxy")]
impl ProxyClient {
    /// Retrieves a context pack for a query.
    ///
    /// Answers the route's body as it stands; see the module note on why that is a `Value`.
    pub fn context_retrieve(&self, request: &ContextRetrieveRequest) -> Result<serde_json::Value> {
        self.post_raw("/context/retrieve", request)
    }
}

#[cfg(all(test, feature = "proxy"))]
mod tests {
    use super::*;

    #[test]
    fn a_minimal_request_serialises_to_what_the_route_accepts() {
        let request = ContextRetrieveRequest {
            scope: ContextScope {
                account_id: "acct".to_string(),
                tenant_id: "tenant".to_string(),
                ..ContextScope::default()
            },
            query: "what did we decide".to_string(),
            ..ContextRetrieveRequest::default()
        };
        let wire = serde_json::to_value(&request).unwrap();
        // The optional members stay off the wire entirely rather than going out as nulls, so a
        // default request is the same request the route's own defaults describe.
        assert_eq!(
            wire,
            serde_json::json!({
                "scope": {
                    "tenant_id": "tenant",
                    "account_id": "acct",
                    "user_id": "",
                    "session_id": ""
                },
                "query": "what did we decide",
                "start_time_ms": 0,
                "end_time_ms": 0,
                "include_debug": false
            })
        );
    }

    #[test]
    fn the_optional_members_appear_once_they_are_set() {
        let request = ContextRetrieveRequest {
            max_events: Some(5),
            node_hashes: vec![7, 9],
            provider: Some(serde_json::json!({"name": "stub"})),
            include_debug: true,
            ..ContextRetrieveRequest::default()
        };
        let wire = serde_json::to_value(&request).unwrap();
        assert_eq!(wire["max_events"], serde_json::json!(5));
        assert_eq!(wire["node_hashes"], serde_json::json!([7, 9]));
        assert_eq!(wire["provider"], serde_json::json!({"name": "stub"}));
        assert_eq!(wire["include_debug"], serde_json::json!(true));
    }
}
