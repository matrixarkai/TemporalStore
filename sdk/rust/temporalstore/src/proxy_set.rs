// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use crate::proxy_client::ProxyClient;
use crate::proxy_helpers::MembersPayload;
use crate::Result;

#[cfg(feature = "proxy")]
impl ProxyClient {
    pub fn sadd(&self, key: &str, member: &str) -> Result<()> {
        let body = self.proxy_service_body(key, [("member", serde_json::json!(member.as_bytes()))]);
        self.proxy_service_execute_ignoring_answer("/ProxyService/SAdd", body)
    }

    pub fn smembers(&self, key: &str) -> Result<Vec<String>> {
        let body = self.proxy_service_body(key, []);
        let answer: MembersPayload =
            self.proxy_service_execute_as("/ProxyService/SMembers", body)?;
        Ok(answer
            .members
            .0
            .into_iter()
            .map(|member| member.0)
            .collect())
    }

    pub fn srem(&self, key: &str, member: &str) -> Result<()> {
        let body = self.proxy_service_body(key, [("member", serde_json::json!(member.as_bytes()))]);
        self.proxy_service_execute_ignoring_answer("/ProxyService/SRem", body)
    }
}
