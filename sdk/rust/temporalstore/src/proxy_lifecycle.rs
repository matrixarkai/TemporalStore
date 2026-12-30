// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use crate::proxy_client::ProxyClient;
use crate::proxy_helpers::{SignedValuePayload, UnsignedValuePayload};
use crate::Result;

#[cfg(feature = "proxy")]
impl ProxyClient {
    pub fn delete_object(&self, key: &str) -> Result<()> {
        let body = self.proxy_service_body(key, []);
        self.proxy_service_execute_ignoring_answer("/ProxyService/Delete", body)
    }

    pub fn expire(&self, key: &str, ttl_ms: u64) -> Result<()> {
        let body = self.proxy_service_body(key, [("ttl_ms", serde_json::json!(ttl_ms))]);
        self.proxy_service_execute_ignoring_answer("/ProxyService/Expire", body)
    }

    pub fn ttl(&self, key: &str) -> Result<u64> {
        let body = self.proxy_service_body(key, []);
        let answer: UnsignedValuePayload =
            self.proxy_service_execute_as("/ProxyService/Ttl", body)?;
        Ok(answer.value.0.unwrap_or_default())
    }

    pub fn exists(&self, key: &str) -> Result<bool> {
        let body = self.proxy_service_body(key, []);
        let answer: SignedValuePayload =
            self.proxy_service_execute_as("/ProxyService/Exists", body)?;
        Ok(answer.value.0.unwrap_or_default() != 0)
    }
}
