// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use crate::proxy_client::ProxyClient;
use crate::proxy_helpers::{json_byte_array_to_string, HashEntriesPayload, ValuePayload};
use crate::Result;

#[cfg(feature = "proxy")]
impl ProxyClient {
    pub fn hset(&self, key: &str, field: &str, value: &str) -> Result<()> {
        let body = self.proxy_service_body(
            key,
            [
                ("field", serde_json::json!(field)),
                ("value", serde_json::json!(value.as_bytes())),
            ],
        );
        self.proxy_service_execute("/ProxyService/HSet", body)
            .map(|_| ())
    }

    pub fn hget(&self, key: &str, field: &str) -> Result<String> {
        let body = self.proxy_service_body(key, [("field", serde_json::json!(field))]);
        let payload: ValuePayload = self.proxy_service_execute_as("/ProxyService/HGet", body)?;
        Ok(payload.into_text().unwrap_or_default())
    }

    pub fn hmset(&self, key: &str, entries: &[(&str, &str)]) -> Result<()> {
        let entries = entries
            .iter()
            .map(|(field, value)| serde_json::json!([field, value.as_bytes()]))
            .collect::<Vec<_>>();
        let body = self.proxy_service_body(key, [("entries", serde_json::json!(entries))]);
        self.proxy_service_execute("/ProxyService/HMSet", body)
            .map(|_| ())
    }

    pub fn hmget(&self, key: &str, fields: &[&str]) -> Result<Vec<Option<String>>> {
        let body = self.proxy_service_body(key, [("fields", serde_json::json!(fields))]);
        let mut response = self.proxy_service_execute("/ProxyService/HMGet", body)?;
        let raw_values = response
            .get("values")
            .and_then(|value| value.as_array())
            .cloned()
            .unwrap_or_default();
        let exists = response
            .get("exists")
            .and_then(|value| value.as_array())
            .cloned();
        let values = raw_values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                let present = exists
                    .as_ref()
                    .and_then(|items| items.get(index))
                    .and_then(|value| value.as_bool())
                    .unwrap_or(!value.is_null());
                if present {
                    Some(json_byte_array_to_string(value))
                } else {
                    None
                }
            })
            .collect();
        Ok(values)
    }

    pub fn hgetall(&self, key: &str) -> Result<Vec<(String, String)>> {
        let body = self.proxy_service_body(key, []);
        let payload: HashEntriesPayload =
            self.proxy_service_execute_as("/ProxyService/HGetAll", body)?;
        Ok(payload.into_pairs())
    }

    pub fn scan_hash(&self, key: &str) -> Result<Vec<(String, String)>> {
        self.hgetall(key)
    }

    pub fn hlen(&self, key: &str) -> Result<u64> {
        let body = self.proxy_service_body(key, []);
        let mut response = self.proxy_service_execute("/ProxyService/HLen", body)?;
        Ok(response
            .get("value")
            .and_then(|value| value.as_u64())
            .unwrap_or_default())
    }

    pub fn hdel(&self, key: &str, field: &str) -> Result<()> {
        let body = self.proxy_service_body(key, [("field", serde_json::json!(field))]);
        self.proxy_service_execute("/ProxyService/HDel", body)
            .map(|_| ())
    }
}
