// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! How long a data server waits for the metaserver to answer its registration and heartbeat calls.
//!
//! A heartbeat is sent every `TS_SERVER_HEARTBEAT_INTERVAL_MS` (3 s). The call that carries it, and
//! the two registration calls made at start, used to share the 200 ms default of the plain HTTP
//! helper: a metaserver that was busy for a fifth of a second looked down, the heartbeat failed, and
//! the data server reported a metaserver outage that did not exist. The wait is now its own value.
//!
//! | variable | meaning | default |
//! |---|---|---|
//! | `TS_SERVER_HEARTBEAT_TIMEOUT_MS` | whole-call wait for a registration or heartbeat, connect included | 3,000 |
//!
//! A value that is not a positive integer is ignored and the default applies: a timeout of 0 would
//! fail every call before it was sent, and a typo must not do that silently.

/// Milliseconds a registration or heartbeat call may take.
pub const DEFAULT_SERVER_HEARTBEAT_TIMEOUT_MS: u64 = 3_000;

/// The timeout for the raw value of `TS_SERVER_HEARTBEAT_TIMEOUT_MS`, if it is set.
pub fn server_heartbeat_timeout_ms(raw: Option<&str>) -> u64 {
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .unwrap_or(DEFAULT_SERVER_HEARTBEAT_TIMEOUT_MS)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// THE SHIPPED DEFAULT, pinned.
    ///
    /// Planted fault: a default of 200 (the helper's own wait) or of 0 fails the assertions.
    #[test]
    fn the_shipped_heartbeat_timeout_is_three_seconds() {
        assert_eq!(DEFAULT_SERVER_HEARTBEAT_TIMEOUT_MS, 3_000);
        assert_eq!(server_heartbeat_timeout_ms(None), 3_000);
    }

    #[test]
    fn a_value_that_is_not_a_positive_integer_falls_back_to_the_default() {
        for raw in ["", "  ", "slow", "-1", "1.5", "3s", "0"] {
            assert_eq!(server_heartbeat_timeout_ms(Some(raw)), 3_000, "{raw:?}");
        }
        assert_eq!(server_heartbeat_timeout_ms(Some(" 750 ")), 750);
    }

    /// The three metaserver calls of the data server take their wait from this module. The source
    /// of the bin module is read as text, so a call added later that reaches for the helper's own
    /// default shows up here.
    ///
    /// Planted fault: putting `HttpRequestOptions::default()` back into any one of the calls.
    #[test]
    fn no_registration_or_heartbeat_call_uses_the_helpers_own_wait() {
        let source = include_str!("../bin/server/datanode_metadata.rs");
        assert!(
            source.contains("heartbeat_request_options()"),
            "the metaserver calls no longer name the heartbeat wait"
        );
        let own_wait = ["HttpRequestOptions", "::default()"].concat();
        assert!(
            !source.contains(&own_wait),
            "a metaserver call uses the helper's own wait instead of the heartbeat wait"
        );
    }
}
