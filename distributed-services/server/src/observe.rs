// SPDX-License-Identifier: Apache-2.0
//! Trace IDs and process metrics in the Prometheus text format. Labels are services,
//! declared routes and status codes; tenants and keys are not, being unbounded.
use crate::util::random_hex;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Mutex;

const BUCKETS: [f64; 10] = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0, 5.0];

/// The trace ID of a W3C traceparent header, or a new one if it is absent or malformed.
pub fn trace_from(header: Option<&str>) -> String {
    let hex = |s: &str, len: usize| s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let parts: Vec<&str> = header.unwrap_or_default().split('-').collect();
    match parts.as_slice() {
        ["00", trace, span, flags]
            if hex(trace, 32) && hex(span, 16) && hex(flags, 2) && trace.bytes().any(|b| b != b'0') =>
        {
            trace.to_string()
        }
        _ => random_hex(16),
    }
}

#[derive(Default)]
struct Counts {
    requests: BTreeMap<(String, String, u16, &'static str), u64>,
    durations: BTreeMap<(String, String), ([u64; 10], u64, f64)>,
    refused: BTreeMap<&'static str, u64>,
}

#[derive(Default)]
pub struct Metrics {
    counts: Mutex<Counts>,
}

impl Metrics {
    pub fn request(&self, service: &str, route: &str, status: u16, seconds: f64, delivery: bool) {
        let mut counts = self.counts.lock().unwrap_or_else(|p| p.into_inner());
        let source = if delivery { "link" } else { "api" };
        *counts.requests.entry((service.into(), route.into(), status, source)).or_default() += 1;
        let histogram = counts.durations.entry((service.into(), route.into())).or_default();
        for (count, bound) in histogram.0.iter_mut().zip(BUCKETS) {
            if seconds <= bound {
                *count += 1;
            }
        }
        histogram.1 += 1;
        histogram.2 += seconds;
    }

    /// A call turned away before it reached a service.
    pub fn refused(&self, reason: &'static str) {
        *self.counts.lock().unwrap_or_else(|p| p.into_inner()).refused.entry(reason).or_default() += 1;
    }

    /// `gauges` are (name, type, help, value) read from the rest of the platform.
    pub fn render(&self, gauges: &[(&str, &str, &str, f64)]) -> String {
        let mut text = String::new();
        let head = |text: &mut String, name: &str, kind: &str, help: &str| {
            let _ = writeln!(text, "# HELP {name} {help}\n# TYPE {name} {kind}");
        };
        let counts = self.counts.lock().unwrap_or_else(|p| p.into_inner());
        head(&mut text, "tsstudio_requests_total", "counter", "Requests that reached a service.");
        for ((service, route, status, source), count) in &counts.requests {
            let _ = writeln!(text, "tsstudio_requests_total{{service=\"{service}\",route=\"{route}\",\
                                    status=\"{status}\",source=\"{source}\"}} {count}");
        }
        let name = "tsstudio_request_duration_seconds";
        head(&mut text, name, "histogram", "Time spent handling a request in the gateway.");
        for ((service, route), (buckets, count, sum)) in &counts.durations {
            let labels = format!("service=\"{service}\",route=\"{route}\"");
            for (bound, within) in BUCKETS.iter().zip(buckets) {
                let _ = writeln!(text, "{name}_bucket{{{labels},le=\"{bound}\"}} {within}");
            }
            let _ = writeln!(text, "{name}_bucket{{{labels},le=\"+Inf\"}} {count}");
            let _ = writeln!(text, "{name}_sum{{{labels}}} {sum:.6}\n{name}_count{{{labels}}} {count}");
        }
        head(&mut text, "tsstudio_refused_total", "counter", "Calls refused before reaching a service.");
        for (reason, count) in &counts.refused {
            let _ = writeln!(text, "tsstudio_refused_total{{reason=\"{reason}\"}} {count}");
        }
        for (name, kind, help, value) in gauges {
            head(&mut text, name, kind, help);
            let _ = writeln!(text, "{name} {value}");
        }
        text
    }
}
