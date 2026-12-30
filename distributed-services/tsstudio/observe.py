# SPDX-License-Identifier: Apache-2.0
"""Trace IDs and process metrics in the Prometheus text format.

Metrics live in memory and restart at zero with the process, as scrapers expect.
Labels are services, declared routes and status codes. Tenants and keys are not
labels: their number is unbounded.
"""
import re
import secrets
import threading

BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0, 5.0)
_TRACEPARENT = re.compile(r"00-([0-9a-f]{32})-[0-9a-f]{16}-[0-9a-f]{2}")


def new_trace():
    return secrets.token_hex(16)


def trace_from(header):
    """The trace ID of a W3C traceparent header, or a new one if it is absent or malformed."""
    match = _TRACEPARENT.fullmatch(header or "")
    return match[1] if match and match[1] != "0" * 32 else new_trace()


class Metrics:
    def __init__(self):
        self._lock = threading.Lock()
        self._requests, self._durations, self._refused = {}, {}, {}

    def request(self, service, route, status, seconds, delivery):
        with self._lock:
            label = (service, route, status, "link" if delivery else "api")
            self._requests[label] = self._requests.get(label, 0) + 1
            histogram = self._durations.setdefault((service, route), [0] * len(BUCKETS) + [0, 0.0])
            for index, bound in enumerate(BUCKETS):
                if seconds <= bound:
                    histogram[index] += 1
            histogram[-2] += 1
            histogram[-1] += seconds

    def refused(self, reason):
        """A call turned away before it reached a service."""
        with self._lock:
            self._refused[reason] = self._refused.get(reason, 0) + 1

    def render(self, gauges):
        """`gauges` is a list of (name, type, help, value) read from the rest of the platform."""
        lines = []

        def head(name, kind, text):
            lines.extend((f"# HELP {name} {text}", f"# TYPE {name} {kind}"))

        with self._lock:
            head("tsstudio_requests_total", "counter", "Requests that reached a service.")
            for (service, route, status, source), count in sorted(self._requests.items()):
                lines.append(f'tsstudio_requests_total{{service="{service}",route="{route}",'
                             f'status="{status}",source="{source}"}} {count}')
            name = "tsstudio_request_duration_seconds"
            head(name, "histogram", "Time spent handling a request in the gateway.")
            for (service, route), histogram in sorted(self._durations.items()):
                labels = f'service="{service}",route="{route}"'
                for bound, count in zip(BUCKETS, histogram):
                    lines.append(f'{name}_bucket{{{labels},le="{bound}"}} {count}')
                lines.append(f'{name}_bucket{{{labels},le="+Inf"}} {histogram[-2]}')
                lines.append(f"{name}_sum{{{labels}}} {histogram[-1]:.6f}")
                lines.append(f"{name}_count{{{labels}}} {histogram[-2]}")
            head("tsstudio_refused_total", "counter", "Calls refused before reaching a service.")
            for reason, count in sorted(self._refused.items()):
                lines.append(f'tsstudio_refused_total{{reason="{reason}"}} {count}')
        for name, kind, text, value in gauges:
            head(name, kind, text)
            lines.append(f"{name} {value}")
        return "\n".join(lines) + "\n"
