#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare a Feast HTTP server with the same server reached via TemporalStore."""

import argparse
import json
import math
from pathlib import Path
from statistics import median
from time import perf_counter_ns
import tracemalloc

import requests


METHODS = {"get", "put", "post", "delete", "options", "head", "patch", "trace"}


def request(session, base_url, case, timeout):
    body = {"json": case["json"]} if "json" in case else {}
    return session.request(
        case["method"],
        base_url + case["path"],
        headers={"Accept-Encoding": "identity", **case.get("headers", {})},
        timeout=timeout,
        allow_redirects=False,
        **body,
    )


def run_case(case, arms, samples, warmup, allocation_samples, timeout):
    latencies = [[], []]
    request_sizes = [[], []]
    response_sizes = [[], []]
    peaks = [[], []]
    for iteration in range(warmup + samples + allocation_samples):
        traced = iteration >= warmup + samples
        pair = [None, None]
        for index in (iteration % 2, 1 - iteration % 2):
            session, url = arms[index]
            if traced:
                tracemalloc.start()
            try:
                start = perf_counter_ns()
                response = request(session, url, case, timeout)
                elapsed = (perf_counter_ns() - start) / 1000
                if traced:
                    peaks[index].append(tracemalloc.get_traced_memory()[1])
                elif iteration >= warmup:
                    latencies[index].append(elapsed)
                    request_sizes[index].append(len(response.request.body or b""))
                    response_sizes[index].append(len(response.content))
            finally:
                if traced:
                    tracemalloc.stop()
            if response.status_code != case["status"]:
                raise RuntimeError(
                    f"{case['method']} {case['path']} at {url} returned {response.status_code}, "
                    f"expected {case['status']}"
                )
            if case.get("match_body"):
                pair[index] = response.content
            del response

        if case.get("match_body") and pair[0] != pair[1]:
            raise RuntimeError(f"{case['method']} {case['path']} returned different response bodies")

    return {
        "method": case["method"],
        "path": case["path"],
        "status": case["status"],
        "arms": {
            name: {
                "p50_us": round(median(latencies[index]), 2),
                "p95_us": round(sorted(latencies[index])[math.ceil(samples * 0.95) - 1], 2),
                "median_request_body_bytes": median(request_sizes[index]),
                "median_response_body_bytes": median(response_sizes[index]),
                **({"median_peak_python_bytes": median(peaks[index])} if allocation_samples else {}),
            }
            for index, name in enumerate(("direct", "gateway"))
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--direct", required=True)
    parser.add_argument("--gateway", required=True)
    parser.add_argument("--cases", type=Path, required=True, help="JSON array of request cases")
    parser.add_argument("--samples", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--allocation-samples", type=int, default=0)
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args()
    if args.samples < 1 or args.warmup < 0 or args.allocation_samples < 0 or args.timeout <= 0:
        parser.error("samples and timeout must be positive; warmup and allocation samples must be nonnegative")

    cases = json.loads(args.cases.read_text(encoding="utf-8"))
    if not isinstance(cases, list) or not cases:
        parser.error("cases must be a nonempty JSON array")
    covered = set()
    for case in cases:
        method, path, status = case["method"].lower(), case["path"], case["status"]
        if method not in METHODS or not path.startswith("/") or path.startswith("//") or not 100 <= status <= 599:
            parser.error(f"invalid HTTP method, origin-form path, or status in {case}")
        if 200 <= status < 300:
            covered.add((case.get("route", path.split("?", 1)[0]), method))
        case["method"] = method.upper()

    with requests.Session() as direct, requests.Session() as gateway:
        arms = ((direct, args.direct.rstrip("/")), (gateway, args.gateway.rstrip("/")))
        schemas = []
        for session, url in arms:
            response = session.get(url + "/openapi.json", timeout=args.timeout)
            response.raise_for_status()
            schemas.append(response.json())
        if schemas[0] != schemas[1]:
            raise RuntimeError("direct and gateway OpenAPI documents differ")
        operations = {
            (path, method)
            for path, spec in schemas[0]["paths"].items()
            for method in METHODS.intersection(spec)
        }
        print(json.dumps({
            "advertised_operations": len(operations),
            "operations_without_success_cases": sorted(operations - covered),
        }), flush=True)
        for case in cases:
            print(json.dumps(run_case(
                case, arms, args.samples, args.warmup, args.allocation_samples, args.timeout
            )), flush=True)


if __name__ == "__main__":
    main()
