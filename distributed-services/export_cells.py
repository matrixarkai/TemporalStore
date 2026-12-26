# SPDX-License-Identifier: Apache-2.0
"""Export a self-contained Studio view with real single-shard rankings."""
import json
from pathlib import Path

from cell_window import seed
from temporalstore import Runtime, Service


def capture():
    results = {}
    with Runtime(Service("shown"), ["acme", "orbit"]) as rt:
        for tenant in ("acme", "orbit"):
            cells = rt.cells(tenant, user=42, channel=3, kind=2)
            seed(cells)
            results[tenant] = {
                seconds: {
                    score: cells.rank(seconds=seconds, top_k=3, score=score)
                    for score in ("ratio", "wilson")
                }
                for seconds in (25, 60, 900)
            }
    return results


if __name__ == "__main__":
    template = Path(__file__).with_name("studio") / "cells.html"
    page = template.read_text(encoding="utf-8")
    marker = "const nativeResults=null"
    if page.count(marker) != 1:
        raise RuntimeError("missing Studio snapshot slot")
    snapshot = json.dumps(capture(), allow_nan=False).replace("<", "\\u003c")
    output = Path("cell-ranking.html")
    output.write_text(page.replace(marker, "const nativeResults=" + snapshot), encoding="utf-8")
    print(output.resolve())
