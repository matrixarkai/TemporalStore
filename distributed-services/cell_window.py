# SPDX-License-Identifier: Apache-2.0
"""Run the click ranking example locally, using the native Window Reducer."""

from time import time_ns
from temporalstore import Runtime, Service


def seed(cells):
    now = time_ns() // 1_000_000
    cells.add(now - 600_000, item=1, impressions=1000, clicks=0)
    cells.add(now - 30_000, item=1, impressions=1, clicks=1)
    cells.add(now - 30_000, item=2, impressions=60, clicks=50)
    merged = cells.add(now - 30_000, item=2, impressions=40, clicks=30)
    cells.add(now - 20_000, item=3, impressions=10, clicks=9)
    return merged


if __name__ == "__main__":
    with Runtime(Service("shown"), ["acme"]) as runtime:
        cells = runtime.cells("acme", user=42, channel=3, kind=2)
        print("Same timestamp:", seed(cells))
        for score in ("ratio", "wilson"):
            print(score, cells.rank(seconds=60, top_k=3, score=score))
