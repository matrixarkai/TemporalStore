# SPDX-License-Identifier: Apache-2.0
import unittest

from cell_window import seed
from temporalstore import Runtime, Service


class WindowTests(unittest.TestCase):
    def test_merge_rank_and_partition(self):
        with Runtime(Service("shown"), ["acme", "orbit"]) as runtime:
            cells = runtime.cells("acme", user=42, channel=3, kind=2)
            self.assertEqual(seed(cells), {"created": 0, "merged": 1})
            result = cells.rank()
            self.assertEqual(result["samples"], 2)
            self.assertEqual([row["item"] for row in result["rows"]], [2, 3, 1])
            winner = result["rows"][0]
            self.assertEqual((winner["impressions"], winner["clicks"]), (100, 80))
            self.assertAlmostEqual(winner["score"], 7111, delta=2)
            self.assertEqual(cells.rank(score="ratio", top_k=1)["rows"][0]["item"], 1)
            self.assertEqual(cells.rank(seconds=900)["samples"], 3)
            for tenant, channel in [("orbit", 3), ("acme", 4)]:
                other = runtime.cells(tenant, user=42, channel=channel, kind=2)
                seed(other)
                self.assertEqual(other.rank()["rows"], result["rows"])
            self.assertEqual(cells.rank()["rows"], result["rows"])
            with self.assertRaises(RuntimeError):
                cells.add(1, item=4, impressions=1, clicks=2)
