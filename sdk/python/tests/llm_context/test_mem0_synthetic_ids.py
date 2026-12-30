#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The synthetic id a search result falls back to must not move between processes."""

from __future__ import annotations

import os
import subprocess
import sys
import unittest

from temporalstore.llm_context import mem0

PROBE = """
import sys
sys.path.insert(0, {root!r})
from temporalstore.llm_context import mem0
res = {{"selected_refs": [{{"text": "the user prefers matcha"}}]}}
print(mem0._reshape_search_results(res)["results"][0]["id"])
"""


class SyntheticIdTest(unittest.TestCase):
    def test_the_id_is_a_fixed_value_for_fixed_text(self):
        """Pinned to the literal, so a change of digest or shape has to be deliberate.

        Callers are told a search result is addressable, so the id cannot drift silently.
        """
        res = {"selected_refs": [{"text": "the user prefers matcha"}]}
        self.assertEqual(
            mem0._reshape_search_results(res)["results"][0]["id"],
            "ref-0-b77e7f41",
        )

    def test_the_index_still_distinguishes_equal_text(self):
        res = {"selected_refs": [{"text": "same"}, {"text": "same"}]}
        ids = [entry["id"] for entry in mem0._reshape_search_results(res)["results"]]
        self.assertEqual(ids[0].rsplit("-", 1)[1], ids[1].rsplit("-", 1)[1])
        self.assertNotEqual(ids[0], ids[1], "the position must still separate them")

    def test_the_id_does_not_move_with_the_hash_seed(self):
        """The regression this guards: `hash()` on a str is randomised per process.

        Built that way, the same text produced a different id every time the client started,
        so anything a caller kept, de-duplicated on, or cached by stopped matching. Two
        interpreters with different seeds must now agree.
        """
        root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        seen = set()
        for seed in ("1", "2", "12345"):
            environment = dict(os.environ, PYTHONHASHSEED=seed)
            out = subprocess.run(
                [sys.executable, "-c", PROBE.format(root=root)],
                capture_output=True, text=True, env=environment, timeout=60,
            )
            self.assertEqual(out.returncode, 0, out.stderr)
            seen.add(out.stdout.strip())
        self.assertEqual(
            len(seen), 1,
            f"the id moved with the hash seed: {sorted(seen)}",
        )


if __name__ == "__main__":
    unittest.main()
