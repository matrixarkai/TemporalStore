# SPDX-License-Identifier: Apache-2.0
import unittest

from studio_server import replay


class StudioTests(unittest.TestCase):
    def setUp(self):
        self.call = dict(path="/reserve", tenant="acme", key="sku", id="first",
                         op="reserve", amount=2, emit=True)
        self.config = dict(name="shop", tenants=["acme", "orbit"])

    def run_calls(self, *calls):
        return replay(dict(self.config, calls=list(calls)))

    def test_retry_and_isolation(self):
        a = self.call
        b = dict(a, id="second")
        retry = self.run_calls(a, b, a)
        self.assertEqual(retry["value"], 8)
        self.assertFalse(retry["emitted"])
        self.assertEqual(self.run_calls(a, b, a, dict(a, id="third"))["value"], 4)
        self.assertTrue(self.run_calls(a, dict(a, tenant="orbit"))["emitted"])
        conflict = self.run_calls(a, dict(b, amount=9))
        self.assertEqual((conflict["status"], conflict["value"]), (409, 8))

    def test_only_supported_plans(self):
        for change in [dict(tenant="missing"), dict(op="remove"), dict(amount=-1),
                       dict(amount=True), dict(key=""), dict(id=" ")]:
            with self.assertRaises(ValueError):
                self.run_calls(dict(self.call, **change))
        with self.assertRaises(ValueError):
            self.run_calls(*([self.call] * 101))
