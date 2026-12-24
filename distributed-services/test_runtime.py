# SPDX-License-Identifier: Apache-2.0
import unittest
from concurrent.futures import ThreadPoolExecutor

from inventory import app
from temporalstore import Receipt, Runtime, Service


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.runtime = Runtime(app, ["a", "b"], initial=2)

    def reserve(self, request, tenant="a", key="sku"):
        return self.runtime.call("/reserve", tenant, key, request)

    def test_retry_and_isolation(self):
        first = self.reserve("1")
        self.assertEqual(first, Receipt(200, 1, "updated"))
        self.assertEqual(self.reserve("2").value, 0)
        self.assertEqual(self.reserve("1"), first)
        self.assertEqual(len(self.runtime.outbox), 2)
        self.assertEqual(self.reserve("1", tenant="b"), first)
        self.assertEqual(self.reserve("1", key="other"), first)

    def test_concurrent_reservations(self):
        with ThreadPoolExecutor(8) as workers:
            results = list(workers.map(self.reserve, map(str, range(30))))
        self.assertEqual(sum(r.status == 200 for r in results), 2)
        self.assertEqual(results.count(Receipt(409, 0)), 28)
        self.assertEqual(len(self.runtime.outbox), 2)

    def test_invalid_requests(self):
        with self.assertRaises(PermissionError):
            self.reserve("1", tenant="unknown")
        with self.assertRaises(ValueError):
            self.reserve("")
        self.assertFalse(self.runtime.outbox)

    def test_rollback_and_other_operations(self):
        service = Service("counter")

        @service.post("/write")
        def write(ctx, key, request_id):
            ctx.authorize_tenant()
            with ctx.atomic(key=key, dedup=request_id) as tx:
                if request_id == "fail":
                    tx.put(100)
                    tx.emit("bad")
                    raise RuntimeError("abort")
                if request_id == "set":
                    tx.put(7)
                else:
                    tx.increment(2)
                return tx.receipt()

        runtime = Runtime(service, ["a"])
        with self.assertRaises(RuntimeError):
            runtime.call("/write", "a", "k", "fail")
        self.assertFalse(runtime.outbox)
        self.assertEqual(runtime.call("/write", "a", "k", "add"), Receipt(200, 2))
        self.assertEqual(runtime.call("/write", "a", "k", "set"), Receipt(200, 7))


if __name__ == "__main__":
    unittest.main()
