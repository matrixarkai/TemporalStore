# TemporalStore Distributed Services

Build tenant-aware services over TemporalStore. This directory is the home of the general service platform inside TemporalStore and can be copied into a standalone repository.

## Run Studio

Open [studio/index.html](studio/index.html) in a browser. No build, server or credentials are needed. The inventory example supports graph configuration, a restricted Python template, local test requests, tenant quotas, worker forecasts and Kubernetes YAML export.

Try reserving stock twice with the same request ID. The second response should report a duplicate and preserve the first stock balance. Change the request ID to make another reservation. Switch tenants to see independent balances.

The prototype stores draft settings in browser storage when available. Test records live in memory. A different file location may start with a fresh draft. The generated TemporalService resource is a proposal and requires an operator that has yet to be implemented.

## Ownership

- This directory owns Studio, the service definition and future runtime adapters, deployment controller and service examples.
- TemporalStore owns consensus, shard placement, replication, shared storage and the core KV APIs.
- Keep platform-specific code here. Use versioned client interfaces across the boundary. Avoid relative imports from the parent workspace.

See the [implementation and extraction plan](docs/architecture.md).

## Run a service locally

From this directory with Python 3.10 or newer, run the following. No dependencies are needed.

```sh
python inventory.py
python -m unittest -v test_runtime
```

[Inventory](inventory.py) uses the decorator and transaction syntax shown in Studio. To try a different quantity, edit tx.reserve(1) in the example and rerun it. Studio and the Python process have separate state. Only run trusted Python code.

The [runtime](temporalstore.py) calls handlers directly with a context, key and request ID. It serializes calls under one lock. State belongs to a tenant and key within one runtime. Retries replay the original receipt for the same route, tenant, key and request ID, including a rejected reservation. Use a new ID for new work. Events accumulate in a list for inspection. Restarting discards everything.

This first version has no network listener, authentication, persistent storage, quota enforcement, event delivery or cluster connection. The tenant allowlist is a local test fixture. Receipts and events have no eviction policy.
