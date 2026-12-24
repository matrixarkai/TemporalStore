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
