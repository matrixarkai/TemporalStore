# TemporalStore Distributed Services

Build tenant-aware services over TemporalStore. This directory is the home of the general service platform inside TemporalStore and currently builds against the engine in this workspace.

## Run Studio

Open [studio/index.html](studio/index.html) in a browser. No build, server or credentials are needed. The inventory example supports graph configuration, a restricted Python template, local test requests, tenant quotas, worker forecasts and Kubernetes YAML export.

Try reserving stock twice with the same request ID. The second response should report a duplicate and preserve the first stock balance. Change the request ID to make another reservation. Switch tenants to see independent balances.

The prototype stores draft settings in browser storage when available. Test records live in memory. A different file location may start with a fresh draft. The generated TemporalService resource is a proposal and requires an operator that has yet to be implemented.

## Ownership

- This directory owns Studio, the service definition and future runtime adapters, deployment controller and service examples.
- TemporalStore owns consensus, shard placement, replication, shared storage and the core KV APIs.
- Keep platform-specific code here. The runtime Cargo manifest is the only path dependency on the parent engine. Replace it with a versioned dependency before extraction.

See the [implementation and extraction plan](docs/architecture.md).

## Run a single-node service

Use Python 3.10+ and the repository Rust build prerequisites on Linux or WSL (including a C++ compiler, CMake, libclang and protobuf). Run both steps in the same environment from this directory.

```sh
cargo build --locked -p temporal-service-local
python3 inventory.py
python3 -m unittest -v test_runtime
```

For a release build or custom target directory, set TEMPORAL_SERVICE_BIN to the absolute executable path. The default is the workspace target/debug/temporal-service-local binary.

[Inventory](inventory.py) uses the same decorator and transaction syntax as Studio. The example prints values 9, 9, 8 and 9. The repeated request returns the original receipt, and the last request uses a different tenant. Change tx.reserve(1) to experiment. Studio is a separate simulation.

### Execution boundary

- [Python](temporalstore.py) runs trusted handler code on each call and records an ordered list of integer operations. Keep handlers free of external side effects because retries rebuild the plan. The context manager closes the child process on exit.
- [Rust](runtime/src/main.rs) receives newline-delimited JSON over private process pipes. One process owns one TemporalEngine shard. It checks tenant membership, loads a record with StringGet, evaluates reserve, put and checked increment, then commits state and receipts together with StringSet.
- Each tenant and key pair shares state across routes. A route and request ID identify a retry within that pair. Success and insufficient-stock receipts replay until shutdown. Invalid plans and arithmetic errors do not commit. The Python outbox is a local inspection list, with no delivery guarantee.

This is a local demo. It serializes operations in a single writer loop. No other writer may share the shard. Temporary storage, receipts and events are discarded on exit. Receipts grow with request count and rewrite the record each time. The tenant allowlist assumes trusted input. Authentication, quotas, persistent recovery, network serving and Raft are outside this version.

## Cell Window Reducer example

Open [Studio ranking](studio/cells.html) for an offline preview. To populate the view from Rust, run these commands here after the build above.

```sh
python3 cell_window.py
python3 -m unittest -v test_window
python3 export_cells.py
```

Open the generated cell-ranking.html. It holds native rankings for two tenants, three windows and two scores. Its placement diagram is illustrative. No cluster is contacted.

The [Python example](cell_window.py) follows the [engine walkthrough](../docs/WINDOW_REDUCE_WORKED_EXAMPLE.md). For user 42 on channel 3 of kind 2, each item has two summed lanes, impressions and clicks. The service, tenant, user, channel and kind form a single logical key. Both writes for item 2 use the exact same millisecond, so the engine merges 60 + 40 impressions and 50 + 30 clicks. Appends are additive and do not deduplicate retries.

- At 25 seconds only item 3 remains.
- At 60 seconds the engine integer ratio ranks item 1 first. Fractional ratios truncate to zero and tie by member ID. Wilson rewards the larger sample and ranks item 2 first.
- At 900 seconds another 1,000 impressions without a click enter item 1's denominator.

### From local to distributed

The working path uses a single owner and shard 1. The three-node Studio preview illustrates a possible deployment with 12 logical shards and three replicas each. Its example hash is independent of production routing. In a cluster, route the entire key via the proxy and current metadata, write through its Raft leader, and read a single authoritative ranking. Never sum replicas. Add shard capacity for more independent keys. Splitting a single hot key requires a separate aggregation design that merges counters before ranking, since combining top-K scores can lose candidates.

### Interactive demo

1. Open cell-ranking.html. Add the suggested observation for item 4. Its Wilson score rises to 8,882. Switch tenants to see that edits are isolated.
2. Advance the clock to age out observations. The timeline shows impressions grouped by timestamp. New entries use the base clock plus the selected age offset. Reset the tenant to restore the snapshot.
3. Select the three-node preview and stop the leader twice. One failure elects a replacement in this simulation. Two failures pause writes. Restore the nodes to resume.
4. Change the tenant quota and switch between shared and dedicated worker pools. The forecast models admitted demand independently of the simulated storage outage.
5. Download Python, save it alongside temporalstore.py, then run it with Python 3 after building the Rust binary. It reproduces the selected tenant, observations and rank query on one fresh local shard. Time advances during execution, so values on a window boundary can differ.

Only the original dataset in the exported page uses captured engine scores. Changes use browser calculations. The chart and ranking preview use relative ages and edits are session-only.

## Developer workspace

Open [Studio](studio/index.html) directly for offline simulation or use the localhost bridge for Rust-backed requests. After building the binary as described above, run the following from distributed-services.

```sh
python3 -m unittest -v test_studio
python3 studio_server.py
```

Open http://127.0.0.1:8787/ and look for **Local · Rust replay**. Stop the server with Ctrl+C. This trusted development tool binds to IPv4 loopback. It accepts structured operations only. Keep it local and use synthetic data.

1. **Project overview** → **Run sample traffic**. A fresh inventory project makes four calls against two keys, including one duplicate.
2. **KV explorer** shows the latest receipt value per tenant and key. Filter for sku-42. Two distinct reservations leave eight units.
3. **Request logs** → **Inspect** → **Reuse request ID**. Replay demo-1. Its receipt still returns nine, while the explorer retains eight. Use a new ID for a new mutation.
4. **Service builder** edits the graph or constrained Python template. Apply changes. **API reference** generates a runnable example for a fresh shard with the active configuration.
5. **API playground** tests the service. The initial value is fixed by the first operation for a service. Its existing state survives draft changes in the same tab. Ctrl+K opens tool search.

The browser holds at most 100 requests per service per session. Every live call replays that service’s history in order on a fresh temporary TemporalEngine shard. Elapsed times include startup and replay. The explorer reconstructs values from receipts and does not enumerate an external database. Changes to tenant quotas affect only the sizing forecast. Reload clears requests and keys, while applied settings remain in browser storage. Export logs before reloading. The local bridge provides a demo replay endpoint only. The generated service route is a Python runtime route.
