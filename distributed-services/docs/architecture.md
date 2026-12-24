# Service platform plan

## Current scope

Studio is a browser simulation. Its four-node graph and Python template edit the same local draft. The exported project JSON includes traffic assumptions. The proposed Kubernetes resource omits simulated traffic. Neither format is a stable production contract.

## Implementation order

1. Define a versioned service schema for routes, authenticated tenant scope, partition key, mutation, deduplication and outbox. Validate graph and DSL round trips against identical fixtures. Reject unsupported expressions.
2. Implement a TemporalStore client adapter. Verify atomic mutation, request deduplication and outbox persistence within one shard before exposing those guarantees. Keep arbitrary user code outside Raft apply.
3. Enforce tenant identity and quotas across proxy replicas and data access paths. Test cross-tenant reads, scans, retries and noisy neighbors. Dedicated workers still share storage.
4. Scale stateless workers per pool from admitted load. Keep storage placement under TemporalStore control. Require replica catch-up, quorum and completed drain before removing a data node.
5. Implement the TemporalService CRD and controller. Validate reconciliation, rollout failure and rollback on a disposable Kubernetes cluster. Keep deployment simulation clearly separate until these tests pass.

## Future repository split

Keep build files, fixtures, documentation and deployment manifests local to this directory as they are introduced. Publish compatible TemporalStore client versions and exercise them in independent CI. Verify the platform from a clean checkout without parent paths, copy applicable license and notices, then extract the directory with its history. Keep engine changes upstream.
