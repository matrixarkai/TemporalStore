# How blocks and graphs are configured

A **manifest** describes a kind of block once. A **graph** places blocks and wires them. The graph
holds only what the person chose, so it stays short and a diff shows real changes.

```json
[
  {"name": "meta", "block": "metaserver"},
  {"name": "raft", "block": "matrixraft"},
  {"name": "data", "block": "datanode", "count": 3, "uses": ["meta", "raft"]},
  {"name": "edge", "block": "proxy", "uses": ["meta", "data"], "settings": {"max-retries": 2}}
]
```

| In a node | Meaning | If left out |
|---|---|---|
| `name` | What this part of the graph is called | required |
| `block` | Which manifest it is | required |
| `uses` | Nodes it is wired to | nothing |
| `count` | Copies to run, named `data-1`, `data-2`, ... | 1 |
| `settings` | Values that differ from the manifest's defaults | none |

A manifest declares each setting with its variable, type, limits and default. Studio refuses an
unknown field, an unknown setting and a value outside its limits when the change is planned, not
when the service starts.

## What this takes from other projects

| Source | Idea used | Not used yet |
|---|---|---|
| [Google SRE Workbook, configuration design](https://sre.google/workbook/configuration-design/) | Few required answers, a default for everything else, checks on meaning as well as shape | Defaults computed from the machine |
| [Score](https://docs.score.dev/docs/score-specification/score-spec-reference/) | A versioned format (`schema`); what a block needs is separate from how a platform provides it | `${resources.x.y}` references |
| [Nomad](https://developer.hashicorp.com/nomad/docs/job-specification/group) | `count` instead of repeated entries; typed variables | Autoscaling |
| [KubeVela](https://kubevela.io/docs/platform-engineers/openapi-v3-json-schema) | Parameters published as a JSON Schema that tools can read | Traits added around a block; CUE |
| [Docker Compose startup order](https://docs.docker.com/compose/how-tos/startup-order) | Start order follows the wires and waits for health, not only for a process | Restarting users of a failed block |
| [Airbnb](https://airbnb.tech/?p=649) and [Uber](https://www.uber.com/ie/en/blog/how-we-unified-configuration-distribution-across-systems-at-uber/) on configuration rollout | Versioned, reviewed, validated changes: plan, then apply | Staged rollout and automatic rollback |

## Worth doing next

1. **Staged apply.** Start one copy, check its health, then the rest, and stop on failure.
2. **Resources per node** (CPU, memory), with limits passed to containers.
3. **References to what a block gives**, so an operator's own service can name a variable freely.
4. **Secrets** by reference. No setting should carry one.

Settings are not secrets and are written into `launch.sh` as they are.
