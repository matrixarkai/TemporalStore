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

## What a manifest can say

A manifest is closed by default, so a misspelt field is an error and not silently ignored. It opens
in the places where blocks differ.

| Need | Field | Example |
|---|---|---|
| More than one capability | `provides` takes a list | `["jobs", "metrics"]` |
| Its own command line | `args` | `["--port", "{port}"]` |
| An address under the name the software reads | `binds` | `{"redis": {"QUEUE_URL": "redis://{host}:{port}"}}` |
| A setting passed as a variable or as an argument | `env` or `arg` | `"arg": "--maxmemory"` |
| Times and sizes written as people write them | `type` `duration`, `size` | `"30s"`, `"256MiB"` |
| A fixed set of answers | `values` | `["noeviction", "allkeys-lru"]` |
| No sensible default | `required` | the graph is refused until it is set |
| Passwords and keys | `secret` | the graph names a variable; the value is never stored |
| A long form kept short | `advanced`, `deprecated` | folded away, or marked |
| The author's own data | `x-...`, `labels`, `version` | kept, never acted on |
| Members that need a majority | `quorum` | `true` on MatrixRaft |

`binds` is what lets one provider serve software that expects different names. The provider says
what it is; the user of it says how it wants to be told. Inside the launch file `{host}` and
`{port}` become the provider's address (`127.0.0.1` when the graph has no hosts) and port, or,
between two containers on one host, the provider's container name and inner port on a shared
network. A container cannot reach a process that listens
on the machine's loopback address, and the plan says so.

Text that reaches the launch file is limited to letters, digits and `_.:/=,+-`, plus the listed
placeholders, so a manifest or a graph cannot run a command.

### Changing the format

`schema` 2 only adds to 1, so every manifest written for 1 still loads. New fields are optional.
Removing or changing a field takes a new number and a time when both are read.

## Topology

A graph says what runs and what uses what. `hosts` says where. It is optional: without it
everything runs on one machine and the files are as before.

```json
{"hosts": [{"name": "a", "address": "10.0.0.11", "zone": "z1"},
           {"name": "b", "address": "10.0.0.12", "zone": "z2"},
           {"name": "c", "address": "10.0.0.13", "zone": "z3"}],
 "infrastructure": [
   {"name": "meta", "block": "metaserver", "uses": [], "hosts": ["a"]},
   {"name": "raft", "block": "matrixraft", "uses": []},
   {"name": "data", "block": "datanode", "uses": ["meta", "raft"], "count": 3}]}
```

The topology is kept apart from the wiring, so the same graph moves between a laptop and three
zones by changing `hosts` only. Its rules:

- **Placement is derived, not listed.** Copies of a replication group go to the zone with the
  fewest of them, then the host with the fewest, then the least loaded host. The same input gives
  the same answer. A node's `hosts` only narrows the choice.
- **A block reaches the nearest copy**: one on its own host if there is one.
- **The plan reports risk.** For every group with `quorum`, it names each zone or host whose loss
  would leave less than a majority. It warns and does not refuse, since a laptop is a fair place
  to run three members.
- **Moving a copy is breaking.** Its files stay where they were, so a change of hosts that moves
  one must be allowed explicitly.
- **One launch file for each host.** A file starts that host's blocks, waits for what they use on
  other hosts, and needs the same `RAFT_TOKEN` everywhere. Studio still starts nothing itself.
- **Private addresses only.** These services have no tenant isolation, so a host address must be
  a private or loopback IPv4 address.

Tried with three loopback addresses as three zones on one Linux machine: the three files started
the cluster, and after the leader's copy was killed a member in another zone accepted writes. Not
tried on separate machines. Two engine limits show there and on a single host alike: a write sent
to a member that is not the leader is refused, so the Redis front often fails, and followers
accept the log but do not serve reads from it.

Still open: moving a copy with its data, several shards with a group for each, and hosts that
report their own zone instead of being typed in.

## What this takes from other projects

| Source | Idea used | Not used yet |
|---|---|---|
| [Google SRE Workbook, configuration design](https://sre.google/workbook/configuration-design/) | Few required answers, a default for everything else, checks on meaning as well as shape | Defaults computed from the machine |
| [Dapr component metadata](https://github.com/dapr/components-contrib/blob/main/component-metadata-schema.json) | Typed settings with duration and size units, allowed values, required and sensitive marks, deprecation | Named sets of sign-in settings |
| [Airbyte connector specification](https://docs.airbyte.com/platform/connector-development/connector-specification-reference) | Secrets declared in the schema so every tool treats them alike; fields a form can fold | Choosing between whole groups of fields |
| [Kafka Connect](https://docs.confluent.io/platform/current/connect/devguide.html) | Importance of a setting, kept here as `advanced` | A plugin that validates its own configuration |
| [Backstage descriptors](https://backstage.io/docs/features/software-catalog/descriptor-format) | Free-form labels beside a strict core | Owners and relations |
| [Compose extensions](https://docs.docker.com/reference/compose-file/extension/) | `x-` fields that the tool ignores | Reusable fragments |
| [OAM](https://github.com/oam-dev/spec) and [KubeVela traits](https://kubevela.io/docs/platform-engineers/traits/customize-trait) | What a block offers is named apart from the block, and there can be several | Traits added around a block; CUE |
| [Crossplane definitions](https://docs.crossplane.io/latest/composition/composite-resource-definitions/) | New versions only add optional fields | Serving two versions with conversion |
| [Grafana plugin.json](https://grafana.com/developers/plugin-tools/reference/plugin-json) | A block carries its own version | Version ranges on dependencies |
| [Score](https://docs.score.dev/docs/score-specification/score-spec-reference/) | A versioned format; what a block needs is separate from how it is provided | Resource references |
| [Nomad](https://developer.hashicorp.com/nomad/docs/job-specification/group) | `count` instead of repeated entries; typed variables | Autoscaling |
| [Docker Compose startup order](https://docs.docker.com/compose/how-tos/startup-order) | Start order follows the wires and waits for health | Restarting users of a failed block |
| [Airbnb](https://airbnb.tech/?p=649) and [Uber](https://www.uber.com/ie/en/blog/how-we-unified-configuration-distribution-across-systems-at-uber/) on configuration rollout | Versioned, reviewed, validated changes: plan, then apply | Staged rollout and automatic rollback |
| [Kubernetes topology spread](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/) and [Nomad spread](https://developer.hashicorp.com/nomad/docs/job-specification/spread) | Spread copies evenly over a named level | A chosen skew, weights |
| [TiDB topology labels](https://docs.pingcap.com/tidb/stable/schedule-replicas-by-topology-labels) and [CockroachDB locality](https://docs.cockroachlabs.com/docs/stable/cockroach-start) | Hosts declare where they are; replicas go to the most different places | Deeper levels such as region and rack |

## Worth doing next

1. **Staged apply.** Start one copy, check its health, then the rest, and stop on failure.
2. **Resources per node** (CPU, memory), with limits passed to containers.
3. **Version ranges** on what a block requires.
4. **Blocks from a repository**, with a digest, a license check and contract tests.
5. **Volumes** for containers that keep data, limited to directories Studio owns.

A secret is written into `launch.sh` as a reference to a variable, which must be set when the
script runs. Other settings are written as they are. A secret is kept out of the graph and the
file, not out of the running system: once passed as a variable or an argument, anyone who can
inspect the container or the process can read it.
