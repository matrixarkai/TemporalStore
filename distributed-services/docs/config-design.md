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

`binds` is what lets one provider serve software that expects different names. The provider says
what it is; the user of it says how it wants to be told. Inside the launch file `{host}` and
`{port}` become `127.0.0.1` and the provider's port, or, between two containers, the provider's
container name and inner port on a shared network. A container cannot reach a process that listens
on the machine's loopback address, and the plan says so.

Text that reaches the launch file is limited to letters, digits and `_.:/=,+-`, plus the listed
placeholders, so a manifest or a graph cannot run a command.

### Changing the format

`schema` 2 only adds to 1, so every manifest written for 1 still loads. New fields are optional.
Removing or changing a field takes a new number and a time when both are read.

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
