# ScyllaDB DBA foundation

ScyllaDB support in the DBA agent is diagnostic-only. It provides discovery, a strict nodetool allowlist, a versioned CQL template registry, audit-only pod/exec logging, node-local slow-query analysis, and advisory data-model/query-pattern review. The agent does not enable tracing, change Scylla settings, run repairs or compactions, restart nodes, or alter Kubernetes resources.

## Discovery

`find_database_pods` supports `scylladb` and the `scylla` alias. It recognizes Operator, generic/Helm StatefulSet, and Bitnami-style deployments through pod name, labels, container name, or image text. The human output preserves:

- `scylla/cluster`, `scylla/datacenter`, `scylla/rack`
- rack ordinal when the operator exposes it
- StatefulSet owner and StatefulSet ordinal
- common `app.kubernetes.io/*` identity labels
- the `scylla-manager-agent` sidecar, reported separately from the node

The `scylla-manager-agent` sidecar and a Scylla Manager deployment are never selected as database nodes. Manager pods are reported as separate topology context only. Multi-DC ownership comes from Scylla and Kubernetes labels as hints; the server remains authoritative.

The CRD lookup is optional and read-only. It may list `scyllaclusters.scylla.scylladb.com` and `scylladbclusters.scylla.scylladb.com` when RBAC permits it, including datacenter counts when present. A missing CRD or a 403 is an explicit evidence limitation rather than a discovery failure.

## Kubernetes access

Keep pod discovery and pod/exec namespaced. Do not grant Secrets, Deployments, StatefulSets, write access, pod patching, or pod deletion. If Scylla CRD context is useful, grant only `get` and `list` on those namespaced resources:

```yaml
rules:
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["pods/exec"]
    verbs: ["create", "get"]
  - apiGroups: ["scylla.scylladb.com"]
    resources: ["scyllaclusters", "scylladbclusters"]
    verbs: ["get", "list"]
```

Do not widen this role to the Scylla Manager namespace unless that component is explicitly in scope. Resource-scoped RBAC matters especially for ScyllaDB: a Scylla pod can expose an unauthenticated REST API on its localhost boundary, so anyone allowed to exec can reach APIs that the CQL role does not authorize. This tool does not probe that REST API.

## Client and credentials

CQL runs as `cqlsh localhost 9042 --cqlshrc <path> --no-color --request-timeout=<seconds> -e <registered template>`. The path defaults to `/etc/cqlsh/copilot_dba.cqlshrc`; set `DBA_SCYLLADB_CQLSHRC` only to another validated absolute path. Mount that file as a read-only Kubernetes Secret and configure the dedicated database user there.

The agent never adds a username, password, token, TLS flag, connection string, shell, stdin, TTY, environment value, or user-supplied SQL to argv. Do not add TLS flags; let the mounted `cqlshrc` define the server-approved transport and authentication policy. Keep the mounted user read-only and do not grant application table access for the slow-query foundation.

## Command safety

`nodetool` is detected first, then `scylla nodetool`. There are no renamed-binary, Java, or `curl` probes. Every call is fixed direct argv through the shared pod/exec helper with stderr capture, no stdin/TTY, and a bounded timeout.

Only these read-only commands are accepted:

- `status`, `info`, `describecluster`
- `gossipinfo`, `statusgossip`, `statusbinary`, `version`
- `tablestats`/`cfstats` and `tablehistograms`/`cfhistograms`
- `proxyhistograms`, `compactionstats`, `compactionhistory`
- `netstats`, `listsnapshots`, `viewbuildstatus`
- `toppartitions`
- `describering`, `getendpoints`
- `getcompactionthroughput`, `getstreamthroughput`

Unknown subcommands are rejected by default. Unknown flags are rejected per command, and keyspace/table targets must be validated identifiers. Validation happens before binary detection and before exec.

The CQL registry accepts no user statements. Templates are versioned, start with `SELECT JSON`, target only system, system_schema, or Scylla system/virtual system tables, and always have a bounded `LIMIT`. `ALLOW FILTERING`, `TRACING ON`, writes, DDL, and maintenance statements are not reachable. `limit` is clamped; `session_id` must be a UUID, and keyspace/table parameters must be validated identifiers.

## Slow-query analysis

`get_scylladb_slow_queries(namespace=None, pod=None, minutes=60, min_duration_ms=500, limit=25, output_mode="human")` reads a bounded sample of `system_traces.node_slow_log`. When a session ID is present and the metadata tables are readable, it reads a small number of `sessions` and `events` rows for coordinator and shard context. It never enables tracing or slow-query logging.

The report states whether readable `system.config` says slow-query logging is enabled, its configured threshold, trace probability, the `system_traces` replication factor, and the node_slow_log TTL. Missing configuration or tables are reported as prerequisites rather than inferred. When no matching rows are present in the bounded sample, the report distinguishes an empty sample from unavailable evidence.

Statements are normalized and truncated to 320 characters: literals become `?`, numeric literals are removed, and the trace `parameters` map is never echoed. Aggregation includes run count, total duration, p50/p99/max duration, coordinator node, keyspace/table, consistency level, and shard when the source exposes them. It also reports range-scan-shaped rows and p99/p50 outliers.

The tool always collects read-only `nodetool proxyhistograms` evidence and reads `nodetool tablehistograms` for up to three top tables by aggregate slow-query duration. This evidence is node-local. Other nodes may coordinate different traffic, so one node is not a cluster-wide latency conclusion.

Use `output_mode="json"` for the stable `cloud-copilot.dba.scylladb.v1` envelope with `tool`, `status`, `generated_at`, `data.report`, and bounded metadata/errors. Errors are secret-redacted. The envelope does not contain CQL, argv, credentials, raw command output, or trace parameters.

## Data-model and query-pattern advice

`recommend_scylladb_data_model(namespace, pod, keyspace, table=None, output_mode="human")` reviews one database node pod. It reads only:

- `system_schema.keyspaces`, `system_schema.tables`, `system_schema.columns`, `system_schema.indexes`, and `system_schema.views`
- `system.large_partitions`, `system.large_rows`, and `system.large_cells` when those virtual tables are available
- the existing bounded `system_traces.node_slow_log` source for slow-query correlation
- the already allowlisted `nodetool tablestats` and `nodetool tablehistograms` forms

It does not read application rows, run `EXPLAIN`-like user CQL, issue `ALTER`, create indexes or materialized views, run repair/compaction, or change Kubernetes state. User-supplied keyspace/table values are validated as single unquoted identifiers before a versioned template is rendered.

The report preserves missing privilege, missing virtual-table, missing tracing, and nodetool evidence as gaps instead of inventing evidence. Recommendations are advisory cards with triggering evidence, suggested change, risk/trade-off, migration/recompaction cost, and `No change was applied.`

Advice may cover partition-key bucketing, query-table denormalization, materialized-view suitability, secondary-index and `ALLOW FILTERING` alternatives, multi-partition `IN` and range scans, paging/limit evidence gaps, LWT frequency, collection and counter growth, TWCS suitability for time-series data, RF/rack assumptions, and tablet-mode verification. For hot partitions, correlate this node-local evidence with separate targeted runs; one node is not a cluster-wide conclusion.

## Compaction, repair, and snapshot health

`get_scylladb_compaction_report(namespace=None, pod=None, keyspace=None, table=None, output_mode="human")` is diagnostic-only. It reads `compactionstats -H`, `compactionhistory`, optional `tablestats keyspace.table` and `tablehistograms keyspace.table`, `listsnapshots`, and `getcompactionthroughput` through the existing nodetool allowlist, plus `system.compaction_history` and optional table options through versioned `SELECT JSON` templates. It reports pending and active work, throughput, compaction input/output ratios, recent history, SSTable and space evidence, SSTables-per-read when table histograms expose it, compression, tombstone indicators, GC-grace context, and bounded snapshot rows. Missing evidence is labeled as a prerequisite rather than inferred.

Repair cadence comes only from Scylla Manager's read-only `sctool status`, `sctool tasks`, and `sctool progress` views when a Manager pod is discoverable in scope. The tool never creates, modifies, restarts, or cancels Manager tasks. If no Manager pod is found, the report says so rather than assuming repair health. Snapshots are listed with `nodetool listsnapshots`; undated non-empty rows are flagged for operator retention review. No compaction, repair, cleanup, snapshot deletion, configuration, data, or Kubernetes change is executed.

## Resource, shard, disk, and partition forensics

`get_scylladb_resource_report(namespace=None, pod=None, output_mode="human")` collects Kubernetes container resource evidence (including CPU/memory requests and limits, a Guaranteed QoS hint, `--smp`, `--cpuset`, and developer-mode invocation hints), PVC capacity and storage-class hints, one direct `df -P` read, `nodetool info`, and bounded readable Scylla virtual-table evidence. The latter may expose reactor utilization, scheduler groups, memory, cache, and I/O-queue evidence; version-dependent or RBAC-protected sources are reported as unavailable rather than invented. The report correlates large-partition evidence from `system.large_partitions` and never probes the unauthenticated localhost REST API.

`analyze_scylladb_partitions(namespace, pod, keyspace=None, table=None, duration_seconds=5, output_mode="human")` uses one node and one bounded `nodetool toppartitions` run when keyspace and table identifiers are supplied. The duration is clamped to 1-60 seconds and the exec timeout remains bounded. It also reads a bounded `system.large_partitions` sample. Partition keys are emitted only as truncated SHA-256 fingerprints when available, or omitted; raw key text is never returned. One node's sample is node-local. All recommendations on hot partitions, shard-aware drivers, compaction scheduling, CPU pinning, Guaranteed QoS, and memory-limit alignment are advisory and no change is applied.

## Topology analysis

`get_scylladb_topology_report(namespace=None, pod=None, output_mode="human")` builds a runtime view from read-only `nodetool status`, `describecluster`, `gossipinfo`, `statusgossip`, `statusbinary`, and `netstats`. It supplements that view with selected `system.local`, `system.peers`, and `system.peers_v2` metadata and bounded `system_schema.keyspaces` replication metadata.

The report groups parsed nodes by datacenter and rack and shows state, load, token/ownership evidence, and host ID. It compares release and schema versions, counts distinct schema versions as disagreement evidence, flags gossip generations older than 900 seconds when a parseable timestamp is present, reports unreachable nodes, and checks hint and streaming activity from `netstats`. Replication/rack comparisons distinguish `SimpleStrategy` from datacenter strategy and label missing evidence as unknown.

When optional ScyllaCluster CRD access is readable, the report shows desired datacenter/rack membership as a hint and compares it with runtime and Kubernetes label evidence. It never treats the CRD or labels as authoritative. If a pod is not selected or is explicitly requested, the tool attempts one confirmation from another database pod before calling a node down; otherwise the down or partitioned finding remains unconfirmed.

For tablets, the tool chooses at most one non-system keyspace from the bounded keyspace metadata and runs validated `nodetool describering <keyspace>`. It reports tablet rows and bounded owner counts rather than echoing full tablet maps. If no non-system keyspace is available, tablet placement is explicitly unavailable.

## Workload, clients, and errors

`get_scylladb_workload_report(namespace=None, pod=None, minutes=60, output_mode="human")` accepts a 1-10080-minute window and examines at most three database pods. It reads `system.clients` where available, selected `system.metrics` counters, existing `system_traces.node_slow_log` evidence, and safe `nodetool info`, `proxyhistograms`, `compactionstats -H`, and `netstats` views.

It summarizes connections by driver name/version, client type, connection stage, protocol, TLS state, hashed username, shard ID, and count. The query never selects client addresses or connection endpoints, and usernames are reduced to a short SHA-256 token before reporting. Missing shard IDs, shard imbalance, missing driver metadata, request mix, LWT, range scans, batches, Alternator-shaped evidence, timeouts, unavailable/blocked counters, scheduler pressure, and hint backlog are advisory findings only when their source is readable.

The report keeps recommendations advisory and evidence-linked: verify shard-aware/token-aware behavior, load balancing, pool sizing, retries, speculative execution, and batch use. It never issues a client change, changes Scylla settings, installs tooling, or claims any remediation was applied. Missing system tables, metrics, tracing data, RBAC, or nodetool evidence are stated as prerequisites.

## Metrics trends and snapshot deltas

`get_scylladb_metrics_trends(namespace=None, pod=None, hours=24, project_id=None, output_mode="human")` is metrics-only. It reads the generic Cloud Monitoring/Managed Prometheus reader and resolves stable logical aliases to existing metric types. It recognizes native Scylla Prometheus evidence from `prometheus.io/*` annotations or port 9180, matching ServiceMonitor selector evidence, Scylla Monitoring/`ScyllaDBMonitoring` metadata, and any already-federated, remote-written, or GMP pipeline that carries `scylla_*` series. It never installs tooling, probes a Prometheus endpoint, or falls back to pod/exec; if no source is found, it returns an operator prerequisite.

Set `DBA_SCYLLADB_METRICS_PROJECT_ID` to identify a dedicated monitoring project. The tool then falls back to `DBA_DATABASE_METRICS_PROJECT_ID`, existing DBA service-specific project variables, `GOOGLE_CLOUD_PROJECT`/`GCP_PROJECT_ID`, and workload credentials. The window is bounded to 1-168 hours. The report includes CQL operation counters by type, read and write latency quantiles when `quantile` labels are present, timeout/unavailable/shed counters, reactor utilization, cache hit evidence, compaction counts, hints, disk-free aliases, and client connections. Counter decreases are counted as restart/reset evidence and never produce a negative rate.

`get_scylladb_snapshot_diff(namespace, pod, interval_minutes=5, output_mode="human", container=None)` compares two bounded reads 1-60 minutes apart on one node. It reuses the read-only `nodetool info`, `compactionstats -H`, `netstats`, and `tablestats` forms, plus a bounded `system.clients` row count where available. The report includes reads/writes, SSTable count, live space, compactions, hints, latency, and connection deltas and rates. Cumulative read/write counter decreases are marked as restart/reset evidence rather than reported as negative rates.

Both tools retain only selected numeric evidence. They do not persist credentials, secrets, application data, CQL, argv, or raw command output. JSON uses the stable `cloud-copilot.dba.scylladb.v1` envelope with `generated_at`, `tool`, `status`, `data.report`, bounded `metadata`, and secret-redacted `errors`.

## Idle-cost assessment

`collect_database_idle_assessment(db_type="scylladb")` reuses the existing Scylla metric aliases and the shared Cloud Monitoring/GMP reader. The decision unit is the `scylla/cluster` (or generic StatefulSet) with an optional datacenter sub-unit. A candidate requires every member node to pass work, coverage, eligibility, and safety evidence; one busy node blocks the unit, and one node is only a right-sizing note requiring owner approval.

Work combines coordinator reads/writes, CQL batches, and Alternator request rates. System-keyspace-labeled coordinator traffic is excluded; when labels cannot identify driver polling, set `DBA_IDLE_EXPORTER_BASELINE_OPS_PER_SEC`. CPU classification uses `scylla_reactor_utilization`, while container CPU/memory is context. Running repair, active streaming, pending hints, and heavy compaction are blockers. Scylla Manager pods are protected cost; CDC, Alternator, materialized views, and cross-DC consumers are approval/evidence items, and local-SSD clusters cannot model stop/schedule savings.

## Remediation recommendations

`get_scylladb_remediation_recommendations(namespace, pod, keyspace=None, include_partition_sampling=True, output_mode="human")` correlates the existing bounded evidence collectors on one database node. It is diagnostic-only and adds no CQL template or nodetool subcommand. It reuses the slow-query, schema/large-partition, compaction/repair, resource/shard, topology, and workload evidence paths; a missing source remains an explicit evidence gap rather than an assumption.

The tool reports advisory cards for `data_model`, `query_pattern`, `compaction`, `tombstones`, `repair`, `topology`, `shard_balance`, `memory`, `storage`, and `clients` only when a triggering measurement is present. Each card has a stable id, category, triggering evidence, suggested change, risk/trade-off, required approver, and `No change was applied.` If an operator command is shown, it is plain text and explicitly labeled as operator execution only; the agent never runs it.

When enabled and a validated table target is available from the selected keyspace or slow-query evidence, the tool runs the existing bounded `toppartitions` sample once on one node. The sample duration is five seconds, within the existing 1-60 second limit, and partition keys are hashed or omitted. Client usernames are hashed, client addresses are not selected, and credentials are never placed on argv or echoed. JSON remains the stable `cloud-copilot.dba.scylladb.v1` envelope and errors are secret-redacted.
