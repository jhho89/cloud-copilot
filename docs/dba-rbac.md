# DBA agent read-only access

The DBA agent is diagnostic-only. It does not execute application SQL, create or alter database objects, mutate pods, or restart workloads. For MySQL/MariaDB, `EXPLAIN` is the only query execution supported and destructive statements are rejected before execution. For Redis/Valkey, only the explicit read-only diagnostic commands below are allowed. For ClickHouse, the agent executes only versioned registry SQL, checks `getSetting('readonly') = 1`, and treats all recommendations as advisory.

## Kubernetes RBAC

Bind the following role to the service account that runs the Kubernetes Copilot. Scope it to the database namespace rather than the cluster. For a multi-namespace deployment, create one role and binding per database namespace.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: dba-copilot-readonly
  namespace: database
rules:
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["pods/log"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["pods/exec"]
    verbs: ["create", "get"]
  # Optional: discovery of Altinity ClickHouseInstallations and ScyllaDB
  # cluster CRDs. Omit the rule for a resource family when the agent should
  # rely on pod metadata alone; it reports denial instead of failing pod
  # discovery.
  - apiGroups: ["clickhouse.altinity.com"]
    resources: ["clickhouseinstallations"]
    verbs: ["get", "list"]
  - apiGroups: ["scylla.scylladb.com"]
    resources: ["scyllaclusters", "scylladbclusters"]
    verbs: ["get", "list"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: dba-copilot-readonly
  namespace: database
subjects:
  - kind: ServiceAccount
    name: cloud-copilot
    namespace: copilot
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: dba-copilot-readonly
```

Do not grant `secrets`, `deployments`, `statefulsets`, pod deletion, pod patching, or database write access. Keep cluster-wide pod discovery disabled unless there is a documented need for it. The optional CRD rules are read-only and namespaced; do not grant create, patch, update, delete, or cluster scope. Scope the ScyllaDB rules to the namespaces that contain database nodes; do not grant access to Scylla Manager deployment namespaces unless the manager itself is intentionally in scope.

Where your Kubernetes distribution enforces `resourceNames` for `pods/exec`, list the database pod names in the `pods/exec` rule and omit `list`/`watch` if discovery is handled externally. Verify the restriction in your environment because enforcement of resource names for connect subresources varies.

## Streamed log mode

Streamed mode expects the database's slow log to appear in the selected container's `stdout` or `stderr`. If `slow_query_log=FILE`, configure the database image or a sidecar/collector to stream that file; table output is not supported. The default mode calls the Kubernetes pod-log API with a bounded time window and line tail. It does not use pod/exec.

## File-log prerequisites

File mode is disabled unless an operator configures an exact path:

```bash
# One path
DBA_SLOW_LOG_FILE_PATH=/var/log/mysql/slow.log

# Multiple selectable paths (semicolon-separated)
DBA_ALLOWED_SLOW_LOG_PATHS=/var/log/mysql/slow.log;/var/log/mariadb/slow.log
```

Path rules:

- Paths are absolute POSIX paths. Empty components, `.`, `..`, backslashes, NUL, trailing separators, and control characters are rejected.
- The agent does not expand shell expressions. The configured value is the literal pod path.
- File mode runs only `/usr/bin/tail --lines=<bounded count> -- <path>`. It does not run a shell or execute SQL.
- The database container must have `/usr/bin/tail` and the service-account identity must be allowed to exec into the selected pod and container.
- The path must be readable by the container user and should point to a regular file on a stable volume. If log rotation replaces the file by rename, configure rotation to recreate and reopen the log safely.
- The operator is responsible for ensuring the allowlisted path and its parents are not attacker-writable or replaced by symlinks. The remote exec does not perform a TOCTOU-free symlink check.
- Prefer a sidecar or collector streaming the file when it is available; use file mode only when pod logs cannot expose the data.

The pod/exec audit record contains the event time, namespace, pod, operation, fixed binary, and, for file mode, the configured path; it includes the container only when one is selected. It does not record SQL, query output, credentials, or command strings.

## Replica selection

Pass `namespace` and `pod_name` for a targeted investigation. When discovery is needed, use `namespace` plus a narrow `label_selector`; avoid cluster-wide scans in production.

For a replicated deployment, analyze the primary for write-path queries and replicas separately for read-path queries. Do not assume every replica has the same workload or slow-log contents. For file mode, selecting one pod at a time also limits exec fan-out; repeat the analysis on additional replicas only when their traffic pattern is relevant.

## Redis/Valkey slow-log mode

`find_database_pods` recognizes Redis and Valkey by pod name, label text, container name, or image. When a pod has a StatefulSet owner reference and an ordinal suffix such as `cache-2`, the tool reports the StatefulSet and ordinal as topology hints. Explicit role labels (`app.kubernetes.io/component`, `redis-role`, `valkey-role`, or provider-specific role labels) are reported when they name `master`, `primary`, `replica`, `slave`, or `sentinel`. These are hints, not authoritative topology probes.

The Redis path runs `valkey-cli --json` first and falls back to `redis-cli --json`. It does not try alternate or renamed binaries, does not probe credentials, and does not attempt to discover renamed commands. If neither known CLI binary exists in the selected pod/container, the tool fails clearly.

Commands are validated against a strict allowlist before execution:

- `SLOWLOG GET <count>`
- `SLOWLOG LEN`
- `CONFIG GET slowlog-max-len`

The blocked-command layer explicitly rejects `KEYS`, `DEBUG`, `CONFIG SET`, `LATENCY RESET`, `SLOWLOG RESET`, `CLIENT KILL`, `MONITOR`, `SAVE`, `FLUSHDB`, `FLUSHALL`, and destructive or maintenance commands. The CLI runs as direct argv over pod/exec; there is no shell for the Redis path.

Password authentication must already be present in the selected container. Prefer `REDISCLI_AUTH` or `VALKEYCLI_AUTH` populated from a Kubernetes Secret, or mount a read-only CLI configuration if ACL or transport settings require one. The tool does not accept passwords, usernames, or authentication tokens as arguments and does not add credentials to argv. Pod environment values are inherited by `valkey-cli`/`redis-cli`; the tool itself does not read them.

Redis/Valkey analysis performs four bounded pod/exec calls per selected pod: CLI detection with `--version`, `SLOWLOG GET`, `SLOWLOG LEN`, and `CONFIG GET slowlog-max-len`. Output is parsed as CLI JSON or RESP arrays, filtered by duration, sorted by total duration, and grouped by command family. Each entry is labeled with its pod and known role/topology. If `SLOWLOG LEN` equals `slowlog-max-len`, the report states that the slow log is saturated and older entries may have been evicted. All findings are advisory only; the tool changes no Redis or Valkey state.

## Redis/Valkey memory, big-key, and latency mode

Memory reports run the same known CLI with these allowlisted commands:

- `INFO memory`
- `INFO stats`
- `INFO persistence`
- `INFO replication`
- `MEMORY STATS`

Latency and client reports additionally allow `LATENCY HISTORY` for `command`, `expire-cycle`, `eviction-cycle`, `eviction-del`, `fork`, `aof-fsync`, and `rdb-save`, plus `LATENCY DOCTOR`, `CONFIG GET io-threads`, `CLIENT LIST`, `CLIENT ID`, `INFO clients`, `CONFIG GET client-output-buffer-limit`, `CLUSTER INFO`, `CLUSTER MYID`, `CLUSTER SHARDS`, `CLUSTER NODES`, `SENTINEL MASTERS`, `SENTINEL REPLICAS <name>`, and `SENTINEL SENTINELS <name>`. Latency reports correlate those events with slow-log, memory, command-rate, and persistence evidence. `io-threads` is context, not proof of causation.

Big-key analysis requires one namespace and pod. It invokes `valkey-cli --bigkeys` or `--memkeys` (preferring Valkey), falling back to `redis-cli`; the CLI uses `SCAN` internally. The agent does not issue `KEYS`, a manual `SCAN`, `DEBUG`, or any mutation command. The exec timeout is bounded and the CLI is throttled with `-i 0.01` by default. Because the analyzer iterates the keyspace, use it on a selected node and avoid simultaneous scans of every replica.

The tools re-read `INFO replication` at execution time. Reports label runtime role explicitly (including `unknown` when unavailable) and preserve namespace/pod attribution. Recommendations remain advisory; no memory setting, eviction policy, persistence setting, or key is changed.

## Redis/Valkey client and topology mode

`get_redis_client_report` uses the client and topology commands above. It reports `maxclients` headroom, blocked clients, and subscription counts from `INFO clients`; groups offending connections by `CLIENT SETNAME` (or address for unnamed clients); flags large `qbuf`, `omem`, long-lived/idle connections, and clients stuck in `MONITOR`; and explains likely application-side causes such as slow consumers, leaked pools, pub/sub backpressure, or accidental MONITOR use.

Topology is always observed at report execution time. `INFO replication` supplies runtime role, replica offsets, backlog size/use/headroom, and `master_replid`; `CLUSTER INFO`, `CLUSTER MYID`, and `CLUSTER SHARDS` identify cluster state, shard slots, and the current pod's node role. Sentinel pods are discovered from Redis/Valkey-related image, container name, pod name, or label text containing `sentinel`; `SENTINEL MASTERS`, `SENTINEL REPLICAS`, and `SENTINEL SENTINELS` provide each Sentinel's view of the current master, quorum, replica state, and peer Sentinels.

For cluster mode, client evidence is per node. A single shard's report does not describe the whole dataset or connection population; every shard master must be examined when a cluster-wide view is required, which increases pod/exec fan-out with shard count. Kubernetes labels remain hints, not authoritative role evidence. Reports explicitly mark missing, denied, or malformed topology data and remain advisory-only.

The shared pod/exec wrapper uses fixed argv, no stdin, no TTY, enabled stderr, a bounded request timeout, and the same audit event as MySQL file mode. The audit record does not include Redis commands, output, or credentials.

## Redis/Valkey metrics and snapshot mode

`get_redis_metrics_trends` uses metrics rather than pod/exec for time-window questions about hit rate, memory, evictions, connected clients, and ops/sec. It can use a `redis_exporter`/`valkey-exporter` sidecar identified by container/image text and `prometheus.io/scrape`, `prometheus.io/port`, and `prometheus.io/path` annotations, or an existing Google Managed Prometheus/GKE pipeline readable through the service's existing Cloud Monitoring integration. It does not create a new metrics integration or fall back to pod/exec. If no sidecar and no matching Redis series are discoverable, it reports the prerequisite clearly. Set `DBA_REDIS_METRICS_PROJECT_ID` when the default workload credentials do not identify the monitoring project.

`get_redis_snapshot_diff` makes two bounded, read-only INFO evidence collections on one selected pod, separated by 1-60 minutes. It reports selected deltas such as memory, fragmentation drift, eviction rate, hit/miss delta, instantaneous ops change, and connected-client change. It retains only selected numeric fields and runtime role evidence; it does not persist credentials, secrets, Redis commands, or raw output. Because the tool waits between snapshots, avoid long intervals and simultaneous fan-out without explicit agreement.

No Redis/Valkey metrics or snapshot tool changes configuration, resources, or data.

## Redis/Valkey structured output

Redis/Valkey tools accept `output_mode='human'` (the default, preserving existing Markdown) or `output_mode='json'`. JSON uses `schema_version: cloud-copilot.dba.redis.v1`, `tool`, `status`, `generated_at`, a Markdown `data.report`, and bounded metadata. Failures use `status: error` and an `errors` array. The envelope excludes credentials, command arguments, and raw CLI output. Pass JSON verbatim to dashboards or automation.

For common discovery labels, exporter prerequisites, TLS limitations, CLI availability, and Valkey release differences, see `services/k8s-copilot/docs/redis-valkey-dba.md`.

## Redis/Valkey remediation recommendations

`get_redis_remediation_recommendations` reuses the existing diagnostics and produces node-level, evidence-linked advisory cards for command patterns, memory, persistence, clients, and topology. It does not introduce a new Redis command. It reads the fixed slowlog, INFO/MEMORY, latency, client/topology, and `CONFIG GET` forms already described above. When `include_bigkeys` is enabled (the default), it invokes only the existing SCAN-based `--bigkeys` CLI mode for one selected pod with a bounded interval and timeout; it never issues `KEYS`, a manual `SCAN`, `DEBUG`, or a mutation command.

`get_clickhouse_remediation_recommendations` reuses the existing ClickHouse registry queries, catalog/table-design collectors, and safe `EXPLAIN` path. It introduces no query form and requires no additional RBAC. Recommendations are advisory cards only; operator command text, when present, is for operator execution and the agent never runs it.

## ClickHouse metrics and snapshot mode

`get_clickhouse_metrics_trends` reads existing Cloud Monitoring/Managed Prometheus series only. It recognizes a native ClickHouse Prometheus endpoint with `prometheus.io/*` annotations or port 9363, Altinity operator metrics, or an existing GMP/GKE pipeline carrying the `ClickHouseProfileEvents_*`, `ClickHouseMetrics_*`, `ClickHouseAsyncMetrics_*`, or `chi_clickhouse_*` families. It never falls back to pod/exec for trends and never installs an exporter. If no source is discoverable, it reports the prerequisite. Set `DBA_CLICKHOUSE_METRICS_PROJECT_ID` when the default workload credentials do not identify the monitoring project.

`collect_database_idle_assessment(db_type="clickhouse")` reuses those read-only metric families and Altinity aliases for cluster-level idle-cost evidence. It reports ingest work as active work, requires every shard replica to be idle before candidacy, attaches Keeper/ZooKeeper pods as protected cost, and exposes object-storage disks and cross-cluster consumers as approval risks. It never models single-replica removal as savings and remains advisory.

`get_clickhouse_snapshot_diff` makes two bounded reads of selected `system.events`, `system.metrics`, and `system.asynchronous_metrics` values 1-60 minutes apart through the existing versioned registry and readonly profile check. It retains only selected numeric fields and never persists credentials, secrets, raw application data, or query text.

No ClickHouse metrics or snapshot tool changes configuration, resources, or data.

## ClickHouse structured output

ClickHouse tools accept `output_mode='human'` (the default, preserving existing Markdown) or `output_mode='json'`. JSON uses `schema_version: cloud-copilot.dba.clickhouse.v1`, `generated_at`, `tool`, `status`, `data.report`, and bounded metadata. Failures use `status: error` and an `errors` array. The envelope excludes credentials, secrets, and raw application data. Pass JSON verbatim to dashboards or automation.

Each recommendation states the measurement that triggered it, a suggested change, and the risk or trade-off, and explicitly says that no change was applied. Evidence gaps are labeled rather than filled with assumptions. Cluster evidence is shard-local, so one pod's report does not describe a multi-shard cluster; Kubernetes role labels remain hints. The tool may also read Sentinel views for topology context when Sentinel pods are selected or discovered.

The report compares `INFO memory maxmemory` with the selected database container's Kubernetes memory limit when that limit is present, but it never changes a resource limit or Redis setting. Recommendations can include `SCAN` iteration, bounded collection reads, `UNLINK`, client pipelining, TTL review, eviction-policy trade-offs, defragmentation suitability, persistence/fork mitigation, replica-based backups, client ownership/backpressure, and cluster-health stabilization. All are advisory; the tool executes no remediation.

## ScyllaDB foundation

`find_database_pods` supports `scylladb` and `scylla`. It matches Scylla Operator, Helm/generic StatefulSet, and Bitnami-style pods by pod name, labels, container name, or image. It preserves `scylla/cluster`, `scylla/datacenter`, `scylla/rack`, rack ordinal, StatefulSet ordinal, and multi-DC owner hints. A `scylla-manager-agent` sidecar is reported separately; it is not a database node. Scylla Manager pods are also reported separately and remain outside database-node selection.

Optional `scyllaclusters.scylla.scylladb.com` and `scylladbclusters.scylla.scylladb.com` access is get/list only. A denial or missing CRD is reported as an evidence limitation; it does not hide pod-level discovery.

For CQL, set `DBA_SCYLLADB_CQLSHRC` to a validated absolute path only when the default `/etc/cqlsh/copilot_dba.cqlshrc` differs. That file must be a Kubernetes Secret-mounted, read-only `cqlshrc`. The agent connects only to localhost:9042 with fixed direct argv, `--no-color`, a bounded `--request-timeout`, and `-e <registered template>`. It never uses `-u`, `-p`, environment credentials, TLS flags, shell, stdin, a TTY, or user SQL. The CQL registry contains only `SELECT JSON` queries over system, system_schema, and Scylla system_traces/system virtual tables, and every template has a `LIMIT`; `ALLOW FILTERING` is never used.

Only these nodetool forms are allowed: `status`, `info`, `describecluster`, `gossipinfo`, `statusgossip`, `statusbinary`, `version`, `tablestats`/`cfstats`, `tablehistograms`/`cfhistograms`, `proxyhistograms`, `compactionstats`, `compactionhistory`, `netstats`, `listsnapshots`, `viewbuildstatus`, `describering`, `getendpoints`, `getcompactionthroughput`, and `getstreamthroughput`. Flags and keyspace/table targets are validated per command. The binary is `nodetool`, with a fixed fallback to the Scylla binary's `nodetool` subcommand; there are no Java or `curl` probes. Every exec is direct argv, has no stdin/TTY, captures stderr, is bounded, and emits the same minimal audit event without commands, CQL, output, or credentials.

The pod can expose an unauthenticated localhost Scylla REST API. This agent intentionally does not probe that API. Namespace-scoped and resource-scoped Kubernetes RBAC remains essential because pod/exec grants access to that localhost boundary.

`get_scylladb_slow_queries` reads a bounded `system_traces.node_slow_log` sample and optional `sessions`/`events` metadata when the tables are readable. It reports slow-query logging prerequisites, threshold, trace probability, TTL, and `system_traces` replication factor where available. It never enables tracing or logging. It groups normalized, truncated statement shapes and reports duration percentiles, coordinator, keyspace/table, consistency, and shard only where the schema exposes them; it never echoes bound values or the trace `parameters` map. Read-only `proxyhistograms` and top-table `tablehistograms` evidence is always collected. Evidence is node-local; other nodes may coordinate different traffic.

`recommend_scylladb_data_model` reuses the same mounted read-only CQL profile, versioned template registry, direct argv, and strict nodetool allowlist. It reads only bounded system-schema metadata, system large-partition/row/cell diagnostic tables when available, existing trace evidence, and the registered `tablestats`/`tablehistograms` forms. It returns evidence-linked advisory cards only and never reads application rows or applies a schema, compaction, repair, or Kubernetes change.
The compaction and resource forensics tools reuse the same pod/exec and CQL safety model. They add only read-only nodetool views, bounded virtual-table queries, Kubernetes pod/PVC metadata, one direct `df -P` read, and fixed Scylla Manager `sctool` status/task/progress reads. They do not require Secrets, resource-write, pod-write, proxy, or Manager-task permissions. Partition-key values are hashed or omitted, and every finding remains advisory.
`get_scylladb_topology_report` and `get_scylladb_workload_report` use the same safety model. The topology tool reads selected `system.local`, `system.peers`, `system.peers_v2`, and `system_schema.keyspaces` metadata plus fixed read-only `nodetool status`, `describecluster`, `gossipinfo`, `statusgossip`, `statusbinary`, `netstats`, and one validated `describering` target. It compares operator CRD and Kubernetes label hints with runtime evidence, confirms down nodes from a second database pod where available, and reports missing CRD/RBAC or gossip views as limitations.

The workload tool reads `system.clients` without client addresses, hashes usernames to a short non-reversible attribution token, reads selected `system.metrics` counters, existing `system_traces.node_slow_log` evidence, and safe `nodetool info`, `proxyhistograms`, `compactionstats -H`, and `netstats` views. It never enables tracing, changes a driver or client, installs an exporter, or alters configuration. It examines at most three pods and treats every source as node-local. Client identity is minimized; credential-like text is redacted in structured errors.

## ScyllaDB metrics and snapshot mode

`get_scylladb_metrics_trends` and `collect_database_idle_assessment(db_type="scylladb")` read existing Cloud Monitoring/Managed Prometheus series only. They recognize a native Scylla Prometheus endpoint through `prometheus.io/*` annotations or port 9180, matching ServiceMonitor selector evidence, Scylla Monitoring/`ScyllaDBMonitoring` pipeline evidence in Kubernetes metadata, or an existing GMP/GKE pipeline carrying `scylla_storage_proxy_*`, `scylla_transport_*`, `scylla_alternator_*`, `scylla_reactor_*`, `scylla_cache_*`, `scylla_compaction_*`, `scylla_hints_*`, and repair/streaming families. They do not install an exporter, probe an endpoint, or fall back to pod/exec. If no matching series is discoverable, they report the prerequisite clearly. Set `DBA_SCYLLADB_METRICS_PROJECT_ID` when the default workload credentials do not identify the monitoring project; the tool then falls back to the existing database metrics project variables.

Idle-cost assessment additionally reads ScyllaCluster/ScyllaDBCluster CRDs when optional custom-object read access exists, and explicitly labels that evidence as unavailable if the CRD or permission is absent. It requires the same pod, namespace, PVC, CronJob, and node read access described above; no resource-write or Manager-task permission is needed. Scylla Manager pods are protected members, not database-node savings.

Counter decreases are retained as restart/reset evidence and never produce a negative rate. Trends cover CQL operation families, read/write latency quantiles, timeout, unavailable, and shed requests, reactor utilization, cache hit evidence, compactions, hints, disk-free aliases, and client connections. Missing families remain evidence gaps rather than healthy assumptions.

`get_scylladb_snapshot_diff` makes two bounded reads on one selected pod 1-60 minutes apart. It reuses the existing read-only `nodetool info`, `compactionstats -H`, `netstats`, and `tablestats` allowlist plus a bounded `system.clients` count. It reports deltas and rates for selected numeric fields including reads/writes, SSTable count, live space, compactions, hints, latency, and connections. It retains only selected numeric fields; it never persists credentials, secrets, raw application data, or raw command output.

No ScyllaDB metrics or snapshot tool changes configuration, resources, or data.

## ScyllaDB structured output

ScyllaDB tools accept `output_mode='human'` (the default, preserving existing Markdown) or `output_mode='json'`. JSON uses `schema_version: cloud-copilot.dba.scylladb.v1`, `generated_at`, `tool`, `status`, `data.report`, and bounded metadata. Failures use `status: error` and an `errors` array. The envelope excludes credentials, CQL, argv, raw command output, trace parameters, and application data. Pass JSON verbatim to dashboards or automation.
