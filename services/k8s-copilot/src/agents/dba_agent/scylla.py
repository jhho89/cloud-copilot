from __future__ import annotations

import json
import hashlib
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional

from .idle_metrics import MetricSample, read_monitoring_series, resolve_metrics_project_id


SCYLLADB_STRUCTURED_SCHEMA_VERSION = "cloud-copilot.dba.scylladb.v1"
_SCYLLA_DATABASE_TYPES = {"scylladb", "scylla"}
_SCYLLA_CONFIG_PATH = "/etc/cqlsh/copilot_dba.cqlshrc"
_SCYLLA_MAX_MINUTES = 10_080
_SCYLLA_MAX_LIMIT = 100
_SCYLLA_TRACE_ROW_LIMIT = 500
_SCYLLA_CLIENT_ROW_LIMIT = 1_000
_SCYLLA_PEER_ROW_LIMIT = 1_000
_SCYLLA_STATEMENT_TEXT_LIMIT = 320
_SCYLLA_HISTOGRAM_TABLES = 3
_SCYLLA_EVIDENCE_ROW_LIMIT = 200
_SCYLLA_PARTITION_ROW_LIMIT = 50
_SCYLLA_HASH_KEY_LIMIT = 16
_SCYLLA_WORKLOAD_POD_LIMIT = 3
_SCYLLA_GOSSIP_STALE_SECONDS = 900
_SCYLLA_METRICS_HOURS_MAX = 168
_SCYLLA_SNAPSHOT_INTERVAL_MAX_MINUTES = 60
_SCYLLA_PROMETHEUS_PORT = 9180
_SCYLLA_REMEDIATION_CATEGORIES = (
    "data_model",
    "query_pattern",
    "compaction",
    "tombstones",
    "repair",
    "topology",
    "shard_balance",
    "memory",
    "storage",
    "clients",
)
_SCYLLA_REMEDIATION_PARTITION_SECONDS = 5
_SCYLLA_REMEDIATION_PENDING_COMPACTIONS = 20
_SCYLLA_REMEDIATION_COMPACTION_RATIO = 1.3
_SCYLLA_REMEDIATION_DISK_USED_PERCENT = 80.0
_SCYLLA_REMEDIATION_REACTOR_PERCENT = 90.0
_SCYLLA_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?$")
_SCYLLA_SECRET_TEXT_RE = re.compile(
    r"(?i)\b(password|passwd|secret|token|credential|authorization|api[_-]?key)\s*[:=]\s*[^,;\s]+"
)
_SCYLLA_OPEN_AUTH = {"AllowAllAuthenticator", "org.apache.cassandra.auth.AllowAllAuthenticator"}
_SCYLLA_OPEN_AUTHORIZER = {
    "AllowAllAuthorizer",
    "org.apache.cassandra.auth.AllowAllAuthorizer",
}

SCYLLADB_METRIC_ALIASES: dict[str, tuple[str, ...]] = {
    "read_requests_total": (
        "scylla_storage_proxy_coordinator_reads_local_node",
        "scylla_storage_proxy_coordinator_read_requests",
    ),
    "write_requests_total": (
        "scylla_storage_proxy_coordinator_writes_local_node",
        "scylla_storage_proxy_coordinator_write_requests",
    ),
    "cql_query_requests_total": ("scylla_transport_query_requests",),
    "cql_execute_requests_total": ("scylla_transport_execute_requests",),
    "cql_batch_requests_total": ("scylla_transport_batch_requests",),
    "read_latency_summary": (
        "scylla_coordinator_read_latency_summary",
        "scylla_storage_proxy_coordinator_read_latency_summary",
    ),
    "write_latency_summary": (
        "scylla_coordinator_write_latency_summary",
        "scylla_storage_proxy_coordinator_write_latency_summary",
    ),
    "read_timeouts_total": ("scylla_storage_proxy_coordinator_read_timeouts",),
    "write_timeouts_total": ("scylla_storage_proxy_coordinator_write_timeouts",),
    "range_timeouts_total": ("scylla_storage_proxy_coordinator_range_timeouts",),
    "read_unavailable_total": ("scylla_storage_proxy_coordinator_read_unavailable",),
    "write_unavailable_total": ("scylla_storage_proxy_coordinator_write_unavailable",),
    "requests_shed_total": ("scylla_transport_requests_shed",),
    "database_reads_shed_total": ("scylla_database_reads_shed_due_to_overload",),
    "reactor_utilization": ("scylla_reactor_utilization",),
    "cache_hits_total": (
        "scylla_cache_row_hits",
        "scylla_cache_partition_hits",
    ),
    "cache_misses_total": (
        "scylla_cache_row_misses",
        "scylla_cache_partition_misses",
    ),
    "cache_hit_rate": ("scylla_column_family_cache_hit_rate",),
    "pending_compactions": (
        "scylla_compaction_manager_pending_compactions",
    ),
    "running_compactions": ("scylla_compaction_manager_compactions",),
    "hints_written_total": (
        "scylla_hints_manager_written",
    ),
    "hints_sent_total": (
        "scylla_hints_manager_sent_total",
        "scylla_hints_manager_sent",
    ),
    "disk_free_bytes": (
        "node_filesystem_free_bytes",
        "node_filesystem_avail_bytes",
    ),
    "connections": (
        "scylla_transport_current_connections",
        "scylla_transport_cql_connections",
        "scylla_total_connection",
    ),
}
SCYLLADB_METRIC_KINDS: dict[str, str] = {
    "read_requests_total": "counter",
    "write_requests_total": "counter",
    "cql_query_requests_total": "counter",
    "cql_execute_requests_total": "counter",
    "cql_batch_requests_total": "counter",
    "read_latency_summary": "gauge",
    "write_latency_summary": "gauge",
    "read_timeouts_total": "counter",
    "write_timeouts_total": "counter",
    "range_timeouts_total": "counter",
    "read_unavailable_total": "counter",
    "write_unavailable_total": "counter",
    "requests_shed_total": "counter",
    "database_reads_shed_total": "counter",
    "reactor_utilization": "gauge",
    "cache_hits_total": "counter",
    "cache_misses_total": "counter",
    "cache_hit_rate": "gauge",
    "pending_compactions": "gauge",
    "running_compactions": "gauge",
    "hints_written_total": "counter",
    "hints_sent_total": "counter",
    "disk_free_bytes": "gauge",
    "connections": "gauge",
}


class ScyllaNodetoolNotAllowlistedError(ValueError):
    """Raised when a nodetool subcommand or argument is not explicitly allowed."""


class ScyllaCQLTemplateError(ValueError):
    """Raised when a CQL template or parameter is outside the registry."""


class ScyllaCQLUnavailableError(RuntimeError):
    """Raised when the known cqlsh binary is unavailable in the selected pod."""


class ScyllaCQLOutputError(ValueError):
    """Raised when cqlsh does not return one JSON object per row."""


@dataclass(frozen=True)
class ScyllaCQLTemplate:
    template_id: str
    version: int
    description: str
    sql: str
    required_params: tuple[str, ...] = ()
    optional_params: tuple[str, ...] = ()


@dataclass
class ScyllaSlowQueryAggregate:
    statement_shape: str
    keyspace: str = ""
    table: str = ""
    run_count: int = 0
    total_duration_ms: float = 0.0
    max_duration_ms: float = 0.0
    p50_duration_ms: float = 0.0
    p99_duration_ms: float = 0.0
    coordinator_nodes: set[str] = field(default_factory=set)
    shards: set[str] = field(default_factory=set)
    consistency_levels: set[str] = field(default_factory=set)
    session_ids: set[str] = field(default_factory=set)
    range_scan_count: int = 0
    unprepared_count: int = 0
    durations_ms: list[float] = field(default_factory=list)


@dataclass(frozen=True)
class ScyllaDataModelAdvice:
    """One advisory ScyllaDB schema or query-pattern change."""

    title: str
    severity: str
    evidence: tuple[str, ...]
    change: str
    risk: str
    migration_cost: str = "No migration cost is known from this metadata-only report."
    recompaction_cost: str = "Recompaction impact depends on the operator-selected change."

    def render(self) -> list[str]:
        return [
            f"- {self.severity} | {self.title}",
            *(f"  - Evidence: {item}" for item in self.evidence),
            f"  - Suggested change: {self.change}",
            f"  - Risk/trade-off: {self.risk}",
            f"  - Migration/recompaction: {self.migration_cost}; {self.recompaction_cost}",
            "  - No change was applied.",
        ]


@dataclass(frozen=True)
class ScyllaRemediationCard:
    """One advisory ScyllaDB remediation card correlated from existing evidence."""

    id: str
    category: str
    title: str
    severity: str
    evidence: tuple[str, ...]
    change: str
    risk: str
    approver: str
    operator_command: str = ""

    def render(self) -> list[str]:
        lines = [
            f"- {self.severity} | {self.category} | {self.title}",
            *(f"  - Evidence: {item}" for item in self.evidence),
            f"  - Suggested change: {self.change}",
            f"  - Risk/trade-off: {self.risk}",
            f"  - Required approver: {self.approver}",
        ]
        if self.operator_command:
            lines.append(
                "  - Operator execution only (the agent must not run): "
                f"`{self.operator_command}`."
            )
        lines.append("  - No change was applied.")
        return lines

@dataclass
class ScyllaClientSummary:
    driver_name: str
    driver_version: str
    client_type: str
    connection_stage: str
    protocol_version: str
    ssl_enabled: str
    username_hash: str = ""
    shard_ids: set[str] = field(default_factory=set)
    missing_shard_ids: int = 0
    connection_count: int = 0


_SCYLLA_NODETOOL_SPECS: dict[str, dict[str, Any]] = {}


def _register_nodetool(
    *aliases: str,
    targets: int = 0,
    max_targets: Optional[int] = None,
    flags: frozenset[str] = frozenset(),
    flag_values: Mapping[str, str] = {},
) -> None:
    for alias in aliases:
        _SCYLLA_NODETOOL_SPECS[alias] = {
            "targets": targets,
            "max_targets": targets if max_targets is None else max_targets,
            "flags": flags,
            "flag_values": dict(flag_values),
        }


_register_nodetool("status", flags=frozenset({"-T", "--tokens"}))
_register_nodetool("info")
_register_nodetool("describecluster")
_register_nodetool("gossipinfo")
_register_nodetool("statusgossip")
_register_nodetool("statusbinary")
_register_nodetool("version")
_register_nodetool("tablestats", "cfstats", max_targets=1)
_register_nodetool("tablehistograms", "cfhistograms", max_targets=1)
_register_nodetool("proxyhistograms")
_register_nodetool("compactionstats", flags=frozenset({"-H"}))
_register_nodetool("compactionhistory")
_register_nodetool("netstats", flags=frozenset({"-H"}))
_register_nodetool("listsnapshots")
_register_nodetool("toppartitions", targets=2, flags=frozenset({"--duration"}), flag_values={"--duration": re.compile(r"\d+")})
_register_nodetool("viewbuildstatus", targets=1)
_register_nodetool("describering", targets=1)
_register_nodetool("getendpoints", targets=2)
_register_nodetool("getcompactionthroughput")
_register_nodetool("getstreamthroughput")


_SCYLLA_CQL_TEMPLATES: dict[str, ScyllaCQLTemplate] = {}
_SCYLLA_ALLOWED_CQL_TARGETS = {
    "system.local",
    "system.config",
    "system_schema.keyspaces",
    "system_schema.tables",
    "system_schema.columns",
    "system_schema.indexes",
    "system_schema.views",
    "system_traces.node_slow_log",
    "system_traces.sessions",
    "system_traces.events",
    "system.large_partitions",
    "system.large_rows",
    "system.large_cells",
    "system.compaction_history",
    "system.scylla_memory",
    "system.scylla_io_queue",
    "system.scylla_scheduler_groups",
    "system.scylla_reactor_utilization",
    "system.scylla_cache_stats",
    "system.clients",
    "system.metrics",
    "system.peers",
    "system.peers_v2",
}
_SCYLLA_DATA_MODEL_ROW_LIMIT = 100


def _register_cql_template(template: ScyllaCQLTemplate) -> ScyllaCQLTemplate:
    sql = " ".join(template.sql.split())
    if not sql.upper().startswith("SELECT JSON "):
        raise ValueError(f"CQL template {template.template_id} must use SELECT JSON.")
    if ";" in sql or re.search(r"\b(?:TRACING|INSERT|UPDATE|DELETE|ALTER|CREATE|DROP|TRUNCATE|GRANT|REVOKE|USE|SET|SHOW|DESCRIBE|OUTFILE|ALLOW\s+FILTERING)\b", sql, re.IGNORECASE):
        raise ValueError(f"CQL template {template.template_id} contains a blocked construct.")
    table_match = re.search(r"\bFROM\s+([A-Za-z_][A-Za-z0-9_.]*)", sql, re.IGNORECASE)
    if table_match is None or table_match.group(1).lower() not in _SCYLLA_ALLOWED_CQL_TARGETS:
        raise ValueError(f"CQL template {template.template_id} has an unallowlisted target.")
    if not re.search(r"\bLIMIT\s+(?:\d+|\{limit\})\s*$", sql, re.IGNORECASE):
        raise ValueError(f"CQL template {template.template_id} must have a LIMIT.")
    normalized = ScyllaCQLTemplate(
        template.template_id,
        template.version,
        template.description,
        sql,
        template.required_params,
        template.optional_params,
    )
    _SCYLLA_CQL_TEMPLATES[normalized.template_id] = normalized
    return normalized


_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_local.v1",
        1,
        "Read selected local cluster metadata.",
        "SELECT JSON key, cluster_name, datacenter, rack, release_version, host_id, listen_address FROM system.local LIMIT 1",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_keyspace.v1",
        1,
        "Read one keyspace's schema metadata.",
        "SELECT JSON keyspace_name, replication, durable_writes FROM system_schema.keyspaces WHERE keyspace_name = {keyspace} LIMIT 1",
        required_params=("keyspace",),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_local_topology.v1",
        1,
        "Read local identity, schema, and token topology metadata.",
        "SELECT JSON key, cluster_name, datacenter, rack, release_version, host_id, listen_address, schema_version, tokens FROM system.local LIMIT 1",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_table.v1",
        1,
        "Read one table's bounded schema metadata.",
        "SELECT JSON keyspace_name, table_name, options FROM system_schema.tables WHERE keyspace_name = {keyspace} AND table_name = {table} LIMIT 1",
        required_params=("keyspace", "table"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_peers.v1",
        1,
        "Read selected peer topology and schema metadata.",
        "SELECT JSON peer, data_center, rack, release_version, host_id, schema_version FROM system.peers LIMIT 1000",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_keyspace_tables.v1",
        1,
        "Read bounded table metadata for one keyspace.",
        "SELECT JSON keyspace_name, table_name, options FROM system_schema.tables WHERE keyspace_name = {keyspace} LIMIT {limit}",
        required_params=("keyspace", "limit"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_peers_v2.v1",
        1,
        "Read selected peer topology and schema metadata from the newer peer table.",
        "SELECT JSON peer, data_center, rack, release_version, host_id, schema_version FROM system.peers_v2 LIMIT 1000",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_table_columns.v1",
        1,
        "Read one table's bounded column metadata.",
        "SELECT JSON keyspace_name, table_name, column_name, type, kind, position FROM system_schema.columns WHERE keyspace_name = {keyspace} AND table_name = {table} LIMIT {limit}",
        required_params=("keyspace", "table", "limit"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_keyspaces.v1",
        1,
        "Read bounded replication strategy metadata.",
        "SELECT JSON keyspace_name, replication, durable_writes FROM system_schema.keyspaces LIMIT 100",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_keyspace_columns.v1",
        1,
        "Read bounded column metadata for one keyspace.",
        "SELECT JSON keyspace_name, table_name, column_name, type, kind, position FROM system_schema.columns WHERE keyspace_name = {keyspace} LIMIT {limit}",
        required_params=("keyspace", "limit"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_clients.v1",
        1,
        "Read bounded client connection metadata without client addresses or usernames.",
        "SELECT JSON client_type, connection_stage, driver_name, driver_version, protocol_version, shard_id, ssl_enabled, username FROM system.clients LIMIT 1000",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_table_indexes.v1",
        1,
        "Read one table's bounded secondary-index metadata.",
        "SELECT JSON keyspace_name, table_name, index_name, kind, options FROM system_schema.indexes WHERE keyspace_name = {keyspace} AND table_name = {table} LIMIT {limit}",
        required_params=("keyspace", "table", "limit"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_keyspace_indexes.v1",
        1,
        "Read bounded secondary-index metadata for one keyspace.",
        "SELECT JSON keyspace_name, table_name, index_name, kind, options FROM system_schema.indexes WHERE keyspace_name = {keyspace} LIMIT {limit}",
        required_params=("keyspace", "limit"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_table_views.v1",
        1,
        "Read one table's bounded materialized-view metadata.",
        "SELECT JSON keyspace_name, view_name, base_table_name, base_table_id, where_clause FROM system_schema.views WHERE keyspace_name = {keyspace} AND base_table_name = {table} LIMIT {limit}",
        required_params=("keyspace", "table", "limit"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_schema_keyspace_views.v1",
        1,
        "Read bounded materialized-view metadata for one keyspace.",
        "SELECT JSON keyspace_name, view_name, base_table_name, base_table_id, where_clause FROM system_schema.views WHERE keyspace_name = {keyspace} LIMIT {limit}",
        required_params=("keyspace", "limit"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_large_partitions.v1",
        1,
        "Read a bounded large-partition diagnostic sample when available.",
        "SELECT JSON * FROM system.large_partitions LIMIT {limit}",
        required_params=("limit",),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_large_rows.v1",
        1,
        "Read a bounded large-row diagnostic sample when available.",
        "SELECT JSON * FROM system.large_rows LIMIT {limit}",
        required_params=("limit",),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_large_cells.v1",
        1,
        "Read a bounded large-cell diagnostic sample when available.",
        "SELECT JSON * FROM system.large_cells LIMIT {limit}",
        required_params=("limit",),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_workload_metrics.v1",
        1,
        "Read selected coordinator error and overload counters from the metrics virtual table.",
        "SELECT JSON metric_name, metric_type, metric_value FROM system.metrics WHERE metric_name IN ('timeouts', 'unavailables', 'read_timeouts', 'write_timeouts', 'range_slice_timeouts', 'requests_blocked_memory_current', 'requests_blocked_memory', 'shard_isolated') LIMIT 10",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_security_and_trace_config.v1",
        1,
        "Read selected Scylla security and slow-query logging settings.",
        "SELECT JSON parameter_name, value, type, needs_restart FROM system.config WHERE parameter_name IN ('authenticator', 'authorizer', 'log_slow_query', 'slow_query_log_time_in_ms', 'query_trace_prob') LIMIT 10",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_trace_keyspace.v1",
        1,
        "Read the replication factor for system_traces.",
        "SELECT JSON keyspace_name, replication, durable_writes FROM system_schema.keyspaces WHERE keyspace_name = 'system_traces' LIMIT 1",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_trace_tables.v1",
        1,
        "Confirm system_traces tables and bounded TTL metadata.",
        "SELECT JSON keyspace_name, table_name, options FROM system_schema.tables WHERE keyspace_name = 'system_traces' LIMIT 10",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_node_slow_log.v1",
        1,
        "Read a bounded sample of node-local slow-query records.",
        "SELECT JSON * FROM system_traces.node_slow_log LIMIT {limit}",
        required_params=("limit",),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_trace_session.v1",
        1,
        "Read coordinator metadata for one traced session.",
        "SELECT JSON * FROM system_traces.sessions WHERE session_id = {session_id} LIMIT 1",
        required_params=("session_id",),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_compaction_history.v1",
        1,
        "Read a bounded sample of local compaction history.",
        "SELECT JSON keyspace_name, columnfamily_name, started_at, ended_at, bytes_in, bytes_out, rows_merged FROM system.compaction_history LIMIT 200",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_table_options.v1",
        1,
        "Read selected table options, compaction, and compression metadata.",
        "SELECT JSON keyspace_name, table_name, options, compaction, compression FROM system_schema.tables WHERE keyspace_name = {keyspace} AND table_name = {table} LIMIT 1",
        required_params=("keyspace", "table"),
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_memory.v1",
        1,
        "Read bounded Scylla memory virtual-table evidence.",
        "SELECT JSON * FROM system.scylla_memory LIMIT 64",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_io_queue.v1",
        1,
        "Read bounded Scylla I/O-queue virtual-table evidence.",
        "SELECT JSON * FROM system.scylla_io_queue LIMIT 64",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_scheduler_groups.v1",
        1,
        "Read bounded scheduler-group virtual-table evidence.",
        "SELECT JSON * FROM system.scylla_scheduler_groups LIMIT 64",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_reactor_utilization.v1",
        1,
        "Read bounded per-shard reactor-utilization evidence.",
        "SELECT JSON * FROM system.scylla_reactor_utilization LIMIT 64",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_cache_stats.v1",
        1,
        "Read bounded cache virtual-table evidence.",
        "SELECT JSON * FROM system.scylla_cache_stats LIMIT 64",
    )
)
_register_cql_template(
    ScyllaCQLTemplate(
        "scylladb_trace_events.v1",
        1,
        "Read bounded event metadata for one traced session.",
        "SELECT JSON * FROM system_traces.events WHERE session_id = {session_id} ORDER BY event_id DESC LIMIT 20",
        required_params=("session_id",),
    )
)


def _scylladb_output_mode(output_mode: object) -> str:
    if not isinstance(output_mode, str) or output_mode not in {"human", "json"}:
        raise ValueError("Invalid output_mode: use 'human' or 'json'.")
    return output_mode


def _scylladb_tool_output(
    tool: str,
    report: str,
    output_mode: object = "human",
    *,
    metadata: Optional[dict[str, Any]] = None,
) -> str:
    """Return the existing Markdown report, or a stable structured envelope."""
    mode = _scylladb_output_mode(output_mode)
    if mode == "human":
        return report
    payload: dict[str, Any] = {
        "schema_version": SCYLLADB_STRUCTURED_SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "tool": tool,
        "status": "ok",
        "data": {
            "format": "markdown",
            "report": report,
        },
    }
    if metadata is not None:
        payload["metadata"] = metadata
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _scylladb_tool_error(tool: str, message: str, output_mode: object = "human") -> str:
    """Return a ScyllaDB tool error without command output or credentials."""
    try:
        mode = _scylladb_output_mode(output_mode)
    except ValueError as exc:
        return str(exc)
    if mode == "human":
        return message
    return json.dumps(
        {
            "schema_version": SCYLLADB_STRUCTURED_SCHEMA_VERSION,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "tool": tool,
            "status": "error",
            "errors": [_scylladb_redacted_text(message)],
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _scylladb_redacted_text(value: object, limit: int = 240) -> str:
    text = str(value or "").replace("\n", " ").strip()
    return _SCYLLA_SECRET_TEXT_RE.sub(r"\1=<redacted>", text)[:limit]


def _scylladb_container_identity(container: Any) -> str:
    return f"{getattr(container, 'name', '') or ''} {getattr(container, 'image', '') or ''}".lower()


def _scylladb_pod_kind(pod: Any) -> str:
    """Classify a pod without treating a Manager Agent sidecar as a node."""
    metadata = getattr(pod, "metadata", None)
    labels = dict(getattr(metadata, "labels", None) or {})
    label_identity = " ".join([*labels.keys(), *labels.values()]).lower()
    has_database = False
    for container in getattr(getattr(pod, "spec", None), "containers", None) or []:
        identity = _scylladb_container_identity(container)
        if "scylla-manager-agent" in identity:
            continue
        if "scylla-manager" in identity:
            return "manager"
        if "scylla" in identity:
            has_database = True
    if has_database:
        return "database"
    if "scylla-manager-agent" in label_identity:
        return "manager-agent-sidecar"
    if "scylla-manager" in label_identity:
        return "manager"
    return "unknown"


def _scylladb_manager_agent_sidecars(pod: Any) -> list[str]:
    sidecars: list[str] = []
    for container in getattr(getattr(pod, "spec", None), "containers", None) or []:
        identity = _scylladb_container_identity(container)
        if "scylla-manager-agent" in identity:
            sidecars.append(str(getattr(container, "name", "") or "unknown"))
    return sidecars


def _scylladb_topology_hints(pod: Any) -> dict[str, Any]:
    metadata = getattr(pod, "metadata", None)
    labels = dict(getattr(metadata, "labels", None) or {})
    hints: dict[str, Any] = {}
    label_map = {
        "scylla/cluster": "cluster",
        "scylla/datacenter": "datacenter",
        "scylla/rack": "rack",
        "scylla/rack-ordinal": "rack_ordinal",
        "app.kubernetes.io/name": "app_name",
        "app.kubernetes.io/component": "component",
        "app.kubernetes.io/instance": "instance",
        "app.kubernetes.io/part-of": "part_of",
    }
    for label, key in label_map.items():
        if labels.get(label):
            hints[key] = str(labels[label])
    name = str(getattr(metadata, "name", None) or "")
    match = re.search(r"-(\d+)$", name)
    if match:
        hints["ordinal"] = int(match.group(1))
    for owner in getattr(metadata, "owner_references", None) or []:
        kind = getattr(owner, "kind", None)
        owner_name = getattr(owner, "name", None)
        if kind == "StatefulSet" and owner_name:
            hints["statefulset"] = str(owner_name)
        elif kind == "Deployment" and owner_name:
            hints["deployment"] = str(owner_name)
    return hints


def _scylladb_description_line(pod: Any, manager_agent: list[str]) -> str:
    metadata = getattr(pod, "metadata", None)
    status = getattr(pod, "status", None)
    hints = _scylladb_topology_hints(pod)
    description = f"{metadata.namespace}/{metadata.name} (Status: {getattr(status, 'phase', 'Unknown')}"
    ordered_keys = (
        "statefulset",
        "ordinal",
        "cluster",
        "datacenter",
        "rack",
        "rack_ordinal",
        "app_name",
        "component",
        "instance",
        "part_of",
    )
    for key in ordered_keys:
        if key in hints:
            description += f", {key}={hints[key]}"
    if manager_agent:
        description += f", manager-agent-sidecar={','.join(manager_agent)}"
    return description + ")"


def _scylladb_custom_objects(v1: Any) -> Any:
    from kubernetes import client

    return client.CustomObjectsApi(v1.api_client)


def _scylladb_resource_access(
    v1: Any,
    namespace: Optional[str],
    resource_name: Optional[str],
    namespaces: set[str],
) -> tuple[list[str], list[str]]:
    """Optionally list ScyllaCluster and multi-DC CRDs, reporting access gaps."""
    group = "scylla.scylladb.com"
    version = "v1"
    plurals = ("scyllaclusters", "scylladbclusters")
    target_namespaces = [namespace] if namespace else sorted(namespaces)[:16]
    if not target_namespaces and resource_name:
        return [], [f"ScyllaCluster {resource_name} could not be located without an accessible namespace."]
    lines: list[str] = []
    errors: list[str] = []
    try:
        custom = _scylladb_custom_objects(v1)
        for target_namespace in target_namespaces:
            for plural in plurals:
                try:
                    if resource_name:
                        resource = custom.get_namespaced_custom_object(
                            group=group,
                            version=version,
                            namespace=target_namespace,
                            plural=plural,
                            name=resource_name,
                        )
                        resources = [resource]
                    else:
                        response = custom.list_namespaced_custom_object(
                            group=group,
                            version=version,
                            namespace=target_namespace,
                            plural=plural,
                        )
                        resources = response.get("items", [])
                    for resource in resources:
                        metadata = resource.get("metadata", {})
                        dc_count = len((resource.get("spec", {}) or {}).get("datacenters", []) or [])
                        lines.append(
                            f"{plural}={target_namespace}/{metadata.get('name', 'unknown')}"
                            + (f"; datacenters={dc_count}" if dc_count else "")
                        )
                    if lines:
                        return lines, errors
                except Exception as exc:
                    message = str(exc)
                    if "404" in message or "not found" in message.lower():
                        continue
                    if "403" in message or "forbidden" in message.lower():
                        errors.append(
                            f"{plural} access denied (optional read-only CRD permission) in {target_namespace}: {exc}"
                        )
                    else:
                        errors.append(f"{plural} access unavailable in {target_namespace}: {exc}")
        if resource_name and not lines:
            errors.append(f"ScyllaCluster {resource_name} was not found in accessible namespaces.")
        return lines, errors
    except FileNotFoundError as exc:
        return [], [f"ScyllaCluster CRD access: CRD not found ({exc})."]
    except Exception as exc:
        return [], [f"ScyllaCluster CRD access unavailable: {exc}"]


def _scylladb_pod_candidates(
    v1: Any,
    namespace: Optional[str],
    pod: Optional[str],
    label_selector: Optional[str],
) -> list[Any]:
    from .tools import _pod_identity

    if pod:
        if not namespace:
            raise ValueError("A namespace is required when pod is specified.")
        candidates = [v1.read_namespaced_pod(name=pod, namespace=namespace)]
    else:
        if namespace:
            kwargs: dict[str, Any] = {"namespace": namespace}
            if label_selector:
                kwargs["label_selector"] = label_selector
            pod_list = v1.list_namespaced_pod(**kwargs)
        else:
            kwargs = {"label_selector": label_selector} if label_selector else {}
            pod_list = v1.list_pod_for_all_namespaces(**kwargs)
        candidates = list(pod_list.items)
    return [candidate for candidate in candidates if _scylladb_pod_kind(candidate) == "database"]


def _validate_nodetool(argv: list[str]) -> list[str]:
    """Validate one read-only nodetool invocation and return its exact argv."""
    if len(argv) < 2:
        raise ScyllaNodetoolNotAllowlistedError("nodetool requires an allowlisted subcommand.")
    if argv[0] == "nodetool":
        prefix = ["nodetool"]
        command_index = 1
    elif argv[:2] == ["scylla", "nodetool"]:
        prefix = ["scylla", "nodetool"]
        command_index = 2
    else:
        raise ScyllaNodetoolNotAllowlistedError("Only nodetool or scylla nodetool is accepted.")
    command = argv[command_index]
    spec = _SCYLLA_NODETOOL_SPECS.get(command)
    if spec is None:
        raise ScyllaNodetoolNotAllowlistedError(
            f"nodetool command {command!r} is not allowlisted. Only read-only diagnostic commands are accepted."
        )
    arguments = argv[command_index + 1 :]
    flags: set[str] = set()
    targets: list[str] = []
    flag_values = spec["flag_values"]
    for argument in arguments:
        if argument.startswith("-"):
            flag = argument.split("=", 1)[0]
            value = argument.split("=", 1)[1] if "=" in argument else None
            if flag not in spec["flags"] or ("=" in argument) != (flag in spec["flag_values"]):
                raise ScyllaNodetoolNotAllowlistedError(
                    f"nodetool flag {argument!r} is not allowlisted for {command}."
                )
            flags.add(flag)
        else:
            targets.append(argument)
    for flag, value_pattern in flag_values.items():
        values = [
            argument.split("=", 1)[1]
            for argument in arguments
            if argument.startswith(f"{flag}=")
        ]
        if any(not value_pattern.fullmatch(value) for value in values):
            raise ScyllaNodetoolNotAllowlistedError(f"Invalid value for nodetool {command} {flag}.")
    target_count = len(targets)
    if target_count < spec["targets"] or target_count > spec["max_targets"]:
        raise ScyllaNodetoolNotAllowlistedError(
            f"nodetool {command} accepts {spec['targets']}"
            + (f" to {spec['max_targets']}" if spec["max_targets"] != spec["targets"] else "")
            + " target arguments."
        )
    for target in targets:
        if not _SCYLLA_IDENTIFIER_RE.fullmatch(target):
            raise ScyllaNodetoolNotAllowlistedError(
                f"nodetool {command} target must be a validated keyspace or keyspace.table identifier."
            )
    return argv


def _validate_nodetool_arguments(argv: list[str]) -> list[str]:
    """Public validation hook retained so tests can reject argv before detection."""
    return _validate_nodetool(argv)


def _validate_scylladb_identifier(value: object, label: str = "identifier") -> str:
    """Validate one unquoted CQL identifier without accepting user SQL text."""
    text = str(value or "")
    if not _SCYLLA_IDENTIFIER_RE.fullmatch(text) or "." in text:
        raise ValueError(f"{label} must be a single, unquoted ScyllaDB identifier.")
    return text


def _detect_nodetool(
    namespace: str,
    pod_name: str,
    container: Optional[str] = None,
) -> list[str]:
    from .tools import _pod_exec

    candidates: list[list[str]] = [["nodetool"], ["scylla", "nodetool"]]
    errors: list[str] = []
    for prefix in candidates:
        try:
            output = _pod_exec(
                namespace,
                pod_name,
                [*prefix, "--help"],
                container,
                "scylladb_nodetool_detection",
                timeout_seconds=10,
            )
            if (output or "").strip():
                return prefix
            errors.append("empty --help output")
        except Exception as exc:
            errors.append(_scylladb_redacted_text(exc, 120))
    raise ScyllaCQLUnavailableError(
        "Neither nodetool nor the scylla binary's nodetool subcommand is available: " + " | ".join(errors)
    )


def _run_nodetool(
    namespace: str,
    pod_name: str,
    command: list[str],
    container: Optional[str] = None,
    timeout_seconds: int = 45,
) -> str:
    """Run one validated read-only nodetool command using fixed direct argv."""
    from .tools import _pod_exec

    argv = _validate_nodetool(command)
    prefix = _detect_nodetool(namespace, pod_name, container)
    full_argv = [*prefix, *argv[len(prefix) :]]
    return _pod_exec(
        namespace,
        pod_name,
        full_argv,
        container,
        "scylladb_nodetool_readonly",
        timeout_seconds=max(1, min(120, int(timeout_seconds))),
    )


def _validate_cqlshrc_path(path: object) -> str:
    if not isinstance(path, str) or not path.startswith("/"):
        raise ValueError("The cqlshrc path must be an absolute POSIX path.")
    if path != path.strip() or "\x00" in path or "\\" in path:
        raise ValueError("The cqlshrc path must be a clean absolute POSIX path.")
    if any(ord(char) < 32 or ord(char) == 127 for char in path):
        raise ValueError("The cqlshrc path must not contain control characters.")
    components = path[1:].split("/")
    if any(component in {"", ".", ".."} for component in components):
        raise ValueError("The cqlshrc path must not contain '.', '..' or empty components.")
    return path


def _scylladb_cqlshrc_path() -> str:
    return _validate_cqlshrc_path(os.getenv("DBA_SCYLLADB_CQLSHRC", _SCYLLA_CONFIG_PATH))


def _validate_cql_request_timeout(value: object) -> int:
    try:
        timeout = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("The CQL request timeout must be an integer number of seconds.") from exc
    if timeout < 1 or timeout > 120:
        raise ValueError("The CQL request timeout must be between 1 and 120 seconds.")
    return timeout


def _scylladb_cql_argv(sql: str, request_timeout: int = 30) -> list[str]:
    return [
        "cqlsh",
        "localhost",
        "9042",
        "--cqlshrc",
        _scylladb_cqlshrc_path(),
        "--no-color",
        f"--request-timeout={_validate_cql_request_timeout(request_timeout)}",
        "-e",
        sql,
    ]


def _parse_scylladb_json_rows(output: object) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for line in str(output or "").splitlines():
        text = line.strip()
        if not text or text.startswith("[") or text.startswith("---") or text.endswith("rows)"):
            continue
        if not text.startswith("{"):
            continue
        try:
            value = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ScyllaCQLOutputError("cqlsh returned malformed JSON for a SELECT JSON row.") from exc
        if not isinstance(value, dict):
            raise ScyllaCQLOutputError("cqlsh SELECT JSON rows must be JSON objects.")
        rows.append(value)
    return rows


def get_scylladb_cql_template(template_id: str) -> ScyllaCQLTemplate:
    template = _SCYLLA_CQL_TEMPLATES.get(template_id)
    if template is None:
        raise KeyError(f"Unknown ScyllaDB CQL template: {template_id}")
    return template


def render_scylladb_cql_template(
    template_id: str, params: Optional[Mapping[str, Any]] = None
) -> str:
    """Render one versioned system-table template; no user CQL path exists."""
    template = get_scylladb_cql_template(template_id)
    supplied = dict(params or {})
    unknown = set(supplied) - set(template.required_params) - set(template.optional_params)
    if unknown:
        raise ScyllaCQLTemplateError(f"Unknown ScyllaDB CQL template parameters: {', '.join(sorted(unknown))}")
    missing = set(template.required_params) - set(supplied)
    if missing:
        raise ScyllaCQLTemplateError(f"Missing ScyllaDB CQL template parameters: {', '.join(sorted(missing))}")
    sql = template.sql
    if "limit" in supplied:
        try:
            limit = int(supplied["limit"])
        except (TypeError, ValueError) as exc:
            raise ScyllaCQLTemplateError("limit must be an integer.") from exc
        limit = max(1, min(_SCYLLA_TRACE_ROW_LIMIT, limit))
        sql = sql.replace("{limit}", str(limit))
    if "session_id" in supplied:
        try:
            session_id = str(uuid.UUID(str(supplied["session_id"])))
        except ValueError as exc:
            raise ScyllaCQLTemplateError("session_id must be a UUID.") from exc
        sql = sql.replace("{session_id}", session_id)
    for name, label in (("keyspace", "keyspace"), ("table", "table")):
        if name in supplied:
            sql = sql.replace(f"{{{name}}}", _validate_scylladb_identifier(supplied[name], label))
    if "{" in sql or "}" in sql:
        raise ScyllaCQLTemplateError("A required ScyllaDB CQL template parameter was not rendered.")
    return sql


def _detect_cqlsh(
    namespace: str,
    pod_name: str,
    container: Optional[str] = None,
) -> None:
    from .tools import _pod_exec

    try:
        output = _pod_exec(
            namespace,
            pod_name,
            ["cqlsh", "--version"],
            container,
            "scylladb_cqlsh_detection",
            timeout_seconds=10,
        )
    except Exception as exc:
        raise ScyllaCQLUnavailableError(f"cqlsh is unavailable in {namespace}/{pod_name}: {exc}") from exc
    if not (output or "").strip():
        raise ScyllaCQLUnavailableError(f"cqlsh is unavailable in {namespace}/{pod_name}.")


def _run_cql_template(
    namespace: str,
    pod_name: str,
    template_id: str,
    params: Optional[Mapping[str, Any]] = None,
    *,
    container: Optional[str] = None,
    operation: str = "scylladb_cql_readonly",
    request_timeout: int = 30,
) -> tuple[list[dict[str, Any]], str]:
    """Run one registry query through cqlsh and mounted read-only cqlshrc."""
    from .tools import _pod_exec

    sql = render_scylladb_cql_template(template_id, params)
    _detect_cqlsh(namespace, pod_name, container)
    output = _pod_exec(
        namespace,
        pod_name,
        _scylladb_cql_argv(sql, request_timeout),
        container,
        operation,
        timeout_seconds=45,
    )
    return _parse_scylladb_json_rows(output), output


def _parse_nodetool_histogram(output: object) -> list[dict[str, float | str]]:
    """Extract bounded percentile rows from nodetool histogram output."""
    evidence: list[dict[str, float | str]] = []
    for raw_line in str(output or "").splitlines()[1:]:
        line = raw_line.strip()
        if not line or "Percentile" in line or set(line) <= {"-", " ", "+"}:
            continue
        fields = line.split()
        if len(fields) < 2:
            continue
        percentile = fields[0].replace("%", "")
        latency_ms: Optional[float] = None
        for field_text in fields[1:]:
            match = re.fullmatch(r"(\d+(?:\.\d+)?)(us|µs|ms|s)?", field_text)
            if not match:
                continue
            number = float(match.group(1))
            unit = match.group(2) or "ms"
            latency_ms = number / 1000 if unit in {"us", "µs"} else number * 1000 if unit == "s" else number
            break
        if latency_ms is not None:
            try:
                evidence.append({"percentile": percentile, "latency_ms": latency_ms})
            except ValueError:  # pragma: no cover - defensive for malformed text
                continue
        if len(evidence) >= 10:
            break
    return evidence


def _scylladb_setting_map(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        name = str(row.get("parameter_name", "") or "")
        if name:
            result[name] = row
    return result


def _scylladb_table_metadata(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {
        str(row.get("table_name", "") or ""): row
        for row in rows
        if str(row.get("table_name", "") or "")
    }


def _scylladb_option_value(options: Any, name: str) -> str:
    if isinstance(options, dict):
        value = options.get(name)
    else:
        match = re.search(rf"(?i)'?{re.escape(name)}'?\s*[:=]\s*'?([^,}}']+)'?", str(options or ""))
        value = match.group(1) if match else None
    return str(value) if value is not None else ""


def _scylladb_replication_factor(replication: Any) -> str:
    if isinstance(replication, dict):
        return str(replication.get("replication_factor", ""))
    match = re.search(r"replication_factor\s*[:=]\s*'?([^,}'\"]+)", str(replication or ""))
    return match.group(1) if match else ""


def _scylladb_number(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and number not in {float("inf"), float("-inf")} else None


def _scylladb_duration_ms(value: Any) -> Optional[float]:
    number = _scylladb_number(value)
    if number is None:
        return None
    # system_traces.duration is in microseconds on Cassandra-compatible schemas.
    return max(0.0, number / 1_000.0)


def _scylladb_timestamp(value: Any) -> Optional[datetime]:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00").replace(" ", "T", 1))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _scylladb_statement_shape(sql: object) -> str:
    """Normalize statement text without exposing literals or bound values."""
    text = str(sql or "").strip().rstrip(";")
    text = re.sub(r"\b(?:USE|TRACING)\b.*$", "", text, flags=re.IGNORECASE)
    text = re.sub(r"'(?:[^']|'')*'", "'?'", text)
    text = re.sub(r"\b\d+(?:\.\d+)?\b", "?", text)
    text = re.sub(r"\s+", " ", text)
    return text[:_SCYLLA_STATEMENT_TEXT_LIMIT]


def _scylladb_table_target(sql: object) -> tuple[str, str]:
    text = str(sql or "")
    match = re.search(
        r"(?i)\b(?:FROM|INTO|UPDATE|TABLE)\s+([A-Za-z_][A-Za-z0-9_]*)(?:\.([A-Za-z_][A-Za-z0-9_]*))?",
        text,
    )
    if not match:
        return "", ""
    keyspace = match.group(1) if match.group(2) else ""
    table = match.group(2) or match.group(1)
    return keyspace, table


def _scylladb_is_range_scan(sql: object) -> bool:
    text = str(sql or "").lower()
    return bool(re.search(r"\b(?:between|token\s*\(|token\s+|\bmin\b|\bmax\b)\b", text) or re.search(r"(?:>=|<=|>|<)", text))


def _scylladb_value(value: Any, *names: str) -> str:
    for name in names:
        if value.get(name) not in (None, ""):
            return str(value[name])
    return ""


def _scylladb_consistency(row: Mapping[str, Any]) -> str:
    parameters = row.get("parameters")
    if isinstance(parameters, dict):
        for name in ("consistency_level", "consistency"):
            if parameters.get(name):
                return str(parameters[name])
    return ""


def _scylladb_aggregates(rows: list[dict[str, Any]]) -> list[ScyllaSlowQueryAggregate]:
    aggregates: dict[str, ScyllaSlowQueryAggregate] = {}
    for row in rows:
        sql = row.get("command", row.get("query", ""))
        shape = _scylladb_statement_shape(sql)
        if not shape:
            continue
        keyspace, table = _scylladb_table_target(sql)
        key = f"{keyspace}.{table}|{shape}"
        aggregate = aggregates.get(key)
        if aggregate is None:
            aggregate = ScyllaSlowQueryAggregate(statement_shape=shape, keyspace=keyspace, table=table)
            aggregates[key] = aggregate
        aggregate.run_count += 1
        if str(sql or "") != shape:
            aggregate.unprepared_count += 1
        duration = _scylladb_duration_ms(row.get("duration", row.get("duration_us")))
        if duration is None:
            duration = _scylladb_number(row.get("duration_ms")) or 0.0
        aggregate.durations_ms.append(duration)
        aggregate.total_duration_ms += duration
        aggregate.max_duration_ms = max(aggregate.max_duration_ms, duration)
        if _scylladb_is_range_scan(sql):
            aggregate.range_scan_count += 1
        for value, target in (
            (row.get("coordinator"), aggregate.coordinator_nodes),
            (row.get("shard", row.get("shard_id")), aggregate.shards),
        ):
            if value not in (None, ""):
                target.add(str(value))
        consistency = _scylladb_consistency(row)
        if consistency:
            aggregate.consistency_levels.add(consistency)
        session_id = str(row.get("session_id", "") or "")
        if session_id:
            aggregate.session_ids.add(session_id)
    for aggregate in aggregates.values():
        aggregate.p50_duration_ms = _scylladb_percentile(aggregate.durations_ms, 0.50)
        aggregate.p99_duration_ms = _scylladb_percentile(aggregate.durations_ms, 0.99)
    return sorted(aggregates.values(), key=lambda item: (-item.total_duration_ms, item.statement_shape))


def _scylladb_percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(len(ordered) - 1, lower + 1)
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def _scylladb_trace_schema(
    namespace: str,
    pod_name: str,
    *,
    container: Optional[str],
) -> tuple[dict[str, str], dict[str, dict[str, Any]], str, list[str]]:
    settings: dict[str, str] = {}
    tables: dict[str, dict[str, Any]] = {}
    replication_factor = ""
    errors: list[str] = []
    try:
        settings_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_security_and_trace_config.v1",
            container=container,
            operation="scylladb_config_read",
        )
        settings = {
            name: str(row.get("value", ""))
            for name, row in _scylladb_setting_map(settings_rows).items()
        }
    except Exception as exc:
        errors.append(f"system.config settings unavailable: {_scylladb_redacted_text(exc, 160)}")
    try:
        table_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_trace_tables.v1",
            container=container,
            operation="scylladb_trace_metadata_read",
        )
        tables = _scylladb_table_metadata(table_rows)
    except Exception as exc:
        errors.append(f"system_traces table metadata unavailable: {_scylladb_redacted_text(exc, 160)}")
    try:
        keyspace_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_trace_keyspace.v1",
            container=container,
            operation="scylladb_trace_metadata_read",
        )
        if keyspace_rows:
            replication_factor = _scylladb_replication_factor(keyspace_rows[0].get("replication"))
    except Exception as exc:
        errors.append(f"system_traces keyspace metadata unavailable: {_scylladb_redacted_text(exc, 160)}")

    return settings, tables, replication_factor, errors


def _scylladb_session_metadata(
    namespace: str,
    pod_name: str,
    session_ids: list[str],
    *,
    container: Optional[str],
) -> tuple[dict[str, str], dict[str, str], list[str]]:
    coordinators: dict[str, str] = {}
    shards: dict[str, str] = {}
    errors: list[str] = []
    for session_id in session_ids[:5]:
        try:
            rows, _ = _run_cql_template(
                namespace,
                pod_name,
                "scylladb_trace_session.v1",
                {"session_id": session_id},
                container=container,
                operation="scylladb_trace_metadata_read",
            )
            if rows:
                coordinators[session_id] = _scylladb_value(rows[0], "coordinator", "source")
                shards[session_id] = _scylladb_value(rows[0], "shard", "shard_id")
        except Exception as exc:
            errors.append(f"session metadata unavailable: {_scylladb_redacted_text(exc, 120)}")
        try:
            _run_cql_template(
                namespace,
                pod_name,
                "scylladb_trace_events.v1",
                {"session_id": session_id},
                container=container,
                operation="scylladb_trace_metadata_read",
            )
        except Exception as exc:
            errors.append(f"event metadata unavailable: {_scylladb_redacted_text(exc, 120)}")
    return coordinators, shards, errors


def _scylladb_local_metadata(
    namespace: str,
    pod_name: str,
    *,
    container: Optional[str],
) -> dict[str, str]:
    try:
        rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_local.v1",
            container=container,
            operation="scylladb_local_metadata_read",
        )
        if not rows:
            return {}
        return {
            name: _scylladb_value(rows[0], name)
            for name in ("cluster_name", "datacenter", "rack", "release_version", "host_id")
        }
    except Exception as exc:
        return {"error": _scylladb_redacted_text(exc, 160)}


def _scylladb_hash_partition_key(value: object) -> str:
    """Return a bounded salt-free fingerprint; raw partition keys are never emitted."""
    text = str(value or "").strip()
    if not text:
        return ""
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:_SCYLLA_HASH_KEY_LIMIT]
    return f"hash:{digest}"


def _scylladb_evidence_rows(output: object, limit: int = _SCYLLA_EVIDENCE_ROW_LIMIT) -> list[dict[str, Any]]:
    """Parse selected line-oriented diagnostic output without returning raw command text."""
    rows: list[dict[str, Any]] = []
    for raw_line in str(output or "").splitlines():
        line = raw_line.strip()
        if not line or set(line) <= {"-", "=", " ", "|", "+"}:
            continue
        fields = [field.strip() for field in re.split(r"\s+|\t|\s*\|\s*", line) if field.strip()]
        if len(fields) < 3:
            continue
        rows.append(dict(zip([f"field_{index}" for index in range(len(fields))], fields, strict=False)))
        if len(rows) >= limit:
            break
    return rows


def _scylladb_parse_compactionstats(output: object) -> tuple[list[dict[str, Any]], int]:
    rows = _scylladb_evidence_rows(output)
    active: list[dict[str, Any]] = []
    for row in rows[:30]:
        values = list(row.values())
        if len(values) < 6:
            continue
        if values[0].lower() == "id" or values[1].lower() == "comp":
            continue
        target_index = 2 if len(values) > 3 else 1
        numeric_fields = [
            _scylladb_number(value)
            for value in values[target_index:]
            if _scylladb_number(value) is not None
        ]
        completed = numeric_fields[0] if len(numeric_fields) >= 1 else None
        total = numeric_fields[1] if len(numeric_fields) >= 2 else None
        active.append(
            {
                "id": values[0][:24],
                "type": values[1][:48],
                "target": f"{values[2]}.{values[3]}" if len(values) > 4 else values[2],
                "completed": completed,
                "total": total,
            }
        )
    pending = 0
    match = re.search(r"(?i)pending[^\n]{0,40}?(\d+)", str(output or ""))
    if match:
        pending = int(match.group(1))
    return active[:20], pending


def _scylladb_parse_tablestats(output: object, keyspace: str, table: str) -> dict[str, str]:
    result: dict[str, str] = {}
    wanted = {
        "sstable_count": r"(?i)^(?:SSTable|sstables?)\s+count\s*[:=]\s*(\S+)",
        "space_used_live": r"(?i)^Space used \(live\)[^:]*:\s*(\S+)",
        "space_used_snapshot": r"(?i)^Space used by snapshots[^:]*:\s*(\S+)",
        "tombstones": r"(?i)^.*(?:tombstone|dropped)\w*[^:]*:\s*(\S+)",
    }
    for name, pattern in wanted.items():
        for line in str(output or "").splitlines():
            match = re.match(pattern, line.strip())
            if match:
                result[name] = match.group(1)[:64]
                break
    if not any(name in result for name in ("sstable_count", "space_used_live", "tombstones")):
        rows = _scylladb_evidence_rows(output, 20)
        for row in rows:
            if keyspace and table and f"{keyspace}.{table}" in " ".join(row.values()).lower():
                result["tablestats_row"] = _scylladb_redacted_text(json.dumps(row, sort_keys=True), 320)
                break
    return result


def _scylladb_parse_tablehistograms(output: object) -> list[dict[str, str]]:
    lines = [line.split() for line in str(output or "").splitlines() if line.strip()]
    if len(lines) < 2 or not lines[0]:
        return []
    header = lines[0]
    result: list[dict[str, str]] = []
    sstables_per_read = "SSTables" in header and "per" in header and "read" in header
    for fields in lines[1:6]:
        if sstables_per_read:
            result.append({"SSTables per read": fields[-1][:64]})
        else:
            result.append(
                {
                    header[index][:48]: value[:64]
                    for index, value in enumerate(fields)
                    if index < len(header)
                }
            )
    return result


def _scylladb_parse_snapshots(output: object) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for raw_line in str(output or "").splitlines():
        line = raw_line.strip()
        if not line or line.lower().startswith(("snapshot name", "there are", "total true")):
            continue
        fields = [field.strip() for field in re.split(r"\s+|\t", line) if field.strip()]
        if len(fields) < 3:
            continue
        timestamp = ""
        for field in fields:
            parsed = _scylladb_timestamp(field)
            if parsed:
                timestamp = parsed.isoformat()
                break
        rows.append({"snapshot": fields[0][:80], "size": fields[-1][:32], "created_at": timestamp})
        if len(rows) >= 20:
            break
    return rows


def _scylladb_manager_pod_candidates(v1: Any, namespace: Optional[str]) -> list[Any]:
    if namespace:
        response = v1.list_namespaced_pod(namespace=namespace)
    else:
        response = v1.list_pod_for_all_namespaces()
    return [pod for pod in getattr(response, "items", []) if _scylladb_pod_kind(pod) == "manager"]


def _run_sctool(
    namespace: str,
    pod_name: str,
    command: list[str],
    container: Optional[str] = None,
    timeout_seconds: int = 30,
) -> str:
    """Run one fixed, read-only sctool view through direct argv."""
    from .tools import _pod_exec

    if command[:1] != ["sctool"] or command[1] not in {"status", "tasks", "progress"} or len(command) != 2:
        raise ScyllaNodetoolNotAllowlistedError("Only read-only sctool status, tasks, and progress views are accepted.")
    return _pod_exec(
        namespace,
        pod_name,
        command,
        container,
        "scylladb_sctool_readonly",
        timeout_seconds=max(1, min(120, int(timeout_seconds))),
    )


def _scylladb_repair_evidence(namespace: str, container: Optional[str]) -> tuple[list[str], list[str]]:
    lines: list[str] = []
    errors: list[str] = []
    try:
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        managers = _scylladb_manager_pod_candidates(v1, namespace)
    except Exception as exc:
        return [], [f"Scylla Manager discovery unavailable: {_scylladb_redacted_text(exc, 160)}"]
    if not managers:
        return [], []
    manager = managers[0]
    manager_namespace = str(getattr(getattr(manager, "metadata", None), "namespace", "") or "")
    manager_pod = str(getattr(getattr(manager, "metadata", None), "name", "") or "")
    label = f"{manager_namespace}/{manager_pod}"
    try:
        lines.append(f"- Manager: {label}.")
        for subcommand in ("status", "tasks", "progress"):
            try:
                output = _run_sctool(
                    manager_namespace,
                    manager_pod,
                    ["sctool", subcommand],
                    container=container,
                )
                rows = _scylladb_evidence_rows(output, 10)
                lines.append(f"- sctool {subcommand}: {_scylladb_redacted_text(json.dumps(rows), 800)}")
            except Exception as exc:
                errors.append(f"{label}: sctool {subcommand} unavailable: {_scylladb_redacted_text(exc, 160)}")
    except Exception as exc:
        errors.append(f"{label}: Scylla Manager views unavailable: {_scylladb_redacted_text(exc, 160)}")
    return lines, errors


def _scylladb_collect_command_evidence(
    namespace: str,
    pod_name: str,
    command: list[str],
    *,
    container: Optional[str],
    label: str,
    errors: list[str],
) -> str:
    try:
        return _run_nodetool(namespace, pod_name, command, container, timeout_seconds=60)
    except Exception as exc:
        errors.append(f"{label}: nodetool {' '.join(command[1:])} unavailable: {_scylladb_redacted_text(exc, 160)}")
        return ""


def get_scylladb_compaction_report(
    namespace: Optional[str] = None,
    pod: Optional[str] = None,
    keyspace: Optional[str] = None,
    table: Optional[str] = None,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
    label_selector: Optional[str] = None,
) -> str:
    """Analyze compaction, tombstone, repair, and snapshot health read-only."""
    tool = "get_scylladb_compaction_report"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        if table and not keyspace:
            raise ValueError("A keyspace is required when table is specified.")
        if keyspace and not _SCYLLA_IDENTIFIER_RE.fullmatch(keyspace):
            raise ValueError("keyspace must be a valid identifier.")
        if table and not _SCYLLA_IDENTIFIER_RE.fullmatch(table):
            raise ValueError("table must be a valid identifier.")
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, label_selector)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB compaction analysis: {exc}", mode)
    if not pods:
        return _scylladb_tool_error(
            tool,
            "No ScyllaDB database node pods found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )

    sections: list[str] = []
    errors: list[str] = []
    for pod_item in pods[:8]:
        target_namespace = str(getattr(getattr(pod_item, "metadata", None), "namespace", "") or "")
        target_pod = str(getattr(getattr(pod_item, "metadata", None), "name", "") or "")
        label = f"{target_namespace}/{target_pod}"
        try:
            compstats_output = _scylladb_collect_command_evidence(
                target_namespace,
                target_pod,
                ["nodetool", "compactionstats", "-H"],
                container=container,
                label=label,
                errors=errors,
            )
            active_compactions, pending = _scylladb_parse_compactionstats(compstats_output)
            throughput_output = _scylladb_collect_command_evidence(
                target_namespace,
                target_pod,
                ["nodetool", "getcompactionthroughput"],
                container=container,
                label=label,
                errors=errors,
            )
            history_output = _scylladb_collect_command_evidence(
                target_namespace,
                target_pod,
                ["nodetool", "compactionhistory"],
                container=container,
                label=label,
                errors=errors,
            )
            tablestats_output = ""
            if keyspace and table:
                tablestats_output = _scylladb_collect_command_evidence(
                    target_namespace,
                    target_pod,
                    ["nodetool", "tablestats", f"{keyspace}.{table}"],
                    container=container,
                    label=label,
                    errors=errors,
                )
                histogram_output = _scylladb_collect_command_evidence(
                    target_namespace,
                    target_pod,
                    ["nodetool", "tablehistograms", f"{keyspace}.{table}"],
                    container=container,
                    label=label,
                    errors=errors,
                )
            else:
                histogram_output = ""
            snapshot_rows = []
            snapshot_output = _scylladb_collect_command_evidence(
                target_namespace,
                target_pod,
                ["nodetool", "listsnapshots"],
                container=container,
                label=label,
                errors=errors,
            )
            if snapshot_output:
                snapshot_rows = _scylladb_parse_snapshots(snapshot_output)

            history_rows: list[dict[str, Any]] = []
            table_metadata: dict[str, Any] = {}
            table_options_error = ""
            try:
                history_rows, _ = _run_cql_template(
                    target_namespace,
                    target_pod,
                    "scylladb_compaction_history.v1",
                    container=container,
                    operation="scylladb_compaction_history_read",
                )
            except Exception as exc:
                errors.append(f"{label}: system.compaction_history unavailable: {_scylladb_redacted_text(exc, 160)}")
            if keyspace and table:
                try:
                    rows, _ = _run_cql_template(
                        target_namespace,
                        target_pod,
                        "scylladb_table_options.v1",
                        {"keyspace": keyspace, "table": table},
                        container=container,
                        operation="scylladb_table_metadata_read",
                    )
                    table_metadata = rows[0] if rows else {}
                    if not table_metadata:
                        table_options_error = f"{keyspace}.{table} was not visible in system_schema.tables."
                except Exception as exc:
                    table_options_error = f"table options unavailable: {_scylladb_redacted_text(exc, 160)}"
            errors.extend(f"{label}: {table_options_error}" for _ in [0] if table_options_error)

            gc_grace = _scylladb_option_value(table_metadata.get("options"), "gc_grace_seconds")
            strategy = _scylladb_option_value(table_metadata.get("compaction"), "class") or _scylladb_option_value(
                table_metadata.get("compaction"), "compaction_strategy_class"
            )
            compression = _scylladb_option_value(table_metadata.get("compression"), "sstable_compression") or _scylladb_option_value(
                table_metadata.get("compression"), "class"
            )
            tablestats = _scylladb_parse_tablestats(tablestats_output, keyspace or "", table or "")
            history = [
                {
                    "table": f"{row.get('keyspace_name', '')}.{row.get('columnfamily_name', '')}"[:120],
                    "bytes_in": _scylladb_number(row.get("bytes_in")),
                    "bytes_out": _scylladb_number(row.get("bytes_out")),
                    "ratio": (
                        _scylladb_number(row.get("bytes_in")) / _scylladb_number(row.get("bytes_out"))
                        if _scylladb_number(row.get("bytes_out"))
                        else None
                    ),
                    "started_at": _scylladb_timestamp(row.get("started_at")).isoformat()
                    if _scylladb_timestamp(row.get("started_at"))
                    else "",
                }
                for row in history_rows[:20]
            ]
            repair_lines, repair_errors = _scylladb_repair_evidence(target_namespace, container)
            errors.extend(f"{label}: {error}" for error in repair_errors)
            forgotten = [row for row in snapshot_rows if not row["created_at"] and row["size"] not in {"0", "0B"}]
            section = [f"### {label}"]
            section.append(
                f"- Compactions: pending={pending or 'unknown'}; active={len(active_compactions)}; "
                f"throughput={_scylladb_redacted_text(throughput_output, 64) or 'unavailable'}."
            )
            if active_compactions:
                section.append("- Active compactions:")
                for row in active_compactions[:5]:
                    section.append(
                        f"  - id={row['id']}; type={row['type']}; target={row['target']}; "
                        f"completed={row['completed'] or 'unknown'}/{row['total'] or 'unknown'}."
                    )
            if history:
                total_in = sum(value["bytes_in"] or 0 for value in history)
                total_out = sum(value["bytes_out"] or 0 for value in history)
                section.append(
                    f"- Recent compaction history: rows={len(history)}; bytes_in={total_in:.0f}; "
                    f"bytes_out={total_out:.0f}; ratio={total_in / total_out:.2f}x."
                    if total_out
                    else f"- Recent compaction history: rows={len(history)}; bytes_in={total_in:.0f}."
                )
                section.append("- Bounded history:")
                for row in history[:5]:
                    section.append(
                        f"  - table={row['table']}; bytes_in={row['bytes_in'] or 'unknown'}; "
                        f"bytes_out={row['bytes_out'] or 'unknown'}; ratio={row['ratio'] or 'unknown'}; started_at={row['started_at'] or 'unknown'}."
                    )
            else:
                section.append("- Recent compaction history: unavailable.")
            if keyspace and table:
                section.append(
                    f"- Table {keyspace}.{table}: SSTables={tablestats.get('sstable_count', 'unknown')}; "
                    f"space_used_live={tablestats.get('space_used_live', 'unknown')}; "
                    f"snapshot_space={tablestats.get('space_used_snapshot', 'unknown')}; "
                    f"tombstone_evidence={tablestats.get('tombstones', 'unknown')}."
                )
                section.append(
                    f"- gc_grace_seconds={gc_grace or 'unknown'}; compaction_strategy={strategy or 'unknown'}; "
                    f"compression={compression or 'unknown'}."
                )
                histogram_rows = _scylladb_parse_tablehistograms(histogram_output)
                if histogram_rows:
                    section.append("- Table histogram evidence (includes SSTables-per-read when exposed):")
                    section.extend(
                        f"  - {_scylladb_redacted_text(json.dumps(row, sort_keys=True), 360)}"
                        for row in histogram_rows[:5]
                    )
                else:
                    section.append("- Table histogram evidence: unavailable; SSTables-per-read cannot be inferred.")
            section.extend(repair_lines or ["- Scylla Manager repair views: not discovered in selected scope."])
            if snapshot_rows:
                section.append(f"- Snapshots: {len(snapshot_rows)} visible; forgotten/undated={len(forgotten)}.")
                section.extend(
                    f"  - snapshot={row['snapshot']}; size={row['size']}; created_at={row['created_at'] or 'unavailable'}."
                    for row in snapshot_rows[:5]
                )
            else:
                section.append("- Snapshots: no parseable rows or nodetool listsnapshots unavailable.")
            advice: list[str] = []
            if pending and pending > 20:
                advice.append("Pending compactions are elevated; verify disk headroom and throughput before any operator action.")
            if history:
                ratios = [row["ratio"] for row in history if row["ratio"] is not None and row["ratio"] > 0]
                if ratios and max(ratios) > 1.3:
                    advice.append("Some compactions show high input/output amplification; review strategy and write pattern with evidence.")
            tombstone_count = _scylladb_number(tablestats.get("tombstones", "0").rstrip("Bb"))
            gc_grace_count = _scylladb_number(gc_grace)
            if (tombstone_count is not None and tombstone_count > 10_000) or (gc_grace_count is not None and gc_grace_count > 86_400):
                advice.append("Tombstone or GC-grace evidence warrants review of TTL, delete patterns, and repair cadence.")
            if forgotten:
                advice.append("Undated non-empty snapshots may be forgotten; let the operator verify retention before deletion.")
            if not advice:
                advice.append("No specific compaction or repair threshold was exceeded in the available evidence.")
            section.append("- Advisory next steps:")
            section.extend(f"  - {item}" for item in advice)
            section.append("- All findings are advisory. No compaction, repair, snapshot, configuration, data, or Kubernetes state was changed.")
            sections.append("\n".join(section))
        except Exception as exc:
            errors.append(f"{label}: {_scylladb_redacted_text(exc, 320)}")

    if not sections and errors:
        return _scylladb_tool_error(tool, "; ".join(errors), mode)
    report = ["ScyllaDB compaction and repair health (advisory only):", "", *"\n\n".join(sections).splitlines()]
    if errors:
        report.extend(["Skipped pods/evidence errors:", *(f"- {error}" for error in errors), ""])
    report.append("No changes were made; this analysis is advisory only.")
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={"namespace": namespace, "pod": pod, "keyspace": keyspace, "table": table},
    )


def _scylladb_container_tuning(pod: Any) -> tuple[list[str], dict[str, Any]]:
    lines: list[str] = []
    evidence: dict[str, Any] = {"qos": "unknown", "cpu_request": "", "cpu_limit": "", "memory_limit": ""}
    containers = list(getattr(getattr(pod, "spec", None), "containers", None) or [])
    requests: dict[str, str] = {}
    limits: dict[str, str] = {}
    invocation: list[str] = []
    for container in containers:
        resources = getattr(container, "resources", None)
        for target, source in ((requests, "requests"), (limits, "limits")):
            values = dict(getattr(resources, source, None) or {})
            for name in ("cpu", "memory"):
                if name in values and name not in target:
                    target[name] = str(values[name])
        invocation.extend(str(value) for value in (getattr(container, "command", None) or []))
        invocation.extend(str(value) for value in (getattr(container, "args", None) or []))
    evidence["cpu_request"] = requests.get("cpu", "")
    evidence["cpu_limit"] = limits.get("cpu", "")
    evidence["memory_limit"] = limits.get("memory", "")
    guaranteed = bool(
        requests.get("cpu") and limits.get("cpu") and requests.get("cpu") == limits.get("cpu")
        and requests.get("memory") and limits.get("memory") and requests.get("memory") == limits.get("memory")
    )
    evidence["qos"] = "Guaranteed candidates" if guaranteed else "not Guaranteed by container resources"
    evidence["cpu_pinning"] = any(value.startswith("--cpuset") or value == "cpuset" for value in invocation)
    evidence["smp"] = next((value for value in invocation if value.startswith("--smp") or value == "smp"), "")
    evidence["developer_mode"] = any(value.lower() in {"--developer-mode", "--developer-mode=1"} for value in invocation)
    lines.append(
        f"- Kubernetes tuning: QOS={evidence['qos']}; CPU request={evidence['cpu_request'] or 'unavailable'}; "
        f"CPU limit={evidence['cpu_limit'] or 'unavailable'}; memory limit={evidence['memory_limit'] or 'unavailable'}; "
        f"CPU pinning={'present' if evidence['cpu_pinning'] else 'not present'}; "
        f"--smp={evidence['smp'] or 'unavailable'}; developer_mode={'present' if evidence['developer_mode'] else 'not present'}."
    )
    return lines, evidence


def _scylladb_disk_evidence(
    pod_item: Any,
    v1: Any,
    namespace: str,
    pod_name: str,
    *,
    container: Optional[str],
) -> tuple[list[str], list[str]]:
    lines: list[str] = []
    errors: list[str] = []
    mounts: list[tuple[str, str]] = []
    for container in getattr(getattr(pod_item, "spec", None), "containers", None) or []:
        for mount in getattr(container, "volume_mounts", None) or []:
            for volume in getattr(getattr(pod_item, "spec", None), "volumes", None) or []:
                if getattr(volume, "name", None) == getattr(mount, "name", None):
                    claim = str(getattr(getattr(volume, "persistent_volume_claim", None), "claim_name", "") or "")
                    if claim:
                        mounts.append((str(getattr(mount, "mount_path", "") or ""), claim))
    for path, claim in mounts[:4]:
        try:
            resource = v1.read_namespaced_persistent_volume_claim(name=claim, namespace=namespace)
            capacity = str((getattr(resource, "status", None).capacity or {}).get("storage", "")) if getattr(resource, "status", None) else ""
            storage_class = str(getattr(getattr(resource, "spec", None), "storage_class_name", "") or "")
            local = bool(storage_class and ("local" in storage_class.lower() or "pd-ssd" not in storage_class.lower()))
            lines.append(f"- PVC {claim} at {path}: capacity={capacity or 'unknown'}; storage_class={storage_class or 'unavailable'}; local_hint={local}.")
        except Exception as exc:
            errors.append(f"PVC {claim} unavailable: {_scylladb_redacted_text(exc, 160)}")
    try:
        from .tools import _pod_exec

        output = _pod_exec(
            namespace,
            pod_name,
            ["df", "-P"],
            container,
            "scylladb_disk_usage_readonly",
            timeout_seconds=20,
        )
        for line in str(output or "").splitlines()[:12]:
            fields = line.split()
            if len(fields) >= 6 and (fields[0].startswith("/") or fields[5].startswith("/")):
                used_percent = fields[4].rstrip("%")
                lines.append(f"- Disk {fields[5]}: used={fields[2]}; available={fields[3]}; used_percent={used_percent}%.")
    except Exception as exc:
        errors.append(f"disk usage unavailable: {_scylladb_redacted_text(exc, 160)}")
    return lines, errors


def _scylladb_partition_rows(
    namespace: str,
    pod_name: str,
    keyspace: str,
    table: str,
    *,
    container: Optional[str],
) -> tuple[list[dict[str, Any]], list[str]]:
    errors: list[str] = []
    rows: list[dict[str, Any]] = []
    try:
        rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_large_partitions.v1",
                    {"limit": _SCYLLA_PARTITION_ROW_LIMIT},
            container=container,
            operation="scylladb_large_partitions_read",
        )
    except Exception as exc:
        errors.append(f"system.large_partitions unavailable: {_scylladb_redacted_text(exc, 160)}")
        return rows, errors
    if keyspace or table:
        rows = [
            row
            for row in rows
            if (not keyspace or str(row.get("keyspace_name", "")).lower() == keyspace.lower())
            and (not table or str(row.get("table_name", "")).lower() == table.lower())
        ]
    for row in rows:
        raw_key = row.pop("partition_key", row.pop("key", ""))
        row["partition_key_hash"] = _scylladb_hash_partition_key(raw_key)
    return rows, errors


def get_scylladb_resource_report(
    namespace: Optional[str] = None,
    pod: Optional[str] = None,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
    label_selector: Optional[str] = None,
) -> str:
    """Analyze Scylla memory, shards, disks, and hot-partition prerequisites read-only."""
    tool = "get_scylladb_resource_report"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, label_selector)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB resource analysis: {exc}", mode)
    if not pods:
        return _scylladb_tool_error(
            tool,
            "No ScyllaDB database node pods found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )

    sections: list[str] = []
    errors: list[str] = []
    for pod_item in pods[:8]:
        target_namespace = str(getattr(getattr(pod_item, "metadata", None), "namespace", "") or "")
        target_pod = str(getattr(getattr(pod_item, "metadata", None), "name", "") or "")
        label = f"{target_namespace}/{target_pod}"
        try:
            tuning_lines, tuning_evidence = _scylladb_container_tuning(pod_item)
            disk_lines, disk_errors = _scylladb_disk_evidence(
                pod_item,
                v1,
                target_namespace,
                target_pod,
                container=container,
            )
            errors.extend(f"{label}: {error}" for error in disk_errors)
            info_output = _scylladb_collect_command_evidence(
                target_namespace,
                target_pod,
                ["nodetool", "info"],
                container=container,
                label=label,
                errors=errors,
            )
            info_evidence = _scylladb_evidence_rows(info_output, 12)
            templates = {
                "memory": "scylladb_memory.v1",
                "io_queue": "scylladb_io_queue.v1",
                "scheduler": "scylladb_scheduler_groups.v1",
                "reactor": "scylladb_reactor_utilization.v1",
                "cache": "scylladb_cache_stats.v1",
            }
            evidence: dict[str, list[dict[str, Any]]] = {}
            for name, template_id in templates.items():
                try:
                    evidence[name], _ = _run_cql_template(
                        target_namespace,
                        target_pod,
                        template_id,
                        container=container,
                        operation=f"scylladb_{name}_read",
                    )
                except Exception as exc:
                    evidence[name] = []
                    errors.append(f"{label}: {name} virtual evidence unavailable: {_scylladb_redacted_text(exc, 160)}")
            partition_rows, partition_errors = _scylladb_partition_rows(
                target_namespace,
                target_pod,
                "",
                "",
                container=container,
            )
            errors.extend(f"{label}: {error}" for error in partition_errors)
            section = [f"### {label}"]
            section.extend(tuning_lines)
            section.append("- nodetool info:")
            section.extend(f"  - {_scylladb_redacted_text(json.dumps(row, sort_keys=True), 240)}" for row in info_evidence[:6] if row)
            for name, rows in evidence.items():
                section.append(f"- {name} evidence: {len(rows)} rows.")
                for row in rows[:3]:
                    section.append(f"  - {_scylladb_redacted_text(json.dumps(row, sort_keys=True), 360)}")
            for row in evidence["reactor"][:5]:
                shard = row.get("shard", row.get("shard_id", "unknown"))
                utilization = next(
                    (row[name] for name in ("utilization", "cpu_utilization", "utilization_percent", "busy_percent", "value") if row.get(name) not in (None, "")),
                    "unknown",
                )
                section.append(f"  - Reactor shard={shard}; utilization={utilization}.")
            for row in evidence["scheduler"][:5]:
                section.append(
                    f"  - Scheduler group={row.get('group', row.get('name', 'unknown'))}; runtime={row.get('runtime', 'unknown')}; "
                    f"quota_violations={row.get('task_quota_violations', row.get('quota_violations', 'unknown'))}."
                )
            memory_fields = sorted(
                {
                    name
                    for row in evidence["memory"]
                    for name, value in row.items()
                    if any(token in name.lower() for token in ("lsa", "reserve", "cache")) and value not in (None, "")
                }
            )
            section.append(f"- LSA/cache/reserve fields visible: {', '.join(memory_fields) or 'unavailable'}.")
            cache_hits = sum(_scylladb_number(row.get("hits")) or 0 for row in evidence["cache"])
            cache_misses = sum(_scylladb_number(row.get("misses")) or 0 for row in evidence["cache"])
            if cache_hits + cache_misses:
                section.append(f"- Cache hit rate: {cache_hits / (cache_hits + cache_misses):.1%}.")
            else:
                section.append("- Cache hit rate: unavailable from readable virtual evidence.")
            if not any(evidence.values()):
                section.append("- Shard-local virtual evidence is unavailable; report prerequisites instead of estimating shard balance.")
            section.extend(disk_lines or ["- Disk capacity evidence unavailable."])
            section.append(f"- Large-partition virtual-table rows: {len(partition_rows)}.")
            for row in partition_rows[:5]:
                section.append(
                    f"  - table={row.get('keyspace_name', '')}.{row.get('table_name', '')}; partition={row.get('partition_key_hash', 'unavailable')}; "
                    f"size={row.get('partition_size', 'unknown')}; rows={row.get('rows', 'unknown')}."
                )
            advice: list[str] = []
            if tuning_evidence["qos"] != "Guaranteed candidates":
                advice.append("Use Guaranteed QoS with equal CPU and memory requests/limits as an operator-approved change, after load testing.")
            if not tuning_evidence["cpu_pinning"]:
                advice.append("CPU pinning and shard/CPU alignment can reduce scheduler interference; review platform constraints first.")
            hot_shards = [
                row
                for row in evidence["reactor"]
                if any(
                    _scylladb_number(row.get(name)) is not None and (_scylladb_number(row.get(name)) or 0) > 90
                    for name in ("utilization", "cpu_utilization", "utilization_percent", "busy_percent", "value")
                )
            ]
            if hot_shards:
                advice.append("Reactor-utilization evidence shows shard(s) above 90%; prefer shard-aware drivers and balanced key placement.")
            if any(str(row.get("allocation_failure", row.get("alloc_fail", ""))).lower() not in {"", "0", "false"} for row in evidence["memory"]):
                advice.append("Allocation-failure evidence is present; investigate memory reserves and load before changing limits.")
            if any(str(row.get("delay", row.get("queue_delay", ""))).lower() not in {"", "0"} for row in evidence["io_queue"]):
                advice.append("I/O queue delay evidence is present; correlate with compaction and read/write patterns.")
            if not advice:
                advice.append("No specific resource threshold was exceeded in the available evidence.")
            section.append("- Advisory next steps:")
            section.extend(f"  - {item}" for item in advice)
            section.append("- All findings are advisory. No tuning, resource, restart, compaction, data, or Kubernetes state was changed.")
            sections.append("\n".join(section))
        except Exception as exc:
            errors.append(f"{label}: {_scylladb_redacted_text(exc, 320)}")

    if not sections and errors:
        return _scylladb_tool_error(tool, "; ".join(errors), mode)
    report = ["ScyllaDB memory, shard, disk, and partition analysis (advisory only):", "", *"\n\n".join(sections).splitlines()]
    if errors:
        report.extend(["Skipped pods/evidence errors:", *(f"- {error}" for error in errors), ""])
    report.append("No changes were made; this analysis is advisory only.")
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={"namespace": namespace, "pod": pod},
    )


def analyze_scylladb_partitions(
    namespace: Optional[str] = None,
    pod: Optional[str] = None,
    keyspace: Optional[str] = None,
    table: Optional[str] = None,
    duration_seconds: int = 5,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
    label_selector: Optional[str] = None,
) -> str:
    """Collect one bounded, node-local hot-partition sample read-only."""
    tool = "analyze_scylladb_partitions"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        if table and not keyspace:
            raise ValueError("A keyspace is required when table is specified.")
        if keyspace and not _SCYLLA_IDENTIFIER_RE.fullmatch(keyspace):
            raise ValueError("keyspace must be a valid identifier.")
        if table and not _SCYLLA_IDENTIFIER_RE.fullmatch(table):
            raise ValueError("table must be a valid identifier.")
        try:
            duration = int(duration_seconds)
        except (TypeError, ValueError) as exc:
            raise ValueError("duration_seconds must be an integer.") from exc
        duration = max(1, min(60, duration))
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, label_selector)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB partition analysis: {exc}", mode)
    if not pods:
        return _scylladb_tool_error(
            tool,
            "No ScyllaDB database node pods found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )
    pod_item = pods[0]
    target_namespace = str(getattr(getattr(pod_item, "metadata", None), "namespace", "") or "")
    target_pod = str(getattr(getattr(pod_item, "metadata", None), "name", "") or "")
    label = f"{target_namespace}/{target_pod}"
    errors: list[str] = []
    top_rows: list[dict[str, Any]] = []
    if keyspace and table:
        try:
            output = _run_nodetool(
                target_namespace,
                target_pod,
                ["nodetool", "toppartitions", f"--duration={duration * 1000}", keyspace, table],
                container,
                timeout_seconds=max(15, min(120, duration + 10)),
            )
            top_rows = _scylladb_evidence_rows(output, 20)
        except Exception as exc:
            errors.append(f"{label}: nodetool toppartitions unavailable: {_scylladb_redacted_text(exc, 160)}")
    else:
        errors.append(f"{label}: nodetool toppartitions was not requested; provide keyspace and table.")
    large_rows, large_errors = _scylladb_partition_rows(
        target_namespace,
        target_pod,
        keyspace or "",
        table or "",
        container=container,
    )
    errors.extend(f"{label}: {error}" for error in large_errors)
    section = [f"### {label}", f"- Sample duration: {duration} seconds (bounded)."]
    if keyspace and table:
        section.append(f"- Target: {keyspace}.{table}.")
    else:
        section.append("- Target: all visible tables in the bounded large-partition view; nodetool toppartitions requires keyspace and table.")
    if top_rows:
        section.append("- Hot-partition sample:")
        for row in top_rows[:10]:
            raw_key = row.pop("field_0", row.pop("partition", ""))
            row["partition_key_hash"] = _scylladb_hash_partition_key(raw_key)
            section.append(f"  - {_scylladb_redacted_text(json.dumps(row, sort_keys=True), 320)}; partition_hint={row['partition_key_hash']}.")
    else:
        section.append("- Hot-partition sample: unavailable or empty.")
    if large_rows:
        section.append(f"- Large-partition evidence: {len(large_rows)} rows.")
        for row in large_rows[:5]:
            section.append(
                f"  - partition={row.get('partition_key_hash', 'unavailable')}; size={row.get('partition_size', 'unknown')}; "
                f"rows={row.get('rows', 'unknown')}."
            )
    else:
        section.append("- Large-partition evidence: unavailable or empty.")
    section.append("- Advisory next steps:")
    section.append("  - Treat one node's toppartitions sample as node-local; repeat on other shard leaders before cluster-wide conclusions.")
    if large_rows:
        section.append("  - Review key design, shard-aware driver routing, and compaction impact without changing data.")
    section.append("- All findings are advisory. No data, compaction, repair, or Kubernetes state was changed.")
    report = ["ScyllaDB hot-partition analysis (advisory only):", "", *"\n".join(section).splitlines()]
    if errors:
        report.extend(["Skipped pods/evidence errors:", *(f"- {error}" for error in errors), ""])
    report.append("No changes were made; this analysis is advisory only.")
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={"namespace": namespace, "pod": pod, "keyspace": keyspace, "table": table, "duration_seconds": duration},
    )


def _scylladb_bool_setting(value: str) -> Optional[bool]:
    lowered = value.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    return None


def _scylladb_top_histogram(
    namespace: str,
    pod_name: str,
    aggregates: list[ScyllaSlowQueryAggregate],
    *,
    container: Optional[str],
) -> tuple[list[str], list[str]]:
    evidence: list[str] = []
    errors: list[str] = []
    try:
        output = _run_nodetool(
            namespace,
            pod_name,
            ["nodetool", "proxyhistograms"],
            container,
        )
        evidence.append(f"- nodetool proxyhistograms: {_scylladb_redacted_text(json.dumps(_parse_nodetool_histogram(output)), 500)}")
    except Exception as exc:
        errors.append(f"nodetool proxyhistograms unavailable: {_scylladb_redacted_text(exc, 160)}")

    targets = aggregates[:_SCYLLA_HISTOGRAM_TABLES]
    if not targets:
        evidence.append("- nodetool tablehistograms: not selected; no table target was available from slow-query evidence.")
    for aggregate in targets:
        target = f"{aggregate.keyspace}.{aggregate.table}" if aggregate.keyspace else aggregate.table
        if not target:
            continue
        try:
            output = _run_nodetool(
                namespace,
                pod_name,
                ["nodetool", "tablehistograms", target],
                container,
            )
            evidence.append(
                f"- nodetool tablehistograms {target}: "
                + _scylladb_redacted_text(json.dumps(_parse_nodetool_histogram(output)), 500)
            )
        except Exception as exc:
            errors.append(f"nodetool tablehistograms {target} unavailable: {_scylladb_redacted_text(exc, 160)}")
    return evidence, errors


def _scylladb_local_topology_metadata(
    namespace: str,
    pod_name: str,
    *,
    container: Optional[str],
) -> dict[str, str]:
    try:
        rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_local_topology.v1",
            container=container,
            operation="scylladb_local_topology_read",
        )
        if not rows:
            return {"error": "system.local returned no row."}
        result = {
            name: _scylladb_value(rows[0], name)
            for name in (
                "cluster_name",
                "datacenter",
                "rack",
                "release_version",
                "host_id",
                "schema_version",
            )
        }
        tokens = rows[0].get("tokens")
        if isinstance(tokens, list):
            result["tokens"] = str(len(tokens))
        elif tokens not in (None, ""):
            result["tokens"] = str(tokens)
        return result
    except Exception as exc:
        return {"error": _scylladb_redacted_text(exc, 160)}


def _scylladb_schema_snapshot(
    namespace: str,
    pod_name: str,
    keyspace: str,
    table: Optional[str],
    *,
    container: Optional[str],
) -> tuple[dict[str, Any], list[str]]:
    """Collect only schema metadata and preserve every read/permission gap."""
    errors: list[str] = []
    keyspace_rows: list[dict[str, Any]] = []
    table_rows: list[dict[str, Any]] = []
    column_rows: list[dict[str, Any]] = []
    index_rows: list[dict[str, Any]] = []
    view_rows: list[dict[str, Any]] = []
    for template_id, params, label, target in (
        ("scylladb_schema_keyspace.v1", {"keyspace": keyspace}, "keyspace metadata", keyspace_rows),
    ):
        try:
            target.extend(_run_cql_template(namespace, pod_name, template_id, params, container=container)[0])
        except Exception as exc:
            errors.append(f"{label} unavailable: {_scylladb_redacted_text(exc, 200)}")

    if table:
        table_template_id = "scylladb_schema_table.v1"
        table_params: dict[str, Any] = {"keyspace": keyspace, "table": table}
        table_label = "table metadata"
    else:
        table_template_id = "scylladb_schema_keyspace_tables.v1"
        table_params = {"keyspace": keyspace, "limit": _SCYLLA_DATA_MODEL_ROW_LIMIT}
        table_label = "keyspace table metadata"
    try:
        table_rows.extend(_run_cql_template(namespace, pod_name, table_template_id, table_params, container=container)[0])
    except Exception as exc:
        errors.append(f"{table_label} unavailable: {_scylladb_redacted_text(exc, 200)}")

    selected_tables = _scylladb_table_metadata(table_rows)
    for template_id, columns, label in (
        (
            "scylladb_schema_table_columns.v1",
            column_rows,
            "column metadata",
        ),
        (
            "scylladb_schema_table_indexes.v1",
            index_rows,
            "secondary-index metadata",
        ),
        (
            "scylladb_schema_table_views.v1",
            view_rows,
            "materialized-view metadata",
        ),
    ):
        if table:
            try:
                rows, _ = _run_cql_template(
                    namespace,
                    pod_name,
                    template_id,
                    {"keyspace": keyspace, "table": table, "limit": _SCYLLA_DATA_MODEL_ROW_LIMIT},
                    container=container,
                )
                columns.extend(rows)
            except Exception as exc:
                errors.append(f"{label} unavailable: {_scylladb_redacted_text(exc, 200)}")
        else:
            template = template_id.replace("_table_", "_keyspace_")
            try:
                rows, _ = _run_cql_template(
                    namespace,
                    pod_name,
                    template,
                    {"keyspace": keyspace, "limit": _SCYLLA_DATA_MODEL_ROW_LIMIT},
                    container=container,
                )
                columns.extend(rows)
            except Exception as exc:
                errors.append(f"{label} unavailable: {_scylladb_redacted_text(exc, 200)}")

    return {
        "keyspace_rows": keyspace_rows,
        "tables": selected_tables,
        "columns": column_rows,
        "indexes": index_rows,
        "views": view_rows,
    }, errors


def _scylladb_large_evidence(
    namespace: str,
    pod_name: str,
    keyspace: str,
    table: Optional[str],
    *,
    container: Optional[str],
) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    evidence: dict[str, list[dict[str, Any]]] = {"large_partitions": [], "large_rows": [], "large_cells": []}
    errors: list[str] = []
    for name, rows in evidence.items():
        try:
            fetched, _ = _run_cql_template(
                namespace,
                pod_name,
                f"scylladb_{name}.v1",
                {"limit": _SCYLLA_DATA_MODEL_ROW_LIMIT},
                container=container,
                operation="scylladb_large_evidence_read",
                request_timeout=45,
            )
            rows.extend(
                row
                for row in fetched
                if str(row.get("keyspace_name", "")) == keyspace
                and (not table or str(row.get("table_name", "")) == table)
            )
        except Exception as exc:
            errors.append(f"system.{name} unavailable: {_scylladb_redacted_text(exc, 200)}")
    return evidence, errors


def _scylladb_slow_evidence(
    namespace: str,
    pod_name: str,
    *,
    container: Optional[str],
) -> tuple[list[ScyllaSlowQueryAggregate], list[str]]:
    """Reuse the existing bounded node_slow_log source for data-model correlation."""
    errors: list[str] = []
    try:
        rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_node_slow_log.v1",
            {"limit": _SCYLLA_TRACE_ROW_LIMIT},
            container=container,
            operation="scylladb_slow_log_read",
            request_timeout=60,
        )
    except Exception as exc:
        return [], [f"system_traces.node_slow_log unavailable: {_scylladb_redacted_text(exc, 200)}"]

    cutoff = datetime.now(timezone.utc) - timedelta(minutes=60)
    selected = []
    for row in rows:
        started_at = _scylladb_timestamp(row.get("started_at"))
        duration = _scylladb_duration_ms(row.get("duration", row.get("duration_us")))
        if duration is None:
            duration = _scylladb_number(row.get("duration_ms")) or 0.0
        if duration >= 500 and (started_at is None or started_at >= cutoff):
            selected.append(row)
    return _scylladb_aggregates(selected), []


def _scylladb_size_bytes(value: Any) -> Optional[float]:
    match = re.fullmatch(r"([\d,.]+)\s*([KMGT]?i?B)", str(value or "").strip(), re.IGNORECASE)
    if not match:
        return _scylladb_number(value)
    number = _scylladb_number(match.group(1).replace(",", ""))
    if number is None:
        return None
    unit = match.group(2).upper().replace("IB", "B")
    factors = {"B": 1, "KB": 1_000, "MB": 1_000_000, "GB": 1_000_000_000, "TB": 1_000_000_000_000}
    if "IB" in match.group(2).upper():
        factors = {"B": 1, "KB": 1_024, "MB": 1_024**2, "GB": 1_024**3, "TB": 1_024**4}
    return number * factors.get(unit, 1)


def _scylladb_tablestats(output: object) -> list[dict[str, str]]:
    """Extract bounded table/counter labels from existing nodetool tablestats text."""
    tables: list[dict[str, str]] = []
    current: dict[str, str] | None = None
    for raw_line in str(output or "").splitlines()[:800]:
        line = raw_line.strip()
        if not line:
            continue
        keyspace_match = re.match(r"(?i)^Keyspace\s*:\s*(\S+)$", line)
        table_match = re.match(r"(?i)^Table\s*:\s*(\S+)$", line)
        if keyspace_match and (not current or current.get("keyspace") != keyspace_match.group(1)):
            current = {"keyspace": keyspace_match.group(1)}
            tables.append(current)
        elif table_match:
            current = {"keyspace": (current or {}).get("keyspace", ""), "table": table_match.group(1)}
            tables.append(current)
        elif current is not None and ":" in line:
            label, value = line.split(":", 1)
            current[label.strip().lower()] = value.strip()
    return tables[:100]


def _scylladb_matching_tablestats(
    tablestats: list[dict[str, str]],
    keyspace: str,
    table: str,
) -> dict[str, str]:
    for row in tablestats:
        if row.get("keyspace") == keyspace and row.get("table") == table:
            return row
    return {}


def _scylladb_table_columns(
    columns: list[dict[str, Any]],
    keyspace: str,
    table: str,
) -> list[dict[str, Any]]:
    return [row for row in columns if str(row.get("keyspace_name", "")) == keyspace and str(row.get("table_name", "")) == table]


def _scylladb_partition_keys(columns: list[dict[str, Any]]) -> list[tuple[int, str]]:
    keys: list[tuple[int, str]] = []
    for row in columns:
        if str(row.get("kind", "")).lower() == "partition_key":
            try:
                position = int(row.get("position", 0))
            except (TypeError, ValueError):
                position = 999
            keys.append((position, str(row.get("column_name", ""))))
    return sorted(keys)


def _scylladb_compaction_class(options: Any) -> str:
    value = _scylladb_option_value(options, "class")
    if value:
        return value
    if isinstance(options, dict):
        compaction = options.get("compaction")
        if isinstance(compaction, dict) and compaction.get("class"):
            return str(compaction["class"])
    return ""


def _scylladb_pattern_summary(
    aggregate: ScyllaSlowQueryAggregate,
    partition_keys: list[tuple[int, str]],
) -> tuple[list[str], list[str]]:
    shape = aggregate.statement_shape.lower()
    findings: list[str] = []
    patterns: list[str] = []
    if "allow filtering" in shape:
        patterns.append("allow_filtering")
        findings.append(f"ALLOW FILTERING appeared in {aggregate.run_count} slow query/queries.")
    if re.search(r"\b(?:like|contains|token\s*\(|token\s+|between)\b|\bany\b", shape):
        patterns.append("secondary_index_or_unbounded_scan")
        findings.append(f"an index-like/unbounded scan shape appeared in {aggregate.run_count} slow query/queries.")
    first_key = partition_keys[0][1] if partition_keys else ""
    if first_key and re.search(rf"\b{re.escape(first_key)}\s+in\s*\(", shape):
        patterns.append("multi_partition_in")
        findings.append(f"an IN predicate on partition key {first_key} appeared in {aggregate.run_count} slow query/queries.")
    elif " in (" in shape and partition_keys:
        patterns.append("multi_partition_in")
        findings.append(f"an IN predicate appeared in {aggregate.run_count} slow query/queries; verify whether it spans partitions.")
    if aggregate.range_scan_count:
        patterns.append("range_scan")
        findings.append(f"{aggregate.range_scan_count} of {aggregate.run_count} slow queries had range-scan shape.")
    if re.search(r"\bif\s+(?:not\s+)?exists\b", shape):
        patterns.append("lwt")
        findings.append(f"{aggregate.run_count} lightweight-transaction-shaped writes were observed.")
    if " limit " not in f" {shape} " and not aggregate.range_scan_count:
        patterns.append("paging_or_limit_gap")
        findings.append("the normalized statement had no LIMIT; client page size was not visible in this bounded trace.")
    if aggregate.unprepared_count:
        patterns.append("unprepared_statement")
        findings.append(f"{aggregate.unprepared_count} of {aggregate.run_count} slow queries contained inlined literal values.")
    return patterns, findings


def _scylladb_data_model_recommendations(
    keyspace: str,
    table: str,
    *,
    table_row: dict[str, Any],
    columns: list[dict[str, Any]],
    indexes: list[dict[str, Any]],
    views: list[dict[str, Any]],
    large_evidence: dict[str, list[dict[str, Any]]],
    histogram: list[dict[str, float | str]],
    tablestats: dict[str, str],
    aggregates: list[ScyllaSlowQueryAggregate],
    replication: Any,
) -> list[ScyllaDataModelAdvice]:
    partition_keys = _scylladb_partition_keys(columns)
    partition_key_text = ", ".join(name for _, name in partition_keys) or "unknown"
    partition_count = len(partition_keys)
    options = table_row.get("options")
    compaction = _scylladb_compaction_class(options)
    ttl = _scylladb_option_value(options, "default_time_to_live")
    recommendations: list[ScyllaDataModelAdvice] = []
    matching = [item for item in aggregates if item.keyspace == keyspace and item.table == table]
    slow_count = sum(item.run_count for item in matching)

    if large_evidence["large_partitions"]:
        sample = large_evidence["large_partitions"][:3]
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Review partition-key design for {keyspace}.{table}",
                severity="high",
                evidence=(
                    f"system.large_partitions returned {len(large_evidence['large_partitions'])} matching rows; first {len(sample)} are present in bounded evidence.",
                    f"Current partition key(s): {partition_key_text} ({partition_count} column[s]).",
                ),
                change=(
                    "Model the access pattern first; add a bounded time/tenant/status component to the partition key "
                    "and bucket high-cardinality hot keys only when the application can query those buckets."
                ),
                risk="Bucketing changes result composition and can require parallel lookups or application-side merging.",
                migration_cost="Requires a new table, backfill/dual-write, query migration, verification, and old-table retention before cutover.",
                recompaction_cost="Backfill can add compaction pressure; use bounded concurrency and operator-controlled compaction capacity.",
            )
        )

    if large_evidence["large_rows"] or large_evidence["large_cells"]:
        source_names = [name for name in ("large_rows", "large_cells") if large_evidence[name]]
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Reduce oversized row/cell payloads in {keyspace}.{table}",
                severity="medium",
                evidence=(f"system.{source_names[0]} returned {len(large_evidence[source_names[0]])} matching row(s).",),
                change="Split large collections or blobs into separate lookup tables and return only needed fields in queries.",
                risk="This can add reads and application joins; large collection reads may still be required by callers.",
                migration_cost="A new table and bounded backfill/dual-read are required before deleting old data.",
                recompaction_cost="Rewriting rows can trigger compaction and temporary storage growth.",
            )
        )

    if tablestats and any("tombstone" in name for name in tablestats):
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Investigate tombstone accumulation in {keyspace}.{table}",
                severity="medium",
                evidence=("nodetool tablestats exposed a tombstone-related field for this table.",),
                change="Review TTL/delete patterns and verify tombstone-aware reads; consider TTL design and compaction timing as operator changes.",
                risk="Altering TTL or compaction affects data retention and read amplification; requires data-owner approval.",
                migration_cost="Usually configuration/data-lifecycle migration; existing SSTables may need time to age out.",
                recompaction_cost="Compaction may perform substantial anti-entropy work after TTL/deletes change.",
            )
        )

    if matching and any("allow_filtering" in _scylladb_pattern_summary(item, partition_keys)[0] for item in matching):
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Replace ALLOW FILTERING reads of {keyspace}.{table}",
                severity="high",
                evidence=(f"{sum(item.run_count for item in matching if 'allow_filtering' in _scylladb_pattern_summary(item, partition_keys)[0])} slow query/queries contained ALLOW FILTERING.",),
                change="Create a query-specific denormalized table whose primary key matches the filter or restrict the query to full-partition reads.",
                risk="Denormalization increases storage and write amplification and requires application query changes.",
                migration_cost="Requires new-table backfill, dual-write/dual-read, correctness verification, and staged cutover.",
                recompaction_cost="Backfill and higher write volume increase compaction load until steady state is reached.",
            )
        )

    if indexes and not views:
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Evaluate query-specific tables before relying on indexes for {keyspace}.{table}",
                severity="medium",
                evidence=(f"system_schema.indexes exposed {len(indexes)} index definition(s); system_schema.views exposed {len(views)} matching view(s).",),
                change="For hot predicate queries, prefer a denormalized table with the access pattern as primary key. Consider a materialized view only when its key exactly matches one query and write amplification is acceptable.",
                risk="Indexes and materialized views add read/write amplification and can perform poorly for selective or high-cardinality patterns.",
                migration_cost="Denormalized tables need backfill and application migration; views require view-build verification.",
                recompaction_cost="Additional writes and view/index maintenance increase background compaction load.",
            )
        )

    if any("multi_partition_in" in _scylladb_pattern_summary(item, partition_keys)[0] for item in matching):
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Bound multi-partition IN usage against {keyspace}.{table}",
                severity="medium",
                evidence=("Slow-query evidence included an IN predicate that may cross partition boundaries.",),
                change="Keep IN lists small and targeted, or use a denormalized lookup table keyed by the actual query attribute.",
                risk="Large IN lists fan out across partitions and can create coordinator hot spots and uneven latency.",
                migration_cost="A lookup-table alternative needs design, backfill, and application changes.",
                recompaction_cost="More write locations increase compaction and repair work.",
            )
        )

    if any("range_scan" in _scylladb_pattern_summary(item, partition_keys)[0] for item in matching):
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Anchor range reads in {keyspace}.{table}",
                severity="medium",
                evidence=("Slow-query evidence included unbounded or range-shaped predicates.",),
                change="Bound every query by a full partition key, then use clustering-key ranges with explicit page state or bounded paging.",
                risk="Rewriting scans may move work into application iteration; missing bounds can silently become full scans.",
                migration_cost="Often client/query changes only; denormalization adds backfill if a new key is needed.",
                recompaction_cost="No schema rewrite may be needed; higher query locality can reduce recompaction pressure.",
            )
        )

    if any("unprepared_statement" in _scylladb_pattern_summary(item, partition_keys)[0] for item in matching):
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Use bound/prepared statements against {keyspace}.{table}",
                severity="medium",
                evidence=("Slow-query evidence included inlined literal values in the original statement text.",),
                change="Move values into driver bound parameters and reuse prepared statements when the application supports them.",
                risk="Driver-side statement caching and cluster topology awareness need validation; prepared statements are not automatically beneficial in every client pool.",
                migration_cost="Usually application-side changes and rolling deployment; no schema backfill is required.",
                recompaction_cost="No recompaction impact is expected; lower repeated parse/plan work can reduce CPU pressure.",
            )
        )

    if any("paging_or_limit_gap" in _scylladb_pattern_summary(item, partition_keys)[0] for item in matching):
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Review paging/limits for reads of {keyspace}.{table}",
                severity="medium",
                evidence=("The normalized slow query had no LIMIT and page-size evidence was unavailable in this bounded trace.",),
                change="Set an explicit client page size or partition/row limit and iterate only as many pages as the caller consumes.",
                risk="Too-small pages can increase coordinator round trips; too-large pages can amplify latency and memory pressure.",
                migration_cost="Usually client-side query changes; no schema migration is implied.",
                recompaction_cost="No direct recompaction impact is expected.",
            )
        )

    collection_columns = [row for row in columns if re.match(r"(?i)^(frozen<)?(?:list|set|map)<", str(row.get("type", "")))]
    if collection_columns and (large_evidence["large_partitions"] or large_evidence["large_rows"] or large_evidence["large_cells"]):
        names = ", ".join(str(row.get("column_name", "")) for row in collection_columns[:5])
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Review collection ownership in {keyspace}.{table}",
                severity="medium",
                evidence=(f"Columns {names} use list/set/map types and oversized partition/row/cell evidence is present.",),
                change="Avoid unbounded growth in one collection; use append-only or keyed child tables and read only needed members.",
                risk="Splitting collections changes update semantics, uniqueness, and read fan-out.",
                migration_cost="Requires a new child table and data backfill with application semantic verification.",
                recompaction_cost="Smaller writes/rewrites can reduce large-partition compaction work over time.",
            )
        )

    counter_columns = [row for row in columns if "counter" in str(row.get("type", "")).lower()]
    if counter_columns and partition_count <= 1:
        names = ", ".join(str(row.get("column_name", "")) for row in counter_columns[:5])
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Review counter-key cardinality in {keyspace}.{table}",
                severity="low",
                evidence=(f"Counter columns {names}; partition key(s): {partition_key_text}.",),
                change="Validate that hot counters are neither unbounded per key nor concentrated on one partition; use a bounded time dimension where semantics permit.",
                risk="Counter semantics are constrained and bucketing changes how values must be aggregated or expired.",
                migration_cost="A new counter table requires backfill or start-at-zero semantics and application changes.",
                recompaction_cost="More distinct counters can increase SSTable/compaction footprint.",
            )
        )

    time_columns = [
        row
        for row in columns
        if str(row.get("kind", "")).lower() == "clustering"
        and re.search(r"(?i)timestamp|timeuuid|date", str(row.get("type", "")))
    ]
    if time_columns and ("SizeTiered" in compaction or not compaction) and ttl in {"0", ""}:
        names = ", ".join(str(row.get("column_name", "")) for row in time_columns[:5])
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Evaluate TWCS for time-series reads in {keyspace}.{table}",
                severity="medium",
                evidence=(
                    f"Time-like clustering column(s): {names}; compaction class evidence: {compaction or 'unavailable'}; TTL: {ttl or '0/unavailable'}.",
                ),
                change="Discuss TWCS with the operator for append-mostly time-series data with aligned TTLs and no frequent out-of-order updates.",
                risk="TWCS needs careful TTL/window alignment and unsuitable churn can increase read amplification.",
                migration_cost="Changing compaction is online but needs operator planning, capacity control, and validation.",
                recompaction_cost="Initial consolidation can be expensive; monitor compaction I/O and defer it from peak load.",
            )
        )

    replication_factor = _scylladb_replication_factor(replication)
    if replication_factor == "1":
        recommendations.append(
            ScyllaDataModelAdvice(
                title=f"Validate resilience of keyspace {keyspace}",
                severity="high",
                evidence=("Schema evidence reported replication factor 1.",),
                change="Review the intended quorum/availability model with the database owner; ensure RF and NetworkTopologyStrategy settings match the deployed DC/rack topology.",
                risk="RF and consistency changes affect availability, write capacity, consistency, and cost.",
                migration_cost="RF changes can require rolling operations and stream/bootstrap time.",
                recompaction_cost="New replicas stream data and increase compaction/network load.",
            )
        )

    recommendations.append(
        ScyllaDataModelAdvice(
            title=f"Confirm tablet mode assumptions for {keyspace}.{table}",
            severity="low",
            evidence=(
                f"Local node evidence is one pod; topology and table-to-tablet placement are not conclusive from {len(histogram)} histogram row(s).",
            ),
            change="With the operator, confirm whether this cluster/table uses tablets, how placement maps to DC/rack, and whether tablet splitting is appropriate before changing keys.",
            risk="Tablet behavior changes shard/placement considerations; assumptions from vnode tuning may not apply.",
            migration_cost="No automatic migration is implied; key redesign still requires backfill and cutover.",
            recompaction_cost="Tablet splitting/rebalancing can drive background I/O and compaction.",
        )
    )
    return recommendations


def _scylladb_status_nodes(output: object) -> list[dict[str, Any]]:
    """Parse a bounded node-state view from nodetool status."""
    current_dc = ""
    current_rack = ""
    nodes: list[dict[str, Any]] = []
    for raw_line in str(output or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        dc_match = re.search(r"(?i)\bDatacenter\s*[:=]\s*([^;|]+)", line)
        if dc_match:
            current_dc = dc_match.group(1).strip()
            continue
        rack_match = re.search(r"(?i)\bRack\s*[:=]\s*([^;|]+)", line)
        if rack_match:
            current_rack = rack_match.group(1).strip()
            continue
        if not re.match(r"^[A-Za-z]{2}\s", line):
            continue
        fields = line.split()
        if len(fields) < 6:
            continue
        state = fields[0]
        load = fields[2]
        token_index = 3
        if len(fields) > 7 and re.search(r"^(?:\d+(?:\.\d+)?|[?.])$", fields[2], re.IGNORECASE) and fields[3].lower() in {"b", "kib", "mib", "gib", "tib"}:
            load = f"{fields[2]} {fields[3]}"
            token_index = 4
        node = {
            "state": state,
            "address": fields[1],
            "load": load,
            "tokens": fields[token_index] if len(fields) > token_index else "",
            "owns": fields[token_index + 1] if len(fields) > token_index + 1 else "",
            "host_id": fields[-2] if len(fields) > 6 else fields[-1],
            "rack": fields[-1] if len(fields) > 6 else current_rack,
            "datacenter": current_dc,
            "status": "up" if state.upper().startswith("U") else "down" if state.upper().startswith("D") else "unknown",
        }
        node["normal"] = len(state) > 1 and state[1].upper() in {"N", "L", "J", "M", "S"}
        nodes.append(node)
    return nodes


def _scylladb_schema_versions(output: object, metadata_rows: list[dict[str, Any]]) -> set[str]:
    versions: set[str] = set()
    for match in re.finditer(r"(?i)\b([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\b", str(output or "")):
        versions.add(match.group(1).lower())
    for row in metadata_rows:
        value = row.get("schema_version")
        if value not in (None, ""):
            versions.add(str(value).lower())
    return versions


def _scylladb_gossip_staleness(
    output: object,
    now: datetime,
) -> list[dict[str, Any]]:
    stale: list[dict[str, Any]] = []
    address = ""
    for raw_line in str(output or "").splitlines():
        line = raw_line.strip()
        endpoint = re.match(r"^/?(?:[A-Za-z0-9_.:-]+):(\d+)$", line)
        if endpoint:
            address = line.lstrip("/")
            continue
        generation_match = re.search(r"(?i)\bgeneration\s*[:=]\s*(\d+)", line)
        if not generation_match:
            continue
        try:
            generation = int(generation_match.group(1))
        except ValueError:
            continue
        age_seconds: Optional[int] = None
        if 946_684_800 <= generation <= int(now.timestamp()) + 86400:
            age_seconds = max(0, int(now.timestamp()) - generation)
        if age_seconds is not None and age_seconds > _SCYLLA_GOSSIP_STALE_SECONDS:
            stale.append({"endpoint": address or "unknown", "age_seconds": age_seconds})
    return stale


def _scylladb_metrics_map(rows: list[dict[str, Any]]) -> dict[str, float]:
    result: dict[str, float] = {}
    for row in rows:
        name = str(row.get("metric_name", row.get("name", "")) or "").strip()
        value = _scylladb_number(row.get("metric_value", row.get("value")))
        if name and value is not None:
            result[name] = value
    return result


def _scylladb_nodetool_counts(output: object, labels: tuple[str, ...]) -> dict[str, float]:
    result: dict[str, float] = {}
    for raw_line in str(output or "").splitlines():
        for label in labels:
            match = re.search(rf"(?i)\b{re.escape(label)}\s*[:=]\s*(-?\d+(?:\.\d+)?)", raw_line)
            if match:
                try:
                    value = float(match.group(1))
                except ValueError:
                    continue
                result[label] = value
    return result


def _scylladb_netstats_summary(output: object) -> dict[str, Any]:
    text = str(output or "")
    match = re.search(r"(?i)Hints in transit[^0-9]*(\d+(?:\.\d+)?)(?:\s*([A-Za-z]+))?", text)
    hints_bytes: Optional[float] = None
    if match:
        hints_bytes = float(match.group(1))
        unit = (match.group(2) or "").lower()
        multipliers = {"": 1.0, "b": 1.0, "kb": 1024.0, "mb": 1024**2, "gb": 1024**3, "tb": 1024**4}
        hints_bytes *= multipliers.get(unit, 1.0)
    streaming = sum(1 for line in text.splitlines() if re.search(r"(?i)\b(?:sending|receiving|streaming)\b", line))
    return {"hints_in_transit_bytes": hints_bytes, "streaming_activity_lines": streaming}


def _scylladb_netstats_text(netstats: Mapping[str, Any]) -> str:
    hints = netstats.get("hints_in_transit_bytes")
    streaming = _scylladb_number(netstats.get("streaming_activity_lines"))
    return (
        f"hints_in_transit_bytes={hints:g}; streaming_activity_lines={streaming:g}"
        if hints is not None and streaming is not None
        else f"partial hints/streaming evidence: {netstats}"
    )


def _scylladb_tablet_summary(output: object) -> dict[str, Any]:
    text = str(output or "")
    tablets = len(re.findall(r"(?im)^\s*tablet\b", text))
    owners = re.findall(r"(?i)\bhost[ _-]?id\s*[:=]?\s*([0-9a-f-]{8,})", text)
    owner_counts: dict[str, int] = {}
    for owner in owners:
        owner_counts[owner.lower()] = owner_counts.get(owner.lower(), 0) + 1
    return {"tablet_rows": tablets, "owner_counts": owner_counts}


def _scylladb_replication_risks(
    nodes: list[dict[str, Any]],
    keyspace_rows: list[dict[str, Any]],
) -> list[str]:
    dc_rack_counts: dict[str, set[str]] = {}
    for node in nodes:
        dc = str(node.get("datacenter", "") or "")
        rack = str(node.get("rack", "") or "")
        if dc:
            dc_rack_counts.setdefault(dc, set()).add(rack or "unknown")
    risks: list[str] = []
    for row in keyspace_rows:
        keyspace = str(row.get("keyspace_name", "") or "")
        replication = row.get("replication")
        if not keyspace or not replication:
            continue
        if isinstance(replication, dict):
            strategy = str(replication.get("class", "") or "")
            dc_factors: dict[str, int] = {}
            simple_factor: Optional[int] = None
            for key, raw_value in replication.items():
                if key.lower() in {"class", "replication_factor"}:
                    if key.lower() == "replication_factor":
                        number = _scylladb_number(raw_value)
                        simple_factor = int(number) if number is not None else None
                    continue
                number = _scylladb_number(raw_value)
                if number is not None:
                    dc_factors[str(key)] = int(number)
            if "SimpleStrategy" in strategy:
                risks.append(
                    f"keyspace={keyspace}: SimpleStrategy does not define DC or rack placement"
                    + (f"; replication_factor={simple_factor}" if simple_factor is not None else "")
                    + "."
                )
            elif dc_factors:
                for dc, factor in sorted(dc_factors.items()):
                    rack_count = len(dc_rack_counts.get(dc, set()))
                    if rack_count and factor < rack_count:
                        risks.append(
                            f"keyspace={keyspace}: DC={dc} RF={factor} is less than observed rack_count={rack_count}."
                        )
                continue
            if simple_factor is not None:
                rack_count = max((len(racks) for racks in dc_rack_counts.values()), default=0)
                if rack_count and simple_factor < rack_count:
                    risks.append(f"keyspace={keyspace}: RF={simple_factor} is less than observed rack_count={rack_count}.")
        else:
            factor = _scylladb_replication_factor(replication)
            number = _scylladb_number(factor)
            rack_count = max((len(racks) for racks in dc_rack_counts.values()), default=0)
            if number is not None and rack_count and int(number) < rack_count:
                risks.append(f"keyspace={keyspace}: RF={int(number)} is less than observed rack_count={rack_count}.")
    return risks


def _scylladb_replication_overview(
    nodes: list[dict[str, Any]],
    keyspace_rows: list[dict[str, Any]],
) -> list[str]:
    dc_rack_counts: dict[str, set[str]] = {}
    for node in nodes:
        dc = str(node.get("datacenter", "") or "")
        rack = str(node.get("rack", "") or "")
        if dc:
            dc_rack_counts.setdefault(dc, set()).add(rack or "unknown")
    rack_summary = ", ".join(
        f"{dc}:{len(racks)}" for dc, racks in sorted(dc_rack_counts.items())
    ) or "unavailable"
    overview = [f"runtime racks by DC={rack_summary}."]
    for row in keyspace_rows[:10]:
        keyspace = str(row.get("keyspace_name", "") or "")
        if keyspace:
            overview.append(f"keyspace={keyspace}; replication={row.get('replication', 'unavailable')}.")
    return overview


def _scylladb_operator_topology(
    v1: Any,
    namespace: Optional[str],
    namespaces: set[str],
) -> tuple[list[dict[str, Any]], list[str]]:
    resources: list[dict[str, Any]] = []
    errors: list[str] = []
    seen_resources: set[tuple[str, str]] = set()
    target_namespaces = [namespace] if namespace else sorted(namespaces)[:16]
    if not target_namespaces:
        return [], ["No Kubernetes namespaces were available for optional ScyllaCluster CRD inspection."]
    try:
        custom = _scylladb_custom_objects(v1)
    except Exception as exc:
        return [], [f"ScyllaCluster CRD access unavailable: {_scylladb_redacted_text(exc, 160)}"]
    for target_namespace in target_namespaces:
        for plural in ("scyllaclusters", "scylladbclusters"):
            try:
                response = custom.list_namespaced_custom_object(
                    group="scylla.scylladb.com",
                    version="v1",
                    namespace=target_namespace,
                    plural=plural,
                )
                items = response.get("items", []) if isinstance(response, dict) else []
                for resource in items:
                    metadata = resource.get("metadata", {}) or {}
                    resource_name = str(metadata.get("name", "") or "")
                    resource_key = (target_namespace, resource_name)
                    if resource_key in seen_resources:
                        continue
                    seen_resources.add(resource_key)
                    datacenters: list[dict[str, Any]] = []
                    for raw_dc in (resource.get("spec", {}) or {}).get("datacenters", []) or []:
                        name = str(raw_dc.get("name", "") or "")
                        replicas = _scylladb_number(raw_dc.get("replicas"))
                        racks = []
                        for raw_rack in raw_dc.get("racks", []) or []:
                            rack_name = str(raw_rack.get("name", "") or "")
                            members = _scylladb_number(raw_rack.get("members", raw_rack.get("replicas")))
                            if rack_name:
                                racks.append({"name": rack_name, "members": int(members) if members is not None else None})
                        datacenters.append(
                            {
                                "name": name,
                                "replicas": int(replicas) if replicas is not None else None,
                                "racks": racks,
                            }
                        )
                    resources.append(
                        {
                            "plural": plural,
                            "namespace": target_namespace,
                            "name": resource_name,
                            "datacenters": datacenters,
                        }
                    )
            except Exception as exc:
                message = str(exc)
                if "404" in message or "not found" in message.lower():
                    continue
                if "403" in message or "forbidden" in message.lower():
                    errors.append(
                        f"{plural} access denied (optional read-only CRD permission) in {target_namespace}: "
                        + _scylladb_redacted_text(exc, 160)
                    )
                else:
                    errors.append(f"{plural} access unavailable in {target_namespace}: {_scylladb_redacted_text(exc, 160)}")
    return resources, errors


def _scylladb_client_summaries(rows: list[dict[str, Any]]) -> list[ScyllaClientSummary]:
    summaries: dict[tuple[str, str, str, str, str, str, str, str], ScyllaClientSummary] = {}
    for row in rows:
        driver_name = _scylladb_value(row, "driver_name", "driver")
        driver_version = _scylladb_value(row, "driver_version", "driver_version")
        client_type = _scylladb_value(row, "client_type", "type") or "unknown"
        stage = _scylladb_value(row, "connection_stage", "stage") or "unknown"
        protocol = _scylladb_value(row, "protocol_version", "protocol")
        ssl_enabled = _scylladb_value(row, "ssl_enabled", "ssl")
        shard = _scylladb_value(row, "shard_id", "shard")
        raw_username = _scylladb_value(row, "username", "user")
        username_hash = hashlib.sha256(raw_username.encode("utf-8")).hexdigest()[:12] if raw_username else "none"
        key = (driver_name, driver_version, client_type, stage, protocol, ssl_enabled, "" if not shard else shard, username_hash)
        summary = summaries.get(key)
        if summary is None:
            summary = ScyllaClientSummary(
                driver_name=driver_name or "unknown",
                driver_version=driver_version or "unknown",
                client_type=client_type,
                connection_stage=stage,
                protocol_version=protocol or "unknown",
                ssl_enabled=ssl_enabled or "unknown",
                username_hash=username_hash,
            )
            summaries[key] = summary
        summary.connection_count += 1
        if shard:
            summary.shard_ids.add(shard)
        else:
            summary.missing_shard_ids += 1
    return sorted(
        summaries.values(),
        key=lambda item: (-item.connection_count, item.driver_name, item.driver_version, item.connection_stage),
    )


def _scylladb_request_mix(rows: list[dict[str, Any]]) -> dict[str, int]:
    mix = {
        "sampled_rows": 0,
        "read": 0,
        "write": 0,
        "range_scan": 0,
        "lwt": 0,
        "batch": 0,
        "alternator": 0,
    }
    for row in rows:
        sql = str(row.get("command", row.get("query", "")) or "")
        if not sql:
            continue
        mix["sampled_rows"] += 1
        if _scylladb_is_range_scan(sql):
            mix["range_scan"] += 1
        if re.search(r"(?i)\bbegin\s+batch\b|\bbatch\s*:", sql):
            mix["batch"] += 1
        if re.search(r"(?i)\bif\s+(?:not\s+)?exists\b", sql):
            mix["lwt"] += 1
        if re.search(r"(?i)\bselect\b", sql):
            mix["read"] += 1
        if re.search(r"(?i)\b(?:insert|update|delete|batch)\b", sql):
            mix["write"] += 1
        if "alternator" in sql.lower() or "dynamodb" in sql.lower():
            mix["alternator"] += 1
    return mix


def _scylladb_workload_recommendations(
    summaries: list[ScyllaClientSummary],
    metrics: dict[str, float],
    nodetool_counts: dict[str, float],
    request_mix: dict[str, int],
    netstats: dict[str, Any],
) -> list[str]:
    recommendations: list[str] = []
    missing_shards = sum(summary.missing_shard_ids for summary in summaries)
    if missing_shards:
        recommendations.append(
            f"- Verify client shard-awareness and token-awareness; evidence: {missing_shards} sampled connection(s) omit shard_id."
        )
    shard_totals = [
        sum(int(_scylladb_number(shard) or 0) if str(shard).isdigit() else 1 for shard in summary.shard_ids)
        for summary in summaries
    ]
    if shard_totals and max(shard_totals) >= max(2, min(shard_totals) * 3):
        recommendations.append(
            f"- Review shard connection balance; evidence: maximum={max(shard_totals)}, minimum={min(shard_totals)}."
        )
    if summaries and all(summary.driver_name == "unknown" for summary in summaries):
        recommendations.append("- Collect driver name/version evidence; missing metadata prevents a shard-awareness assessment.")
    for name, value in sorted(metrics.items()):
        lowered = name.lower()
        if any(word in lowered for word in ("timeout", "unavailable", "blocked", "shed", "overload")) and value > 0:
            recommendations.append(
                f"- Review {name}; evidence: metric_value={value:g}. Check overload, retry, timeout, and driver back-pressure settings."
            )
    for name, value in sorted(nodetool_counts.items()):
        lowered = name.lower()
        if any(word in lowered for word in ("timeout", "unavailable", "exception", "pending")) and value > 0:
            recommendations.append(
                f"- Review nodetool {name}; evidence: value={value:g}. Treat this as node-local unless confirmed on other nodes."
            )
    if request_mix.get("batch", 0):
        recommendations.append(
            f"- Review batch use; evidence: {request_mix['batch']} sampled slow statement(s) have batch shape. Prefer bounded per-partition batches only."
        )
    if request_mix.get("lwt", 0):
        recommendations.append(
            f"- Review LWT frequency and contention; evidence: {request_mix['lwt']} sampled statement(s) contain IF [NOT] EXISTS."
        )
    if request_mix.get("range_scan", 0):
        recommendations.append(
            f"- Review range-scan shape and paging; evidence: {request_mix['range_scan']} sampled statement(s) have range predicates."
        )
    hints = netstats.get("hints_in_transit_bytes")
    if hints is not None and hints > 0:
        recommendations.append(
            f"- Review hinted-handoff backlog and node health; evidence: hints_in_transit_bytes={hints:g}."
        )
    return recommendations



def get_scylladb_slow_queries(
    namespace: Optional[str] = None,
    pod: Optional[str] = None,
    minutes: int = 60,
    min_duration_ms: int = 500,
    limit: int = 25,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
    label_selector: Optional[str] = None,
) -> str:
    """Analyze node-local ScyllaDB slow-query and latency evidence read-only."""
    tool = "get_scylladb_slow_queries"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        try:
            minutes = int(minutes)
            min_duration_ms = int(min_duration_ms)
            limit = int(limit)
        except (TypeError, ValueError) as exc:
            raise ValueError("minutes, min_duration_ms, and limit must be integers.") from exc
        minutes = max(1, min(_SCYLLA_MAX_MINUTES, minutes))
        min_duration_ms = max(1, min(3_600_000, min_duration_ms))
        limit = max(1, min(_SCYLLA_MAX_LIMIT, limit))
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, label_selector)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB analysis: {exc}", mode)

    if not pods:
        return _scylladb_tool_error(
            tool,
            "No ScyllaDB database node pods found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )

    sections: list[str] = []
    errors: list[str] = []
    for pod_item in pods:
        target_namespace = pod_item.metadata.namespace
        target_pod = pod_item.metadata.name
        label = f"{target_namespace}/{target_pod}"
        try:
            local = _scylladb_local_metadata(target_namespace, target_pod, container=container)
            settings, tables, replication_factor, schema_errors = _scylladb_trace_schema(
                target_namespace,
                target_pod,
                container=container,
            )
            errors.extend(f"{label}: {error}" for error in schema_errors)
            slow_rows: list[dict[str, Any]] = []
            trace_available = "node_slow_log" in tables
            if trace_available:
                slow_rows, _ = _run_cql_template(
                    target_namespace,
                    target_pod,
                    "scylladb_node_slow_log.v1",
                    {"limit": _SCYLLA_TRACE_ROW_LIMIT},
                    container=container,
                    operation="scylladb_slow_log_read",
                    request_timeout=60,
                )
            else:
                errors.append(f"{label}: system_traces.node_slow_log is unavailable; slow-query logging may not be enabled.")

            cutoff = datetime.now(timezone.utc) - timedelta(minutes=minutes)
            selected: list[dict[str, Any]] = []
            unknown_time_rows = 0
            for row in slow_rows:
                started_at = _scylladb_timestamp(row.get("started_at"))
                duration_ms = _scylladb_duration_ms(row.get("duration", row.get("duration_us")))
                if duration_ms is None:
                    duration_ms = _scylladb_number(row.get("duration_ms")) or 0.0
                if duration_ms < min_duration_ms:
                    continue
                if started_at is None:
                    unknown_time_rows += 1
                elif started_at < cutoff:
                    continue
                selected.append(row)
            aggregates = _scylladb_aggregates(selected)
            session_ids = [row.get("session_id", "") for row in selected if row.get("session_id")]
            unique_session_ids: list[str] = []
            for session_id in session_ids:
                session_id = str(session_id)
                if session_id and session_id not in unique_session_ids:
                    unique_session_ids.append(session_id)
            coordinators, shards, session_errors = _scylladb_session_metadata(
                target_namespace,
                target_pod,
                unique_session_ids,
                container=container,
            )
            errors.extend(f"{label}: {error}" for error in session_errors)
            for aggregate in aggregates:
                aggregate.coordinator_nodes.update(
                    coordinators.get(session_id, "") for session_id in aggregate.session_ids
                )
                aggregate.coordinator_nodes.discard("")
                aggregate.shards.update(shards.get(session_id, "") for session_id in aggregate.session_ids)
                aggregate.shards.discard("")

            histogram_evidence, histogram_errors = _scylladb_top_histogram(
                target_namespace,
                target_pod,
                aggregates,
                container=container,
            )
            errors.extend(f"{label}: {error}" for error in histogram_errors)
            section = [f"### {label}"]
            local_text = ", ".join(f"{name}={local[name]}" for name in ("cluster_name", "datacenter", "rack", "release_version") if local.get(name))
            if local_text:
                section.append(f"- Node context: {local_text}.")
            if local.get("error"):
                errors.append(f"{label}: local metadata unavailable: {local['error']}")

            logging_enabled = _scylladb_bool_setting(settings.get("log_slow_query", ""))
            threshold = _scylladb_number(settings.get("slow_query_log_time_in_ms"))
            trace_probability = _scylladb_number(settings.get("query_trace_prob"))
            ttl = _scylladb_option_value(tables.get("node_slow_log", {}).get("options"), "default_time_to_live")
            prerequisites = [
                "- Slow-query logging: "
                + (
                    "enabled"
                    if logging_enabled is True
                    else "not enabled in readable system.config"
                    if logging_enabled is False
                    else "availability unknown (system.config setting was not readable)"
                ),
                f"- Configured slow-query threshold: {threshold:.0f}ms" if threshold is not None else "- Configured slow-query threshold: unavailable.",
                f"- Query trace probability: {trace_probability}" if trace_probability is not None else "- Query trace probability: unavailable.",
                f"- system_traces replication factor: {replication_factor or 'unavailable'}.",
                f"- system_traces.node_slow_log TTL: {ttl or 'unavailable'}.",
                "- The tool reads existing tracing/slow-query evidence and never enables tracing or logging.",
            ]
            section.extend(prerequisites)

            authenticator = settings.get("authenticator", "")
            authorizer = settings.get("authorizer", "")
            if not authenticator:
                section.append("- Authenticator: unavailable from system.config.")
            else:
                section.append(f"- Authenticator: {authenticator}" + (" (open authenticator)" if authenticator in _SCYLLA_OPEN_AUTH else "."))
            if authorizer in _SCYLLA_OPEN_AUTHORIZER:
                section.append("- Authorizer: AllowAllAuthorizer; server-side read-only is not enforced, although the client command/template allowlist remains active.")
            elif authorizer:
                section.append(f"- Authorizer: {authorizer}.")
            else:
                section.append("- Authorizer: unavailable from system.config.")

            if not trace_available:
                section.extend(
                    [
                        "- No system_traces.node_slow_log rows were read; prerequisite evidence is required.",
                        "- Read-only nodetool latency evidence is below and is node-local.",
                    ]
                )
            elif not aggregates:
                section.append(f"No node_slow_log entries >= {min_duration_ms}ms in the last {minutes} minutes were found in this bounded sample.")
            else:
                section.append(
                    f"{len(aggregates)} normalized statement groups >= {min_duration_ms}ms "
                    f"({len(selected)} rows; {unknown_time_rows} without parseable time) were found."
                )
                for index, aggregate in enumerate(aggregates[:limit], 1):
                    outlier = aggregate.p99_duration_ms >= aggregate.p50_duration_ms * 3 and aggregate.p50_duration_ms > 0
                    section.extend(
                        [
                            f"{index}. runs={aggregate.run_count}; total={aggregate.total_duration_ms:.1f}ms; "
                            f"p50={aggregate.p50_duration_ms:.1f}ms; p99={aggregate.p99_duration_ms:.1f}ms; "
                            f"max={aggregate.max_duration_ms:.1f}ms.",
                            f"   Keyspace/table: {(aggregate.keyspace + '.' + aggregate.table) if aggregate.keyspace else aggregate.table or 'unknown'}; "
                            f"coordinator={','.join(sorted(aggregate.coordinator_nodes)) or 'unknown'}; "
                            f"shard={','.join(sorted(aggregate.shards)) or 'unknown'}; "
                            f"consistency={','.join(sorted(aggregate.consistency_levels)) or 'unknown'}.",
                            f"   Range-scan-shaped queries: {aggregate.range_scan_count}; p99/p50 outlier: {'yes' if outlier else 'no'}.",
                            "   Normalized statement:",
                            "   ```cql",
                            f"   {aggregate.statement_shape}",
                            "   ```",
                        ]
                    )
            section.extend(["- Node-local latency evidence:", *histogram_evidence])
            section.append("- This is node-local evidence; other Scylla nodes may coordinate different traffic.")
            section.append("- All findings are advisory. No tracing, logging, configuration, data, or Kubernetes state was changed.")
            sections.append("\n".join(section))
        except Exception as exc:
            errors.append(f"{label}: {_scylladb_redacted_text(exc, 320)}")

    if not sections and errors:
        return _scylladb_tool_error(tool, "; ".join(errors), mode)
    report = ["ScyllaDB slow and expensive query analysis (advisory only):", "", *"\n\n".join(sections).splitlines()]
    if errors:
        report.extend(["Skipped pods/evidence errors:", *(f"- {error}" for error in errors), ""])
    report.append("No changes were made; this analysis is advisory only.")
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={
            "namespace": namespace,
            "pod": pod,
            "minutes": minutes,
            "min_duration_ms": min_duration_ms,
            "limit": limit,
        },
    )


def recommend_scylladb_data_model(
    namespace: str,
    pod: str,
    keyspace: str,
    table: Optional[str] = None,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
) -> str:
    """Give evidence-linked ScyllaDB schema/query-pattern advice without changing anything."""
    tool = "recommend_scylladb_data_model"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        namespace = _validate_scylladb_identifier(namespace, "namespace")
        if not str(pod or "").strip():
            raise ValueError("pod is required.")
        keyspace = _validate_scylladb_identifier(keyspace, "keyspace")
        table = _validate_scylladb_identifier(table, "table") if table else None
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, None)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB data-model analysis: {exc}", mode)

    if not pods:
        return _scylladb_tool_error(
            tool,
            "No matching ScyllaDB database node pod was found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )

    target_pod = pods[0]
    target_namespace = target_pod.metadata.namespace
    target_pod_name = target_pod.metadata.name
    label = f"{target_namespace}/{target_pod_name}"
    errors: list[str] = []
    try:
        local = _scylladb_local_metadata(target_namespace, target_pod_name, container=container)
        if local.get("error"):
            errors.append(f"{label}: local metadata unavailable: {local['error']}")
        snapshot, schema_errors = _scylladb_schema_snapshot(
            target_namespace,
            target_pod_name,
            keyspace,
            table,
            container=container,
        )
        errors.extend(f"{label}: {error}" for error in schema_errors)
        large_evidence, large_errors = _scylladb_large_evidence(
            target_namespace,
            target_pod_name,
            keyspace,
            table,
            container=container,
        )
        errors.extend(f"{label}: {error}" for error in large_errors)
        aggregates, slow_errors = _scylladb_slow_evidence(
            target_namespace,
            target_pod_name,
            container=container,
        )
        errors.extend(f"{label}: {error}" for error in slow_errors)
    except Exception as exc:
        return _scylladb_tool_error(
            tool,
            f"{label}: ScyllaDB metadata analysis failed: {_scylladb_redacted_text(exc, 320)}",
            mode,
        )

    tablestats: list[dict[str, str]] = []
    try:
        tablestats_output = _run_nodetool(
            target_namespace,
            target_pod_name,
            ["nodetool", "tablestats"],
            container,
            timeout_seconds=60,
        )
        tablestats = _scylladb_tablestats(tablestats_output)
        if not tablestats:
            errors.append(f"{label}: nodetool tablestats returned no parseable table block.")
    except Exception as exc:
        errors.append(f"{label}: nodetool tablestats unavailable: {_scylladb_redacted_text(exc, 200)}")

    table_rows = [
        (name, row)
        for name, row in snapshot["tables"].items()
        if str(row.get("keyspace_name", "")) == keyspace and (not table or name == table)
    ]
    if not table_rows:
        return _scylladb_tool_error(
            tool,
            f"{label}: no {keyspace}.{table or '*'} table metadata was readable; report the privilege/metadata gap instead of guessing.",
            mode,
        )

    # Rank by observed slow-query impact, then schema name for stable output.
    ordered = sorted(
        table_rows,
        key=lambda table_item: (
            -sum(
                aggregate.total_duration_ms
                for aggregate in aggregates
                if aggregate.keyspace == keyspace and aggregate.table == table_item[0]
            ),
            table_item[0],
        ),
    )
    histogram_targets = {name for name, _row in ordered[:_SCYLLA_HISTOGRAM_TABLES]}
    sections: list[str] = []
    local_text = ", ".join(
        f"{name}={local[name]}"
        for name in ("cluster_name", "datacenter", "rack", "release_version")
        if local.get(name)
    )
    section = [
        "### Node context",
        f"- Target: {label}",
        f"- Local evidence: {local_text or 'unavailable'}.",
        "- Schema reads target system_schema; large-partition evidence reads system.* diagnostic tables when available.",
        "- This is node-local evidence and does not prove cluster-wide behavior.",
    ]
    keyspace_rows = snapshot["keyspace_rows"]
    replication = keyspace_rows[0].get("replication") if keyspace_rows else None
    if replication is not None:
        section.append(f"- Keyspace replication metadata: {_scylladb_redacted_text(json.dumps(replication), 240)}.")
    else:
        section.append("- Keyspace replication metadata: unavailable (a privilege or schema gap is recorded in errors).")
    section.append("")

    schema_section = ["### Schema metadata (bounded)"]
    for table_name, row in ordered:
        columns = _scylladb_table_columns(snapshot["columns"], keyspace, table_name)
        partition_keys = _scylladb_partition_keys(columns)
        clustering = [row.get("column_name", "") for row in columns if str(row.get("kind", "")).lower() == "clustering"]
        indexes = [
            row
            for row in snapshot["indexes"]
            if str(row.get("keyspace_name", "")) == keyspace and str(row.get("table_name", "")) == table_name
        ]
        views = [
            row
            for row in snapshot["views"]
            if str(row.get("keyspace_name", "")) == keyspace and str(row.get("base_table_name", "")) == table_name
        ]
        options = row.get("options")
        schema_section.extend(
            [
                f"- {keyspace}.{table_name}: partition_key={', '.join(name for _, name in partition_keys) or 'unknown'}; "
                f"clustering={','.join(str(name) for name in clustering) or 'none'}; "
                f"compaction={_scylladb_compaction_class(options) or 'unavailable'}; "
                f"default_time_to_live={_scylladb_option_value(options, 'default_time_to_live') or 'unavailable'}; "
                f"indexes={len(indexes)}; views={len(views)}.",
            ]
        )
    section.extend(schema_section)
    section.append("")

    large_section = ["### Large partition/row/cell evidence"]
    if not any(large_evidence.values()):
        large_section.append(
            "- No matching large-partition/row/cell rows were returned in the bounded sample, or all source tables were unavailable (see errors)."
        )
    for name in ("large_partitions", "large_rows", "large_cells"):
        rows = large_evidence[name]
        if rows:
            large_section.append(f"- system.{name}: {len(rows)} matching row(s) in the bounded sample.")
    section.extend(large_section)
    section.append("")

    slow_section = ["### Slow-query correlation (bounded node-local sample)"]
    if not aggregates:
        slow_section.append("- system_traces.node_slow_log evidence was unavailable or had no qualifying recent rows.")
    for aggregate in aggregates:
        if aggregate.keyspace != keyspace or (table and aggregate.table != table):
            continue
        table_name = aggregate.table or "unknown"
        columns = _scylladb_table_columns(snapshot["columns"], keyspace, table_name)
        partition_keys = _scylladb_partition_keys(columns)
        _, findings = _scylladb_pattern_summary(aggregate, partition_keys)
        slow_section.extend(
            [
                f"- {table_name}: runs={aggregate.run_count}; total={aggregate.total_duration_ms:.1f}ms; p99={aggregate.p99_duration_ms:.1f}ms.",
                *(f"  - {finding}" for finding in findings),
            ]
        )
    if not any(item.keyspace == keyspace and (not table or item.table == table) for item in aggregates):
        slow_section.append("- No matching slow-query aggregate was found for the selected table(s) in this bounded sample.")
    section.extend(slow_section)
    section.append("")

    evidence_section = ["### Nodetool evidence"]
    histograms: dict[str, list[dict[str, float | str]]] = {}
    if not tablestats:
        evidence_section.append("- nodetool tablestats: unavailable or not parseable (see errors).")
    for table_name, _row in ordered:
        stats = _scylladb_matching_tablestats(tablestats, keyspace, table_name)
        if stats:
            selected_labels = [
                f"{name}={stats[name]}"
                for name in (
                    "number of partitions (estimate)",
                    "average partition size",
                    "maximum partition size",
                    "space used (live), total",
                )
                if name in stats
            ]
            evidence_section.append(f"- nodetool tablestats {keyspace}.{table_name}: {'; '.join(selected_labels) or 'labels unavailable'}.")
    for table_name in sorted(histogram_targets):
        try:
            output = _run_nodetool(
                target_namespace,
                target_pod_name,
                ["nodetool", "tablehistograms", f"{keyspace}.{table_name}"],
                container,
            )
            histogram = _parse_nodetool_histogram(output)
            histograms[table_name] = histogram
            evidence_section.append(
                f"- nodetool tablehistograms {keyspace}.{table_name}: {_scylladb_redacted_text(json.dumps(histogram), 400)}."
            )
        except Exception as exc:
            errors.append(
                f"{label}: nodetool tablehistograms {keyspace}.{table_name} unavailable: {_scylladb_redacted_text(exc, 200)}"
            )
    section.extend(evidence_section)
    section.append("")

    recommendation_section = ["### Evidence-linked advisory recommendations"]
    recommendation_count = 0
    for table_name, row in ordered:
        columns = _scylladb_table_columns(snapshot["columns"], keyspace, table_name)
        indexes = [
            row
            for row in snapshot["indexes"]
            if str(row.get("keyspace_name", "")) == keyspace and str(row.get("table_name", "")) == table_name
        ]
        views = [
            row
            for row in snapshot["views"]
            if str(row.get("keyspace_name", "")) == keyspace and str(row.get("base_table_name", "")) == table_name
        ]
        histogram = histograms.get(table_name, [])
        recommendations = _scylladb_data_model_recommendations(
            keyspace,
            table_name,
            table_row=row,
            columns=columns,
            indexes=indexes,
            views=views,
            large_evidence=large_evidence,
            histogram=histogram,
            tablestats=_scylladb_matching_tablestats(tablestats, keyspace, table_name),
            aggregates=aggregates,
            replication=replication,
        )
        if recommendations:
            recommendation_section.extend([f"#### {keyspace}.{table_name}", *recommendations[0].render()])
            for recommendation in recommendations[1:]:
                recommendation_section.extend(recommendation.render())
            recommendation_count += len(recommendations)
    if not recommendation_count:
        recommendation_section.append(
            "- No threshold-crossing recommendation was supported by the readable evidence. No change was applied."
        )
    section.extend(recommendation_section)
    section.append("")
    sections.append("\n".join(section))

    report = [
        "ScyllaDB data-model and query-pattern review (advisory only):",
        "",
        *"\n\n".join(sections).splitlines(),
    ]
    if errors:
        report.extend(["Evidence limitations and errors:", *(f"- {error}" for error in errors), ""])
    report.append("No changes were made; every finding and suggestion is advisory only. No change was applied.")
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={
            "keyspace": keyspace,
            "namespace": namespace,
            "pod": pod,
            "table": table,
            "tables_reviewed": len(table_rows),
            "recommendations": recommendation_count,
        },
    )
def get_scylladb_topology_report(
    namespace: Optional[str] = None,
    pod: Optional[str] = None,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
    label_selector: Optional[str] = None,
) -> str:
    """Report ScyllaDB topology, gossip, Raft/schema, tablets, and streaming evidence read-only."""
    tool = "get_scylladb_topology_report"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, label_selector)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB topology report: {exc}", mode)

    if not pods:
        return _scylladb_tool_error(
            tool,
            "No ScyllaDB database node pods found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )
    pods = sorted(pods, key=lambda item: (item.metadata.namespace, item.metadata.name))
    primary = pods[0]
    namespace_name = primary.metadata.namespace
    pod_name = primary.metadata.name
    label = f"{namespace_name}/{pod_name}"
    errors: list[str] = []
    status_output = ""
    describe_output = ""
    gossip_output = ""
    statusgossip_output = ""
    statusbinary_output = ""
    netstats_output = ""
    describering_output = ""
    try:
        status_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "status"], container)
        describe_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "describecluster"], container)
        gossip_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "gossipinfo"], container)
        statusgossip_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "statusgossip"], container)
        statusbinary_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "statusbinary"], container)
        netstats_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "netstats"], container)
    except Exception as exc:
        errors.append(f"{label}: nodetool topology evidence unavailable: {_scylladb_redacted_text(exc, 240)}")

    local = _scylladb_local_topology_metadata(namespace_name, pod_name, container=container)
    if local.get("error"):
        errors.append(f"{label}: system.local topology metadata unavailable: {local['error']}")
    peer_rows: list[dict[str, Any]] = []
    for template_id, source in (("scylladb_peers.v1", "system.peers"), ("scylladb_peers_v2.v1", "system.peers_v2")):
        try:
            rows, _ = _run_cql_template(
                namespace_name,
                pod_name,
                template_id,
                container=container,
                operation="scylladb_peer_metadata_read",
                request_timeout=60,
            )
            peer_rows.extend(rows)
            if not rows:
                errors.append(f"{label}: {source} returned no peer rows.")
        except Exception as exc:
            errors.append(f"{label}: {source} unavailable: {_scylladb_redacted_text(exc, 240)}")
    try:
        keyspace_rows, _ = _run_cql_template(
            namespace_name,
            pod_name,
            "scylladb_keyspaces.v1",
            container=container,
            operation="scylladb_replication_metadata_read",
            request_timeout=60,
        )
    except Exception as exc:
        keyspace_rows = []
        errors.append(f"{label}: system_schema.keyspaces unavailable: {_scylladb_redacted_text(exc, 240)}")

    nodes = _scylladb_status_nodes(status_output)
    gossip_nodes = _scylladb_status_nodes(statusgossip_output)
    release_versions = {str(row.get("release_version", "") or "") for row in peer_rows if str(row.get("release_version", "") or "")}
    if local.get("release_version"):
        release_versions.add(str(local["release_version"]))
    schema_versions = _scylladb_schema_versions(describe_output, [local, *peer_rows])
    now = datetime.now(timezone.utc)
    stale_gossip = _scylladb_gossip_staleness(gossip_output, now)

    down_nodes = [node for node in nodes if node["status"] == "down"]
    confirmed_down: set[str] = set()
    unconfirmed_down: set[str] = set()
    confirmations: list[str] = []
    confirmation_pod = next(
        (candidate for candidate in pods[1:] if candidate.metadata.name != pod_name),
        None,
    )
    if not confirmation_pod and namespace:
        try:
            other_pods = _scylladb_pod_candidates(v1, namespace, None, label_selector)
            confirmation_pod = next((candidate for candidate in other_pods if candidate.metadata.name != pod_name), None)
        except Exception as exc:
            errors.append(f"{label}: second-node confirmation unavailable: {_scylladb_redacted_text(exc, 160)}")
    if confirmation_pod:
        confirm_namespace = confirmation_pod.metadata.namespace
        confirm_pod = confirmation_pod.metadata.name
        confirm_label = f"{confirm_namespace}/{confirm_pod}"
        try:
            confirm_nodes = _scylladb_status_nodes(
                _run_nodetool(confirm_namespace, confirm_pod, ["nodetool", "status"], container)
            )
            confirmations.append(f"Second node checked: {confirm_label}.")
            for node in down_nodes:
                identity = str(node.get("host_id", "") or node.get("address", ""))
                same = next(
                    (
                        candidate
                        for candidate in confirm_nodes
                        if candidate.get("host_id") == node.get("host_id")
                        or candidate.get("address") == node.get("address")
                    ),
                    None,
                )
                if same and same.get("status") == "down":
                    confirmed_down.add(identity)
                elif same and same.get("status") == "up":
                    confirmations.append(f"Second node reports {identity} up; down status remains unconfirmed.")
                else:
                    unconfirmed_down.add(identity)
        except Exception as exc:
            errors.append(f"{confirm_label}: second-node confirmation unavailable: {_scylladb_redacted_text(exc, 240)}")
            for node in down_nodes:
                unconfirmed_down.add(str(node.get("host_id", "") or node.get("address", "")))
    else:
        for node in down_nodes:
            unconfirmed_down.add(str(node.get("host_id", "") or node.get("address", "")))
        confirmations.append("No second database node was available for down-node confirmation.")

    dc_groups: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for node in nodes:
        dc = str(node.get("datacenter", "") or "unknown")
        rack = str(node.get("rack", "") or "unknown")
        dc_groups.setdefault(dc, {}).setdefault(rack, []).append(node)
    token_counts: dict[str, int] = {}
    for node in nodes:
        number = _scylladb_number(node.get("tokens"))
        identity = str(node.get("host_id", "") or node.get("address", ""))
        if number is not None:
            token_counts[identity] = int(number)

    token_values = [value for value in token_counts.values() if value > 0]
    token_imbalance = bool(token_values) and len(token_values) > 1 and max(token_values) >= min(token_values) * 2
    keyspaces = [
        row for row in keyspace_rows if not str(row.get("keyspace_name", "")).startswith("system")
    ]
    table_target = ""
    for row in keyspaces:
        candidate = str(row.get("keyspace_name", "") or "")
        if candidate and _SCYLLA_IDENTIFIER_RE.fullmatch(candidate):
            table_target = candidate
            break
    if table_target:
        try:
            describering_output = _run_nodetool(
                namespace_name,
                pod_name,
                ["nodetool", "describering", table_target],
                container,
            )
        except Exception as exc:
            errors.append(f"{label}: nodetool describering {table_target} unavailable: {_scylladb_redacted_text(exc, 160)}")
    tablets = _scylladb_tablet_summary(describering_output)
    netstats = _scylladb_netstats_summary(netstats_output)
    replication_risks = _scylladb_replication_risks(nodes, keyspace_rows)
    replication_overview = _scylladb_replication_overview(nodes, keyspace_rows)

    try:
        namespaces = {item.metadata.namespace for item in pods}
        operator_resources, operator_errors = _scylladb_operator_topology(v1, namespace, namespaces)
        errors.extend(f"{error}" for error in operator_errors)
    except Exception as exc:
        operator_resources = []
        errors.append(f"{label}: ScyllaCluster CRD access unavailable: {_scylladb_redacted_text(exc, 160)}")

    kubernetes_dcs = {
        _scylladb_value(_scylladb_topology_hints(item), "datacenter")
        for item in pods
        if _scylladb_value(_scylladb_topology_hints(item), "datacenter")
    }
    kubernetes_racks = {
        _scylladb_value(_scylladb_topology_hints(item), "rack")
        for item in pods
        if _scylladb_value(_scylladb_topology_hints(item), "rack")
    }
    runtime_dcs = set(dc_groups)
    runtime_racks = {rack for racks in dc_groups.values() for rack in racks}
    label_mismatches: list[str] = []
    if pod is None and kubernetes_dcs and runtime_dcs and kubernetes_dcs != runtime_dcs:
        label_mismatches.append(f"datacenter labels={','.join(sorted(kubernetes_dcs))} vs runtime={','.join(sorted(runtime_dcs))}")
    if pod is None and kubernetes_racks and runtime_racks and kubernetes_racks != runtime_racks:
        label_mismatches.append(f"rack labels={','.join(sorted(kubernetes_racks))} vs runtime={','.join(sorted(runtime_racks))}")

    section = [
        f"### {label}",
        "- Evidence: nodetool status, describecluster, gossipinfo, statusgossip, statusbinary, netstats, "
        "and selected system.local/peers metadata. Each optional source is reported separately.",
    ]
    context = ", ".join(
        f"{name}={local[name]}"
        for name in ("cluster_name", "datacenter", "rack", "release_version", "host_id", "schema_version")
        if local.get(name)
    )
    if context:
        section.append(f"- Node context: {context}.")
    section.append(f"- Runtime node sample from the selected source: {len(nodes)}.")
    if nodes:
        section.append("- Nodes by datacenter and rack:")
        for dc in sorted(dc_groups):
            for rack in sorted(dc_groups[dc]):
                rack_nodes = dc_groups[dc][rack]
                section.append(f"  - DC={dc}; rack={rack}; nodes={len(rack_nodes)}.")
                for node in sorted(rack_nodes, key=lambda item: str(item.get("address", ""))):
                    section.append(
                        f"    - state={node['state']}; status={node['status']}; load={node['load']}; "
                        f"tokens={node['tokens']}; ownership={node['owns'] or 'unavailable'}; "
                        f"host_id={node['host_id']}."
                    )
    else:
        section.append("- No node rows were parsed; preserve the raw nodetool evidence gap rather than asserting topology.")
    down_text = ", ".join(sorted(confirmed_down | unconfirmed_down)) or "none"
    confirmed_text = ", ".join(sorted(confirmed_down)) or "none"
    if not down_nodes:
        section.append("- Down or partitioned nodes: none were parsed from the selected view; no down-node claim is asserted.")
    section.append(f"- Unreachable nodes: {down_text}; second-node-confirmed down: {confirmed_text}.")
    section.extend(f"- {text}" for text in confirmations)
    if unconfirmed_down:
        section.append("- Down or partitioned status was not confirmed from a second node and is not asserted.")
    if stale_gossip:
        section.append(f"- Gossip staleness older than {_SCYLLA_GOSSIP_STALE_SECONDS}s: {len(stale_gossip)} endpoint(s).")
        for item in stale_gossip[:10]:
            section.append(f"  - endpoint={item['endpoint']}; age_seconds={item['age_seconds']}.")
    else:
        section.append("- Gossip staleness: none above the threshold in the bounded view, or generation timing was unavailable.")
    section.append(
        f"- Schema agreement: {len(schema_versions)} schema_version(s); "
        + ("disagreement suspected" if len(schema_versions) > 1 else "agreement or unavailable")
        + "."
    )
    section.append(f"- Release versions observed: {', '.join(sorted(release_versions)) or 'unavailable'}; skew={'yes' if len(release_versions) > 1 else 'no'}.")
    section.append(f"- Token counts: {token_counts or 'unavailable'}; token imbalance={'yes' if token_imbalance else 'no'}.")
    if table_target:
        section.append(
            f"- Tablet placement from nodetool describering {table_target}: tablet_rows={tablets['tablet_rows']}; "
            f"owner_counts={tablets['owner_counts'] or 'unavailable'}."
        )
        if len(tablets["owner_counts"]) > 1:
            values = list(tablets["owner_counts"].values())
            if max(values) >= min(values) * 2:
                section.append("- Tablet placement imbalance suspected from bounded describering owner counts.")
    else:
        section.append("- Tablet placement: no non-system keyspace was available for a bounded describering sample.")
    if replication_risks:
        section.extend(["- Replication/rack risks:", *(f"  - {risk}" for risk in replication_risks[:10])])
    else:
        section.append("- Replication/rack comparison: no RF-vs-rack mismatch was supported by readable metadata.")
    section.extend(["- RF-versus-rack evidence:", *(f"  - {line}" for line in replication_overview[:12])])
    section.append(f"- Hinted-handoff and streaming evidence: {_scylladb_netstats_text(netstats)}.")
    section.append("- Native transport status: " + ("present in statusbinary output" if statusbinary_output.strip() else "unavailable") + ".")

    if operator_resources:
        desired_lines: list[str] = []
        desired_dcs: set[str] = set()
        desired_racks: set[str] = set()
        desired_total: Optional[int] = 0
        for resource in operator_resources:
            dc_parts = []
            for dc in resource["datacenters"]:
                rack_parts = ",".join(
                    f"{rack['name']}:{rack['members'] if rack['members'] is not None else 'unknown'}"
                    for rack in dc["racks"]
                )
                dc_parts.append(f"{dc['name']}={dc['replicas'] if dc['replicas'] is not None else 'unknown'}")
                if dc["name"]:
                    desired_dcs.add(dc["name"])
                for rack in dc["racks"]:
                    if rack["name"]:
                        desired_racks.add(rack["name"])
                if desired_total is not None and dc["replicas"] is not None:
                    desired_total += int(dc["replicas"])
                elif desired_total is not None and any(rack["members"] is not None for rack in dc["racks"]):
                    desired_total += sum(int(rack["members"]) for rack in dc["racks"] if rack["members"] is not None)
                elif desired_total is not None:
                    desired_total = None
            desired_lines.append(f"{resource['namespace']}/{resource['name']} ({resource['plural']}): {', '.join(dc_parts)}")
        section.extend(["- Operator CRD desired topology (hints, not runtime):", *(f"  - {line}" for line in desired_lines)])
        section.append(f"- Desired DC/rack set={','.join(sorted(desired_dcs | desired_racks)) or 'unavailable'}.")
        if desired_total is not None and desired_total != len(nodes):
            section.append(f"- Desired member total {desired_total} differs from parsed runtime node count {len(nodes)}.")
        if label_mismatches:
            section.extend(["- Kubernetes label/runtime mismatch:", *(f"  - {item}" for item in label_mismatches)])
        else:
            section.append("- Kubernetes label/runtime comparison: no mismatch was supported by readable hints.")
    else:
        section.append("- Operator CRD desired topology: unavailable; Kubernetes labels remain hints and are not authoritative.")

    if not gossip_output and not statusgossip_output:
        section.append("- Gossip-view limitation: neither gossipinfo nor statusgossip was readable; cluster-wide gossip cannot be asserted.")
    section.append(
        "- Fan-out assumption: runtime views are node-local. The report checks one primary and one confirmation node only; "
        "larger clusters can have stale or incomplete views."
    )
    if errors:
        section.extend(["Evidence errors:", *(f"- {error}" for error in errors)])
    section.append("- All findings are advisory. No topology, data, configuration, or Kubernetes state was changed.")
    report = [
        "ScyllaDB topology, gossip, Raft/schema, and tablets analysis (advisory only):",
        "",
        *section,
    ]
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={
            "namespace": namespace,
            "pod": pod,
            "selected_pod": label,
            "runtime_nodes": len(nodes),
            "confirmed_down_nodes": len(confirmed_down),
            "schema_version_count": len(schema_versions),
        },
    )


def _scylladb_remediation_id(category: str, title: str, evidence: tuple[str, ...]) -> str:
    digest = hashlib.sha256(
        f"{category}|{title}|{'|'.join(evidence)}".encode("utf-8")
    ).hexdigest()[:12]
    return f"scylladb-{category}-{digest}"


def _scylladb_remediation_card(
    category: str,
    title: str,
    severity: str,
    evidence: list[str] | tuple[str, ...],
    change: str,
    risk: str,
    approver: str,
    operator_command: str = "",
) -> ScyllaRemediationCard:
    linked = tuple(item for item in evidence if item)
    if not linked:
        linked = ("No triggering measurement was available.",)
    return ScyllaRemediationCard(
        id=_scylladb_remediation_id(category, title, linked),
        category=category,
        title=title,
        severity=severity,
        evidence=linked,
        change=change,
        risk=risk,
        approver=approver,
        operator_command=operator_command,
    )


def _scylladb_remediation_advice_category(advice: ScyllaDataModelAdvice) -> str:
    title = advice.title.lower()
    if any(token in title for token in ("allow filtering", "range reads", "paging/limits", "prepared statements")):
        return "query_pattern"
    return "data_model"


def _scylladb_remediation_data_model_cards(
    recommendations: list[ScyllaDataModelAdvice],
) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    for advice in recommendations:
        if advice.title.startswith("Confirm tablet mode assumptions"):
            continue
        category = _scylladb_remediation_advice_category(advice)
        cards.append(
            _scylladb_remediation_card(
                category,
                advice.title,
                advice.severity,
                advice.evidence,
                advice.change,
                f"{advice.risk} {advice.migration_cost}; {advice.recompaction_cost}",
                "Database owner and service owner",
            )
        )
    return cards


def _scylladb_remediation_query_cards(
    aggregates: list[ScyllaSlowQueryAggregate],
    columns: list[dict[str, Any]],
) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    partition_keys = _scylladb_partition_keys(columns)
    seen: set[str] = set()
    for aggregate in aggregates:
        patterns, findings = _scylladb_pattern_summary(aggregate, partition_keys)
        target = f"{aggregate.keyspace}.{aggregate.table}" if aggregate.keyspace else aggregate.table
        latency = (
            f"p50={aggregate.p50_duration_ms:.1f}ms; p99={aggregate.p99_duration_ms:.1f}ms; "
            f"runs={aggregate.run_count}; range_rows={aggregate.range_scan_count}."
        )
        for pattern, finding in zip(patterns, findings, strict=False):
            if pattern in seen or pattern in {"secondary_index_or_unbounded_scan"}:
                continue
            seen.add(pattern)
            if pattern == "allow_filtering":
                cards.append(
                    _scylladb_remediation_card(
                        "query_pattern",
                        "Replace ALLOW FILTERING reads",
                        "high",
                        (finding, latency),
                        "Model the predicate in a denormalized table or restrict the read to a full partition; let the operator review the access pattern first.",
                        "Denormalization adds storage and write amplification, while restricting the query may change caller behavior.",
                        "Database owner and service owner",
                        f"nodetool tablehistograms {target}" if target and "." in target else "",
                    )
                )
            elif pattern == "multi_partition_in":
                cards.append(
                    _scylladb_remediation_card(
                        "query_pattern",
                        "Bound multi-partition IN reads",
                        "medium",
                        (finding, latency),
                        "Reduce the IN list or use a query-specific lookup table; verify cardinality before changing the application.",
                        "Large IN lists fan out across partitions and can increase coordinator latency.",
                        "Service owner",
                    )
                )
            elif pattern == "range_scan":
                cards.append(
                    _scylladb_remediation_card(
                        "query_pattern",
                        "Anchor range reads",
                        "medium",
                        (finding, latency),
                        "Use a full partition key plus clustering bounds and explicit paging rather than open-ended predicates.",
                        "A changed scan shape can alter result order or omit data unless the application is migrated carefully.",
                        "Service owner",
                    )
                )
            elif pattern == "paging_or_limit_gap":
                cards.append(
                    _scylladb_remediation_card(
                        "query_pattern",
                        "Review paging and limits",
                        "medium",
                        (finding, latency),
                        "Set an explicit driver page size and iterate only as many pages as the caller consumes.",
                        "Very small pages add round trips; very large pages amplify latency and memory pressure.",
                        "Service owner",
                    )
                )
            elif pattern == "unprepared_statement":
                cards.append(
                    _scylladb_remediation_card(
                        "query_pattern",
                        "Use bound and prepared statements",
                        "medium",
                        (finding, latency),
                        "Move values into driver bound parameters and validate statement reuse across the client pool.",
                        "Driver statement caching and topology-aware routing must be validated before rolling out the client change.",
                        "Service owner",
                    )
                )
            elif pattern == "lwt":
                cards.append(
                    _scylladb_remediation_card(
                        "query_pattern",
                        "Review lightweight transactions",
                        "medium",
                        (finding, latency),
                        "Check contention and remove LWTs where a non-transactional or application-managed pattern is safe.",
                        "LWTs can add coordination latency and retries; semantics must be reviewed with the service owner.",
                        "Service owner",
                    )
                )
    return cards


def _scylladb_remediation_compaction_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    pending = _scylladb_number(evidence.get("pending_compactions"))
    active = _scylladb_number(evidence.get("active_compactions"))
    throughput = _scylladb_number(evidence.get("compaction_throughput"))
    ratios = [value for value in (evidence.get("history_ratios") or []) if value is not None and value > 0]
    if pending is not None and pending > _SCYLLA_REMEDIATION_PENDING_COMPACTIONS:
        cards.append(
            _scylladb_remediation_card(
                "compaction",
                "Review compaction backlog",
                "high" if pending > 50 else "medium",
                (f"nodetool compactionstats -H reported pending_compactions={pending:g}; active={active if active is not None else 'unknown'}.",),
                "Review disk headroom and compaction throughput with the operator before considering any concurrency change.",
                "Increasing compaction throughput can compete with application reads, writes, and repair work.",
                "Database owner",
                "nodetool compactionstats -H",
            )
        )
    if ratios and max(ratios) > _SCYLLA_REMEDIATION_COMPACTION_RATIO:
        cards.append(
            _scylladb_remediation_card(
                "compaction",
                "Review compaction amplification",
                "medium",
                (f"system.compaction_history/nodetool compactionhistory showed maximum bytes_in/bytes_out ratio={max(ratios):.2f}.",),
                "Correlate write churn and strategy suitability with the table owner; do not infer a strategy change from one bounded sample.",
                "A strategy or schema change can change read/write amplification and may require operator-controlled migration.",
                "Database owner",
            )
        )
    if throughput is not None and throughput == 0 and pending is not None and pending > 0:
        cards.append(
            _scylladb_remediation_card(
                "compaction",
                "Review disabled compaction throughput",
                "medium",
                (f"getcompactionthroughput reported {throughput:g} while pending_compactions={pending:g}.",),
                "Ask the operator whether this is an intentional maintenance setting and review restoring planned throughput.",
                "Restoring throughput increases background I/O and can affect latency during peak load.",
                "Database owner",
            )
        )
    return cards


def _scylladb_remediation_tombstone_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    tombstone = _scylladb_number(evidence.get("tombstone_evidence"))
    gc_grace = _scylladb_number(evidence.get("gc_grace_seconds"))
    if tombstone is not None and tombstone > 10_000:
        cards.append(
            _scylladb_remediation_card(
                "tombstones",
                "Review tombstone accumulation",
                "medium",
                (f"tablestats exposed a tombstone-related value of {tombstone:g} for the selected evidence.",),
                "Correlate deletes/TTL patterns and repair cadence with the table owner before changing data lifecycle settings.",
                "Changing TTL or compaction affects retention, read amplification, and anti-entropy work.",
                "Database owner and service owner",
            )
        )
    if gc_grace is not None and gc_grace > 86_400:
        cards.append(
            _scylladb_remediation_card(
                "tombstones",
                "Review GC grace versus repair cadence",
                "medium",
                (f"table options reported gc_grace_seconds={gc_grace:g}.",),
                "Verify completed repair cadence covers tombstone lifetime before evaluating a GC-grace change.",
                "Shortening GC grace without adequate repair can resurrect deleted data.",
                "Database owner",
            )
        )
    return cards


def _scylladb_remediation_repair_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    lines = list(evidence.get("repair_lines") or [])
    unhealthy = [
        line
        for line in lines
        if re.search(r"(?i)\b(failed|error|stopped|paused|unhealthy|aborted)\b", line)
    ]
    gc_grace = _scylladb_number(evidence.get("gc_grace_seconds"))
    tombstone = _scylladb_number(evidence.get("tombstone_evidence"))
    if unhealthy or ((gc_grace is not None and gc_grace > 86_400) and not lines):
        trigger = unhealthy[0] if unhealthy else "Scylla Manager repair views were unavailable while tombstone/GC-grace evidence was present."
        cards.append(
            _scylladb_remediation_card(
                "repair",
                "Review repair cadence",
                "medium",
                (f"Repair evidence: {_scylladb_redacted_text(trigger, 240)}.",),
                "Have the operator review Scylla Manager task history and repair cadence; the agent cannot create or change tasks.",
                "Repair timing and concurrency can affect network, disk, and application latency.",
                "Database owner",
            )
        )
    elif tombstone is not None and tombstone > 10_000:
        cards.append(
            _scylladb_remediation_card(
                "repair",
                "Verify repair coverage for tombstones",
                "low",
                ("A tombstone-related tablestats value was observed; inspect the repair evidence section for completed cadence.",),
                "Ask the operator to confirm repair coverage before considering TTL, GC-grace, or compaction changes.",
                "Repair increases cluster I/O and should not be initiated automatically by the agent.",
                "Database owner",
            )
        )
    return cards


def _scylladb_remediation_topology_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    nodes = list(evidence.get("nodes") or [])
    token_values = [
        int(_scylladb_number(node.get("tokens")))
        for node in nodes
        if _scylladb_number(node.get("tokens")) is not None and (_scylladb_number(node.get("tokens")) or 0) > 0
    ]
    if len(token_values) > 1 and max(token_values) >= min(token_values) * 2:
        cards.append(
            _scylladb_remediation_card(
                "topology",
                "Review token or tablet ownership balance",
                "medium",
                (f"Runtime topology evidence reported token counts from {min(token_values)} to {max(token_values)} across parsed nodes.",),
                "Confirm ownership placement with topology and tablet-mode evidence before planning any rebalancing operation.",
                "Ownership changes can trigger streaming and rebalancing I/O and should be operator-planned.",
                "Database owner",
            )
        )
    schema_versions = list(evidence.get("schema_versions") or [])
    if len(schema_versions) > 1:
        cards.append(
            _scylladb_remediation_card(
                "topology",
                "Investigate schema disagreement",
                "high",
                (f"Topology metadata exposed {len(schema_versions)} distinct schema_version value(s).",),
                "Have the operator compare node schema state and follow the platform's supported schema-agreement procedure.",
                "Topology and schema operations can affect availability and require careful, sequential execution.",
                "Database owner",
            )
        )
    stale_gossip = list(evidence.get("stale_gossip") or [])
    if stale_gossip:
        cards.append(
            _scylladb_remediation_card(
                "topology",
                "Review stale gossip evidence",
                "medium",
                (f"Gossip evidence showed {len(stale_gossip)} endpoint(s) older than {_SCYLLA_GOSSIP_STALE_SECONDS}s.",),
                "Confirm node and network health from at least one other node before changing topology or restarting workloads.",
                "Restart or topology changes without confirmation can worsen a transient failure.",
                "Database owner and platform owner",
            )
        )
    for risk in list(evidence.get("replication_risks") or []):
        cards.append(
            _scylladb_remediation_card(
                "topology",
                "Review replication and rack placement",
                "medium",
                (risk,),
                "Compare keyspace RF with DC/rack topology and obtain explicit approval before any RF or placement change.",
                "RF and placement changes affect availability, cost, consistency, and streaming load.",
                "Database owner",
            )
        )
    return cards


def _scylladb_remediation_shard_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    hot_shards = list(evidence.get("hot_reactor_shards") or [])
    if hot_shards:
        sample = ", ".join(
            f"shard={row.get('shard', row.get('shard_id', 'unknown'))}; utilization={row.get('utilization', row.get('cpu_utilization', row.get('busy_percent', row.get('value', 'unknown'))))}"
            for row in hot_shards[:3]
        )
        cards.append(
            _scylladb_remediation_card(
                "shard_balance",
                "Review hot shard utilization",
                "high",
                (f"system.scylla_reactor_utilization exposed {len(hot_shards)} shard(s) above {_SCYLLA_REMEDIATION_REACTOR_PERCENT:g}%; {sample}.",),
                "Correlate partition and client distribution before any operator-approved CPU, shard, or schema change.",
                "Changing resources or key placement can shift hotspots rather than eliminate them.",
                "Database owner and platform owner",
            )
        )
    quota_rows = list(evidence.get("scheduler_quota_violations") or [])
    if quota_rows:
        total = sum(_scylladb_number(row.get("task_quota_violations", row.get("quota_violations"))) or 0 for row in quota_rows)
        if total > 0:
            cards.append(
                _scylladb_remediation_card(
                    "shard_balance",
                    "Review scheduler-group pressure",
                    "medium",
                    (f"system.scylla_scheduler_groups showed task_quota_violations totaling {total:g} in the bounded sample.",),
                    "Correlate scheduler groups with workload before considering CPU/shard or scheduling changes.",
                    "Resource or scheduling changes can starve background work or user traffic if not validated.",
                    "Database owner and platform owner",
                )
            )
    return cards


def _scylladb_remediation_memory_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    allocation_failures = list(evidence.get("allocation_failure_rows") or [])
    if allocation_failures:
        cards.append(
            _scylladb_remediation_card(
                "memory",
                "Review memory allocation failures",
                "high",
                (f"system.scylla_memory exposed allocation-failure evidence in {len(allocation_failures)} bounded row(s).",),
                "Correlate workload, reserves, and Kubernetes memory envelope before any operator-approved resource change.",
                "Raising a limit can mask a workload issue and may move pressure to disk or other nodes.",
                "Database owner and platform owner",
            )
        )
    cache_hits = _scylladb_number(evidence.get("cache_hits"))
    cache_misses = _scylladb_number(evidence.get("cache_misses"))
    if cache_hits is not None and cache_misses is not None and cache_hits + cache_misses > 0:
        hit_rate = cache_hits / (cache_hits + cache_misses)
        if hit_rate < 0.5:
            cards.append(
                _scylladb_remediation_card(
                    "memory",
                    "Review low cache hit rate",
                    "medium",
                    (f"Readable cache virtual-table evidence reported hits={cache_hits:g}, misses={cache_misses:g}, hit_rate={hit_rate:.1%}.",),
                    "Correlate access pattern and working-set size with the table owner before considering memory or cache tuning.",
                    "Memory changes can affect other shards, node stability, and disk load.",
                    "Database owner",
                )
            )
    return cards


def _scylladb_remediation_storage_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    for row in list(evidence.get("disk_rows") or []):
        used = _scylladb_number(row.get("used_percent"))
        if used is not None and used > _SCYLLA_REMEDIATION_DISK_USED_PERCENT:
            cards.append(
                _scylladb_remediation_card(
                    "storage",
                    "Review disk pressure",
                    "high" if used > 90 else "medium",
                    (f"Read-only df evidence reported mount={row.get('mount', 'unknown')}; used_percent={used:g}.",),
                    "Review storage headroom, snapshots, compaction, and retention with the operator; do not delete or move data automatically.",
                    "Storage changes and deletions can affect backups, repair, compaction, and availability.",
                    "Database owner and platform owner",
                )
            )
    forgotten = list(evidence.get("forgotten_snapshots") or [])
    if forgotten:
        cards.append(
            _scylladb_remediation_card(
                "storage",
                "Review snapshot retention",
                "medium",
                (f"nodetool listsnapshots showed {len(forgotten)} undated non-empty snapshot row(s).",),
                "Have the operator confirm snapshot ownership and backup/retention policy before deleting anything.",
                "Snapshots can protect recovery; deleting them can eliminate a restore point.",
                "Database owner",
                "nodetool listsnapshots",
            )
        )
    return cards


def _scylladb_remediation_client_cards(evidence: Mapping[str, Any]) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    summaries = list(evidence.get("client_summaries") or [])
    missing = sum(summary.missing_shard_ids for summary in summaries)
    if missing:
        cards.append(
            _scylladb_remediation_card(
                "clients",
                "Review client shard awareness",
                "medium",
                (f"system.clients showed {missing} sampled connection(s) without shard_id metadata.",),
                "Validate shard-aware/token-aware driver routing and pool configuration in a staging environment first.",
                "Client changes can alter connection distribution, retries, and load balance.",
                "Service owner",
            )
        )
    shard_totals = [len(summary.shard_ids) for summary in summaries]
    if len(shard_totals) > 1 and max(shard_totals) >= max(2, min(shard_totals) * 3):
        cards.append(
            _scylladb_remediation_card(
                "clients",
                "Review shard connection balance",
                "medium",
                (f"Grouped client evidence had shard counts from {min(shard_totals)} to {max(shard_totals)}.",),
                "Review pool sizing and load-balancing policy with the service owner; keep one rolling change at a time.",
                "Connection changes can create retry storms or uneven shard load if applied without validation.",
                "Service owner",
            )
        )
    request_mix = dict(evidence.get("request_mix") or {})
    for label, category_title, change in (
        ("batch", "Review batch usage", "Use bounded per-partition batches only and move cross-partition coordination into the service where appropriate."),
        ("lwt", "Review LWT contention", "Identify contended keys and remove LWTs only after semantics are reviewed."),
        ("range_scan", "Review range-scan workload", "Bound scans by partition and clustering ranges with explicit paging."),
    ):
        count = request_mix.get(label, 0)
        if count:
            cards.append(
                _scylladb_remediation_card(
                    "clients",
                    category_title,
                    "medium",
                    (f"Bounded slow-log request mix included {count} row(s) with {label} shape.",),
                    change,
                    "Changing request shape can alter correctness, latency, and coordinator fan-out.",
                    "Service owner",
                )
            )
    for name, value in sorted(dict(evidence.get("overload_metrics") or {}).items()):
        cards.append(
            _scylladb_remediation_card(
                "clients",
                f"Review {name} counter",
                "medium",
                (f"system.metrics reported {name}={value:g}.",),
                "Correlate retries, timeouts, back-pressure, and workload sources before changing client or server settings.",
                "Timeout/retry changes can hide failures or amplify load during incidents.",
                "Service owner",
            )
        )
    return cards


def _scylladb_remediation_cards(
    evidence: Mapping[str, Any],
    evidence_errors: list[str],
) -> list[ScyllaRemediationCard]:
    cards: list[ScyllaRemediationCard] = []
    cards.extend(_scylladb_remediation_data_model_cards(list(evidence.get("data_model_advice") or [])))
    cards.extend(_scylladb_remediation_query_cards(list(evidence.get("slow_query_aggregates") or []), list(evidence.get("selected_columns") or [])))
    cards.extend(_scylladb_remediation_compaction_cards(dict(evidence.get("compaction") or {})))
    cards.extend(_scylladb_remediation_tombstone_cards(dict(evidence.get("compaction") or {})))
    cards.extend(_scylladb_remediation_repair_cards(dict(evidence.get("compaction") or {})))
    cards.extend(_scylladb_remediation_topology_cards(dict(evidence.get("topology") or {})))
    cards.extend(_scylladb_remediation_shard_cards(dict(evidence.get("resource") or {})))
    cards.extend(_scylladb_remediation_memory_cards(dict(evidence.get("resource") or {})))
    cards.extend(_scylladb_remediation_storage_cards(dict(evidence.get("resource") or {})))
    cards.extend(_scylladb_remediation_client_cards(dict(evidence.get("workload") or {})))
    return sorted(
        cards,
        key=lambda item: (_SCYLLA_REMEDIATION_CATEGORIES.index(item.category), item.title, item.id),
    )


def _scylladb_remediation_slow_queries(
    namespace: str,
    pod_name: str,
    *,
    container: Optional[str],
) -> tuple[list[ScyllaSlowQueryAggregate], list[str]]:
    return _scylladb_slow_evidence(namespace, pod_name, container=container)


def _scylladb_remediation_data_model(
    namespace: str,
    pod_name: str,
    keyspace: str,
    aggregates: list[ScyllaSlowQueryAggregate],
    *,
    container: Optional[str],
    errors: list[str],
) -> dict[str, Any]:
    """Correlate the existing bounded schema/large/nodetool data-model evidence."""
    if not keyspace:
        errors.append("data-model evidence unavailable: keyspace was not selected; no keyspace-wide scan was inferred.")
        return {"tables": [], "large_evidence": {}, "advice": []}
    try:
        snapshot, schema_errors = _scylladb_schema_snapshot(
            namespace,
            pod_name,
            keyspace,
            None,
            container=container,
        )
        errors.extend(f"data-model {error}" for error in schema_errors)
        large_evidence, large_errors = _scylladb_large_evidence(
            namespace,
            pod_name,
            keyspace,
            None,
            container=container,
        )
        errors.extend(f"data-model {error}" for error in large_errors)
        tablestats: list[dict[str, str]] = []
        try:
            tablestats_output = _run_nodetool(
                namespace,
                pod_name,
                ["nodetool", "tablestats"],
                container,
                timeout_seconds=60,
            )
            tablestats = _scylladb_tablestats(tablestats_output)
            if not tablestats:
                errors.append("data-model: nodetool tablestats returned no parseable table block.")
        except Exception as exc:
            errors.append(f"data-model: nodetool tablestats unavailable: {_scylladb_redacted_text(exc, 200)}")

        try:
            keyspace_rows, _ = _run_cql_template(
                namespace,
                pod_name,
                "scylladb_schema_keyspace.v1",
                {"keyspace": keyspace},
                container=container,
                operation="scylladb_replication_metadata_read",
            )
            replication = keyspace_rows[0].get("replication") if keyspace_rows else None
        except Exception as exc:
            replication = None
            errors.append(f"data-model: keyspace replication metadata unavailable: {_scylladb_redacted_text(exc, 200)}")

        table_rows = [
            (name, row)
            for name, row in snapshot["tables"].items()
            if str(row.get("keyspace_name", "")) == keyspace
        ]
        ordered = sorted(
            table_rows,
            key=lambda item: (
                -sum(
                    aggregate.total_duration_ms
                    for aggregate in aggregates
                    if aggregate.keyspace == keyspace and aggregate.table == item[0]
                ),
                item[0],
            ),
        )
        histogram_targets = {name for name, _row in ordered[:_SCYLLA_HISTOGRAM_TABLES]}
        advice: list[ScyllaDataModelAdvice] = []
        columns: list[dict[str, Any]] = []
        for table_name, table_row in ordered:
            table_columns = _scylladb_table_columns(snapshot["columns"], keyspace, table_name)
            columns.extend(table_columns)
            indexes = [
                row
                for row in snapshot["indexes"]
                if str(row.get("keyspace_name", "")) == keyspace and str(row.get("table_name", "")) == table_name
            ]
            views = [
                row
                for row in snapshot["views"]
                if str(row.get("keyspace_name", "")) == keyspace and str(row.get("base_table_name", "")) == table_name
            ]
            table_large = {
                name: [
                    row
                    for row in rows
                    if str(row.get("table_name", "")) == table_name
                ]
                for name, rows in large_evidence.items()
            }
            histogram: list[dict[str, float | str]] = []
            if table_name in histogram_targets:
                try:
                    histogram_output = _run_nodetool(
                        namespace,
                        pod_name,
                        ["nodetool", "tablehistograms", f"{keyspace}.{table_name}"],
                        container,
                        timeout_seconds=60,
                    )
                    histogram = _parse_nodetool_histogram(histogram_output)
                except Exception as exc:
                    errors.append(
                        f"data-model: nodetool tablehistograms {keyspace}.{table_name} unavailable: "
                        f"{_scylladb_redacted_text(exc, 200)}"
                    )
            advice.extend(
                _scylladb_data_model_recommendations(
                    keyspace,
                    table_name,
                    table_row=table_row,
                    columns=table_columns,
                    indexes=indexes,
                    views=views,
                    large_evidence=table_large,
                    histogram=histogram,
                    tablestats=_scylladb_matching_tablestats(tablestats, keyspace, table_name),
                    aggregates=aggregates,
                    replication=replication,
                )
            )
        selected_columns = [
            row
            for aggregate in aggregates
            if aggregate.keyspace == keyspace
            for row in _scylladb_table_columns(snapshot["columns"], keyspace, aggregate.table)
        ]
        return {
            "tables": ordered,
            "large_evidence": large_evidence,
            "tablestats": tablestats,
            "advice": advice,
            "columns": selected_columns,
            "replication": replication,
        }
    except Exception as exc:
        errors.append(f"data-model evidence unavailable: {_scylladb_redacted_text(exc, 240)}")
        return {"tables": [], "large_evidence": {}, "advice": [], "columns": []}


def _scylladb_remediation_compaction(
    namespace: str,
    pod_name: str,
    keyspace: str,
    table: str,
    *,
    container: Optional[str],
    errors: list[str],
) -> dict[str, Any]:
    label = f"{namespace}/{pod_name}"
    result: dict[str, Any] = {"tablestats": {}, "repair_lines": [], "snapshot_rows": []}
    try:
        compstats_output = _scylladb_collect_command_evidence(
            namespace,
            pod_name,
            ["nodetool", "compactionstats", "-H"],
            container=container,
            label=label,
            errors=errors,
        )
        active, pending = _scylladb_parse_compactionstats(compstats_output)
        result["active_compactions"] = active
        result["pending_compactions"] = pending
        result["compactionstats_rows"] = _scylladb_evidence_rows(compstats_output, 20)
    except Exception as exc:
        errors.append(f"{label}: compaction evidence unavailable: {_scylladb_redacted_text(exc, 200)}")
    try:
        throughput_output = _scylladb_collect_command_evidence(
            namespace,
            pod_name,
            ["nodetool", "getcompactionthroughput"],
            container=container,
            label=label,
            errors=errors,
        )
        result["compaction_throughput"] = _scylladb_number(throughput_output.strip())
    except Exception as exc:
        errors.append(f"{label}: compaction throughput unavailable: {_scylladb_redacted_text(exc, 200)}")
    try:
        history_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_compaction_history.v1",
            container=container,
            operation="scylladb_compaction_history_read",
        )
        result["history_rows"] = history_rows[:20]
        result["history_ratios"] = [
            _scylladb_number(row.get("bytes_in")) / _scylladb_number(row.get("bytes_out"))
            for row in history_rows[:20]
            if _scylladb_number(row.get("bytes_out")) and _scylladb_number(row.get("bytes_in")) is not None
        ]
    except Exception as exc:
        errors.append(f"{label}: system.compaction_history unavailable: {_scylladb_redacted_text(exc, 200)}")
    repair_lines, repair_errors = _scylladb_repair_evidence(namespace, container)
    result["repair_lines"] = repair_lines
    errors.extend(f"{label}: {error}" for error in repair_errors)
    try:
        snapshot_output = _scylladb_collect_command_evidence(
            namespace,
            pod_name,
            ["nodetool", "listsnapshots"],
            container=container,
            label=label,
            errors=errors,
        )
        snapshot_rows = _scylladb_parse_snapshots(snapshot_output)
        result["snapshot_rows"] = snapshot_rows
        result["forgotten_snapshots"] = [
            row for row in snapshot_rows if not row["created_at"] and row["size"] not in {"0", "0B"}
        ]
    except Exception as exc:
        errors.append(f"{label}: snapshot evidence unavailable: {_scylladb_redacted_text(exc, 200)}")
    if keyspace and table:
        try:
            tablestats_output = _scylladb_collect_command_evidence(
                namespace,
                pod_name,
                ["nodetool", "tablestats", f"{keyspace}.{table}"],
                container=container,
                label=label,
                errors=errors,
            )
            result["tablestats"] = _scylladb_parse_tablestats(tablestats_output, keyspace, table)
        except Exception as exc:
            errors.append(f"{label}: tablestats unavailable: {_scylladb_redacted_text(exc, 200)}")
        try:
            table_rows, _ = _run_cql_template(
                namespace,
                pod_name,
                "scylladb_table_options.v1",
                {"keyspace": keyspace, "table": table},
                container=container,
                operation="scylladb_table_metadata_read",
            )
            table_metadata = table_rows[0] if table_rows else {}
            result["table_options"] = table_metadata
            result["gc_grace_seconds"] = _scylladb_option_value(table_metadata.get("options"), "gc_grace_seconds")
            result["compaction_strategy"] = _scylladb_option_value(table_metadata.get("compaction"), "class")
        except Exception as exc:
            errors.append(f"{label}: table options unavailable: {_scylladb_redacted_text(exc, 200)}")
    return result


def _scylladb_remediation_resource(
    pod_item: Any,
    namespace: str,
    pod_name: str,
    keyspace: str,
    table: str,
    include_partition_sampling: bool,
    *,
    v1: Any,
    container: Optional[str],
    errors: list[str],
) -> dict[str, Any]:
    label = f"{namespace}/{pod_name}"
    tuning_lines, tuning_evidence = _scylladb_container_tuning(pod_item)
    disk_lines, disk_errors = _scylladb_disk_evidence(
        pod_item,
        v1,
        namespace,
        pod_name,
        container=container,
    )
    errors.extend(f"{label}: {error}" for error in disk_errors)
    disk_rows: list[dict[str, Any]] = []
    for line in disk_lines:
        if not line.startswith("- Disk "):
            continue
        mount_match = re.search(r"- Disk ([^:]+):", line)
        percent_match = re.search(r"(?i)used_percent=([\d.]+)", line)
        if mount_match and percent_match:
            disk_rows.append({"mount": mount_match.group(1), "used_percent": percent_match.group(1)})
    try:
        info_output = _scylladb_collect_command_evidence(
            namespace,
            pod_name,
            ["nodetool", "info"],
            container=container,
            label=label,
            errors=errors,
        )
        info_evidence = _scylladb_evidence_rows(info_output, 12)
    except Exception as exc:
        info_evidence = []
        errors.append(f"{label}: nodetool info unavailable: {_scylladb_redacted_text(exc, 200)}")
    templates = {
        "memory": "scylladb_memory.v1",
        "io_queue": "scylladb_io_queue.v1",
        "scheduler": "scylladb_scheduler_groups.v1",
        "reactor": "scylladb_reactor_utilization.v1",
        "cache": "scylladb_cache_stats.v1",
    }
    virtual: dict[str, list[dict[str, Any]]] = {}
    for name, template_id in templates.items():
        try:
            virtual[name], _ = _run_cql_template(
                namespace,
                pod_name,
                template_id,
                container=container,
                operation=f"scylladb_{name}_read",
            )
        except Exception as exc:
            virtual[name] = []
            errors.append(f"{label}: {name} virtual evidence unavailable: {_scylladb_redacted_text(exc, 200)}")
    large_rows, large_errors = _scylladb_partition_rows(
        namespace,
        pod_name,
        keyspace,
        table,
        container=container,
    )
    errors.extend(f"{label}: {error}" for error in large_errors)
    partition_sample: list[dict[str, Any]] = []
    if include_partition_sampling and keyspace and table:
        try:
            output = _run_nodetool(
                namespace,
                pod_name,
                [
                    "nodetool",
                    "toppartitions",
                    f"--duration={_SCYLLA_REMEDIATION_PARTITION_SECONDS * 1000}",
                    keyspace,
                    table,
                ],
                container,
                timeout_seconds=_SCYLLA_REMEDIATION_PARTITION_SECONDS + 10,
            )
            partition_sample = _scylladb_evidence_rows(output, 20)
            for row in partition_sample:
                raw_key = row.pop("field_0", row.pop("partition", ""))
                row["partition_key_hash"] = _scylladb_hash_partition_key(raw_key)
        except Exception as exc:
            errors.append(f"{label}: nodetool toppartitions unavailable: {_scylladb_redacted_text(exc, 200)}")
    elif not include_partition_sampling:
        errors.append(f"{label}: partition sampling was disabled by request; hot-partition sampling is unavailable.")
    else:
        errors.append(f"{label}: nodetool toppartitions was not requested; a validated keyspace.table target is required.")
    hot_shards = [
        row
        for row in virtual["reactor"]
        if any(
            _scylladb_number(row.get(name)) is not None
            and (_scylladb_number(row.get(name)) or 0) > _SCYLLA_REMEDIATION_REACTOR_PERCENT
            for name in ("utilization", "cpu_utilization", "utilization_percent", "busy_percent", "value")
        )
    ]
    scheduler_rows = virtual["scheduler"]
    cache_hits = sum(_scylladb_number(row.get("hits")) or 0 for row in virtual["cache"])
    cache_misses = sum(_scylladb_number(row.get("misses")) or 0 for row in virtual["cache"])
    return {
        "tuning_evidence": tuning_evidence,
        "tuning_lines": tuning_lines,
        "disk_rows": disk_rows,
        "info_evidence": info_evidence,
        "virtual": virtual,
        "large_rows": large_rows,
        "partition_sample": partition_sample,
        "partition_duration_seconds": _SCYLLA_REMEDIATION_PARTITION_SECONDS if partition_sample else None,
        "hot_reactor_shards": hot_shards,
        "scheduler_quota_violations": scheduler_rows,
        "allocation_failure_rows": [
            row
            for row in virtual["memory"]
            if any(str(row.get(name, "")).lower() not in {"", "0", "false"} for name in ("allocation_failure", "alloc_fail"))
        ],
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
    }


def _scylladb_remediation_topology(
    namespace: str,
    pod_name: str,
    *,
    v1: Any,
    container: Optional[str],
    errors: list[str],
) -> dict[str, Any]:
    label = f"{namespace}/{pod_name}"
    outputs: dict[str, str] = {}
    for command in ("status", "describecluster", "gossipinfo", "statusgossip", "statusbinary", "netstats"):
        try:
            outputs[command] = _run_nodetool(
                namespace,
                pod_name,
                ["nodetool", command],
                container,
                timeout_seconds=60,
            )
        except Exception as exc:
            errors.append(f"{label}: nodetool {command} unavailable: {_scylladb_redacted_text(exc, 200)}")
    local = _scylladb_local_topology_metadata(namespace, pod_name, container=container)
    if local.get("error"):
        errors.append(f"{label}: system.local topology metadata unavailable: {local['error']}")
    peer_rows: list[dict[str, Any]] = []
    for template_id, source in (("scylladb_peers.v1", "system.peers"), ("scylladb_peers_v2.v1", "system.peers_v2")):
        try:
            rows, _ = _run_cql_template(
                namespace,
                pod_name,
                template_id,
                container=container,
                operation="scylladb_peer_metadata_read",
                request_timeout=60,
            )
            peer_rows.extend(rows)
            if not rows:
                errors.append(f"{label}: {source} returned no peer rows.")
        except Exception as exc:
            errors.append(f"{label}: {source} unavailable: {_scylladb_redacted_text(exc, 200)}")
    try:
        keyspace_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_keyspaces.v1",
            container=container,
            operation="scylladb_replication_metadata_read",
            request_timeout=60,
        )
    except Exception as exc:
        keyspace_rows = []
        errors.append(f"{label}: system_schema.keyspaces unavailable: {_scylladb_redacted_text(exc, 200)}")
    nodes = _scylladb_status_nodes(outputs.get("status", ""))
    stale_gossip = _scylladb_gossip_staleness(outputs.get("gossipinfo", ""), datetime.now(timezone.utc))
    schema_versions = _scylladb_schema_versions(outputs.get("describecluster", ""), [local, *peer_rows])
    try:
        namespaces = {str(item.metadata.namespace) for item in _scylladb_pod_candidates(v1, None, None, None)}
        operator_resources, operator_errors = _scylladb_operator_topology(v1, namespace, namespaces)
        errors.extend(operator_errors)
    except Exception as exc:
        operator_resources = []
        errors.append(f"{label}: ScyllaCluster CRD access unavailable: {_scylladb_redacted_text(exc, 160)}")
    return {
        "nodes": nodes,
        "schema_versions": sorted(schema_versions),
        "stale_gossip": stale_gossip,
        "replication_risks": _scylladb_replication_risks(nodes, keyspace_rows),
        "netstats": _scylladb_netstats_summary(outputs.get("netstats", "")),
        "local": local,
        "peer_rows": peer_rows,
        "keyspace_rows": keyspace_rows,
        "operator_resources": operator_resources,
    }


def _scylladb_remediation_workload(
    namespace: str,
    pod_name: str,
    *,
    container: Optional[str],
    errors: list[str],
) -> dict[str, Any]:
    label = f"{namespace}/{pod_name}"
    client_rows: list[dict[str, Any]] = []
    metric_rows: list[dict[str, Any]] = []
    slow_rows: list[dict[str, Any]] = []
    try:
        client_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_clients.v1",
            container=container,
            operation="scylladb_clients_read",
            request_timeout=60,
        )
    except Exception as exc:
        errors.append(f"{label}: system.clients unavailable: {_scylladb_redacted_text(exc, 200)}")
    try:
        metric_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_workload_metrics.v1",
            container=container,
            operation="scylladb_metrics_read",
            request_timeout=60,
        )
    except Exception as exc:
        errors.append(f"{label}: selected system.metrics unavailable: {_scylladb_redacted_text(exc, 200)}")
    try:
        slow_rows, _ = _run_cql_template(
            namespace,
            pod_name,
            "scylladb_node_slow_log.v1",
            {"limit": _SCYLLA_TRACE_ROW_LIMIT},
            container=container,
            operation="scylladb_slow_log_read",
            request_timeout=60,
        )
    except Exception as exc:
        errors.append(f"{label}: system_traces.node_slow_log unavailable: {_scylladb_redacted_text(exc, 200)}")
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=60)
    selected_rows = [
        row
        for row in slow_rows
        if _scylladb_timestamp(row.get("started_at")) is None
        or (_scylladb_timestamp(row.get("started_at")) or cutoff) >= cutoff
    ]
    summaries = _scylladb_client_summaries(client_rows)
    metrics = _scylladb_metrics_map(metric_rows)
    return {
        "client_rows": client_rows,
        "client_summaries": summaries,
        "metrics": metrics,
        "overload_metrics": {
            name: value
            for name, value in metrics.items()
            if any(token in name.lower() for token in ("timeout", "unavailable", "blocked", "shed", "overload"))
            and value > 0
        },
        "slow_rows": slow_rows,
        "request_mix": _scylladb_request_mix(selected_rows),
    }



def get_scylladb_workload_report(
    namespace: Optional[str] = None,
    pod: Optional[str] = None,
    minutes: int = 60,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
    label_selector: Optional[str] = None,
) -> str:
    """Report bounded ScyllaDB clients, scheduler pressure, and request/error evidence read-only."""
    tool = "get_scylladb_workload_report"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        try:
            minutes = int(minutes)
        except (TypeError, ValueError) as exc:
            raise ValueError("minutes must be an integer.") from exc
        minutes = max(1, min(_SCYLLA_MAX_MINUTES, minutes))
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, label_selector)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB workload report: {exc}", mode)

    if not pods:
        return _scylladb_tool_error(
            tool,
            "No ScyllaDB database node pods found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )
    pods = sorted(pods, key=lambda item: (item.metadata.namespace, item.metadata.name))[:_SCYLLA_WORKLOAD_POD_LIMIT]
    sections: list[str] = []
    errors: list[str] = []
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    for pod_item in pods:
        namespace_name = pod_item.metadata.namespace
        pod_name = pod_item.metadata.name
        label = f"{namespace_name}/{pod_name}"
        try:
            client_rows: list[dict[str, Any]] = []
            metric_rows: list[dict[str, Any]] = []
            slow_rows: list[dict[str, Any]] = []
            try:
                client_rows, _ = _run_cql_template(
                    namespace_name,
                    pod_name,
                    "scylladb_clients.v1",
                    container=container,
                    operation="scylladb_clients_read",
                    request_timeout=60,
                )
            except Exception as exc:
                errors.append(f"{label}: system.clients unavailable: {_scylladb_redacted_text(exc, 240)}")
            try:
                metric_rows, _ = _run_cql_template(
                    namespace_name,
                    pod_name,
                    "scylladb_workload_metrics.v1",
                    container=container,
                    operation="scylladb_metrics_read",
                    request_timeout=60,
                )
            except Exception as exc:
                errors.append(f"{label}: selected system.metrics unavailable: {_scylladb_redacted_text(exc, 240)}")
            try:
                slow_rows, _ = _run_cql_template(
                    namespace_name,
                    pod_name,
                    "scylladb_node_slow_log.v1",
                    {"limit": _SCYLLA_TRACE_ROW_LIMIT},
                    container=container,
                    operation="scylladb_slow_log_read",
                    request_timeout=60,
                )
            except Exception as exc:
                errors.append(f"{label}: system_traces.node_slow_log unavailable: {_scylladb_redacted_text(exc, 240)}")
            selected_rows = []
            unknown_time_rows = 0
            for row in slow_rows:
                started_at = _scylladb_timestamp(row.get("started_at"))
                if started_at is None:
                    unknown_time_rows += 1
                elif started_at < cutoff:
                    continue
                selected_rows.append(row)

            summaries = _scylladb_client_summaries(client_rows)
            metrics = _scylladb_metrics_map(metric_rows)
            nodetool_counts: dict[str, float] = {}
            try:
                info_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "info"], container)
                nodetool_counts.update(
                    _scylladb_nodetool_counts(info_output, ("Exception count", "Pending tasks", "Blocked memory current"))
                )
            except Exception as exc:
                errors.append(f"{label}: nodetool info unavailable: {_scylladb_redacted_text(exc, 240)}")
            try:
                proxy_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "proxyhistograms"], container)
                proxy_evidence = _parse_nodetool_histogram(proxy_output)
            except Exception as exc:
                proxy_evidence = []
                errors.append(f"{label}: nodetool proxyhistograms unavailable: {_scylladb_redacted_text(exc, 240)}")
            try:
                compaction_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "compactionstats", "-H"], container)
                compaction_tasks = _scylladb_nodetool_counts(compaction_output, ("Pending compactions", "Active compactions"))
            except Exception as exc:
                compaction_tasks = {}
                errors.append(f"{label}: nodetool compactionstats unavailable: {_scylladb_redacted_text(exc, 240)}")
            try:
                netstats_output = _run_nodetool(namespace_name, pod_name, ["nodetool", "netstats"], container)
                netstats = _scylladb_netstats_summary(netstats_output)
            except Exception as exc:
                netstats = {"hints_in_transit_bytes": None, "streaming_activity_lines": 0}
                errors.append(f"{label}: nodetool netstats unavailable: {_scylladb_redacted_text(exc, 240)}")
            request_mix = _scylladb_request_mix(selected_rows)
            recommendations = _scylladb_workload_recommendations(summaries, metrics, nodetool_counts, request_mix, netstats)

            section = [
                f"### {label}",
                f"- Window: last {minutes} minute(s); slow-log sample is bounded at {_SCYLLA_TRACE_ROW_LIMIT} rows.",
                "- Evidence: system.clients, selected system.metrics, existing system_traces.node_slow_log, "
                "and nodetool info/proxyhistograms/compactionstats/netstats. Each source is optional and node-local.",
                f"- Client connection sample: {len(client_rows)} row(s); driver summary groups: {len(summaries)}.",
            ]
            for summary in summaries[:10]:
                section.append(
                    f"  - driver={summary.driver_name}; version={summary.driver_version}; type={summary.client_type}; "
                    f"stage={summary.connection_stage}; protocol={summary.protocol_version}; TLS={summary.ssl_enabled}; "
                    f"user={summary.username_hash}; "
                    f"connections={summary.connection_count}; shards={','.join(sorted(summary.shard_ids)) or 'missing'}; "
                    f"missing_shard_rows={summary.missing_shard_ids}."
                )
            if not summaries:
                section.append("  - No readable client rows; do not infer connection health.")
            metrics_text = ", ".join(f"{name}={value:g}" for name, value in sorted(metrics.items())) or "unavailable"
            nodetool_text = ", ".join(f"{name}={value:g}" for name, value in sorted(nodetool_counts.items())) or "unavailable"
            compaction_text = ", ".join(f"{name}={value:g}" for name, value in sorted(compaction_tasks.items())) or "unavailable"
            section.append(f"- Coordinator/overload/error counters: {metrics_text}.")
            section.append(f"- nodetool node-local counts: {nodetool_text}.")
            section.append(f"- Background compaction counts: {compaction_text}.")
            section.append(f"- Request mix in bounded slow-log sample: {request_mix}.")
            section.append(f"- Proxy latency percentile evidence: {proxy_evidence or 'unavailable'}.")
            section.append(f"- Hinted-handoff/streaming snapshot: {_scylladb_netstats_text(netstats)}.")
            if slow_rows:
                section.append(
                    f"- Slow-log rows retained in the bounded sample: {len(slow_rows)}; "
                    f"in-window rows={len(selected_rows)}; rows without parseable time={unknown_time_rows}."
                )
            else:
                section.append("- No system_traces.node_slow_log rows were read; request-mix and error inference is not available.")
            section.append(
                "- Client identifiers, client addresses, usernames, credentials, and application rows are not collected or echoed."
            )
            if recommendations:
                section.extend(["Evidence-linked advisory recommendations:", *recommendations])
            else:
                section.append("No workload recommendation is supported by this node's evidence.")
            section.append("- This is node-local evidence; other Scylla nodes may coordinate different traffic.")
            section.append("- All findings are advisory. No client, scheduling, retry, configuration, data, or Kubernetes state was changed.")
            sections.append("\n".join(section))
        except Exception as exc:
            errors.append(f"{label}: {_scylladb_redacted_text(exc, 320)}")

    if not sections and errors:
        return _scylladb_tool_error(tool, "; ".join(errors), mode)
    report = [
        f"ScyllaDB workload, clients, and errors analysis for up to {_SCYLLA_WORKLOAD_POD_LIMIT} node(s) (advisory only):",
        "",
        *"\n\n".join(sections).splitlines(),
    ]
    if errors:
        report.extend(["Skipped pods/evidence errors:", *(f"- {error}" for error in errors), ""])
    report.append("No changes were made; this analysis is advisory only.")
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={
            "namespace": namespace,
            "pod": pod,
            "minutes": minutes,
            "pods_examined": len(pods),
        },
    )


def get_scylladb_remediation_recommendations(
    namespace: str,
    pod: str,
    keyspace: Optional[str] = None,
    include_partition_sampling: bool = True,
    output_mode: str = "human",
) -> str:
    """Correlate existing ScyllaDB diagnostics into advisory remediation cards."""
    tool = "get_scylladb_remediation_recommendations"
    mode = "human"
    try:
        mode = _scylladb_output_mode(output_mode)
        if not str(namespace or "").strip() or not str(pod or "").strip():
            raise ValueError("namespace and pod are required for ScyllaDB remediation correlation.")
        if keyspace:
            keyspace = _validate_scylladb_identifier(keyspace, "keyspace")
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, str(namespace), str(pod), None)
    except Exception as exc:
        return _scylladb_tool_error(
            tool,
            f"Error preparing ScyllaDB remediation recommendations: {exc}",
            mode,
        )
    if not pods:
        return _scylladb_tool_error(
            tool,
            "No matching ScyllaDB database node pod was found. Use find_database_pods with 'scylladb' to confirm labels.",
            mode,
        )

    pod_item = pods[0]
    target_namespace = str(getattr(getattr(pod_item, "metadata", None), "namespace", "") or namespace)
    target_pod = str(getattr(getattr(pod_item, "metadata", None), "name", "") or pod)
    label = f"{target_namespace}/{target_pod}"
    errors: list[str] = []
    evidence: dict[str, Any] = {"selected_pod": label, "partition_sampling_requested": bool(include_partition_sampling)}
    data_model: dict[str, Any] = {"tables": [], "large_evidence": {}, "advice": [], "columns": []}
    compaction: dict[str, Any] = {}
    resource: dict[str, Any] = {}
    topology: dict[str, Any] = {}
    workload: dict[str, Any] = {}
    try:
        aggregates, slow_errors = _scylladb_remediation_slow_queries(
            target_namespace,
            target_pod,
            container=None,
        )
        errors.extend(f"{label}: {error}" for error in slow_errors)
        data_model = _scylladb_remediation_data_model(
            target_namespace,
            target_pod,
            keyspace or "",
            aggregates,
            container=None,
            errors=errors,
        )
        sample_keyspace = keyspace or (aggregates[0].keyspace if aggregates else "")
        sample_table = ""
        if sample_keyspace:
            sample_table = next(
                (
                    aggregate.table
                    for aggregate in aggregates
                    if aggregate.keyspace == sample_keyspace and aggregate.table
                ),
                "",
            )
        compaction = _scylladb_remediation_compaction(
            target_namespace,
            target_pod,
            sample_keyspace,
            sample_table,
            container=None,
            errors=errors,
        )
        resource = _scylladb_remediation_resource(
            pod_item,
            target_namespace,
            target_pod,
            sample_keyspace,
            sample_table,
            include_partition_sampling,
            v1=v1,
            container=None,
            errors=errors,
        )
        topology = _scylladb_remediation_topology(
            target_namespace,
            target_pod,
            v1=v1,
            container=None,
            errors=errors,
        )
        workload = _scylladb_remediation_workload(
            target_namespace,
            target_pod,
            container=None,
            errors=errors,
        )
        evidence.update(
            {
                "slow_query_aggregates": aggregates,
                "data_model": data_model,
                "data_model_advice": data_model.get("advice", []),
                "selected_columns": data_model.get("columns", []),
                "compaction": compaction,
                "resource": resource,
                "topology": topology,
                "workload": workload,
            }
        )
        cards = _scylladb_remediation_cards(evidence, errors)
    except Exception as exc:
        errors.append(f"{label}: remediation correlation failed: {_scylladb_redacted_text(exc, 320)}")
        cards = []

    section = [
        f"### Target: {label}",
        "- Evidence sources: existing bounded ScyllaDB slow-query, schema/data-model, large-partition, compaction/repair, "
        "resource/shard, topology, and workload collectors. No new registry entry was added.",
        "- Sampling boundary: all evidence is node-local unless explicitly confirmed elsewhere.",
    ]
    if keyspace:
        section.append(f"- Selected keyspace: {keyspace}.")
    section.append(
        f"- Partition sampling: "
        + ("enabled" if include_partition_sampling else "disabled by request")
        + (f"; duration={resource.get('partition_duration_seconds')}s on one node." if resource.get("partition_duration_seconds") else "; no sample was taken.")
    )
    section.extend(
        [
            "- Credential hygiene: usernames are hashed, client addresses are not selected, partition keys are hashed or omitted, "
            "and no credentials are placed on argv.",
            "- Advisory boundary: the agent never executes operator commands, changes clients, settings, resources, topology, "
            "compaction, or repair tasks.",
            "",
            "### Evidence-linked advisory recommendations",
        ]
    )
    if cards:
        for card in cards:
            section.extend(card.render())
    else:
        section.append("- No threshold-crossing recommendation was supported by readable evidence.")
    section.extend(
        [
            "",
            "### Evidence gaps",
        ]
    )
    if errors:
        section.extend(f"- {_scylladb_redacted_text(error, 320)}" for error in errors)
    else:
        section.append("- No evidence-gap error was returned by the available sources.")
    section.extend(
        [
            "",
            "Every recommendation is advisory and requires the listed approver. No change was applied.",
        ]
    )
    report = [
        "ScyllaDB remediation recommendations (advisory only):",
        "",
        *section,
    ]
    return _scylladb_tool_output(
        tool,
        "\n".join(report),
        mode,
        metadata={
            "namespace": str(namespace),
            "pod": str(pod),
            "keyspace": keyspace,
            "include_partition_sampling": bool(include_partition_sampling),
            "selected_pod": label,
            "recommendations": len(cards),
            "evidence_gaps": len(errors),
        },
    )


def _scylladb_metrics_endpoint_evidence(pod: Any) -> list[dict[str, str]]:
    """Return bounded Kubernetes evidence for an already-configured Scylla metric source."""
    metadata = getattr(pod, "metadata", None)
    annotations = dict(getattr(metadata, "annotations", None) or {})
    scrape = str(annotations.get("prometheus.io/scrape", "")).lower() in {"true", "1", "yes"}
    port = str(annotations.get("prometheus.io/port") or "").strip()
    path = str(annotations.get("prometheus.io/path") or "/metrics").strip() or "/metrics"
    evidence: list[dict[str, str]] = []
    if scrape or port == str(_SCYLLA_PROMETHEUS_PORT):
        evidence.append(
            {
                "source": "scylla_native_prometheus",
                "container": "",
                "port": port or str(_SCYLLA_PROMETHEUS_PORT),
                "path": path,
                "scrape_enabled": "true" if scrape else "unknown",
            }
        )
    if not evidence:
        for container in getattr(getattr(pod, "spec", None), "containers", None) or []:
            container_name = str(getattr(container, "name", "") or "")
            image = str(getattr(container, "image", "") or "")
            for port_item in getattr(container, "ports", None) or []:
                port_number = getattr(port_item, "container_port", None)
                port_name = str(getattr(port_item, "name", "") or "").lower()
                if int(port_number or 0) == _SCYLLA_PROMETHEUS_PORT or "prometheus" in port_name or "metrics" in port_name:
                    evidence.append(
                        {
                            "source": "scylla_native_prometheus",
                            "container": container_name,
                            "image": image,
                            "port": str(port_number or ""),
                            "path": path,
                            "scrape_enabled": "true" if scrape else "unknown",
                        }
                    )
                    break
            if evidence:
                break
    labels = dict(getattr(metadata, "labels", None) or {})
    label_text = " ".join([*labels.keys(), *labels.values()]).lower()
    if "scylladbmonitoring" in label_text or "scylladb-monitoring" in label_text:
        evidence.append(
            {
                "source": "scylladb_monitoring_pipeline",
                "container": "",
                "port": "",
                "path": "",
                "scrape_enabled": "unknown",
            }
        )
    return evidence[:4]


def _resolve_scylladb_metrics_project_id(requested: Optional[str]) -> str:
    if requested:
        return str(requested)
    configured = os.getenv("DBA_SCYLLADB_METRICS_PROJECT_ID")
    if configured:
        return configured
    return resolve_metrics_project_id(None)


def _scylladb_service_monitor_evidence(
    v1: Any,
    namespace: str,
    pod: Any,
) -> tuple[list[dict[str, str]], list[str]]:
    """Read existing ServiceMonitor selector evidence without installing anything."""
    metadata = getattr(pod, "metadata", None)
    labels = dict(getattr(metadata, "labels", None) or {})
    evidence: list[dict[str, str]] = []
    errors: list[str] = []
    try:
        custom = _scylladb_custom_objects(v1)
        response = custom.list_namespaced_custom_object(
            group="monitoring.coreos.com",
            version="v1",
            namespace=namespace,
            plural="servicemonitors",
        )
    except Exception as exc:
        message = str(exc)
        if "404" in message or "not found" in message.lower():
            errors.append("ServiceMonitor discovery: CRD or namespace was not found.")
        elif "403" in message or "forbidden" in message.lower():
            errors.append("ServiceMonitor discovery denied (optional read-only CRD permission).")
        else:
            errors.append(f"ServiceMonitor discovery unavailable: {_scylladb_redacted_text(exc, 160)}")
        return evidence, errors
    for monitor in (response.get("items") or [])[:20]:
        spec = monitor.get("spec") or {}
        selector = ((spec.get("selector") or {}).get("matchLabels") or {})
        if not selector or not all(labels.get(key) == str(value) for key, value in selector.items()):
            continue
        monitor_metadata = monitor.get("metadata") or {}
        ports = []
        for endpoint in (spec.get("endpoints") or [])[:4]:
            port = endpoint.get("port") or endpoint.get("targetPort") or ""
            if str(port):
                ports.append(str(port))
        evidence.append(
            {
                "source": "service_monitor",
                "name": str(monitor_metadata.get("name", "")),
                "ports": ",".join(ports),
            }
        )
        if len(evidence) >= 4:
            break
    return evidence, errors


def _read_scylladb_monitoring_series(
    project_id: str,
    start_time: datetime,
    end_time: datetime,
    target_namespace: str,
    target_pod: str,
) -> dict[str, dict[str, Any]]:
    return read_monitoring_series(
        project_id,
        start_time,
        end_time,
        [(target_namespace, target_pod)],
        SCYLLADB_METRIC_ALIASES,
        SCYLLADB_METRIC_KINDS,
        descriptor_prefix="prometheus.googleapis.com/",
    )


def _scylladb_counter_change(samples: list[MetricSample], window_seconds: float) -> tuple[float, int]:
    grouped: dict[tuple[tuple[str, str], ...], list[MetricSample]] = {}
    for sample in samples:
        grouped.setdefault(tuple(sorted(sample.labels.items())), []).append(sample)
    positive_delta = 0.0
    restarts = 0
    for series in grouped.values():
        series.sort(key=lambda item: item.timestamp)
        previous: Optional[float] = None
        for sample in series:
            value = float(sample.value)
            if previous is not None:
                if value < previous:
                    restarts += 1
                positive_delta += max(0.0, value - previous)
                previous = value
            else:
                previous = value
    if restarts == 0 and len(grouped) == 1:
        series = next(iter(grouped.values()))
        positive_delta = max(0.0, float(series[-1].value) - float(series[0].value))
    return positive_delta, restarts


def _scylladb_metric_change(metric: Optional[dict[str, Any]], window_seconds: float) -> dict[str, Any]:
    if not metric or not metric.get("samples"):
        return {"available": False, "reason": "metric not reported"}
    samples = list(metric["samples"])
    result: dict[str, Any] = {
        "available": True,
        "metric_type": metric["metric_type"],
        "kind": metric["kind"],
        "sample_count": len(samples),
        "window_seconds": window_seconds,
    }
    if metric["kind"] == "counter":
        change, restarts = _scylladb_counter_change(samples, window_seconds)
        result.update({"first": float(samples[0].value), "latest": float(samples[-1].value), "change": change})
        if window_seconds > 0:
            result["rate_per_second"] = change / window_seconds
        if restarts:
            result["restarts"] = restarts
            result["note"] = "counter decrease treated as restart or reset evidence; no negative rate was calculated"
    else:
        values = [float(sample.value) for sample in samples]
        latest = values[-1]
        result.update({"first": values[0], "latest": latest, "change": latest - values[0], "mean": sum(values) / len(values)})
    return result


def _scylladb_latency_percentiles(metric: Optional[dict[str, Any]]) -> dict[str, Any]:
    if not metric or not metric.get("samples"):
        return {"available": False, "reason": "latency summary metric not reported"}
    samples = list(metric["samples"])
    by_quantile: dict[str, MetricSample] = {}
    for sample in samples:
        quantile = str(sample.labels.get("quantile", "")).strip()
        if quantile:
            previous = by_quantile.get(quantile)
            if previous is None or sample.timestamp >= previous.timestamp:
                by_quantile[quantile] = sample
    if not by_quantile:
        return {"available": False, "reason": "quantile labels unavailable"}
    values = {quantile: float(sample.value) for quantile, sample in by_quantile.items()}
    p50 = next((values[name] for name in ("0.5", "0.50", "50") if name in values), None)
    p99 = next((values[name] for name in ("0.99", "99") if name in values), None)
    if p50 is None and p99 is None:
        return {"available": False, "reason": "p50/p99 quantile labels unavailable"}
    return {
        "available": True,
        "metric_type": metric["metric_type"],
        "p50": p50,
        "p99": p99,
        "quantiles": values,
        "sample_count": len(samples),
    }


def _scylladb_cache_hit_rate(metrics: dict[str, dict[str, Any]], trends: dict[str, Any]) -> Optional[float]:
    direct = trends.get("cache_hit_rate")
    if isinstance(direct, dict) and direct.get("available"):
        return float(direct["latest"])
    hits = trends.get("cache_hits_total")
    misses = trends.get("cache_misses_total")
    if isinstance(hits, dict) and isinstance(misses, dict) and hits.get("available") and misses.get("available"):
        denominator = float(hits.get("change", 0.0)) + float(misses.get("change", 0.0))
        if denominator > 0:
            return float(hits.get("change", 0.0)) / denominator
    metric = metrics.get("cache_hit_rate")
    if metric and metric.get("samples"):
        return float(metric["samples"][-1].value)
    return None


def get_scylladb_metrics_trends(
    namespace: Optional[str] = None,
    pod: Optional[str] = None,
    hours: int = 24,
    project_id: Optional[str] = None,
    output_mode: str = "human",
) -> str:
    """Report ScyllaDB trends from an existing Prometheus-compatible pipeline.

    This tool reads Cloud Monitoring/Managed Prometheus only. It never probes
    pod/exec, installs an exporter, or uses point-in-time diagnostics as a
    trend fallback.
    """
    tool = "get_scylladb_metrics_trends"
    try:
        mode = _scylladb_output_mode(output_mode)
        try:
            window_hours = int(hours)
        except (TypeError, ValueError) as exc:
            raise ValueError("hours must be an integer.") from exc
        window_hours = max(1, min(_SCYLLA_METRICS_HOURS_MAX, window_hours))
        if pod and not namespace:
            raise ValueError("A namespace is required when pod is specified.")
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, namespace, pod, None)
        if not pods:
            raise RuntimeError(
                "No ScyllaDB database node pods found. Use find_database_pods with 'scylladb' to confirm labels."
            )
        selected = sorted(pods, key=lambda item: (item.metadata.namespace, item.metadata.name))[0]
        target_namespace = str(getattr(getattr(selected, "metadata", None), "namespace", None) or namespace)
        target_pod = str(getattr(getattr(selected, "metadata", None), "name", None) or pod)
        endpoint_evidence = _scylladb_metrics_endpoint_evidence(selected)
        service_monitor_evidence, service_monitor_errors = _scylladb_service_monitor_evidence(
            v1,
            target_namespace,
            selected,
        )
        endpoint_evidence.extend(service_monitor_evidence)
        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(hours=window_hours)
        project = _resolve_scylladb_metrics_project_id(project_id)
        metrics = _read_scylladb_monitoring_series(project, start_time, end_time, target_namespace, target_pod)
        if not metrics:
            raise RuntimeError(
                "No matching scylla_* ScyllaDB Monitoring, native Prometheus, ServiceMonitor, or Google Managed "
                "Prometheus series were found. Enable or verify the existing metrics pipeline; pod/exec is not a "
                "trend fallback."
                + (f" ServiceMonitor evidence: {'; '.join(service_monitor_errors)}." if service_monitor_errors else "")
            )
        trends = {
            name: _scylladb_metric_change(metrics.get(name), (end_time - start_time).total_seconds())
            for name in (
                "read_requests_total",
                "write_requests_total",
                "cql_query_requests_total",
                "cql_execute_requests_total",
                "cql_batch_requests_total",
                "read_timeouts_total",
                "write_timeouts_total",
                "range_timeouts_total",
                "read_unavailable_total",
                "write_unavailable_total",
                "requests_shed_total",
                "database_reads_shed_total",
                "reactor_utilization",
                "cache_hits_total",
                "cache_misses_total",
                "cache_hit_rate",
                "pending_compactions",
                "running_compactions",
                "hints_written_total",
                "hints_sent_total",
                "disk_free_bytes",
                "connections",
            )
        }
        trends["read_latency_percentiles"] = _scylladb_latency_percentiles(metrics.get("read_latency_summary"))
        trends["write_latency_percentiles"] = _scylladb_latency_percentiles(metrics.get("write_latency_summary"))
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Metrics unavailable: {_scylladb_redacted_text(exc, 320)}", output_mode)

    reset_count = sum(int(item.get("restarts", 0)) for item in trends.values() if isinstance(item, dict))
    lines = [
        f"ScyllaDB metrics trends for {target_namespace}/{target_pod}:",
        f"- Window: last {window_hours} hours (metrics-only; no pod/exec was used).",
        "- Source: existing Google Cloud Monitoring/Managed Prometheus data.",
    ]
    if endpoint_evidence:
        lines.append("- Endpoint evidence: " + ", ".join(sorted({item["source"] for item in endpoint_evidence})) + ".")
    else:
        lines.append("- Endpoint evidence: none in pod metadata; matching series came from the existing monitoring pipeline.")
    for name, data in trends.items():
        if name.endswith("_percentiles"):
            if not data.get("available"):
                lines.append(f"- {name}: unavailable ({data.get('reason', 'unavailable')}).")
            else:
                line = f"- {name}:"
                if data.get("p50") is not None:
                    line += f" p50={float(data['p50']):.6g}"
                if data.get("p99") is not None:
                    line += f" p99={float(data['p99']):.6g}"
                lines.append(line)
            continue
        if not data.get("available"):
            lines.append(f"- {name}: unavailable ({data.get('reason', 'unavailable')}).")
            continue
        line = f"- {name}: latest={float(data['latest']):.6g}, change={float(data['change']):.6g}, samples={data['sample_count']}"
        if data.get("rate_per_second") is not None:
            line += f", rate={float(data['rate_per_second']):.6g}/s"
        if data.get("mean") is not None:
            line += f", mean={float(data['mean']):.6g}"
        if data.get("restarts"):
            line += f", restarts={int(data['restarts'])}"
        lines.append(line)
    hit_rate = _scylladb_cache_hit_rate(metrics, trends)
    if hit_rate is not None:
        lines.append(f"- Derived cache hit rate: {hit_rate:.1%}.")
    if reset_count:
        lines.append(
            f"- Counter decreases observed: {reset_count}; rates are non-negative and treat decreases as restart/reset evidence."
        )
    lines.extend(
        [
            "",
            "Trends are observations, not causal proof. Use the existing pod-local ScyllaDB reports for point-in-time forensics.",
            "No changes were made; this analysis is advisory only.",
        ]
    )
    return _scylladb_tool_output(
        tool,
        "\n".join(lines),
        mode,
        metadata={
            "namespace": target_namespace,
            "pod": target_pod,
            "hours": window_hours,
            "metrics_source": "cloud_monitoring",
            "endpoint_discovered": bool(endpoint_evidence),
            "endpoint_evidence": endpoint_evidence,
            "service_monitor_evidence": service_monitor_evidence,
            "service_monitor_errors": service_monitor_errors,
            "metrics_reported": sorted(metrics),
            "counter_resets": reset_count,
            "cache_hit_rate": hit_rate,
            "trends": trends,
        },
    )


def _scylladb_snapshot_tablestats(output: object) -> dict[str, float]:
    """Retain only the first non-system table's selected numeric nodetool fields."""
    values: dict[str, float] = {}
    current_table = ""
    for raw_line in str(output or "").splitlines():
        line = raw_line.strip()
        table_match = re.match(r"^(?:Table|Keyspace)\s*:\s*(\S+)", line, re.IGNORECASE)
        if table_match:
            current_table = table_match.group(1)
            if not current_table.startswith("system"):
                continue
            current_table = ""
        if not current_table:
            continue
        patterns = (
            ("sstable_count", r"(?i)^(?:SSTable|sstables?)\s+count\s*[:=]\s*([0-9.,]+)"),
            ("space_used_live_bytes", r"(?i)^Space used \(live\)[^:]*:\s*([0-9.,]+)"),
            ("read_count_total", r"(?i)^Read Count\s*[:=]\s*([0-9.,]+)"),
            ("write_count_total", r"(?i)^Write Count\s*[:=]\s*([0-9.,]+)"),
            ("read_latency_ms", r"(?i)^Read Latency\s*[:=]\s*([0-9.,]+)"),
            ("write_latency_ms", r"(?i)^Write Latency\s*[:=]\s*([0-9.,]+)"),
        )
        for name, pattern in patterns:
            if name in values:
                continue
            match = re.match(pattern, line)
            if match:
                value = _scylladb_number(match.group(1).replace(",", ""))
                if value is not None:
                    values[name] = value
    return values


def _read_scylladb_snapshot(namespace: str, pod: str, container: Optional[str]) -> tuple[dict[str, Any], list[str]]:
    """Read only selected numeric fields for one snapshot; no raw output is retained."""
    snapshot: dict[str, Any] = {}
    errors: list[str] = []
    sources = (
        ("nodetool_info", ["nodetool", "info"]),
        ("compactionstats", ["nodetool", "compactionstats", "-H"]),
        ("netstats", ["nodetool", "netstats"]),
        ("tablestats", ["nodetool", "tablestats"]),
    )
    for source, command in sources:
        try:
            output = _run_nodetool(namespace, pod, command, container, timeout_seconds=60)
            if source == "nodetool_info":
                snapshot[source] = _scylladb_nodetool_counts(
                    output,
                    ("Read Latency", "Write Latency", "Exception count", "Pending tasks"),
                )
            elif source == "compactionstats":
                _active, pending = _scylladb_parse_compactionstats(output)
                snapshot[source] = {"pending_compactions": float(pending)}
            elif source == "netstats":
                summary = _scylladb_netstats_summary(output)
                snapshot[source] = {
                    name: float(value)
                    for name, value in summary.items()
                    if isinstance(value, (int, float))
                }
            else:
                snapshot[source] = _scylladb_snapshot_tablestats(output)
        except Exception as exc:
            snapshot[source] = {}
            errors.append(f"{source}: {_scylladb_redacted_text(exc, 240)}")
    try:
        client_rows, _ = _run_cql_template(
            namespace,
            pod,
            "scylladb_clients.v1",
            container=container,
            operation="scylladb_clients_read",
            request_timeout=60,
        )
        snapshot["system_clients"] = {"connection_count": float(len(client_rows))}
    except Exception as exc:
        snapshot["system_clients"] = {}
        errors.append(f"system_clients: {_scylladb_redacted_text(exc, 240)}")
    return snapshot, errors


_SCYLLA_SNAPSHOT_COUNTER_FIELDS = {"read_count_total", "write_count_total"}
_SCYLLA_SNAPSHOT_FIELDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("read_count_total", ("tablestats",)),
    ("write_count_total", ("tablestats",)),
    ("sstable_count", ("tablestats",)),
    ("space_used_live_bytes", ("tablestats",)),
    ("read_latency_ms", ("tablestats", "nodetool_info")),
    ("write_latency_ms", ("tablestats", "nodetool_info")),
    ("pending_compactions", ("compactionstats",)),
    ("hints_in_transit_bytes", ("netstats",)),
    ("connection_count", ("system_clients",)),
)


def _scylladb_snapshot_value(
    snapshot: Mapping[str, Any],
    sources: tuple[str, ...],
    field_name: str,
) -> Optional[float]:
    for source in sources:
        values = snapshot.get(source) or {}
        value = values.get(field_name) if isinstance(values, Mapping) else None
        number = _scylladb_number(value)
        if number is not None:
            return number
    return None


def _scylladb_snapshot_delta(first: Mapping[str, Any], second: Mapping[str, Any], interval_seconds: float) -> dict[str, Any]:
    deltas: dict[str, Any] = {}
    for name, sources in _SCYLLA_SNAPSHOT_FIELDS:
        first_value = _scylladb_snapshot_value(first, sources, name)
        second_value = _scylladb_snapshot_value(second, sources, name)
        if first_value is None or second_value is None:
            deltas[name] = {"available": False, "reason": "selected value unavailable"}
            continue
        change = second_value - first_value
        result: dict[str, Any] = {"available": True, "first": first_value, "second": second_value, "change": change}
        if interval_seconds > 0:
            result["rate_per_second"] = change / interval_seconds
        if name in _SCYLLA_SNAPSHOT_COUNTER_FIELDS and change < 0:
            result["change"] = 0.0
            result["rate_per_second"] = 0.0
            result["restart_or_reset"] = True
            result["note"] = "counter decrease treated as restart or reset evidence; no negative rate"
        deltas[name] = result
    return deltas


def get_scylladb_snapshot_diff(
    namespace: str,
    pod: str,
    interval_minutes: int = 5,
    output_mode: str = "human",
    *,
    container: Optional[str] = None,
) -> str:
    """Compare two bounded ScyllaDB nodetool and system.clients snapshots."""
    tool = "get_scylladb_snapshot_diff"
    try:
        mode = _scylladb_output_mode(output_mode)
        try:
            interval = int(interval_minutes)
        except (TypeError, ValueError) as exc:
            raise ValueError("interval_minutes must be an integer.") from exc
        interval = max(1, min(_SCYLLA_SNAPSHOT_INTERVAL_MAX_MINUTES, interval))
        if not str(namespace or "").strip() or not str(pod or "").strip():
            raise ValueError("namespace and pod are required for a snapshot diff.")
        from .tools import _load_kubernetes_client

        v1 = _load_kubernetes_client()
        pods = _scylladb_pod_candidates(v1, str(namespace), str(pod), None)
        if not pods:
            raise RuntimeError("No matching ScyllaDB database node pod was found.")
        selected = pods[0]
        target_namespace = str(getattr(getattr(selected, "metadata", None), "namespace", "") or namespace)
        target_pod = str(getattr(getattr(selected, "metadata", None), "name", "") or pod)
        first, first_errors = _read_scylladb_snapshot(target_namespace, target_pod, container)
        time.sleep(interval * 60)
        second, second_errors = _read_scylladb_snapshot(target_namespace, target_pod, container)
        deltas = _scylladb_snapshot_delta(first, second, interval * 60)
    except Exception as exc:
        return _scylladb_tool_error(tool, f"Error preparing ScyllaDB snapshot diff: {_scylladb_redacted_text(exc, 320)}", output_mode)

    errors = [*first_errors, *second_errors]
    lines = [
        f"ScyllaDB snapshot diff for {target_namespace}/{target_pod}:",
        f"- Interval: {interval} minutes (bounded; only selected numeric fields were retained).",
        "- Sources: nodetool info/compactionstats/netstats/tablestats and system.clients where readable.",
        "",
        "Selected deltas:",
    ]
    for name, data in deltas.items():
        if not data.get("available"):
            lines.append(f"- {name}: unavailable ({data.get('reason', 'unavailable')}).")
            continue
        line = f"- {name}: {data['first']:.6g} -> {data['second']:.6g} (change={data['change']:.6g}"
        if data.get("rate_per_second") is not None:
            line += f", rate={data['rate_per_second']:.6g}/s"
        line += ")"
        if data.get("note"):
            line += f"; {data['note']}"
        lines.append(line)
    lines.extend(["", "Evidence gaps:"])
    if errors:
        lines.extend(f"- {_scylladb_redacted_text(error, 320)}" for error in errors)
    else:
        lines.append("- None in the selected sources.")
    lines.extend(
        [
            "",
            "This comparison is observational, not causal proof. It contains no credentials, secrets, or raw command output.",
            "No changes were made; this analysis is advisory only.",
        ]
    )
    return _scylladb_tool_output(
        tool,
        "\n".join(lines),
        mode,
        metadata={
            "namespace": target_namespace,
            "pod": target_pod,
            "interval_minutes": interval,
            "snapshots": [
                {"retained_sources": sorted(source for source, values in first.items() if values)},
                {"retained_sources": sorted(source for source, values in second.items() if values)},
            ],
            "deltas": deltas,
            "evidence_errors": errors,
        },
    )
