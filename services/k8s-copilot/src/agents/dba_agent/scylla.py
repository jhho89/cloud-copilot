from __future__ import annotations

import json
import hashlib
import os
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional


SCYLLADB_STRUCTURED_SCHEMA_VERSION = "cloud-copilot.dba.scylladb.v1"
_SCYLLA_DATABASE_TYPES = {"scylladb", "scylla"}
_SCYLLA_CONFIG_PATH = "/etc/cqlsh/copilot_dba.cqlshrc"
_SCYLLA_MAX_MINUTES = 10_080
_SCYLLA_MAX_LIMIT = 100
_SCYLLA_TRACE_ROW_LIMIT = 500
_SCYLLA_STATEMENT_TEXT_LIMIT = 320
_SCYLLA_HISTOGRAM_TABLES = 3
_SCYLLA_EVIDENCE_ROW_LIMIT = 200
_SCYLLA_PARTITION_ROW_LIMIT = 50
_SCYLLA_HASH_KEY_LIMIT = 16
_SCYLLA_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?$")
_SCYLLA_SECRET_TEXT_RE = re.compile(
    r"(?i)\b(password|passwd|secret|token|credential|authorization|api[_-]?key)\s*[:=]\s*[^,;\s]+"
)
_SCYLLA_OPEN_AUTH = {"AllowAllAuthenticator", "org.apache.cassandra.auth.AllowAllAuthenticator"}
_SCYLLA_OPEN_AUTHORIZER = {
    "AllowAllAuthorizer",
    "org.apache.cassandra.auth.AllowAllAuthorizer",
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
        "scylladb_schema_table.v1",
        1,
        "Read one table's bounded schema metadata.",
        "SELECT JSON keyspace_name, table_name, options FROM system_schema.tables WHERE keyspace_name = {keyspace} AND table_name = {table} LIMIT 1",
        required_params=("keyspace", "table"),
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
        "scylladb_schema_table_columns.v1",
        1,
        "Read one table's bounded column metadata.",
        "SELECT JSON keyspace_name, table_name, column_name, type, kind, position FROM system_schema.columns WHERE keyspace_name = {keyspace} AND table_name = {table} LIMIT {limit}",
        required_params=("keyspace", "table", "limit"),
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
