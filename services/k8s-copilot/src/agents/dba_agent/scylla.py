from __future__ import annotations

import json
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
    durations_ms: list[float] = field(default_factory=list)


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
    "system_traces.node_slow_log",
    "system_traces.sessions",
    "system_traces.events",
}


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
            if argument not in spec["flags"]:
                raise ScyllaNodetoolNotAllowlistedError(
                    f"nodetool flag {argument!r} is not allowlisted for {command}."
                )
            flags.add(argument)
        else:
            targets.append(argument)
    for flag, value_pattern in flag_values.items():
        if flag in flags and any(not value_pattern.fullmatch(value) for value in targets):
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
