from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
K8S_AGENTS = REPO_ROOT / "services" / "k8s-copilot" / "src" / "agents"
if str(K8S_AGENTS) not in sys.path:
    sys.path.insert(0, str(K8S_AGENTS))

from dba_agent import scylla, tools  # noqa: E402


def _pod(
    name: str,
    namespace: str = "scylla",
    labels: dict[str, str] | None = None,
    containers: list[tuple[str, str]] | None = None,
    owner: str | None = None,
    owner_kind: str = "StatefulSet",
) -> SimpleNamespace:
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=name,
            namespace=namespace,
            labels=labels or {"app.kubernetes.io/name": "scylla"},
            owner_references=[SimpleNamespace(kind=owner_kind, name=owner)] if owner else [],
        ),
        spec=SimpleNamespace(
            containers=[
                SimpleNamespace(name=container_name, image=image)
                for container_name, image in (containers or [("scylla", "scylladb/scylla:2025.1")])
            ]
        ),
        status=SimpleNamespace(phase="Running"),
    )


def test_find_database_pods_matches_scylla_operator_helm_and_sidecars(monkeypatch) -> None:
    operator = _pod(
        "cluster-dc1-rack1-0",
        labels={
            "scylla/cluster": "prod",
            "scylla/datacenter": "dc1",
            "scylla/rack": "rack1",
            "scylla/rack-ordinal": "0",
        },
        containers=[
            ("scylla", "scylladb/scylla:2025.1"),
            ("scylla-manager-agent", "scylladb/scylla-manager-agent:3.5"),
        ],
        owner="cluster-dc1-rack1",
    )
    helm = _pod(
        "scylla-0",
        namespace="data",
        labels={"app.kubernetes.io/name": "scylladb"},
        containers=[("scylla", "docker.io/scylladb/scylla:2025.1")],
        owner="scylla",
    )
    manager = _pod(
        "scylla-manager-6c7d",
        namespace="scylla-manager",
        labels={"app.kubernetes.io/name": "scylla-manager"},
        containers=[("scylla-manager", "scylladb/scylla-manager:3.5")],
        owner="scylla-manager",
        owner_kind="Deployment",
    )
    api = SimpleNamespace(
        list_pod_for_all_namespaces=lambda **_kwargs: SimpleNamespace(
            items=[operator, helm, manager]
        )
    )
    class CustomApi:
        def list_namespaced_custom_object(self, **kwargs):
            if kwargs["namespace"] != "scylla":
                raise RuntimeError("404 not found")
            return {
                "items": [
                    {
                        "metadata": {"name": "prod", "namespace": "scylla"},
                        "spec": {"datacenters": [{"name": "dc1"}, {"name": "dc2"}]},
                    }
                ]
            }

        def get_namespaced_custom_object(self, **kwargs):
            if kwargs["namespace"] != "scylla":
                raise RuntimeError("404 not found")
            return {
                "metadata": {"name": "prod", "namespace": "scylla"},
                "spec": {"datacenters": [{"name": "dc1"}, {"name": "dc2"}]},
            }

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: api)
    monkeypatch.setattr(scylla, "_scylladb_custom_objects", lambda _v1: CustomApi())

    result = tools.find_database_pods("scylladb", installation_name="prod")

    assert "scylla/cluster-dc1-rack1-0" in result
    assert "cluster=prod" in result
    assert "datacenter=dc1" in result
    assert "rack=rack1" in result
    assert "rack_ordinal=0" in result
    assert "statefulset=cluster-dc1-rack1" in result
    assert "ordinal=0" in result
    assert "manager-agent-sidecar=scylla-manager-agent" in result
    assert "data/scylla-0" in result
    assert "scyllaclusters=scylla/prod" in result
    assert "datacenters=2" in result
    assert "scylla-manager-deployment=scylla-manager/scylla-manager-6c7d" in result


def test_find_database_pods_reports_scylla_crd_rbac_denial(monkeypatch) -> None:
    pod = _pod("scylla-0")
    api = SimpleNamespace(list_namespaced_pod=lambda **_kwargs: SimpleNamespace(items=[pod]))

    class CustomApi:
        def list_namespaced_custom_object(self, **_kwargs):
            raise RuntimeError("403 Forbidden: scyllaclusters is forbidden")

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: api)
    monkeypatch.setattr(scylla, "_scylladb_custom_objects", lambda _v1: CustomApi())

    result = tools.find_database_pods("scylla", namespace="scylla")

    assert "scylla/scylla-0" in result
    assert "scyllaclusters access denied" in result


def test_scylla_nodetool_detection_uses_exact_prefixes(monkeypatch) -> None:
    calls: list[list[str]] = []

    def fake_exec(namespace, pod, command, container=None, operation="", timeout_seconds=30, target_path=None):
        calls.append(list(command))
        if command[0] == "nodetool":
            raise RuntimeError("not installed")
        return "nodetool help"

    monkeypatch.setattr(tools, "_pod_exec", fake_exec)
    prefix = scylla._detect_nodetool("scylla", "scylla-0", "database")

    assert prefix == ["scylla", "nodetool"]
    assert calls == [["nodetool", "--help"], ["scylla", "nodetool", "--help"]]


def test_scylla_nodetool_uses_direct_argv_and_audit(monkeypatch, caplog) -> None:
    commands: list[list[str]] = []

    class ExecApi:
        def connect_get_namespaced_pod_exec(self, **_kwargs):
            return "help"

    def fake_stream(_connect_method, **kwargs):
        commands.append(list(kwargs["command"]))
        return "status output"

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: ExecApi())
    monkeypatch.setattr(tools.stream, "stream", fake_stream)
    caplog.set_level(logging.INFO, logger=tools._AUDIT_LOGGER.name)

    output = scylla._run_nodetool(
        "scylla",
        "scylla-0",
        ["nodetool", "listsnapshots"],
        "database",
    )

    assert output == "status output"
    assert commands == [["nodetool", "--help"], ["nodetool", "listsnapshots"]]
    audit = "\n".join(record.getMessage() for record in caplog.records)
    assert '"operation":"scylladb_nodetool_readonly"' in audit
    assert "status output" not in audit
    assert "listsnapshots" not in audit


@pytest.mark.parametrize(
    "argv",
    [
        ["nodetool", "flush"],
        ["nodetool", "repair"],
        ["nodetool", "status", "--danger"],
        ["nodetool", "listsnapshots", "unexpected"],
        ["nodetool", "getendpoints", "ks; drop", "table"],
        ["scylla", "nodetool", "describering"],
        ["other", "nodetool", "status"],
    ],
)
def test_scylla_nodetool_allowlist_rejects_unsafe_commands(argv: list[str]) -> None:
    with pytest.raises(scylla.ScyllaNodetoolNotAllowlistedError):
        scylla._validate_nodetool(argv)


@pytest.mark.parametrize(
    "argv",
    [
        ["nodetool", "status"],
        ["scylla", "nodetool", "tablestats", "keyspace.table"],
        ["nodetool", "getendpoints", "keyspace", "table"],
    ],
)
def test_scylla_nodetool_allowlist_accepts_readonly_commands(argv: list[str]) -> None:
    assert scylla._validate_nodetool(argv) == argv


def test_scylla_cql_registry_is_bounded_json_and_system_only() -> None:
    assert scylla._SCYLLA_CQL_TEMPLATES
    for template in scylla._SCYLLA_CQL_TEMPLATES.values():
        assert template.sql.upper().startswith("SELECT JSON ")
        assert "LIMIT" in template.sql.upper()
        assert "ALLOW FILTERING" not in template.sql.upper()
        assert "TRACING" not in template.sql.upper()
        assert any(
            target in template.sql.lower()
            for target in ("system.", "system_schema.", "system_traces.")
        )


def test_render_scylladb_cql_template_clamps_and_validates_parameters() -> None:
    sql = scylla.render_scylladb_cql_template(
        "scylladb_node_slow_log.v1",
        {"limit": 99999},
    )
    assert sql.endswith("LIMIT 500")
    with pytest.raises(scylla.ScyllaCQLTemplateError, match="Unknown"):
        scylla.render_scylladb_cql_template("scylladb_node_slow_log.v1", {"sql": "DROP TABLE x"})
    with pytest.raises(scylla.ScyllaCQLTemplateError, match="UUID"):
        scylla.render_scylladb_cql_template(
            "scylladb_trace_session.v1",
            {"session_id": "'; DROP TABLE system.local; --"},
        )


def test_scylla_cql_template_uses_mounted_cqlshrc_and_direct_argv(monkeypatch, caplog) -> None:
    commands: list[list[str]] = []

    class ExecApi:
        def connect_get_namespaced_pod_exec(self, **_kwargs):
            return "version"

    def fake_stream(_connect_method, **kwargs):
        commands.append(list(kwargs["command"]))
        return '{"key": "local"}\n(1 rows)\n'

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: ExecApi())
    monkeypatch.setattr(tools.stream, "stream", fake_stream)
    monkeypatch.setenv("DBA_SCYLLADB_CQLSHRC", "/etc/scylla/copilot_dba.cqlshrc")
    caplog.set_level(logging.INFO, logger=tools._AUDIT_LOGGER.name)

    rows, _ = scylla._run_cql_template("scylla", "scylla-0", "scylladb_local.v1", container="database")

    assert rows == [{"key": "local"}]
    assert commands[0] == ["cqlsh", "--version"]
    assert commands[1] == [
        "cqlsh",
        "localhost",
        "9042",
        "--cqlshrc",
        "/etc/scylla/copilot_dba.cqlshrc",
        "--no-color",
        "--request-timeout=30",
        "-e",
        scylla.render_scylladb_cql_template("scylladb_local.v1"),
    ]
    for command in commands:
        assert all(isinstance(argument, str) for argument in command)
        assert "-u" not in command
        assert "-p" not in command
        assert "password" not in command
    audit = "\n".join(record.getMessage() for record in caplog.records)
    assert '"operation":"scylladb_cql_readonly"' in audit
    assert "system.local" not in audit
    assert "copilot_dba" not in audit


def test_scylla_aggregates_normalize_statements_and_preserve_metadata() -> None:
    rows = [
        {
            "session_id": "01890a5d-ac96-774b-bcce-b302099a8057",
            "command": "SELECT name FROM users WHERE email = 'alice@example.com' AND age > 20",
            "duration": 12_000,
            "started_at": "2026-01-01T00:00:00Z",
            "parameters": {"consistency_level": "QUORUM", "password": "secret"},
        },
        {
            "session_id": "01890a5d-ac96-774b-bcce-b302099a8058",
            "command": "SELECT name FROM users WHERE email = 'bob@example.com' AND age > 21",
            "duration": 24_000,
            "started_at": "2026-01-01T00:00:01Z",
            "parameters": {"consistency_level": "QUORUM", "password": "other-secret"},
        },
    ]

    aggregates = scylla._scylladb_aggregates(rows)

    assert len(aggregates) == 1
    aggregate = aggregates[0]
    assert aggregate.run_count == 2
    assert aggregate.keyspace == ""
    assert aggregate.table == "users"
    assert aggregate.p50_duration_ms == 18.0
    assert aggregate.p99_duration_ms == 23.88
    assert aggregate.consistency_levels == {"QUORUM"}
    assert aggregate.range_scan_count == 2
    assert "alice@example.com" not in aggregate.statement_shape
    assert "password" not in aggregate.statement_shape


def test_get_scylladb_slow_queries_reports_prerequisites_and_histograms(monkeypatch) -> None:
    pod = _pod("scylla-0", labels={"scylla/datacenter": "dc1"})
    session_id = "01890a5d-ac96-774b-bcce-b302099a8057"
    recent_timestamp = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_local.v1":
            return [{"cluster_name": "prod", "datacenter": "dc1", "release_version": "2025.1"}], ""
        if template_id == "scylladb_security_and_trace_config.v1":
            return [
                {"parameter_name": "authenticator", "value": "PasswordAuthenticator"},
                {"parameter_name": "authorizer", "value": "AllowAllAuthorizer"},
                {"parameter_name": "log_slow_query", "value": "true"},
                {"parameter_name": "slow_query_log_time_in_ms", "value": "500"},
                {"parameter_name": "query_trace_prob", "value": "0.01"},
            ], ""
        if template_id == "scylladb_trace_tables.v1":
            return [
                {
                    "table_name": "node_slow_log",
                    "options": {"default_time_to_live": "86400"},
                }
            ], ""
        if template_id == "scylladb_trace_keyspace.v1":
            return [{"replication": {"replication_factor": "3"}}], ""
        if template_id == "scylladb_node_slow_log.v1":
            assert params == {"limit": 500}
            return [
                {
                    "session_id": session_id,
                    "command": "SELECT name FROM users WHERE email = 'alice@example.com'",
                    "duration": 500_000,
                    "started_at": recent_timestamp,
                    "parameters": {"consistency_level": "QUORUM", "password": "secret"},
                }
            ], ""
        if template_id in {"scylladb_trace_session.v1", "scylladb_trace_events.v1"}:
            return [], ""
        raise AssertionError(template_id)

    def fake_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=45):
        assert argv[0] == "nodetool"
        if argv[1] == "proxyhistograms":
            return "Percentile  Latency\n50%  1ms\n99%  10ms"
        return "Percentile  Read Latency\n50%  2ms\n99%  20ms"

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)

    result = scylla.get_scylladb_slow_queries(namespace="scylla", pod="scylla-0", minutes=60)

    assert "Slow-query logging: enabled" in result
    assert "system_traces replication factor: 3" in result
    assert "system_traces.node_slow_log TTL: 86400" in result
    assert "AllowAllAuthorizer" in result
    assert "server-side read-only is not enforced" in result
    assert "SELECT name FROM users WHERE email = '?'" in result
    assert "alice@example.com" not in result
    assert "secret" not in result
    assert "nodetool proxyhistograms" in result
    assert "nodetool tablehistograms users" in result
    assert "node-local evidence" in result
    assert "No tracing, logging, configuration, data, or Kubernetes state was changed" in result


def test_get_scylladb_slow_queries_reports_missing_trace_and_open_auth(monkeypatch) -> None:
    pod = _pod("scylla-0")

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_local.v1":
            return [], ""
        if template_id == "scylladb_security_and_trace_config.v1":
            return [{"parameter_name": "authenticator", "value": "AllowAllAuthenticator"}], ""
        if template_id == "scylladb_trace_tables.v1":
            return [], ""
        if template_id == "scylladb_trace_keyspace.v1":
            return [], ""
        raise AssertionError(template_id)

    def fail_nodetool(*_args, **_kwargs):
        return "no histograms"

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    monkeypatch.setattr(scylla, "_run_nodetool", fail_nodetool)

    result = scylla.get_scylladb_slow_queries()

    assert "system_traces.node_slow_log is unavailable" in result
    assert "Slow-query logging: availability unknown" in result
    assert "AllowAllAuthenticator" in result
    assert "nodetool proxyhistograms: []" in result
    assert "No tracing, logging, configuration, data, or Kubernetes state was changed" in result


def test_scylla_json_output_is_stable_and_errors_are_redacted(monkeypatch) -> None:
    pod = _pod("scylla-0")
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(
        scylla,
        "_scylladb_pod_candidates",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("password=secret")),
    )

    result = scylla.get_scylladb_slow_queries(output_mode="json")
    payload = json.loads(result)

    assert payload["schema_version"] == "cloud-copilot.dba.scylladb.v1"
    assert payload["tool"] == "get_scylladb_slow_queries"
    assert payload["status"] == "error"
    assert "password=secret" not in payload["errors"][0]
    assert "password=<redacted>" in payload["errors"][0]
