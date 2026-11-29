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
        ["nodetool", "toppartitions", "--duration=5000", "keyspace", "table"],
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


def test_get_scylladb_compaction_report_is_readonly_and_advisory(monkeypatch) -> None:
    pod = _pod("scylla-0", labels={"scylla/datacenter": "dc1", "scylla/cluster": "prod"})
    manager = _pod(
        "scylla-manager-0",
        namespace="scylla-manager",
        labels={"app.kubernetes.io/name": "scylla-manager"},
        containers=[("scylla-manager", "scylladb/scylla-manager:3.5")],
        owner="scylla-manager",
        owner_kind="Deployment",
    )
    nodetool_calls: list[list[str]] = []

    def fake_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=45):
        nodetool_calls.append(list(argv))
        command = argv[1]
        if command == "compactionstats":
            return "id comp type keyspace table completed total unit progress\n1 compaction ks users 60 100 bytes 60%\nPending tasks: 25"
        if command == "getcompactionthroughput":
            return "32"
        if command == "compactionhistory":
            return "Command Keyspace Table completed total\ncompaction ks users 1000 500"
        if command == "tablestats":
            return "Table: ks.users\nSSTable count: 3\nSpace used (live): 1 GiB\nTombstones: 12000"
        if command == "tablehistograms":
            return "Percentile Read Latency Write Latency SSTables SSTables per read\n50% 1ms 2ms 3 4"
        if command == "listsnapshots":
            return "Snapshot name Keyspace Table Created Size\nnightly ks users 2026-01-01T00:00:00Z 2 GiB"
        raise AssertionError(command)

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_compaction_history.v1":
            return [
                {
                    "keyspace_name": "ks",
                    "columnfamily_name": "users",
                    "bytes_in": 1200,
                    "bytes_out": 800,
                    "started_at": "2026-01-01T00:00:00Z",
                }
            ], ""
        if template_id == "scylladb_table_options.v1":
            assert params == {"keyspace": "ks", "table": "users"}
            return [
                {
                    "keyspace_name": "ks",
                    "table_name": "users",
                    "options": {"gc_grace_seconds": "90000"},
                    "compaction": {"class": "SizeTieredCompactionStrategy"},
                    "compression": {"class": "LZ4Compressor"},
                }
            ], ""
        raise AssertionError(template_id)

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_scylladb_manager_pod_candidates", lambda *_args, **_kwargs: [manager])
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    monkeypatch.setattr(
        scylla,
        "_run_sctool",
        lambda _ns, _pod, command, container=None, timeout_seconds=30: "status: healthy" if command[1] == "status" else "task: repair",
    )

    result = scylla.get_scylladb_compaction_report(namespace="scylla", pod="scylla-0", keyspace="ks", table="users")

    assert "pending=25" in result
    assert "active=1" in result
    assert "1.50x" in result
    assert "SSTables=3" in result
    assert "SSTables per read" in result
    assert "gc_grace_seconds=90000" in result
    assert "sctool status" in result
    assert "nightly" in result
    assert "Undated non-empty snapshots" not in result
    assert "No compaction, repair, snapshot, configuration, data, or Kubernetes state was changed" in result
    assert any(argv[1] == "getcompactionthroughput" for argv in nodetool_calls)
    assert all(argv[1] not in {"repair", "cleanup", "clearsnapshot", "compact"} for argv in nodetool_calls)


def test_sctool_views_are_strictly_readonly() -> None:
    assert scylla._run_sctool.__doc__ is not None
    with pytest.raises(scylla.ScyllaNodetoolNotAllowlistedError):
        scylla._run_sctool("scylla-manager", "manager-0", ["sctool", "task", "create"])
    with pytest.raises(scylla.ScyllaNodetoolNotAllowlistedError):
        scylla._run_sctool("scylla-manager", "manager-0", ["sctool", "status", "extra"])


def test_get_scylladb_resource_report_hashes_keys_and_reports_tuning(monkeypatch) -> None:
    pod = _pod("scylla-0", labels={"scylla/datacenter": "dc1"})
    pod.spec.containers[0].resources = SimpleNamespace(
        requests={"cpu": "4", "memory": "32Gi"}, limits={"cpu": "4", "memory": "32Gi"}
    )
    pod.spec.containers[0].args = ["--smp=4", "--cpuset=0-3"]
    pod.spec.containers[0].volume_mounts = [SimpleNamespace(name="data", mount_path="/var/lib/scylla")]
    pod.spec.volumes = [SimpleNamespace(name="data", persistent_volume_claim=SimpleNamespace(claim_name="scylla-data"))]
    pod.metadata.annotations = {"prometheus.io/scrape": "true", "prometheus.io/port": "9180"}

    class KubeApi:
        def read_namespaced_persistent_volume_claim(self, **_kwargs):
            return SimpleNamespace(
                status=SimpleNamespace(capacity={"storage": "100Gi"}),
                spec=SimpleNamespace(storage_class_name="gp3"),
            )

    def fake_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=45):
        assert argv[1] == "info"
        return "Load : 10 GB\nHeap Memory (MB) : 2048"

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_memory.v1":
            return [{"shard": 0, "used": 1000, "allocation_failure": 1}], ""
        if template_id == "scylladb_io_queue.v1":
            return [{"shard": 0, "delay": 20, "bandwidth": 500}], ""
        if template_id == "scylladb_scheduler_groups.v1":
            return [{"group": "main", "runtime": 10, "shares": 1000}], ""
        if template_id == "scylladb_reactor_utilization.v1":
            return [{"shard": 0, "utilization": 92}], ""
        if template_id == "scylladb_cache_stats.v1":
            return [{"hits": 90, "misses": 10}], ""
        if template_id == "scylladb_large_partitions.v1":
            return [{"keyspace_name": "ks", "table_name": "users", "partition_key": "raw-secret-key", "partition_size": 99999, "rows": 1000}], ""
        raise AssertionError(template_id)

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: KubeApi())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    monkeypatch.setattr(tools, "_pod_exec", lambda *_args, **_kwargs: "/dev/sdb 10 5 5 50% /var/lib/scylla")

    result = scylla.get_scylladb_resource_report(namespace="scylla", pod="scylla-0")

    assert "Guaranteed candidates" in result
    assert "CPU pinning=present" in result
    assert "reactor evidence: 1 rows" in result
    assert "Reactor shard=0; utilization=92." in result
    assert "Scheduler group=main; runtime=10" in result
    assert "Cache hit rate: 90.0%" in result
    assert "used=5" in result
    assert "storage_class=gp3" in result
    assert "partition=hash:" in result
    assert "raw-secret-key" not in result
    assert "shard(s) above 90%" in result
    assert "No tuning, resource, restart, compaction, data, or Kubernetes state was changed" in result


def test_analyze_scylladb_partitions_bounds_sample_and_hashes_keys(monkeypatch) -> None:
    pod = _pod("scylla-0")

    def fake_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=45):
        assert argv == [
            "nodetool",
            "toppartitions",
            "--duration=60000",
            "ks",
            "users",
        ]
        assert timeout_seconds == 70
        return "Partition Key Write Count Read Count\nsecret-key 100 10"

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        assert template_id == "scylladb_large_partitions.v1"
        return [{"keyspace_name": "ks", "table_name": "users", "partition_key": "raw-key", "partition_size": 12345, "rows": 10}], ""

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)

    result = scylla.analyze_scylladb_partitions(namespace="scylla", pod="scylla-0", keyspace="ks", table="users", duration_seconds=999)

    assert "Sample duration: 60 seconds" in result
    assert "secret-key" not in result
    assert "raw-key" not in result
    assert "partition_hint=hash:" in result
    assert "partition=hash:" in result
    assert "No data, compaction, repair, or Kubernetes state was changed" in result


def test_analyze_scylladb_partitions_reports_missing_table_target(monkeypatch) -> None:
    pod = _pod("scylla-0")

    def fake_query(*_args, **_kwargs):
        return [], ""

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)

    result = scylla.analyze_scylladb_partitions(namespace="scylla", pod="scylla-0")

    assert "toppartitions requires keyspace and table" in result
    assert "No data, compaction, repair, or Kubernetes state was changed" in result


def test_scylla_forensics_json_envelope_is_stable(monkeypatch) -> None:
    pod = _pod("scylla-0")
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_scylladb_manager_pod_candidates", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(scylla, "_run_nodetool", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(scylla, "_run_cql_template", lambda *_args, **_kwargs: ([], ""))

    result = scylla.get_scylladb_compaction_report(namespace="scylla", pod="scylla-0", output_mode="json")
    payload = json.loads(result)

    assert payload["schema_version"] == "cloud-copilot.dba.scylladb.v1"
    assert payload["tool"] == "get_scylladb_compaction_report"
    assert payload["status"] == "ok"
    assert payload["data"]["format"] == "markdown"


def test_scylladb_forensics_parse_java_and_native_nodetool_output() -> None:
    java_active, pending = scylla._scylladb_parse_compactionstats(
        "id comp type ks t completed total unit progress\n"
        "1 compaction ks users 10 20 bytes 50%\n"
        "Pending tasks: 4"
    )
    assert java_active[0]["target"] == "ks.users"
    assert java_active[0]["completed"] == 10.0
    assert pending == 4

    native = scylla._scylladb_evidence_rows(
        "shard\tutilization\tqueue_delay\n0\t92\t3"
    )
    assert native[0]["field_0"] == "shard"
    assert native[1]["field_1"] == "92"


def test_get_scylladb_compaction_report_reports_missing_table(monkeypatch) -> None:
    pod = _pod("scylla-0")

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_compaction_history.v1":
            return [], ""
        if template_id == "scylladb_table_options.v1":
            return [], ""
        raise AssertionError(template_id)

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_scylladb_manager_pod_candidates", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(scylla, "_run_nodetool", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)

    result = scylla.get_scylladb_compaction_report(namespace="scylla", pod="scylla-0", keyspace="ks", table="missing")

    assert "ks.missing was not visible" in result
    assert "No changes were made; this analysis is advisory only." in result
def _run_topology_query(
    _namespace,
    _pod,
    template_id,
    params=None,
    container=None,
    operation="",
    request_timeout=30,
):
    if template_id == "scylladb_local_topology.v1":
        return [
            {
                "cluster_name": "prod",
                "datacenter": "dc1",
                "rack": "rack1",
                "release_version": "2025.1.0",
                "host_id": "11111111-1111-1111-1111-111111111111",
                "schema_version": "aaaaaaaa-1111-1111-1111-111111111111",
                "tokens": ["a", "b"],
            }
        ], ""
    if template_id == "scylladb_peers.v1":
        return [
            {
                "peer": "10.0.0.2",
                "data_center": "dc2",
                "rack": "rack1",
                "release_version": "2025.1.1",
                "host_id": "22222222-2222-2222-2222-222222222222",
                "schema_version": "bbbbbbbb-2222-2222-2222-222222222222",
            }
        ], ""
    if template_id == "scylladb_peers_v2.v1":
        raise RuntimeError("system.peers_v2 is not enabled")
    if template_id == "scylladb_keyspaces.v1":
        return [
            {
                "keyspace_name": "orders",
                "replication": {"class": "NetworkTopologyStrategy", "dc1": "1", "dc2": "2"},
                "durable_writes": True,
            },
            {"keyspace_name": "events", "replication": {"class": "SimpleStrategy", "replication_factor": "2"}},
        ], ""
    raise AssertionError(template_id)


def test_scylla_topology_report_confirms_down_nodes_and_compares_hints(monkeypatch) -> None:
    primary = _pod(
        "cluster-dc1-rack1-0",
        labels={
            "scylla/cluster": "prod",
            "scylla/datacenter": "dc1",
            "scylla/rack": "rack1",
        },
    )
    secondary = _pod(
        "cluster-dc2-rack1-0",
        labels={
            "scylla/cluster": "prod",
            "scylla/datacenter": "dc2",
            "scylla/rack": "rack1",
        },
    )
    helm = _pod("scylla-0", namespace="data", labels={"app.kubernetes.io/name": "scylladb"})
    custom_calls: list[tuple[str, str, str]] = []

    class CustomApi:
        def list_namespaced_custom_object(self, **kwargs):
            custom_calls.append((kwargs["namespace"], kwargs["plural"], ""))
            if kwargs["namespace"] != "scylla":
                raise RuntimeError("404 not found")
            return {
                "items": [
                    {
                        "metadata": {"name": "prod", "namespace": "scylla"},
                        "spec": {
                            "datacenters": [
                                {"name": "dc1", "replicas": 1, "racks": [{"name": "rack1", "members": 1}]},
                                {"name": "dc2", "replicas": 2, "racks": [{"name": "rack1", "members": 2}]},
                            ]
                        },
                    }
                ]
            }

    def fake_nodetool(_namespace, pod_name, argv, container=None, timeout_seconds=45):
        command = argv[1]
        if command == "status":
            return (
                "Datacenter: dc1\n"
                "UN  10.0.0.1  2.1 MiB  2  33.3%  11111111-1111-1111-1111-111111111111  rack1\n"
                "Datacenter: dc2\n"
                "DN  10.0.0.2  ?  2  ?  22222222-2222-2222-2222-222222222222  rack1\n"
            )
        if command == "describecluster":
            return "Cluster Information:\n       Name: prod\nSchema versions:\n       aaaaaaaaaaaa-1111: [11111111]\n       bbbbbbbb-2222: [22222222]"
        if command == "gossipinfo":
            stale = int((datetime.now(timezone.utc) - timedelta(minutes=30)).timestamp())
            return f"/10.0.0.2:7000\n generation:{stale} heartbeat:12"
        if command == "statusgossip":
            return "UN  10.0.0.1\nDN  10.0.0.2"
        if command == "statusbinary":
            return "Running? 10.0.0.1  Yes\nRunning? 10.0.0.2  No"
        if command == "netstats":
            return "Sending file 0 bytes\nHints in transit were estimated at 128 bytes"
        if command == "describering":
            return "Tablet 0: owner host_id 11111111\nTablet 1: owner host_id 11111111\nTablet 2: owner host_id 22222222"
        raise AssertionError(command)

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: SimpleNamespace(api_client=object()))
    monkeypatch.setattr(
        scylla,
        "_scylladb_pod_candidates",
        lambda _v1, namespace, pod, selector: [primary]
        if pod
        else [primary, secondary, helm],
    )
    monkeypatch.setattr(scylla, "_scylladb_custom_objects", lambda _v1: CustomApi())
    monkeypatch.setattr(scylla, "_run_cql_template", _run_topology_query)
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)

    result = scylla.get_scylladb_topology_report(namespace="scylla", pod="cluster-dc1-rack1-0")

    assert "cluster-dc1-rack1-0" in result
    assert "cluster-dc2-rack1-0" in result
    assert "data/scylla-0" not in result
    assert "DC=dc1; rack=rack1; nodes=1" in result
    assert "DC=dc2; rack=rack1; nodes=1" in result
    assert "status=down" in result
    assert "second-node-confirmed down: 22222222-2222-2222-2222-222222222222" in result
    assert "Second node checked: scylla/cluster-dc2-rack1-0" in result
    assert "2 schema_version(s); disagreement suspected" in result
    assert "skew=yes" in result
    assert "Gossip staleness older than 900s: 1 endpoint(s)." in result
    assert "dc1=1, dc2=2" in result
    assert "Desired member total 3 differs from parsed runtime node count 2." in result
    assert "Replication/rack comparison: no RF-vs-rack mismatch" not in result
    assert "DC=dc1 RF=1 is less than observed rack_count=1" not in result
    assert "runtime racks by DC=dc1:1, dc2:1." in result
    assert "keyspace=orders; replication={'class': 'NetworkTopologyStrategy', 'dc1': '1', 'dc2': '2'}." in result
    assert "Hints in transit" not in result
    assert "hints_in_transit_bytes=128" in result
    assert "Tablet placement from nodetool describering orders" in result
    assert "All findings are advisory" in result
    assert "No topology, data, configuration, or Kubernetes state was changed" in result
    assert ("scylla", "scyllaclusters", "") in custom_calls
    assert all("system.peers_v2 unavailable" in result for _ in [0])


def test_scylla_topology_report_reports_missing_second_node_and_helm_hints(monkeypatch) -> None:
    pod = _pod("scylla-0", labels={"app.kubernetes.io/name": "scylladb"})
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])

    def fail_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        raise RuntimeError(f"{template_id} missing")

    def fail_nodetool(*_args, **_kwargs):
        return ""

    monkeypatch.setattr(scylla, "_run_cql_template", fail_query)
    monkeypatch.setattr(scylla, "_run_nodetool", fail_nodetool)

    result = scylla.get_scylladb_topology_report(namespace="data", pod="scylla-0")

    assert "No second database node was available" in result
    assert "Operator CRD desired topology: unavailable" in result
    assert "No node rows were parsed" in result
    assert "no down-node claim is asserted" in result
    assert "system.local topology metadata unavailable" in result


def test_scylla_workload_report_groups_clients_and_request_mix(monkeypatch) -> None:
    pod = _pod("scylla-0")

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_clients.v1":
            return [
                {
                    "client_type": "native",
                    "connection_stage": "CONNECTED",
                    "driver_name": "cassandra-driver",
                    "driver_version": "1.0.0",
                    "protocol_version": "5",
                    "shard_id": "0",
                    "ssl_enabled": "false",
                    "username": "copilot_app",
                },
                {
                    "client_type": "native",
                    "connection_stage": "CONNECTED",
                    "driver_name": "cassandra-driver",
                    "driver_version": "1.0.0",
                    "protocol_version": "5",
                    "shard_id": None,
                    "ssl_enabled": "false",
                    "username": "copilot_app",
                },
                {
                    "client_type": "alternator",
                    "connection_stage": "CONNECTED",
                    "driver_name": "dynamodb-client",
                    "driver_version": "2.0.0",
                    "protocol_version": "unknown",
                    "shard_id": "3",
                    "ssl_enabled": "true",
                    "username": "alternator_app",
                },
            ], ""
        if template_id == "scylladb_workload_metrics.v1":
            return [
                {"metric_name": "timeouts", "metric_type": "counter", "metric_value": "7"},
                {"metric_name": "unavailables", "metric_type": "counter", "metric_value": "2"},
            ], ""
        if template_id == "scylladb_node_slow_log.v1":
            return [
                {
                    "command": "BEGIN BATCH INSERT users (id) VALUES (1) IF NOT EXISTS",
                    "started_at": (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat(),
                },
                {
                    "command": "SELECT name FROM users WHERE id > 10",
                    "started_at": (datetime.now(timezone.utc) - timedelta(minutes=3)).isoformat(),
                },
                {"command": "", "started_at": (datetime.now(timezone.utc) - timedelta(minutes=3)).isoformat()},
            ], ""
        raise AssertionError(template_id)

    def fake_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=45):
        command = argv[1]
        if command == "info":
            return "Exception count : 3\nPending tasks : 12\nBlocked memory current : 64"
        if command == "proxyhistograms":
            return "Percentile  Latency\n50%  1ms\n99%  20ms"
        if command == "compactionstats":
            return "Pending compactions : 4\nActive compactions : 1"
        if command == "netstats":
            return "Hints in transit were estimated at 256 bytes"
        raise AssertionError(command)

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)

    result = scylla.get_scylladb_workload_report(namespace="scylla", pod="scylla-0", minutes=60)

    assert "driver=cassandra-driver; version=1.0.0" in result
    assert "missing_shard_rows=1" in result
    assert "type=alternator" in result
    assert "user=" in result
    assert "TLS=true" in result
    assert "timeouts=7" in result
    assert "unavailables=2" in result
    assert "Request mix in bounded slow-log sample" in result
    assert "'lwt': 1" in result
    assert "'range_scan': 1" in result
    assert "'batch': 1" in result
    assert "Exception count=3" in result
    assert "Pending tasks=12" in result
    assert "Pending compactions=4" in result
    assert "hints_in_transit_bytes=256" in result
    assert "Review LWT frequency" in result
    assert "Review batch use" in result
    assert "review range-scan shape" in result.lower()
    assert "10.0.0.1" not in result
    assert "copilot_app" not in result
    assert "alternator_app" not in result
    assert "password" not in result.lower()
    assert "No client, scheduling, retry, configuration, data, or Kubernetes state was changed" in result


def test_scylla_workload_report_treats_missing_sources_as_prerequisites(monkeypatch) -> None:
    pod = _pod("scylla-0")

    def fail_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        raise RuntimeError(f"{template_id} unavailable")

    def fail_nodetool(*_args, **_kwargs):
        return ""

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_cql_template", fail_query)
    monkeypatch.setattr(scylla, "_run_nodetool", fail_nodetool)

    result = scylla.get_scylladb_workload_report(namespace="scylla", pod="scylla-0")

    assert "system.clients unavailable" in result
    assert "selected system.metrics unavailable" in result
    assert "system_traces.node_slow_log unavailable" in result
    assert "No readable client rows" in result
    assert "request-mix and error inference is not available" in result
    assert "No workload recommendation" in result
    assert "advisory" in result.lower()


def test_scylla_workload_json_error_is_redacted(monkeypatch) -> None:
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(
        scylla,
        "_scylladb_pod_candidates",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("password=secret")),
    )

    result = scylla.get_scylladb_workload_report(output_mode="json")
    payload = json.loads(result)

    assert payload["tool"] == "get_scylladb_workload_report"
    assert payload["status"] == "error"
    assert "password=secret" not in payload["errors"][0]
    assert "password=<redacted>" in payload["errors"][0]


def test_scylla_report_templates_do_not_expose_client_identity() -> None:
    clients = scylla.render_scylladb_cql_template("scylladb_clients.v1").lower()
    assert "address" not in clients
    assert "username" in clients
    assert "hostname" not in clients
    assert "shard_id" in clients
