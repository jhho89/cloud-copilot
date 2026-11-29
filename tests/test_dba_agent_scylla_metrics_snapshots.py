from __future__ import annotations

import inspect
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
K8S_AGENTS = REPO_ROOT / "services" / "k8s-copilot" / "src" / "agents"
if str(K8S_AGENTS) not in sys.path:
    sys.path.insert(0, str(K8S_AGENTS))

from dba_agent import idle_metrics, scylla, tools  # noqa: E402
from dba_agent.idle_metrics import MetricSample  # noqa: E402


def _scylla_pod(
    name: str = "scylla-0",
    namespace: str = "scylla",
    *,
    scrape: bool = True,
    monitoring: bool = False,
) -> SimpleNamespace:
    labels = {"app.kubernetes.io/name": "scylla"}
    if monitoring:
        labels["scylladb-monitoring"] = "true"
    annotations = {"prometheus.io/scrape": "true", "prometheus.io/port": "9180"} if scrape else {}
    container = SimpleNamespace(
        name="scylla",
        image="scylladb/scylla:2025.1",
        ports=[SimpleNamespace(container_port=9180, name="prometheus")] if scrape else [],
    )
    return SimpleNamespace(
        metadata=SimpleNamespace(name=name, namespace=namespace, labels=labels, annotations=annotations),
        spec=SimpleNamespace(containers=[container]),
    )


def _point(timestamp: datetime, value: float) -> SimpleNamespace:
    return SimpleNamespace(
        interval=SimpleNamespace(end_time=timestamp),
        value=SimpleNamespace(double_value=value),
    )


def test_scylladb_metrics_endpoint_evidence_recovers_native_and_monitoring_sources() -> None:
    native = _scylla_pod()
    monitoring = _scylla_pod("scylla-1", scrape=False, monitoring=True)

    native_evidence = scylla._scylladb_metrics_endpoint_evidence(native)
    monitoring_evidence = scylla._scylladb_metrics_endpoint_evidence(monitoring)

    assert native_evidence[0]["source"] == "scylla_native_prometheus"
    assert native_evidence[0]["port"] == "9180"
    assert monitoring_evidence[0]["source"] == "scylladb_monitoring_pipeline"


def test_scylladb_service_monitor_selector_is_bounded_evidence(monkeypatch) -> None:
    pod = _scylla_pod()
    v1 = object()

    class CustomApi:
        def list_namespaced_custom_object(self, **kwargs):
            assert kwargs == {
                "group": "monitoring.coreos.com",
                "version": "v1",
                "namespace": "scylla",
                "plural": "servicemonitors",
            }
            return {
                "items": [
                    {
                        "metadata": {"name": "scylla"},
                        "spec": {
                            "selector": {"matchLabels": {"app.kubernetes.io/name": "scylla"}},
                            "endpoints": [{"port": "metrics"}],
                        },
                    }
                ]
            }

    monkeypatch.setattr(scylla, "_scylladb_custom_objects", lambda _v1: CustomApi())
    evidence, errors = scylla._scylladb_service_monitor_evidence(v1, "scylla", pod)

    assert evidence == [{"source": "service_monitor", "name": "scylla", "ports": "metrics"}]
    assert errors == []


def test_scylladb_metric_aliases_resolve_gmp_suffixes(monkeypatch) -> None:
    counter = SimpleNamespace(
        type="prometheus.googleapis.com/scylla_storage_proxy_coordinator_reads_local_node/counter"
    )
    gauge = SimpleNamespace(type="prometheus.googleapis.com/scylla_reactor_utilization/gauge")
    series = SimpleNamespace(
        metric=SimpleNamespace(labels={"namespace": "scylla", "pod": "scylla-0"}),
        resource=SimpleNamespace(labels={}),
        points=[
            _point(datetime(2026, 1, 1, tzinfo=timezone.utc), 100),
            _point(datetime(2026, 1, 1, 0, 5, tzinfo=timezone.utc), 130),
        ],
    )

    class MonitoringClient:
        def __init__(self, descriptors):
            self.descriptors = descriptors

        def list_metric_descriptors(self, request):
            assert request["filter"].startswith('metric.type = starts_with("prometheus.googleapis.com/")')
            return self.descriptors

        def list_time_series(self, request):
            assert "/counter" in request["filter"] or "/gauge" in request["filter"]
            assert 'one_of("scylla")' in request["filter"]
            return [series]

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: MonitoringClient([counter]))
    counter_metrics = scylla._read_scylladb_monitoring_series("prod", start, start + timedelta(minutes=5), "scylla", "scylla-0")
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: MonitoringClient([gauge]))
    gauge_metrics = scylla._read_scylladb_monitoring_series("prod", start, start + timedelta(minutes=5), "scylla", "scylla-0")

    assert "read_requests_total" in counter_metrics
    assert counter_metrics["read_requests_total"]["metric_type"] == counter.type
    assert "reactor_utilization" in gauge_metrics
    assert gauge_metrics["reactor_utilization"]["metric_type"] == gauge.type


def test_scylladb_counter_reset_is_restart_evidence_without_negative_rate() -> None:
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    samples = [
        MetricSample(start, 100.0),
        MetricSample(start + timedelta(seconds=50), 0.0),
        MetricSample(start + timedelta(seconds=100), 20.0),
    ]

    change = scylla._scylladb_metric_change(
        {"metric_type": "counter", "kind": "counter", "samples": samples},
        100.0,
    )

    assert change["change"] == 20.0
    assert change["rate_per_second"] == 0.2
    assert change["restarts"] == 1
    assert "restart" in change["note"]


def test_scylladb_latency_percentiles_use_quantile_labels() -> None:
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    samples = [
        MetricSample(start, 0.2, labels={"quantile": "0.5"}),
        MetricSample(start + timedelta(minutes=5), 0.4, labels={"quantile": "0.5"}),
        MetricSample(start, 0.8, labels={"quantile": "0.99"}),
        MetricSample(start + timedelta(minutes=5), 1.2, labels={"quantile": "0.99"}),
    ]

    result = scylla._scylladb_latency_percentiles({"samples": samples, "metric_type": "summary"})

    assert result["available"] is True
    assert result["p50"] == 0.4
    assert result["p99"] == 1.2


def test_scylladb_trends_render_human_and_json(monkeypatch) -> None:
    pod = _scylla_pod()
    api = SimpleNamespace(
        list_namespaced_pod=lambda **_kwargs: SimpleNamespace(items=[pod]),
        read_namespaced_pod=lambda **kwargs: pod,
    )
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    metrics = {
        "read_requests_total": {
            "metric_type": "prometheus.googleapis.com/scylla_storage_proxy_coordinator_reads_local_node/counter",
            "kind": "counter",
            "labels": {},
            "samples": [
                MetricSample(start, 100.0),
                MetricSample(start + timedelta(hours=1), 500.0),
            ],
        },
        "cache_hits_total": {
            "metric_type": "counter",
            "kind": "counter",
            "labels": {},
            "samples": [
                MetricSample(start, 80.0),
                MetricSample(start + timedelta(hours=1), 100.0),
            ],
        },
        "cache_misses_total": {
            "metric_type": "counter",
            "kind": "counter",
            "labels": {},
            "samples": [
                MetricSample(start, 20.0),
                MetricSample(start + timedelta(hours=1), 100.0),
            ],
        },
    }

    def fail_exec(*args, **kwargs):
        raise AssertionError("pod/exec must not be used for metrics trends")

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: api)
    monkeypatch.setattr(scylla, "_resolve_scylladb_metrics_project_id", lambda _requested: "prod")
    monkeypatch.setattr(scylla, "_read_scylladb_monitoring_series", lambda *args, **kwargs: metrics)
    monkeypatch.setattr(scylla, "_run_nodetool", fail_exec)
    monkeypatch.setattr(scylla, "_run_cql_template", fail_exec)

    human = scylla.get_scylladb_metrics_trends("scylla", "scylla-0", hours=1)
    payload = json.loads(
        scylla.get_scylladb_metrics_trends("scylla", "scylla-0", hours=1, output_mode="json")
    )

    assert "read_requests_total: latest=500, change=400" in human
    assert "Derived cache hit rate: 20.0%" in human
    assert "No changes were made" in human
    assert payload["schema_version"] == scylla.SCYLLADB_STRUCTURED_SCHEMA_VERSION
    assert payload["tool"] == "get_scylladb_metrics_trends"
    assert payload["status"] == "ok"
    assert payload["metadata"]["endpoint_discovered"] is True
    assert payload["metadata"]["trends"]["read_requests_total"]["rate_per_second"] == 400 / 3600
    assert payload["metadata"]["cache_hit_rate"] == 0.2


def test_scylladb_missing_metrics_reports_prerequisite_without_pod_exec(monkeypatch) -> None:
    pod = _scylla_pod()
    api = SimpleNamespace(
        list_namespaced_pod=lambda **_kwargs: SimpleNamespace(items=[pod]),
        read_namespaced_pod=lambda **kwargs: pod,
    )
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: api)
    monkeypatch.setattr(scylla, "_resolve_scylladb_metrics_project_id", lambda _requested: "prod")
    monkeypatch.setattr(scylla, "_read_scylladb_monitoring_series", lambda *args, **kwargs: {})

    def fail_exec(*args, **kwargs):
        raise AssertionError("pod/exec must not be used for metrics trends")

    monkeypatch.setattr(scylla, "_run_nodetool", fail_exec)
    monkeypatch.setattr(scylla, "_run_cql_template", fail_exec)

    human = scylla.get_scylladb_metrics_trends("scylla", "scylla-0")
    payload = json.loads(scylla.get_scylladb_metrics_trends("scylla", "scylla-0", output_mode="json"))

    assert "pod/exec is not a trend fallback" in human
    assert payload["status"] == "error"
    assert "pod/exec is not a trend fallback" in payload["errors"][0]


def _snapshot_tables(position: str) -> str:
    values = {
        "first": ("Table: shop.orders", 10, 100_000, 20, 30, 2.5, 4.5),
        "second": ("Table: shop.orders", 14, 104_000, 25, 36, 3.0, 5.0),
    }[position]
    _, sstables, space, reads, writes, read_latency, write_latency = values
    return "\n".join(
        [
            "Table: system.local",
            "SSTable count: 1",
            "Space used (live): 100",
            "Read Count: 1",
            "Write Count: 1",
            "Table: shop.orders",
            f"SSTable count: {sstables}",
            f"Space used (live): {space:,}",
            f"Read Count: {reads}",
            f"Write Count: {writes}",
            f"Read Latency: {read_latency} ms",
            f"Write Latency: {write_latency} ms",
        ]
    )


def test_scylladb_snapshot_diff_reads_selected_values_and_uses_bounded_wait(monkeypatch) -> None:
    pod = _scylla_pod(name="scylla-0")
    api = SimpleNamespace(
        list_namespaced_pod=lambda **_kwargs: SimpleNamespace(items=[pod]),
        read_namespaced_pod=lambda **kwargs: pod,
    )
    calls: list[str] = []
    sleeps: list[int] = []

    def fake_nodetool(_namespace, _pod, command, container=None, timeout_seconds=45):
        calls.append(command[1])
        position = "first" if len(calls) <= 4 else "second"
        tables = _snapshot_tables(position)
        if command[1] == "tablestats":
            return tables
        if command[1] == "info":
            return "Read Latency: 2.0 ms\nWrite Latency: 3.0 ms\nException count: 0\nPending tasks: 1"
        if command[1] == "compactionstats":
            return "Pending compactions: 3"
        if command[1] == "netstats":
            return "Hints in transit: 2 KB"
        raise AssertionError(f"unexpected nodetool command: {command}")

    def fake_cql(*args, **kwargs):
        return [{"client_type": "cql"}], ""

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: api)
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)
    monkeypatch.setattr(scylla, "_run_cql_template", fake_cql)
    monkeypatch.setattr(scylla.time, "sleep", lambda seconds: sleeps.append(seconds))

    human = scylla.get_scylladb_snapshot_diff("scylla", "scylla-0", interval_minutes=1)
    payload = json.loads(
        scylla.get_scylladb_snapshot_diff(
            "scylla",
            "scylla-0",
            interval_minutes=1,
            output_mode="json",
        )
    )

    assert sleeps == [60, 60]
    assert calls.count("tablestats") == 4
    assert "read_count_total: 20 -> 25 (change=5, rate=0.0833333/s)" in human
    assert "sstable_count: 10 -> 14 (change=4, rate=0.0666667/s)" in human
    assert "contains no credentials, secrets, or raw command output" in human
    assert payload["schema_version"] == scylla.SCYLLADB_STRUCTURED_SCHEMA_VERSION
    assert payload["tool"] == "get_scylladb_snapshot_diff"
    assert payload["status"] == "ok"
    assert payload["metadata"]["snapshots"][0]["retained_sources"] == [
        "compactionstats",
        "netstats",
        "nodetool_info",
        "system_clients",
        "tablestats",
    ]
    assert not {"password", "credential", "raw_output"} & set(payload["metadata"])


def test_scylladb_snapshot_counter_reset_is_not_negative(monkeypatch) -> None:
    interval_seconds = 60
    first = {"tablestats": {"read_count_total": 100.0}}
    second = {"tablestats": {"read_count_total": 20.0}}

    delta = scylla._scylladb_snapshot_delta(first, second, interval_seconds)["read_count_total"]

    assert delta["change"] == 0.0
    assert delta["rate_per_second"] == 0.0
    assert delta["restart_or_reset"] is True


def test_scylladb_tools_expose_structured_output_contract() -> None:
    tools = [
        "get_scylladb_slow_queries",
        "recommend_scylladb_data_model",
        "get_scylladb_compaction_report",
        "get_scylladb_resource_report",
        "analyze_scylladb_partitions",
        "get_scylladb_topology_report",
        "get_scylladb_workload_report",
        "get_scylladb_remediation_recommendations",
        "get_scylladb_metrics_trends",
        "get_scylladb_snapshot_diff",
    ]
    for name in tools:
        signature = inspect.signature(getattr(scylla, name))
        assert "output_mode" in signature.parameters
        assert signature.parameters["output_mode"].default == "human"


def test_documentation_and_agent_contracts_match_scylladb_tools() -> None:
    doc = (REPO_ROOT / "services/k8s-copilot/docs/scylladb-dba.md").read_text()
    rbac = (REPO_ROOT / "docs/dba-rbac.md").read_text()
    service_readme = (REPO_ROOT / "services/k8s-copilot/README.md").read_text()
    top_readme = (REPO_ROOT / "README.md").read_text()
    agent_source = (REPO_ROOT / "services/k8s-copilot/src/agents/dba_agent/agent.py").read_text()
    orchestrator = (REPO_ROOT / "services/k8s-copilot/src/agents/kubernetes_copilot/agent.py").read_text()

    for text in (doc, rbac, service_readme, agent_source, orchestrator):
        assert "get_scylladb_metrics_trends" in text
        assert "get_scylladb_snapshot_diff" in text
    assert "ScyllaDB trends" in top_readme
    for topic in (
        "cloud-copilot.dba.scylladb.v1",
        "DBA_SCYLLADB_METRICS_PROJECT_ID",
        "scylla_*",
        "1-60 minutes",
        "counter decreases",
    ):
        assert topic in doc
