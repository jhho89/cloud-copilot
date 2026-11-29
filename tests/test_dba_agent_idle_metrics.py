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
COST_AGENTS = REPO_ROOT / "services" / "cost-copilot" / "src" / "agents"
if str(K8S_AGENTS) not in sys.path:
    sys.path.insert(0, str(K8S_AGENTS))
if str(COST_AGENTS) not in sys.path:
    sys.path.insert(0, str(COST_AGENTS))

from dba_agent import idle_metrics  # noqa: E402
from cost_analysis_agent import db_cost_tools  # noqa: E402


END_TIME = datetime(2026, 1, 3, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _short_window_and_no_baseline(monkeypatch):
    # The production minimum window is 7 days; the fixtures only carry 2 days of samples.
    monkeypatch.setenv("DBA_IDLE_ASSESSMENT_MIN_DAYS", "1")
    monkeypatch.setenv("DBA_IDLE_MIN_DATA_COVERAGE", "0")


def _timestamp(day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 1, day, hour, minute, tzinfo=timezone.utc)


def _point(timestamp: datetime, value: float) -> SimpleNamespace:
    return SimpleNamespace(
        interval=SimpleNamespace(end_time=timestamp),
        value=SimpleNamespace(double_value=value),
    )


def _labels(namespace: str, pod: str, container: str = "database") -> SimpleNamespace:
    return SimpleNamespace(labels={"namespace": namespace, "pod": pod, "container": container})


def _series(namespace: str, pod: str, container: str = "database", points: list[SimpleNamespace] | None = None):
    return SimpleNamespace(metric=_labels(namespace, pod, container), resource=SimpleNamespace(labels={"cluster": "test-cluster"}), points=points or [])


def _database_profile_pod(
    db_type: str,
    exporter: bool,
    *,
    eligible: bool = True,
    persistent: bool = False,
    owner: str = "platform-data",
    environment: str = "staging",
    role: str = "primary",
    pod_name: str | None = None,
) -> SimpleNamespace:
    images = {"mysql": "mysql:8.0", "mariadb": "mariadb:11", "redis": "redis:7", "valkey": "valkey/valkey:8.0", "clickhouse": "clickhouse/clickhouse-server:24.8"}
    labels = {"app.kubernetes.io/name": db_type, "app.kubernetes.io/instance": db_type, "team": owner}
    if environment:
        labels["environment"] = environment
    if role:
        labels["app.kubernetes.io/component"] = role
    containers = [
        SimpleNamespace(
            name="database",
            image=images[db_type],
            resources=SimpleNamespace(requests={"cpu": "500m", "memory": "1Gi"}, limits={"cpu": "1", "memory": "2Gi"}),
        )
    ]
    if exporter:
        exporter_image = {"mysql": "prom/mysqld-exporter:v0.15", "mariadb": "prom/mysqld-exporter:v0.15", "redis": "oliver006/redis_exporter:v1.70", "valkey": "valkey-exporter:v1.7", "clickhouse": "altinity/metrics-exporter:v0.1"}[db_type]
        containers.append(SimpleNamespace(name="metrics", image=exporter_image))
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=pod_name or f"{db_type}-0",
            namespace="database",
            labels=labels,
            annotations={
                "cloud-copilot.ai/cost-review": "eligible" if eligible else "not-eligible",
                "prometheus.io/scrape": "true" if exporter else "false",
                "prometheus.io/port": "9104",
                "prometheus.io/path": "/metrics",
            },
            owner_references=[SimpleNamespace(kind="StatefulSet", name=db_type, controller=True)],
        ),
        spec=SimpleNamespace(
            node_name="gke-pool-1-abc",
            containers=containers,
            volumes=[SimpleNamespace(name="data", persistent_volume_claim=SimpleNamespace(claim_name=f"{db_type}-data"))] if persistent else [],
        ),
        status=SimpleNamespace(phase="Running"),
    )


class FakeCoreApi:
    def __init__(self, pods: list[SimpleNamespace], namespace: str = "database", namespace_labels: dict[str, str] | None = None) -> None:
        self.pods = pods
        self.namespace = namespace
        self.namespace_labels = {"environment": "staging"} if namespace_labels is None else namespace_labels
        self.claims: list[SimpleNamespace] | None = None

    def list_namespaced_pod(self, namespace: str):
        assert namespace == self.namespace
        return SimpleNamespace(items=self.pods)

    def list_pod_for_all_namespaces(self):
        return SimpleNamespace(items=self.pods)

    def read_namespace(self, namespace: str):
        return SimpleNamespace(metadata=SimpleNamespace(labels=self.namespace_labels))

    def list_persistent_volume_claim_for_all_namespaces(self):
        if self.claims is not None:
            return SimpleNamespace(items=self.claims)
        claims = []
        for pod in self.pods:
            for volume in getattr(pod.spec, "volumes", None) or []:
                claim_name = volume.persistent_volume_claim.claim_name
                claims.append(
                    SimpleNamespace(
                        metadata=SimpleNamespace(name=claim_name, namespace=self.namespace),
                        status=SimpleNamespace(phase="Bound"),
                        spec=SimpleNamespace(resources={"requests": {"storage": "10Gi"}}),
                    )
                )
        return SimpleNamespace(items=claims)

    def list_node(self):
        return SimpleNamespace(
            items=[
                SimpleNamespace(
                    metadata=SimpleNamespace(
                        name="gke-pool-1-abc",
                        labels={
                            "cloud.google.com/gke-nodepool": "db-pool",
                            "node.kubernetes.io/machine-type": "e2-standard-4",
                        },
                    )
                )
            ]
        )


class FakeBatchApi:
    def __init__(self, cronjobs: list[SimpleNamespace] | None = None) -> None:
        self.cronjobs = cronjobs or []

    def list_cron_job_for_all_namespaces(self):
        return SimpleNamespace(items=self.cronjobs)


class FakeMonitoringApi:
    def __init__(self, series: dict[str, list[SimpleNamespace]]) -> None:
        self.series = series
        self.descriptor_calls = 0
        self.series_calls = 0

    def list_metric_descriptors(self, request: dict):
        self.descriptor_calls += 1
        if request["filter"].startswith('metric.type = starts_with("prometheus.googleapis.com/') is False:
            return []
        return [
            SimpleNamespace(type=metric_type)
            for metric_type in self.series
            if metric_type.startswith("prometheus.googleapis.com/")
        ]

    def list_time_series(self, request: dict):
        self.series_calls += 1
        metric_type = request["filter"].split('"')[1]
        return self.series.get(metric_type, [])


def _profile_series(db_type: str) -> dict[str, list[SimpleNamespace]]:
    if db_type in {"mysql", "mariadb"}:
        aliases = {
            "mysql_global_status_queries": "counter",
            "mysql_global_status_threads_running": "gauge",
            "mysql_global_status_threads_connected": "gauge",
        }
    elif db_type in {"redis", "valkey"}:
        aliases = {
            "redis_commands_processed_total": "counter",
            "redis_connected_clients": "gauge",
        }
    else:
        aliases = {
            "ClickHouseProfileEvents_Query": "counter",
            "ClickHouseMetrics_Query": "gauge",
            "ClickHouseMetrics_Connection": "gauge",
            "ClickHouseMetrics_Merge": "gauge",
        }
    series: dict[str, list[SimpleNamespace]] = {}
    for metric_name, kind in aliases.items():
        metric_type = f"prometheus.googleapis.com/{metric_name}/{kind}"
        if kind == "counter":
            points = []
            for day in (1, 2):
                for hour in range(4):
                    points.extend(
                        [
                            _point(_timestamp(day, hour), 0.0),
                            _point(_timestamp(day, hour, 30), 0.0),
                        ]
                    )
        else:
            points = [_point(_timestamp(1, hour), 0.01 if metric_name.endswith("running") else 2) for hour in range(4)]
            points.extend(_point(_timestamp(2, hour), 0.01 if metric_name.endswith("running") else 2) for hour in range(4))
        series[metric_type] = [_series("database", f"{db_type}-0", points=points)]
    return series


def _clickhouse_series_for_pods(pod_names: list[str], busy_pods: set[str] | None = None) -> dict[str, list[SimpleNamespace]]:
    aliases = {
        "ClickHouseProfileEvents_Query": "counter",
        "ClickHouseMetrics_Query": "gauge",
        "ClickHouseMetrics_Connection": "gauge",
        "ClickHouseMetrics_Merge": "gauge",
    }
    busy_pods = busy_pods or set()
    series: dict[str, list[SimpleNamespace]] = {}
    for metric_name, kind in aliases.items():
        metric_type = f"prometheus.googleapis.com/{metric_name}/{kind}"
        samples = []
        for pod_name in pod_names:
            points = []
            busy = pod_name in busy_pods
            for day in (1, 2):
                for hour in range(4):
                    if kind == "counter":
                        points.extend(
                            [
                                _point(_timestamp(day, hour), 0.0),
                                _point(_timestamp(day, hour, 30), 0.0 if not busy else 3600.0),
                            ]
                        )
                    else:
                        points.append(_point(_timestamp(day, hour), 2))
            samples.append(_series("database", pod_name, points=points))
        series[metric_type] = samples
    return series


def _clickhouse_ingest_series(pod_name: str) -> dict[str, list[SimpleNamespace]]:
    aliases = {
        "ClickHouseProfileEvents_InsertedRows": "counter",
        "ClickHouseMetrics_Query": "gauge",
        "ClickHouseMetrics_Connection": "gauge",
        "ClickHouseMetrics_Merge": "gauge",
    }
    series: dict[str, list[SimpleNamespace]] = {}
    for metric_name, kind in aliases.items():
        points = []
        for day in (1, 2):
            for hour in range(4):
                if kind == "counter":
                    points.extend([_point(_timestamp(day, hour), 0.0), _point(_timestamp(day, hour, 30), 3600.0)])
                else:
                    points.append(_point(_timestamp(day, hour), 2))
        series[f"prometheus.googleapis.com/{metric_name}/{kind}"] = [_series("database", pod_name, points=points)]
    return series


def _gke_series() -> dict[str, list[SimpleNamespace]]:
    types = {
        "kubernetes.io/container/cpu/request_utilization": 0.01,
        "kubernetes.io/container/cpu/limit_utilization": 0.005,
        "kubernetes.io/container/memory/request_utilization": 0.2,
        "kubernetes.io/container/memory/limit_utilization": 0.1,
        "kubernetes.io/container/network/sent_bytes_count": "counter",
        "kubernetes.io/container/network/received_bytes_count": "counter",
    }
    series = {}
    for metric_type, value in types.items():
        kind = "counter" if value == "counter" else "gauge"
        if kind == "counter":
            points = []
            for day in (1, 2):
                for hour in range(4):
                    points.extend([_point(_timestamp(day, hour), 0.0), _point(_timestamp(day, hour, 30), 0.0)])
        else:
            points = [_point(_timestamp(1, hour), value) for hour in range(4)]
            points.extend(_point(_timestamp(2, hour), value) for hour in range(4))
        series[metric_type] = [
            SimpleNamespace(
                metric=SimpleNamespace(labels={"namespace_name": "database", "pod_name": "mysql-0", "container_name": "database"}),
                resource=SimpleNamespace(labels={}),
                points=points,
            )
        ]
    return series


def _profile_series_for_pods(db_type: str, pod_names: list[str]) -> dict[str, list[SimpleNamespace]]:
    single_pod_series = _profile_series(db_type)
    series = {}
    for metric_type, samples in single_pod_series.items():
        points = samples[0].points
        series[metric_type] = [_series("database", pod_name, points=points) for pod_name in pod_names]
    return series


def _gke_series_for_pods(pod_names: list[str]) -> dict[str, list[SimpleNamespace]]:
    single_pod_series = _gke_series()
    series = {}
    for metric_type, samples in single_pod_series.items():
        points = samples[0].points
        series[metric_type] = [samples[0]] + [
            SimpleNamespace(
                metric=SimpleNamespace(labels={"namespace_name": "database", "pod_name": pod_name, "container_name": "database"}),
                resource=SimpleNamespace(labels={}),
                points=points,
            )
            for pod_name in pod_names[1:]
        ]
    return series


def _assessment_fixtures(
    db_type: str,
    *,
    exporter: bool = True,
    eligible: bool = True,
    persistent: bool = False,
    owner: str = "platform-data",
    environment: str = "staging",
    role: str = "primary",
    with_backup: bool = True,
    backup_active: bool = False,
    series: dict[str, list[SimpleNamespace]] | None = None,
):
    pod = _database_profile_pod(
        db_type,
        exporter,
        eligible=eligible,
        persistent=persistent,
        owner=owner,
        environment=environment,
        role=role,
    )
    core = FakeCoreApi([pod], namespace_labels={"environment": "staging"} if environment else {})
    backup = None
    if with_backup:
        backup = SimpleNamespace(
            metadata=SimpleNamespace(name=f"{db_type}-backup", namespace="database", labels={}),
            spec=SimpleNamespace(schedule="0 2 * * *"),
            status=SimpleNamespace(
                last_schedule_time=END_TIME - timedelta(hours=2),
                active=[SimpleNamespace(name=f"{db_type}-backup-123")] if backup_active else [],
            ),
        )
    profile_series = series if series is not None else _profile_series(db_type)
    monitoring = FakeMonitoringApi({**profile_series, **_gke_series()})
    return pod, core, backup, monitoring


def _run_assessment(monkeypatch, db_type: str, *, days: int = 2, output_mode: str = "json", **fixture_options):
    pod, core, backup, monitoring = _assessment_fixtures(db_type, **fixture_options)
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: core)
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: monitoring)
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([] if backup is None else [backup]))
    raw = idle_metrics.collect_database_idle_assessment(
        db_type,
        namespace="database",
        pod=f"{db_type}-0",
        days=days,
        project_id="example-project",
        output_mode=output_mode,
    )
    return raw, json.loads(raw) if output_mode == "json" else None


@pytest.mark.parametrize("db_type", ["mysql", "mariadb", "redis", "valkey"])
def test_builtin_profile_registry(db_type: str) -> None:
    profile = idle_metrics.DATABASE_PROFILES[db_type]
    assert profile.db_type == db_type
    assert profile.required_metrics
    assert all(name in profile.kinds for name in profile.required_metrics)
    assert profile.exporter_identities
    if db_type in {"mysql", "mariadb"}:
        assert profile.exporter_recommendation == "mysqld_exporter"
        assert profile.active_thread_metric == "active_threads"
    elif db_type == "redis":
        assert profile.exporter_recommendation == "redis_exporter"
    else:
        assert profile.exporter_recommendation == "valkey-exporter"


def test_mysql_assessment_is_candidate_with_existing_exporter(monkeypatch) -> None:
    raw, payload = _run_assessment(monkeypatch, "mysql", persistent=True)

    assert payload["schema_version"] == "cloud-copilot.dba.idle-cost.v1"
    assert payload["status"] == "ok"
    workload = payload["data"]["workloads"][0]
    assert workload["namespace"] == "database"
    assert workload["pod"] == "mysql-0"
    assert workload["classification"] == "candidate"
    assert workload["node_name"] == "gke-pool-1-abc"
    assert workload["controller_type"] == "StatefulSet"
    assert workload["controller_name"] == "mysql"
    assert workload["owner"] == "platform-data"
    assert workload["environment"] == "staging"
    assert workload["eligibility_evidence"] == "annotation=eligible"
    assert workload["metrics"]["p95_work_per_second"] == 0
    assert workload["metrics"]["mean_active_threads"] == 0.01
    assert workload["metrics"]["p95_cpu_fraction"] == 0.01
    assert workload["metrics"]["zero_work_hour_ratio"] == 1.0
    assert workload["metrics_prerequisite"] == "none"
    assert workload["exporters"][0]["source"] == "sidecar"
    assert workload["kubernetes"]["node_pool"] == "db-pool"
    assert workload["kubernetes"]["resource_envelope"]["requests"]
    assert workload["kubernetes"]["persistent_volume_claims"]["mounted"] == ["mysql-data"]
    assert payload["metadata"]["project_id"] == "example-project"
    assert payload["metadata"]["window_days"] == 2
    assert payload["metadata"]["metrics_source"] == "cloud_monitoring"
    assert payload["metadata"]["missing_metrics"] == []


def test_mysql_assessment_represents_every_matching_workload(monkeypatch) -> None:
    pod_names = ["mysql-0", "mysql-1"]
    pods = [
        _database_profile_pod("mysql", True, pod_name=pod_name, persistent=True)
        for pod_name in pod_names
    ]
    core = FakeCoreApi(pods)
    monitoring = FakeMonitoringApi({**_profile_series_for_pods("mysql", pod_names), **_gke_series_for_pods(pod_names)})
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: core)
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: monitoring)
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="mysql-backup", namespace="database", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([backup]))

    raw = idle_metrics.collect_database_idle_assessment(
        "mysql",
        namespace="database",
        days=2,
        project_id="example-project",
        output_mode="json",
    )
    payload = json.loads(raw)

    assert payload["metadata"]["pod_count"] == 2
    assert [workload["pod"] for workload in payload["data"]["workloads"]] == pod_names
    assert all(workload["classification"] == "candidate" for workload in payload["data"]["workloads"])
    assert all(workload["kubernetes"]["persistent_volume_claims"]["mounted"] for workload in payload["data"]["workloads"])


def test_dba_envelope_is_compatible_with_cost_copilot_contract(monkeypatch) -> None:
    pod_names = ["mysql-0", "mysql-1"]
    pods = [_database_profile_pod("mysql", True, pod_name=pod_name) for pod_name in pod_names]
    core = FakeCoreApi(pods)
    monitoring = FakeMonitoringApi({**_profile_series_for_pods("mysql", pod_names), **_gke_series_for_pods(pod_names)})
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: core)
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: monitoring)
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([]))

    raw = idle_metrics.collect_database_idle_assessment(
        "mysql",
        namespace="database",
        days=2,
        project_id="example-project",
        output_mode="json",
    )
    validated = db_cost_tools.parse_idle_assessment(raw)

    assert validated["schema_version"] == idle_metrics.SCHEMA_VERSION
    assert len(validated["data"]["workloads"]) == 2
    required = {
        "namespace", "pod", "db_type", "node_name", "controller_name", "controller_type",
        "classification", "metrics", "risks", "labels",
    }
    for workload in validated["data"]["workloads"]:
        assert required <= set(workload)
        assert set(workload["metrics"]) >= {
            "p95_work_per_second", "mean_active_threads", "p95_cpu_fraction", "zero_work_hour_ratio",
        }
    modeled = db_cost_tools.build_idle_cost_result(validated, [], 14)
    assert [item["workload"]["pod"] for item in modeled["workloads"]] == pod_names


def test_redis_alias_and_connection_does_not_establish_idleness(monkeypatch) -> None:
    series = {**_profile_series("redis"), **_gke_series()}
    work_type = "prometheus.googleapis.com/redis_commands_processed_total/counter"
    cpu_type = "kubernetes.io/container/cpu/request_utilization"
    series[work_type][0].points = []
    for day in (1, 2):
        for hour in range(4):
            series[work_type][0].points.extend(
                [
                    _point(_timestamp(day, hour), 0.0),
                    _point(_timestamp(day, hour, 30), 3600.0),
                ]
            )
    series[cpu_type][0].points = [_point(_timestamp(1, hour), 0.8) for hour in range(4)]
    series[cpu_type][0].points.extend(_point(_timestamp(2, hour), 0.8) for hour in range(4))

    raw, payload = _run_assessment(monkeypatch, "redis", series=series)

    assert payload["metadata"]["resolved_metrics"] == ["connected_clients", "work_total"]
    assert payload["data"]["workloads"][0]["classification"] == "active"


def test_valkey_assessment_uses_alternate_work_alias(monkeypatch) -> None:
    series = _profile_series("valkey")
    replacement = {
        "prometheus.googleapis.com/redis_total_commands_processed/counter": series.pop(
            "prometheus.googleapis.com/redis_commands_processed_total/counter"
        )
    }
    raw, payload = _run_assessment(monkeypatch, "valkey", series={**series, **replacement})

    assert payload["metadata"]["resolved_metrics"] == ["connected_clients", "work_total"]
    assert payload["data"]["workloads"][0]["db_type"] == "valkey"
    assert payload["metadata"]["exporter_recommendation"] == "valkey-exporter"


def test_missing_exporter_returns_profile_recommendation_and_no_exec(monkeypatch) -> None:
    raw, payload = _run_assessment(monkeypatch, "valkey", exporter=False, series={})

    workload = payload["data"]["workloads"][0]
    assert workload["metrics_prerequisite"] == "missing_exporter"
    assert workload["recommendation"].startswith("Install or enable an existing valkey-exporter")
    assert payload["metadata"]["exporter_discovered"] is False
    assert payload["metadata"]["metrics_prerequisite"] == "missing_exporter"
    assert set(payload["metadata"]["missing_metrics"]) == {"connected_clients", "work_total"}


def test_hourly_aggregation_and_counter_reset(monkeypatch) -> None:
    start = END_TIME - timedelta(hours=4)
    metric = {
        "kind": "counter",
        "samples": [
            idle_metrics.MetricSample(END_TIME - timedelta(hours=4), 0),
            idle_metrics.MetricSample(END_TIME - timedelta(hours=3), 100),
            idle_metrics.MetricSample(END_TIME - timedelta(hours=2), 50),
            idle_metrics.MetricSample(END_TIME - timedelta(hours=1), 50),
        ],
    }
    aggregate = idle_metrics.aggregate_hourly(metric, start, END_TIME)

    assert len(aggregate["values"]) == 2
    assert aggregate["restarts"] == 1
    assert aggregate["values"][0] == pytest.approx(100 / 3600)
    assert aggregate["values"][1:] == [0.0]


def test_metric_alias_label_matching_uses_namespace_and_pod(monkeypatch) -> None:
    aliases = {"work_total": ("redis_commands_processed_total", "redis_total_commands_processed")}
    kinds = {"work_total": "counter"}
    wrong_namespace = SimpleNamespace(
        metric=_labels("other", "redis-0"),
        points=[_point(_timestamp(1, 0), 100)],
    )
    matching = SimpleNamespace(
        metric=_labels("database", "redis-0"),
        points=[_point(_timestamp(1, 0), 100)],
    )
    monitoring = FakeMonitoringApi(
        {
            "prometheus.googleapis.com/redis_total_commands_processed/counter": [
                wrong_namespace,
                matching,
            ]
        }
    )
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: monitoring)
    metrics = idle_metrics.read_monitoring_series(
        "example-project",
        _timestamp(1, 0),
        _timestamp(2, 0),
        [("database", "redis-0")],
        aliases,
        kinds,
    )

    assert list(metrics) == ["work_total"]
    assert metrics["work_total"]["metric_type"] == "prometheus.googleapis.com/redis_total_commands_processed/counter"


def test_missing_required_series_blocks_rather_than_marks_idle(monkeypatch) -> None:
    profile = idle_metrics.DATABASE_PROFILES["mysql"]
    metrics = {"work_total": {"samples": [idle_metrics.MetricSample(_timestamp(1, 0), 0)]}}
    classification, reasons = idle_metrics._classification(
        profile,
        metrics,
        {"p95": 0.0, "zero_work_hour_ratio": 1.0, "restarts": 0},
        0.0,
        0.0,
        idle_metrics.classification_thresholds(),
        [],
    )

    assert classification == "blocked"
    assert any("connected_clients" in reason for reason in reasons)


def test_replica_role_and_missing_owner_block_shutdown(monkeypatch) -> None:
    raw, payload = _run_assessment(
        monkeypatch,
        "redis",
        role="replica",
        owner="",
        environment="",
    )

    workload = payload["data"]["workloads"][0]
    assert workload["classification"] == "blocked"
    assert {"replication_failover_role", "ownership_missing", "environment_missing"} <= set(workload["risks"])
    assert workload["recommendation"].startswith("Do not recommend shutdown")


def test_not_eligible_and_active_backup_block_candidate(monkeypatch) -> None:
    raw, payload = _run_assessment(
        monkeypatch,
        "mysql",
        eligible=False,
        role="primary",
        persistent=True,
        backup_active=True,
    )

    workload = payload["data"]["workloads"][0]
    assert workload["classification"] == "blocked"
    assert "not_cost_review_eligible" in workload["risks"]
    assert "primary_with_active_backup" in workload["risks"]


def test_human_output_and_invalid_parameters(monkeypatch) -> None:
    human, _ = _run_assessment(monkeypatch, "mysql", output_mode="human")
    assert "Database idle-cost assessment" in human
    assert "mysql-0 (mysql): candidate" in human

    payload = json.loads(idle_metrics.collect_database_idle_assessment("mongodb", days=2))
    assert payload["status"] == "error"
    assert "Unsupported database type" in payload["errors"][0]

    payload = json.loads(idle_metrics.collect_database_idle_assessment("mysql", days=32))
    assert payload["status"] == "error"
    assert "days must be between 1 and 31" in payload["errors"][0]

    monkeypatch.setenv("DBA_IDLE_ASSESSMENT_MIN_DAYS", "2")
    payload = json.loads(idle_metrics.collect_database_idle_assessment("mysql", days=1))
    assert payload["status"] == "error"
    assert "days must be between 1 and 31" in payload["errors"][0]


def test_idle_connections_with_nonzero_work_are_active(monkeypatch) -> None:
    profile = idle_metrics.DATABASE_PROFILES["redis"]
    work = {"p95": 0.2, "zero_work_hour_ratio": 0.0, "restarts": 0}
    classification, reasons = idle_metrics._classification(
        profile,
        {
            "work_total": {"samples": [idle_metrics.MetricSample(_timestamp(1, 0), 0)]},
            "connected_clients": {"samples": [idle_metrics.MetricSample(_timestamp(1, 0), 50)]},
        },
        work,
        None,
        0.2,
        idle_metrics.classification_thresholds(),
        [],
    )

    assert classification == "active"
    assert any("work p95" in reason for reason in reasons)


def test_assessment_only_reads_kubernetes_and_cloud_monitoring() -> None:
    source = inspect.getsource(idle_metrics)
    forbidden = (
        "connect_get_namespaced_pod_exec",
        "stream.stream",
        "read_namespaced_secret",
        "create_namespaced_",
        "patch_namespaced_",
        "replace_namespaced_",
        "delete_namespaced_",
    )
    assert not any(term in source for term in forbidden)
    signature = inspect.signature(idle_metrics.collect_database_idle_assessment)
    assert not any(name in {"credential", "password", "token", "secret"} for name in signature.parameters)


# --- Regression tests for review blockers -----------------------------------


def _pod(name="mysql-0", namespace="database", labels=None, containers=None, owner=("StatefulSet", "mysql")):
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=name,
            namespace=namespace,
            labels=labels or {},
            annotations={},
            owner_references=[SimpleNamespace(kind=owner[0], name=owner[1], controller=True)],
        ),
        spec=SimpleNamespace(
            node_name="n1",
            containers=containers
            or [SimpleNamespace(name="database", image="mysql:8"), SimpleNamespace(name="metrics", image="prom/mysqld-exporter")],
            volumes=[],
        ),
    )


def test_database_containers_excludes_exporter_sidecar() -> None:
    pod = _pod(containers=[SimpleNamespace(name="metrics", image="prom/mysqld-exporter"), SimpleNamespace(name="database", image="mysql:8")])
    assert [container.name for container in idle_metrics._database_containers(pod, "mysql")] == ["database"]


def test_exporter_only_pod_is_not_a_database_workload() -> None:
    pod = _pod(name="mysql-exporter-abc", containers=[SimpleNamespace(name="exporter", image="prom/mysqld-exporter")])
    assert not idle_metrics._matches_profile(pod, "mysql")
    assert idle_metrics._matches_profile(_pod(), "mysql")


def test_metric_labels_require_matching_namespace_and_pod() -> None:
    targets = [("a", "mysql-0")]
    assert idle_metrics.metric_matches_target({"namespace": "a", "pod": "mysql-0"}, targets)
    assert not idle_metrics.metric_matches_target({"namespace": "b", "pod": "mysql-0"}, targets)
    assert not idle_metrics.metric_matches_target({"pod": "mysql-0"}, targets)


def test_exporter_sidecar_series_are_attributed_to_the_pod(monkeypatch) -> None:
    series = _profile_series("mysql")
    for entries in series.values():
        entries[0].metric.labels["container"] = "metrics"
    raw, payload = _run_assessment(monkeypatch, "mysql", series=series)
    workload = payload["data"]["workloads"][0]
    assert workload["metrics_prerequisite"] == "none"
    assert workload["classification"] == "candidate"


def test_only_highest_priority_alias_is_used_per_logical_metric(monkeypatch) -> None:
    queries = "prometheus.googleapis.com/mysql_global_status_queries/counter"
    questions = "prometheus.googleapis.com/mysql_global_status_questions/counter"
    points_a = [_point(_timestamp(1, hour, minute), 1000 + hour * 60 + minute) for hour in range(3) for minute in (0, 30)]
    points_b = [_point(_timestamp(1, hour, minute), 900 + hour * 60 + minute) for hour in range(3) for minute in (0, 30)]
    monitoring = FakeMonitoringApi(
        {queries: [_series("database", "mysql-0", points=points_a)], questions: [_series("database", "mysql-0", points=points_b)]}
    )
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: monitoring)
    profile = idle_metrics.DATABASE_PROFILES["mysql"]
    metrics = idle_metrics.read_monitoring_series(
        "p", _timestamp(1, 0), _timestamp(2, 0), [("database", "mysql-0")], profile.aliases, profile.kinds
    )
    assert metrics["work_total"]["metric_type"] == queries
    assert monitoring.series_calls == 1
    assert idle_metrics.aggregate_hourly(metrics["work_total"], _timestamp(1, 0), _timestamp(2, 0))["restarts"] == 0


def test_counter_series_with_distinct_labels_do_not_look_like_resets() -> None:
    samples = []
    for minute in range(0, 60, 10):
        samples.append(idle_metrics.MetricSample(_timestamp(1, 0, minute), 1000 + minute, {"command": "select"}))
        samples.append(idle_metrics.MetricSample(_timestamp(1, 0, minute), 10 + minute, {"command": "insert"}))
    samples.sort(key=lambda sample: sample.timestamp)
    aggregate = idle_metrics.aggregate_hourly({"kind": "counter", "samples": samples}, _timestamp(1, 0), _timestamp(1, 1))
    assert aggregate["restarts"] == 0
    assert aggregate["values"] == [pytest.approx(2 * 10 / 600)]


def test_proto_plus_unset_value_is_not_read_as_zero() -> None:
    monitoring_v3 = pytest.importorskip("google.cloud.monitoring_v3")
    interval = {"end_time": _timestamp(1, 0)}
    int_point = monitoring_v3.Point({"interval": interval, "value": {"int64_value": 7}})
    empty_point = monitoring_v3.Point({"interval": interval})
    assert [sample.value for sample in idle_metrics.parse_metric_samples([int_point])] == [7.0]
    assert idle_metrics.parse_metric_samples([empty_point]) == []


def test_sparse_window_is_blocked_not_candidate() -> None:
    profile = idle_metrics.DATABASE_PROFILES["mysql"]
    metrics = {key: {"samples": [1]} for key in profile.required_metrics}
    thresholds = {**idle_metrics.classification_thresholds(), "min_data_coverage": 0.8}
    work = {"p95": 0.0, "zero_work_hour_ratio": 1.0, "restarts": 0, "hours_with_data": 2, "data_gaps": 334}
    classification, reasons = idle_metrics._classification(profile, metrics, work, 1.0, 0.0, thresholds, [])
    assert classification == "blocked"
    assert any("coverage" in reason for reason in reasons)


def test_missing_cpu_evidence_blocks_candidacy() -> None:
    profile = idle_metrics.DATABASE_PROFILES["redis"]
    metrics = {key: {"samples": [1]} for key in profile.required_metrics}
    work = {"p95": 0.0, "zero_work_hour_ratio": 1.0, "restarts": 0}
    classification, reasons = idle_metrics._classification(profile, metrics, work, None, None, idle_metrics.classification_thresholds(), [])
    assert classification == "blocked"
    assert any("CPU" in reason for reason in reasons)


def test_mysql_threads_running_baseline_of_one_is_not_activity() -> None:
    profile = idle_metrics.DATABASE_PROFILES["mysql"]
    metrics = {key: {"samples": [1]} for key in profile.required_metrics}
    work = {"p95": 0.0, "zero_work_hour_ratio": 1.0, "restarts": 0}
    thresholds = idle_metrics.classification_thresholds()
    idle, _ = idle_metrics._classification(profile, metrics, work, 1.0, 0.0, thresholds, [])
    busy, _ = idle_metrics._classification(profile, metrics, work, 3.0, 0.0, thresholds, [])
    assert idle == "candidate"
    assert busy == "active"


def test_exporter_baseline_is_subtracted_from_work_rate(monkeypatch) -> None:
    profile = idle_metrics.DATABASE_PROFILES["redis"]
    samples = [idle_metrics.MetricSample(_timestamp(1, minute // 60, minute % 60), 0.3 * minute * 60) for minute in range(0, 240, 10)]
    metrics = {"work_total": {"kind": "counter", "samples": samples}}
    start, end = _timestamp(1, 0), _timestamp(1, 4)
    assert idle_metrics._work_evidence(metrics, profile, start, end)["zero_work_hour_ratio"] == 0.0
    assert idle_metrics._work_evidence(metrics, profile, start, end, baseline=0.3)["zero_work_hour_ratio"] == 1.0


def test_unlabeled_role_blocks_but_labeled_primary_with_backup_can_be_candidate(monkeypatch) -> None:
    _, unlabeled = _run_assessment(monkeypatch, "mysql", role="")
    assert unlabeled["data"]["workloads"][0]["classification"] == "blocked"
    assert "role_unknown" in unlabeled["data"]["workloads"][0]["risks"]
    _, primary = _run_assessment(monkeypatch, "mysql", role="primary")
    assert primary["data"]["workloads"][0]["classification"] == "candidate"


def test_backup_cronjobs_must_belong_to_the_database() -> None:
    profile = idle_metrics.DATABASE_PROFILES["mysql"]

    def cron(name, suspend=False, active=0):
        return SimpleNamespace(
            metadata=SimpleNamespace(name=name, namespace="database", labels={}),
            spec=SimpleNamespace(schedule="0 2 * * *", suspend=suspend),
            status=SimpleNamespace(last_schedule_time=None, active=[object()] * active),
        )

    labels = {"app.kubernetes.io/name": "orders-db"}
    other_database = cron("postgres-backup")
    evidence, known, active = idle_metrics._backup_evidence([other_database], "database", labels, "primary", profile, "orders-db")
    assert (evidence["cronjobs"], known, active) == ([], False, False)
    suspended = cron("orders-db-backup", suspend=True)
    _, known, _ = idle_metrics._backup_evidence([suspended], "database", labels, "primary", profile, "orders-db")
    assert known is False
    running = cron("orders-db-backup", active=1)
    _, known, active = idle_metrics._backup_evidence([running], "database", labels, "primary", profile, "orders-db")
    assert (known, active) == (True, True)


def test_owner_ignores_helm_managed_by_and_environment_uses_whole_tokens() -> None:
    pod = _pod(labels={"app.kubernetes.io/managed-by": "Helm"})
    assert idle_metrics._owner_and_environment(pod, {}, "payments")[0] == ""
    assert idle_metrics._owner_and_environment(pod, {}, "latest-orders")[1] == ""
    assert idle_metrics._owner_and_environment(pod, {}, "backstage")[1] == ""
    assert idle_metrics._owner_and_environment(pod, {}, "orders-staging")[1] == "non-production"
    assert idle_metrics._owner_and_environment(pod, {}, "orders-prod")[1] == "production"
    assert idle_metrics._owner_and_environment(_pod(labels={"env": "PRD"}), {}, "payments")[1] == "production"
    risks = idle_metrics._risk_fields(idle_metrics.DATABASE_PROFILES["mysql"], "payments", "t", "prod", "primary", False, True, 0, "annotation", "eligible")
    assert "production_environment" in risks


def test_deployment_pods_report_the_deployment_not_the_replicaset() -> None:
    pod = _pod(labels={"pod-template-hash": "7d9f8c6b5"}, owner=("ReplicaSet", "redis-7d9f8c6b5"))
    assert idle_metrics._controller_context(pod) == ("Deployment", "redis")
    assert idle_metrics._controller_context(_pod(owner=("StatefulSet", "mysql"))) == ("StatefulSet", "mysql")


def test_no_matching_pods_is_not_reported_as_missing_exporter(monkeypatch) -> None:
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: FakeCoreApi([]))
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: FakeMonitoringApi({}))
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([]))
    payload = json.loads(idle_metrics.collect_database_idle_assessment("mysql", namespace="database", days=2, project_id="p"))
    assert payload["metadata"]["metrics_prerequisite"] == "none"
    assert payload["data"]["workloads"] == []


def test_missing_metrics_are_reported_per_workload(monkeypatch) -> None:
    pods = [_database_profile_pod("mysql", True, pod_name="mysql-0"), _database_profile_pod("mysql", True, pod_name="mysql-1")]
    series = _profile_series("mysql")  # only mysql-0 has series
    monitoring = FakeMonitoringApi({**series, **_gke_series()})
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: FakeCoreApi(pods))
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: monitoring)
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([]))
    payload = json.loads(idle_metrics.collect_database_idle_assessment("mysql", namespace="database", days=2, project_id="p"))
    first, second = payload["data"]["workloads"]
    assert first["missing_metrics"] == []
    assert set(second["missing_metrics"]) == {"work_total", "active_threads", "connected_clients"}
    assert second["metrics_prerequisite"] == "missing_exporter"
    assert second["recommendation"].startswith("Install or enable an existing mysqld_exporter")
    assert payload["metadata"]["metrics_prerequisite"] == "none"


def test_kubernetes_metrics_are_filtered_per_workload(monkeypatch) -> None:
    pods = [_database_profile_pod("mysql", True, pod_name="mysql-0"), _database_profile_pod("mysql", True, pod_name="mysql-1")]
    series = {**_profile_series_for_pods("mysql", ["mysql-0", "mysql-1"]), **_gke_series()}  # GKE series: mysql-0 only
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: FakeCoreApi(pods))
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: FakeMonitoringApi(series))
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([]))
    payload = json.loads(idle_metrics.collect_database_idle_assessment("mysql", namespace="database", days=2, project_id="p"))
    first, second = payload["data"]["workloads"]
    assert first["metrics"]["p95_cpu_fraction"] == 0.01
    assert second["metrics"]["p95_cpu_fraction"] is None
    assert second["classification"] == "blocked"


def test_real_dba_output_flows_through_cost_with_savings(monkeypatch) -> None:
    monkeypatch.setenv("DBA_GKE_DISTRIBUTION", "autopilot")
    raw, payload = _run_assessment(monkeypatch, "mysql")
    workload = payload["data"]["workloads"][0]
    assert workload["cost_review_eligible"] is True
    assert payload["metadata"]["kubernetes"] == {"distribution": "Autopilot"}
    row = {
        "cluster": "c", "cluster_location": "l", "namespace": "database", "workload": "mysql", "workload_type": "StatefulSet",
        "node_pool": "db-pool", "project": "example-project", "service": "Kubernetes Engine", "sku": "Autopilot Pod mCPU",
        "currency": "USD", "total_cost": 100.0,
    }
    result = db_cost_tools.build_idle_cost_result(db_cost_tools.parse_idle_assessment(raw), [row], 30)
    autopilot = next(item for item in result["remediation_scenarios"] if item["name"] == "autopilot_idle_scale_down")
    assert autopilot["status"] == "estimate"
    assert autopilot["monthly_savings"]["amount"] > 0


def test_redis_and_empty_evidence_envelopes_pass_the_cost_contract(monkeypatch) -> None:
    raw, _ = _run_assessment(monkeypatch, "redis")
    validated = db_cost_tools.parse_idle_assessment(raw)
    assert validated["data"]["workloads"][0]["metrics"]["mean_active_threads"] is None
    raw, _ = _run_assessment(monkeypatch, "valkey", exporter=False, series={})
    assert db_cost_tools.parse_idle_assessment(raw)["data"]["workloads"][0]["metrics"]["p95_work_per_second"] is None


def _keeper_pod() -> SimpleNamespace:
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name="clickhouse-keeper-0",
            namespace="database",
            labels={"app.kubernetes.io/name": "clickhouse-keeper", "app.kubernetes.io/instance": "clickhouse"},
            annotations={},
            owner_references=[SimpleNamespace(kind="StatefulSet", name="clickhouse-keeper", controller=True)],
        ),
        spec=SimpleNamespace(
            node_name="gke-pool-1-abc",
            containers=[SimpleNamespace(name="keeper", image="clickhouse/clickhouse-keeper:24.8")],
            volumes=[],
        ),
        status=SimpleNamespace(phase="Running"),
    )


def _run_clickhouse_assessment(
    monkeypatch,
    pods: list[SimpleNamespace],
    series: dict[str, list[SimpleNamespace]],
    *,
    exec_evidence: dict | None = None,
) -> tuple[str, dict]:
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: FakeCoreApi(pods))
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: FakeMonitoringApi({**series, **_gke_series_for_pods([pod.metadata.name for pod in pods])}))
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([]))
    monkeypatch.setattr(
        idle_metrics,
        "_clickhouse_readonly_idle_evidence",
        lambda namespace, pod: exec_evidence
        or {
            "system_backups": {
                "status": "available",
                "rows": [{"id": "1", "name": "daily", "status": "Finished", "start_time": "2026-01-02T00:00:00Z"}],
            },
            "system_disks": {"status": "unavailable", "reason": "unavailable", "rows": []},
            "system_clusters": {"status": "unavailable", "reason": "unavailable", "rows": []},
        },
    )
    raw = idle_metrics.collect_database_idle_assessment(
        "clickhouse", namespace="database", days=2, project_id="example-project", output_mode="json"
    )
    return raw, json.loads(raw)


def test_clickhouse_profile_supports_native_and_altinity_aliases(monkeypatch) -> None:
    profile = idle_metrics.DATABASE_PROFILES["clickhouse"]
    for logical, names in profile.aliases.items():
        assert profile.kinds[logical] in {"counter", "gauge"}
        assert names
    assert any("ClickHouseProfileEvents_Query" in names for names in profile.aliases.values())
    assert any("chi_clickhouse_event_Query" in names for names in profile.aliases.values())
    assert any("ClickHouseProfileEvents_InsertedRows" in names for names in profile.aliases.values())
    assert any("chi_clickhouse_event_inserted_rows" in names for names in profile.aliases.values())

    aliases = {
        "chi_clickhouse_event_Query": "counter",
        "chi_clickhouse_metric_query": "gauge",
        "chi_clickhouse_metric_connection": "gauge",
        "chi_clickhouse_metric_merge": "gauge",
    }
    series = {
        f"prometheus.googleapis.com/{name}/{kind}": [
            _series(
                "database",
                "clickhouse-0",
                points=[_point(_timestamp(1, hour), 0.0 if kind == "counter" else 0.01) for hour in range(4)],
            )
        ]
        for name, kind in aliases.items()
    }
    _, payload = _run_clickhouse_assessment(monkeypatch, [_database_profile_pod("clickhouse", True)], series)
    assert set(payload["metadata"]["resolved_metrics"]) == {"work_total", "active_threads", "connected_clients", "merges_running"}
    assert payload["metadata"]["exporter_recommendation"].startswith("native ClickHouse")


def test_clickhouse_busy_replica_makes_the_whole_cluster_active(monkeypatch) -> None:
    pods = [
        _database_profile_pod("clickhouse", True, pod_name="clickhouse-0", role="primary"),
        _database_profile_pod("clickhouse", True, pod_name="clickhouse-1", role="replica"),
    ]
    _, payload = _run_clickhouse_assessment(monkeypatch, pods, _clickhouse_series_for_pods(["clickhouse-0", "clickhouse-1"], {"clickhouse-1"}))
    assert payload["metadata"]["assessment_unit"] == "cluster"
    assert payload["metadata"]["cluster_assessment"]["classification"] == "active"
    assert [member["pod"] for member in payload["metadata"]["cluster_members"]] == ["clickhouse-0", "clickhouse-1"]
    assert db_cost_tools.parse_idle_assessment(json.dumps(payload))["metadata"]["assessment_unit"] == "cluster"


def test_clickhouse_insert_only_traffic_is_work(monkeypatch) -> None:
    pod = _database_profile_pod("clickhouse", True, pod_name="clickhouse-0", role="primary")
    _, payload = _run_clickhouse_assessment(monkeypatch, [pod], _clickhouse_ingest_series("clickhouse-0"))
    workload = payload["data"]["workloads"][0]
    assert workload["metrics"]["p95_work_per_second"] == 2.0
    assert workload["classification"] == "active"
    assert payload["metadata"]["ingest_only"] is True
    assert db_cost_tools.parse_idle_assessment(json.dumps(payload))["metadata"]["ingest_only"] is True


def test_clickhouse_keeper_is_a_protected_cluster_member(monkeypatch) -> None:
    pods = [_database_profile_pod("clickhouse", True, pod_name="clickhouse-0", role="primary"), _keeper_pod()]
    _, payload = _run_clickhouse_assessment(monkeypatch, pods, _clickhouse_series_for_pods(["clickhouse-0"]))
    assert [member["pod"] for member in payload["metadata"]["protected_members"]] == ["clickhouse-keeper-0"]
    assert all(member["role"] == "protected_keeper" for member in payload["metadata"]["protected_members"])


def test_clickhouse_backup_and_storage_approval_evidence(monkeypatch) -> None:
    pod = _database_profile_pod("clickhouse", True, pod_name="clickhouse-0", role="primary")
    exec_evidence = {
        "system_backups": {
            "status": "available",
            "rows": [{"id": "1", "name": "daily", "status": "Finished", "start_time": "2026-01-02T00:00:00Z"}],
        },
        "system_disks": {
            "status": "available",
            "rows": [{"name": "s3", "type": "s3", "path": "s3://bucket/path"}],
        },
        "system_clusters": {
            "status": "available",
            "rows": [{"cluster": "remote", "host_name": "remote-a", "host_address": "10.0.0.1", "is_local": 0}],
        },
    }
    _, payload = _run_clickhouse_assessment(monkeypatch, [pod], _clickhouse_series_for_pods(["clickhouse-0"]), exec_evidence=exec_evidence)
    cluster_backup = payload["metadata"]["cluster_backup_evidence"]
    approval_risks = payload["metadata"]["approval_risks"]
    assert cluster_backup["system_backups"]["rows"][0]["name"] == "daily"
    assert approval_risks["object_storage_disks"][0]["name"] == "s3"
    assert approval_risks["cross_cluster_consumers"][0]["host_name"] == "remote-a"


def _scylla_node(
    name: str,
    *,
    datacenter: str = "dc1",
    cluster: str = "prod",
    with_pvc: bool = False,
) -> SimpleNamespace:
    labels = {
        "app.kubernetes.io/name": "scylla",
        "app.kubernetes.io/instance": cluster,
        "scylla/cluster": cluster,
        "scylla/datacenter": datacenter,
        "scylla/rack": "rack1",
        "environment": "staging",
        "team": "platform-data",
    }
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=name,
            namespace="scylla",
            labels=labels,
            annotations={"cloud-copilot.ai/cost-review": "eligible"},
            owner_references=[SimpleNamespace(kind="StatefulSet", name=f"{cluster}-{datacenter}", controller=True)],
        ),
        spec=SimpleNamespace(
            node_name=f"gke-{name}",
            containers=[SimpleNamespace(name="scylla", image="scylladb/scylla:2025.1")],
            volumes=[
                SimpleNamespace(name="data", persistent_volume_claim=SimpleNamespace(claim_name=f"{name}-data"))
            ]
            if with_pvc
            else [],
        ),
        status=SimpleNamespace(phase="Running"),
    )


def _scylla_manager_pod() -> SimpleNamespace:
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name="scylla-manager-0",
            namespace="scylla-manager",
            labels={"app.kubernetes.io/name": "scylla-manager"},
            annotations={},
            owner_references=[SimpleNamespace(kind="StatefulSet", name="scylla-manager", controller=True)],
        ),
        spec=SimpleNamespace(
            node_name="gke-manager",
            containers=[SimpleNamespace(name="scylla-manager", image="scylladb/scylla-manager:3.5")],
            volumes=[],
        ),
        status=SimpleNamespace(phase="Running"),
    )


def _scylla_series(
    pod_names: list[str],
    *,
    busy: set[str] | None = None,
    background: set[str] | None = None,
) -> dict[str, list[SimpleNamespace]]:
    busy = busy or set()
    background = background or set()
    metrics = {
        "scylla_storage_proxy_coordinator_reads_local_node": "counter",
        "scylla_storage_proxy_coordinator_writes_local_node": "counter",
        "scylla_reactor_utilization": "gauge",
        "scylla_transport_current_connections": "gauge",
        "scylla_compaction_manager_pending_compactions": "gauge",
        "scylla_compaction_manager_compactions": "gauge",
        "scylla_repair_running_node_level": "gauge",
        "scylla_stream_manager_active_streams": "gauge",
        "scylla_hints_manager_pending": "gauge",
        "scylla_alternator_put_item_requests": "counter",
    }
    series: dict[str, list[SimpleNamespace]] = {}
    for metric_name, kind in metrics.items():
        samples = []
        for pod_name in pod_names:
            points = []
            active = pod_name in busy
            background_active = pod_name in background
            for day in (1, 2):
                for hour in range(4):
                    if kind == "counter":
                        points.extend(
                            [
                                _point(_timestamp(day, hour), 0.0),
                                _point(_timestamp(day, hour, 30), 3600.0 if active else 0.0),
                            ]
                        )
                    elif metric_name == "scylla_reactor_utilization":
                        points.append(_point(_timestamp(day, hour), 0.80 if active else 0.01))
                    elif metric_name in {"scylla_repair_running_node_level", "scylla_stream_manager_active_streams", "scylla_hints_manager_pending"}:
                        points.append(_point(_timestamp(day, hour), 1.0 if background_active else 0.0))
                    elif metric_name == "scylla_compaction_manager_pending_compactions":
                        points.append(_point(_timestamp(day, hour), 21.0 if background_active else 0.0))
                    elif metric_name == "scylla_transport_current_connections":
                        points.append(_point(_timestamp(day, hour), 2.0))
                    else:
                        points.extend(
                            [
                                _point(_timestamp(day, hour), 0.0),
                                _point(_timestamp(day, hour, 30), 0.0),
                            ]
                        )
            samples.append(_series("scylla", pod_name, container="scylla", points=points))
        series[f"prometheus.googleapis.com/{metric_name}/{kind}"] = samples
    return series


def _run_scylla_assessment(
    monkeypatch,
    pods: list[SimpleNamespace],
    series: dict[str, list[SimpleNamespace]],
    *,
    backup: SimpleNamespace | None = None,
    claims: list[SimpleNamespace] | None = None,
) -> tuple[str, dict]:
    core = FakeCoreApi(pods, namespace="scylla")
    monitoring = FakeMonitoringApi(
        {**series, **_gke_series_for_pods([pod.metadata.name for pod in pods if pod.metadata.name != "scylla-manager-0"])}
    )
    if claims is not None:
        core.claims = claims
    monkeypatch.setattr(idle_metrics, "_load_kubernetes_client", lambda: core)
    monkeypatch.setattr(idle_metrics, "load_cloud_monitoring_client", lambda: monitoring)
    monkeypatch.setattr(idle_metrics.client, "BatchV1Api", lambda: FakeBatchApi([] if backup is None else [backup]))
    raw = idle_metrics.collect_database_idle_assessment(
        "scylladb", namespace="scylla", days=2, project_id="example-project", output_mode="json"
    )
    return raw, json.loads(raw)


def test_scylladb_profile_resolves_native_and_gmp_aliases() -> None:
    profile = idle_metrics.DATABASE_PROFILES["scylladb"]
    assert profile.kinds == idle_metrics.SCYLLA_IDLE_METRIC_KINDS
    assert "scylla_storage_proxy_coordinator_reads_local_node" in profile.aliases["read_requests_total"]
    assert "scylla_storage_proxy_coordinator_write_requests" in profile.aliases["write_requests_total"]
    assert "scylla_transport_batch_requests" in profile.aliases["cql_batch_requests_total"]
    assert "scylla_alternator_put_item_requests" in profile.aliases["alternator_requests_total"]
    assert profile.kinds["reactor_utilization"] == "gauge"
    assert profile.kinds["pending_compactions"] == "gauge"


def test_scylladb_requires_every_cluster_member_and_uses_reactor_cpu(monkeypatch) -> None:
    pods = [_scylla_node("scylla-0"), _scylla_node("scylla-1", datacenter="dc2")]
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="scylla-manager-backup", namespace="scylla", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    raw, payload = _run_scylla_assessment(monkeypatch, pods, _scylla_series(["scylla-0", "scylla-1"]), backup=backup)
    workload = payload["data"]["workloads"][0]
    assert workload["db_type"] == "scylladb"
    assert workload["metrics"]["p95_work_per_second"] == 0
    assert workload["metrics"]["p95_cpu_fraction"] == 0.01
    assert workload["scylla"]["p95_reactor_utilization"] == 0.01
    assert workload["metrics"]["p95_cpu_fraction"] != workload["kubernetes_metrics"]["p95_memory_fraction"]
    assert payload["metadata"]["assessment_unit"] == "cluster"
    assert payload["metadata"]["cluster_id"] == "scylla:prod"
    assert [item["pod"] for item in payload["metadata"]["cluster_members"]] == ["scylla-0", "scylla-1"]
    assert payload["metadata"]["cluster_assessment"]["classification"] == "candidate"
    assert len(payload["metadata"]["datacenter_assessments"]) == 2
    assert payload["metadata"]["cpu_evidence_metric"] == "reactor_utilization"
    assert db_cost_tools.parse_idle_assessment(raw)["metadata"]["assessment_unit"] == "cluster"


def test_scylladb_container_cpu_does_not_override_reactor_evidence(monkeypatch) -> None:
    pods = [_scylla_node("scylla-0"), _scylla_node("scylla-1")]
    series = _scylla_series(["scylla-0", "scylla-1"])
    cpu = "kubernetes.io/container/cpu/request_utilization"
    series[cpu] = [
        SimpleNamespace(
            metric=SimpleNamespace(labels={"namespace_name": "scylla", "pod_name": "scylla-0", "container_name": "scylla"}),
            resource=SimpleNamespace(labels={}),
            points=[_point(_timestamp(day, hour), 0.80) for day in (1, 2) for hour in range(4)],
        )
    ]
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="scylla-manager-backup", namespace="scylla", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    raw, payload = _run_scylla_assessment(monkeypatch, pods, series, backup=backup)
    assert payload["data"]["workloads"][0]["classification"] == "candidate"
    assert payload["data"]["workloads"][0]["scylla"]["p95_reactor_utilization"] == 0.01
    assert db_cost_tools.parse_idle_assessment(raw)["data"]["workloads"][0]["metrics"]["p95_cpu_fraction"] == 0.01


def test_scylladb_busy_node_makes_cluster_active(monkeypatch) -> None:
    pods = [_scylla_node("scylla-0"), _scylla_node("scylla-1")]
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="scylla-manager-backup", namespace="scylla", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    _, payload = _run_scylla_assessment(
        monkeypatch,
        pods,
        _scylla_series(["scylla-0", "scylla-1"], busy={"scylla-1"}),
        backup=backup,
    )
    assert payload["metadata"]["cluster_assessment"]["classification"] == "active"
    assert [item["classification"] for item in payload["metadata"]["cluster_assessment"]["member_classifications"]] == ["candidate", "active"]


def test_scylladb_single_node_is_only_a_right_sizing_note(monkeypatch) -> None:
    pod = _scylla_node("scylla-0")
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="scylla-manager-backup", namespace="scylla", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    _, payload = _run_scylla_assessment(monkeypatch, [pod], _scylla_series(["scylla-0"]), backup=backup)
    assert payload["metadata"]["cluster_assessment"]["classification"] == "blocked"
    assert any("single-node" in reason for reason in payload["metadata"]["cluster_assessment"]["classification_reasons"])


def test_scylladb_system_keyspace_work_is_excluded(monkeypatch) -> None:
    pods = [_scylla_node("scylla-0"), _scylla_node("scylla-1")]
    series = _scylla_series(["scylla-0", "scylla-1"])
    read_type = "prometheus.googleapis.com/scylla_storage_proxy_coordinator_reads_local_node/counter"
    system_samples = _series("scylla", "scylla-0", container="scylla", points=[])
    system_samples.metric.labels["keyspace"] = "system"
    system_samples.points = [
        _point(_timestamp(day, hour), 7200.0 * hour)
        for day in (1, 2)
        for hour in range(4)
    ]
    series[read_type].append(system_samples)
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="scylla-manager-backup", namespace="scylla", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    _, payload = _run_scylla_assessment(monkeypatch, pods, series, backup=backup)
    assert payload["data"]["workloads"][0]["metrics"]["p95_work_per_second"] == 0


def test_scylladb_exporter_baseline_is_explicit() -> None:
    start = _timestamp(1, 0)
    end = _timestamp(1, 4)
    metrics = {
        "read_requests_total": {
            "samples": [idle_metrics.MetricSample(_timestamp(1, 0), 0), idle_metrics.MetricSample(_timestamp(1, 1), 7200)]
        }
    }
    no_baseline = idle_metrics._scylladb_work_evidence(metrics, start, end, 0.0)
    with_baseline = idle_metrics._scylladb_work_evidence(metrics, start, end, 2.0)
    assert no_baseline["p95"] == 2.0
    assert with_baseline["p95"] == 0.0


def test_scylladb_background_work_blocks_candidate(monkeypatch) -> None:
    pods = [_scylla_node("scylla-0"), _scylla_node("scylla-1")]
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="scylla-manager-backup", namespace="scylla", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    _, payload = _run_scylla_assessment(
        monkeypatch,
        pods,
        _scylla_series(["scylla-0", "scylla-1"], background={"scylla-1"}),
        backup=backup,
    )
    workload = payload["data"]["workloads"][1]
    assert workload["classification"] == "blocked"
    assert "scylladb_background_work:repair_running" in workload["risks"]
    assert "scylladb_background_work:active_streams" in workload["risks"]
    assert "scylladb_background_work:pending_hints" in workload["risks"]
    assert payload["metadata"]["cluster_assessment"]["classification"] == "blocked"


def test_scylladb_manager_and_local_storage_evidence(monkeypatch) -> None:
    pods = [_scylla_node("scylla-0", with_pvc=True), _scylla_node("scylla-1", datacenter="dc2"), _scylla_manager_pod()]
    backup = SimpleNamespace(
        metadata=SimpleNamespace(name="scylla-manager-backup", namespace="scylla", labels={}),
        spec=SimpleNamespace(schedule="0 2 * * *"),
        status=SimpleNamespace(last_schedule_time=END_TIME - timedelta(hours=2)),
    )
    claims = [
        SimpleNamespace(
            metadata=SimpleNamespace(
                name="scylla-0-data",
                namespace="scylla",
                annotations={"volume.kubernetes.io/selected-node": "gke-scylla-0"},
            ),
            spec=SimpleNamespace(storage_class_name="local-ssd", resources={"requests": {"storage": "1Ti"}}),
        )
    ]
    _, payload = _run_scylla_assessment(
        monkeypatch,
        pods,
        _scylla_series(["scylla-0", "scylla-1"]),
        backup=backup,
        claims=claims,
    )
    assert [item["pod"] for item in payload["metadata"]["protected_members"]] == ["scylla-manager-0"]
    assert payload["metadata"]["protected_members"][0]["role"] == "protected_scylla_manager"
    assert payload["data"]["workloads"][0]["storage_kind"] == "local_ssd"
    approval = payload["metadata"]["approval_risks"]
    assert approval["local_ssd_nodes"][0]["pod"] == "scylla-0"
    assert approval["cdc"]["status"] == "unavailable"
    assert approval["materialized_views"]["status"] == "unavailable"
    assert approval["cross_datacenter_consumers"]["status"] == "topology_evidence"
