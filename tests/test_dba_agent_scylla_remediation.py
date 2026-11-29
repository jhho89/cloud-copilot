from __future__ import annotations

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

from dba_agent import scylla, tools  # noqa: E402
from dba_agent.agent import DbaAgent  # noqa: E402


def _pod() -> SimpleNamespace:
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name="scylla-0",
            namespace="scylla",
            labels={"app.kubernetes.io/name": "scylla"},
            owner_references=[],
        ),
        spec=SimpleNamespace(
            containers=[
                SimpleNamespace(name="scylla", image="scylladb/scylla:2025.1"),
            ]
        ),
        status=SimpleNamespace(phase="Running"),
    )


def test_scylla_remediation_tool_is_registered_and_documented() -> None:
    assert hasattr(scylla, "get_scylladb_remediation_recommendations")
    assert scylla.get_scylladb_remediation_recommendations in DbaAgent.tools
    instruction = DbaAgent.instruction
    assert "get_scylladb_remediation_recommendations" in instruction
    assert "Operator-runnable commands are text-only" in instruction


def _recent_timestamp(minutes: int = 1) -> str:
    return (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()


def _aggregate() -> scylla.ScyllaSlowQueryAggregate:
    return scylla._scylladb_aggregates(
        [
            {
                "session_id": "01890a5d-ac96-774b-bcce-b302099a8057",
                "command": "SELECT * FROM shop.orders WHERE tenant = 'a' ALLOW FILTERING",
                "duration": 600_000,
                "started_at": _recent_timestamp(),
            }
        ]
    )[0]


def _data_model_advice() -> scylla.ScyllaDataModelAdvice:
    return scylla.ScyllaDataModelAdvice(
        title="Review partition-key design for shop.orders",
        severity="high",
        evidence=("system.large_partitions returned 1 matching row.",),
        change="Review partition-key buckets with the access pattern.",
        risk="Bucketing changes result composition.",
    )


def _synthetic_evidence() -> dict[str, object]:
    return {
        "slow_query_aggregates": [_aggregate()],
        "data_model_advice": [_data_model_advice()],
        "selected_columns": [],
        "compaction": {
            "pending_compactions": 25,
            "active_compactions": 1,
            "history_ratios": [1.5],
            "tombstone_evidence": "20000",
            "gc_grace_seconds": "90000",
            "repair_lines": ["sctool progress: task failed"],
        },
        "topology": {
            "nodes": [
                {"tokens": "8", "host_id": "one"},
                {"tokens": "2", "host_id": "two"},
            ],
            "schema_versions": ["a", "b"],
            "stale_gossip": [{"endpoint": "node-2", "age_seconds": 1000}],
            "replication_risks": ["keyspace=shop: RF=1 is less than observed rack_count=2."],
        },
        "resource": {
            "hot_reactor_shards": [{"shard": "0", "utilization": 92}],
            "scheduler_quota_violations": [{"task_quota_violations": 3}],
            "allocation_failure_rows": [{"allocation_failure": 1}],
            "cache_hits": 10,
            "cache_misses": 90,
            "disk_rows": [{"mount": "/var/lib/scylla", "used_percent": "85"}],
            "forgotten_snapshots": [{"snapshot": "nightly", "size": "1 GiB"}],
        },
        "workload": {
            "client_summaries": [
                scylla.ScyllaClientSummary(
                    driver_name="cassandra-driver",
                    driver_version="1.0.0",
                    client_type="native",
                    connection_stage="CONNECTED",
                    protocol_version="5",
                    ssl_enabled="false",
                    missing_shard_ids=2,
                )
            ],
            "request_mix": {"batch": 1, "lwt": 1, "range_scan": 1},
            "overload_metrics": {"timeouts": 7},
        },
    }


def test_scylla_remediation_ids_are_stable() -> None:
    first = scylla._scylladb_remediation_card(
        "query_pattern",
        "Review slow reads",
        "medium",
        ("p99=20ms",),
        "Review paging",
        "Can change semantics",
        "Service owner",
    )
    second = scylla._scylladb_remediation_card(
        "query_pattern",
        "Review slow reads",
        "medium",
        ("p99=20ms",),
        "Review paging",
        "Can change semantics",
        "Service owner",
    )

    assert first.id == second.id
    assert first.id.startswith("scylladb-query_pattern-")


def test_scylla_remediation_card_is_advisory_and_labels_operator_commands() -> None:
    card = scylla._scylladb_remediation_card(
        "compaction",
        "Review compaction backlog",
        "medium",
        ("pending=25",),
        "Review disk headroom.",
        "More I/O may compete with traffic.",
        "Database owner",
        "nodetool compactionstats -H",
    )

    rendered = "\n".join(card.render())
    assert card.id.startswith("scylladb-compaction-")
    assert "Evidence: pending=25" in rendered
    assert "Suggested change: Review disk headroom." in rendered
    assert "Risk/trade-off:" in rendered
    assert "Required approver: Database owner" in rendered
    assert "Operator execution only (the agent must not run): `nodetool compactionstats -H`" in rendered
    assert "No change was applied." in rendered


def test_scylla_remediation_cards_cover_all_categories() -> None:
    cards = scylla._scylladb_remediation_cards(_synthetic_evidence(), [])
    categories = {card.category for card in cards}

    assert categories == set(scylla._SCYLLA_REMEDIATION_CATEGORIES)
    rendered = "\n".join(line for card in cards for line in card.render())
    assert "ALLOW FILTERING" in rendered
    assert "partition-key design" in rendered
    assert "pending_compactions=25" in rendered
    assert "tombstone-related value" in rendered
    assert "task failed" in rendered
    assert "schema_version value(s)" in rendered
    assert "shard(s) above 90%" in rendered
    assert "allocation-failure evidence" in rendered
    assert "used_percent=85" in rendered
    assert "without shard_id metadata" in rendered
    assert rendered.count("No change was applied.") >= len(cards)


def test_scylla_remediation_advice_is_correlated_not_invented() -> None:
    cards = scylla._scylladb_remediation_data_model_cards([_data_model_advice()])

    assert len(cards) == 1
    assert cards[0].category == "data_model"
    assert cards[0].evidence == ("system.large_partitions returned 1 matching row.",)
    assert "Review partition-key buckets" in cards[0].change
    assert cards[0].approver == "Database owner and service owner"


def test_scylla_remediation_data_model_preserves_keyspace_gap() -> None:
    errors: list[str] = []
    result = scylla._scylladb_remediation_data_model(
        "scylla",
        "scylla-0",
        "",
        [],
        container=None,
        errors=errors,
    )

    assert result == {"tables": [], "large_evidence": {}, "advice": []}
    assert errors == [
        "data-model evidence unavailable: keyspace was not selected; no keyspace-wide scan was inferred."
    ]


def test_scylla_remediation_partition_sampling_is_bounded_once(monkeypatch) -> None:
    pod = _pod()
    nodetool_calls: list[list[str]] = []
    raw_key_seen: list[bool] = []

    def fake_disk(*_args, **_kwargs):
        return [], []

    def fake_command(*_args, **_kwargs):
        return ""

    def fake_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=45):
        nodetool_calls.append(list(argv))
        if argv[1] == "toppartitions":
            raw_key_seen.append(True)
            return "Partition Key Write Count Read Count\nraw-secret-key 10 5"
        return "info"

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_large_partitions.v1":
            return [{"keyspace_name": "shop", "table_name": "orders", "partition_key": "raw-secret-key"}], ""
        return [], ""

    monkeypatch.setattr(scylla, "_scylladb_disk_evidence", fake_disk)
    monkeypatch.setattr(scylla, "_scylladb_collect_command_evidence", fake_command)
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)

    result = scylla._scylladb_remediation_resource(
        pod,
        "scylla",
        "scylla-0",
        "shop",
        "orders",
        True,
        v1=object(),
        container=None,
        errors=[],
    )
    serialized = json.dumps(result, sort_keys=True)

    toppartitions = [call for call in nodetool_calls if call[1] == "toppartitions"]
    assert toppartitions == [
        ["nodetool", "toppartitions", "--duration=5000", "shop", "orders"]
    ]
    assert result["partition_duration_seconds"] == 5
    assert result["partition_sample"][0]["partition_key_hash"].startswith("hash:")
    assert raw_key_seen == [True]
    assert "raw-secret-key" not in serialized


def test_scylla_remediation_partition_sampling_respects_request_flag(monkeypatch) -> None:
    pod = _pod()
    monkeypatch.setattr(scylla, "_scylladb_disk_evidence", lambda *_args, **_kwargs: ([], []))
    monkeypatch.setattr(scylla, "_scylladb_collect_command_evidence", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(scylla, "_run_cql_template", lambda *_args, **_kwargs: ([], ""))

    def fail_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=45):
        if argv[1] == "toppartitions":
            raise AssertionError("toppartitions should not run when sampling is disabled")
        return ""

    monkeypatch.setattr(scylla, "_run_nodetool", fail_nodetool)
    errors: list[str] = []
    result = scylla._scylladb_remediation_resource(
        pod,
        "scylla",
        "scylla-0",
        "shop",
        "orders",
        False,
        v1=object(),
        container=None,
        errors=errors,
    )

    assert result["partition_sample"] == []
    assert errors[-1] == "scylla/scylla-0: partition sampling was disabled by request; hot-partition sampling is unavailable."


def test_get_scylladb_remediation_recommendations_is_advisory_and_redacted(monkeypatch) -> None:
    pod = _pod()
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_slow_queries",
        lambda _namespace, _pod_name, container=None: ([_aggregate()], []),
    )
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_data_model",
        lambda *_args, **_kwargs: {
            "tables": [("orders", {"keyspace_name": "shop", "table_name": "orders"})],
            "advice": [_data_model_advice()],
            "columns": [],
        },
    )
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_compaction",
        lambda *_args, **_kwargs: {
            "pending_compactions": 25,
            "repair_lines": ["sctool progress: task failed"],
        },
    )
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_resource",
        lambda *_args, **_kwargs: {
            "partition_duration_seconds": 5,
            "partition_sample": [{"partition_key_hash": "hash:abc"}],
            "hot_reactor_shards": [{"shard": "0", "utilization": 92}],
        },
    )
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_topology",
        lambda *_args, **_kwargs: {"schema_versions": ["a", "b"]},
    )
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_workload",
        lambda *_args, **_kwargs: {
            "client_summaries": [
                scylla.ScyllaClientSummary(
                    driver_name="cassandra-driver",
                    driver_version="1.0.0",
                    client_type="native",
                    connection_stage="CONNECTED",
                    protocol_version="5",
                    ssl_enabled="false",
                    missing_shard_ids=2,
                )
            ]
        },
    )

    result = scylla.get_scylladb_remediation_recommendations("scylla", "scylla-0", "shop")

    assert "ScyllaDB remediation recommendations" in result
    assert "partition-key design" in result
    assert "ALLOW FILTERING" in result
    assert "pending_compactions=25" in result
    assert "schema_version value(s)" in result
    assert "shard(s) above 90%" in result
    assert "Operator execution only" in result
    assert "No change was applied." in result
    assert "credential" in result.lower()
    assert "raw-secret-key" not in result
    assert "password" not in result.lower()


def test_get_scylladb_remediation_recommendations_reports_json_and_gaps(monkeypatch) -> None:
    pod = _pod()
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_slow_queries",
        lambda *_args, **_kwargs: ([], ["system_traces.node_slow_log unavailable: password=secret"]),
    )
    monkeypatch.setattr(
        scylla,
        "_scylladb_remediation_data_model",
        lambda *_args, **_kwargs: {"tables": [], "advice": [], "columns": []},
    )
    monkeypatch.setattr(scylla, "_scylladb_remediation_compaction", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(scylla, "_scylladb_remediation_resource", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(scylla, "_scylladb_remediation_topology", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(scylla, "_scylladb_remediation_workload", lambda *_args, **_kwargs: {})

    payload = json.loads(
        scylla.get_scylladb_remediation_recommendations(
            "scylla",
            "scylla-0",
            output_mode="json",
        )
    )
    report = payload["data"]["report"]

    assert payload["schema_version"] == "cloud-copilot.dba.scylladb.v1"
    assert payload["tool"] == "get_scylladb_remediation_recommendations"
    assert payload["status"] == "ok"
    assert "No threshold-crossing recommendation" in report
    assert "system_traces.node_slow_log unavailable: password=<redacted>" in report
    assert "password=secret" not in report
    assert "No change was applied." in report

