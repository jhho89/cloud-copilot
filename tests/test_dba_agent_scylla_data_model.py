from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
import inspect
from pathlib import Path
from types import SimpleNamespace

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
K8S_AGENTS = REPO_ROOT / "services" / "k8s-copilot" / "src" / "agents"
if str(K8S_AGENTS) not in sys.path:
    sys.path.insert(0, str(K8S_AGENTS))

from dba_agent import scylla, tools  # noqa: E402


def _recent_timestamp(minutes: int = 1) -> str:
    return (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()


def _pod() -> SimpleNamespace:
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name="scylla-0",
            namespace="scylla",
            labels={"app.kubernetes.io/name": "scylla"},
            owner_references=[],
        ),
        spec=SimpleNamespace(
            containers=[SimpleNamespace(name="scylla", image="scylladb/scylla:2025.1")]
        ),
        status=SimpleNamespace(phase="Running"),
    )


def test_recommend_scylladb_data_model_signature_is_readonly() -> None:
    signature = inspect.signature(scylla.recommend_scylladb_data_model)
    assert signature.parameters["namespace"].kind.value == 1
    assert signature.parameters["pod"].kind.value == 1
    assert signature.parameters["keyspace"].kind.value == 1
    assert signature.parameters["table"].default is None
    assert signature.parameters["output_mode"].default == "human"
    assert hasattr(tools, "recommend_scylladb_data_model")


def test_scylla_data_model_templates_are_bounded_and_metadata_only() -> None:
    for template_id in (
        "scylladb_schema_keyspace.v1",
        "scylladb_schema_keyspace_tables.v1",
        "scylladb_schema_table_columns.v1",
        "scylladb_schema_table_indexes.v1",
        "scylladb_schema_table_views.v1",
        "scylladb_large_partitions.v1",
        "scylladb_large_rows.v1",
        "scylladb_large_cells.v1",
    ):
        template = scylla.get_scylladb_cql_template(template_id)
        assert template.sql.upper().startswith("SELECT JSON ")
        assert "ALLOW FILTERING" not in template.sql.upper()
        assert template.sql.rstrip().endswith("LIMIT {limit}") or "LIMIT " in template.sql.upper()

    table = scylla.render_scylladb_cql_template(
        "scylladb_schema_table.v1",
        {"keyspace": "shop", "table": "orders"},
    )
    assert "system_schema.tables" in table
    assert "shop" in table
    assert "orders" in table

    with pytest.raises(ValueError, match="keyspace"):
        scylla.render_scylladb_cql_template(
            "scylladb_schema_table.v1",
            {"keyspace": "shop; DROP TABLE users", "table": "orders"},
        )


def test_scylla_schema_snapshot_preserves_permission_and_metadata_gaps(monkeypatch) -> None:
    def fake_query(_namespace, _pod, template_id, params=None, container=None, operation="", request_timeout=30):
        if template_id == "scylladb_schema_keyspace.v1":
            raise RuntimeError("403 forbidden: system_schema.keyspaces")
        if template_id == "scylladb_schema_table.v1":
            return [{"keyspace_name": "shop", "table_name": "orders", "options": {}}], ""
        if template_id in {
            "scylladb_schema_table_columns.v1",
            "scylladb_schema_table_indexes.v1",
            "scylladb_schema_table_views.v1",
        }:
            raise RuntimeError("403 forbidden: system_schema")
        raise AssertionError(template_id)

    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    snapshot, errors = scylla._scylladb_schema_snapshot("scylla", "scylla-0", "shop", "orders", container=None)

    assert snapshot["tables"] == {"orders": {"keyspace_name": "shop", "table_name": "orders", "options": {}}}
    assert len(errors) == 4
    assert all("403 forbidden" in error.lower() or "unavailable" in error.lower() for error in errors)


def test_scylla_large_evidence_filters_and_reports_missing_tables(monkeypatch) -> None:
    def fake_query(_namespace, _pod, template_id, params=None, container=None, operation="", request_timeout=45):
        assert params == {"limit": 100}
        if template_id == "scylladb_large_partitions.v1":
            return [
                {"keyspace_name": "shop", "table_name": "orders", "partition_size": "123 MiB"},
                {"keyspace_name": "other", "table_name": "orders", "partition_size": "999 MiB"},
            ], ""
        raise RuntimeError("virtual table unavailable")

    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    evidence, errors = scylla._scylladb_large_evidence("scylla", "scylla-0", "shop", "orders", container=None)

    assert evidence["large_partitions"] == [
        {"keyspace_name": "shop", "table_name": "orders", "partition_size": "123 MiB"}
    ]
    assert evidence["large_rows"] == []
    assert evidence["large_cells"] == []
    assert len(errors) == 2
    assert "system.large_rows unavailable" in errors[0]


def test_scylla_size_and_tablestats_parsers() -> None:
    output = """Keyspace : shop
Table : orders
Space used (live), total: 1,234 KiB
Number of partitions (estimate): 1,000
Tombstone cells: 42
"""
    stats = scylla._scylladb_tablestats(output)
    assert scylla._scylladb_size_bytes("1.5 MiB") == 1_572_864
    assert scylla._scylladb_matching_tablestats(stats, "shop", "orders")["number of partitions (estimate)"] == "1,000"
    assert "tombstone cells" in scylla._scylladb_matching_tablestats(stats, "shop", "orders")


def test_scylla_slow_correlation_and_pattern_summary() -> None:
    columns = [
        {"keyspace_name": "shop", "table_name": "orders", "column_name": "tenant", "kind": "partition_key", "position": 0, "type": "text"},
        {"keyspace_name": "shop", "table_name": "orders", "column_name": "id", "kind": "clustering", "position": 0, "type": "timeuuid"},
        {"keyspace_name": "shop", "table_name": "orders", "column_name": "tags", "kind": "regular", "position": -1, "type": "set<text>"},
    ]
    aggregates = scylla._scylladb_aggregates(
        [
            {
                "session_id": "01890a5d-ac96-774b-bcce-b302099a8057",
                "command": "SELECT tenant, id, tags FROM shop.orders WHERE tenant IN ('a', 'b') ALLOW FILTERING",
                "duration": 600_000,
                "started_at": _recent_timestamp(),
            }
        ]
    )

    assert len(aggregates) == 1
    assert aggregates[0].keyspace == "shop"
    assert aggregates[0].table == "orders"
    assert aggregates[0].range_scan_count == 0
    patterns, findings = scylla._scylladb_pattern_summary(aggregates[0], scylla._scylladb_partition_keys(columns))
    assert "allow_filtering" in patterns
    assert "multi_partition_in" in patterns
    assert "unprepared_statement" in patterns
    assert "paging_or_limit_gap" in patterns
    assert any("ALLOW FILTERING" in finding for finding in findings)


def test_scylla_data_model_recommendations_are_evidence_linked(monkeypatch) -> None:
    columns = [
        {"keyspace_name": "shop", "table_name": "orders", "column_name": "tenant", "kind": "partition_key", "position": 0, "type": "text"},
        {"keyspace_name": "shop", "table_name": "orders", "column_name": "time", "kind": "clustering", "position": 0, "type": "timestamp"},
        {"keyspace_name": "shop", "table_name": "orders", "column_name": "count", "kind": "regular", "position": -1, "type": "counter"},
    ]
    aggregates = scylla._scylladb_aggregates(
        [
            {
                "session_id": "01890a5d-ac96-774b-bcce-b302099a8057",
                "command": "SELECT * FROM shop.orders WHERE tenant = 'a' ALLOW FILTERING",
                "duration": 600_000,
                "started_at": _recent_timestamp(),
            }
        ]
    )
    recommendations = scylla._scylladb_data_model_recommendations(
        "shop",
        "orders",
        table_row={"options": {"default_time_to_live": "0"}},
        columns=columns,
        indexes=[{"index_name": "orders_by_tag"}],
        views=[],
        large_evidence={"large_partitions": [{"table_name": "orders"}], "large_rows": [], "large_cells": []},
        histogram=[{"percentile": "99", "latency_ms": 20.0}],
        tablestats={"tombstone cells": "3"},
        aggregates=aggregates,
        replication={"replication_factor": "1"},
    )

    rendered = "\n".join(line for recommendation in recommendations for line in recommendation.render())
    assert "partition-key design" in rendered
    assert "ALLOW FILTERING" in rendered
    assert "bound/prepared statements" in rendered
    assert "paging/limits" in rendered
    assert "query-specific tables" in rendered
    assert "tombstone" in rendered.lower()
    assert "backfill" in rendered
    assert rendered.count("No change was applied.") >= len(recommendations)


def test_recommend_scylladb_data_model_outputs_advisory_report(monkeypatch) -> None:
    pod = _pod()
    schema_rows = {
        "scylladb_schema_keyspace.v1": [{"keyspace_name": "shop", "replication": {"replication_factor": "3"}}],
        "scylladb_schema_table.v1": [{"keyspace_name": "shop", "table_name": "orders", "options": {"class": "SizeTieredCompactionStrategy"}}],
        "scylladb_schema_table_columns.v1": [
            {"keyspace_name": "shop", "table_name": "orders", "column_name": "tenant", "kind": "partition_key", "position": 0, "type": "text"},
            {"keyspace_name": "shop", "table_name": "orders", "column_name": "time", "kind": "clustering", "position": 0, "type": "timestamp"},
        ],
        "scylladb_schema_table_indexes.v1": [{"keyspace_name": "shop", "table_name": "orders", "index_name": "orders_by_tag"}],
        "scylladb_schema_table_views.v1": [],
        "scylladb_large_partitions.v1": [{"keyspace_name": "shop", "table_name": "orders", "partition_size": "500 MiB"}],
        "scylladb_large_rows.v1": [],
        "scylladb_large_cells.v1": [],
        "scylladb_node_slow_log.v1": [
            {
                "session_id": "01890a5d-ac96-774b-bcce-b302099a8057",
                "command": "SELECT * FROM shop.orders WHERE tenant IN ('a', 'b') ALLOW FILTERING",
                "duration": 600_000,
                "started_at": _recent_timestamp(),
            }
        ],
    }

    def fake_query(_namespace, _pod_name, template_id, params=None, container=None, operation="", request_timeout=30):
        return schema_rows[template_id], ""

    histogram_outputs = 0

    def fake_nodetool(_namespace, _pod_name, argv, container=None, timeout_seconds=60):
        nonlocal histogram_outputs
        assert argv[0] == "nodetool"
        if argv[1] == "tablestats":
            return "Keyspace : shop\nTable : orders\nNumber of partitions (estimate): 1,000\nTombstone cells: 3\n"
        assert argv[1] == "tablehistograms"
        assert argv[2] == "shop.orders"
        histogram_outputs += 1
        return "Percentile  Latency\n50%  2ms\n99%  20ms"

    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(scylla, "_scylladb_pod_candidates", lambda *_args, **_kwargs: [pod])
    monkeypatch.setattr(scylla, "_run_cql_template", fake_query)
    monkeypatch.setattr(scylla, "_run_nodetool", fake_nodetool)

    result = scylla.recommend_scylladb_data_model("scylla", "scylla-0", "shop", "orders")
    assert "ScyllaDB data-model and query-pattern review" in result
    assert "partition-key design" in result
    assert "ALLOW FILTERING" in result
    assert "No change was applied." in result
    assert histogram_outputs == 1


def test_recommend_scylladb_data_model_json_and_redaction(monkeypatch) -> None:
    pod = _pod()
    monkeypatch.setattr(tools, "_load_kubernetes_client", lambda: object())
    monkeypatch.setattr(
        scylla,
        "_scylladb_pod_candidates",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("password=secret")),
    )

    payload = json.loads(scylla.recommend_scylladb_data_model("scylla", "scylla-0", "shop", output_mode="json"))
    assert payload["schema_version"] == "cloud-copilot.dba.scylladb.v1"
    assert payload["tool"] == "recommend_scylladb_data_model"
    assert payload["status"] == "error"
    assert "password=secret" not in payload["errors"][0]
    assert "password=<redacted>" in payload["errors"][0]
