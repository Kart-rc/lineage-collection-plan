"""WP-27: OpenLineage RunEvent & ColumnLineageDatasetFacet round-trip, property, BL-5, XC-1/2/3/4, WP-50 tests."""
from __future__ import annotations

import json
import threading

from hypothesis import given, settings, strategies as st
import pytest

from lineage.archive import EventArchive
from lineage.collectors.openlineage import (
    DIRECT_SUBTYPES,
    INDIRECT_SUBTYPES,
    ColumnLineageEdge,
    OpenLineageCollector,
    edge_tuples,
    emit_from_edge_changes,
    emit_run_event,
    ingest_run_event,
    normalize_column_lineage,
    validate_run_event,
)
from lineage.config import repository_root
from lineage.evidence import EvidenceEmitter, validate_event
from lineage.merge import MergeEngine
from lineage.urn import normalize, parse

FIXTURES_OL = repository_root() / "fixtures/openlineage"
GOLDEN_DBT = repository_root() / "fixtures/otel-demo-3.1.0/dbt/golden-dbt.json"


# ---------------------------------------------------------------------------
# 1. Fixture round-trip tests (XC-4, S-XC-04, WP-27 done_when)
# ---------------------------------------------------------------------------


def test_feast_materialization_fixture_round_trip():
    original = json.loads((FIXTURES_OL / "feast_materialization.json").read_text())
    validate_run_event(original)

    v2_events = ingest_run_event(original)
    assert len(v2_events) == 1
    ev = v2_events[0]
    validate_event(ev)
    assert ev["evidence"]["source"] == "openlineage"
    assert ev["evidence"]["weight"] == pytest.approx(0.95)
    assert ev["evidence"]["runtime"] is True
    assert ev["evidence"]["replaces"] == "none"

    re_emitted = emit_run_event(
        v2_events,
        job_namespace=original["job"]["namespace"],
        job_name=original["job"]["name"],
        event_time=original["eventTime"],
        run_id=original["run"]["runId"],
    )
    validate_run_event(re_emitted)
    re_ingested = ingest_run_event(re_emitted)
    assert len(re_ingested) == 1

    assert edge_tuples(original) == edge_tuples(v2_events) == edge_tuples(re_emitted) == edge_tuples(re_ingested)
    # Check masking & indirect to=None survived
    indirects = [el for el in re_ingested[0]["edge"]["elements"] if el["class"] == "INDIRECT"]
    assert len(indirects) == 3
    assert all(el["to"] is None for el in indirects)
    assert any(el.get("masking") is True and el["to"] == "nameOrig_hash" for el in re_ingested[0]["edge"]["elements"])


def test_dbt_ol_orders_fixture_matches_golden_dbt_30_direct_5_indirect_and_round_trips():
    run_events = json.loads((FIXTURES_OL / "dbt_ol_orders.json").read_text())
    golden_dbt = json.loads(GOLDEN_DBT.read_text())

    v2_events = []
    for re_ev in run_events:
        validate_run_event(re_ev)
        v2_events.extend(ingest_run_event(re_ev))

    for ev in v2_events:
        validate_event(ev)

    # Check exact BL-5 30 DIRECT / 5 INDIRECT parity against golden-dbt.json
    norm_ol = normalize_column_lineage(v2_events)
    direct_count = sum(1 for e in norm_ol if e.dep_class == "DIRECT")
    indirect_count = sum(1 for e in norm_ol if e.dep_class == "INDIRECT")
    assert direct_count == golden_dbt["counts"]["direct"] == 30
    assert indirect_count == golden_dbt["counts"]["indirect"] == 5

    golden_tuples = set()
    for fe in golden_dbt["field_edges"]:
        f_urn = parse(fe["from"])
        t_urn = parse(fe["to"])
        golden_tuples.add(
            (
                f_urn.namespace,
                f_urn.name,
                f_urn.field,
                t_urn.namespace,
                t_urn.name,
                None if fe["class"] == "INDIRECT" else t_urn.field,
                fe["class"],
                fe["subtype"],
                False,
            )
        )
    assert edge_tuples(v2_events) == golden_tuples

    # Re-emit and re-ingest: 100% lossless round trip
    re_emitted = emit_run_event(
        v2_events,
        job_namespace="dbt://otel_orders",
        job_name="dbt-ol-orders",
        event_time="2026-11-27T14:21:20Z",
    )
    validate_run_event(re_emitted)
    assert edge_tuples(run_events) == edge_tuples(v2_events) == edge_tuples(re_emitted)


def test_all_subtypes_and_legacy_100_fixture_round_trip_and_bl5_dedup():
    events = json.loads((FIXTURES_OL / "all_subtypes_roundtrip.json").read_text())
    v2_all = []
    for ev in events:
        v2_all.extend(ingest_run_event(ev))

    norm = normalize_column_lineage(v2_all)
    seen_pairs = {(e.dep_class, e.subtype) for e in norm}
    expected_pairs = {("DIRECT", s) for s in DIRECT_SUBTYPES} | {("INDIRECT", s) for s in INDIRECT_SUBTYPES}
    assert seen_pairs == expected_pairs

    # Legacy event had duplicate INDIRECT/FILTER on country in col_a and col_b -> deduplicated to 1 BL-5 edge
    legacy_edges = normalize_column_lineage(events[1])
    legacy_indirect = [e for e in legacy_edges if e.dep_class == "INDIRECT"]
    assert len(legacy_indirect) == 1
    assert legacy_indirect[0].to_field is None
    assert legacy_indirect[0].subtype == "FILTER"
    assert any(e.masking is True and e.to_field == "masked_street" for e in legacy_edges)

    re_emitted = emit_run_event(v2_all, event_time="2026-11-27T14:26:00Z")
    validate_run_event(re_emitted)
    assert edge_tuples(events) == edge_tuples(v2_all) == edge_tuples(re_emitted)


def test_merge_engine_bl5_zero_fanout_with_openlineage_events():
    run_events = json.loads((FIXTURES_OL / "dbt_ol_orders.json").read_text())
    v2_events = [ev for r in run_events for ev in ingest_run_event(r)]
    engine = MergeEngine()
    for idx, ev in enumerate(v2_events):
        engine.ingest(ev, f"2026-11-27T14:21:{idx:02d}Z")
    graph = engine.snapshot("2026-11-27T14:22:00Z")
    direct_states = [s for s in graph.values() if s.edge.get("class") == "DIRECT"]
    indirect_states = [s for s in graph.values() if s.edge.get("class") == "INDIRECT"]
    assert len(direct_states) == 30
    assert len(indirect_states) == 5
    for s in indirect_states:
        assert "#" not in s.edge["to"]
    for s in graph.values():
        assert s.state == "confirmed"
        assert s.confidence == pytest.approx(0.95)


# ---------------------------------------------------------------------------
# 2. Validation, XC-1 no-leak, Resolver fallback, WP-50 EDGE_CHANGE projection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "dep_class,subtype",
    [
        ("DIRECT", "FILTER"),
        ("DIRECT", "JOIN"),
        ("INDIRECT", "IDENTITY"),
        ("INDIRECT", "AGGREGATION"),
        ("UNKNOWN_CLASS", "IDENTITY"),
        ("DIRECT", "NOT_A_SUBTYPE"),
    ],
)
def test_invalid_class_subtype_rejected_without_leaking_payload(dep_class, subtype):
    bad = {
        "eventType": "COMPLETE",
        "eventTime": "2026-11-27T14:25:00Z",
        "run": {"runId": "00000000-0000-0000-0000-000000000001"},
        "job": {"namespace": "spark://test", "name": "job"},
        "inputs": [],
        "outputs": [
            {
                "namespace": "postgres://astronomy-db",
                "name": "astronomy_db.analytics_marts.fct",
                "facets": {
                    "columnLineage": {
                        "_producer": "https://test",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
                        "fields": {
                            "SECRET_FIELD_SENTINEL": {
                                "inputFields": [
                                    {
                                        "namespace": "postgres://astronomy-db",
                                        "name": "astronomy_db.accounting.order",
                                        "field": "SECRET_INPUT_SENTINEL",
                                        "transformations": [{"type": dep_class, "subtype": subtype}],
                                    }
                                ]
                            }
                        },
                    }
                },
            }
        ],
        "producer": "https://test",
        "schemaURL": "https://openlineage.io/spec/1-0-2/OpenLineage.json",
    }
    with pytest.raises(ValueError) as exc:
        ingest_run_event(bad)
    assert "SECRET_FIELD_SENTINEL" not in str(exc.value)
    assert "SECRET_INPUT_SENTINEL" not in str(exc.value)


def test_non_urn_namespace_resolves_via_resolver_and_rejects_ip_addresses():
    ev = {
        "eventType": "COMPLETE",
        "eventTime": "2026-11-27T14:25:00Z",
        "run": {"runId": "run-1"},
        "job": {"namespace": "dbt", "name": "stg_orders"},
        "inputs": [],
        "outputs": [
            {
                "namespace": "astronomy_db",
                "name": "analytics_staging.stg_orders",
                "facets": {
                    "columnLineage": {
                        "_producer": "https://test",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
                        "fields": {
                            "order_id": {
                                "inputFields": [
                                    {
                                        "namespace": "astronomy_db",
                                        "name": "accounting.order",
                                        "field": "order_id",
                                        "transformations": [{"type": "DIRECT", "subtype": "IDENTITY"}],
                                    }
                                ]
                            }
                        },
                    }
                },
            }
        ],
        "producer": "https://test",
        "schemaURL": "https://openlineage.io/spec/1-0-2/OpenLineage.json",
    }
    v2 = ingest_run_event(ev)
    assert v2[0]["edge"]["from"] == {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.order"}
    assert v2[0]["edge"]["to"] == {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_orders"}

    # IP address namespace rejected
    ev["outputs"][0]["namespace"] = "postgres://172.18.0.5"
    with pytest.raises(ValueError):
        ingest_run_event(ev)


def test_wp50_emit_from_edge_changes_projects_confirmed_and_verified_only():
    changes = [
        {
            "schemaVersion": "2",
            "eventType": "EDGE_CHANGE",
            "recordedAt": "2026-11-27T14:30:00Z",
            "edgeKey": "postgres://astronomy-db/astronomy_db.accounting.order#order_id | DERIVES | postgres://astronomy-db/astronomy_db.analytics_staging.stg_orders#order_id",
            "edge": {
                "from": "postgres://astronomy-db/astronomy_db.accounting.order#order_id",
                "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_orders#order_id",
                "type": "DERIVES",
                "class": "DIRECT",
                "subtype": "IDENTITY",
                "masking": False,
            },
            "change": "opened",
            "current": {
                "state": "confirmed",
                "confidence": 0.95,
                "validFrom": "2026-11-27T14:30:00Z",
                "validTo": None,
                "expressionHashes": ["sha256:0123456789abcdef"],
            },
            "causes": [{"kind": "evidence", "ref": "openlineage://run/1"}],
        },
        {
            "schemaVersion": "2",
            "eventType": "EDGE_CHANGE",
            "recordedAt": "2026-11-27T14:30:00Z",
            "edgeKey": "postgres://astronomy-db/astronomy_db.accounting.orderitem#quantity | DERIVES | postgres://astronomy-db/astronomy_db.analytics_staging.stg_order_items",
            "edge": {
                "from": "postgres://astronomy-db/astronomy_db.accounting.orderitem#quantity",
                "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_order_items",
                "type": "DERIVES",
                "class": "INDIRECT",
                "subtype": "FILTER",
                "masking": False,
            },
            "change": "opened",
            "current": {
                "state": "verified",
                "confidence": 1.0,
                "validFrom": "2026-11-27T14:30:00Z",
                "validTo": None,
                "expressionHashes": [],
            },
            "causes": [{"kind": "owner_action", "ref": "act-1"}],
        },
        # Candidate edge should be excluded from confirmed/verified projection
        {
            "schemaVersion": "2",
            "eventType": "EDGE_CHANGE",
            "recordedAt": "2026-11-27T14:30:00Z",
            "edgeKey": "postgres://astronomy-db/astronomy_db.accounting.shipping#city | DERIVES | postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#city",
            "edge": {
                "from": "postgres://astronomy-db/astronomy_db.accounting.shipping#city",
                "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#city",
                "type": "DERIVES",
                "class": "DIRECT",
                "subtype": "IDENTITY",
                "masking": False,
            },
            "change": "opened",
            "current": {
                "state": "candidate",
                "confidence": 0.5,
                "validFrom": "2026-11-27T14:30:00Z",
                "validTo": None,
                "expressionHashes": [],
            },
            "causes": [{"kind": "evidence", "ref": "ci://1"}],
        },
    ]

    projected = emit_from_edge_changes(changes)
    validate_run_event(projected)
    norm = normalize_column_lineage(projected)
    assert len(norm) == 2
    assert {(e.dep_class, e.subtype, e.to_field) for e in norm} == {
        ("DIRECT", "IDENTITY", "order_id"),
        ("INDIRECT", "FILTER", None),
    }


def test_openlineage_collector_rollup_archive_and_async_emitter(tmp_path):
    gate = threading.Event()
    emitter = EvidenceEmitter(lambda _ev: gate.wait(timeout=0.3), max_queue=4)
    archive = EventArchive(tmp_path / "ol_archive")
    collector = OpenLineageCollector(emitter=emitter, archive=archive, rollup_minute=True)

    run_ev = json.loads((FIXTURES_OL / "feast_materialization.json").read_text())
    run_ev_2 = json.loads((FIXTURES_OL / "feast_materialization.json").read_text())
    run_ev_2["eventTime"] = "2026-11-27T14:20:45Z"
    run_ev_2["run"]["runId"] = "9f6b1c80-1a2b-4c3d-9e4f-000000000002"

    collector.ingest_batch([run_ev, run_ev_2])
    flushed = collector.flush()
    assert len(flushed) == 1
    assert flushed[0]["evidence"]["count"] == 2
    assert flushed[0]["eventTime"] == "2026-11-27T14:20:00Z"
    assert len(collector.archived_digests) == 1
    assert archive.resolve(flushed[0]["evidence"]["rawRef"]) == flushed

    gate.set()
    emitter.close(timeout=0.2)
    archive.close()


# ---------------------------------------------------------------------------
# 3. Hypothesis property-based round-trip test (XC-4)
# ---------------------------------------------------------------------------

_FIELD_NAMES = st.from_regex(r"[a-z][a-z0-9_]{0,10}(\[\])?(\.[a-z][a-z0-9_]{0,8})?", fullmatch=True)


@st.composite
def _column_lineage_edges(draw):
    dep_class = draw(st.sampled_from(["DIRECT", "INDIRECT"]))
    if dep_class == "DIRECT":
        subtype = draw(st.sampled_from(sorted(DIRECT_SUBTYPES)))
        to_field = draw(_FIELD_NAMES)
    else:
        subtype = draw(st.sampled_from(sorted(INDIRECT_SUBTYPES)))
        to_field = None
    return ColumnLineageEdge(
        from_namespace="postgres://astronomy-db",
        from_name="astronomy_db.accounting.orderitem",
        from_field=draw(_FIELD_NAMES),
        to_namespace="snowflake://acme-prod",
        to_name="ANALYTICS.MARTS.FCT_ORDERS",
        to_field=to_field,
        dep_class=dep_class,
        subtype=subtype,
        masking=draw(st.booleans()) if dep_class == "DIRECT" else False,
        expr_hash=None,
    )


@settings(max_examples=40, deadline=None)
@given(edges=st.lists(_column_lineage_edges(), min_size=1, max_size=12))
def test_property_openlineage_round_trip_preserves_class_subtype_and_fields(edges):
    run_ev = emit_run_event(edges, event_time="2026-11-27T14:40:00Z")
    validate_run_event(run_ev)
    v2_events = ingest_run_event(run_ev)
    for ev in v2_events:
        validate_event(ev)
    re_emitted = emit_run_event(v2_events, event_time="2026-11-27T14:40:00Z")
    validate_run_event(re_emitted)
    assert edge_tuples(edges) == edge_tuples(run_ev) == edge_tuples(v2_events) == edge_tuples(re_emitted)


# ---------------------------------------------------------------------------
# 4. Iteration 2 Remediation Regression Tests (1-2-0 dataset-only, from=None, WP-50 folding)
# ---------------------------------------------------------------------------


def test_openlineage_120_dataset_only_facet_without_fields_accepted():
    ev = {
        "eventType": "COMPLETE",
        "eventTime": "2026-11-27T14:45:00Z",
        "run": {"runId": "run-ds-only-1"},
        "job": {"namespace": "spark://test", "name": "filter_only_job"},
        "inputs": [{"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.orderitem"}],
        "outputs": [
            {
                "namespace": "postgres://astronomy-db",
                "name": "astronomy_db.analytics_staging.stg_order_items",
                "facets": {
                    "columnLineage": {
                        "_producer": "https://test",
                        "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
                        "dataset": [
                            {
                                "namespace": "postgres://astronomy-db",
                                "name": "astronomy_db.accounting.orderitem",
                                "field": "quantity",
                                "transformations": [{"type": "INDIRECT", "subtype": "FILTER"}],
                            }
                        ],
                    }
                },
            }
        ],
        "producer": "https://test",
        "schemaURL": "https://openlineage.io/spec/1-0-2/OpenLineage.json",
    }
    validate_run_event(ev)
    v2 = ingest_run_event(ev)
    assert len(v2) == 1
    validate_event(v2[0])
    assert v2[0]["edge"]["elements"] == [
        {
            "from": "quantity",
            "to": None,
            "class": "INDIRECT",
            "subtype": "FILTER",
            "masking": False,
        }
    ]


def test_emit_run_event_rejects_null_from_field_cleanly_without_leaking_values():
    v2_null_from = {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": "2026-11-27T14:45:00Z",
        "producer": "lineage-collectors/openlineage@0.1.0",
        "edge": {
            "type": "DERIVES",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.SECRET_FROM_TBL"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.SECRET_TO_TBL"},
            "elements": [
                {"from": None, "to": "SECRET_TO_COL", "class": "DIRECT", "subtype": "TRANSFORMATION"}
            ],
        },
        "evidence": {
            "source": "openlineage",
            "weight": 0.95,
            "runtime": True,
            "observedAt": "2026-11-27T14:45:00Z",
            "rawRef": "openlineage://test/run-1",
            "replaces": "none",
        },
    }
    with pytest.raises(ValueError) as exc:
        emit_run_event([v2_null_from])
    msg = str(exc.value)
    assert "from_field" in msg
    for sentinel in ("SECRET_FROM_TBL", "SECRET_TO_TBL", "SECRET_TO_COL"):
        assert sentinel not in msg


def test_wp50_emit_from_edge_changes_folds_stream_and_excludes_closed_retired_edges():
    edge_key = (
        "postgres://astronomy-db/astronomy_db.accounting.order#order_id | "
        "DERIVES | "
        "postgres://astronomy-db/astronomy_db.analytics_staging.stg_orders#order_id"
    )
    edge_obj = {
        "from": "postgres://astronomy-db/astronomy_db.accounting.order#order_id",
        "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_orders#order_id",
        "type": "DERIVES",
        "class": "DIRECT",
        "subtype": "IDENTITY",
        "masking": False,
    }
    opened = {
        "schemaVersion": "2",
        "eventType": "EDGE_CHANGE",
        "recordedAt": "2026-11-27T14:30:00Z",
        "edgeKey": edge_key,
        "edge": edge_obj,
        "change": "opened",
        "current": {
            "state": "confirmed",
            "confidence": 0.95,
            "validFrom": "2026-11-27T14:30:00Z",
            "validTo": None,
            "expressionHashes": ["sha256:0123456789abcdef"],
        },
        "causes": [{"kind": "evidence", "ref": "openlineage://run/1"}],
    }
    closed = {
        "schemaVersion": "2",
        "eventType": "EDGE_CHANGE",
        "recordedAt": "2026-11-27T14:35:00Z",
        "edgeKey": edge_key,
        "edge": edge_obj,
        "change": "closed",
        "previous": opened["current"],
        "current": {
            "state": "retired",
            "confidence": 0.95,
            "validFrom": "2026-11-27T14:30:00Z",
            "validTo": "2026-11-27T14:35:00Z",
            "expressionHashes": ["sha256:0123456789abcdef"],
        },
        "causes": [{"kind": "clock", "ref": "ttl-expired"}],
    }

    # [opened(confirmed), closed(retired)] -> empty outputs
    projected = emit_from_edge_changes([opened, closed])
    validate_run_event(projected)
    assert projected["outputs"] == []
    assert projected["inputs"] == []

    # Out-of-order stream [closed(14:35), opened(14:30)] still folds chronologically to closed -> empty
    projected_ooo = emit_from_edge_changes([closed, opened])
    validate_run_event(projected_ooo)
    assert projected_ooo["outputs"] == []

    # Reopened edge later than close -> projected
    reopened = {
        **opened,
        "recordedAt": "2026-11-27T14:40:00Z",
        "current": {
            **opened["current"],
            "validFrom": "2026-11-27T14:40:00Z",
        },
    }
    projected_reopened = emit_from_edge_changes([opened, closed, reopened])
    validate_run_event(projected_reopened)
    assert len(normalize_column_lineage(projected_reopened)) == 1


# ---------------------------------------------------------------------------
# 5. Iteration 3 Remediation Regression Tests (multi-line JSONL & line resilience)
# ---------------------------------------------------------------------------


def test_openlineage_collector_ingest_file_multiline_jsonl_and_resilience(tmp_path):
    valid_1 = json.loads((FIXTURES_OL / "feast_materialization.json").read_text())
    valid_2 = json.loads((FIXTURES_OL / "feast_materialization.json").read_text())
    valid_2["eventTime"] = "2026-11-27T14:20:45Z"
    valid_2["run"]["runId"] = "9f6b1c80-1a2b-4c3d-9e4f-000000000099"

    # Multi-line JSONL starting with '{' must parse cleanly without JSONDecodeError: Extra data
    pure_jsonl = tmp_path / "events.jsonl"
    pure_jsonl.write_text(json.dumps(valid_1) + "\n" + json.dumps(valid_2) + "\n", encoding="utf-8")

    collector = OpenLineageCollector(rollup_minute=True)
    ingested = collector.ingest_file(pure_jsonl)
    assert len(ingested) == 2
    flushed = collector.flush()
    assert len(flushed) == 1
    assert flushed[0]["evidence"]["count"] == 2

    # Mixed blank, malformed JSON, schema-invalid RunEvent, and valid RunEvents
    mixed_jsonl = tmp_path / "mixed.jsonl"
    mixed_jsonl.write_text(
        "\nnot-json\n"
        + json.dumps(valid_1)
        + '\n{"bad": "event"}\n'
        + json.dumps(valid_2)
        + "\n",
        encoding="utf-8",
    )
    mixed_collector = OpenLineageCollector(rollup_minute=True)
    mixed_ingested = mixed_collector.ingest_file(mixed_jsonl)
    assert len(mixed_ingested) == 2
    assert mixed_collector.diagnostics["malformed_jsonl_lines"] == 1
    assert mixed_collector.diagnostics["invalid_run_events"] == 1
    assert mixed_collector.diagnostics["run_events_processed"] == 2

    # Strict mode raises on invalid RunEvent in JSONL while single-event .json still raises
    strict_collector = OpenLineageCollector()
    with pytest.raises(ValueError):
        strict_collector.ingest_file(mixed_jsonl, strict=True)

