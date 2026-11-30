"""Unit, property, and fixture-replay tests for Wave 4 WP-39, WP-40, and WP-41."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
import pytest
import yaml

from lineage.assertions import AssertionManager, AssertionStore
from lineage.checks import (
    detect_coverage_gaps,
    eval_condition,
    evaluate_capture,
    evaluate_checks,
    run_checks,
)
from lineage.config import repository_root, schema
from lineage.evidence import prepare_event, validate_event
from lineage.timeline import (
    ChangeTimeline,
    Timeline,
    extract_db_lock_change_event,
    extract_db_lock_events_from_capture,
    ingest_db_span,
)
from lineage.urn import normalize


@pytest.fixture(scope="module")
def repo_root() -> Path:
    return repository_root()


@pytest.fixture(scope="module")
def fixtures_dir(repo_root: Path) -> Path:
    return repo_root / "fixtures/otel-demo-3.1.0"


@pytest.fixture(scope="module")
def checks_config(fixtures_dir: Path) -> dict[str, Any]:
    return yaml.safe_load((fixtures_dir / "checks.yaml").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def golden_graph(fixtures_dir: Path) -> dict[str, Any]:
    return json.loads((fixtures_dir / "golden-graph.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def incident_scenarios(fixtures_dir: Path) -> dict[str, Any]:
    return json.loads((fixtures_dir / "incident-scenarios.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def envelope_validator() -> Draft202012Validator:
    return Draft202012Validator(
        schema("factory/specs/evidence/interfaces/envelope-v2.schema.json"),
        format_checker=FormatChecker(),
    )


# ---------------------------------------------------------------------------
# WP-39: Check Runner
# ---------------------------------------------------------------------------


def test_checks_run_replay_zero_baseline_false_alarms_and_i1_detection(
    fixtures_dir: Path,
    checks_config: dict[str, Any],
    envelope_validator: Draft202012Validator,
):
    checks_run = json.loads(
        (fixtures_dir / "capture-2026-11-27/checks-run.json").read_text(encoding="utf-8")
    )
    events = evaluate_checks(checks_config, checks_run)
    assert len(events) == len(checks_run["windows"])
    assert run_checks is evaluate_checks

    for ev in events:
        envelope_validator.validate(ev)
        validate_event(ev)
        assert ev["eventType"] == "QUALITY_ASSERTION"

    # Baseline period before paymentFailure flip at 14:24:55Z has 0 false alarms
    baseline_fails = [
        ev
        for ev in events
        if ev["eventTime"] <= "2026-11-27T14:24:56Z"
        and ev["assertion"]["result"] == "fail"
    ]
    assert baseline_fails == []

    # I1 checkout-errors fires at 14:26:56Z (2.0m after injection)
    i1_fails = [
        ev
        for ev in events
        if ev["assertion"]["check"] == "checkout-errors"
        and ev["assertion"]["result"] == "fail"
    ]
    assert i1_fails
    assert i1_fails[0]["eventTime"] == "2026-11-27T14:26:56Z"


def test_healthy_summary_metrics_all_pass(
    checks_config: dict[str, Any],
    envelope_validator: Draft202012Validator,
):
    healthy = {
        "window": {"start": "2026-11-27T14:13:00Z", "end": "2026-11-27T14:15:00Z"},
        "metrics": {
            "orders-rate": {"rate_ratio": 1.0, "events": 30},
            "fraud-detection-lag": {"value": 0.0},
            "accounting-order-rate": {"rate_ratio": 1.0, "events": 30},
            "checkout-errors": {"error_share": 0.0},
            "product-catalog-latency": {"p95_ms": 120.0},
            "checkout-latency": {"p95_ms": 250.0},
            "accounting-lag": {"value": 0.0},
        },
    }
    results = evaluate_checks(checks_config, healthy)
    assert len(results) == len(checks_config["checks"])
    for ev in results:
        envelope_validator.validate(ev)
        assert ev["assertion"]["result"] == "pass"


def test_rate_check_widens_window_and_respects_min_events(checks_config: dict[str, Any]):
    # 3 events/min over 10m = 30 total; 2m has 6 < 20 -> widens to 7m (21 >= 20)
    samples = [
        {
            "ts": f"2026-11-27T14:{10 + m:02d}:00Z",
            "metric": "kafka.partition.current_offset",
            "labels": {"topic": "orders"},
            "value": 3.0,
        }
        for m in range(10)
    ]
    results = evaluate_checks(checks_config, samples, at="2026-11-27T14:20:00Z")
    orders_rate = next(r for r in results if r["assertion"]["check"] == "orders-rate")
    assert orders_rate["assertion"]["result"] == "pass"
    start = datetime.fromisoformat(orders_rate["assertion"]["window"]["start"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(orders_rate["assertion"]["window"]["end"].replace("Z", "+00:00"))
    assert end - start == timedelta(minutes=7)

    # Very sparse traffic (1 event/min -> max 10 events in 10m baseline < 20) -> no_data
    sparse = [
        {
            "ts": f"2026-11-27T14:{10 + m:02d}:00Z",
            "metric": "kafka.partition.current_offset",
            "labels": {"topic": "orders"},
            "value": 1.0,
        }
        for m in range(10)
    ]
    sparse_res = evaluate_checks(checks_config, sparse, at="2026-11-27T14:20:00Z")
    sparse_rate = next(r for r in sparse_res if r["assertion"]["check"] == "orders-rate")
    assert sparse_rate["assertion"]["result"] == "no_data"


def test_zero_initialized_error_counter_and_non_finite_clamping(
    checks_config: dict[str, Any],
    envelope_validator: Draft202012Validator,
):
    samples = [
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "traces.span.metrics.calls",
            "labels": {
                "service.name": "checkout",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.CheckoutService/PlaceOrder",
                "status.code": "STATUS_CODE_OK",
            },
            "value": 42.0,
        },
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "traces.span.metrics.duration",
            "labels": {
                "service.name": "product-catalog",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.ProductCatalogService/GetProduct",
            },
            "p95_ms": float("inf"),
        },
    ]
    results = evaluate_checks(checks_config, samples, at="2026-11-27T14:20:00Z")
    checkout_err = next(r for r in results if r["assertion"]["check"] == "checkout-errors")
    cat_lat = next(r for r in results if r["assertion"]["check"] == "product-catalog-latency")
    envelope_validator.validate(checkout_err)
    envelope_validator.validate(cat_lat)
    assert checkout_err["assertion"]["result"] == "pass"
    assert checkout_err["assertion"]["values"]["error_share"] == 0.0
    # inf > 1s fails the check, while serialized value is JSON-safe None
    assert cat_lat["assertion"]["result"] == "fail"
    assert cat_lat["assertion"]["values"]["p95"] is None


def test_otlp_metrics_jsonl_capture_evaluation(
    tmp_path: Path,
    checks_config: dict[str, Any],
    envelope_validator: Draft202012Validator,
):
    t0 = datetime(2026, 11, 27, 14, 0, 0, tzinfo=timezone.utc)
    lines: list[str] = []
    # 15 minutes of metrics: 4 orders/min baseline, then drop to 0 in last 3 minutes + high lag + overflow histogram
    cum_orders = 0
    cum_calls_ok = 0
    cum_calls_err = 0
    hist_b0 = 0
    hist_binf = 0
    for m in range(16):
        ts_ns = str(int((t0 + timedelta(minutes=m)).timestamp()) * 1_000_000_000)
        if m < 13:
            cum_orders += 4
            cum_calls_ok += 10
            hist_b0 += 10
            lag = 2.0
        else:
            cum_orders += 0
            cum_calls_ok += 5
            cum_calls_err += 5
            hist_binf += 10
            lag = 650.0
        doc = {
            "resourceMetrics": [
                {
                    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
                    "scopeMetrics": [
                        {
                            "metrics": [
                                {
                                    "name": "kafka.partition.current_offset",
                                    "sum": {
                                        "dataPoints": [
                                            {
                                                "timeUnixNano": ts_ns,
                                                "asInt": str(cum_orders),
                                                "attributes": [{"key": "topic", "value": {"stringValue": "orders"}}],
                                            }
                                        ]
                                    },
                                },
                                {
                                    "name": "kafka.consumer_group.lag_sum",
                                    "gauge": {
                                        "dataPoints": [
                                            {
                                                "timeUnixNano": ts_ns,
                                                "asDouble": lag,
                                                "attributes": [
                                                    {"key": "group", "value": {"stringValue": "fraud-detection"}},
                                                    {"key": "topic", "value": {"stringValue": "orders"}},
                                                ],
                                            }
                                        ]
                                    },
                                },
                                {
                                    "name": "traces.span.metrics.calls",
                                    "sum": {
                                        "dataPoints": [
                                            {
                                                "timeUnixNano": ts_ns,
                                                "asInt": str(cum_calls_ok),
                                                "attributes": [
                                                    {"key": "span.kind", "value": {"stringValue": "SPAN_KIND_SERVER"}},
                                                    {"key": "span.name", "value": {"stringValue": "oteldemo.CheckoutService/PlaceOrder"}},
                                                    {"key": "status.code", "value": {"stringValue": "STATUS_CODE_OK"}},
                                                ],
                                            },
                                            {
                                                "timeUnixNano": ts_ns,
                                                "asInt": str(cum_calls_err),
                                                "attributes": [
                                                    {"key": "span.kind", "value": {"stringValue": "SPAN_KIND_SERVER"}},
                                                    {"key": "span.name", "value": {"stringValue": "oteldemo.CheckoutService/PlaceOrder"}},
                                                    {"key": "status.code", "value": {"stringValue": "STATUS_CODE_ERROR"}},
                                                ],
                                            },
                                        ]
                                    },
                                },
                                {
                                    "name": "traces.span.metrics.duration",
                                    "histogram": {
                                        "dataPoints": [
                                            {
                                                "timeUnixNano": ts_ns,
                                                "count": str(hist_b0 + hist_binf),
                                                "bucketCounts": [str(hist_b0), str(hist_binf)],
                                                "explicitBounds": [500.0],
                                                "attributes": [
                                                    {"key": "span.kind", "value": {"stringValue": "SPAN_KIND_SERVER"}},
                                                    {"key": "span.name", "value": {"stringValue": "oteldemo.CheckoutService/PlaceOrder"}},
                                                ],
                                            }
                                        ]
                                    },
                                },
                            ]
                        }
                    ],
                }
            ]
        }
        lines.append(json.dumps(doc))
    (tmp_path / "metrics.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Baseline check at t0 + 12m -> all evaluated checks pass
    base_events = evaluate_capture(checks_config, tmp_path, at="2026-11-27T14:12:00Z")
    for ev in base_events:
        envelope_validator.validate(ev)
        assert ev["assertion"]["result"] in {"pass", "no_data"}

    # Incident check at t0 + 15m -> orders-rate, fraud-detection-lag, checkout-errors, checkout-latency all fail
    fail_events = evaluate_checks(checks_config, tmp_path, at="2026-11-27T14:15:00Z")
    by_id = {ev["assertion"]["check"]: ev for ev in fail_events}
    for ev in fail_events:
        envelope_validator.validate(ev)
    assert by_id["orders-rate"]["assertion"]["result"] == "fail"
    assert by_id["fraud-detection-lag"]["assertion"]["result"] == "fail"
    assert by_id["checkout-errors"]["assertion"]["result"] == "fail"
    assert by_id["checkout-latency"]["assertion"]["result"] == "fail"
    assert by_id["checkout-latency"]["assertion"]["values"]["p95"] is None


def test_eval_condition_and_coverage_gaps(
    checks_config: dict[str, Any],
    incident_scenarios: dict[str, Any],
):
    assert eval_condition("rate_ratio < 0.5 or rate_ratio > 3.0", {"rate_ratio": 0.4}) is True
    assert eval_condition("rate_ratio < 0.5 or rate_ratio > 3.0", {"rate_ratio": 1.2}) is False
    assert eval_condition("p95 > 1s", {"p95_ms": 1200.0}) is True
    assert eval_condition("p95 > 1s", None) is None

    i5 = next(row for row in incident_scenarios["incidents"] if row["id"] == "I5")
    gap_i5 = detect_coverage_gaps(i5, checks_config=checks_config, check_results=[])
    assert gap_i5["detected"] is False
    assert gap_i5["detection_time"] is None
    assert gap_i5["requires_fresh_run_validation"] is True
    assert "cart" in gap_i5["finding"].lower()

    i10 = next(row for row in incident_scenarios["incidents"] if row["id"] == "I10")
    gap_i10 = detect_coverage_gaps(i10, checks_config=checks_config, check_results=[])
    assert gap_i10["detected"] is False
    assert gap_i10["detection_time"] is None
    assert "loadgeneratorfloodhomepage" in gap_i10["finding"].lower()


# ---------------------------------------------------------------------------
# WP-40: Assertion Store
# ---------------------------------------------------------------------------


def test_assertion_store_normalizes_queues_and_deduplicates(repo_root: Path):
    assert AssertionManager is AssertionStore
    check_ev = json.loads(
        (repo_root / "factory/specs/evidence/examples/check-result.json").read_text(encoding="utf-8")
    )
    store = AssertionStore()
    store.ingest(check_ev)
    assert store.queued_count() == 1
    assert store.queued_count("kafka://otel-demo/orders") == 1
    assert len(store.pending_unknown()) == 1

    # Register attaches queued assertion; re-ingesting same event is idempotent
    newly_attached = store.register_node("kafka://otel-demo/orders")
    assert len(newly_attached) == 1
    assert store.queued_count() == 0
    assert len(store.pending_unknown()) == 0
    store.ingest(check_ev)
    assert len(store.for_node("kafka://otel-demo/orders")) == 1

    # Quoted URN normalization: accounting."order" == accounting.order
    quoted_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "QUALITY_ASSERTION",
            "eventTime": "2026-11-27T14:27:56Z",
            "producer": "lineage-collectors/checks@0.1.0",
            "assertion": {
                "check": "accounting-order-rate",
                "node": 'postgres://astronomy-db/astronomy_db.accounting."order"',
                "result": "fail",
                "window": {"start": "2026-11-27T14:20:56Z", "end": "2026-11-27T14:27:56Z"},
                "values": {"rate_ratio": 0.25},
                "rule": "rate_ratio < 0.5",
            },
        }
    )
    store.register_node(normalize('postgres://astronomy-db/astronomy_db.accounting."order"'))
    store.ingest(quoted_ev)
    attached_order = store.for_node('postgres://astronomy-db/astronomy_db.accounting."order"', result="fail")
    assert len(attached_order) == 1
    assert attached_order[0]["node"] == "postgres://astronomy-db/astronomy_db.accounting.order"
    assert store.failing_nodes() == {"postgres://astronomy-db/astronomy_db.accounting.order"}


def test_assertion_store_ingests_wp34_contract_breach_and_rejects_invalid():
    store = AssertionStore(known_nodes={"kafka://otel-demo/orders#shipping_address.zip_code"})
    breach = {
        "eventType": "CONTRACT_BREACH",
        "contract_id": "orders_v1",
        "node": "kafka://otel-demo/orders#shipping_address.zip_code",
        "result": "block",
        "at": "2026-11-27T14:30:00Z",
        "why": "Removed tier-1 confirmed column without version bump",
    }
    rec = store.ingest_contract_breach(breach)
    assert rec["check"] == "orders-v1"
    assert rec["result"] == "fail"
    assert len(store.for_node("kafka://otel-demo/orders#shipping_address.zip_code")) == 1

    with pytest.raises(ValueError):
        store.ingest({"schemaVersion": "2", "eventType": "QUALITY_ASSERTION"})


# ---------------------------------------------------------------------------
# WP-41: Change Timeline & Silent DB Lock Extractor
# ---------------------------------------------------------------------------


def test_timeline_ingests_both_runs_and_joins_all_20_flag_edges(
    fixtures_dir: Path,
    golden_graph: dict[str, Any],
):
    assert Timeline is ChangeTimeline
    assert len(golden_graph["flag_edges"]) == 20

    tl = ChangeTimeline()
    run1_events = [
        json.loads(line)
        for line in (fixtures_dir / "capture-2026-11-27/change-events.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    run2_events = [
        json.loads(line)
        for line in (fixtures_dir / "capture-2026-11-27/change-events-run2.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    for ev in [*run1_events, *run2_events]:
        tl.ingest(ev)

    # run_marker lines excluded from change events and captured in markers
    assert len(tl.markers) == sum(1 for ev in run2_events if ev["kind"] == "run_marker")
    expected_changes = len(run1_events) + sum(1 for ev in run2_events if ev["kind"] != "run_marker")
    assert len(tl.all_events()) == expected_changes

    # Late registration of flag_edges retroactively joins services without flagd spans (D29)
    assert tl.flag_edges == {}
    tl.register_flag_edges(golden_graph["flag_edges"])
    assert sum(len(v) for v in tl.flag_edges.values()) == 20

    # Services with NO flagd spans (checkout, product-catalog, payment, shipping) must still see flag changes
    assert any(
        e.get("flag") == "paymentFailure"
        for e in tl.events_for_service("svc://otel-demo/payment")
    )
    assert any(
        e.get("flag") == "productCatalogFailure"
        for e in tl.events_for_service("svc://otel-demo/product-catalog")
    )
    assert any(
        e.get("flag") == "emitRawPii"
        for e in tl.events_for_service("svc://otel-demo/checkout")
    )
    assert any(
        e.get("flag") == "intlShippingSlowdown"
        for e in tl.events_for_service("svc://otel-demo/shipping")
    )

    # service_stop and service_start on accounting
    acct_events = tl.events_for_service("svc://otel-demo/accounting")
    assert {e["kind"] for e in acct_events} == {"service_stop", "service_start"}


def test_timeline_exact_closed_window_boundaries():
    tl = ChangeTimeline()
    for label, ts in [
        ("before", "2026-11-27T14:19:59Z"),
        ("start", "2026-11-27T14:20:00Z"),
        ("end", "2026-11-27T14:40:00Z"),
        ("after", "2026-11-27T14:40:01Z"),
    ]:
        tl.ingest(
            prepare_event(
                {
                    "schemaVersion": "2",
                    "eventType": "CHANGE_EVENT",
                    "eventTime": ts,
                    "producer": "lineage-twin/flip@0.1.0",
                    "change": {
                        "kind": "flag_change",
                        "subject": f"flag://otel-demo/test_{label}",
                        "at": ts,
                        "from": "off",
                        "to": "on",
                    },
                }
            )
        )
    res = tl.query_window("2026-11-27T14:20:00Z", "2026-11-27T14:40:00Z")
    assert {r["subject"] for r in res} == {
        "flag://otel-demo/test_start",
        "flag://otel-demo/test_end",
    }


def test_db_lock_span_extraction_silent_and_xc1_clean(
    caplog: pytest.LogCaptureFixture,
    envelope_validator: Draft202012Validator,
):
    assert ingest_db_span is extract_db_lock_change_event
    ns = str(int(datetime(2026, 11, 27, 17, 46, 7, tzinfo=timezone.utc).timestamp()) * 1_000_000_000)
    lock_span = {
        "traceId": "trace-lock",
        "spanId": "span-lock",
        "kind": 3,
        "startTimeUnixNano": ns,
        "attributes": [
            {"key": "db.system.name", "value": {"stringValue": "postgresql"}},
            {"key": "db.namespace", "value": {"stringValue": "astronomy_db"}},
            {"key": "db.query.text", "value": {"stringValue": "LOCK TABLE catalog.products IN ACCESS EXCLUSIVE MODE"}},
        ],
    }
    sentinel_span = {
        "traceId": "trace-sel",
        "spanId": "span-sel",
        "kind": 3,
        "startTimeUnixNano": ns,
        "attributes": [
            {"key": "db.system.name", "value": {"stringValue": "postgresql"}},
            {"key": "db.namespace", "value": {"stringValue": "astronomy_db"}},
            {"key": "db.query.text", "value": {"stringValue": "SELECT * FROM catalog.products WHERE secret = 'XC1_SQL_SENTINEL'"}},
        ],
    }

    with caplog.at_level(logging.WARNING):
        ev = extract_db_lock_change_event(lock_span, service_name="product-catalog")
        non_lock = extract_db_lock_change_event(sentinel_span)
    assert caplog.records == []
    assert non_lock is None
    assert ev is not None
    envelope_validator.validate(ev)
    assert ev["change"]["kind"] == "config_change"
    assert ev["change"]["subject"] == "postgres://astronomy-db/astronomy_db.catalog.products"
    assert ev["change"]["to"] == "ACCESS EXCLUSIVE"
    assert "XC1_SQL_SENTINEL" not in json.dumps(ev)

    batch = extract_db_lock_events_from_capture(
        export_documents={
            "traces.jsonl": [
                {
                    "resourceSpans": [
                        {
                            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "product-catalog"}}]},
                            "scopeSpans": [{"spans": [lock_span, sentinel_span]}],
                        }
                    ]
                }
            ]
        }
    )
    assert len(batch) == 1
    assert batch[0]["change"]["subject"] == "postgres://astronomy-db/astronomy_db.catalog.products"


# ---------------------------------------------------------------------------
# Iteration 2 Regression Tests (WP-39, WP-40, WP-41)
# ---------------------------------------------------------------------------


def test_samples_nan_poisoning_and_all_nan_no_data(
    checks_config: dict[str, Any],
    envelope_validator: Draft202012Validator,
):
    samples = [
        # lag_sum: NaN before 900.0 -> must evaluate max over finite non-NaN values -> fail
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "kafka.consumer_group.lag_sum",
            "labels": {"group": "fraud-detection", "topic": "orders"},
            "value": float("nan"),
        },
        {
            "ts": "2026-11-27T14:20:00Z",
            "metric": "kafka.consumer_group.lag_sum",
            "labels": {"group": "fraud-detection", "topic": "orders"},
            "value": 900.0,
        },
        # lag_sum (accounting-lag): all-NaN -> must evaluate to no_data
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "kafka.consumer_group.lag_sum",
            "labels": {"group": "accounting", "topic": "orders"},
            "value": float("nan"),
        },
        {
            "ts": "2026-11-27T14:20:00Z",
            "metric": "kafka.consumer_group.lag_sum",
            "labels": {"group": "accounting", "topic": "orders"},
            "value": float("nan"),
        },
        # duration (checkout-latency): NaN before 100.0 -> pass with p95 == 100.0
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "traces.span.metrics.duration",
            "labels": {
                "service.name": "checkout",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.CheckoutService/PlaceOrder",
            },
            "p95_ms": float("nan"),
        },
        {
            "ts": "2026-11-27T14:20:00Z",
            "metric": "traces.span.metrics.duration",
            "labels": {
                "service.name": "checkout",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.CheckoutService/PlaceOrder",
            },
            "p95_ms": 100.0,
        },
        # duration (product-catalog-latency): NaN before +inf -> fail with p95 clamped to None
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "traces.span.metrics.duration",
            "labels": {
                "service.name": "product-catalog",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.ProductCatalogService/GetProduct",
            },
            "p95_ms": float("nan"),
        },
        {
            "ts": "2026-11-27T14:20:00Z",
            "metric": "traces.span.metrics.duration",
            "labels": {
                "service.name": "product-catalog",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.ProductCatalogService/GetProduct",
            },
            "p95_ms": float("inf"),
        },
        # rate (orders-rate): all-NaN -> no_data without ValueError
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "kafka.partition.current_offset",
            "labels": {"topic": "orders"},
            "value": float("nan"),
        },
    ]
    results = evaluate_checks(checks_config, samples, at="2026-11-27T14:20:00Z")
    by_id = {r["assertion"]["check"]: r for r in results}
    for ev in results:
        envelope_validator.validate(ev)

    assert by_id["fraud-detection-lag"]["assertion"]["result"] == "fail"
    assert by_id["fraud-detection-lag"]["assertion"]["values"]["value"] == 900.0
    assert by_id["accounting-lag"]["assertion"]["result"] == "no_data"
    assert by_id["checkout-latency"]["assertion"]["result"] == "pass"
    assert by_id["checkout-latency"]["assertion"]["values"]["p95"] == 100.0
    assert by_id["product-catalog-latency"]["assertion"]["result"] == "fail"
    assert by_id["product-catalog-latency"]["assertion"]["values"]["p95"] is None
    assert by_id["orders-rate"]["assertion"]["result"] == "no_data"


def test_calls_precomputed_error_share_uses_latest_finite_sample(
    checks_config: dict[str, Any],
    envelope_validator: Draft202012Validator,
):
    samples = [
        {
            "ts": "2026-11-27T14:19:00Z",
            "metric": "traces.span.metrics.calls",
            "labels": {
                "service.name": "checkout",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.CheckoutService/PlaceOrder",
            },
            "error_share": 0.01,
        },
        {
            "ts": "2026-11-27T14:20:00Z",
            "metric": "traces.span.metrics.calls",
            "labels": {
                "service.name": "checkout",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.CheckoutService/PlaceOrder",
            },
            "error_share": 0.50,
        },
    ]
    results = evaluate_checks(checks_config, samples, at="2026-11-27T14:20:00Z")
    checkout_err = next(r for r in results if r["assertion"]["check"] == "checkout-errors")
    envelope_validator.validate(checkout_err)
    assert checkout_err["assertion"]["result"] == "fail"
    assert checkout_err["assertion"]["values"]["error_share"] == 0.50


def test_detect_coverage_gaps_parses_utc_timestamps_not_lexicographic():
    incident = {"id": "I1", "family": "feature_flag"}

    gap_tz = detect_coverage_gaps(
        incident,
        check_results=[
            {
                "eventType": "QUALITY_ASSERTION",
                "eventTime": "2026-11-27T14:00:00Z",
                "assertion": {"check": "c1", "result": "fail", "window": {"end": "2026-11-27T14:00:00Z"}},
            },
            {
                "eventType": "QUALITY_ASSERTION",
                "eventTime": "2026-11-27T15:00:00+02:00",  # 13:00:00Z
                "assertion": {"check": "c2", "result": "fail", "window": {"end": "2026-11-27T15:00:00+02:00"}},
            },
        ],
    )
    assert gap_tz["detected"] is True
    assert gap_tz["detection_time"] == "2026-11-27T13:00:00Z"

    gap_frac = detect_coverage_gaps(
        incident,
        check_results=[
            {
                "eventType": "QUALITY_ASSERTION",
                "eventTime": "2026-11-27T14:00:00.500000Z",
                "assertion": {"check": "c1", "result": "fail", "window": {"end": "2026-11-27T14:00:00.500000Z"}},
            },
            {
                "eventType": "QUALITY_ASSERTION",
                "eventTime": "2026-11-27T14:00:00Z",
                "assertion": {"check": "c2", "result": "fail", "window": {"end": "2026-11-27T14:00:00Z"}},
            },
        ],
    )
    assert gap_frac["detected"] is True
    assert gap_frac["detection_time"] == "2026-11-27T14:00:00Z"


def test_checks_run_dict_missing_events_requires_date_or_at(
    checks_config: dict[str, Any],
    envelope_validator: Draft202012Validator,
):
    payload = {
        "windows": [
            {"at": "14:15:56", "check": "checkout-errors", "values": {"error_share": 0.0}},
        ],
        "events": [],
    }
    with pytest.raises(ValueError):
        evaluate_checks(checks_config, payload)

    events = evaluate_checks(checks_config, payload, at="2026-12-01T14:20:00Z")
    assert len(events) == 1
    envelope_validator.validate(events[0])
    assert events[0]["eventTime"] == "2026-12-01T14:15:56Z"
    assert events[0]["assertion"]["result"] == "pass"


def test_assertion_store_ingests_wp34_evaluate_gate_violations_and_assertions():
    from lineage.services.gate import evaluate_gate, load_contracts

    gate_res = evaluate_gate(
        changes=[{"element": "kafka://otel-demo/orders#order_id", "kind": "retyped", "class": "breaking"}],
        downstream=[],
        contracts=load_contracts(),
        mode="block",
    )
    assert gate_res["violations"]
    assert gate_res["assertions"]

    store_breach = AssertionStore(known_nodes={"kafka://otel-demo/orders#order_id"})
    rec1 = store_breach.ingest_contract_breach(gate_res["violations"][0])
    assert rec1["result"] == "fail"
    assert rec1["node"] == "kafka://otel-demo/orders#order_id"

    store_ingest = AssertionStore(known_nodes={"kafka://otel-demo/orders#order_id"})
    rec2 = store_ingest.ingest(gate_res["violations"][0])
    assert rec2["result"] == "fail"
    assert rec2["node"] == "kafka://otel-demo/orders#order_id"
    assert len(store_ingest.for_node("kafka://otel-demo/orders#order_id", result="fail")) == 1

    store_assertions = AssertionStore(known_nodes={"kafka://otel-demo/orders#order_id"})
    attached_assertions = store_assertions.ingest_all(gate_res["assertions"])
    assert len(attached_assertions) == len(gate_res["assertions"])
    assert all(a["result"] == "fail" for a in attached_assertions)

    mnf_viol = {
        "from": "api://otel-demo/checkout/PlaceOrder/request#card_cvv",
        "to": "otel://otel-demo/otel-collector/traces#demo.payment.card_cvv",
        "rule": {
            "from": "api://otel-demo/checkout/PlaceOrder/request#card_cvv",
            "to": "otel://otel-demo/otel-collector/traces#demo.payment.card_cvv",
            "why": "CVV",
        },
        "why": "CVV",
    }
    mnf_target = "otel://otel-demo/otel-collector/traces#demo.payment.card_cvv"
    store_mnf = AssertionStore(known_nodes={mnf_target})
    mnf_rec = store_mnf.ingest_contract_breach(mnf_viol)
    assert mnf_rec["result"] == "fail"
    assert mnf_rec["check"] == "must-not-flow"
    assert mnf_rec["rule"] == "CVV"
    assert mnf_rec["node"] == mnf_target

    store_mnf_via_ingest = AssertionStore(known_nodes={mnf_target})
    mnf_rec2 = store_mnf_via_ingest.ingest(mnf_viol)
    assert mnf_rec2["result"] == "fail"
    assert mnf_rec2["check"] == "must-not-flow"
    assert mnf_rec2["rule"] == "CVV"


def test_db_lock_span_filtering_exclusive_vs_dml_modes(
    envelope_validator: Draft202012Validator,
):
    ns = str(int(datetime(2026, 11, 27, 17, 46, 7, tzinfo=timezone.utc).timestamp()) * 1_000_000_000)

    def _span(sql: str) -> dict[str, Any]:
        return {
            "traceId": "trace-mode",
            "spanId": "span-mode",
            "kind": 3,
            "startTimeUnixNano": ns,
            "attributes": [
                {"key": "db.system.name", "value": {"stringValue": "postgresql"}},
                {"key": "db.namespace", "value": {"stringValue": "astronomy_db"}},
                {"key": "db.query.text", "value": {"stringValue": sql}},
            ],
        }

    for sql, expected_mode in [
        ("LOCK TABLE catalog.products", "ACCESS EXCLUSIVE"),
        ("LOCK TABLE catalog.products IN EXCLUSIVE MODE", "EXCLUSIVE"),
    ]:
        ev = extract_db_lock_change_event(_span(sql), service_name="product-catalog")
        assert ev is not None
        envelope_validator.validate(ev)
        assert ev["change"]["to"] == expected_mode

    for non_blocking_sql in [
        "LOCK TABLE catalog.products IN ROW EXCLUSIVE MODE",
        "LOCK TABLE catalog.products IN SHARE ROW EXCLUSIVE MODE",
        "LOCK TABLE catalog.products IN SHARE UPDATE EXCLUSIVE MODE",
        "LOCK TABLE catalog.products IN SHARE MODE",
    ]:
        assert extract_db_lock_change_event(_span(non_blocking_sql), service_name="product-catalog") is None
