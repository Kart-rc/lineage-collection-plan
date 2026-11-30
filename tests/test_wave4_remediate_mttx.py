"""Unit and contract tests for WP-43 (remediate) and WP-44 (mttx)."""
from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from lineage.catalog import Catalog
from lineage.config import repository_root
from lineage.services.mttx import MttxRecorder
from lineage.services.remediate import CircuitBreaker, build_remediation_plan, compute_blast_radius


def _fixtures() -> Path:
    return repository_root() / "fixtures/otel-demo-3.1.0"


def test_compute_blast_radius_matches_runs_incident_i1():
    """S-IR-05: splits affected post-failure runs vs not_yet_affected pre-failure datasets."""
    runs_i1 = json.loads((_fixtures() / "dbt/runs-incident-I1.json").read_text(encoding="utf-8"))
    golden_dbt = json.loads((_fixtures() / "dbt/golden-dbt.json").read_text(encoding="utf-8"))

    result = compute_blast_radius(
        failure_time=runs_i1["failure_time"],
        runs=runs_i1["runs"],
        downstream_datasets=golden_dbt["datasets"],
    )
    assert set(result["affected"]) == set(runs_i1["expected_blast_radius"]["affected"])
    assert set(result["not_yet_affected"]) == set(runs_i1["expected_blast_radius"]["not_yet_affected"])


def test_build_remediation_plan_i1_topological_order_and_owners():
    """S-IR-06: I1 paymentFailure plan follows graph order with owner per step."""
    catalog = yaml.safe_load((_fixtures() / "catalog.yaml").read_text(encoding="utf-8"))
    golden_dbt = json.loads((_fixtures() / "dbt/golden-dbt.json").read_text(encoding="utf-8"))

    plan = build_remediation_plan(
        cause_urn="flag://otel-demo/paymentFailure",
        downstream=golden_dbt["datasets"],
        catalog=catalog,
    )
    steps = plan["steps"]
    assert len(steps) == 8
    assert all(step.get("owner") for step in steps)

    # Exact S-IR-06 sequence: payment -> checkout -> accounting -> dbt staging -> dbt marts -> BI
    assert steps[0]["target"] == "flag://otel-demo/paymentFailure"
    assert steps[0]["owner"] == "team-payments"
    assert steps[1]["target"] == "svc://otel-demo/checkout"
    assert steps[1]["owner"] == "team-payments"
    assert steps[2]["target"] == "svc://otel-demo/accounting"
    assert steps[2]["owner"] == "team-finance-data"
    assert all("analytics_staging." in s["target"] for s in steps[3:6])
    assert "analytics_marts.fct_order_value" in steps[6]["target"]
    assert steps[7]["target"] == "bi://finance/finance_orders_dashboard"
    assert steps[7]["owner"] == "team-finance-data"


def test_build_remediation_plan_c1_and_i3_with_catalog_instance():
    cat = Catalog()
    c1_plan = build_remediation_plan(
        cause_urn="kafka://otel-demo/orders#shipping_address.zip_code",
        downstream=[
            {"hop": 3, "target": {"urn": "bi://finance/finance_orders_dashboard"}, "impact": "value"},
            {"hop": 1, "target": {"urn": "svc://otel-demo/shipping"}, "impact": "value"},
            {"hop": 2, "target": {"urn": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"}, "impact": "value"},
        ],
        catalog=cat,
    )
    targets = [s["target"] for s in c1_plan["steps"]]
    assert targets[0] == "kafka://otel-demo/orders#shipping_address.zip_code"
    assert targets.index("svc://otel-demo/shipping") < targets.index(
        "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"
    )
    assert targets.index("postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code") < targets.index(
        "bi://finance/finance_orders_dashboard"
    )
    assert all(s["owner"] for s in c1_plan["steps"])

    i3_plan = build_remediation_plan(
        cause_urn="postgres://astronomy-db/astronomy_db.catalog.products",
        downstream=[],
        catalog=cat,
    )
    assert len(i3_plan["steps"]) >= 2
    assert i3_plan["steps"][0]["owner"] == "team-catalog"
    assert i3_plan["steps"][1]["target"] == "svc://otel-demo/product-catalog"


def test_circuit_breaker_pauses_opted_in_tier1_and_refuses_non_human_resume():
    """S-IR-07: orders_mart paused, finance_dashboard_refresh untouched, 100% non-human resumes refused."""
    jobs = yaml.safe_load((_fixtures() / "dbt/jobs.yml").read_text(encoding="utf-8"))["jobs"]
    breaker = CircuitBreaker(jobs)

    # Non-tier-1 watched node (accounting.orderitem is tier 3) must NOT trigger tier-1 breaker
    tier3_res = breaker.evaluate({"postgres://astronomy-db/astronomy_db.accounting.orderitem"})
    assert tier3_res["paused_jobs"] == []

    decision = breaker.evaluate({"kafka://otel-demo/orders"})
    assert decision["paused_jobs"] == ["orders_mart"]
    assert decision["not_paused"] == ["finance_dashboard_refresh"]
    assert decision["notifications"][0]["owner"] == "team-finance-data"

    for bad_actor, flag in (
        (None, False),
        ("", False),
        ("bot:auto-resume", False),
        ("bot:auto-resume", True),
        ("cron:scheduler", True),
        ("system", True),
        ("  ", True),
    ):
        with pytest.raises(PermissionError):
            breaker.resume("orders_mart", actor=bad_actor, is_human=flag)

    resumed = breaker.resume("orders_mart", actor="alice@team-finance-data", is_human=True)
    assert resumed["status"] == "resumed"
    assert "orders_mart" not in breaker.paused


def test_mttx_recorder_exact_injection_and_baseline_comparison():
    """S-IR-08: 4 exact timestamps + missing-injection rejection + baseline comparison."""
    recorder = MttxRecorder()
    with pytest.raises(ValueError):
        recorder.record(
            incident_id="bad",
            change_event={"kind": "flag_change", "subject": "flag://otel-demo/paymentFailure"},
            alert_fired_at="2026-11-27T14:26:56Z",
            cause_identified_at="2026-11-27T14:27:30Z",
            remediation_completed_at="2026-11-27T14:30:09Z",
        )

    rec = recorder.record(
        incident_id="I1",
        change_event={"kind": "flag_change", "subject": "flag://otel-demo/paymentFailure", "at": "2026-11-27T14:24:55+00:00"},
        alert_fired_at="2026-11-27T14:26:56Z",
        cause_identified_at="2026-11-27T14:27:45Z",
        remediation_completed_at="2026-11-27T14:30:09Z",
    )
    assert rec["bad_data_landed_at"] == "2026-11-27T14:24:55Z"
    assert rec["alert_fired_at"] == "2026-11-27T14:26:56Z"
    assert rec["cause_identified_at"] == "2026-11-27T14:27:45Z"
    assert rec["remediation_completed_at"] == "2026-11-27T14:30:09Z"
    assert rec["mttd_seconds"] == 121.0
    assert rec["identify_seconds"] == 49.0
    assert rec["mttr_seconds"] == 314.0

    comparison = recorder.compare_with_baseline(
        with_lineage=[rec],
        without_lineage=[
            {
                "incident_id": "I1",
                "bad_data_landed_at": "2026-11-27T14:24:55Z",
                "alert_fired_at": "2026-11-27T14:35:00Z",
                "cause_identified_at": "2026-11-27T14:55:00Z",
                "remediation_completed_at": "2026-11-27T15:10:00Z",
            }
        ],
    )
    row = comparison["incidents"][0]
    assert row["incident_id"] == "I1"
    assert row["mttd_improvement_seconds"] == 605.0 - 121.0
    assert row["mttr_improvement_seconds"] == 2705.0 - 314.0
    assert comparison["summary"]["mean_mttd_reduction_seconds"] == 484.0


def test_build_remediation_plan_preserves_custom_downstream_and_empty_non_fabrication():
    """paymentFailure never fabricates dbt/BI steps on empty downstream and preserves custom URNs."""
    catalog = yaml.safe_load((_fixtures() / "catalog.yaml").read_text(encoding="utf-8"))

    empty_plan = build_remediation_plan(
        cause_urn="flag://otel-demo/paymentFailure",
        downstream=[],
        catalog=catalog,
    )
    empty_targets = [s["target"] for s in empty_plan["steps"]]
    assert empty_targets == ["flag://otel-demo/paymentFailure", "svc://otel-demo/payment"]
    assert not any("analytics_staging." in t or "analytics_marts." in t or t.startswith("bi://") for t in empty_targets)

    custom_plan = build_remediation_plan(
        cause_urn="flag://otel-demo/paymentFailure",
        downstream=[
            {"urn": "svc://otel-demo/custom-svc", "hop": 2},
            {"urn": "kafka://otel-demo/custom-topic", "hop": 3},
        ],
        catalog=catalog,
    )
    custom_targets = [s["target"] for s in custom_plan["steps"]]
    assert "svc://otel-demo/custom-svc" in custom_targets
    assert "kafka://otel-demo/custom-topic" in custom_targets
    assert "bi://finance/finance_orders_dashboard" not in custom_targets


def test_normalize_three_part_astronomy_db_urn_no_double_prefix():
    """3-part astronomy_db.schema.table names must not double-prefix astronomy_db.astronomy_db."""
    blast = compute_blast_radius(
        "2026-11-27T14:00:00Z",
        [{"ended": "2026-11-27T14:10:00Z", "outputs": ["astronomy_db.accounting.order"]}],
    )
    assert blast["affected"] == ["postgres://astronomy-db/astronomy_db.accounting.order"]

    catalog = yaml.safe_load((_fixtures() / "catalog.yaml").read_text(encoding="utf-8"))
    plan = build_remediation_plan(
        cause_urn="flag://otel-demo/paymentFailure",
        downstream=["astronomy_db.accounting.order"],
        catalog=catalog,
    )
    targets = [s["target"] for s in plan["steps"]]
    assert "postgres://astronomy-db/astronomy_db.accounting.order" in targets
    assert not any("astronomy_db.astronomy_db." in t for t in targets)


def test_circuit_breaker_rejects_bot_patterns_with_is_human_true_and_allows_human_names():
    """Token-based & [bot] guard rejects automated actors even when is_human=True without false positives."""
    jobs = yaml.safe_load((_fixtures() / "dbt/jobs.yml").read_text(encoding="utf-8"))["jobs"]
    breaker = CircuitBreaker(jobs)
    breaker.evaluate({"kafka://otel-demo/orders"})

    for bot_actor in (
        "ci-bot",
        "deploy_bot",
        "github-actions[bot]",
        "auto-resume",
        "cron_job",
        "svc-deployer",
        "bot@company.com",
    ):
        with pytest.raises(PermissionError):
            breaker.resume("orders_mart", actor=bot_actor, is_human=True)

    for human_actor in (
        "alice@team-finance-data",
        "talbot@team-finance-data",
        "francis@ci-infra.io",
    ):
        breaker.evaluate({"kafka://otel-demo/orders"})
        resumed = breaker.resume("orders_mart", actor=human_actor, is_human=True)
        assert resumed["status"] == "resumed"
        assert resumed["actor"] == human_actor
