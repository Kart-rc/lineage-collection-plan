"""Tier 4 opaque-box E2E tests: real-world multi-wave application scenarios.

Covers 7 multi-wave E2E application scenarios across Waves 1-5 plus 1 live
Docker twin integration test gated on `LINEAGE_TWIN_LIVE=1`.

Zero top-level imports of Wave 2-5 modules; all Wave 2-5 public boundaries are
probed lazily inside test functions via `helpers.py` and fail explicitly with
`ContractNotImplementedError` when absent or unimplemented.
"""
from __future__ import annotations

from collections.abc import Callable
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
from typing import Any
import uuid

import pytest
import yaml

from lineage.archive import EventArchive
from lineage.evidence import EvidenceEmitter, prepare_event
from lineage.merge import UnitSnapshot
from lineage.pipeline import RuntimePipeline
from lineage.plugins import PluginRegistry
from lineage.snapshots import SnapshotCoordinator, SnapshotPublisher

_E2E_DIR = str(Path(__file__).resolve().parent)
if _E2E_DIR not in sys.path:
    sys.path.insert(0, _E2E_DIR)

from helpers import (
    ApiProbe,
    ContractNotImplementedError,
    assert_zero_payload_sentinels,
    require_extractor,
    require_public_module,
    run_ci_scan,
    run_cli,
    validate_schema,
)

pytestmark = [pytest.mark.e2e, pytest.mark.tier4]

BASE_NS = int(datetime(2026, 11, 27, 14, 17, tzinfo=timezone.utc).timestamp()) * 1_000_000_000


def _require_any_module(candidates: tuple[str, ...], *, wp: str, req: str, attr: str | None = None) -> Any:
    last_exc: ContractNotImplementedError | None = None
    for mod_name in candidates:
        try:
            return require_public_module(mod_name, wp=wp, req=req, attr=attr)
        except ContractNotImplementedError as exc:
            last_exc = exc
    assert last_exc is not None
    raise last_exc


def _not_implemented_boundary(wp: str, req: str, boundary: str, detail: str) -> ContractNotImplementedError:
    return ContractNotImplementedError(
        f"[{wp} / {req}] Public boundary missing or unimplemented: {boundary} — {detail}"
    )


def test_t4_s1_c1_breaking_protobuf_pr_overlay_gate_impact_remediate(
    discovered_plugins: PluginRegistry,
    fixtures_dir: Path,
    catalog: dict,
    change_replay: dict,
    e2e_git_repo,
    e2e_runtime_env: dict,
    schemas: dict,
    make_api_probe: Callable[..., ApiProbe],
):
    """Scenario 1 (C1): Address.zip_code int32 -> string across protobuf, overlay, classifier, /impact, ODCS gate, and remediation."""
    require_extractor(discovered_plugins, "protobuf", wp="WP-21", req="BL-1")
    pb_mod = _require_any_module(("lineage.extractors.protobuf",), wp="WP-21", req="IA-2")
    classify_mod = _require_any_module(("lineage.services.classify",), wp="WP-32", req="IA-3")
    gate_mod = _require_any_module(("lineage.services.gate",), wp="WP-34", req="IA-5")
    rem_mod = _require_any_module(("lineage.services.remediate",), wp="WP-43", req="IR-7")

    c1 = next(row for row in change_replay["changes"] if row["id"] == "C1")
    orders_contract = yaml.safe_load((fixtures_dir / "contracts/orders.contract.yaml").read_text(encoding="utf-8"))

    proto_base = (
        'syntax = "proto3";\npackage oteldemo;\n'
        'message Address { string street_address = 1; string city = 2; string state = 3; string country = 4; int32 zip_code = 5; }\n'
        'message OrderResult { string order_id = 1; string shipping_tracking_id = 2; Address shipping_address = 4; }\n'
    )
    proto_c1 = proto_base.replace("int32 zip_code = 5", "string zip_code = 5")
    onboarding = yaml.safe_dump(
        {
            "version": 1,
            "repository": "opentelemetry-demo",
            "environment": "otel-demo",
            "owner": "team-payments",
            "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
        }
    )
    repo_dir, base_sha = e2e_git_repo(
        {".lineage.yaml": onboarding, "pb/demo.proto": proto_base},
        message="C1 base",
    )
    _, pr_sha = e2e_git_repo(
        {"pb/demo.proto": proto_c1},
        repo_dir=repo_dir,
        message="C1 retype zip_code int32 -> string",
    )

    prod_pipe = e2e_runtime_env["make_pipeline"](
        route={"repository": "opentelemetry-demo", "stage": "merged", "pr": None}
    )
    prod_hash_before = prod_pipe.engine.graph.graph_hash("2026-11-27T12:00:00Z")

    manifest, _record, completions = run_ci_scan(
        repo_dir=repo_dir,
        stage="proposed",
        commit=pr_sha,
        base=base_sha,
        pr=133,
        out_dir=e2e_runtime_env["out_dir"],
        state_dir=e2e_runtime_env["state_dir"],
        snapshot_root=e2e_runtime_env["snapshot_root"],
        schemas=schemas,
    )
    assert manifest["stage"] == "proposed" and manifest["pr"] == 133
    assert completions, "PR scan must produce overlay unit snapshot completions"

    diff_fn = getattr(pb_mod, "diff_proto", None) or getattr(pb_mod, "diff_descriptors", None)
    classify_fn = getattr(classify_mod, "classify_change", None) or getattr(classify_mod, "classify", None)
    eval_gate = getattr(gate_mod, "evaluate_gate", None) or getattr(gate_mod, "check_gate", None)
    plan_fn = getattr(rem_mod, "build_remediation_plan", None)
    if any(fn is None for fn in (diff_fn, classify_fn, eval_gate, plan_fn)):
        raise _not_implemented_boundary("WP-21..43", "IA-2..IR-7", "C1 pipeline functions", "missing diff/classify/gate/remediate callables")

    pb_diff = diff_fn(proto_base, proto_c1)
    pb_changes = pb_diff if isinstance(pb_diff, list) else pb_diff.get("changes", [])
    assert pb_changes, "Protobuf diff must identify zip_code type change"
    target_diff = next(
        (item for item in pb_changes if isinstance(item, dict) and item.get("kind") == "retyped"),
        pb_changes[0],
    )
    diff_payload = {
        "kind": target_diff.get("kind", "retyped") if isinstance(target_diff, dict) else "retyped",
        "element": "kafka://otel-demo/orders#shipping_address.zip_code",
        "from": target_diff.get("from", "int32") if isinstance(target_diff, dict) else "int32",
        "to": target_diff.get("to", "string") if isinstance(target_diff, dict) else "string",
        "old_expr": None,
        "new_expr": None,
        "opaque": False,
    }
    classified = classify_fn(diff_payload)
    assert classified["kind"] == "retyped" and classified["class"] == "breaking"

    api = make_api_probe(e2e_runtime_env, pipeline=prod_pipe, store=prod_pipe.store)
    status, impact = api.get(
        "/impact",
        params={"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "repository": "opentelemetry-demo", "pr": 133},
        wp="WP-31",
        req="IA-4",
        expected_statuses=(200,),
    )
    assert status == 200
    downstream_urns = {item["target"]["urn"] for item in impact["downstream"]}
    for expected_reader in c1["expected_readers"]:
        assert expected_reader in downstream_urns
    assert {"value", "row_set"} & {item.get("impact") for item in impact["downstream"]}

    gate_res = eval_gate(
        contracts=[orders_contract],
        changes=impact["changes"],
        downstream=impact["downstream"],
        version_bumped=False,
        sign_offs=[],
    )
    assert gate_res["result"] == "fail"
    assert "orders.contract.yaml" in json.dumps(gate_res["reasons"])

    plan = plan_fn(
        cause_urn="kafka://otel-demo/orders#shipping_address.zip_code",
        downstream=impact["downstream"],
        catalog=catalog,
    )
    steps = plan["steps"] if isinstance(plan, dict) else plan
    assert steps, "Remediation plan must contain ordered steps with owners"
    assert all(step.get("owner") for step in steps)
    assert prod_pipe.engine.graph.graph_hash("2026-11-27T12:00:00Z") == prod_hash_before


def test_t4_s2_c7_latent_pii_must_not_flow_toggle_and_diff(
    discovered_plugins: PluginRegistry,
    golden_graph: dict,
    e2e_runtime_env: dict,
    schemas: dict,
    make_api_probe: Callable[..., ApiProbe],
):
    """Scenario 2 (C7): Latent PII path (emitRawPii off -> on -> off), must-not-flow rule 4, collector deletion, and /diff."""
    require_extractor(discovered_plugins, "go-assembly", wp="WP-23", req="BL-2")
    gate_mod = _require_any_module(("lineage.services.gate",), wp="WP-34", req="IA-5")
    check_mnf = getattr(gate_mod, "check_must_not_flow", None) or getattr(gate_mod, "evaluate_must_not_flow", None)
    if check_mnf is None:
        raise _not_implemented_boundary("WP-34", "IA-5", "check_must_not_flow", "missing must-not-flow evaluator")

    # 1. With emitRawPii == off, 0 active violations; rule 4 reports latent path + collector deletion
    mnf_res = check_mnf(golden_graph, golden_graph["must_not_flow"], flags={"flag://otel-demo/emitRawPii": "off"})
    assert len(mnf_res.get("active_violations", [])) == 0
    assert any("credit_card_cvv" in json.dumps(p) and "emitRawPii" in json.dumps(p) for p in mnf_res.get("latent_paths", []))

    # 2. Ingest latent edge + flip emitRawPii off -> on -> off in RuntimePipeline
    pipeline = e2e_runtime_env["make_pipeline"]()
    base_edge = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T14:00:00Z",
            "producer": "lineage-extractors/go-assembly@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
                "to": {"namespace": "otel://otel-demo", "name": "checkout/span"},
                "elements": [
                    {
                        "from": "credit_card.credit_card_number",
                        "to": "demo.payment.card_number",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    }
                ],
                "condition": "flag://otel-demo/emitRawPii == on",
            },
            "evidence": {
                "source": "ci_static",
                "runtime": False,
                "observedAt": "2026-11-27T14:00:00Z",
                "rawRef": "git://484dfd6/src/checkout/main.go",
                "replaces": "none",
            },
        }
    )
    pipeline.process(base_edge, recorded_at="2026-11-27T14:00:00Z")

    flag_on = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": "2026-11-27T14:22:19Z",
            "producer": "lineage-twin/flip@0.1.0",
            "change": {
                "kind": "flag_change",
                "subject": "flag://otel-demo/emitRawPii",
                "at": "2026-11-27T14:22:19Z",
                "from": "off",
                "to": "on",
            },
        }
    )
    validate_schema(schemas, "envelope-v2", flag_on)
    on_changes = pipeline.process(flag_on, recorded_at="2026-11-27T14:22:20Z")
    assert any(ch["change"] == "condition_activated" and ch["current"]["conditionState"] == "active" for ch in on_changes)

    # 3. Query /diff across activation window
    api = make_api_probe(e2e_runtime_env, pipeline=pipeline, store=pipeline.store)
    status, diff_body = api.get(
        "/diff",
        params={"from": "2026-11-27T14:10:00Z", "to": "2026-11-27T14:25:00Z"},
        wp="WP-51",
        req="IN-6",
        expected_statuses=(200,),
    )
    assert status == 200
    assert any(
        item["before"]["conditionState"] == "latent" and item["after"]["conditionState"] == "active"
        for item in diff_body["changed"]
    )

    # 4. Revert off -> latent restored
    flag_off = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": "2026-11-27T14:25:00Z",
            "producer": "lineage-twin/flip@0.1.0",
            "change": {
                "kind": "flag_change",
                "subject": "flag://otel-demo/emitRawPii",
                "at": "2026-11-27T14:25:00Z",
                "from": "on",
                "to": "off",
            },
        }
    )
    off_changes = pipeline.process(flag_off, recorded_at="2026-11-27T14:25:01Z")
    assert any(ch["change"] == "condition_deactivated" and ch["current"]["conditionState"] == "latent" for ch in off_changes)


def test_t4_s3_i1_checkout_flag_flip_rca_circuit_breaker_mttx(
    fixtures_dir: Path,
    checks_config: dict,
    incident_scenarios: dict,
    schemas: dict,
):
    """Scenario 3 (I1): paymentFailure=50% -> check runner -> timeline -> RCA -> blast radius -> circuit breaker -> MTTx."""
    checks_mod = _require_any_module(("lineage.collectors.checks", "lineage.checks"), wp="WP-39", req="IR-1")
    assertions_mod = _require_any_module(("lineage.assertions", "lineage.core.assertions"), wp="WP-40", req="IR-3")
    timeline_mod = _require_any_module(("lineage.timeline", "lineage.core.timeline"), wp="WP-41", req="IR-4")
    rca_mod = _require_any_module(("lineage.services.rca",), wp="WP-42", req="IR-4")
    rem_mod = _require_any_module(("lineage.services.remediate",), wp="WP-43", req="IR-6")
    mttx_mod = _require_any_module(("lineage.services.mttx",), wp="WP-44", req="IR-9")

    eval_checks = getattr(checks_mod, "evaluate_checks", None) or getattr(checks_mod, "run_checks", None)
    analyze_fn = getattr(rca_mod, "analyze_incident", None)
    breaker_cls = getattr(rem_mod, "CircuitBreaker", None)
    blast_fn = getattr(rem_mod, "compute_blast_radius", None)
    if any(x is None for x in (eval_checks, analyze_fn, breaker_cls, blast_fn)):
        raise _not_implemented_boundary("WP-39..44", "IR-1..9", "I1 RCA/remediation suite", "missing Wave 4 functions")

    runs_i1 = json.loads((fixtures_dir / "dbt/runs-incident-I1.json").read_text(encoding="utf-8"))
    jobs = yaml.safe_load((fixtures_dir / "dbt/jobs.yml").read_text(encoding="utf-8"))["jobs"]
    i1 = next(row for row in incident_scenarios["incidents"] if row["id"] == "I1")

    samples = [
        {
            "ts": "2026-11-27T14:26:00Z",
            "metric": "traces.span.metrics.calls",
            "labels": {
                "service.name": "checkout",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.CheckoutService/PlaceOrder",
                "status.code": "STATUS_CODE_ERROR",
            },
            "value": 50.0,
        },
        {
            "ts": "2026-11-27T14:26:00Z",
            "metric": "traces.span.metrics.calls",
            "labels": {
                "service.name": "checkout",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.CheckoutService/PlaceOrder",
                "status.code": "STATUS_CODE_OK",
            },
            "value": 50.0,
        },
    ]
    check_events = eval_checks(checks_config, samples, at="2026-11-27T14:26:56Z")
    checkout_err = next(e for e in check_events if e["assertion"]["check"] == "checkout-errors")
    validate_schema(schemas, "envelope-v2", checkout_err)
    assert checkout_err["assertion"]["result"] == "fail"

    tl = (getattr(timeline_mod, "ChangeTimeline", None) or getattr(timeline_mod, "Timeline", None))()
    flag_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": "2026-11-27T14:24:55Z",
            "producer": "lineage-twin/flip@0.1.0",
            "change": {
                "kind": "flag_change",
                "subject": "flag://otel-demo/paymentFailure",
                "at": "2026-11-27T14:24:55Z",
                "from": "off",
                "to": "50%",
            },
        }
    )
    tl.ingest(flag_ev)

    store = (getattr(assertions_mod, "AssertionStore", None) or getattr(assertions_mod, "AssertionManager", None))()
    store.ingest(checkout_err)

    rca_res = analyze_fn(
        incident=i1,
        start_urn="svc://otel-demo/checkout",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:26:56Z",
        timeline=tl,
    )
    assert rca_res["first_failing"] == "svc://otel-demo/payment"
    top_cand = rca_res["candidates"][0]
    assert "paymentFailure" in json.dumps(top_cand["change"])
    assert set(top_cand["terms"]) >= {"lineage", "time", "direction", "failing_calls"}

    blast = blast_fn(failure_time=runs_i1["failure_time"], runs=runs_i1["runs"])
    assert set(blast["affected"]) == set(runs_i1["expected_blast_radius"]["affected"])
    assert set(blast["not_yet_affected"]) == set(runs_i1["expected_blast_radius"]["not_yet_affected"])

    breaker = breaker_cls(jobs)
    breaker_res = breaker.evaluate(failing_nodes={"kafka://otel-demo/orders"})
    assert breaker_res["paused_jobs"] == runs_i1["expected_circuit_breaker"]["paused_jobs"]
    assert breaker_res["not_paused"] == runs_i1["expected_circuit_breaker"]["not_paused"]
    with pytest.raises((PermissionError, ValueError)):
        breaker.resume("orders_mart", actor=None, is_human=False)

    mttx_rec = getattr(mttx_mod, "MttxRecorder", None)
    assert mttx_rec is not None
    mttx = mttx_rec().record(
        incident_id="I1",
        change_event=flag_ev["change"],
        alert_fired_at="2026-11-27T14:26:56Z",
        cause_identified_at="2026-11-27T14:27:30Z",
        remediation_completed_at="2026-11-27T14:32:00Z",
        baseline_without_lineage={"alert_fired_at": "2026-11-27T14:35:00Z"},
    )
    assert mttx["bad_data_landed_at"] == "2026-11-27T14:24:55Z"


def test_t4_s4_i3_lock_table_db_span_timeline_rca_and_remediate(
    checks_config: dict,
    incident_scenarios: dict,
    catalog: dict,
    schemas: dict,
):
    """Scenario 4 (I3): LOCK TABLE ... ACCESS EXCLUSIVE DB span -> timeline CHANGE_EVENT -> checks -> RCA -> remediation."""
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    checks_mod = _require_any_module(("lineage.collectors.checks", "lineage.checks"), wp="WP-39", req="IR-1")
    timeline_mod = _require_any_module(("lineage.timeline", "lineage.core.timeline"), wp="WP-41", req="IR-2")
    rca_mod = _require_any_module(("lineage.services.rca",), wp="WP-42", req="IR-5")
    rem_mod = _require_any_module(("lineage.services.remediate",), wp="WP-43", req="IR-7")

    i3 = next(row for row in incident_scenarios["incidents"] if row["id"] == "I3")
    lock_traces = {
        "resourceSpans": [
            {
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "product-catalog"}}]},
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": "t-i3-lock",
                                "spanId": "s-i3-lock",
                                "kind": 3,
                                "startTimeUnixNano": str(BASE_NS),
                                "attributes": [
                                    {"key": "db.system.name", "value": {"stringValue": "postgresql"}},
                                    {"key": "db.namespace", "value": {"stringValue": "astronomy_db"}},
                                    {"key": "db.query.text", "value": {"stringValue": "LOCK TABLE catalog.products IN ACCESS EXCLUSIVE MODE"}},
                                ],
                            }
                        ]
                    }
                ],
            }
        ]
    }
    ah_res = ah.collect_postgres_access(export_documents={"traces.jsonl": [lock_traces]})
    assert isinstance(ah_res.events, list)

    tl_cls = getattr(timeline_mod, "ChangeTimeline", None) or getattr(timeline_mod, "Timeline", None)
    eval_checks = getattr(checks_mod, "evaluate_checks", None) or getattr(checks_mod, "run_checks", None)
    analyze_fn = getattr(rca_mod, "analyze_incident", None)
    plan_fn = getattr(rem_mod, "build_remediation_plan", None)
    if any(x is None for x in (tl_cls, eval_checks, analyze_fn, plan_fn)):
        raise _not_implemented_boundary("WP-39..43", "IR-1..7", "I3 lock-contention RCA/remediate", "missing Wave 4 APIs")

    tl = tl_cls()
    lock_change = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": "2026-11-27T14:17:00Z",
            "producer": "lineage-collectors/access-history-postgres@0.1.0",
            "change": {
                "kind": "config_change",
                "subject": "postgres://astronomy-db/astronomy_db.catalog.products",
                "at": "2026-11-27T14:17:00Z",
                "from": "unlocked",
                "to": "ACCESS EXCLUSIVE",
            },
        }
    )
    validate_schema(schemas, "envelope-v2", lock_change)
    tl.ingest(lock_change)

    samples = [
        {
            "ts": "2026-11-27T14:18:00Z",
            "metric": "traces.span.metrics.duration",
            "labels": {
                "service.name": "product-catalog",
                "span.kind": "SPAN_KIND_SERVER",
                "span.name": "oteldemo.ProductCatalogService/GetProduct",
            },
            "p95_ms": 2500.0,
        }
    ]
    check_res = eval_checks(checks_config, samples, at="2026-11-27T14:19:00Z")
    assert any(c["assertion"]["check"] == "product-catalog-latency" and c["assertion"]["result"] == "fail" for c in check_res)

    rca_res = analyze_fn(
        incident=i3,
        start_urn="svc://otel-demo/checkout",
        window_from="2026-11-27T14:15:00Z",
        window_to="2026-11-27T14:19:00Z",
        timeline=tl,
    )
    assert "product-catalog" in (rca_res["first_failing"] or "")
    assert "catalog.products" in json.dumps(rca_res["candidates"][0])

    plan = plan_fn(
        cause_urn=lock_change["change"]["subject"],
        downstream=[],
        catalog=catalog,
    )
    steps = plan["steps"] if isinstance(plan, dict) else plan
    assert steps and all(step.get("owner") for step in steps)


def test_t4_s5_c4_schema_move_dbt_select_star_and_closed_edge_rca(
    discovered_plugins: PluginRegistry,
    e2e_runtime_env: dict,
    schemas: dict,
    make_api_probe: Callable[..., ApiProbe],
):
    """Scenario 5 (C4): Schema move public -> accounting + delivery_window SELECT * DDL fanout + IR-2 closed-edge walk."""
    require_extractor(discovered_plugins, "dbt-sql", wp="WP-20", req="IN-3")
    inv_mod = _require_any_module(("lineage.invalidate", "lineage.core.invalidate"), wp="WP-30", req="IN-3")
    rca_mod = _require_any_module(("lineage.services.rca",), wp="WP-42", req="IR-2")

    handle_ddl = getattr(inv_mod, "handle_schema_change", None) or getattr(inv_mod, "invalidate_readers", None)
    walk_fn = getattr(rca_mod, "walk_incident_window", None)
    if handle_ddl is None or walk_fn is None:
        raise _not_implemented_boundary("WP-30, WP-42", "IN-3, IR-2", "schema invalidation & closed-edge RCA", "missing functions")

    route = {"repository": "otel-orders-dbt", "stage": "merged", "pr": None}
    pipeline = e2e_runtime_env["make_pipeline"](route=route)
    pub_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T14:20:00Z",
            "producer": "lineage-collectors/access-history-postgres@0.1.0",
            "edge": {
                "type": "WRITES",
                "from": {"namespace": "svc://otel-demo", "name": "accounting"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.public.shipping"},
                "columns": ["order_id", "zip_code"],
            },
            "evidence": {
                "source": "db_span",
                "runtime": True,
                "observedAt": "2026-11-27T14:20:00Z",
                "rawRef": "otel://traces/c4-before",
                "replaces": "none",
            },
        }
    )
    pipeline.process(pub_ev, recorded_at="2026-11-27T14:20:00Z")
    assert any(
        "public.shipping" in row.get("edgeKey", "")
        for row in pipeline.engine.graph.as_of("2026-11-27T14:25:00Z").values()
    )

    unit_urn = "unit://git/otel-orders-dbt/dbt"
    producer = "lineage-extractors/dbt-sql@0.1.0"
    coordinator = SnapshotCoordinator(e2e_runtime_env["snapshot_root"])
    publisher = SnapshotPublisher(e2e_runtime_env["snapshot_root"])

    def _publish_dbt_shipping(source_table: str, valid_at: str, req_id: str, commit: str) -> dict[str, Any]:
        gen = coordinator.reserve(route, unit_urn, producer, req_id)
        revision = {
            "urn": unit_urn,
            "contentHash": "sha256:" + hashlib.sha256(f"{unit_urn}:{req_id}".encode()).hexdigest(),
            "inputSchemaHash": "sha256:" + ("4" * 64),
            "commit": commit,
        }
        ev = prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": valid_at,
                "producer": producer,
                "unit": revision,
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": "postgres://astronomy-db", "name": source_table},
                    "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_shipping"},
                    "elements": [
                        {"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY"},
                        {"from": "zip_code", "to": "zip_code", "class": "DIRECT", "subtype": "IDENTITY"},
                    ],
                },
                "evidence": {
                    "source": "ci_static",
                    "runtime": False,
                    "observedAt": valid_at,
                    "replaces": "unit",
                    "rawRef": f"git://{commit}/dbt/models/staging/stg_shipping.sql",
                },
            }
        )
        snap = UnitSnapshot.build(unit_urn, producer, gen, valid_at, valid_at, [ev])
        return publisher.publish(snap, route, req_id, unit_revision=revision)

    snap_before = _publish_dbt_shipping("astronomy_db.public.shipping", "2026-11-27T14:20:00Z", "req-c4-1", "a" * 40)
    pipeline.process_snapshot(snap_before, recorded_at="2026-11-27T14:20:00Z")
    snap_after = _publish_dbt_shipping("astronomy_db.accounting.shipping", "2026-11-27T14:30:00Z", "req-c4-2", "b" * 40)
    pipeline.process_snapshot(snap_after, recorded_at="2026-11-27T14:30:00Z")

    ddl_res = handle_ddl(
        dataset="postgres://astronomy-db/astronomy_db.accounting.shipping",
        added_columns=["delivery_window"],
        readers=["unit://git/otel-orders-dbt/dbt"],
    )
    assert any("delivery_window" in json.dumps(item) and "stg_shipping" in json.dumps(item) for item in ddl_res.get("events", []))

    walk_res = walk_fn(
        graph=pipeline.engine.graph,
        start_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:40:00Z",
    )
    assert isinstance(walk_res, dict) and {"path", "nodes", "gaps"}.issubset(walk_res)
    assert "public.shipping" in json.dumps(walk_res["path"])

    api = make_api_probe(e2e_runtime_env, pipeline=pipeline, store=pipeline.store)
    status_up, upstream_body = api.get(
        "/upstream",
        params={
            "urn": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:40:00Z",
        },
        wp="WP-51",
        req="IR-2",
        expected_statuses=(200,),
    )
    assert status_up == 200
    assert "public.shipping" in json.dumps(upstream_body.get("path", []))


def test_t4_s6_catalog_projection_and_authenticated_rbac_explain_rawref(
    e2e_runtime_env: dict,
    schemas: dict,
    make_api_probe: Callable[..., ApiProbe],
):
    """Scenario 6: lineage.changes -> Horizon & Unity Catalog projections + JWT RBAC /impact (XC-5) + /explain rawRef (XC-2)."""
    proj_mod = _require_any_module(("lineage.projections",), wp="WP-50", req="XC-4")
    horizon_fn = getattr(proj_mod, "project_to_snowflake_horizon", None)
    unity_fn = getattr(proj_mod, "project_to_unity_catalog", None)
    if horizon_fn is None or unity_fn is None:
        raise _not_implemented_boundary("WP-50", "XC-4", "project_to_snowflake_horizon / project_to_unity_catalog", "missing projections")

    pipeline = e2e_runtime_env["make_pipeline"]()
    raw_ref = "git://dedc017/src/accounting/Consumer.cs#L126"
    ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T12:00:00Z",
            "producer": "lineage-extractors/ef-core-orm@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                "elements": [
                    {
                        "from": "shipping_address.zip_code",
                        "to": "zip_code",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    }
                ],
            },
            "evidence": {
                "source": "openlineage",
                "runtime": True,
                "observedAt": "2026-11-27T12:00:00Z",
                "rawRef": raw_ref,
                "replaces": "none",
            },
        }
    )
    validate_schema(schemas, "envelope-v2", ev)
    changes = pipeline.process(ev, recorded_at="2026-11-27T12:00:00Z")
    assert len(changes) == 1
    validate_schema(schemas, "lineage-changes", changes[0])

    h_out = horizon_fn(changes)
    u_out = unity_fn(changes)
    assert "DIRECT" in json.dumps(h_out) and "IDENTITY" in json.dumps(h_out)
    assert "DIRECT" in json.dumps(u_out) and "IDENTITY" in json.dumps(u_out)

    api = make_api_probe(e2e_runtime_env, pipeline=pipeline, store=pipeline.store)
    status_imp, impact = api.get(
        "/impact",
        params={"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        headers={"Authorization": "Bearer role:viewer"},
        wp="WP-51",
        req="XC-5",
        expected_statuses=(200,),
    )
    assert status_imp == 200
    assert any(d["target"].get("personal") is True for d in impact["downstream"])

    edge_key = "kafka://otel-demo/orders#shipping_address.zip_code | DERIVES | postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"
    status_exp, explanation = api.get(
        "/explain",
        params={"edge": edge_key},
        headers={"Authorization": "Bearer role:personal-data"},
        wp="WP-51",
        req="XC-2",
        expected_statuses=(200,),
    )
    assert status_exp == 200
    assert explanation["evidence"], "Explain must return evidence records with rawRef"
    for item in explanation["evidence"]:
        assert item["rawRef"] and item["producer"]


def test_t4_s7_platform_fault_injection_fail_open_alarms_and_recovery(
    repo_root: Path,
    tmp_path: Path,
):
    """Scenario 7: Fault injection (broker down, graph store down, bad extractor) -> 0 blocked, <=5m alarms, runbook recovery."""
    runner_path = repo_root / "ops/fault_injection/runner.py"
    if not runner_path.is_file():
        raise _not_implemented_boundary("WP-53", "XC-3, IA-6", "ops/fault_injection/runner.py", "missing fault-injection runner")

    out_file = tmp_path / "all-faults-report.json"
    proc = run_cli(
        [
            sys.executable,
            "-m",
            "ops.fault_injection.runner",
            "--scenario",
            "all",
            "--work-dir",
            str(tmp_path),
            "--out",
            str(out_file),
        ]
    )
    assert proc.returncode == 0, proc.stderr
    report = json.loads(out_file.read_text(encoding="utf-8"))
    assert report["all_passed"] is True
    assert report["all_alarms_linked_and_exercised"] is True
    assert report["total_blocked_producers_or_merges"] == 0
    for sc in report["scenarios"]:
        assert sc["alarm_fired_within_5m"] is True
        assert sc["detection_seconds"] <= 300.0
        assert sc["alarms_cleared_after_recovery"] is True
        assert sc["service_restored"] is True


@pytest.mark.integration
@pytest.mark.skipif(
    os.environ.get("LINEAGE_TWIN_LIVE") != "1",
    reason="set LINEAGE_TWIN_LIVE=1 with live Docker twin running",
)
def test_t4_s8_live_docker_twin_end_to_end(
    repo_root: Path,
    query_api_probe: ApiProbe,
    tmp_path: Path,
):
    """Scenario 8 (Live Twin): twin/flip.py -> Kafka 127.0.0.1:19092 -> pipeline -> Neo4j 127.0.0.1:17687 -> /explain -> EventArchive."""
    from confluent_kafka import Producer
    from neo4j import GraphDatabase

    flip_proc = run_cli(
        [sys.executable, str(repo_root / "twin/flip.py"), "flag", "paymentFailure", "50%"]
    )
    assert flip_proc.returncode == 0, flip_proc.stderr

    ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T14:25:00Z",
            "producer": "lineage-twin/e2e@0.1.0",
            "edge": {
                "type": "CALLS",
                "from": {"namespace": "svc://otel-demo", "name": "checkout"},
                "to": {"namespace": "svc://otel-demo", "name": "payment"},
            },
            "evidence": {
                "source": "otel_span",
                "runtime": True,
                "observedAt": "2026-11-27T14:25:00Z",
                "rawRef": f"twin://live/{uuid.uuid4().hex}",
                "replaces": "none",
            },
        }
    )
    producer = Producer({"bootstrap.servers": "127.0.0.1:19092"})
    producer.produce("lineage.evidence", json.dumps(ev).encode("utf-8"))
    assert producer.flush(10) == 0

    archive = EventArchive(tmp_path / "twin-archive")
    try:
        with GraphDatabase.driver("bolt://127.0.0.1:17687", auth=("neo4j", "lineage-local-only")) as driver:
            driver.verify_connectivity()
        pipe = RuntimePipeline(archive)
        pipe.process(ev, recorded_at=ev["eventTime"])
        resolved = archive.resolve(ev["evidence"]["rawRef"])
        assert resolved and resolved[0]["evidence"]["rawRef"] == ev["evidence"]["rawRef"]
    finally:
        archive.close()

    status, explanation = query_api_probe.get(
        "/explain",
        params={"edge": "svc://otel-demo/checkout | CALLS | svc://otel-demo/payment"},
        wp="WP-51",
        req="XC-2",
        expected_statuses=(200,),
    )
    assert status == 200
    assert explanation["evidence"]
