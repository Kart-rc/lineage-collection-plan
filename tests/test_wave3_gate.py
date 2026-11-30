"""Unit and contract tests for WP-34 contract gate and must-not-flow checks (src/lineage/services/gate/)."""
from __future__ import annotations

import pytest
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
import yaml

from lineage.evidence import prepare_event
from lineage.graph import BitemporalGraph
from lineage.merge import MergeEngine
from lineage.services.gate import (
    check_contracts,
    check_gate,
    check_must_not_flow,
    evaluate_gate,
    evaluate_must_not_flow,
    load_contracts,
)

ROOT = Path(__file__).resolve().parents[1]


def _envelope_validator() -> Draft202012Validator:
    schema = json.loads((ROOT / "factory/specs/evidence/interfaces/envelope-v2.schema.json").read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def test_load_contracts_and_c1_block_emits_valid_quality_assertion():
    contracts = load_contracts()
    assert len(contracts) == 2
    orders = next(c for c in contracts if c["name"] == "orders")

    res = evaluate_gate(
        contracts=[orders],
        changes=[
            {
                "element": "kafka://otel-demo/orders#shipping_address.zip_code",
                "kind": "retyped",
                "from": "int32",
                "to": "string",
                "class": "breaking",
            }
        ],
        downstream=[
            {
                "hop": 1,
                "target": {"urn": "svc://otel-demo/accounting", "owner": "team-finance-data", "tier": 3},
                "via": {"state": "confirmed", "confidence": 0.95},
            }
        ],
        version_bumped=False,
        sign_offs=(),
        mode="block",
    )
    assert res["result"] == "fail"
    assert res["exit_code"] == 1
    assert any("orders.contract.yaml" in r for r in res["reasons"])
    assert len(res["assertions"]) == 1
    _envelope_validator().validate(res["assertions"][0])
    assert res["assertions"][0]["eventType"] == "QUALITY_ASSERTION"
    assert res["assertions"][0]["assertion"]["result"] == "fail"


def test_ia5_gate_only_blocks_tier1_confirmed_verified_breaking_without_bump_or_signoff():
    contracts = load_contracts()

    # Empty downstream falls back to contract consumers for tier-1 field
    fallback_block = check_contracts(
        contracts=contracts,
        changes=[{"element": "kafka://otel-demo/orders#shipping_address.zip_code", "kind": "retyped", "class": "breaking"}],
        downstream=[],
    )
    assert fallback_block["result"] == "fail"

    # Candidate-only downstream does NOT block
    candidate_only = check_gate(
        contracts=contracts,
        changes=[{"element": "kafka://otel-demo/orders#shipping_address.zip_code", "kind": "retyped", "class": "breaking"}],
        downstream=[
            {"target": {"urn": "svc://otel-demo/accounting", "owner": "team-finance-data"}, "via": {"state": "candidate"}}
        ],
    )
    assert candidate_only["result"] != "fail"

    # Tier 3 contract (accounting.contract.yaml) does NOT block
    tier3 = evaluate_gate(
        contracts=contracts,
        changes=[{"element": "postgres://astronomy-db/astronomy_db.accounting.shipping#state", "kind": "removed", "class": "breaking"}],
        downstream=[
            {"target": {"urn": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#state", "tier": 3}, "via": {"state": "confirmed"}}
        ],
    )
    assert tier3["result"] != "fail"

    # C13 added field passes
    c13 = evaluate_gate(
        contracts=contracts,
        changes=[{"element": "kafka://otel-demo/orders#promo_code", "kind": "added", "class": "non_breaking"}],
        downstream=[],
    )
    assert c13["result"] == "pass"

    # C8 formatting-only passes
    c8 = evaluate_gate(
        contracts=contracts,
        changes=[{"element": "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value", "kind": "logic_changed", "class": "non_breaking"}],
        downstream=[],
    )
    assert c8["result"] == "pass"

    # C2 package rename warns and does not block
    c2 = evaluate_gate(
        contracts=contracts,
        changes=[
            {
                "element": "kafka://otel-demo/orders",
                "kind": "renamed",
                "raw_kind": "package_renamed",
                "class": "potentially_breaking",
                "wire_compatible": True,
            }
        ],
        downstream=[],
    )
    assert c2["result"] == "warn"
    assert c2["exit_code"] == 0

    # Complete reader-owner sign-off bypasses block; partial sign-off still blocks
    partial_signoff = evaluate_gate(
        contracts=contracts,
        changes=[{"element": "kafka://otel-demo/orders#order_id", "kind": "removed", "class": "breaking"}],
        downstream=[
            {"target": {"urn": "svc://otel-demo/accounting", "owner": "team-finance-data"}, "via": {"state": "verified"}},
            {"target": {"urn": "svc://otel-demo/fraud-detection", "owner": "team-fraud"}, "via": {"state": "confirmed"}},
        ],
        sign_offs=["team-finance-data"],
    )
    assert partial_signoff["result"] == "fail"

    full_signoff = evaluate_gate(
        contracts=contracts,
        changes=[{"element": "kafka://otel-demo/orders#order_id", "kind": "removed", "class": "breaking"}],
        downstream=[
            {"target": {"urn": "svc://otel-demo/accounting", "owner": "team-finance-data"}, "via": {"state": "verified"}},
            {"target": {"urn": "svc://otel-demo/fraud-detection", "owner": "team-fraud"}, "via": {"state": "confirmed"}},
        ],
        sign_offs=["team-finance-data", "team-fraud"],
    )
    assert full_signoff["result"] != "fail"


def test_evaluate_gate_fails_open_when_unavailable():
    res = evaluate_gate(
        changes=[{"element": "kafka://otel-demo/orders#shipping_address.zip_code", "kind": "retyped", "class": "breaking"}],
        contracts=load_contracts(),
        available=False,
    )
    assert res["result"] == "unavailable"
    assert res["exit_code"] == 0
    assert res["alerts"][0]["code"] == "LINEAGE_CHECK_UNAVAILABLE"

    def _down():
        raise ConnectionError("graph store unreachable")

    res_exc = evaluate_gate(
        changes=[{"element": "kafka://otel-demo/orders#shipping_address.zip_code", "kind": "retyped", "class": "breaking"}],
        contracts=_down,
    )
    assert res_exc["result"] == "unavailable"
    assert res_exc["exit_code"] == 0


def test_must_not_flow_all_5_rules_active_and_latent_cvv_collector_deletion():
    golden = json.loads((ROOT / "fixtures/otel-demo-3.1.0/golden-graph.json").read_text(encoding="utf-8"))
    rules = golden["must_not_flow"]
    assert len(rules) == 5

    # Flag OFF -> 0 active violations, latent paths include CVV rule 4 + emitRawPii + otelcol-config.yml
    res_off = check_must_not_flow(golden, rules, flags={"flag://otel-demo/emitRawPii": "off"})
    assert res_off["passed"] is True
    assert res_off["rules_checked"] == 5
    assert res_off["active_violations"] == []
    cvv_latent = [
        p for p in res_off["latent_paths"]
        if "credit_card_cvv" in json.dumps(p) and "emitRawPii" in json.dumps(p)
    ]
    assert cvv_latent
    assert any("otelcol-config.yml" in json.dumps(p) for p in cvv_latent)
    assert any(p.get("stopped_by_collector") is True for p in cvv_latent)

    # Flag ON -> collector still deletes CVV and hashes email, so active_violations stays empty
    res_on = evaluate_must_not_flow(golden, rules, flags={"flag://otel-demo/emitRawPii": "on"})
    assert res_on["passed"] is True
    assert res_on["active_violations"] == []

    # Broken collector: if CVV leaks to otel-collector/traces#demo.payment.card_cvv, active violation triggers
    broken_graph = json.loads(json.dumps(golden))
    broken_graph["gated_field_edges"].append(
        {
            "from": "otel://otel-demo/checkout/span#demo.payment.card_cvv",
            "to": "otel://otel-demo/otel-collector/traces#demo.payment.card_cvv",
            "type": "DERIVES",
            "class": "DIRECT",
            "subtype": "IDENTITY",
            "masking": False,
            "condition": None,
            "state_when_condition_false": "active",
        }
    )
    res_broken = check_must_not_flow(broken_graph, rules, flags={"flag://otel-demo/emitRawPii": "on"})
    assert res_broken["passed"] is False
    assert len(res_broken["active_violations"]) >= 1
    assert any("credit_card_cvv" in json.dumps(v) for v in res_broken["active_violations"])


def test_must_not_flow_detects_active_leak_in_bitemporal_snapshot_and_short_flag_keys():
    golden = json.loads((ROOT / "fixtures/otel-demo-3.1.0/golden-graph.json").read_text(encoding="utf-8"))
    rules = golden["must_not_flow"]

    # 1. Active leak in BitemporalGraph.as_of(...) snapshot dict
    graph = BitemporalGraph()
    engine = MergeEngine(graph=graph)
    leak_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-29T01:00:00Z",
            "producer": "lineage-extractors/go-assembly@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
                "to": {"namespace": "kafka://otel-demo", "name": "orders"},
                "elements": [
                    {
                        "from": "credit_card.credit_card_number",
                        "to": "card_leak",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    }
                ],
            },
            "evidence": {
                "source": "ci_static",
                "observedAt": "2026-11-29T01:00:00Z",
                "rawRef": "repo://otel/checkout@abc#L1",
            },
        }
    )
    engine.ingest(leak_ev, recorded_at="2026-11-29T01:00:00Z")
    snap = graph.as_of("2026-11-29T01:00:00Z")

    gate_res = evaluate_gate(
        changes=[],
        downstream=[],
        contracts=load_contracts(),
        must_not_flow_rules=rules,
        graph=snap,
        mode="block",
    )
    assert gate_res["result"] == "fail"
    assert gate_res["exit_code"] == 1
    assert len(gate_res["violations"]) >= 1

    # 2. Short flag key {"emitRawPii": "on"} matches "flag://otel-demo/emitRawPii == on"
    res_short = check_must_not_flow(golden, rules, flags={"emitRawPii": "on"})
    assert res_short["passed"] is True
    assert res_short["latent_paths"] == []
    assert res_short["collector_redactions"]


def test_c2_openapi_only_dataset_rename_warns_without_blocking():
    contracts = load_contracts()
    c2_openapi = {
        "element": "kafka://otel-demo/orders",
        "kind": "renamed",
        "from": "hipstershop",
        "to": "oteldemo",
        "class": "potentially_breaking",
    }
    ds_confirmed = [
        {
            "hop": 1,
            "target": {"urn": "svc://otel-demo/accounting", "owner": "team-finance-data", "tier": 1},
            "via": {"state": "confirmed", "confidence": 0.95},
        }
    ]
    res_c2 = evaluate_gate(
        contracts=contracts,
        changes=[c2_openapi],
        downstream=ds_confirmed,
        mode="block",
    )
    assert res_c2["result"] == "warn"
    assert res_c2["exit_code"] == 0

    # C10 field-level rename on tier-1 confirmed reader still blocks
    c10_openapi = {
        "element": "kafka://otel-demo/orders#shipping_tracking_id",
        "kind": "renamed",
        "from": "shipping_tracking_id",
        "to": "tracking_id",
        "class": "breaking",
    }
    res_c10 = evaluate_gate(
        contracts=contracts,
        changes=[c10_openapi],
        downstream=ds_confirmed,
        mode="block",
    )
    assert res_c10["result"] == "fail"
    assert res_c10["exit_code"] == 1


def _leaking_snapshot():
    """A graph snapshot with one active card-number leak into the orders topic."""
    graph = BitemporalGraph()
    engine = MergeEngine(graph=graph)
    engine.ingest(
        prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": "2026-11-30T01:00:00Z",
                "producer": "lineage-extractors/go-assembly@0.1.0",
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
                    "to": {"namespace": "kafka://otel-demo", "name": "orders"},
                    "elements": [
                        {"from": "credit_card.credit_card_number", "to": "card_leak", "class": "DIRECT", "subtype": "IDENTITY"}
                    ],
                },
                "evidence": {"source": "ci_static", "observedAt": "2026-11-30T01:00:00Z", "rawRef": "repo://otel/checkout@abc#L1"},
            }
        ),
        recorded_at="2026-11-30T01:00:00Z",
    )
    return graph.as_of("2026-11-30T01:00:00Z")


@pytest.mark.parametrize("mode", ["observe", "warn", "block"])
def test_d41_active_must_not_flow_blocks_in_every_mode(mode):
    rules = json.loads((ROOT / "fixtures/otel-demo-3.1.0/golden-graph.json").read_text(encoding="utf-8"))["must_not_flow"]
    res = evaluate_gate(changes=[], downstream=[], contracts=load_contracts(), must_not_flow_rules=rules,
                        graph=_leaking_snapshot(), mode=mode)
    assert res["result"] == "fail"
    assert res["exit_code"] == 1
    assert res["hard_block"] is True


@pytest.mark.parametrize("mode", ["observe", "warn", "block"])
def test_d41_latent_must_not_flow_path_warns_without_blocking(mode):
    golden = json.loads((ROOT / "fixtures/otel-demo-3.1.0/golden-graph.json").read_text(encoding="utf-8"))
    res = evaluate_gate(changes=[], downstream=[], contracts=load_contracts(), must_not_flow_rules=golden["must_not_flow"],
                        graph=golden, flags={"flag://otel-demo/emitRawPii": "off"}, mode=mode)
    assert res["result"] == "warn"
    assert res["exit_code"] == 0
    assert res["hard_block"] is False


def test_d41_unavailable_platform_still_fails_open():
    res = evaluate_gate(available=False, mode="observe")
    assert res["result"] == "unavailable" and res["exit_code"] == 0 and res["hard_block"] is False
