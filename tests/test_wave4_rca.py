"""Unit and contract tests for WP-42 (lineage.services.rca)."""
from __future__ import annotations

import copy
import json
import math
from pathlib import Path

import pytest
import yaml

from lineage.config import repository_root
from lineage.evaluation import INCIDENT_SCHEMA, replay_incidents, validate
from lineage.graph import BitemporalGraph
from lineage.services.rca import (
    RCAService,
    analyze_incident,
    find_first_failing,
    rank_candidates,
    replay_visible_incidents,
    walk_incident_window,
)


def _fixtures() -> Path:
    return repository_root() / "fixtures/otel-demo-3.1.0"


def _load_golden() -> dict:
    return json.loads((_fixtures() / "golden-graph.json").read_text(encoding="utf-8"))


def _load_scenarios() -> dict:
    return json.loads((_fixtures() / "incident-scenarios.json").read_text(encoding="utf-8"))


def _load_checks() -> dict:
    return yaml.safe_load((_fixtures() / "checks.yaml").read_text(encoding="utf-8"))


def _load_catalog() -> dict:
    return yaml.safe_load((_fixtures() / "catalog.yaml").read_text(encoding="utf-8"))


def test_walk_incident_window_includes_closed_and_excludes_post_incident_ir2():
    """S-IR-01 & S-IR-02: closed edge in window is walked; post-incident edge is excluded."""
    graph = BitemporalGraph()
    closed_key = "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.public.shipping"
    open_key = "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.accounting.shipping"
    derives_closed = "postgres://astronomy-db/astronomy_db.public.shipping#zip_code | DERIVES | postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code"
    post_key = "svc://otel-demo/future | CALLS | svc://otel-demo/accounting"

    graph.replace_history(
        {
            closed_key: [
                {
                    "id": "e1",
                    "edgeKey": closed_key,
                    "edge": {
                        "from": "svc://otel-demo/accounting",
                        "to": "postgres://astronomy-db/astronomy_db.public.shipping",
                        "type": "WRITES",
                    },
                    "state": "confirmed",
                    "confidence": 0.9,
                    "validFrom": "2026-11-27T12:00:00Z",
                    "validTo": "2026-11-27T14:30:00Z",
                }
            ],
            derives_closed: [
                {
                    "id": "e2",
                    "edgeKey": derives_closed,
                    "edge": {
                        "from": "postgres://astronomy-db/astronomy_db.public.shipping#zip_code",
                        "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
                        "type": "DERIVES",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    },
                    "state": "confirmed",
                    "confidence": 0.6,
                    "validFrom": "2026-11-27T12:00:00Z",
                    "validTo": "2026-11-27T14:30:00Z",
                }
            ],
            open_key: [
                {
                    "id": "e3",
                    "edgeKey": open_key,
                    "edge": {
                        "from": "svc://otel-demo/accounting",
                        "to": "postgres://astronomy-db/astronomy_db.accounting.shipping",
                        "type": "WRITES",
                    },
                    "state": "confirmed",
                    "confidence": 0.9,
                    "validFrom": "2026-11-27T14:30:00Z",
                    "validTo": None,
                }
            ],
            post_key: [
                {
                    "id": "e4",
                    "edgeKey": post_key,
                    "edge": {
                        "from": "svc://otel-demo/future",
                        "to": "svc://otel-demo/accounting",
                        "type": "CALLS",
                    },
                    "state": "confirmed",
                    "confidence": 0.9,
                    "validFrom": "2026-11-27T15:00:00Z",
                    "validTo": None,
                }
            ],
        },
        recorded_at="2026-11-27T15:05:00Z",
    )

    walked = walk_incident_window(
        graph=graph,
        start_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:40:00Z",
        min_confidence=0.6,
    )
    assert {"path", "nodes", "gaps"} == set(walked)
    edge_keys = {f"{e['from']} | {e['type']} | {e['to']}" for e in walked["path"]}
    assert closed_key in edge_keys
    assert derives_closed in edge_keys
    assert post_key not in edge_keys
    assert "svc://otel-demo/accounting" in walked["nodes"]

    # Transaction-time immutability (S-IR-02): reading as_of before 15:00 excludes post-incident knowledge
    early = walk_incident_window(
        graph=graph,
        start_urn="svc://otel-demo/accounting",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:30:00Z",
        recorded_as_of="2026-11-27T14:35:00Z",
    )
    assert early["path"] == []


def test_walk_incident_window_flags_opaque_gaps_and_filters_latent_and_confidence():
    graph = BitemporalGraph()
    graph.replace_history(
        {
            "svc://otel-demo/checkout | CALLS | svc://otel-demo/payment": [
                {
                    "id": "e-ok",
                    "edgeKey": "svc://otel-demo/checkout | CALLS | svc://otel-demo/payment",
                    "edge": {"from": "svc://otel-demo/checkout", "to": "svc://otel-demo/payment", "type": "CALLS"},
                    "state": "probable",
                    "confidence": 0.7,
                    "opaque": [{"reason": "EXTERNAL_CALL", "detail": "payment gateway"}],
                    "validFrom": "2026-11-27T14:00:00Z",
                    "validTo": None,
                }
            ],
            "svc://otel-demo/checkout | CALLS | svc://otel-demo/lowconf": [
                {
                    "id": "e-low",
                    "edgeKey": "svc://otel-demo/checkout | CALLS | svc://otel-demo/lowconf",
                    "edge": {"from": "svc://otel-demo/checkout", "to": "svc://otel-demo/lowconf", "type": "CALLS"},
                    "state": "candidate",
                    "confidence": 0.2,
                    "validFrom": "2026-11-27T14:00:00Z",
                    "validTo": None,
                }
            ],
            "svc://otel-demo/checkout | CALLS | svc://otel-demo/latent": [
                {
                    "id": "e-lat",
                    "edgeKey": "svc://otel-demo/checkout | CALLS | svc://otel-demo/latent",
                    "edge": {"from": "svc://otel-demo/checkout", "to": "svc://otel-demo/latent", "type": "CALLS"},
                    "state": "confirmed",
                    "confidence": 0.9,
                    "conditionState": "latent",
                    "validFrom": "2026-11-27T14:00:00Z",
                    "validTo": None,
                }
            ],
        },
        recorded_at="2026-11-27T14:05:00Z",
    )
    walked = walk_incident_window(
        graph=graph,
        start_urn="svc://otel-demo/checkout",
        window_from="2026-11-27T14:10:00Z",
        window_to="2026-11-27T14:20:00Z",
        min_confidence=0.6,
    )
    assert len(walked["path"]) == 1
    assert walked["path"][0]["gap"] is True
    assert any("EXTERNAL_CALL" in g for g in walked["gaps"])
    assert "svc://otel-demo/lowconf" not in walked["nodes"]
    assert "svc://otel-demo/latent" not in walked["nodes"]


def test_find_first_failing_wildcard_table_to_payment_ir3():
    """S-IR-03: Walk from accounting.\"order\" finds deepest failing callee svc://otel-demo/payment."""
    golden = _load_golden()
    walked = walk_incident_window(
        graph=golden,
        start_urn='postgres://astronomy-db/astronomy_db.accounting."order"',
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:27:00Z",
    )
    assert "svc://otel-demo/payment" in walked["nodes"]
    assert "svc://otel-demo/load-generator" not in walked["nodes"]

    first_failing = find_first_failing(
        'postgres://astronomy-db/astronomy_db.accounting."order"',
        walked["path"],
        walked["nodes"],
        failing_nodes={
            'postgres://astronomy-db/astronomy_db.accounting."order"',
            "kafka://otel-demo/orders",
            "svc://otel-demo/checkout",
        },
        failing_calls=[("svc://otel-demo/checkout", "svc://otel-demo/payment")],
    )
    assert first_failing == "svc://otel-demo/payment"


def test_rank_candidates_4_term_formula_tie_break_and_i10_caveat():
    """IR-4 formula exactness, tie-break [later change first, change id], and I10 caller caveat."""
    # Exact 4-term computation check
    ranked = rank_candidates(
        first_failing="svc://otel-demo/payment",
        failure_time="2026-11-27T14:26:56Z",
        path_nodes=["svc://otel-demo/checkout", "svc://otel-demo/payment"],
        start_urn="svc://otel-demo/checkout",
        changes=[
            {
                "id": "chg-real",
                "kind": "flag_change",
                "subject": "flag://otel-demo/paymentFailure",
                "target_service": "svc://otel-demo/payment",
                "at": "2026-11-27T14:24:55Z",
                "from": "off",
                "to": "50%",
            },
            {
                "id": "chg-decoy",
                "kind": "flag_change",
                "subject": "flag://otel-demo/recommendationCacheFailure",
                "target_service": "svc://otel-demo/recommendation",
                "at": "2026-11-27T14:25:56Z",
                "from": "off",
                "to": "on",
            },
            {
                "id": "chg-future",
                "kind": "flag_change",
                "subject": "flag://otel-demo/paymentFailure",
                "target_service": "svc://otel-demo/payment",
                "at": "2026-11-27T14:28:00Z",
                "from": "50%",
                "to": "off",
            },
        ],
        failing_calls_by_node={"svc://otel-demo/payment": 10.0, "svc://otel-demo/checkout": 5.0},
    )
    assert ranked[0]["change"]["id"] == "chg-real"
    expected_time = math.exp(-(121.0 / 60.0) / 15.0)
    assert math.isclose(ranked[0]["terms"]["time"], expected_time, rel_tol=1e-4)
    assert ranked[0]["terms"]["lineage"] == 1.0
    assert ranked[0]["terms"]["direction"] == 1.0
    assert ranked[0]["terms"]["failing_calls"] == 1.0

    # Decoy (I9/I10) outside path gets lineage=0.0 and caller/lineage gap caveat
    decoy = next(c for c in ranked if c["change"]["id"] == "chg-decoy")
    assert decoy["terms"]["lineage"] == 0.0
    assert any("outside" in g.lower() and "caller" in g.lower() for g in decoy["gaps"])

    # Change after failure_time gets time=0.0 and revert direction=0.3
    future = next(c for c in ranked if c["change"]["id"] == "chg-future")
    assert future["terms"]["time"] == 0.0
    assert future["terms"]["direction"] == 0.3

    # Tie-break: later change first, then change id
    tied = rank_candidates(
        first_failing="svc://otel-demo/payment",
        failure_time="2026-11-27T14:27:00Z",
        path_nodes=["svc://otel-demo/payment"],
        changes=[
            {"id": "chg-z", "subject": "flag://otel-demo/paymentFailure", "target_service": "svc://otel-demo/payment", "at": "2026-11-27T14:25:00Z", "to": "on"},
            {"id": "chg-a", "subject": "flag://otel-demo/paymentFailure", "target_service": "svc://otel-demo/payment", "at": "2026-11-27T14:25:00Z", "to": "on"},
        ],
    )
    assert [c["change"]["id"] for c in tied] == ["chg-a", "chg-z"]


def test_analyze_incident_duck_typed_timeline_merges_golden_flag_edges():
    """analyze_incident merges golden_graph flag_edges when duck-typed timeline has none."""
    class DuckTimeline:
        def __init__(self, events):
            self._events = events
            self.flag_edges = {}

        def register_flag_edges(self, edges):
            self.flag_edges = {e["from"]: e["to"] for e in edges}

        def query_window(self, window_from, window_to):
            return list(self._events)

    tl = DuckTimeline([
        {
            "id": "i1-flag",
            "kind": "flag_change",
            "subject": "flag://otel-demo/paymentFailure",
            "at": "2026-11-27T14:24:55Z",
            "from": "off",
            "to": "50%",
        }
    ])
    i1 = next(i for i in _load_scenarios()["incidents"] if i["id"] == "I1")
    res = analyze_incident(
        incident=i1,
        start_urn="svc://otel-demo/checkout",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:26:56Z",
        timeline=tl,
    )
    assert res["first_failing"] == "svc://otel-demo/payment"
    assert res["candidates"][0]["terms"]["lineage"] == 1.0
    assert tl.flag_edges  # verify register_flag_edges was invoked

    svc = RCAService(timeline=tl, golden_graph=_load_golden())
    svc_res = svc.analyze_incident(i1, "svc://otel-demo/checkout", "2026-11-27T14:20:00Z", "2026-11-27T14:26:56Z")
    assert svc_res["first_failing"] == "svc://otel-demo/payment"


def test_replay_visible_incidents_passes_ir5_and_respects_s_ir_18_19():
    """IR-5 visible corpus replay: >= 0.70 rank-1, >= 0.90 top-3, I5 undetected, I10 lineage=0.0."""
    scenarios = _load_scenarios()
    checks = _load_checks()
    golden = _load_golden()
    catalog = _load_catalog()

    replayed = replay_visible_incidents(scenarios, checks, golden, catalog)
    items = replayed["incidents"]
    validate(items, {"type": "array", "items": INCIDENT_SCHEMA}, "replayed incidents")

    i5_row = next(r for r in items if r["id"] == "I5")
    assert i5_row["detected"] is False
    assert i5_row["ranking"] == []
    assert i5_row["minutes_to_detect"] is None
    assert any(f["incident_id"] == "I5" for f in replayed["coverage_findings"])

    i10_detail = next(d for d in replayed["details"] if d["id"] == "I10")
    assert i10_detail["candidates"][0]["terms"]["lineage"] == 0.0
    assert i10_detail["gaps"]

    eval_report = replay_incidents(items, scenarios["incidents"])
    assert eval_report["status"] == "pass"
    assert eval_report["rank_first_share"] >= 0.70
    assert eval_report["rank_top3_share"] >= 0.90


def test_walk_incident_window_field_level_precision_and_dataset_c4_preservation():
    """Field-level starts stay column-precise on DERIVES while dataset C4 walks still work."""
    graph = {
        "service_edges": [
            {"from": "svc://x", "to": "postgres://db/ns.mid", "type": "WRITES"},
        ],
        "field_edges": [
            {"from": "postgres://db/ns.src#a", "to": "postgres://db/ns.mid#a", "type": "DERIVES"},
            {"from": "postgres://db/ns.mid#a", "to": "postgres://db/ns.dst#a", "type": "DERIVES"},
            {"from": "postgres://db/ns.src#b", "to": "postgres://db/ns.mid#b", "type": "DERIVES"},
            {"from": "postgres://db/ns.mid#b", "to": "postgres://db/ns.dst#b", "type": "DERIVES"},
        ],
    }
    walked = walk_incident_window(
        graph=graph,
        start_urn="postgres://db/ns.dst#a",
        window_from="2026-11-27T14:00:00Z",
        window_to="2026-11-27T14:30:00Z",
    )
    assert "postgres://db/ns.src#a" in walked["nodes"]
    assert "postgres://db/ns.mid#a" in walked["nodes"]
    assert "svc://x" in walked["nodes"]
    assert "postgres://db/ns.mid#b" not in walked["nodes"]
    assert "postgres://db/ns.src#b" not in walked["nodes"]
    assert "postgres://db/ns.dst#b" not in walked["nodes"]

    golden = _load_golden()
    walked_zip = walk_incident_window(
        graph=golden,
        start_urn="postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:30:00Z",
    )
    assert "kafka://otel-demo/orders#shipping_address.zip_code" in walked_zip["nodes"]
    assert "kafka://otel-demo/orders#items[].item.product_id" not in walked_zip["nodes"]
    assert "api://otel-demo/cart/GetCart/response#items[].product_id" not in walked_zip["nodes"]

    c4_graph = {
        "service_edges": [
            {"from": "svc://otel-demo/accounting", "to": "postgres://astronomy-db/astronomy_db.public.shipping", "type": "WRITES"},
        ],
        "field_edges": [
            {
                "from": "postgres://astronomy-db/astronomy_db.public.shipping#zip_code",
                "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
                "type": "DERIVES",
            },
        ],
    }
    walked_c4 = walk_incident_window(
        graph=c4_graph,
        start_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:30:00Z",
    )
    assert "postgres://astronomy-db/astronomy_db.public.shipping#zip_code" in walked_c4["nodes"]
    assert "svc://otel-demo/accounting" in walked_c4["nodes"]


def test_walk_incident_window_golden_graph_gated_field_edges_respect_dormancy():
    """Dormant emitRawPii edges stay latent while condition:null masking edges and active edges walk."""
    golden = _load_golden()
    walked_latent = walk_incident_window(
        graph=golden,
        start_urn="otel://otel-demo/checkout/span#user.email",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:30:00Z",
    )
    assert "api://otel-demo/checkout/PlaceOrder/request#email" not in walked_latent["nodes"]

    walked_mask = walk_incident_window(
        graph=golden,
        start_urn="otel://otel-demo/otel-collector/traces#user.hash",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:30:00Z",
    )
    assert "otel://otel-demo/checkout/span#user.email" in walked_mask["nodes"]
    assert "api://otel-demo/checkout/PlaceOrder/request#email" not in walked_mask["nodes"]

    active_graph = {
        "gated_field_edges": [
            {
                "from": "api://otel-demo/checkout/PlaceOrder/request#email",
                "to": "otel://otel-demo/checkout/span#user.email",
                "type": "DERIVES",
                "condition": "flag://otel-demo/emitRawPii == on",
                "conditionState": "active",
                "state_when_condition_false": "latent",
            }
        ]
    }
    walked_active = walk_incident_window(
        graph=active_graph,
        start_urn="otel://otel-demo/checkout/span#user.email",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:30:00Z",
    )
    assert "api://otel-demo/checkout/PlaceOrder/request#email" in walked_active["nodes"]


def test_rank_candidates_excludes_symptom_even_when_start_equals_first_failing():
    """Calls failing into start_urn are symptoms and excluded even when start_urn == first_failing."""
    ranked = rank_candidates(
        first_failing="svc://otel-demo/checkout",
        start_urn="svc://otel-demo/checkout",
        failure_time="2026-11-27T14:26:56Z",
        path_nodes=["svc://otel-demo/checkout"],
        changes=[
            {
                "id": "chg-1",
                "kind": "flag_change",
                "subject": "flag://otel-demo/paymentUnreachable",
                "target_service": "svc://otel-demo/checkout",
                "at": "2026-11-27T14:24:55Z",
                "from": "off",
                "to": "on",
            }
        ],
        failing_calls_by_node={"svc://otel-demo/checkout": 10.0},
    )
    assert ranked[0]["terms"]["lineage"] == 1.0
    assert ranked[0]["terms"]["failing_calls"] == 0.0


def test_replay_visible_incidents_id_invariance_threshold_and_graph_sensitivity():
    """replay_visible_incidents is invariant to inc['id'] and sensitive to checks & golden_graph."""
    scenarios = _load_scenarios()
    checks = _load_checks()
    golden = _load_golden()
    catalog = _load_catalog()

    i1 = scenarios["incidents"][0]
    orig = replay_visible_incidents([i1], checks, golden, catalog)
    renamed = replay_visible_incidents([{**i1, "id": "I_RENAMED"}], checks, golden, catalog)
    assert orig["details"][0]["first_failing"] == renamed["details"][0]["first_failing"]
    assert orig["incidents"][0]["ranking"] == renamed["incidents"][0]["ranking"]
    assert orig["details"][0]["candidates"][0]["terms"] == renamed["details"][0]["candidates"][0]["terms"]

    checks_hi = copy.deepcopy(checks)
    for chk in checks_hi["checks"]:
        if chk["id"] == "checkout-errors":
            chk["fail_if"] = "error_share > 0.99"
    assert replay_visible_incidents([i1], checks_hi, golden, catalog)["incidents"][0]["detected"] is False

    golden_no_pii = copy.deepcopy(golden)
    golden_no_pii["flag_edges"] = [e for e in golden_no_pii["flag_edges"] if "emitRawPii" not in e["from"]]
    no_pii_res = replay_visible_incidents([i1], checks, golden_no_pii, catalog)["details"][0]
    assert len(no_pii_res["candidates"]) < len(orig["details"][0]["candidates"])

    golden_no_call = copy.deepcopy(golden)
    golden_no_call["service_edges"] = [
        e for e in golden_no_call["service_edges"]
        if not (e["from"].endswith("/checkout") and e["to"].endswith("/payment"))
    ]
    assert replay_visible_incidents([i1], checks, golden_no_call, catalog)["incidents"][0]["detected"] is False


def test_walk_incident_window_reads_direction_scheme_aware():
    """READS to bi:// traces upstream to payment, while svc:// -> postgres:// READS does not reverse into reader svc."""
    golden = _load_golden()
    golden_dbt = json.loads((_fixtures() / "dbt/golden-dbt.json").read_text(encoding="utf-8"))
    merged_graph = {
        "service_edges": list(golden.get("service_edges", [])),
        "dataset_edges": list(golden.get("dataset_edges", [])) + list(golden_dbt.get("dataset_edges", [])),
        "field_edges": list(golden.get("field_edges", [])) + list(golden_dbt.get("field_edges", [])),
        "gated_field_edges": list(golden.get("gated_field_edges", [])),
    }

    bi_walk = walk_incident_window(
        graph=merged_graph,
        start_urn="bi://finance/finance_orders_dashboard",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:35:00Z",
    )
    assert "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value" in bi_walk["nodes"]
    assert "svc://otel-demo/payment" in bi_walk["nodes"]
    assert (
        find_first_failing(
            "bi://finance/finance_orders_dashboard",
            bi_walk["path"],
            bi_walk["nodes"],
            failing_nodes={"svc://otel-demo/checkout", "svc://otel-demo/payment"},
        )
        == "svc://otel-demo/payment"
    )

    products_walk = walk_incident_window(
        graph=merged_graph,
        start_urn="postgres://astronomy-db/astronomy_db.catalog.products",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:35:00Z",
    )
    assert "svc://otel-demo/product-catalog" not in products_walk["nodes"]

    catalog_svc_walk = walk_incident_window(
        graph=merged_graph,
        start_urn="svc://otel-demo/product-catalog",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:35:00Z",
    )
    assert "postgres://astronomy-db/astronomy_db.catalog.products" in catalog_svc_walk["nodes"]
