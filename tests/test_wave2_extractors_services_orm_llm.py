"""Wave 2 M1b extractor tests: WP-23 (go-assembly, kotlin-fields, JS), WP-24 (ef-core-orm), WP-29 (model-assisted)."""
from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import platform
import re
import time

import pytest
import yaml

from lineage.config import repository_root
from lineage.evaluation import must_not_flow
from lineage.evidence import prepare_event
from lineage.extractors.model_assisted import (
    BedrockAdapter,
    EgressPolicyViolation,
    EgressRequest,
    EndpointUnavailableError,
    LocalBedrockTwin,
    ModelAssistedExtractor,
    SchemaVerifier,
    conformance_fixture as llm_conformance_fixture,
    extractor as llm_extractor,
    validate_egress_request,
)
from lineage.extractors.model_assisted.egress import sanitize_schema_for_egress
from lineage.extractors.orm import (
    conformance_fixture as orm_conformance_fixture,
    extractor as orm_extractor,
)
from lineage.extractors.service_fields import (
    extract_js_service_events,
    go_conformance_fixture,
    go_extractor,
    js_extractor,
    kotlin_conformance_fixture,
    kotlin_extractor,
)
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.plugins import (
    ConformanceFixture,
    ExtractContext,
    InputRef,
    PluginRegistry,
    RepoView,
    UnitRef,
    WorkerFailure,
    _accuracy_floor,
    canonical,
    check_conformance,
)
from lineage.urn import normalize

OTEL_DEMO_ROOT = Path("/tmp/lineage-external-repos/opentelemetry-demo")
OTEL_DEMO_COMMIT = "dedc0178918e260823323b8d95005a8cb924b007"
FIXTURES_DIR = repository_root() / "fixtures/otel-demo-3.1.0"


def _verify_conformance_logical(plugin, fixture: ConformanceFixture) -> dict[str, bool]:
    """Run all 7 conformance semantics in-process (mirrors plugins.check_conformance on macOS/Linux)."""
    floor = _accuracy_floor(plugin.name)
    assert 0 < fixture.deadline_seconds <= 5.0
    assert floor["precision"] <= fixture.minimum_precision <= 1.0
    assert floor["recall"] <= fixture.minimum_recall <= 1.0

    def run_extract(repo: RepoView, unit: UnitRef) -> list[dict]:
        # Verify UnitRef.inputs() only references files existing in repo
        available = set(repo.files("."))
        for ref in plugin.inputs(unit):
            assert isinstance(ref, InputRef)
            assert ref.path in available
        ctx = ExtractContext(repo, time.monotonic() + fixture.deadline_seconds)
        return list(plugin.extract(unit, ctx))

    t0 = time.monotonic()
    runs = [run_extract(fixture.repo, fixture.unit) for _ in range(3)]
    variants = [run_extract(r, fixture.unit) for r in (fixture.reformatted, fixture.renamed)]
    unreadable = run_extract(fixture.repo, fixture.unreadable)
    elapsed = time.monotonic() - t0

    for events in runs + variants + [unreadable]:
        for ev in events:
            assert "weight" not in ev.get("evidence", {}), "extractor must not set evidence.weight"
            prepare_event(ev)

    determinism = len({canonical(ev_list) for ev_list in runs}) == 1
    edges = {canonical(ev["edge"]) for ev in runs[0]}
    golden = {canonical(edge) for edge in fixture.expected_edges}
    precision = len(edges & golden) / len(edges) if edges else float(not golden)
    recall = len(edges & golden) / len(golden) if golden else float(not edges)
    golden_ok = precision >= fixture.minimum_precision and recall >= fixture.minimum_recall
    metamorphic_ok = all({canonical(ev["edge"]) for ev in ev_list} == edges for ev_list in variants)
    opaque_ok = bool(unreadable) and all(bool(ev.get("edge", {}).get("opaque")) for ev in unreadable)
    budget_ok = elapsed <= fixture.deadline_seconds * 6

    return {
        "schema": True,
        "determinism": determinism,
        "golden": golden_ok,
        "metamorphic": metamorphic_ok,
        "opaque": opaque_ok,
        "budget": budget_ok,
    }


def _load_otel_demo_repo() -> RepoView:
    cfg = yaml.safe_load((FIXTURES_DIR / "onboarding/opentelemetry-demo.lineage.yaml").read_text())
    return RepoView.from_git(
        OTEL_DEMO_ROOT,
        OTEL_DEMO_COMMIT,
        exclude=tuple(cfg.get("exclude", [])),
        config=cfg,
    )


def _flatten_derives_edges(events: list[dict]) -> list[dict]:
    out: list[dict] = []
    for ev in events:
        edge = ev["edge"]
        if edge["type"] != "DERIVES" or "elements" not in edge:
            continue
        from_ds = normalize(f"{edge['from']['namespace']}/{edge['from']['name']}")
        to_ds = normalize(f"{edge['to']['namespace']}/{edge['to']['name']}")
        for el in edge["elements"]:
            out.append(
                {
                    "from": f"{from_ds}#{el['from']}" if el.get("from") else from_ds,
                    "to": f"{to_ds}#{el['to']}" if el.get("to") else to_ds,
                    "type": "DERIVES",
                    "class": el["class"],
                    "subtype": el["subtype"],
                    "masking": bool(el.get("masking", False)),
                    "condition": edge.get("condition"),
                    "exprHash": el.get("exprHash"),
                }
            )
    return out


# ---------------------------------------------------------------------------
# 1. Conformance Fixtures for all 4 Extractors
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("plugin", "fixture_fn"),
    [
        (go_extractor, go_conformance_fixture),
        (kotlin_extractor, kotlin_conformance_fixture),
        (orm_extractor, orm_conformance_fixture),
        (llm_extractor, llm_conformance_fixture),
    ],
)
def test_conformance_fixtures_logical_checks(plugin, fixture_fn):
    fixture = fixture_fn()
    checks = _verify_conformance_logical(plugin, fixture)
    assert all(checks.values()), f"{plugin.name} failed checks: {checks}"

    if platform.system() == "Linux":
        reg = PluginRegistry()
        assert reg.register(plugin, fixture), reg.rejected
        linux_checks = check_conformance(plugin, fixture)
        assert all(linux_checks.values()), linux_checks


def test_detect_respects_unitref_invariants_and_missing_schema_files():
    cfg = {
        "version": 1,
        "repository": "mini-repo",
        "environment": "staging",
        "owner": "team-a",
        "services": [
            {"name": "svc-go", "path": "services/go", "language": "go"},
            {"name": "svc-kt", "path": "services/kt", "language": "kotlin"},
            {"name": "svc-ef", "path": "services/ef", "language": "csharp"},
            {"name": "svc-rb", "path": "services/rb", "language": "ruby"},
        ],
        # Listed schema does NOT exist in repo
        "schemas": [{"kind": "protobuf", "path": "pb/missing.proto"}],
    }
    files = {
        "services/go/main.go": b"package main\nfunc main() {}\n",
        "services/kt/main.kt": b"package app\nfun main() {}\n",
        "services/ef/Entities.cs": b"using Microsoft.EntityFrameworkCore;\n[Table(\"t\")] class E {}\n",
        "services/rb/app.rb": b"puts 'hello'\n",
    }
    repo = RepoView("e" * 40, "2026-11-28T00:00:00Z", files, config=cfg)

    for plugin, path in [
        (go_extractor, "services/go"),
        (kotlin_extractor, "services/kt"),
        (orm_extractor, "services/ef"),
        (llm_extractor, "services/rb"),
    ]:
        units = plugin.detect(repo, [path])
        assert len(units) == 1
        u = units[0]
        assert u.urn == f"unit://git/mini-repo/{path}"
        assert all(f in repo.files(u.path) for f in u.files)
        # Missing schema path must NEVER be returned by inputs(u)
        assert plugin.inputs(u) == []


# ---------------------------------------------------------------------------
# 2. WP-23: Go (go-assembly), JS Payment Helper, and Kotlin (kotlin-fields)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not OTEL_DEMO_ROOT.exists(), reason="opentelemetry-demo external repo not checked out")
def test_go_assembly_checkout_18_golden_edges_must_not_flow_and_flags():
    repo = _load_otel_demo_repo()
    units = go_extractor.detect(repo, ["src/checkout"])
    assert len(units) == 1
    unit = units[0]
    assert unit.urn == "unit://git/opentelemetry-demo/src/checkout"
    assert InputRef("pb/demo.proto") in go_extractor.inputs(unit)

    ctx = ExtractContext(repo, time.monotonic() + 5.0)
    events = list(go_extractor.extract(unit, ctx))
    for ev in events:
        assert "weight" not in ev["evidence"]
        prepare_event(ev)

    golden = json.loads((FIXTURES_DIR / "golden-graph.json").read_text())

    # 18 checkout golden field_edges
    expected_checkout = {
        (normalize(e["from"]), normalize(e["to"]), e["class"], e["subtype"])
        for e in golden["field_edges"]
        if e["evidence"]["path"].startswith("src/checkout/")
    }
    assert len(expected_checkout) == 18

    flat = _flatten_derives_edges(events)
    unconditional = [e for e in flat if e["condition"] is None]
    observed_checkout = {(e["from"], e["to"], e["class"], e["subtype"]) for e in unconditional}
    hits = expected_checkout & observed_checkout
    precision = len(hits) / len(observed_checkout)
    recall = len(hits) / len(expected_checkout)
    assert precision == 1.0 >= 0.90
    assert recall == 1.0 >= 0.90

    # Must-not-flow: 0 edges from credit_card.* or email to kafka://otel-demo/orders
    graph_for_mnf = {
        "field_edges": [
            {"from": e["from"], "to": e["to"], "type": "DERIVES", "class": e["class"], "subtype": e["subtype"]}
            for e in flat
            if e["condition"] is None
        ],
        "gated_field_edges": [
            {
                "from": e["from"],
                "to": e["to"],
                "type": "DERIVES",
                "class": e["class"],
                "subtype": e["subtype"],
                "condition": e["condition"],
            }
            for e in flat
            if e["condition"] is not None
        ],
    }
    violations = must_not_flow(graph_for_mnf, golden["must_not_flow"])
    assert violations == []

    # 3 checkout CONFIGURES edges
    flag_edges = {
        (f"{ev['edge']['from']['namespace']}/{ev['edge']['from']['name']}", f"{ev['edge']['to']['namespace']}/{ev['edge']['to']['name']}")
        for ev in events
        if ev["edge"]["type"] == "CONFIGURES"
    }
    assert flag_edges == {
        ("flag://otel-demo/emitRawPii", "svc://otel-demo/checkout"),
        ("flag://otel-demo/paymentUnreachable", "svc://otel-demo/checkout"),
        ("flag://otel-demo/kafkaQueueProblems", "svc://otel-demo/checkout"),
    }

    # 3 checkout conditional emitRawPii edges
    gated = {(e["from"], e["to"], e["condition"]) for e in flat if e["condition"] is not None}
    assert gated == {
        ("api://otel-demo/checkout/PlaceOrder/request#email", "otel://otel-demo/checkout/span#user.email", "flag://otel-demo/emitRawPii == on"),
        ("api://otel-demo/checkout/PlaceOrder/request#credit_card.credit_card_number", "otel://otel-demo/checkout/span#demo.payment.card_number", "flag://otel-demo/emitRawPii == on"),
        ("api://otel-demo/checkout/PlaceOrder/request#credit_card.credit_card_cvv", "otel://otel-demo/checkout/span#demo.payment.card_cvv", "flag://otel-demo/emitRawPii == on"),
    }


@pytest.mark.skipif(not OTEL_DEMO_ROOT.exists(), reason="opentelemetry-demo external repo not checked out")
def test_js_payment_helper_completes_5_of_5_emit_raw_pii_edges():
    repo = _load_otel_demo_repo()
    ctx = ExtractContext(repo, time.monotonic() + 5.0)

    checkout_unit = go_extractor.detect(repo, ["src/checkout"])[0]
    checkout_events = list(go_extractor.extract(checkout_unit, ctx))

    payment_units = js_extractor.detect(repo, ["src/payment"])
    assert len(payment_units) == 1
    payment_events = extract_js_service_events(payment_units[0], ctx)
    for ev in payment_events:
        prepare_event(ev)

    golden = json.loads((FIXTURES_DIR / "golden-graph.json").read_text())
    expected_emit_raw_pii = {
        (normalize(e["from"]), normalize(e["to"]), e["condition"])
        for e in golden["gated_field_edges"]
        if e.get("condition") == "flag://otel-demo/emitRawPii == on"
    }
    assert len(expected_emit_raw_pii) == 5

    observed_gated = {
        (e["from"], e["to"], e["condition"])
        for e in _flatten_derives_edges(checkout_events + payment_events)
        if e["condition"] == "flag://otel-demo/emitRawPii == on"
    }
    assert observed_gated == expected_emit_raw_pii

    # Verify payment logs transformation & flags too
    payment_flat = _flatten_derives_edges(payment_events)
    assert any(
        e["from"] == "api://otel-demo/payment/Charge/request#credit_card.credit_card_number"
        and e["to"] == "logs://otel-demo/payment#lastFourDigits"
        and e["subtype"] == "TRANSFORMATION"
        for e in payment_flat
    )


@pytest.mark.skipif(not OTEL_DEMO_ROOT.exists(), reason="opentelemetry-demo external repo not checked out")
def test_go_assembly_product_catalog_reads_and_flags():
    repo = _load_otel_demo_repo()
    units = go_extractor.detect(repo, ["src/product-catalog"])
    assert len(units) == 1
    events = list(go_extractor.extract(units[0], ExtractContext(repo, time.monotonic() + 5.0)))
    for ev in events:
        prepare_event(ev)

    reads = [ev["edge"] for ev in events if ev["edge"]["type"] == "READS"]
    assert len(reads) == 1
    assert reads[0]["from"] == {"namespace": "svc://otel-demo", "name": "product-catalog"}
    assert reads[0]["to"] == {"namespace": "postgres://astronomy-db", "name": "astronomy_db.catalog.products"}
    assert reads[0]["columns"] == [
        "categories",
        "description",
        "id",
        "name",
        "picture",
        "price_currency_code",
        "price_nanos",
        "price_units",
    ]

    flags = {ev["edge"]["from"]["name"] for ev in events if ev["edge"]["type"] == "CONFIGURES"}
    assert flags == {"productCatalogFailure", "productCatalogLockContention"}


@pytest.mark.skipif(not OTEL_DEMO_ROOT.exists(), reason="opentelemetry-demo external repo not checked out")
def test_kotlin_fields_fraud_detection_consumes_and_flag():
    repo = _load_otel_demo_repo()
    units = kotlin_extractor.detect(repo, ["src/fraud-detection"])
    assert len(units) == 1
    events = list(kotlin_extractor.extract(units[0], ExtractContext(repo, time.monotonic() + 5.0)))
    for ev in events:
        prepare_event(ev)

    edges = [ev["edge"] for ev in events]
    assert {
        "type": "CONSUMES",
        "from": {"namespace": "kafka://otel-demo", "name": "orders"},
        "to": {"namespace": "svc://otel-demo", "name": "fraud-detection"},
        "columns": ["order_id"],
    } in edges
    assert {
        "type": "CONFIGURES",
        "from": {"namespace": "flag://otel-demo", "name": "kafkaQueueProblems"},
        "to": {"namespace": "svc://otel-demo", "name": "fraud-detection"},
    } in edges


@pytest.mark.parametrize("plugin,bad_file", [
    (go_extractor, ("src/email/email_server.rb", b"puts 'ruby'\n")),
    (go_extractor, ("src/broken/main.go", b"package main\nfunc broken( {\n")),
    (kotlin_extractor, ("src/email/email_server.rb", b"puts 'ruby'\n")),
    (kotlin_extractor, ("src/broken/main.kt", b"package app\nfun broken( {\n")),
    (orm_extractor, ("src/email/email_server.rb", b"puts 'ruby'\n")),
    (orm_extractor, ("src/broken/Consumer.cs", b"namespace Broken { class C { \n")),
])
def test_unsupported_or_malformed_inputs_emit_unparsed_language_opaque(plugin, bad_file):
    fpath, content = bad_file
    unit_dir = fpath.rsplit("/", 1)[0]
    repo = RepoView("f" * 40, "2026-11-28T00:00:00Z", {fpath: content})
    unit = UnitRef(f"unit://git/fixture/{unit_dir}", unit_dir, (fpath,), "svc", "services", "fixture")
    events = list(plugin.extract(unit, ExtractContext(repo, time.monotonic() + 2.0)))
    assert len(events) == 1
    assert events[0]["edge"]["opaque"] == [{"reason": "UNPARSED_LANGUAGE"}]
    prepare_event(events[0])


# ---------------------------------------------------------------------------
# 3. WP-24: C# EF Core ORM Extractor (ef-core-orm)
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not OTEL_DEMO_ROOT.exists(), reason="opentelemetry-demo external repo not checked out")
def test_ef_core_orm_accounting_17_golden_and_db_span_columns_and_excludes_cart():
    repo = _load_otel_demo_repo()

    # Must claim src/accounting, MUST NEVER claim src/cart (C# without EF Core)
    detected = orm_extractor.detect(repo, ["src/accounting", "src/cart"])
    assert [u.path for u in detected] == ["src/accounting"]

    unit = detected[0]
    events = list(orm_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))
    for ev in events:
        assert "weight" not in ev["evidence"]
        prepare_event(ev)

    golden = json.loads((FIXTURES_DIR / "golden-graph.json").read_text())
    expected_accounting = {
        (normalize(e["from"]), normalize(e["to"]), e["class"], e["subtype"])
        for e in golden["field_edges"]
        if e["evidence"]["path"].startswith("src/accounting/")
    }
    assert len(expected_accounting) == 17

    flat = _flatten_derives_edges(events)
    observed_accounting = {(e["from"], e["to"], e["class"], e["subtype"]) for e in flat}
    hits = expected_accounting & observed_accounting
    precision = len(hits) / len(observed_accounting)
    recall = len(hits) / len(expected_accounting)
    assert precision == 1.0 >= 0.95
    assert recall == 1.0 >= 0.95

    # Verify normalized accounting."order" -> accounting.order
    assert any(e["to"] == "postgres://astronomy-db/astronomy_db.accounting.order#order_id" for e in flat)

    # Verify 17/17 column agreement with observed-edges.json db_span columns
    observed_db = json.loads((FIXTURES_DIR / "capture-2026-11-27/observed-edges.json").read_text())["database"]
    expected_cols_by_table = {
        normalize(row["to"]): sorted(row["golden_columns"])
        for row in observed_db
        if row["from"] == "svc://otel-demo/accounting" and row["type"] == "WRITES"
    }
    assert sum(len(cols) for cols in expected_cols_by_table.values()) == 17

    emitted_writes = {
        normalize(f"{ev['edge']['to']['namespace']}/{ev['edge']['to']['name']}"): sorted(ev["edge"]["columns"])
        for ev in events
        if ev["edge"]["type"] == "WRITES"
    }
    assert emitted_writes == expected_cols_by_table

    # Verify CONSUMES orders -> accounting
    assert any(
        ev["edge"]["type"] == "CONSUMES"
        and ev["edge"]["from"] == {"namespace": "kafka://otel-demo", "name": "orders"}
        and ev["edge"]["to"] == {"namespace": "svc://otel-demo", "name": "accounting"}
        for ev in events
    )


# ---------------------------------------------------------------------------
# 4. WP-29: Model-Assisted Extractor, Schema Verifier, Candidate State, XC-6
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not OTEL_DEMO_ROOT.exists(), reason="opentelemetry-demo external repo not checked out")
def test_model_assisted_email_rejects_street_address_1_and_2_and_preserves_candidate_state():
    repo = _load_otel_demo_repo()
    units = llm_extractor.detect(repo, ["src/email"])
    assert len(units) == 1
    unit = units[0]

    extractor = ModelAssistedExtractor()
    events = list(extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))
    assert len(events) > 0

    # Verify SchemaVerifier explicitly caught and rejected nonexistent street_address_1 & street_address_2
    assert extractor.last_report is not None
    rejected_reasons = [r.reason for r in extractor.last_report.rejected]
    assert any("street_address_1" in reason for reason in rejected_reasons)
    assert any("street_address_2" in reason for reason in rejected_reasons)

    # 0 nonexistent fields in accepted output
    flat = _flatten_derives_edges(events)
    assert not any("street_address_1" in e["from"] or "street_address_2" in e["from"] for e in flat)

    # Every event records model, promptVersion, outputHash, source="declared", runtime=False, replaces="unit", no weight
    prepared_events = []
    for ev in events:
        assert ev["evidence"]["source"] == "declared"
        assert ev["evidence"]["runtime"] is False
        assert ev["evidence"]["replaces"] == "unit"
        assert "weight" not in ev["evidence"]
        model_info = ev["evidence"]["model"]
        assert model_info["name"]
        assert model_info["promptVersion"]
        assert re.fullmatch(r"^sha256:[0-9a-f]{8,64}$", model_info["outputHash"])
        prep = prepare_event(ev)
        assert prep["evidence"]["weight"] == 0.50
        prepared_events.append(prep)

    # MergeEngine preserves candidate state (0.50 < 0.60) until another source confirms
    engine = MergeEngine()
    snap = UnitSnapshot.build(
        unit=unit.urn,
        producer=prepared_events[0]["producer"],
        generation=1,
        valid_at=repo.timestamp,
        recorded_at=repo.timestamp,
        events=prepared_events,
    )
    res = engine.replace_unit(snap)
    assert not res.held
    projected = engine.snapshot(repo.timestamp)
    assert len(projected) == len(prepared_events)
    assert all(edge_state.state == "candidate" and edge_state.confidence == 0.50 for edge_state in projected.values())

    # Confirming one edge with an additive otel_span event promotes ONLY that edge
    sample_ev = dict(prepared_events[0])
    sample_ev["evidence"] = {
        "source": "otel_span",
        "runtime": True,
        "observedAt": repo.timestamp,
        "rawRef": "otel://trace-1",
    }
    sample_ev.pop("unit", None)
    engine.ingest(prepare_event(sample_ev))
    projected_after = engine.snapshot(repo.timestamp)
    states = [s.state for s in projected_after.values()]
    assert "confirmed" in states
    assert states.count("candidate") == len(projected_after) - 1


def test_schema_verifier_rejects_100_percent_of_nonexistent_fields():
    proto = """
    syntax = "proto3";
    service EmailService { rpc SendOrderConfirmation(SendReq) returns (Empty) {} }
    message Empty {}
    message Address { string street_address = 1; string city = 2; }
    message OrderResult { string order_id = 1; Address shipping_address = 2; }
    message SendReq { string email = 1; OrderResult order = 2; }
    """
    sql = """
    CREATE TABLE accounting.shipping (
        shipping_tracking_id TEXT PRIMARY KEY,
        city TEXT
    );
    """
    verifier = SchemaVerifier({"pb/demo.proto": proto, "init.sql": sql})
    proposals = [
        {
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "email/SendOrderConfirmation/request"},
                "to": {"namespace": "svc://otel-demo", "name": "email"},
                "elements": [{"from": "order.shipping_address.street_address_1", "to": "s1", "class": "DIRECT", "subtype": "IDENTITY"}],
            }
        },
        {
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "email/SendOrderConfirmation/request"},
                "to": {"namespace": "svc://otel-demo", "name": "email"},
                "elements": [{"from": "order.shipping_address.street_address_2", "to": "s2", "class": "DIRECT", "subtype": "IDENTITY"}],
            }
        },
        {
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "email/SendOrderConfirmation/request"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                "elements": [{"from": "order.shipping_address.city", "to": "nonexistent_col", "class": "DIRECT", "subtype": "IDENTITY"}],
            }
        },
        {
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "email/SendOrderConfirmation/request"},
                "to": {"namespace": "svc://otel-demo", "name": "email"},
                "elements": [{"from": "order.order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY"}],
            }
        },
    ]
    report = verifier.verify_proposals(proposals, {"app.rb": "puts order.order_id"})
    assert len(report.accepted) == 1
    assert len(report.rejected) == 3


def test_xc6_egress_allow_list_enforced_strictly():
    valid_req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com",
        model_name="anthropic.claude-3-5-sonnet-20241022-v2:0",
        prompt_version="wp29-v1",
        unit_urn="unit://git/repo/src/email",
        source_files={"src/email/email_server.rb": "post '/send' do\nend\n"},
        schemas={"pb/demo.proto": "syntax = \"proto3\";\n"},
    )
    validate_egress_request(
        valid_req,
        allowed_unit_files=["src/email/email_server.rb"],
        allowed_schema_paths=["pb/demo.proto"],
    )

    # 1. Unapproved external host
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(replace(valid_req, endpoint_url="https://api.openai.com/v1/chat/completions"))

    # 2. Non-HTTPS bedrock URL
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(replace(valid_req, endpoint_url="http://bedrock-runtime.us-east-1.amazonaws.com"))

    # 3. Runtime rows / extra fields
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(replace(valid_req, extra={"runtime_rows": [{"email": "a@b.com"}]}))

    # 4. Forbidden non-source files (.env, .pem) or files outside unit.files
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(replace(valid_req, source_files={"src/email/.env": "FOO=bar"}))
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(valid_req, allowed_unit_files=["src/email/other.rb"])

    # 5. Embedded AWS secret / API token / private key / credential URI
    for bad_secret in (
        "key = 'AKIAIOSFODNN7EXAMPLE'",
        "-----BEGIN RSA PRIVATE KEY-----\nMIIE...\n-----END RSA PRIVATE KEY-----",
        "token = 'sk-1234567890abcdef1234567890abcdef'",
        "url = 'postgres://admin:supersecret@db.internal:5432/prod'",
    ):
        with pytest.raises(EgressPolicyViolation):
            validate_egress_request(replace(valid_req, source_files={"src/email/email_server.rb": bad_secret}))

    # 6. BedrockAdapter refuses unapproved egress BEFORE attempting boto3 / network
    adapter = BedrockAdapter(endpoint_url="https://unapproved.example.com")
    with pytest.raises(EgressPolicyViolation):
        adapter.complete(replace(valid_req, endpoint_url="https://unapproved.example.com"))


def test_model_assisted_falls_back_to_declared_opaque_when_endpoint_unavailable():
    class UnavailableEndpoint:
        model_name = "anthropic.claude-3-5-sonnet-20241022-v2:0"
        prompt_version = "wp29-v1"
        endpoint_url = "https://bedrock-runtime.us-east-1.amazonaws.com"

        def complete(self, request: EgressRequest):
            raise EndpointUnavailableError("bedrock unreachable")

    repo = RepoView(
        "f" * 40,
        "2026-11-28T00:00:00Z",
        {"src/email/app.rb": b"puts 'hi'\n"},
    )
    unit = UnitRef("unit://git/repo/src/email", "src/email", ("src/email/app.rb",), "email", "services", "otel-demo")
    ext = ModelAssistedExtractor(endpoint=UnavailableEndpoint())
    events = list(ext.extract(unit, ExtractContext(repo, time.monotonic() + 2.0)))
    assert len(events) == 1
    ev = events[0]
    assert ev["edge"]["opaque"] == [{"reason": "EXTERNAL_CALL"}]
    assert ev["evidence"]["source"] == "declared"
    assert ev["evidence"]["replaces"] == "unit"
    assert re.fullmatch(r"^sha256:[0-9a-f]{8,64}$", ev["evidence"]["model"]["outputHash"])
    assert prepare_event(ev)["evidence"]["weight"] == 0.50


# ---------------------------------------------------------------------------
# 5. Iteration 2 Regression Tests (Challenger Defects & Reviewer Findings)
# ---------------------------------------------------------------------------


def test_xc6_egress_blocks_password_assignments_and_runtime_rows_in_sources_and_schemas():
    base = EgressRequest(
        endpoint_url="local://bedrock-twin",
        model_name="m",
        prompt_version="wp29-v1",
        unit_urn="unit://git/r/src/email",
        source_files={"src/email/app.rb": "puts 'ok'\n"},
    )
    bad_source_payloads = (
        'password="supersecret123"',
        "password=supersecret123",
        "passwd=abc1234",
        'secret="mysecret123"',
        "token=tok_123456",
        '{"rows": [{"user_id": "u1", "amount": 99.5}]}',
        '{"records": [{"id": 1}]}',
        '{"sample_rows": [{"id": 1}]}',
        'other = 1\nrows: [{"a": 1}]',
        'const x = 1\nrow: {"user": "alice", "cc": "test"}',
        'x = 1\nsample_row: ["val1", "val2"]',
        'hdr = 1\nrecord: {"id": 42}',
        'other = 1\n  rows: [{"a": 1}]',
        'const x = 1\n  row: {"user": "alice"}',
        'const x = 1\n\trecord: {"k": "v"}',
    )
    for payload in bad_source_payloads:
        with pytest.raises(EgressPolicyViolation):
            validate_egress_request(replace(base, source_files={"src/email/app.rb": payload}))

    bad_schema_payloads = (
        '{"rows": [{"id": 1}]}',
        '{"records": [{"id": 1}]}',
        '{"sample_rows": [{"id": 1}]}',
        "password=supersecret123",
        'token="tok_123456"',
    )
    for payload in bad_schema_payloads:
        with pytest.raises(EgressPolicyViolation):
            validate_egress_request(replace(base, schemas={"data.json": payload}))

    # BedrockAdapter rejects mismatched endpoint_url
    adapter = BedrockAdapter(region="us-west-2")
    with pytest.raises(EgressPolicyViolation):
        adapter.complete(replace(base, endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com"))

    # Real otel-demo schemas/sources pass sanitize_schema_for_egress + validate_egress_request
    if OTEL_DEMO_ROOT.exists():
        proto = (OTEL_DEMO_ROOT / "pb/demo.proto").read_text()
        init_sql = sanitize_schema_for_egress("src/postgresql/init.sql", (OTEL_DEMO_ROOT / "src/postgresql/init.sql").read_text())
        email_rb = (OTEL_DEMO_ROOT / "src/email/email_server.rb").read_text()
        conf_erb = (OTEL_DEMO_ROOT / "src/email/views/confirmation.erb").read_text()
        validate_egress_request(
            replace(
                base,
                source_files={"src/email/email_server.rb": email_rb, "src/email/views/confirmation.erb": conf_erb},
                schemas={"pb/demo.proto": proto, "src/postgresql/init.sql": init_sql},
            )
        )


def test_ef_core_column_attribute_precedence_and_non_utf8_detect():
    repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {
            "pb/demo.proto": b'syntax = "proto3";\nmessage OrderResult { string invoice_id = 1; string customer_ref = 2; double total_amount = 3; }\n',
            "src/billing/Entities.cs": b"""using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;
[Table("invoices", Schema = "billing")]
public class InvoiceRecord {
    [Key]
    [Column("custom_col")]
    public required string InvoicePrimaryId { get; set; }
    [Required][Column("customer_ref_override")]
    public required string CustomerRef { get; set; }
    public required decimal TotalAmount { get; set; }
}""",
            "src/billing/Consumer.cs": b"""using Microsoft.EntityFrameworkCore;
class DB : DbContext { protected override void OnConfiguring(DbContextOptionsBuilder b) { b.UseNpgsql("x").UseSnakeCaseNamingConvention(); } }
class C {
    void Run(byte[] v) {
        var o = OrderResult.Parser.ParseFrom(v);
        var db = new DB();
        var rec = new InvoiceRecord { InvoicePrimaryId = o.InvoiceId, CustomerRef = o.CustomerRef };
        db.SaveChanges();
    }
}""",
            "src/bad/Broken.cs": b"\xff\xfe\x00\x80",
            "src/bad/Bad.csproj": b"\xff\xfe\x00\x80",
        },
        config={"repository": "r", "environment": "custom-env", "services": [{"name": "billing-sink", "path": "src/billing"}]},
    )
    detected = orm_extractor.detect(repo, ["./src/billing", "src/bad"])
    assert [u.path for u in detected] == ["src/billing"]
    events = list(orm_extractor.extract(detected[0], ExtractContext(repo, time.monotonic() + 2.0)))
    for ev in events:
        prepare_event(ev)
    writes = [ev["edge"] for ev in events if ev["edge"]["type"] == "WRITES"]
    assert len(writes) == 1
    assert writes[0]["columns"] == ["custom_col", "customer_ref_override"]
    derives_to = {el["to"] for ev in events if ev["edge"]["type"] == "DERIVES" for el in ev["edge"]["elements"]}
    assert derives_to == {"custom_col", "customer_ref_override"}


def test_go_assembly_resolves_topic_vars_and_ignores_string_literal_flags_and_negated_else_if():
    repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {
            "src/billing/main.go": b"""package main
type billingEngine struct{}
func (b *billingEngine) Process(ctx context.Context, req *pb.PlaceOrderRequest) (*pb.PlaceOrderResponse, error) {
    var fakeFlagStr = "flags.FakeStringFlag.Value(ctx, evalCtx)"
    topicName := "custom-orders"
    if !flags.EmitRawPii.Value(ctx, evalCtx) {
        span.SetAttributes(attribute.String("user.email", req.GetEmail()))
    } else if flags.DebugPii.Value(ctx, evalCtx) {
        span.SetAttributes(attribute.String("user.alt_email", req.GetEmail()))
    }
    res := &pb.OrderResult{OrderId: req.UserId}
    msg := sarama.ProducerMessage{Topic: topicName, Value: sarama.ByteEncoder(res)}
    _ = fakeFlagStr
    _ = msg
    return nil, nil
}""",
            "src/unres/main.go": b"""package main
type s struct{}
func (x *s) Process(ctx context.Context, req *pb.PlaceOrderRequest) (*pb.PlaceOrderResponse, error) {
    topicName := os.Getenv("DYNAMIC_TOPIC")
    res := &pb.OrderResult{OrderId: req.UserId}
    msg := sarama.ProducerMessage{Topic: topicName, Value: sarama.ByteEncoder(res)}
    _ = msg
    return nil, nil
}""",
        },
        config={"repository": "r", "environment": "custom-env", "services": [{"name": "billing", "path": "src/billing"}, {"name": "unres", "path": "src/unres"}]},
    )
    units = go_extractor.detect(repo, ["./src/billing", "src/unres"])
    ev_billing = list(go_extractor.extract(units[0], ExtractContext(repo, time.monotonic() + 2.0)))
    for ev in ev_billing:
        prepare_event(ev)

    flag_names = {ev["edge"]["from"]["name"] for ev in ev_billing if ev["edge"]["type"] == "CONFIGURES"}
    assert "fakeStringFlag" not in flag_names
    assert flag_names == {"emitRawPii", "debugPii"}

    produces = [ev["edge"] for ev in ev_billing if ev["edge"]["type"] == "PRODUCES"]
    assert len(produces) == 1
    assert produces[0]["to"] == {"namespace": "kafka://custom-env", "name": "custom-orders"}

    gated = {(e["to"], e["condition"]) for e in _flatten_derives_edges(ev_billing) if e["condition"] is not None}
    assert gated == {
        ("otel://custom-env/billing/span#user.email", "flag://custom-env/emitRawPii == off"),
        ("otel://custom-env/billing/span#user.alt_email", "flag://custom-env/debugPii == on"),
    }

    # Unresolvable topic variable must NOT guess "orders"
    ev_unres = list(go_extractor.extract(units[1], ExtractContext(repo, time.monotonic() + 2.0)))
    assert not any(ev["edge"]["type"] == "PRODUCES" and ev["edge"]["to"]["name"] == "orders" for ev in ev_unres)
    assert ev_unres[0]["edge"]["opaque"] == [{"reason": "OTHER"}]


def test_kotlin_and_js_ignore_string_literals_and_js_unbalanced_brace_emits_opaque():
    kt_repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {
            "src/risk/main.kt": b"""package risk
fun main() {
    val logLine = "getFeatureFlagValue(\\"fakeStringFlag\\") subscribe(\\"fake-str-topic\\")"
    val orders = OrderResult.parseFrom(bytes)
    println("id=${orders.orderId} $logLine")
    consumer.subscribe(listOf("real-risk-topic"))
}""",
        },
        config={"repository": "r", "environment": "custom-env", "services": [{"name": "risk", "path": "src/risk"}]},
    )
    kt_u = kotlin_extractor.detect(kt_repo, ["./src/risk"])[0]
    kt_ev = list(kotlin_extractor.extract(kt_u, ExtractContext(kt_repo, time.monotonic() + 2.0)))
    assert len(kt_ev) == 1
    assert kt_ev[0]["edge"]["type"] == "CONSUMES"
    assert kt_ev[0]["edge"]["from"] == {"namespace": "kafka://custom-env", "name": "real-risk-topic"}
    assert kt_ev[0]["edge"]["columns"] == ["order_id"]

    js_repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {
            "src/pay/charge.js": b"""module.exports.sendOrder = async req => {
    const s = "OpenFeature.getClient().getBooleanValue('fakeJsFlag', false)";
    const realFlag = await OpenFeature.getClient().getBooleanValue("realJsFlag", false);
    const localGuard = true;
    const { creditCardNumber: num } = req.creditCard;
    span.setAttributes({
      ...(realFlag && { 'demo.payment.card_number': num }),
      ...(localGuard && { 'demo.payment.local_copy': num }),
    });
    return { s };
};""",
            "src/broken_js/charge.js": b'function broken() { if (true) { OpenFeature.getClient().getBooleanValue("leakyFlag", false); ',
        },
        config={"repository": "r", "environment": "e", "services": [{"name": "pay", "path": "src/pay"}, {"name": "broken_js", "path": "src/broken_js"}]},
    )
    js_units = js_extractor.detect(js_repo, ["./src/broken_js", "./src/pay"])
    broken_ev = list(js_extractor.extract(js_units[0], ExtractContext(js_repo, time.monotonic() + 2.0)))
    assert len(broken_ev) == 1
    assert broken_ev[0]["edge"]["opaque"] == [{"reason": "UNPARSED_LANGUAGE"}]
    prepare_event(broken_ev[0])

    pay_ev = list(js_extractor.extract(js_units[1], ExtractContext(js_repo, time.monotonic() + 2.0)))
    for ev in pay_ev:
        prepare_event(ev)
    assert [ev["edge"]["from"]["name"] for ev in pay_ev if ev["edge"]["type"] == "CONFIGURES"] == ["realJsFlag"]
    flat = _flatten_derives_edges(pay_ev)
    assert any(e["from"] == "api://e/pay/SendOrder/request#credit_card.credit_card_number" and e["condition"] == "flag://e/realJsFlag == on" for e in flat)
    assert any(e["to"] == "otel://e/pay/span#demo.payment.local_copy" and e["condition"] is None for e in flat)


def test_model_assisted_respects_non_otel_demo_environment_and_ignores_ruby_string_literals():
    repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {
            "pb/demo.proto": b'syntax = "proto3";\npackage oteldemo;\nservice R { rpc SendReceipt(Req) returns (Empty) {} }\nmessage Empty {}\nmessage Req { string order_id = 1; }\n',
            "src/receipts/app.rb": b"""post "/send_receipt" do
  data = JSON.parse(request.body.read)
  msg_str = 'client.fetch_number_value(flag_key: "fakeStringFlag", default_value: 0)'
  current_span.add_attributes({ "demo.order.id" => data.order_id })
end""",
        },
        config={
            "repository": "r",
            "environment": "staging",
            "services": [{"name": "receipts", "path": "src/receipts", "extractors": ["model-assisted"]}],
            "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
        },
    )
    units = llm_extractor.detect(repo, ["./src/receipts"])
    assert len(units) == 1 and units[0].environment == "staging"
    events = list(llm_extractor.extract(units[0], ExtractContext(repo, time.monotonic() + 2.0)))
    assert len(events) == 1
    assert events[0]["edge"]["type"] == "DERIVES"
    assert events[0]["edge"]["from"] == {"namespace": "api://staging", "name": "receipts/SendReceipt/request"}
    assert events[0]["edge"]["to"] == {"namespace": "otel://staging", "name": "receipts/span"}
    prepare_event(events[0])


def test_detect_normalizes_dot_slash_paths_across_all_extractors():
    cfg = {
        "repository": "repo",
        "environment": "staging",
        "services": [
            {"name": "custom-go", "path": "src/g", "extractors": ["go-assembly"]},
            {"name": "custom-kt", "path": "src/k", "extractors": ["kotlin-fields"]},
            {"name": "custom-js", "path": "src/j", "extractors": ["js-service-fields"]},
            {"name": "custom-ef", "path": "src/e", "extractors": ["ef-core-orm"]},
            {"name": "custom-rb", "path": "src/r", "extractors": ["model-assisted"]},
        ],
    }
    repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {
            "src/g/main.go": b"package main\n",
            "src/k/main.kt": b"package app\n",
            "src/j/main.js": b"const x = 1;\n",
            "src/e/E.cs": b"class E {}\n",
            "src/r/app.rb": b"puts 1\n",
        },
        config=cfg,
    )
    for plugin, raw_path, expected_name in (
        (go_extractor, "./src/g/", "custom-go"),
        (kotlin_extractor, "./src/k/", "custom-kt"),
        (js_extractor, "./src/j/", "custom-js"),
        (orm_extractor, "./src/e/", "custom-ef"),
        (llm_extractor, "./src/r/", "custom-rb"),
    ):
        units = plugin.detect(repo, [raw_path])
        assert len(units) == 1
        assert units[0].name == expected_name
        assert units[0].path == raw_path.removeprefix("./").rstrip("/")


# ---------------------------------------------------------------------------
# 6. Iteration 3 Regression Tests (Challenger Iteration 2 + Auditor Edge Case)
# ---------------------------------------------------------------------------


def test_js_regex_literals_with_quotes_and_braces_do_not_drop_to_opaque():
    repo = RepoView(
        "b" * 40,
        "2026-11-29T00:00:00Z",
        {
            "src/pay/index.js": b"""module.exports.charge = async request => {
    const clean = (request.creditCard.creditCardNumber || "").replace(/"/g, "");
    const re = /["'{]/g;
    const ratio = 10 / 2;
    const { creditCardNumber: number } = request.creditCard;
    const realFlag = await OpenFeature.getClient().getBooleanValue("realJsFlagAfterRegex", false);
    span.setAttributes({ ...(realFlag && { 'demo.card': number }) });
    return { clean, re, ratio };
};""",
        },
        config={"repository": "r", "environment": "custom-env", "services": [{"name": "pay", "path": "src/pay"}]},
    )
    unit = js_extractor.detect(repo, ["src/pay"])[0]
    events = list(js_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 2.0)))
    for ev in events:
        prepare_event(ev)
    assert not any(ev["edge"].get("opaque") for ev in events)
    assert [ev["edge"]["from"]["name"] for ev in events if ev["edge"]["type"] == "CONFIGURES"] == ["realJsFlagAfterRegex"]
    flat = _flatten_derives_edges(events)
    assert any(
        e["from"] == "api://custom-env/pay/Charge/request#credit_card.credit_card_number"
        and e["to"] == "otel://custom-env/pay/span#demo.card"
        and e["condition"] == "flag://custom-env/realJsFlagAfterRegex == on"
        for e in flat
    )


def test_ruby_heredoc_percent_q_interp_brace_and_bare_erb_locals():
    repo = RepoView(
        "b" * 40,
        "2026-11-29T00:00:00Z",
        {
            "pb/demo.proto": b"""syntax = "proto3";
package oteldemo;
service Receipts { rpc SendAlert(Req) returns (Empty) {} }
message Empty {}
message Req { string order_id = 1; string email = 2; }
""",
            "src/receipts/app.rb": b"""post "/send_alert" do
  payload = JSON.parse(request.body.read)
  doc1 = <<~RUBY
    client.fetch_boolean_value(flag_key: "fakeHeredocFlag1", default_value: false)
  RUBY
  doc2 = <<-EOF
    client.fetch_boolean_value(flag_key: "fakeHeredocFlag2", default_value: false)
  EOF
  doc3 = <<RAW
    client.fetch_boolean_value(flag_key: "fakeHeredocFlag3", default_value: false)
RAW
  pct = %q{client.fetch_boolean_value(flag_key: "fakePercentQFlag", default_value: false)}
  pct_i = %Q[client.fetch_boolean_value(flag_key: "fakePercentBigQFlag", default_value: false)]
  s = "hello #{"}"} client.fetch_boolean_value(flag_key: 'fakeInterpBraceFlag', default_value: false)"
  real_flag = client.fetch_boolean_value(flag_key: "realRubyFlag2", default_value: false)
  erb(:alert, locals: { alert: payload })
end""",
            "src/receipts/views/alert.erb": b"""<p><%= alert.order_id %></p>
<p><%= alert.ghost_field %></p>""",
        },
        config={
            "repository": "r",
            "environment": "staging",
            "services": [{"name": "receipts", "path": "src/receipts", "extractors": ["model-assisted"]}],
            "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
        },
    )
    unit = llm_extractor.detect(repo, ["src/receipts"])[0]
    ext = ModelAssistedExtractor()
    events = list(ext.extract(unit, ExtractContext(repo, time.monotonic() + 2.0)))
    for ev in events:
        prepare_event(ev)

    config_flags = {ev["edge"]["from"]["name"] for ev in events if ev["edge"]["type"] == "CONFIGURES"}
    assert config_flags == {"realRubyFlag2"}

    flat = _flatten_derives_edges(events)
    assert any(
        e["from"] == "api://staging/receipts/SendAlert/request#order_id"
        and e["to"] == "svc://staging/receipts#order_id"
        for e in flat
    )
    assert not any("ghost_field" in e["from"] for e in flat)
    assert ext.last_report is not None
    assert any("ghost_field" in r.reason for r in ext.last_report.rejected)


def test_ef_core_verbatim_strings_char_literals_and_bracketed_attributes_across_entities():
    repo = RepoView(
        "b" * 40,
        "2026-11-29T00:00:00Z",
        {
            "pb/demo.proto": b'syntax = "proto3";\nmessage OrderResult { string order_id = 1; string customer_ref = 2; }\n',
            "src/billing/Entities.cs": b"""using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;
[Table("first_table", Schema = "billing")]
public class FirstEntity {
    public string DirPath { get; set; } = @"C:\\dir\\";
    public string InterpDir { get; set; } = $@"C:\\sub\\";
    public char BraceChar { get; set; } = '}';
    [Column("first_order_col")]
    [Display(Name = "x[0]")]
    public required string OrderId { get; set; }
}
[Table("second_table", Schema = "billing")]
public class SecondEntity {
    [Column("second_order_col")]
    public required string OrderId { get; set; }
    [Column("second_cust_col")]
    public required string CustomerRef { get; set; }
}""",
            "src/billing/Consumer.cs": b"""using Microsoft.EntityFrameworkCore;
class DB : DbContext { protected override void OnConfiguring(DbContextOptionsBuilder b) { b.UseNpgsql("x").UseSnakeCaseNamingConvention(); } }
class C {
    void Run(byte[] v) {
        var o = OrderResult.Parser.ParseFrom(v);
        var db = new DB();
        var a = new FirstEntity { OrderId = o.OrderId };
        var b = new SecondEntity { OrderId = o.OrderId, CustomerRef = o.CustomerRef };
        db.SaveChanges();
    }
}""",
        },
        config={"repository": "r", "environment": "custom-env", "services": [{"name": "billing", "path": "src/billing"}]},
    )
    unit = orm_extractor.detect(repo, ["src/billing"])[0]
    events = list(orm_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 2.0)))
    for ev in events:
        prepare_event(ev)

    writes_by_table = {
        ev["edge"]["to"]["name"].split(".")[-1]: sorted(ev["edge"]["columns"])
        for ev in events
        if ev["edge"]["type"] == "WRITES"
    }
    assert writes_by_table == {
        "first_table": ["first_order_col"],
        "second_table": ["second_cust_col", "second_order_col"],
    }

    derives_by_table = {}
    for ev in events:
        if ev["edge"]["type"] == "DERIVES":
            tname = ev["edge"]["to"]["name"].split(".")[-1]
            derives_by_table.setdefault(tname, set()).update(el["to"] for el in ev["edge"]["elements"])
    assert derives_by_table == {
        "first_table": {"first_order_col"},
        "second_table": {"second_order_col", "second_cust_col"},
    }


def test_kotlin_escaped_dollar_interp_and_nested_string_braces_in_interp():
    repo = RepoView(
        "b" * 40,
        "2026-11-29T00:00:00Z",
        {
            "pb/demo.proto": b'syntax = "proto3";\nmessage OrderResult { string order_id = 1; string customer_ref = 2; }\n',
            "src/risk/main.kt": b"""package risk
fun main() {
    val orders = OrderResult.parseFrom(bytes)
    val escInterp = "literal \\${orders.customerRef}"
    val map = mapOf("}" to "ok")
    val s = "x=${map["}"]} id=${orders.orderId} getBooleanValue(\\"fakeAfterMapBrace\\", false)"
    val realFlag = getBooleanValue("realKotlinFlag", false)
    consumer.subscribe(listOf("risk-orders"))
}""",
        },
        config={
            "repository": "r",
            "environment": "custom-env",
            "services": [{"name": "risk", "path": "src/risk"}],
            "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
        },
    )
    unit = kotlin_extractor.detect(repo, ["src/risk"])[0]
    events = list(kotlin_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 2.0)))
    for ev in events:
        prepare_event(ev)

    assert not any(ev["edge"].get("opaque") for ev in events)
    consumes = [ev["edge"] for ev in events if ev["edge"]["type"] == "CONSUMES"]
    assert len(consumes) == 1
    assert consumes[0]["columns"] == ["order_id"]
    flags = {ev["edge"]["from"]["name"] for ev in events if ev["edge"]["type"] == "CONFIGURES"}
    assert flags == {"realKotlinFlag"}
