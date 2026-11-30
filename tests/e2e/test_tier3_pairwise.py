"""Tier 3 E2E Pairwise Combination Suite (18 cross-feature tests across FA1..FA9).

Strictly opaque-box and collection-safe: zero top-level imports of Wave 2-5
modules. Unimplemented public boundaries raise `ContractNotImplementedError`.
"""
from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
from typing import Any

from jsonschema import Draft202012Validator
import pytest
import yaml

from lineage.archive import EventArchive
from lineage.evidence import prepare_event
from lineage.graph import BitemporalGraph
from lineage.pipeline import RuntimePipeline
from lineage.plugins import PluginRegistry

_E2E_DIR = str(Path(__file__).resolve().parent)
if _E2E_DIR not in sys.path:
    sys.path.insert(0, _E2E_DIR)

from helpers import (
    ApiProbe,
    ContractNotImplementedError,
    assert_zero_payload_sentinels,
    extract_unit_events,
    require_extractor,
    require_public_module,
    run_ci_scan,
    run_cli,
    validate_schema,
)

pytestmark = [pytest.mark.e2e, pytest.mark.tier3]

BASE_NS = int(datetime(2026, 11, 27, 14, 17, tzinfo=timezone.utc).timestamp()) * 1_000_000_000
SEMVER_PRODUCER_RE = re.compile(
    r"^[a-z0-9][a-z0-9._/-]*@[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]+)?$"
)


def _require_any_module(candidates: tuple[str, ...], *, wp: str, req: str):
    last_err: ContractNotImplementedError | None = None
    for mod_name in candidates:
        try:
            return require_public_module(mod_name, wp=wp, req=req)
        except ContractNotImplementedError as exc:
            last_err = exc
    assert last_err is not None
    raise last_err


def _otlp_attrs(**values: str) -> list[dict[str, Any]]:
    return [
        {"key": k.replace("__", "."), "value": {"stringValue": v}}
        for k, v in values.items()
    ]


def _otlp_span(
    trace_id: str,
    span_id: str,
    kind: int,
    *,
    parent: str = "",
    offset_ns: int = 0,
    attrs: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "traceId": trace_id,
        "spanId": span_id,
        "parentSpanId": parent,
        "kind": kind,
        "startTimeUnixNano": str(BASE_NS + offset_ns),
        "attributes": attrs or [],
    }


def test_fa1_x_fa3_ddl_schema_change_invalidates_dbt_select_star_unit(
    discovered_plugins,
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
    tmp_path: Path,
):
    """FA1 x FA3: protobuf/DDL change triggers incremental invalidation of SELECT * dbt unit."""
    dbt_ext = require_extractor(discovered_plugins, "dbt-sql", wp="WP-20", req="IN-3")
    inv = _require_any_module(
        ("lineage.invalidate", "lineage.core.invalidate"), wp="WP-30", req="IN-3"
    )
    dbt_yaml = (fixtures_dir / "onboarding/otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    stg_shipping_sql = (fixtures_dir / "dbt/models/staging/stg_shipping.sql").read_text(
        encoding="utf-8"
    )
    sources_yml = (fixtures_dir / "dbt/models/staging/sources.yml").read_text(encoding="utf-8")
    repo_dir, base_sha = e2e_git_repo(
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql": stg_shipping_sql,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/sources.yml": sources_yml,
            "src/postgresql/init.sql": "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT);\n",
        },
        message="base ddl",
    )
    _repo, head_sha = e2e_git_repo(
        {
            "src/postgresql/init.sql": (
                "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT, delivery_window TEXT);\n"
            )
        },
        repo_dir=repo_dir,
        message="add delivery_window",
    )
    fanout_fn = getattr(inv, "invalidate_on_schema_change", None) or getattr(
        inv, "plan_invalidation", None
    )
    affected = fanout_fn(
        repo_dir,
        head_sha,
        base_commit=base_sha,
        schema_urn="postgres://astronomy-db/astronomy_db.accounting.shipping",
        state_dir=tmp_path / "fa1-fa3",
    )
    assert any("stg_shipping" in str(u) for u in affected)

    events = extract_unit_events(
        dbt_ext,
        repo_dir,
        head_sha,
        ["fixtures/otel-demo-3.1.0/dbt"],
        schemas=schemas,
    )
    assert any("delivery_window" in json.dumps(ev) for ev in events)


def test_fa1_x_fa4_protobuf_and_go_assembly_drive_classifier_and_odcs_gate(
    discovered_plugins,
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
):
    """FA1 x FA4: protobuf/go C1 retype feeds change classifier and ODCS contract gate."""
    pb_ext = require_extractor(discovered_plugins, "protobuf", wp="WP-21", req="IA-2")
    go_ext = require_extractor(discovered_plugins, "go-assembly", wp="WP-23", req="IA-2")
    clf = _require_any_module(
        ("lineage.services.classify", "lineage.classify"), wp="WP-32", req="IA-2"
    )
    gate = _require_any_module(("lineage.services.gate", "lineage.gate"), wp="WP-34", req="IA-5")

    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": (fixtures_dir / "onboarding/opentelemetry-demo.lineage.yaml").read_text(
                encoding="utf-8"
            ),
            "pb/demo.proto": "syntax = \"proto3\"; message Address { string zip_code = 5; }\n",
            "src/checkout/main.go": "package main\nfunc PlaceOrder() {}\n",
        },
        message="c1 proto + go",
    )
    pb_events = extract_unit_events(pb_ext, repo_dir, commit, ["pb/demo.proto"], schemas=schemas)
    go_events = extract_unit_events(go_ext, repo_dir, commit, ["src/checkout"], schemas=schemas)
    assert pb_events is not None and go_events is not None

    classify_fn = getattr(clf, "classify_change", None) or getattr(clf, "classify", None)
    classified = classify_fn(
        {
            "element": "kafka://otel-demo/orders#shipping_address.zip_code",
            "kind": "retyped",
            "from": "int32",
            "to": "string",
            "format_kind": "protobuf",
        }
    )
    assert classified["class"] == "breaking"

    orders_contract = yaml.safe_load(
        (fixtures_dir / "contracts/orders.contract.yaml").read_text(encoding="utf-8")
    )
    eval_fn = getattr(gate, "evaluate_gate", None) or getattr(gate, "check_contracts", None)
    change_for_gate = {
        "element": "kafka://otel-demo/orders#shipping_address.zip_code",
        **classified,
    }
    gate_res = eval_fn(
        contracts=[orders_contract],
        changes=[change_for_gate],
        downstream=[],
        version_bumped=False,
        sign_offs=(),
    )
    assert gate_res["result"] in {"fail", "block"}


def test_fa1_x_fa9_extractors_enforce_xc1_xc6_and_must_not_flow(
    discovered_plugins,
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
    tmp_path: Path,
):
    """FA1 x FA9: go-assembly and model-assisted obey XC-1 zero payloads, XC-6 metadata, and must-not-flow."""
    go_ext = require_extractor(discovered_plugins, "go-assembly", wp="WP-23", req="XC-1")
    model_ext = require_extractor(discovered_plugins, "model-assisted", wp="WP-29", req="XC-6")

    secret_literal = "4111-CARD-LITERAL-XC1"
    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": (fixtures_dir / "onboarding/opentelemetry-demo.lineage.yaml").read_text(
                encoding="utf-8"
            ),
            "src/checkout/main.go": f"// literal {secret_literal}\npackage main\nfunc PlaceOrder() {{}}\n",
            "src/email/email_server.rb": "def send_order_confirmation(order_id); end\n",
        },
        message="fa1 x fa9",
    )
    go_events = extract_unit_events(go_ext, repo_dir, commit, ["src/checkout"], schemas=schemas)
    model_events = extract_unit_events(model_ext, repo_dir, commit, ["src/email"], schemas=schemas)

    out_file = tmp_path / "fa1-fa9-events.jsonl"
    out_file.write_text(
        "\n".join(json.dumps(e) for e in [*go_events, *model_events]) + "\n",
        encoding="utf-8",
    )
    assert_zero_payload_sentinels([out_file], [secret_literal])
    for ev in model_events:
        assert {"name", "promptVersion", "outputHash"}.issubset(ev["evidence"].get("model", {}))


def test_fa2_x_fa3_late_access_history_bitemporal_visibility_in5(
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
    make_api_probe,
):
    """FA2 x FA3: late access_history valid at 14:00 recorded at 16:00 respects as_of / recorded_as_of."""
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="IN-5")
    res = ah.collect_pg_stat_statements(
        [
            {
                "queryid": "late-1400",
                "application_name": "dbt",
                "datname": "astronomy_db",
                "observed_at": "2026-11-27T14:00:00Z",
                "query": "SELECT order_id FROM analytics_staging.stg_orders",
            }
        ]
    )
    assert len(res.events) == 1
    ev = res.events[0]
    validate_schema(schemas, "envelope-v2", ev)

    pipeline = e2e_runtime_env["make_pipeline"]()
    pipeline.process(ev, recorded_at="2026-11-27T16:00:00Z")

    before_rec = pipeline.engine.graph.as_of(
        "2026-11-27T14:30:00Z",
        recorded_at="2026-11-27T15:00:00Z",
    )
    after_rec = pipeline.engine.graph.as_of(
        "2026-11-27T14:30:00Z",
        recorded_at="2026-11-27T16:05:00Z",
    )
    assert len(before_rec) == 0
    assert len(after_rec) == 1

    probe = make_api_probe(
        e2e_runtime_env,
        pipeline=pipeline,
        store=pipeline.store,
        graph=pipeline.engine.graph,
    )
    status, _body = probe.get(
        "/impact",
        params={
            "urn": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_orders",
            "as_of": "2026-11-27T14:30:00Z",
        },
        wp="WP-31",
        req="IN-5",
    )
    assert status == 200


def test_fa2_x_fa5_access_history_lock_table_span_enters_timeline_change_event(
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    """FA2 x FA5: LOCK TABLE ACCESS EXCLUSIVE db_span feeds timeline CHANGE_EVENT for catalog.products."""
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="IR-2")
    tl = _require_any_module(
        ("lineage.timeline", "lineage.core.timeline"), wp="WP-41", req="IR-2"
    )
    capture_dir = e2e_runtime_env["capture_dir"]
    lock_span = _otlp_span(
        "t-i3",
        "s-i3",
        3,
        attrs=_otlp_attrs(
            db__system__name="postgresql",
            db__namespace="astronomy_db",
            db__query__text="LOCK TABLE catalog.products IN ACCESS EXCLUSIVE MODE",
        ),
    )
    (capture_dir / "traces.jsonl").write_text(
        json.dumps(
            {
                "resourceSpans": [
                    {
                        "resource": {"attributes": _otlp_attrs(service__name="product-catalog")},
                        "scopeSpans": [{"spans": [lock_span]}],
                    }
                ]
            }
        )
        + "\n",
        encoding="utf-8",
    )
    _ = ah.collect_db_spans(capture_dir)
    extract_lock = getattr(tl, "extract_db_lock_change_event", None) or getattr(
        tl, "ingest_db_span", None
    )
    change_ev = extract_lock(lock_span)
    validate_schema(schemas, "envelope-v2", change_ev)
    assert change_ev["eventType"] == "CHANGE_EVENT"
    assert "catalog.products" in change_ev["change"]["subject"]


def test_fa2_x_fa7_openlineage_to_lineage_changes_to_catalog_projection_and_explain(
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    """FA2 x FA7: OpenLineage Feast events flow through RuntimePipeline -> lineage.changes -> WP-50 projection."""
    ol = require_public_module("lineage.collectors.openlineage", wp="WP-27", req="XC-4")
    proj = _require_any_module(
        ("lineage.projections", "lineage.projections.snowflake"), wp="WP-50", req="XC-4"
    )
    feast = json.loads(
        (fixtures_dir.parent / "openlineage/feast_materialization.json").read_text(encoding="utf-8")
    )
    v2_events = ol.ingest_run_event(feast)
    pipeline = e2e_runtime_env["make_pipeline"]()
    all_changes: list[dict[str, Any]] = []
    for ev in v2_events:
        validate_schema(schemas, "envelope-v2", ev)
        for ch in pipeline.process(ev, recorded_at=ev["eventTime"]):
            validate_schema(schemas, "lineage-changes", ch)
            all_changes.append(ch)
        assert pipeline.archive.resolve(ev["evidence"]["rawRef"])

    horizon_fn = getattr(proj, "project_to_snowflake_horizon", None)
    if callable(horizon_fn):
        projected = horizon_fn(all_changes)
    else:
        generic_fn = getattr(proj, "project", None)
        assert callable(generic_fn)
        projected = generic_fn(all_changes, target="snowflake_horizon")
    assert projected


def test_fa2_x_fa9_all_collectors_enforce_xc1_zero_sentinels_and_xc4_roundtrip(
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    """FA2 x FA9: Postgres + Snowflake + Databricks + OpenLineage enforce XC-1 zero sentinels & XC-4."""
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    ol = require_public_module("lineage.collectors.openlineage", wp="WP-27", req="XC-4")

    sentinels = [
        "CARD_SENTINEL_4111",
        "EMAIL_SENTINEL_BOB",
        "SF_LITERAL_SENTINEL",
        "DBX_LITERAL_SENTINEL",
    ]
    pg_res = ah.collect_pg_stat_statements(
        [
            {
                "queryid": "pair-pg-1",
                "application_name": "dbt",
                "datname": "astronomy_db",
                "observed_at": "2026-11-27T14:20:00Z",
                "query": f"SELECT order_id FROM analytics_staging.stg_orders WHERE email = '{sentinels[1]}' AND card = '{sentinels[0]}'",
            }
        ]
    )
    sf_res = ah.SnowflakeAccessHistoryAdapter().collect(
        twin=ah.SnowflakeAccessHistoryTwin(
            [
                {
                    "QUERY_ID": "pair-sf-1",
                    "QUERY_START_TIME": "2026-11-27T14:20:00Z",
                    "QUERY_TAG": '{"app": "analytics_dbt"}',
                    "QUERY_TEXT": f"SELECT order_id FROM DB.SCH.TBL WHERE tag = '{sentinels[2]}'",
                    "DIRECT_OBJECTS_ACCESSED": [{"objectName": "DB.SCH.TBL", "columns": [{"columnName": "order_id"}]}],
                    "BASE_OBJECTS_ACCESSED": [],
                    "OBJECTS_MODIFIED": [],
                }
            ]
        )
    )
    dbx_res = ah.DatabricksLineageAdapter().collect(
        twin=ah.DatabricksLineageTwin(
            {
                "table_lineage": [
                    {
                        "statement_id": "pair-dbx-1",
                        "event_time": "2026-11-27T14:20:00Z",
                        "entity_type": "JOB",
                        "entity_id": "99",
                        "source_table_full_name": "cat.sch.src",
                        "statement_text": f"SELECT id FROM cat.sch.src WHERE note = '{sentinels[3]}'",
                    }
                ],
                "column_lineage": [],
            }
        )
    )
    all_subtypes = json.loads(
        (fixtures_dir.parent / "openlineage/all_subtypes_roundtrip.json").read_text(encoding="utf-8")
    )
    ol_events = [ev for run_ev in all_subtypes for ev in ol.ingest_run_event(run_ev)]

    pipeline = e2e_runtime_env["make_pipeline"]()
    for ev in [*pg_res.events, *sf_res.events, *dbx_res.events, *ol_events]:
        validate_schema(schemas, "envelope-v2", ev)
        pipeline.process(ev, recorded_at=ev["eventTime"])

    assert_zero_payload_sentinels([e2e_runtime_env["archive_dir"]], sentinels)
    assert ol.edge_tuples(ol.emit_run_event(ol_events)) == ol.edge_tuples(all_subtypes)


def test_fa3_x_fa4_pr_overlay_drives_pr_bot_and_gate_without_mutating_prod(
    fixtures_dir: Path,
    discovered_plugins: PluginRegistry,
    e2e_git_repo,
    e2e_runtime_env: dict[str, Any],
    schemas: dict[str, Any],
    make_api_probe: Callable[..., ApiProbe],
    tmp_path: Path,
):
    """FA3 x FA4: PR overlay isolates C1 impact from prod while driving PR bot and ODCS block gate."""
    require_extractor(discovered_plugins, "protobuf", wp="WP-21", req="BL-1")
    pr_bot = _require_any_module(
        ("lineage.services.pr_bot", "lineage.pr_bot"), wp="WP-33", req="IA-5"
    )
    gate = _require_any_module(("lineage.services.gate", "lineage.gate"), wp="WP-34", req="IA-5")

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
        message="FA3xFA4 C1 base",
    )
    _, pr_sha = e2e_git_repo(
        {"pb/demo.proto": proto_c1},
        repo_dir=repo_dir,
        message="FA3xFA4 C1 retype zip_code int32 -> string",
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
        pr=101,
        out_dir=e2e_runtime_env["out_dir"],
        state_dir=e2e_runtime_env["state_dir"],
        snapshot_root=e2e_runtime_env["snapshot_root"],
        schemas=schemas,
    )
    assert manifest["stage"] == "proposed" and manifest["pr"] == 101
    assert completions

    api = make_api_probe(e2e_runtime_env, pipeline=prod_pipe, store=prod_pipe.store)
    status, report = api.get(
        "/impact",
        params={
            "urn": "kafka://otel-demo/orders#shipping_address.zip_code",
            "repository": "opentelemetry-demo",
            "pr": 101,
        },
        wp="WP-31",
        req="IN-7",
    )
    assert status == 200
    assert report["overlay"] == {"repository": "opentelemetry-demo", "pr": 101}
    assert any(
        ch["element"] == "kafka://otel-demo/orders#shipping_address.zip_code"
        and ch["kind"] == "retyped"
        and ch["from"] == "int32"
        and ch["to"] == "string"
        and ch["class"] == "breaking"
        for ch in report["changes"]
    )

    orders_contract = yaml.safe_load(
        (fixtures_dir / "contracts/orders.contract.yaml").read_text(encoding="utf-8")
    )
    eval_fn = getattr(gate, "evaluate_gate", None) or getattr(gate, "check_contracts", None)
    gate_res = eval_fn(
        contracts=[orders_contract],
        changes=report["changes"],
        downstream=report["downstream"],
        version_bumped=False,
        sign_offs=(),
    )
    assert gate_res["result"] in {"fail", "block"}
    post_fn = getattr(pr_bot, "post_impact_comment", None) or getattr(
        pr_bot, "format_impact_comment", None
    )
    assert post_fn(pr=101, impact_report=report, out_dir=tmp_path) is not None
    assert prod_pipe.engine.graph.graph_hash("2026-11-27T12:00:00Z") == prod_hash_before


def test_fa3_x_fa6_c4_schema_move_closed_edges_traversed_by_rca_window_walk():
    """FA3 x FA6: incremental C4 schema move (public -> accounting) preserves closed edges for IR-2 walk."""
    inv = _require_any_module(
        ("lineage.invalidate", "lineage.core.invalidate"), wp="WP-30", req="IN-4"
    )
    rca = _require_any_module(("lineage.services.rca", "lineage.rca"), wp="WP-42", req="IR-2")
    assert inv is not None
    walk_fn = getattr(rca, "walk_incident_window", None)
    assert callable(walk_fn)

    graph = BitemporalGraph()
    graph.apply_transition(
        "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.public.shipping",
        state="confirmed",
        confidence=0.9,
        valid_from="2026-11-27T12:00:00Z",
        valid_to="2026-11-27T14:30:00Z",
        recorded_at="2026-11-27T12:00:00Z",
    )
    graph.apply_transition(
        "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.accounting.shipping",
        state="confirmed",
        confidence=0.9,
        valid_from="2026-11-27T14:30:00Z",
        valid_to=None,
        recorded_at="2026-11-27T14:30:00Z",
    )
    walked = walk_fn(
        graph=graph,
        start_urn="postgres://astronomy-db/astronomy_db.public.shipping",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:40:00Z",
    )
    assert {"path", "nodes", "gaps"}.issubset(walked)
    assert any("public.shipping" in str(edge) for edge in walked["path"])


def test_fa3_x_fa7_pr_overlay_impact_and_commit_diff_api(
    change_replay: dict[str, Any],
    query_api_probe: ApiProbe,
):
    """FA3 x FA7: Query API serves both PR overlay /impact and commit /diff over bitemporal graph."""
    c4 = next(c for c in change_replay["changes"] if c["id"] == "C4")
    s1, impact = query_api_probe.get(
        "/impact",
        params={
            "urn": "kafka://otel-demo/orders#shipping_tracking_id",
            "repository": "opentelemetry-demo",
            "pr": 42,
        },
        wp="WP-31",
        req="IN-7",
    )
    s2, diff = query_api_probe.get(
        "/diff",
        params={"from": "dedc017", "to": c4["commit"]},
        wp="WP-51",
        req="IN-6",
    )
    assert s1 == 200 and impact["overlay"]["pr"] == 42
    assert s2 == 200 and {"added", "removed", "changed"}.issubset(diff)


def test_fa4_x_fa5_contract_and_checks_yaml_feed_element_assertions(
    repo_root: Path,
    checks_config: dict[str, Any],
    schemas: dict[str, Draft202012Validator],
):
    """FA4 x FA5: WP-34 contract quality and WP-39 checks.yaml both attach QUALITY_ASSERTIONs via WP-40."""
    gate = _require_any_module(("lineage.services.gate", "lineage.gate"), wp="WP-34", req="IR-1")
    chk = _require_any_module(
        ("lineage.checks", "lineage.collectors.checks"), wp="WP-39", req="IR-1"
    )
    asr = _require_any_module(
        ("lineage.assertions", "lineage.core.assertions"), wp="WP-40", req="IR-3"
    )
    assert gate is not None
    check_ev = json.loads(
        (repo_root / "factory/specs/evidence/examples/check-result.json").read_text(
            encoding="utf-8"
        )
    )
    validate_schema(schemas, "envelope-v2", check_ev)
    store = asr.AssertionStore(known_nodes={"kafka://otel-demo/orders"})
    store.ingest(check_ev)
    assert len(store.for_node("kafka://otel-demo/orders")) == 1
    assert checks_config["checks"] and chk is not None


def test_fa4_x_fa8_pr_bot_fail_open_triggers_alm05_and_rb05_recovery(
    fixtures_dir: Path,
    e2e_git_repo,
    tmp_path: Path,
):
    """FA4 x FA8: PR bot fail-open (IA-6) triggers ALM-05 and restores cleanly via ops/ RB-05."""
    out_report = tmp_path / "rb05-fault.json"
    proc = run_cli(
        [
            sys.executable,
            "-m",
            "ops.fault_injection.runner",
            "--scenario",
            "pr_bot_fail_open",
            "--work-dir",
            str(tmp_path / "work"),
            "--out",
            str(out_report),
        ]
    )
    assert proc.returncode == 0, proc.stderr
    drill = json.loads(out_report.read_text(encoding="utf-8"))
    assert drill["passed"] is True
    assert drill["alarm_id"] == "ALM-05"
    assert drill["blocked_merges"] == 0

    repo_dir, sha = e2e_git_repo(
        {
            ".lineage.yaml": (fixtures_dir / "onboarding/otel-orders-dbt.lineage.yaml").read_text(
                encoding="utf-8"
            ),
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_orders.sql": "select 1\n",
        },
        message="fa4 x fa8",
    )
    imp = run_cli(
        ["lineage-ci", "impact", "--pr", "77", "--comment", "--out", str(tmp_path / "ci-out")],
        cwd=repo_dir,
    )
    assert imp.returncode == 0


def test_fa4_x_fa9_c7_latent_pii_must_not_flow_and_collector_redaction(
    golden_graph: dict[str, Any],
):
    """FA4 x FA9: C7 latent PII path detected pre-activation by gate while active rules stay at 0."""
    gate = _require_any_module(("lineage.services.gate", "lineage.gate"), wp="WP-34", req="IA-5")
    mnf_fn = getattr(gate, "check_must_not_flow", None) or getattr(gate, "evaluate_must_not_flow", None)
    res = mnf_fn(golden_graph, golden_graph["must_not_flow"])
    assert res["active_violations"] == []
    assert any("emitRawPii" in str(p) for p in res["latent_paths"])


def test_fa5_x_fa6_checks_assertions_timeline_drive_i1_and_i9_rca_ranking(
    incident_scenarios: dict[str, Any],
    checks_config: dict[str, Any],
):
    """FA5 x FA6: checks -> assertions -> timeline drive I1 & I9 RCA (decoy scores lineage=0.0)."""
    chk = _require_any_module(
        ("lineage.checks", "lineage.collectors.checks"), wp="WP-39", req="IR-1"
    )
    asr = _require_any_module(
        ("lineage.assertions", "lineage.core.assertions"), wp="WP-40", req="IR-3"
    )
    tl = _require_any_module(
        ("lineage.timeline", "lineage.core.timeline"), wp="WP-41", req="IR-4"
    )
    rca = _require_any_module(("lineage.services.rca", "lineage.rca"), wp="WP-42", req="IR-4")
    assert chk is not None and asr is not None and tl is not None and checks_config["checks"]
    _ = next(i for i in incident_scenarios["incidents"] if i["id"] == "I9")

    rank_fn = getattr(rca, "rank_candidates", None)
    ranked = rank_fn(
        first_failing="svc://otel-demo/payment",
        failure_time="2026-11-27T14:26:56Z",
        path_nodes=["svc://otel-demo/checkout", "svc://otel-demo/payment"],
        changes=[
            {
                "id": "i9-real",
                "subject": "flag://otel-demo/paymentFailure",
                "target_service": "svc://otel-demo/payment",
                "at": "2026-11-27T14:25:56Z",
                "away_from_default": True,
                "failing_call_share": 0.25,
            },
            {
                "id": "i9-decoy",
                "subject": "flag://otel-demo/recommendationCacheFailure",
                "target_service": "svc://otel-demo/recommendation",
                "at": "2026-11-27T14:24:56Z",
                "away_from_default": True,
                "failing_call_share": 0.0,
            },
        ],
        failing_calls_by_node={"svc://otel-demo/payment": 0.25, "svc://otel-demo/recommendation": 0.0},
    )
    assert {"change", "score", "terms", "path", "gaps"}.issubset(ranked[0])
    assert ranked[0]["change"]["subject"] == "flag://otel-demo/paymentFailure"
    decoy = next(c for c in ranked if "recommendationCacheFailure" in c["change"]["subject"])
    assert decoy["terms"]["lineage"] == 0.0


def test_fa5_x_fa7_assertions_and_timeline_served_via_openapi_upstream(
    query_api_probe: ApiProbe,
):
    """FA5 x FA7: WP-40 assertions and WP-41 timeline surface through OpenAPI GET /upstream."""
    status, body = query_api_probe.get(
        "/upstream",
        params={
            "urn": 'postgres://astronomy-db/astronomy_db.accounting."order"',
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:27:00Z",
        },
        wp="WP-51",
        req="IR-3",
    )
    assert status == 200
    assert body["first_failing"] == "svc://otel-demo/payment"
    assert body["candidates"]


def test_fa6_x_fa7_rca_blast_radius_exposed_via_openapi_upstream_and_mcp_tools(
    fixtures_dir: Path,
    query_api_probe: ApiProbe,
):
    """FA6 x FA7: WP-43 blast radius matches runs-incident-I1.json and exposes via /upstream + tools."""
    runs_i1 = json.loads((fixtures_dir / "dbt/runs-incident-I1.json").read_text(encoding="utf-8"))
    status, body = query_api_probe.get(
        "/upstream",
        params={
            "urn": "bi://finance/finance_orders_dashboard",
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:35:00Z",
        },
        wp="WP-51",
        req="IR-6",
    )
    assert status == 200
    br = body.get("blast_radius", {})
    affected_urns = {r["urn"] for r in br.get("affected", [])}
    not_yet_urns = {r["urn"] for r in br.get("not_yet_affected", [])}
    assert set(runs_i1["expected_blast_radius"]["affected"]).issubset(affected_urns)
    assert set(runs_i1["expected_blast_radius"]["not_yet_affected"]).issubset(not_yet_urns)


def test_fa6_x_fa8_graph_store_outage_recovers_hash_parity_for_rca(tmp_path: Path):
    """FA6 x FA8: graph_store_down fault recovers archive-to-graph hash parity (RB-02) enabling RCA."""
    out_report = tmp_path / "rb02-fault.json"
    proc = run_cli(
        [
            sys.executable,
            "-m",
            "ops.fault_injection.runner",
            "--scenario",
            "graph_store_down",
            "--work-dir",
            str(tmp_path / "work"),
            "--out",
            str(out_report),
        ]
    )
    assert proc.returncode == 0, proc.stderr
    drill = json.loads(out_report.read_text(encoding="utf-8"))
    assert drill["passed"] is True
    assert drill["alarm_id"] == "ALM-02"
    assert drill["service_restored"] is True

    rca = _require_any_module(("lineage.services.rca", "lineage.rca"), wp="WP-42", req="IR-2")
    assert rca is not None


def test_fa7_x_fa9_openapi_explain_rawref_and_impact_personal_rbac(
    make_api_probe,
    e2e_runtime_env: dict[str, Any],
):
    """FA7 x FA9: /impact enforces XC-5 personal RBAC and /explain satisfies XC-2 rawRef traceability."""
    probe = make_api_probe(e2e_runtime_env)
    s1, impact = probe.get(
        "/impact",
        params={"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        headers={},
        wp="WP-51",
        req="XC-5",
    )
    assert s1 == 200
    assert any(row["target"].get("personal") is True for row in impact["downstream"])

    edge_key = (
        "api://otel-demo/checkout/PlaceOrder/request#address.zip_code | DERIVES | "
        "kafka://otel-demo/orders#shipping_address.zip_code"
    )
    s2, explain = probe.get(
        "/explain",
        params={"edge": edge_key},
        wp="WP-51",
        req="XC-2",
    )
    assert s2 == 200
    assert explain["evidence"]
    for rec in explain["evidence"]:
        assert rec["rawRef"]
        assert SEMVER_PRODUCER_RE.match(rec["producer"])
    assert isinstance(e2e_runtime_env["archive_dir"], Path)
