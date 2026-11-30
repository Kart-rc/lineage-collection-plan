"""Tier 2 opaque-box E2E tests: boundary, corner-case, and negative/error tests.

Covers 54 tests (6 per Feature Area across FA1..FA9) strictly derived from
`factory/specs/`, `factory/parameters.yaml`, and `fixtures/otel-demo-3.1.0/`.

Zero top-level imports of Wave 2-5 modules; all Wave 2-5 public boundaries are
probed lazily inside test functions via `helpers.py` and fail explicitly with
`ContractNotImplementedError` when absent or unimplemented.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any

from jsonschema import ValidationError
import pytest
import yaml

from lineage.archive import EventArchive
from lineage.evidence import EvidenceEmitter, prepare_event, validate_event
from lineage.graph import BitemporalGraph
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.pipeline import ReviewRequired, RuntimePipeline
from lineage.plugins import (
    ConformanceFixture,
    ExtractContext,
    PluginRegistry,
    RepoView,
    UnitRef,
    check_conformance,
)
from lineage.resolve import Resolver
from lineage.snapshots import SnapshotCoordinator, SnapshotPublisher, validate_manifest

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

pytestmark = [pytest.mark.e2e, pytest.mark.tier2]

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


def _make_static_event(
    *,
    from_ns: str = "api://otel-demo",
    from_name: str = "checkout/PlaceOrder/request",
    to_ns: str = "kafka://otel-demo",
    to_name: str = "orders",
    from_field: str = "address.zip_code",
    to_field: str = "shipping_address.zip_code",
    unit_urn: str = "unit://git/opentelemetry-demo/src/checkout",
    commit: str = "a" * 40,
    observed_at: str = "2026-11-27T12:00:00Z",
    producer: str = "lineage-extractors/go-assembly@0.1.0",
    condition: str | None = None,
    expr_hash: str | None = None,
) -> dict[str, Any]:
    elem: dict[str, Any] = {
        "from": from_field,
        "to": to_field,
        "class": "DIRECT",
        "subtype": "IDENTITY",
    }
    if expr_hash:
        elem["exprHash"] = expr_hash
    edge: dict[str, Any] = {
        "type": "DERIVES",
        "from": {"namespace": from_ns, "name": from_name},
        "to": {"namespace": to_ns, "name": to_name},
        "elements": [elem],
    }
    if condition is not None:
        edge["condition"] = condition
    raw_ref = f"git://{commit}/{unit_urn.split('/')[-1]}#{from_field}->{to_field}"
    return prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": observed_at,
            "producer": producer,
            "unit": {
                "urn": unit_urn,
                "contentHash": "sha256:" + ("1" * 64),
                "inputSchemaHash": "sha256:" + ("2" * 64),
                "commit": commit,
            },
            "edge": edge,
            "evidence": {
                "source": "ci_static",
                "runtime": False,
                "observedAt": observed_at,
                "replaces": "unit",
                "rawRef": raw_ref,
            },
        }
    )


def _publish_unit_snapshot(
    snapshot_root: Path,
    *,
    route: dict[str, Any],
    unit_urn: str,
    producer: str,
    commit: str,
    valid_at: str,
    events: list[dict[str, Any]],
    request_id: str,
    deleted: bool = False,
    recorded_at: str | None = None,
) -> dict[str, Any]:
    coordinator = SnapshotCoordinator(snapshot_root)
    publisher = SnapshotPublisher(snapshot_root)
    generation = coordinator.reserve(route, unit_urn, producer, request_id)
    revision: dict[str, Any] = {
        "urn": unit_urn,
        "contentHash": "sha256:" + hashlib.sha256(f"{unit_urn}:{request_id}".encode()).hexdigest(),
        "inputSchemaHash": "sha256:" + ("3" * 64),
        "commit": commit,
    }
    if route["pr"] is not None:
        revision["pr"] = route["pr"]
    norm_events = []
    for ev in events:
        copy_ev = deepcopy(ev)
        copy_ev["producer"] = producer
        copy_ev["unit"] = deepcopy(revision)
        norm_events.append(prepare_event(copy_ev))
    snap = UnitSnapshot.build(
        unit_urn,
        producer,
        generation,
        valid_at,
        recorded_at or valid_at,
        norm_events,
        deleted=deleted,
    )
    return publisher.publish(snap, route, request_id, unit_revision=revision)


# ===========================================================================
# FA1: Static & Model-Assisted Extractors (6 tests)
# ===========================================================================


def test_t2_fa1_dbt_sql_dynamic_unresolvable_emits_opaque(
    discovered_plugins: PluginRegistry,
    e2e_git_repo,
    schemas: dict,
):
    extractor = require_extractor(discovered_plugins, "dbt-sql", wp="WP-20", req="BL-4")
    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": yaml.safe_dump(
                {
                    "version": 1,
                    "repository": "otel-orders-dbt",
                    "environment": "otel-demo",
                    "owner": "team-finance-data",
                    "projects": [{"kind": "dbt", "path": "dbt"}],
                }
            ),
            "dbt/dbt_project.yml": "name: otel_orders\nversion: '0.1.0'\nmodel-paths: ['models']\n",
            "dbt/models/staging/stg_dynamic.sql": (
                "{% set dynamic_table = var('target_tbl', 'missing_tbl') %}\n"
                "select * from {{ ref(dynamic_table) }} where execute\n"
            ),
        },
        message="dynamic unresolvable dbt model",
    )
    events = extract_unit_events(
        extractor,
        repo_dir,
        commit,
        ["dbt"],
        schemas=schemas,
        enforce_linux_isolation=False,
    )
    assert events, "Unresolvable dynamic SQL model must emit at least one opaque event"
    opaque_events = [ev for ev in events if ev["edge"].get("opaque")]
    assert opaque_events, "Expected opaque edge for dynamic/unresolvable dbt SQL"
    reasons = {item["reason"] for ev in opaque_events for item in ev["edge"]["opaque"]}
    assert reasons & {"DYNAMIC_SQL", "UNPARSED_LANGUAGE", "OTHER"}


def test_t2_fa1_dbt_sql_metamorphic_invariance(
    discovered_plugins: PluginRegistry,
    fixtures_dir: Path,
    e2e_git_repo,
    schemas: dict,
):
    extractor = require_extractor(discovered_plugins, "dbt-sql", wp="WP-20", req="BL-2")
    dbt_dir = fixtures_dir / "dbt"
    base_files = {
        ".lineage.yaml": (fixtures_dir / "onboarding/otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8"),
        "dbt/dbt_project.yml": (dbt_dir / "dbt_project.yml").read_text(encoding="utf-8"),
        "dbt/models/staging/sources.yml": (dbt_dir / "models/staging/sources.yml").read_text(encoding="utf-8"),
        "dbt/models/staging/stg_orders.sql": (dbt_dir / "models/staging/stg_orders.sql").read_text(encoding="utf-8"),
        "dbt/models/staging/stg_order_items.sql": (dbt_dir / "models/staging/stg_order_items.sql").read_text(encoding="utf-8"),
        "dbt/models/staging/stg_shipping.sql": (dbt_dir / "models/staging/stg_shipping.sql").read_text(encoding="utf-8"),
        "dbt/models/marts/fct_order_value.sql": (dbt_dir / "models/marts/fct_order_value.sql").read_text(encoding="utf-8"),
    }
    repo_dir, commit_base = e2e_git_repo(base_files, message="baseline dbt")

    reformatted_sql = (
        "-- Metamorphic variant: reformatted, CTE renamed, aliases renamed\n"
        "WITH   renamed_items_cte   AS (\n"
        "    SELECT\n"
        "        order_id,\n"
        "        SUM( quantity ) AS item_count,\n"
        "        SUM( line_total ) AS items_value,\n"
        "        MIN( currency_code ) AS currency_code\n"
        "    FROM {{ ref('stg_order_items') }}\n"
        "    GROUP BY order_id\n"
        ")\n"
        "SELECT\n"
        "    ord.order_id,\n"
        "    itm.item_count,\n"
        "    itm.items_value,\n"
        "    shp.shipping_cost_units + shp.shipping_cost_nanos / 1e9 AS shipping_cost,\n"
        "    itm.items_value + shp.shipping_cost_units + shp.shipping_cost_nanos / 1e9 AS order_value,\n"
        "    itm.currency_code,\n"
        "    shp.country\n"
        "FROM {{ ref('stg_orders') }} AS ord\n"
        "JOIN renamed_items_cte AS itm ON itm.order_id = ord.order_id\n"
        "JOIN {{ ref('stg_shipping') }} AS shp ON shp.order_id = ord.order_id\n"
    )
    _, commit_var = e2e_git_repo(
        {"dbt/models/marts/fct_order_value.sql": reformatted_sql},
        repo_dir=repo_dir,
        message="metamorphic dbt variant",
    )

    def _signature(events: list[dict]) -> set[tuple]:
        sig = set()
        for ev in events:
            edge = ev["edge"]
            for el in edge.get("elements", []):
                sig.add(
                    (
                        edge["from"]["namespace"],
                        edge["from"]["name"],
                        edge["to"]["namespace"],
                        edge["to"]["name"],
                        el.get("from"),
                        el.get("to"),
                        el["class"],
                        el["subtype"],
                        el.get("exprHash"),
                    )
                )
        return sig

    ev_base = extract_unit_events(extractor, repo_dir, commit_base, ["dbt"], schemas=schemas, enforce_linux_isolation=False)
    ev_var = extract_unit_events(extractor, repo_dir, commit_var, ["dbt"], schemas=schemas, enforce_linux_isolation=False)
    assert _signature(ev_base) == _signature(ev_var) and len(_signature(ev_base)) > 0


def test_t2_fa1_protobuf_field_number_rename_vs_package_rename_c2(
    discovered_plugins: PluginRegistry,
    e2e_git_repo,
):
    require_extractor(discovered_plugins, "protobuf", wp="WP-21", req="BL-1")
    pb_mod = _require_any_module(
        ("lineage.extractors.protobuf",),
        wp="WP-21",
        req="IA-2",
    )
    diff_fn = (
        getattr(pb_mod, "diff_proto", None)
        or getattr(pb_mod, "diff_descriptors", None)
        or getattr(pb_mod, "diff_schemas", None)
    )
    if diff_fn is None:
        raise _not_implemented_boundary("WP-21", "IA-2", "protobuf diff function", "missing diff_proto / diff_descriptors")

    v1 = (
        'syntax = "proto3";\npackage hipstershop;\n'
        'message OrderResult { string order_id = 1; string shipping_tracking_id = 2; }\n'
    )
    v2_field_rename = (
        'syntax = "proto3";\npackage hipstershop;\n'
        'message OrderResult { string order_id = 1; string tracking_id = 2; }\n'
    )
    v2_pkg_rename = (
        'syntax = "proto3";\npackage oteldemo;\n'
        'message OrderResult { string order_id = 1; string shipping_tracking_id = 2; }\n'
    )
    repo_dir, c1 = e2e_git_repo({"pb/demo.proto": v1}, message="v1 proto")
    _, c2 = e2e_git_repo({"pb/demo.proto": v2_field_rename}, repo_dir=repo_dir, message="field 2 rename")
    _, c3 = e2e_git_repo({"pb/demo.proto": v2_pkg_rename}, repo_dir=repo_dir, message="C2 package rename")

    rename_diff = diff_fn(v1, v2_field_rename)
    assert any(
        (d.get("kind") == "renamed" and "tracking_id" in str(d))
        for d in (rename_diff if isinstance(rename_diff, list) else rename_diff.get("changes", []))
    )

    pkg_diff = diff_fn(v1, v2_pkg_rename)
    pkg_changes = pkg_diff if isinstance(pkg_diff, list) else pkg_diff.get("changes", [])
    assert not any(c.get("kind") in {"retyped", "removed"} for c in pkg_changes)
    assert "wire" in json.dumps(pkg_diff).lower() or "package" in json.dumps(pkg_diff).lower()


def test_t2_fa1_pyflink_unparsed_udf_emits_opaque_never_guesses(
    discovered_plugins: PluginRegistry,
    e2e_git_repo,
    schemas: dict,
):
    extractor = require_extractor(discovered_plugins, "pyflink", wp="WP-22", req="BL-4")
    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": yaml.safe_dump(
                {
                    "version": 1,
                    "repository": "complement-fraud",
                    "environment": "otel-demo",
                    "owner": "team-fraud",
                    "projects": [{"kind": "pyflink", "path": "src/stream"}],
                }
            ),
            "src/stream/job.py": (
                "def mysterious_udf(row):\n"
                "    return getattr(row, row['dynamic_key'])\n\n"
                "def build_pipeline(t_env):\n"
                "    tbl = t_env.from_path('orders_source')\n"
                "    return tbl.map(mysterious_udf)\n"
            ),
        },
        message="pyflink unparsed udf",
    )
    events = extract_unit_events(
        extractor,
        repo_dir,
        commit,
        ["src/stream"],
        schemas=schemas,
        enforce_linux_isolation=False,
    )
    opaque_events = [ev for ev in events if ev["edge"].get("opaque")]
    assert opaque_events, "Unparsed PyFlink UDF must emit an opaque edge, never guess fields"
    reasons = {item["reason"] for ev in opaque_events for item in ev["edge"]["opaque"]}
    assert reasons & {"UDF", "DATASTREAM_API", "OTHER"}


def test_t2_fa1_unparsed_language_opaque_and_model_assisted_verifier_egress(
    discovered_plugins: PluginRegistry,
    e2e_git_repo,
    schemas: dict,
):
    require_extractor(discovered_plugins, "go-assembly", wp="WP-23", req="BL-4")
    require_extractor(discovered_plugins, "model-assisted", wp="WP-29", req="XC-6")
    ma_mod = _require_any_module(
        ("lineage.extractors.model_assisted",),
        wp="WP-29",
        req="XC-6",
    )
    verifier = getattr(ma_mod, "verify_candidate_edges", None) or getattr(ma_mod, "verify_edges", None)
    egress_guard = getattr(ma_mod, "validate_egress", None) or getattr(ma_mod, "check_egress", None)
    if verifier is None or egress_guard is None:
        raise _not_implemented_boundary(
            "WP-29",
            "XC-6",
            "model_assisted verifier/egress",
            "missing verify_candidate_edges / validate_egress",
        )

    # Unsupported language without dedicated rules -> UNPARSED_LANGUAGE via scan
    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": yaml.safe_dump(
                {
                    "version": 1,
                    "repository": "otel-demo-ruby",
                    "environment": "otel-demo",
                    "owner": "team-fulfilment",
                    "services": [{"name": "email", "path": "src/email", "language": "ruby"}],
                }
            ),
            "src/email/app.rb": "def send_order_confirmation(order); end\n",
        },
        message="unsupported ruby service",
    )
    manifest, _record, completions = run_ci_scan(
        repo_dir=repo_dir,
        stage="merged",
        commit=commit,
        schemas=schemas,
    )
    assert manifest["outcome"] in {"emitted", "emitted_partial"}
    assert completions, "Unsupported language unit must emit opaque unit snapshot"

    # Verifier rejects 100% of nonexistent schema fields
    proposed = [
        {
            "from": "api://otel-demo/checkout/PlaceOrder/request#nonexistent_ghost_field",
            "to": "svc://otel-demo/email#ghost_col",
            "class": "DIRECT",
            "subtype": "IDENTITY",
        }
    ]
    accepted, rejected = verifier(proposed, known_schemas={"api://otel-demo/checkout/PlaceOrder/request": {"email", "order_id"}})
    assert accepted == [] and len(rejected) == 1

    # Egress guard blocks credentials and unapproved endpoints
    with pytest.raises(ValueError):
        egress_guard(
            endpoint="https://api.openai.com/v1/chat/completions",
            payload="AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )


def test_t2_fa1_plugin_registry_rejects_weight_and_missing_conformance_fixture(
    monkeypatch: pytest.MonkeyPatch,
    e2e_git_repo,
    schemas: dict,
):
    repo_dir, commit = e2e_git_repo({"src/svc/main.go": "package main\n"}, message="init")

    class WeightSettingExtractor:
        name = "bad-weight"
        version = "0.1.0"
        technologies = frozenset({"go"})

        def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
            return [UnitRef("unit://git/repo/src/svc", "src/svc", repo.files("src/svc"), "svc")]

        def inputs(self, unit: UnitRef) -> list:
            return []

        def extract(self, unit: UnitRef, ctx: ExtractContext):
            yield {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": ctx.repo.timestamp,
                "producer": "lineage-extractors/bad-weight@0.1.0",
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": "unit://git", "name": "repo/src/svc"},
                    "to": {"namespace": "svc://otel-demo", "name": "svc"},
                    "opaque": [{"reason": "OTHER"}],
                },
                "evidence": {
                    "source": "ci_static",
                    "weight": 0.9,
                    "runtime": False,
                    "observedAt": ctx.repo.timestamp,
                    "rawRef": f"git://{ctx.repo.commit}/src/svc",
                },
            }

    with pytest.raises(AssertionError, match="evidence\\.weight"):
        extract_unit_events(
            WeightSettingExtractor(),
            repo_dir,
            commit,
            ["src/svc"],
            schemas=schemas,
            enforce_linux_isolation=False,
        )

    class _FakeEP:
        def __init__(self, name: str):
            self.name = name

        def load(self):
            return WeightSettingExtractor()

    def _fake_entry_points(*, group: str = ""):
        if group == "lineage_ci.extractors":
            return [_FakeEP("orphan-extractor")]
        if group == "lineage_ci.conformance":
            return []
        return []

    monkeypatch.setattr(metadata, "entry_points", _fake_entry_points)
    registry = PluginRegistry()
    registry.discover()
    assert registry.get("orphan-extractor") is None
    assert registry.rejected.get("orphan-extractor") == ["missing_conformance_fixture"]


# ===========================================================================
# FA2: Runtime & OpenLineage Collectors (6 tests)
# ===========================================================================


def test_t2_fa2_access_history_zero_sql_literals_or_params_stored(
    schemas: dict,
    e2e_runtime_env: dict,
):
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    sentinels = [
        "4432-8015-6152-0454",
        "secret-user@example.invalid",
        "90210-SECRET",
        "PRIVATE_NOTE_TOKEN_77",
    ]
    traces = {
        "resourceSpans": [
            {
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "accounting"}}]},
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": "t-xc1",
                                "spanId": "s-xc1",
                                "kind": 3,
                                "startTimeUnixNano": str(BASE_NS),
                                "attributes": [
                                    {"key": "db.system.name", "value": {"stringValue": "postgresql"}},
                                    {"key": "db.namespace", "value": {"stringValue": "astronomy_db"}},
                                    {
                                        "key": "db.query.text",
                                        "value": {
                                            "stringValue": (
                                                f"INSERT INTO accounting.shipping (order_id, street_address, zip_code) "
                                                f"VALUES ('{sentinels[3]}', '{sentinels[1]}', '{sentinels[2]}')"
                                            )
                                        },
                                    },
                                ],
                            }
                        ]
                    }
                ],
            }
        ]
    }
    pg_rows = [
        {
            "queryid": "q-xc1",
            "datname": "astronomy_db",
            "application_name": "analytics_dbt",
            "observed_at": "2026-11-27T14:17:00Z",
            "query": (
                f"SELECT order_id, zip_code FROM accounting.shipping "
                f"WHERE zip_code = '{sentinels[0]}' AND order_id = $1"
            ),
        }
    ]
    result = ah.collect_postgres_access(
        export_documents={"traces.jsonl": [traces]},
        pg_stat_rows=pg_rows,
    )
    assert result.events, "Expected access history events from db_span and pg_stat_statements"
    pipeline = e2e_runtime_env["make_pipeline"]()
    for ev in result.events:
        validate_schema(schemas, "envelope-v2", ev)
        pipeline.process(ev, recorded_at=ev["eventTime"])

    out_jsonl = e2e_runtime_env["out_dir"] / "ah-events.jsonl"
    out_jsonl.write_text("\n".join(json.dumps(e) for e in result.events) + "\n", encoding="utf-8")
    assert_zero_payload_sentinels([out_jsonl, e2e_runtime_env["archive_dir"]], sentinels)


def test_t2_fa2_shared_login_astronomy_user_never_used_for_attribution(
    fixtures_dir: Path,
    aliases: dict,
):
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="D27")
    resolver = Resolver(aliases=aliases)
    pg_rows = [
        {
            "queryid": "q-shared-login-1",
            "datname": "astronomy_db",
            "usename": "astronomy_user",
            "application_name": "dbt-postgres",
            "observed_at": "2026-11-27T14:17:00Z",
            "query": 'SELECT order_id FROM accounting."order"',
        },
        {
            "queryid": "q-shared-login-2",
            "datname": "astronomy_db",
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:17:00Z",
            "query": "SELECT product_id FROM catalog.products",
        },
    ]
    result = ah.collect_postgres_access(pg_stat_rows=pg_rows, resolver=resolver)
    assert result.events, "Expected workload- and table-rule-attributed events"
    endpoints = {
        ev["edge"][side]["namespace"] + "/" + ev["edge"][side]["name"]
        for ev in result.events
        for side in ("from", "to")
    }
    assert not any("astronomy_user" in ep for ep in endpoints)
    assert any("analytics_dbt" in ep for ep in endpoints)
    assert any(
        f.kind == "shared_login_hygiene" and f.login == "astronomy_user"
        for f in result.hygiene_findings
    )


def test_t2_fa2_db_span_missing_falls_back_to_pg_stat_statements(schemas: dict):
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="BL-3")
    pg_rows = [
        {
            "queryid": "q-fallback-1",
            "datname": "astronomy_db",
            "application_name": "analytics_dbt",
            "observed_at": "2026-11-27T14:17:00Z",
            "query": "INSERT INTO analytics_marts.fct_order_value (order_id) SELECT order_id FROM analytics_staging.stg_orders",
        }
    ]
    result = ah.collect_postgres_access(export_documents={}, pg_stat_rows=pg_rows)
    assert result.events, "pg_stat_statements fallback must emit events when db_span is missing"
    for ev in result.events:
        validate_schema(schemas, "envelope-v2", ev)
        assert ev["evidence"]["runtime"] is True


def test_t2_fa2_access_history_empty_and_malformed_sql_graceful():
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    sentinel = "MALFORMED_SECRET_TOKEN_88"
    empty_res = ah.extract_sql_access("   \n\t ", dialect="postgres")
    assert empty_res.accesses == [] and empty_res.derivations == []

    bad_res = ah.extract_sql_access(f"SELECT ((( FROM '{sentinel}' WHERE ???", dialect="postgres")
    assert bad_res.parse_failures >= 1
    assert sentinel not in json.dumps(bad_res.__dict__, default=str)

    coll_res = ah.collect_postgres_access(
        pg_stat_rows=[
            {"queryid": "q-empty", "query": "", "observed_at": "2026-11-27T14:17:00Z"},
            {"queryid": "q-bad", "query": f"INSERT INTO ((( '{sentinel}'", "observed_at": "2026-11-27T14:17:00Z"},
        ]
    )
    assert coll_res.events == []
    assert sentinel not in json.dumps(coll_res.diagnostics)


def test_t2_fa2_openlineage_missing_optional_facet_and_nonstandard_transformation(schemas: dict):
    ol = require_public_module("lineage.collectors.openlineage", wp="WP-27", req="XC-4")
    run_event = {
        "eventType": "COMPLETE",
        "eventTime": "2026-11-27T14:20:00Z",
        "producer": "https://feast.internal/producer/1.0",
        "schemaURL": ol.RUN_EVENT_SCHEMA_URL,
        "run": {"runId": "run-ol-corner-1"},
        "job": {"namespace": "feast://fraud", "name": "materialize_orders"},
        "inputs": [{"namespace": "kafka://otel-demo", "name": "orders"}],
        "outputs": [
            {
                "namespace": "postgres://astronomy-db",
                "name": "astronomy_db.analytics_staging.stg_no_facet",
                "facets": {},
            },
            {
                "namespace": "postgres://astronomy-db",
                "name": "astronomy_db.analytics_staging.stg_shipping",
                "facets": {
                    "columnLineage": {
                        "_producer": "https://feast.internal/producer/1.0",
                        "_schemaURL": ol.COLUMN_LINEAGE_SCHEMA_URL,
                        "fields": {
                            "masked_zip": {
                                "inputFields": [
                                    {
                                        "namespace": "kafka://otel-demo",
                                        "name": "orders",
                                        "field": "shipping_address.zip_code",
                                        "transformations": [
                                            {"type": "DIRECT", "subtype": "TRANSFORMATION", "masking": True}
                                        ],
                                    }
                                ]
                            },
                            "legacy_agg": {
                                "transformationType": "AGGREGATE",
                                "inputFields": [
                                    {
                                        "namespace": "kafka://otel-demo",
                                        "name": "orders",
                                        "field": "order_id",
                                    }
                                ],
                            },
                        },
                    }
                },
            },
        ],
    }
    events = ol.ingest_run_event(run_event)
    assert len(events) == 1
    validate_schema(schemas, "envelope-v2", events[0])
    elements = {el["to"]: el for el in events[0]["edge"]["elements"]}
    assert elements["masked_zip"]["masking"] is True
    assert elements["legacy_agg"]["class"] == "DIRECT"
    assert elements["legacy_agg"]["subtype"] == "AGGREGATION"


def test_t2_fa2_lineage_changes_v1_rejects_expression_hashes_v2_requires_it(schemas: dict):
    base_version = {
        "state": "confirmed",
        "confidence": 0.9,
        "condition": None,
        "conditionState": None,
        "validFrom": "2026-11-27T12:00:00Z",
        "validTo": None,
        "sources": ["ci_static", "db_span"],
    }
    base_event = {
        "schemaVersion": "1",
        "eventType": "EDGE_CHANGE",
        "recordedAt": "2026-11-27T12:00:00Z",
        "edgeKey": "kafka://otel-demo/orders#order_id | DERIVES | postgres://astronomy-db/astronomy_db.accounting.shipping#order_id",
        "edge": {
            "from": "kafka://otel-demo/orders#order_id",
            "to": "postgres://astronomy-db/astronomy_db.accounting.shipping#order_id",
            "type": "DERIVES",
            "class": "DIRECT",
            "subtype": "IDENTITY",
        },
        "change": "opened",
        "current": deepcopy(base_version),
        "causes": [{"kind": "evidence", "ref": "git://aaaaaaa/src/accounting/Consumer.cs"}],
    }
    validate_schema(schemas, "lineage-changes", base_event)

    # v1 MUST reject expressionHashes
    v1_with_expr = deepcopy(base_event)
    v1_with_expr["current"]["expressionHashes"] = ["sha256:" + ("a" * 64)]
    with pytest.raises(ValidationError):
        validate_schema(schemas, "lineage-changes", v1_with_expr)

    # v2 MUST require expressionHashes
    v2_missing_expr = deepcopy(base_event)
    v2_missing_expr["schemaVersion"] = "2"
    with pytest.raises(ValidationError):
        validate_schema(schemas, "lineage-changes", v2_missing_expr)

    v2_valid = deepcopy(base_event)
    v2_valid["schemaVersion"] = "2"
    v2_valid["change"] = "expression_changed"
    v2_valid["previous"] = {**deepcopy(base_version), "expressionHashes": ["sha256:" + ("a" * 64)]}
    v2_valid["current"]["expressionHashes"] = ["sha256:" + ("b" * 64)]
    validate_schema(schemas, "lineage-changes", v2_valid)


# ===========================================================================
# FA3: Incremental Invalidation & Impact Overlay (6 tests)
# ===========================================================================


def test_t2_fa3_mass_close_hold_boundary_10_edges_and_20_percent(
    e2e_runtime_env: dict,
    params: dict,
):
    limits = params["incremental"]["mass_close_hold"]
    assert limits["min_edges"] == 10
    assert limits["max_share_of_extractor_edges"] == 0.20

    route = {"repository": "opentelemetry-demo", "stage": "merged", "pr": None}
    unit_urn = "unit://git/opentelemetry-demo/src/accounting"
    producer = "lineage-extractors/ef-core-orm@0.1.0"
    commit = "b" * 40

    # Below min_edges (<10): 9 edges -> 100% closed (0 remaining) MUST NOT hold
    snap_root_small = e2e_runtime_env["base"] / "snap-small"
    pipe_small = e2e_runtime_env["make_pipeline"](
        archive_path=e2e_runtime_env["base"] / "arch-small",
        snapshot_path=snap_root_small,
        route=route,
    )
    nine_events = [
        _make_static_event(
            from_ns="kafka://otel-demo",
            from_name="orders",
            to_ns="postgres://astronomy-db",
            to_name="astronomy_db.accounting.shipping",
            from_field=f"f{i}",
            to_field=f"c{i}",
            unit_urn=unit_urn,
            commit=commit,
            producer=producer,
        )
        for i in range(9)
    ]
    c1 = _publish_unit_snapshot(
        snap_root_small,
        route=route,
        unit_urn=unit_urn,
        producer=producer,
        commit=commit,
        valid_at="2026-11-27T12:00:00Z",
        events=nine_events,
        request_id="req-small-1",
    )
    pipe_small.process_snapshot(c1, recorded_at="2026-11-27T12:00:00Z")
    c2 = _publish_unit_snapshot(
        snap_root_small,
        route=route,
        unit_urn=unit_urn,
        producer=producer,
        commit=commit,
        valid_at="2026-11-27T12:05:00Z",
        events=[],
        request_id="req-small-2",
    )
    pipe_small.process_snapshot(c2, recorded_at="2026-11-27T12:05:00Z")
    assert pipe_small.pending_snapshot_holds() == []

    # At/above boundary (>=10 and >20%): S-IN-03 (12 of 17 closed = 70.6%) MUST hold
    snap_root_big = e2e_runtime_env["base"] / "snap-big"
    pipe_big = e2e_runtime_env["make_pipeline"](
        archive_path=e2e_runtime_env["base"] / "arch-big",
        snapshot_path=snap_root_big,
        route=route,
    )
    seventeen_events = [
        _make_static_event(
            from_ns="kafka://otel-demo",
            from_name="orders",
            to_ns="postgres://astronomy-db",
            to_name="astronomy_db.accounting.shipping",
            from_field=f"f{i}",
            to_field=f"c{i}",
            unit_urn=unit_urn,
            commit=commit,
            producer=producer,
        )
        for i in range(17)
    ]
    b1 = _publish_unit_snapshot(
        snap_root_big,
        route=route,
        unit_urn=unit_urn,
        producer=producer,
        commit=commit,
        valid_at="2026-11-27T12:00:00Z",
        events=seventeen_events,
        request_id="req-big-1",
    )
    pipe_big.process_snapshot(b1, recorded_at="2026-11-27T12:00:00Z")
    before_hash = pipe_big.engine.graph.graph_hash("2026-11-27T12:05:00Z")

    b2 = _publish_unit_snapshot(
        snap_root_big,
        route=route,
        unit_urn=unit_urn,
        producer=producer,
        commit=commit,
        valid_at="2026-11-27T12:05:00Z",
        events=seventeen_events[:5],
        request_id="req-big-2",
    )
    with pytest.raises(ReviewRequired):
        pipe_big.process_snapshot(b2, recorded_at="2026-11-27T12:05:00Z")
    holds = pipe_big.pending_snapshot_holds()
    assert len(holds) == 1
    assert pipe_big.engine.graph.graph_hash("2026-11-27T12:05:00Z") == before_hash


def test_t2_fa3_empty_vs_deleted_unit_snapshot_and_tombstone_non_resurrection(
    e2e_runtime_env: dict,
    schemas: dict,
):
    route = {"repository": "opentelemetry-demo", "stage": "merged", "pr": None}
    unit_urn = "unit://git/opentelemetry-demo/src/checkout"
    producer = "lineage-extractors/go-assembly@0.1.0"
    commit = "c" * 40
    snap_root = e2e_runtime_env["snapshot_root"]
    pipeline = e2e_runtime_env["make_pipeline"](route=route)

    ev = _make_static_event(unit_urn=unit_urn, commit=commit, producer=producer)
    gen1 = _publish_unit_snapshot(
        snap_root,
        route=route,
        unit_urn=unit_urn,
        producer=producer,
        commit=commit,
        valid_at="2026-11-27T12:00:00Z",
        events=[ev],
        request_id="req-tomb-1",
    )
    gen2_deleted = _publish_unit_snapshot(
        snap_root,
        route=route,
        unit_urn=unit_urn,
        producer=producer,
        commit=commit,
        valid_at="2026-11-27T13:00:00Z",
        events=[],
        deleted=True,
        request_id="req-tomb-2",
    )
    validate_schema(schemas, "unit-snapshot", gen2_deleted)
    assert gen2_deleted["deleted"] is True and gen2_deleted["eventCount"] == 0

    # Deliver tombstone generation 2 first, then delayed generation 1
    pipeline.process_snapshot(gen2_deleted, recorded_at="2026-11-27T13:05:00Z")
    pipeline.process_snapshot(gen1, recorded_at="2026-11-27T13:10:00Z")

    # Tombstone at 13:00 MUST NOT be resurrected at 13:30 by late generation 1
    assert pipeline.engine.graph.as_of("2026-11-27T13:30:00Z") == {}
    # Historical valid-time backfill at 12:30 (before 13:00 delete) IS visible
    assert len(pipeline.engine.graph.as_of("2026-11-27T12:30:00Z")) == 1


def test_t2_fa3_proposed_pr_overlay_malformed_or_missing_pr_rejected(schemas: dict):
    base = {
        "schemaVersion": "1",
        "eventType": "UNIT_SNAPSHOT_COMPLETE",
        "route": {"repository": "opentelemetry-demo", "stage": "proposed", "pr": 42},
        "unit": {
            "urn": "unit://git/opentelemetry-demo/src/checkout",
            "contentHash": "sha256:" + ("1" * 64),
            "commit": "d" * 40,
            "pr": 42,
        },
        "producer": "lineage-extractors/go-assembly@0.1.0",
        "generation": 1,
        "requestId": "req-pr-42",
        "validAt": "2026-11-27T12:00:00Z",
        "complete": True,
        "deleted": False,
        "eventCount": 0,
        "eventsHash": "sha256:" + ("2" * 64),
        "objectRef": "snapshot://sha256/" + ("3" * 64),
    }
    validate_schema(schemas, "unit-snapshot", base)

    missing_pr = deepcopy(base)
    missing_pr["route"]["pr"] = None
    with pytest.raises(ValidationError):
        validate_schema(schemas, "unit-snapshot", missing_pr)

    missing_unit_pr = deepcopy(base)
    del missing_unit_pr["unit"]["pr"]
    with pytest.raises(ValidationError):
        validate_schema(schemas, "unit-snapshot", missing_unit_pr)

    mismatched_pr = deepcopy(base)
    mismatched_pr["unit"]["pr"] = 99
    with pytest.raises(ValueError, match="PR"):
        validate_manifest(mismatched_pr)

    merged_with_pr = deepcopy(base)
    merged_with_pr["route"]["stage"] = "merged"
    with pytest.raises(ValidationError):
        validate_schema(schemas, "unit-snapshot", merged_with_pr)


def test_t2_fa3_prod_graph_hash_unchanged_across_concurrent_and_reverted_pr_overlays(
    e2e_runtime_env: dict,
):
    impact_mod = _require_any_module(
        ("lineage.services.impact",),
        wp="WP-31",
        req="IN-7",
    )
    prod_route = {"repository": "opentelemetry-demo", "stage": "merged", "pr": None}
    prod_pipe = e2e_runtime_env["make_pipeline"](route=prod_route)
    ev = _make_static_event(commit="e" * 40)
    prod_comp = _publish_unit_snapshot(
        e2e_runtime_env["snapshot_root"],
        route=prod_route,
        unit_urn="unit://git/opentelemetry-demo/src/checkout",
        producer="lineage-extractors/go-assembly@0.1.0",
        commit="e" * 40,
        valid_at="2026-11-27T12:00:00Z",
        events=[ev],
        request_id="req-prod-base",
    )
    prod_pipe.process_snapshot(prod_comp, recorded_at="2026-11-27T12:00:00Z")
    baseline_hash = prod_pipe.engine.graph.graph_hash("2026-11-27T12:05:00Z")

    overlay_mgr_cls = getattr(impact_mod, "OverlayManager", None) or getattr(impact_mod, "ImpactService", None)
    if overlay_mgr_cls is None:
        raise _not_implemented_boundary("WP-31", "IN-7", "OverlayManager / ImpactService", "missing overlay handler")

    mgr = overlay_mgr_cls(prod_pipe.engine.graph)
    mgr.apply_overlay("opentelemetry-demo", pr=101, events=[_make_static_event(to_field="pr101_field", commit="1" * 40)])
    mgr.apply_overlay("opentelemetry-demo", pr=102, events=[_make_static_event(to_field="pr102_field", commit="2" * 40)])
    if hasattr(mgr, "revert_overlay"):
        mgr.revert_overlay("opentelemetry-demo", pr=101)
    assert prod_pipe.engine.graph.graph_hash("2026-11-27T12:05:00Z") == baseline_hash


def test_t2_fa3_impact_invalid_urn_returns_rfc7807_400_problem(query_api_probe: ApiProbe):
    status, body = query_api_probe.get(
        "/impact",
        params={"urn": "not-a-valid-urn"},
        wp="WP-31",
        req="IA-4",
        expected_statuses=(400,),
    )
    assert status == 400
    assert body["title"] and body["detail"]


def test_t2_fa3_impact_max_hops_boundary_1_20_and_21_rejected(query_api_probe: ApiProbe):
    urn = "kafka://otel-demo/orders#shipping_address.zip_code"
    status_1, body_1 = query_api_probe.get(
        "/impact",
        params={"urn": urn, "max_hops": 1},
        wp="WP-31",
        req="IA-4",
        expected_statuses=(200,),
    )
    assert status_1 == 200
    assert all(item["hop"] <= 1 for item in body_1["downstream"])

    status_20, _ = query_api_probe.get(
        "/impact",
        params={"urn": urn, "max_hops": 20},
        wp="WP-31",
        req="IA-4",
        expected_statuses=(200,),
    )
    assert status_20 == 200

    for bad_hops in (0, 21):
        status_bad, problem = query_api_probe.get(
            "/impact",
            params={"urn": urn, "max_hops": bad_hops},
            wp="WP-31",
            req="IA-4",
            expected_statuses=(400,),
        )
        assert status_bad == 400
        assert "title" in problem and "detail" in problem


# ===========================================================================
# FA4: Change Classifier, PR Bot & Contract Gate (6 tests)
# ===========================================================================


def test_t2_fa4_c9_opaque_unit_classified_unknown_and_potentially_breaking(
    change_replay: dict,
):
    classify_mod = _require_any_module(
        ("lineage.services.classify",),
        wp="WP-32",
        req="IA-3",
    )
    classify_fn = getattr(classify_mod, "classify_change", None) or getattr(classify_mod, "classify", None)
    if classify_fn is None:
        raise _not_implemented_boundary("WP-32", "IA-3", "classify_change", "missing classifier function")

    c9 = next(c for c in change_replay["changes"] if c["id"] == "C9")
    result = classify_fn(
        {
            "kind": "logic_changed",
            "element": c9["elements"][0],
            "from": None,
            "to": None,
            "old_expr": None,
            "new_expr": None,
            "opaque": True,
        }
    )
    assert result["class"] == "unknown"
    assert "kind" in result
    if "effective_class" in result or "gate_hint" in result:
        assert result.get("gate_hint", result.get("effective_class")) in {"potentially_breaking", "warn", "unknown"}


def test_t2_fa4_c8_formatting_only_classified_non_breaking(change_replay: dict):
    classify_mod = _require_any_module(
        ("lineage.services.classify",),
        wp="WP-32",
        req="IA-3",
    )
    classify_fn = getattr(classify_mod, "classify_change", None) or getattr(classify_mod, "classify", None)
    if classify_fn is None:
        raise _not_implemented_boundary("WP-32", "IA-3", "classify_change", "missing classifier function")

    c8 = next(c for c in change_replay["changes"] if c["id"] == "C8")
    same_hash = "sha256:" + ("a" * 64)
    result = classify_fn(
        {
            "kind": "logic_changed",
            "element": c8["elements"][0],
            "from": None,
            "to": None,
            "old_expr": same_hash,
            "new_expr": same_hash,
            "opaque": False,
        }
    )
    assert result["class"] == "non_breaking"
    assert "kind" in result


def test_t2_fa4_ia5_gate_blocks_only_tier1_confirmed_verified_breaking_without_bump_or_signoff(
    fixtures_dir: Path,
):
    gate_mod = _require_any_module(
        ("lineage.services.gate",),
        wp="WP-34",
        req="IA-5",
    )
    eval_gate = getattr(gate_mod, "evaluate_gate", None) or getattr(gate_mod, "check_gate", None)
    if eval_gate is None:
        raise _not_implemented_boundary("WP-34", "IA-5", "evaluate_gate", "missing gate evaluator")

    orders_contract = yaml.safe_load((fixtures_dir / "contracts/orders.contract.yaml").read_text(encoding="utf-8"))

    # Case 1: tier 1 + confirmed + retyped + no version bump + no sign-off -> fail (block)
    res_block = eval_gate(
        contracts=[orders_contract],
        changes=[{"element": "kafka://otel-demo/orders#shipping_address.zip_code", "kind": "retyped", "class": "breaking"}],
        downstream=[{"target": {"urn": "svc://otel-demo/shipping", "tier": 1}, "via": {"state": "confirmed"}}],
        version_bumped=False,
        sign_offs=[],
    )
    assert res_block["result"] == "fail"

    # Case 2: tier 2/3 only -> does NOT block
    res_tier3 = eval_gate(
        contracts=[orders_contract],
        changes=[{"element": "postgres://astronomy-db/astronomy_db.accounting.shipping#state", "kind": "removed", "class": "breaking"}],
        downstream=[{"target": {"urn": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#state", "tier": 3}, "via": {"state": "confirmed"}}],
        version_bumped=False,
        sign_offs=[],
    )
    assert res_tier3["result"] != "fail"

    # Case 3: version bump or reader-owner sign-off -> does NOT block
    res_bumped = eval_gate(
        contracts=[orders_contract],
        changes=[{"element": "kafka://otel-demo/orders#shipping_address.zip_code", "kind": "retyped", "class": "breaking"}],
        downstream=[{"target": {"urn": "svc://otel-demo/shipping", "tier": 1}, "via": {"state": "confirmed"}}],
        version_bumped=True,
        sign_offs=[],
    )
    assert res_bumped["result"] != "fail"


def test_t2_fa4_pr_bot_fail_open_on_503_or_unreachable_platform(tmp_path: Path):
    pr_bot_mod = _require_any_module(
        ("lineage.services.pr_bot",),
        wp="WP-33",
        req="IA-6",
    )
    evaluate_pr = getattr(pr_bot_mod, "evaluate_pr", None) or getattr(pr_bot_mod, "run_pr_check", None)
    if evaluate_pr is None:
        raise _not_implemented_boundary("WP-33", "IA-6", "evaluate_pr", "missing PR bot evaluator")

    def _unreachable_api(*_args, **_kwargs):
        raise ConnectionError("503 Service Unavailable")

    res = evaluate_pr(pr=42, api_client=_unreachable_api, out_dir=tmp_path)
    assert res.get("exit_code", 0) == 0
    assert "lineage check unavailable" in json.dumps(res).lower()
    assert res.get("alerts"), "Fail-open unavailability must raise an alert"


def test_t2_fa4_dispute_this_is_wrong_drops_edge_to_disputed_candidate_and_queues_owner(
    catalog: dict,
):
    pr_bot_mod = _require_any_module(
        ("lineage.services.pr_bot",),
        wp="WP-33",
        req="IA-7",
    )
    dispute_fn = getattr(pr_bot_mod, "handle_dispute", None) or getattr(pr_bot_mod, "submit_feedback", None)
    if dispute_fn is None:
        raise _not_implemented_boundary("WP-33", "IA-7", "handle_dispute", "missing dispute handler")

    res = dispute_fn(
        edge_key="kafka://otel-demo/orders#shipping_address.zip_code | READS | svc://otel-demo/load-generator",
        comment="this is wrong",
        actor="pr-author@otel-demo.invalid",
        catalog=catalog,
    )
    assert res["state"] == "disputed"
    assert res["confidence"] < 0.60
    assert res["owner"] == catalog["services"]["load-generator"]["owner"]


def test_t2_fa4_all_5_must_not_flow_rules_checked_including_latent_condition_off(
    golden_graph: dict,
):
    gate_mod = _require_any_module(
        ("lineage.services.gate",),
        wp="WP-34",
        req="IA-5",
    )
    check_mnf = getattr(gate_mod, "check_must_not_flow", None) or getattr(gate_mod, "evaluate_must_not_flow", None)
    if check_mnf is None:
        raise _not_implemented_boundary("WP-34", "IA-5", "check_must_not_flow", "missing must-not-flow evaluator")

    rules = golden_graph["must_not_flow"]
    assert len(rules) == 5
    res = check_mnf(golden_graph, rules, flags={"flag://otel-demo/emitRawPii": "off"})
    assert len(res.get("active_violations", [])) == 0
    latent_paths = res.get("latent_paths", [])
    assert any(
        "credit_card_cvv" in json.dumps(item) and "emitRawPii" in json.dumps(item)
        for item in latent_paths
    )


# ===========================================================================
# FA5: Check Runner, Assertions & Timeline (6 tests)
# ===========================================================================


def test_t2_fa5_check_runner_adaptive_window_widening_below_min_events(
    checks_config: dict,
    params: dict,
):
    checks_mod = _require_any_module(
        ("lineage.collectors.checks", "lineage.checks"),
        wp="WP-39",
        req="IR-1",
    )
    eval_fn = getattr(checks_mod, "evaluate_checks", None) or getattr(checks_mod, "run_checks", None)
    if eval_fn is None:
        raise _not_implemented_boundary("WP-39", "IR-1", "evaluate_checks", "missing check runner function")

    assert params["checks"]["min_events_for_rate_checks"] == 20
    # 3 events/minute over 10m = 30 total events (2m has only 6 < min_events=20 -> widens to >=7m)
    samples = [
        {"ts": f"2026-11-27T14:{10 + m:02d}:00Z", "metric": "kafka.partition.current_offset", "labels": {"topic": "orders"}, "value": 3.0}
        for m in range(10)
    ]
    results = eval_fn(checks_config, samples, at="2026-11-27T14:20:00Z")
    orders_rate = next(r for r in results if r["assertion"]["check"] == "orders-rate")
    assert orders_rate["assertion"]["result"] == "pass"
    start = datetime.fromisoformat(orders_rate["assertion"]["window"]["start"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(orders_rate["assertion"]["window"]["end"].replace("Z", "+00:00"))
    assert (end - start) > timedelta(minutes=2)


def test_t2_fa5_zero_initialized_error_counters_no_spurious_no_data_on_checkout_errors(
    checks_config: dict,
    schemas: dict,
):
    checks_mod = _require_any_module(
        ("lineage.collectors.checks", "lineage.checks"),
        wp="WP-39",
        req="IR-1",
    )
    eval_fn = getattr(checks_mod, "evaluate_checks", None) or getattr(checks_mod, "run_checks", None)
    if eval_fn is None:
        raise _not_implemented_boundary("WP-39", "IR-1", "evaluate_checks", "missing check runner function")

    # Only STATUS_CODE_OK emitted; zero STATUS_CODE_ERROR series present -> error_share == 0.0 (pass)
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
            "value": 50.0,
        }
    ]
    results = eval_fn(checks_config, samples, at="2026-11-27T14:20:00Z")
    checkout_err = next(r for r in results if r["assertion"]["check"] == "checkout-errors")
    validate_schema(schemas, "envelope-v2", checkout_err)
    assert checkout_err["assertion"]["result"] == "pass"
    assert checkout_err["assertion"]["values"]["error_share"] == 0.0


def test_t2_fa5_undetected_silent_failure_i5_raises_coverage_gap_finding(
    checks_config: dict,
    incident_scenarios: dict,
):
    checks_mod = _require_any_module(
        ("lineage.collectors.checks", "lineage.checks"),
        wp="WP-39",
        req="IR-1",
    )
    gap_fn = getattr(checks_mod, "detect_coverage_gaps", None) or getattr(checks_mod, "audit_silent_incident", None)
    if gap_fn is None:
        raise _not_implemented_boundary("WP-39", "IR-1", "detect_coverage_gaps", "missing silent-failure gap finder")

    i5 = next(row for row in incident_scenarios["incidents"] if row["id"] == "I5")
    finding = gap_fn(i5, checks_config=checks_config, check_results=[])
    assert finding["detected"] is False
    assert finding["detection_time"] is None
    assert "cart" in json.dumps(finding).lower()


def test_t2_fa5_unknown_node_quality_assertion_queued_and_attached_on_registration(schemas: dict):
    assertions_mod = _require_any_module(
        ("lineage.assertions", "lineage.core.assertions"),
        wp="WP-40",
        req="IR-1",
    )
    store_cls = getattr(assertions_mod, "AssertionStore", None) or getattr(assertions_mod, "AssertionManager", None)
    if store_cls is None:
        raise _not_implemented_boundary("WP-40", "IR-1", "AssertionStore", "missing assertion store")

    unknown_node = "svc://otel-demo/unregistered-later-node"
    assertion_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "QUALITY_ASSERTION",
            "eventTime": "2026-11-27T14:20:00Z",
            "producer": "lineage-collectors/checks@0.1.0",
            "assertion": {
                "check": "custom-late-check",
                "node": unknown_node,
                "result": "fail",
                "window": {"start": "2026-11-27T14:18:00Z", "end": "2026-11-27T14:20:00Z"},
                "values": {"value": 1.0},
                "rule": "value > 0",
            },
        }
    )
    validate_schema(schemas, "envelope-v2", assertion_ev)
    store = store_cls()
    store.ingest(assertion_ev)
    assert store.queued_count(unknown_node) == 1
    assert len(store.pending_unknown()) == 1
    store.register_node(unknown_node)
    assert len(store.for_node(unknown_node)) == 1
    assert store.queued_count(unknown_node) == 0
    assert len(store.pending_unknown()) == 0


def test_t2_fa5_change_event_timeline_exact_window_boundaries(schemas: dict):
    timeline_mod = _require_any_module(
        ("lineage.timeline", "lineage.core.timeline"),
        wp="WP-41",
        req="IR-2",
    )
    tl_cls = getattr(timeline_mod, "ChangeTimeline", None) or getattr(timeline_mod, "Timeline", None)
    if tl_cls is None:
        raise _not_implemented_boundary("WP-41", "IR-2", "ChangeTimeline", "missing timeline class")

    tl = tl_cls()
    timestamps = {
        "before": "2026-11-27T14:19:59Z",
        "start": "2026-11-27T14:20:00Z",
        "end": "2026-11-27T14:40:00Z",
        "after": "2026-11-27T14:40:01Z",
    }
    for label, ts in timestamps.items():
        ev = prepare_event(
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
        validate_schema(schemas, "envelope-v2", ev)
        tl.ingest(ev)

    in_win = tl.query_window("2026-11-27T14:20:00Z", "2026-11-27T14:40:00Z")
    subjects = {row["subject"] if "subject" in row else row["change"]["subject"] for row in in_win}
    assert subjects == {"flag://otel-demo/test_start", "flag://otel-demo/test_end"}


def test_t2_fa5_late_arriving_access_history_and_30_day_dormancy_boundary(
    e2e_runtime_env: dict,
    params: dict,
):
    assert params["states"]["dormant"]["after_days_without_runtime"] == 30
    pipeline = e2e_runtime_env["make_pipeline"]()

    # S-IN-06: Late access history validFrom 14:00, recordedAt 16:00
    late_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T14:00:00Z",
            "producer": "lineage-collectors/access-history-postgres@0.1.0",
            "edge": {
                "type": "READS",
                "from": {"namespace": "svc://otel-demo", "name": "analytics_dbt"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                "columns": ["order_id"],
            },
            "evidence": {
                "source": "access_history",
                "runtime": True,
                "observedAt": "2026-11-27T14:00:00Z",
                "rawRef": "pg_stat_statements://astronomy-db/q-late",
                "replaces": "none",
            },
        }
    )
    pipeline.process(late_ev, recorded_at="2026-11-27T16:00:00Z")
    assert pipeline.engine.graph.as_of("2026-11-27T14:30:00Z", recorded_at="2026-11-27T15:00:00Z") == {}
    assert len(pipeline.engine.graph.as_of("2026-11-27T14:30:00Z", recorded_at="2026-11-27T16:00:00Z")) == 1

    # IN-8: 30-day dormancy boundary (edge with runtime evidence at t0, none for 30 days)
    engine = MergeEngine()
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
    runtime_call = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t0.isoformat().replace("+00:00", "Z"),
            "producer": "lineage-collectors/service-edges@0.1.0",
            "edge": {
                "type": "CALLS",
                "from": {"namespace": "svc://otel-demo", "name": "frontend"},
                "to": {"namespace": "svc://otel-demo", "name": "shipping"},
            },
            "evidence": {
                "source": "otel_span",
                "runtime": True,
                "observedAt": t0.isoformat().replace("+00:00", "Z"),
                "rawRef": "otel://traces/t0-frontend-shipping",
                "replaces": "none",
            },
        }
    )
    engine.ingest(runtime_call, recorded_at=t0.isoformat().replace("+00:00", "Z"))
    before_30 = (t0 + timedelta(days=29, hours=23, minutes=59)).isoformat().replace("+00:00", "Z")
    engine.advance_clock(before_30)
    snap_29 = next(iter(engine.snapshot(before_30).values()))
    assert snap_29.state != "dormant"

    at_30 = (t0 + timedelta(days=30)).isoformat().replace("+00:00", "Z")
    engine.advance_clock(at_30)
    snap_30 = next(iter(engine.snapshot(at_30).values()))
    assert snap_30.state == "dormant"


# ===========================================================================
# FA6: RCA Ranker, Remediation & MTTx (6 tests)
# ===========================================================================


def test_t2_fa6_ir2_window_walk_includes_closed_shipping_edge_and_ignores_post_incident_edge():
    rca_mod = _require_any_module(
        ("lineage.services.rca",),
        wp="WP-42",
        req="IR-2",
    )
    walk_fn = getattr(rca_mod, "walk_incident_window", None)
    if walk_fn is None:
        raise _not_implemented_boundary("WP-42", "IR-2", "walk_incident_window", "missing RCA window walk function")

    graph = BitemporalGraph()
    closed_edge = {
        "id": "e-pub-ship",
        "edgeKey": "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.public.shipping",
        "edge": {
            "from": "svc://otel-demo/accounting",
            "to": "postgres://astronomy-db/astronomy_db.public.shipping",
            "type": "WRITES",
        },
        "state": "confirmed",
        "confidence": 0.9,
        "validFrom": "2026-11-27T14:00:00Z",
        "validTo": "2026-11-27T14:30:00Z",
        "sources": ["db_span"],
    }
    open_edge = {
        "id": "e-acct-ship",
        "edgeKey": "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.accounting.shipping",
        "edge": {
            "from": "svc://otel-demo/accounting",
            "to": "postgres://astronomy-db/astronomy_db.accounting.shipping",
            "type": "WRITES",
        },
        "state": "confirmed",
        "confidence": 0.9,
        "validFrom": "2026-11-27T14:30:00Z",
        "validTo": None,
        "sources": ["db_span"],
    }
    post_edge = {
        "id": "e-post-inc",
        "edgeKey": "svc://otel-demo/future | CALLS | svc://otel-demo/accounting",
        "edge": {
            "from": "svc://otel-demo/future",
            "to": "svc://otel-demo/accounting",
            "type": "CALLS",
        },
        "state": "confirmed",
        "confidence": 0.9,
        "validFrom": "2026-11-27T15:00:00Z",
        "validTo": None,
        "sources": ["otel_span"],
    }
    graph.replace_history(
        {
            closed_edge["edgeKey"]: [closed_edge],
            open_edge["edgeKey"]: [open_edge],
            post_edge["edgeKey"]: [post_edge],
        },
        recorded_at="2026-11-27T15:01:00Z",
    )
    result = walk_fn(
        graph=graph,
        start_urn="postgres://astronomy-db/astronomy_db.public.shipping",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:40:00Z",
        recorded_as_of="2026-11-27T15:01:00Z",
        min_confidence=0.6,
    )
    assert isinstance(result, dict) and {"path", "nodes", "gaps"}.issubset(result)
    walked_keys = {f"{e['from']} | {e['type']} | {e['to']}" for e in result["path"]}
    assert closed_edge["edgeKey"] in walked_keys
    assert post_edge["edgeKey"] not in walked_keys


def test_t2_fa6_ir4_deterministic_tie_break_across_3_runs(params: dict):
    assert params["detect_resolve"]["score"]["tie_break"] == ["later change first", "then change id"]
    rca_mod = _require_any_module(
        ("lineage.services.rca",),
        wp="WP-42",
        req="IR-4",
    )
    rank_fn = getattr(rca_mod, "rank_candidates", None)
    if rank_fn is None:
        raise _not_implemented_boundary("WP-42", "IR-4", "rank_candidates", "missing RCA ranker function")

    ev_a = {
        "id": "chg-b",
        "kind": "flag_change",
        "subject": "flag://otel-demo/paymentFailure",
        "target_service": "svc://otel-demo/payment",
        "at": "2026-11-27T14:25:00Z",
        "from": "off",
        "to": "50%",
        "away_from_default": True,
        "failing_call_share": 0.5,
    }
    ev_b = {
        "id": "chg-a",
        "kind": "flag_change",
        "subject": "flag://otel-demo/paymentFailure",
        "target_service": "svc://otel-demo/payment",
        "at": "2026-11-27T14:25:00Z",
        "from": "off",
        "to": "25%",
        "away_from_default": True,
        "failing_call_share": 0.5,
    }
    runs = [
        rank_fn(
            first_failing="svc://otel-demo/payment",
            failure_time="2026-11-27T14:26:56Z",
            path_nodes=["svc://otel-demo/checkout", "svc://otel-demo/payment"],
            changes=[ev_a, ev_b],
            failing_calls_by_node={"svc://otel-demo/payment": 0.5},
        )
        for _ in range(3)
    ]
    assert runs[0] == runs[1] == runs[2]
    assert [c["change"]["id"] for c in runs[0]] == ["chg-a", "chg-b"]
    for cand in runs[0]:
        assert set(cand["terms"]) >= {"lineage", "time", "direction", "failing_calls"}
        assert "score" in cand and "path" in cand and "gaps" in cand


def test_t2_fa6_i10_caller_traffic_limitation_caveat_lineage_zero(
    incident_scenarios: dict,
):
    rca_mod = _require_any_module(
        ("lineage.services.rca",),
        wp="WP-42",
        req="IR-4",
    )
    rank_fn = getattr(rca_mod, "rank_candidates", None)
    if rank_fn is None:
        raise _not_implemented_boundary("WP-42", "IR-4", "rank_candidates", "missing RCA ranker function")

    i10 = next(row for row in incident_scenarios["incidents"] if row["id"] == "I10")
    assert i10["family"] == "volume_surge"
    res = rank_fn(
        first_failing="svc://otel-demo/frontend",
        failure_time="2026-11-27T14:55:00Z",
        path_nodes=["svc://otel-demo/frontend", "svc://otel-demo/checkout"],
        changes=[
            {
                "id": "chg-i10",
                "kind": "flag_change",
                "subject": "flag://otel-demo/loadGeneratorFloodHomepage",
                "target_service": "svc://otel-demo/load-generator",
                "at": "2026-11-27T14:51:00Z",
                "from": "off",
                "to": "on",
                "away_from_default": True,
                "failing_call_share": 0.0,
            }
        ],
        failing_calls_by_node={},
    )
    cand = res[0]
    assert cand["terms"]["lineage"] == 0.0
    assert any(
        "caller" in g.lower() or "traffic" in g.lower() or "lineage" in g.lower() or "outside" in g.lower()
        for g in cand.get("gaps", [])
    )


def test_t2_fa6_ir8_circuit_breaker_refuses_non_human_resume_and_skips_non_opted_in(
    fixtures_dir: Path,
):
    rem_mod = _require_any_module(
        ("lineage.services.remediate",),
        wp="WP-43",
        req="IR-8",
    )
    breaker_cls = getattr(rem_mod, "CircuitBreaker", None)
    if breaker_cls is None:
        raise _not_implemented_boundary("WP-43", "IR-8", "CircuitBreaker", "missing CircuitBreaker class")

    jobs = yaml.safe_load((fixtures_dir / "dbt/jobs.yml").read_text(encoding="utf-8"))["jobs"]
    breaker = breaker_cls(jobs)
    decision = breaker.evaluate(failing_nodes={"kafka://otel-demo/orders"})
    assert "orders_mart" in decision["paused_jobs"]
    assert "finance_dashboard_refresh" in decision["not_paused"]

    for non_human in (None, "", "bot:auto-resume", "cron:scheduler", "system"):
        with pytest.raises((PermissionError, ValueError)):
            breaker.resume("orders_mart", actor=non_human, is_human=False)

    resumed = breaker.resume("orders_mart", actor="alice@team-finance-data", is_human=True)
    assert resumed["status"] == "resumed"


def test_t2_fa6_ir9_bad_data_landed_at_equals_exact_change_event_at():
    mttx_mod = _require_any_module(
        ("lineage.services.mttx",),
        wp="WP-44",
        req="IR-9",
    )
    recorder_cls = getattr(mttx_mod, "MttxRecorder", None)
    if recorder_cls is None:
        raise _not_implemented_boundary("WP-44", "IR-9", "MttxRecorder", "missing MTTx recorder")

    exact_injection = "2026-11-27T14:24:55Z"
    record = recorder_cls().record(
        incident_id="I1",
        change_event={"kind": "flag_change", "subject": "flag://otel-demo/paymentFailure", "at": exact_injection},
        alert_fired_at="2026-11-27T14:26:56Z",
        cause_identified_at="2026-11-27T14:27:30Z",
        remediation_completed_at="2026-11-27T14:32:00Z",
        baseline_without_lineage={"alert_fired_at": "2026-11-27T14:35:00Z"},
    )
    assert record["bad_data_landed_at"] == exact_injection
    assert record["alert_fired_at"] == "2026-11-27T14:26:56Z"
    assert record["cause_identified_at"] == "2026-11-27T14:27:30Z"
    assert record["remediation_completed_at"] == "2026-11-27T14:32:00Z"


def test_t2_fa6_ir5_visible_corpus_bars_via_lineage_eval_replay_incidents(
    checks_config: dict,
    golden_graph: dict,
    catalog: dict,
    incident_scenarios: dict,
    params: dict,
    tmp_path: Path,
):
    rca_mod = _require_any_module(
        ("lineage.services.rca",),
        wp="WP-42",
        req="IR-5",
    )
    replay_fn = getattr(rca_mod, "replay_visible_incidents", None)
    if replay_fn is None:
        raise _not_implemented_boundary("WP-42", "IR-5", "replay_visible_incidents", "missing RCA incident replay entrypoint")

    assert params["detect_resolve"]["rank_first_share"] == 0.70
    assert params["detect_resolve"]["rank_top3_share"] == 0.90

    replayed = replay_fn(
        incident_scenarios=incident_scenarios,
        checks_config=checks_config,
        golden_graph=golden_graph,
        catalog=catalog,
    )
    candidate_items = replayed["incidents"] if isinstance(replayed, dict) else replayed
    candidate_path = tmp_path / "rca-incidents.json"
    candidate_path.write_text(json.dumps(candidate_items), encoding="utf-8")

    proc = run_cli(["lineage-eval", "replay", "incidents", "--candidate", str(candidate_path)])
    assert proc.returncode == 0, proc.stdout + proc.stderr
    report = json.loads(proc.stdout)
    assert report["status"] == "pass"
    assert report["rank_first_share"] >= 0.70
    assert report["rank_top3_share"] >= 0.90
    assert len(incident_scenarios["incidents"]) == 10


# ===========================================================================
# FA7: Projections & Read API / Tools (6 tests)
# ===========================================================================


def test_t2_fa7_lineage_changes_duplicate_redelivery_produces_zero_duplicate_projections():
    proj_mod = _require_any_module(
        ("lineage.projections",),
        wp="WP-50",
        req="IN-9",
    )
    projector_cls = getattr(proj_mod, "CatalogProjector", None) or getattr(proj_mod, "ProjectionService", None)
    if projector_cls is None:
        raise _not_implemented_boundary("WP-50", "IN-9", "CatalogProjector", "missing projection service")

    edge_change = {
        "schemaVersion": "2",
        "eventType": "EDGE_CHANGE",
        "recordedAt": "2026-11-27T12:00:00Z",
        "edgeKey": "kafka://otel-demo/orders#order_id | DERIVES | postgres://astronomy-db/astronomy_db.accounting.shipping#order_id",
        "edge": {
            "from": "kafka://otel-demo/orders#order_id",
            "to": "postgres://astronomy-db/astronomy_db.accounting.shipping#order_id",
            "type": "DERIVES",
            "class": "DIRECT",
            "subtype": "IDENTITY",
        },
        "change": "opened",
        "current": {
            "state": "confirmed",
            "confidence": 0.9,
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": None,
            "sources": ["ci_static", "db_span"],
            "expressionHashes": ["sha256:" + ("a" * 64)],
        },
        "causes": [{"kind": "evidence", "ref": "git://aaaaaaa/src/accounting/Consumer.cs"}],
    }
    projector = projector_cls()
    first = projector.apply([edge_change])
    second = projector.apply([edge_change])
    assert len(first) >= 1
    assert len(second) == 0


def test_t2_fa7_horizon_unity_projection_never_overwrites_graph_or_loses_class_subtype():
    proj_mod = _require_any_module(
        ("lineage.projections",),
        wp="WP-50",
        req="XC-4",
    )
    horizon_fn = getattr(proj_mod, "project_to_snowflake_horizon", None)
    unity_fn = getattr(proj_mod, "project_to_unity_catalog", None)
    if horizon_fn is None or unity_fn is None:
        raise _not_implemented_boundary(
            "WP-50",
            "XC-4",
            "project_to_snowflake_horizon / project_to_unity_catalog",
            "missing Horizon/Unity projection adapters",
        )

    changes = [
        {
            "schemaVersion": "2",
            "eventType": "EDGE_CHANGE",
            "recordedAt": "2026-11-27T12:00:00Z",
            "edgeKey": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_order_items#quantity | DERIVES | postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value#item_count",
            "edge": {
                "from": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_order_items#quantity",
                "to": "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value#item_count",
                "type": "DERIVES",
                "class": "DIRECT",
                "subtype": "AGGREGATION",
                "masking": True,
            },
            "change": "opened",
            "current": {
                "state": "verified",
                "confidence": 1.0,
                "validFrom": "2026-11-27T12:00:00Z",
                "validTo": None,
                "sources": ["ci_static", "owner"],
                "expressionHashes": ["sha256:" + ("b" * 64)],
            },
            "causes": [{"kind": "evidence", "ref": "git://aaaaaaa/dbt/models/marts/fct_order_value.sql"}],
        }
    ]
    h_out = horizon_fn(changes)
    u_out = unity_fn(changes)
    assert "AGGREGATION" in json.dumps(h_out) and "DIRECT" in json.dumps(h_out)
    assert "AGGREGATION" in json.dumps(u_out) and "DIRECT" in json.dumps(u_out)


def test_t2_fa7_explain_nonexistent_edge_returns_rfc7807_404_problem(query_api_probe: ApiProbe):
    status, body = query_api_probe.get(
        "/explain",
        params={"edge": "svc://otel-demo/nonexistent | CALLS | svc://otel-demo/ghost"},
        wp="WP-51",
        req="XC-2",
        expected_statuses=(404,),
    )
    assert status == 404
    assert body["title"] and body["detail"]


def test_t2_fa7_upstream_when_backend_down_returns_rfc7807_503_problem(openapi_spec: dict):
    api_mod = _require_any_module(
        ("lineage.services.api", "lineage.api"),
        wp="WP-51",
        req="IA-6",
    )
    create_app = getattr(api_mod, "create_app", None)
    if create_app is None:
        raise _not_implemented_boundary("WP-51", "IA-6", "create_app", "missing API app factory")

    class _DownStore:
        def verify_connectivity(self):
            raise ConnectionError("graph store unreachable")

        def load(self):
            raise ConnectionError("graph store unreachable")

    app = create_app(graph_store=_DownStore())
    probe = ApiProbe(openapi_spec=openapi_spec)
    status, _headers, body = probe._asgi_request(
        app,
        "GET",
        "/upstream",
        params={
            "urn": "svc://otel-demo/checkout",
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:30:00Z",
        },
    )
    assert status == 503
    assert body["title"] and body["detail"]


def test_t2_fa7_xc5_unauthorized_role_redacts_personal_values_keeps_personal_true(
    query_api_probe: ApiProbe,
):
    status, body = query_api_probe.get(
        "/impact",
        params={"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        headers={"Authorization": "Bearer role:viewer"},
        wp="WP-51",
        req="XC-5",
        expected_statuses=(200,),
    )
    assert status == 200
    assert body["downstream"], "Lineage structure must still be shown for unauthorized roles (S-XC-05)"
    personal_targets = [d["target"] for d in body["downstream"] if d["target"].get("personal") is True]
    assert personal_targets, "Personal fields must remain flagged personal: true"
    assert "sampleValue" not in json.dumps(body) and "samples" not in json.dumps(body)


def test_t2_fa7_diff_invalid_timestamp_or_commit_returns_400_problem(query_api_probe: ApiProbe):
    status, body = query_api_probe.get(
        "/diff",
        params={"from": "not-a-timestamp-or-sha", "to": "2026-11-27T12:00:00Z"},
        wp="WP-51",
        req="IN-6",
        expected_statuses=(400,),
    )
    assert status == 400
    assert body["title"] and body["detail"]


# ===========================================================================
# FA8: Terraform Infra & Operations (6 tests)
# ===========================================================================


def test_t2_fa8_infra_policy_check_rejects_wildcard_iam_and_unencrypted_stores_clean_on_real_infra(
    repo_root: Path,
    tmp_path: Path,
):
    policy_script = repo_root / "infra/policy_check.py"
    if not policy_script.is_file():
        raise _not_implemented_boundary("WP-52", "XC-6", "infra/policy_check.py", "missing Terraform policy checker")

    real_proc = run_cli([sys.executable, str(policy_script), str(repo_root / "infra")])
    assert real_proc.returncode == 0, real_proc.stderr
    assert "0 findings" in real_proc.stdout

    bad_infra = tmp_path / "bad-infra"
    bad_infra.mkdir()
    (bad_infra / "bad.tf").write_text(
        'resource "aws_iam_policy" "bad" {\n'
        '  name = "bad"\n'
        '  policy = jsonencode({ Statement = [{ Effect = "Allow", Action = ["*"], Resource = "*" }] })\n'
        '}\n'
        'resource "aws_s3_bucket" "unencrypted" {\n'
        '  bucket = "unencrypted-bucket"\n'
        '}\n',
        encoding="utf-8",
    )
    bad_proc = run_cli([sys.executable, str(policy_script), str(bad_infra)])
    assert bad_proc.returncode != 0
    assert "finding" in bad_proc.stderr.lower()


def test_t2_fa8_infra_zero_production_credentials_in_ci_or_agent_iam_roles(
    repo_root: Path,
):
    infra_dir = repo_root / "infra"
    if not infra_dir.is_dir():
        raise _not_implemented_boundary("WP-52", "XC-6", "infra/", "missing Terraform directory")

    tf_files = sorted(infra_dir.rglob("*.tf"))
    assert tf_files, "Expected Terraform .tf files under infra/"
    combined = "\n".join(p.read_text(encoding="utf-8") for p in tf_files)
    assert "aws_bedrock" in combined.lower() or "bedrock" in combined.lower()
    assert "kms" in combined.lower()
    assert "aws_iam_access_key" not in combined

    eks_irsa_tf = (infra_dir / "modules/platform/eks_irsa/main.tf").read_text(encoding="utf-8")
    bedrock_tf = (infra_dir / "modules/platform/bedrock_egress/main.tf").read_text(encoding="utf-8")
    assert 'data "aws_iam_policy_document" "ci_lineage_runner"' in eks_irsa_tf
    ci_block = eks_irsa_tf.split('data "aws_iam_policy_document" "ci_lineage_runner"', 1)[1].split(
        'resource "aws_iam_role" "ci_lineage_runner"', 1
    )[0]
    assert "secretsmanager:GetSecretValue" not in ci_block
    assert "DenyAllProdStoresSecretsAndKeys" in ci_block
    assert '"secretsmanager:*"' in ci_block

    agent_block = eks_irsa_tf.split('data "aws_iam_policy_document" "model_assisted_extractor_deny"', 1)[1].split(
        'resource "aws_iam_role_policy" "model_assisted_extractor_deny"', 1
    )[0]
    assert "DenyAllDatastoresAndSecrets" in agent_block
    assert '"secretsmanager:*"' in agent_block
    assert "DenyProdDatastoresAndSecretsXC6" in bedrock_tf
    assert '"secretsmanager:*"' in bedrock_tf

    proc = run_cli([sys.executable, str(repo_root / "infra/policy_check.py"), str(infra_dir)])
    assert proc.returncode == 0, proc.stderr
    assert "0 findings" in proc.stdout


def test_t2_fa8_ops_every_alarm_has_explicit_runbook_link_and_valid_schema(repo_root: Path):
    alarms_path = repo_root / "ops/alarms/alarms.yaml"
    runbooks_path = repo_root / "ops/runbooks/runbooks.yaml"
    if not alarms_path.is_file() or not runbooks_path.is_file():
        raise _not_implemented_boundary("WP-53", "IA-6", "ops/alarms & ops/runbooks", "missing ops alarm/runbook catalogs")

    alarms = yaml.safe_load(alarms_path.read_text(encoding="utf-8"))["alarms"]
    runbooks = {rb["id"]: rb for rb in yaml.safe_load(runbooks_path.read_text(encoding="utf-8"))["runbooks"]}
    assert alarms, "Expected at least one alarm in ops/alarms/alarms.yaml"
    for alarm in alarms:
        rb_id = alarm.get("runbook_id")
        step_id = alarm.get("runbook_step")
        assert rb_id in runbooks, f"Alarm {alarm['id']} points to missing runbook {rb_id}"
        steps = {s["step_id"] for s in runbooks[rb_id]["steps"]}
        assert step_id in steps, f"Alarm {alarm['id']} points to missing step {step_id} in {rb_id}"


def test_t2_fa8_fault_injection_broker_down_5m_alarm_and_zero_blocked(
    repo_root: Path,
    tmp_path: Path,
):
    runner_path = repo_root / "ops/fault_injection/runner.py"
    if not runner_path.is_file():
        raise _not_implemented_boundary("WP-53", "XC-3", "ops/fault_injection/runner.py", "missing fault-injection runner")

    out_file = tmp_path / "broker-report.json"
    proc = run_cli(
        [
            sys.executable,
            "-m",
            "ops.fault_injection.runner",
            "--scenario",
            "evidence_broker_down",
            "--work-dir",
            str(tmp_path),
            "--out",
            str(out_file),
        ]
    )
    assert proc.returncode == 0, proc.stderr
    report = json.loads(out_file.read_text(encoding="utf-8"))
    assert report["alarm_fired_within_5m"] is True
    assert report["detection_seconds"] <= 300.0
    assert report["blocked_producers"] == 0
    assert report["blocked_merges"] == 0
    assert report["service_restored"] is True
    assert report["alarms_cleared_after_recovery"] is True


def test_t2_fa8_fault_injection_graph_store_down_5m_alarm_and_zero_blocked_merges(
    repo_root: Path,
    tmp_path: Path,
):
    runner_path = repo_root / "ops/fault_injection/runner.py"
    if not runner_path.is_file():
        raise _not_implemented_boundary("WP-53", "IA-6", "ops/fault_injection/runner.py", "missing fault-injection runner")

    out_file = tmp_path / "graph-report.json"
    proc = run_cli(
        [
            sys.executable,
            "-m",
            "ops.fault_injection.runner",
            "--scenario",
            "graph_store_down",
            "--work-dir",
            str(tmp_path),
            "--out",
            str(out_file),
        ]
    )
    assert proc.returncode == 0, proc.stderr
    report = json.loads(out_file.read_text(encoding="utf-8"))
    assert report["alarm_fired_within_5m"] is True
    assert report["detection_seconds"] <= 300.0
    assert report["blocked_merges"] == 0
    assert report["blocked_producers"] == 0
    assert report["service_restored"] is True


def test_t2_fa8_fault_injection_bad_extractor_release_hold_alarm_and_recovery(
    repo_root: Path,
    tmp_path: Path,
):
    runner_path = repo_root / "ops/fault_injection/runner.py"
    if not runner_path.is_file():
        raise _not_implemented_boundary("WP-53", "IN-2", "ops/fault_injection/runner.py", "missing fault-injection runner")

    for scenario in ("bad_extractor_release", "mass_close_hold"):
        out_file = tmp_path / f"{scenario}-report.json"
        proc = run_cli(
            [
                sys.executable,
                "-m",
                "ops.fault_injection.runner",
                "--scenario",
                scenario,
                "--work-dir",
                str(tmp_path / scenario),
                "--out",
                str(out_file),
            ]
        )
        assert proc.returncode == 0, proc.stderr
        report = json.loads(out_file.read_text(encoding="utf-8"))
        assert report["alarm_fired_within_5m"] is True
        assert report["detection_seconds"] <= 300.0
        assert report["blocked_producers"] == 0
        assert report["blocked_merges"] == 0
        assert report["service_restored"] is True


# ===========================================================================
# FA9: Cross-Cutting Hard Zeros & Contract Conformance (6 tests)
# ===========================================================================


def test_t2_fa9_envelope_v2_rejects_all_7_invalid_examples(
    repo_root: Path,
    schemas: dict,
):
    invalid_dir = repo_root / "factory/specs/evidence/examples/invalid"
    invalid_files = sorted(invalid_dir.glob("*.json"))
    assert len(invalid_files) == 7
    for path in invalid_files:
        payload = json.loads(path.read_text(encoding="utf-8"))
        with pytest.raises(ValidationError):
            validate_schema(schemas, "envelope-v2", payload)
        with pytest.raises(ValueError) as exc_info:
            validate_event(payload)
        assert "4432-8015-6152-0454" not in str(exc_info.value)


def test_t2_fa9_unit_snapshot_rejects_incomplete_and_path_traversal_objectref(
    schemas: dict,
    tmp_path: Path,
):
    valid = {
        "schemaVersion": "1",
        "eventType": "UNIT_SNAPSHOT_COMPLETE",
        "route": {"repository": "opentelemetry-demo", "stage": "merged", "pr": None},
        "unit": {
            "urn": "unit://git/opentelemetry-demo/src/checkout",
            "contentHash": "sha256:" + ("1" * 64),
            "commit": "f" * 40,
        },
        "producer": "lineage-extractors/go-assembly@0.1.0",
        "generation": 1,
        "requestId": "req-1",
        "validAt": "2026-11-27T12:00:00Z",
        "complete": True,
        "deleted": False,
        "eventCount": 0,
        "eventsHash": "sha256:" + ("2" * 64),
        "objectRef": "snapshot://sha256/" + ("3" * 64),
    }

    incomplete = deepcopy(valid)
    incomplete["complete"] = False
    with pytest.raises(ValidationError):
        validate_schema(schemas, "unit-snapshot", incomplete)

    traversal = deepcopy(valid)
    traversal["objectRef"] = "snapshot://sha256/../../etc/passwd"
    with pytest.raises(ValidationError):
        validate_schema(schemas, "unit-snapshot", traversal)

    real_dir = tmp_path / "real"
    real_dir.mkdir()
    symlink_root = tmp_path / "sym-root"
    symlink_root.symlink_to(real_dir)
    with pytest.raises(ValueError, match="symlink"):
        SnapshotPublisher(symlink_root)


def test_t2_fa9_lineage_repo_rejects_all_5_invalid_onboarding_fixtures_exit_0(
    fixtures_dir: Path,
    schemas: dict,
):
    invalid_dir = fixtures_dir / "onboarding/invalid"
    cases = [
        ("missing-owner.lineage.yaml", "owner"),
        ("service-name-not-runtime-form.lineage.yaml", "services[0].name"),
        ("unknown-extractor.lineage.yaml", "services[0].extractors[0]"),
        ("over-budget.lineage.yaml", "build.max_minutes"),
        ("nothing-to-scan.lineage.yaml", "services, schemas or projects"),
    ]
    for filename, expected_field in cases:
        cfg_path = invalid_dir / filename
        raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        with pytest.raises(ValidationError):
            validate_schema(schemas, "lineage-repo", raw)
        proc = run_cli(["lineage-ci", "validate", "--config", str(cfg_path)])
        assert proc.returncode == 0
        assert expected_field in proc.stdout


def test_t2_fa9_xc6_llm_egress_rejects_runtime_rows_credentials_and_unapproved_hosts():
    ma_mod = _require_any_module(
        ("lineage.extractors.model_assisted",),
        wp="WP-29",
        req="XC-6",
    )
    egress_guard = getattr(ma_mod, "validate_egress", None) or getattr(ma_mod, "check_egress", None)
    if egress_guard is None:
        raise _not_implemented_boundary("WP-29", "XC-6", "validate_egress", "missing LLM egress policy guard")

    for bad_endpoint, bad_payload in [
        ("https://api.openai.com/v1/responses", "package main"),
        ("https://bedrock-runtime.us-east-1.amazonaws.com/model/invoke", "AWS_SECRET_ACCESS_KEY=secret123"),
        ("https://bedrock-runtime.us-east-1.amazonaws.com/model/invoke", "postgres://admin:supersecret@prod-db:5432/app"),
        ("https://bedrock-runtime.us-east-1.amazonaws.com/model/invoke", '{"row": {"credit_card": "4432-8015-6152-0454"}}'),
    ]:
        with pytest.raises(ValueError):
            egress_guard(endpoint=bad_endpoint, payload=bad_payload)


def test_t2_fa9_xc1_end_to_end_literal_sentinel_scan_archive_graph_and_api(
    e2e_runtime_env: dict,
    schemas: dict,
):
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    sentinels = ["SENTINEL_CARD_4432_9988", "SENTINEL_EMAIL_ZAP99", "SENTINEL_ZIP_99999"]
    traces = {
        "resourceSpans": [
            {
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "accounting"}}]},
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": "t-e2e-xc1",
                                "spanId": "s-e2e-xc1",
                                "kind": 3,
                                "startTimeUnixNano": str(BASE_NS),
                                "attributes": [
                                    {"key": "db.system.name", "value": {"stringValue": "postgresql"}},
                                    {"key": "db.namespace", "value": {"stringValue": "astronomy_db"}},
                                    {
                                        "key": "db.query.text",
                                        "value": {
                                            "stringValue": (
                                                f"INSERT INTO accounting.shipping (order_id, street_address, zip_code) "
                                                f"VALUES ('{sentinels[0]}', '{sentinels[1]}', '{sentinels[2]}')"
                                            )
                                        },
                                    },
                                ],
                            }
                        ]
                    }
                ],
            }
        ]
    }
    res = ah.collect_postgres_access(export_documents={"traces.jsonl": [traces]})
    pipeline = e2e_runtime_env["make_pipeline"]()
    for ev in res.events:
        validate_schema(schemas, "envelope-v2", ev)
        pipeline.process(ev, recorded_at=ev["eventTime"])

    graph_file = e2e_runtime_env["out_dir"] / "graph-snapshot.json"
    graph_file.write_text(
        json.dumps(pipeline.engine.graph.as_of("2026-11-27T14:20:00Z")),
        encoding="utf-8",
    )
    assert_zero_payload_sentinels(
        [e2e_runtime_env["archive_dir"], graph_file],
        sentinels,
    )


def test_t2_fa9_xc3_evidence_emitter_full_queue_and_stopped_broker_non_blocking():
    sample_event = _make_static_event()
    gate = threading.Event()

    def _blocked_transport(_event: dict) -> None:
        gate.wait(timeout=0.5)
        raise ConnectionError("broker stopped")

    emitter = EvidenceEmitter(_blocked_transport, max_queue=2)
    latencies_ns: list[int] = []
    try:
        for _ in range(200):
            t0 = time.perf_counter_ns()
            emitter.emit(sample_event)
            latencies_ns.append(time.perf_counter_ns() - t0)
    finally:
        gate.set()
        emitter.close(timeout=0.5)

    p99_ms = sorted(latencies_ns)[int(len(latencies_ns) * 0.99)] / 1_000_000.0
    assert p99_ms < 5.0
    assert emitter.dropped > 0
    assert emitter.emit(sample_event) is False
