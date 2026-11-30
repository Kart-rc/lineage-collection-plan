"""Wave 2 static extractors test suite: WP-20 (dbt-sql), WP-21 (protobuf), WP-28 (bi-exposure)."""
from __future__ import annotations

import ast
from datetime import datetime, timezone
import json
from pathlib import Path
import platform
import time

import pytest

from lineage.ci import _finalize_events, _hash_files
from lineage.config import repository_root
from lineage.evidence import prepare_event, validate_event
from lineage.extractors.bi import (
    BIMetadataAdapter,
    BiExposureExtractor,
    DbtExposureAdapter,
    ExposureDataset,
    ExposureFieldMapping,
    conformance_fixture as bi_conformance_fixture,
    extractor as bi_extractor,
)
from lineage.extractors.dbt_sql import (
    conformance_fixture as dbt_conformance_fixture,
    extractor as dbt_extractor,
)
from lineage.extractors.protobuf import (
    LocalSchemaRegistryTwin,
    SchemaRegistryWatcher,
    conformance_fixture as proto_conformance_fixture,
    decode_file_descriptor_set,
    diff_descriptors,
    encode_file_descriptor_set,
    extractor as proto_extractor,
    parse_proto_text,
)
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.plugins import (
    ExtractContext,
    InputRef,
    RepoView,
    UnitRef,
    _accuracy_floor,
    canonical,
    check_conformance,
    checked_path,
    digest,
)
import lineage.plugins as plugins_mod
from lineage.urn import normalize as normalize_urn

ROOT = repository_root()
DBT_FIXTURE_DIR = ROOT / "fixtures/otel-demo-3.1.0/dbt"
GOLDEN_GRAPH_PATH = ROOT / "fixtures/otel-demo-3.1.0/golden-graph.json"
JAFFLE_SHOP_DIR = Path("/tmp/lineage-external-repos/jaffle-shop")
EXTERNAL_DEMO_PROTO = Path("/tmp/lineage-external-repos/opentelemetry-demo/pb/demo.proto")

FORBIDDEN_IMPORTS = {
    "socket",
    "subprocess",
    "multiprocessing",
    "threading",
    "http",
    "urllib",
    "requests",
    "boto3",
    "ctypes",
    "concurrent",
    "asyncio",
}


def _repo_from_dir(base_dir: Path, prefix: str, *, config: dict, exclude: tuple[str, ...] = ()) -> RepoView:
    files = {}
    for p in sorted(base_dir.rglob("*")):
        if not p.is_file() or ".git" in p.parts:
            continue
        rel = p.relative_to(base_dir).as_posix()
        key = f"{prefix}/{rel}" if prefix else rel
        files[key] = p.read_bytes()
    return RepoView("d" * 40, "2026-11-28T12:00:00Z", files, exclude=exclude, config=config)


# ---------------------------------------------------------------------------
# 1. Shared Conformance, Purity, envelope-v2, and ci.py Ownership Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "plugin,fixture_fn,pkg_dir",
    [
        (dbt_extractor, dbt_conformance_fixture, "dbt_sql"),
        (proto_extractor, proto_conformance_fixture, "protobuf"),
        (bi_extractor, bi_conformance_fixture, "bi"),
    ],
)
def test_shared_offline_conformance_and_ast_purity(plugin, fixture_fn, pkg_dir):
    fixture = fixture_fn()
    floor = _accuracy_floor(plugin.name)
    assert 0 < fixture.deadline_seconds <= 5.0
    assert floor["precision"] <= fixture.minimum_precision <= 1.0
    assert floor["recall"] <= fixture.minimum_recall <= 1.0

    # AST import purity check: zero network/subprocess/thread imports
    pkg_root = ROOT / "src/lineage/extractors" / pkg_dir
    py_files = sorted(pkg_root.glob("*.py"))
    assert py_files
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    assert top not in FORBIDDEN_IMPORTS, f"{py_file.name} imports {top}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".")[0]
                assert top not in FORBIDDEN_IMPORTS, f"{py_file.name} imports {top}"

    # 3 deterministic runs within budget
    t0 = time.monotonic()
    runs = [list(plugin.extract(fixture.unit, ExtractContext(fixture.repo, time.monotonic() + fixture.deadline_seconds))) for _ in range(3)]
    elapsed = time.monotonic() - t0
    assert elapsed < fixture.deadline_seconds
    assert len({canonical(r) for r in runs}) == 1

    # Schema & envelope-v2 invariants (no weight, source=ci_static, replaces=unit, valid unit)
    variants = [
        list(plugin.extract(fixture.unit, ExtractContext(r, time.monotonic() + fixture.deadline_seconds)))
        for r in (fixture.reformatted, fixture.renamed)
    ]
    unreadable = list(plugin.extract(fixture.unreadable, ExtractContext(fixture.repo, time.monotonic() + fixture.deadline_seconds)))
    for batch in runs + variants + [unreadable]:
        assert batch
        for ev in batch:
            assert "weight" not in ev.get("evidence", {})
            assert ev["evidence"]["source"] == "ci_static"
            assert ev["evidence"]["replaces"] == "unit"
            assert ev["unit"]["urn"] == fixture.unit.urn
            assert ev["unit"]["commit"] == fixture.repo.commit
            prepared = prepare_event(ev)
            validate_event(prepared)

    # Golden precision/recall
    edges = {canonical(ev["edge"]) for ev in runs[0]}
    golden = {canonical(edge) for edge in fixture.expected_edges}
    precision = len(edges & golden) / len(edges)
    recall = len(edges & golden) / len(golden)
    assert precision >= fixture.minimum_precision
    assert recall >= fixture.minimum_recall

    # Metamorphic invariance
    for var_events in variants:
        assert {canonical(ev["edge"]) for ev in var_events} == edges

    # Opaque fallback on unreadable unit
    assert bool(unreadable) and all(ev.get("edge", {}).get("opaque") for ev in unreadable)

    # ci._finalize_events + MergeEngine UnitSnapshot round-trip
    content_hash = _hash_files(fixture.repo, fixture.unit.files)
    input_hash = digest({
        "schemas": _hash_files(fixture.repo, [ref.path for ref in plugin.inputs(fixture.unit)]),
        "identity": {"name": fixture.unit.name, "kind": fixture.unit.kind, "environment": fixture.unit.environment},
    })
    finalized = _finalize_events(runs[0], fixture.unit, fixture.repo, plugin, content_hash, input_hash, pr=None)
    snap = UnitSnapshot.build(
        unit=fixture.unit.urn,
        producer=f"lineage-extractors/{plugin.name}@{plugin.version}",
        generation=1,
        valid_at=fixture.repo.timestamp,
        recorded_at=fixture.repo.timestamp,
        events=finalized,
    )
    engine = MergeEngine()
    res = engine.replace_unit(snap)
    assert not res.held


@pytest.mark.parametrize(
    "plugin,fixture_fn",
    [
        (dbt_extractor, dbt_conformance_fixture),
        (proto_extractor, proto_conformance_fixture),
        (bi_extractor, bi_conformance_fixture),
    ],
)
def test_check_conformance_simulated_isolated_on_macos(plugin, fixture_fn, monkeypatch):
    monkeypatch.setattr(plugins_mod, "isolated", lambda call, _timeout: call())
    results = check_conformance(plugin, fixture_fn())
    assert all(results.values()), f"Conformance check failed for {plugin.name}: {results}"


@pytest.mark.skipif(platform.system() != "Linux", reason="Linux seccomp isolation")
@pytest.mark.parametrize(
    "plugin,fixture_fn",
    [
        (dbt_extractor, dbt_conformance_fixture),
        (proto_extractor, proto_conformance_fixture),
        (bi_extractor, bi_conformance_fixture),
    ],
)
def test_check_conformance_linux_seccomp_isolated(plugin, fixture_fn):
    results = check_conformance(plugin, fixture_fn())
    assert all(results.values()), f"Linux isolated conformance failed for {plugin.name}: {results}"


def test_ci_unit_urn_and_disjoint_ownership_dbt_vs_bi():
    config = {
        "version": 1,
        "repository": "lineage-collection-plan",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "fixtures/otel-demo-3.1.0/dbt"}],
    }
    repo = _repo_from_dir(DBT_FIXTURE_DIR, "fixtures/otel-demo-3.1.0/dbt", config=config)
    paths = ["fixtures/otel-demo-3.1.0/dbt"]

    dbt_units = dbt_extractor.detect(repo, paths)
    bi_units = bi_extractor.detect(repo, paths)
    assert len(dbt_units) == 1
    assert len(bi_units) == 1

    dbt_u = dbt_units[0]
    bi_u = bi_units[0]

    assert dbt_u.urn == f"unit://git/lineage-collection-plan/{checked_path(dbt_u.path)}"
    assert bi_u.urn == f"unit://git/lineage-collection-plan/{checked_path(bi_u.path)}"
    assert dbt_u.urn != bi_u.urn
    assert set(dbt_u.files) <= set(repo.files(dbt_u.path))
    assert set(bi_u.files) <= set(repo.files(bi_u.path))
    assert not (set(dbt_u.files) & set(bi_u.files))
    assert all(not f.endswith(("exposures.yml", "exposures.yaml")) for f in dbt_u.files)


# ---------------------------------------------------------------------------
# 2. WP-20 (dbt-sql) Specific Tests
# ---------------------------------------------------------------------------


def test_dbt_sql_golden_dbt_30_direct_5_indirect_and_bl5():
    config = {
        "version": 1,
        "repository": "lineage-collection-plan",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "fixtures/otel-demo-3.1.0/dbt"}],
    }
    repo = _repo_from_dir(DBT_FIXTURE_DIR, "fixtures/otel-demo-3.1.0/dbt", config=config)
    unit = dbt_extractor.detect(repo, ["fixtures/otel-demo-3.1.0/dbt"])[0]
    events = list(dbt_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))

    observed_direct = set()
    observed_indirect = set()
    fct_indirect = []
    stg_shipping_cols = set()

    for ev in events:
        prepare_event(ev)
        f_ds = f"{ev['edge']['from']['namespace']}/{ev['edge']['from']['name']}"
        t_ds = f"{ev['edge']['to']['namespace']}/{ev['edge']['to']['name']}"
        for el in ev["edge"]["elements"]:
            assert el["exprHash"].startswith("sha256:")
            if el["class"] == "DIRECT":
                observed_direct.add((normalize_urn(f"{f_ds}#{el['from']}"), normalize_urn(f"{t_ds}#{el['to']}"), el["subtype"]))
                if t_ds.endswith(".stg_shipping"):
                    stg_shipping_cols.add(el["to"])
            else:
                assert el["to"] is None
                observed_indirect.add((normalize_urn(f"{f_ds}#{el['from']}"), normalize_urn(t_ds), el["subtype"]))
                if t_ds.endswith(".fct_order_value"):
                    fct_indirect.append((el["from"], el["subtype"]))

    golden = json.loads((DBT_FIXTURE_DIR / "golden-dbt.json").read_text())
    expected_direct = {
        (normalize_urn(e["from"]), normalize_urn(e["to"]), e["subtype"])
        for e in golden["field_edges"]
        if e["class"] == "DIRECT"
    }
    expected_indirect = {
        (normalize_urn(e["from"]), normalize_urn(e["to"]), e["subtype"])
        for e in golden["field_edges"]
        if e["class"] == "INDIRECT"
    }

    assert len(observed_direct) == 30
    assert len(observed_indirect) == 5
    assert observed_direct == expected_direct
    assert observed_indirect == expected_indirect
    assert len(fct_indirect) == 4  # BL-5: stored once per (source_element, subtype, target_dataset)
    assert len(stg_shipping_cols) == 10


def test_dbt_sql_select_star_ddl_expansion_sin04():
    config = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "dbt"}],
        "schemas": [{"kind": "sql-ddl", "path": "src/postgresql/init.sql"}],
    }
    repo_base = _repo_from_dir(DBT_FIXTURE_DIR, "dbt", config=config)
    ddl_v1 = b"""
CREATE TABLE accounting.shipping (
    shipping_tracking_id TEXT PRIMARY KEY,
    shipping_cost_currency_code TEXT NOT NULL,
    shipping_cost_units BIGINT NOT NULL,
    shipping_cost_nanos INT NOT NULL,
    street_address TEXT,
    city TEXT,
    state TEXT,
    country TEXT,
    zip_code TEXT,
    order_id TEXT NOT NULL
);
"""
    ddl_v2 = ddl_v1.replace(b"order_id TEXT NOT NULL\n);", b"order_id TEXT NOT NULL,\n    delivery_window TEXT\n);")

    repo1 = RepoView(repo_base.commit, repo_base.timestamp, {**repo_base._files, "src/postgresql/init.sql": ddl_v1}, config=config)
    repo2 = RepoView(repo_base.commit, repo_base.timestamp, {**repo_base._files, "src/postgresql/init.sql": ddl_v2}, config=config)

    u1 = dbt_extractor.detect(repo1, ["dbt"])[0]
    u2 = dbt_extractor.detect(repo2, ["dbt"])[0]
    assert InputRef("src/postgresql/init.sql") in dbt_extractor.inputs(u1)

    ev1 = list(dbt_extractor.extract(u1, ExtractContext(repo1, time.monotonic() + 5.0)))
    ev2 = list(dbt_extractor.extract(u2, ExtractContext(repo2, time.monotonic() + 5.0)))

    cols1 = {el["to"] for ev in ev1 if ev["edge"]["to"]["name"].endswith(".stg_shipping") for el in ev["edge"]["elements"]}
    cols2 = {el["to"] for ev in ev2 if ev["edge"]["to"]["name"].endswith(".stg_shipping") for el in ev["edge"]["elements"]}
    assert len(cols1) == 10
    assert len(cols2) == 11
    assert "delivery_window" in cols2


def test_dbt_sql_c8_metamorphic_invariance_cte_reorder_alias_and_expr_change():
    fixture = dbt_conformance_fixture()
    multi_cte_v1 = b"""with
alpha as (
    select order_id, sum(quantity) as item_count
    from {{ ref('stg_order_items') }}
    group by order_id
),
beta as (
    select order_id, sum(line_total) as items_value, min(currency_code) as currency_code
    from {{ ref('stg_order_items') }}
    group by order_id
)
select
    o.order_id,
    a.item_count,
    b.items_value,
    s.shipping_cost_units + s.shipping_cost_nanos / 1e9 as shipping_cost,
    b.items_value + s.shipping_cost_units + s.shipping_cost_nanos / 1e9 as order_value,
    b.currency_code,
    s.country
from {{ ref('stg_orders') }} as o
join alpha as a on a.order_id = o.order_id
join beta as b on b.order_id = o.order_id
join {{ ref('stg_shipping') }} as s on s.order_id = o.order_id
"""
    # Reordered CTEs, renamed CTEs, renamed aliases, comments, upper-case keywords
    multi_cte_v2 = b"""-- Reordered & renamed CTEs
WITH
second_cte AS (
    SELECT order_id, SUM(line_total) AS items_value, MIN(currency_code) AS currency_code
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),
first_cte AS (
    SELECT order_id, SUM(quantity) AS item_count
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
)
SELECT
    ord.order_id,
    f.item_count,
    sc.items_value,
    ship.shipping_cost_units + ship.shipping_cost_nanos / 1e9 AS shipping_cost,
    sc.items_value + ship.shipping_cost_units + ship.shipping_cost_nanos / 1e9 AS order_value,
    sc.currency_code,
    ship.country
FROM {{ ref('stg_orders') }} AS ord
JOIN first_cte AS f ON f.order_id = ord.order_id
JOIN second_cte AS sc ON sc.order_id = ord.order_id
JOIN {{ ref('stg_shipping') }} AS ship ON ship.order_id = ord.order_id
"""
    changed_logic = multi_cte_v1.replace(b"1e9", b"1e6")

    r1 = RepoView(fixture.repo.commit, fixture.repo.timestamp, {**fixture.repo._files, "dbt/models/marts/fct_order_value.sql": multi_cte_v1}, config=fixture.repo.config)
    r2 = RepoView(fixture.repo.commit, fixture.repo.timestamp, {**fixture.repo._files, "dbt/models/marts/fct_order_value.sql": multi_cte_v2}, config=fixture.repo.config)
    r3 = RepoView(fixture.repo.commit, fixture.repo.timestamp, {**fixture.repo._files, "dbt/models/marts/fct_order_value.sql": changed_logic}, config=fixture.repo.config)

    e1 = [ev["edge"] for ev in dbt_extractor.extract(fixture.unit, ExtractContext(r1, time.monotonic() + 5.0))]
    e2 = [ev["edge"] for ev in dbt_extractor.extract(fixture.unit, ExtractContext(r2, time.monotonic() + 5.0))]
    e3 = [ev["edge"] for ev in dbt_extractor.extract(fixture.unit, ExtractContext(r3, time.monotonic() + 5.0))]
    assert e1 == e2
    assert e1 != e3


def test_dbt_sql_manifest_reuse_and_opaque_fallback():
    fixture = dbt_conformance_fixture()
    manifest = {
        "sources": {
            "source.otel_orders.accounting.custom_src": {
                "source_name": "accounting",
                "name": "custom_src",
                "database": "astronomy_db",
                "schema": "accounting",
                "columns": {"col_a": {}, "col_b": {}},
            }
        },
        "nodes": {
            "model.otel_orders.stg_orders": {
                "resource_type": "model",
                "name": "stg_orders",
                "database": "astronomy_db",
                "schema": "analytics_staging",
                "compiled_code": 'select order_id from astronomy_db.accounting."order"',
            }
        },
    }
    cfg_reuse = {**fixture.repo.config, "build": {"reuse_artifacts": True, "max_minutes": 5}}
    cfg_no_reuse = {**fixture.repo.config, "build": {"reuse_artifacts": False, "max_minutes": 5}}

    # Put manifest compiled_code with an additional column when reused
    manifest["nodes"]["model.otel_orders.stg_orders"]["compiled_code"] = (
        'select order_id, order_id as order_key from astronomy_db.accounting."order"'
    )
    files_with_manifest = {
        **fixture.repo._files,
        "dbt/target/manifest.json": json.dumps(manifest).encode(),
    }
    repo_reuse = RepoView(fixture.repo.commit, fixture.repo.timestamp, files_with_manifest, config=cfg_reuse)
    repo_no_reuse = RepoView(fixture.repo.commit, fixture.repo.timestamp, files_with_manifest, config=cfg_no_reuse)

    u_reuse = dbt_extractor.detect(repo_reuse, ["dbt"])[0]
    u_no_reuse = dbt_extractor.detect(repo_no_reuse, ["dbt"])[0]

    ev_reuse = list(dbt_extractor.extract(u_reuse, ExtractContext(repo_reuse, time.monotonic() + 5.0)))
    ev_no_reuse = list(dbt_extractor.extract(u_no_reuse, ExtractContext(repo_no_reuse, time.monotonic() + 5.0)))

    stg_orders_reuse = [el["to"] for ev in ev_reuse if ev["edge"]["to"]["name"].endswith(".stg_orders") for el in ev["edge"]["elements"]]
    stg_orders_no_reuse = [el["to"] for ev in ev_no_reuse if ev["edge"]["to"]["name"].endswith(".stg_orders") for el in ev["edge"]["elements"]]
    assert "order_key" in stg_orders_reuse
    assert "order_key" not in stg_orders_no_reuse

    # Unresolved dynamic Jinja SQL emits opaque without raising and without leaking SQL
    sentinel = "SECRET_SQL_LITERAL_999"
    dynamic_sql = f"{{% if execute %}} select '{sentinel}' as x from {{{{ source('accounting', 'order') }}}} {{% endif %}}".encode()
    repo_dyn = RepoView(
        fixture.repo.commit,
        fixture.repo.timestamp,
        {**fixture.repo._files, "dbt/models/staging/stg_orders.sql": dynamic_sql},
        config=fixture.repo.config,
    )
    dyn_events = list(dbt_extractor.extract(fixture.unit, ExtractContext(repo_dyn, time.monotonic() + 5.0)))
    opaques = [ev for ev in dyn_events if ev["edge"].get("opaque")]
    assert len(opaques) == 1
    assert opaques[0]["edge"]["opaque"][0]["reason"] == "DYNAMIC_SQL"
    assert sentinel not in json.dumps(dyn_events)


@pytest.mark.skipif(not JAFFLE_SHOP_DIR.is_dir(), reason="jaffle-shop external corpus unavailable")
def test_dbt_sql_jaffle_shop_corpus_sample_precision():
    config = {
        "version": 1,
        "repository": "jaffle-shop",
        "environment": "dev",
        "owner": "team-data",
        "projects": [{"kind": "dbt", "path": "."}],
    }
    repo = _repo_from_dir(JAFFLE_SHOP_DIR, "", config=config)
    units = dbt_extractor.detect(repo, ["."])
    assert len(units) == 1
    events = list(dbt_extractor.extract(units[0], ExtractContext(repo, time.monotonic() + 5.0)))
    assert events
    non_spine = [ev for ev in events if not ev["edge"]["to"]["name"].endswith(".metricflow_time_spine")]
    spine = [ev for ev in events if ev["edge"]["to"]["name"].endswith(".metricflow_time_spine")]
    assert non_spine
    assert all(not ev["edge"].get("opaque") for ev in non_spine)
    assert len(spine) == 1 and spine[0]["edge"].get("opaque")
    for ev in events:
        prepare_event(ev)

    observed = set()
    for ev in events:
        f_name = ev["edge"]["from"]["name"].split(".")[-1]
        t_name = ev["edge"]["to"]["name"].split(".")[-1]
        for el in ev["edge"].get("elements", []):
            observed.add((f_name, el["from"], t_name, el["to"], el["class"], el["subtype"]))

    # Curated sample assertions across staging, macros (cents_to_dollars, dbt.date_trunc,
    # dbt_utils.generate_surrogate_key), and marts (orders.*, GROUP BY 1, WINDOW)
    curated_expected = {
        ("raw_orders", "id", "stg_orders", "order_id", "DIRECT", "IDENTITY"),
        ("raw_orders", "subtotal", "stg_orders", "subtotal", "DIRECT", "TRANSFORMATION"),
        ("raw_orders", "ordered_at", "stg_orders", "ordered_at", "DIRECT", "TRANSFORMATION"),
        ("raw_supplies", "id", "stg_supplies", "supply_uuid", "DIRECT", "TRANSFORMATION"),
        ("raw_supplies", "sku", "stg_supplies", "supply_uuid", "DIRECT", "TRANSFORMATION"),
        ("raw_supplies", "cost", "stg_supplies", "supply_cost", "DIRECT", "TRANSFORMATION"),
        ("stg_orders", "order_id", "orders", "order_id", "DIRECT", "IDENTITY"),
        ("stg_orders", "customer_id", "orders", "customer_order_number", "DIRECT", "TRANSFORMATION"),
        ("stg_orders", "customer_id", "orders", None, "INDIRECT", "WINDOW"),
        ("order_items", "supply_cost", "orders", "order_cost", "DIRECT", "AGGREGATION"),
        ("order_items", "order_id", "orders", None, "INDIRECT", "GROUP_BY"),
        ("orders", "order_total", "customers", "lifetime_spend", "DIRECT", "AGGREGATION"),
    }
    hits = curated_expected & observed
    assert len(hits) / len(curated_expected) >= 0.90
    assert hits == curated_expected


# ---------------------------------------------------------------------------
# 3. WP-21 (protobuf) Specific Tests
# ---------------------------------------------------------------------------


def test_protobuf_wire_roundtrip_and_golden_22_api_15_kafka():
    fixture = proto_conformance_fixture()
    proto_text = fixture.repo.read_text("pb/demo.proto")
    fds_text = parse_proto_text(proto_text, filename="pb/demo.proto")
    wire_bytes = encode_file_descriptor_set(fds_text)
    fds_wire = decode_file_descriptor_set(wire_bytes)
    assert fds_wire == fds_text

    # Compare extraction from .proto text vs compiled FileDescriptorSet artifact
    cfg_bin = {
        **fixture.repo.config,
        "build": {"reuse_artifacts": True, "max_minutes": 5},
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto", "artifact": "pb/demo.pb"}],
    }
    repo_bin = RepoView(
        fixture.repo.commit,
        fixture.repo.timestamp,
        {"pb/demo.proto": b"invalid_should_use_artifact", "pb/demo.pb": wire_bytes},
        config=cfg_bin,
    )
    unit_bin = proto_extractor.detect(repo_bin, ["pb/demo.proto"])[0]
    ev_text = list(proto_extractor.extract(fixture.unit, ExtractContext(fixture.repo, time.monotonic() + 5.0)))
    ev_bin = list(proto_extractor.extract(unit_bin, ExtractContext(repo_bin, time.monotonic() + 5.0)))
    assert [e["edge"] for e in ev_text] == [e["edge"] for e in ev_bin]

    emitted_urns = set()
    for ev in ev_text:
        ds = f"{ev['edge']['to']['namespace']}/{ev['edge']['to']['name']}"
        for el in ev["edge"]["elements"]:
            emitted_urns.add(normalize_urn(f"{ds}#{el['to']}"))

    golden = json.loads(GOLDEN_GRAPH_PATH.read_text())
    golden_api = {
        normalize_urn(e[k])
        for e in golden["field_edges"] + golden.get("gated_field_edges", [])
        for k in ("from", "to")
        if e[k].startswith("api://") and "#" in e[k]
    }
    golden_kafka = {
        normalize_urn(e[k])
        for e in golden["field_edges"] + golden.get("gated_field_edges", [])
        for k in ("from", "to")
        if e[k].startswith("kafka://") and "#" in e[k]
    }
    assert len(golden_api) == 22
    assert len(golden_kafka) == 15
    assert golden_api <= emitted_urns
    assert golden_kafka <= emitted_urns


@pytest.mark.skipif(not EXTERNAL_DEMO_PROTO.is_file(), reason="external demo.proto unavailable")
def test_protobuf_external_full_demo_proto():
    proto_bytes = EXTERNAL_DEMO_PROTO.read_bytes()
    repo = RepoView(
        "e" * 40,
        "2026-11-28T00:00:00Z",
        {"pb/demo.proto": proto_bytes},
        config={
            "version": 1,
            "repository": "opentelemetry-demo",
            "environment": "otel-demo",
            "owner": "team-platform",
            "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
        },
    )
    unit = proto_extractor.detect(repo, ["pb/demo.proto"])[0]
    events = list(proto_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))
    emitted = {
        normalize_urn(f"{ev['edge']['to']['namespace']}/{ev['edge']['to']['name']}#{el['to']}")
        for ev in events
        for el in ev["edge"]["elements"]
    }
    golden = json.loads(GOLDEN_GRAPH_PATH.read_text())
    golden_api = {
        normalize_urn(e[k])
        for e in golden["field_edges"] + golden.get("gated_field_edges", [])
        for k in ("from", "to")
        if e[k].startswith("api://") and "#" in e[k]
    }
    golden_kafka = {
        normalize_urn(e[k])
        for e in golden["field_edges"] + golden.get("gated_field_edges", [])
        for k in ("from", "to")
        if e[k].startswith("kafka://") and "#" in e[k]
    }
    assert golden_api <= emitted
    assert golden_kafka <= emitted


def test_protobuf_diff_descriptors_c1_c2_c10_c11_c13():
    base_proto = proto_conformance_fixture().repo.read_text("pb/demo.proto")
    base_fds = parse_proto_text(base_proto)

    # C1: Address.zip_code int32 -> string
    old_c1 = parse_proto_text(base_proto.replace("string zip_code = 5;", "int32 zip_code = 5;"))
    c1_changes = diff_descriptors(old_c1, base_fds)
    assert len(c1_changes) == 1
    c1 = c1_changes[0]
    assert c1.kind == "retyped"
    assert c1.wire_compatible is False
    assert c1.message == "Address" and c1.field_number == 5
    assert c1.old_type == "int32" and c1.new_type == "string"
    assert "api://otel-demo/checkout/PlaceOrder/request#address.zip_code" in c1.elements
    assert "kafka://otel-demo/orders#shipping_address.zip_code" in c1.elements

    # C2: package hipstershop -> oteldemo (wire-compatible, build-breaking, 0 element changes)
    old_c2 = parse_proto_text(base_proto.replace("package oteldemo;", "package hipstershop;"))
    c2_changes = diff_descriptors(old_c2, base_fds)
    assert len(c2_changes) == 1
    c2 = c2_changes[0]
    assert c2.kind == "package_renamed"
    assert c2.wire_compatible is True
    assert c2.build_breaking is True
    assert c2.elements == ()

    # C10: field-number-preserving rename shipping_tracking_id -> tracking_id (field 2)
    new_c10 = parse_proto_text(base_proto.replace("string shipping_tracking_id = 2;", "string tracking_id = 2;"))
    c10_changes = diff_descriptors(base_fds, new_c10)
    assert len(c10_changes) == 1
    c10 = c10_changes[0]
    assert c10.kind == "renamed"
    assert c10.wire_compatible is True
    assert c10.build_breaking is True
    assert c10.field_number == 2
    assert c10.old_name == "shipping_tracking_id" and c10.new_name == "tracking_id"
    assert "kafka://otel-demo/orders#shipping_tracking_id" in c10.elements
    assert "kafka://otel-demo/orders#tracking_id" in c10.new_elements

    # C11: CartItem.quantity int32 -> int64
    new_c11 = parse_proto_text(base_proto.replace("int32 quantity = 2;", "int64 quantity = 2;"))
    c11_changes = diff_descriptors(base_fds, new_c11)
    assert len(c11_changes) == 1
    c11 = c11_changes[0]
    assert c11.kind == "retyped"
    assert c11.wire_compatible is False
    assert c11.old_type == "int32" and c11.new_type == "int64"
    assert "kafka://otel-demo/orders#items[].item.quantity" in c11.elements

    # C13: Add OrderResult.promo_code = 6
    new_c13 = parse_proto_text(
        base_proto.replace("repeated OrderItem items = 5;", "repeated OrderItem items = 5;\n    optional string promo_code = 6;")
    )
    c13_changes = diff_descriptors(base_fds, new_c13)
    assert len(c13_changes) == 1
    c13 = c13_changes[0]
    assert c13.kind == "added"
    assert c13.change_class == "non_breaking"
    assert c13.wire_compatible is True
    assert "kafka://otel-demo/orders#promo_code" in c13.elements


def test_protobuf_schema_registry_watcher_emits_valid_change_event_under_1min():
    base_proto = proto_conformance_fixture().repo.read_text("pb/demo.proto")
    v1_fds = parse_proto_text(base_proto.replace("string zip_code = 5;", "int32 zip_code = 5;"))
    v2_fds = parse_proto_text(base_proto)

    twin = LocalSchemaRegistryTwin()
    received: list[dict] = []
    watcher = SchemaRegistryWatcher(twin, on_event=received.append, environment="otel-demo")

    t1 = "2026-11-28T12:00:00Z"
    twin.register("orders-value", v1_fds, dataset_urn="kafka://otel-demo/orders", registered_at=t1)
    assert watcher.poll_once(now=t1) == []

    t2 = "2026-11-28T12:01:00Z"
    twin.register("orders-value", v2_fds, dataset_urn="kafka://otel-demo/orders", registered_at=t2)
    t_poll = "2026-11-28T12:01:05Z"
    emitted = watcher.poll_once(now=t_poll)

    assert len(emitted) == 1 == len(received)
    ev = emitted[0]
    validate_event(ev)
    assert ev["eventType"] == "CHANGE_EVENT"
    assert ev["change"]["kind"] == "schema_change"
    assert ev["change"]["subject"] == "kafka://otel-demo/orders"
    dt_reg = datetime.fromisoformat(ev["change"]["at"].replace("Z", "+00:00"))
    dt_pub = datetime.fromisoformat(ev["eventTime"].replace("Z", "+00:00"))
    assert (dt_pub - dt_reg).total_seconds() <= 60.0
    assert any(c.kind == "retyped" and c.field_number == 5 for c in watcher.last_diffs["orders-value"])


def test_protobuf_malformed_input_emits_opaque_without_raising():
    fixture = proto_conformance_fixture()
    bad_text = RepoView(fixture.repo.commit, fixture.repo.timestamp, {"pb/demo.proto": b"not valid proto {{{"}, config=fixture.repo.config)
    ev_bad_text = list(proto_extractor.extract(fixture.unit, ExtractContext(bad_text, time.monotonic() + 5.0)))
    assert len(ev_bad_text) == 1
    assert ev_bad_text[0]["edge"]["opaque"][0]["reason"] == "OTHER"
    prepare_event(ev_bad_text[0])

    bad_wire = RepoView(fixture.repo.commit, fixture.repo.timestamp, {"pb/demo.pb": b"\xff\xff\xff"}, config=fixture.repo.config)
    u_wire = proto_extractor.detect(bad_wire, ["pb/demo.pb"])[0]
    ev_bad_wire = list(proto_extractor.extract(u_wire, ExtractContext(bad_wire, time.monotonic() + 5.0)))
    assert len(ev_bad_wire) == 1
    assert ev_bad_wire[0]["edge"]["opaque"][0]["reason"] == "OTHER"
    prepare_event(ev_bad_wire[0])


# ---------------------------------------------------------------------------
# 4. WP-28 (bi-exposure) Specific Tests
# ---------------------------------------------------------------------------


def test_bi_exposure_reads_golden_dbt_1_of_1_with_opaque():
    config = {
        "version": 1,
        "repository": "lineage-collection-plan",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "fixtures/otel-demo-3.1.0/dbt"}],
    }
    repo = _repo_from_dir(DBT_FIXTURE_DIR, "fixtures/otel-demo-3.1.0/dbt", config=config)
    units = bi_extractor.detect(repo, ["fixtures/otel-demo-3.1.0/dbt"])
    assert len(units) == 1
    events = list(bi_extractor.extract(units[0], ExtractContext(repo, time.monotonic() + 5.0)))
    assert len(events) == 1

    ev = events[0]
    prepare_event(ev)
    assert ev["edge"]["type"] == "READS"
    assert ev["edge"]["from"] == {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"}
    assert ev["edge"]["to"] == {"namespace": "bi://finance", "name": "finance_orders_dashboard"}
    assert ev["edge"]["opaque"][0]["reason"] == "EXTERNAL_CALL"

    golden = json.loads((DBT_FIXTURE_DIR / "golden-dbt.json").read_text())
    expected_ds = golden["dataset_edges"][0]
    assert f"{ev['edge']['from']['namespace']}/{ev['edge']['from']['name']}" == expected_ds["from"]
    assert f"{ev['edge']['to']['namespace']}/{ev['edge']['to']['name']}" == expected_ds["to"]
    assert ev["edge"]["type"] == expected_ds["type"]


def test_bi_exposure_custom_adapter_field_level_and_unreadable_fallback():
    class Slice2LookerAdapter(BIMetadataAdapter):
        def supports(self, repo: RepoView, path: str) -> bool:
            return path.endswith("looker_dashboard.json")

        def read_exposures(self, unit: UnitRef, ctx: ExtractContext) -> list[ExposureDataset]:
            data = json.loads(ctx.schema_at(InputRef(unit.files[0]), ctx.repo.commit).decode())
            return [
                ExposureDataset(
                    exposure_urn=data["urn"],
                    upstream_urn=data["upstream"],
                    source_path=unit.files[0],
                    line=1,
                    text="looker dashboard",
                    fields=tuple(
                        ExposureFieldMapping(from_field=m["from"], to_field=m["to"])
                        for m in data.get("fields", [])
                    ),
                )
            ]

    custom_ext = BiExposureExtractor(adapters=(DbtExposureAdapter(), Slice2LookerAdapter()))
    payload = json.dumps({
        "urn": "bi://finance/looker_orders",
        "upstream": "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value",
        "fields": [{"from": "order_value", "to": "total_revenue"}],
    }).encode()
    repo = RepoView(
        "f" * 40,
        "2026-11-28T00:00:00Z",
        {"bi/looker_dashboard.json": payload},
        config={"version": 1, "repository": "fixture", "environment": "otel-demo", "owner": "team-finance-data", "projects": [{"kind": "dbt", "path": "bi"}]},
    )
    unit = custom_ext.detect(repo, ["bi"])[0]
    events = list(custom_ext.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))
    assert len(events) == 1
    prepare_event(events[0])
    assert events[0]["edge"]["type"] == "DERIVES"
    assert events[0]["edge"]["elements"][0]["from"] == "order_value"
    assert events[0]["edge"]["elements"][0]["to"] == "total_revenue"

    # Malformed exposures.yml emits opaque without raising
    fixture = bi_conformance_fixture()
    bad_repo = RepoView(
        fixture.repo.commit,
        fixture.repo.timestamp,
        {**fixture.repo._files, fixture.unit.files[0]: b":::invalid: [yaml"},
        config=fixture.repo.config,
    )
    bad_events = list(bi_extractor.extract(fixture.unit, ExtractContext(bad_repo, time.monotonic() + 5.0)))
    assert len(bad_events) == 1
    assert bad_events[0]["edge"]["opaque"][0]["reason"] == "OTHER"
    prepare_event(bad_events[0])


# ---------------------------------------------------------------------------
# 5. Iteration 2 Remediation Regression Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "pkg_dir,fixture_fn",
    [
        ("dbt_sql", dbt_conformance_fixture),
        ("protobuf", proto_conformance_fixture),
        ("bi", bi_conformance_fixture),
    ],
)
def test_conformance_fixtures_declare_static_expected_edges(pkg_dir, fixture_fn):
    fixtures_src = (ROOT / "src/lineage/extractors" / pkg_dir / "fixtures.py").read_text()
    tree = ast.parse(fixtures_src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            assert node.func.attr != "extract", f"{pkg_dir}/fixtures.py must not call extract() dynamically"
    fixture = fixture_fn()
    assert isinstance(fixture.expected_edges, tuple) and len(fixture.expected_edges) > 0


def test_dbt_sql_regression_order_by_subquery_cte_paren_and_unresolved_models():
    cfg = {
        "version": 1,
        "repository": "p",
        "environment": "otel-demo",
        "owner": "team-data",
        "projects": [{"kind": "dbt", "path": "dbt"}],
    }
    base_files = {
        "dbt/dbt_project.yml": b"name: p\nprofile: t\nmodel-paths: [models]\n",
        "dbt/profiles.yml": b"t:\n  target: t\n  outputs:\n    t:\n      type: postgres\n      dbname: p\n      schema: analytics\n",
        "dbt/models/sources.yml": (
            b"version: 2\nsources:\n  - name: s\n    tables:\n"
            b"      - name: orders\n        columns: [{name: order_id}, {name: customer_id}, {name: amount}, {name: created_at}]\n"
            b"      - name: customers\n        columns: [{name: customer_id}, {name: country}]\n"
        ),
    }

    def _run(models: dict[str, str]):
        files = {**base_files, **{f"dbt/models/{k}.sql": v.encode() for k, v in models.items()}}
        repo = RepoView("a" * 40, "2026-11-28T00:00:00Z", files, config=cfg)
        unit = dbt_extractor.detect(repo, ["dbt"])[0]
        return list(dbt_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))

    # 1. Multi-table ORDER BY emits SORT edges for all physical sort columns
    ev_multi_sort = _run({
        "m": (
            "SELECT o.order_id, c.country, sum(o.amount) AS total_amt "
            "FROM {{ source('s', 'orders') }} o "
            "JOIN {{ source('s', 'customers') }} c ON c.customer_id = o.customer_id "
            "GROUP BY o.order_id, c.country ORDER BY c.country ASC, o.order_id DESC"
        )
    })
    sorts = {
        (ev["edge"]["from"]["name"], el["from"])
        for ev in ev_multi_sort
        for el in ev["edge"]["elements"]
        if el["class"] == "INDIRECT" and el["subtype"] == "SORT"
    }
    assert sorts == {("p.s.customers", "country"), ("p.s.orders", "order_id")}

    # 2. Single-table ORDER BY <alias> resolves to underlying column, never fabricating alias
    ev_alias_sort = _run({
        "m": (
            "SELECT customer_id, sum(amount) AS total_amt "
            "FROM {{ source('s', 'orders') }} "
            "GROUP BY customer_id ORDER BY total_amt DESC"
        )
    })
    alias_sorts = {
        el["from"]
        for ev in ev_alias_sort
        for el in ev["edge"]["elements"]
        if el["class"] == "INDIRECT" and el["subtype"] == "SORT"
    }
    assert alias_sorts == {"amount"}
    assert "total_amt" not in alias_sorts

    # 3. FROM/JOIN subquery emits INDIRECT/JOIN for subquery columns
    ev_sub = _run({
        "m": (
            "SELECT sub.order_id, c.country "
            "FROM (SELECT order_id, customer_id FROM {{ source('s', 'orders') }}) sub "
            "JOIN {{ source('s', 'customers') }} c ON c.customer_id = sub.customer_id"
        )
    })
    sub_joins = {
        (ev["edge"]["from"]["name"], el["from"])
        for ev in ev_sub
        for el in ev["edge"]["elements"]
        if el["class"] == "INDIRECT" and el["subtype"] == "JOIN"
    }
    assert sub_joins == {("p.s.customers", "customer_id"), ("p.s.orders", "customer_id")}

    # 4. CTE inlining preserves operator precedence & normalizes redundant parens
    ev_cte = _run({"m": "with cte as (select amount + 1 as x from {{ source('s', 'orders') }}) select x * 2 as y from cte"})
    ev_inl = _run({"m": "select (amount + 1) * 2 as y from {{ source('s', 'orders') }}"})
    ev_dbl = _run({"m": "select ((amount + 1)) * 2 as y from {{ source('s', 'orders') }}"})
    ev_wrong = _run({"m": "select amount + 1 * 2 as y from {{ source('s', 'orders') }}"})
    h_cte = [el["exprHash"] for ev in ev_cte for el in ev["edge"]["elements"] if el["to"] == "y"]
    h_inl = [el["exprHash"] for ev in ev_inl for el in ev["edge"]["elements"] if el["to"] == "y"]
    h_dbl = [el["exprHash"] for ev in ev_dbl for el in ev["edge"]["elements"] if el["to"] == "y"]
    h_wrong = [el["exprHash"] for ev in ev_wrong for el in ev["edge"]["elements"] if el["to"] == "y"]
    assert h_cte == h_inl == h_dbl
    assert h_cte != h_wrong

    # 5. Unexpanded SELECT u.* and constant-only models emit model-level opaque edges
    ev_mixed = _run({
        "m_good": "select order_id from {{ source('s', 'orders') }}",
        "m_star_unknown": "select u.* from {{ source('s', 'unknown_tbl') }} u",
        "m_const": "select 1 as one",
    })
    by_target = {ev["edge"]["to"]["name"]: ev for ev in ev_mixed}
    assert "p.analytics.m_good" in by_target and not by_target["p.analytics.m_good"]["edge"].get("opaque")
    assert by_target["p.analytics.m_star_unknown"]["edge"]["opaque"][0]["reason"] == "DYNAMIC_SQL"
    assert by_target["p.analytics.m_const"]["edge"]["opaque"][0]["reason"] == "OTHER"
    for ev in ev_mixed:
        prepare_event(ev)


def test_protobuf_regression_negative_enum_multifile_nested_diff_and_e2e_api():
    # 1. Negative enum wire round-trip
    fds_neg = parse_proto_text('syntax = "proto3"; enum Status { STATUS_OK = 0; STATUS_NEG = -1; STATUS_MIN = -2147483648; }')
    fds_rt = decode_file_descriptor_set(encode_file_descriptor_set(fds_neg))
    assert fds_rt == fds_neg

    # 2. Multi-file cross-file symbol resolution
    common_proto = 'syntax = "proto3"; package common; message Money { string currency_code = 1; int64 units = 2; }'
    svc_proto = (
        'syntax = "proto3"; package app; import "common.proto"; '
        'service BillingService { rpc Bill(BillReq) returns (BillResp); } '
        'message BillReq { common.Money total = 1; } message BillResp { bool paid = 1; }'
    )
    repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {"pb/common.proto": common_proto.encode(), "pb/svc.proto": svc_proto.encode()},
        config={"version": 1, "repository": "r", "environment": "otel-demo", "owner": "team-x", "schemas": [{"kind": "protobuf", "path": "pb"}]},
    )
    unit = proto_extractor.detect(repo, ["pb"])[0]
    evs = list(proto_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))
    req_fields = {el["to"] for ev in evs if ev["edge"]["to"]["name"].endswith("/request") for el in ev["edge"]["elements"]}
    assert req_fields == {"total.currency_code", "total.units"}

    # 3. Nested message isolation (A.Sub vs B.Sub) and multi-package isolation
    nested_v1 = (
        'syntax = "proto3"; package pkg; '
        'service S { rpc Call(CallReq) returns (CallResp); } '
        'message A { message Sub { string x = 1; } } '
        'message B { message Sub { string y = 1; } } '
        'message CallReq { A.Sub s = 1; } message CallResp { B.Sub s = 1; }'
    )
    nested_v2 = nested_v1.replace("string x = 1;", "int64 x = 1;")
    nested_diff = diff_descriptors(nested_v1, nested_v2)
    assert len(nested_diff) == 1
    assert nested_diff[0].message == "A.Sub"
    assert nested_diff[0].elements == ("api://otel-demo/s/Call/request#s.x",)

    # 4. Message-typed field removal (OrderResult#4 shipping_address) matches nested leaf URNs
    base_proto = proto_conformance_fixture().repo.read_text("pb/demo.proto")
    removed_addr = base_proto.replace("    Address shipping_address = 4;\n", "")
    rem_diff = diff_descriptors(base_proto, removed_addr)
    assert len(rem_diff) == 1
    assert rem_diff[0].kind == "removed"
    assert rem_diff[0].field_number == 4
    assert "kafka://otel-demo/orders#shipping_address.zip_code" in rem_diff[0].elements

    # 5. E2E dict-like interface, json.dumps, and str/bytes inputs
    assert isinstance(rem_diff[0], dict)
    assert rem_diff[0].get("kind") == "removed"
    assert json.loads(json.dumps(rem_diff))[0]["field_number"] == 4
    c1_old = base_proto.replace("string zip_code = 5;", "int32 zip_code = 5;")
    c1_diff = diff_descriptors(c1_old, base_proto)
    assert c1_diff[0].get("kind") == "retyped"
    assert c1_diff[0].get("from") == "int32"
    assert c1_diff[0].get("to") == "string"


def test_bi_exposure_regression_standalone_exposures_owner_slug_and_root_path():
    exposures_bytes = (DBT_FIXTURE_DIR / "models/marts/exposures.yml").read_bytes()

    # 1. Standalone exposures.yml without dbt_project.yml or .sql files (Tier 1 E2E layout)
    cfg_dbt = {
        "version": 1,
        "repository": "lineage-collection-plan",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "dbt"}],
    }
    r_standalone = RepoView("a" * 40, "2026-11-28T00:00:00Z", {"dbt/models/marts/exposures.yml": exposures_bytes}, config=cfg_dbt)
    u_standalone = bi_extractor.detect(r_standalone, ["dbt"])[0]
    ev_standalone = list(bi_extractor.extract(u_standalone, ExtractContext(r_standalone, time.monotonic() + 5.0)))
    assert len(ev_standalone) == 1
    prepare_event(ev_standalone[0])
    assert ev_standalone[0]["edge"]["type"] == "READS"
    assert ev_standalone[0]["edge"]["from"] == {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"}
    assert ev_standalone[0]["edge"]["to"] == {"namespace": "bi://finance", "name": "finance_orders_dashboard"}

    # 2. owner.name with spaces slugified + unresolved exposure does not crash sibling exposures
    exp_spaces = b"""version: 2
exposures:
  - name: finance_board
    type: dashboard
    owner: {name: "Finance Team"}
    depends_on: [ref('fct_order_value')]
  - name: broken_board
    type: dashboard
    owner: {name: "Ops Team"}
    depends_on: [unparseable_ref]
"""
    r_spaces = RepoView("a" * 40, "2026-11-28T00:00:00Z", {"dbt/models/marts/exposures.yml": exp_spaces}, config=cfg_dbt)
    ev_spaces = list(bi_extractor.extract(u_standalone, ExtractContext(r_spaces, time.monotonic() + 5.0)))
    assert len(ev_spaces) == 2
    by_to = {ev["edge"]["to"]["name"]: ev for ev in ev_spaces}
    assert by_to["finance_board"]["edge"]["type"] == "READS"
    assert by_to["finance_board"]["edge"]["to"]["namespace"] == "bi://finance-team"
    assert by_to["broken_board"]["edge"]["opaque"][0]["reason"] == "EXTERNAL_CALL"
    assert by_to["broken_board"]["edge"]["to"]["namespace"] == "bi://ops-team"
    for ev in ev_spaces:
        prepare_event(ev)

    # 3. path: "." satisfies ci.py prefix & URN invariants
    cfg_root = {
        "version": 1,
        "repository": "r",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "."}],
    }
    r_root = RepoView("a" * 40, "2026-11-28T00:00:00Z", {"models/marts/exposures.yml": exposures_bytes}, config=cfg_root)
    u_root = bi_extractor.detect(r_root, ["."])[0]
    assert u_root.path == "." or u_root.path.startswith("./")
    assert u_root.urn == f"unit://git/r/{checked_path(u_root.path)}"
    assert all(f in r_root.files(u_root.path) for f in u_root.files)


# ---------------------------------------------------------------------------
# 6. Iteration 3 Remediation Regression Tests
# ---------------------------------------------------------------------------


def test_dbt_sql_regression_precedence_aware_parens_and_3_level_cte():
    cfg = {
        "version": 1,
        "repository": "p",
        "environment": "otel-demo",
        "owner": "team-data",
        "projects": [{"kind": "dbt", "path": "dbt"}],
    }
    base_files = {
        "dbt/dbt_project.yml": b"name: p\nprofile: t\nmodel-paths: [models]\n",
        "dbt/profiles.yml": b"t:\n  target: t\n  outputs:\n    t:\n      type: postgres\n      dbname: p\n      schema: analytics\n",
        "dbt/models/sources.yml": (
            b"version: 2\nsources:\n  - name: s\n    tables:\n"
            b"      - name: tbl\n        columns: [{name: a}, {name: b}, {name: c}]\n"
        ),
    }

    def _z_hashes(sql: str) -> set[str]:
        files = {**base_files, "dbt/models/m.sql": sql.encode()}
        repo = RepoView("a" * 40, "2026-11-28T00:00:00Z", files, config=cfg)
        unit = dbt_extractor.detect(repo, ["dbt"])[0]
        events = list(dbt_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))
        return {el["exprHash"] for ev in events for el in ev["edge"]["elements"] if el["to"] == "z"}

    # 1. Higher-precedence Mul inside Add omits redundant parens
    assert (
        _z_hashes("with cte as (select a * 2 as x from {{ source('s', 'tbl') }}) select x + 3 as z from cte")
        == _z_hashes("select a * 2 + 3 as z from {{ source('s', 'tbl') }}")
        == _z_hashes("select (a * 2) + 3 as z from {{ source('s', 'tbl') }}")
    )

    # 2. Left-associative Add on LHS of Add omits redundant parens
    assert (
        _z_hashes("with cte as (select a + 1 as x from {{ source('s', 'tbl') }}) select x + 2 as z from cte")
        == _z_hashes("select a + 1 + 2 as z from {{ source('s', 'tbl') }}")
        == _z_hashes("select (a + 1) + 2 as z from {{ source('s', 'tbl') }}")
    )

    # 3. 3-level CTE (a + 1) * 2 + 3 matches flat SQL exprHash
    assert (
        _z_hashes(
            "with c1 as (select a + 1 as x from {{ source('s', 'tbl') }}), "
            "c2 as (select x * 2 as y from c1) "
            "select y + 3 as z from c2"
        )
        == _z_hashes("select (a + 1) * 2 + 3 as z from {{ source('s', 'tbl') }}")
    )

    # 4. Non-associative RHS parens are preserved: a - (b + c), a - (b - c), a / (b * c)
    h_sub_add = _z_hashes("with cte as (select b + c as x, a from {{ source('s', 'tbl') }}) select a - x as z from cte")
    assert h_sub_add == _z_hashes("select a - (b + c) as z from {{ source('s', 'tbl') }}")
    assert h_sub_add != _z_hashes("select a - b + c as z from {{ source('s', 'tbl') }}")

    h_sub_sub = _z_hashes("with cte as (select b - c as x, a from {{ source('s', 'tbl') }}) select a - x as z from cte")
    assert h_sub_sub == _z_hashes("select a - (b - c) as z from {{ source('s', 'tbl') }}")
    assert h_sub_sub != _z_hashes("select a - b - c as z from {{ source('s', 'tbl') }}")

    h_div_mul = _z_hashes("with cte as (select b * c as x, a from {{ source('s', 'tbl') }}) select a / x as z from cte")
    assert h_div_mul == _z_hashes("select a / (b * c) as z from {{ source('s', 'tbl') }}")
    assert h_div_mul != _z_hashes("select a / b * c as z from {{ source('s', 'tbl') }}")


def test_protobuf_regression_package_split_cross_pkg_guard_and_ancestor_imports():
    from lineage.extractors.protobuf.wire import FileDescriptorSetIR

    # 1. Same-package file split and file reordering produce zero package_renamed diffs
    all_fds = parse_proto_text(
        'syntax = "proto3"; package oteldemo; message M1 { string a = 1; } message M2 { int32 b = 2; }',
        filename="all.proto",
    )
    m1_fds = parse_proto_text('syntax = "proto3"; package oteldemo; message M1 { string a = 1; }', filename="m1.proto")
    m2_fds = parse_proto_text('syntax = "proto3"; package oteldemo; message M2 { int32 b = 2; }', filename="m2.proto")
    split_fds = FileDescriptorSetIR(files=m1_fds.files + m2_fds.files)
    reordered_fds = FileDescriptorSetIR(files=m2_fds.files + m1_fds.files)
    assert diff_descriptors(all_fds, split_fds) == []
    assert diff_descriptors(split_fds, all_fds) == []
    assert diff_descriptors(split_fds, reordered_fds) == []

    # 2. Removing pkg1.Sub and adding pkg2.Sub never pairs them as retyped
    p1_old = parse_proto_text('syntax = "proto3"; package pkg1; message Keep1 { string k = 1; } message Sub { string a = 1; }', filename="a.proto")
    p2_old = parse_proto_text('syntax = "proto3"; package pkg2; message Keep2 { string k = 1; }', filename="b.proto")
    p1_new = parse_proto_text('syntax = "proto3"; package pkg1; message Keep1 { string k = 1; }', filename="a.proto")
    p2_new = parse_proto_text('syntax = "proto3"; package pkg2; message Keep2 { string k = 1; } message Sub { int32 z = 1; }', filename="b.proto")
    old_multi = FileDescriptorSetIR(files=p1_old.files + p2_old.files)
    new_multi = FileDescriptorSetIR(files=p1_new.files + p2_new.files)
    multi_diff = diff_descriptors(old_multi, new_multi)
    assert not any(c.kind == "retyped" for c in multi_diff)
    assert any(c.kind == "removed" and c.message == "pkg1.Sub" and c.old_name == "a" for c in multi_diff)
    assert any(c.kind == "added" and c.message == "pkg2.Sub" and c.new_name == "z" for c in multi_diff)

    # 3. Ancestor proto-root import: pb/services/order.proto importing "common/money.proto" at pb/common/money.proto
    money_proto = b'syntax = "proto3"; package common; message Money { string code = 1; int64 units = 2; }'
    order_proto = (
        b'syntax = "proto3"; package svc; import "common/money.proto"; '
        b'service OrderSvc { rpc Get(Req) returns (Resp); } '
        b'message Req { common.Money total = 1; } message Resp { common.Money total = 1; }'
    )
    repo = RepoView(
        "a" * 40,
        "2026-11-28T00:00:00Z",
        {"pb/common/money.proto": money_proto, "pb/services/order.proto": order_proto},
        config={
            "version": 1,
            "repository": "r",
            "environment": "otel-demo",
            "owner": "team-x",
            "schemas": [{"kind": "protobuf", "path": "pb/services/order.proto"}],
        },
    )
    unit = proto_extractor.detect(repo, ["pb/services/order.proto"])[0]
    assert InputRef("pb/common/money.proto") in proto_extractor.inputs(unit)
    events = list(proto_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))
    req_fields = {el["to"] for ev in events if ev["edge"]["to"]["name"].endswith("/request") for el in ev["edge"]["elements"]}
    resp_fields = {el["to"] for ev in events if ev["edge"]["to"]["name"].endswith("/response") for el in ev["edge"]["elements"]}
    assert req_fields == {"total.code", "total.units"}
    assert resp_fields == {"total.code", "total.units"}
    for ev in events:
        prepare_event(ev)

    # Changing imported pb/common/money.proto changes inputSchemaHash
    repo2 = RepoView(
        "b" * 40,
        "2026-11-28T00:00:00Z",
        {"pb/common/money.proto": money_proto + b"\n", "pb/services/order.proto": order_proto},
        config=repo.config,
    )
    unit2 = proto_extractor.detect(repo2, ["pb/services/order.proto"])[0]
    ev1 = list(proto_extractor.extract(unit, ExtractContext(repo, time.monotonic() + 5.0)))[0]
    ev2 = list(proto_extractor.extract(unit2, ExtractContext(repo2, time.monotonic() + 5.0)))[0]
    assert ev1["unit"]["inputSchemaHash"] != ev2["unit"]["inputSchemaHash"]
