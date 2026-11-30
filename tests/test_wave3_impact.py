"""Unit and OpenAPI 3.1 contract tests for WP-31 PR overlay & ImpactService."""
from __future__ import annotations

import ast
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
import pytest
from referencing import Registry
from referencing.jsonschema import DRAFT202012
import yaml

from lineage.config import repository_root
from lineage.evidence import prepare_event
from lineage.graph import BitemporalGraph
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.services.impact import (
    ImpactBadRequestError,
    ImpactService,
    ImpactUnavailableError,
    OverlayManager,
)

OPENAPI_URI = "https://lineage.internal/specs/query-api/openapi.yaml"


def _openapi_validators() -> tuple[Draft202012Validator, Draft202012Validator]:
    spec_path = repository_root() / "factory" / "specs" / "query-api" / "interfaces" / "openapi.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    registry = Registry().with_resource(OPENAPI_URI, DRAFT202012.create_resource(spec))
    impact_validator = Draft202012Validator(
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$ref": f"{OPENAPI_URI}#/components/schemas/ImpactReport",
        },
        registry=registry,
        format_checker=FormatChecker(),
    )
    problem_validator = Draft202012Validator(
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$ref": f"{OPENAPI_URI}#/components/schemas/Problem",
        },
        registry=registry,
        format_checker=FormatChecker(),
    )
    return impact_validator, problem_validator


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
    pr: int | None = None,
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
    unit_block: dict[str, Any] = {
        "urn": unit_urn,
        "contentHash": "sha256:" + ("1" * 64),
        "inputSchemaHash": "sha256:" + ("2" * 64),
        "commit": commit,
    }
    if pr is not None:
        unit_block["pr"] = pr
    return prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": observed_at,
            "producer": producer,
            "unit": unit_block,
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": from_ns, "name": from_name},
                "to": {"namespace": to_ns, "name": to_name},
                "elements": [elem],
            },
            "evidence": {
                "source": "ci_static",
                "runtime": False,
                "observedAt": observed_at,
                "replaces": "unit",
                "rawRef": f"git://{commit}/src/checkout/main.go#L387",
            },
        }
    )


def test_services_namespace_and_m3_has_zero_wave4_or_5_imports() -> None:
    repo_root = repository_root()
    src_root = repo_root / "src"
    services_dir = src_root / "lineage" / "services"
    assert not (services_dir / "__init__.py").exists()

    m3_subpackages = ("impact", "classify", "pr_bot", "gate")
    forbidden_prefixes = (
        "lineage.services.rca",
        "lineage.services.remediate",
        "lineage.services.mttx",
        "lineage.services.api",
        "lineage.projections",
    )

    def _is_forbidden(mod_name: str) -> bool:
        return any(
            mod_name == prefix or mod_name.startswith(prefix + ".")
            for prefix in forbidden_prefixes
        )

    for subpkg in m3_subpackages:
        py_files = sorted((services_dir / subpkg).rglob("*.py"))
        assert py_files, f"Expected Python files under {services_dir / subpkg}"
        for py_path in py_files:
            tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
            pkg_parts = py_path.relative_to(src_root).with_suffix("").parts[:-1]
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert not _is_forbidden(alias.name), (
                            f"{py_path} imports forbidden module {alias.name!r}"
                        )
                elif isinstance(node, ast.ImportFrom):
                    if node.level > 0:
                        base_len = len(pkg_parts) - (node.level - 1)
                        base_parts = pkg_parts[: max(base_len, 0)]
                        base_mod = ".".join(
                            (*base_parts, node.module) if node.module else base_parts
                        )
                    else:
                        base_mod = node.module or ""
                    if base_mod:
                        assert not _is_forbidden(base_mod), (
                            f"{py_path} imports from forbidden module {base_mod!r}"
                        )
                    for alias in node.names:
                        if alias.name == "*":
                            continue
                        candidate = f"{base_mod}.{alias.name}" if base_mod else alias.name
                        assert not _is_forbidden(candidate), (
                            f"{py_path} imports forbidden symbol {candidate!r}"
                        )

    probe = (
        "import sys, lineage.services, "
        + ", ".join(f"lineage.services.{subpkg}" for subpkg in m3_subpackages)
        + "; "
        "assert lineage.services.__file__ is None; "
        "assert hasattr(lineage.services, '__path__'); "
        f"forbidden = {forbidden_prefixes!r}; "
        "loaded = [m for m in sys.modules if any(m == p or m.startswith(p + '.') for p in forbidden)]; "
        "assert not loaded, f'Unexpected Wave 4/5 modules loaded: {loaded}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=str(repo_root),
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0


def test_in7_overlay_isolation_concurrent_prs_and_revert() -> None:
    prod_graph = BitemporalGraph()
    engine = MergeEngine(graph=prod_graph)
    base_ev = _make_static_event(commit="b" * 40)
    base_snap = UnitSnapshot.build(
        "unit://git/opentelemetry-demo/src/checkout",
        "lineage-extractors/go-assembly@0.1.0",
        1,
        "2026-11-27T12:00:00Z",
        "2026-11-27T12:00:00Z",
        [base_ev],
    )
    engine.replace_unit(base_snap)
    baseline_hash = prod_graph.graph_hash("2026-11-27T12:05:00Z")
    baseline_assertions = prod_graph.assertions

    mgr = OverlayManager(prod_graph)
    mgr.apply_overlay(
        "opentelemetry-demo",
        pr=101,
        events=[_make_static_event(to_field="pr101_field", commit="1" * 40, pr=101)],
    )
    mgr.apply_overlay(
        "opentelemetry-demo",
        pr=102,
        events=[_make_static_event(to_field="pr102_field", commit="2" * 40, pr=102)],
    )
    assert mgr.has_overlay("opentelemetry-demo", 101)
    assert mgr.has_overlay("opentelemetry-demo", 102)

    snap_101 = mgr.snapshot("2026-11-27T12:05:00Z", repository="opentelemetry-demo", pr=101)
    snap_102 = mgr.snapshot("2026-11-27T12:05:00Z", repository="opentelemetry-demo", pr=102)
    assert any(r["edge"]["to"].endswith("#pr101_field") for r in snap_101.values())
    assert not any(r["edge"]["to"].endswith("#shipping_address.zip_code") for r in snap_101.values())
    assert any(r["edge"]["to"].endswith("#pr102_field") for r in snap_102.values())

    assert mgr.revert_overlay("opentelemetry-demo", 101) is True
    assert mgr.has_overlay("opentelemetry-demo", 101) is False
    assert prod_graph.graph_hash("2026-11-27T12:05:00Z") == baseline_hash
    assert prod_graph.assertions == baseline_assertions


def test_overlay_loads_persisted_state_dir_without_mutating_prod(tmp_path: Path) -> None:
    prod_graph = BitemporalGraph()
    state_dir = tmp_path / "state"
    pr_dir = state_dir / "overlays" / "opentelemetry-demo" / "77"
    pr_dir.mkdir(parents=True)
    snap = UnitSnapshot.build(
        "unit://git/opentelemetry-demo/src/checkout",
        "lineage-extractors/go-assembly@0.1.0",
        1,
        "2026-11-27T12:00:00Z",
        "2026-11-27T12:00:00Z",
        [_make_static_event(to_field="pr77_field", commit="7" * 40, pr=77)],
    )
    (pr_dir / "completed-units.json").write_text(
        json.dumps(
            {
                "repository": "opentelemetry-demo",
                "pr": 77,
                "units": {snap.unit: {"complete": True, "snapshot": snap.as_dict()}},
            }
        ),
        encoding="utf-8",
    )

    mgr = OverlayManager(prod_graph, state_dir=state_dir)
    assert mgr.load_state_overlay("opentelemetry-demo", 77) is True
    view = mgr.snapshot("2026-11-27T12:05:00Z", repository="opentelemetry-demo", pr=77)
    assert any(r["edge"]["to"].endswith("#pr77_field") for r in view.values())
    assert prod_graph.assertions == ()


def test_ia4_c1_readers_value_vs_row_set_catalog_and_openapi() -> None:
    import time
    from lineage.extractors.protobuf import ProtobufExtractor
    from lineage.extractors.protobuf.fixtures import _DEMO_PROTO_SUBSET
    from lineage.plugins import ExtractContext, RepoView

    impact_validator, _ = _openapi_validators()
    replay = json.loads(
        (repository_root() / "fixtures" / "otel-demo-3.1.0" / "change-replay.json").read_text(
            encoding="utf-8"
        )
    )
    c1 = next(c for c in replay["changes"] if c["id"] == "C1")

    config = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    repo_c1 = RepoView("c" * 40, "2026-11-27T12:00:00Z", {"pb/demo.proto": _DEMO_PROTO_SUBSET}, config=config)
    pb_ext = ProtobufExtractor()
    unit_c1 = pb_ext.detect(repo_c1, ["pb/demo.proto"])[0]
    events_c1 = list(pb_ext.extract(unit_c1, ExtractContext(repo_c1, time.monotonic() + 5.0)))

    svc = ImpactService(BitemporalGraph())
    svc.apply_overlay("opentelemetry-demo", pr=1, events=events_c1)
    report = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=1,
    )
    impact_validator.validate(report)
    assert report["overlay"] == {"repository": "opentelemetry-demo", "pr": 1}
    assert report["changes"] == [
        {
            "element": "kafka://otel-demo/orders#shipping_address.zip_code",
            "kind": "retyped",
            "from": "int32",
            "to": "string",
            "class": "breaking",
        }
    ]

    by_urn = {row["target"]["urn"]: row for row in report["downstream"]}
    for expected in c1["expected_readers"]:
        assert expected in by_urn

    assert by_urn["postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"]["impact"] == "value"
    assert by_urn["postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"]["target"]["personal"] is True
    assert by_urn["postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"]["target"]["owner"] == "team-finance-data"
    assert by_urn["postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"]["target"]["tier"] == 3
    assert by_urn["svc://otel-demo/frontend"]["impact"] == "row_set"
    assert by_urn["svc://otel-demo/frontend"]["target"]["tier"] == 1
    assert by_urn["svc://otel-demo/shipping"]["impact"] == "row_set"
    assert by_urn["svc://otel-demo/load-generator"]["impact"] == "row_set"


def test_ia9_c11_hypothetical_retyped_all_8_readers_and_openapi() -> None:
    impact_validator, _ = _openapi_validators()
    replay = json.loads(
        (repository_root() / "fixtures" / "otel-demo-3.1.0" / "change-replay.json").read_text(
            encoding="utf-8"
        )
    )
    c11 = next(c for c in replay["changes"] if c["id"] == "C11")

    svc = ImpactService(BitemporalGraph())
    report = svc.impact(
        urn="kafka://otel-demo/orders#items[].item.quantity",
        change="retyped",
    )
    impact_validator.validate(report)
    assert report["overlay"] is None
    assert report["changes"] == [
        {
            "element": "kafka://otel-demo/orders#items[].item.quantity",
            "kind": "retyped",
            "from": None,
            "to": None,
            "class": "breaking",
        }
    ]
    downstream_urns = {row["target"]["urn"] for row in report["downstream"]}
    for expected in c11["expected_readers"]:
        assert expected in downstream_urns
    impacts = {row["impact"] for row in report["downstream"]}
    assert {"value", "row_set"}.issubset(impacts)


def test_latent_edges_never_counted_as_impact() -> None:
    impact_validator, _ = _openapi_validators()
    svc = ImpactService(BitemporalGraph())
    report = svc.impact(
        urn="api://otel-demo/checkout/PlaceOrder/request#email",
        min_confidence=0.0,
    )
    impact_validator.validate(report)
    downstream_urns = {row["target"]["urn"] for row in report["downstream"]}
    assert "otel://otel-demo/checkout/span#user.email" not in downstream_urns
    assert "otel://otel-demo/otel-collector/traces#user.hash" not in downstream_urns


def test_max_hops_boundaries_and_invalid_params_rfc7807_problem() -> None:
    impact_validator, problem_validator = _openapi_validators()
    svc = ImpactService(BitemporalGraph())

    rep_1 = svc.impact(urn="kafka://otel-demo/orders#items[].item.quantity", max_hops=1)
    impact_validator.validate(rep_1)
    assert all(item["hop"] <= 1 for item in rep_1["downstream"])

    rep_20 = svc.impact(urn="kafka://otel-demo/orders#items[].item.quantity", max_hops=20)
    impact_validator.validate(rep_20)

    invalid_cases = [
        {"urn": "not-a-valid-urn"},
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "max_hops": 0},
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "max_hops": 21},
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "max_hops": True},
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "min_confidence": 1.5},
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "pr": 1},
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "change": "unknown_kind"},
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code", "as_of": "2026-11-27T12:00:00"},
    ]
    for kwargs in invalid_cases:
        with pytest.raises(ImpactBadRequestError) as exc_info:
            svc.impact(**kwargs)
        assert exc_info.value.status_code == 400
        problem_validator.validate(exc_info.value.to_problem())


def test_unavailable_graph_raises_503_problem() -> None:
    _, problem_validator = _openapi_validators()

    class BrokenGraph:
        def as_of(self, *args, **kwargs):
            raise ConnectionError("bolt unreachable")

    svc = ImpactService(BrokenGraph())  # type: ignore[arg-type]
    with pytest.raises(ImpactUnavailableError) as exc_info:
        svc.impact(urn="kafka://otel-demo/orders#shipping_address.zip_code")
    assert exc_info.value.status_code == 503
    problem_validator.validate(exc_info.value.to_problem())


def test_custom_bitemporal_graph_and_uncatalogued_ref() -> None:
    impact_validator, _ = _openapi_validators()
    graph = BitemporalGraph()
    engine = MergeEngine(graph=graph)
    ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T14:00:00Z",
            "producer": "lineage-collectors/openlineage@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "postgres://custom-db", "name": "db.sch.src_tbl"},
                "to": {"namespace": "postgres://custom-db", "name": "db.sch.dst_tbl"},
                "elements": [
                    {"from": "col_a", "to": "col_b", "class": "DIRECT", "subtype": "IDENTITY"}
                ],
            },
            "evidence": {
                "source": "openlineage",
                "observedAt": "2026-11-27T14:00:00Z",
                "rawRef": "ol://run/123",
            },
        }
    )
    engine.ingest(ev, recorded_at="2026-11-27T14:30:00Z")

    svc = ImpactService(graph, use_reference_slice_fallback=False)
    before = svc.impact(
        urn="postgres://custom-db/db.sch.src_tbl#col_a",
        as_of="2026-11-27T14:00:00Z",
        recorded_as_of="2026-11-27T14:10:00Z",
    )
    impact_validator.validate(before)
    assert before["downstream"] == []

    after = svc.impact(
        urn="postgres://custom-db/db.sch.src_tbl#col_a",
        as_of="2026-11-27T14:05:00Z",
        recorded_as_of="2026-11-27T14:35:00Z",
    )
    impact_validator.validate(after)
    assert len(after["downstream"]) == 1
    assert after["downstream"][0]["target"] == {"urn": "postgres://custom-db/db.sch.dst_tbl#col_b"}


def test_real_overlay_over_empty_prod_with_reference_slice_reports_only_actual_changes() -> None:
    impact_validator, _ = _openapi_validators()
    svc = ImpactService(BitemporalGraph())

    # Single-edge logic change on an existing reference-slice edge
    svc.apply_overlay(
        "opentelemetry-demo",
        pr=99,
        events=[_make_static_event(expr_hash="sha256:" + ("f" * 64), pr=99)],
    )
    rep_logic = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=99,
    )
    impact_validator.validate(rep_logic)
    assert len(rep_logic["changes"]) == 1
    assert rep_logic["changes"][0]["kind"] == "logic_changed"
    assert rep_logic["changes"][0]["class"] == "potentially_breaking"
    assert not any(c["kind"] == "removed" for c in rep_logic["changes"])
    downstream_urns = {row["target"]["urn"] for row in rep_logic["downstream"]}
    assert "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code" in downstream_urns

    # Single-edge addition over empty prod_graph + reference-slice fallback
    svc.apply_overlay(
        "opentelemetry-demo",
        pr=100,
        events=[_make_static_event(to_field="new_postal_code", pr=100)],
    )
    rep_add = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=100,
    )
    impact_validator.validate(rep_add)
    assert len(rep_add["changes"]) == 1
    assert rep_add["changes"][0]["kind"] == "added"
    assert rep_add["changes"][0]["to"] == "kafka://otel-demo/orders#new_postal_code"
    assert not any(c["kind"] == "removed" for c in rep_add["changes"])


def test_noop_overlay_over_empty_prod_returns_empty_changes() -> None:
    impact_validator, _ = _openapi_validators()
    svc = ImpactService(BitemporalGraph())

    # Case 1: Empty overlay applied for PR 103
    svc.apply_overlay("opentelemetry-demo", pr=103, events=[])
    rep_empty = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=103,
    )
    impact_validator.validate(rep_empty)
    assert rep_empty["changes"] == []
    assert rep_empty["gate"]["result"] == "pass"

    # Case 2: Overlay with identical edge to reference slice (no exprHash) for PR 104
    svc.apply_overlay(
        "opentelemetry-demo",
        pr=104,
        events=[_make_static_event(expr_hash=None, pr=104)],
    )
    rep_same = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=104,
    )
    impact_validator.validate(rep_same)
    assert rep_same["changes"] == []
    assert rep_same["gate"]["result"] == "pass"


def test_load_state_overlay_resilient_to_corrupt_and_partial_manifests(tmp_path: Path) -> None:
    impact_validator, _ = _openapi_validators()
    prod_graph = BitemporalGraph()
    engine = MergeEngine(graph=prod_graph)
    base_snap = UnitSnapshot.build(
        "unit://git/opentelemetry-demo/src/checkout",
        "lineage-extractors/go-assembly@0.1.0",
        1,
        "2026-11-27T12:00:00Z",
        "2026-11-27T12:00:00Z",
        [_make_static_event(commit="b" * 40)],
    )
    engine.replace_unit(base_snap)
    baseline_hash = prod_graph.graph_hash("2026-11-27T12:05:00Z")
    baseline_assertions = prod_graph.assertions

    state_dir = tmp_path / "state"

    # 1. Corrupt JSON in completed-units.json
    pr201_dir = state_dir / "overlays" / "opentelemetry-demo" / "201"
    pr201_dir.mkdir(parents=True)
    (pr201_dir / "completed-units.json").write_text("{corrupt json", encoding="utf-8")

    mgr = OverlayManager(prod_graph, state_dir=state_dir)
    assert mgr.load_state_overlay("opentelemetry-demo", 201) is False
    assert mgr.has_overlay("opentelemetry-demo", 201) is False

    # 2. Partial/malformed snapshot dict in completed-units.json (missing required keys)
    pr202_dir = state_dir / "overlays" / "opentelemetry-demo" / "202"
    pr202_dir.mkdir(parents=True)
    (pr202_dir / "completed-units.json").write_text(
        json.dumps({"units": {"u1": {"snapshot": {"unit": "unit://git/opentelemetry-demo/src/checkout"}}}}),
        encoding="utf-8",
    )
    assert mgr.load_state_overlay("opentelemetry-demo", 202) is False
    assert mgr.has_overlay("opentelemetry-demo", 202) is False

    # 3. Malformed event in completed-units.json falls back cleanly to valid candidate-snapshots.json
    pr203_dir = state_dir / "overlays" / "opentelemetry-demo" / "203"
    cand_dir = pr203_dir / "run-1"
    cand_dir.mkdir(parents=True)
    bad_snap = UnitSnapshot.build(
        "unit://git/opentelemetry-demo/src/checkout",
        "lineage-extractors/go-assembly@0.1.0",
        1,
        "2026-11-27T12:00:00Z",
        "2026-11-27T12:00:00Z",
        [],
    ).as_dict()
    bad_snap["events"] = [{"not": "a valid envelope"}]
    (pr203_dir / "completed-units.json").write_text(
        json.dumps({"units": {"u1": {"snapshot": bad_snap}}}),
        encoding="utf-8",
    )
    good_snap = UnitSnapshot.build(
        "unit://git/opentelemetry-demo/src/checkout",
        "lineage-extractors/go-assembly@0.1.0",
        1,
        "2026-11-27T12:00:00Z",
        "2026-11-27T12:00:00Z",
        [_make_static_event(to_field="pr203_field", commit="c" * 40, pr=203)],
    )
    (cand_dir / "candidate-snapshots.json").write_text(
        json.dumps({"snapshots": [good_snap.as_dict()]}),
        encoding="utf-8",
    )
    assert mgr.load_state_overlay("opentelemetry-demo", 203) is True
    assert mgr.has_overlay("opentelemetry-demo", 203) is True
    view_203 = mgr.snapshot("2026-11-27T12:05:00Z", repository="opentelemetry-demo", pr=203)
    assert any(r["edge"]["to"].endswith("#pr203_field") for r in view_203.values())

    # 4. ImpactService does not crash on corrupt state_dir overlay
    svc = ImpactService(prod_graph, state_dir=state_dir)
    rep = svc.impact(
        urn="api://otel-demo/checkout/PlaceOrder/request#address.zip_code",
        repository="opentelemetry-demo",
        pr=201,
    )
    impact_validator.validate(rep)
    assert prod_graph.graph_hash("2026-11-27T12:05:00Z") == baseline_hash
    assert prod_graph.assertions == baseline_assertions


def test_protobuf_self_edge_overlay_c1_retyped_and_unchanged() -> None:
    import hashlib

    impact_validator, _ = _openapi_validators()
    svc = ImpactService(BitemporalGraph())

    def _proto_ev(field_path: str, num_path: str, ftype: str, pr: int) -> dict[str, Any]:
        expr_hash = "sha256:" + hashlib.sha256(
            f"proto:num_path={num_path}:label=optional:type={ftype}".encode("utf-8")
        ).hexdigest()
        return prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": "2026-11-27T12:00:00Z",
                "producer": "lineage-extractors/protobuf@0.1.0",
                "unit": {
                    "urn": "unit://git/opentelemetry-demo/pb/demo.proto",
                    "contentHash": "sha256:" + ("a" * 64),
                    "inputSchemaHash": "sha256:" + ("b" * 64),
                    "commit": "d" * 40,
                    "pr": pr,
                },
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                    "to": {"namespace": "kafka://otel-demo", "name": "orders"},
                    "elements": [
                        {
                            "from": field_path,
                            "to": field_path,
                            "class": "DIRECT",
                            "subtype": "IDENTITY",
                            "exprHash": expr_hash,
                        }
                    ],
                },
                "evidence": {
                    "source": "ci_static",
                    "runtime": False,
                    "observedAt": "2026-11-27T12:00:00Z",
                    "rawRef": "git://" + ("d" * 40) + "/pb/demo.proto",
                    "replaces": "unit",
                },
            }
        )

    # C1: zip_code int32 -> string
    svc.apply_overlay("opentelemetry-demo", pr=301, events=[_proto_ev("shipping_address.zip_code", "4.5", "string", 301)])
    rep_c1 = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=301,
    )
    impact_validator.validate(rep_c1)
    assert rep_c1["changes"] == [
        {
            "element": "kafka://otel-demo/orders#shipping_address.zip_code",
            "kind": "retyped",
            "from": "int32",
            "to": "string",
            "class": "breaking",
        }
    ]

    # Probe 5 Case B: querying unrelated element quantity when only zip_code changed -> []
    rep_unrelated = svc.impact(
        urn="kafka://otel-demo/orders#items[].item.quantity",
        repository="opentelemetry-demo",
        pr=301,
    )
    impact_validator.validate(rep_unrelated)
    assert rep_unrelated["changes"] == []

    # Probe 5 Case A: arbitrary type zip_code int32 -> int64 -> retyped breaking
    svc.apply_overlay("opentelemetry-demo", pr=303, events=[_proto_ev("shipping_address.zip_code", "4.5", "int64", 303)])
    rep_int64 = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=303,
    )
    impact_validator.validate(rep_int64)
    assert rep_int64["changes"] == [
        {
            "element": "kafka://otel-demo/orders#shipping_address.zip_code",
            "kind": "retyped",
            "from": "int32",
            "to": "int64",
            "class": "breaking",
        }
    ]

    # Probe 5 Case C: non-C1 field quantity int32 -> int64 -> retyped breaking
    svc.apply_overlay("opentelemetry-demo", pr=304, events=[_proto_ev("items[].item.quantity", "5.1.2", "int64", 304)])
    rep_qty = svc.impact(
        urn="kafka://otel-demo/orders#items[].item.quantity",
        repository="opentelemetry-demo",
        pr=304,
    )
    impact_validator.validate(rep_qty)
    assert rep_qty["changes"] == [
        {
            "element": "kafka://otel-demo/orders#items[].item.quantity",
            "kind": "retyped",
            "from": "int32",
            "to": "int64",
            "class": "breaking",
        }
    ]

    # Baseline match: zip_code int32 -> []
    svc.apply_overlay("opentelemetry-demo", pr=302, events=[_proto_ev("shipping_address.zip_code", "4.5", "int32", 302)])
    rep_base = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=302,
    )
    impact_validator.validate(rep_base)
    assert rep_base["changes"] == []


def test_protobuf_general_renames_removals_additions_dataset_and_prod_graph(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import platform
    import time
    import lineage.ci as ci_mod
    import lineage.plugins as plugins_mod
    from lineage.extractors.protobuf import ProtobufExtractor
    from lineage.extractors.protobuf.fixtures import _DEMO_PROTO_SUBSET
    from lineage.plugins import ExtractContext, PluginRegistry, RepoView
    from lineage.services.gate import evaluate_gate, load_contracts

    impact_validator, _ = _openapi_validators()
    orders_contract = next(
        c for c in load_contracts() if c.get("_source_file") == "orders.contract.yaml"
    )
    pre_c1_proto = _DEMO_PROTO_SUBSET.decode("utf-8").replace(
        "string zip_code = 5;", "int32 zip_code = 5;"
    )
    config = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    pb_ext = ProtobufExtractor()

    def _extract_events(proto_src: str, commit_sha: str) -> list[dict[str, Any]]:
        rv = RepoView(commit_sha, "2026-11-27T12:00:00Z", {"pb/demo.proto": proto_src.encode("utf-8")}, config=config)
        unit = pb_ext.detect(rv, ["pb/demo.proto"])[0]
        return list(pb_ext.extract(unit, ExtractContext(rv, time.monotonic() + 5.0)))

    # 1. Empty prod_graph + reference slice fallback across C10 rename, field removal, C11, C13, dataset query
    svc_ref = ImpactService(BitemporalGraph())

    # C10: rename shipping_tracking_id -> tracking_id (must detect renamed breaking, 0 spurious PlaceOrder added)
    c10_proto = pre_c1_proto.replace("string shipping_tracking_id = 2;", "string tracking_id = 2;")
    svc_ref.apply_overlay("opentelemetry-demo", pr=401, events=_extract_events(c10_proto, "1" * 40))
    rep_c10 = svc_ref.impact(
        urn="kafka://otel-demo/orders#shipping_tracking_id",
        repository="opentelemetry-demo",
        pr=401,
    )
    impact_validator.validate(rep_c10)
    assert rep_c10["changes"] == [
        {
            "element": "kafka://otel-demo/orders#shipping_tracking_id",
            "kind": "renamed",
            "from": "shipping_tracking_id",
            "to": "tracking_id",
            "class": "breaking",
        }
    ]
    assert evaluate_gate(
        contracts=[orders_contract], changes=rep_c10["changes"], downstream=rep_c10["downstream"]
    )["result"] == "fail"

    # Dataset-level query on kafka://otel-demo/orders includes element changes under orders#* and 0 PlaceOrder leaks
    rep_c10_ds = svc_ref.impact(
        urn="kafka://otel-demo/orders",
        repository="opentelemetry-demo",
        pr=401,
    )
    impact_validator.validate(rep_c10_ds)
    assert rep_c10_ds["changes"] == rep_c10["changes"]

    # Field removal: delete shipping_tracking_id = 2
    rem_proto = pre_c1_proto.replace("    string shipping_tracking_id = 2;\n", "")
    svc_ref.apply_overlay("opentelemetry-demo", pr=402, events=_extract_events(rem_proto, "2" * 40))
    rep_rem = svc_ref.impact(
        urn="kafka://otel-demo/orders#shipping_tracking_id",
        repository="opentelemetry-demo",
        pr=402,
    )
    impact_validator.validate(rep_rem)
    assert rep_rem["changes"] == [
        {
            "element": "kafka://otel-demo/orders#shipping_tracking_id",
            "kind": "removed",
            "from": "kafka://otel-demo/orders#shipping_tracking_id",
            "to": None,
            "class": "breaking",
        }
    ]
    assert evaluate_gate(
        contracts=[orders_contract], changes=rep_rem["changes"], downstream=rep_rem["downstream"]
    )["result"] == "fail"

    # C11: CartItem.quantity int32 -> int64
    c11_proto = pre_c1_proto.replace("int32 quantity = 2;", "int64 quantity = 2;")
    svc_ref.apply_overlay("opentelemetry-demo", pr=403, events=_extract_events(c11_proto, "3" * 40))
    rep_c11 = svc_ref.impact(
        urn="kafka://otel-demo/orders#items[].item.quantity",
        repository="opentelemetry-demo",
        pr=403,
    )
    impact_validator.validate(rep_c11)
    assert rep_c11["changes"] == [
        {
            "element": "kafka://otel-demo/orders#items[].item.quantity",
            "kind": "retyped",
            "from": "int32",
            "to": "int64",
            "class": "breaking",
        }
    ]
    assert evaluate_gate(
        contracts=[orders_contract], changes=rep_c11["changes"], downstream=rep_c11["downstream"]
    )["result"] == "fail"

    # C13: add OrderResult.promo_code = 6 (added non_breaking, gate pass)
    c13_proto = pre_c1_proto.replace(
        "    repeated OrderItem items = 5;\n}",
        "    repeated OrderItem items = 5;\n    string promo_code = 6;\n}",
    )
    svc_ref.apply_overlay("opentelemetry-demo", pr=404, events=_extract_events(c13_proto, "4" * 40))
    rep_c13 = svc_ref.impact(
        urn="kafka://otel-demo/orders",
        repository="opentelemetry-demo",
        pr=404,
    )
    impact_validator.validate(rep_c13)
    assert rep_c13["changes"] == [
        {
            "element": "kafka://otel-demo/orders#promo_code",
            "kind": "added",
            "from": None,
            "to": "kafka://otel-demo/orders#promo_code",
            "class": "non_breaking",
        }
    ]
    assert evaluate_gate(
        contracts=[orders_contract], changes=rep_c13["changes"], downstream=rep_c13["downstream"]
    )["result"] == "pass"

    # 2. Populated prod_graph with ProtobufExtractor baseline + PR overlay (C1 retype & C10 rename)
    prod_graph = BitemporalGraph()
    prod_engine = MergeEngine(graph=prod_graph)
    base_events = _extract_events(pre_c1_proto, "5" * 40)
    base_prepared = [prepare_event(ev) for ev in base_events]
    prod_snap = UnitSnapshot.build(
        "unit://git/opentelemetry-demo/pb/demo.proto",
        "lineage-extractors/protobuf@0.1.0",
        1,
        "2026-11-27T12:00:00Z",
        "2026-11-27T12:00:00Z",
        base_prepared,
    )
    res_prod = prod_engine.replace_unit(prod_snap)
    assert not res_prod.held

    svc_prod = ImpactService(prod_graph)
    c1_events = _extract_events(_DEMO_PROTO_SUBSET.decode("utf-8"), "6" * 40)
    svc_prod.apply_overlay("opentelemetry-demo", pr=405, events=c1_events)
    rep_prod_c1 = svc_prod.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=405,
    )
    impact_validator.validate(rep_prod_c1)
    assert rep_prod_c1["changes"] == [
        {
            "element": "kafka://otel-demo/orders#shipping_address.zip_code",
            "kind": "retyped",
            "from": "int32",
            "to": "string",
            "class": "breaking",
        }
    ]
    assert evaluate_gate(contracts=[orders_contract], changes=rep_prod_c1["changes"])["result"] == "fail"

    # 3. ci.scan(stage="proposed", base=..., commit=...) for C2 package_renamed + simultaneous rename+retype
    if platform.system() != "Linux":
        monkeypatch.setattr(plugins_mod, "isolated", lambda call, _timeout: call())
        monkeypatch.setattr(ci_mod, "isolated", lambda call, _timeout: call())

    repo_dir = tmp_path / "git-repo"
    repo_dir.mkdir()
    subprocess.run(["git", "-C", str(repo_dir), "init", "-q"], check=True)
    (repo_dir / ".lineage.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
    (repo_dir / "pb").mkdir()
    c2_base = (
        'syntax = "proto3";\npackage hipstershop;\n'
        'message Address { string street_address = 1; int32 zip_code = 5; }\n'
        'message OrderResult { string order_id = 1; Address shipping_address = 4; }\n'
    )
    (repo_dir / "pb/demo.proto").write_text(c2_base, encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "base"],
        check=True,
    )
    base_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()

    # C2 package_renamed
    (repo_dir / "pb/demo.proto").write_text(
        c2_base.replace("package hipstershop;", "package oteldemo;"), encoding="utf-8"
    )
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "c2"],
        check=True,
    )
    c2_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()

    from lineage.extractors.protobuf.fixtures import conformance_fixture

    reg = PluginRegistry()
    assert reg.register(pb_ext, conformance_fixture())
    state_dir = tmp_path / "state"
    ci_mod.scan(
        repository_dir=repo_dir,
        stage="proposed",
        commit=c2_sha,
        base=base_sha,
        pr=501,
        out_dir=tmp_path / "out-c2",
        state_dir=state_dir,
        snapshot_root=tmp_path / "snaps",
        registry=reg,
    )
    svc_ci = ImpactService(BitemporalGraph(), state_dir=state_dir, snapshot_root=tmp_path / "snaps")
    rep_c2 = svc_ci.impact(
        urn="kafka://otel-demo/orders",
        repository="opentelemetry-demo",
        pr=501,
    )
    impact_validator.validate(rep_c2)
    assert rep_c2["changes"] == [
        {
            "element": "kafka://otel-demo/orders",
            "kind": "renamed",
            "from": "hipstershop",
            "to": "oteldemo",
            "class": "potentially_breaking",
        }
    ]
    assert evaluate_gate(
        contracts=[orders_contract], changes=rep_c2["changes"], downstream=rep_c2["downstream"]
    )["result"] == "warn"

    # Simultaneous rename + retype (int32 zip_code = 5 -> string postal_code = 5)
    (repo_dir / "pb/demo.proto").write_text(
        c2_base.replace("int32 zip_code = 5;", "string postal_code = 5;"), encoding="utf-8"
    )
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "ren-ret"],
        check=True,
    )
    rr_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()
    ci_mod.scan(
        repository_dir=repo_dir,
        stage="proposed",
        commit=rr_sha,
        base=base_sha,
        pr=502,
        out_dir=tmp_path / "out-rr",
        state_dir=state_dir,
        snapshot_root=tmp_path / "snaps",
        registry=reg,
    )
    rep_rr = svc_ci.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=502,
    )
    impact_validator.validate(rep_rr)
    assert rep_rr["changes"] == [
        {
            "element": "kafka://otel-demo/orders#shipping_address.zip_code",
            "kind": "retyped",
            "from": "int32",
            "to": "string",
            "class": "breaking",
        }
    ]


def test_ci_proposed_preserves_unchanged_protobuf_units_and_clears_stale_diffs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import platform

    import lineage.ci as ci_mod
    import lineage.plugins as plugins_mod
    from lineage.extractors.protobuf import ProtobufExtractor
    from lineage.extractors.protobuf.fixtures import _DEMO_PROTO_SUBSET, conformance_fixture
    from lineage.plugins import PluginRegistry
    from lineage.services.gate import evaluate_gate, load_contracts

    if platform.system() != "Linux":
        monkeypatch.setattr(plugins_mod, "isolated", lambda call, _timeout: call())
        monkeypatch.setattr(ci_mod, "isolated", lambda call, _timeout: call())

    impact_validator, _ = _openapi_validators()
    orders_contract = next(
        c for c in load_contracts() if c.get("_source_file") == "orders.contract.yaml"
    )
    config = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "schemas": [
            {"kind": "protobuf", "path": "pb/demo.proto"},
            {"kind": "protobuf", "path": "other_pb/other.proto"},
        ],
    }

    repo_dir = tmp_path / "repo"
    repo_dir.mkdir()
    subprocess.run(["git", "-C", str(repo_dir), "init", "-q"], check=True)
    (repo_dir / ".lineage.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")
    (repo_dir / "pb").mkdir()
    (repo_dir / "other_pb").mkdir()
    (repo_dir / "pb/demo.proto").write_bytes(_DEMO_PROTO_SUBSET)
    (repo_dir / "other_pb/other.proto").write_text(
        'syntax = "proto3";\npackage other;\nmessage Ping { string ok = 1; }\n',
        encoding="utf-8",
    )
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "base"],
        check=True,
    )
    base_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()

    reg = PluginRegistry()
    assert reg.register(ProtobufExtractor(), conformance_fixture())
    state_dir = tmp_path / "state"
    snaps_dir = tmp_path / "snaps"

    merged_out = tmp_path / "out-merged"
    merged_res = ci_mod.scan(
        repository_dir=repo_dir,
        stage="merged",
        commit=base_sha,
        out_dir=merged_out,
        state_dir=state_dir,
        snapshot_root=snaps_dir,
        registry=reg,
    )
    assert merged_res["record"]["errors"] == []
    assert merged_res["manifest"]["outcome"] == "emitted"

    # Modify ONLY other_pb/other.proto; pb/demo.proto remains untouched ("unchanged")
    (repo_dir / "other_pb/other.proto").write_text(
        'syntax = "proto3";\npackage other;\nmessage Ping { int32 ok = 1; }\n',
        encoding="utf-8",
    )
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "pr1"],
        check=True,
    )
    pr1_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()

    pr_out = tmp_path / "out-pr1"
    pr_res = ci_mod.scan(
        repository_dir=repo_dir,
        stage="proposed",
        commit=pr1_sha,
        base=base_sha,
        pr=601,
        out_dir=pr_out,
        state_dir=state_dir,
        snapshot_root=snaps_dir,
        registry=reg,
    )
    assert pr_res["record"]["errors"] == []
    assert pr_res["manifest"]["outcome"] == "emitted"
    unit_manifest = json.loads((pr_out / "unit-manifest.json").read_text(encoding="utf-8"))
    by_urn = {u["urn"]: u for u in unit_manifest["units"]}
    assert by_urn["unit://git/opentelemetry-demo/pb/demo.proto"]["status"] == "unchanged"
    assert by_urn["unit://git/opentelemetry-demo/other_pb/other.proto"]["status"] == "extracted"

    desc_path = state_dir / "overlays/opentelemetry-demo/601/descriptor-diffs.json"
    assert desc_path.is_file()

    svc = ImpactService(BitemporalGraph(), state_dir=state_dir, snapshot_root=snaps_dir)
    rep = svc.impact(urn="kafka://otel-demo/orders", repository="opentelemetry-demo", pr=601)
    impact_validator.validate(rep)
    assert rep["changes"] == []
    assert evaluate_gate(
        contracts=[orders_contract], changes=rep["changes"], downstream=rep["downstream"]
    )["result"] == "pass"

    # Subsequent scan on the same (repository, pr) where neither base nor commit has protobuf units
    no_pb_config = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "schemas": [],
    }
    (repo_dir / ".lineage.yaml").write_text(yaml.safe_dump(no_pb_config), encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "rm", "-qf", "pb/demo.proto", "other_pb/other.proto"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "drop-pb-base"],
        check=True,
    )
    no_pb_base = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()
    (repo_dir / "README.md").write_text("docs\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "drop-pb-pr"],
        check=True,
    )
    no_pb_pr = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()

    ci_mod.scan(
        repository_dir=repo_dir,
        stage="proposed",
        commit=no_pb_pr,
        base=no_pb_base,
        pr=601,
        out_dir=tmp_path / "out-pr2",
        state_dir=state_dir,
        snapshot_root=snaps_dir,
        registry=reg,
    )
    assert not desc_path.exists()


def test_load_state_overlay_with_only_deleted_protobuf_unit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import platform

    import lineage.ci as ci_mod
    import lineage.plugins as plugins_mod
    from lineage.extractors.protobuf import ProtobufExtractor
    from lineage.extractors.protobuf.fixtures import _DEMO_PROTO_SUBSET, conformance_fixture
    from lineage.plugins import PluginRegistry
    from lineage.services.gate import evaluate_gate, load_contracts

    if platform.system() != "Linux":
        monkeypatch.setattr(plugins_mod, "isolated", lambda call, _timeout: call())
        monkeypatch.setattr(ci_mod, "isolated", lambda call, _timeout: call())

    impact_validator, _ = _openapi_validators()
    orders_contract = next(
        c for c in load_contracts() if c.get("_source_file") == "orders.contract.yaml"
    )
    base_cfg = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    pr_cfg = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "schemas": [],
    }

    repo_dir = tmp_path / "sole-proto-repo"
    repo_dir.mkdir()
    subprocess.run(["git", "-C", str(repo_dir), "init", "-q"], check=True)
    (repo_dir / ".lineage.yaml").write_text(yaml.safe_dump(base_cfg), encoding="utf-8")
    (repo_dir / "pb").mkdir()
    (repo_dir / "pb/demo.proto").write_bytes(_DEMO_PROTO_SUBSET)
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "base"],
        check=True,
    )
    base_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()

    # PR deletes the sole .proto unit and removes it from .lineage.yaml so snaps == []
    (repo_dir / ".lineage.yaml").write_text(yaml.safe_dump(pr_cfg), encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "rm", "-qf", "pb/demo.proto"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(repo_dir), "-c", "user.email=t@e.invalid", "-c", "user.name=T", "commit", "-qm", "delete-sole-proto"],
        check=True,
    )
    pr_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"], text=True).strip()

    reg = PluginRegistry()
    assert reg.register(ProtobufExtractor(), conformance_fixture())
    state_dir = tmp_path / "state"
    snaps_dir = tmp_path / "snaps"

    res = ci_mod.scan(
        repository_dir=repo_dir,
        stage="proposed",
        commit=pr_sha,
        base=base_sha,
        pr=701,
        out_dir=tmp_path / "out",
        state_dir=state_dir,
        snapshot_root=snaps_dir,
        registry=reg,
    )
    assert res["record"]["errors"] == []
    assert res["manifest"]["outcome"] == "emitted"
    completed = json.loads((state_dir / "overlays/opentelemetry-demo/701/completed-units.json").read_text(encoding="utf-8"))
    assert completed["units"] == {}

    mgr = OverlayManager(BitemporalGraph(), state_dir=state_dir, snapshot_root=snaps_dir)
    assert mgr.load_state_overlay("opentelemetry-demo", 701) is True
    entry = mgr._overlays[("opentelemetry-demo", 701)]
    assert entry.base_graph is not None
    assert entry.descriptor_diffs

    svc = ImpactService(BitemporalGraph(), state_dir=state_dir, snapshot_root=snaps_dir)
    rep = svc.impact(
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        repository="opentelemetry-demo",
        pr=701,
    )
    impact_validator.validate(rep)
    assert rep["changes"]
    assert all(
        c["element"] == "kafka://otel-demo/orders#shipping_address.zip_code"
        and c["kind"] == "removed"
        and c["class"] == "breaking"
        for c in rep["changes"]
    )
    assert any(c["from"] == "string" for c in rep["changes"])
    assert evaluate_gate(
        contracts=[orders_contract], changes=rep["changes"], downstream=rep["downstream"]
    )["result"] == "fail"
