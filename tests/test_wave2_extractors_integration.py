"""Wave 2 M1d integration tests: entry points, packaging, 10-plugin conformance, and multi-extractor scan."""
from __future__ import annotations

import configparser
import copy
from importlib import metadata
import json
from pathlib import Path
import platform
import subprocess
import sys
import time
import zipfile

import pytest
import yaml

import lineage.ci as ci_mod
from lineage.ci import _finalize_events, _hash_files, scan
from lineage.config import repository_root, schema
from lineage.evidence import prepare_event
import lineage.extractors as extractors_pkg
from lineage.extractors import CONFORMANCE_ENTRY_POINTS, EXTRACTOR_ENTRY_POINTS
from lineage.extractors.model_assisted import validate_egress, verify_candidate_edges
from lineage.extractors.service_fields import go_extractor
from lineage.merge import MergeEngine, UnitSnapshot
import lineage.plugins as plugins_mod
from lineage.plugins import (
    ConformanceFixture,
    ExtractContext,
    PluginRegistry,
    RepoView,
    StubExtractor,
    UnitRef,
    _accuracy_floor,
    _decode,
    _encode,
    canonical,
    check_conformance,
    digest,
    opaque_event,
)

ROOT = repository_root()
OTEL_DEMO_ROOT = Path("/tmp/lineage-external-repos/opentelemetry-demo")
OTEL_DEMO_COMMIT = "dedc0178918e260823323b8d95005a8cb924b007"
EXPECTED_EXTRACTOR_NAMES = (
    "bi-exposure",
    "dbt-sql",
    "ef-core-orm",
    "feast",
    "go-assembly",
    "kotlin-fields",
    "mlflow",
    "model-assisted",
    "protobuf",
    "pyflink",
)


def _git(directory: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(directory), *args],
        stderr=subprocess.DEVNULL,
    ).decode().strip()


def _init_git_repo(directory: Path, files: dict[str, bytes | str], message: str = "init") -> str:
    directory.mkdir(parents=True, exist_ok=True)
    _git(directory, "init", "-q")
    for rel, content in files.items():
        target = directory / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            target.write_bytes(content)
        else:
            target.write_text(content, encoding="utf-8")
    _git(directory, "add", ".")
    _git(
        directory,
        "-c",
        "user.email=m1d-test@example.invalid",
        "-c",
        "user.name=M1d Test",
        "commit",
        "-qm",
        message,
    )
    return _git(directory, "rev-parse", "HEAD")


def _patch_isolated_for_macos(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bypass Linux-only seccomp/procfs inside isolated() on non-Linux hosts."""
    if platform.system() != "Linux":
        monkeypatch.setattr(plugins_mod, "isolated", lambda call, timeout: call())
        monkeypatch.setattr(ci_mod, "isolated", lambda call, timeout: call())


# ---------------------------------------------------------------------------
# 1. Entry Points, Package Exports, and Wheel Metadata
# ---------------------------------------------------------------------------


def test_entry_points_registered_and_loadable_without_js_service_fields():
    extractor_eps = {ep.name: ep for ep in metadata.entry_points(group="lineage_ci.extractors")}
    conformance_eps = {ep.name: ep for ep in metadata.entry_points(group="lineage_ci.conformance")}

    assert tuple(sorted(extractor_eps)) == EXPECTED_EXTRACTOR_NAMES
    assert tuple(sorted(conformance_eps)) == EXPECTED_EXTRACTOR_NAMES
    assert "js-service-fields" not in extractor_eps
    assert "js-service-fields" not in conformance_eps

    assert tuple(sorted(EXTRACTOR_ENTRY_POINTS)) == EXPECTED_EXTRACTOR_NAMES
    assert tuple(sorted(CONFORMANCE_ENTRY_POINTS)) == EXPECTED_EXTRACTOR_NAMES

    repo_schema = schema("factory/specs/build-collection/interfaces/lineage-repo.schema.json")
    allowed_enum = set(repo_schema["$defs"]["extractorName"]["enum"])
    assert set(EXPECTED_EXTRACTOR_NAMES).issubset(allowed_enum)

    for name in EXPECTED_EXTRACTOR_NAMES:
        assert extractor_eps[name].value == EXTRACTOR_ENTRY_POINTS[name]
        assert conformance_eps[name].value == CONFORMANCE_ENTRY_POINTS[name]
        plugin = extractor_eps[name].load()
        fixture = conformance_eps[name].load()()
        assert plugin.name == name
        assert isinstance(fixture, ConformanceFixture)


def test_extractors_package_lazy_getattr_keeps_worker_imports_minimal():
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import json, sys, lineage.extractors as ex; "
                "loaded_sub = [m for m in sys.modules if m.startswith('lineage.extractors.')]; "
                "print(json.dumps({'loaded_sub': loaded_sub, 'count': len(ex.EXTRACTOR_ENTRY_POINTS)})); "
                "assert not loaded_sub, loaded_sub; "
                "assert ex.go_extractor.name == 'go-assembly'; "
                "assert 'lineage.extractors.dbt_sql' not in sys.modules"
            ),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(probe.stdout)
    assert data["loaded_sub"] == []
    assert data["count"] == 10
    assert extractors_pkg.EXTRACTOR_ENTRY_POINTS["dbt-sql"] == "lineage.extractors.dbt_sql:extractor"
    with pytest.raises(AttributeError):
        getattr(extractors_pkg, "nonexistent_symbol_xyz")


def test_wheel_metadata_contains_all_10_entry_points_and_extractors_init(tmp_path: Path):
    wheel_dir = tmp_path / "wheels"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-deps",
            "--no-build-isolation",
            "--wheel-dir",
            str(wheel_dir),
            str(ROOT),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    wheel = next(wheel_dir.glob("*.whl"))

    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        assert "lineage/extractors/__init__.py" in names
        ep_files = [n for n in names if n.endswith(".dist-info/entry_points.txt")]
        assert len(ep_files) == 1
        ep_text = archive.read(ep_files[0]).decode("utf-8")

    parser = configparser.ConfigParser()
    parser.read_string(ep_text)
    assert sorted(parser["lineage_ci.extractors"]) == list(EXPECTED_EXTRACTOR_NAMES)
    assert sorted(parser["lineage_ci.conformance"]) == list(EXPECTED_EXTRACTOR_NAMES)
    assert "js-service-fields" not in parser["lineage_ci.extractors"]
    assert "js-service-fields" not in parser["lineage_ci.conformance"]


# ---------------------------------------------------------------------------
# 2. Full 10-Plugin Conformance, IPC Round-Trip & PluginRegistry.discover()
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", EXPECTED_EXTRACTOR_NAMES)
def test_all_10_plugins_offline_conformance_ipc_and_floors(name: str):
    ext_ep = next(ep for ep in metadata.entry_points(group="lineage_ci.extractors") if ep.name == name)
    conf_ep = next(ep for ep in metadata.entry_points(group="lineage_ci.conformance") if ep.name == name)
    plugin = ext_ep.load()
    fixture = conf_ep.load()()

    floor = _accuracy_floor(plugin.name)
    assert 0 < fixture.deadline_seconds <= 5.0
    assert floor["precision"] <= fixture.minimum_precision <= 1.0
    assert floor["recall"] <= fixture.minimum_recall <= 1.0

    # IPC JSON round-trip using plugins._encode / plugins._decode
    payload = [plugin.name, plugin.version, sorted(plugin.technologies), fixture]
    encoded = json.dumps(payload, default=_encode)
    assert len(encoded.encode("utf-8")) < 16 * 1024 * 1024
    dec_name, dec_ver, dec_tech, dec_fix = json.loads(encoded, object_hook=_decode)
    assert dec_name == plugin.name
    assert dec_ver == plugin.version
    assert set(dec_tech) == set(plugin.technologies)
    assert isinstance(dec_fix, ConformanceFixture)

    def run_extract(repo: RepoView, unit: UnitRef) -> list[dict]:
        ctx = ExtractContext(repo, time.monotonic() + fixture.deadline_seconds)
        return list(plugin.extract(unit, ctx))

    runs = [run_extract(dec_fix.repo, dec_fix.unit) for _ in range(3)]
    variants = [run_extract(r, dec_fix.unit) for r in (dec_fix.reformatted, dec_fix.renamed)]
    unreadable = run_extract(dec_fix.repo, dec_fix.unreadable)

    for ev_list in runs + variants + [unreadable]:
        for ev in ev_list:
            assert "weight" not in ev.get("evidence", {}), f"{name} set evidence.weight"
            prepare_event(ev)

    assert len({canonical(ev_list) for ev_list in runs}) == 1, f"{name} is not deterministic"
    edges = {canonical(ev["edge"]) for ev in runs[0]}
    golden = {canonical(edge) for edge in dec_fix.expected_edges}
    precision = len(edges & golden) / len(edges) if edges else float(not golden)
    recall = len(edges & golden) / len(golden) if golden else float(not edges)
    assert precision >= dec_fix.minimum_precision
    assert recall >= dec_fix.minimum_recall
    assert all({canonical(ev["edge"]) for ev in ev_list} == edges for ev_list in variants)
    assert bool(unreadable) and all(ev.get("edge", {}).get("opaque") for ev in unreadable)


def test_plugin_registry_discover_with_simulated_isolation(monkeypatch: pytest.MonkeyPatch):
    _patch_isolated_for_macos(monkeypatch)
    registry = PluginRegistry()
    registry.discover(deadline=time.monotonic() + 30.0)
    assert registry.rejected == {}
    assert tuple(sorted(p.name for p in registry.values())) == EXPECTED_EXTRACTOR_NAMES


@pytest.mark.skipif(platform.system() != "Linux", reason="Linux seccomp isolation")
def test_plugin_registry_discover_and_conformance_linux_seccomp():
    registry = PluginRegistry()
    registry.discover(deadline=time.monotonic() + 60.0)
    assert registry.rejected == {}
    assert tuple(sorted(p.name for p in registry.values())) == EXPECTED_EXTRACTOR_NAMES

    conformance_eps = {ep.name: ep.load()() for ep in metadata.entry_points(group="lineage_ci.conformance")}
    for plugin in registry.values():
        checks = check_conformance(plugin, conformance_eps[plugin.name])
        assert all(checks.values()), (plugin.name, checks)


# ---------------------------------------------------------------------------
# 3. ci._finalize_events & WP-29 model-assisted ci.py:152 Boundary
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", [n for n in EXPECTED_EXTRACTOR_NAMES if n != "model-assisted"])
def test_ci_finalize_events_accepts_all_9_ci_static_extractors(name: str):
    ext_ep = next(ep for ep in metadata.entry_points(group="lineage_ci.extractors") if ep.name == name)
    conf_ep = next(ep for ep in metadata.entry_points(group="lineage_ci.conformance") if ep.name == name)
    plugin = ext_ep.load()
    fixture = conf_ep.load()()

    events = list(plugin.extract(fixture.unit, ExtractContext(fixture.repo, time.monotonic() + fixture.deadline_seconds)))
    c_hash = _hash_files(fixture.repo, fixture.unit.files)
    i_hash = digest({"schemas": _hash_files(fixture.repo, [r.path for r in plugin.inputs(fixture.unit)])})
    finalized = _finalize_events(events, fixture.unit, fixture.repo, plugin, c_hash, i_hash, pr=None)
    assert finalized
    assert all(ev["evidence"]["source"] == "ci_static" for ev in finalized)
    assert all(ev["evidence"]["weight"] == 0.6 for ev in finalized)


def test_model_assisted_preserves_candidate_state_and_documents_ci_py_152_boundary():
    ext_ep = next(ep for ep in metadata.entry_points(group="lineage_ci.extractors") if ep.name == "model-assisted")
    conf_ep = next(ep for ep in metadata.entry_points(group="lineage_ci.conformance") if ep.name == "model-assisted")
    plugin = ext_ep.load()
    fixture = conf_ep.load()()

    events = list(plugin.extract(fixture.unit, ExtractContext(fixture.repo, time.monotonic() + fixture.deadline_seconds)))
    assert events
    prepared = [prepare_event(ev) for ev in events]
    assert all(ev["evidence"]["source"] == "declared" for ev in prepared)
    assert all(ev["evidence"]["weight"] == 0.50 for ev in prepared)

    engine = MergeEngine()
    snap = UnitSnapshot.build(
        unit=fixture.unit.urn,
        producer=prepared[0]["producer"],
        generation=1,
        valid_at=fixture.repo.timestamp,
        recorded_at=fixture.repo.timestamp,
        events=prepared,
    )
    res = engine.replace_unit(snap)
    assert not res.held
    projected = engine.snapshot(fixture.repo.timestamp)
    assert projected
    assert all(st.state == "candidate" and st.confidence == 0.50 for st in projected.values())

    # _finalize_events accepts declared evidence ONLY for model-assisted with evidence.model,
    # preserving weight=0.50, candidate state, and evidence.model while rejecting missing model
    # metadata or declared evidence from non-model-assisted extractors.
    c_hash = _hash_files(fixture.repo, fixture.unit.files)
    i_hash = digest({"schemas": _hash_files(fixture.repo, [r.path for r in plugin.inputs(fixture.unit)])})
    finalized = _finalize_events(events, fixture.unit, fixture.repo, plugin, c_hash, i_hash, pr=None)
    assert finalized
    assert all(ev["evidence"]["source"] == "declared" for ev in finalized)
    assert all(ev["evidence"]["weight"] == 0.50 for ev in finalized)
    assert all(isinstance(ev["evidence"].get("model"), dict) for ev in finalized)

    # Diagnostic ci_static fallback events are still accepted for model-assisted.
    diag = _finalize_events(
        [opaque_event(fixture.unit, fixture.repo, "EXTRACTOR_ERROR", "lineage-extractors/stub@0.1.0")],
        fixture.unit,
        fixture.repo,
        plugin,
        c_hash,
        i_hash,
        pr=None,
        replacing=False,
    )
    assert len(diag) == 1
    assert diag[0]["evidence"]["source"] == "ci_static"

    # Reject declared evidence missing evidence.model even when plugin is model-assisted.
    missing_model = copy.deepcopy(events[0])
    missing_model["evidence"].pop("model", None)
    with pytest.raises(ValueError, match="evidence\\.model"):
        _finalize_events([missing_model], fixture.unit, fixture.repo, plugin, c_hash, i_hash, pr=None)

    # Reject declared evidence from any non-model-assisted extractor.
    dbt_plugin = next(
        ep for ep in metadata.entry_points(group="lineage_ci.extractors") if ep.name == "dbt-sql"
    ).load()
    with pytest.raises(ValueError, match="ci_static"):
        _finalize_events(events, fixture.unit, fixture.repo, dbt_plugin, c_hash, i_hash, pr=None)
    with pytest.raises(ValueError, match="ci_static"):
        _finalize_events(events, fixture.unit, fixture.repo, StubExtractor(), c_hash, i_hash, pr=None)


# ---------------------------------------------------------------------------
# 4. Disjoint UnitRef & Multi-Extractor lineage-ci Scan Parity
# ---------------------------------------------------------------------------


def test_multi_extractor_scan_otel_orders_dbt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    _patch_isolated_for_macos(monkeypatch)
    dbt_dir = ROOT / "fixtures/otel-demo-3.1.0/dbt"
    cfg_text = (ROOT / "fixtures/otel-demo-3.1.0/onboarding/otel-orders-dbt.lineage.yaml").read_text()

    files: dict[str, bytes | str] = {".lineage.yaml": cfg_text}
    for p in sorted(dbt_dir.rglob("*")):
        if p.is_file():
            files[p.relative_to(ROOT).as_posix()] = p.read_bytes()

    repo_dir = tmp_path / "otel-dbt-repo"
    commit = _init_git_repo(repo_dir, files)

    registry = PluginRegistry()
    registry.discover(deadline=time.monotonic() + 30.0)
    result = scan(
        repository_dir=repo_dir,
        stage="merged",
        commit=commit,
        registry=registry,
        out_dir=tmp_path / "out",
    )
    assert result["manifest"]["outcome"] == "emitted"
    units = result["manifest"]["units"]
    urns = [u["urn"] for u in units]
    assert len(urns) == len(set(urns)) == 2
    by_ext = {u["extractor"]: u for u in units}
    assert set(by_ext) == {"dbt-sql", "bi-exposure"}
    assert by_ext["dbt-sql"]["status"] == "extracted"
    assert by_ext["bi-exposure"]["status"] == "extracted"
    assert by_ext["dbt-sql"]["events"] > 0
    assert by_ext["bi-exposure"]["events"] > 0


def test_multi_extractor_scan_fraud_detection_sample(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    _patch_isolated_for_macos(monkeypatch)
    sample_dir = ROOT / "fixtures/complement/fraud_detection_sample"

    cfg = {
        "version": 1,
        "repository": "fraud-detection-sample",
        "environment": "fraud-detection",
        "owner": "team-risk",
        "projects": [
            {"kind": "pyflink", "path": "src/fraud_detection/streaming"},
            {"kind": "feast", "path": "feast_repo"},
            {"kind": "mlflow", "path": "src/fraud_detection/models"},
        ],
    }
    files: dict[str, bytes | str] = {".lineage.yaml": yaml.safe_dump(cfg)}
    for p in sorted(sample_dir.rglob("*")):
        if p.is_file():
            files[p.relative_to(sample_dir).as_posix()] = p.read_bytes()

    repo_dir = tmp_path / "fraud-repo"
    commit = _init_git_repo(repo_dir, files)

    registry = PluginRegistry()
    registry.discover(deadline=time.monotonic() + 30.0)
    result = scan(
        repository_dir=repo_dir,
        stage="merged",
        commit=commit,
        registry=registry,
        out_dir=tmp_path / "out",
    )
    assert result["manifest"]["outcome"] == "emitted"
    units = result["manifest"]["units"]
    urns = [u["urn"] for u in units]
    assert len(urns) == len(set(urns)) == 3
    by_ext = {u["extractor"]: u for u in units}
    assert set(by_ext) == {"pyflink", "feast", "mlflow"}
    assert all(u["status"] == "extracted" and u["events"] > 0 for u in by_ext.values())


@pytest.mark.skipif(not OTEL_DEMO_ROOT.is_dir(), reason="opentelemetry-demo external repo not checked out")
def test_disjoint_unitref_ownership_across_opentelemetry_demo():
    cfg = yaml.safe_load((ROOT / "fixtures/otel-demo-3.1.0/onboarding/opentelemetry-demo.lineage.yaml").read_text())
    repo = RepoView.from_git(OTEL_DEMO_ROOT, OTEL_DEMO_COMMIT, exclude=tuple(cfg.get("exclude", [])), config=cfg)

    registry_eps = {ep.name: ep.load() for ep in metadata.entry_points(group="lineage_ci.extractors")}
    all_paths = [
        item["path"]
        for section in ("services", "schemas", "projects")
        for item in cfg.get(section, [])
    ]

    claimed: dict[str, str] = {}
    for name in EXPECTED_EXTRACTOR_NAMES:
        plugin = registry_eps[name]
        for unit in plugin.detect(repo, all_paths):
            assert unit.urn not in claimed, f"Overlapping UnitRef {unit.urn}: {claimed[unit.urn]} vs {name}"
            claimed[unit.urn] = name

    assert claimed == {
        "unit://git/opentelemetry-demo/pb/demo.proto": "protobuf",
        "unit://git/opentelemetry-demo/src/currency": "protobuf",
        "unit://git/opentelemetry-demo/src/checkout": "go-assembly",
        "unit://git/opentelemetry-demo/src/product-catalog": "go-assembly",
        "unit://git/opentelemetry-demo/src/fraud-detection": "kotlin-fields",
        "unit://git/opentelemetry-demo/src/accounting": "ef-core-orm",
        "unit://git/opentelemetry-demo/src/email": "model-assisted",
    }


# ---------------------------------------------------------------------------
# 5. Cross-Boundary Compatibility Checks (go.py rust gap + model_assisted wrappers)
# ---------------------------------------------------------------------------


def test_go_assembly_does_not_claim_explicit_non_go_language_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    _patch_isolated_for_macos(monkeypatch)
    cfg = {
        "version": 1,
        "repository": "compat-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "services": [
            {"name": "checkout", "path": "src/checkout", "language": "go", "extractors": ["go-assembly"]},
            {"name": "shipping", "path": "src/shipping", "language": "rust"},
        ],
    }
    repo_dir = tmp_path / "compat-repo"
    commit = _init_git_repo(
        repo_dir,
        {
            ".lineage.yaml": yaml.safe_dump(cfg),
            "src/checkout/main.go": "package main\n",
            "src/shipping/main.go": "package main\n",
        },
    )

    repo = RepoView.from_git(repo_dir, commit, config=cfg)
    detected = go_extractor.detect(repo, ["src/checkout", "src/shipping"])
    assert [u.path for u in detected] == ["src/checkout"]

    registry = PluginRegistry()
    registry.discover(deadline=time.monotonic() + 30.0)
    result = scan(
        repository_dir=repo_dir,
        stage="merged",
        commit=commit,
        registry=registry,
        out_dir=tmp_path / "out",
    )
    shipping = next(u for u in result["manifest"]["units"] if u["urn"].endswith("src/shipping"))
    assert shipping["status"] == "opaque"
    assert shipping["reason"] == "UNPARSED_LANGUAGE"
    assert "src/shipping: claimed by no extractor" in result["record"]["errors"]


def test_model_assisted_compatibility_wrappers():
    proposed = [
        {
            "from": "api://otel-demo/checkout/PlaceOrder/request#nonexistent_ghost_field",
            "to": "svc://otel-demo/email#ghost_col",
            "class": "DIRECT",
            "subtype": "IDENTITY",
        },
        {
            "from": "api://otel-demo/checkout/PlaceOrder/request#email",
            "to": "svc://otel-demo/email#recipient",
            "class": "DIRECT",
            "subtype": "IDENTITY",
        },
    ]
    accepted, rejected = verify_candidate_edges(
        proposed,
        known_schemas={"api://otel-demo/checkout/PlaceOrder/request": {"email", "order_id"}},
    )
    assert len(accepted) == 1
    assert accepted[0]["from"].endswith("#email")
    assert len(rejected) == 1

    validate_egress(endpoint="local://bedrock-twin", payload="puts order.order_id")
    with pytest.raises(ValueError):
        validate_egress(
            endpoint="https://api.openai.com/v1/chat/completions",
            payload="AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )
