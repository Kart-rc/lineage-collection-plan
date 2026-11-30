"""Shared pytest fixtures and marker registration for `tests/e2e/`.

Strictly zero top-level imports of Wave 2-5 modules. Only stdlib, declared test
dependencies (`pytest`, `yaml`, `jsonschema`, `openapi_spec_validator`), and
Wave 0-1 modules (`lineage.*`) are imported at module level.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
import json
from pathlib import Path
import platform
import subprocess
import sys
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from openapi_spec_validator import validate as validate_openapi
import pytest
import yaml

from lineage.archive import EventArchive
from lineage.config import parameters, repository_root, schema
from lineage.pipeline import RuntimePipeline
from lineage.plugins import PluginRegistry

_E2E_DIR = str(Path(__file__).resolve().parent)
if _E2E_DIR not in sys.path:
    sys.path.insert(0, _E2E_DIR)

from helpers import ApiProbe


def pytest_configure(config: pytest.Config) -> None:
    """Register E2E tier and self-check markers."""
    markers = [
        "e2e: opaque-box end-to-end tests against public boundaries",
        "e2e_selfcheck: Wave 0-1 + spec/schema/twin static harness self-checks",
        "tier1: isolated happy-path feature coverage tests",
        "tier2: boundary, corner-case, and negative tests",
        "tier3: cross-feature pairwise combination tests",
        "tier4: multi-wave real-world end-to-end scenario tests",
    ]
    for marker in markers:
        config.addinivalue_line("markers", marker)


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return repository_root()


@pytest.fixture(scope="session")
def params() -> dict[str, Any]:
    return parameters()


@pytest.fixture(scope="session")
def schemas() -> dict[str, Draft202012Validator]:
    schema_paths = {
        "envelope-v2": "factory/specs/evidence/interfaces/envelope-v2.schema.json",
        "unit-manifest": "factory/specs/build-collection/interfaces/unit-manifest.schema.json",
        "unit-snapshot": "factory/specs/evidence/interfaces/unit-snapshot.schema.json",
        "lineage-repo": "factory/specs/build-collection/interfaces/lineage-repo.schema.json",
        "lineage-changes": "factory/specs/changes/interfaces/lineage-changes.schema.json",
    }
    return {
        name: Draft202012Validator(schema(rel_path), format_checker=FormatChecker())
        for name, rel_path in schema_paths.items()
    }


@pytest.fixture(scope="session")
def openapi_spec(repo_root: Path) -> dict[str, Any]:
    spec_path = repo_root / "factory/specs/query-api/interfaces/openapi.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    validate_openapi(spec)
    return spec


@pytest.fixture(scope="session")
def fixtures_dir(repo_root: Path) -> Path:
    return repo_root / "fixtures/otel-demo-3.1.0"


@pytest.fixture(scope="session")
def golden_graph(fixtures_dir: Path) -> dict[str, Any]:
    return json.loads((fixtures_dir / "golden-graph.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def golden_dbt(fixtures_dir: Path) -> dict[str, Any]:
    return json.loads((fixtures_dir / "dbt/golden-dbt.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def change_replay(fixtures_dir: Path) -> dict[str, Any]:
    return json.loads((fixtures_dir / "change-replay.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def incident_scenarios(fixtures_dir: Path) -> dict[str, Any]:
    return json.loads((fixtures_dir / "incident-scenarios.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def catalog(fixtures_dir: Path) -> dict[str, Any]:
    return yaml.safe_load((fixtures_dir / "catalog.yaml").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def checks_config(fixtures_dir: Path) -> dict[str, Any]:
    return yaml.safe_load((fixtures_dir / "checks.yaml").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def aliases(fixtures_dir: Path) -> dict[str, Any]:
    return json.loads((fixtures_dir / "aliases.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def discovered_plugins() -> PluginRegistry:
    registry = PluginRegistry()
    if platform.system() != "Linux":
        import lineage.plugins as _plugins_mod

        original_isolated = _plugins_mod.isolated
        _plugins_mod.isolated = lambda call, _timeout: call()
        try:
            registry.discover()
        finally:
            _plugins_mod.isolated = original_isolated
    else:
        registry.discover()
    return registry


@pytest.fixture
def e2e_git_repo(tmp_path: Path) -> Callable[..., tuple[Path, str]]:
    """Factory creating isolated temporary Git repositories with multi-commit support."""
    counter = 0

    def _git(repo_dir: Path, *args: str) -> str:
        proc = subprocess.run(
            ["git", "-C", str(repo_dir), *args],
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        )
        return proc.stdout.strip()

    def make_repo(
        files: Mapping[str, str | bytes | None] | None = None,
        *,
        repo_dir: Path | None = None,
        message: str = "e2e fixture commit",
        branch: str | None = None,
        name: str | None = None,
    ) -> tuple[Path, str]:
        nonlocal counter
        if repo_dir is None:
            counter += 1
            repo_dir = tmp_path / (name or f"git-repo-{counter}")
            repo_dir.mkdir(parents=True, exist_ok=True)
            _git(repo_dir, "init", "-q")
            _git(repo_dir, "config", "user.email", "e2e-fixture@lineage.invalid")
            _git(repo_dir, "config", "user.name", "E2E Fixture")
            if branch:
                _git(repo_dir, "checkout", "-qb", branch)
        elif branch:
            existing = _git(repo_dir, "branch", "--list", branch)
            if existing:
                _git(repo_dir, "checkout", "-q", branch)
            else:
                _git(repo_dir, "checkout", "-qb", branch)

        for rel_path, content in (files or {}).items():
            target = repo_dir / rel_path
            if content is None:
                if target.exists():
                    target.unlink()
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                if isinstance(content, bytes):
                    target.write_bytes(content)
                else:
                    target.write_text(content, encoding="utf-8")

        _git(repo_dir, "add", "-A")
        _git(repo_dir, "commit", "-qm", message, "--allow-empty")
        head_sha = _git(repo_dir, "rev-parse", "HEAD")
        return repo_dir, head_sha

    return make_repo


@pytest.fixture
def e2e_runtime_env(tmp_path: Path) -> dict[str, Any]:
    """Isolated archive, snapshot, state, capture, and output directories + pipeline helper."""
    base = tmp_path / "runtime"
    archive_dir = base / "archive"
    snapshot_root = base / "snapshots"
    state_dir = base / "state"
    out_dir = base / "out"
    capture_dir = base / "capture"
    for directory in (archive_dir, snapshot_root, state_dir, out_dir, capture_dir):
        directory.mkdir(parents=True, exist_ok=True)

    opened_archives: list[EventArchive] = []

    def make_pipeline(
        *,
        archive_path: Path | None = None,
        snapshot_path: Path | None = None,
        route: dict[str, Any] | None = None,
        store: Any = None,
    ) -> RuntimePipeline:
        arch = EventArchive(archive_path or archive_dir)
        opened_archives.append(arch)
        return RuntimePipeline(
            arch,
            store=store,
            snapshot_root=snapshot_path or snapshot_root,
            route=route,
        )

    try:
        yield {
            "base": base,
            "archive_dir": archive_dir,
            "snapshot_root": snapshot_root,
            "state_dir": state_dir,
            "out_dir": out_dir,
            "capture_dir": capture_dir,
            "make_pipeline": make_pipeline,
        }
    finally:
        for arch in opened_archives:
            try:
                arch.close()
            except Exception:
                pass


@pytest.fixture
def query_api_probe(openapi_spec: dict[str, Any]) -> ApiProbe:
    """Lazy OpenAPI-validating Query API probe (raises ContractNotImplementedError if absent)."""
    return ApiProbe(openapi_spec=openapi_spec)


@pytest.fixture
def make_api_probe(openapi_spec: dict[str, Any]) -> Callable[..., ApiProbe]:
    """Factory returning an ApiProbe wired to optional runtime context/environment."""

    def _factory(
        runtime_env: dict[str, Any] | None = None,
        *,
        base_url: str | None = None,
        context: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> ApiProbe:
        probe = ApiProbe(openapi_spec=openapi_spec, base_url=base_url, context=context)
        if runtime_env is not None or kwargs:
            return probe.with_env(runtime_env, **kwargs)
        return probe

    return _factory
