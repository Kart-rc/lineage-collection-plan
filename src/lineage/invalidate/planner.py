"""Incremental unit invalidation planner based on content and input-schema hashes (WP-30)."""
from __future__ import annotations

from dataclasses import dataclass, replace
from importlib import metadata
import json
import os
from pathlib import Path
import tempfile
from typing import Any, Sequence

from lineage.ci import _hash_files, _unclaimed, _unit_key, read_config
from lineage.plugins import (
    InputRef,
    PluginRegistry,
    RepoView,
    StubExtractor,
    UnitRef,
    canonical,
    checked_path,
    digest,
)


@dataclass(frozen=True)
class UnitHashRecord:
    """Recorded hash tuple for one extraction unit at a specific commit."""

    urn: str
    path: str
    files: tuple[str, ...]
    name: str
    kind: str
    environment: str
    extractor: str
    extractor_version: str
    content_hash: str
    input_schema_hash: str
    input_paths: tuple[str, ...] = ()

    def key(self) -> tuple[str, str, str, str]:
        return (self.extractor, self.extractor_version, self.content_hash, self.input_schema_hash)

    def to_manifest_dict(self) -> dict[str, Any]:
        return {
            "urn": self.urn,
            "path": self.path,
            "files": list(self.files),
            "name": self.name,
            "kind": self.kind,
            "environment": self.environment,
            "extractor": self.extractor,
            "extractor_version": self.extractor_version,
            "content_hash": self.content_hash,
            "input_schema_hash": self.input_schema_hash,
            "input_paths": list(self.input_paths),
        }

    @classmethod
    def from_manifest_dict(cls, row: dict[str, Any]) -> "UnitHashRecord":
        return cls(
            urn=str(row["urn"]),
            path=str(row.get("path", "")),
            files=tuple(row.get("files", ())),
            name=str(row.get("name", "unit")),
            kind=str(row.get("kind", "service")),
            environment=str(row.get("environment", "fixture")),
            extractor=str(row["extractor"]),
            extractor_version=str(row["extractor_version"]),
            content_hash=str(row["content_hash"]),
            input_schema_hash=str(row["input_schema_hash"]),
            input_paths=tuple(row.get("input_paths", ())),
        )


@dataclass(frozen=True)
class InvalidationPlan:
    """Result of incremental invalidation planning for a repository commit."""

    repository: str
    commit: str
    base_commit: str | None
    units_to_extract: tuple[UnitRef, ...]
    skipped_units: tuple[UnitRef, ...]
    records: dict[str, UnitHashRecord]
    state_path: Path | None = None


def _atomic_write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".invalidate-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(canonical(payload))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def _load_json(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _discover_extractors(registry: PluginRegistry | None = None) -> list[Any]:
    """Resolve extractors from explicit registry or direct entry points (macOS-safe)."""
    if registry is not None:
        return list(registry.values())

    plugins: list[Any] = []
    seen_names: set[str] = set()
    eps = sorted(metadata.entry_points(group="lineage_ci.extractors"), key=lambda ep: ep.name)
    for ep in eps:
        plugin = ep.load()
        name = getattr(plugin, "name", ep.name)
        if name in seen_names:
            continue
        if all(hasattr(plugin, attr) for attr in ("name", "version", "detect", "inputs", "extract")):
            plugins.append(plugin)
            seen_names.add(name)
    if not plugins:
        plugins.append(StubExtractor())
    return plugins


def _load_repo_view(repo_dir: str | Path, commit: str, config_path: str = ".lineage.yaml") -> RepoView:
    directory = Path(repo_dir).resolve()
    repo = RepoView.from_git(directory, commit)
    config, errors = read_config(repo.read_bytes(checked_path(config_path)))
    if errors or config is None:
        raise ValueError("Invalid .lineage.yaml configuration: " + "; ".join(errors))
    return replace(repo, config=config, exclude=tuple(config.get("exclude", [])))


def _detect_repo_units(repo: RepoView, extractors: Sequence[Any]) -> list[tuple[UnitRef, Any]]:
    config = repo.config
    descriptors = [
        (section, item)
        for section in ("services", "schemas", "projects")
        for item in config.get(section, [])
        if isinstance(item, dict) and item.get("path")
    ]
    repo_name = config["repository"]
    expected_prefix = f"unit://git/{repo_name}/"

    found: list[tuple[UnitRef, Any]] = []
    claimed_paths: set[str] = set()
    claimed_urns: set[str] = set()

    for plugin in extractors:
        paths = [
            item["path"]
            for _, item in descriptors
            if not item.get("extractors") or plugin.name in item["extractors"]
        ]
        if not paths:
            continue
        try:
            detected = plugin.detect(repo, paths)
        except Exception:
            continue
        if not isinstance(detected, list):
            continue

        for section, item in descriptors:
            norm_item_path = checked_path(item["path"])
            if plugin.name in item.get("extractors", []) and not any(
                isinstance(u, UnitRef)
                and (checked_path(u.path) == norm_item_path or checked_path(u.path).startswith(norm_item_path + "/"))
                for u in detected
            ):
                detected.append(_unclaimed(item, section, config, repo))

        for unit in detected:
            if not isinstance(unit, UnitRef):
                continue
            unit_path = checked_path(unit.path)
            if not any(unit_path == checked_path(p) or unit_path.startswith(checked_path(p) + "/") for p in paths):
                continue
            if not unit.urn.startswith(expected_prefix) or unit.urn != expected_prefix + unit_path:
                continue
            repo_unit_files = set(repo.files(unit_path))
            if not all(f in repo_unit_files for f in unit.files):
                continue
            if unit.urn in claimed_urns:
                continue
            found.append((unit, plugin))
            claimed_urns.add(unit.urn)
            for p in paths:
                norm_p = checked_path(p)
                if unit_path == norm_p or unit_path.startswith(norm_p + "/"):
                    claimed_paths.add(p)

    stub = StubExtractor()
    for section, item in descriptors:
        if item["path"] not in claimed_paths:
            unit = _unclaimed(item, section, config, repo)
            if unit.urn not in claimed_urns:
                found.append((unit, stub))
                claimed_urns.add(unit.urn)

    found.sort(key=lambda entry: entry[0].urn)
    return found


def compute_unit_hashes(
    repo: RepoView,
    *,
    registry: PluginRegistry | None = None,
    extractors: Sequence[Any] | None = None,
) -> tuple[list[tuple[UnitRef, Any]], dict[str, UnitHashRecord]]:
    """Detect all units in ``repo`` and compute their deterministic hash tuples."""
    plugins = list(extractors) if extractors is not None else _discover_extractors(registry)
    detected = _detect_repo_units(repo, plugins)
    records: dict[str, UnitHashRecord] = {}
    enriched_units: list[tuple[UnitRef, Any]] = []

    for unit, plugin in detected:
        refs = list(plugin.inputs(unit))
        if not all(isinstance(ref, InputRef) for ref in refs):
            raise ValueError(f"Extractor {plugin.name} returned invalid InputRef")
        ref_paths = tuple(sorted({ref.path for ref in refs}))
        existing_ref_paths = tuple(ref.path for ref in unit.input_refs)
        if tuple(sorted(set(existing_ref_paths))) != ref_paths:
            unit = replace(unit, input_refs=tuple(InputRef(p) for p in ref_paths))

        content_hash = _hash_files(repo, unit.files)
        input_schema_hash = digest(
            {
                "schemas": _hash_files(repo, ref_paths),
                "identity": {"name": unit.name, "kind": unit.kind, "environment": unit.environment},
            }
        )
        record = UnitHashRecord(
            urn=unit.urn,
            path=unit.path,
            files=tuple(unit.files),
            name=unit.name,
            kind=unit.kind,
            environment=unit.environment,
            extractor=plugin.name,
            extractor_version=str(plugin.version),
            content_hash=content_hash,
            input_schema_hash=input_schema_hash,
            input_paths=ref_paths,
        )
        records[unit.urn] = record
        enriched_units.append((unit, plugin))

    return enriched_units, records


def _load_prior_records(
    state_root: Path | None,
    repository: str,
) -> tuple[str | None, dict[str, tuple[str, str, str, str]]]:
    if state_root is None:
        return None, {}
    repo_state_dir = state_root / repository
    inv_file = repo_state_dir / "invalidation-state.json"
    inv_data = _load_json(inv_file)
    if inv_data and inv_data.get("repository") == repository and isinstance(inv_data.get("units"), dict):
        keys: dict[str, tuple[str, str, str, str]] = {}
        for urn, row in inv_data["units"].items():
            if isinstance(row, dict):
                try:
                    keys[urn] = _unit_key(row)
                except KeyError:
                    continue
        return inv_data.get("commit"), keys

    merged_file = repo_state_dir / "candidate-merged.json"
    merged_data = _load_json(merged_file)
    if (
        merged_data
        and merged_data.get("candidate") is True
        and merged_data.get("repository") == repository
        and isinstance(merged_data.get("units"), dict)
    ):
        keys = {}
        for urn, entry in merged_data["units"].items():
            if isinstance(entry, dict) and entry.get("complete") is True and isinstance(entry.get("manifest"), dict):
                try:
                    keys[urn] = _unit_key(entry["manifest"])
                except KeyError:
                    continue
        return merged_data.get("commit"), keys
    return None, {}


def _save_records(
    state_root: Path,
    repository: str,
    commit: str,
    records: dict[str, UnitHashRecord],
) -> Path:
    inv_file = state_root / repository / "invalidation-state.json"
    payload = {
        "repository": repository,
        "commit": commit,
        "units": {urn: record.to_manifest_dict() for urn, record in sorted(records.items())},
    }
    _atomic_write_json(inv_file, payload)
    return inv_file


def plan_invalidation(
    repo_dir: str | Path,
    commit: str,
    *,
    base_commit: str | None = None,
    config_path: str = ".lineage.yaml",
    state_dir: str | Path | None = None,
    registry: PluginRegistry | None = None,
    update_state: bool = True,
    return_plan: bool = False,
) -> list[UnitRef] | InvalidationPlan:
    """Return only units whose (extractor, version, content_hash, input_schema_hash) changed."""
    repo = _load_repo_view(repo_dir, commit, config_path)
    repository = repo.config["repository"]
    extractors = _discover_extractors(registry)
    units_with_plugins, current_records = compute_unit_hashes(repo, extractors=extractors)

    state_root = Path(state_dir).resolve() if state_dir is not None else None
    prior_commit, prior_keys = _load_prior_records(state_root, repository)

    if base_commit is not None:
        base_repo = _load_repo_view(repo_dir, base_commit, config_path)
        if not prior_keys or (prior_commit != base_repo.commit and prior_commit != repo.commit):
            _, base_records = compute_unit_hashes(base_repo, extractors=extractors)
            prior_keys = {urn: rec.key() for urn, rec in base_records.items()}
            prior_commit = base_repo.commit

    to_extract: list[UnitRef] = []
    skipped: list[UnitRef] = []
    for unit, _plugin in units_with_plugins:
        rec = current_records[unit.urn]
        if prior_keys.get(unit.urn) == rec.key():
            skipped.append(unit)
        else:
            to_extract.append(unit)

    state_path: Path | None = None
    if update_state and state_root is not None:
        state_path = _save_records(state_root, repository, repo.commit, current_records)

    if return_plan:
        return InvalidationPlan(
            repository=repository,
            commit=repo.commit,
            base_commit=base_commit,
            units_to_extract=tuple(to_extract),
            skipped_units=tuple(skipped),
            records=current_records,
            state_path=state_path,
        )
    return to_extract


select_units_to_extract = plan_invalidation
