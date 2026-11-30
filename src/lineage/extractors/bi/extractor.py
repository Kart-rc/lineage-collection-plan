"""WP-28 BI exposure extractor (pure-Python, in-memory, disjoint from dbt-sql)."""
from __future__ import annotations

import hashlib
from pathlib import PurePosixPath
from typing import Iterator, Sequence

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, canonical, checked_path, digest
from lineage.urn import normalize as normalize_urn, parse as parse_urn

from .adapters import BIMetadataAdapter, DbtExposureAdapter, ExposureDataset

VERSION = "0.1.0"
PRODUCER = f"lineage-extractors/bi-exposure@{VERSION}"


def _hash_paths_via_ctx(ctx: ExtractContext, paths: tuple[str, ...] | list[str]) -> str:
    hasher = hashlib.sha256()
    for path in sorted(set(paths)):
        try:
            data = ctx.schema_at(InputRef(path), ctx.repo.commit)
        except (KeyError, ValueError):
            continue
        name = path.encode("utf-8")
        hasher.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    return "sha256:" + hasher.hexdigest()


def _unit_envelope_block(unit: UnitRef, ctx: ExtractContext) -> dict:
    content_hash = _hash_paths_via_ctx(ctx, unit.files)
    input_schema_hash = digest(
        {
            "schemas": _hash_paths_via_ctx(ctx, [ref.path for ref in unit.input_refs]),
            "identity": {"name": unit.name, "kind": unit.kind, "environment": unit.environment},
        }
    )
    return {
        "urn": normalize_urn(unit.urn),
        "contentHash": content_hash,
        "inputSchemaHash": input_schema_hash,
        "commit": ctx.repo.commit,
    }


def _opaque_unit_event(unit: UnitRef, ctx: ExtractContext, unit_block: dict, reason: str, detail: str) -> dict:
    return {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": ctx.repo.timestamp,
        "producer": PRODUCER,
        "edge": {
            "type": "DERIVES",
            "from": {"namespace": "unit://git", "name": unit.urn.split("unit://git/", 1)[-1]},
            "to": {"namespace": f"svc://{unit.environment}", "name": unit.name},
            "opaque": [{"reason": reason, "detail": detail[:500]}],
        },
        "evidence": {
            "source": "ci_static",
            "runtime": False,
            "observedAt": ctx.repo.timestamp,
            "replaces": "unit",
            "rawRef": f"git://{ctx.repo.commit}/{unit.path}",
            "location": {"path": unit.path, "line": 1, "text": f"exposure unit {unit.name}"},
        },
        "unit": unit_block,
    }


def _find_parent_dbt_inputs(exp_path: str, all_files: tuple[str, ...]) -> tuple[InputRef, ...]:
    cur = PurePosixPath(exp_path).parent
    dbt_root = "."
    while True:
        prefix = "" if str(cur) == "." else str(cur) + "/"
        if f"{prefix}dbt_project.yml" in all_files:
            dbt_root = "." if str(cur) == "." else str(cur)
            break
        if str(cur) == ".":
            break
        cur = cur.parent

    root_prefix = "" if dbt_root == "." else dbt_root + "/"
    refs: list[str] = []
    for f in all_files:
        if root_prefix and not f.startswith(root_prefix):
            continue
        fname = PurePosixPath(f).name
        if fname in ("dbt_project.yml", "profiles.yml", "profiles.example.yml", "generate_schema_name.sql") or f.endswith((".yml", ".yaml", ".sql")):
            if fname not in ("exposures.yml", "exposures.yaml"):
                refs.append(f)
    return tuple(InputRef(p) for p in sorted(set(refs)))


class BiExposureExtractor:
    name = "bi-exposure"
    version = VERSION
    technologies = frozenset({"bi", "dbt"})

    def __init__(self, adapters: Sequence[BIMetadataAdapter] | None = None) -> None:
        self._adapters: tuple[BIMetadataAdapter, ...] = (
            tuple(adapters) if adapters is not None else (DbtExposureAdapter(),)
        )

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        repo_name = repo.config.get("repository", "fixture")
        env = repo.config.get("environment", "fixture")
        all_files = repo.files(".")

        seen_paths: set[str] = set()
        units: list[UnitRef] = []

        for raw_path in sorted(set(paths)):
            p = checked_path(raw_path)
            for candidate in repo.files(p):
                if candidate in seen_paths:
                    continue
                if any(adapter.supports(repo, candidate) for adapter in self._adapters):
                    seen_paths.add(candidate)
                    input_refs = _find_parent_dbt_inputs(candidate, all_files)
                    unit_path = f"./{candidate}" if p == "." and not candidate.startswith("./") else candidate
                    units.append(
                        UnitRef(
                            urn=f"unit://git/{repo_name}/{checked_path(candidate)}",
                            path=unit_path,
                            files=(candidate,),
                            name=PurePosixPath(candidate).stem or "exposures",
                            kind="projects",
                            environment=env,
                            input_refs=input_refs,
                        )
                    )
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        unit_block = _unit_envelope_block(unit, ctx)
        if not unit.files:
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", "empty or unreadable BI exposure unit")
            return

        datasets: list[ExposureDataset] = []
        try:
            for adapter in self._adapters:
                if any(adapter.supports(ctx.repo, f) for f in unit.files):
                    datasets.extend(adapter.read_exposures(unit, ctx))
        except (ValueError, KeyError, TypeError):
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", "failed to parse BI exposure metadata")
            return

        if not datasets:
            yield _opaque_unit_event(unit, ctx, unit_block, "EXTERNAL_CALL", "no resolvable BI exposure dependencies")
            return

        events: list[dict] = []
        for ds in datasets:
            dst_urn = parse_urn(normalize_urn(ds.exposure_urn))
            if ds.unresolved:
                edge = {
                    "type": "DERIVES",
                    "from": {"namespace": "unit://git", "name": unit.urn.split("unit://git/", 1)[-1]},
                    "to": {"namespace": dst_urn.namespace, "name": dst_urn.name},
                    "opaque": [
                        {
                            "reason": "EXTERNAL_CALL",
                            "detail": f"unresolved BI exposure dependencies for {ds.text}",
                        }
                    ],
                }
            elif ds.fields:
                src_urn = parse_urn(normalize_urn(ds.upstream_urn))
                elements = [f.to_element() for f in ds.fields]
                edge = {
                    "type": "DERIVES",
                    "from": {"namespace": src_urn.namespace, "name": src_urn.name},
                    "to": {"namespace": dst_urn.namespace, "name": dst_urn.name},
                    "elements": elements,
                }
            else:
                src_urn = parse_urn(normalize_urn(ds.upstream_urn))
                edge = {
                    "type": "READS",
                    "from": {"namespace": src_urn.namespace, "name": src_urn.name},
                    "to": {"namespace": dst_urn.namespace, "name": dst_urn.name},
                    "opaque": [
                        {
                            "reason": "EXTERNAL_CALL",
                            "detail": "field-level BI metadata unavailable until Slice 2 BI adapter",
                        }
                    ],
                }
            events.append(
                {
                    "schemaVersion": "2",
                    "eventType": "EVIDENCE",
                    "eventTime": ctx.repo.timestamp,
                    "producer": PRODUCER,
                    "edge": edge,
                    "evidence": {
                        "source": "ci_static",
                        "runtime": False,
                        "observedAt": ctx.repo.timestamp,
                        "replaces": "unit",
                        "rawRef": f"git://{ctx.repo.commit}/{ds.source_path}",
                        "location": {
                            "path": ds.source_path,
                            "line": max(1, ds.line),
                            "text": ds.text,
                        },
                    },
                    "unit": unit_block,
                }
            )

        events.sort(key=canonical)
        for ev in events:
            yield ev


extractor = BiExposureExtractor()
