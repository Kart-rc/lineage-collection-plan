"""WP-20 dbt-sql extractor implementation (pure-Python, in-memory, SQLGlot-only)."""
from __future__ import annotations

import hashlib
from pathlib import PurePosixPath
from typing import Iterator

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, canonical, checked_path, digest
from lineage.urn import normalize as normalize_urn, parse as parse_urn

from .project import load_dbt_project
from .sql_lineage import extract_project_lineage

VERSION = "0.1.0"
PRODUCER = f"lineage-extractors/dbt-sql@{VERSION}"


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


def _opaque_unit_event(
    unit: UnitRef,
    ctx: ExtractContext,
    unit_block: dict,
    reason: str,
    *,
    to_urn: str | None = None,
    raw_path: str | None = None,
    detail: str | None = None,
) -> dict:
    target = parse_urn(normalize_urn(to_urn)) if to_urn else None
    opaque_item: dict[str, str] = {"reason": reason}
    if detail:
        opaque_item["detail"] = detail[:500]
    event = {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": ctx.repo.timestamp,
        "producer": PRODUCER,
        "edge": {
            "type": "DERIVES",
            "from": {"namespace": "unit://git", "name": unit.urn.split("unit://git/", 1)[-1]},
            "to": (
                {"namespace": target.namespace, "name": target.name}
                if target is not None
                else {"namespace": f"svc://{unit.environment}", "name": unit.name}
            ),
            "opaque": [opaque_item],
        },
        "evidence": {
            "source": "ci_static",
            "runtime": False,
            "observedAt": ctx.repo.timestamp,
            "replaces": "unit",
            "rawRef": f"git://{ctx.repo.commit}/{raw_path or unit.path}",
            "location": {
                "path": raw_path or unit.path,
                "line": 1,
                "text": f"unit {unit.name}",
            },
        },
        "unit": unit_block,
    }
    return event


class DbtSqlExtractor:
    name = "dbt-sql"
    version = VERSION
    technologies = frozenset({"dbt", "sql"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        repo_name = repo.config.get("repository", "fixture")
        env = repo.config.get("environment", "fixture")
        projects_by_path = {
            checked_path(item["path"]): item
            for item in repo.config.get("projects", [])
            if isinstance(item, dict) and item.get("path")
        }
        schemas_by_path = {
            checked_path(item["path"]): item
            for item in repo.config.get("schemas", [])
            if isinstance(item, dict) and item.get("path")
        }
        services_by_path = {
            checked_path(item["path"]): item
            for item in repo.config.get("services", [])
            if isinstance(item, dict) and item.get("path")
        }
        all_repo_files = set(repo.files("."))

        units: list[UnitRef] = []
        for raw_path in sorted(set(paths)):
            p = checked_path(raw_path)
            proj_item = projects_by_path.get(p)
            if proj_item is not None and proj_item.get("kind") != "dbt":
                continue
            if p in schemas_by_path:
                continue

            prefix = "" if p == "." else p + "/"
            p_files = repo.files(p)
            has_dbt_project = f"{prefix}dbt_project.yml" in p_files
            svc_item = services_by_path.get(p)
            explicitly_assigned = bool(svc_item and self.name in (svc_item.get("extractors") or ()))

            if proj_item is None and not has_dbt_project and not explicitly_assigned:
                continue

            unit_files = tuple(
                f
                for f in p_files
                if PurePosixPath(f).name not in ("exposures.yml", "exposures.yaml")
            )

            input_paths: list[str] = []
            for f in unit_files:
                fname = PurePosixPath(f).name
                if (
                    fname in ("dbt_project.yml", "profiles.yml", "profiles.example.yml", "manifest.json")
                    or f.endswith((".yml", ".yaml", ".csv"))
                    or f.startswith(f"{prefix}macros/")
                ):
                    input_paths.append(f)

            if proj_item and proj_item.get("artifact"):
                art_path = checked_path(proj_item["artifact"])
                if art_path in all_repo_files:
                    input_paths.append(art_path)

            for schema_item in repo.config.get("schemas", []):
                if isinstance(schema_item, dict) and schema_item.get("kind") == "sql-ddl" and schema_item.get("path"):
                    ddl_path = checked_path(schema_item["path"])
                    if ddl_path in all_repo_files:
                        input_paths.append(ddl_path)
            if "src/postgresql/init.sql" in all_repo_files:
                input_paths.append("src/postgresql/init.sql")

            dedup_inputs = tuple(InputRef(path) for path in sorted(set(input_paths)))
            unit_name = PurePosixPath(p).name or repo_name
            units.append(
                UnitRef(
                    urn=f"unit://git/{repo_name}/{p}",
                    path=p,
                    files=unit_files,
                    name=unit_name,
                    kind="projects",
                    environment=env,
                    input_refs=dedup_inputs,
                )
            )
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        unit_block = _unit_envelope_block(unit, ctx)
        if not unit.files:
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", detail="empty or unreadable dbt unit")
            return

        project = load_dbt_project(unit, ctx)
        if not project.models:
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", detail="no dbt SQL models found in unit")
            return

        results = extract_project_lineage(project)
        emitted_events: list[dict] = []

        for res in results:
            if res.opaque_reason:
                emitted_events.append(
                    _opaque_unit_event(
                        unit,
                        ctx,
                        unit_block,
                        res.opaque_reason,
                        to_urn=res.model.dataset_urn,
                        raw_path=res.model.path,
                        detail=f"model {res.model.name} could not be statically resolved",
                    )
                )
                continue

            if not res.elements_by_source:
                emitted_events.append(
                    _opaque_unit_event(
                        unit,
                        ctx,
                        unit_block,
                        "OTHER",
                        to_urn=res.model.dataset_urn,
                        raw_path=res.model.path,
                        detail=f"model {res.model.name} has no resolvable upstream column edges",
                    )
                )
                continue

            dst_urn = parse_urn(normalize_urn(res.model.dataset_urn))
            for src_urn_str, elements in sorted(res.elements_by_source.items()):
                src_urn = parse_urn(normalize_urn(src_urn_str))
                emitted_events.append(
                    {
                        "schemaVersion": "2",
                        "eventType": "EVIDENCE",
                        "eventTime": ctx.repo.timestamp,
                        "producer": PRODUCER,
                        "edge": {
                            "type": "DERIVES",
                            "from": {"namespace": src_urn.namespace, "name": src_urn.name},
                            "to": {"namespace": dst_urn.namespace, "name": dst_urn.name},
                            "elements": elements,
                        },
                        "evidence": {
                            "source": "ci_static",
                            "runtime": False,
                            "observedAt": ctx.repo.timestamp,
                            "replaces": "unit",
                            "rawRef": f"git://{ctx.repo.commit}/{res.model.path}",
                            "location": {
                                "path": res.model.path,
                                "line": 1,
                                "text": f"model {res.model.name}",
                            },
                        },
                        "unit": unit_block,
                    }
                )
            if res.partial_opaque_reason:
                emitted_events.append(
                    _opaque_unit_event(
                        unit,
                        ctx,
                        unit_block,
                        res.partial_opaque_reason,
                        to_urn=res.model.dataset_urn,
                        raw_path=res.model.path,
                        detail=f"model {res.model.name} contains unexpanded wildcard projection",
                    )
                )

        if not emitted_events:
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", detail="no lineage edges resolved")
            return

        emitted_events.sort(key=canonical)
        for ev in emitted_events:
            yield ev


extractor = DbtSqlExtractor()
