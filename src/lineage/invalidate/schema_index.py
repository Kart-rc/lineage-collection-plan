"""Reverse schema dependency index and DDL/protobuf fanout invalidation (WP-30)."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import hashlib
from pathlib import Path, PurePosixPath
import re
import time
from typing import Any, Iterable, Sequence

from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel
import yaml

from lineage.ci import _hash_files, read_config
from lineage.config import repository_root
from lineage.evidence import prepare_event
from lineage.extractors.dbt_sql.extractor import DbtSqlExtractor
from lineage.extractors.dbt_sql.project import _SilentPostgresParser, _parse_ddl_columns
from lineage.extractors.protobuf.mapper import DEFAULT_CALL_ALIASES, service_slug
from lineage.extractors.protobuf.proto_text import ProtoParseError, parse_proto_files
from lineage.graph import timestamp as normalize_timestamp
from lineage.plugins import ExtractContext, InputRef, PluginRegistry, RepoView, UnitRef, checked_path, digest
from lineage.urn import normalize as normalize_urn, parse as parse_urn

from .planner import (
    InvalidationPlan,
    _detect_repo_units,
    _discover_extractors,
    _load_repo_view,
    plan_invalidation,
)

_JINJA_SOURCE_RE = re.compile(
    r"\{\{\s*source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}"
)
_JINJA_REF_RE = re.compile(
    r"\{\{\s*ref\(\s*(?:['\"][^'\"]+['\"]\s*,\s*)?['\"]([^'\"]+)['\"]\s*\)\s*\}\}"
)
_JINJA_STRIP_RE = re.compile(r"\{\{.*?\}\}|\{%.*?%\}|\{#.*?#\}", re.DOTALL)


def _now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _model_has_select_star(raw_sql: str) -> bool:
    """Use SQLGlot Postgres parser to check whether a model contains SELECT *."""
    cleaned = _JINJA_STRIP_RE.sub("__dbt_placeholder__", raw_sql)
    dialect = Postgres()
    parser = _SilentPostgresParser(
        dialect=dialect,
        error_level=ErrorLevel.IGNORE,
        error_message_context=0,
    )
    try:
        statements = parser.parse(dialect.tokenize(cleaned), cleaned)
    except Exception:
        return False
    for stmt in statements:
        if stmt is None:
            continue
        for sel in stmt.find_all(exp.Select):
            for proj in sel.expressions:
                if isinstance(proj, exp.Star) or (
                    isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)
                ):
                    return True
    return False


def _collect_ddl_columns(repo: RepoView) -> dict[tuple[str, str], tuple[str, ...]]:
    ddl_cols: dict[tuple[str, str], tuple[str, ...]] = {}
    ddl_paths = set()
    for item in repo.config.get("schemas", []):
        if isinstance(item, dict) and item.get("kind") == "sql-ddl" and item.get("path"):
            try:
                ddl_paths.add(checked_path(item["path"]))
            except ValueError:
                pass
    for fpath in repo.files("."):
        if fpath.endswith(("init.sql", ".ddl.sql")) or fpath in ddl_paths:
            try:
                text = repo.read_text(fpath)
            except (KeyError, ValueError, UnicodeDecodeError):
                continue
            ddl_cols.update(_parse_ddl_columns(text))
    return ddl_cols


@dataclass(frozen=True)
class SchemaDependencyIndex:
    """Reverse dependency index mapping datasets and schema files to units/models."""

    units_by_urn: dict[str, UnitRef]
    dataset_to_units: dict[str, frozenset[str]]
    dataset_to_models: dict[str, frozenset[str]]
    input_path_to_units: dict[str, frozenset[str]]
    ddl_columns: dict[tuple[str, str], tuple[str, ...]]
    ddl_table_urns: dict[tuple[str, str], frozenset[str]]
    select_star_models: frozenset[str]

    def units_for_dataset(self, dataset_urn: str) -> list[UnitRef]:
        norm = normalize_urn(dataset_urn)
        base_urn = norm.split("#", 1)[0]
        matched_urns: set[str] = set(self.dataset_to_units.get(norm, ()))
        if base_urn != norm:
            matched_urns.update(self.dataset_to_units.get(base_urn, ()))
        parsed = parse_urn(base_urn)
        parts = parsed.path.split(".")
        if len(parts) >= 2:
            table_key = (parts[-2].strip('"'), parts[-1].strip('"'))
            for mapped_urn in self.ddl_table_urns.get(table_key, ()):
                matched_urns.add(mapped_urn)
        return [self.units_by_urn[u] for u in sorted(matched_urns) if u in self.units_by_urn]

    def models_for_dataset(self, dataset_urn: str) -> list[str]:
        norm = normalize_urn(dataset_urn)
        base_urn = norm.split("#", 1)[0]
        matched = set(self.dataset_to_models.get(norm, ()))
        if base_urn != norm:
            matched.update(self.dataset_to_models.get(base_urn, ()))
        return sorted(matched)

    def units_for_input(self, path: str) -> list[UnitRef]:
        norm_path = checked_path(path)
        urns = self.input_path_to_units.get(norm_path, ())
        return [self.units_by_urn[u] for u in sorted(urns) if u in self.units_by_urn]


def build_schema_dependency_index(
    repo: RepoView,
    units: Sequence[tuple[UnitRef, Any]] | Sequence[UnitRef] | None = None,
    *,
    registry: PluginRegistry | None = None,
) -> SchemaDependencyIndex:
    """Build a cold reverse schema dependency index directly from a ``RepoView``."""
    if units is None:
        extractors = _discover_extractors(registry)
        unit_pairs = _detect_repo_units(repo, extractors)
    else:
        unit_pairs = [
            (item, None) if isinstance(item, UnitRef) else item
            for item in units
        ]

    units_by_urn: dict[str, UnitRef] = {}
    dataset_to_units: dict[str, set[str]] = {}
    dataset_to_models: dict[str, set[str]] = {}
    input_path_to_units: dict[str, set[str]] = {}
    ddl_table_urns: dict[tuple[str, str], set[str]] = {}
    select_star_models: set[str] = set()

    ddl_columns = _collect_ddl_columns(repo)

    for unit, plugin in unit_pairs:
        units_by_urn[unit.urn] = unit
        refs = list(unit.input_refs)
        if not refs and plugin is not None:
            refs = list(plugin.inputs(unit))
        for ref in refs:
            input_path_to_units.setdefault(checked_path(ref.path), set()).add(unit.urn)

        # Index dbt YAML sources + SQL model source/ref dependencies
        source_map: dict[tuple[str, str], str] = {}
        sql_models: dict[str, tuple[str, str]] = {}
        for fpath in unit.files:
            if fpath.endswith((".yml", ".yaml")):
                try:
                    doc = yaml.safe_load(repo.read_text(fpath))
                except (KeyError, ValueError, UnicodeDecodeError, yaml.YAMLError):
                    doc = None
                if isinstance(doc, dict):
                    for src in doc.get("sources") or []:
                        if not isinstance(src, dict) or not src.get("name"):
                            continue
                        src_name = str(src["name"])
                        meta = src.get("meta") if isinstance(src.get("meta"), dict) else {}
                        urn_prefix = meta.get("urn_prefix")
                        for tbl in src.get("tables") or []:
                            if not isinstance(tbl, dict) or not tbl.get("name"):
                                continue
                            t_name = str(tbl["name"])
                            ident = str(tbl.get("identifier") or t_name)
                            quoting = tbl.get("quoting") if isinstance(tbl.get("quoting"), dict) else {}
                            fmt_ident = f'"{ident}"' if quoting.get("identifier") else ident
                            if isinstance(urn_prefix, str) and urn_prefix:
                                ds_urn = normalize_urn(f"{urn_prefix}.{fmt_ident}")
                                parsed_prefix = parse_urn(urn_prefix)
                                prefix_parts = parsed_prefix.path.split(".")
                                src_schema = prefix_parts[-1] if len(prefix_parts) >= 2 else str(src.get("schema") or src_name)
                            else:
                                db = str(src.get("database") or "astronomy_db")
                                src_schema = str(src.get("schema") or src_name)
                                ds_urn = normalize_urn(f"postgres://{db.replace('_', '-')}/{db}.{src_schema}.{fmt_ident}")
                            source_map[(src_name, t_name)] = ds_urn
                            ddl_table_urns.setdefault((src_schema, ident), set()).add(unit.urn)
                            dataset_to_units.setdefault(ds_urn, set()).add(unit.urn)
            elif fpath.endswith(".sql") and "/macros/" not in fpath and not fpath.startswith("macros/"):
                model_name = PurePosixPath(fpath).stem
                try:
                    sql_models[model_name] = (fpath, repo.read_text(fpath))
                except (KeyError, ValueError, UnicodeDecodeError):
                    continue

        if sql_models:
            model_sources: dict[str, set[str]] = {}
            model_refs: dict[str, set[str]] = {}
            for model_name, (fpath, raw_sql) in sql_models.items():
                if _model_has_select_star(raw_sql):
                    select_star_models.add(fpath)
                for src_name, tbl_name in _JINJA_SOURCE_RE.findall(raw_sql):
                    ds_urn = source_map.get((src_name, tbl_name))
                    if ds_urn is None:
                        ds_urn = normalize_urn(f"postgres://astronomy-db/astronomy_db.{src_name}.{tbl_name}")
                    model_sources.setdefault(model_name, set()).add(ds_urn)
                    dataset_to_models.setdefault(ds_urn, set()).add(fpath)
                    dataset_to_units.setdefault(ds_urn, set()).add(unit.urn)
                for ref_name in _JINJA_REF_RE.findall(raw_sql):
                    model_refs.setdefault(model_name, set()).add(ref_name)

            # Propagate source dependencies downstream through ref() edges for SELECT * models
            changed = True
            while changed:
                changed = False
                for model_name, (fpath, _raw_sql) in sql_models.items():
                    if fpath not in select_star_models:
                        continue
                    for upstream_model in model_refs.get(model_name, ()):
                        for ds_urn in model_sources.get(upstream_model, ()):
                            if ds_urn not in model_sources.setdefault(model_name, set()):
                                model_sources[model_name].add(ds_urn)
                                dataset_to_models.setdefault(ds_urn, set()).add(fpath)
                                dataset_to_units.setdefault(ds_urn, set()).add(unit.urn)
                                changed = True

        # Index protobuf schema dependencies for units referencing .proto files
        proto_paths = list(
            dict.fromkeys(
                f for f in list(unit.files) + [r.path for r in refs] if f.endswith(".proto")
            )
        )
        for proto_path in proto_paths:
            try:
                text = repo.read_text(proto_path)
                parsed_proto = parse_proto_files([(proto_path, text)])
            except (KeyError, ValueError, UnicodeDecodeError, ProtoParseError):
                continue
            env = unit.environment or "otel-demo"
            for f_ir in parsed_proto.files:
                for svc in f_ir.services:
                    svc_slug = service_slug(svc.name)
                    for rpc in svc.methods:
                        call_name = DEFAULT_CALL_ALIASES.get((svc.name, rpc.name), rpc.name)
                        for cname in dict.fromkeys((rpc.name, call_name)):
                            for side in ("request", "response"):
                                ds_urn = normalize_urn(f"api://{env}/{svc_slug}/{cname}/{side}")
                                dataset_to_units.setdefault(ds_urn, set()).add(unit.urn)
                if any(m.name == "OrderResult" for m in f_ir.message_types):
                    dataset_to_units.setdefault(normalize_urn(f"kafka://{env}/orders"), set()).add(unit.urn)

    return SchemaDependencyIndex(
        units_by_urn=units_by_urn,
        dataset_to_units={k: frozenset(v) for k, v in dataset_to_units.items()},
        dataset_to_models={k: frozenset(v) for k, v in dataset_to_models.items()},
        input_path_to_units={k: frozenset(v) for k, v in input_path_to_units.items()},
        ddl_columns=ddl_columns,
        ddl_table_urns={k: frozenset(v) for k, v in ddl_table_urns.items()},
        select_star_models=frozenset(select_star_models),
    )


def invalidate_on_schema_change(
    repo_dir: str | Path,
    commit: str,
    *,
    base_commit: str | None = None,
    schema_urn: str | None = None,
    config_path: str = ".lineage.yaml",
    state_dir: str | Path | None = None,
    registry: PluginRegistry | None = None,
    update_state: bool = True,
) -> list[UnitRef]:
    """Identify all units invalidated by content/input-schema diffs or schema dependency fanout."""
    plan = plan_invalidation(
        repo_dir,
        commit,
        base_commit=base_commit,
        config_path=config_path,
        state_dir=state_dir,
        registry=registry,
        update_state=update_state,
        return_plan=True,
    )
    assert isinstance(plan, InvalidationPlan)

    repo = _load_repo_view(repo_dir, commit, config_path)
    extractors = _discover_extractors(registry)
    unit_pairs = _detect_repo_units(repo, extractors)
    index = build_schema_dependency_index(repo, unit_pairs)

    selected: dict[str, UnitRef] = {u.urn: u for u in plan.units_to_extract}

    if schema_urn:
        for unit in index.units_for_dataset(schema_urn):
            selected.setdefault(unit.urn, unit)

    if base_commit is not None:
        base_repo = _load_repo_view(repo_dir, base_commit, config_path)
        base_ddl = _collect_ddl_columns(base_repo)
        head_ddl = index.ddl_columns
        changed_tables = {
            tbl for tbl in set(base_ddl) | set(head_ddl) if base_ddl.get(tbl) != head_ddl.get(tbl)
        }
        for tbl in changed_tables:
            for unit_urn in index.ddl_table_urns.get(tbl, ()):
                if unit_urn in index.units_by_urn:
                    selected.setdefault(unit_urn, index.units_by_urn[unit_urn])

    return [selected[urn] for urn in sorted(selected)]


def _patch_sources_yaml_columns(
    raw_yaml: str,
    table_name: str,
    schema_name: str,
    added_columns: Sequence[str],
    removed_columns: Sequence[str],
    retyped_columns: dict[str, tuple[str, str]] | None = None,
) -> tuple[str, bool]:
    doc = yaml.safe_load(raw_yaml)
    if not isinstance(doc, dict):
        return raw_yaml, False
    changed = False
    removed_set = set(removed_columns)
    retyped = retyped_columns or {}
    for src in doc.get("sources") or []:
        if not isinstance(src, dict):
            continue
        src_schema = str(src.get("schema") or src.get("name") or "")
        meta = src.get("meta") if isinstance(src.get("meta"), dict) else {}
        urn_prefix = meta.get("urn_prefix", "")
        if urn_prefix and f".{schema_name}" not in urn_prefix and src_schema != schema_name:
            continue
        for tbl in src.get("tables") or []:
            if not isinstance(tbl, dict):
                continue
            if str(tbl.get("name")) != table_name and str(tbl.get("identifier") or "") != table_name:
                continue
            cols = [c for c in (tbl.get("columns") or []) if isinstance(c, dict) and c.get("name")]
            existing_names = {str(c["name"]) for c in cols}
            if removed_set:
                new_cols = [c for c in cols if str(c["name"]) not in removed_set]
                if len(new_cols) != len(cols):
                    cols = new_cols
                    changed = True
            for col in added_columns:
                if col not in existing_names:
                    cols.append({"name": col})
                    existing_names.add(col)
                    changed = True
            if retyped:
                for c in cols:
                    cname = str(c["name"])
                    if cname in retyped:
                        new_type = str(retyped[cname][1])
                        if c.get("data_type") != new_type:
                            c["data_type"] = new_type
                            changed = True
            tbl["columns"] = cols
    if not changed:
        return raw_yaml, False
    return yaml.safe_dump(doc, sort_keys=False), True


def _sql_col_type(col: str, retyped_columns: dict[str, tuple[str, str]] | None) -> str:
    if not retyped_columns or col not in retyped_columns:
        return "TEXT"
    candidate = str(retyped_columns[col][1]).strip()
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(?:\(\s*\d+(?:\s*,\s*\d+)?\s*\))?", candidate):
        if _parse_ddl_columns(f"CREATE TABLE _t._t ({col} {candidate});"):
            return candidate
    return "TEXT"


def _patch_ddl_sql_columns(
    ddl_text: str,
    table_name: str,
    schema_name: str,
    added_columns: Sequence[str],
    removed_columns: Sequence[str],
    retyped_columns: dict[str, tuple[str, str]] | None = None,
) -> tuple[str, bool]:
    parsed_ddl = _parse_ddl_columns(ddl_text)
    if (schema_name, table_name) not in parsed_ddl:
        return ddl_text, False
    removed_set = set(removed_columns)
    retyped = retyped_columns or {}
    statements: list[str] = []
    changed = False
    for (t_schema, t_name), t_cols in parsed_ddl.items():
        cols = list(t_cols)
        if (t_schema, t_name) == (schema_name, table_name):
            filtered = [c for c in cols if c not in removed_set]
            if len(filtered) != len(cols):
                changed = True
            cols = filtered
            for col in added_columns:
                if col not in cols:
                    cols.append(col)
                    changed = True
            if any(c in retyped for c in cols):
                changed = True
        if cols:
            col_defs = ", ".join(f"{c} {_sql_col_type(c, retyped)}" for c in cols)
            statements.append(f"CREATE TABLE {t_schema}.{t_name} ({col_defs});")
    if not changed:
        return ddl_text, False
    return ("\n".join(statements) + "\n") if statements else "", True


def _synthesize_dbt_repo_view(
    dataset_urn: str,
    readers: Sequence[str],
    added_columns: Sequence[str],
    removed_columns: Sequence[str],
    valid_at: str,
    retyped_columns: dict[str, tuple[str, str]] | None = None,
) -> tuple[RepoView, UnitRef]:
    fixture_dbt_dir = repository_root() / "fixtures" / "otel-demo-3.1.0" / "dbt"
    parsed_ds = parse_urn(dataset_urn)
    ds_parts = parsed_ds.path.split(".")
    table_name = ds_parts[-1].strip('"')
    schema_name = ds_parts[-2].strip('"') if len(ds_parts) >= 2 else "accounting"

    repo_name = "otel-orders-dbt"
    unit_path = "dbt"
    if readers:
        first_reader = readers[0]
        if first_reader.startswith("unit://git/"):
            rest = first_reader.removeprefix("unit://git/")
            if "/" in rest:
                repo_name, unit_path = rest.split("/", 1)
                unit_path = checked_path(unit_path)

    files: dict[str, bytes] = {}
    for file_path in sorted(fixture_dbt_dir.rglob("*")):
        if not file_path.is_file():
            continue
        rel = file_path.relative_to(fixture_dbt_dir).as_posix()
        if rel.startswith("target/"):
            continue
        full_rel = f"{unit_path}/{rel}" if unit_path != "." else rel
        content = file_path.read_text(encoding="utf-8")
        if rel.endswith(("sources.yml", "sources.yaml")):
            patched, _ = _patch_sources_yaml_columns(
                content, table_name, schema_name, added_columns, removed_columns, retyped_columns
            )
            content = patched
        files[full_rel] = content.encode("utf-8")

    # Also synthesize src/postgresql/init.sql if columns were added, ensuring DDL precedence includes them
    sources_cols: list[str] = []
    for fpath, raw in files.items():
        if fpath.endswith(("sources.yml", "sources.yaml")):
            doc = yaml.safe_load(raw.decode("utf-8")) or {}
            for src in doc.get("sources") or []:
                for tbl in src.get("tables") or []:
                    if str(tbl.get("name")) == table_name:
                        sources_cols = [str(c["name"]) for c in (tbl.get("columns") or []) if c.get("name")]
    if sources_cols:
        col_defs = ", ".join(f"{col} {_sql_col_type(col, retyped_columns)}" for col in sources_cols)
        files["src/postgresql/init.sql"] = f"CREATE TABLE {schema_name}.{table_name} ({col_defs});\n".encode("utf-8")

    config = {
        "version": 1,
        "repository": repo_name,
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": unit_path, "target": "twin"}],
        "build": {"reuse_artifacts": False, "max_minutes": 5},
    }
    commit_sha = hashlib.sha1(f"{dataset_urn}:{','.join(added_columns)}:{','.join(removed_columns)}".encode()).hexdigest()
    repo = RepoView(commit=commit_sha, timestamp=valid_at, _files=files, exclude=(), config=config)

    extractor = DbtSqlExtractor()
    detected = extractor.detect(repo, [unit_path])
    unit = detected[0]
    return repo, unit


def handle_schema_change(
    dataset: str,
    *,
    added_columns: Iterable[str] = (),
    removed_columns: Iterable[str] = (),
    retyped_columns: dict[str, tuple[str, str]] | None = None,
    readers: Iterable[str] = (),
    repo_dir: str | Path | None = None,
    commit: str | None = None,
    valid_at: str | None = None,
    config_path: str = ".lineage.yaml",
) -> dict[str, Any]:
    """Re-extract SELECT * readers on a schema change and emit v2 EVIDENCE + CHANGE_EVENT."""
    dataset_urn = normalize_urn(dataset)
    added = tuple(str(c) for c in added_columns)
    removed = tuple(str(c) for c in removed_columns)
    reader_list = tuple(str(r) for r in readers)
    ts = normalize_timestamp(valid_at) if valid_at else _now_utc()

    parsed_ds = parse_urn(dataset_urn)
    ds_parts = parsed_ds.path.split(".")
    table_name = ds_parts[-1].strip('"')
    schema_name = ds_parts[-2].strip('"') if len(ds_parts) >= 2 else "accounting"

    extractor = DbtSqlExtractor()
    units_to_extract: list[tuple[RepoView, UnitRef]] = []

    if repo_dir is not None and commit is not None:
        base_repo = _load_repo_view(repo_dir, commit, config_path)
        patched_files = dict(base_repo._files)
        for fpath, raw in list(patched_files.items()):
            if fpath.endswith(("sources.yml", "sources.yaml")):
                new_text, changed = _patch_sources_yaml_columns(
                    raw.decode("utf-8"), table_name, schema_name, added, removed, retyped_columns
                )
                if changed:
                    patched_files[fpath] = new_text.encode("utf-8")
        if added or removed or retyped_columns:
            for ddl_fpath in list(patched_files):
                if not ddl_fpath.endswith(("init.sql", ".ddl.sql")):
                    continue
                try:
                    ddl_text = patched_files[ddl_fpath].decode("utf-8")
                except UnicodeDecodeError:
                    continue
                new_ddl, ddl_changed = _patch_ddl_sql_columns(
                    ddl_text, table_name, schema_name, added, removed, retyped_columns
                )
                if ddl_changed:
                    patched_files[ddl_fpath] = new_ddl.encode("utf-8")
        repo = replace(base_repo, _files=patched_files, timestamp=ts)
        unit_pairs = _detect_repo_units(repo, [extractor])
        index = build_schema_dependency_index(repo, unit_pairs)
        matched = index.units_for_dataset(dataset_urn)
        if not matched and reader_list:
            matched = [u for u, _ in unit_pairs if u.urn in set(reader_list)]
        for unit in matched:
            units_to_extract.append((repo, unit))
    else:
        repo, unit = _synthesize_dbt_repo_view(
            dataset_urn, reader_list, added, removed, ts, retyped_columns
        )
        units_to_extract.append((repo, unit))

    evidence_events: list[dict[str, Any]] = []
    invalidated_urns: list[str] = []
    affected_models: list[str] = []
    for unit_repo, unit in units_to_extract:
        invalidated_urns.append(unit.urn)
        for f in unit.files:
            if f.endswith(".sql") and "/macros/" not in f and not f.startswith("macros/"):
                affected_models.append(f)
        ctx = ExtractContext(unit_repo, time.monotonic() + 30.0)
        for ev in extractor.extract(unit, ctx):
            evidence_events.append(prepare_event(ev))

    from_desc = None
    to_desc = None
    if added:
        to_desc = "added:" + ",".join(added)
    elif removed:
        from_desc = "removed:" + ",".join(removed)
    elif retyped_columns:
        from_desc = ",".join(f"{k}:{v[0]}" for k, v in sorted(retyped_columns.items()))
        to_desc = ",".join(f"{k}:{v[1]}" for k, v in sorted(retyped_columns.items()))

    change_event = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": ts,
            "producer": "lineage-invalidate/schema-index@0.1.0",
            "change": {
                "kind": "schema_change",
                "subject": dataset_urn,
                "at": ts,
                "from": from_desc,
                "to": to_desc,
                "ref": commit or "schema-change",
            },
        }
    )

    return {
        "dataset": dataset_urn,
        "invalidated_units": sorted(set(invalidated_urns or list(reader_list))),
        "affected_models": sorted(set(affected_models)),
        "change_event": change_event,
        "events": evidence_events,
    }


invalidate_readers = handle_schema_change
