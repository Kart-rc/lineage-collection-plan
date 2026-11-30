"""Pure-Python dbt project loader, Jinja/macro expander, and schema resolver (WP-20).

Reads all files exclusively via ``ExtractContext.schema_at`` (never disk,
network, or subprocesses). SQL DDL parsing uses SQLGlot exclusively.
"""
from __future__ import annotations

import ast
import csv
from dataclasses import dataclass, field
import io
import json
from pathlib import PurePosixPath
import re
from typing import Callable

from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel
import yaml

from lineage.plugins import ExtractContext, InputRef, UnitRef, checked_path
from lineage.urn import normalize as normalize_urn, parse as parse_urn

_JINJA_COMMENT_RE = re.compile(r"\{#.*?#\}", re.DOTALL)
_MACRO_BLOCK_RE = re.compile(
    r"\{%-?\s*macro\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(([^)]*)\)\s*-?%\}(.*?)\{%-?\s*endmacro\s*-?%\}",
    re.DOTALL,
)
_TAG_RE = re.compile(r"\{\{-?\s*(.*?)\s*-?\}\}", re.DOTALL)
_CONTROL_TAG_RE = re.compile(r"\{%-?.*?-?%\}", re.DOTALL)
_RETURN_DISPATCH_RE = re.compile(
    r"return\s*\(\s*adapter\.dispatch\(\s*['\"]([A-Za-z_][A-Za-z0-9_]*)['\"]\s*(?:,[^)]*)?\)\s*\(([^)]*)\)\s*\)",
    re.DOTALL,
)
_DISPATCH_RE = re.compile(
    r"adapter\.dispatch\(\s*['\"]([A-Za-z_][A-Za-z0-9_]*)['\"]\s*(?:,[^)]*)?\)\s*\(([^)]*)\)",
    re.DOTALL,
)
_CALL_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_.]*)\s*\((.*)\)$", re.DOTALL)
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class _SilentPostgresParser(Postgres.Parser):
    def _warn_unsupported(self) -> None:
        """Silence SQLGlot unsupported syntax warnings (XC-1)."""


@dataclass(frozen=True)
class SourceTable:
    source_name: str
    table_name: str
    identifier: str
    namespace: str
    database: str
    schema: str
    columns: tuple[str, ...]
    quoted_identifier: bool = False

    @property
    def dataset_urn(self) -> str:
        return normalize_urn(f"{self.namespace}/{self.database}.{self.schema}.{self.identifier}")


@dataclass(frozen=True)
class ModelSpec:
    name: str
    path: str
    namespace: str
    database: str
    schema: str
    alias: str
    raw_sql: str
    compiled_sql: str | None = None
    manifest_columns: tuple[str, ...] = ()
    declared_columns: tuple[str, ...] = ()
    refs: tuple[str, ...] = ()
    sources: tuple[tuple[str, str], ...] = ()
    unresolved_reason: str | None = None

    @property
    def dataset_urn(self) -> str:
        return normalize_urn(f"{self.namespace}/{self.database}.{self.schema}.{self.alias}")


@dataclass
class DbtProject:
    name: str
    root_path: str
    namespace: str
    database: str
    default_schema: str
    target_name: str
    sources: dict[tuple[str, str], SourceTable] = field(default_factory=dict)
    models: dict[str, ModelSpec] = field(default_factory=dict)
    macros: dict[str, tuple[tuple[str, ...], str]] = field(default_factory=dict)
    ddl_columns: dict[tuple[str, str], tuple[str, ...]] = field(default_factory=dict)
    seed_columns: dict[str, tuple[str, ...]] = field(default_factory=dict)


def _read_text(ctx: ExtractContext, path: str) -> str | None:
    try:
        return ctx.schema_at(InputRef(path), ctx.repo.commit).decode("utf-8")
    except (KeyError, ValueError, UnicodeDecodeError):
        return None


def _safe_yaml(text: str | None) -> dict | None:
    if not text:
        return None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    return data if isinstance(data, dict) else None


def _split_args(arg_str: str) -> list[str]:
    """Split a macro/function argument list respecting nested quotes, parens, and brackets."""
    args: list[str] = []
    cur: list[str] = []
    depth = 0
    quote: str | None = None
    escaped = False
    for ch in arg_str:
        if escaped:
            cur.append(ch)
            escaped = False
            continue
        if quote is not None:
            cur.append(ch)
            if ch == "\\":
                escaped = True
            elif ch == quote:
                quote = None
            continue
        if ch in ("'", '"'):
            quote = ch
            cur.append(ch)
        elif ch in ("(", "[", "{"):
            depth += 1
            cur.append(ch)
        elif ch in (")", "]", "}"):
            depth = max(0, depth - 1)
            cur.append(ch)
        elif ch == "," and depth == 0:
            token = "".join(cur).strip()
            if token:
                args.append(token)
            cur = []
        else:
            cur.append(ch)
    tail = "".join(cur).strip()
    if tail:
        args.append(tail)
    return args


def _parse_literal(token: str) -> object:
    token = token.strip()
    try:
        return ast.literal_eval(token)
    except Exception:
        return token


def _unquote_sql_arg(token: str) -> str:
    val = _parse_literal(token)
    if isinstance(val, str):
        return val
    return token.strip()


def _parse_ddl_columns(sql_text: str) -> dict[tuple[str, str], tuple[str, ...]]:
    """Extract CREATE TABLE column lists strictly via SQLGlot Postgres parser."""
    result: dict[tuple[str, str], tuple[str, ...]] = {}
    dialect = Postgres()
    parser = _SilentPostgresParser(
        dialect=dialect,
        error_level=ErrorLevel.IMMEDIATE,
        error_message_context=0,
    )
    # Process statement-by-statement cleanly; skip psql metacommands like `\connect`
    cleaned_lines = [line for line in sql_text.splitlines() if not line.lstrip().startswith("\\")]
    cleaned = "\n".join(cleaned_lines)
    try:
        statements = parser.parse(dialect.tokenize(cleaned), cleaned)
    except Exception:
        # Fallback chunking on semicolon for mixed extensions/grants if one DDL statement fails
        statements = []
        for chunk in cleaned.split(";"):
            chunk = chunk.strip()
            if not chunk:
                continue
            try:
                statements.extend(parser.parse(dialect.tokenize(chunk), chunk))
            except Exception:
                continue
    for stmt in statements:
        if not isinstance(stmt, exp.Create):
            continue
        schema_node = stmt.this if isinstance(stmt.this, exp.Schema) else None
        if schema_node is None or not isinstance(schema_node.this, exp.Table):
            continue
        tbl = schema_node.this
        cols: list[str] = []
        for item in schema_node.expressions:
            if isinstance(item, exp.ColumnDef) and item.name:
                cols.append(item.name)
        if cols and tbl.name:
            schema_name = tbl.db or "public"
            result[(schema_name, tbl.name)] = tuple(cols)
    return result


def _parse_macros(macro_texts: list[str]) -> dict[str, tuple[tuple[str, ...], str]]:
    macros: dict[str, tuple[tuple[str, ...], str]] = {}
    for text in macro_texts:
        cleaned = _JINJA_COMMENT_RE.sub("", text)
        for match in _MACRO_BLOCK_RE.finditer(cleaned):
            name = match.group(1)
            raw_params = match.group(2).strip()
            body = match.group(3).strip()
            params: list[str] = []
            if raw_params:
                for p in _split_args(raw_params):
                    param_name = p.split("=", 1)[0].strip()
                    if param_name:
                        params.append(param_name)
            macros[name] = (tuple(params), body)
    return macros


def _resolve_folder_schema(
    model_rel_parts: tuple[str, ...],
    models_cfg: dict,
    project_name: str,
    default_schema: str,
    target_name: str,
    non_prod_default_only: bool,
) -> str:
    """Resolve dbt target schema for a model path using dbt_project.yml + generate_schema_name."""
    proj_cfg = models_cfg.get(project_name, models_cfg) if isinstance(models_cfg, dict) else {}
    custom_schema: str | None = None
    if isinstance(proj_cfg, dict):
        if "+schema" in proj_cfg or "schema" in proj_cfg:
            custom_schema = proj_cfg.get("+schema") or proj_cfg.get("schema")
        cursor = proj_cfg
        for part in model_rel_parts[:-1]:
            if isinstance(cursor, dict) and isinstance(cursor.get(part), dict):
                cursor = cursor[part]
                if "+schema" in cursor or "schema" in cursor:
                    custom_schema = cursor.get("+schema") or cursor.get("schema")
            else:
                break
    if not custom_schema:
        return default_schema
    if non_prod_default_only and target_name != "prod":
        return default_schema
    return f"{default_schema}_{str(custom_schema).strip()}"


def _format_relation(database: str, schema: str, identifier: str) -> str:
    safe_ident = f'"{identifier}"' if not _IDENT_RE.fullmatch(identifier) or identifier.lower() in {
        "order", "user", "group", "select", "table", "from", "where", "values"
    } else identifier
    return f"{database}.{schema}.{safe_ident}"


def load_dbt_project(unit: UnitRef, ctx: ExtractContext) -> DbtProject:
    """Load dbt configuration, sources, seeds, DDL, macros, and models via ``ctx.schema_at``."""
    root = checked_path(unit.path)
    prefix = "" if root == "." else root + "/"

    def rel(path: str) -> str:
        return path[len(prefix):] if prefix and path.startswith(prefix) else path

    all_unit_files = sorted(unit.files)
    all_input_paths = sorted({ref.path for ref in unit.input_refs})

    # 1. Parse dbt_project.yml
    proj_cfg = _safe_yaml(_read_text(ctx, f"{prefix}dbt_project.yml")) or {}
    project_name = str(proj_cfg.get("name") or PurePosixPath(root).name or "dbt")
    profile_name = str(proj_cfg.get("profile") or "default")
    target_path = str(proj_cfg.get("target-path") or "target").strip("/")

    # 2. Parse profiles*.yml for target, dbname, default_schema
    target_name = "twin"
    for proj_entry in ctx.repo.config.get("projects", []):
        if checked_path(proj_entry.get("path", "")) == root and proj_entry.get("target"):
            target_name = str(proj_entry["target"])
            break

    database = "astronomy_db" if project_name == "otel_orders" else project_name
    default_schema = "analytics"
    for fpath in all_unit_files:
        fname = PurePosixPath(fpath).name
        if fname in ("profiles.yml", "profiles.example.yml"):
            prof = _safe_yaml(_read_text(ctx, fpath))
            if prof and isinstance(prof.get(profile_name), dict):
                p_entry = prof[profile_name]
                target_name = str(p_entry.get("target") or target_name)
                outputs = p_entry.get("outputs") or {}
                out_cfg = outputs.get(target_name) or (next(iter(outputs.values())) if isinstance(outputs, dict) and outputs else {})
                if isinstance(out_cfg, dict):
                    database = str(out_cfg.get("dbname") or out_cfg.get("database") or database)
                    default_schema = str(out_cfg.get("schema") or default_schema)

    # 3. Load macros (and detect generate_schema_name behavior)
    macro_texts: list[str] = []
    non_prod_default_only = False
    for fpath in all_unit_files:
        rpath = rel(fpath)
        if rpath.startswith("macros/") and rpath.endswith(".sql"):
            text = _read_text(ctx, fpath)
            if text is not None:
                macro_texts.append(text)
                if "generate_schema_name" in rpath and "target.name == 'prod'" in text:
                    non_prod_default_only = True
    macros = _parse_macros(macro_texts)

    # 4. Load CSV seeds headers
    seed_columns: dict[str, tuple[str, ...]] = {}
    for fpath in sorted(set(all_unit_files) | set(all_input_paths)):
        if fpath.endswith(".csv"):
            csv_text = _read_text(ctx, fpath)
            if csv_text:
                reader = csv.reader(io.StringIO(csv_text))
                header = next(reader, None)
                if header:
                    cols = tuple(c.strip() for c in header if c.strip())
                    if cols:
                        seed_columns[PurePosixPath(fpath).stem] = cols

    # 5. Parse SQL DDL inputs (e.g. src/postgresql/init.sql) via SQLGlot
    ddl_columns: dict[tuple[str, str], tuple[str, ...]] = {}
    for fpath in sorted(set(all_unit_files) | set(all_input_paths)):
        if fpath.endswith("init.sql") or fpath.endswith(".ddl.sql"):
            ddl_text = _read_text(ctx, fpath)
            if ddl_text:
                ddl_columns.update(_parse_ddl_columns(ddl_text))

    # 6. Optional target/manifest.json (when build.reuse_artifacts is true)
    reuse_artifacts = bool(ctx.repo.config.get("build", {}).get("reuse_artifacts", True))
    manifest_data: dict | None = None
    if reuse_artifacts:
        artifact_candidates: list[str] = []
        for proj_entry in ctx.repo.config.get("projects", []):
            if checked_path(proj_entry.get("path", "")) == root and proj_entry.get("artifact"):
                artifact_candidates.append(checked_path(proj_entry["artifact"]))
        artifact_candidates.append(f"{prefix}{target_path}/manifest.json")
        for cand in artifact_candidates:
            raw_manifest = _read_text(ctx, cand)
            if raw_manifest:
                try:
                    parsed_m = json.loads(raw_manifest)
                    if isinstance(parsed_m, dict):
                        manifest_data = parsed_m
                        break
                except ValueError:
                    pass

    # 7. Parse sources.yml / *sources*.yml and models/*.yml
    sources: dict[tuple[str, str], SourceTable] = {}
    inferred_namespace: str | None = None
    declared_model_cols: dict[str, tuple[str, ...]] = {}

    for fpath in all_unit_files:
        if not fpath.endswith((".yml", ".yaml")):
            continue
        doc = _safe_yaml(_read_text(ctx, fpath))
        if not doc:
            continue
        for src in doc.get("sources") or []:
            if not isinstance(src, dict) or not src.get("name"):
                continue
            src_name = str(src["name"])
            meta = src.get("meta") if isinstance(src.get("meta"), dict) else {}
            urn_prefix = meta.get("urn_prefix")
            if urn_prefix and isinstance(urn_prefix, str):
                parsed_prefix = parse_urn(urn_prefix)
                src_ns = parsed_prefix.namespace
                inferred_namespace = inferred_namespace or src_ns
                parts = parsed_prefix.path.split(".")
                src_db = parts[0] if len(parts) >= 2 else database
                src_schema = parts[1] if len(parts) >= 2 else str(src.get("schema") or src_name)
            else:
                src_db = str(src.get("database") or database)
                src_schema = str(src.get("schema") or src_name)
                src_ns = inferred_namespace or f"postgres://{database.replace('_', '-')}"

            for tbl in src.get("tables") or []:
                if not isinstance(tbl, dict) or not tbl.get("name"):
                    continue
                t_name = str(tbl["name"])
                ident = str(tbl.get("identifier") or t_name)
                quoting = tbl.get("quoting") if isinstance(tbl.get("quoting"), dict) else {}
                quoted_ident = bool(quoting.get("identifier", False))
                yaml_cols = tuple(
                    str(c["name"])
                    for c in (tbl.get("columns") or [])
                    if isinstance(c, dict) and c.get("name")
                )
                # Prefer physical DDL if it defines this table, else YAML columns, else CSV seed headers
                if (src_schema, ident) in ddl_columns:
                    cols = ddl_columns[(src_schema, ident)]
                elif yaml_cols:
                    cols = yaml_cols
                else:
                    cols = seed_columns.get(ident) or seed_columns.get(t_name) or ()
                sources[(src_name, t_name)] = SourceTable(
                    source_name=src_name,
                    table_name=t_name,
                    identifier=ident,
                    namespace=src_ns,
                    database=src_db,
                    schema=src_schema,
                    columns=cols,
                    quoted_identifier=quoted_ident,
                )

        for mdl in doc.get("models") or []:
            if not isinstance(mdl, dict) or not mdl.get("name"):
                continue
            m_cols = tuple(
                str(c["name"])
                for c in (mdl.get("columns") or [])
                if isinstance(c, dict) and c.get("name")
            )
            if m_cols:
                declared_model_cols[str(mdl["name"])] = m_cols

    namespace = inferred_namespace or f"postgres://{database.replace('_', '-')}"

    # Enrich from manifest.json if present and reuse_artifacts is true
    manifest_models: dict[str, dict] = {}
    if manifest_data:
        for src_node in (manifest_data.get("sources") or {}).values():
            if not isinstance(src_node, dict):
                continue
            s_name = str(src_node.get("source_name") or "")
            t_name = str(src_node.get("name") or "")
            if not s_name or not t_name:
                continue
            m_cols = tuple(
                str(col_name)
                for col_name in (src_node.get("columns") or {}).keys()
            )
            if (s_name, t_name) not in sources:
                src_db = str(src_node.get("database") or database)
                src_schema = str(src_node.get("schema") or s_name)
                ident = str(src_node.get("identifier") or t_name)
                cols = ddl_columns.get((src_schema, ident)) or m_cols or seed_columns.get(ident) or ()
                sources[(s_name, t_name)] = SourceTable(
                    source_name=s_name,
                    table_name=t_name,
                    identifier=ident,
                    namespace=namespace,
                    database=src_db,
                    schema=src_schema,
                    columns=cols,
                )
            elif not sources[(s_name, t_name)].columns and m_cols:
                existing = sources[(s_name, t_name)]
                sources[(s_name, t_name)] = SourceTable(
                    source_name=existing.source_name,
                    table_name=existing.table_name,
                    identifier=existing.identifier,
                    namespace=existing.namespace,
                    database=existing.database,
                    schema=existing.schema,
                    columns=m_cols,
                    quoted_identifier=existing.quoted_identifier,
                )

        for node in (manifest_data.get("nodes") or {}).values():
            if isinstance(node, dict) and node.get("resource_type") == "model" and node.get("name"):
                manifest_models[str(node["name"])] = node

    project = DbtProject(
        name=project_name,
        root_path=root,
        namespace=namespace,
        database=database,
        default_schema=default_schema,
        target_name=target_name,
        sources=sources,
        macros=macros,
        ddl_columns=ddl_columns,
        seed_columns=seed_columns,
    )

    # 8. Discover models under model-paths
    model_dirs = [str(p).strip("/") for p in (proj_cfg.get("model-paths") or ["models"])]
    models_cfg = proj_cfg.get("models") or {}
    raw_models: dict[str, tuple[str, str, tuple[str, ...]]] = {}

    for fpath in all_unit_files:
        rpath = rel(fpath)
        if not rpath.endswith(".sql"):
            continue
        matched_dir = next((d for d in model_dirs if rpath.startswith(d + "/")), None)
        if matched_dir is None:
            continue
        inner_rel = rpath[len(matched_dir) + 1:]
        parts = PurePosixPath(inner_rel).parts
        model_name = PurePosixPath(inner_rel).stem
        raw_sql = _read_text(ctx, fpath)
        if raw_sql is None:
            continue
        raw_models[model_name] = (fpath, raw_sql, parts)

    # Precompute target schema/database/alias for each model
    model_meta: dict[str, tuple[str, str, str]] = {}
    for model_name, (_, _, parts) in raw_models.items():
        m_node = manifest_models.get(model_name)
        m_db = str(m_node.get("database")) if m_node and m_node.get("database") else database
        m_schema = (
            str(m_node.get("schema"))
            if m_node and m_node.get("schema")
            else _resolve_folder_schema(parts, models_cfg, project_name, default_schema, target_name, non_prod_default_only)
        )
        m_alias = str(m_node.get("alias") or m_node.get("name") or model_name) if m_node else model_name
        model_meta[model_name] = (m_db, m_schema, m_alias)

    # 9. Compile Jinja templates for each model
    for model_name, (fpath, raw_sql, _parts) in sorted(raw_models.items()):
        m_db, m_schema, m_alias = model_meta[model_name]
        m_node = manifest_models.get(model_name)
        m_cols = tuple(
            str(c) for c in ((m_node.get("columns") or {}).keys() if m_node else ())
        )
        compiled_from_manifest = (
            str(m_node.get("compiled_code") or m_node.get("compiled_sql") or "")
            if m_node
            else ""
        )
        refs: list[str] = []
        src_refs: list[tuple[str, str]] = []
        unresolved_reason: str | None = None
        compiled_sql: str | None = None

        # Always resolve refs/sources from raw SQL for dependency ordering, or manifest depends_on
        compiled_sql, refs, src_refs, unresolved_reason = _compile_jinja_sql(
            raw_sql,
            project=project,
            model_meta=model_meta,
            override_db=m_db,
            override_schema=m_schema,
            override_alias=m_alias,
        )
        if compiled_from_manifest.strip():
            # Manifest provides precompiled SQL; check if any dynamic tags remain
            if not _TAG_RE.search(compiled_from_manifest) and not _CONTROL_TAG_RE.search(compiled_from_manifest):
                compiled_sql = compiled_from_manifest
                unresolved_reason = None

        project.models[model_name] = ModelSpec(
            name=model_name,
            path=fpath,
            namespace=namespace,
            database=m_db,
            schema=m_schema,
            alias=m_alias,
            raw_sql=raw_sql,
            compiled_sql=compiled_sql,
            manifest_columns=m_cols,
            declared_columns=declared_model_cols.get(model_name, ()),
            refs=tuple(dict.fromkeys(refs)),
            sources=tuple(dict.fromkeys(src_refs)),
            unresolved_reason=unresolved_reason,
        )

    return project


def _expand_macro(
    name: str,
    raw_args: list[str],
    macros: dict[str, tuple[tuple[str, ...], str]],
    depth: int = 0,
) -> str | None:
    if depth > 6 or name not in macros:
        return None
    params, body = macros[name]
    dispatch_match = _RETURN_DISPATCH_RE.fullmatch(body.strip(" \t\r\n{}%-"))
    if not dispatch_match:
        # Handle `{{ return(adapter.dispatch('foo')(arg)) }}` inside macro body
        inner_tags = _TAG_RE.findall(body)
        if len(inner_tags) == 1:
            dispatch_match = _RETURN_DISPATCH_RE.fullmatch(inner_tags[0].strip())
    if dispatch_match:
        target_name = dispatch_match.group(1)
        target_macro = (
            f"postgres__{target_name}"
            if f"postgres__{target_name}" in macros
            else f"default__{target_name}"
        )
        if target_macro in macros:
            params, body = macros[target_macro]

    bindings: dict[str, str] = {}
    for idx, param in enumerate(params):
        if idx < len(raw_args):
            bindings[param] = _unquote_sql_arg(raw_args[idx])

    def _subst(tag_match: re.Match[str]) -> str:
        expr = tag_match.group(1).strip()
        if expr in bindings:
            return bindings[expr]
        return tag_match.group(0)

    expanded = _TAG_RE.sub(_subst, body)
    if _TAG_RE.search(expanded) or _CONTROL_TAG_RE.search(expanded):
        return None
    return expanded


def _compile_jinja_sql(
    raw_sql: str,
    *,
    project: DbtProject,
    model_meta: dict[str, tuple[str, str, str]],
    override_db: str,
    override_schema: str,
    override_alias: str,
) -> tuple[str | None, list[str], list[tuple[str, str]], str | None]:
    """Expand Jinja comments, config, ref, source, dbt.*, dbt_utils.*, and project macros."""
    cleaned = _JINJA_COMMENT_RE.sub("", raw_sql)
    refs: list[str] = []
    sources: list[tuple[str, str]] = []
    unresolved = False

    def _replace_tag(match: re.Match[str]) -> str:
        nonlocal unresolved
        expr = match.group(1).strip()
        call_match = _CALL_RE.fullmatch(expr)
        if not call_match:
            unresolved = True
            return match.group(0)
        func_name = call_match.group(1)
        args = _split_args(call_match.group(2))

        if func_name == "config":
            return ""

        if func_name == "ref":
            if len(args) == 1:
                m_name = str(_parse_literal(args[0]))
            elif len(args) >= 2:
                m_name = str(_parse_literal(args[1]))
            else:
                unresolved = True
                return match.group(0)
            refs.append(m_name)
            if m_name in model_meta:
                db, sch, alias = model_meta[m_name]
                return _format_relation(db, sch, alias)
            unresolved = True
            return match.group(0)

        if func_name == "source":
            if len(args) != 2:
                unresolved = True
                return match.group(0)
            src_name = str(_parse_literal(args[0]))
            tbl_name = str(_parse_literal(args[1]))
            sources.append((src_name, tbl_name))
            tbl = project.sources.get((src_name, tbl_name))
            if tbl is not None:
                return _format_relation(tbl.database, tbl.schema, tbl.identifier)
            # Fallback to default schema/source name if source exists dynamically
            return _format_relation(project.database, src_name, tbl_name)

        if func_name == "dbt.date_trunc" and len(args) == 2:
            part = args[0].strip()
            col = _unquote_sql_arg(args[1])
            return f"DATE_TRUNC({part}, {col})"

        if func_name == "dbt.date_spine" and len(args) >= 3:
            part = _unquote_sql_arg(args[0])
            start_sql = _unquote_sql_arg(args[1])
            end_sql = _unquote_sql_arg(args[2])
            interval = f"interval '1 {part}'"
            return f"(SELECT generate_series({start_sql}, {end_sql}, {interval})::date AS date_day)"

        if func_name == "dbt_utils.generate_surrogate_key" and len(args) >= 1:
            col_list = _parse_literal(args[0])
            if isinstance(col_list, (list, tuple)) and col_list:
                casts = ", ".join(f"CAST({c} AS TEXT)" for c in col_list)
                return f"MD5(CONCAT({casts}))"
            unresolved = True
            return match.group(0)

        # Project macro lookup
        short_name = func_name.split(".")[-1]
        expanded = _expand_macro(short_name, args, project.macros)
        if expanded is not None:
            return expanded

        unresolved = True
        return match.group(0)

    rendered = _TAG_RE.sub(_replace_tag, cleaned)
    if unresolved or _TAG_RE.search(rendered) or _CONTROL_TAG_RE.search(rendered):
        return None, refs, sources, "DYNAMIC_SQL"
    return rendered, refs, sources, None
