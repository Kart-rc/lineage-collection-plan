"""PyFlink stream job extractor (`WP-22`).

Pure-Python static analysis over ``RepoView`` / ``ExtractContext.schema_at``:
- Parses declared ``FEATURE_REGISTRY`` definitions and ``transformers.py`` AST
  expressions (with canonical variable/whitespace-invariant ``exprHash``).
- Parses PyFlink DataStream topologies (``StreamExecutionEnvironment``,
  ``KafkaSource``, ``MapFunction``, ``FeaturePipeline.transform_one``,
  ``FeastFeatureStore.write_online``) and Flink Table/SQL via ``sqlglot``.
- Emits dataset-level ``opaque`` edges (``DATASTREAM_API``, ``UDF``,
  ``DYNAMIC_SQL``, ``EXTRACTOR_ERROR``) for any transform neither declared in
  ``registry.py`` nor statically parseable — never guesses columns.
"""
from __future__ import annotations

import ast
import hashlib
import json
from pathlib import PurePosixPath
from typing import Any, Iterator

import sqlglot
from sqlglot import exp

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path, digest
from lineage.urn import normalize

VERSION = "0.1.0"
PRODUCER = f"lineage-extractors/pyflink@{VERSION}"

_STREAM_TRANSFORM_OPS = frozenset({
    "map",
    "flat_map",
    "filter",
    "key_by",
    "process",
    "reduce",
    "aggregate",
    "window",
    "window_all",
    "co_map",
    "assign_timestamps_and_watermarks",
})
_SINK_PASSTHROUGH_OPS = frozenset({"print", "add_sink", "sink_to", "name", "set_parallelism", "uid"})
_AGG_FUNC_NAMES = frozenset({"sum", "count", "avg", "mean", "min", "max", "agg", "aggregate"})
_UDF_BASES = frozenset({"MapFunction", "FlatMapFunction", "ProcessFunction", "KeyedProcessFunction", "FilterFunction", "ReduceFunction", "AggregateFunction", "ScalarFunction", "TableFunction"})
_SQL_METHODS = frozenset({"execute_sql", "sql_query", "from_sql"})


def _unit_content_hash(repo: RepoView, files: tuple[str, ...]) -> str:
    h = hashlib.sha256()
    for path in sorted(set(files)):
        data = repo.read_bytes(path)
        name = path.encode()
        h.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    return "sha256:" + h.hexdigest()


def _infer_env(repo: RepoView, unit: UnitRef | None = None) -> str:
    env = repo.config.get("environment")
    if env:
        return str(env)
    if unit and unit.environment and unit.environment != "fixture":
        return unit.environment
    all_files = repo.files(".")
    if any("fraud_detection/" in p or p.startswith("feast_repo/") for p in all_files):
        return "fraud-detection"
    return unit.environment if unit else "fixture"


def _make_evidence_event(
    *,
    unit: UnitRef,
    repo: RepoView,
    edge: dict[str, Any],
    loc_path: str,
    loc_line: int | None,
    loc_text: str,
) -> dict[str, Any]:
    location: dict[str, Any] = {"path": loc_path, "text": (loc_text or loc_path)[:240]}
    if loc_line is not None and loc_line >= 1:
        location["line"] = loc_line
    return {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": repo.timestamp,
        "producer": PRODUCER,
        "edge": edge,
        "evidence": {
            "source": "ci_static",
            "observedAt": repo.timestamp,
            "replaces": "unit",
            "rawRef": f"git://{repo.commit}/{loc_path}",
            "location": location,
        },
        "unit": {
            "urn": unit.urn,
            "contentHash": _unit_content_hash(repo, unit.files),
            "commit": repo.commit,
        },
    }


def _opaque_unit_event(
    *,
    unit: UnitRef,
    repo: RepoView,
    reason: str,
    detail: str,
    from_ns: str | None = None,
    from_name: str | None = None,
    to_ns: str | None = None,
    to_name: str | None = None,
    loc_path: str | None = None,
    loc_line: int | None = None,
    loc_text: str | None = None,
) -> dict[str, Any]:
    env = _infer_env(repo, unit)
    src_ns = from_ns or "unit://git"
    src_name = from_name or unit.urn.split("unit://git/", 1)[-1]
    dst_ns = to_ns or f"svc://{env}"
    dst_name = to_name or unit.name
    edge = {
        "type": "DERIVES",
        "from": {"namespace": src_ns, "name": src_name},
        "to": {"namespace": dst_ns, "name": dst_name},
        "opaque": [{"reason": reason, "detail": detail[:500]}],
    }
    path = loc_path or (unit.files[0] if unit.files else unit.path)
    return _make_evidence_event(
        unit=unit,
        repo=repo,
        edge=edge,
        loc_path=path,
        loc_line=loc_line,
        loc_text=loc_text or detail,
    )


def _eval_static_str(node: ast.AST, constants: dict[str, Any]) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name) and node.id in constants:
        val = constants[node.id]
        return val if isinstance(val, str) else None
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "str" and len(node.args) == 1:
        return _eval_static_str(node.args[0], constants)
    return None


def _eval_static_path(node: ast.AST, constants: dict[str, Any]) -> str | None:
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        left = _eval_static_path(node.left, constants)
        right = _eval_static_str(node.right, constants)
        if right is not None:
            return f"{left}/{right}" if left else right
    if isinstance(node, ast.Name):
        if node.id == "PROJECT_ROOT":
            return ""
        val = constants.get(node.id)
        if isinstance(val, str):
            return val
    return _eval_static_str(node, constants)


def _extract_module_constants(tree: ast.Module) -> dict[str, Any]:
    constants: dict[str, Any] = {}
    for stmt in tree.body:
        target_name: str | None = None
        value_node: ast.AST | None = None
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            target_name = stmt.targets[0].id
            value_node = stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
            target_name = stmt.target.id
            value_node = stmt.value
        if target_name is None or value_node is None:
            continue
        if isinstance(value_node, ast.Constant) and isinstance(value_node.value, (str, int, float, bool)):
            constants[target_name] = value_node.value
        else:
            path_val = _eval_static_path(value_node, constants)
            if path_val is not None:
                constants[target_name] = path_val
    return constants


def _parse_feature_registry(text: str) -> list[dict[str, Any]]:
    tree = ast.parse(text)
    lines = text.splitlines()
    features: list[dict[str, Any]] = []
    for stmt in tree.body:
        val: ast.AST | None = None
        if isinstance(stmt, ast.Assign):
            if any(isinstance(t, ast.Name) and t.id == "FEATURE_REGISTRY" for t in stmt.targets):
                val = stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.target.id == "FEATURE_REGISTRY":
            val = stmt.value
        if not isinstance(val, (ast.Tuple, ast.List)):
            continue
        for item in val.elts:
            if not isinstance(item, ast.Call):
                continue
            func_name = item.func.id if isinstance(item.func, ast.Name) else ""
            if func_name != "FeatureDefinition":
                continue
            kwargs: dict[str, Any] = {}
            src_line = item.lineno
            for kw in item.keywords:
                if kw.arg in ("name", "dtype") and isinstance(kw.value, ast.Constant):
                    kwargs[kw.arg] = kw.value.value
                elif kw.arg == "source_columns" and isinstance(kw.value, (ast.Tuple, ast.List)):
                    kwargs["source_columns"] = tuple(
                        e.value for e in kw.value.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)
                    )
                    src_line = kw.value.lineno
            # Positional fallback (name, dtype, description, source_columns)
            if "name" not in kwargs and len(item.args) >= 1 and isinstance(item.args[0], ast.Constant):
                kwargs["name"] = item.args[0].value
            if "dtype" not in kwargs and len(item.args) >= 2 and isinstance(item.args[1], ast.Constant):
                kwargs["dtype"] = item.args[1].value
            if "source_columns" not in kwargs and len(item.args) >= 4 and isinstance(item.args[3], (ast.Tuple, ast.List)):
                kwargs["source_columns"] = tuple(
                    e.value for e in item.args[3].elts if isinstance(e, ast.Constant) and isinstance(e.value, str)
                )
            if kwargs.get("name") and kwargs.get("source_columns"):
                line_text = lines[src_line - 1].strip() if 1 <= src_line <= len(lines) else kwargs["name"]
                features.append({
                    "name": kwargs["name"],
                    "dtype": kwargs.get("dtype", "float64"),
                    "source_columns": kwargs["source_columns"],
                    "line": src_line,
                    "text": line_text,
                })
    return features


class _ExprNormalizer(ast.NodeTransformer):
    """Canonicalize AST expressions so local variable/parameter renames are invariant."""

    def __init__(self, param_names: set[str], constants: dict[str, Any]) -> None:
        self._param_names = param_names
        self._constants = constants
        self._local_map: dict[str, str] = {}

    def visit_Name(self, node: ast.Name) -> ast.AST:
        if node.id in self._param_names:
            return ast.copy_location(ast.Name(id="_DF_", ctx=node.ctx), node)
        if node.id in self._constants and isinstance(self._constants[node.id], (int, float, str, bool)):
            return ast.copy_location(ast.Constant(value=self._constants[node.id]), node)
        if node.id in ("int", "float", "str", "bool"):
            return node
        if node.id not in self._local_map:
            self._local_map[node.id] = f"_V{len(self._local_map)}_"
        return ast.copy_location(ast.Name(id=self._local_map[node.id], ctx=node.ctx), node)


def _parse_transformers(text: str) -> dict[str, tuple[str, str]]:
    """Return mapping feature_name -> (subtype, exprHash) from transformers.py AST."""
    tree = ast.parse(text)
    constants = _extract_module_constants(tree)
    result: dict[str, tuple[str, str]] = {}
    for stmt in tree.body:
        if not isinstance(stmt, ast.FunctionDef):
            continue
        param_names = {arg.arg for arg in stmt.args.args}
        local_constants = dict(constants)
        for body_node in ast.walk(stmt):
            if isinstance(body_node, ast.Assign) and len(body_node.targets) == 1 and isinstance(body_node.targets[0], ast.Name):
                if isinstance(body_node.value, ast.Constant) and isinstance(body_node.value.value, (int, float, str, bool)):
                    local_constants[body_node.targets[0].id] = body_node.value.value
            if isinstance(body_node, ast.Call) and isinstance(body_node.func, ast.Attribute) and body_node.func.attr == "assign":
                for kw in body_node.keywords:
                    if not kw.arg:
                        continue
                    norm = _ExprNormalizer(param_names, local_constants).visit(ast.parse(ast.unparse(kw.value), mode="eval").body)
                    ast.fix_missing_locations(norm)
                    dumped = ast.dump(norm, include_attributes=False)
                    subtype = "IDENTITY" if _is_identity_subscript(kw.value, param_names) else "TRANSFORMATION"
                    if _contains_agg_call(kw.value):
                        subtype = "AGGREGATION"
                    result[kw.arg] = (subtype, digest({"ast": dumped}))
            elif (
                isinstance(body_node, ast.Assign)
                and len(body_node.targets) == 1
                and isinstance(body_node.targets[0], ast.Subscript)
                and isinstance(body_node.targets[0].value, ast.Name)
                and body_node.targets[0].value.id in param_names
                and isinstance(body_node.targets[0].slice, ast.Constant)
                and isinstance(body_node.targets[0].slice.value, str)
            ):
                feat_name = body_node.targets[0].slice.value
                norm = _ExprNormalizer(param_names, local_constants).visit(ast.parse(ast.unparse(body_node.value), mode="eval").body)
                ast.fix_missing_locations(norm)
                dumped = ast.dump(norm, include_attributes=False)
                subtype = "IDENTITY" if _is_identity_subscript(body_node.value, param_names) else "TRANSFORMATION"
                if _contains_agg_call(body_node.value):
                    subtype = "AGGREGATION"
                result[feat_name] = (subtype, digest({"ast": dumped}))
    return result


def _is_identity_subscript(node: ast.AST, param_names: set[str]) -> bool:
    return (
        isinstance(node, ast.Subscript)
        and isinstance(node.value, ast.Name)
        and node.value.id in param_names
        and isinstance(node.slice, ast.Constant)
        and isinstance(node.slice.value, str)
    )


def _contains_agg_call(node: ast.AST) -> bool:
    for sub in ast.walk(node):
        if isinstance(sub, ast.Call):
            if isinstance(sub.func, ast.Attribute) and sub.func.attr in _AGG_FUNC_NAMES:
                return True
            if isinstance(sub.func, ast.Name) and sub.func.id in _AGG_FUNC_NAMES:
                return True
    return False


def _call_chain_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def _is_pyflink_source(text: str) -> bool:
    return any(
        marker in text
        for marker in (
            "pyflink.",
            "StreamExecutionEnvironment",
            "TableEnvironment",
            "StreamTableEnvironment",
            "MapFunction",
            "KafkaSource",
            "FlinkKafkaConsumer",
        )
    )


def _extract_sql_lineage(
    *,
    sql_text: str,
    env: str,
    default_target: str,
    unit: UnitRef,
    repo: RepoView,
    loc_path: str,
    loc_line: int | None,
    loc_text: str,
) -> list[dict[str, Any]]:
    try:
        statements = [s for s in sqlglot.parse(sql_text) if s is not None]
    except sqlglot.errors.ParseError:
        return [
            _opaque_unit_event(
                unit=unit,
                repo=repo,
                reason="DYNAMIC_SQL",
                detail="SQLGlot could not statically parse Flink SQL statement",
                loc_path=loc_path,
                loc_line=loc_line,
                loc_text=loc_text,
            )
        ]
    if not statements:
        return []

    events: list[dict[str, Any]] = []
    for stmt in statements:
        target_name = default_target
        select_expr: exp.Select | None = None
        if isinstance(stmt, exp.Create):
            if stmt.this and isinstance(stmt.this, exp.Table) and stmt.this.name:
                target_name = stmt.this.name
            elif stmt.this and isinstance(stmt.this, exp.Schema) and isinstance(stmt.this.this, exp.Table):
                target_name = stmt.this.this.name
            if isinstance(stmt.expression, exp.Select):
                select_expr = stmt.expression
            else:
                # DDL only (e.g. CREATE TABLE connector) without SELECT
                continue
        elif isinstance(stmt, exp.Insert):
            if stmt.this and isinstance(stmt.this, exp.Table) and stmt.this.name:
                target_name = stmt.this.name
            if isinstance(stmt.expression, exp.Select):
                select_expr = stmt.expression
        elif isinstance(stmt, exp.Select):
            select_expr = stmt

        if select_expr is None:
            events.append(
                _opaque_unit_event(
                    unit=unit,
                    repo=repo,
                    reason="UNPARSED_LANGUAGE",
                    detail="Unsupported Flink SQL statement kind",
                    loc_path=loc_path,
                    loc_line=loc_line,
                    loc_text=loc_text,
                )
            )
            continue

        # Check for SELECT * without schema resolution
        if any(isinstance(proj, exp.Star) or (isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)) for proj in select_expr.expressions):
            events.append(
                _opaque_unit_event(
                    unit=unit,
                    repo=repo,
                    reason="DYNAMIC_SQL",
                    detail="Unresolved SELECT * in Flink SQL query without catalog schema",
                    loc_path=loc_path,
                    loc_line=loc_line,
                    loc_text=loc_text,
                )
            )
            continue

        alias_to_table: dict[str, str] = {}
        ordered_tables: list[str] = []
        for tbl in select_expr.find_all(exp.Table):
            if tbl.name:
                tname = tbl.name
                alias = tbl.alias_or_name or tname
                alias_to_table[alias] = tname
                alias_to_table[tname] = tname
                if tname not in ordered_tables:
                    ordered_tables.append(tname)

        if not ordered_tables:
            events.append(
                _opaque_unit_event(
                    unit=unit,
                    repo=repo,
                    reason="DYNAMIC_SQL",
                    detail="Flink SQL query has no resolvable source table",
                    loc_path=loc_path,
                    loc_line=loc_line,
                    loc_text=loc_text,
                )
            )
            continue

        default_src = ordered_tables[0]
        grouped_elements: dict[str, list[dict[str, Any]]] = {}

        def add_elem(src_table: str, elem: dict[str, Any]) -> None:
            grouped_elements.setdefault(src_table, []).append(elem)

        def col_table(col: exp.Column) -> str:
            if col.table and col.table in alias_to_table:
                return alias_to_table[col.table]
            return col.table or default_src

        def strip_table_alias(expr_node: exp.Expression) -> str:
            cloned = expr_node.copy()
            if isinstance(cloned, exp.Alias):
                cloned = cloned.this
            for c in cloned.find_all(exp.Column):
                c.set("table", None)
            return cloned.sql(dialect="postgres")

        for proj in select_expr.expressions:
            target_col = proj.alias_or_name if isinstance(proj, exp.Alias) else (proj.name if isinstance(proj, exp.Column) else None)
            inner = proj.this if isinstance(proj, exp.Alias) else proj
            if not target_col:
                continue
            cols = list(inner.find_all(exp.Column))
            if not cols:
                continue
            is_agg = any(isinstance(n, exp.AggFunc) for n in inner.walk())
            is_identity = isinstance(inner, exp.Column)
            subtype = "AGGREGATION" if is_agg else ("IDENTITY" if is_identity else "TRANSFORMATION")
            expr_hash = digest({"sql": strip_table_alias(inner)})
            for col in cols:
                if not col.name or col.name == "*":
                    continue
                add_elem(
                    col_table(col),
                    {
                        "from": col.name,
                        "to": target_col,
                        "class": "DIRECT",
                        "subtype": subtype,
                        "masking": False,
                        "exprHash": expr_hash,
                    },
                )

        # Indirect clauses: WHERE, JOIN, GROUP BY, WINDOW
        where_clause = select_expr.args.get("where")
        if where_clause is not None:
            wh_hash = digest({"where": strip_table_alias(where_clause.this)})
            for col in where_clause.find_all(exp.Column):
                if col.name:
                    add_elem(col_table(col), {"from": col.name, "to": None, "class": "INDIRECT", "subtype": "FILTER", "masking": False, "exprHash": wh_hash})
        for join in select_expr.args.get("joins") or []:
            on_expr = join.args.get("on")
            if on_expr is not None:
                jn_hash = digest({"join": strip_table_alias(on_expr)})
                for col in on_expr.find_all(exp.Column):
                    if col.name:
                        add_elem(col_table(col), {"from": col.name, "to": None, "class": "INDIRECT", "subtype": "JOIN", "masking": False, "exprHash": jn_hash})
        group_clause = select_expr.args.get("group")
        if group_clause is not None:
            gp_hash = digest({"group": strip_table_alias(group_clause)})
            for col in group_clause.find_all(exp.Column):
                if col.name:
                    add_elem(col_table(col), {"from": col.name, "to": None, "class": "INDIRECT", "subtype": "GROUP_BY", "masking": False, "exprHash": gp_hash})
        for win in select_expr.find_all(exp.Window):
            w_hash = digest({"window": strip_table_alias(win)})
            for col in win.find_all(exp.Column):
                if col.name:
                    add_elem(col_table(col), {"from": col.name, "to": None, "class": "INDIRECT", "subtype": "WINDOW", "masking": False, "exprHash": w_hash})

        for src_table in sorted(grouped_elements):
            dedup: dict[tuple, dict[str, Any]] = {}
            for elem in grouped_elements[src_table]:
                key = (elem["from"], elem["to"], elem["class"], elem["subtype"], elem["masking"], elem.get("exprHash", ""))
                dedup[key] = elem
            sorted_elems = [dedup[k] for k in sorted(dedup, key=lambda x: (x[0] or "", x[1] or "", x[2], x[3], x[5]))]
            edge = {
                "type": "DERIVES",
                "from": {"namespace": f"kafka://{env}", "name": src_table},
                "to": {"namespace": f"feast://{env}", "name": target_name},
                "elements": sorted_elems,
            }
            events.append(
                _make_evidence_event(
                    unit=unit,
                    repo=repo,
                    edge=edge,
                    loc_path=loc_path,
                    loc_line=loc_line,
                    loc_text=loc_text,
                )
            )
    return events


class PyFlinkExtractor:
    """WP-22 static extractor for PyFlink DataStream + Table/SQL + FEATURE_REGISTRY."""

    name = "pyflink"
    version = VERSION
    technologies = frozenset({"pyflink", "python"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        env = _infer_env(repo)
        repo_name = repo.config.get("repository", "fixture")
        all_files = repo.files(".")
        input_candidates = [
            p
            for p in all_files
            if p.endswith((
                "features/registry.py",
                "features/transformers.py",
                "features/feature_pipeline.py",
                "features/feast_store.py",
                "streaming/serializer.py",
            ))
            or p.startswith("data/contracts/") and p.endswith(".json")
            or p.startswith("configs/") and p.endswith((".yaml", ".yml"))
        ]
        descriptors = {
            checked_path(item["path"]): item
            for section in ("services", "projects")
            for item in repo.config.get(section, [])
            if "path" in item
        }

        units: list[UnitRef] = []
        seen_paths: set[str] = set()
        for raw_path in sorted(set(paths)):
            norm_path = checked_path(raw_path)
            matched_files = repo.files(norm_path)
            pyflink_files: list[str] = []
            for fpath in matched_files:
                if fpath.endswith(".py"):
                    try:
                        text = repo.read_text(fpath)
                    except (UnicodeDecodeError, KeyError, ValueError):
                        continue
                    if _is_pyflink_source(text):
                        pyflink_files.append(fpath)
                elif fpath.endswith(".sql") and "flink" in fpath.lower():
                    pyflink_files.append(fpath)

            desc = descriptors.get(norm_path)
            explicit = bool(desc and (self.name in desc.get("extractors", []) or desc.get("kind") in ("pyflink", "flink-sql")))
            if not pyflink_files and not explicit:
                continue

            # Prefer specific PyFlink job file path so ownership stays disjoint from features/models
            if len(pyflink_files) == 1 and (norm_path == "." or not norm_path.endswith((".py", ".sql"))):
                unit_path = pyflink_files[0]
                unit_files = (pyflink_files[0],)
            elif pyflink_files:
                unit_path = norm_path if norm_path != "." else pyflink_files[0]
                unit_files = tuple(sorted(pyflink_files))
            else:
                unit_path = norm_path
                unit_files = tuple(sorted(matched_files))

            if unit_path in seen_paths:
                continue
            seen_paths.add(unit_path)

            unit_name = (desc or {}).get("name") or PurePosixPath(unit_path).stem
            refs = tuple(InputRef(p) for p in sorted(set(input_candidates)) if p not in unit_files)
            units.append(
                UnitRef(
                    urn=f"unit://git/{repo_name}/{unit_path}",
                    path=unit_path,
                    files=unit_files,
                    name=unit_name,
                    kind="service",
                    environment=env,
                    input_refs=refs,
                )
            )
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        repo = ctx.repo
        env = _infer_env(repo, unit)

        if not unit.files:
            yield _opaque_unit_event(
                unit=unit,
                repo=repo,
                reason="EXTRACTOR_ERROR",
                detail="PyFlink unit has no files to analyze",
            )
            return

        # Load auxiliary input schemas/files exclusively via ctx.schema_at (with fallback to repo.files if unit constructed manually)
        aux_texts: dict[str, str] = {}
        for ref in self.inputs(unit):
            try:
                aux_texts[ref.path] = ctx.schema_at(ref, repo.commit).decode("utf-8")
            except (KeyError, UnicodeDecodeError, ValueError):
                continue

        # Also inspect any registry/transformers/feast_store inside repo if not explicitly listed in unit.input_refs
        if not any(p.endswith("registry.py") for p in aux_texts):
            for cand in repo.files("."):
                if cand.endswith(("features/registry.py", "features/transformers.py", "features/feast_store.py")) and cand not in unit.files:
                    try:
                        aux_texts[cand] = ctx.schema_at(InputRef(cand), repo.commit).decode("utf-8")
                    except (KeyError, UnicodeDecodeError, ValueError):
                        continue

        registry_path = next((p for p in sorted(aux_texts) if p.endswith("registry.py")), None)
        transformers_path = next((p for p in sorted(aux_texts) if p.endswith("transformers.py")), None)
        feast_store_path = next((p for p in sorted(aux_texts) if p.endswith("feast_store.py")), None)

        registry_defs: list[dict[str, Any]] = []
        if registry_path:
            try:
                registry_defs = _parse_feature_registry(aux_texts[registry_path])
            except SyntaxError:
                registry_defs = []

        transformer_hashes: dict[str, tuple[str, str]] = {}
        if transformers_path:
            try:
                transformer_hashes = _parse_transformers(aux_texts[transformers_path])
            except SyntaxError:
                transformer_hashes = {}

        default_feature_view = "transaction_features"
        if feast_store_path:
            try:
                fs_constants = _extract_module_constants(ast.parse(aux_texts[feast_store_path]))
                if isinstance(fs_constants.get("DEFAULT_FEATURE_VIEW"), str):
                    default_feature_view = fs_constants["DEFAULT_FEATURE_VIEW"]
            except SyntaxError:
                pass

        emitted: list[dict[str, Any]] = []

        for fpath in sorted(unit.files):
            try:
                text = repo.read_text(fpath)
            except (KeyError, UnicodeDecodeError, ValueError):
                emitted.append(
                    _opaque_unit_event(
                        unit=unit,
                        repo=repo,
                        reason="EXTRACTOR_ERROR",
                        detail=f"Unreadable file {fpath}",
                        loc_path=fpath,
                    )
                )
                continue

            if fpath.endswith(".sql"):
                emitted.extend(
                    _extract_sql_lineage(
                        sql_text=text,
                        env=env,
                        default_target=default_feature_view,
                        unit=unit,
                        repo=repo,
                        loc_path=fpath,
                        loc_line=1,
                        loc_text=text.splitlines()[0].strip() if text.splitlines() else fpath,
                    )
                )
                continue

            try:
                tree = ast.parse(text)
            except SyntaxError as exc:
                emitted.append(
                    _opaque_unit_event(
                        unit=unit,
                        repo=repo,
                        reason="EXTRACTOR_ERROR",
                        detail=f"SyntaxError in {fpath}: {exc.msg}",
                        loc_path=fpath,
                        loc_line=exc.lineno or 1,
                        loc_text=fpath,
                    )
                )
                continue

            lines = text.splitlines()
            constants = _extract_module_constants(tree)
            if isinstance(constants.get("DEFAULT_FEATURE_VIEW"), str):
                default_feature_view = constants["DEFAULT_FEATURE_VIEW"]

            # Detect Kafka topics in KafkaSource.builder().set_topics(...) or FlinkKafkaConsumer(...)
            topics: list[str] = []
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "set_topics" and node.args:
                    topic_val = _eval_static_str(node.args[0], constants)
                    if topic_val and topic_val not in topics:
                        topics.append(topic_val)
                    elif not topic_val:
                        topics.append(constants.get("DEFAULT_TOPIC", "transactions"))
                elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "FlinkKafkaConsumer" and node.args:
                    topic_val = _eval_static_str(node.args[0], constants)
                    if topic_val and topic_val not in topics:
                        topics.append(topic_val)

            if not topics and isinstance(constants.get("DEFAULT_TOPIC"), str):
                topics.append(constants["DEFAULT_TOPIC"])
            source_topic = topics[0] if topics else None

            # Inspect MapFunction / ProcessFunction / UDF classes
            class_defs: dict[str, ast.ClassDef] = {}
            resolved_classes: set[str] = set()
            udf_classes: list[tuple[str, int, str]] = []
            for stmt in tree.body:
                if isinstance(stmt, ast.ClassDef):
                    class_defs[stmt.name] = stmt
                    base_names = {
                        b.id if isinstance(b, ast.Name) else (b.attr if isinstance(b, ast.Attribute) else "")
                        for b in stmt.bases
                    }
                    if base_names & _UDF_BASES:
                        calls_pipeline = False
                        calls_write_online = False
                        for sub in ast.walk(stmt):
                            if isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute):
                                if sub.func.attr in ("transform_one", "transform"):
                                    calls_pipeline = True
                                if sub.func.attr in ("write_online", "write_to_online_store"):
                                    calls_write_online = True
                        if calls_pipeline and calls_write_online and registry_defs:
                            resolved_classes.add(stmt.name)
                        else:
                            lno = stmt.lineno
                            ltxt = lines[lno - 1].strip() if 1 <= lno <= len(lines) else stmt.name
                            udf_classes.append((stmt.name, lno, ltxt))

            # Inspect @udf decorated functions
            for stmt in tree.body:
                if isinstance(stmt, ast.FunctionDef):
                    for dec in stmt.decorator_list:
                        dec_name = ""
                        if isinstance(dec, ast.Name):
                            dec_name = dec.id
                        elif isinstance(dec, ast.Call) and isinstance(dec.func, ast.Name):
                            dec_name = dec.func.id
                        elif isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute):
                            dec_name = dec.func.attr
                        elif isinstance(dec, ast.Attribute):
                            dec_name = dec.attr
                        if dec_name == "udf":
                            lno = stmt.lineno
                            ltxt = lines[lno - 1].strip() if 1 <= lno <= len(lines) else stmt.name
                            udf_classes.append((stmt.name, lno, ltxt))

            # Inspect Flink Table / SQL calls
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in _SQL_METHODS and node.args:
                    sql_arg = node.args[0]
                    sql_str = _eval_static_str(sql_arg, constants)
                    lno = node.lineno
                    ltxt = lines[lno - 1].strip() if 1 <= lno <= len(lines) else fpath
                    if sql_str is not None:
                        emitted.extend(
                            _extract_sql_lineage(
                                sql_text=sql_str,
                                env=env,
                                default_target=default_feature_view,
                                unit=unit,
                                repo=repo,
                                loc_path=fpath,
                                loc_line=lno,
                                loc_text=ltxt,
                            )
                        )
                    else:
                        emitted.append(
                            _opaque_unit_event(
                                unit=unit,
                                repo=repo,
                                reason="DYNAMIC_SQL",
                                detail=f"Dynamic Flink SQL expression in {fpath}:{lno}",
                                loc_path=fpath,
                                loc_line=lno,
                                loc_text=ltxt,
                            )
                        )

            # Inspect DataStream chain operators
            unresolved_datastream_ops: list[tuple[str, int, str, str]] = []
            used_resolved_class = False
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                    op_name = node.func.attr
                    if op_name in _SINK_PASSTHROUGH_OPS:
                        continue
                    if op_name in _STREAM_TRANSFORM_OPS:
                        arg0 = node.args[0] if node.args else None
                        callee = _call_chain_name(arg0.func) if isinstance(arg0, ast.Call) else _call_chain_name(arg0) if arg0 is not None else None
                        if callee and callee in resolved_classes:
                            used_resolved_class = True
                        elif isinstance(arg0, ast.Lambda):
                            lno = node.lineno
                            ltxt = lines[lno - 1].strip() if 1 <= lno <= len(lines) else op_name
                            unresolved_datastream_ops.append(("DATASTREAM_API", lno, ltxt, f"Unresolved lambda in DataStream.{op_name}"))
                        elif callee and callee in class_defs:
                            lno = node.lineno
                            ltxt = lines[lno - 1].strip() if 1 <= lno <= len(lines) else op_name
                            unresolved_datastream_ops.append(("UDF", lno, ltxt, f"Unresolved DataStream UDF {callee} in .{op_name}"))
                        else:
                            lno = node.lineno
                            ltxt = lines[lno - 1].strip() if 1 <= lno <= len(lines) else op_name
                            unresolved_datastream_ops.append(("DATASTREAM_API", lno, ltxt, f"Unresolved DataStream operator .{op_name}"))

            # Emit resolved FEATURE_REGISTRY + transformers.py edges when PyFlink DataStream delegates to FeaturePipeline
            if used_resolved_class and registry_defs:
                topic = source_topic or "transactions"
                elements: list[dict[str, Any]] = []
                for feat in registry_defs:
                    fname = feat["name"]
                    subtype, expr_hash = transformer_hashes.get(
                        fname,
                        ("TRANSFORMATION", digest({"feature": fname, "sources": list(feat["source_columns"])})),
                    )
                    for src_col in feat["source_columns"]:
                        elements.append({
                            "from": src_col,
                            "to": fname,
                            "class": "DIRECT",
                            "subtype": subtype,
                            "masking": False,
                            "exprHash": expr_hash,
                        })
                elements.sort(key=lambda e: (e["from"], e["to"], e["class"], e["subtype"], e.get("exprHash", "")))
                edge = {
                    "type": "DERIVES",
                    "from": {"namespace": normalize(f"kafka://{env}/{topic}").split("/", 3)[0] + "//" + normalize(f"kafka://{env}/{topic}").split("://", 1)[1].split("/", 1)[0], "name": topic},
                    "to": {"namespace": f"feast://{env}", "name": default_feature_view},
                    "elements": elements,
                }
                # Find pipeline call line in flink_job.py for location anchor
                anchor_line = next(
                    (i + 1 for i, ln in enumerate(lines) if "transform_one" in ln),
                    1,
                )
                anchor_text = lines[anchor_line - 1].strip() if 1 <= anchor_line <= len(lines) else fpath
                emitted.append(
                    _make_evidence_event(
                        unit=unit,
                        repo=repo,
                        edge=edge,
                        loc_path=fpath,
                        loc_line=anchor_line,
                        loc_text=anchor_text,
                    )
                )

            # Emit opaque edges for any unresolved DataStream operators or UDFs (never guessed)
            for reason, lno, ltxt, detail in unresolved_datastream_ops:
                emitted.append(
                    _opaque_unit_event(
                        unit=unit,
                        repo=repo,
                        reason=reason,
                        detail=detail,
                        from_ns=f"kafka://{env}" if source_topic else None,
                        from_name=source_topic,
                        to_ns=f"svc://{env}",
                        to_name=unit.name,
                        loc_path=fpath,
                        loc_line=lno,
                        loc_text=ltxt,
                    )
                )
            for fn_name, lno, ltxt in udf_classes:
                if not any(d.endswith(fn_name) for _, _, _, d in unresolved_datastream_ops):
                    emitted.append(
                        _opaque_unit_event(
                            unit=unit,
                            repo=repo,
                            reason="UDF",
                            detail=f"Unresolved PyFlink UDF {fn_name}",
                            from_ns=f"kafka://{env}" if source_topic else None,
                            from_name=source_topic,
                            to_ns=f"svc://{env}",
                            to_name=unit.name,
                            loc_path=fpath,
                            loc_line=lno,
                            loc_text=ltxt,
                        )
                    )

        if not emitted:
            emitted.append(
                _opaque_unit_event(
                    unit=unit,
                    repo=repo,
                    reason="DATASTREAM_API",
                    detail=f"No statically resolvable PyFlink mappings in {unit.path}",
                )
            )

        # Deterministic deduplicated emission
        seen: dict[str, dict[str, Any]] = {}
        for event in emitted:
            key = json.dumps(event, sort_keys=True, separators=(",", ":"))
            seen[key] = event
        for key in sorted(seen):
            yield seen[key]


extractor = PyFlinkExtractor()


def conformance_fixture():
    """Self-contained pure-in-memory conformance fixture for WP-22."""
    from lineage.plugins import ConformanceFixture

    registry_src = (
        'from dataclasses import dataclass\n'
        '@dataclass(frozen=True)\n'
        'class FeatureDefinition:\n'
        '    name: str\n'
        '    dtype: str\n'
        '    description: str\n'
        '    source_columns: tuple[str, ...]\n'
        'FEATURE_REGISTRY = (\n'
        '    FeatureDefinition(name="orig_balance_error", dtype="float64", description="err", source_columns=("oldbalanceOrg", "amount", "newbalanceOrig")),\n'
        '    FeatureDefinition(name="hour_of_day", dtype="int64", description="hr", source_columns=("step",)),\n'
        ')\n'
    ).encode()

    transformers_src = (
        'def add_features(df):\n'
        '    return df.assign(\n'
        '        orig_balance_error=df["oldbalanceOrg"] - df["amount"] - df["newbalanceOrig"],\n'
        '        hour_of_day=df["step"] % 24,\n'
        '    )\n'
    ).encode()

    transformers_reformatted = (
        '# Reformatted spacing and comments\n'
        'def add_features(df):\n'
        '    return df.assign(\n'
        '        orig_balance_error=(\n'
        '            df["oldbalanceOrg"] - df["amount"] - df["newbalanceOrig"]\n'
        '        ),\n'
        '        hour_of_day=(df["step"] % 24),\n'
        '    )\n'
    ).encode()

    transformers_renamed = (
        'def compute_engineered_features(frame):\n'
        '    return frame.assign(\n'
        '        orig_balance_error=frame["oldbalanceOrg"] - frame["amount"] - frame["newbalanceOrig"],\n'
        '        hour_of_day=frame["step"] % 24,\n'
        '    )\n'
    ).encode()

    flink_src = (
        'from pyflink.datastream import MapFunction, StreamExecutionEnvironment\n'
        'from pyflink.datastream.connectors.kafka import KafkaSource\n'
        'DEFAULT_TOPIC = "transactions"\n'
        'class _ComputeFeatures(MapFunction):\n'
        '    def map(self, value: str) -> str:\n'
        '        features = self._pipeline.transform_one(value)\n'
        '        self._store.write_online("id", features)\n'
        '        return "OK"\n'
        'def run():\n'
        '    env = StreamExecutionEnvironment.get_execution_environment()\n'
        '    src = KafkaSource.builder().set_topics(DEFAULT_TOPIC).build()\n'
        '    stream = env.from_source(src, None, "kafka")\n'
        '    stream.map(_ComputeFeatures()).print()\n'
        '    env.execute("fraud-detection-flink-worker")\n'
    ).encode()

    flink_reformatted = (
        'from pyflink.datastream import MapFunction, StreamExecutionEnvironment\n'
        'from pyflink.datastream.connectors.kafka import KafkaSource\n\n'
        'DEFAULT_TOPIC = "transactions"\n\n'
        'class _ComputeFeatures(MapFunction):\n'
        '    # Reformatted body\n'
        '    def map(self, value: str) -> str:\n'
        '        features = self._pipeline.transform_one(value)\n'
        '        self._store.write_online("id", features)\n'
        '        return "OK"\n\n'
        'def run():\n'
        '    env = StreamExecutionEnvironment.get_execution_environment()\n'
        '    src = KafkaSource.builder().set_topics(\n'
        '        DEFAULT_TOPIC\n'
        '    ).build()\n'
        '    stream = env.from_source(src, None, "kafka")\n'
        '    stream.map(_ComputeFeatures()).print()\n'
        '    env.execute("fraud-detection-flink-worker")\n'
    ).encode()

    flink_renamed = (
        'from pyflink.datastream import MapFunction, StreamExecutionEnvironment\n'
        'from pyflink.datastream.connectors.kafka import KafkaSource\n'
        'DEFAULT_TOPIC = "transactions"\n'
        'class _RenamedFeatureOperator(MapFunction):\n'
        '    def map(self, raw_payload: str) -> str:\n'
        '        computed = self._pipeline.transform_one(raw_payload)\n'
        '        self._store.write_online("id", computed)\n'
        '        return "OK"\n'
        'def launch_worker():\n'
        '    flink_env = StreamExecutionEnvironment.get_execution_environment()\n'
        '    kafka_src = KafkaSource.builder().set_topics(DEFAULT_TOPIC).build()\n'
        '    events = flink_env.from_source(kafka_src, None, "kafka")\n'
        '    events.map(_RenamedFeatureOperator()).print()\n'
        '    flink_env.execute("fraud-detection-flink-worker")\n'
    ).encode()

    commit = "a" * 40
    ts = "2026-11-28T00:00:00Z"
    cfg = {"repository": "fraud-detection", "environment": "fraud-detection"}

    base_files = {
        "src/fraud_detection/features/registry.py": registry_src,
        "src/fraud_detection/features/transformers.py": transformers_src,
        "src/fraud_detection/streaming/flink_job.py": flink_src,
    }
    reformatted_files = {
        "src/fraud_detection/features/registry.py": registry_src,
        "src/fraud_detection/features/transformers.py": transformers_reformatted,
        "src/fraud_detection/streaming/flink_job.py": flink_reformatted,
    }
    renamed_files = {
        "src/fraud_detection/features/registry.py": registry_src,
        "src/fraud_detection/features/transformers.py": transformers_renamed,
        "src/fraud_detection/streaming/flink_job.py": flink_renamed,
    }

    repo = RepoView(commit, ts, base_files, config=cfg)
    reformatted = RepoView(commit, ts, reformatted_files, config=cfg)
    renamed = RepoView(commit, ts, renamed_files, config=cfg)

    unit = UnitRef(
        urn="unit://git/fraud-detection/src/fraud_detection/streaming/flink_job.py",
        path="src/fraud_detection/streaming/flink_job.py",
        files=("src/fraud_detection/streaming/flink_job.py",),
        name="flink_job",
        kind="service",
        environment="fraud-detection",
        input_refs=(
            InputRef("src/fraud_detection/features/registry.py"),
            InputRef("src/fraud_detection/features/transformers.py"),
        ),
    )
    unreadable = UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment)

    orig_err_ast = ast.dump(ast.parse('_DF_["oldbalanceOrg"] - _DF_["amount"] - _DF_["newbalanceOrig"]', mode="eval").body, include_attributes=False)
    hour_ast = ast.dump(ast.parse('_DF_["step"] % 24', mode="eval").body, include_attributes=False)
    orig_err_hash = digest({"ast": orig_err_ast})
    hour_hash = digest({"ast": hour_ast})
    expected_edge = {
        "type": "DERIVES",
        "from": {"namespace": "kafka://fraud-detection", "name": "transactions"},
        "to": {"namespace": "feast://fraud-detection", "name": "transaction_features"},
        "elements": [
            {"from": "amount", "to": "orig_balance_error", "class": "DIRECT", "subtype": "TRANSFORMATION", "masking": False, "exprHash": orig_err_hash},
            {"from": "newbalanceOrig", "to": "orig_balance_error", "class": "DIRECT", "subtype": "TRANSFORMATION", "masking": False, "exprHash": orig_err_hash},
            {"from": "oldbalanceOrg", "to": "orig_balance_error", "class": "DIRECT", "subtype": "TRANSFORMATION", "masking": False, "exprHash": orig_err_hash},
            {"from": "step", "to": "hour_of_day", "class": "DIRECT", "subtype": "TRANSFORMATION", "masking": False, "exprHash": hour_hash},
        ],
    }

    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=(expected_edge,),
        reformatted=reformatted,
        renamed=renamed,
        unreadable=unreadable,
        minimum_precision=0.90,
        minimum_recall=0.90,
        deadline_seconds=2.0,
    )
