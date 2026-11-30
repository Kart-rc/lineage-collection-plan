"""SQLGlot-only column lineage, CTE-inlined canonical exprHash, and BL-5 indirect edges (WP-20).

Zero regex or hand-written SQL parsing: all parsing, qualification, SELECT *
expansion, and column lineage resolution use SQLGlot 30.35.0 (Postgres dialect).
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Iterable

from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel
from sqlglot.lineage import Node as LineageNode, lineage as sqlglot_lineage
from sqlglot.optimizer.qualify import qualify as sqlglot_qualify

from .project import DbtProject, ModelSpec, _SilentPostgresParser
from lineage.urn import normalize as normalize_urn

_SUBTYPE_RANK = {"IDENTITY": 1, "TRANSFORMATION": 2, "AGGREGATION": 3}


@dataclass(frozen=True)
class ModelLineageResult:
    model: ModelSpec
    output_columns: tuple[str, ...]
    elements_by_source: dict[str, list[dict]]
    opaque_reason: str | None = None
    partial_opaque_reason: str | None = None


_LEFT_ASSOC_TIERS = {10, 20, 50, 60, 70}


def _op_tier(node: exp.Expression | None) -> int | None:
    if node is None or isinstance(node, (exp.Paren, exp.Pow)):
        return None
    if isinstance(node, (exp.Or, exp.Xor)):
        return 10
    if isinstance(node, exp.And):
        return 20
    if isinstance(node, exp.Not):
        return 30
    if isinstance(
        node,
        (
            exp.In,
            exp.Between,
            exp.Is,
            exp.Like,
            exp.ILike,
            exp.SimilarTo,
            exp.EQ,
            exp.NEQ,
            exp.NullSafeEQ,
            exp.LT,
            exp.LTE,
            exp.GT,
            exp.GTE,
        ),
    ) or (isinstance(node, exp.Binary) and isinstance(node, exp.Predicate)):
        return 40
    if isinstance(node, (exp.Add, exp.Sub)):
        return 60
    if isinstance(node, (exp.Mul, exp.Div, exp.IntDiv, exp.Mod)):
        return 70
    if isinstance(node, exp.Binary):
        return 50
    if isinstance(node, exp.Unary):
        return 90
    return None


def _needs_paren(
    child: exp.Expression,
    parent: exp.Expression | None,
    arg_key: str | None = None,
) -> bool:
    parent_tier = _op_tier(parent)
    child_tier = _op_tier(child)
    if parent_tier is None or child_tier is None:
        return False
    if isinstance(parent, exp.In) and arg_key == "expressions":
        return False
    if child_tier < parent_tier:
        return True
    if child_tier > parent_tier:
        return False
    if isinstance(parent, exp.Binary) and parent_tier in _LEFT_ASSOC_TIERS and arg_key == "this":
        return False
    return True


def _normalize_parens(root: exp.Expression) -> exp.Expression:
    """Remove redundant Paren wrappers while preserving precedence-critical ones."""
    res = root.copy()
    changed = True
    while changed:
        changed = False

        def _norm(node: exp.Expression) -> exp.Expression:
            nonlocal changed
            if isinstance(node, exp.Paren):
                inner = node.this
                while isinstance(inner, exp.Paren):
                    inner = inner.this
                parent = node.parent
                if not _needs_paren(inner, parent, node.arg_key):
                    changed = True
                    return inner
                if inner is not node.this:
                    changed = True
                    node.set("this", inner)
            return node

        res = res.transform(_norm, copy=False)
        while isinstance(res, exp.Paren):
            res = res.this
            changed = True
    return res


def _physical_table_key(table: exp.Table) -> tuple[str, str, str]:
    return (table.catalog or "", table.db or "", table.name or "")


def _is_cte_ref(table: exp.Table, cte_names: set[str]) -> bool:
    return not table.catalog and not table.db and table.name in cte_names


def _walk_without_nested_select(node: exp.Expression | None) -> Iterable[exp.Expression]:
    if node is None:
        return
    stack = [node]
    while stack:
        current = stack.pop()
        yield current
        for child in current.iter_expressions():
            if isinstance(child, exp.Select) and child is not node:
                continue
            stack.append(child)


def _select_sources(
    select_node: exp.Select,
    cte_names: set[str],
    cte_env: dict[str, dict[str, exp.Expression]] | None = None,
) -> dict[str, tuple[str, object]]:
    """Map alias -> ('cte', cte_name) | ('table', key) | ('subquery', col_map)."""
    sources: dict[str, tuple[str, object]] = {}
    candidates: list[exp.Expression] = []
    from_clause = select_node.args.get("from_")
    if from_clause is not None and from_clause.this is not None:
        candidates.append(from_clause.this)
    for join_clause in select_node.args.get("joins") or ():
        if join_clause.this is not None:
            candidates.append(join_clause.this)

    active_cte_env = cte_env or {}
    for source in candidates:
        if isinstance(source, exp.Table):
            alias = source.alias_or_name or source.name
            if _is_cte_ref(source, cte_names):
                sources[alias] = ("cte", source.name)
            else:
                sources[alias] = ("table", _physical_table_key(source))
        elif isinstance(source, exp.Subquery):
            alias = source.alias_or_name
            inner_sel = source.this if isinstance(source.this, exp.Select) else source.this.find(exp.Select)
            if alias and inner_sel is not None:
                inner_alias_map = _select_sources(inner_sel, cte_names, active_cte_env)
                sub_col_map: dict[str, exp.Expression] = {}
                for item in inner_sel.expressions:
                    out_name = item.alias_or_name
                    if not out_name or isinstance(item, exp.Star):
                        continue
                    sub_col_map[out_name] = _canonicalize_ast(item, inner_alias_map, active_cte_env)
                sources[alias] = ("subquery", sub_col_map)
    return sources


def _strip_comments_and_quotes(node: exp.Expression) -> exp.Expression:
    def _clean(n: exp.Expression) -> exp.Expression:
        n.comments = None
        if isinstance(n, exp.Identifier):
            n.set("quoted", False)
        return n

    return node.transform(_clean, copy=True)


def _wrap_for_parent(
    replacement: exp.Expression,
    parent: exp.Expression | None,
    arg_key: str | None = None,
) -> exp.Expression:
    copied = replacement.copy()
    while isinstance(copied, exp.Paren):
        copied = copied.this
    if _needs_paren(copied, parent, arg_key):
        return exp.Paren(this=copied)
    return copied


def _canonicalize_ast(
    expr: exp.Expression,
    alias_map: dict[str, tuple[str, object]],
    cte_env: dict[str, dict[str, exp.Expression]],
    visited_ctes: frozenset[str] = frozenset(),
    *,
    projection_map: dict[str, exp.Expression] | None = None,
    known_cols_by_table: dict[tuple[str, str, str], set[str]] | None = None,
) -> exp.Expression:
    """Inline CTE/subquery/projection references and normalize table aliases to physical relations."""
    unwrapped = expr.this if isinstance(expr, exp.Alias) else expr
    single_source = next(iter(alias_map.values())) if len(alias_map) == 1 else None

    def _transform(node: exp.Expression) -> exp.Expression:
        node.comments = None
        if isinstance(node, exp.Column):
            if isinstance(node.this, exp.Star) or not node.name or node.name == "*":
                return node
            qualifier = node.table
            if not qualifier and projection_map is not None and node.name in projection_map:
                return _wrap_for_parent(projection_map[node.name], node.parent, node.arg_key)
            target = alias_map.get(qualifier) if qualifier else single_source
            if target is None:
                return node
            kind, value = target
            if kind == "cte":
                cte_name = str(value)
                if cte_name not in visited_ctes and node.name in cte_env.get(cte_name, {}):
                    return _wrap_for_parent(cte_env[cte_name][node.name], node.parent, node.arg_key)
                return node
            if kind == "subquery":
                sub_col_map: dict[str, exp.Expression] = value  # type: ignore[assignment]
                if node.name in sub_col_map:
                    return _wrap_for_parent(sub_col_map[node.name], node.parent, node.arg_key)
                return node
            cat, db, tbl = value  # type: ignore[misc]
            tbl_key = (cat, db, tbl)
            if not qualifier and known_cols_by_table is not None:
                known_cols = (
                    known_cols_by_table.get(tbl_key)
                    or known_cols_by_table.get(("", db, tbl))
                    or known_cols_by_table.get(("", "", tbl))
                )
                if known_cols and node.name not in known_cols:
                    return node
            return exp.column(node.name, table=tbl, db=db or None, catalog=cat or None, quoted=False)
        if isinstance(node, exp.Identifier):
            node.set("quoted", False)
        return node

    transformed = unwrapped.transform(_transform, copy=True)
    return _normalize_parens(transformed)


def _topological_ctes(with_clause: exp.With | None) -> list[exp.CTE]:
    if not isinstance(with_clause, exp.With):
        return []
    ctes = [c for c in with_clause.expressions if isinstance(c, exp.CTE) and c.alias_or_name]
    cte_by_name = {c.alias_or_name: c for c in ctes}
    deps: dict[str, set[str]] = {}
    for c in ctes:
        referenced = {
            t.name
            for t in c.this.find_all(exp.Table)
            if not t.catalog and not t.db and t.name in cte_by_name and t.name != c.alias_or_name
        }
        deps[c.alias_or_name] = referenced

    ordered: list[exp.CTE] = []
    emitted: set[str] = set()
    remaining = list(cte_by_name.keys())
    while remaining:
        progressed = False
        for name in sorted(remaining):
            if deps[name] <= emitted:
                ordered.append(cte_by_name[name])
                emitted.add(name)
                remaining.remove(name)
                progressed = True
                break
        if not progressed:
            for name in remaining:
                ordered.append(cte_by_name[name])
            break
    return ordered


def _build_cte_env(qualified: exp.Expression) -> tuple[set[str], dict[str, dict[str, exp.Expression]]]:
    with_clause = qualified.args.get("with_")
    ordered_ctes = _topological_ctes(with_clause)
    cte_names = {c.alias_or_name for c in ordered_ctes}
    cte_env: dict[str, dict[str, exp.Expression]] = {}

    for cte in ordered_ctes:
        cte_name = cte.alias_or_name
        select_node = cte.this if isinstance(cte.this, exp.Select) else cte.this.find(exp.Select)
        if select_node is None:
            continue
        alias_map = _select_sources(select_node, cte_names, cte_env)
        col_map: dict[str, exp.Expression] = {}
        for item in select_node.expressions:
            out_name = item.alias_or_name
            if not out_name or isinstance(item, exp.Star) or (isinstance(item, exp.Column) and isinstance(item.this, exp.Star)):
                continue
            col_map[out_name] = _canonicalize_ast(
                item,
                alias_map,
                cte_env,
                frozenset({cte_name}),
            )
        cte_env[cte_name] = col_map
    return cte_names, cte_env


def _hash_canonical_expr(ast_node: exp.Expression, dialect: Postgres) -> str:
    cleaned = _strip_comments_and_quotes(ast_node)
    rendered = cleaned.sql(dialect=dialect)
    return "sha256:" + hashlib.sha256(rendered.encode("utf-8")).hexdigest()


def _walk_lineage_paths(node: LineageNode, prefix: tuple[LineageNode, ...] = ()) -> Iterable[tuple[LineageNode, ...]]:
    path = prefix + (node,)
    if not node.downstream:
        if isinstance(node.source, exp.Table):
            yield path
        return
    for child in node.downstream:
        yield from _walk_lineage_paths(child, path)


def _classify_path(path: tuple[LineageNode, ...]) -> str:
    """Classify a root->leaf LineageNode path as IDENTITY, TRANSFORMATION, or AGGREGATION."""
    has_transform = False
    for node in path[:-1]:
        expr = node.expression
        if expr is None:
            continue
        unwrapped = expr.this if isinstance(expr, exp.Alias) else expr
        if unwrapped.find(exp.AggFunc) is not None:
            return "AGGREGATION"
        if not isinstance(unwrapped, exp.Column):
            has_transform = True
    return "TRANSFORMATION" if has_transform else "IDENTITY"


def _extract_leaf_column_name(leaf: LineageNode, parser: _SilentPostgresParser, dialect: Postgres) -> str | None:
    if isinstance(leaf.expression, exp.Column) and leaf.expression.name:
        return leaf.expression.name
    if isinstance(leaf.name, str) and leaf.name:
        try:
            parsed = parser.parse(dialect.tokenize(leaf.name), leaf.name)
            if parsed and isinstance(parsed[0], exp.Column) and parsed[0].name:
                return parsed[0].name
        except Exception:
            pass
    return None


def _physical_columns_in_canonical(node: exp.Expression) -> set[tuple[tuple[str, str, str], str]]:
    found: set[tuple[tuple[str, str, str], str]] = set()
    for col in node.find_all(exp.Column):
        if isinstance(col.this, exp.Star) or not col.name or col.name == "*":
            continue
        tbl_key = (col.catalog or "", col.db or "", col.name and col.table or "")
        # col.table holds the table name in exp.column(name, table=tbl, db=db, catalog=cat)
        if col.table:
            found.add(((col.catalog or "", col.db or "", col.table), col.name))
    return found


def _build_schema_and_urn_lookup(
    project: DbtProject,
    model_outputs: dict[str, tuple[str, ...]],
) -> tuple[dict, dict[tuple[str, str, str], str], dict[tuple[str, str, str], set[str]]]:
    """Build SQLGlot nested schema dict, URN lookup, and known column sets."""
    schema: dict = {}
    urn_lookup: dict[tuple[str, str, str], str] = {}
    known_cols: dict[tuple[str, str, str], set[str]] = {}

    for src in project.sources.values():
        cols_dict = {col: "TEXT" for col in src.columns}
        schema.setdefault(src.database, {}).setdefault(src.schema, {})[src.identifier] = cols_dict
        urn_lookup[(src.database, src.schema, src.identifier)] = src.dataset_urn
        urn_lookup[("", src.schema, src.identifier)] = src.dataset_urn
        urn_lookup[("", "", src.identifier)] = src.dataset_urn
        col_set = set(src.columns)
        known_cols[(src.database, src.schema, src.identifier)] = col_set
        known_cols[("", src.schema, src.identifier)] = col_set
        known_cols[("", "", src.identifier)] = col_set

    for m_name, model in project.models.items():
        cols = model_outputs.get(m_name) or model.manifest_columns or model.declared_columns
        if cols:
            cols_dict = {col: "TEXT" for col in cols}
            schema.setdefault(model.database, {}).setdefault(model.schema, {})[model.alias] = cols_dict
        urn_lookup[(model.database, model.schema, model.alias)] = model.dataset_urn
        urn_lookup[("", model.schema, model.alias)] = model.dataset_urn
        urn_lookup[("", "", model.alias)] = model.dataset_urn
        col_set = set(cols)
        known_cols[(model.database, model.schema, model.alias)] = col_set
        known_cols[("", model.schema, model.alias)] = col_set
        known_cols[("", "", model.alias)] = col_set

    return schema, urn_lookup, known_cols


def _topo_sort_models(project: DbtProject) -> list[ModelSpec]:
    ordered: list[ModelSpec] = []
    emitted: set[str] = set()
    remaining = sorted(project.models.keys())
    while remaining:
        progressed = False
        for name in list(remaining):
            deps = {r for r in project.models[name].refs if r in project.models}
            if deps <= emitted:
                ordered.append(project.models[name])
                emitted.add(name)
                remaining.remove(name)
                progressed = True
                break
        if not progressed:
            for name in remaining:
                ordered.append(project.models[name])
            break
    return ordered


def extract_project_lineage(project: DbtProject) -> list[ModelLineageResult]:
    """Run SQLGlot qualification, column lineage, CTE-inlined exprHash, and BL-5 indirect edges."""
    dialect = Postgres()
    parser = _SilentPostgresParser(
        dialect=dialect,
        error_level=ErrorLevel.IMMEDIATE,
        error_message_context=0,
    )
    model_outputs: dict[str, tuple[str, ...]] = {}
    results: list[ModelLineageResult] = []

    for model in _topo_sort_models(project):
        if model.unresolved_reason or not model.compiled_sql or not model.compiled_sql.strip():
            results.append(
                ModelLineageResult(
                    model=model,
                    output_columns=(),
                    elements_by_source={},
                    opaque_reason=model.unresolved_reason or "DYNAMIC_SQL",
                )
            )
            continue

        schema, urn_lookup, known_cols_by_table = _build_schema_and_urn_lookup(project, model_outputs)

        try:
            parsed = parser.parse(dialect.tokenize(model.compiled_sql), model.compiled_sql)
            statements = [s for s in parsed if s is not None]
            if len(statements) != 1 or isinstance(statements[0], exp.Command):
                reason = "MULTI_STATEMENT" if len(statements) > 1 else "DYNAMIC_SQL"
                results.append(ModelLineageResult(model, (), {}, opaque_reason=reason))
                continue
            stmt = statements[0]
            qualified = sqlglot_qualify(stmt, schema=schema, dialect=dialect)
        except Exception:
            results.append(ModelLineageResult(model, (), {}, opaque_reason="DYNAMIC_SQL"))
            continue

        top_select = qualified if isinstance(qualified, exp.Select) else qualified.find(exp.Select)
        if top_select is None:
            results.append(ModelLineageResult(model, (), {}, opaque_reason="DYNAMIC_SQL"))
            continue

        has_unexpanded_star = any(
            isinstance(e, exp.Star) or (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
            for sel in qualified.find_all(exp.Select)
            for e in sel.expressions
        )

        out_cols = tuple(
            e.alias_or_name
            for e in top_select.expressions
            if e.alias_or_name and not isinstance(e, exp.Star) and not (isinstance(e, exp.Column) and isinstance(e.this, exp.Star))
        )
        if out_cols:
            model_outputs[model.name] = out_cols

        cte_names, cte_env = _build_cte_env(qualified)
        top_alias_map = _select_sources(top_select, cte_names, cte_env)

        # DIRECT edges per (src_dataset_urn, src_col, out_col)
        direct_best: dict[tuple[str, str, str], tuple[str, str]] = {}
        direct_expr_hashes: dict[str, str] = {}

        for item in top_select.expressions:
            out_col = item.alias_or_name
            if not out_col or isinstance(item, exp.Star) or (isinstance(item, exp.Column) and isinstance(item.this, exp.Star)):
                continue
            canonical_out = _canonicalize_ast(
                item,
                top_alias_map,
                cte_env,
                known_cols_by_table=known_cols_by_table,
            )
            expr_hash = _hash_canonical_expr(canonical_out, dialect)
            direct_expr_hashes[out_col] = expr_hash

            try:
                root_node = sqlglot_lineage(out_col, qualified, schema=schema, dialect=dialect)
            except Exception:
                continue

            for path in _walk_lineage_paths(root_node):
                leaf = path[-1]
                src_tbl = leaf.source
                if not isinstance(src_tbl, exp.Table):
                    continue
                tbl_key = _physical_table_key(src_tbl)
                src_urn = urn_lookup.get(tbl_key) or urn_lookup.get(("", tbl_key[1], tbl_key[2])) or urn_lookup.get(("", "", tbl_key[2]))
                if not src_urn:
                    continue
                src_col = _extract_leaf_column_name(leaf, parser, dialect)
                if not src_col:
                    continue
                subtype = _classify_path(path)
                key = (src_urn, src_col, out_col)
                prev = direct_best.get(key)
                if prev is None or _SUBTYPE_RANK[subtype] > _SUBTYPE_RANK[prev[0]]:
                    direct_best[key] = (subtype, expr_hash)

        # INDIRECT edges (BL-5): single edge per (src_dataset_urn, src_col, target_dataset_urn, subtype) with to=None
        indirect_clauses: dict[tuple[str, str, str], list[str]] = {}
        for select_node in qualified.find_all(exp.Select):
            alias_map = _select_sources(select_node, cte_names, cte_env)
            projection_map: dict[str, exp.Expression] = {}
            for item in select_node.expressions:
                out_name = item.alias_or_name
                if not out_name or isinstance(item, exp.Star) or (isinstance(item, exp.Column) and isinstance(item.this, exp.Star)):
                    continue
                projection_map[out_name] = _canonicalize_ast(
                    item,
                    alias_map,
                    cte_env,
                    known_cols_by_table=known_cols_by_table,
                )

            clauses: list[tuple[exp.Expression | None, str, dict[str, exp.Expression] | None]] = [
                (select_node.args.get("where"), "FILTER", None),
                (select_node.args.get("group"), "GROUP_BY", None),
                (select_node.args.get("order"), "SORT", projection_map),
            ]
            for join_clause in select_node.args.get("joins") or ():
                clauses.append((join_clause.args.get("on"), "JOIN", None))
            for win in _walk_without_nested_select(select_node):
                if isinstance(win, exp.Window):
                    clauses.append((win, "WINDOW", None))

            for clause_expr, subtype, proj_map in clauses:
                if clause_expr is None:
                    continue
                canonical_clause = _canonicalize_ast(
                    clause_expr,
                    alias_map,
                    cte_env,
                    projection_map=proj_map,
                    known_cols_by_table=known_cols_by_table,
                )
                clause_sql = _strip_comments_and_quotes(canonical_clause).sql(dialect=dialect)
                for tbl_key, src_col in _physical_columns_in_canonical(canonical_clause):
                    src_urn = urn_lookup.get(tbl_key) or urn_lookup.get(("", tbl_key[1], tbl_key[2])) or urn_lookup.get(("", "", tbl_key[2]))
                    if not src_urn:
                        continue
                    indirect_clauses.setdefault((src_urn, src_col, subtype), []).append(clause_sql)

        elements_by_source: dict[str, list[dict]] = {}
        for (src_urn, src_col, out_col), (subtype, expr_hash) in sorted(direct_best.items()):
            elements_by_source.setdefault(src_urn, []).append(
                {
                    "from": src_col,
                    "to": out_col,
                    "class": "DIRECT",
                    "subtype": subtype,
                    "exprHash": expr_hash,
                }
            )

        for (src_urn, src_col, subtype), clause_sqls in sorted(indirect_clauses.items()):
            combined = " | ".join(sorted(set(clause_sqls)))
            ind_hash = "sha256:" + hashlib.sha256(combined.encode("utf-8")).hexdigest()
            elements_by_source.setdefault(src_urn, []).append(
                {
                    "from": src_col,
                    "to": None,
                    "class": "INDIRECT",
                    "subtype": subtype,
                    "exprHash": ind_hash,
                }
            )

        for src_urn in elements_by_source:
            elements_by_source[src_urn].sort(
                key=lambda el: (el["class"], el["subtype"], el["from"] or "", el["to"] or "", el.get("exprHash", ""))
            )

        opaque_reason: str | None = None
        partial_opaque_reason: str | None = None
        if not elements_by_source:
            has_physical_table = any(not _is_cte_ref(t, cte_names) for t in qualified.find_all(exp.Table))
            opaque_reason = "DYNAMIC_SQL" if (has_unexpanded_star or model.refs or model.sources or has_physical_table) else "OTHER"
        elif has_unexpanded_star:
            partial_opaque_reason = "DYNAMIC_SQL"

        results.append(
            ModelLineageResult(
                model=model,
                output_columns=out_cols,
                elements_by_source=elements_by_source,
                opaque_reason=opaque_reason,
                partial_opaque_reason=partial_opaque_reason,
            )
        )

    return results
