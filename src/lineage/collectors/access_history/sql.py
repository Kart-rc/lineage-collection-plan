"""Multi-dialect silent SQLGlot parser, literal/parameter stripper, and access/derivation extractor (WP-26).

Security & privacy invariant (XC-1):
- Dialect parsers override ``_warn_unsupported`` as a no-op so SQLGlot never logs raw SQL.
- Parsing uses ``ErrorLevel.IMMEDIATE`` with ``error_message_context=0``.
- Exceptions are caught and counted without formatting, logging, or returning raw SQL text.
- All literals, booleans, nulls, parameters, placeholders, comments, and Postgres ``@pN`` bind
  nodes are stripped before any ``exprHash`` calculation or metadata inspection.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
import hashlib
import re
from typing import Iterable

from sqlglot import TokenType, exp
from sqlglot.dialects.databricks import Databricks
from sqlglot.dialects.postgres import Postgres
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ErrorLevel

_AT_VAR_RE = re.compile(r"@[A-Za-z0-9_]+")
_AGG_NODE_TYPES = (exp.AggFunc,)
_STRIP_LITERAL_TYPES = (
    exp.Literal,
    exp.RawString,
    exp.BitString,
    exp.HexString,
    exp.ByteString,
    exp.National,
    exp.UnicodeString,
    exp.Boolean,
    exp.Null,
    exp.Parameter,
    exp.Placeholder,
)


def _unwrap_postfix_bind_column(node: exp.Expression | None) -> exp.Column | None:
    """Return the innermost unquoted, unqualified Column under postfix Cast/Bracket wrappers."""
    cur = node
    while isinstance(cur, (exp.Cast, exp.Bracket)):
        cur = cur.this
    if (
        isinstance(cur, exp.Column)
        and not cur.table
        and isinstance(cur.this, exp.Identifier)
        and not cur.this.quoted
    ):
        return cur
    return None


class _MetadataPostgresParser(Postgres.Parser):
    def _warn_unsupported(self) -> None:
        """Silence SQLGlot's unsupported-syntax logger without altering global logger state."""

    def _parse_at_sign_bind_or_abs(self) -> exp.Expression | None:
        inner = self._parse_unary()
        col = _unwrap_postfix_bind_column(inner)
        if col is not None:
            if col is inner:
                return exp.Placeholder()
            if col.parent is not None:
                col.parent.set("this", exp.Placeholder())
            return inner
        return exp.Abs(this=inner)

    UNARY_PARSERS = {
        **Postgres.Parser.UNARY_PARSERS,
        TokenType.AT_SIGN: _parse_at_sign_bind_or_abs,
    }


class _MetadataSnowflakeParser(Snowflake.Parser):
    def _warn_unsupported(self) -> None:
        """Silence SQLGlot's unsupported-syntax logger without altering global logger state."""


class _MetadataDatabricksParser(Databricks.Parser):
    def _warn_unsupported(self) -> None:
        """Silence SQLGlot's unsupported-syntax logger without altering global logger state."""


_DIALECTS = {
    "postgres": (Postgres, _MetadataPostgresParser),
    "postgresql": (Postgres, _MetadataPostgresParser),
    "snowflake": (Snowflake, _MetadataSnowflakeParser),
    "databricks": (Databricks, _MetadataDatabricksParser),
}


@dataclass(frozen=True)
class SqlTableAccess:
    verb: str  # "READS" or "WRITES"
    table: str
    columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class SqlDerivation:
    from_table: str
    from_column: str | None
    to_table: str
    to_column: str | None
    dep_class: str  # "DIRECT" or "INDIRECT"
    subtype: str
    expr_hash: str | None = None


@dataclass
class SqlExtractionResult:
    accesses: list[SqlTableAccess] = field(default_factory=list)
    derivations: list[SqlDerivation] = field(default_factory=list)
    expr_hashes: list[str] = field(default_factory=list)
    unsupported_commands: int = 0
    parse_failures: int = 0


def _resolve_dialect(dialect: str):
    key = (dialect or "postgres").strip().lower()
    if key not in _DIALECTS:
        raise ValueError(f"Unsupported SQL dialect: {key}")
    dialect_cls, parser_cls = _DIALECTS[key]
    instance = dialect_cls()
    parser = parser_cls(
        dialect=instance,
        error_level=ErrorLevel.IMMEDIATE,
        error_message_context=0,
    )
    return instance, parser


def _is_postgres_bind_abs(node: exp.Expression) -> bool:
    return (
        isinstance(node, exp.Abs)
        and not node.meta
        and _unwrap_postfix_bind_column(node.this) is not None
    )


def strip_literals_and_params(ast: exp.Expression) -> exp.Expression:
    """Return a copy of ``ast`` with all literals, parameters, bind nodes, and comments stripped."""

    def _transform(node: exp.Expression) -> exp.Expression:
        node.comments = None
        if isinstance(node, _STRIP_LITERAL_TYPES):
            if isinstance(node.parent, exp.DataTypeParam):
                return node
            return exp.Placeholder()
        if isinstance(node, exp.Var) and isinstance(node.this, str) and (
            _AT_VAR_RE.fullmatch(node.this) or node.this.startswith("@")
        ):
            return exp.Placeholder()
        if _is_postgres_bind_abs(node):
            col = _unwrap_postfix_bind_column(node.this)
            if col is node.this:
                return exp.Placeholder()
            if col is not None and col.parent is not None:
                col.parent.set("this", exp.Placeholder())
                return node.this.transform(_transform, copy=False)
            return exp.Placeholder()
        return node

    return ast.transform(_transform, copy=True)


def hash_stripped_ast(node: exp.Expression, *, dialect: str = "postgres") -> str:
    """Compute ``sha256:...`` strictly on a literal/parameter-stripped copy of ``node``."""
    dialect_instance, _ = _resolve_dialect(dialect)
    stripped = strip_literals_and_params(node)
    normalized_sql = stripped.sql(dialect=dialect_instance)
    digest = hashlib.sha256(normalized_sql.encode("utf-8")).hexdigest()[:16]
    return f"sha256:{digest}"


def _table_name(table: exp.Expression | None) -> str | None:
    if not isinstance(table, exp.Table) or not table.name:
        return None
    parts = [part for part in (table.catalog, table.db, table.name) if part]
    return ".".join(parts) if parts else None


def _is_cte_ref(table: exp.Expression | None, cte_names: set[str]) -> bool:
    return (
        isinstance(table, exp.Table)
        and not table.catalog
        and not table.db
        and table.name in cte_names
    )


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


def _select_sources(select_node: exp.Select, cte_names: set[str]) -> tuple[dict[str, str], set[str], set[str]]:
    """Return (alias->physical_table, cte_aliases_in_scope, subquery_aliases_in_scope)."""
    alias_to_table: dict[str, str] = {}
    cte_aliases: set[str] = set()
    subquery_aliases: set[str] = set()

    candidates: list[exp.Expression] = []
    from_clause = select_node.args.get("from_")
    if from_clause is not None and from_clause.this is not None:
        candidates.append(from_clause.this)
    for join_clause in select_node.args.get("joins") or ():
        if join_clause.this is not None:
            candidates.append(join_clause.this)

    for source in candidates:
        if isinstance(source, exp.Table):
            alias = source.alias_or_name
            if _is_cte_ref(source, cte_names):
                if alias:
                    cte_aliases.add(alias)
            else:
                name = _table_name(source)
                if name:
                    alias_to_table[alias or name] = name
        elif isinstance(source, exp.Subquery):
            alias = source.alias_or_name
            if alias:
                subquery_aliases.add(alias)

    return alias_to_table, cte_aliases, subquery_aliases


def _top_level_selects(expr: exp.Expression | None) -> list[exp.Select]:
    if isinstance(expr, exp.Select):
        return [expr]
    if isinstance(expr, (exp.Union, exp.Except, exp.Intersect)):
        return [*_top_level_selects(expr.this), *_top_level_selects(expr.expression)]
    if isinstance(expr, exp.Subquery):
        return _top_level_selects(expr.this)
    return []


def _find_with_clause(st: exp.Expression) -> exp.With | None:
    with_node = st.args.get("with_")
    if isinstance(with_node, exp.With):
        return with_node
    expr = getattr(st, "expression", None)
    if isinstance(expr, exp.Query):
        with_node = expr.args.get("with_")
        if isinstance(with_node, exp.With):
            return with_node
        if isinstance(expr, exp.Subquery) and isinstance(expr.this, exp.Query):
            with_node = expr.this.args.get("with_")
            if isinstance(with_node, exp.With):
                return with_node
    return None


def _collect_cte_columns(with_clause: exp.With | None, cte_names: set[str]) -> dict[str, dict[str, set[tuple[str, str]]]]:
    """Map cte_name -> {output_col -> {(physical_table, physical_col), ...}}."""
    cte_lineage: dict[str, dict[str, set[tuple[str, str]]]] = {}
    if not isinstance(with_clause, exp.With):
        return cte_lineage

    for cte in with_clause.expressions:
        if not isinstance(cte, exp.CTE) or not cte.alias_or_name:
            continue
        cte_name = cte.alias_or_name
        mapping: dict[str, set[tuple[str, str]]] = {}
        alias_node = cte.args.get("alias")
        explicit_cols = [
            col.name for col in (alias_node.columns if alias_node else ()) if getattr(col, "name", None)
        ]
        selects = _top_level_selects(cte.this)
        first_cols: list[str | None] = []
        for branch_idx, sel in enumerate(selects):
            col_map = _select_output_lineage(sel, cte_names, cte_lineage)
            if branch_idx == 0:
                first_cols = [out_col for out_col, _srcs, _expr, _sub in col_map]
            for col_idx, (out_col, srcs, _expr, _sub) in enumerate(col_map):
                target_col = (
                    explicit_cols[col_idx]
                    if col_idx < len(explicit_cols)
                    else (first_cols[col_idx] if col_idx < len(first_cols) and first_cols[col_idx] else out_col)
                )
                if target_col:
                    mapping.setdefault(target_col, set()).update(srcs)
        cte_lineage[cte_name] = mapping
    return cte_lineage


def _expression_source_columns(
    expr: exp.Expression,
    alias_to_table: dict[str, str],
    cte_aliases: set[str],
    subquery_aliases: set[str],
    cte_lineage: dict[str, dict[str, set[tuple[str, str]]]],
    from_cte_map: dict[str, str],
) -> set[tuple[str, str]]:
    """Resolve physical (table, column) references inside an expression within a Select."""
    found: set[tuple[str, str]] = set()
    single_physical = (
        next(iter(alias_to_table.values()))
        if len(alias_to_table) == 1 and not cte_aliases and not subquery_aliases
        else None
    )
    single_cte = (
        next(iter(from_cte_map.values()))
        if len(from_cte_map) == 1 and not alias_to_table and not subquery_aliases
        else None
    )

    for node in _walk_without_nested_select(expr):
        if not isinstance(node, exp.Column):
            continue
        if isinstance(node.this, exp.Star) or not node.name or node.name == "*":
            continue
        qualifier = node.table
        if qualifier:
            if qualifier in alias_to_table:
                found.add((alias_to_table[qualifier], node.name))
            elif qualifier in from_cte_map:
                cte_name = from_cte_map[qualifier]
                found.update(cte_lineage.get(cte_name, {}).get(node.name, ()))
        else:
            if single_physical is not None:
                found.add((single_physical, node.name))
            elif single_cte is not None:
                found.update(cte_lineage.get(single_cte, {}).get(node.name, ()))
    return found


def _select_cte_alias_map(select_node: exp.Select, cte_names: set[str]) -> dict[str, str]:
    """Map alias -> cte_name for CTE references in ``select_node``."""
    out: dict[str, str] = {}
    candidates: list[exp.Expression] = []
    from_clause = select_node.args.get("from_")
    if from_clause is not None and from_clause.this is not None:
        candidates.append(from_clause.this)
    for join_clause in select_node.args.get("joins") or ():
        if join_clause.this is not None:
            candidates.append(join_clause.this)
    for source in candidates:
        if isinstance(source, exp.Table) and _is_cte_ref(source, cte_names):
            out[source.alias_or_name or source.name] = source.name
    return out


def _classify_select_expr(expr: exp.Expression) -> str:
    unwrapped = expr.this if isinstance(expr, exp.Alias) else expr
    if isinstance(unwrapped, exp.Column):
        return "IDENTITY"
    if unwrapped.find(*_AGG_NODE_TYPES) is not None:
        return "AGGREGATION"
    return "TRANSFORMATION"


def _select_output_lineage(
    select_node: exp.Select,
    cte_names: set[str],
    cte_lineage: dict[str, dict[str, set[tuple[str, str]]]],
) -> list[tuple[str | None, set[tuple[str, str]], exp.Expression, str]]:
    """Return [(output_col_name, {(src_table, src_col)}, expr_node, subtype)]."""
    alias_to_table, cte_aliases, subquery_aliases = _select_sources(select_node, cte_names)
    from_cte_map = _select_cte_alias_map(select_node, cte_names)
    results: list[tuple[str | None, set[tuple[str, str]], exp.Expression, str]] = []
    for item in select_node.expressions:
        if isinstance(item, exp.Star) or (isinstance(item, exp.Column) and isinstance(item.this, exp.Star)):
            continue
        out_name = item.alias_or_name or None
        srcs = _expression_source_columns(
            item,
            alias_to_table,
            cte_aliases,
            subquery_aliases,
            cte_lineage,
            from_cte_map,
        )
        subtype = _classify_select_expr(item)
        results.append((out_name, srcs, item, subtype))
    return results


def _resolve_qualified_in_enclosing_selects(
    qualifier: str,
    select_node: exp.Select,
    cte_names: set[str],
) -> tuple[bool, str | None]:
    """Walk enclosing Select scopes from innermost outward to resolve ``qualifier``.

    Returns ``(bound, physical_table)`` where ``bound=True`` means a Select scope
    between ``select_node`` and the root query/CTE boundary binds ``qualifier``
    (as a physical table, CTE alias, or subquery alias), shadowing outer scopes.
    """
    cur: exp.Expression | None = select_node
    while cur is not None:
        if isinstance(cur, (exp.CTE, exp.With)):
            break
        if isinstance(cur, exp.Select):
            phys, ctes, subqs = _select_sources(cur, cte_names)
            if qualifier in phys:
                return True, phys[qualifier]
            if qualifier in ctes or qualifier in subqs:
                return True, None
        cur = cur.parent
    return False, None


def _collect_reads_from_query(
    root: exp.Expression,
    cte_names: set[str],
    table_cols: dict[str, set[str]],
) -> None:
    """Collect physical READS (table -> columns) across all Select scopes under ``root``."""
    for select_node in root.find_all(exp.Select):
        alias_to_table, cte_aliases, subquery_aliases = _select_sources(select_node, cte_names)
        for physical in alias_to_table.values():
            table_cols.setdefault(physical, set())

        # Output aliases that differ from bare column projections should not be treated as source columns
        non_bare_aliases: set[str] = set()
        for expr in select_node.expressions:
            if isinstance(expr, exp.Alias) and expr.alias:
                if not (isinstance(expr.this, exp.Column) and expr.this.name == expr.alias):
                    non_bare_aliases.add(expr.alias)

        single_physical = (
            next(iter(alias_to_table.values()))
            if len(alias_to_table) == 1 and not cte_aliases and not subquery_aliases
            else None
        )

        for node in _walk_without_nested_select(select_node):
            if not isinstance(node, exp.Column):
                continue
            if isinstance(node.this, exp.Star) or not node.name or node.name == "*":
                continue
            qualifier = node.table
            if qualifier:
                if qualifier in alias_to_table:
                    table_cols[alias_to_table[qualifier]].add(node.name)
                else:
                    bound, resolved_tbl = _resolve_qualified_in_enclosing_selects(
                        qualifier, select_node, cte_names
                    )
                    if bound and resolved_tbl is not None:
                        table_cols[resolved_tbl].add(node.name)
            elif single_physical is not None and node.name not in non_bare_aliases:
                table_cols[single_physical].add(node.name)


def _collect_indirect_derivations(
    query_root: exp.Expression,
    target_table: str,
    cte_names: set[str],
    cte_lineage: dict[str, dict[str, set[tuple[str, str]]]],
    dialect: str,
) -> list[SqlDerivation]:
    """Extract INDIRECT derivations (FILTER, JOIN, GROUP_BY, SORT, WINDOW, CONDITIONAL)."""
    out: list[SqlDerivation] = []
    seen: set[tuple[str, str | None, str, str]] = set()

    for select_node in query_root.find_all(exp.Select):
        alias_to_table, cte_aliases, subquery_aliases = _select_sources(select_node, cte_names)
        from_cte_map = _select_cte_alias_map(select_node, cte_names)

        def add_clause(clause: exp.Expression | None, subtype: str) -> None:
            if clause is None:
                return
            srcs = _expression_source_columns(
                clause, alias_to_table, cte_aliases, subquery_aliases, cte_lineage, from_cte_map
            )
            if not srcs:
                return
            expr_hash = hash_stripped_ast(clause, dialect=dialect)
            for src_table, src_col in sorted(srcs):
                key = (src_table, src_col, target_table, subtype)
                if key not in seen:
                    seen.add(key)
                    out.append(
                        SqlDerivation(
                            from_table=src_table,
                            from_column=src_col,
                            to_table=target_table,
                            to_column=None,
                            dep_class="INDIRECT",
                            subtype=subtype,
                            expr_hash=expr_hash,
                        )
                    )

        add_clause(select_node.args.get("where"), "FILTER")
        for join_clause in select_node.args.get("joins") or ():
            add_clause(join_clause.args.get("on"), "JOIN")
        add_clause(select_node.args.get("group"), "GROUP_BY")
        add_clause(select_node.args.get("order"), "SORT")
        for win in select_node.find_all(exp.Window):
            add_clause(win, "WINDOW")
        for cond in select_node.find_all(exp.Case, exp.If):
            add_clause(cond, "CONDITIONAL")

    return out


def _first_select(expr: exp.Expression | None) -> exp.Select | None:
    if isinstance(expr, exp.Select):
        return expr
    if isinstance(expr, exp.Union):
        return _first_select(expr.this)
    if isinstance(expr, exp.Subquery):
        return _first_select(expr.this)
    return None


def _all_cte_names(node: exp.Expression) -> set[str]:
    return {cte.alias_or_name for cte in node.find_all(exp.CTE) if cte.alias_or_name}


def extract_sql_access(
    text: str,
    dialect: str = "postgres",
    *,
    diagnostics: Counter | None = None,
) -> SqlExtractionResult:
    """Parse ``text`` silently under ``dialect`` and extract metadata-only table/column accesses.

    Fixes all 3 gaps in ``service_edges._sql_access``:
    1. Postgres ``@pN`` bind params never leak as columns.
    2. ``INSERT ... SELECT`` and CTEs emit both ``WRITES`` and ``READS`` (plus ``DERIVES``).
    3. ``CREATE TABLE/VIEW ... AS SELECT`` emits ``WRITES`` for target and ``READS`` for sources,
       without leaking CTE aliases as physical tables.
    """
    result = SqlExtractionResult()
    if not isinstance(text, str) or not text.strip():
        return result

    try:
        dialect_instance, parser = _resolve_dialect(dialect)
        raw_statements = parser.parse(dialect_instance.tokenize(text), text)
    except Exception:
        result.parse_failures += 1
        if diagnostics is not None:
            diagnostics["sql_parse_failures"] += 1
        return result

    write_cols: dict[str, set[str]] = {}
    read_cols: dict[str, set[str]] = {}
    derivations: list[SqlDerivation] = []
    seen_expr_hashes: set[str] = set()

    for raw_stmt in raw_statements:
        if raw_stmt is None:
            continue
        if isinstance(raw_stmt, exp.Command):
            result.unsupported_commands += 1
            if diagnostics is not None:
                diagnostics["unsupported_sql_statements"] += 1
            continue

        try:
            st = strip_literals_and_params(raw_stmt)
            stmt_hash = hash_stripped_ast(st, dialect=dialect)
            seen_expr_hashes.add(stmt_hash)
            cte_names = _all_cte_names(st)
            with_node = _find_with_clause(st)
            cte_lineage = _collect_cte_columns(with_node, cte_names)
            seen_derivations: set[tuple] = set()

            if isinstance(st, exp.Insert):
                schema = st.this if isinstance(st.this, exp.Schema) else None
                target_exp = schema.this if schema else st.this
                target_table = _table_name(target_exp)
                target_cols = (
                    [c.name for c in schema.expressions if getattr(c, "name", None)]
                    if schema
                    else []
                )
                if target_table:
                    write_cols.setdefault(target_table, set()).update(target_cols)

                body = st.expression
                if body is not None and not isinstance(body, exp.Values):
                    _collect_reads_from_query(st, cte_names, read_cols)
                    if target_table:
                        selects = _top_level_selects(body)
                        first_cols: list[str | None] = []
                        for branch_idx, sel in enumerate(selects):
                            out_lineage = _select_output_lineage(sel, cte_names, cte_lineage)
                            if branch_idx == 0:
                                first_cols = [out_name for out_name, _srcs, _expr, _sub in out_lineage]
                            for idx, (out_name, srcs, expr_node, subtype) in enumerate(out_lineage):
                                dest_col = (
                                    target_cols[idx]
                                    if idx < len(target_cols)
                                    else (first_cols[idx] if idx < len(first_cols) and first_cols[idx] else out_name)
                                )
                                if not dest_col:
                                    continue
                                expr_hash = hash_stripped_ast(expr_node, dialect=dialect)
                                seen_expr_hashes.add(expr_hash)
                                for src_table, src_col in sorted(srcs):
                                    dkey = (src_table, src_col, target_table, dest_col, "DIRECT", subtype, expr_hash)
                                    if dkey not in seen_derivations:
                                        seen_derivations.add(dkey)
                                        derivations.append(
                                            SqlDerivation(
                                                from_table=src_table,
                                                from_column=src_col,
                                                to_table=target_table,
                                                to_column=dest_col,
                                                dep_class="DIRECT",
                                                subtype=subtype,
                                                expr_hash=expr_hash,
                                            )
                                        )
                        if selects:
                            derivations.extend(
                                _collect_indirect_derivations(st, target_table, cte_names, cte_lineage, dialect)
                            )

            elif isinstance(st, exp.Create):
                schema = st.this if isinstance(st.this, exp.Schema) else None
                target_exp = schema.this if schema else st.this
                target_table = _table_name(target_exp)
                declared_cols = (
                    [c.name for c in schema.expressions if getattr(c, "name", None)]
                    if schema
                    else []
                )
                body = st.expression
                if target_table:
                    write_cols.setdefault(target_table, set()).update(declared_cols)
                if body is not None and not isinstance(body, exp.Values):
                    _collect_reads_from_query(body, cte_names, read_cols)
                    if target_table:
                        selects = _top_level_selects(body)
                        first_cols = []
                        for branch_idx, sel in enumerate(selects):
                            out_lineage = _select_output_lineage(sel, cte_names, cte_lineage)
                            if branch_idx == 0:
                                first_cols = [out_name for out_name, _srcs, _expr, _sub in out_lineage]
                            for idx, (out_name, srcs, expr_node, subtype) in enumerate(out_lineage):
                                dest_col = (
                                    declared_cols[idx]
                                    if idx < len(declared_cols)
                                    else (first_cols[idx] if idx < len(first_cols) and first_cols[idx] else out_name)
                                )
                                if not dest_col:
                                    continue
                                write_cols[target_table].add(dest_col)
                                expr_hash = hash_stripped_ast(expr_node, dialect=dialect)
                                seen_expr_hashes.add(expr_hash)
                                for src_table, src_col in sorted(srcs):
                                    dkey = (src_table, src_col, target_table, dest_col, "DIRECT", subtype, expr_hash)
                                    if dkey not in seen_derivations:
                                        seen_derivations.add(dkey)
                                        derivations.append(
                                            SqlDerivation(
                                                from_table=src_table,
                                                from_column=src_col,
                                                to_table=target_table,
                                                to_column=dest_col,
                                                dep_class="DIRECT",
                                                subtype=subtype,
                                                expr_hash=expr_hash,
                                            )
                                        )
                        derivations.extend(
                            _collect_indirect_derivations(body, target_table, cte_names, cte_lineage, dialect)
                        )

            elif isinstance(st, exp.Update):
                target_table = _table_name(st.this)
                if target_table:
                    assigned_cols = [
                        assignment.this.name
                        for assignment in st.expressions
                        if isinstance(assignment, exp.EQ)
                        and isinstance(assignment.this, exp.Column)
                        and assignment.this.name
                    ]
                    write_cols.setdefault(target_table, set()).update(assigned_cols)
                from_clause = st.args.get("from_")
                from_alias_to_table: dict[str, str] = {}
                for source_root in (from_clause, *(st.args.get("joins") or ())):
                    if source_root is None:
                        continue
                    for node in _walk_without_nested_select(source_root):
                        if isinstance(node, exp.Table):
                            name = _table_name(node)
                            if name and name != target_table and not _is_cte_ref(node, cte_names):
                                read_cols.setdefault(name, set())
                                from_alias_to_table[node.alias_or_name or name] = name
                if from_alias_to_table:
                    scan_roots: list[exp.Expression | None] = [
                        assignment.expression if isinstance(assignment, exp.EQ) else assignment
                        for assignment in st.expressions
                    ]
                    scan_roots.append(from_clause)
                    scan_roots.extend(st.args.get("joins") or ())
                    scan_roots.append(st.args.get("where"))
                    for scan_root in scan_roots:
                        for col in _walk_without_nested_select(scan_root):
                            if not isinstance(col, exp.Column):
                                continue
                            if isinstance(col.this, exp.Star) or not col.name or col.name == "*":
                                continue
                            if col.table and col.table in from_alias_to_table:
                                read_cols[from_alias_to_table[col.table]].add(col.name)
                for sub_sel in st.find_all(exp.Select):
                    _collect_reads_from_query(sub_sel, cte_names, read_cols)

            elif isinstance(st, exp.Delete):
                target_table = _table_name(st.this) or _table_name(st.find(exp.Table))
                if target_table:
                    write_cols.setdefault(target_table, set())
                for sub_sel in st.find_all(exp.Select):
                    _collect_reads_from_query(sub_sel, cte_names, read_cols)

            elif isinstance(st, exp.Merge):
                target_table = _table_name(st.this)
                using_node = st.args.get("using")
                src_alias_to_table: dict[str, str] = {}
                if target_table:
                    tgt_cols: set[str] = set()
                    for upd in st.find_all(exp.Update):
                        for eq in upd.expressions:
                            if isinstance(eq, exp.EQ) and isinstance(eq.this, exp.Column) and eq.this.name:
                                tgt_cols.add(eq.this.name)
                    for ins in st.find_all(exp.Insert):
                        if isinstance(ins.this, exp.Tuple):
                            for elem in ins.this.expressions:
                                if getattr(elem, "name", None):
                                    tgt_cols.add(elem.name)
                    write_cols.setdefault(target_table, set()).update(tgt_cols)
                if isinstance(using_node, exp.Table) and not _is_cte_ref(using_node, cte_names):
                    src_name = _table_name(using_node)
                    if src_name:
                        src_alias_to_table[using_node.alias_or_name or src_name] = src_name
                        read_cols.setdefault(src_name, set())
                        for col in _walk_without_nested_select(st):
                            if (
                                isinstance(col, exp.Column)
                                and col.table in src_alias_to_table
                                and col.name
                                and not isinstance(col.this, exp.Star)
                                and col.name != "*"
                            ):
                                read_cols[src_alias_to_table[col.table]].add(col.name)
                for sub_sel in st.find_all(exp.Select):
                    _collect_reads_from_query(sub_sel, cte_names, read_cols)
                    if src_alias_to_table:
                        for col in _walk_without_nested_select(sub_sel):
                            if (
                                isinstance(col, exp.Column)
                                and col.table in src_alias_to_table
                                and col.name
                                and not isinstance(col.this, exp.Star)
                                and col.name != "*"
                            ):
                                bound, _ = _resolve_qualified_in_enclosing_selects(
                                    col.table, sub_sel, cte_names
                                )
                                if not bound:
                                    read_cols[src_alias_to_table[col.table]].add(col.name)

            elif st.find(exp.Select) is not None:
                _collect_reads_from_query(st, cte_names, read_cols)

            else:
                result.unsupported_commands += 1
                if diagnostics is not None:
                    diagnostics["unsupported_sql_statements"] += 1
        except Exception:
            result.parse_failures += 1
            if diagnostics is not None:
                diagnostics["sql_parse_failures"] += 1

    for tbl, cols in sorted(write_cols.items()):
        result.accesses.append(SqlTableAccess("WRITES", tbl, tuple(sorted(cols))))
    for tbl, cols in sorted(read_cols.items()):
        result.accesses.append(SqlTableAccess("READS", tbl, tuple(sorted(cols))))
    result.derivations = derivations
    result.expr_hashes = sorted(seen_expr_hashes)
    return result
