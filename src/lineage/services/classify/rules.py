"""Change kind normalization and deterministic change-class rules (WP-32).

Requirements:
- IA-2: Canonical ElementChange.kind enum from openapi.yaml.
- IA-3: Deterministic classification (breaking, potentially_breaking, non_breaking, unknown).
  - Unchanged normalized SQL expression -> non_breaking (C8).
  - Unparsed / opaque unit -> unknown, treated as potentially_breaking (C9).
  - Protobuf package rename -> renamed, potentially_breaking, wire_compatible=True (C2).
"""
from __future__ import annotations

import hashlib
import re
from typing import Any, Iterable

from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel

from lineage.extractors.dbt_sql.project import _SilentPostgresParser
from lineage.extractors.dbt_sql.sql_lineage import (
    _build_cte_env,
    _canonicalize_ast,
    _hash_canonical_expr,
    _normalize_parens,
    _select_sources,
    _strip_comments_and_quotes,
    _topological_ctes,
)

CANONICAL_KINDS = frozenset(
    {
        "added",
        "removed",
        "renamed",
        "retyped",
        "nullability_changed",
        "logic_changed",
        "row_set_changed",
    }
)

CANONICAL_CLASSES = frozenset(
    {
        "breaking",
        "potentially_breaking",
        "non_breaking",
        "unknown",
    }
)

_KIND_ALIASES: dict[str, str] = {
    "added": "added",
    "add": "added",
    "new_consumer": "added",
    "removed": "removed",
    "remove": "removed",
    "retirement": "removed",
    "retired": "removed",
    "dropped": "removed",
    "renamed": "renamed",
    "rename": "renamed",
    "package_renamed": "renamed",
    "package_rename": "renamed",
    "schema_move": "renamed",
    "retyped": "retyped",
    "retype": "retyped",
    "type_changed": "retyped",
    "nullability_changed": "nullability_changed",
    "nullability": "nullability_changed",
    "logic_changed": "logic_changed",
    "sql_modified": "logic_changed",
    "expression_changed": "logic_changed",
    "rewrite_without_lineage_change": "logic_changed",
    "no_lineage_change": "logic_changed",
    "formatting_only": "logic_changed",
    "row_set_changed": "row_set_changed",
    "flag_change": "row_set_changed",
    "flag_gated_flow": "row_set_changed",
    "filter_changed": "row_set_changed",
}

_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{8,64}$")
_POSTGRES_DIALECT = Postgres()


def normalize_kind(kind: str | None) -> str:
    """Normalize extractor or replay change kinds to OpenAPI ElementChange.kind."""
    if not kind:
        return "logic_changed"
    cleaned = str(kind).strip().lower()
    if cleaned in _KIND_ALIASES:
        return _KIND_ALIASES[cleaned]
    if cleaned in CANONICAL_KINDS:
        return cleaned
    return "logic_changed"


def _is_sha256(value: Any) -> bool:
    return isinstance(value, str) and bool(_SHA256_RE.fullmatch(value.strip()))


def _normalize_join_modifier(join_clause: exp.Join) -> str:
    side = str(join_clause.side or "").strip().upper()
    kind = str(join_clause.kind or "").strip().upper()
    method = str(join_clause.method or "").strip().upper()
    if not side and kind in {"", "INNER"} and not method:
        return "INNER"
    if side in {"LEFT", "RIGHT", "FULL"} and kind in {"", "OUTER"} and not method:
        return side
    parts = [p for p in (method, side, kind) if p]
    return " ".join(parts) if parts else "INNER"


def _canon_table_or_source(
    source: exp.Expression | None,
    cte_names: set[str],
    cte_env: dict[str, dict[str, exp.Expression]],
    cte_sql_map: dict[str, str],
) -> str:
    if source is None:
        return ""
    if isinstance(source, exp.Table):
        if not source.catalog and not source.db and source.name in cte_names:
            return f"CTE({cte_sql_map.get(source.name, source.name)})"
        return ".".join(p for p in (source.catalog or "", source.db or "", source.name or "") if p)
    if isinstance(source, exp.Subquery):
        inner = _canon_query_node(source.this, cte_names, cte_env, cte_sql_map)
        tail = _canon_query_tail(source, {}, cte_env, None)
        return f"SUBQUERY({inner}{tail})"
    return _strip_comments_and_quotes(_normalize_parens(source)).sql(dialect=_POSTGRES_DIALECT)


def _canon_query_tail(
    node: exp.Expression,
    alias_map: dict[str, tuple[str, object]],
    cte_env: dict[str, dict[str, exp.Expression]],
    projection_map: dict[str, exp.Expression] | None,
) -> str:
    tail_parts: list[str] = []
    for clause_name in ("order", "limit", "offset"):
        clause = node.args.get(clause_name)
        if clause is not None:
            canon_clause = _canonicalize_ast(
                clause,
                alias_map,
                cte_env,
                projection_map=projection_map if clause_name == "order" else None,
            )
            tail_parts.append(
                f"{clause_name.upper()}:{_strip_comments_and_quotes(canon_clause).sql(dialect=_POSTGRES_DIALECT)}"
            )
    return (" " + " ".join(tail_parts)) if tail_parts else ""


def _canon_select_node(
    sel: exp.Select,
    cte_names: set[str],
    cte_env: dict[str, dict[str, exp.Expression]],
    cte_sql_map: dict[str, str],
) -> str:
    dialect = _POSTGRES_DIALECT
    alias_map = _select_sources(sel, cte_names, cte_env)
    proj_sqls: list[str] = []
    proj_map: dict[str, exp.Expression] = {}
    for item in sel.expressions:
        out_name = item.alias_or_name
        if isinstance(item, exp.Column) and isinstance(item.this, exp.Star):
            qualifier = item.table
            if qualifier and qualifier in alias_map:
                kind_src, val_src = alias_map[qualifier]
                if kind_src == "table":
                    cat, db, tbl = val_src  # type: ignore[misc]
                    tbl_ref = ".".join(p for p in (cat, db, tbl) if p)
                    proj_sqls.append(f"{tbl_ref}.*")
                    continue
                if kind_src == "cte":
                    proj_sqls.append(f"CTE({cte_sql_map.get(str(val_src), str(val_src))}).*")
                    continue
        canon = _canonicalize_ast(item, alias_map, cte_env)
        if (
            out_name
            and not isinstance(item, exp.Star)
            and not (isinstance(item, exp.Column) and isinstance(item.this, exp.Star))
        ):
            proj_map[out_name] = canon
            proj_sqls.append(f"{_strip_comments_and_quotes(canon).sql(dialect=dialect)} AS {out_name}")
        else:
            proj_sqls.append(_strip_comments_and_quotes(canon).sql(dialect=dialect))

    distinct_node = sel.args.get("distinct")
    distinct_prefix = ""
    if distinct_node is not None:
        canon_distinct = _canonicalize_ast(distinct_node, alias_map, cte_env)
        distinct_prefix = _strip_comments_and_quotes(canon_distinct).sql(dialect=dialect) + " "

    from_clause = sel.args.get("from_")
    from_sql = _canon_table_or_source(
        from_clause.this if from_clause is not None else None,
        cte_names,
        cte_env,
        cte_sql_map,
    )

    clause_sqls: list[str] = []
    for join_clause in sel.args.get("joins") or ():
        join_mod = _normalize_join_modifier(join_clause)
        join_target = _canon_table_or_source(join_clause.this, cte_names, cte_env, cte_sql_map)
        join_bits = [f"JOIN[{join_mod}]:{join_target}"]
        using_cols = join_clause.args.get("using")
        if using_cols:
            using_sql = ",".join(
                _strip_comments_and_quotes(_normalize_parens(c)).sql(dialect=dialect)
                for c in using_cols
            )
            join_bits.append(f"USING({using_sql})")
        on_expr = join_clause.args.get("on")
        if on_expr is not None:
            canon_on = _canonicalize_ast(on_expr, alias_map, cte_env)
            join_bits.append(f"ON:{_strip_comments_and_quotes(canon_on).sql(dialect=dialect)}")
        clause_sqls.append(" ".join(join_bits))

    for clause_name in ("where", "group", "having", "qualify", "order", "limit", "offset"):
        clause = sel.args.get(clause_name)
        if clause is not None:
            canon_clause = _canonicalize_ast(
                clause,
                alias_map,
                cte_env,
                projection_map=proj_map if clause_name == "order" else None,
            )
            clause_sqls.append(f"{clause_name.upper()}:{_strip_comments_and_quotes(canon_clause).sql(dialect=dialect)}")

    return (
        f"SELECT {distinct_prefix}"
        + ", ".join(proj_sqls)
        + (f" FROM {from_sql}" if from_sql else "")
        + (" " + " ".join(clause_sqls) if clause_sqls else "")
    )


def _canon_query_node(
    node: exp.Expression,
    cte_names: set[str],
    cte_env: dict[str, dict[str, exp.Expression]],
    cte_sql_map: dict[str, str],
) -> str:
    if isinstance(node, exp.Subquery):
        inner = _canon_query_node(node.this, cte_names, cte_env, cte_sql_map)
        tail = _canon_query_tail(node, {}, cte_env, None)
        return f"({inner}){tail}" if tail else inner
    if isinstance(node, exp.SetOperation):
        op_name = type(node).__name__.upper()
        is_distinct = bool(node.args.get("distinct"))
        op_tag = op_name if is_distinct else f"{op_name} ALL"
        left_sql = _canon_query_node(node.this, cte_names, cte_env, cte_sql_map)
        right_sql = _canon_query_node(node.expression, cte_names, cte_env, cte_sql_map)
        tail = _canon_query_tail(node, {}, cte_env, None)
        return f"[{left_sql}] {op_tag} [{right_sql}]{tail}"
    if isinstance(node, exp.Select):
        return _canon_select_node(node, cte_names, cte_env, cte_sql_map)
    cleaned = _strip_comments_and_quotes(_normalize_parens(node))
    return cleaned.sql(dialect=_POSTGRES_DIALECT)


def _canonicalize_select_statement(stmt: exp.Expression) -> str:
    """Canonicalize a parsed SQL query, inlining CTEs and normalizing table aliases."""
    dialect = _POSTGRES_DIALECT
    top_select = stmt if isinstance(stmt, exp.Select) else stmt.find(exp.Select)
    if top_select is None:
        cleaned = _strip_comments_and_quotes(_normalize_parens(stmt))
        return cleaned.sql(dialect=dialect)

    cte_names, cte_env = _build_cte_env(stmt)
    cte_sql_map: dict[str, str] = {}
    for cte in _topological_ctes(stmt.args.get("with_")):
        cte_name = cte.alias_or_name
        cte_sql_map[cte_name] = "__RECURSIVE_CTE__"
        cte_sql_map[cte_name] = _canon_query_node(cte.this, cte_names, cte_env, cte_sql_map)

    return _canon_query_node(stmt, cte_names, cte_env, cte_sql_map)


def hash_sql_expr(expr_or_hash: str | None) -> str | None:
    """Return a canonical sha256: digest for a SQL expression/query, or None if unparseable.

    Accepts already-computed ``sha256:...`` hashes directly.
    """
    if expr_or_hash is None:
        return None
    text = str(expr_or_hash).strip()
    if not text:
        return None
    if _is_sha256(text):
        return text

    parser = _SilentPostgresParser(
        dialect=_POSTGRES_DIALECT,
        error_level=ErrorLevel.IMMEDIATE,
        error_message_context=0,
    )
    try:
        tokens = _POSTGRES_DIALECT.tokenize(text)
        parsed = parser.parse(tokens, text)
        nodes = [n for n in parsed if n is not None]
        if len(nodes) != 1 or isinstance(nodes[0], exp.Command):
            return None
        node = nodes[0]
        if isinstance(node, (exp.Select, exp.Query)) or node.find(exp.Select) is not None:
            rendered = _canonicalize_select_statement(node)
            return "sha256:" + hashlib.sha256(rendered.encode("utf-8")).hexdigest()
        normalized = _normalize_parens(_strip_comments_and_quotes(node))
        return _hash_canonical_expr(normalized, _POSTGRES_DIALECT)
    except Exception:
        return None


def _is_tightening_nullability(from_val: str | None, to_val: str | None) -> bool:
    f_norm = (from_val or "").strip().lower()
    t_norm = (to_val or "").strip().lower()
    if f_norm in {"nullable", "null", "optional", "true"} and t_norm in {"not_null", "non_null", "required", "false"}:
        return True
    return False


def classify_change(diff_payload: dict[str, Any]) -> dict[str, Any]:
    """Classify a single element/dataset diff payload per IA-2 and IA-3."""
    if not isinstance(diff_payload, dict):
        raise TypeError("diff_payload must be a dict")

    elements = diff_payload.get("elements") or ()
    element = diff_payload.get("element") or (elements[0] if elements else "")
    element = str(element)

    raw_kind = str(diff_payload.get("kind") or "logic_changed").strip()
    raw_kind_lower = raw_kind.lower()
    kind = normalize_kind(raw_kind)

    from_raw = diff_payload.get("from")
    to_raw = diff_payload.get("to")
    from_val: str | None = None if from_raw is None else str(from_raw)
    to_val: str | None = None if to_raw is None else str(to_raw)

    old_expr = diff_payload.get("old_expr")
    new_expr = diff_payload.get("new_expr")

    is_opaque = bool(diff_payload.get("opaque")) or bool(diff_payload.get("opaque_reason"))
    wire_compatible = diff_payload.get("wire_compatible")
    build_breaking = diff_payload.get("build_breaking")
    reason = str(diff_payload.get("reason") or "")

    change_class: str
    effective_class: str
    gate_hint: str

    if is_opaque:
        change_class = "unknown"
        effective_class = "potentially_breaking"
        gate_hint = "warn"
        if not reason:
            opaque_reason = diff_payload.get("opaque_reason") or "unparsed unit"
            reason = f"change in unparsed/opaque unit ({opaque_reason}); treated as potentially_breaking"
    elif old_expr is not None or new_expr is not None:
        if old_expr is None or new_expr is None:
            change_class = "unknown"
            effective_class = "potentially_breaking"
            gate_hint = "warn"
            if not reason:
                reason = "missing expression side for SQL comparison; treated as potentially_breaking"
        else:
            old_hash = hash_sql_expr(str(old_expr))
            new_hash = hash_sql_expr(str(new_expr))
            if old_hash is None or new_hash is None:
                change_class = "unknown"
                effective_class = "potentially_breaking"
                gate_hint = "warn"
                if not reason:
                    reason = "SQL expression could not be parsed; treated as potentially_breaking"
            elif old_hash == new_hash:
                change_class = "non_breaking"
                effective_class = "non_breaking"
                gate_hint = "pass"
                wire_compatible = True if wire_compatible is None else bool(wire_compatible)
                build_breaking = False if build_breaking is None else bool(build_breaking)
                if not reason:
                    reason = "normalized SQL expression is unchanged"
            else:
                change_class = "breaking" if diff_payload.get("breaking") else "potentially_breaking"
                effective_class = change_class
                gate_hint = "block" if change_class == "breaking" else "warn"
                if not reason:
                    reason = "normalized SQL expression changed"
    elif kind == "logic_changed" and _is_sha256(from_val) and _is_sha256(to_val) and from_val == to_val:
        change_class = "non_breaking"
        effective_class = "non_breaking"
        gate_hint = "pass"
        wire_compatible = True if wire_compatible is None else bool(wire_compatible)
        build_breaking = False if build_breaking is None else bool(build_breaking)
        if not reason:
            reason = "normalized expression hash is unchanged"
    elif raw_kind_lower in {"package_renamed", "package_rename"}:
        change_class = "potentially_breaking"
        effective_class = "potentially_breaking"
        gate_hint = "warn"
        wire_compatible = True if wire_compatible is None else bool(wire_compatible)
        build_breaking = True if build_breaking is None else bool(build_breaking)
        if not reason:
            reason = "wire-compatible; every generated client must regenerate"
    elif kind == "added":
        change_class = "non_breaking"
        effective_class = "non_breaking"
        gate_hint = "pass"
        wire_compatible = True if wire_compatible is None else bool(wire_compatible)
        build_breaking = False if build_breaking is None else bool(build_breaking)
        if not reason:
            reason = "additive change is backward-compatible"
    elif kind == "removed":
        explicit_class = diff_payload.get("class")
        if explicit_class in {"non_breaking", "potentially_breaking", "breaking"}:
            change_class = str(explicit_class)
        else:
            change_class = "breaking"
        effective_class = change_class
        gate_hint = "block" if change_class == "breaking" else ("warn" if change_class == "potentially_breaking" else "pass")
        wire_compatible = False if wire_compatible is None else bool(wire_compatible)
        build_breaking = True if build_breaking is None else bool(build_breaking)
        if not reason:
            reason = "element or dataset removed"
    elif kind == "retyped":
        if from_val is not None and to_val is not None and from_val == to_val:
            change_class = "non_breaking"
            effective_class = "non_breaking"
            gate_hint = "pass"
            wire_compatible = True if wire_compatible is None else bool(wire_compatible)
            build_breaking = False if build_breaking is None else bool(build_breaking)
        else:
            change_class = "breaking"
            effective_class = "breaking"
            gate_hint = "block"
            wire_compatible = False if wire_compatible is None else bool(wire_compatible)
            build_breaking = True if build_breaking is None else bool(build_breaking)
            if not reason:
                reason = f"type changed from {from_val} to {to_val}"
    elif kind == "renamed":
        if from_val is not None and to_val is not None and from_val == to_val:
            change_class = "non_breaking"
            effective_class = "non_breaking"
            gate_hint = "pass"
            wire_compatible = True if wire_compatible is None else bool(wire_compatible)
            build_breaking = False if build_breaking is None else bool(build_breaking)
        else:
            change_class = "breaking"
            effective_class = "breaking"
            gate_hint = "block"
            wire_compatible = True if wire_compatible is None else bool(wire_compatible)
            build_breaking = True if build_breaking is None else bool(build_breaking)
            if not reason:
                reason = f"element renamed from {from_val} to {to_val}"
    elif kind == "nullability_changed":
        if _is_tightening_nullability(from_val, to_val) or (from_val is None and to_val is None):
            change_class = "breaking"
            gate_hint = "block"
        else:
            change_class = "potentially_breaking"
            gate_hint = "warn"
        effective_class = change_class
        if not reason:
            reason = f"nullability changed from {from_val} to {to_val}"
    elif kind == "row_set_changed":
        change_class = "non_breaking" if diff_payload.get("non_breaking") else "potentially_breaking"
        effective_class = change_class
        gate_hint = "pass" if change_class == "non_breaking" else "warn"
        wire_compatible = True if wire_compatible is None else bool(wire_compatible)
        build_breaking = False if build_breaking is None else bool(build_breaking)
        if not reason:
            reason = "row set or runtime gating condition changed"
    else:  # logic_changed
        if raw_kind_lower in {"no_lineage_change", "rewrite_without_lineage_change", "formatting_only"} or diff_payload.get("no_lineage_change"):
            change_class = "non_breaking"
            effective_class = "non_breaking"
            gate_hint = "pass"
            wire_compatible = True if wire_compatible is None else bool(wire_compatible)
            build_breaking = False if build_breaking is None else bool(build_breaking)
            if not reason:
                reason = "implementation changed without altering lineage"
        else:
            change_class = "potentially_breaking"
            effective_class = "potentially_breaking"
            gate_hint = "warn"
            if not reason:
                reason = "transformation logic changed"

    if change_class not in CANONICAL_CLASSES:
        change_class = "unknown"
        effective_class = "potentially_breaking"
        gate_hint = "warn"

    result: dict[str, Any] = {
        "element": element,
        "kind": kind,
        "from": from_val,
        "to": to_val,
        "class": change_class,
        "effective_class": effective_class,
        "gate_hint": gate_hint,
    }
    if raw_kind != kind:
        result["raw_kind"] = raw_kind
    if wire_compatible is not None:
        result["wire_compatible"] = bool(wire_compatible)
    if build_breaking is not None:
        result["build_breaking"] = bool(build_breaking)
    if reason:
        result["reason"] = reason
    if is_opaque:
        result["opaque"] = True
    return result


def classify_changes(diff_payloads: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Classify a sequence of diff payloads."""
    return [classify_change(payload) for payload in diff_payloads]


classify = classify_change


class ElementClassifier:
    """Object-oriented facade over deterministic change classification."""

    def classify(self, diff_payload: dict[str, Any]) -> dict[str, Any]:
        return classify_change(diff_payload)

    def classify_many(self, diff_payloads: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        return classify_changes(diff_payloads)
