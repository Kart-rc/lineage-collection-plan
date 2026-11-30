"""Snowflake ACCESS_HISTORY twin and adapter (WP-26, XC-1).

Parses ``DIRECT_OBJECTS_ACCESSED``, ``BASE_OBJECTS_ACCESSED``, and ``OBJECTS_MODIFIED``
from Snowflake Account Usage ``ACCESS_HISTORY`` rows (JSON/JSONL/SQLite).
Never attributes by ``USER_NAME`` or ``ROLE_NAME``, and strips literals from optional
``QUERY_TEXT`` using the silent Snowflake SQLGlot parser before hashing ``exprHash``.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import json
from pathlib import Path
import sqlite3
from typing import Iterable, Mapping, Sequence

from lineage.resolve import Resolver
from lineage.urn import normalize

from .base import (
    AccessHistoryResult,
    AccessObservation,
    HygieneFinding,
    build_access_events,
    extract_json_workload_tag,
    minute_bucket,
    resolve_workload_urn,
)
from .sql import extract_sql_access


def _parse_json_field(value) -> list[dict]:
    if value is None:
        return []
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return []
        try:
            loaded = json.loads(stripped)
            return loaded if isinstance(loaded, list) else []
        except (ValueError, TypeError):
            return []
    return list(value) if isinstance(value, (list, tuple)) else []


def _parse_query_tag(tag) -> str | None:
    if not isinstance(tag, str) or not tag.strip():
        return None
    raw = tag.strip()
    if raw.startswith("{"):
        return extract_json_workload_tag(raw)
    return raw


def _snowflake_urn(account: str, object_name: str) -> str:
    return normalize(f"snowflake://{account}/{object_name}")


class SnowflakeAccessHistoryTwin:
    """Local JSON / JSONL / SQLite twin reader for Snowflake ``ACCESS_HISTORY`` rows."""

    def __init__(self, source: str | Path | Sequence[Mapping]):
        self.source = source

    def read_rows(self) -> list[dict]:
        if isinstance(self.source, (list, tuple)):
            return [dict(r) for r in self.source]
        path = Path(self.source)
        if path.suffix in {".sqlite", ".sqlite3", ".db"}:
            conn = sqlite3.connect(path)
            conn.row_factory = sqlite3.Row
            try:
                tables = {
                    r[0]
                    for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                if "access_history" in tables:
                    table_name = "access_history"
                elif "ACCESS_HISTORY" in tables:
                    table_name = "ACCESS_HISTORY"
                else:
                    return []
                return [dict(r) for r in conn.execute(f"SELECT * FROM {table_name}").fetchall()]
            finally:
                conn.close()
        text = path.read_text(encoding="utf-8").strip()
        if not text:
            return []
        if path.suffix.lower() != ".jsonl" and (text.startswith("[") or text.startswith("{")):
            try:
                data = json.loads(text)
                if isinstance(data, list):
                    return [dict(r) for r in data]
                if isinstance(data, dict):
                    if "rows" in data:
                        return [dict(r) for r in (data.get("rows") or ())]
                    return [dict(data)] if data else []
            except json.JSONDecodeError:
                pass
        rows = []
        for line in text.splitlines():
            if line.strip():
                loaded = json.loads(line)
                if isinstance(loaded, Mapping):
                    rows.append(dict(loaded))
        return rows


class SnowflakeAccessHistoryAdapter:
    """``AccessHistorySource`` adapter for Snowflake ``ACCESS_HISTORY``."""

    def __init__(
        self,
        *,
        account: str = "acme-prod",
        resolver: Resolver | None = None,
        workload_map: Mapping[str, str] | None = None,
    ):
        self.account = account
        self.resolver = resolver or Resolver()
        self.workload_map = dict(workload_map or {})

    def _attribute_workload(self, row: Mapping) -> str | None:
        user_name = row.get("USER_NAME") or row.get("user_name")
        row_login = user_name.strip() if isinstance(user_name, str) and user_name.strip() else None

        tag = _parse_query_tag(row.get("QUERY_TAG") or row.get("query_tag"))
        urn = resolve_workload_urn(
            tag,
            resolver=self.resolver,
            workload_map=self.workload_map,
            row_login=row_login,
        )
        if urn is not None:
            return urn

        app = row.get("APPLICATION") or row.get("application")
        return resolve_workload_urn(
            app if isinstance(app, str) else None,
            resolver=self.resolver,
            workload_map=self.workload_map,
            row_login=row_login,
        )

    def collect(
        self,
        rows: Iterable[Mapping] | None = None,
        *,
        twin: SnowflakeAccessHistoryTwin | None = None,
    ) -> AccessHistoryResult:
        records = list(twin.read_rows() if twin is not None else (rows or ()))
        diagnostics: Counter = Counter()
        observations: list[AccessObservation] = []
        user_workloads: dict[str, set[str]] = defaultdict(set)

        for idx, row in enumerate(records, 1):
            query_id = row.get("QUERY_ID") or row.get("query_id") or f"sf-query-{idx}"
            minute = minute_bucket(row.get("QUERY_START_TIME") or row.get("query_start_time"))
            if not minute:
                diagnostics["missing_timestamps"] += 1
                continue

            raw_ref = f"snowflake://{self.account}/access_history/{query_id}"
            workload_urn = self._attribute_workload(row)
            if workload_urn is None:
                diagnostics["unattributed_statements"] += 1

            # USER_NAME / ROLE_NAME used SOLELY for shared-login hygiene findings
            user_name = row.get("USER_NAME") or row.get("user_name")
            if isinstance(user_name, str) and user_name.strip():
                if workload_urn:
                    user_workloads[user_name.strip()].add(workload_urn)
                else:
                    user_workloads.setdefault(user_name.strip(), set())

            query_text = row.get("QUERY_TEXT") or row.get("query_text") or ""
            expr_hash_by_target_col: dict[tuple[str, str], str] = {}
            stmt_expr_hash: str | None = None
            if isinstance(query_text, str) and query_text.strip():
                sql_res = extract_sql_access(query_text, dialect="snowflake", diagnostics=diagnostics)
                if sql_res.expr_hashes:
                    stmt_expr_hash = sql_res.expr_hashes[0]
                for deriv in sql_res.derivations:
                    if deriv.to_column and deriv.expr_hash:
                        expr_hash_by_target_col[(deriv.to_table.upper(), deriv.to_column.upper())] = deriv.expr_hash

            direct_accessed = _parse_json_field(row.get("DIRECT_OBJECTS_ACCESSED") or row.get("direct_objects_accessed"))
            base_accessed = _parse_json_field(row.get("BASE_OBJECTS_ACCESSED") or row.get("base_objects_accessed"))
            modified = _parse_json_field(row.get("OBJECTS_MODIFIED") or row.get("objects_modified"))

            if workload_urn:
                seen_read_cols: dict[str, set[str]] = defaultdict(set)
                for obj in (*direct_accessed, *base_accessed):
                    obj_name = obj.get("objectName")
                    if not isinstance(obj_name, str) or not obj_name.strip():
                        continue
                    cols = tuple(
                        c.get("columnName")
                        for c in (obj.get("columns") or ())
                        if isinstance(c, dict) and c.get("columnName")
                    )
                    seen_read_cols[obj_name].update(cols)
                for obj_name, cols in sorted(seen_read_cols.items()):
                    observations.append(
                        AccessObservation(
                            from_urn=workload_urn,
                            to_urn=_snowflake_urn(self.account, obj_name),
                            edge_type="READS",
                            minute=minute,
                            raw_ref=raw_ref,
                            columns=tuple(sorted(cols)),
                        )
                    )

            for mod in modified:
                target_name = mod.get("objectName")
                if not isinstance(target_name, str) or not target_name.strip():
                    continue
                target_urn = _snowflake_urn(self.account, target_name)
                mod_cols = [
                    c.get("columnName")
                    for c in (mod.get("columns") or ())
                    if isinstance(c, dict) and c.get("columnName")
                ]
                if workload_urn:
                    observations.append(
                        AccessObservation(
                            from_urn=workload_urn,
                            to_urn=target_urn,
                            edge_type="WRITES",
                            minute=minute,
                            raw_ref=raw_ref,
                            columns=tuple(sorted(set(mod_cols))),
                        )
                    )

                derives_by_source: dict[str, list[dict]] = defaultdict(list)
                for col_entry in mod.get("columns") or ():
                    if not isinstance(col_entry, dict):
                        continue
                    target_col = col_entry.get("columnName")
                    if not target_col:
                        continue
                    sources = list(col_entry.get("directSources") or ()) or list(col_entry.get("baseSources") or ())
                    eh = expr_hash_by_target_col.get((target_name.upper(), target_col.upper())) or stmt_expr_hash
                    subtype = "IDENTITY" if len(sources) == 1 and sources[0].get("columnName") == target_col else "TRANSFORMATION"
                    for src in sources:
                        src_obj = src.get("objectName")
                        src_col = src.get("columnName")
                        if not src_obj or not src_col:
                            continue
                        el: dict = {
                            "from": src_col,
                            "to": target_col,
                            "class": "DIRECT",
                            "subtype": subtype,
                        }
                        if eh:
                            el["exprHash"] = eh
                        derives_by_source[_snowflake_urn(self.account, src_obj)].append(el)

                for src_urn, elems in sorted(derives_by_source.items()):
                    observations.append(
                        AccessObservation(
                            from_urn=src_urn,
                            to_urn=target_urn,
                            edge_type="DERIVES",
                            minute=minute,
                            raw_ref=raw_ref,
                            elements=tuple(elems),
                        )
                    )

        events = build_access_events(
            observations,
            producer="lineage-collectors/access-history-snowflake@0.1.0",
            evidence_source="access_history",
        )
        findings = [
            HygieneFinding(
                kind="shared_login_hygiene",
                login=user,
                services=tuple(sorted(services)),
                detail="Snowflake USER_NAME observed across workloads; never used for attribution",
            )
            for user, services in sorted(user_workloads.items())
            if len(services) > 1 or not services
        ]
        return AccessHistoryResult(events=events, diagnostics=dict(diagnostics), hygiene_findings=findings)
