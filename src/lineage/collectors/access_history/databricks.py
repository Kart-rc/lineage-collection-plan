"""Databricks Unity Catalog system.access.{table_lineage,column_lineage} twin and adapter (WP-26, XC-1).

Attributes ``READS``/``WRITES`` strictly by ``entity_type`` / ``entity_id`` (e.g. ``JOB``,
``PIPELINE``, ``DBSQL_QUERY``), NEVER by ``created_by``. Emits column-level ``DERIVES`` edges
and strips literals from optional SQL text using the silent Databricks SQLGlot parser.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import sqlite3
from typing import Iterable, Mapping, Sequence

from lineage.resolve import Resolver
from lineage.urn import normalize

from .base import (
    AccessHistoryResult,
    AccessObservation,
    HygieneFinding,
    build_access_events,
    minute_bucket,
)
from .sql import extract_sql_access

_SAFE_ENTITY_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _databricks_urn(workspace: str, full_name: str) -> str:
    return normalize(f"databricks://{workspace}/{full_name}")


def _entity_urn(
    workspace: str,
    entity_type: str | None,
    entity_id: str | None,
    *,
    resolver: Resolver,
    entity_map: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    if not entity_type or not entity_id:
        return None
    etype = str(entity_type).strip()
    eid = str(entity_id).strip()
    if not etype or not eid:
        return None
    if entity_map and (etype, eid) in entity_map:
        mapped = entity_map[(etype, eid)]
        return normalize(mapped) if "://" in mapped else resolver("service.name", mapped)
    res = resolver.resolve("databricks.entity", f"{etype}:{eid}")
    if res.status == "resolved" and res.urn:
        return res.urn
    safe_type = _SAFE_ENTITY_RE.sub("_", etype.lower()).strip("_")
    safe_id = _SAFE_ENTITY_RE.sub("_", eid).strip("_")
    return normalize(f"svc://databricks-{workspace}/{safe_type}/{safe_id}")


class DatabricksLineageTwin:
    """Local JSON / JSONL / SQLite twin for ``system.access.table_lineage`` & ``column_lineage``."""

    def __init__(self, source: str | Path | Mapping[str, Sequence[Mapping]]):
        self.source = source

    def read_tables(self) -> tuple[list[dict], list[dict]]:
        if isinstance(self.source, Mapping):
            return (
                [dict(r) for r in self.source.get("table_lineage", ())],
                [dict(r) for r in self.source.get("column_lineage", ())],
            )
        path = Path(self.source)
        if path.suffix in {".sqlite", ".sqlite3", ".db"}:
            conn = sqlite3.connect(path)
            conn.row_factory = sqlite3.Row
            try:
                tables = {
                    r[0]
                    for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                }
                t_rows = (
                    [dict(r) for r in conn.execute("SELECT * FROM table_lineage").fetchall()]
                    if "table_lineage" in tables
                    else []
                )
                c_rows = (
                    [dict(r) for r in conn.execute("SELECT * FROM column_lineage").fetchall()]
                    if "column_lineage" in tables
                    else []
                )
                return t_rows, c_rows
            finally:
                conn.close()
        text = path.read_text(encoding="utf-8").strip()
        if not text:
            return [], []
        if path.suffix.lower() != ".jsonl" and (text.startswith("[") or text.startswith("{")):
            try:
                data = json.loads(text)
                if isinstance(data, dict):
                    if "table_lineage" in data or "column_lineage" in data:
                        return (
                            [dict(r) for r in data.get("table_lineage", ())],
                            [dict(r) for r in data.get("column_lineage", ())],
                        )
                    if data.get("source_column_name") and data.get("target_column_name"):
                        return [], [dict(data)]
                    return [dict(data)], []
                if isinstance(data, list):
                    return [dict(r) for r in data], []
            except json.JSONDecodeError:
                pass
        t_rows = []
        c_rows = []
        for line in text.splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            if not isinstance(item, Mapping):
                continue
            if "table_lineage" in item or "column_lineage" in item:
                t_rows.extend(dict(r) for r in item.get("table_lineage", ()))
                c_rows.extend(dict(r) for r in item.get("column_lineage", ()))
            elif item.get("source_column_name") and item.get("target_column_name"):
                c_rows.append(dict(item))
            else:
                t_rows.append(dict(item))
        return t_rows, c_rows


class DatabricksLineageAdapter:
    """``AccessHistorySource`` adapter for Databricks Unity Catalog lineage system tables."""

    def __init__(
        self,
        *,
        workspace: str = "ws-prod",
        resolver: Resolver | None = None,
        entity_map: Mapping[tuple[str, str], str] | None = None,
    ):
        self.workspace = workspace
        self.resolver = resolver or Resolver()
        self.entity_map = dict(entity_map or {})

    def collect(
        self,
        table_rows: Iterable[Mapping] | None = None,
        column_rows: Iterable[Mapping] | None = None,
        *,
        twin: DatabricksLineageTwin | None = None,
    ) -> AccessHistoryResult:
        if twin is not None:
            t_rows, c_rows = twin.read_tables()
        else:
            t_rows = [dict(r) for r in (table_rows or ())]
            c_rows = [dict(r) for r in (column_rows or ())]

        diagnostics: Counter = Counter()
        observations: list[AccessObservation] = []
        creator_entities: dict[str, set[str]] = defaultdict(set)
        cols_by_table_pair: dict[tuple[str, str, str, str], set[str]] = defaultdict(set)
        col_derivations: dict[tuple[str, str, str, str], list[dict]] = defaultdict(list)

        for idx, row in enumerate(c_rows, 1):
            src_tbl = row.get("source_table_full_name")
            src_col = row.get("source_column_name")
            tgt_tbl = row.get("target_table_full_name")
            tgt_col = row.get("target_column_name")
            if not (src_tbl and src_col and tgt_tbl and tgt_col):
                continue
            minute = minute_bucket(row.get("event_time"))
            if not minute:
                diagnostics["missing_timestamps"] += 1
                continue

            entity_urn = _entity_urn(
                self.workspace,
                row.get("entity_type"),
                row.get("entity_id"),
                resolver=self.resolver,
                entity_map=self.entity_map,
            )
            creator = row.get("created_by")
            if isinstance(creator, str) and creator.strip():
                if entity_urn:
                    creator_entities[creator.strip()].add(entity_urn)
                else:
                    creator_entities.setdefault(creator.strip(), set())

            stmt_id = row.get("statement_id") or f"col-{idx}"
            raw_ref = f"databricks://{self.workspace}/system.access.column_lineage/{stmt_id}"
            src_urn = _databricks_urn(self.workspace, src_tbl)
            tgt_urn = _databricks_urn(self.workspace, tgt_tbl)

            if entity_urn:
                cols_by_table_pair[(entity_urn, src_urn, "READS", minute)].add(src_col)
                cols_by_table_pair[(entity_urn, tgt_urn, "WRITES", minute)].add(tgt_col)

            sql_text = row.get("statement_text") or row.get("query_text") or ""
            expr_hash: str | None = None
            if isinstance(sql_text, str) and sql_text.strip():
                sql_res = extract_sql_access(sql_text, dialect="databricks", diagnostics=diagnostics)
                for deriv in sql_res.derivations:
                    if deriv.to_column == tgt_col and deriv.expr_hash:
                        expr_hash = deriv.expr_hash
                        break
                if expr_hash is None and sql_res.expr_hashes:
                    expr_hash = sql_res.expr_hashes[0]

            subtype = "IDENTITY" if src_col == tgt_col else "TRANSFORMATION"
            el: dict = {
                "from": src_col,
                "to": tgt_col,
                "class": "DIRECT",
                "subtype": subtype,
            }
            if expr_hash:
                el["exprHash"] = expr_hash
            col_derivations[(src_urn, tgt_urn, minute, raw_ref)].append(el)

        for idx, row in enumerate(t_rows, 1):
            minute = minute_bucket(row.get("event_time"))
            if not minute:
                diagnostics["missing_timestamps"] += 1
                continue
            entity_urn = _entity_urn(
                self.workspace,
                row.get("entity_type"),
                row.get("entity_id"),
                resolver=self.resolver,
                entity_map=self.entity_map,
            )
            creator = row.get("created_by")
            if isinstance(creator, str) and creator.strip():
                if entity_urn:
                    creator_entities[creator.strip()].add(entity_urn)
                else:
                    creator_entities.setdefault(creator.strip(), set())

            if entity_urn is None:
                diagnostics["unattributed_statements"] += 1
                continue

            stmt_id = row.get("statement_id") or f"tbl-{idx}"
            raw_ref = f"databricks://{self.workspace}/system.access.table_lineage/{stmt_id}"

            sql_text = row.get("statement_text") or row.get("query_text") or ""
            if isinstance(sql_text, str) and sql_text.strip():
                # Strip literals via Databricks parser so XC-1 holds even on optional SQL
                extract_sql_access(sql_text, dialect="databricks", diagnostics=diagnostics)

            src_tbl = row.get("source_table_full_name")
            tgt_tbl = row.get("target_table_full_name")
            if src_tbl:
                src_urn = _databricks_urn(self.workspace, src_tbl)
                observations.append(
                    AccessObservation(
                        from_urn=entity_urn,
                        to_urn=src_urn,
                        edge_type="READS",
                        minute=minute,
                        raw_ref=raw_ref,
                        columns=tuple(sorted(cols_by_table_pair.get((entity_urn, src_urn, "READS", minute), ()))),
                    )
                )
            if tgt_tbl:
                tgt_urn = _databricks_urn(self.workspace, tgt_tbl)
                observations.append(
                    AccessObservation(
                        from_urn=entity_urn,
                        to_urn=tgt_urn,
                        edge_type="WRITES",
                        minute=minute,
                        raw_ref=raw_ref,
                        columns=tuple(sorted(cols_by_table_pair.get((entity_urn, tgt_urn, "WRITES", minute), ()))),
                    )
                )

        # If column_lineage rows were provided without matching table_lineage rows, still emit READS/WRITES
        seen_table_ops = {(o.from_urn, o.to_urn, o.edge_type, o.minute) for o in observations}
        for (entity_urn, tbl_urn, verb, minute), cols in sorted(cols_by_table_pair.items()):
            if (entity_urn, tbl_urn, verb, minute) not in seen_table_ops:
                observations.append(
                    AccessObservation(
                        from_urn=entity_urn,
                        to_urn=tbl_urn,
                        edge_type=verb,
                        minute=minute,
                        raw_ref=f"databricks://{self.workspace}/system.access.column_lineage",
                        columns=tuple(sorted(cols)),
                    )
                )

        for (src_urn, tgt_urn, minute, raw_ref), elems in sorted(col_derivations.items()):
            observations.append(
                AccessObservation(
                    from_urn=src_urn,
                    to_urn=tgt_urn,
                    edge_type="DERIVES",
                    minute=minute,
                    raw_ref=raw_ref,
                    elements=tuple(elems),
                )
            )

        events = build_access_events(
            observations,
            producer="lineage-collectors/access-history-databricks@0.1.0",
            evidence_source="access_history",
        )
        findings = [
            HygieneFinding(
                kind="shared_login_hygiene",
                login=creator,
                services=tuple(sorted(entities)),
                detail="Databricks created_by user observed; attribution uses entity_type/entity_id only",
            )
            for creator, entities in sorted(creator_entities.items())
            if len(entities) > 1 or not entities
        ]
        return AccessHistoryResult(events=events, diagnostics=dict(diagnostics), hygiene_findings=findings)
