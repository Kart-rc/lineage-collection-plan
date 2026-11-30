"""Postgres access-history collector: OTLP db_span + pg_stat_statements (WP-26, D27).

Attribution invariant (must_hold):
- ``db_span`` attributes strictly by ``resource.attributes["service.name"]``.
- ``pg_stat_statements`` attributes strictly by non-login signals:
  (1) explicit workload tag (``application_name`` or structured JSON comment ``/* {"app": "..."} */``),
  (2) table + statement-kind ownership rules (D27).
- DB logins (``db.user``, ``usename``, ``rolname``) are NEVER used for attribution and are
  inspected solely to emit ``shared_login_hygiene`` findings.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Iterable, Mapping, Sequence

from lineage.resolve import Resolver
from lineage.urn import normalize
from sqlglot.dialects.postgres import Postgres

from .base import (
    DEFAULT_WORKLOAD_ALIASES as _DEFAULT_WORKLOAD_ALIASES,
    LOGIN_ALIAS_KINDS as _LOGIN_ALIAS_KINDS,
    SAFE_WORKLOAD_TAG_RE as _SAFE_WORKLOAD_TAG_RE,
    AccessHistoryResult,
    AccessObservation,
    HygieneFinding,
    build_access_events,
    extract_comment_workload,
    is_known_login as _is_known_login,
    minute_bucket,
    resolve_table_urn,
    resolve_workload_urn as _resolve_workload_urn,
)
from .sql import extract_sql_access

_SPAN_CLIENT = 3
_PG_DIALECT = Postgres()


@dataclass(frozen=True)
class TableOwnershipRule:
    schema_prefix: str
    verbs: frozenset[str]
    service_name: str


DEFAULT_TABLE_RULES: tuple[TableOwnershipRule, ...] = (
    TableOwnershipRule("analytics_staging.", frozenset({"READS", "WRITES"}), "analytics_dbt"),
    TableOwnershipRule("analytics_marts.", frozenset({"READS", "WRITES"}), "analytics_dbt"),
    TableOwnershipRule("accounting.", frozenset({"READS"}), "analytics_dbt"),
    TableOwnershipRule("accounting.", frozenset({"WRITES"}), "accounting"),
    TableOwnershipRule("catalog.", frozenset({"READS"}), "product-catalog"),
)


def _otel_attrs(items: Sequence[dict] | None) -> dict:
    out: dict = {}
    for item in items or ():
        key = item.get("key")
        value = item.get("value") or {}
        if key:
            out[key] = next(iter(value.values()), None) if value else None
    return out


def _is_ambiguous_login(login: str, resolver: Resolver, seen_services: set[str]) -> bool:
    row = resolver.exact.get(("db.user", login))
    if row is not None and row.get("ambiguous"):
        return True
    return len(seen_services) > 1


def _build_hygiene_findings(
    login_services: Mapping[str, set[str]],
    resolver: Resolver,
) -> list[HygieneFinding]:
    findings: list[HygieneFinding] = []
    for login, services in sorted(login_services.items()):
        if _is_ambiguous_login(login, resolver, set(services)):
            row = resolver.exact.get(("db.user", login)) or {}
            declared = set(row.get("ambiguous") or ())
            combined = tuple(sorted(set(services) | declared))
            findings.append(
                HygieneFinding(
                    kind="shared_login_hygiene",
                    login=login,
                    services=combined,
                    detail="Shared database login observed; never used for attribution (D27)",
                )
            )
    return findings


def _extract_comment_workload(sql_text: str) -> str | None:
    """Extract only safe workload/app identifier from tokenized SQL comments; never inspect string literals."""
    return extract_comment_workload(sql_text, dialect=_PG_DIALECT)


def _match_table_rule(
    accesses,
    rules: Sequence[TableOwnershipRule],
    resolver: Resolver,
) -> str | None:
    """Attribute by target-table + verb ownership rules; WRITES takes precedence over READS."""
    ordered = sorted(accesses, key=lambda a: (0 if a.verb == "WRITES" else 1, a.table))
    candidates: set[str] = set()
    for acc in ordered:
        tbl_lower = acc.table.lower()
        # Strip optional leading catalog/db prefix (e.g. astronomy_db.accounting.order -> accounting.order)
        parts = tbl_lower.split(".")
        schema_table = ".".join(parts[-2:]) if len(parts) >= 2 else tbl_lower
        for rule in rules:
            if acc.verb in rule.verbs and schema_table.startswith(rule.schema_prefix.lower()):
                urn = resolver("service.name", rule.service_name)
                if urn:
                    candidates.add(urn)
                    break
        if acc.verb == "WRITES" and candidates:
            # A statement writing an owned target (e.g. dbt CTAS/INSERT into analytics_marts) owns its reads
            break
    if len(candidates) == 1:
        return next(iter(candidates))
    return None


def _iter_trace_documents(
    capture_dir: Path | None,
    export_documents: Mapping[str, list[dict]] | None,
    diagnostics: Counter,
):
    if export_documents is not None:
        for idx, doc in enumerate(export_documents.get("traces.jsonl", ()), 1):
            if isinstance(doc, dict):
                yield idx, doc
            else:
                diagnostics["malformed_export_lines"] += 1
        return
    if capture_dir is None:
        raise ValueError("Either capture_dir or export_documents must be supplied")
    traces_path = capture_dir / "traces.jsonl"
    if not traces_path.is_file():
        raise FileNotFoundError(f"Raw OTLP trace capture not found: {traces_path.name}")
    with traces_path.open(encoding="utf-8") as handle:
        for idx, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                doc = json.loads(line)
                if not isinstance(doc, dict):
                    raise ValueError()
            except (ValueError, TypeError):
                diagnostics["malformed_export_lines"] += 1
                continue
            yield idx, doc


def collect_db_spans(
    capture_dir: str | Path | None = None,
    *,
    export_documents: Mapping[str, list[dict]] | None = None,
    resolver: Resolver | None = None,
) -> AccessHistoryResult:
    """Collect Postgres ``db_span`` evidence from OTLP ``traces.jsonl`` or export documents."""
    resolve = resolver or Resolver()
    diagnostics: Counter = Counter()
    folder = Path(capture_dir) if capture_dir is not None else None
    raw_ref_uri = (
        (folder / "traces.jsonl").resolve().as_uri()
        if folder is not None
        else "otlp://capture/traces.jsonl"
    )

    seen_spans: set[tuple[str, str]] = set()
    login_services: dict[str, set[str]] = defaultdict(set)
    observations: list[AccessObservation] = []

    for _line_no, doc in _iter_trace_documents(folder, export_documents, diagnostics):
        for rs in doc.get("resourceSpans") or ():
            res_attrs = _otel_attrs(rs.get("resource", {}).get("attributes"))
            svc_raw = res_attrs.get("service.name")
            service_urn = resolve("service.name", svc_raw) if svc_raw else None
            for ss in rs.get("scopeSpans") or ():
                for span in ss.get("spans") or ():
                    trace_id = span.get("traceId")
                    span_id = span.get("spanId")
                    if trace_id and span_id:
                        identity = (trace_id, span_id)
                        if identity in seen_spans:
                            diagnostics["duplicate_spans"] += 1
                            continue
                        seen_spans.add(identity)

                    kind = span.get("kind", 0)
                    if isinstance(kind, str):
                        is_client = kind == "SPAN_KIND_CLIENT"
                    else:
                        is_client = kind == _SPAN_CLIENT
                    if not is_client:
                        continue

                    attrs = _otel_attrs(span.get("attributes"))
                    system = attrs.get("db.system.name") or attrs.get("db.system")
                    if system != "postgresql":
                        continue

                    if not service_urn:
                        diagnostics["unresolved_endpoints"] += 1
                        continue

                    login = attrs.get("db.user") or attrs.get("db.username") or attrs.get("user.name")
                    if isinstance(login, str) and login.strip():
                        login_services[login.strip()].add(service_urn)

                    statement = attrs.get("db.query.text") or attrs.get("db.statement") or ""
                    collection_name = attrs.get("db.collection.name")
                    if not statement and not collection_name:
                        diagnostics["connection_spans_skipped"] += 1
                        continue

                    minute = minute_bucket(span.get("startTimeUnixNano"))
                    if not minute:
                        diagnostics["missing_timestamps"] += 1
                        continue

                    db_ns = attrs.get("db.namespace") or "astronomy_db"
                    ns_urn = resolve("db.namespace", db_ns) or "postgres://astronomy-db/astronomy_db"

                    if statement:
                        sql_res = extract_sql_access(statement, dialect="postgres", diagnostics=diagnostics)
                        for acc in sql_res.accesses:
                            tbl_urn = resolve_table_urn(acc.table, resolver=resolve, default_namespace_urn=ns_urn)
                            if not tbl_urn:
                                diagnostics["unresolved_endpoints"] += 1
                                continue
                            observations.append(
                                AccessObservation(
                                    from_urn=service_urn,
                                    to_urn=tbl_urn,
                                    edge_type=acc.verb,
                                    minute=minute,
                                    raw_ref=raw_ref_uri,
                                    columns=acc.columns,
                                )
                            )
                        derives_by_pair: dict[tuple[str, str], list[dict]] = defaultdict(list)
                        for deriv in sql_res.derivations:
                            from_urn = resolve_table_urn(deriv.from_table, resolver=resolve, default_namespace_urn=ns_urn)
                            to_urn = resolve_table_urn(deriv.to_table, resolver=resolve, default_namespace_urn=ns_urn)
                            if not from_urn or not to_urn:
                                continue
                            el: dict = {
                                "from": deriv.from_column,
                                "to": deriv.to_column,
                                "class": deriv.dep_class,
                                "subtype": deriv.subtype,
                            }
                            if deriv.expr_hash:
                                el["exprHash"] = deriv.expr_hash
                            derives_by_pair[(from_urn, to_urn)].append(el)
                        for (from_urn, to_urn), elems in sorted(derives_by_pair.items()):
                            observations.append(
                                AccessObservation(
                                    from_urn=from_urn,
                                    to_urn=to_urn,
                                    edge_type="DERIVES",
                                    minute=minute,
                                    raw_ref=raw_ref_uri,
                                    elements=tuple(elems),
                                )
                            )
                    elif collection_name:
                        tbl_urn = resolve_table_urn(collection_name, resolver=resolve, default_namespace_urn=ns_urn)
                        if tbl_urn:
                            observations.append(
                                AccessObservation(
                                    from_urn=service_urn,
                                    to_urn=tbl_urn,
                                    edge_type="READS",
                                    minute=minute,
                                    raw_ref=raw_ref_uri,
                                )
                            )

    events = build_access_events(
        observations,
        producer="lineage-collectors/access-history-postgres@0.1.0",
        evidence_source="db_span",
    )
    findings = _build_hygiene_findings(login_services, resolve)
    return AccessHistoryResult(events=events, diagnostics=dict(diagnostics), hygiene_findings=findings)


def collect_pg_stat_statements(
    rows: Iterable[Mapping],
    *,
    resolver: Resolver | None = None,
    spanned_services: Iterable[str] = (),
    table_rules: Sequence[TableOwnershipRule] = DEFAULT_TABLE_RULES,
    workload_map: Mapping[str, str] | None = None,
    default_db: str = "astronomy_db",
    raw_ref_prefix: str = "pg_stat_statements://astronomy-db",
    include_spanned: bool = False,
) -> AccessHistoryResult:
    """Collect ``pg_stat_statements`` rows without ever attributing by DB login (D27)."""
    resolve = resolver or Resolver()
    spanned = {normalize(s) for s in spanned_services if s}
    diagnostics: Counter = Counter()
    login_services: dict[str, set[str]] = defaultdict(set)
    observations: list[AccessObservation] = []

    for idx, row in enumerate(rows, 1):
        query_text = row.get("query") or row.get("query_text") or ""
        if not isinstance(query_text, str) or not query_text.strip():
            continue

        sql_res = extract_sql_access(query_text, dialect="postgres", diagnostics=diagnostics)
        if not sql_res.accesses and not sql_res.derivations:
            continue

        # Record login ONLY for hygiene reporting — NEVER for attribution!
        login_raw = row.get("usename") or row.get("db_user") or row.get("db.user") or row.get("rolname")
        login = login_raw.strip() if isinstance(login_raw, str) and login_raw.strip() else None

        # Strictly non-login attribution:
        # 1. Explicit workload tag (application_name or structured JSON SQL comment)
        service_urn = _resolve_workload_urn(
            row.get("application_name"),
            resolver=resolve,
            workload_map=workload_map,
            row_login=login,
        )
        if service_urn is None:
            comment_tag = _extract_comment_workload(query_text)
            service_urn = _resolve_workload_urn(
                comment_tag,
                resolver=resolve,
                workload_map=workload_map,
                row_login=login,
            )

        # 2. Table + statement-kind ownership rules (D27)
        if service_urn is None:
            service_urn = _match_table_rule(sql_res.accesses, table_rules, resolve)

        if login:
            if service_urn:
                login_services[login].add(service_urn)
            else:
                login_services.setdefault(login, set())

        if service_urn is None:
            diagnostics["unattributed_statements"] += 1
            continue

        if not include_spanned and service_urn in spanned:
            diagnostics["covered_by_db_span"] += 1
            continue

        minute = minute_bucket(
            row.get("observed_at")
            or row.get("observedAt")
            or row.get("bucket_start")
            or row.get("timestamp")
        )
        if not minute:
            diagnostics["missing_timestamps"] += 1
            continue

        db_name = row.get("datname") or default_db
        ns_urn = resolve("db.namespace", db_name) or f"postgres://astronomy-db/{db_name}"
        qid = row.get("queryid") or f"row-{idx}"
        raw_ref = f"{raw_ref_prefix}/{qid}"
        calls = row.get("calls")
        repeat = int(calls) if isinstance(calls, int) and not isinstance(calls, bool) and calls > 1 else 1

        for acc in sql_res.accesses:
            tbl_urn = resolve_table_urn(acc.table, resolver=resolve, default_namespace_urn=ns_urn)
            if not tbl_urn:
                diagnostics["unresolved_endpoints"] += 1
                continue
            observations.append(
                AccessObservation(
                    from_urn=service_urn,
                    to_urn=tbl_urn,
                    edge_type=acc.verb,
                    minute=minute,
                    raw_ref=raw_ref,
                    columns=acc.columns,
                    count=repeat,
                )
            )

        derives_by_pair: dict[tuple[str, str], list[dict]] = defaultdict(list)
        for deriv in sql_res.derivations:
            from_urn = resolve_table_urn(deriv.from_table, resolver=resolve, default_namespace_urn=ns_urn)
            to_urn = resolve_table_urn(deriv.to_table, resolver=resolve, default_namespace_urn=ns_urn)
            if not from_urn or not to_urn:
                continue
            el: dict = {
                "from": deriv.from_column,
                "to": deriv.to_column,
                "class": deriv.dep_class,
                "subtype": deriv.subtype,
            }
            if deriv.expr_hash:
                el["exprHash"] = deriv.expr_hash
            derives_by_pair[(from_urn, to_urn)].append(el)

        for (from_urn, to_urn), elems in sorted(derives_by_pair.items()):
            observations.append(
                AccessObservation(
                    from_urn=from_urn,
                    to_urn=to_urn,
                    edge_type="DERIVES",
                    minute=minute,
                    raw_ref=raw_ref,
                    elements=tuple(elems),
                    count=repeat,
                )
            )

    events = build_access_events(
        observations,
        producer="lineage-collectors/access-history-postgres@0.1.0",
        evidence_source="access_history",
    )
    findings = _build_hygiene_findings(login_services, resolve)
    return AccessHistoryResult(events=events, diagnostics=dict(diagnostics), hygiene_findings=findings)


def collect_postgres_access(
    *,
    capture_dir: str | Path | None = None,
    export_documents: Mapping[str, list[dict]] | None = None,
    pg_stat_rows: Iterable[Mapping] = (),
    resolver: Resolver | None = None,
    table_rules: Sequence[TableOwnershipRule] = DEFAULT_TABLE_RULES,
    workload_map: Mapping[str, str] | None = None,
) -> AccessHistoryResult:
    """Combine Postgres ``db_span`` and ``pg_stat_statements`` with ``db_span`` precedence."""
    resolve = resolver or Resolver()
    span_result = (
        collect_db_spans(capture_dir, export_documents=export_documents, resolver=resolve)
        if (capture_dir is not None or export_documents is not None)
        else AccessHistoryResult()
    )
    spanned_services = {
        normalize(ev["edge"]["from"]["namespace"] + "/" + ev["edge"]["from"]["name"])
        for ev in span_result.events
        if ev["edge"]["type"] in ("READS", "WRITES")
    }
    stat_result = (
        collect_pg_stat_statements(
            pg_stat_rows,
            resolver=resolve,
            spanned_services=spanned_services,
            table_rules=table_rules,
            workload_map=workload_map,
        )
        if pg_stat_rows
        else AccessHistoryResult()
    )

    combined_diag = Counter(span_result.diagnostics)
    combined_diag.update(stat_result.diagnostics)

    # Merge hygiene findings per login
    by_login: dict[str, set[str]] = defaultdict(set)
    for finding in (*span_result.hygiene_findings, *stat_result.hygiene_findings):
        by_login[finding.login].update(finding.services)
    findings = _build_hygiene_findings(by_login, resolve)

    return AccessHistoryResult(
        events=[*span_result.events, *stat_result.events],
        diagnostics=dict(combined_diag),
        hygiene_findings=findings,
    )


class PostgresAccessHistorySource:
    """``AccessHistorySource`` adapter for Postgres ``db_span`` + ``pg_stat_statements``."""

    def __init__(self, *, resolver: Resolver | None = None):
        self.resolver = resolver or Resolver()

    def collect(
        self,
        *,
        capture_dir: str | Path | None = None,
        export_documents: Mapping[str, list[dict]] | None = None,
        pg_stat_rows: Iterable[Mapping] = (),
    ) -> AccessHistoryResult:
        return collect_postgres_access(
            capture_dir=capture_dir,
            export_documents=export_documents,
            pg_stat_rows=pg_stat_rows,
            resolver=self.resolver,
        )
