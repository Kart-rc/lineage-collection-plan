"""Change-event timeline and silent DB-lock span extractor (WP-41, IR-2, D29, D38, XC-1)."""
from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Iterable, Mapping, Sequence

from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel

from lineage.collectors.access_history.sql import _MetadataPostgresParser
from lineage.evidence import validate_event
from lineage.graph import content_hash
from lineage.resolve import Resolver
from lineage.urn import normalize

DEFAULT_TIMELINE_PRODUCER = "lineage-twin/flip@0.1.0"
DEFAULT_LOCK_PRODUCER = "lineage-collectors/access-history-postgres@0.1.0"
_PG_DIALECT = Postgres()
_LOCK_BODY_RE = re.compile(
    r"^\s*(?:TABLE\s+)?((?:ONLY\s+)?[A-Za-z_\"][A-Za-z0-9_.\"]*"
    r"(?:\s*,\s*(?:ONLY\s+)?[A-Za-z_\"][A-Za-z0-9_.\"]*)*)"
    r"(?:\s+IN\s+(ACCESS\s+EXCLUSIVE|SHARE\s+ROW\s+EXCLUSIVE|SHARE\s+UPDATE\s+EXCLUSIVE"
    r"|ROW\s+EXCLUSIVE|ROW\s+SHARE|EXCLUSIVE|SHARE|ACCESS\s+SHARE)\s+MODE)?"
    r"(?:\s+NOWAIT)?\s*;?\s*$",
    re.IGNORECASE,
)


def _strip_sql_comments(sql_text: str) -> str:
    """Strip SQL ``--`` line comments and ``/* ... */`` block comments outside quoted identifiers/strings."""
    out: list[str] = []
    i = 0
    n = len(sql_text)
    while i < n:
        ch = sql_text[i]
        if ch in ("'", '"'):
            quote = ch
            out.append(ch)
            i += 1
            while i < n:
                c = sql_text[i]
                out.append(c)
                i += 1
                if c == quote:
                    if i < n and sql_text[i] == quote:
                        out.append(sql_text[i])
                        i += 1
                    else:
                        break
            continue
        if ch == "-" and i + 1 < n and sql_text[i + 1] == "-":
            nl = sql_text.find("\n", i + 2)
            out.append(" ")
            i = n if nl == -1 else nl + 1
            continue
        if ch == "/" and i + 1 < n and sql_text[i + 1] == "*":
            depth = 1
            j = i + 2
            while j + 1 < n and depth > 0:
                c0 = sql_text[j]
                if c0 == "/" and sql_text[j + 1] == "*":
                    depth += 1
                    j += 2
                elif c0 == "*" and sql_text[j + 1] == "/":
                    depth -= 1
                    j += 2
                else:
                    j += 1
            out.append(" ")
            i = n if depth > 0 else j
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    else:
        raise ValueError(f"Expected ISO timestamp, got {type(value).__name__}")
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include a timezone")
    return dt.astimezone(timezone.utc)


def _iso_utc(dt: datetime) -> str:
    utc = dt.astimezone(timezone.utc)
    if utc.microsecond:
        return utc.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return utc.isoformat(timespec="seconds").replace("+00:00", "Z")


def _extract_span_attrs(span: Mapping[str, Any]) -> dict[str, Any]:
    raw_attrs = span.get("attributes")
    if isinstance(raw_attrs, Mapping):
        return dict(raw_attrs)
    out: dict[str, Any] = {}
    if isinstance(raw_attrs, Sequence):
        for item in raw_attrs:
            if not isinstance(item, Mapping):
                continue
            key = item.get("key")
            value = item.get("value")
            if not key:
                continue
            if isinstance(value, Mapping):
                out[str(key)] = next(iter(value.values()), None)
            else:
                out[str(key)] = value
    return out


def _span_timestamp(span: Mapping[str, Any]) -> str:
    for key in ("startTimeUnixNano", "endTimeUnixNano"):
        raw = span.get(key)
        if raw is not None:
            ns = int(raw)
            dt = datetime.fromtimestamp(ns / 1e9, tz=timezone.utc)
            return _iso_utc(dt)
    for key in ("at", "eventTime", "timestamp"):
        if span.get(key):
            return _iso_utc(_parse_ts(span[key]))
    return _iso_utc(datetime.now(timezone.utc))


def _parse_lock_statements(sql_text: str) -> list[tuple[str, str]]:
    """Silently extract ``[(table_name, lock_mode), ...]`` from a Postgres LOCK TABLE statement.

    Uses ``_MetadataPostgresParser`` with ``ErrorLevel.IMMEDIATE`` and
    ``error_message_context=0`` so SQLGlot never logs or echoes raw SQL (XC-1).
    """
    if not isinstance(sql_text, str) or not sql_text.strip():
        return []
    cleaned_sql = _strip_sql_comments(sql_text).strip()
    if not cleaned_sql:
        return []
    try:
        tokens = _PG_DIALECT.tokenize(cleaned_sql)
        parser = _MetadataPostgresParser(
            dialect=_PG_DIALECT,
            error_level=ErrorLevel.IMMEDIATE,
            error_message_context=0,
        )
        statements = parser.parse(tokens, cleaned_sql)
    except Exception:
        return []

    parsed_locks: list[tuple[str, str]] = []
    for stmt in statements or ():
        if stmt is None:
            continue
        if isinstance(stmt, exp.Command) and str(stmt.this or "").strip().upper() == "LOCK":
            expr = stmt.expression
            body = ""
            if isinstance(expr, exp.Literal):
                body = str(expr.this or "")
            elif expr is not None:
                body = str(expr.name or expr.this or "")
            body = _strip_sql_comments(body).strip()
            match = _LOCK_BODY_RE.match(body)
            if not match:
                continue
            raw_mode = match.group(2) or "ACCESS EXCLUSIVE"
            lock_mode = " ".join(raw_mode.upper().split())
            for raw_tbl in match.group(1).split(","):
                tbl = re.sub(r"^\s*ONLY\s+", "", raw_tbl.strip(), flags=re.IGNORECASE).strip()
                if tbl:
                    parsed_locks.append((tbl, lock_mode))
    return parsed_locks


def _parse_lock_statement(sql_text: str) -> tuple[str, str] | None:
    locks = _parse_lock_statements(sql_text)
    return locks[0] if locks else None


def _resolve_pg_table_urn(
    table_ident: str,
    *,
    db_namespace: str,
    resolver: Resolver,
) -> str:
    clean = table_ident.replace('"', "").strip()
    parts = [p for p in clean.split(".") if p]
    candidates = [table_ident.strip(), clean]
    if len(parts) >= 2:
        candidates.append(".".join(parts[-2:]))
    for cand in candidates:
        resolved = resolver("db.table", cand)
        if resolved:
            return resolved
    ns_urn = resolver("db.namespace", db_namespace) or f"postgres://astronomy-db/{db_namespace}"
    if len(parts) >= 3 and parts[0] == db_namespace:
        return normalize(f"postgres://astronomy-db/{'.'.join(parts)}")
    return normalize(f"{ns_urn}.{clean}")


def extract_db_lock_change_events(
    span: Mapping[str, Any],
    *,
    service_name: str | None = None,
    db_namespace: str | None = None,
    resolver: Resolver | None = None,
    producer: str = DEFAULT_LOCK_PRODUCER,
) -> list[dict[str, Any]]:
    """Extract all envelope-v2 ``CHANGE_EVENT``s from a ``LOCK TABLE ...`` Postgres OTLP span."""
    if not isinstance(span, Mapping):
        return []
    attrs = _extract_span_attrs(span)
    system = attrs.get("db.system.name") or attrs.get("db.system")
    if system is not None and str(system).lower() not in {"postgresql", "postgres"}:
        return []
    sql_text = attrs.get("db.query.text") or attrs.get("db.statement") or ""
    parsed_locks = _parse_lock_statements(str(sql_text))
    if not parsed_locks:
        return []

    res = resolver or Resolver()
    ns = str(db_namespace or attrs.get("db.namespace") or "astronomy_db")
    at_iso = _span_timestamp(span)
    svc = service_name or attrs.get("service.name")
    actor_urn: str | None = None
    if svc:
        actor_urn = res("service.name", str(svc)) or (
            normalize(str(svc)) if "://" in str(svc) else normalize(f"svc://otel-demo/{svc}")
        )

    events: list[dict[str, Any]] = []
    for table_ident, lock_mode in parsed_locks:
        if lock_mode not in {"ACCESS EXCLUSIVE", "EXCLUSIVE"}:
            continue
        subject_urn = _resolve_pg_table_urn(table_ident, db_namespace=ns, resolver=res)
        change: dict[str, Any] = {
            "kind": "config_change",
            "subject": subject_urn,
            "at": at_iso,
            "from": "unlocked",
            "to": lock_mode,
        }
        if actor_urn:
            change["actor"] = actor_urn

        event = {
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": at_iso,
            "producer": producer,
            "change": change,
        }
        validate_event(event)
        events.append(event)
    return events


def extract_db_lock_change_event(
    span: Mapping[str, Any],
    *,
    service_name: str | None = None,
    db_namespace: str | None = None,
    resolver: Resolver | None = None,
    producer: str = DEFAULT_LOCK_PRODUCER,
) -> dict[str, Any] | None:
    """Extract the first envelope-v2 ``CHANGE_EVENT`` from a ``LOCK TABLE ...`` Postgres OTLP span."""
    events = extract_db_lock_change_events(
        span,
        service_name=service_name,
        db_namespace=db_namespace,
        resolver=resolver,
        producer=producer,
    )
    return events[0] if events else None


ingest_db_span = extract_db_lock_change_event


def extract_db_lock_events_from_capture(
    capture_dir: str | Path | None = None,
    *,
    export_documents: Mapping[str, list[dict[str, Any]]] | None = None,
    resolver: Resolver | None = None,
) -> list[dict[str, Any]]:
    """Scan OTLP ``traces.jsonl`` for Postgres ``LOCK TABLE ... ACCESS EXCLUSIVE`` spans."""
    res = resolver or Resolver()
    docs: list[Mapping[str, Any]] = []
    if export_documents is not None:
        docs.extend(d for d in export_documents.get("traces.jsonl", ()) if isinstance(d, Mapping))
    elif capture_dir is not None:
        traces_path = Path(capture_dir) / "traces.jsonl"
        if traces_path.is_file():
            with traces_path.open(encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    try:
                        doc = json.loads(line)
                    except ValueError:
                        continue
                    if isinstance(doc, Mapping):
                        docs.append(doc)
    else:
        raise ValueError("Either capture_dir or export_documents must be supplied")

    events: list[dict[str, Any]] = []
    seen_spans: set[tuple[str, str]] = set()
    for doc in docs:
        for rs in doc.get("resourceSpans") or ():
            res_attrs = _extract_span_attrs(rs.get("resource") or {})
            svc_name = res_attrs.get("service.name")
            for ss in rs.get("scopeSpans") or ():
                for span in ss.get("spans") or ():
                    if not isinstance(span, Mapping):
                        continue
                    tid, sid = span.get("traceId"), span.get("spanId")
                    if tid and sid:
                        ident = (str(tid), str(sid))
                        if ident in seen_spans:
                            continue
                        seen_spans.add(ident)
                    evs = extract_db_lock_change_events(
                        span,
                        service_name=str(svc_name) if svc_name else None,
                        resolver=res,
                    )
                    if evs:
                        events.extend(evs)
    return events


class ChangeTimeline:
    """Ingests CHANGE_EVENTs and joins flag changes to services via CONFIGURES edges (WP-41, D29)."""

    def __init__(self, flag_edges: Iterable[Mapping[str, Any] | tuple[str, str]] | None = None):
        self._flag_edges: dict[str, set[str]] = defaultdict(set)
        self._events: list[dict[str, Any]] = []
        self._seen: dict[tuple[Any, ...], dict[str, Any]] = {}
        self._markers: list[dict[str, Any]] = []
        if flag_edges is not None:
            self.register_flag_edges(flag_edges)

    @property
    def flag_edges(self) -> dict[str, set[str]]:
        return {k: set(v) for k, v in self._flag_edges.items()}

    @property
    def markers(self) -> list[dict[str, Any]]:
        return deepcopy(self._markers)

    def register_flag_edges(self, flag_edges: Iterable[Mapping[str, Any] | tuple[str, str]]) -> int:
        """Register ``CONFIGURES`` edges (``golden_graph['flag_edges']``, v2 edges, or pairs)."""
        added = 0
        for edge in flag_edges:
            flag_urn: str | None = None
            svc_urn: str | None = None
            if isinstance(edge, (tuple, list)) and len(edge) == 2:
                flag_urn = normalize(str(edge[0]))
                svc_urn = normalize(str(edge[1]))
            elif isinstance(edge, Mapping):
                if edge.get("eventType") == "EVIDENCE" and isinstance(edge.get("edge"), Mapping):
                    body = edge["edge"]
                else:
                    body = edge
                etype = body.get("type")
                if etype is not None and etype != "CONFIGURES":
                    continue
                src = body.get("from")
                dst = body.get("to")
                if isinstance(src, Mapping):
                    src = f"{src['namespace']}/{src['name']}"
                if isinstance(dst, Mapping):
                    dst = f"{dst['namespace']}/{dst['name']}"
                if src and dst:
                    flag_urn = normalize(str(src))
                    svc_urn = normalize(str(dst))
            if flag_urn and svc_urn and svc_urn not in self._flag_edges[flag_urn]:
                self._flag_edges[flag_urn].add(svc_urn)
                added += 1

        if added:
            for rec in self._events:
                if rec["kind"] == "flag_change":
                    rec["target_services"] = sorted(self._flag_edges.get(rec["subject"], ()))
        return added

    def ingest(self, event: Mapping[str, Any]) -> dict[str, Any] | None:
        """Ingest an envelope-v2 ``CHANGE_EVENT`` or legacy ``change-events*.jsonl`` row."""
        if not isinstance(event, Mapping):
            raise TypeError(f"Expected mapping event, got {type(event).__name__}")

        if event.get("kind") == "run_marker":
            at_iso = _iso_utc(_parse_ts(event["at"]))
            marker = {"at": at_iso, "kind": "run_marker", "note": str(event.get("note") or "")}
            self._markers.append(marker)
            return None

        if event.get("eventType") == "CHANGE_EVENT":
            raw = dict(event)
            validate_event(raw)
            chg = raw["change"]
            kind = str(chg["kind"])
            subject = normalize(str(chg["subject"]))
            at_iso = _iso_utc(_parse_ts(chg["at"]))
            from_val = chg.get("from")
            to_val = chg.get("to")
            producer = str(raw["producer"])
            change_obj = {
                "kind": kind,
                "subject": subject,
                "at": at_iso,
                "from": from_val,
                "to": to_val,
            }
            if chg.get("ref"):
                change_obj["ref"] = str(chg["ref"])
            if chg.get("actor"):
                change_obj["actor"] = str(chg["actor"])
            flag_name = subject.rsplit("/", 1)[-1] if subject.startswith("flag://") else None
            svc_name = subject.rsplit("/", 1)[-1] if subject.startswith("svc://") else None
        else:
            kind = str(event.get("kind") or "")
            if not kind:
                raise ValueError("Legacy change event missing 'kind'")
            raw_subject = event.get("urn") or event.get("subject")
            if not raw_subject:
                if event.get("flag"):
                    raw_subject = f"flag://otel-demo/{event['flag']}"
                elif event.get("service"):
                    raw_subject = f"svc://otel-demo/{event['service']}"
                else:
                    raise ValueError("Change event missing 'urn'/'subject'")
            subject = normalize(str(raw_subject))
            at_iso = _iso_utc(_parse_ts(event["at"]))
            from_val = event.get("from")
            to_val = event.get("to")
            producer = str(event.get("producer") or DEFAULT_TIMELINE_PRODUCER)
            change_obj = {
                "kind": kind,
                "subject": subject,
                "at": at_iso,
                "from": None if from_val is None else str(from_val),
                "to": None if to_val is None else str(to_val),
            }
            ref_val = event.get("ref") or event.get("via")
            if ref_val:
                change_obj["ref"] = str(ref_val)
            if event.get("actor"):
                change_obj["actor"] = str(event["actor"])
            envelope = {
                "schemaVersion": "2",
                "eventType": "CHANGE_EVENT",
                "eventTime": at_iso,
                "producer": producer,
                "change": change_obj,
            }
            validate_event(envelope)
            flag_name = str(event["flag"]) if event.get("flag") else (subject.rsplit("/", 1)[-1] if subject.startswith("flag://") else None)
            svc_name = str(event["service"]) if event.get("service") else (subject.rsplit("/", 1)[-1] if subject.startswith("svc://") else None)

        dedup_key = (kind, subject, at_iso, change_obj.get("from"), change_obj.get("to"))
        if dedup_key in self._seen:
            return deepcopy(self._seen[dedup_key])

        if kind == "flag_change":
            targets = sorted(self._flag_edges.get(subject, ()))
        elif subject.startswith("svc://"):
            targets = [subject]
        else:
            targets = []

        ev_id = str(event.get("id") or f"chg-{content_hash(list(dedup_key))[:12]}")
        record: dict[str, Any] = {
            "id": ev_id,
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": at_iso,
            "producer": producer,
            "kind": kind,
            "subject": subject,
            "at": at_iso,
            "from": change_obj.get("from"),
            "to": change_obj.get("to"),
            "target_services": targets,
            "change": change_obj,
        }
        if flag_name:
            record["flag"] = flag_name
        if svc_name:
            record["service"] = svc_name
        if "ref" in change_obj:
            record["ref"] = change_obj["ref"]
        if "actor" in change_obj:
            record["actor"] = change_obj["actor"]

        self._seen[dedup_key] = record
        self._events.append(record)
        return deepcopy(record)

    def ingest_jsonl(self, path: str | Path) -> list[dict[str, Any]]:
        ingested: list[dict[str, Any]] = []
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            res = self.ingest(item)
            if res is not None:
                ingested.append(res)
        return ingested

    def query_window(
        self,
        window_from: str,
        window_to: str,
        *,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return events with ``window_from <= at <= window_to`` (closed-inclusive)."""
        from_dt = _parse_ts(window_from)
        to_dt = _parse_ts(window_to)
        matched = []
        for rec in self._events:
            if kind is not None and rec["kind"] != kind:
                continue
            dt = _parse_ts(rec["at"])
            if from_dt <= dt <= to_dt:
                matched.append((dt, rec["id"], rec))
        matched.sort(key=lambda item: (item[0], item[1]))
        return [deepcopy(item[2]) for item in matched]

    def events_for_service(
        self,
        service_urn: str,
        *,
        window_from: str | None = None,
        window_to: str | None = None,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return change events targeting ``service_urn`` directly or via ``CONFIGURES`` flag edges."""
        svc = normalize(service_urn if "://" in service_urn else f"svc://otel-demo/{service_urn}")
        from_dt = _parse_ts(window_from) if window_from is not None else None
        to_dt = _parse_ts(window_to) if window_to is not None else None
        matched = []
        for rec in self._events:
            if kind is not None and rec["kind"] != kind:
                continue
            touches = (
                rec["subject"] == svc
                or svc in rec.get("target_services", ())
                or (rec["kind"] == "flag_change" and svc in self._flag_edges.get(rec["subject"], ()))
            )
            if not touches:
                continue
            dt = _parse_ts(rec["at"])
            if from_dt is not None and dt < from_dt:
                continue
            if to_dt is not None and dt > to_dt:
                continue
            matched.append((dt, rec["id"], rec))
        matched.sort(key=lambda item: (item[0], item[1]))
        return [deepcopy(item[2]) for item in matched]

    def all_events(self) -> list[dict[str, Any]]:
        ordered = sorted(self._events, key=lambda rec: (_parse_ts(rec["at"]), rec["id"]))
        return deepcopy(ordered)


Timeline = ChangeTimeline

__all__ = [
    "ChangeTimeline",
    "DEFAULT_LOCK_PRODUCER",
    "DEFAULT_TIMELINE_PRODUCER",
    "Timeline",
    "extract_db_lock_change_event",
    "extract_db_lock_change_events",
    "extract_db_lock_events_from_capture",
    "ingest_db_span",
]
