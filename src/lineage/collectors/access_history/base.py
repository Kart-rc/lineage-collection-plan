"""Shared protocols, result dataclasses, timestamp bucketing, and envelope-v2 builder (WP-26)."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import re
from typing import Iterable, Mapping, Protocol, runtime_checkable

from lineage.catalog import dataset_ref
from lineage.evidence import prepare_event
from lineage.resolve import Resolver, is_ip
from lineage.urn import normalize, parse
from sqlglot.dialects.postgres import Postgres

SAFE_WORKLOAD_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")
LOGIN_ALIAS_KINDS = ("db.user", "db.username", "db.login", "user.name")
DEFAULT_WORKLOAD_ALIASES = {
    "dbt": "analytics_dbt",
    "dbt-core": "analytics_dbt",
    "dbt-postgres": "analytics_dbt",
    "analytics_dbt": "analytics_dbt",
}
_DEFAULT_COMMENT_DIALECT = Postgres()


def extract_json_workload_tag(raw_json: str) -> str | None:
    """Extract only safe workload/app identifier from a JSON tag object."""
    if not isinstance(raw_json, str):
        return None
    stripped = raw_json.strip()
    if not (stripped.startswith("{") and stripped.endswith("}")):
        return None
    try:
        payload = json.loads(stripped)
    except (ValueError, TypeError):
        return None
    if not isinstance(payload, dict):
        return None
    for key in ("app", "service", "workload", "dbt_project"):
        val = payload.get(key)
        if isinstance(val, str):
            candidate = val.strip()
            if candidate and SAFE_WORKLOAD_TAG_RE.fullmatch(candidate):
                return candidate
    return None


def extract_comment_workload(sql_text: str, *, dialect=None) -> str | None:
    """Extract only safe workload/app identifier from tokenized SQL comments; never inspect string literals."""
    if not isinstance(sql_text, str) or not sql_text.strip():
        return None
    sql_dialect = dialect or _DEFAULT_COMMENT_DIALECT
    try:
        tokens = sql_dialect.tokenize(sql_text)
    except Exception:
        return None
    for token in tokens:
        for comment in token.comments or ():
            tag = extract_json_workload_tag(comment)
            if tag:
                return tag
    return None


def is_known_login(candidate: str, resolver: Resolver) -> bool:
    cand_lower = candidate.lower()
    known_logins = {
        val.lower()
        for (kind, val) in resolver.exact
        if kind in LOGIN_ALIAS_KINDS and isinstance(val, str)
    }
    if cand_lower in known_logins:
        return True
    if "://" in candidate:
        try:
            parsed = parse(candidate)
            if parsed.name and parsed.name.lower() in known_logins:
                return True
        except ValueError:
            return True
    return False


def resolve_workload_urn(
    tag: str | None,
    *,
    resolver: Resolver,
    workload_map: Mapping[str, str] | None = None,
    row_login: str | None = None,
) -> str | None:
    if not tag or not isinstance(tag, str):
        return None
    clean = tag.strip()
    if not clean or not SAFE_WORKLOAD_TAG_RE.fullmatch(clean) or is_ip(clean):
        return None
    if is_known_login(clean, resolver):
        return None

    canonical_name = DEFAULT_WORKLOAD_ALIASES.get(clean.lower(), clean)
    is_explicit_workload = (
        bool(workload_map and clean in workload_map)
        or clean.lower() in DEFAULT_WORKLOAD_ALIASES
        or ("service.name", clean) in resolver.exact
        or ("service.name", canonical_name) in resolver.exact
    )
    if row_login and not is_explicit_workload:
        login_lower = row_login.strip().lower()
        if clean.lower() == login_lower:
            return None
        if "://" in clean:
            try:
                if parse(clean).name.lower() == login_lower:
                    return None
            except ValueError:
                return None

    if workload_map and clean in workload_map:
        mapped = workload_map[clean]
        if not isinstance(mapped, str) or not mapped.strip() or is_ip(mapped):
            return None
        mapped_clean = mapped.strip()
        if is_known_login(mapped_clean, resolver):
            return None
        return normalize(mapped_clean) if "://" in mapped_clean else resolver("service.name", mapped_clean)
    if "://" in canonical_name:
        res = resolver.resolve("service.name", canonical_name)
        return res.urn
    return resolver("service.name", canonical_name)


@dataclass(frozen=True)
class HygieneFinding:
    kind: str
    login: str
    services: tuple[str, ...]
    detail: str
    observed_at: str | None = None


@dataclass
class AccessHistoryResult:
    events: list[dict] = field(default_factory=list)
    diagnostics: dict[str, int] = field(default_factory=dict)
    hygiene_findings: list[HygieneFinding] = field(default_factory=list)


@runtime_checkable
class AccessHistorySource(Protocol):
    """Protocol implemented by Postgres, Snowflake, and Databricks access-history adapters."""

    def collect(self, *args, **kwargs) -> AccessHistoryResult: ...


def minute_bucket(value) -> str | None:
    """Floor nanosecond integers, epoch seconds, datetimes, or ISO-8601 strings to 1-minute UTC ISO."""
    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, datetime):
            dt = value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
            seconds = int(dt.timestamp())
        elif isinstance(value, int) or (isinstance(value, str) and value.strip().isdigit()):
            raw_int = int(value)
            # Heuristic: >= 1e14 is nanoseconds, >= 1e11 is milliseconds, otherwise seconds
            if raw_int >= 100_000_000_000_000:
                seconds = raw_int // 1_000_000_000
            elif raw_int >= 100_000_000_000:
                seconds = raw_int // 1_000
            else:
                seconds = raw_int
        elif isinstance(value, float):
            seconds = int(value)
        elif isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            seconds = int(dt.timestamp())
        else:
            return None
        floored = seconds - (seconds % 60)
        return datetime.fromtimestamp(floored, timezone.utc).isoformat().replace("+00:00", "Z")
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def resolve_table_urn(
    table: str,
    *,
    resolver: Resolver,
    default_namespace_urn: str = "postgres://astronomy-db/astronomy_db",
    db_kind: str = "db.table",
) -> str | None:
    """Resolve a table reference via ``Resolver``, falling back to ``default_namespace_urn`` for unaliased tables."""
    if not isinstance(table, str) or not table.strip():
        return None
    clean = table.strip()
    if "://" in clean:
        res = resolver.resolve(db_kind, clean)
        return res.urn
    res = resolver.resolve(db_kind, clean)
    if res.status == "resolved" and res.urn:
        return res.urn
    if res.status == "non_entity":
        return None
    # Unaliased table inside a known DB namespace (e.g. analytics_staging.stg_orders)
    parts = clean.split(".")
    if len(parts) == 2:
        return normalize(f"{default_namespace_urn}.{clean}")
    if len(parts) >= 3:
        scheme_rest = default_namespace_urn.split("://", 1)
        scheme = scheme_rest[0]
        authority = scheme_rest[1].split("/", 1)[0]
        return normalize(f"{scheme}://{authority}/{clean}")
    return None


@dataclass(frozen=True)
class AccessObservation:
    from_urn: str
    to_urn: str
    edge_type: str  # "READS", "WRITES", or "DERIVES"
    minute: str
    raw_ref: str
    columns: tuple[str, ...] = ()
    elements: tuple[dict, ...] = ()
    count: int = 1


def build_access_events(
    observations: Iterable[AccessObservation],
    *,
    producer: str,
    evidence_source: str,
) -> list[dict]:
    """Roll up observations per 1-minute UTC bucket and validate every event via ``prepare_event``."""
    buckets: dict[tuple[str, str, str, str], dict] = {}
    for obs in observations:
        if not obs.from_urn or not obs.to_urn or not obs.minute:
            continue
        from_urn = normalize(obs.from_urn)
        to_urn = normalize(obs.to_urn)
        key = (from_urn, to_urn, obs.edge_type, obs.minute)
        bucket = buckets.setdefault(
            key,
            {
                "count": 0,
                "columns": set(),
                "elements": {},
                "rawRef": obs.raw_ref,
            },
        )
        bucket["count"] += max(1, obs.count)
        bucket["columns"].update(c for c in obs.columns if c)
        for el in obs.elements:
            el_key = (
                el.get("from"),
                el.get("to"),
                el["class"],
                el["subtype"],
                bool(el.get("masking", False)),
                el.get("exprHash"),
            )
            bucket["elements"][el_key] = dict(el)

    events: list[dict] = []
    for (from_urn, to_urn, edge_type, minute), bucket in sorted(buckets.items()):
        edge: dict = {
            "type": edge_type,
            "from": dataset_ref(from_urn),
            "to": dataset_ref(to_urn),
        }
        if edge_type in ("READS", "WRITES") and bucket["columns"]:
            edge["columns"] = sorted(bucket["columns"])
        if edge_type == "DERIVES":
            if bucket["elements"]:
                ordered = [
                    bucket["elements"][k]
                    for k in sorted(
                        bucket["elements"],
                        key=lambda item: (
                            item[0] or "",
                            item[1] or "",
                            item[2],
                            item[3],
                            item[4],
                            item[5] or "",
                        ),
                    )
                ]
                edge["elements"] = ordered
            else:
                edge["opaque"] = [{"reason": "OTHER", "detail": "Dataset-level derivation without column mapping"}]

        events.append(
            prepare_event(
                {
                    "schemaVersion": "2",
                    "eventType": "EVIDENCE",
                    "eventTime": minute,
                    "producer": producer,
                    "edge": edge,
                    "evidence": {
                        "source": evidence_source,
                        "observedAt": minute,
                        "count": bucket["count"],
                        "rawRef": bucket["rawRef"],
                        "replaces": "none",
                    },
                }
            )
        )
    return events
