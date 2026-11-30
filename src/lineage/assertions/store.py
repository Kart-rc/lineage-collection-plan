"""Data-quality and contract assertion ingestion store (WP-40, IR-1, IR-3)."""
from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from datetime import datetime, timezone
import re
from typing import Any, Iterable, Mapping

from lineage.evidence import validate_event
from lineage.urn import normalize

_CHECK_ID_RE = re.compile(r"[^a-z0-9-]+")
_PRODUCER_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]*@[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]+)?$")
DEFAULT_GATE_PRODUCER = "lineage-services/gate@0.1.0"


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


def _safe_check_id(raw: Any) -> str:
    cleaned = _CHECK_ID_RE.sub("-", str(raw or "odcs-contract-gate").lower()).strip("-")
    return cleaned or "odcs-contract-gate"


class AssertionStore:
    """Validates, normalizes, attaches, and queues QUALITY_ASSERTION events.

    Assertions targeting unknown nodes are queued without loss until
    ``register_node`` or ``register_nodes`` registers that node URN.
    """

    def __init__(self, known_nodes: Iterable[str] | None = None):
        self._known_nodes: set[str] = {normalize(n) for n in (known_nodes or ())}
        self._attached: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._pending: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._seen: dict[tuple[Any, ...], dict[str, Any]] = {}

    @property
    def known_nodes(self) -> frozenset[str]:
        return frozenset(self._known_nodes)

    def ingest(self, event: Mapping[str, Any]) -> dict[str, Any]:
        """Validate and ingest a QUALITY_ASSERTION envelope (or CONTRACT_BREACH payload)."""
        if not isinstance(event, Mapping):
            raise TypeError(f"Expected mapping event, got {type(event).__name__}")
        if event.get("eventType") == "CONTRACT_BREACH" or (
            "eventType" not in event
            and (
                any(k in event for k in ("contract", "contract_id", "breach", "element"))
                or ("rule" in event and "to" in event)
            )
        ):
            return self.ingest_contract_breach(event)

        raw = dict(event)
        validate_event(raw)
        if raw.get("eventType") != "QUALITY_ASSERTION":
            raise ValueError(f"AssertionStore only accepts QUALITY_ASSERTION events, got {raw.get('eventType')!r}")

        assertion = raw["assertion"]
        node = normalize(assertion["node"])
        reader = normalize(assertion["reader"]) if assertion.get("reader") else None
        event_time = _iso_utc(_parse_ts(raw["eventTime"]))
        window = {
            "start": _iso_utc(_parse_ts(assertion["window"]["start"])),
            "end": _iso_utc(_parse_ts(assertion["window"]["end"])),
        }

        record: dict[str, Any] = {
            "check": str(assertion["check"]),
            "node": node,
            "result": str(assertion["result"]),
            "window": window,
            "eventTime": event_time,
            "producer": str(raw["producer"]),
        }
        if reader is not None:
            record["reader"] = reader
        if "values" in assertion:
            record["values"] = deepcopy(assertion["values"])
        if "rule" in assertion:
            record["rule"] = str(assertion["rule"])

        dedup_key = (
            record["check"],
            record["node"],
            record.get("reader"),
            record["result"],
            window["start"],
            window["end"],
            event_time,
        )
        if dedup_key in self._seen:
            return deepcopy(self._seen[dedup_key])

        self._seen[dedup_key] = record
        if node in self._known_nodes:
            self._attached[node].append(record)
        else:
            self._pending[node].append(record)
        return deepcopy(record)

    def ingest_all(self, events: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return [self.ingest(ev) for ev in events]

    def ingest_contract_breach(self, breach: Mapping[str, Any]) -> dict[str, Any]:
        """Adapt a WP-34 CONTRACT_BREACH or gate failure dict into a QUALITY_ASSERTION."""
        payload = breach.get("breach") if isinstance(breach.get("breach"), Mapping) else breach
        raw_node = (
            payload.get("node")
            or payload.get("urn")
            or payload.get("dataset")
            or payload.get("target")
            or payload.get("element")
            or payload.get("to")
        )
        if not raw_node:
            raise ValueError("Contract breach payload is missing target node/urn")
        node = normalize(str(raw_node))

        check_id = _safe_check_id(
            payload.get("check")
            or payload.get("contract_id")
            or payload.get("contract")
            or ("must-not-flow" if isinstance(payload.get("rule"), Mapping) else None)
            or "odcs-contract-gate"
        )
        raw_res = str(payload.get("result") or "fail").strip().lower()
        if raw_res in {"fail", "block", "blocked", "breach", "violated", "error"}:
            result = "fail"
        elif raw_res in {"pass", "ok", "allow", "allowed"}:
            result = "pass"
        else:
            result = "no_data"

        raw_ts = payload.get("eventTime") or payload.get("at") or payload.get("timestamp") or breach.get("eventTime")
        event_dt = _parse_ts(raw_ts) if raw_ts is not None else datetime.now(timezone.utc)
        event_time = _iso_utc(event_dt)

        raw_win = payload.get("window")
        if isinstance(raw_win, Mapping) and raw_win.get("start") and raw_win.get("end"):
            window = {
                "start": _iso_utc(_parse_ts(raw_win["start"])),
                "end": _iso_utc(_parse_ts(raw_win["end"])),
            }
        else:
            window = {"start": event_time, "end": event_time}

        raw_producer = str(breach.get("producer") or payload.get("producer") or DEFAULT_GATE_PRODUCER)
        producer = raw_producer if _PRODUCER_RE.fullmatch(raw_producer) else DEFAULT_GATE_PRODUCER

        assertion_body: dict[str, Any] = {
            "check": check_id,
            "node": node,
            "result": result,
            "window": window,
        }
        if payload.get("reader") and str(payload["reader"]).startswith("svc://"):
            assertion_body["reader"] = normalize(str(payload["reader"]))
        if isinstance(payload.get("values"), Mapping):
            assertion_body["values"] = dict(payload["values"])
        raw_rule = payload.get("rule")
        if isinstance(raw_rule, Mapping):
            rule_text = payload.get("why") or payload.get("reason") or raw_rule.get("why")
        else:
            rule_text = raw_rule or payload.get("why") or payload.get("reason")
            if not rule_text and payload.get("contract") and payload.get("kind"):
                rule_text = f"{payload['contract']}: {payload['kind']}"
        if rule_text:
            assertion_body["rule"] = str(rule_text)

        envelope = {
            "schemaVersion": "2",
            "eventType": "QUALITY_ASSERTION",
            "eventTime": event_time,
            "producer": producer,
            "assertion": assertion_body,
        }
        return self.ingest(envelope)

    def register_node(self, node_urn: str) -> list[dict[str, Any]]:
        """Register a node URN and attach any queued assertions targeting it."""
        node = normalize(node_urn)
        self._known_nodes.add(node)
        queued = self._pending.pop(node, [])
        if queued:
            self._attached[node].extend(queued)
        return deepcopy(queued)

    def register_nodes(self, node_urns: Iterable[str]) -> int:
        """Register multiple node URNs and return count of newly attached assertions."""
        attached_count = 0
        for node_urn in node_urns:
            attached_count += len(self.register_node(node_urn))
        return attached_count

    def for_node(
        self,
        node_urn: str,
        *,
        result: str | None = None,
        window_from: str | None = None,
        window_to: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return attached assertions for ``node_urn``, optionally filtered."""
        node = normalize(node_urn)
        from_dt = _parse_ts(window_from) if window_from is not None else None
        to_dt = _parse_ts(window_to) if window_to is not None else None

        out: list[dict[str, Any]] = []
        for rec in self._attached.get(node, ()):
            if result is not None and rec["result"] != result:
                continue
            if from_dt is not None or to_dt is not None:
                ev_dt = _parse_ts(rec["eventTime"])
                if from_dt is not None and ev_dt < from_dt:
                    continue
                if to_dt is not None and ev_dt > to_dt:
                    continue
            out.append(deepcopy(rec))
        return out

    def latest_for_node(self, node_urn: str) -> dict[str, Any] | None:
        items = self.for_node(node_urn)
        if not items:
            return None
        items.sort(key=lambda rec: (_parse_ts(rec["eventTime"]), rec["check"]))
        return items[-1]

    def pending_unknown(self) -> list[dict[str, Any]]:
        """Return all queued assertions waiting for unknown nodes to be registered."""
        items = [rec for recs in self._pending.values() for rec in recs]
        items.sort(key=lambda rec: (_parse_ts(rec["eventTime"]), rec["node"], rec["check"]))
        return deepcopy(items)

    def queued_count(self, node_urn: str | None = None) -> int:
        if node_urn is None:
            return sum(len(recs) for recs in self._pending.values())
        return len(self._pending.get(normalize(node_urn), ()))

    def failing_nodes(
        self,
        *,
        window_from: str | None = None,
        window_to: str | None = None,
    ) -> set[str]:
        """Return normalized URNs of known nodes that have failing assertions."""
        from_dt = _parse_ts(window_from) if window_from is not None else None
        to_dt = _parse_ts(window_to) if window_to is not None else None
        failing: set[str] = set()
        for node, recs in self._attached.items():
            for rec in recs:
                if rec["result"] != "fail":
                    continue
                ev_dt = _parse_ts(rec["eventTime"])
                if from_dt is not None and ev_dt < from_dt:
                    continue
                if to_dt is not None and ev_dt > to_dt:
                    continue
                failing.add(node)
                break
        return failing

    def all_attached(self) -> list[dict[str, Any]]:
        items = [rec for recs in self._attached.values() for rec in recs]
        items.sort(key=lambda rec: (_parse_ts(rec["eventTime"]), rec["node"], rec["check"]))
        return deepcopy(items)


AssertionManager = AssertionStore

__all__ = [
    "AssertionManager",
    "AssertionStore",
    "DEFAULT_GATE_PRODUCER",
]
