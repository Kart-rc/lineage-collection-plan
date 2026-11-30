"""Shared EDGE_CHANGE v1/v2 validation, chronological folding, and projection orchestration (WP-50, XC-4)."""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any, Iterable, Mapping, Protocol, Sequence

from jsonschema import Draft202012Validator, FormatChecker

from lineage.collectors.openlineage.facet import ColumnLineageEdge, validate_class_subtype
from lineage.config import schema
from lineage.diff import event_id
from lineage.urn import parse

ELIGIBLE_STATES = frozenset({"confirmed", "verified"})
EXCLUDED_STATES = frozenset({"candidate", "probable", "dormant", "retired", "disputed"})
DEFAULT_PRODUCER_URI = "https://lineage.internal/projections/0.1.0"
_SCHEMA_PATH = "factory/specs/changes/interfaces/lineage-changes.schema.json"


class CapacityLimitExceededError(ValueError):
    """Raised when strict capacity enforcement is enabled and a catalog cap is exceeded."""


@dataclass(frozen=True)
class ProjectedEdge:
    """Immutable projected element edge derived from folded ``EDGE_CHANGE`` records."""

    edge_key: str
    column_edge: ColumnLineageEdge
    state: str
    confidence: float
    valid_from: str
    recorded_at: str
    condition: str | None
    condition_state: str | None
    expression_hashes: tuple[str, ...]
    sources: tuple[str, ...]
    schema_version: str


@dataclass(frozen=True)
class FoldResult:
    """Result of folding ``EDGE_CHANGE`` v1/v2 records into active projected edges."""

    active: dict[str, ProjectedEdge]
    closed_keys: set[str]
    skipped_counts: dict[str, int]
    new_event_ids: list[str]
    closed_identities: set[tuple[str, str | None, str | None, bool | None]] = field(default_factory=set)


class CatalogProjectionAdapter(Protocol):
    """Protocol implemented by target catalog projection adapters."""

    target: str

    def project_edges(
        self,
        edges: Sequence[ProjectedEdge],
        *,
        closed_keys: Iterable[str] = (),
        event_time: str | None = None,
        strict_cap: bool = False,
        replace_all: bool = False,
    ) -> dict[str, Any]:
        """Project active ``ProjectedEdge`` items into a target catalog representation."""


@lru_cache(maxsize=1)
def _edge_change_validator() -> Draft202012Validator:
    return Draft202012Validator(schema(_SCHEMA_PATH), format_checker=FormatChecker())


def _json_safe_clone(value: Any) -> dict[str, Any]:
    """Convert a mapping into a fresh plain-JSON dict without mutating the input."""
    if not isinstance(value, Mapping):
        raise ValueError("Invalid EDGE_CHANGE event: expected a mapping object")
    return deepcopy(dict(value))


def _parse_recorded_at(ts: str | None) -> datetime:
    if not isinstance(ts, str) or not ts.strip():
        raise ValueError("Invalid EDGE_CHANGE event: missing recordedAt timestamp")
    try:
        dt = datetime.fromisoformat(ts.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("Invalid EDGE_CHANGE event: malformed recordedAt timestamp") from exc
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def validate_edge_change(event: Mapping) -> None:
    """Validate an ``EDGE_CHANGE`` v1/v2 event against ``lineage-changes.schema.json`` (XC-1 safe).

    Deliberately never echoes payload instance values in raised error messages.
    """
    if not isinstance(event, Mapping):
        raise ValueError("Invalid EDGE_CHANGE event: expected a mapping object")
    payload = dict(event)
    err = next(_edge_change_validator().iter_errors(payload), None)
    if err is not None:
        schema_loc = "/".join(str(part) for part in err.schema_path) or "root"
        raise ValueError(
            f"Invalid EDGE_CHANGE event: schema validation failed ({err.validator} at {schema_loc})"
        )
    edge = payload["edge"]
    if edge.get("type") == "DERIVES":
        has_class = "class" in edge and edge["class"] is not None
        has_subtype = "subtype" in edge and edge["subtype"] is not None
        if has_class != has_subtype:
            raise ValueError("Invalid EDGE_CHANGE edge: class and subtype must both be specified")
        if has_class and has_subtype:
            validate_class_subtype(edge["class"], edge["subtype"])


def _fold_identity(event: Mapping) -> tuple[str, str | None, str | None, bool]:
    edge = event["edge"]
    return (
        event["edgeKey"],
        edge.get("class"),
        edge.get("subtype"),
        bool(edge.get("masking", False)),
    )


def _matching_fold_keys(
    state_map: Mapping[tuple[str, str | None, str | None, bool], Any],
    event: Mapping,
) -> list[tuple[str, str | None, str | None, bool]]:
    ident = _fold_identity(event)
    edge = event["edge"]
    edge_key = event["edgeKey"]
    edge_class = edge.get("class")
    edge_subtype = edge.get("subtype")
    if edge_class is None or edge_subtype is None:
        matches = [k for k in state_map if k[0] == edge_key]
        if "masking" in edge:
            mask_val = bool(edge["masking"])
            matches = [k for k in matches if k[3] == mask_val]
        return matches or [ident]
    if ident in state_map:
        return [ident]
    if "masking" not in edge:
        matches = [
            k
            for k in state_map
            if k[0] == edge_key and k[1] == edge_class and k[2] == edge_subtype
        ]
        if matches:
            return matches
    return [ident]


def _to_projected_edge(event: Mapping, skipped: Counter[str]) -> ProjectedEdge | None:
    edge = event["edge"]
    etype = edge.get("type")
    if etype != "DERIVES":
        skipped["non_derives"] += 1
        return None

    current = event["current"]
    if event.get("change") == "closed" or current.get("validTo") is not None:
        skipped["closed_or_retired"] += 1
        return None

    state = current.get("state")
    if state not in ELIGIBLE_STATES:
        skipped[f"ineligible_state:{state}"] += 1
        return None

    condition_state = current.get("conditionState")
    if condition_state == "latent":
        skipped["latent_condition"] += 1
        return None

    dep_class = edge.get("class")
    subtype = edge.get("subtype")
    if not dep_class or not subtype:
        skipped["non_element_derives"] += 1
        return None
    validate_class_subtype(dep_class, subtype)

    try:
        from_parsed = parse(edge["from"])
        to_parsed = parse(edge["to"])
    except ValueError as exc:
        raise ValueError("Invalid EDGE_CHANGE event: invalid endpoint URN") from exc

    if not from_parsed.field:
        skipped["non_element_derives"] += 1
        return None
    to_field = None if dep_class == "INDIRECT" else to_parsed.field
    if dep_class == "DIRECT" and not to_field:
        skipped["non_element_derives"] += 1
        return None

    expr_hashes = tuple(current.get("expressionHashes") or ())
    expr_hash = expr_hashes[0] if expr_hashes else None

    column_edge = ColumnLineageEdge(
        from_namespace=from_parsed.namespace,
        from_name=from_parsed.name,
        from_field=from_parsed.field,
        to_namespace=to_parsed.namespace,
        to_name=to_parsed.name,
        to_field=to_field,
        dep_class=dep_class,
        subtype=subtype,
        masking=bool(edge.get("masking", False)),
        expr_hash=expr_hash,
    )
    return ProjectedEdge(
        edge_key=event["edgeKey"],
        column_edge=column_edge,
        state=state,
        confidence=float(current["confidence"]),
        valid_from=current["validFrom"],
        recorded_at=event["recordedAt"],
        condition=current.get("condition"),
        condition_state=condition_state,
        expression_hashes=expr_hashes,
        sources=tuple(current.get("sources") or ()),
        schema_version=str(event["schemaVersion"]),
    )


def fold_edge_changes(
    changes: Iterable[Mapping],
    *,
    seen_event_ids: set[str] | None = None,
    state_map: dict[Any, tuple[tuple[datetime, int], dict[str, Any]]] | None = None,
    start_seq: int = 0,
    validate: bool = True,
) -> FoldResult:
    """Validate, deduplicate by ``event_id``, fold chronologically, and filter eligible edges."""
    raw_items = list(changes)
    cloned_items: list[dict[str, Any]] = []
    skipped: Counter[str] = Counter()

    # Validate all incoming items before mutating state_map / seen_event_ids.
    for item in raw_items:
        clone = _json_safe_clone(item)
        if validate:
            validate_edge_change(clone)
        elif clone.get("eventType") != "EDGE_CHANGE":
            skipped["non_edge_change"] += 1
            continue
        _parse_recorded_at(clone.get("recordedAt"))
        cloned_items.append(clone)

    local_seen = seen_event_ids if seen_event_ids is not None else set()
    local_state = state_map if state_map is not None else {}

    new_events: list[tuple[datetime, int, str, dict[str, Any]]] = []
    batch_seen: set[str] = set()
    for offset, clone in enumerate(cloned_items):
        eid = event_id(clone)
        if eid in local_seen or eid in batch_seen:
            skipped["duplicate_event"] += 1
            continue
        batch_seen.add(eid)
        new_events.append((_parse_recorded_at(clone["recordedAt"]), start_seq + offset, eid, clone))

    new_events.sort(key=lambda entry: (entry[0], entry[1]))
    new_event_ids = [entry[2] for entry in new_events]

    matched_existing_keys: set[tuple[str, str | None, str | None, bool]] = set()
    for ts, seq_idx, _eid, clone in new_events:
        order_key = (ts, seq_idx)
        is_deactivating = clone.get("change") in ("closed", "condition_deactivated")
        targets = _matching_fold_keys(local_state, clone) if is_deactivating else [_fold_identity(clone)]
        for fold_key in targets:
            existing = local_state.get(fold_key)
            if existing is not None:
                matched_existing_keys.add(fold_key)
            if existing is None or order_key >= existing[0]:
                local_state[fold_key] = (order_key, clone)

    active: dict[str, ProjectedEdge] = {}
    active_edge_keys: set[str] = set()
    active_fold_idents: set[tuple[str, str | None, str | None, bool]] = set()
    inactive_edge_keys: set[str] = set()
    inactive_candidates: set[tuple[str, str | None, str | None, bool | None]] = set()

    for fold_key, (_order_key, latest_event) in sorted(local_state.items(), key=lambda entry: entry[1][0]):
        pe = _to_projected_edge(latest_event, skipped)
        if pe is None:
            edge_obj = latest_event.get("edge") or {}
            if edge_obj.get("type") == "DERIVES":
                ek = latest_event["edgeKey"]
                inactive_edge_keys.add(ek)
                if fold_key in matched_existing_keys:
                    mask_spec: bool | None = bool(fold_key[3])
                elif "masking" in edge_obj:
                    mask_spec = bool(edge_obj["masking"])
                else:
                    mask_spec = None
                inactive_candidates.add((ek, edge_obj.get("class"), edge_obj.get("subtype"), mask_spec))
            continue
        active_edge_keys.add(pe.edge_key)
        active_fold_idents.add((pe.edge_key, pe.column_edge.dep_class, pe.column_edge.subtype, bool(pe.column_edge.masking)))
        active_key = pe.edge_key
        if active_key in active:
            ce = pe.column_edge
            active_key = f"{pe.edge_key}::{ce.dep_class}:{ce.subtype}:{int(ce.masking)}"
        active[active_key] = pe

    closed_keys = inactive_edge_keys - active_edge_keys
    closed_identities = {
        ci
        for ci in inactive_candidates
        if not any(
            a[0] == ci[0]
            and (ci[1] is None or ci[1] == a[1])
            and (ci[2] is None or ci[2] == a[2])
            and (ci[3] is None or ci[3] == a[3])
            for a in active_fold_idents
        )
    }
    return FoldResult(
        active=active,
        closed_keys=closed_keys,
        skipped_counts=dict(skipped),
        new_event_ids=new_event_ids,
        closed_identities=closed_identities,
    )


def column_edge_identity(edge: ColumnLineageEdge) -> tuple[str, str, str | None, str, str, str | None, str, str, bool]:
    """Canonical 9-tuple identity matching ``lineage.collectors.openlineage.edge_tuples``."""
    return (
        edge.from_namespace,
        edge.from_name,
        edge.from_field,
        edge.to_namespace,
        edge.to_name,
        None if edge.dep_class == "INDIRECT" else edge.to_field,
        edge.dep_class,
        edge.subtype,
        bool(edge.masking),
    )


def edge_key_matches_identity(
    edge_key: str,
    ident: tuple[str, str, str | None, str, str, str | None, str, str, bool],
) -> bool:
    """Return True if a canonical 9-tuple corresponds to ``edge_key``."""
    parts = edge_key.split(" | ")
    if len(parts) != 3:
        return False
    from_raw, etype, to_raw = parts
    if etype != "DERIVES":
        return False
    try:
        from_parsed = parse(from_raw)
        to_parsed = parse(to_raw)
    except ValueError:
        return False
    if (
        ident[0] != from_parsed.namespace
        or ident[1] != from_parsed.name
        or ident[2] != from_parsed.field
        or ident[3] != to_parsed.namespace
        or ident[4] != to_parsed.name
    ):
        return False
    if to_parsed.field is not None:
        return ident[5] == to_parsed.field or ident[6] == "INDIRECT"
    return ident[6] == "INDIRECT"


def closed_identity_matches(
    closed_ident: tuple[str, str | None, str | None, bool | None],
    ident: tuple[str, str, str | None, str, str, str | None, str, str, bool],
) -> bool:
    """Return True if a typed ``(edgeKey, class, subtype, masking)`` close specifier matches ``ident``."""
    edge_key, dep_class, subtype, masking_spec = closed_ident
    if not edge_key_matches_identity(edge_key, ident):
        return False
    if dep_class is not None and ident[6] != dep_class:
        return False
    if subtype is not None and ident[7] != subtype:
        return False
    if masking_spec is not None and bool(ident[8]) != bool(masking_spec):
        return False
    return True


class CatalogProjector:
    """Stateful, idempotent ``lineage.changes`` projector to target catalog twins/adapters (IN-9, XC-4)."""

    def __init__(
        self,
        *,
        adapters: Sequence[CatalogProjectionAdapter] | None = None,
        targets: tuple[str, ...] = ("snowflake_horizon", "unity_catalog"),
        validate: bool = True,
        strict_cap: bool = False,
    ):
        self.validate = validate
        self.strict_cap = strict_cap
        self._seen_event_ids: set[str] = set()
        self._state_map: dict[Any, tuple[tuple[datetime, int], dict[str, Any]]] = {}
        self._seq_counter: int = 0
        self._active: list[ProjectedEdge] = []
        self._last_projected_signature: frozenset[tuple[str, ColumnLineageEdge, tuple[str, ...]]] = frozenset()
        self._skipped_totals: Counter[str] = Counter()
        self._twins: dict[str, Any] = {}

        if adapters is not None:
            self._adapters: list[CatalogProjectionAdapter] = list(adapters)
        else:
            from .databricks import UnityCatalogAdapter, UnityCatalogOpenLineageTwin
            from .snowflake import HorizonOpenLineageTwin, SnowflakeHorizonAdapter

            built: list[CatalogProjectionAdapter] = []
            for tgt in targets:
                norm = tgt.strip().lower()
                if norm in {"snowflake_horizon", "snowflake", "horizon"}:
                    twin = HorizonOpenLineageTwin()
                    self._twins["snowflake_horizon"] = twin
                    built.append(SnowflakeHorizonAdapter(twin=twin))
                elif norm in {"unity_catalog", "databricks", "unity"}:
                    twin = UnityCatalogOpenLineageTwin()
                    self._twins["unity_catalog"] = twin
                    built.append(UnityCatalogAdapter(twin=twin))
                else:
                    raise ValueError(f"Unsupported projection target: {tgt!r}")
            self._adapters = built

    @property
    def adapters(self) -> list[CatalogProjectionAdapter]:
        return list(self._adapters)

    @property
    def twins(self) -> dict[str, Any]:
        return dict(self._twins)

    @property
    def seen_count(self) -> int:
        return len(self._seen_event_ids)

    @property
    def diagnostics(self) -> dict[str, Any]:
        return {
            "seenCount": len(self._seen_event_ids),
            "activeEdgeCount": len(self._active),
            "skipped": dict(self._skipped_totals),
            "targets": [adapter.target for adapter in self._adapters],
        }

    def snapshot_edges(self) -> list[ProjectedEdge]:
        """Return a read-only snapshot of currently active projected edges."""
        return list(self._active)

    def apply(
        self,
        changes: Iterable[Mapping],
        *,
        event_time: str | None = None,
    ) -> list[dict[str, Any]]:
        """Apply incoming ``EDGE_CHANGE`` records idempotently and return new projection batches."""
        change_list = list(changes)
        fold = fold_edge_changes(
            change_list,
            seen_event_ids=self._seen_event_ids,
            state_map=self._state_map,
            start_seq=self._seq_counter,
            validate=self.validate,
        )
        self._seq_counter += len(change_list)
        self._seen_event_ids.update(fold.new_event_ids)
        self._skipped_totals.update(fold.skipped_counts)

        active_edges = sorted(
            fold.active.values(),
            key=lambda pe: (pe.column_edge.sort_key(), pe.edge_key),
        )
        self._active = active_edges

        if not fold.new_event_ids:
            return []

        current_sig = frozenset(
            (pe.edge_key, pe.column_edge, pe.expression_hashes) for pe in active_edges
        )
        if current_sig == self._last_projected_signature:
            return []

        results: list[dict[str, Any]] = []
        for adapter in self._adapters:
            results.append(
                adapter.project_edges(
                    active_edges,
                    closed_keys=fold.closed_keys,
                    event_time=event_time,
                    strict_cap=self.strict_cap,
                    replace_all=True,
                )
            )
        self._last_projected_signature = current_sig
        return results


ProjectionService = CatalogProjector

__all__ = [
    "CatalogProjectionAdapter",
    "CatalogProjector",
    "CapacityLimitExceededError",
    "DEFAULT_PRODUCER_URI",
    "ELIGIBLE_STATES",
    "EXCLUDED_STATES",
    "FoldResult",
    "ProjectedEdge",
    "ProjectionService",
    "closed_identity_matches",
    "column_edge_identity",
    "edge_key_matches_identity",
    "fold_edge_changes",
    "validate_edge_change",
]
