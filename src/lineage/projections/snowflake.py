"""Snowflake Horizon OpenLineage projection adapter and twin (WP-50, XC-4)."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence
import uuid

from lineage.collectors.openlineage.facet import (
    ColumnLineageEdge,
    extract_column_lineage,
    validate_run_event,
)
from lineage.collectors.openlineage.mapper import emit_run_event

from .base import (
    DEFAULT_PRODUCER_URI,
    CapacityLimitExceededError,
    FoldResult,
    ProjectedEdge,
    closed_identity_matches,
    column_edge_identity,
    edge_key_matches_identity,
    fold_edge_changes,
)

MAX_HORIZON_EDGES_PER_EVENT = 15_000
MAX_HORIZON_EDGES_PER_ACCOUNT = 20_000


def _resolve_event_time(edges: Sequence[ProjectedEdge], event_time: str | None) -> str:
    if event_time:
        dt = datetime.fromisoformat(event_time.strip().replace("Z", "+00:00"))
        dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        return dt.isoformat().replace("+00:00", "Z")
    if edges:
        latest = max(pe.recorded_at for pe in edges)
        dt = datetime.fromisoformat(latest.strip().replace("Z", "+00:00"))
        dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        return dt.isoformat().replace("+00:00", "Z")
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class HorizonOpenLineageTwin:
    """In-memory twin simulating Snowflake Horizon OpenLineage external lineage ingestion."""

    def __init__(
        self,
        *,
        max_edges_per_event: int = MAX_HORIZON_EDGES_PER_EVENT,
        max_edges_per_account: int = MAX_HORIZON_EDGES_PER_ACCOUNT,
    ):
        self.max_edges_per_event = int(max_edges_per_event)
        self.max_edges_per_account = int(max_edges_per_account)
        self._edges_by_key: dict[tuple, ColumnLineageEdge] = {}
        self._events: list[dict[str, Any]] = []

    @property
    def edge_count(self) -> int:
        return len(self._edges_by_key)

    @property
    def events(self) -> list[dict[str, Any]]:
        return deepcopy(self._events)

    def edge_tuples(self) -> set[tuple[str, str, str | None, str, str, str | None, str, str, bool]]:
        return set(self._edges_by_key.keys())

    def reset_edges(self) -> None:
        self._edges_by_key.clear()

    def remove_keys(
        self,
        closed_keys: Iterable[str] = (),
        *,
        closed_identities: Iterable[tuple[str, str | None, str | None, bool | None]] = (),
    ) -> int:
        ident_list = [ci for ci in closed_identities if isinstance(ci, tuple) and ci and ci[0]]
        keys = [k for k in closed_keys if isinstance(k, str) and k]
        if not ident_list and not keys:
            return 0
        if ident_list:
            to_delete = [
                ident
                for ident in self._edges_by_key
                if any(closed_identity_matches(ci, ident) for ci in ident_list)
            ]
        else:
            to_delete = [
                ident
                for ident in self._edges_by_key
                if any(edge_key_matches_identity(k, ident) for k in keys)
            ]
        for ident in to_delete:
            del self._edges_by_key[ident]
        return len(to_delete)

    def ingest(
        self,
        run_event: Mapping,
        *,
        closed_keys: Iterable[str] = (),
        closed_identities: Iterable[tuple[str, str | None, str | None, bool | None]] = (),
        replace_all: bool = False,
    ) -> dict[str, int]:
        """Validate and ingest a single ``COMPLETE`` OpenLineage ``RunEvent``."""
        validate_run_event(run_event)
        if run_event.get("eventType") != "COMPLETE":
            raise ValueError("Snowflake Horizon accepts COMPLETE OpenLineage RunEvents only")

        edges = extract_column_lineage(run_event)
        if len(edges) > self.max_edges_per_event:
            raise CapacityLimitExceededError(
                f"Snowflake Horizon per-event cap ({self.max_edges_per_event}) exceeded"
            )

        next_edges = {} if replace_all else dict(self._edges_by_key)
        if not replace_all and (closed_identities or closed_keys):
            ident_list = [ci for ci in closed_identities if isinstance(ci, tuple) and ci and ci[0]]
            keys = [k for k in closed_keys if isinstance(k, str) and k]
            if ident_list:
                for ident in list(next_edges):
                    if any(closed_identity_matches(ci, ident) for ci in ident_list):
                        del next_edges[ident]
            elif keys:
                for ident in list(next_edges):
                    if any(edge_key_matches_identity(k, ident) for k in keys):
                        del next_edges[ident]

        for edge in edges:
            next_edges[column_edge_identity(edge)] = edge

        if len(next_edges) > self.max_edges_per_account:
            raise CapacityLimitExceededError(
                f"Snowflake Horizon account cap ({self.max_edges_per_account}) exceeded"
            )

        self._edges_by_key = next_edges
        self._events.append(deepcopy(dict(run_event)))
        return {
            "ingestedEdges": len(edges),
            "accountEdgeCount": len(self._edges_by_key),
        }


class SnowflakeHorizonAdapter:
    """Projects active ``ProjectedEdge`` items into Snowflake Horizon ``COMPLETE`` OpenLineage events."""

    target = "snowflake_horizon"

    def __init__(
        self,
        *,
        max_edges_per_event: int = MAX_HORIZON_EDGES_PER_EVENT,
        max_edges_per_account: int = MAX_HORIZON_EDGES_PER_ACCOUNT,
        existing_account_edges: int | None = None,
        twin: HorizonOpenLineageTwin | None = None,
        job_namespace: str = "lineage://projections/snowflake-horizon",
        job_name: str = "horizon-external-lineage",
        producer_uri: str = DEFAULT_PRODUCER_URI,
    ):
        if max_edges_per_event <= 0:
            raise ValueError("max_edges_per_event must be positive")
        if max_edges_per_account < 0:
            raise ValueError("max_edges_per_account must be non-negative")
        self.max_edges_per_event = int(max_edges_per_event)
        self.max_edges_per_account = int(max_edges_per_account)
        self.existing_account_edges = existing_account_edges
        self.twin = twin
        self.job_namespace = job_namespace
        self.job_name = job_name
        self.producer_uri = producer_uri

    def project_edges(
        self,
        edges: Sequence[ProjectedEdge],
        *,
        closed_keys: Iterable[str] = (),
        closed_identities: Iterable[tuple[str, str | None, str | None, bool | None]] = (),
        event_time: str | None = None,
        run_id: str | None = None,
        strict_cap: bool = False,
        replace_all: bool = False,
        skipped_counts: Mapping[str, int] | None = None,
    ) -> dict[str, Any]:
        closed_ident_list = sorted(
            {ci for ci in closed_identities if isinstance(ci, tuple) and ci and ci[0]},
            key=lambda ci: (ci[0], ci[1] or "", ci[2] or "", -1 if ci[3] is None else int(ci[3])),
        )
        closed_list = sorted(
            {k for k in closed_keys if isinstance(k, str) and k}
            | {ci[0] for ci in closed_ident_list if isinstance(ci[0], str) and ci[0]}
        )
        sorted_edges = sorted(edges, key=lambda pe: (pe.column_edge.sort_key(), pe.edge_key))

        if self.existing_account_edges is not None:
            used_slots = int(self.existing_account_edges)
            existing_set: set[tuple] = set()
        elif self.twin is not None and not replace_all:
            twin_tuples = self.twin.edge_tuples()
            if closed_ident_list:
                existing_set = {
                    ident
                    for ident in twin_tuples
                    if not any(closed_identity_matches(ci, ident) for ci in closed_ident_list)
                }
            else:
                existing_set = {
                    ident
                    for ident in twin_tuples
                    if not any(edge_key_matches_identity(k, ident) for k in closed_list)
                }
            used_slots = len(existing_set)
        else:
            existing_set = set()
            used_slots = 0

        kept: list[ProjectedEdge] = []
        dropped: list[ProjectedEdge] = []
        new_count = 0
        for pe in sorted_edges:
            ident = column_edge_identity(pe.column_edge)
            if ident in existing_set:
                kept.append(pe)
                continue
            if used_slots + new_count + 1 > self.max_edges_per_account:
                if strict_cap:
                    raise CapacityLimitExceededError(
                        f"Snowflake Horizon account cap ({self.max_edges_per_account}) exceeded"
                    )
                dropped.append(pe)
                continue
            new_count += 1
            kept.append(pe)

        resolved_time = _resolve_event_time(kept, event_time)
        run_events: list[dict[str, Any]] = []
        for batch_idx in range(0, len(kept), self.max_edges_per_event):
            chunk = kept[batch_idx : batch_idx + self.max_edges_per_event]
            batch_num = batch_idx // self.max_edges_per_event
            batch_run_id = (
                f"{run_id}-batch-{batch_num}"
                if run_id and len(kept) > self.max_edges_per_event
                else (
                    run_id
                    or str(
                        uuid.uuid5(
                            uuid.NAMESPACE_URL,
                            f"{self.job_namespace}/{self.job_name}/{resolved_time}/batch-{batch_num}",
                        )
                    )
                )
            )
            ev = emit_run_event(
                [pe.column_edge for pe in chunk],
                job_namespace=self.job_namespace,
                job_name=self.job_name,
                event_time=resolved_time,
                run_id=batch_run_id,
                event_type="COMPLETE",
                producer_uri=self.producer_uri,
            )
            run_events.append(ev)

        if self.twin is not None:
            if replace_all:
                self.twin.reset_edges()
            elif closed_ident_list:
                self.twin.remove_keys(closed_identities=closed_ident_list)
            elif closed_list:
                self.twin.remove_keys(closed_list)
            for ev in run_events:
                self.twin.ingest(ev)
            account_edge_count = self.twin.edge_count
        else:
            account_edge_count = used_slots + new_count

        return {
            "target": self.target,
            "authoritative": False,
            "readOnlyCopy": True,
            "eventType": "COMPLETE",
            "events": run_events,
            "edgeCount": len(kept),
            "accountEdgeCount": account_edge_count,
            "capReport": {
                "maxEdgesPerEvent": self.max_edges_per_event,
                "maxEdgesPerAccount": self.max_edges_per_account,
                "eventBatches": len(run_events),
                "accountCapExceeded": len(dropped) > 0,
                "droppedDueToAccountCap": len(dropped),
                "droppedEdgeKeys": [pe.edge_key for pe in dropped],
            },
            "closedEdgeKeys": closed_list,
            "skipped": dict(skipped_counts or {}),
        }


def project_to_snowflake_horizon(
    changes: Iterable[Mapping],
    *,
    twin: HorizonOpenLineageTwin | None = None,
    existing_account_edges: int | None = None,
    max_edges_per_event: int = MAX_HORIZON_EDGES_PER_EVENT,
    max_edges_per_account: int = MAX_HORIZON_EDGES_PER_ACCOUNT,
    strict_cap: bool = False,
    event_time: str | None = None,
    run_id: str | None = None,
    producer_uri: str = DEFAULT_PRODUCER_URI,
    validate: bool = True,
) -> dict[str, Any]:
    """Fold ``EDGE_CHANGE`` v1/v2 records and project active confirmed/verified edges to Snowflake Horizon."""
    fold: FoldResult = fold_edge_changes(changes, validate=validate)
    adapter = SnowflakeHorizonAdapter(
        max_edges_per_event=max_edges_per_event,
        max_edges_per_account=max_edges_per_account,
        existing_account_edges=existing_account_edges,
        twin=twin,
        producer_uri=producer_uri,
    )
    return adapter.project_edges(
        list(fold.active.values()),
        closed_keys=fold.closed_keys,
        closed_identities=fold.closed_identities,
        event_time=event_time,
        run_id=run_id,
        strict_cap=strict_cap,
        skipped_counts=fold.skipped_counts,
    )


__all__ = [
    "HorizonOpenLineageTwin",
    "MAX_HORIZON_EDGES_PER_ACCOUNT",
    "MAX_HORIZON_EDGES_PER_EVENT",
    "SnowflakeHorizonAdapter",
    "project_to_snowflake_horizon",
]
