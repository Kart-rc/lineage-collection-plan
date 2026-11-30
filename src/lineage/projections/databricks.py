"""Databricks Unity Catalog External Lineage projection adapter and twin (WP-50, XC-4)."""
from __future__ import annotations

from collections import defaultdict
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

MAX_UC_OBJECTS = 10_000
MAX_UC_RELATIONSHIPS = 100_000
_DEFAULT_BATCH_SIZE = 15_000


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


def _rel_identity(rel: Mapping[str, Any]) -> tuple[str, str, str | None, str, str, str | None, str, str, bool]:
    src = rel["source"]
    dst = rel["target"]
    src_obj = src["object"]
    dst_obj = dst["object"]
    src_ns, _, src_name = src_obj.partition("://")
    src_host, _, src_path = src_name.partition("/")
    dst_ns, _, dst_name = dst_obj.partition("://")
    dst_host, _, dst_path = dst_name.partition("/")
    dep_class = rel["class"]
    return (
        f"{src_ns}://{src_host}",
        src_path,
        src.get("column"),
        f"{dst_ns}://{dst_host}",
        dst_path,
        None if dep_class == "INDIRECT" else dst.get("column"),
        dep_class,
        rel["subtype"],
        bool(rel.get("masking", False)),
    )


class UnityCatalogOpenLineageTwin:
    """In-memory twin simulating Databricks Unity Catalog External Lineage metastore."""

    def __init__(
        self,
        *,
        max_objects: int = MAX_UC_OBJECTS,
        max_relationships: int = MAX_UC_RELATIONSHIPS,
    ):
        self.max_objects = int(max_objects)
        self.max_relationships = int(max_relationships)
        self._objects: dict[str, dict[str, Any]] = {}
        self._relationships: dict[tuple, dict[str, Any]] = {}
        self._events: list[dict[str, Any]] = []

    @property
    def object_count(self) -> int:
        return len(self._objects)

    @property
    def relationship_count(self) -> int:
        return len(self._relationships)

    @property
    def objects(self) -> list[dict[str, Any]]:
        return deepcopy([self._objects[k] for k in sorted(self._objects)])

    @property
    def relationships(self) -> list[dict[str, Any]]:
        return deepcopy(
            sorted(
                self._relationships.values(),
                key=lambda r: (
                    r["edgeKey"],
                    r["class"],
                    r["subtype"],
                    bool(r.get("masking", False)),
                ),
            )
        )

    @property
    def events(self) -> list[dict[str, Any]]:
        return deepcopy(self._events)

    def edge_tuples(self) -> set[tuple[str, str, str | None, str, str, str | None, str, str, bool]]:
        return set(self._relationships.keys())

    def reset(self) -> None:
        self._objects.clear()
        self._relationships.clear()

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
                for ident in self._relationships
                if any(closed_identity_matches(ci, ident) for ci in ident_list)
            ]
        else:
            to_delete = [
                ident
                for ident in self._relationships
                if any(edge_key_matches_identity(k, ident) for k in keys)
            ]
        for ident in to_delete:
            del self._relationships[ident]
        referenced = {
            obj_urn
            for rel in self._relationships.values()
            for obj_urn in (rel["source"]["object"], rel["target"]["object"])
        }
        for urn in list(self._objects):
            if urn not in referenced:
                del self._objects[urn]
        return len(to_delete)

    def ingest(
        self,
        payload: Mapping[str, Any],
        *,
        closed_keys: Iterable[str] = (),
        closed_identities: Iterable[tuple[str, str | None, str | None, bool | None]] = (),
        replace_all: bool = False,
    ) -> dict[str, int]:
        """Validate and ingest either a UC projection result or a ``COMPLETE`` OpenLineage ``RunEvent``."""
        next_objects = {} if replace_all else deepcopy(self._objects)
        next_rels = {} if replace_all else deepcopy(self._relationships)

        if not replace_all and (closed_identities or closed_keys):
            ident_list = [ci for ci in closed_identities if isinstance(ci, tuple) and ci and ci[0]]
            keys = [k for k in closed_keys if isinstance(k, str) and k]
            if ident_list:
                for ident in list(next_rels):
                    if any(closed_identity_matches(ci, ident) for ci in ident_list):
                        del next_rels[ident]
            elif keys:
                for ident in list(next_rels):
                    if any(edge_key_matches_identity(k, ident) for k in keys):
                        del next_rels[ident]
            if ident_list or keys:
                referenced = {
                    obj_urn
                    for rel in next_rels.values()
                    for obj_urn in (rel["source"]["object"], rel["target"]["object"])
                }
                for urn in list(next_objects):
                    if urn not in referenced:
                        del next_objects[urn]

        new_events: list[dict[str, Any]] = []
        if "relationships" in payload or "objects" in payload:
            for ev in payload.get("events") or ():
                validate_run_event(ev)
                if ev.get("eventType") != "COMPLETE":
                    raise ValueError("Unity Catalog OpenLineage ingestion requires COMPLETE RunEvents")
                new_events.append(deepcopy(dict(ev)))

            for obj in payload.get("objects") or ():
                urn = obj["urn"]
                existing = next_objects.get(urn)
                if existing is None:
                    next_objects[urn] = deepcopy(dict(obj))
                else:
                    merged_cols = sorted(set(existing.get("columns") or ()) | set(obj.get("columns") or ()))
                    existing["columns"] = merged_cols

            for rel in payload.get("relationships") or ():
                ident = _rel_identity(rel)
                next_rels[ident] = deepcopy(dict(rel))
        else:
            validate_run_event(payload)
            if payload.get("eventType") != "COMPLETE":
                raise ValueError("Unity Catalog OpenLineage ingestion requires COMPLETE RunEvents")
            new_events.append(deepcopy(dict(payload)))
            for ce in extract_column_lineage(payload):
                ident = column_edge_identity(ce)
                src_urn = f"{ce.from_namespace}/{ce.from_name}"
                dst_urn = f"{ce.to_namespace}/{ce.to_name}"
                for urn, ns, name, col in (
                    (src_urn, ce.from_namespace, ce.from_name, ce.from_field),
                    (dst_urn, ce.to_namespace, ce.to_name, ce.to_field),
                ):
                    obj = next_objects.setdefault(
                        urn,
                        {
                            "urn": urn,
                            "namespace": ns,
                            "name": name,
                            "entityType": "EXTERNAL_METADATA",
                            "columns": [],
                        },
                    )
                    if col and col not in obj["columns"]:
                        obj["columns"] = sorted([*obj["columns"], col])
                from_part = f"{src_urn}#{ce.from_field}" if ce.from_field else src_urn
                to_part = f"{dst_urn}#{ce.to_field}" if ce.to_field else dst_urn
                next_rels[ident] = {
                    "edgeKey": f"{from_part} | DERIVES | {to_part}",
                    "source": {"object": src_urn, "column": ce.from_field},
                    "target": {"object": dst_urn, "column": ce.to_field},
                    "class": ce.dep_class,
                    "subtype": ce.subtype,
                    "masking": ce.masking,
                    "expressionHashes": [ce.expr_hash] if ce.expr_hash else [],
                }

        if len(next_objects) > self.max_objects:
            raise CapacityLimitExceededError(
                f"Unity Catalog object cap ({self.max_objects}) exceeded"
            )
        if len(next_rels) > self.max_relationships:
            raise CapacityLimitExceededError(
                f"Unity Catalog relationship cap ({self.max_relationships}) exceeded"
            )

        self._objects = next_objects
        self._relationships = next_rels
        self._events.extend(new_events)
        return {
            "objects": len(self._objects),
            "relationships": len(self._relationships),
        }


class UnityCatalogAdapter:
    """Projects active ``ProjectedEdge`` items into Unity Catalog metadata + OpenLineage events."""

    target = "unity_catalog"

    def __init__(
        self,
        *,
        max_objects: int = MAX_UC_OBJECTS,
        max_relationships: int = MAX_UC_RELATIONSHIPS,
        existing_objects: int | None = None,
        existing_relationships: int | None = None,
        twin: UnityCatalogOpenLineageTwin | None = None,
        job_namespace: str = "lineage://projections/unity-catalog",
        job_name: str = "unity-catalog-external-lineage",
        producer_uri: str = DEFAULT_PRODUCER_URI,
        max_edges_per_event: int = _DEFAULT_BATCH_SIZE,
    ):
        if max_objects < 0:
            raise ValueError("max_objects must be non-negative")
        if max_relationships < 0:
            raise ValueError("max_relationships must be non-negative")
        if max_edges_per_event <= 0:
            raise ValueError("max_edges_per_event must be positive")
        self.max_objects = int(max_objects)
        self.max_relationships = int(max_relationships)
        self.existing_objects = existing_objects
        self.existing_relationships = existing_relationships
        self.twin = twin
        self.job_namespace = job_namespace
        self.job_name = job_name
        self.producer_uri = producer_uri
        self.max_edges_per_event = int(max_edges_per_event)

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

        if self.existing_relationships is not None:
            used_rel_slots = int(self.existing_relationships)
            existing_rel_set: set[tuple] = set()
        elif self.twin is not None and not replace_all:
            twin_tuples = self.twin.edge_tuples()
            if closed_ident_list:
                existing_rel_set = {
                    ident
                    for ident in twin_tuples
                    if not any(closed_identity_matches(ci, ident) for ci in closed_ident_list)
                }
            else:
                existing_rel_set = {
                    ident
                    for ident in twin_tuples
                    if not any(edge_key_matches_identity(k, ident) for k in closed_list)
                }
            used_rel_slots = len(existing_rel_set)
        else:
            existing_rel_set = set()
            used_rel_slots = 0

        if self.existing_objects is not None:
            used_obj_slots = int(self.existing_objects)
            existing_obj_set: set[str] = set()
        elif self.twin is not None and not replace_all:
            if existing_rel_set:
                existing_obj_set = {
                    urn
                    for ident in existing_rel_set
                    for urn in (f"{ident[0]}/{ident[1]}", f"{ident[3]}/{ident[4]}")
                }
            else:
                existing_obj_set = set()
            used_obj_slots = len(existing_obj_set)
        else:
            existing_obj_set = set()
            used_obj_slots = 0

        kept: list[ProjectedEdge] = []
        dropped: list[ProjectedEdge] = []
        new_obj_set: set[str] = set()
        new_rel_count = 0
        dropped_obj_edges = 0
        dropped_rel_edges = 0

        for pe in sorted_edges:
            ce = pe.column_edge
            ident = column_edge_identity(ce)
            src_urn = f"{ce.from_namespace}/{ce.from_name}"
            dst_urn = f"{ce.to_namespace}/{ce.to_name}"
            is_existing_rel = ident in existing_rel_set

            if not is_existing_rel and used_rel_slots + new_rel_count + 1 > self.max_relationships:
                if strict_cap:
                    raise CapacityLimitExceededError(
                        f"Unity Catalog relationship cap ({self.max_relationships}) exceeded"
                    )
                dropped.append(pe)
                dropped_rel_edges += 1
                continue

            needed_objs = {
                u
                for u in (src_urn, dst_urn)
                if u not in existing_obj_set and u not in new_obj_set
            }
            if used_obj_slots + len(new_obj_set) + len(needed_objs) > self.max_objects:
                if strict_cap:
                    raise CapacityLimitExceededError(
                        f"Unity Catalog object cap ({self.max_objects}) exceeded"
                    )
                dropped.append(pe)
                dropped_obj_edges += 1
                continue

            if not is_existing_rel:
                new_rel_count += 1
            new_obj_set.update(needed_objs)
            kept.append(pe)

        objects_map: dict[str, dict[str, Any]] = {}
        columns_by_obj: dict[str, set[str]] = defaultdict(set)
        rels_list: list[dict[str, Any]] = []

        for pe in kept:
            ce = pe.column_edge
            src_urn = f"{ce.from_namespace}/{ce.from_name}"
            dst_urn = f"{ce.to_namespace}/{ce.to_name}"
            objects_map.setdefault(
                src_urn,
                {
                    "urn": src_urn,
                    "namespace": ce.from_namespace,
                    "name": ce.from_name,
                    "entityType": "EXTERNAL_METADATA",
                    "columns": [],
                },
            )
            objects_map.setdefault(
                dst_urn,
                {
                    "urn": dst_urn,
                    "namespace": ce.to_namespace,
                    "name": ce.to_name,
                    "entityType": "EXTERNAL_METADATA",
                    "columns": [],
                },
            )
            if ce.from_field:
                columns_by_obj[src_urn].add(ce.from_field)
            if ce.to_field:
                columns_by_obj[dst_urn].add(ce.to_field)

            rels_list.append(
                {
                    "edgeKey": pe.edge_key,
                    "source": {"object": src_urn, "column": ce.from_field},
                    "target": {
                        "object": dst_urn,
                        "column": None if ce.dep_class == "INDIRECT" else ce.to_field,
                    },
                    "class": ce.dep_class,
                    "subtype": ce.subtype,
                    "masking": bool(ce.masking),
                    "expressionHashes": list(pe.expression_hashes),
                }
            )

        objects_list: list[dict[str, Any]] = []
        for urn in sorted(objects_map):
            obj = objects_map[urn]
            obj["columns"] = sorted(columns_by_obj[urn])
            objects_list.append(obj)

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

        result: dict[str, Any] = {
            "target": self.target,
            "authoritative": False,
            "readOnlyCopy": True,
            "eventType": "COMPLETE",
            "events": run_events,
            "objects": objects_list,
            "relationships": rels_list,
            "objectCount": len(objects_list),
            "relationshipCount": len(rels_list),
            "capReport": {
                "maxObjects": self.max_objects,
                "maxRelationships": self.max_relationships,
                "objectCapExceeded": dropped_obj_edges > 0,
                "relationshipCapExceeded": dropped_rel_edges > 0,
                "droppedDueToObjectCap": dropped_obj_edges,
                "droppedDueToRelationshipCap": dropped_rel_edges,
                "droppedEdgeKeys": [pe.edge_key for pe in dropped],
            },
            "closedEdgeKeys": closed_list,
            "skipped": dict(skipped_counts or {}),
        }

        if self.twin is not None:
            self.twin.ingest(
                result,
                closed_keys=closed_list,
                closed_identities=closed_ident_list,
                replace_all=replace_all,
            )
            result["metastoreObjectCount"] = self.twin.object_count
            result["metastoreRelationshipCount"] = self.twin.relationship_count
        else:
            result["metastoreObjectCount"] = used_obj_slots + len(new_obj_set)
            result["metastoreRelationshipCount"] = used_rel_slots + new_rel_count

        return result


def project_to_unity_catalog(
    changes: Iterable[Mapping],
    *,
    twin: UnityCatalogOpenLineageTwin | None = None,
    existing_objects: int | None = None,
    existing_relationships: int | None = None,
    max_objects: int = MAX_UC_OBJECTS,
    max_relationships: int = MAX_UC_RELATIONSHIPS,
    strict_cap: bool = False,
    event_time: str | None = None,
    run_id: str | None = None,
    producer_uri: str = DEFAULT_PRODUCER_URI,
    validate: bool = True,
) -> dict[str, Any]:
    """Fold ``EDGE_CHANGE`` v1/v2 records and project active confirmed/verified edges to Unity Catalog."""
    fold: FoldResult = fold_edge_changes(changes, validate=validate)
    adapter = UnityCatalogAdapter(
        max_objects=max_objects,
        max_relationships=max_relationships,
        existing_objects=existing_objects,
        existing_relationships=existing_relationships,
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
    "MAX_UC_OBJECTS",
    "MAX_UC_RELATIONSHIPS",
    "UnityCatalogAdapter",
    "UnityCatalogOpenLineageTwin",
    "project_to_unity_catalog",
]
