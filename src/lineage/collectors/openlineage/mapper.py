"""Bidirectional lossless mapper between OpenLineage RunEvent (1-2-0) and envelope-v2 (WP-27, WP-50).

Invariants:
- Never sets ``evidence["weight"]`` (``lineage.evidence.prepare_event()`` injects ``0.95``).
- Never stores literal/expression payload text in ``envelope-v2`` (``XC-1``).
- Normalizes ``INDIRECT`` dependencies to ``to: None`` and deduplicates per
  ``(from_dataset, from_field, subtype, masking, to_dataset)`` (``BL-5``).
- Preserves 100% of ``class``, ``subtype``, and ``masking`` across ``OL -> v2 -> OL`` (``XC-4``).
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from typing import Iterable, Mapping
import uuid

from lineage.evidence import prepare_event
from lineage.resolve import Resolver
from lineage.urn import parse

from .facet import (
    COLUMN_LINEAGE_SCHEMA_URL,
    DATASET_SCHEMA_URL,
    RUN_EVENT_SCHEMA_URL,
    ColumnLineageEdge,
    extract_column_lineage,
    normalize_column_lineage,
    validate_run_event,
)

DEFAULT_PRODUCER = "lineage-collectors/openlineage@0.1.0"
DEFAULT_PRODUCER_URI = "https://lineage.internal/collectors/openlineage/0.1.0"


def _utc_minute_iso(ts: str) -> str:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)
    floored = dt.replace(second=0, microsecond=0)
    return floored.isoformat().replace("+00:00", "Z")


def _utc_iso(ts: str | None) -> str:
    if not ts:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


def ingest_run_event(
    run_event: Mapping,
    *,
    resolver: Resolver | None = None,
    raw_ref: str | None = None,
    producer: str = DEFAULT_PRODUCER,
    event_types: tuple[str, ...] = ("COMPLETE",),
    rollup_minute: bool = False,
) -> list[dict]:
    """Convert an OpenLineage ``RunEvent`` into ``prepare_event``-validated ``envelope-v2`` events."""
    validate_run_event(run_event)
    if run_event.get("eventType", "COMPLETE") not in event_types:
        return []

    edges = extract_column_lineage(run_event, resolver=resolver)
    if not edges:
        return []

    event_time_raw = run_event["eventTime"]
    observed_at = _utc_minute_iso(event_time_raw) if rollup_minute else _utc_iso(event_time_raw)
    job = run_event["job"]
    run_id = run_event["run"]["runId"]
    resolved_raw_ref = raw_ref or f"openlineage://{job['namespace']}/{job['name']}/runs/{run_id}"

    grouped: dict[tuple[str, str, str, str], dict[tuple, dict]] = defaultdict(dict)
    for edge in edges:
        pair_key = (edge.from_namespace, edge.from_name, edge.to_namespace, edge.to_name)
        element: dict = {
            "from": edge.from_field,
            "to": None if edge.dep_class == "INDIRECT" else edge.to_field,
            "class": edge.dep_class,
            "subtype": edge.subtype,
            "masking": edge.masking,
        }
        if edge.expr_hash:
            element["exprHash"] = edge.expr_hash
        dedup_key = (
            element["from"],
            element["to"],
            element["class"],
            element["subtype"],
            element["masking"],
        )
        grouped[pair_key][dedup_key] = element

    events: list[dict] = []
    for (from_ns, from_name, to_ns, to_name), elem_map in sorted(grouped.items()):
        elements = [
            elem_map[k]
            for k in sorted(
                elem_map,
                key=lambda item: (item[0] or "", item[1] or "", item[2], item[3], item[4]),
            )
        ]
        envelope = {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": observed_at,
            "producer": producer,
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": from_ns, "name": from_name},
                "to": {"namespace": to_ns, "name": to_name},
                "elements": elements,
            },
            "evidence": {
                "source": "openlineage",
                "observedAt": observed_at,
                "rawRef": resolved_raw_ref,
                "replaces": "none",
                "count": 1,
            },
        }
        events.append(prepare_event(envelope))

    return events


def emit_run_event(
    events: Iterable[Mapping | ColumnLineageEdge],
    *,
    job_namespace: str = "lineage://openlineage",
    job_name: str = "lineage-export",
    event_time: str | None = None,
    run_id: str | None = None,
    event_type: str = "COMPLETE",
    producer_uri: str = DEFAULT_PRODUCER_URI,
    resolver: Resolver | None = None,
) -> dict:
    """Emit a schema-validated OpenLineage 1-2-0 ``RunEvent`` from envelope-v2 or canonical edges."""
    event_list = list(events)
    if event_time is None:
        inferred = next(
            (
                item.get("eventTime") or item.get("recordedAt")
                for item in event_list
                if isinstance(item, Mapping) and (item.get("eventTime") or item.get("recordedAt"))
            ),
            None,
        )
        resolved_time = _utc_iso(inferred)
    else:
        resolved_time = _utc_iso(event_time)

    canonical_edges = normalize_column_lineage(event_list, resolver=resolver)

    inputs_set: set[tuple[str, str]] = set()
    outputs_direct: dict[tuple[str, str], dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    outputs_indirect: dict[tuple[str, str], list[dict]] = defaultdict(list)

    for edge in canonical_edges:
        inputs_set.add((edge.from_namespace, edge.from_name))
        out_ds = (edge.to_namespace, edge.to_name)
        tx: dict = {
            "type": edge.dep_class,
            "subtype": edge.subtype,
            "masking": edge.masking,
        }
        if edge.expr_hash:
            tx["description"] = edge.expr_hash
        if not edge.from_field:
            raise ValueError("OpenLineage ColumnLineageDatasetFacet requires a non-null from_field")
        input_entry = {
            "namespace": edge.from_namespace,
            "name": edge.from_name,
            "field": edge.from_field,
            "transformations": [tx],
        }
        if edge.dep_class == "DIRECT":
            if not edge.to_field:
                raise ValueError("DIRECT column lineage edge requires a non-null to_field")
            outputs_direct[out_ds][edge.to_field].append(input_entry)
        else:
            outputs_indirect[out_ds].append(input_entry)

    all_output_datasets = sorted(set(outputs_direct) | set(outputs_indirect))
    outputs = []
    for ds in all_output_datasets:
        fields_obj = {
            out_col: {"inputFields": outputs_direct[ds][out_col]}
            for out_col in sorted(outputs_direct[ds])
        }
        facet: dict = {
            "_producer": producer_uri,
            "_schemaURL": COLUMN_LINEAGE_SCHEMA_URL,
            "fields": fields_obj,
        }
        if outputs_indirect[ds]:
            facet["dataset"] = outputs_indirect[ds]
        outputs.append(
            {
                "namespace": ds[0],
                "name": ds[1],
                "facets": {"columnLineage": facet},
            }
        )

    inputs = [{"namespace": ns, "name": name} for ns, name in sorted(inputs_set)]
    resolved_run_id = run_id or str(uuid.uuid5(uuid.NAMESPACE_URL, f"{job_namespace}/{job_name}/{resolved_time}"))

    run_event = {
        "eventType": event_type,
        "eventTime": resolved_time,
        "run": {"runId": resolved_run_id},
        "job": {"namespace": job_namespace, "name": job_name},
        "inputs": inputs,
        "outputs": outputs,
        "producer": producer_uri,
        "schemaURL": RUN_EVENT_SCHEMA_URL,
    }
    validate_run_event(run_event)
    return run_event


def _parse_recorded_at(ts: str | None) -> datetime:
    if not isinstance(ts, str) or not ts.strip():
        return datetime.min.replace(tzinfo=timezone.utc)
    try:
        dt = datetime.fromisoformat(ts.strip().replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime.min.replace(tzinfo=timezone.utc)


def _edge_change_fold_key(ch: Mapping) -> str:
    edge_key = ch.get("edgeKey")
    if isinstance(edge_key, str) and edge_key.strip():
        return edge_key.strip()
    edge = ch.get("edge") or {}
    return "|".join(
        [
            str(edge.get("from") or ""),
            str(edge.get("type") or ""),
            str(edge.get("to") or ""),
            str(edge.get("class") or ""),
            str(edge.get("subtype") or ""),
            str(bool(edge.get("masking", False))),
        ]
    )


def emit_from_edge_changes(
    changes: Iterable[Mapping],
    *,
    job_namespace: str = "lineage://projections",
    job_name: str = "lineage-changes",
    event_time: str | None = None,
    run_id: str | None = None,
    states: tuple[str, ...] = ("confirmed", "verified"),
    producer_uri: str = DEFAULT_PRODUCER_URI,
) -> dict:
    """Project confirmed/verified ``EDGE_CHANGE`` v1/v2 records into OpenLineage 1-2-0 (WP-50)."""
    indexed_changes = [
        (seq_idx, _parse_recorded_at(ch.get("recordedAt")), ch)
        for seq_idx, ch in enumerate(changes)
        if isinstance(ch, Mapping) and ch.get("eventType") == "EDGE_CHANGE"
    ]
    indexed_changes.sort(key=lambda item: (item[1], item[0]))

    latest_by_key: dict[str, Mapping] = {}
    for _seq_idx, _ts, ch in indexed_changes:
        latest_by_key[_edge_change_fold_key(ch)] = ch

    eligible = [
        ch
        for ch in latest_by_key.values()
        if ch.get("change") != "closed"
        and (ch.get("current") or {}).get("validTo") is None
        and (ch.get("current") or {}).get("state") in states
    ]
    derives = [ch for ch in eligible if (ch.get("edge") or {}).get("type") == "DERIVES"]
    run_event = emit_run_event(
        derives,
        job_namespace=job_namespace,
        job_name=job_name,
        event_time=event_time
        or next((ch.get("recordedAt") for ch in eligible if ch.get("recordedAt")), None),
        run_id=run_id,
        producer_uri=producer_uri,
    )

    # Preserve dataset-level READS/WRITES from EDGE_CHANGE if any were included alongside DERIVES
    inputs_seen = {(ds["namespace"], ds["name"]) for ds in run_event["inputs"]}
    outputs_seen = {(ds["namespace"], ds["name"]) for ds in run_event["outputs"]}
    for ch in eligible:
        edge = ch.get("edge") or {}
        etype = edge.get("type")
        if etype == "READS":
            ds = parse(edge["to"])
            if (ds.namespace, ds.name) not in inputs_seen:
                inputs_seen.add((ds.namespace, ds.name))
                run_event["inputs"].append({"namespace": ds.namespace, "name": ds.name})
        elif etype == "WRITES":
            ds = parse(edge["to"])
            if (ds.namespace, ds.name) not in outputs_seen:
                outputs_seen.add((ds.namespace, ds.name))
                run_event["outputs"].append(
                    {
                        "namespace": ds.namespace,
                        "name": ds.name,
                        "facets": {
                            "columnLineage": {
                                "_producer": producer_uri,
                                "_schemaURL": COLUMN_LINEAGE_SCHEMA_URL,
                                "fields": {},
                            }
                        },
                    }
                )
    run_event["inputs"].sort(key=lambda d: (d["namespace"], d["name"]))
    run_event["outputs"].sort(key=lambda d: (d["namespace"], d["name"]))
    if run_event["schemaURL"] != RUN_EVENT_SCHEMA_URL:
        run_event["schemaURL"] = RUN_EVENT_SCHEMA_URL
    for ds in run_event["outputs"]:
        ds.setdefault("facets", {}).setdefault("schemaURL", DATASET_SCHEMA_URL)
        if "schemaURL" in ds["facets"]:
            del ds["facets"]["schemaURL"]
    validate_run_event(run_event)
    return run_event
