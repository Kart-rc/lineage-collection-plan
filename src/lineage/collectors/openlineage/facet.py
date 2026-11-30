"""OpenLineage RunEvent & ColumnLineageDatasetFacet validator and canonical normalizer (WP-27, XC-4).

Supports OpenLineage RunEvent (1-0-2) and ColumnLineageDatasetFacet (1-2-0 ``fields`` + ``dataset``,
as well as legacy 1-0-0 / 1-1-0 ``transformationType`` and ``INDIRECT`` entries inside ``fields``).
All validation errors deliberately omit instance payload values (XC-1).
"""
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
import hashlib
import re
from typing import Iterable, Mapping, Sequence

from jsonschema import Draft202012Validator, FormatChecker

from lineage.resolve import Resolver, is_ip
from lineage.urn import normalize, parse

RUN_EVENT_SCHEMA_URL = "https://openlineage.io/spec/1-0-2/OpenLineage.json#/$defs/RunEvent"
COLUMN_LINEAGE_SCHEMA_URL = (
    "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet"
)
DATASET_SCHEMA_URL = "https://openlineage.io/spec/1-0-2/OpenLineage.json#/$defs/Dataset"

DIRECT_SUBTYPES = frozenset({"IDENTITY", "TRANSFORMATION", "AGGREGATION"})
INDIRECT_SUBTYPES = frozenset({"JOIN", "FILTER", "GROUP_BY", "SORT", "WINDOW", "CONDITIONAL"})
ALL_SUBTYPES = DIRECT_SUBTYPES | INDIRECT_SUBTYPES
VALID_EVENT_TYPES = frozenset({"START", "RUNNING", "COMPLETE", "ABORT", "FAIL", "OTHER"})

_NAMESPACE_RE = re.compile(r"^[a-z][a-z0-9+.-]*://[A-Za-z0-9._-]+$")
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{8,64}$")
_SINGLE_QUOTED_RE = re.compile(r"'(?:''|[^'])*'")
_WS_RE = re.compile(r"\s+")

_LEGACY_TYPE_MAP = {
    "IDENTITY": ("DIRECT", "IDENTITY", False),
    "TRANSFORMATION": ("DIRECT", "TRANSFORMATION", False),
    "AGGREGATION": ("DIRECT", "AGGREGATION", False),
    "AGGREGATE": ("DIRECT", "AGGREGATION", False),
    "MASKED": ("DIRECT", "TRANSFORMATION", True),
    "MASKING": ("DIRECT", "TRANSFORMATION", True),
    "JOIN": ("INDIRECT", "JOIN", False),
    "FILTER": ("INDIRECT", "FILTER", False),
    "GROUP_BY": ("INDIRECT", "GROUP_BY", False),
    "SORT": ("INDIRECT", "SORT", False),
    "WINDOW": ("INDIRECT", "WINDOW", False),
    "CONDITIONAL": ("INDIRECT", "CONDITIONAL", False),
}

_OPENLINEAGE_RUN_EVENT_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["eventTime", "run", "job", "producer", "schemaURL"],
    "properties": {
        "eventType": {"enum": ["START", "RUNNING", "COMPLETE", "ABORT", "FAIL", "OTHER"]},
        "eventTime": {"type": "string", "format": "date-time"},
        "producer": {"type": "string", "minLength": 1},
        "schemaURL": {"type": "string", "minLength": 1},
        "run": {
            "type": "object",
            "required": ["runId"],
            "properties": {
                "runId": {"type": "string", "minLength": 1},
                "facets": {"type": "object"},
            },
        },
        "job": {
            "type": "object",
            "required": ["namespace", "name"],
            "properties": {
                "namespace": {"type": "string", "minLength": 1},
                "name": {"type": "string", "minLength": 1},
                "facets": {"type": "object"},
            },
        },
        "inputs": {
            "type": "array",
            "items": {"$ref": "#/$defs/dataset"},
        },
        "outputs": {
            "type": "array",
            "items": {"$ref": "#/$defs/dataset"},
        },
    },
    "$defs": {
        "dataset": {
            "type": "object",
            "required": ["namespace", "name"],
            "properties": {
                "namespace": {"type": "string", "minLength": 1},
                "name": {"type": "string", "minLength": 1},
                "facets": {"type": "object"},
            },
        },
        "transformation": {
            "type": "object",
            "required": ["subtype"],
            "properties": {
                "type": {"enum": ["DIRECT", "INDIRECT"]},
                "subtype": {"enum": sorted(ALL_SUBTYPES)},
                "description": {"type": "string"},
                "masking": {"type": "boolean"},
            },
        },
        "inputField": {
            "type": "object",
            "required": ["namespace", "name", "field"],
            "properties": {
                "namespace": {"type": "string", "minLength": 1},
                "name": {"type": "string", "minLength": 1},
                "field": {"type": "string", "minLength": 1},
                "transformations": {
                    "type": "array",
                    "items": {"$ref": "#/$defs/transformation"},
                },
            },
        },
        "columnLineage": {
            "type": "object",
            "required": ["_producer", "_schemaURL"],
            "anyOf": [
                {"required": ["fields"]},
                {"required": ["dataset"]},
            ],
            "properties": {
                "_producer": {"type": "string", "minLength": 1},
                "_schemaURL": {"type": "string", "minLength": 1},
                "fields": {
                    "type": "object",
                    "additionalProperties": {
                        "type": "object",
                        "required": ["inputFields"],
                        "properties": {
                            "inputFields": {
                                "type": "array",
                                "items": {"$ref": "#/$defs/inputField"},
                            },
                            "transformationDescription": {"type": "string"},
                            "transformationType": {"type": "string"},
                        },
                    },
                },
                "dataset": {
                    "type": "array",
                    "items": {"$ref": "#/$defs/inputField"},
                },
            },
        },
    },
}


@lru_cache(maxsize=1)
def _run_event_validator() -> Draft202012Validator:
    return Draft202012Validator(_OPENLINEAGE_RUN_EVENT_SCHEMA, format_checker=FormatChecker())


@lru_cache(maxsize=1)
def _column_lineage_validator() -> Draft202012Validator:
    return Draft202012Validator(
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": _OPENLINEAGE_RUN_EVENT_SCHEMA["$defs"],
            "$ref": "#/$defs/columnLineage",
        },
        format_checker=FormatChecker(),
    )


@dataclass(frozen=True)
class ColumnLineageEdge:
    from_namespace: str
    from_name: str
    from_field: str | None
    to_namespace: str
    to_name: str
    to_field: str | None
    dep_class: str
    subtype: str
    masking: bool = False
    expr_hash: str | None = None

    def sort_key(self) -> tuple:
        return (
            self.from_namespace,
            self.from_name,
            self.from_field or "",
            self.to_namespace,
            self.to_name,
            self.to_field or "",
            self.dep_class,
            self.subtype,
            self.masking,
            self.expr_hash or "",
        )


def hash_description(description: str | None) -> str | None:
    """Hash transformation metadata cleanly without storing literal values (XC-1)."""
    if not isinstance(description, str) or not description.strip():
        return None
    clean = description.strip()
    if _SHA256_RE.fullmatch(clean):
        return clean
    sanitized = _SINGLE_QUOTED_RE.sub("?", clean)
    sanitized = _WS_RE.sub(" ", sanitized).strip()
    digest = hashlib.sha256(sanitized.encode("utf-8")).hexdigest()[:16]
    return f"sha256:{digest}"


def validate_class_subtype(dep_class: str, subtype: str) -> None:
    if dep_class == "DIRECT":
        if subtype not in DIRECT_SUBTYPES:
            raise ValueError("Invalid OpenLineage columnLineage: DIRECT subtype mismatch")
    elif dep_class == "INDIRECT":
        if subtype not in INDIRECT_SUBTYPES:
            raise ValueError("Invalid OpenLineage columnLineage: INDIRECT subtype mismatch")
    else:
        raise ValueError("Invalid OpenLineage columnLineage: unknown dependency class")


def _parse_transformation(tx: Mapping, *, legacy_type: str | None = None, legacy_desc: str | None = None) -> tuple[str, str, bool, str | None]:
    subtype = tx.get("subtype")
    dep_class = tx.get("type")
    masking = bool(tx.get("masking", False))
    desc = tx.get("description") if isinstance(tx.get("description"), str) else legacy_desc

    if dep_class is None:
        if subtype in DIRECT_SUBTYPES:
            dep_class = "DIRECT"
        elif subtype in INDIRECT_SUBTYPES:
            dep_class = "INDIRECT"
        elif legacy_type:
            mapped = _LEGACY_TYPE_MAP.get(legacy_type.strip().upper())
            if mapped is None:
                raise ValueError("Invalid OpenLineage columnLineage: unsupported legacy transformationType")
            dep_class, subtype, legacy_mask = mapped
            masking = masking or legacy_mask
        else:
            raise ValueError("Invalid OpenLineage columnLineage: missing class and subtype")

    if not isinstance(subtype, str):
        raise ValueError("Invalid OpenLineage columnLineage: missing subtype")
    validate_class_subtype(dep_class, subtype)
    return dep_class, subtype, masking, hash_description(desc)


def validate_column_lineage_facet(facet: Mapping) -> None:
    """Validate ``ColumnLineageDatasetFacet`` (1-2-0 + 1-0-0/1-1-0 legacy) without leaking values."""
    if not isinstance(facet, Mapping):
        raise ValueError("Invalid OpenLineage columnLineage: facet must be an object")
    if next(_column_lineage_validator().iter_errors(dict(facet)), None) is not None:
        raise ValueError("Invalid OpenLineage columnLineage: schema validation failed")

    for _out_field, field_spec in (facet.get("fields") or {}).items():
        legacy_type = field_spec.get("transformationType")
        legacy_desc = field_spec.get("transformationDescription")
        for inp in field_spec.get("inputFields") or ():
            txs = inp.get("transformations")
            if txs:
                for tx in txs:
                    _parse_transformation(tx, legacy_type=legacy_type, legacy_desc=legacy_desc)
            elif legacy_type:
                mapped = _LEGACY_TYPE_MAP.get(str(legacy_type).strip().upper())
                if mapped is None:
                    raise ValueError("Invalid OpenLineage columnLineage: invalid transformationType")
            else:
                # OpenLineage 1-0-0 allows inputFields without transformations -> defaults to DIRECT/IDENTITY
                pass

    for inp in facet.get("dataset") or ():
        txs = inp.get("transformations") or ()
        if not txs:
            raise ValueError("Invalid OpenLineage columnLineage: dataset-level entry requires transformations")
        for tx in txs:
            dep_class, _subtype, _mask, _eh = _parse_transformation(tx)
            if dep_class != "INDIRECT":
                raise ValueError("Invalid OpenLineage columnLineage: dataset-level entry must be INDIRECT")


def validate_run_event(event: Mapping) -> None:
    """Validate an OpenLineage ``RunEvent`` and all embedded ``columnLineage`` facets (XC-1 safe)."""
    if not isinstance(event, Mapping):
        raise ValueError("Invalid OpenLineage RunEvent: must be an object")
    if next(_run_event_validator().iter_errors(dict(event)), None) is not None:
        raise ValueError("Invalid OpenLineage RunEvent: schema validation failed")
    for output in event.get("outputs") or ():
        facets = output.get("facets") or {}
        if "columnLineage" in facets:
            validate_column_lineage_facet(facets["columnLineage"])


def resolve_dataset_ref(namespace: str, name: str, *, resolver: Resolver | None = None) -> tuple[str, str]:
    """Normalize or resolve an OpenLineage ``(namespace, name)`` pair into canonical URN parts."""
    ns = str(namespace).strip()
    ds_name = str(name).strip()
    if not ns or not ds_name:
        raise ValueError("Invalid dataset reference: empty namespace or name")
    if is_ip(ns):
        raise ValueError("Invalid dataset reference: non-entity address")
    if _NAMESPACE_RE.fullmatch(ns):
        canonical = parse(f"{ns}/{ds_name}")
        return canonical.namespace, canonical.name
    active_resolver = resolver or Resolver()
    for kind, key in (("dataset", f"{ns}/{ds_name}"), ("db.table", ds_name), ("db.namespace", ns)):
        res = active_resolver.resolve(kind, key)
        if res.status == "non_entity":
            raise ValueError("Invalid dataset reference: non-entity address")
        if res.status == "resolved" and res.urn:
            parsed = parse(res.urn)
            if kind == "db.namespace":
                return parsed.namespace, f"{parsed.name}.{ds_name}" if parsed.name else ds_name
            return parsed.namespace, parsed.name
    if "://" in ns:
        parsed = parse(f"{ns}/{ds_name}")
        return parsed.namespace, parsed.name
    raise ValueError("Invalid dataset reference: unresolvable non-URN namespace")


def extract_column_lineage(
    run_event: Mapping,
    *,
    resolver: Resolver | None = None,
) -> list[ColumnLineageEdge]:
    """Extract canonical ``ColumnLineageEdge`` records from an OpenLineage ``RunEvent``."""
    validate_run_event(run_event)
    edges: dict[tuple, ColumnLineageEdge] = {}

    for output in run_event.get("outputs") or ():
        facets = output.get("facets") or {}
        cl = facets.get("columnLineage")
        if not cl:
            continue
        to_ns, to_name = resolve_dataset_ref(output["namespace"], output["name"], resolver=resolver)

        for out_field, field_spec in (cl.get("fields") or {}).items():
            legacy_type = field_spec.get("transformationType")
            legacy_desc = field_spec.get("transformationDescription")
            for inp in field_spec.get("inputFields") or ():
                from_ns, from_name = resolve_dataset_ref(inp["namespace"], inp["name"], resolver=resolver)
                from_field = normalize(f"{from_ns}/{from_name}#{inp['field']}").split("#", 1)[1]
                txs = inp.get("transformations") or []
                if not txs:
                    if legacy_type:
                        dep_class, subtype, masking, eh = _parse_transformation({}, legacy_type=legacy_type, legacy_desc=legacy_desc)
                    else:
                        dep_class, subtype, masking, eh = "DIRECT", "IDENTITY", False, hash_description(legacy_desc)
                    tx_tuples = [(dep_class, subtype, masking, eh)]
                else:
                    tx_tuples = [
                        _parse_transformation(tx, legacy_type=legacy_type, legacy_desc=legacy_desc)
                        for tx in txs
                    ]

                for dep_class, subtype, masking, eh in tx_tuples:
                    if dep_class == "INDIRECT":
                        # BL-5: INDIRECT normalizes to dataset-level target (to_field=None)
                        to_field_norm = None
                    else:
                        to_field_norm = normalize(f"{to_ns}/{to_name}#{out_field}").split("#", 1)[1]
                    key = (from_ns, from_name, from_field, to_ns, to_name, to_field_norm, dep_class, subtype, masking)
                    edges[key] = ColumnLineageEdge(
                        from_namespace=from_ns,
                        from_name=from_name,
                        from_field=from_field,
                        to_namespace=to_ns,
                        to_name=to_name,
                        to_field=to_field_norm,
                        dep_class=dep_class,
                        subtype=subtype,
                        masking=masking,
                        expr_hash=eh,
                    )

        for inp in cl.get("dataset") or ():
            from_ns, from_name = resolve_dataset_ref(inp["namespace"], inp["name"], resolver=resolver)
            from_field = normalize(f"{from_ns}/{from_name}#{inp['field']}").split("#", 1)[1]
            for tx in inp.get("transformations") or ():
                dep_class, subtype, masking, eh = _parse_transformation(tx)
                key = (from_ns, from_name, from_field, to_ns, to_name, None, dep_class, subtype, masking)
                edges[key] = ColumnLineageEdge(
                    from_namespace=from_ns,
                    from_name=from_name,
                    from_field=from_field,
                    to_namespace=to_ns,
                    to_name=to_name,
                    to_field=None,
                    dep_class=dep_class,
                    subtype=subtype,
                    masking=masking,
                    expr_hash=eh,
                )

    return sorted(edges.values(), key=lambda e: e.sort_key())


def _from_envelope_v2(event: Mapping, *, resolver: Resolver | None = None) -> list[ColumnLineageEdge]:
    edge = event.get("edge") or {}
    if edge.get("type") != "DERIVES":
        return []
    from_ds = edge["from"]
    to_ds = edge["to"]
    from_ns, from_name = resolve_dataset_ref(from_ds["namespace"], from_ds["name"], resolver=resolver)
    to_ns, to_name = resolve_dataset_ref(to_ds["namespace"], to_ds["name"], resolver=resolver)
    out: list[ColumnLineageEdge] = []
    for elem in edge.get("elements") or ():
        dep_class = elem["class"]
        subtype = elem["subtype"]
        validate_class_subtype(dep_class, subtype)
        to_field = None if dep_class == "INDIRECT" else elem.get("to")
        out.append(
            ColumnLineageEdge(
                from_namespace=from_ns,
                from_name=from_name,
                from_field=elem.get("from"),
                to_namespace=to_ns,
                to_name=to_name,
                to_field=to_field,
                dep_class=dep_class,
                subtype=subtype,
                masking=bool(elem.get("masking", False)),
                expr_hash=elem.get("exprHash"),
            )
        )
    return out


def _from_edge_change(change: Mapping) -> list[ColumnLineageEdge]:
    edge = change.get("edge") or {}
    if edge.get("type") != "DERIVES":
        return []
    dep_class = edge.get("class")
    subtype = edge.get("subtype")
    if not dep_class or not subtype:
        return []
    validate_class_subtype(dep_class, subtype)
    from_parsed = parse(edge["from"])
    to_parsed = parse(edge["to"])
    to_field = None if dep_class == "INDIRECT" else to_parsed.field
    hashes = (change.get("current") or {}).get("expressionHashes") or ()
    eh = hashes[0] if hashes else None
    return [
        ColumnLineageEdge(
            from_namespace=from_parsed.namespace,
            from_name=from_parsed.name,
            from_field=from_parsed.field,
            to_namespace=to_parsed.namespace,
            to_name=to_parsed.name,
            to_field=to_field,
            dep_class=dep_class,
            subtype=subtype,
            masking=bool(edge.get("masking", False)),
            expr_hash=eh,
        )
    ]


def normalize_column_lineage(
    source: Mapping | Sequence[Mapping | ColumnLineageEdge] | Iterable[Mapping | ColumnLineageEdge],
    *,
    resolver: Resolver | None = None,
) -> list[ColumnLineageEdge]:
    """Normalize OpenLineage RunEvents, envelope-v2 events, or EDGE_CHANGE records for lossless comparison."""
    items = [source] if isinstance(source, Mapping) else list(source)
    dedup: dict[tuple, ColumnLineageEdge] = {}

    for item in items:
        if isinstance(item, ColumnLineageEdge):
            edges = [item]
        elif isinstance(item, Mapping):
            if item.get("eventType") == "EVIDENCE" and "edge" in item:
                edges = _from_envelope_v2(item, resolver=resolver)
            elif item.get("eventType") == "EDGE_CHANGE" and "edge" in item:
                edges = _from_edge_change(item)
            else:
                edges = extract_column_lineage(item, resolver=resolver)
        else:
            raise TypeError(f"Unsupported lineage record type: {type(item).__name__}")

        for e in edges:
            validate_class_subtype(e.dep_class, e.subtype)
            norm_to_field = None if e.dep_class == "INDIRECT" else e.to_field
            key = (
                e.from_namespace,
                e.from_name,
                e.from_field,
                e.to_namespace,
                e.to_name,
                norm_to_field,
                e.dep_class,
                e.subtype,
                bool(e.masking),
            )
            dedup[key] = ColumnLineageEdge(
                from_namespace=e.from_namespace,
                from_name=e.from_name,
                from_field=e.from_field,
                to_namespace=e.to_namespace,
                to_name=e.to_name,
                to_field=norm_to_field,
                dep_class=e.dep_class,
                subtype=e.subtype,
                masking=bool(e.masking),
                expr_hash=e.expr_hash,
            )

    return sorted(dedup.values(), key=lambda e: e.sort_key())


def edge_tuples(
    source: Mapping | Sequence[Mapping | ColumnLineageEdge] | Iterable[Mapping | ColumnLineageEdge],
    *,
    resolver: Resolver | None = None,
) -> set[tuple[str, str, str | None, str, str, str | None, str, str, bool]]:
    """Return canonical tuple set for exact ``XC-4`` round-trip equality checks."""
    return {
        (
            e.from_namespace,
            e.from_name,
            e.from_field,
            e.to_namespace,
            e.to_name,
            e.to_field,
            e.dep_class,
            e.subtype,
            e.masking,
        )
        for e in normalize_column_lineage(source, resolver=resolver)
    }
