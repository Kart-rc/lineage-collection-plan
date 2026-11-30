"""Canonical api:// and kafka:// URN mapping using field number identity (WP-21)."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import re

from lineage.urn import normalize as normalize_urn, parse as parse_urn

from .wire import (
    FIELD_TYPE_NAMES,
    LABEL_NAMES,
    DescriptorIR,
    FieldDescriptorIR,
    FileDescriptorIR,
    FileDescriptorSetIR,
)

DEFAULT_CALL_ALIASES: dict[tuple[str, str], str] = {
    ("ShippingService", "GetQuote"): "POST /get-quote",
    ("ShippingService", "ShipOrder"): "POST /ship-order",
}

DEFAULT_TOPIC_BINDINGS: dict[str, str] = {
    "OrderResult": "orders",
}

_CAMEL_RE = re.compile(r"([a-z0-9])([A-Z])")


@dataclass(frozen=True)
class FieldNode:
    dataset_urn: str
    field_path: str
    element_urn: str
    field_number_path: tuple[int, ...]
    message_chain: tuple[str, ...]
    field_name: str
    field_type: str
    label: str
    expr_hash: str
    message_fqn_chain: tuple[str, ...] = ()


def service_slug(service_name: str) -> str:
    base = service_name[:-7] if service_name.endswith("Service") and len(service_name) > 7 else service_name
    return _CAMEL_RE.sub(r"\1-\2", base).lower()


def _index_messages(fds: FileDescriptorSetIR) -> tuple[dict[str, DescriptorIR], dict[str, str], dict[str, str]]:
    """Return (lookup -> DescriptorIR, short_name -> fqn, lookup -> canonical_fqn) across all files."""
    by_fqn: dict[str, DescriptorIR] = {}
    by_short: dict[str, str] = {}
    canonical_fqn: dict[str, str] = {}

    def walk(scope: str, short_scope: str, desc: DescriptorIR) -> None:
        fqn = f"{scope}.{desc.name}"
        short = f"{short_scope}.{desc.name}" if short_scope else desc.name
        by_fqn[fqn] = desc
        by_fqn[fqn.lstrip(".")] = desc
        canonical_fqn[fqn] = fqn
        canonical_fqn[fqn.lstrip(".")] = fqn
        by_short.setdefault(short, fqn)
        for nested in desc.nested_types:
            walk(fqn, short, nested)

    for f in fds.files:
        pkg = f".{f.package}" if f.package else ""
        for msg in f.message_types:
            walk(pkg, "", msg)
    return by_fqn, by_short, canonical_fqn


def _short_msg_name(type_name: str, package: str = "") -> str:
    cleaned = type_name.lstrip(".")
    if package and cleaned.startswith(package + "."):
        return cleaned[len(package) + 1 :]
    return cleaned.rsplit(".", 1)[-1]


def _field_type_token(f: FieldDescriptorIR) -> str:
    if f.field_type == 11:
        return f"message:{f.type_name.rsplit('.', 1)[-1]}"
    if f.field_type == 14:
        return f"enum:{f.type_name.rsplit('.', 1)[-1]}"
    return FIELD_TYPE_NAMES.get(f.field_type, f"type_{f.field_type}")


def _compute_field_expr_hash(num_path: tuple[int, ...], label: str, ftype: str) -> str:
    payload = f"proto:num_path={'.'.join(map(str, num_path))}:label={label}:type={ftype}"
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _expand_message_fields(
    root_fqn: str,
    dataset_urn: str,
    by_fqn: dict[str, DescriptorIR],
    *,
    canonical_fqn: dict[str, str] | None = None,
    package: str = "",
) -> list[FieldNode]:
    nodes: list[FieldNode] = []
    norm_dataset = normalize_urn(dataset_urn)
    fqn_lookup = canonical_fqn or {}

    def walk(
        msg_fqn: str,
        path_prefix: str,
        num_prefix: tuple[int, ...],
        msg_chain: tuple[str, ...],
        fqn_chain: tuple[str, ...],
        visited: frozenset[str],
    ) -> None:
        desc = by_fqn.get(msg_fqn) or by_fqn.get(msg_fqn.lstrip("."))
        resolved_fqn = fqn_lookup.get(msg_fqn) or fqn_lookup.get(msg_fqn.lstrip(".")) or (
            msg_fqn if msg_fqn.startswith(".") else f".{msg_fqn}"
        )
        if desc is None or resolved_fqn in visited:
            return
        next_visited = visited | {resolved_fqn}
        cur_chain = msg_chain + (desc.name,)
        cur_fqn_chain = fqn_chain + (resolved_fqn,)
        for f in sorted(desc.fields, key=lambda item: item.number):
            label = LABEL_NAMES.get(f.label, "optional")
            num_path = num_prefix + (f.number,)
            is_msg = f.field_type == 11 and bool(f.type_name)
            nested_desc = (by_fqn.get(f.type_name) or by_fqn.get(f.type_name.lstrip("."))) if is_msg else None
            if nested_desc is not None:
                sub_prefix = f"{path_prefix}{f.name}[]." if f.is_repeated else f"{path_prefix}{f.name}."
                walk(f.type_name, sub_prefix, num_path, cur_chain, cur_fqn_chain, next_visited)
            else:
                fpath = f"{path_prefix}{f.name}[]" if f.is_repeated else f"{path_prefix}{f.name}"
                ftype = _field_type_token(f)
                nodes.append(
                    FieldNode(
                        dataset_urn=norm_dataset,
                        field_path=fpath,
                        element_urn=normalize_urn(f"{norm_dataset}#{fpath}"),
                        field_number_path=num_path,
                        message_chain=cur_chain,
                        field_name=f.name,
                        field_type=ftype,
                        label=label,
                        expr_hash=_compute_field_expr_hash(num_path, label, ftype),
                        message_fqn_chain=cur_fqn_chain,
                    )
                )

    walk(root_fqn, "", (), (), (), frozenset())
    return nodes


def extract_proto_nodes(
    fds: FileDescriptorSetIR,
    *,
    environment: str = "otel-demo",
    call_aliases: dict[tuple[str, str], str] | None = None,
    topic_bindings: dict[str, str] | None = None,
) -> list[FieldNode]:
    """Map services and topic-bound messages in ``fds`` to canonical ``FieldNode``s."""
    aliases = DEFAULT_CALL_ALIASES if call_aliases is None else call_aliases
    topics = DEFAULT_TOPIC_BINDINGS if topic_bindings is None else topic_bindings
    by_fqn, by_short, canonical_fqn = _index_messages(fds)
    all_nodes: list[FieldNode] = []

    for f in fds.files:
        for svc in f.services:
            slug = service_slug(svc.name)
            for method in svc.methods:
                call_name = aliases.get((svc.name, method.name), method.name)
                req_dataset = f"api://{environment}/{slug}/{call_name}/request"
                resp_dataset = f"api://{environment}/{slug}/{call_name}/response"
                if method.input_type:
                    all_nodes.extend(
                        _expand_message_fields(
                            method.input_type, req_dataset, by_fqn, canonical_fqn=canonical_fqn, package=f.package
                        )
                    )
                if method.output_type:
                    all_nodes.extend(
                        _expand_message_fields(
                            method.output_type, resp_dataset, by_fqn, canonical_fqn=canonical_fqn, package=f.package
                        )
                    )

        for msg_key, topic in sorted(topics.items()):
            fqn = msg_key if msg_key in by_fqn else (
                f".{f.package}.{msg_key}" if f.package and f".{f.package}.{msg_key}" in by_fqn else by_short.get(msg_key, "")
            )
            if fqn and fqn in by_fqn:
                kafka_dataset = f"kafka://{environment}/{topic}"
                all_nodes.extend(
                    _expand_message_fields(fqn, kafka_dataset, by_fqn, canonical_fqn=canonical_fqn, package=f.package)
                )

    # Deduplicate deterministically by (dataset_urn, field_path)
    seen: dict[tuple[str, str], FieldNode] = {}
    for node in all_nodes:
        seen[(node.dataset_urn, node.field_path)] = node
    return [seen[k] for k in sorted(seen)]


def build_proto_events(
    nodes: list[FieldNode],
    *,
    timestamp: str,
    commit: str,
    source_path: str,
    unit_block: dict,
    producer: str,
) -> list[dict]:
    """Group ``FieldNode``s by dataset into schema-valid envelope-v2 EVIDENCE events."""
    by_dataset: dict[str, list[FieldNode]] = {}
    for node in nodes:
        by_dataset.setdefault(node.dataset_urn, []).append(node)

    events: list[dict] = []
    for ds_urn_str in sorted(by_dataset):
        ds_urn = parse_urn(normalize_urn(ds_urn_str))
        elements = [
            {
                "from": n.field_path,
                "to": n.field_path,
                "class": "DIRECT",
                "subtype": "IDENTITY",
                "exprHash": n.expr_hash,
            }
            for n in sorted(by_dataset[ds_urn_str], key=lambda x: (x.field_number_path, x.field_path))
        ]
        events.append(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": timestamp,
                "producer": producer,
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": ds_urn.namespace, "name": ds_urn.name},
                    "to": {"namespace": ds_urn.namespace, "name": ds_urn.name},
                    "elements": elements,
                },
                "evidence": {
                    "source": "ci_static",
                    "runtime": False,
                    "observedAt": timestamp,
                    "replaces": "unit",
                    "rawRef": f"git://{commit}/{source_path}",
                    "location": {
                        "path": source_path,
                        "line": 1,
                        "text": f"protobuf schema {ds_urn.name}",
                    },
                },
                "unit": unit_block,
            }
        )
    return events
