"""Protobuf descriptor diff and SQL AST diff integrations for WP-32."""
from __future__ import annotations

from typing import Any

from lineage.extractors.protobuf.diff import DescriptorChange, diff_descriptors
from lineage.extractors.protobuf.wire import FileDescriptorSetIR

from .rules import classify_change, hash_sql_expr


def diff_and_classify_sql(
    old_sql: str | None,
    new_sql: str | None,
    *,
    element: str,
    old_expr_hash: str | None = None,
    new_expr_hash: str | None = None,
    opaque: bool = False,
    opaque_reason: str | None = None,
) -> dict[str, Any]:
    """Compare two SQL expressions or queries via SQLGlot AST normalization and classify."""
    if opaque or opaque_reason:
        return classify_change(
            {
                "element": element,
                "kind": "logic_changed",
                "from": old_expr_hash,
                "to": new_expr_hash,
                "old_expr": old_sql,
                "new_expr": new_sql,
                "opaque": True,
                "opaque_reason": opaque_reason or "UNPARSED_LANGUAGE",
            }
        )

    old_digest = old_expr_hash or hash_sql_expr(old_sql)
    new_digest = new_expr_hash or hash_sql_expr(new_sql)

    if old_sql is not None and old_digest is None:
        return classify_change(
            {
                "element": element,
                "kind": "logic_changed",
                "from": old_expr_hash,
                "to": new_expr_hash,
                "opaque": True,
                "opaque_reason": "DYNAMIC_SQL",
            }
        )
    if new_sql is not None and new_digest is None:
        return classify_change(
            {
                "element": element,
                "kind": "logic_changed",
                "from": old_expr_hash,
                "to": new_expr_hash,
                "opaque": True,
                "opaque_reason": "DYNAMIC_SQL",
            }
        )

    return classify_change(
        {
            "element": element,
            "kind": "sql_modified",
            "from": old_digest,
            "to": new_digest,
            "old_expr": old_sql if old_sql is not None else old_digest,
            "new_expr": new_sql if new_sql is not None else new_digest,
        }
    )


def _descriptor_change_elements(
    change: DescriptorChange,
    *,
    environment: str,
    default_element: str | None,
) -> list[str]:
    if change.elements:
        return list(change.elements)
    if change.new_elements:
        return list(change.new_elements)
    if change.kind == "package_renamed":
        return [default_element or f"kafka://{environment}/orders"]
    msg = change.message or "unknown"
    field = change.old_name or change.new_name
    if field:
        return [f"proto://{environment}/{msg}#{field}"]
    return [default_element or f"proto://{environment}/{msg}"]


def diff_and_classify_proto(
    old: FileDescriptorSetIR | bytes | bytearray | str,
    new: FileDescriptorSetIR | bytes | bytearray | str,
    *,
    environment: str = "otel-demo",
    default_element: str | None = None,
    call_aliases: dict[tuple[str, str], str] | None = None,
    topic_bindings: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Diff two protobuf descriptors by field number and classify each element change."""
    raw_changes = diff_descriptors(
        old,
        new,
        environment=environment,
        call_aliases=call_aliases,
        topic_bindings=topic_bindings,
    )
    classified: list[dict[str, Any]] = []
    for ch in raw_changes:
        if ch.kind in {"renamed", "package_renamed"}:
            from_val = ch.old_name if ch.old_name is not None else ch.get("from")
            to_val = ch.new_name if ch.new_name is not None else ch.get("to")
        elif ch.kind == "retyped":
            from_val = ch.old_type if ch.old_type is not None else ch.get("from")
            to_val = ch.new_type if ch.new_type is not None else ch.get("to")
        else:
            from_val = ch.get("from")
            to_val = ch.get("to")
        for element in _descriptor_change_elements(
            ch, environment=environment, default_element=default_element
        ):
            payload = {
                "element": element,
                "kind": ch.kind,
                "from": from_val,
                "to": to_val,
                "wire_compatible": ch.wire_compatible,
                "build_breaking": ch.build_breaking,
                "reason": ch.reason,
                "class": ch.change_class,
            }
            entry = classify_change(payload)
            if ch.field_number is not None:
                entry["field_number"] = ch.field_number
            if ch.message is not None:
                entry["message"] = ch.message
            classified.append(entry)
    return classified
