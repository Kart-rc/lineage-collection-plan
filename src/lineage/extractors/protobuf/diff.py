"""Field-number-keyed protobuf descriptor differ (WP-21).

Classifies:
- C1: Address.zip_code int32 -> string ('retyped', wire-incompatible, breaking)
- C2: package hipstershop -> oteldemo ('package_renamed', wire-compatible, build-breaking)
- C10: OrderResult.shipping_tracking_id -> tracking_id ('renamed', wire-compatible, source-breaking)
- C11: CartItem.quantity int32 -> int64 ('retyped', wire-incompatible, breaking)
- C13: OrderResult.promo_code = 6 ('added', wire-compatible, non-breaking)
"""
from __future__ import annotations

from dataclasses import dataclass

from .mapper import FieldNode, extract_proto_nodes
from .proto_text import parse_proto_text
from .wire import (
    FIELD_TYPE_NAMES,
    LABEL_NAMES,
    DescriptorIR,
    FieldDescriptorIR,
    FileDescriptorSetIR,
    ProtoWireError,
    decode_file_descriptor_set,
)


class DescriptorChange(dict):
    """Dict-compatible, JSON-serializable protobuf descriptor change record."""

    def __init__(
        self,
        *,
        kind: str,
        change_class: str,
        wire_compatible: bool,
        build_breaking: bool,
        message: str | None,
        field_number: int | None,
        old_name: str | None,
        new_name: str | None,
        old_type: str | None,
        new_type: str | None,
        elements: tuple[str, ...] | list[str] = (),
        new_elements: tuple[str, ...] | list[str] = (),
        reason: str = "",
    ) -> None:
        from_val = old_type if old_type is not None else old_name
        to_val = new_type if new_type is not None else new_name
        payload: dict[str, object] = {
            "kind": kind,
            "class": change_class,
            "from": from_val,
            "to": to_val,
            "change_class": change_class,
            "wire_compatible": wire_compatible,
            "build_breaking": build_breaking,
            "message": message,
            "field_number": field_number,
            "old_name": old_name,
            "new_name": new_name,
            "old_type": old_type,
            "new_type": new_type,
            "elements": list(elements),
            "new_elements": list(new_elements),
            "reason": reason,
        }
        super().__init__(payload)

    @property
    def kind(self) -> str:
        return self["kind"]

    @property
    def change_class(self) -> str:
        return self["change_class"]

    @property
    def wire_compatible(self) -> bool:
        return self["wire_compatible"]

    @property
    def build_breaking(self) -> bool:
        return self["build_breaking"]

    @property
    def message(self) -> str | None:
        return self["message"]

    @property
    def field_number(self) -> int | None:
        return self["field_number"]

    @property
    def old_name(self) -> str | None:
        return self["old_name"]

    @property
    def new_name(self) -> str | None:
        return self["new_name"]

    @property
    def old_type(self) -> str | None:
        return self["old_type"]

    @property
    def new_type(self) -> str | None:
        return self["new_type"]

    @property
    def elements(self) -> tuple[str, ...]:
        return tuple(self["elements"])

    @property
    def new_elements(self) -> tuple[str, ...]:
        return tuple(self["new_elements"])

    @property
    def reason(self) -> str:
        return self["reason"]

    def to_dict(self) -> dict[str, object]:
        return dict(self)


@dataclass(frozen=True)
class _MsgEntry:
    package: str
    rel_chain: str
    fqn: str
    descriptor: DescriptorIR


def _coerce_fds(value: FileDescriptorSetIR | bytes | bytearray | str) -> FileDescriptorSetIR:
    if isinstance(value, FileDescriptorSetIR):
        return value
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        try:
            return decode_file_descriptor_set(raw)
        except ProtoWireError:
            return parse_proto_text(raw.decode("utf-8"))
    if isinstance(value, str):
        return parse_proto_text(value)
    raise TypeError(f"unsupported protobuf descriptor input type: {type(value).__name__}")


def _collect_messages(fds: FileDescriptorSetIR) -> list[_MsgEntry]:
    entries: list[_MsgEntry] = []

    def walk(pkg: str, prefix: str, d: DescriptorIR) -> None:
        rel_chain = f"{prefix}.{d.name}" if prefix else d.name
        fqn = f".{pkg}.{rel_chain}" if pkg else f".{rel_chain}"
        entries.append(_MsgEntry(package=pkg, rel_chain=rel_chain, fqn=fqn, descriptor=d))
        for n in d.nested_types:
            walk(pkg, rel_chain, n)

    for f in fds.files:
        for m in f.message_types:
            walk(f.package, "", m)
    return entries


def _pair_messages(
    old: FileDescriptorSetIR,
    new: FileDescriptorSetIR,
) -> tuple[
    list[tuple[str, _MsgEntry, _MsgEntry]],
    list[tuple[str, _MsgEntry]],
    list[tuple[str, _MsgEntry]],
]:
    old_entries = _collect_messages(old)
    new_entries = _collect_messages(new)

    old_rel_counts: dict[str, int] = {}
    for e in old_entries:
        old_rel_counts[e.rel_chain] = old_rel_counts.get(e.rel_chain, 0) + 1
    new_rel_counts: dict[str, int] = {}
    for e in new_entries:
        new_rel_counts[e.rel_chain] = new_rel_counts.get(e.rel_chain, 0) + 1
    rel_pkgs: dict[str, set[str]] = {}
    for e in old_entries + new_entries:
        if e.package:
            rel_pkgs.setdefault(e.rel_chain, set()).add(e.package)

    old_by_fqn = {e.fqn: e for e in old_entries}
    new_by_fqn = {e.fqn: e for e in new_entries}

    paired: list[tuple[_MsgEntry, _MsgEntry]] = []
    used_old: set[str] = set()
    used_new: set[str] = set()

    # 1. Exact package-qualified FQN match
    for fqn in sorted(set(old_by_fqn) & set(new_by_fqn)):
        oe = old_by_fqn[fqn]
        ne = new_by_fqn[fqn]
        paired.append((oe, ne))
        used_old.add(oe.fqn)
        used_new.add(ne.fqn)

    # 2. Fallback for package rename (e.g. hipstershop -> oteldemo)
    rem_old = [e for e in old_entries if e.fqn not in used_old]
    rem_new = [e for e in new_entries if e.fqn not in used_new]
    if rem_old and rem_new:
        rem_old_by_rel: dict[str, list[_MsgEntry]] = {}
        rem_new_by_rel: dict[str, list[_MsgEntry]] = {}
        for e in rem_old:
            rem_old_by_rel.setdefault(e.rel_chain, []).append(e)
        for e in rem_new:
            rem_new_by_rel.setdefault(e.rel_chain, []).append(e)

        old_pkg_set = {f.package for f in old.files if f.package}
        new_pkg_set = {f.package for f in new.files if f.package}
        old_only_pkgs = old_pkg_set - new_pkg_set
        new_only_pkgs = new_pkg_set - old_pkg_set
        pkg_map: dict[str, str] = {}
        if len(old_only_pkgs) == 1 and len(new_only_pkgs) == 1:
            pkg_map[next(iter(old_only_pkgs))] = next(iter(new_only_pkgs))
        elif len(old_pkg_set) == 1 and len(new_pkg_set) == 1 and old_pkg_set != new_pkg_set:
            pkg_map[next(iter(old_pkg_set))] = next(iter(new_pkg_set))

        for rel_chain in sorted(set(rem_old_by_rel) & set(rem_new_by_rel)):
            o_list = rem_old_by_rel[rel_chain]
            n_list = rem_new_by_rel[rel_chain]
            if len(o_list) == 1 and len(n_list) == 1:
                oe, ne = o_list[0], n_list[0]
                if oe.package == ne.package or (
                    oe.package in pkg_map and pkg_map[oe.package] == ne.package
                ):
                    paired.append((oe, ne))
                    used_old.add(oe.fqn)
                    used_new.add(ne.fqn)

    def _display_name(e: _MsgEntry) -> str:
        ambiguous = (
            old_rel_counts.get(e.rel_chain, 0) > 1
            or new_rel_counts.get(e.rel_chain, 0) > 1
        )
        return f"{e.package}.{e.rel_chain}" if (ambiguous and e.package) else e.rel_chain

    def _unpaired_display_name(e: _MsgEntry) -> str:
        ambiguous = (
            old_rel_counts.get(e.rel_chain, 0) > 1
            or new_rel_counts.get(e.rel_chain, 0) > 1
            or len(rel_pkgs.get(e.rel_chain, ())) > 1
        )
        return f"{e.package}.{e.rel_chain}" if (ambiguous and e.package) else e.rel_chain

    result: list[tuple[str, _MsgEntry, _MsgEntry]] = [
        (_display_name(oe), oe, ne) for oe, ne in paired
    ]
    result.sort(key=lambda item: (item[0], item[1].fqn))

    unpaired_old = [
        (_unpaired_display_name(e), e)
        for e in old_entries
        if e.fqn not in used_old
    ]
    unpaired_old.sort(key=lambda item: (item[0], item[1].fqn))

    unpaired_new = [
        (_unpaired_display_name(e), e)
        for e in new_entries
        if e.fqn not in used_new
    ]
    unpaired_new.sort(key=lambda item: (item[0], item[1].fqn))

    return result, unpaired_old, unpaired_new


def _field_type_str(f: FieldDescriptorIR) -> str:
    if f.field_type in (11, 14) and f.type_name:
        return f.type_name.rsplit(".", 1)[-1]
    return FIELD_TYPE_NAMES.get(f.field_type, f"type_{f.field_type}")


def _matching_element_urns(nodes: list[FieldNode], msg_fqn: str, field_number: int) -> tuple[str, ...]:
    matched = [
        n.element_urn
        for n in nodes
        if any(fqn == msg_fqn and num == field_number for fqn, num in zip(n.message_fqn_chain, n.field_number_path))
    ]
    return tuple(sorted(set(matched)))


def diff_descriptors(
    old: FileDescriptorSetIR | bytes | bytearray | str,
    new: FileDescriptorSetIR | bytes | bytearray | str,
    *,
    environment: str = "otel-demo",
    call_aliases: dict[tuple[str, str], str] | None = None,
    topic_bindings: dict[str, str] | None = None,
) -> list[DescriptorChange]:
    """Diff two protobuf descriptor snapshots (IR, wire bytes, or .proto text) strictly by field number."""
    old_ir = _coerce_fds(old)
    new_ir = _coerce_fds(new)
    changes: list[DescriptorChange] = []

    old_pkgs = sorted({f.package for f in old_ir.files if f.package})
    new_pkgs = sorted({f.package for f in new_ir.files if f.package})
    if old_pkgs != new_pkgs:
        changes.append(
            DescriptorChange(
                kind="package_renamed",
                change_class="potentially_breaking",
                wire_compatible=True,
                build_breaking=True,
                message=None,
                field_number=None,
                old_name=",".join(old_pkgs),
                new_name=",".join(new_pkgs),
                old_type=None,
                new_type=None,
                elements=(),
                new_elements=(),
                reason="protobuf package renamed; field numbers and types unchanged (wire-compatible, build-breaking)",
            )
        )

    old_nodes = extract_proto_nodes(
        old_ir, environment=environment, call_aliases=call_aliases, topic_bindings=topic_bindings
    )
    new_nodes = extract_proto_nodes(
        new_ir, environment=environment, call_aliases=call_aliases, topic_bindings=topic_bindings
    )

    paired_msgs, unpaired_old, unpaired_new = _pair_messages(old_ir, new_ir)

    for msg_name, old_entry in unpaired_old:
        if old_entry.descriptor.fields:
            for of in sorted(old_entry.descriptor.fields, key=lambda f: f.number):
                els = _matching_element_urns(old_nodes, old_entry.fqn, of.number)
                changes.append(
                    DescriptorChange(
                        kind="removed",
                        change_class="breaking",
                        wire_compatible=False,
                        build_breaking=True,
                        message=msg_name,
                        field_number=of.number,
                        old_name=of.name,
                        new_name=None,
                        old_type=_field_type_str(of),
                        new_type=None,
                        elements=els,
                        new_elements=(),
                        reason=f"message {msg_name} removed (field #{of.number} {of.name})",
                    )
                )
        else:
            changes.append(
                DescriptorChange(
                    kind="removed",
                    change_class="breaking",
                    wire_compatible=False,
                    build_breaking=True,
                    message=msg_name,
                    field_number=None,
                    old_name=msg_name,
                    new_name=None,
                    old_type=None,
                    new_type=None,
                    elements=(),
                    new_elements=(),
                    reason=f"message {msg_name} removed",
                )
            )

    for msg_name, new_entry in unpaired_new:
        if new_entry.descriptor.fields:
            for nf in sorted(new_entry.descriptor.fields, key=lambda f: f.number):
                new_els = _matching_element_urns(new_nodes, new_entry.fqn, nf.number)
                changes.append(
                    DescriptorChange(
                        kind="added",
                        change_class="non_breaking",
                        wire_compatible=True,
                        build_breaking=False,
                        message=msg_name,
                        field_number=nf.number,
                        old_name=None,
                        new_name=nf.name,
                        old_type=None,
                        new_type=_field_type_str(nf),
                        elements=new_els,
                        new_elements=new_els,
                        reason=f"message {msg_name} added (field #{nf.number} {nf.name})",
                    )
                )
        else:
            changes.append(
                DescriptorChange(
                    kind="added",
                    change_class="non_breaking",
                    wire_compatible=True,
                    build_breaking=False,
                    message=msg_name,
                    field_number=None,
                    old_name=None,
                    new_name=msg_name,
                    old_type=None,
                    new_type=None,
                    elements=(),
                    new_elements=(),
                    reason=f"message {msg_name} added",
                )
            )

    for msg_name, old_entry, new_entry in paired_msgs:
        old_by_num = {f.number: f for f in old_entry.descriptor.fields}
        new_by_num = {f.number: f for f in new_entry.descriptor.fields}

        for num in sorted(set(old_by_num) | set(new_by_num)):
            if num in old_by_num and num not in new_by_num:
                of = old_by_num[num]
                els = _matching_element_urns(old_nodes, old_entry.fqn, num)
                changes.append(
                    DescriptorChange(
                        kind="removed",
                        change_class="breaking",
                        wire_compatible=False,
                        build_breaking=True,
                        message=msg_name,
                        field_number=num,
                        old_name=of.name,
                        new_name=None,
                        old_type=_field_type_str(of),
                        new_type=None,
                        elements=els,
                        new_elements=(),
                        reason=f"field {msg_name}#{num} ({of.name}) removed",
                    )
                )
            elif num not in old_by_num and num in new_by_num:
                nf = new_by_num[num]
                new_els = _matching_element_urns(new_nodes, new_entry.fqn, num)
                changes.append(
                    DescriptorChange(
                        kind="added",
                        change_class="non_breaking",
                        wire_compatible=True,
                        build_breaking=False,
                        message=msg_name,
                        field_number=num,
                        old_name=None,
                        new_name=nf.name,
                        old_type=None,
                        new_type=_field_type_str(nf),
                        elements=new_els,
                        new_elements=new_els,
                        reason=f"field {msg_name}#{num} ({nf.name}) added as new field number",
                    )
                )
            else:
                of = old_by_num[num]
                nf = new_by_num[num]
                old_t = _field_type_str(of)
                new_t = _field_type_str(nf)
                old_lbl = LABEL_NAMES.get(of.label, "optional")
                new_lbl = LABEL_NAMES.get(nf.label, "optional")
                old_els = _matching_element_urns(old_nodes, old_entry.fqn, num)
                new_els = _matching_element_urns(new_nodes, new_entry.fqn, num)
                if old_t != new_t or old_lbl != new_lbl:
                    old_desc = f"{old_lbl} {old_t}" if old_lbl == "repeated" else old_t
                    new_desc = f"{new_lbl} {new_t}" if new_lbl == "repeated" else new_t
                    changes.append(
                        DescriptorChange(
                            kind="retyped",
                            change_class="breaking",
                            wire_compatible=False,
                            build_breaking=True,
                            message=msg_name,
                            field_number=num,
                            old_name=of.name,
                            new_name=nf.name,
                            old_type=old_desc,
                            new_type=new_desc,
                            elements=old_els,
                            new_elements=new_els,
                            reason=f"field {msg_name}#{num} retyped from {old_desc} to {new_desc} (wire-incompatible)",
                        )
                    )
                elif of.name != nf.name:
                    changes.append(
                        DescriptorChange(
                            kind="renamed",
                            change_class="breaking",
                            wire_compatible=True,
                            build_breaking=True,
                            message=msg_name,
                            field_number=num,
                            old_name=of.name,
                            new_name=nf.name,
                            old_type=old_t,
                            new_type=new_t,
                            elements=old_els,
                            new_elements=new_els,
                            reason=f"field {msg_name}#{num} renamed {of.name} -> {nf.name} (wire-compatible, source-breaking)",
                        )
                    )

    return changes


diff_proto = diff_descriptors
