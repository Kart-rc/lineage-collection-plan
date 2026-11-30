"""Pure-Python FileDescriptorSet binary wire decoder and encoder (WP-21).

Implements standard protobuf wire format (varint, 64-bit, length-delimited,
32-bit) for ``google.protobuf.FileDescriptorSet`` without ``protoc`` or any
C-extension dependency.
"""
from __future__ import annotations

from dataclasses import dataclass, field


class ProtoWireError(ValueError):
    """Raised when binary FileDescriptorSet wire bytes are malformed."""


# google.protobuf.FieldDescriptorProto.Type enum values
FIELD_TYPE_NAMES: dict[int, str] = {
    1: "double",
    2: "float",
    3: "int64",
    4: "uint64",
    5: "int32",
    6: "fixed64",
    7: "fixed32",
    8: "bool",
    9: "string",
    10: "group",
    11: "message",
    12: "bytes",
    13: "uint32",
    14: "enum",
    15: "sfixed32",
    16: "sfixed64",
    17: "sint32",
    18: "sint64",
}
FIELD_NAME_TO_TYPE: dict[str, int] = {v: k for k, v in FIELD_TYPE_NAMES.items()}

LABEL_OPTIONAL = 1
LABEL_REQUIRED = 2
LABEL_REPEATED = 3
LABEL_NAMES: dict[int, str] = {
    LABEL_OPTIONAL: "optional",
    LABEL_REQUIRED: "required",
    LABEL_REPEATED: "repeated",
}


@dataclass(frozen=True)
class FieldDescriptorIR:
    name: str
    number: int
    label: int = LABEL_OPTIONAL
    field_type: int = 9  # TYPE_STRING
    type_name: str = ""
    oneof_index: int | None = None
    proto3_optional: bool = False

    @property
    def type_label(self) -> str:
        if self.field_type in (11, 14) and self.type_name:
            return self.type_name.lstrip(".")
        return FIELD_TYPE_NAMES.get(self.field_type, f"type_{self.field_type}")

    @property
    def is_repeated(self) -> bool:
        return self.label == LABEL_REPEATED


@dataclass(frozen=True)
class EnumValueDescriptorIR:
    name: str
    number: int


@dataclass(frozen=True)
class EnumDescriptorIR:
    name: str
    values: tuple[EnumValueDescriptorIR, ...] = ()


@dataclass(frozen=True)
class DescriptorIR:
    name: str
    fields: tuple[FieldDescriptorIR, ...] = ()
    nested_types: tuple[DescriptorIR, ...] = ()
    enum_types: tuple[EnumDescriptorIR, ...] = ()
    oneof_decls: tuple[str, ...] = ()


@dataclass(frozen=True)
class MethodDescriptorIR:
    name: str
    input_type: str
    output_type: str
    client_streaming: bool = False
    server_streaming: bool = False


@dataclass(frozen=True)
class ServiceDescriptorIR:
    name: str
    methods: tuple[MethodDescriptorIR, ...] = ()


@dataclass(frozen=True)
class FileDescriptorIR:
    name: str
    package: str = ""
    dependencies: tuple[str, ...] = ()
    message_types: tuple[DescriptorIR, ...] = ()
    enum_types: tuple[EnumDescriptorIR, ...] = ()
    services: tuple[ServiceDescriptorIR, ...] = ()
    syntax: str = "proto3"


@dataclass(frozen=True)
class FileDescriptorSetIR:
    files: tuple[FileDescriptorIR, ...] = ()


# ---------------------------------------------------------------------------
# Low-level protobuf wire primitives
# ---------------------------------------------------------------------------


def _read_varint(buf: bytes, pos: int, end: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while pos < end:
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, pos
        shift += 7
        if shift >= 70:
            raise ProtoWireError("varint overflow in descriptor wire bytes")
    raise ProtoWireError("truncated varint in descriptor wire bytes")


def _read_length_delimited(buf: bytes, pos: int, end: int) -> tuple[bytes, int]:
    length, pos = _read_varint(buf, pos, end)
    if length < 0 or pos + length > end:
        raise ProtoWireError("truncated length-delimited field in descriptor wire bytes")
    return buf[pos : pos + length], pos + length


def _skip_field(buf: bytes, pos: int, end: int, wire_type: int) -> int:
    if wire_type == 0:
        _, pos = _read_varint(buf, pos, end)
        return pos
    if wire_type == 1:
        if pos + 8 > end:
            raise ProtoWireError("truncated 64-bit field")
        return pos + 8
    if wire_type == 2:
        _, pos = _read_length_delimited(buf, pos, end)
        return pos
    if wire_type == 5:
        if pos + 4 > end:
            raise ProtoWireError("truncated 32-bit field")
        return pos + 4
    raise ProtoWireError(f"unsupported wire type {wire_type}")


def _iter_fields(buf: bytes):
    pos = 0
    end = len(buf)
    while pos < end:
        tag, pos = _read_varint(buf, pos, end)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if field_num == 0:
            raise ProtoWireError("invalid field number 0 in descriptor wire bytes")
        if wire_type == 0:
            val, pos = _read_varint(buf, pos, end)
            yield field_num, wire_type, val
        elif wire_type == 2:
            raw, pos = _read_length_delimited(buf, pos, end)
            yield field_num, wire_type, raw
        else:
            pos = _skip_field(buf, pos, end, wire_type)


def _decode_str(raw: bytes) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtoWireError("invalid UTF-8 string in descriptor") from exc


def _decode_field(buf: bytes) -> FieldDescriptorIR:
    name = ""
    number = 0
    label = LABEL_OPTIONAL
    field_type = 9
    type_name = ""
    oneof_index: int | None = None
    proto3_optional = False
    for fnum, wtype, val in _iter_fields(buf):
        if fnum == 1 and wtype == 2:
            name = _decode_str(val)
        elif fnum == 3 and wtype == 0:
            number = int(val)
        elif fnum == 4 and wtype == 0:
            label = int(val)
        elif fnum == 5 and wtype == 0:
            field_type = int(val)
        elif fnum == 6 and wtype == 2:
            type_name = _decode_str(val)
        elif fnum == 9 and wtype == 0:
            oneof_index = int(val)
        elif fnum == 17 and wtype == 0:
            proto3_optional = bool(val)
    if not name or number <= 0:
        raise ProtoWireError("FieldDescriptorProto missing name or positive number")
    return FieldDescriptorIR(
        name=name,
        number=number,
        label=label,
        field_type=field_type,
        type_name=type_name,
        oneof_index=oneof_index,
        proto3_optional=proto3_optional,
    )


def _decode_enum(buf: bytes) -> EnumDescriptorIR:
    name = ""
    values: list[EnumValueDescriptorIR] = []
    for fnum, wtype, val in _iter_fields(buf):
        if fnum == 1 and wtype == 2:
            name = _decode_str(val)
        elif fnum == 2 and wtype == 2:
            v_name = ""
            v_num = 0
            for vf, vw, vval in _iter_fields(val):
                if vf == 1 and vw == 2:
                    v_name = _decode_str(vval)
                elif vf == 2 and vw == 0:
                    raw_num = int(vval) & 0xFFFFFFFF
                    v_num = raw_num - 0x100000000 if raw_num >= 0x80000000 else raw_num
            if v_name:
                values.append(EnumValueDescriptorIR(name=v_name, number=v_num))
    return EnumDescriptorIR(name=name, values=tuple(values))


def _decode_descriptor(buf: bytes) -> DescriptorIR:
    name = ""
    fields: list[FieldDescriptorIR] = []
    nested: list[DescriptorIR] = []
    enums: list[EnumDescriptorIR] = []
    oneofs: list[str] = []
    for fnum, wtype, val in _iter_fields(buf):
        if fnum == 1 and wtype == 2:
            name = _decode_str(val)
        elif fnum == 2 and wtype == 2:
            fields.append(_decode_field(val))
        elif fnum == 3 and wtype == 2:
            nested.append(_decode_descriptor(val))
        elif fnum == 4 and wtype == 2:
            enums.append(_decode_enum(val))
        elif fnum == 8 and wtype == 2:
            for of_num, of_w, of_val in _iter_fields(val):
                if of_num == 1 and of_w == 2:
                    oneofs.append(_decode_str(of_val))
    if not name:
        raise ProtoWireError("DescriptorProto missing name")
    return DescriptorIR(
        name=name,
        fields=tuple(fields),
        nested_types=tuple(nested),
        enum_types=tuple(enums),
        oneof_decls=tuple(oneofs),
    )


def _decode_method(buf: bytes) -> MethodDescriptorIR:
    name = ""
    input_type = ""
    output_type = ""
    client_streaming = False
    server_streaming = False
    for fnum, wtype, val in _iter_fields(buf):
        if fnum == 1 and wtype == 2:
            name = _decode_str(val)
        elif fnum == 2 and wtype == 2:
            input_type = _decode_str(val)
        elif fnum == 3 and wtype == 2:
            output_type = _decode_str(val)
        elif fnum == 5 and wtype == 0:
            client_streaming = bool(val)
        elif fnum == 6 and wtype == 0:
            server_streaming = bool(val)
    if not name:
        raise ProtoWireError("MethodDescriptorProto missing name")
    return MethodDescriptorIR(
        name=name,
        input_type=input_type,
        output_type=output_type,
        client_streaming=client_streaming,
        server_streaming=server_streaming,
    )


def _decode_service(buf: bytes) -> ServiceDescriptorIR:
    name = ""
    methods: list[MethodDescriptorIR] = []
    for fnum, wtype, val in _iter_fields(buf):
        if fnum == 1 and wtype == 2:
            name = _decode_str(val)
        elif fnum == 2 and wtype == 2:
            methods.append(_decode_method(val))
    if not name:
        raise ProtoWireError("ServiceDescriptorProto missing name")
    return ServiceDescriptorIR(name=name, methods=tuple(methods))


def _decode_file(buf: bytes) -> FileDescriptorIR:
    name = ""
    package = ""
    deps: list[str] = []
    messages: list[DescriptorIR] = []
    enums: list[EnumDescriptorIR] = []
    services: list[ServiceDescriptorIR] = []
    syntax = "proto3"
    for fnum, wtype, val in _iter_fields(buf):
        if fnum == 1 and wtype == 2:
            name = _decode_str(val)
        elif fnum == 2 and wtype == 2:
            package = _decode_str(val)
        elif fnum == 3 and wtype == 2:
            deps.append(_decode_str(val))
        elif fnum == 4 and wtype == 2:
            messages.append(_decode_descriptor(val))
        elif fnum == 5 and wtype == 2:
            enums.append(_decode_enum(val))
        elif fnum == 6 and wtype == 2:
            services.append(_decode_service(val))
        elif fnum == 12 and wtype == 2:
            syntax = _decode_str(val)
    return FileDescriptorIR(
        name=name or "schema.proto",
        package=package,
        dependencies=tuple(deps),
        message_types=tuple(messages),
        enum_types=tuple(enums),
        services=tuple(services),
        syntax=syntax,
    )


def decode_file_descriptor_set(data: bytes) -> FileDescriptorSetIR:
    """Decode binary ``google.protobuf.FileDescriptorSet`` bytes into IR."""
    if not data:
        raise ProtoWireError("empty FileDescriptorSet payload")
    files: list[FileDescriptorIR] = []
    saw_known = False
    for fnum, wtype, val in _iter_fields(data):
        if fnum == 1 and wtype == 2:
            saw_known = True
            files.append(_decode_file(val))
    if not saw_known or not files:
        raise ProtoWireError("no FileDescriptorProto entries in FileDescriptorSet")
    return FileDescriptorSetIR(files=tuple(files))


# ---------------------------------------------------------------------------
# Wire encoder (for producing binary FileDescriptorSet payloads in Python)
# ---------------------------------------------------------------------------


def _encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            break
    return bytes(out)


def _tag_varint(field_num: int, value: int) -> bytes:
    return _encode_varint((field_num << 3) | 0) + _encode_varint(value)


def _tag_bytes(field_num: int, payload: bytes) -> bytes:
    return _encode_varint((field_num << 3) | 2) + _encode_varint(len(payload)) + payload


def _tag_str(field_num: int, value: str) -> bytes:
    return _tag_bytes(field_num, value.encode("utf-8"))


def _encode_field(f: FieldDescriptorIR) -> bytes:
    chunks = [
        _tag_str(1, f.name),
        _tag_varint(3, f.number),
        _tag_varint(4, f.label),
        _tag_varint(5, f.field_type),
    ]
    if f.type_name:
        chunks.append(_tag_str(6, f.type_name))
    if f.oneof_index is not None:
        chunks.append(_tag_varint(9, f.oneof_index))
    if f.proto3_optional:
        chunks.append(_tag_varint(17, 1))
    return b"".join(chunks)


def _encode_enum(e: EnumDescriptorIR) -> bytes:
    chunks = [_tag_str(1, e.name)]
    for v in e.values:
        val_bytes = _tag_str(1, v.name) + _tag_varint(2, v.number)
        chunks.append(_tag_bytes(2, val_bytes))
    return b"".join(chunks)


def _encode_descriptor(d: DescriptorIR) -> bytes:
    chunks = [_tag_str(1, d.name)]
    for f in d.fields:
        chunks.append(_tag_bytes(2, _encode_field(f)))
    for n in d.nested_types:
        chunks.append(_tag_bytes(3, _encode_descriptor(n)))
    for e in d.enum_types:
        chunks.append(_tag_bytes(4, _encode_enum(e)))
    for o in d.oneof_decls:
        chunks.append(_tag_bytes(8, _tag_str(1, o)))
    return b"".join(chunks)


def _encode_method(m: MethodDescriptorIR) -> bytes:
    chunks = [
        _tag_str(1, m.name),
        _tag_str(2, m.input_type),
        _tag_str(3, m.output_type),
    ]
    if m.client_streaming:
        chunks.append(_tag_varint(5, 1))
    if m.server_streaming:
        chunks.append(_tag_varint(6, 1))
    return b"".join(chunks)


def _encode_service(s: ServiceDescriptorIR) -> bytes:
    chunks = [_tag_str(1, s.name)]
    for m in s.methods:
        chunks.append(_tag_bytes(2, _encode_method(m)))
    return b"".join(chunks)


def _encode_file(f: FileDescriptorIR) -> bytes:
    chunks = [_tag_str(1, f.name)]
    if f.package:
        chunks.append(_tag_str(2, f.package))
    for dep in f.dependencies:
        chunks.append(_tag_str(3, dep))
    for msg in f.message_types:
        chunks.append(_tag_bytes(4, _encode_descriptor(msg)))
    for enum in f.enum_types:
        chunks.append(_tag_bytes(5, _encode_enum(enum)))
    for svc in f.services:
        chunks.append(_tag_bytes(6, _encode_service(svc)))
    if f.syntax:
        chunks.append(_tag_str(12, f.syntax))
    return b"".join(chunks)


def encode_file_descriptor_set(fds: FileDescriptorSetIR) -> bytes:
    """Encode ``FileDescriptorSetIR`` to valid binary ``FileDescriptorSet`` wire bytes."""
    return b"".join(_tag_bytes(1, _encode_file(f)) for f in fds.files)
