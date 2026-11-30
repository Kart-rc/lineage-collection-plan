"""Pure-Python in-memory ``.proto`` text parser -> ``FileDescriptorSetIR`` (WP-21).

Zero ``protoc`` subprocesses, zero C extensions, and zero external state.
Supports proto2/proto3 syntax, packages, imports, options, nested messages,
enums, oneofs, maps, field labels, and gRPC services.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence

from .wire import (
    FIELD_NAME_TO_TYPE,
    LABEL_OPTIONAL,
    LABEL_REPEATED,
    LABEL_REQUIRED,
    DescriptorIR,
    EnumDescriptorIR,
    EnumValueDescriptorIR,
    FieldDescriptorIR,
    FileDescriptorIR,
    FileDescriptorSetIR,
    MethodDescriptorIR,
    ServiceDescriptorIR,
)


class ProtoParseError(ValueError):
    """Raised when ``.proto`` source text cannot be parsed."""


@dataclass(frozen=True)
class _Token:
    kind: str  # IDENT, STRING, INT, PUNCT
    value: str


def _tokenize(text: str) -> list[_Token]:
    tokens: list[_Token] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
            continue
        if text.startswith("//", i):
            nl = text.find("\n", i)
            i = n if nl == -1 else nl + 1
            continue
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end == -1:
                raise ProtoParseError("unterminated block comment in .proto source")
            i = end + 2
            continue
        if ch in ('"', "'"):
            quote = ch
            i += 1
            buf: list[str] = []
            while i < n and text[i] != quote:
                if text[i] == "\\" and i + 1 < n:
                    buf.append(text[i + 1])
                    i += 2
                else:
                    buf.append(text[i])
                    i += 1
            if i >= n:
                raise ProtoParseError("unterminated string literal in .proto source")
            i += 1
            tokens.append(_Token("STRING", "".join(buf)))
            continue
        if ch in "{};=()<>[],.":
            tokens.append(_Token("PUNCT", ch))
            i += 1
            continue
        if ch.isdigit() or (ch == "-" and i + 1 < n and text[i + 1].isdigit()):
            j = i + (1 if ch == "-" else 0)
            if text[j : j + 2].lower() == "0x":
                j += 2
                while j < n and text[j] in "0123456789abcdefABCDEF":
                    j += 1
            else:
                while j < n and (text[j].isdigit() or text[j] == "."):
                    j += 1
            tokens.append(_Token("INT", text[i:j]))
            i = j
            continue
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (text[j].isalnum() or text[j] == "_"):
                j += 1
            tokens.append(_Token("IDENT", text[i:j]))
            i = j
            continue
        raise ProtoParseError(f"unexpected character in .proto source")
    return tokens


class _Parser:
    def __init__(self, tokens: list[_Token]):
        self.tokens = tokens
        self.pos = 0

    def peek(self, offset: int = 0) -> _Token | None:
        idx = self.pos + offset
        return self.tokens[idx] if 0 <= idx < len(self.tokens) else None

    def next(self) -> _Token:
        tok = self.peek()
        if tok is None:
            raise ProtoParseError("unexpected EOF in .proto source")
        self.pos += 1
        return tok

    def match_punct(self, val: str) -> bool:
        tok = self.peek()
        if tok and tok.kind == "PUNCT" and tok.value == val:
            self.pos += 1
            return True
        return False

    def expect_punct(self, val: str) -> None:
        tok = self.next()
        if tok.kind != "PUNCT" or tok.value != val:
            raise ProtoParseError(f"expected '{val}' in .proto source")

    def match_ident(self, val: str | None = None) -> _Token | None:
        tok = self.peek()
        if tok and tok.kind == "IDENT" and (val is None or tok.value == val):
            self.pos += 1
            return tok
        return None

    def expect_ident(self) -> str:
        tok = self.next()
        if tok.kind != "IDENT":
            raise ProtoParseError("expected identifier in .proto source")
        return tok.value

    def parse_qualified_name(self) -> str:
        parts: list[str] = []
        if self.match_punct("."):
            parts.append("")
        parts.append(self.expect_ident())
        while self.match_punct("."):
            parts.append(self.expect_ident())
        return ".".join(parts)

    def skip_balanced_braces(self) -> None:
        self.expect_punct("{")
        depth = 1
        while depth > 0:
            tok = self.next()
            if tok.kind == "PUNCT" and tok.value == "{":
                depth += 1
            elif tok.kind == "PUNCT" and tok.value == "}":
                depth -= 1

    def skip_until_semicolon(self) -> None:
        while True:
            tok = self.peek()
            if tok is None:
                raise ProtoParseError("unexpected EOF waiting for ';'")
            if tok.kind == "PUNCT" and tok.value == "{":
                self.skip_balanced_braces()
                continue
            self.next()
            if tok.kind == "PUNCT" and tok.value == ";":
                return

    def skip_field_options(self) -> None:
        if not self.match_punct("["):
            return
        depth = 1
        while depth > 0:
            tok = self.next()
            if tok.kind == "PUNCT" and tok.value == "[":
                depth += 1
            elif tok.kind == "PUNCT" and tok.value == "]":
                depth -= 1

    def parse_int(self) -> int:
        tok = self.next()
        if tok.kind != "INT":
            raise ProtoParseError("expected integer literal in .proto source")
        return int(tok.value, 0)

    def parse_file(self, filename: str) -> FileDescriptorIR:
        syntax = "proto3"
        package = ""
        deps: list[str] = []
        messages: list[DescriptorIR] = []
        enums: list[EnumDescriptorIR] = []
        services: list[ServiceDescriptorIR] = []

        while self.peek() is not None:
            if self.match_ident("syntax"):
                self.expect_punct("=")
                tok = self.next()
                if tok.kind != "STRING":
                    raise ProtoParseError("expected syntax string")
                syntax = tok.value
                self.expect_punct(";")
            elif self.match_ident("edition"):
                self.expect_punct("=")
                self.next()
                self.expect_punct(";")
            elif self.match_ident("package"):
                package = self.parse_qualified_name()
                self.expect_punct(";")
            elif self.match_ident("import"):
                if self.match_ident("public") or self.match_ident("weak"):
                    pass
                tok = self.next()
                if tok.kind != "STRING":
                    raise ProtoParseError("expected import string")
                deps.append(tok.value)
                self.expect_punct(";")
            elif self.match_ident("option"):
                self.skip_until_semicolon()
            elif self.match_ident("message"):
                messages.append(self.parse_message())
            elif self.match_ident("enum"):
                enums.append(self.parse_enum())
            elif self.match_ident("service"):
                services.append(self.parse_service())
            elif self.match_punct(";"):
                continue
            else:
                raise ProtoParseError("unexpected top-level declaration in .proto source")

        return FileDescriptorIR(
            name=filename,
            package=package,
            dependencies=tuple(deps),
            message_types=tuple(messages),
            enum_types=tuple(enums),
            services=tuple(services),
            syntax=syntax,
        )

    def parse_enum(self) -> EnumDescriptorIR:
        name = self.expect_ident()
        self.expect_punct("{")
        values: list[EnumValueDescriptorIR] = []
        while not self.match_punct("}"):
            if self.match_punct(";"):
                continue
            if self.match_ident("option") or self.match_ident("reserved"):
                self.skip_until_semicolon()
                continue
            v_name = self.expect_ident()
            self.expect_punct("=")
            v_num = self.parse_int()
            self.skip_field_options()
            self.expect_punct(";")
            values.append(EnumValueDescriptorIR(name=v_name, number=v_num))
        return EnumDescriptorIR(name=name, values=tuple(values))

    def parse_message(self) -> DescriptorIR:
        name = self.expect_ident()
        self.expect_punct("{")
        fields: list[FieldDescriptorIR] = []
        nested: list[DescriptorIR] = []
        enums: list[EnumDescriptorIR] = []
        oneofs: list[str] = []
        seen_numbers: set[int] = set()

        while not self.match_punct("}"):
            if self.match_punct(";"):
                continue
            if self.match_ident("option") or self.match_ident("reserved") or self.match_ident("extensions"):
                self.skip_until_semicolon()
                continue
            if self.match_ident("message"):
                nested.append(self.parse_message())
                continue
            if self.match_ident("enum"):
                enums.append(self.parse_enum())
                continue
            if self.match_ident("oneof"):
                oneof_name = self.expect_ident()
                oneof_idx = len(oneofs)
                oneofs.append(oneof_name)
                self.expect_punct("{")
                while not self.match_punct("}"):
                    if self.match_punct(";"):
                        continue
                    if self.match_ident("option"):
                        self.skip_until_semicolon()
                        continue
                    f = self._parse_field(oneof_index=oneof_idx, allow_label=False)
                    if f.number in seen_numbers:
                        raise ProtoParseError(f"duplicate field number {f.number}")
                    seen_numbers.add(f.number)
                    fields.append(f)
                continue
            if self.match_ident("map"):
                self.expect_punct("<")
                _key_type = self.parse_qualified_name()
                self.expect_punct(",")
                val_type = self.parse_qualified_name()
                self.expect_punct(">")
                f_name = self.expect_ident()
                self.expect_punct("=")
                f_num = self.parse_int()
                self.skip_field_options()
                self.expect_punct(";")
                if f_num in seen_numbers:
                    raise ProtoParseError(f"duplicate field number {f_num}")
                seen_numbers.add(f_num)
                ftype = FIELD_NAME_TO_TYPE.get(val_type, 11)
                tname = "" if val_type in FIELD_NAME_TO_TYPE else val_type
                fields.append(
                    FieldDescriptorIR(
                        name=f_name,
                        number=f_num,
                        label=LABEL_REPEATED,
                        field_type=ftype,
                        type_name=tname,
                    )
                )
                continue

            f = self._parse_field(oneof_index=None, allow_label=True)
            if f.number in seen_numbers:
                raise ProtoParseError(f"duplicate field number {f.number}")
            seen_numbers.add(f.number)
            fields.append(f)

        return DescriptorIR(
            name=name,
            fields=tuple(fields),
            nested_types=tuple(nested),
            enum_types=tuple(enums),
            oneof_decls=tuple(oneofs),
        )

    def _parse_field(self, *, oneof_index: int | None, allow_label: bool) -> FieldDescriptorIR:
        label = LABEL_OPTIONAL
        proto3_optional = False
        if allow_label:
            if self.match_ident("repeated"):
                label = LABEL_REPEATED
            elif self.match_ident("optional"):
                label = LABEL_OPTIONAL
                proto3_optional = True
            elif self.match_ident("required"):
                label = LABEL_REQUIRED
        type_str = self.parse_qualified_name()
        f_name = self.expect_ident()
        self.expect_punct("=")
        f_num = self.parse_int()
        if f_num <= 0:
            raise ProtoParseError("field number must be positive")
        self.skip_field_options()
        self.expect_punct(";")

        if type_str in FIELD_NAME_TO_TYPE:
            return FieldDescriptorIR(
                name=f_name,
                number=f_num,
                label=label,
                field_type=FIELD_NAME_TO_TYPE[type_str],
                type_name="",
                oneof_index=oneof_index,
                proto3_optional=proto3_optional,
            )
        return FieldDescriptorIR(
            name=f_name,
            number=f_num,
            label=label,
            field_type=11,  # resolved as message/enum below
            type_name=type_str,
            oneof_index=oneof_index,
            proto3_optional=proto3_optional,
        )

    def parse_service(self) -> ServiceDescriptorIR:
        name = self.expect_ident()
        self.expect_punct("{")
        methods: list[MethodDescriptorIR] = []
        while not self.match_punct("}"):
            if self.match_punct(";"):
                continue
            if self.match_ident("option"):
                self.skip_until_semicolon()
                continue
            if not self.match_ident("rpc"):
                raise ProtoParseError("expected 'rpc' in service block")
            rpc_name = self.expect_ident()
            self.expect_punct("(")
            client_stream = self.match_ident("stream") is not None
            req_type = self.parse_qualified_name()
            self.expect_punct(")")
            if not self.match_ident("returns"):
                raise ProtoParseError("expected 'returns' in rpc declaration")
            self.expect_punct("(")
            server_stream = self.match_ident("stream") is not None
            resp_type = self.parse_qualified_name()
            self.expect_punct(")")
            if self.peek() and self.peek().kind == "PUNCT" and self.peek().value == "{":
                self.skip_balanced_braces()
            else:
                self.expect_punct(";")
            methods.append(
                MethodDescriptorIR(
                    name=rpc_name,
                    input_type=req_type,
                    output_type=resp_type,
                    client_streaming=client_stream,
                    server_streaming=server_stream,
                )
            )
        return ServiceDescriptorIR(name=name, methods=tuple(methods))


def _collect_symbols(file_ir: FileDescriptorIR) -> tuple[set[str], set[str]]:
    messages: set[str] = set()
    enums: set[str] = set()
    pkg = f".{file_ir.package}" if file_ir.package else ""

    def walk_enum(scope: str, e: EnumDescriptorIR) -> None:
        enums.add(f"{scope}.{e.name}")

    def walk_msg(scope: str, d: DescriptorIR) -> None:
        fqn = f"{scope}.{d.name}"
        messages.add(fqn)
        for sub_e in d.enum_types:
            walk_enum(fqn, sub_e)
        for sub_m in d.nested_types:
            walk_msg(fqn, sub_m)

    for e in file_ir.enum_types:
        walk_enum(pkg, e)
    for m in file_ir.message_types:
        walk_msg(pkg, m)
    return messages, enums


def _resolve_symbol(raw_name: str, scope: str, messages: set[str], enums: set[str]) -> tuple[str, bool]:
    """Resolve ``raw_name`` from enclosing scope outward; returns (fqn, is_enum)."""
    if raw_name.startswith("."):
        fqn = raw_name
        return fqn, fqn in enums
    cur = scope
    while True:
        cand = f"{cur}.{raw_name}" if cur else f".{raw_name}"
        if cand in enums:
            return cand, True
        if cand in messages:
            return cand, False
        if not cur:
            break
        cur = cur.rsplit(".", 1)[0]
    fallback = f"{scope}.{raw_name}" if scope else f".{raw_name}"
    return fallback, False


def _resolve_file_types(
    file_ir: FileDescriptorIR,
    *,
    messages: set[str] | None = None,
    enums: set[str] | None = None,
) -> FileDescriptorIR:
    if messages is None or enums is None:
        local_msgs, local_enums = _collect_symbols(file_ir)
        messages = local_msgs if messages is None else messages
        enums = local_enums if enums is None else enums
    pkg = f".{file_ir.package}" if file_ir.package else ""

    def resolve_desc(scope: str, d: DescriptorIR) -> DescriptorIR:
        fqn = f"{scope}.{d.name}"
        resolved_fields = []
        for f in d.fields:
            if f.type_name:
                sym, is_enum = _resolve_symbol(f.type_name, fqn, messages, enums)
                resolved_fields.append(
                    FieldDescriptorIR(
                        name=f.name,
                        number=f.number,
                        label=f.label,
                        field_type=14 if is_enum else 11,
                        type_name=sym,
                        oneof_index=f.oneof_index,
                        proto3_optional=f.proto3_optional,
                    )
                )
            else:
                resolved_fields.append(f)
        return DescriptorIR(
            name=d.name,
            fields=tuple(resolved_fields),
            nested_types=tuple(resolve_desc(fqn, n) for n in d.nested_types),
            enum_types=d.enum_types,
            oneof_decls=d.oneof_decls,
        )

    resolved_msgs = tuple(resolve_desc(pkg, m) for m in file_ir.message_types)
    resolved_svcs = []
    for svc in file_ir.services:
        methods = []
        for m in svc.methods:
            in_fqn, _ = _resolve_symbol(m.input_type, pkg, messages, enums)
            out_fqn, _ = _resolve_symbol(m.output_type, pkg, messages, enums)
            methods.append(
                MethodDescriptorIR(
                    name=m.name,
                    input_type=in_fqn,
                    output_type=out_fqn,
                    client_streaming=m.client_streaming,
                    server_streaming=m.server_streaming,
                )
            )
        resolved_svcs.append(ServiceDescriptorIR(name=svc.name, methods=tuple(methods)))

    return FileDescriptorIR(
        name=file_ir.name,
        package=file_ir.package,
        dependencies=file_ir.dependencies,
        message_types=resolved_msgs,
        enum_types=file_ir.enum_types,
        services=tuple(resolved_svcs),
        syntax=file_ir.syntax,
    )


def parse_proto_text(text: str, *, filename: str = "schema.proto") -> FileDescriptorSetIR:
    """Parse ``.proto`` text purely in memory into a resolved ``FileDescriptorSetIR``."""
    if not isinstance(text, str) or not text.strip():
        raise ProtoParseError("empty .proto source")
    tokens = _tokenize(text)
    if not tokens:
        raise ProtoParseError("no tokens in .proto source")
    parser = _Parser(tokens)
    file_ir = parser.parse_file(filename)
    if not (file_ir.message_types or file_ir.services or file_ir.enum_types):
        raise ProtoParseError(".proto file declares no messages, enums, or services")
    resolved = _resolve_file_types(file_ir)
    return FileDescriptorSetIR(files=(resolved,))


def parse_proto_files(
    files: Mapping[str, str] | Sequence[tuple[str, str]],
) -> FileDescriptorSetIR:
    """Parse multiple ``.proto`` files and resolve type references across the combined symbol table."""
    items = list(files.items()) if isinstance(files, Mapping) else list(files)
    if not items:
        raise ProtoParseError("no .proto files provided")
    raw_files: list[FileDescriptorIR] = []
    all_messages: set[str] = set()
    all_enums: set[str] = set()
    for filename, text in items:
        if not isinstance(text, str) or not text.strip():
            raise ProtoParseError(f"empty .proto source: {filename}")
        tokens = _tokenize(text)
        if not tokens:
            raise ProtoParseError(f"no tokens in .proto source: {filename}")
        file_ir = _Parser(tokens).parse_file(filename)
        raw_files.append(file_ir)
        msgs, enums = _collect_symbols(file_ir)
        all_messages.update(msgs)
        all_enums.update(enums)

    if not any(f.message_types or f.services or f.enum_types for f in raw_files):
        raise ProtoParseError(".proto files declare no messages, enums, or services")

    resolved = tuple(
        _resolve_file_types(f, messages=all_messages, enums=all_enums)
        for f in raw_files
    )
    return FileDescriptorSetIR(files=resolved)
