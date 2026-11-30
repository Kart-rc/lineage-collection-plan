"""Pure-Python Kotlin service consumer & feature-flag extractor (`kotlin-fields`, WP-23)."""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Iterator

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path

from .common import (
    build_edge_event,
    build_opaque_fallback,
    camel_to_snake,
    collect_schema_input_refs,
    make_unit_ref,
    merge_proto_schemas,
    service_descriptor_map,
)


@dataclass(frozen=True)
class _KtToken:
    kind: str  # "IDENT", "STRING", "NUMBER", "OP", "PUNCT"
    value: str
    line: int


def _skip_kotlin_interp(src: str, brace_pos: int, cur_line: int) -> tuple[int, int, bool]:
    """Skip balanced ${...} interpolation starting at '{', respecting nested strings and escapes."""
    m_len = len(src)
    depth = 1
    k = brace_pos + 1
    while k < m_len and depth > 0:
        ch = src[k]
        if ch == "\\":
            if k + 1 < m_len and src[k + 1] == "\n":
                cur_line += 1
            k += 2
            continue
        if ch == '"':
            if src[k : k + 3] == '"""':
                end = src.find('"""', k + 3)
                if end == -1:
                    return m_len, cur_line, False
                cur_line += src[k : end + 3].count("\n")
                k = end + 3
                continue
            k += 1
            closed = False
            while k < m_len:
                sc = src[k]
                if sc == "\\":
                    if k + 1 < m_len and src[k + 1] == "\n":
                        cur_line += 1
                    k += 2
                    continue
                if sc == "$" and k + 1 < m_len and src[k + 1] == "{":
                    k, cur_line, sub_ok = _skip_kotlin_interp(src, k + 1, cur_line)
                    if not sub_ok:
                        return m_len, cur_line, False
                    continue
                if sc == '"':
                    k += 1
                    closed = True
                    break
                if sc == "\n":
                    return m_len, cur_line, False
                k += 1
            if not closed:
                return m_len, cur_line, False
            continue
        if ch == "'":
            k += 1
            closed = False
            while k < m_len:
                if src[k] == "\\":
                    k += 2
                    continue
                if src[k] == "'":
                    k += 1
                    closed = True
                    break
                if src[k] == "\n":
                    return m_len, cur_line, False
                k += 1
            if not closed:
                return m_len, cur_line, False
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        elif ch == "\n":
            cur_line += 1
        k += 1
    return k, cur_line, depth == 0


def _tokenize_kotlin(source: str, *, start_line: int = 1, check_balance: bool = True) -> tuple[list[_KtToken], list[list[_KtToken]], bool]:
    """Tokenize Kotlin source, stripping comments, verifying balance, and separating string literals."""
    tokens: list[_KtToken] = []
    interps: list[list[_KtToken]] = []
    stack: list[str] = []
    matching = {"{": "}", "(": ")", "[": "]"}
    closing = {"}": "{", ")": "(", "]": "["}
    i = 0
    n = len(source)
    line = start_line

    def _scan_interpolations(inner: str, base_line: int, *, check_escapes: bool) -> None:
        idx = 0
        m_len = len(inner)
        cur_line = base_line
        while idx < m_len:
            if inner[idx] == "\n":
                cur_line += 1
                idx += 1
                continue
            if check_escapes and inner[idx] == "\\" and idx + 1 < m_len:
                if inner[idx + 1] == "\n":
                    cur_line += 1
                idx += 2
                continue
            if inner[idx : idx + 2] == "${":
                if check_escapes:
                    bs = 0
                    p = idx - 1
                    while p >= 0 and inner[p] == "\\":
                        bs += 1
                        p -= 1
                    if bs % 2 == 1:
                        idx += 2
                        continue
                expr_start_line = cur_line
                k, cur_line, closed_ok = _skip_kotlin_interp(inner, idx + 1, cur_line)
                if closed_ok:
                    expr_src = inner[idx + 2 : k - 1]
                    sub_toks, sub_interps, ok = _tokenize_kotlin(expr_src, start_line=expr_start_line, check_balance=False)
                    if ok and sub_toks:
                        interps.append(sub_toks)
                    interps.extend(sub_interps)
                idx = k
                continue
            idx += 1

    while i < n:
        ch = source[i]
        if ch == "\n":
            line += 1
            i += 1
            continue
        if ch in " \t\r":
            i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            nl = source.find("\n", i + 2)
            i = n if nl == -1 else nl
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            end = source.find("*/", i + 2)
            if end == -1:
                return [], [], False
            line += source[i : end + 2].count("\n")
            i = end + 2
            continue
        if ch == '"':
            if source[i : i + 3] == '"""':
                end = source.find('"""', i + 3)
                if end == -1:
                    return [], [], False
                raw_val = source[i + 3 : end]
                _scan_interpolations(raw_val, line, check_escapes=False)
                tokens.append(_KtToken("STRING", raw_val, line))
                line += raw_val.count("\n")
                i = end + 3
                continue
            start_line_str = line
            j = i + 1
            buf: list[str] = []
            while j < n:
                c = source[j]
                if c == "\\":
                    if j + 1 < n:
                        buf.append(source[j + 1])
                    j += 2
                    continue
                if c == "$" and j + 1 < n and source[j + 1] == "{":
                    k, line, closed_ok = _skip_kotlin_interp(source, j + 1, line)
                    if not closed_ok:
                        return [], [], False
                    buf.append(source[j:k])
                    j = k
                    continue
                if c == '"':
                    break
                if c == "\n":
                    return [], [], False
                buf.append(c)
                j += 1
            if j >= n:
                return [], [], False
            raw_slice = source[i + 1 : j]
            _scan_interpolations(raw_slice, start_line_str, check_escapes=True)
            tokens.append(_KtToken("STRING", "".join(buf), start_line_str))
            i = j + 1
            continue
        if ch == "'":
            j = i + 1
            buf = []
            while j < n:
                c = source[j]
                if c == "\\":
                    if j + 1 < n:
                        buf.append(source[j + 1])
                    j += 2
                    continue
                if c == "'":
                    break
                if c == "\n":
                    return [], [], False
                buf.append(c)
                j += 1
            if j >= n:
                return [], [], False
            tokens.append(_KtToken("STRING", "".join(buf), line))
            i = j + 1
            continue
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(_KtToken("IDENT", source[i:j], line))
            i = j
            continue
        if ch.isdigit():
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] in "._"):
                j += 1
            tokens.append(_KtToken("NUMBER", source[i:j], line))
            i = j
            continue
        if ch in matching:
            stack.append(ch)
            tokens.append(_KtToken("PUNCT", ch, line))
            i += 1
            continue
        if ch in closing:
            if check_balance and (not stack or stack[-1] != closing[ch]):
                return [], [], False
            if stack and stack[-1] == closing[ch]:
                stack.pop()
            tokens.append(_KtToken("PUNCT", ch, line))
            i += 1
            continue
        if i + 1 < n and source[i : i + 2] in ("?:", "==", "!=", "<=", ">=", "&&", "||", "::", "->", ".."):
            tokens.append(_KtToken("OP", source[i : i + 2], line))
            i += 2
            continue
        tokens.append(_KtToken("PUNCT" if ch in ".,;:" else "OP", ch, line))
        i += 1
    balanced = (len(stack) == 0) if check_balance else True
    return tokens, interps, balanced


def _find_kt_matching(tokens: list[_KtToken], start: int, open_ch: str, close_ch: str) -> int:
    depth = 0
    for idx in range(start, len(tokens)):
        if tokens[idx].value == open_ch:
            depth += 1
        elif tokens[idx].value == close_ch:
            depth -= 1
            if depth == 0:
                return idx
    return len(tokens) - 1


def _split_kt_top_level(tokens: list[_KtToken], sep: str = ",") -> list[list[_KtToken]]:
    parts: list[list[_KtToken]] = []
    cur: list[_KtToken] = []
    depth = 0
    for tok in tokens:
        if tok.value in ("(", "{", "["):
            depth += 1
        elif tok.value in (")", "}", "]"):
            depth -= 1
        if depth == 0 and tok.value == sep:
            if cur:
                parts.append(cur)
                cur = []
        else:
            cur.append(tok)
    if cur:
        parts.append(cur)
    return parts


def _resolve_kotlin_topics(
    tokens_by_file: dict[str, list[_KtToken]],
    lines_by_file: dict[str, list[str]],
) -> list[tuple[str, str, int, str]]:
    """Return list of (topic_name, file_path, line_no, text) for Kafka subscribe calls."""
    string_vars: dict[str, str] = {}
    for toks in tokens_by_file.values():
        ntoks = len(toks)
        for idx in range(ntoks - 3):
            if toks[idx].kind == "IDENT" and toks[idx].value in ("val", "var") and toks[idx + 1].kind == "IDENT":
                vname = toks[idx + 1].value
                decl_line = toks[idx].line
                # Scan until `=` on same declaration
                k = idx + 2
                while k < ntoks and toks[k].line == decl_line and toks[k].value != "=":
                    k += 1
                if k >= ntoks or toks[k].value != "=":
                    continue
                rhs_start = k + 1
                # Collect RHS tokens across balanced parens or same line
                rhs: list[_KtToken] = []
                p_depth = 0
                m = rhs_start
                while m < ntoks:
                    t = toks[m]
                    if p_depth == 0 and t.line > decl_line and not (rhs and rhs[-1].value in ("?:", "=")):
                        break
                    if p_depth == 0 and t.value == ";":
                        break
                    if t.value in ("(", "["):
                        p_depth += 1
                    elif t.value in (")", "]"):
                        p_depth = max(0, p_depth - 1)
                    rhs.append(t)
                    m += 1
                if len(rhs) == 1 and rhs[0].kind == "STRING":
                    string_vars.setdefault(vname, rhs[0].value)
                else:
                    for r_idx in range(len(rhs) - 1):
                        if rhs[r_idx].value == "?:" and rhs[r_idx + 1].kind == "STRING":
                            string_vars[vname] = rhs[r_idx + 1].value
                            break

    topics: list[tuple[str, str, int, str]] = []
    for path, toks in sorted(tokens_by_file.items()):
        lines = lines_by_file[path]
        ntoks = len(toks)
        for idx in range(ntoks - 2):
            if toks[idx].kind == "IDENT" and toks[idx].value == "subscribe" and toks[idx + 1].value == "(":
                end_p = _find_kt_matching(toks, idx + 1, "(", ")")
                inner = toks[idx + 2 : end_p]
                if (
                    len(inner) >= 3
                    and inner[0].kind == "IDENT"
                    and inner[0].value in ("listOf", "mutableListOf", "setOf")
                    and inner[1].value == "("
                ):
                    inner_end = _find_kt_matching(inner, 1, "(", ")")
                    inner = inner[2:inner_end]
                line_no = toks[idx].line
                snippet = lines[line_no - 1].strip() if line_no <= len(lines) else "subscribe"
                for arg in _split_kt_top_level(inner, ","):
                    if len(arg) == 1:
                        if arg[0].kind == "STRING":
                            topics.append((arg[0].value, path, line_no, snippet))
                        elif arg[0].kind == "IDENT" and arg[0].value in string_vars:
                            topics.append((string_vars[arg[0].value], path, line_no, snippet))
    return topics


def _extract_kotlin_flag_reads(
    tokens_by_file: dict[str, list[_KtToken]],
    lines_by_file: dict[str, list[str]],
) -> list[tuple[str, str, int, str]]:
    """Return list of (flag_key, file_path, line_no, text)."""
    direct_getters = {
        "getBooleanValue",
        "getIntegerValue",
        "getIntValue",
        "getStringValue",
        "getDoubleValue",
        "getObjectValue",
    }
    wrapper_fns: set[str] = set()
    for toks in tokens_by_file.values():
        ntoks = len(toks)
        for idx in range(ntoks - 5):
            if toks[idx].kind == "IDENT" and toks[idx].value == "fun" and toks[idx + 1].kind == "IDENT" and toks[idx + 2].value == "(":
                fn_name = toks[idx + 1].value
                pend = _find_kt_matching(toks, idx + 2, "(", ")")
                params = _split_kt_top_level(toks[idx + 3 : pend], ",")
                str_params = {
                    p[0].value
                    for p in params
                    if len(p) >= 3 and p[0].kind == "IDENT" and p[1].value == ":" and p[2].value == "String"
                }
                if not str_params:
                    continue
                b_start = pend + 1
                while b_start < ntoks and toks[b_start].value != "{":
                    if toks[b_start].kind == "IDENT" and toks[b_start].value == "fun":
                        break
                    b_start += 1
                if b_start < ntoks and toks[b_start].value == "{":
                    b_end = _find_kt_matching(toks, b_start, "{", "}")
                    body = toks[b_start + 1 : b_end]
                    for b_idx in range(len(body) - 2):
                        if (
                            body[b_idx].kind == "IDENT"
                            and body[b_idx].value in direct_getters
                            and body[b_idx + 1].value == "("
                            and body[b_idx + 2].kind == "IDENT"
                            and body[b_idx + 2].value in str_params
                        ):
                            wrapper_fns.add(fn_name)
                            break

    call_names = wrapper_fns | direct_getters
    flags: list[tuple[str, str, int, str]] = []
    for path, toks in sorted(tokens_by_file.items()):
        lines = lines_by_file[path]
        ntoks = len(toks)
        for idx in range(ntoks - 2):
            if (
                toks[idx].kind == "IDENT"
                and toks[idx].value in call_names
                and toks[idx + 1].value == "("
                and toks[idx + 2].kind == "STRING"
            ):
                flag_key = toks[idx + 2].value
                if not re.fullmatch(r"[A-Za-z0-9_.-]+", flag_key):
                    continue
                line_no = toks[idx].line
                snippet = lines[line_no - 1].strip() if line_no <= len(lines) else toks[idx].value
                flags.append((flag_key, path, line_no, snippet))
    return flags


def _extract_kotlin_proto_reads(
    tokens_by_file: dict[str, list[_KtToken]],
    interp_by_file: dict[str, list[list[_KtToken]]],
    proto,
) -> list[str]:
    """Extract snake_case field names read from `MsgType.parseFrom(...)` variables."""
    parsed_vars: dict[str, str] = {}
    for toks in tokens_by_file.values():
        ntoks = len(toks)
        for idx in range(ntoks - 6):
            if (
                toks[idx].kind == "IDENT"
                and toks[idx].value in ("val", "var")
                and toks[idx + 1].kind == "IDENT"
                and toks[idx + 2].value == "="
                and toks[idx + 3].kind == "IDENT"
                and toks[idx + 4].value == "."
                and toks[idx + 5].kind == "IDENT"
                and toks[idx + 5].value == "parseFrom"
                and toks[idx + 6].value == "("
            ):
                parsed_vars[toks[idx + 1].value] = toks[idx + 3].value

    cols: set[str] = set()
    for var_name, msg_type in parsed_vars.items():
        msg_name = proto.resolve_message_name(msg_type)
        known_fields = set(proto.messages[msg_name].keys()) if msg_name else None
        for path, toks in tokens_by_file.items():
            streams = [toks] + interp_by_file.get(path, [])
            for stream in streams:
                for idx in range(len(stream) - 2):
                    if (
                        stream[idx].kind == "IDENT"
                        and stream[idx].value == var_name
                        and stream[idx + 1].value == "."
                        and stream[idx + 2].kind == "IDENT"
                    ):
                        prop = stream[idx + 2].value
                        if prop in ("toString", "equals", "hashCode", "serializedSize") or not prop[0].islower():
                            continue
                        snake = camel_to_snake(prop)
                        if known_fields is None or snake in known_fields:
                            cols.add(snake)
    return sorted(cols)


class KotlinExtractor:
    """Pure-Python Kotlin Kafka consumer & feature flag extractor (`kotlin-fields`)."""

    name = "kotlin-fields"
    version = "0.1.0"
    technologies = frozenset({"kotlin"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        descriptors = service_descriptor_map(repo)
        input_refs = collect_schema_input_refs(repo, extensions=(".proto",))
        units: list[UnitRef] = []
        seen_paths: set[str] = set()
        for path in sorted(set(paths)):
            try:
                rel = checked_path(path)
            except ValueError:
                continue
            if rel in seen_paths:
                continue
            seen_paths.add(rel)
            files = repo.files(rel)
            _, item = descriptors.get(rel, ("services", {}))
            explicit = self.name in item.get("extractors", [])
            has_kt = any(f.endswith(".kt") for f in files)
            if explicit or has_kt:
                units.append(make_unit_ref(repo, rel, descriptors, input_refs))
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        producer = f"lineage-extractors/{self.name}@{self.version}"
        kt_files = [f for f in unit.files if f.endswith(".kt")]
        if not unit.files or not kt_files:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        tokens_by_file: dict[str, list[_KtToken]] = {}
        interp_by_file: dict[str, list[list[_KtToken]]] = {}
        lines_by_file: dict[str, list[str]] = {}
        for fpath in sorted(kt_files):
            try:
                raw = ctx.repo.read_text(fpath)
            except (UnicodeDecodeError, KeyError, ValueError):
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            toks, interps, balanced = _tokenize_kotlin(raw)
            if not balanced or not any(t.kind == "IDENT" and t.value in ("fun", "package", "class", "object", "val") for t in toks):
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            tokens_by_file[fpath] = toks
            interp_by_file[fpath] = interps
            lines_by_file[fpath] = raw.splitlines()

        proto_texts: list[str] = []
        for ref in unit.input_refs:
            try:
                if ref.path.endswith(".proto"):
                    proto_texts.append(ctx.schema_at(ref, ctx.repo.commit).decode("utf-8", errors="ignore"))
            except (KeyError, ValueError):
                continue
        proto = merge_proto_schemas(proto_texts)

        env = unit.environment or "fixture"
        service = unit.name or unit.path.rsplit("/", 1)[-1]
        svc_urn = f"svc://{env}/{service}"

        topics = _resolve_kotlin_topics(tokens_by_file, lines_by_file)
        read_cols = _extract_kotlin_proto_reads(tokens_by_file, interp_by_file, proto)
        flag_reads = _extract_kotlin_flag_reads(tokens_by_file, lines_by_file)

        emitted: list[dict] = []
        seen_keys: set[tuple] = set()

        for topic_name, fpath, line_no, snippet in topics:
            kafka_urn = f"kafka://{env}/{topic_name}"
            key = ("CONSUMES", kafka_urn, svc_urn, tuple(read_cols))
            if key not in seen_keys:
                seen_keys.add(key)
                emitted.append(
                    build_edge_event(
                        unit=unit,
                        repo=ctx.repo,
                        producer=producer,
                        edge_type="CONSUMES",
                        from_dataset=kafka_urn,
                        to_dataset=svc_urn,
                        location_path=fpath,
                        location_line=line_no,
                        location_text=snippet,
                        columns=read_cols or None,
                    )
                )

        for flag_key, fpath, line_no, snippet in flag_reads:
            flag_urn = f"flag://{env}/{flag_key}"
            key = ("CONFIGURES", flag_urn, svc_urn)
            if key not in seen_keys:
                seen_keys.add(key)
                emitted.append(
                    build_edge_event(
                        unit=unit,
                        repo=ctx.repo,
                        producer=producer,
                        edge_type="CONFIGURES",
                        from_dataset=flag_urn,
                        to_dataset=svc_urn,
                        location_path=fpath,
                        location_line=line_no,
                        location_text=snippet,
                    )
                )

        if not emitted:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        for ev in emitted:
            yield ev


kotlin_extractor = KotlinExtractor()
