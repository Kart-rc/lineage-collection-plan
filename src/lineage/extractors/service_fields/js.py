"""Pure-Python JavaScript service field & flag helper (`js-service-fields`, WP-23)."""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Iterator

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path

from .common import (
    build_derives_event,
    build_edge_event,
    build_opaque_fallback,
    camel_to_snake,
    collect_schema_input_refs,
    make_unit_ref,
    normalized_expr_hash,
    service_descriptor_map,
)


@dataclass(frozen=True)
class _JsToken:
    kind: str  # "IDENT", "STRING", "REGEX", "NUMBER", "OP", "PUNCT"
    value: str
    line: int


_JS_REGEX_PREFIX_TOKENS = frozenset(
    {
        "(",
        "[",
        "{",
        ",",
        ";",
        ":",
        "=",
        "!",
        "?",
        "&",
        "|",
        "&&",
        "||",
        "=>",
        "+",
        "-",
        "*",
        "/",
        "%",
        "~",
        "^",
        "<",
        ">",
        "==",
        "===",
        "!=",
        "!==",
        "<=",
        ">=",
        "??",
        "+=",
        "-=",
        "*=",
        "/=",
        "%=",
        "...",
    }
)
_JS_REGEX_PREFIX_KEYWORDS = frozenset(
    {
        "return",
        "case",
        "throw",
        "typeof",
        "void",
        "delete",
        "in",
        "of",
        "await",
        "yield",
        "new",
        "else",
    }
)


def _tokenize_js(source: str) -> tuple[list[_JsToken], bool]:
    """Tokenize JavaScript source, stripping comments, verifying balance, and isolating strings/regexes."""
    tokens: list[_JsToken] = []
    stack: list[str] = []
    matching = {"{": "}", "(": ")", "[": "]"}
    closing = {"}": "{", ")": "(", "]": "["}
    i = 0
    n = len(source)
    line = 1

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
                return [], False
            line += source[i : end + 2].count("\n")
            i = end + 2
            continue
        if ch == "/":
            prev_tok = tokens[-1] if tokens else None
            is_regex = (
                prev_tok is None
                or (prev_tok.kind in ("PUNCT", "OP") and prev_tok.value in _JS_REGEX_PREFIX_TOKENS)
                or (prev_tok.kind == "IDENT" and prev_tok.value in _JS_REGEX_PREFIX_KEYWORDS)
            )
            if is_regex:
                j = i + 1
                in_class = False
                start_line = line
                while j < n:
                    c = source[j]
                    if c == "\\":
                        if j + 1 >= n or source[j + 1] in ("\n", "\r"):
                            return [], False
                        j += 2
                        continue
                    if c in ("\n", "\r"):
                        return [], False
                    if c == "[" and not in_class:
                        in_class = True
                        j += 1
                        continue
                    if c == "]" and in_class:
                        in_class = False
                        j += 1
                        continue
                    if c == "/" and not in_class:
                        break
                    j += 1
                if j >= n or source[j] != "/":
                    return [], False
                k = j + 1
                while k < n and source[k].isalpha():
                    k += 1
                tokens.append(_JsToken("REGEX", source[i:k], start_line))
                i = k
                continue
        if ch in ('"', "'"):
            quote = ch
            j = i + 1
            start_line = line
            buf: list[str] = []
            while j < n:
                c = source[j]
                if c == "\\":
                    if j + 1 < n:
                        buf.append(source[j + 1])
                    j += 2
                    continue
                if c == quote:
                    break
                if c == "\n":
                    return [], False
                buf.append(c)
                j += 1
            if j >= n:
                return [], False
            tokens.append(_JsToken("STRING", "".join(buf), start_line))
            i = j + 1
            continue
        if ch == "`":
            j = i + 1
            start_line = line
            buf = []
            while j < n:
                c = source[j]
                if c == "\\":
                    if j + 1 < n:
                        if source[j + 1] == "\n":
                            line += 1
                        buf.append(source[j + 1])
                    j += 2
                    continue
                if c == "$" and j + 1 < n and source[j + 1] == "{":
                    # Consume balanced ${...} inside template literal
                    depth = 1
                    k = j + 2
                    while k < n and depth > 0:
                        if source[k] == "\\":
                            k += 2
                            continue
                        if source[k] == "{":
                            depth += 1
                        elif source[k] == "}":
                            depth -= 1
                        elif source[k] == "\n":
                            line += 1
                        k += 1
                    if depth != 0:
                        return [], False
                    buf.append(source[j:k])
                    j = k
                    continue
                if c == "`":
                    break
                if c == "\n":
                    line += 1
                buf.append(c)
                j += 1
            if j >= n:
                return [], False
            tokens.append(_JsToken("STRING", "".join(buf), start_line))
            i = j + 1
            continue
        if ch.isalpha() or ch in "_$":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] in "_$"):
                j += 1
            tokens.append(_JsToken("IDENT", source[i:j], line))
            i = j
            continue
        if ch.isdigit():
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] in "._"):
                j += 1
            tokens.append(_JsToken("NUMBER", source[i:j], line))
            i = j
            continue
        if ch in matching:
            stack.append(ch)
            tokens.append(_JsToken("PUNCT", ch, line))
            i += 1
            continue
        if ch in closing:
            if not stack or stack[-1] != closing[ch]:
                return [], False
            stack.pop()
            tokens.append(_JsToken("PUNCT", ch, line))
            i += 1
            continue
        if source[i : i + 3] in ("...", "===", "!=="):
            tokens.append(_JsToken("OP", source[i : i + 3], line))
            i += 3
            continue
        if i + 1 < n and source[i : i + 2] in ("=>", "?.", "&&", "||", "==", "!=", "<=", ">=", "??", "+=", "-=", "*=", "/=", "%="):
            tokens.append(_JsToken("OP", source[i : i + 2], line))
            i += 2
            continue
        tokens.append(_JsToken("PUNCT" if ch in ".,;:" else "OP", ch, line))
        i += 1
    return tokens, len(stack) == 0


def _find_js_matching(tokens: list[_JsToken], start: int, open_ch: str, close_ch: str) -> int:
    depth = 0
    for idx in range(start, len(tokens)):
        if tokens[idx].value == open_ch:
            depth += 1
        elif tokens[idx].value == close_ch:
            depth -= 1
            if depth == 0:
                return idx
    return len(tokens) - 1


def _split_js_top_level(tokens: list[_JsToken], sep: str = ",") -> list[list[_JsToken]]:
    parts: list[list[_JsToken]] = []
    cur: list[_JsToken] = []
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


def _upper_camel(name: str) -> str:
    parts = [p for p in name.split("_") if p]
    return "".join(p[0].upper() + p[1:] for p in parts) or "Charge"


class JsServiceExtractor:
    """Pure-Python JS service field & conditional span extractor for WP-23."""

    name = "js-service-fields"
    version = "0.1.0"
    technologies = frozenset({"javascript"})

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
            has_js = any(f.endswith((".js", ".mjs")) for f in files)
            if explicit or has_js:
                units.append(make_unit_ref(repo, rel, descriptors, input_refs))
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        producer = f"lineage-extractors/{self.name}@{self.version}"
        js_files = [f for f in unit.files if f.endswith((".js", ".mjs"))]
        if not unit.files or not js_files:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        tokens_by_file: dict[str, list[_JsToken]] = {}
        lines_by_file: dict[str, list[str]] = {}
        for fpath in sorted(js_files):
            try:
                raw = ctx.repo.read_text(fpath)
            except (UnicodeDecodeError, KeyError, ValueError):
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            toks, balanced = _tokenize_js(raw)
            if not balanced or not any(t.kind == "IDENT" for t in toks):
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            tokens_by_file[fpath] = toks
            lines_by_file[fpath] = raw.splitlines()

        env = unit.environment or "fixture"
        service = unit.name or unit.path.rsplit("/", 1)[-1]
        svc_urn = f"svc://{env}/{service}"

        emitted: list[dict] = []
        seen_keys: set[tuple] = set()

        for fpath, toks in sorted(tokens_by_file.items()):
            lines = lines_by_file[fpath]
            ntoks = len(toks)

            # Detect handler name (e.g. module.exports.charge = async request => ...)
            rpc_name = "Charge"
            req_var = "request"
            for idx in range(ntoks - 7):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx].value == "module"
                    and toks[idx + 1].value == "."
                    and toks[idx + 2].kind == "IDENT"
                    and toks[idx + 2].value == "exports"
                    and toks[idx + 3].value == "."
                    and toks[idx + 4].kind == "IDENT"
                    and toks[idx + 5].value == "="
                ):
                    raw_handler = toks[idx + 4].value
                    k = idx + 6
                    if k < ntoks and toks[k].kind == "IDENT" and toks[k].value == "async":
                        k += 1
                    if k + 2 < ntoks and toks[k].kind == "IDENT" and toks[k + 1].value == "=>":
                        rpc_name = _upper_camel(raw_handler)
                        req_var = toks[k].value
                        break
                    if k + 1 < ntoks and toks[k].value == "(":
                        pend = _find_js_matching(toks, k, "(", ")")
                        params = _split_js_top_level(toks[k + 1 : pend], ",")
                        if pend + 1 < ntoks and toks[pend + 1].value == "=>" and params and params[0]:
                            rpc_name = _upper_camel(raw_handler)
                            req_var = params[0][0].value
                            break
                    if k + 2 < ntoks and toks[k].kind == "IDENT" and toks[k].value == "function" and toks[k + 1].value == "(":
                        pend = _find_js_matching(toks, k + 1, "(", ")")
                        params = _split_js_top_level(toks[k + 2 : pend], ",")
                        rpc_name = _upper_camel(raw_handler)
                        if params and params[0]:
                            req_var = params[0][0].value
                        break

            req_dataset = f"api://{env}/{service}/{rpc_name}/request"

            # 1. Flag reads: [const emitRawPii = [await]] OpenFeature.getClient().getBooleanValue("emitRawPii", false)
            flag_vars: dict[str, str] = {}
            for idx in range(ntoks - 9):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx].value == "OpenFeature"
                    and toks[idx + 1].value == "."
                    and toks[idx + 2].kind == "IDENT"
                    and toks[idx + 2].value == "getClient"
                    and toks[idx + 3].value == "("
                    and toks[idx + 4].value == ")"
                    and toks[idx + 5].value == "."
                    and toks[idx + 6].kind == "IDENT"
                    and toks[idx + 6].value in ("getBooleanValue", "getNumberValue", "getStringValue", "getObjectValue")
                    and toks[idx + 7].value == "("
                    and toks[idx + 8].kind == "STRING"
                ):
                    flag_key = toks[idx + 8].value
                    if not re.fullmatch(r"[A-Za-z0-9_.-]+", flag_key):
                        continue
                    # Look backwards for `const|let|var <var> = [await]`
                    var_name = None
                    back = idx - 1
                    if back >= 0 and toks[back].kind == "IDENT" and toks[back].value == "await":
                        back -= 1
                    if (
                        back >= 2
                        and toks[back].value == "="
                        and toks[back - 1].kind == "IDENT"
                        and toks[back - 2].kind == "IDENT"
                        and toks[back - 2].value in ("const", "let", "var")
                    ):
                        var_name = toks[back - 1].value
                        flag_vars[var_name] = flag_key

                    line_no = toks[idx].line
                    snippet = lines[line_no - 1].strip() if line_no <= len(lines) else flag_key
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

            # 2. Destructured request fields: const { creditCardNumber: number, creditCardCvv: cvv } = request.creditCard
            var_field_map: dict[str, str] = {}
            for idx in range(ntoks - 6):
                if toks[idx].kind == "IDENT" and toks[idx].value in ("const", "let", "var") and toks[idx + 1].value == "{":
                    bend = _find_js_matching(toks, idx + 1, "{", "}")
                    if (
                        bend + 4 < ntoks
                        and toks[bend + 1].value == "="
                        and toks[bend + 2].kind == "IDENT"
                        and toks[bend + 2].value == req_var
                        and toks[bend + 3].value == "."
                        and toks[bend + 4].kind == "IDENT"
                    ):
                        parent_prop = camel_to_snake(toks[bend + 4].value)
                        for entry in _split_js_top_level(toks[idx + 2 : bend], ","):
                            if len(entry) >= 3 and entry[0].kind == "IDENT" and entry[1].value == ":" and entry[2].kind == "IDENT":
                                prop, alias = entry[0].value, entry[2].value
                                var_field_map[alias] = f"{parent_prop}.{camel_to_snake(prop)}"
                            elif len(entry) >= 1 and entry[0].kind == "IDENT":
                                prop = alias = entry[0].value
                                var_field_map[alias] = f"{parent_prop}.{camel_to_snake(prop)}"

            # 3. Masking/truncation transforms like `const lastFourDigits = number.substr(-4)`
            for idx in range(ntoks - 6):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx].value in ("const", "let", "var")
                    and toks[idx + 1].kind == "IDENT"
                    and toks[idx + 2].value == "="
                    and toks[idx + 3].kind == "IDENT"
                    and toks[idx + 4].value == "."
                    and toks[idx + 5].kind == "IDENT"
                    and toks[idx + 5].value in ("substr", "substring", "slice")
                    and toks[idx + 6].value == "("
                ):
                    dst_var = toks[idx + 1].value
                    src_var = toks[idx + 3].value
                    if src_var in var_field_map:
                        src_field = var_field_map[src_var]
                        line_no = toks[idx].line
                        snippet = lines[line_no - 1].strip() if line_no <= len(lines) else dst_var
                        logs_ds = f"logs://{env}/{service}"
                        eh = normalized_expr_hash("TRANSFORMATION", [f"{req_dataset}#{src_field}"], f"{logs_ds}#{dst_var}", f"substr({dst_var})")
                        key = ("DERIVES", req_dataset, logs_ds, src_field, dst_var, "TRANSFORMATION", None)
                        if key not in seen_keys:
                            seen_keys.add(key)
                            emitted.append(
                                build_derives_event(
                                    unit=unit,
                                    repo=ctx.repo,
                                    producer=producer,
                                    from_dataset=req_dataset,
                                    to_dataset=logs_ds,
                                    from_field=src_field,
                                    to_field=dst_var,
                                    dep_class="DIRECT",
                                    subtype="TRANSFORMATION",
                                    location_path=fpath,
                                    location_line=line_no,
                                    location_text=snippet,
                                    expr_hash=eh,
                                )
                            )

            # 4. Conditional span attributes: `...(emitRawPii && { 'demo.payment.card_number': number, ... })`
            for idx in range(ntoks - 5):
                if (
                    toks[idx].value == "..."
                    and toks[idx + 1].value == "("
                    and toks[idx + 2].kind == "IDENT"
                    and toks[idx + 3].value == "&&"
                    and toks[idx + 4].value == "{"
                ):
                    flag_var = toks[idx + 2].value
                    bend = _find_js_matching(toks, idx + 4, "{", "}")
                    # Only attribute flag condition when variable actually came from OpenFeature flag read
                    condition = f"flag://{env}/{flag_vars[flag_var]} == on" if flag_var in flag_vars else None
                    for entry in _split_js_top_level(toks[idx + 5 : bend], ","):
                        if len(entry) >= 3 and entry[0].kind == "STRING" and entry[1].value == ":" and entry[2].kind == "IDENT":
                            attr_key = entry[0].value
                            rhs_var = entry[2].value
                            if not re.fullmatch(r"[A-Za-z0-9_.-]+", attr_key):
                                continue
                            src_field = var_field_map.get(rhs_var)
                            if not src_field:
                                continue
                            line_no = entry[0].line
                            snippet = lines[line_no - 1].strip() if line_no <= len(lines) else attr_key
                            otel_ds = f"otel://{env}/{service}/span"
                            eh = normalized_expr_hash("IDENTITY", [f"{req_dataset}#{src_field}"], f"{otel_ds}#{attr_key}", f"spanAttr({attr_key})")
                            key = ("DERIVES", req_dataset, otel_ds, src_field, attr_key, "IDENTITY", condition)
                            if key not in seen_keys:
                                seen_keys.add(key)
                                emitted.append(
                                    build_derives_event(
                                        unit=unit,
                                        repo=ctx.repo,
                                        producer=producer,
                                        from_dataset=req_dataset,
                                        to_dataset=otel_ds,
                                        from_field=src_field,
                                        to_field=attr_key,
                                        dep_class="DIRECT",
                                        subtype="IDENTITY",
                                        location_path=fpath,
                                        location_line=line_no,
                                        location_text=snippet,
                                        expr_hash=eh,
                                        condition=condition,
                                    )
                                )

        if not emitted:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        for ev in emitted:
            yield ev


js_extractor = JsServiceExtractor()


def extract_js_service_events(unit: UnitRef, ctx: ExtractContext) -> list[dict]:
    """Convenience helper returning materialized JS service events."""
    return list(js_extractor.extract(unit, ctx))
