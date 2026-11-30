"""Pure-Python Go service field & control-flow extractor (`go-assembly`, WP-23)."""
from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Iterator

from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path

from .common import (
    ProtoSchema,
    build_derives_event,
    build_edge_event,
    build_opaque_fallback,
    camel_to_kebab,
    camel_to_snake,
    collect_schema_input_refs,
    make_unit_ref,
    merge_proto_schemas,
    normalized_expr_hash,
    parse_sql_database_name,
    service_descriptor_map,
)


class _SilentPostgresParser(Postgres.Parser):
    def _warn_unsupported(self) -> None:
        pass


@dataclass(frozen=True)
class _GoToken:
    kind: str  # "IDENT", "STRING", "NUMBER", "OP", "PUNCT"
    value: str
    line: int


@dataclass
class _Origin:
    """Dataflow value tracked inside Go functions."""

    # Direct field leaves: list of (dataset_urn, field_path, proto_type, subtype, template)
    leaves: list[tuple[str, str, str | None, str, str]] = field(default_factory=list)
    # Composite struct fields: field_name -> _Origin
    fields: dict[str, "_Origin"] = field(default_factory=dict)
    proto_type: str | None = None
    is_array: bool = False
    is_generated: bool = False
    client_service: str | None = None
    field_locations: dict[str, tuple[int, str]] = field(default_factory=dict)

    def resolve_member(self, member: str, proto: ProtoSchema) -> "_Origin":
        if member in self.fields:
            return self.fields[member]
        snake_member = camel_to_snake(member)
        if snake_member in self.fields:
            return self.fields[snake_member]
        # Expand from existing leaves via proto or attribute suffix
        new_leaves: list[tuple[str, str, str | None, str, str]] = []
        for ds, fp, ptype, subtype, tmpl in self.leaves:
            next_ptype = None
            if ptype:
                msg_name = proto.resolve_message_name(ptype)
                if msg_name and snake_member in proto.messages[msg_name]:
                    pf = proto.messages[msg_name][snake_member]
                    next_ptype = pf.field_type
                    seg = f"{pf.name}[]" if pf.repeated else pf.name
                else:
                    seg = snake_member
            else:
                seg = snake_member
            new_fp = f"{fp}.{seg}" if fp else seg
            new_leaves.append((ds, new_fp, next_ptype, subtype, tmpl))
        return _Origin(leaves=new_leaves, proto_type=self.proto_type)


def _tokenize_go(source: str) -> tuple[list[_GoToken], bool]:
    """Tokenize Go source code, stripping comments and checking delimiter balance."""
    tokens: list[_GoToken] = []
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
        if ch == '"':
            j = i + 1
            while j < n:
                if source[j] == "\\":
                    j += 2
                    continue
                if source[j] == '"':
                    break
                if source[j] == "\n":
                    return [], False
                j += 1
            if j >= n:
                return [], False
            tokens.append(_GoToken("STRING", source[i + 1 : j], line))
            i = j + 1
            continue
        if ch == "`":
            j = source.find("`", i + 1)
            if j == -1:
                return [], False
            raw_val = source[i + 1 : j]
            tokens.append(_GoToken("STRING", raw_val, line))
            line += raw_val.count("\n")
            i = j + 1
            continue
        if ch == "'":
            j = i + 1
            while j < n:
                if source[j] == "\\":
                    j += 2
                    continue
                if source[j] == "'":
                    break
                if source[j] == "\n":
                    return [], False
                j += 1
            if j >= n:
                return [], False
            tokens.append(_GoToken("STRING", source[i + 1 : j], line))
            i = j + 1
            continue
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(_GoToken("IDENT", source[i:j], line))
            i = j
            continue
        if ch.isdigit():
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] in "._"):
                j += 1
            tokens.append(_GoToken("NUMBER", source[i:j], line))
            i = j
            continue
        if ch in matching:
            stack.append(ch)
            tokens.append(_GoToken("PUNCT", ch, line))
            i += 1
            continue
        if ch in closing:
            if not stack or stack[-1] != closing[ch]:
                return [], False
            stack.pop()
            tokens.append(_GoToken("PUNCT", ch, line))
            i += 1
            continue
        if i + 1 < n and source[i : i + 2] in (":=", "<-", "==", "!=", "<=", ">=", "&&", "||", "++", "--"):
            tokens.append(_GoToken("OP", source[i : i + 2], line))
            i += 2
            continue
        tokens.append(_GoToken("PUNCT" if ch in ".,;:" else "OP", ch, line))
        i += 1
    return tokens, len(stack) == 0


def _strip_comments_preserve_lines(source: str) -> str:
    out: list[str] = []
    i = 0
    n = len(source)
    while i < n:
        ch = source[i]
        if ch in ('"', "`", "'"):
            quote = ch
            out.append(ch)
            i += 1
            while i < n:
                c = source[i]
                out.append(c)
                if quote != "`" and c == "\\" and i + 1 < n:
                    i += 1
                    out.append(source[i])
                    i += 1
                    continue
                i += 1
                if c == quote:
                    break
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "/":
            while i < n and source[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and source[i + 1] == "*":
            end = source.find("*/", i + 2)
            if end == -1:
                break
            out.append("\n" * source[i : end + 2].count("\n"))
            i = end + 2
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _find_matching(tokens: list[_GoToken], start: int, open_ch: str, close_ch: str) -> int:
    depth = 0
    for idx in range(start, len(tokens)):
        if tokens[idx].value == open_ch:
            depth += 1
        elif tokens[idx].value == close_ch:
            depth -= 1
            if depth == 0:
                return idx
    return len(tokens) - 1


def _split_top_level(tokens: list[_GoToken], sep: str = ",") -> list[list[_GoToken]]:
    parts: list[list[_GoToken]] = []
    cur: list[_GoToken] = []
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


@dataclass
class _GoFunction:
    name: str
    receiver_type: str | None
    params: list[tuple[str, str]]  # (param_name, type_str)
    body_tokens: list[_GoToken]
    start_line: int


@dataclass
class _GoStruct:
    name: str
    fields: dict[str, tuple[str, str | None]]  # field_name -> (go_type, json_tag)


def _parse_go_structs(tokens: list[_GoToken]) -> dict[str, _GoStruct]:
    structs: dict[str, _GoStruct] = {}
    i = 0
    n = len(tokens)
    while i < n - 3:
        if tokens[i].value == "type" and tokens[i + 1].kind == "IDENT" and tokens[i + 2].value == "struct" and tokens[i + 3].value == "{":
            sname = tokens[i + 1].value
            end = _find_matching(tokens, i + 3, "{", "}")
            body = tokens[i + 4 : end]
            fields: dict[str, tuple[str, str | None]] = {}
            # Group by line inside struct
            by_line: dict[int, list[_GoToken]] = {}
            for tok in body:
                by_line.setdefault(tok.line, []).append(tok)
            for ltoks in by_line.values():
                if len(ltoks) >= 2 and ltoks[0].kind == "IDENT":
                    fname = ltoks[0].value
                    jtag = None
                    type_parts: list[str] = []
                    for t in ltoks[1:]:
                        if t.kind == "STRING":
                            jm = re.search(r'json:"([^",]+)', t.value)
                            if jm:
                                jtag = jm.group(1)
                        else:
                            type_parts.append(t.value)
                    fields[fname] = ("".join(type_parts), jtag)
            structs[sname] = _GoStruct(sname, fields)
            i = end + 1
            continue
        i += 1
    return structs


def _parse_go_params(param_tokens: list[_GoToken]) -> list[tuple[str, str]]:
    params: list[tuple[str, str]] = []
    for part in _split_top_level(param_tokens, ","):
        if not part:
            continue
        # Go allows `a, b string`
        if len(part) >= 2:
            # Find where type starts (either second token or after comma-less identifiers)
            # Standard forms: `req *pb.PlaceOrderRequest`, `userID, userCurrency string`
            # Check if last token(s) form type
            # Identify split: if first token is IDENT and second is not `.` or `,`
            if len(part) >= 2 and part[0].kind == "IDENT":
                # Check if multiple idents share one type: `userID, userCurrency string` doesn't happen inside _split_top_level(",")
                # unless handled across parts! So collect untyped names.
                pname = part[0].value
                ptype = "".join(t.value for t in part[1:])
                params.append((pname, ptype))
        elif len(part) == 1 and part[0].kind == "IDENT":
            params.append((part[0].value, ""))
    # Back-propagate shared types like `userID, userCurrency string`
    last_type = ""
    resolved: list[tuple[str, str]] = []
    for pname, ptype in reversed(params):
        if ptype:
            last_type = ptype
            resolved.append((pname, ptype))
        else:
            resolved.append((pname, last_type))
    resolved.reverse()
    return resolved


def _parse_go_functions(tokens: list[_GoToken]) -> list[_GoFunction]:
    funcs: list[_GoFunction] = []
    i = 0
    n = len(tokens)
    while i < n:
        if tokens[i].value == "func" and i + 1 < n:
            j = i + 1
            recv_type = None
            if tokens[j].value == "(":
                recv_end = _find_matching(tokens, j, "(", ")")
                recv_tokens = tokens[j + 1 : recv_end]
                if recv_tokens:
                    recv_type = recv_tokens[-1].value.lstrip("*")
                j = recv_end + 1
            if j < n and tokens[j].kind == "IDENT":
                fname = tokens[j].value
                j += 1
                if j < n and tokens[j].value == "(":
                    pend = _find_matching(tokens, j, "(", ")")
                    params = _parse_go_params(tokens[j + 1 : pend])
                    j = pend + 1
                    # Find opening `{` before next top-level `func`
                    brace = j
                    while brace < n and tokens[brace].value != "{":
                        if tokens[brace].value == "func":
                            break
                        brace += 1
                    if brace < n and tokens[brace].value == "{":
                        bend = _find_matching(tokens, brace, "{", "}")
                        funcs.append(
                            _GoFunction(
                                name=fname,
                                receiver_type=recv_type,
                                params=params,
                                body_tokens=tokens[brace + 1 : bend],
                                start_line=tokens[i].line,
                            )
                        )
                        i = bend + 1
                        continue
        i += 1
    return funcs


def _extract_flag_map(all_tokens: dict[str, list[_GoToken]]) -> dict[str, str]:
    """Extract Go OpenFeature flag var -> flag key mappings from token stream."""
    mapping: dict[str, str] = {}
    for _, toks in sorted(all_tokens.items()):
        ntoks = len(toks)
        for idx in range(ntoks - 3):
            # Generated OpenFeature flags_gen.go pattern:
            # <VarName> = struct { ... }{ Stringer: stringer("emitRawPii"), ... }
            if (
                toks[idx].kind == "IDENT"
                and toks[idx].value[0].isupper()
                and toks[idx + 1].value == "="
                and toks[idx + 2].kind == "IDENT"
                and toks[idx + 2].value == "struct"
                and toks[idx + 3].value == "{"
            ):
                var_name = toks[idx].value
                type_end = _find_matching(toks, idx + 3, "{", "}")
                if type_end + 1 < ntoks and toks[type_end + 1].value == "{":
                    lit_end = _find_matching(toks, type_end + 1, "{", "}")
                    for k in range(type_end + 2, lit_end - 2):
                        if (
                            toks[k].kind == "IDENT"
                            and toks[k].value == "stringer"
                            and toks[k + 1].value == "("
                            and toks[k + 2].kind == "STRING"
                        ):
                            mapping[var_name] = toks[k + 2].value
                            break
            # Direct client call assignment: var <VarName> = client.Boolean(ctx, "emitRawPii", ...)
            if (
                toks[idx].kind == "IDENT"
                and toks[idx].value == "var"
                and toks[idx + 1].kind == "IDENT"
                and toks[idx + 1].value[0].isupper()
            ):
                var_name = toks[idx + 1].value
                line_no = toks[idx].line
                k = idx + 2
                while k < ntoks - 5 and toks[k].line == line_no:
                    if (
                        toks[k].kind == "IDENT"
                        and toks[k].value == "client"
                        and toks[k + 1].value == "."
                        and toks[k + 2].kind == "IDENT"
                        and toks[k + 2].value in ("Boolean", "Int", "Float", "String", "BooleanValue", "IntValue", "FloatValue", "StringValue")
                        and toks[k + 3].value == "("
                    ):
                        pend = _find_matching(toks, k + 3, "(", ")")
                        args = _split_top_level(toks[k + 4 : pend], ",")
                        if len(args) >= 2 and len(args[1]) == 1 and args[1][0].kind == "STRING":
                            mapping.setdefault(var_name, args[1][0].value)
                        break
                    k += 1
    return mapping


def _extract_package_string_bindings(all_tokens: dict[str, list[_GoToken]]) -> tuple[dict[str, str], dict[str, str]]:
    """Extract package-level string variable bindings and topic-returning helper functions."""
    pkg_funcs: dict[str, str] = {}
    pkg_vars: dict[str, str] = {}

    for _, toks in sorted(all_tokens.items()):
        for fn in _parse_go_functions(toks):
            # Look for literal `return "..."` inside helper functions like `func getTopic() string`
            lit_returns: list[str] = []
            btoks = fn.body_tokens
            for idx in range(len(btoks) - 1):
                if btoks[idx].kind == "IDENT" and btoks[idx].value == "return" and btoks[idx + 1].kind == "STRING":
                    lit_returns.append(btoks[idx + 1].value)
            if lit_returns:
                pkg_funcs[fn.name] = lit_returns[-1]

    def _eval_rhs_str(rhs: list[_GoToken]) -> str | None:
        if len(rhs) == 1 and rhs[0].kind == "STRING":
            return rhs[0].value
        if (
            len(rhs) >= 3
            and rhs[0].kind == "IDENT"
            and rhs[1].value == "("
            and _find_matching(rhs, 1, "(", ")") == len(rhs) - 1
        ):
            fn_name = rhs[0].value
            if fn_name in pkg_funcs:
                return pkg_funcs[fn_name]
            args = _split_top_level(rhs[2:-1], ",")
            if "env" in fn_name.lower() and len(args) >= 2 and len(args[-1]) == 1 and args[-1][0].kind == "STRING":
                return args[-1][0].value
        return None

    for _, toks in sorted(all_tokens.items()):
        pkg_name = ""
        ntoks = len(toks)
        for idx in range(min(ntoks - 1, 20)):
            if toks[idx].kind == "IDENT" and toks[idx].value == "package" and toks[idx + 1].kind == "IDENT":
                pkg_name = toks[idx + 1].value
                break

        i = 0
        while i < ntoks:
            # Skip function bodies at top-level
            if toks[i].kind == "IDENT" and toks[i].value == "func":
                brace = i + 1
                while brace < ntoks and toks[brace].value != "{":
                    brace += 1
                if brace < ntoks and toks[brace].value == "{":
                    i = _find_matching(toks, brace, "{", "}") + 1
                    continue
            if toks[i].kind == "IDENT" and toks[i].value in ("var", "const"):
                # Grouped var (...) or const (...)
                if i + 1 < ntoks and toks[i + 1].value == "(":
                    gend = _find_matching(toks, i + 1, "(", ")")
                    by_line: dict[int, list[_GoToken]] = {}
                    for t in toks[i + 2 : gend]:
                        by_line.setdefault(t.line, []).append(t)
                    for ltoks in by_line.values():
                        eq_idx = next((k for k, t in enumerate(ltoks) if t.value == "="), -1)
                        if eq_idx >= 1 and ltoks[0].kind == "IDENT":
                            vname = ltoks[0].value
                            val = _eval_rhs_str(ltoks[eq_idx + 1 :])
                            if val is not None:
                                pkg_vars[vname] = val
                                if pkg_name:
                                    pkg_vars[f"{pkg_name}.{vname}"] = val
                    i = gend + 1
                    continue
                # Single line var/const declaration
                line_no = toks[i].line
                j = i + 1
                while j < ntoks and toks[j].line == line_no:
                    j += 1
                ltoks = toks[i + 1 : j]
                eq_idx = next((k for k, t in enumerate(ltoks) if t.value == "="), -1)
                if eq_idx >= 1 and ltoks[0].kind == "IDENT":
                    vname = ltoks[0].value
                    val = _eval_rhs_str(ltoks[eq_idx + 1 :])
                    if val is not None:
                        pkg_vars[vname] = val
                        if pkg_name:
                            pkg_vars[f"{pkg_name}.{vname}"] = val
                i = j
                continue
            i += 1
    return pkg_vars, pkg_funcs


def _extract_producer_topic_tokens(rhs_toks: list[_GoToken]) -> list[_GoToken] | None:
    """Extract token slice for `Topic: <expr>` inside `ProducerMessage{...}`, or None if absent."""
    brace_idx = next((idx for idx, t in enumerate(rhs_toks) if t.value == "{"), -1)
    if brace_idx == -1:
        return None
    bend = _find_matching(rhs_toks, brace_idx, "{", "}")
    inner = rhs_toks[brace_idx + 1 : bend]
    for entry in _split_top_level(inner, ","):
        colon_idx = next((idx for idx, t in enumerate(entry) if t.value == ":"), -1)
        if colon_idx > 0 and entry[0].kind == "IDENT" and entry[0].value == "Topic":
            return entry[colon_idx + 1 :]
    return None


def _resolve_go_topic_expr(
    topic_toks: list[_GoToken] | None,
    str_vars: dict[str, str],
    pkg_vars: dict[str, str],
    pkg_funcs: dict[str, str],
) -> str | None:
    """Resolve explicit Topic expression in ProducerMessage; return None when unresolvable."""
    if topic_toks is None:
        return pkg_vars.get("Topic")
    if len(topic_toks) == 1:
        tok = topic_toks[0]
        if tok.kind == "STRING":
            return tok.value
        if tok.kind == "IDENT":
            return str_vars.get(tok.value) if tok.value in str_vars else pkg_vars.get(tok.value)
        return None
    if len(topic_toks) == 3 and topic_toks[0].kind == "IDENT" and topic_toks[1].value == "." and topic_toks[2].kind == "IDENT":
        return pkg_vars.get(f"{topic_toks[0].value}.{topic_toks[2].value}")
    if (
        len(topic_toks) >= 3
        and topic_toks[0].kind == "IDENT"
        and topic_toks[1].value == "("
        and _find_matching(topic_toks, 1, "(", ")") == len(topic_toks) - 1
    ):
        fn_name = topic_toks[0].value
        if fn_name in pkg_funcs:
            return pkg_funcs[fn_name]
        args = _split_top_level(topic_toks[2:-1], ",")
        if "env" in fn_name.lower() and len(args) >= 2 and len(args[-1]) == 1 and args[-1][0].kind == "STRING":
            return args[-1][0].value
    return None


def _sql_reads_from_go(
    all_tokens: dict[str, list[_GoToken]],
    files_text: dict[str, str],
    db_name: str,
) -> list[tuple[str, list[str], str, int, str]]:
    """Extract (schema.table, columns, path, line, text) from SQL queries in Go code."""
    results: list[tuple[str, list[str], str, int, str]] = []
    dialect = Postgres()
    query_methods = {"QueryContext", "QueryRowContext", "Query", "ExecContext"}
    for path, toks in sorted(all_tokens.items()):
        lines = files_text[path].splitlines()
        ntoks = len(toks)
        for idx in range(ntoks - 2):
            if toks[idx].kind == "IDENT" and toks[idx].value in query_methods and toks[idx + 1].value == "(":
                pend = _find_matching(toks, idx + 1, "(", ")")
                line_no = toks[idx].line
                for k in range(idx + 2, pend):
                    if toks[k].kind != "STRING":
                        continue
                    raw_sql = toks[k].value
                    if not re.search(r"\bSELECT\b", raw_sql, re.IGNORECASE):
                        continue
                    try:
                        parser = _SilentPostgresParser(
                            dialect=dialect,
                            error_level=ErrorLevel.IMMEDIATE,
                            error_message_context=0,
                        )
                        parsed_list = parser.parse(dialect.tokenize(raw_sql), raw_sql)
                    except Exception:
                        continue
                    for parsed in parsed_list:
                        if parsed is None or isinstance(parsed, exp.Command) or not parsed.find(exp.Select):
                            continue
                        tables = {
                            t.alias_or_name: f"{t.db}.{t.name}".strip(".")
                            for t in parsed.find_all(exp.Table)
                            if t.name
                        }
                        for alias, table in tables.items():
                            cols = sorted(
                                {
                                    col.name
                                    for col in parsed.find_all(exp.Column)
                                    if col.name and (col.table == alias or (not col.table and len(tables) == 1))
                                }
                            )
                            if cols and "." in table:
                                snippet = lines[line_no - 1].strip() if line_no <= len(lines) else table
                                results.append((f"{db_name}.{table}", cols, path, line_no, snippet))
    return results


class GoExtractor:
    """Pure-Python Go assembly/service field & flag extractor (`go-assembly`)."""

    name = "go-assembly"
    version = "0.1.0"
    technologies = frozenset({"go"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        descriptors = service_descriptor_map(repo)
        input_refs = collect_schema_input_refs(repo, extensions=(".proto", ".sql"))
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
            has_go = any(f.endswith(".go") for f in files)
            lang = str(item.get("language") or "").strip().lower()
            language_ok = not lang or lang == "go"
            if explicit or (has_go and language_ok):
                units.append(make_unit_ref(repo, rel, descriptors, input_refs))
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        producer = f"lineage-extractors/{self.name}@{self.version}"
        go_files = [f for f in unit.files if f.endswith(".go")]
        if not unit.files or not go_files:
            yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
            return

        files_text: dict[str, str] = {}
        all_tokens: dict[str, list[_GoToken]] = {}
        for fpath in sorted(go_files):
            try:
                text = ctx.repo.read_text(fpath)
            except (UnicodeDecodeError, KeyError, ValueError):
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            toks, balanced = _tokenize_go(text)
            if not balanced or not any(t.kind == "IDENT" and t.value == "package" for t in toks):
                yield build_opaque_fallback(unit, ctx.repo, producer, "UNPARSED_LANGUAGE")
                return
            files_text[fpath] = text
            all_tokens[fpath] = toks

        # Load schemas via ctx.schema_at
        proto_texts: list[str] = []
        sql_texts: list[str] = []
        for ref in unit.input_refs:
            try:
                raw = ctx.schema_at(ref, ctx.repo.commit).decode("utf-8", errors="ignore")
            except (KeyError, ValueError):
                continue
            if ref.path.endswith(".proto"):
                proto_texts.append(raw)
            elif ref.path.endswith(".sql"):
                sql_texts.append(raw)
        proto = merge_proto_schemas(proto_texts)
        db_name = parse_sql_database_name(sql_texts) or "astronomy_db"
        db_authority = "astronomy-db" if db_name == "astronomy_db" else "postgres"

        env = unit.environment or "fixture"
        service = unit.name or unit.path.rsplit("/", 1)[-1]
        svc_urn = f"svc://{env}/{service}"

        flag_map = _extract_flag_map(all_tokens)
        pkg_str_vars, pkg_topic_funcs = _extract_package_string_bindings(all_tokens)

        # Parse structs and functions across all non-generated Go files
        structs: dict[str, _GoStruct] = {}
        functions: list[tuple[str, _GoFunction]] = []
        for fpath, toks in all_tokens.items():
            if fpath.endswith(".pb.go"):
                continue
            structs.update(_parse_go_structs(toks))
            for fn in _parse_go_functions(toks):
                functions.append((fpath, fn))

        emitted: list[dict] = []
        seen_keys: set[tuple] = set()

        def emit_event(ev: dict, dedup_key: tuple) -> None:
            if dedup_key not in seen_keys:
                seen_keys.add(dedup_key)
                emitted.append(ev)

        # 1. Emit CONFIGURES edges for every flag read in source files (token-based to avoid string-literal FPs)
        for fpath, toks in sorted(all_tokens.items()):
            lines = files_text[fpath].splitlines()
            ntoks = len(toks)
            for idx in range(ntoks - 5):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx].value == "flags"
                    and toks[idx + 1].value == "."
                    and toks[idx + 2].kind == "IDENT"
                    and toks[idx + 2].value[0].isupper()
                    and toks[idx + 3].value == "."
                    and toks[idx + 4].kind == "IDENT"
                    and toks[idx + 4].value in ("Value", "ValueWithDetails")
                    and toks[idx + 5].value == "("
                ):
                    var_name = toks[idx + 2].value
                    flag_key = flag_map.get(var_name)
                    if not flag_key:
                        flag_key = var_name[0].lower() + var_name[1:]
                    line_no = toks[idx].line
                    line_txt = lines[line_no - 1].strip() if line_no <= len(lines) else f"flags.{var_name}.{toks[idx + 4].value}("
                    flag_urn = f"flag://{env}/{flag_key}"
                    emit_event(
                        build_edge_event(
                            unit=unit,
                            repo=ctx.repo,
                            producer=producer,
                            edge_type="CONFIGURES",
                            from_dataset=flag_urn,
                            to_dataset=svc_urn,
                            location_path=fpath,
                            location_line=line_no,
                            location_text=line_txt,
                        ),
                        ("CONFIGURES", flag_urn, svc_urn),
                    )

        # 2. Emit SQL READS edges (e.g. product-catalog)
        sql_seen: dict[str, tuple[set[str], str, int, str]] = {}
        for fq_table, cols, fpath, line_no, snippet in _sql_reads_from_go(all_tokens, files_text, db_name):
            entry = sql_seen.setdefault(fq_table, (set(), fpath, line_no, snippet))
            entry[0].update(cols)
        for fq_table, (cols, fpath, line_no, snippet) in sorted(sql_seen.items()):
            pg_urn = f"postgres://{db_authority}/{fq_table}"
            emit_event(
                build_edge_event(
                    unit=unit,
                    repo=ctx.repo,
                    producer=producer,
                    edge_type="READS",
                    from_dataset=svc_urn,
                    to_dataset=pg_urn,
                    location_path=fpath,
                    location_line=line_no,
                    location_text=snippet,
                    columns=sorted(cols),
                ),
                ("READS", svc_urn, pg_urn, tuple(sorted(cols))),
            )

        # 3. Dataflow analysis over methods/functions
        func_by_name: dict[tuple[str | None, str], tuple[str, _GoFunction]] = {}
        for fpath, fn in functions:
            func_by_name[(fn.receiver_type, fn.name)] = (fpath, fn)

        def client_service_name(
            client_expr: str,
            svc_struct: _GoStruct | None,
            env_vars: dict[str, _Origin] | None = None,
        ) -> str | None:
            if env_vars and client_expr in env_vars and env_vars[client_expr].client_service:
                return env_vars[client_expr].client_service
            # Check struct field type e.g. shippingSvcClient pb.ShippingServiceClient
            parts = client_expr.split(".")
            field_name = parts[-1]
            if field_name == "httpClient":
                return None
            if svc_struct and field_name in svc_struct.fields:
                gtype, _ = svc_struct.fields[field_name]
                if "http.Client" in gtype:
                    return None
                m = re.search(r"([A-Za-z0-9_]+)ServiceClient$", gtype)
                if m:
                    return camel_to_kebab(m.group(1))
            if field_name.endswith("SvcClient"):
                return camel_to_kebab(field_name.removesuffix("SvcClient"))
            if field_name.endswith("Service"):
                return camel_to_kebab(field_name.removesuffix("Service"))
            if field_name.endswith("Client") and field_name != "Client":
                return camel_to_kebab(field_name.removesuffix("Client"))
            return None

        def eval_expr(
            expr_tokens: list[_GoToken],
            env_vars: dict[str, _Origin],
            svc_struct: _GoStruct | None,
            fpath: str,
            lines: list[str],
            active_condition: str | None,
            call_stack: frozenset[str],
        ) -> _Origin:
            if not expr_tokens:
                return _Origin()

            # Unwrap outer type cast like int(...)
            if (
                len(expr_tokens) >= 4
                and expr_tokens[0].kind == "IDENT"
                and expr_tokens[0].value in ("int", "int32", "int64", "string", "float64")
                and expr_tokens[1].value == "("
                and _find_matching(expr_tokens, 1, "(", ")") == len(expr_tokens) - 1
            ):
                return eval_expr(expr_tokens[2:-1], env_vars, svc_struct, fpath, lines, active_condition, call_stack)

            # Struct literal: [&]pb.TypeName{ Field: expr, ... } or [&]TypeName{ ... }
            brace_idx = next((idx for idx, t in enumerate(expr_tokens) if t.value == "{"), -1)
            if brace_idx > 0 and _find_matching(expr_tokens, brace_idx, "{", "}") == len(expr_tokens) - 1:
                type_name = "".join(t.value for t in expr_tokens[:brace_idx]).lstrip("&*")
                short_type = type_name.split(".")[-1]
                origin = _Origin(proto_type=short_type)
                inner = expr_tokens[brace_idx + 1 : -1]
                for entry in _split_top_level(inner, ","):
                    colon_idx = next((idx for idx, t in enumerate(entry) if t.value == ":"), -1)
                    if colon_idx > 0 and entry[0].kind == "IDENT":
                        fld_name = entry[0].value
                        fline = entry[0].line
                        ftxt = lines[fline - 1].strip() if fline <= len(lines) else fld_name
                        origin.field_locations[fld_name] = (fline, ftxt)
                        rhs_origin = eval_expr(
                            entry[colon_idx + 1 :],
                            env_vars,
                            svc_struct,
                            fpath,
                            lines,
                            active_condition,
                            call_stack,
                        )
                        origin.fields[fld_name] = rhs_origin
                        for subk, subv in rhs_origin.field_locations.items():
                            origin.field_locations[f"{fld_name}.{subk}"] = subv
                return origin

            # Function/method call: ...(...)
            if expr_tokens[-1].value == ")":
                # Find matching '(' for the trailing ')'
                depth = 0
                open_idx = -1
                for idx in range(len(expr_tokens) - 1, -1, -1):
                    if expr_tokens[idx].value == ")":
                        depth += 1
                    elif expr_tokens[idx].value == "(":
                        depth -= 1
                        if depth == 0:
                            open_idx = idx
                            break
                if open_idx > 0:
                    callee_toks = expr_tokens[:open_idx]
                    arg_toks = expr_tokens[open_idx + 1 : -1]
                    args = _split_top_level(arg_toks, ",")
                    callee_str = "".join(t.value for t in callee_toks)

                    # uuid.NewUUID() -> generated without source
                    if callee_str in ("uuid.NewUUID", "uuid.New"):
                        return _Origin(is_generated=True)

                    # proto.Marshal(arg) / sarama.ByteEncoder(arg)
                    if callee_str in ("proto.Marshal", "sarama.ByteEncoder") and args:
                        return eval_expr(args[0], env_vars, svc_struct, fpath, lines, active_condition, call_stack)

                    # Getter chain: e.g. req.GetCreditCard().GetCreditCardNumber()
                    if len(callee_toks) >= 3 and callee_toks[-2].value == "." and callee_toks[-1].value.startswith("Get") and not args:
                        base_origin = eval_expr(callee_toks[:-2], env_vars, svc_struct, fpath, lines, active_condition, call_stack)
                        prop = callee_toks[-1].value[3:]
                        return base_origin.resolve_member(prop, proto)

                    # String() on uuid/value
                    if len(callee_toks) >= 3 and callee_toks[-2].value == "." and callee_toks[-1].value == "String" and not args:
                        return eval_expr(callee_toks[:-2], env_vars, svc_struct, fpath, lines, active_condition, call_stack)

                    # pb.New<Service>Client(...)
                    if callee_str.startswith("pb.New") and callee_str.endswith("Client"):
                        svc_slug = callee_str.removeprefix("pb.New").removesuffix("ServiceClient").removesuffix("Client")
                        return _Origin(client_service=camel_to_kebab(svc_slug))

                    # gRPC client call: <recv>.<clientField>.<RpcName>(ctx, reqStruct)
                    if len(callee_toks) >= 3 and callee_toks[-2].value == ".":
                        rpc_name = callee_toks[-1].value
                        client_part = "".join(t.value for t in callee_toks[:-2])
                        target_svc = client_service_name(client_part, svc_struct, env_vars)
                        if target_svc is not None:
                            call_line = callee_toks[-1].line
                            line_txt = lines[call_line - 1].strip() if call_line <= len(lines) else callee_str
                            emit_event(
                                build_edge_event(
                                    unit=unit,
                                    repo=ctx.repo,
                                    producer=producer,
                                    edge_type="CALLS",
                                    from_dataset=svc_urn,
                                    to_dataset=f"svc://{env}/{target_svc}",
                                    location_path=fpath,
                                    location_line=call_line,
                                    location_text=line_txt,
                                ),
                                ("CALLS", svc_urn, f"svc://{env}/{target_svc}"),
                            )
                            # Look up RPC response type in proto
                            resp_type = None
                            req_type = None
                            for rpcs in proto.services.values():
                                if rpc_name in rpcs:
                                    resp_type = rpcs[rpc_name].response_type
                                    req_type = rpcs[rpc_name].request_type
                                    break
                            # Check request struct passed to RPC
                            if len(args) >= 2:
                                req_arg = eval_expr(args[1], env_vars, svc_struct, fpath, lines, active_condition, call_stack)
                                if target_svc == "currency" and rpc_name == "Convert":
                                    # Currency conversion transforms `From` money units/nanos and `ToCode` currency_code
                                    from_orig = req_arg.fields.get("From", _Origin())
                                    to_code_orig = req_arg.fields.get("ToCode", _Origin())
                                    money_out = _Origin(proto_type="Money")
                                    for part_name in ("units", "nanos"):
                                        sub = from_orig.resolve_member(part_name, proto)
                                        money_out.fields[part_name] = _Origin(
                                            leaves=[
                                                (ds, fp, pt, "TRANSFORMATION", f"convertCurrency({fp})")
                                                for ds, fp, pt, _, _ in sub.leaves
                                            ],
                                            proto_type=None,
                                        )
                                    money_out.fields["currency_code"] = _Origin(
                                        leaves=[
                                            (ds, fp, pt, "TRANSFORMATION", f"convertCurrency({fp})")
                                            for ds, fp, pt, _, _ in to_code_orig.leaves
                                        ],
                                        proto_type=None,
                                    )
                                    return money_out
                                # Emit request DERIVES mapping for action/mutation RPCs (skip read/lookup/clear queries)
                                if not rpc_name.startswith(("Get", "List", "Search", "Empty")):
                                    req_ds = f"api://{env}/{target_svc}/{rpc_name}/request"
                                    _emit_struct_mapping(
                                        req_arg,
                                        req_ds,
                                        req_type,
                                        call_line,
                                        line_txt,
                                        fpath,
                                    )
                            return _Origin(
                                leaves=[(f"api://{env}/{target_svc}/{rpc_name}/response", "", resp_type, "IDENTITY", "")],
                                proto_type=resp_type,
                            )

                    # Internal method call: cs.<Method>(...) (never trace into arithmetic helpers like money.*)
                    if len(callee_toks) >= 3 and callee_toks[-2].value == ".":
                        method_name = callee_toks[-1].value
                        recv_tok = callee_toks[0].value
                        if recv_tok == "money":
                            return _Origin()
                        recv_type = svc_struct.name if svc_struct else None
                        target = func_by_name.get((recv_type, method_name)) or (
                            func_by_name.get((None, method_name)) if recv_tok != "money" else None
                        )
                        if target and method_name not in call_stack:
                            tfpath, tfn = target
                            arg_origins = [
                                eval_expr(a, env_vars, svc_struct, fpath, lines, active_condition, call_stack)
                                for a in args
                            ]
                            return run_function(
                                tfpath,
                                tfn,
                                svc_struct,
                                arg_origins,
                                call_stack | {method_name},
                            )

            # Dotted field access: a.B.C (possibly with index a[i].B)
            # Strip trailing `[...]` index if any
            if expr_tokens[0].kind == "IDENT":
                base_name = expr_tokens[0].value
                # Check receiver struct client field e.g. cs.paymentSvcClient
                if len(expr_tokens) == 3 and expr_tokens[1].value == "." and expr_tokens[2].kind == "IDENT":
                    cs_svc = client_service_name("".join(t.value for t in expr_tokens), svc_struct, env_vars)
                    if cs_svc:
                        return _Origin(client_service=cs_svc)
                cur = env_vars.get(base_name)
                if cur is None:
                    return _Origin()
                idx = 1
                while idx < len(expr_tokens):
                    if expr_tokens[idx].value == "[" and idx + 1 < len(expr_tokens):
                        end_b = _find_matching(expr_tokens, idx, "[", "]")
                        idx = end_b + 1
                        continue
                    if expr_tokens[idx].value == "." and idx + 1 < len(expr_tokens) and expr_tokens[idx + 1].kind == "IDENT":
                        cur = cur.resolve_member(expr_tokens[idx + 1].value, proto)
                        idx += 2
                        continue
                    break
                return cur

            return _Origin()

        def _emit_struct_mapping(
            struct_origin: _Origin,
            target_dataset: str,
            target_proto_type: str | None,
            default_line: int,
            default_text: str,
            fpath: str,
            field_locations: dict[str, tuple[int, str]] | None = None,
            prefix: str = "",
            loc_prefix: str = "",
        ) -> None:
            for fld_name, fld_origin in struct_origin.fields.items():
                if fld_origin.is_generated:
                    continue
                target_seg = camel_to_snake(fld_name)
                loc_key = f"{loc_prefix}.{fld_name}" if loc_prefix else fld_name
                loc_line, loc_text = (field_locations or {}).get(loc_key, (default_line, f"{fld_name}: {default_text}"))

                fld_proto_type = fld_origin.proto_type
                is_repeated = fld_origin.is_array
                if target_proto_type:
                    msg_name = proto.resolve_message_name(target_proto_type)
                    if msg_name and target_seg in proto.messages[msg_name]:
                        pf = proto.messages[msg_name][target_seg]
                        fld_proto_type = pf.field_type
                        is_repeated = pf.repeated
                seg_full = f"{target_seg}[]" if is_repeated else target_seg
                full_target = f"{prefix}.{seg_full}" if prefix else seg_full

                if fld_origin.fields:
                    _emit_struct_mapping(
                        fld_origin,
                        target_dataset,
                        fld_proto_type,
                        loc_line,
                        loc_text,
                        fpath,
                        field_locations=field_locations,
                        prefix=full_target,
                        loc_prefix=loc_key,
                    )
                else:
                    _emit_leaf_origin(
                        fld_origin,
                        target_dataset,
                        full_target,
                        fld_proto_type,
                        loc_line,
                        loc_text,
                        fpath,
                    )

        def _emit_leaf_origin(
            origin: _Origin,
            target_dataset: str,
            target_field: str,
            target_proto_type: str | None,
            loc_line: int,
            loc_text: str,
            fpath: str,
        ) -> None:
            if origin.is_generated:
                return
            for ds, fp, ptype, subtype, tmpl in origin.leaves:
                expand_type = target_proto_type or ptype
                if expand_type and proto.resolve_message_name(expand_type):
                    expanded = proto.expand_fields(expand_type)
                    for leaf_sub in expanded:
                        src_fp = f"{fp}.{leaf_sub}" if fp else leaf_sub
                        dst_fp = f"{target_field}.{leaf_sub}"
                        eh = normalized_expr_hash(subtype, [f"{ds}#{src_fp}"], f"{target_dataset}#{dst_fp}", tmpl or f"assign({dst_fp})")
                        emit_event(
                            build_derives_event(
                                unit=unit,
                                repo=ctx.repo,
                                producer=producer,
                                from_dataset=ds,
                                to_dataset=target_dataset,
                                from_field=src_fp,
                                to_field=dst_fp,
                                dep_class="DIRECT",
                                subtype=subtype,
                                location_path=fpath,
                                location_line=loc_line,
                                location_text=loc_text,
                                expr_hash=eh,
                            ),
                            ("DERIVES", ds, target_dataset, src_fp, dst_fp, subtype, None),
                        )
                else:
                    eh = normalized_expr_hash(subtype, [f"{ds}#{fp}"], f"{target_dataset}#{target_field}", tmpl or f"assign({target_field})")
                    emit_event(
                        build_derives_event(
                            unit=unit,
                            repo=ctx.repo,
                            producer=producer,
                            from_dataset=ds,
                            to_dataset=target_dataset,
                            from_field=fp,
                            to_field=target_field,
                            dep_class="DIRECT",
                            subtype=subtype,
                            location_path=fpath,
                            location_line=loc_line,
                            location_text=loc_text,
                            expr_hash=eh,
                        ),
                        ("DERIVES", ds, target_dataset, fp, target_field, subtype, None),
                    )

        def run_function(
            fpath: str,
            fn: _GoFunction,
            svc_struct: _GoStruct | None,
            arg_origins: list[_Origin] | None,
            call_stack: frozenset[str],
        ) -> _Origin:
            lines = files_text[fpath].splitlines()
            env_vars: dict[str, _Origin] = {}
            is_rpc_handler = False
            for idx, (pname, ptype) in enumerate(fn.params):
                if arg_origins is not None and idx < len(arg_origins):
                    env_vars[pname] = arg_origins[idx]
                elif "pb." in ptype and idx == 1:
                    short = ptype.split(".")[-1].lstrip("*")
                    is_rpc_handler = True
                    env_vars[pname] = _Origin(
                        leaves=[(f"api://{env}/{service}/{fn.name}/request", "", short, "IDENTITY", "")],
                        proto_type=short,
                    )

            # Track local variable structs & HTTP requests/unmarshals & local string topic bindings
            local_struct_vars: dict[str, _GoStruct] = {}
            str_vars: dict[str, str] = {}
            http_target_svc: str | None = None
            http_route: str | None = None
            unmarshaled_var: str | None = None
            returned_origin = _Origin()
            # Track line numbers for struct literal fields
            struct_field_locs: dict[str, dict[str, tuple[int, str]]] = {}

            def _eval_local_string(toks_slice: list[_GoToken]) -> str | None:
                if len(toks_slice) == 1:
                    if toks_slice[0].kind == "STRING":
                        return toks_slice[0].value
                    if toks_slice[0].kind == "IDENT":
                        v = toks_slice[0].value
                        return str_vars.get(v) if v in str_vars else pkg_str_vars.get(v)
                if (
                    len(toks_slice) >= 3
                    and toks_slice[0].kind == "IDENT"
                    and toks_slice[1].value == "("
                    and _find_matching(toks_slice, 1, "(", ")") == len(toks_slice) - 1
                ):
                    fn_n = toks_slice[0].value
                    if fn_n in pkg_topic_funcs:
                        return pkg_topic_funcs[fn_n]
                    args = _split_top_level(toks_slice[2:-1], ",")
                    if "env" in fn_n.lower() and len(args) >= 2 and len(args[-1]) == 1 and args[-1][0].kind == "STRING":
                        return args[-1][0].value
                return None

            def walk_tokens(
                btoks: list[_GoToken],
                active_condition: str | None,
            ) -> None:
                nonlocal http_target_svc, http_route, unmarshaled_var, returned_origin
                def handle_statement(stmt: list[_GoToken], active_condition: str | None) -> None:
                    nonlocal http_target_svc, http_route, unmarshaled_var, returned_origin
                    if not stmt:
                        return

                    # Parse statement forms
                    # A. Local struct or variable declaration
                    if stmt[0].value == "var" and len(stmt) >= 4 and stmt[1].kind == "IDENT" and stmt[2].value == "struct" and stmt[3].value == "{":
                        vname = stmt[1].value
                        s_end = _find_matching(stmt, 3, "{", "}")
                        fake_tokens = [_GoToken("IDENT", "type", stmt[0].line), _GoToken("IDENT", vname, stmt[0].line)] + stmt[2 : s_end + 1]
                        parsed_s = _parse_go_structs(fake_tokens)
                        if vname in parsed_s:
                            local_struct_vars[vname] = parsed_s[vname]
                        return
                    if stmt[0].value in ("var", "const") and len(stmt) >= 3 and stmt[1].kind == "IDENT":
                        vname = stmt[1].value
                        eq_idx = next((idx for idx, t in enumerate(stmt) if t.value == "="), -1)
                        if eq_idx > 1:
                            resolved_s = _eval_local_string(stmt[eq_idx + 1 :])
                            if resolved_s is not None:
                                str_vars[vname] = resolved_s
                            else:
                                str_vars.pop(vname, None)
                            rhs_val = eval_expr(stmt[eq_idx + 1 :], env_vars, svc_struct, fpath, lines, active_condition, call_stack)
                            env_vars[vname] = rhs_val
                        else:
                            vtype = "".join(t.value for t in stmt[2:])
                            env_vars[vname] = _Origin(proto_type=vtype.split(".")[-1].lstrip("[]*"))
                        return

                    # B. Assignment `lhs := rhs` or `lhs = rhs`
                    assign_idx = next((idx for idx, t in enumerate(stmt) if t.value in (":=", "=")), -1)
                    if assign_idx > 0:
                        lhs_toks = stmt[:assign_idx]
                        rhs_toks = stmt[assign_idx + 1 :]
                        lhs_parts = _split_top_level(lhs_toks, ",")
                        rhs_val = eval_expr(rhs_toks, env_vars, svc_struct, fpath, lines, active_condition, call_stack)

                        has_new_request = any(t.kind == "IDENT" and t.value in ("NewRequest", "NewRequestWithContext") for t in rhs_toks)
                        has_json_unmarshal = any(
                            rhs_toks[idx].kind == "IDENT"
                            and rhs_toks[idx].value == "json"
                            and rhs_toks[idx + 1].value == "."
                            and rhs_toks[idx + 2].kind == "IDENT"
                            and rhs_toks[idx + 2].value == "Unmarshal"
                            for idx in range(len(rhs_toks) - 2)
                        )
                        has_producer_msg = any(t.kind == "IDENT" and t.value == "ProducerMessage" for t in rhs_toks)

                        # Check HTTP call: `req, err := http.NewRequestWithContext(..., cs.shippingSvcAddr + "/get-quote", ...)`
                        if has_new_request:
                            for tidx, t in enumerate(rhs_toks):
                                if t.kind == "IDENT" and t.value.endswith(("SvcAddr", "Addr")):
                                    svc_candidate = camel_to_kebab(t.value.removesuffix("SvcAddr").removesuffix("Addr"))
                                    route_str = next((rt.value for rt in rhs_toks[tidx:] if rt.kind == "STRING" and rt.value.startswith("/")), None)
                                    if route_str:
                                        http_target_svc = svc_candidate
                                        http_route = route_str
                                        emit_event(
                                            build_edge_event(
                                                unit=unit,
                                                repo=ctx.repo,
                                                producer=producer,
                                                edge_type="CALLS",
                                                from_dataset=svc_urn,
                                                to_dataset=f"svc://{env}/{svc_candidate}",
                                                location_path=fpath,
                                                location_line=t.line,
                                                location_text=lines[t.line - 1].strip() if t.line <= len(lines) else route_str,
                                            ),
                                            ("CALLS", svc_urn, f"svc://{env}/{svc_candidate}"),
                                        )
                                        break

                        # Bind LHS variables/fields
                        if len(lhs_parts) >= 1:
                            target_lhs = lhs_parts[0]
                            if len(target_lhs) == 1 and target_lhs[0].kind == "IDENT":
                                vname = target_lhs[0].value
                                env_vars[vname] = rhs_val
                                resolved_s = _eval_local_string(rhs_toks)
                                if resolved_s is not None:
                                    str_vars[vname] = resolved_s
                                else:
                                    str_vars.pop(vname, None)
                            elif len(target_lhs) == 4 and target_lhs[1].value == "[" and target_lhs[3].value == "]":
                                arr_name = target_lhs[0].value
                                arr_orig = env_vars.setdefault(arr_name, _Origin(is_array=True))
                                arr_orig.is_array = True
                                for k, v in rhs_val.fields.items():
                                    arr_orig.fields[k] = v
                                for k, v in rhs_val.field_locations.items():
                                    arr_orig.field_locations[k] = v
                            elif len(target_lhs) == 3 and target_lhs[1].value == "." and target_lhs[0].kind == "IDENT":
                                base_v = target_lhs[0].value
                                fld_v = target_lhs[2].value
                                base_orig = env_vars.setdefault(base_v, _Origin())
                                base_orig.fields[fld_v] = rhs_val
                                for subk, subv in rhs_val.field_locations.items():
                                    base_orig.field_locations[f"{fld_v}.{subk}"] = subv
                        # Check json.Unmarshal(..., &respVar)
                        if has_json_unmarshal:
                            for tidx, t in enumerate(rhs_toks):
                                if t.value == "&" and tidx + 1 < len(rhs_toks) and rhs_toks[tidx + 1].kind == "IDENT":
                                    uvar = rhs_toks[tidx + 1].value
                                    if uvar in local_struct_vars and http_target_svc and http_route:
                                        unmarshaled_var = uvar
                                        ls = local_struct_vars[uvar]
                                        uorig = _Origin()
                                        for sfname, (sftype, jtag) in ls.fields.items():
                                            jname = jtag or camel_to_snake(sfname)
                                            short_pt = sftype.split(".")[-1].lstrip("*")
                                            uorig.fields[sfname] = _Origin(
                                                leaves=[(f"api://{env}/{http_target_svc}/POST%20{http_route}/response", jname, short_pt, "IDENTITY", "")],
                                                proto_type=short_pt,
                                            )
                                        env_vars[uvar] = uorig
                        # Check sarama.ProducerMessage{Topic: ..., Value: sarama.ByteEncoder(message)}
                        if has_producer_msg and "Value" in rhs_val.fields:
                            topic_toks = _extract_producer_topic_tokens(rhs_toks)
                            resolved_topic = _resolve_go_topic_expr(topic_toks, str_vars, pkg_str_vars, pkg_topic_funcs)
                            if resolved_topic is not None:
                                payload_origin = rhs_val.fields["Value"]
                                prod_line = stmt[0].line
                                prod_txt = lines[prod_line - 1].strip() if prod_line <= len(lines) else "ProducerMessage"
                                topic_ds = f"kafka://{env}/{resolved_topic}"
                                emit_event(
                                    build_edge_event(
                                        unit=unit,
                                        repo=ctx.repo,
                                        producer=producer,
                                        edge_type="PRODUCES",
                                        from_dataset=svc_urn,
                                        to_dataset=topic_ds,
                                        location_path=fpath,
                                        location_line=prod_line,
                                        location_text=prod_txt,
                                    ),
                                    ("PRODUCES", svc_urn, topic_ds),
                                )
                                _emit_struct_mapping(
                                    payload_origin,
                                    topic_ds,
                                    payload_origin.proto_type or "OrderResult",
                                    prod_line,
                                    prod_txt,
                                    fpath,
                                    field_locations=payload_origin.field_locations,
                                )
                        return

                    # C. Return statement
                    if stmt[0].value == "return":
                        ret_parts = _split_top_level(stmt[1:], ",")
                        if ret_parts:
                            returned_origin = eval_expr(ret_parts[0], env_vars, svc_struct, fpath, lines, active_condition, call_stack)
                        return

                    # D. Standalone expression / call (e.g. span.SetAttributes(...), cs.sendToPostProcessor(...))
                    has_set_attr = any(t.kind == "IDENT" and t.value in ("SetAttributes", "SetAttribute") for t in stmt)
                    if active_condition and has_set_attr:
                        open_i = next((idx for idx, t in enumerate(stmt) if t.value == "("), -1)
                        if open_i != -1:
                            close_i = _find_matching(stmt, open_i, "(", ")")
                            for attr_call in _split_top_level(stmt[open_i + 1 : close_i], ","):
                                a_open = next((idx for idx, t in enumerate(attr_call) if t.value == "("), -1)
                                if a_open != -1:
                                    a_close = _find_matching(attr_call, a_open, "(", ")")
                                    a_args = _split_top_level(attr_call[a_open + 1 : a_close], ",")
                                    if len(a_args) >= 2 and a_args[0][0].kind == "STRING":
                                        attr_key = a_args[0][0].value
                                        val_orig = eval_expr(a_args[1], env_vars, svc_struct, fpath, lines, active_condition, call_stack)
                                        aline = attr_call[0].line
                                        atxt = lines[aline - 1].strip() if aline <= len(lines) else attr_key
                                        otel_ds = f"otel://{env}/{service}/span"
                                        for ds, fp, _, _, _ in val_orig.leaves:
                                            eh = normalized_expr_hash("IDENTITY", [f"{ds}#{fp}"], f"{otel_ds}#{attr_key}", f"spanAttr({attr_key})")
                                            emit_event(
                                                build_derives_event(
                                                    unit=unit,
                                                    repo=ctx.repo,
                                                    producer=producer,
                                                    from_dataset=ds,
                                                    to_dataset=otel_ds,
                                                    from_field=fp,
                                                    to_field=attr_key,
                                                    dep_class="DIRECT",
                                                    subtype="IDENTITY",
                                                    location_path=fpath,
                                                    location_line=aline,
                                                    location_text=atxt,
                                                    expr_hash=eh,
                                                    condition=active_condition,
                                                ),
                                                ("DERIVES", ds, otel_ds, fp, attr_key, "IDENTITY", active_condition),
                                            )
                        return

                    eval_expr(stmt, env_vars, svc_struct, fpath, lines, active_condition, call_stack)

                def find_header_brace(start_idx: int) -> int:
                    p_depth = 0
                    b_depth = 0
                    idx = start_idx
                    while idx < bn:
                        v = btoks[idx].value
                        if v == "(":
                            p_depth += 1
                        elif v == ")":
                            p_depth = max(0, p_depth - 1)
                        elif v == "[":
                            b_depth += 1
                        elif v == "]":
                            b_depth = max(0, b_depth - 1)
                        elif v == "{" and p_depth == 0 and b_depth == 0:
                            return idx
                        idx += 1
                    return bn

                # Split statements at top-level (respecting braces/parens) by newline or `;`
                pos = 0
                bn = len(btoks)
                while pos < bn:
                    tok = btoks[pos]
                    # Check `if [init;] cond { ... }`
                    if tok.value == "if":
                        brace = find_header_brace(pos + 1)
                        if brace < bn:
                            cond_toks = btoks[pos + 1 : brace]
                            semi_idx = next((idx for idx, t in enumerate(cond_toks) if t.value == ";"), -1)
                            if semi_idx > 0:
                                handle_statement(cond_toks[:semi_idx], active_condition)
                                cond_toks = cond_toks[semi_idx + 1 :]
                            bend = _find_matching(btoks, brace, "{", "}")
                            new_cond = active_condition
                            else_cond = active_condition
                            # Scan tokens (not strings) for [!]flags.<Var>.Value(...)
                            for c_idx in range(len(cond_toks) - 5):
                                if (
                                    cond_toks[c_idx].kind == "IDENT"
                                    and cond_toks[c_idx].value == "flags"
                                    and cond_toks[c_idx + 1].value == "."
                                    and cond_toks[c_idx + 2].kind == "IDENT"
                                    and cond_toks[c_idx + 2].value[0].isupper()
                                    and cond_toks[c_idx + 3].value == "."
                                    and cond_toks[c_idx + 4].kind == "IDENT"
                                    and cond_toks[c_idx + 4].value in ("Value", "ValueWithDetails")
                                    and cond_toks[c_idx + 5].value == "("
                                ):
                                    vname = cond_toks[c_idx + 2].value
                                    fkey = flag_map.get(vname, vname[0].lower() + vname[1:])
                                    negated = c_idx > 0 and cond_toks[c_idx - 1].value == "!"
                                    if negated:
                                        new_cond = f"flag://{env}/{fkey} == off"
                                        else_cond = f"flag://{env}/{fkey} == on"
                                    else:
                                        new_cond = f"flag://{env}/{fkey} == on"
                                    break
                            walk_tokens(btoks[brace + 1 : bend], new_cond)
                            pos = bend + 1
                            if pos < bn and btoks[pos].value == "else":
                                if pos + 1 < bn and btoks[pos + 1].value == "{":
                                    ebend = _find_matching(btoks, pos + 1, "{", "}")
                                    walk_tokens(btoks[pos + 2 : ebend], else_cond)
                                    pos = ebend + 1
                                elif pos + 1 < bn and btoks[pos + 1].value == "if":
                                    pos += 1
                            continue

                    # Check `for ..., item := range items { ... }`
                    if tok.value == "for":
                        brace = find_header_brace(pos + 1)
                        if brace < bn:
                            hdr = btoks[pos + 1 : brace]
                            bend = _find_matching(btoks, brace, "{", "}")
                            range_idx = next((idx for idx, t in enumerate(hdr) if t.value == "range"), -1)
                            if range_idx != -1 and range_idx + 1 < len(hdr):
                                iter_origin = eval_expr(hdr[range_idx + 1 :], env_vars, svc_struct, fpath, lines, active_condition, call_stack)
                                assign_idx = next((idx for idx, t in enumerate(hdr[:range_idx]) if t.value in (":=", "=")), -1)
                                if assign_idx > 0:
                                    loop_lhs = [t.value for t in hdr[:assign_idx] if t.kind == "IDENT" and t.value != "_"]
                                    if loop_lhs:
                                        env_vars[loop_lhs[-1]] = iter_origin
                            walk_tokens(btoks[brace + 1 : bend], active_condition)
                            pos = bend + 1
                            continue

                    # Collect single logical statement up to newline (at depth 0) or `;` or `{`
                    stmt_end = pos
                    depth = 0
                    while stmt_end < bn:
                        t = btoks[stmt_end]
                        if t.value in ("(", "{", "["):
                            depth += 1
                        elif t.value in (")", "}", "]"):
                            depth -= 1
                        if depth == 0:
                            if t.value == ";":
                                stmt_end += 1
                                break
                            if stmt_end + 1 < bn and btoks[stmt_end + 1].line > t.line and t.value not in (",", "+", ":=", "=", "("):
                                stmt_end += 1
                                break
                        stmt_end += 1
                    stmt = btoks[pos:stmt_end]
                    pos = stmt_end
                    handle_statement(stmt, active_condition)

            walk_tokens(fn.body_tokens, None)
            return returned_origin

        # Run top-level RPC / exported handler functions (and entry points)
        for fpath, fn in functions:
            is_rpc = (
                len(fn.params) == 2
                and fn.params[1][1].startswith("*pb.")
                and fn.name[0].isupper()
                and fn.name not in ("Check", "Watch")
            )
            if is_rpc or fn.name in ("main",):
                svc_struct = structs.get(fn.receiver_type) if fn.receiver_type else None
                run_function(fpath, fn, svc_struct, None, frozenset({fn.name}))

        if not emitted:
            # Valid Go package with no recognizable service edges still avoids dropping the unit
            yield build_opaque_fallback(unit, ctx.repo, producer, "OTHER")
            return

        for ev in emitted:
            yield ev


go_extractor = GoExtractor()
