"""ModelEndpoint protocol, deterministic offline LocalBedrockTwin, and BedrockAdapter (WP-29, D19)."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re
from typing import Protocol, runtime_checkable

from lineage.extractors.service_fields.common import normalized_expr_hash
from lineage.plugins import canonical

from .egress import EgressPolicyViolation, EgressRequest, validate_egress_request


class EndpointUnavailableError(RuntimeError):
    """Raised when a remote model endpoint cannot be reached or boto3 is unavailable."""


@dataclass(frozen=True)
class ModelResponse:
    raw_output: str
    proposals: list[dict]
    model_name: str
    prompt_version: str
    output_hash: str


@runtime_checkable
class ModelEndpoint(Protocol):
    model_name: str
    prompt_version: str
    endpoint_url: str

    def complete(self, request: EgressRequest) -> ModelResponse: ...


@dataclass(frozen=True)
class _RubyToken:
    kind: str  # "IDENT", "STRING", "NUMBER", "OP", "PUNCT"
    value: str
    line: int


_RUBY_HEREDOC_RE = re.compile(r"<<([~-])?(?:(['\"`])([A-Za-z_][A-Za-z0-9_]*)\2|([A-Za-z_][A-Za-z0-9_]*))")


def _skip_ruby_interp(source: str, brace_pos: int, line: int) -> tuple[int, int]:
    """Skip balanced #{...} interpolation starting at '{', respecting nested strings and escapes."""
    n = len(source)
    depth = 1
    k = brace_pos + 1
    while k < n and depth > 0:
        c = source[k]
        if c == "\\":
            if k + 1 < n and source[k + 1] == "\n":
                line += 1
            k += 2
            continue
        if c == "'":
            k += 1
            while k < n:
                if source[k] == "\\" and k + 1 < n and source[k + 1] in ("'", "\\"):
                    k += 2
                    continue
                if source[k] == "'":
                    k += 1
                    break
                if source[k] == "\n":
                    line += 1
                k += 1
            continue
        if c == '"':
            k += 1
            while k < n:
                if source[k] == "\\" and k + 1 < n:
                    if source[k + 1] == "\n":
                        line += 1
                    k += 2
                    continue
                if source[k] == "#" and k + 1 < n and source[k + 1] == "{":
                    k, line = _skip_ruby_interp(source, k + 1, line)
                    continue
                if source[k] == '"':
                    k += 1
                    break
                if source[k] == "\n":
                    line += 1
                k += 1
            continue
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
        elif c == "\n":
            line += 1
        k += 1
    return k, line


def _tokenize_ruby(source: str) -> list[_RubyToken]:
    """Tokenize Ruby source while ignoring comments, heredocs, and string literals."""
    tokens: list[_RubyToken] = []
    pending_heredocs: list[tuple[str, bool]] = []
    i = 0
    n = len(source)
    line = 1
    paired_pct = {"{": "}", "[": "]", "(": ")", "<": ">"}

    while i < n:
        ch = source[i]
        if ch == "\n":
            line += 1
            i += 1
            if pending_heredocs:
                for ident, allow_indent in pending_heredocs:
                    while i < n:
                        nl = source.find("\n", i)
                        line_end = n if nl == -1 else nl
                        cur_line = source[i:line_end].rstrip("\r")
                        i = n if nl == -1 else nl + 1
                        if nl != -1:
                            line += 1
                        matched = (cur_line.strip() == ident) if allow_indent else (cur_line == ident)
                        if matched:
                            break
                pending_heredocs.clear()
            continue
        if ch in " \t\r":
            i += 1
            continue
        if ch == "#":
            nl = source.find("\n", i + 1)
            i = n if nl == -1 else nl
            continue
        if source[i : i + 2] == "<<" and (i == 0 or not (source[i - 1].isalnum() or source[i - 1] in "_$@)]")):
            hm = _RUBY_HEREDOC_RE.match(source, i)
            if hm:
                mode = hm.group(1) or ""
                ident = hm.group(3) or hm.group(4)
                pending_heredocs.append((ident, mode in ("~", "-")))
                tokens.append(_RubyToken("STRING", "", line))
                i = hm.end()
                continue
        if ch == "%":
            kind_ch = ""
            delim = ""
            j = i
            if (
                i + 2 < n
                and source[i + 1] in "qQwWiIrsx"
                and not source[i + 2].isalnum()
                and source[i + 2] not in " \t\r\n"
            ):
                kind_ch = source[i + 1]
                delim = source[i + 2]
                j = i + 3
            elif i + 1 < n and source[i + 1] in paired_pct:
                delim = source[i + 1]
                j = i + 2
            if delim:
                start_line = line
                buf: list[str] = []
                interpolates = kind_ch in ("", "Q", "W", "I", "r", "x")
                if delim in paired_pct:
                    open_d = delim
                    close_d = paired_pct[delim]
                    depth = 1
                    while j < n:
                        c = source[j]
                        if c == "\\" and j + 1 < n:
                            if source[j + 1] == "\n":
                                line += 1
                            buf.append(source[j + 1])
                            j += 2
                            continue
                        if interpolates and c == "#" and j + 1 < n and source[j + 1] == "{":
                            k, line = _skip_ruby_interp(source, j + 1, line)
                            buf.append(source[j:k])
                            j = k
                            continue
                        if c == open_d:
                            depth += 1
                        elif c == close_d:
                            depth -= 1
                            if depth == 0:
                                break
                        if c == "\n":
                            line += 1
                        buf.append(c)
                        j += 1
                else:
                    while j < n:
                        c = source[j]
                        if c == "\\" and j + 1 < n:
                            if source[j + 1] == "\n":
                                line += 1
                            buf.append(source[j + 1])
                            j += 2
                            continue
                        if interpolates and c == "#" and j + 1 < n and source[j + 1] == "{":
                            k, line = _skip_ruby_interp(source, j + 1, line)
                            buf.append(source[j:k])
                            j = k
                            continue
                        if c == delim:
                            break
                        if c == "\n":
                            line += 1
                        buf.append(c)
                        j += 1
                tokens.append(_RubyToken("STRING", "".join(buf), start_line))
                i = j + 1 if j < n else n
                if kind_ch == "r":
                    while i < n and source[i].isalpha():
                        i += 1
                continue
        if ch == "'":
            j = i + 1
            start_line = line
            buf = []
            while j < n:
                c = source[j]
                if c == "\\" and j + 1 < n and source[j + 1] in ("'", "\\"):
                    buf.append(source[j + 1])
                    j += 2
                    continue
                if c == "'":
                    break
                if c == "\n":
                    line += 1
                buf.append(c)
                j += 1
            tokens.append(_RubyToken("STRING", "".join(buf), start_line))
            i = j + 1 if j < n else n
            continue
        if ch == '"':
            j = i + 1
            start_line = line
            buf = []
            while j < n:
                c = source[j]
                if c == "\\" and j + 1 < n:
                    if source[j + 1] == "\n":
                        line += 1
                    buf.append(source[j + 1])
                    j += 2
                    continue
                if c == "#" and j + 1 < n and source[j + 1] == "{":
                    k, line = _skip_ruby_interp(source, j + 1, line)
                    buf.append(source[j:k])
                    j = k
                    continue
                if c == '"':
                    break
                if c == "\n":
                    line += 1
                buf.append(c)
                j += 1
            tokens.append(_RubyToken("STRING", "".join(buf), start_line))
            i = j + 1 if j < n else n
            continue
        if source[i : i + 2] == "=>":
            tokens.append(_RubyToken("OP", "=>", line))
            i += 2
            continue
        if ch.isalpha() or ch in "_$":
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] == "_"):
                j += 1
            tokens.append(_RubyToken("IDENT", source[i:j], line))
            i = j
            continue
        if ch.isdigit():
            j = i + 1
            while j < n and (source[j].isalnum() or source[j] in "._"):
                j += 1
            tokens.append(_RubyToken("NUMBER", source[i:j], line))
            i = j
            continue
        if ch in ".,:(){}[]":
            tokens.append(_RubyToken("PUNCT", ch, line))
            i += 1
            continue
        tokens.append(_RubyToken("OP", ch, line))
        i += 1
    return tokens


def _find_ruby_matching(tokens: list[_RubyToken], start: int, open_ch: str, close_ch: str) -> int:
    depth = 0
    for idx in range(start, len(tokens)):
        if tokens[idx].value == open_ch:
            depth += 1
        elif tokens[idx].value == close_ch:
            depth -= 1
            if depth == 0:
                return idx
    return len(tokens) - 1


def _read_ruby_dotted_path(
    tokens: list[_RubyToken],
    start: int,
    req_var: str,
    *,
    allow_bare: bool = False,
    var_prefixes: dict[str, str] | None = None,
) -> tuple[str, int] | None:
    if start >= len(tokens) or tokens[start].kind != "IDENT":
        return None
    root = tokens[start].value
    if var_prefixes is not None and root in var_prefixes:
        base_prefix = var_prefixes[root]
    elif root == req_var:
        base_prefix = ""
    else:
        return None
    idx = start + 1
    parts: list[str] = [base_prefix] if base_prefix else []
    while idx + 1 < len(tokens) and tokens[idx].value == "." and tokens[idx + 1].kind == "IDENT":
        parts.append(tokens[idx + 1].value)
        idx += 2
    if not parts and not allow_bare:
        return None
    return ".".join(parts), idx


def _route_to_rpc_name(route: str) -> str:
    slug = route.strip("/").split("/")[-1]
    return "".join(part.capitalize() for part in slug.split("_") if part) or "Handle"


class LocalBedrockTwin:
    """Pure-Python, seccomp-safe deterministic twin of Amazon Bedrock for Ruby/ERB units."""

    def __init__(
        self,
        *,
        model_name: str = "anthropic.claude-3-5-sonnet-local-twin",
        prompt_version: str = "wp29-v1",
    ) -> None:
        self.model_name = model_name
        self.prompt_version = prompt_version
        self.endpoint_url = "local://bedrock-twin"

    def complete(self, request: EgressRequest) -> ModelResponse:
        validate_egress_request(request)
        if request.endpoint_url.rstrip("/") != self.endpoint_url.rstrip("/"):
            raise EgressPolicyViolation(
                f"XC-6 egress blocked: request endpoint {request.endpoint_url!r} does not match {self.endpoint_url!r}"
            )

        # Infer env & service from request / unit://git/<repo>/src/<service>
        svc_name = request.unit_urn.rstrip("/").rsplit("/", 1)[-1]
        if svc_name.startswith("unit:"):
            svc_name = "email"
        env = request.environment or "otel-demo"

        rb_files = {p: txt for p, txt in sorted(request.source_files.items()) if p.endswith(".rb")}
        erb_files = {p: txt for p, txt in sorted(request.source_files.items()) if p.endswith(".erb")}

        proposals: list[dict] = []
        seen: set[tuple] = set()

        rpc_name = "SendOrderConfirmation"
        req_var = "data"
        erb_locals: dict[str, dict[str, str]] = {}  # template_name -> {local_var: request_field_prefix}

        for rb_path, raw_rb in rb_files.items():
            toks = _tokenize_ruby(raw_rb)
            rb_lines = raw_rb.splitlines()
            ntoks = len(toks)

            # Route detection: post "/send_order_confirmation" do
            for idx in range(ntoks - 1):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx].value in ("post", "get", "put", "patch")
                    and toks[idx + 1].kind == "STRING"
                    and toks[idx + 1].value.startswith("/")
                ):
                    rpc_name = _route_to_rpc_name(toks[idx + 1].value)
                    break

            # Request JSON variable: data = JSON.parse(request.body.read, ...)
            for idx in range(ntoks - 5):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx + 1].value == "="
                    and toks[idx + 2].kind == "IDENT"
                    and toks[idx + 2].value == "JSON"
                    and toks[idx + 3].value == "."
                    and toks[idx + 4].kind == "IDENT"
                    and toks[idx + 4].value == "parse"
                    and toks[idx + 5].value == "("
                ):
                    req_var = toks[idx].value
                    break

            local_var_prefixes: dict[str, str] = {req_var: ""}
            for idx in range(ntoks - 2):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx + 1].value == "="
                    and toks[idx + 2].kind == "IDENT"
                    and toks[idx + 2].value in local_var_prefixes
                ):
                    lhs = toks[idx].value
                    res = _read_ruby_dotted_path(
                        toks,
                        idx + 2,
                        req_var,
                        allow_bare=True,
                        var_prefixes=local_var_prefixes,
                    )
                    if res is not None:
                        next_idx = res[1]
                        # Only bind pure variable/dotted-field assignments (not method calls or arithmetic)
                        if next_idx >= ntoks or toks[next_idx].line != toks[idx].line or toks[next_idx].value in (";", ")"):
                            local_var_prefixes[lhs] = res[0]

            req_ns = f"api://{env}"
            req_ds_name = f"{svc_name}/{rpc_name}/request"
            svc_ns = f"svc://{env}"

            # Flag reads: fetch_*_value(flag_key: "emailMemoryLeak", ...)
            for idx in range(ntoks - 1):
                if (
                    toks[idx].kind == "IDENT"
                    and re.fullmatch(r"fetch_(?:boolean|number|integer|string|object)_value", toks[idx].value)
                    and toks[idx + 1].value == "("
                ):
                    end_p = _find_ruby_matching(toks, idx + 1, "(", ")")
                    inner = toks[idx + 2 : end_p]
                    flag_key = None
                    for k in range(len(inner) - 2):
                        if (
                            (inner[k].kind == "IDENT" and inner[k].value == "flag_key" and inner[k + 1].value == ":")
                            or (inner[k].kind == "STRING" and inner[k].value == "flag_key" and inner[k + 1].value == "=>")
                        ) and inner[k + 2].kind == "STRING":
                            flag_key = inner[k + 2].value
                            break
                    if flag_key:
                        line_no = toks[idx].line
                        snippet = rb_lines[line_no - 1].strip() if line_no <= len(rb_lines) else toks[idx].value
                        key = ("CONFIGURES", f"flag://{env}", flag_key, svc_ns, svc_name)
                        if key not in seen:
                            seen.add(key)
                            proposals.append(
                                {
                                    "edge": {
                                        "type": "CONFIGURES",
                                        "from": {"namespace": f"flag://{env}", "name": flag_key},
                                        "to": {"namespace": svc_ns, "name": svc_name},
                                    },
                                    "location": {"path": rb_path, "line": line_no, "text": snippet},
                                }
                            )

            # Span attributes: current_span.add_attributes({ "demo.order.id" => data.order.order_id })
            for idx in range(ntoks - 4):
                if toks[idx].kind == "STRING" and toks[idx + 1].value == "=>":
                    res = _read_ruby_dotted_path(toks, idx + 2, req_var, var_prefixes=local_var_prefixes)
                    if res:
                        field_path, _ = res
                        attr_key = toks[idx].value
                        if not re.fullmatch(r"[A-Za-z0-9_.-]+", attr_key):
                            continue
                        line_no = toks[idx].line
                        snippet = rb_lines[line_no - 1].strip() if line_no <= len(rb_lines) else attr_key
                        otel_ns = f"otel://{env}"
                        otel_name = f"{svc_name}/span"
                        eh = normalized_expr_hash(
                            "IDENTITY",
                            [f"{req_ns}/{req_ds_name}#{field_path}"],
                            f"{otel_ns}/{otel_name}#{attr_key}",
                            f"spanAttr({attr_key})",
                        )
                        key = ("DERIVES", req_ns, req_ds_name, otel_ns, otel_name, field_path, attr_key)
                        if key not in seen:
                            seen.add(key)
                            proposals.append(
                                {
                                    "edge": {
                                        "type": "DERIVES",
                                        "from": {"namespace": req_ns, "name": req_ds_name},
                                        "to": {"namespace": otel_ns, "name": otel_name},
                                        "elements": [
                                            {
                                                "from": field_path,
                                                "to": attr_key,
                                                "class": "DIRECT",
                                                "subtype": "IDENTITY",
                                                "exprHash": eh,
                                            }
                                        ],
                                    },
                                    "location": {"path": rb_path, "line": line_no, "text": snippet},
                                }
                            )

            # Direct span.set_attribute("demo.order.id", data.order.order_id)
            for idx in range(ntoks - 6):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx].value == "set_attribute"
                    and toks[idx + 1].value == "("
                    and toks[idx + 2].kind == "STRING"
                    and toks[idx + 3].value == ","
                ):
                    res = _read_ruby_dotted_path(toks, idx + 4, req_var, var_prefixes=local_var_prefixes)
                    if res:
                        field_path, _ = res
                        attr_key = toks[idx + 2].value
                        if not re.fullmatch(r"[A-Za-z0-9_.-]+", attr_key):
                            continue
                        line_no = toks[idx].line
                        snippet = rb_lines[line_no - 1].strip() if line_no <= len(rb_lines) else attr_key
                        otel_ns = f"otel://{env}"
                        otel_name = f"{svc_name}/span"
                        eh = normalized_expr_hash(
                            "IDENTITY",
                            [f"{req_ns}/{req_ds_name}#{field_path}"],
                            f"{otel_ns}/{otel_name}#{attr_key}",
                            f"spanAttr({attr_key})",
                        )
                        key = ("DERIVES", req_ns, req_ds_name, otel_ns, otel_name, field_path, attr_key)
                        if key not in seen:
                            seen.add(key)
                            proposals.append(
                                {
                                    "edge": {
                                        "type": "DERIVES",
                                        "from": {"namespace": req_ns, "name": req_ds_name},
                                        "to": {"namespace": otel_ns, "name": otel_name},
                                        "elements": [
                                            {
                                                "from": field_path,
                                                "to": attr_key,
                                                "class": "DIRECT",
                                                "subtype": "IDENTITY",
                                                "exprHash": eh,
                                            }
                                        ],
                                    },
                                    "location": {"path": rb_path, "line": line_no, "text": snippet},
                                }
                            )

            # Mail recipient: Pony.mail(to: data.email, ...)
            for idx in range(ntoks - 4):
                if toks[idx].kind == "IDENT" and toks[idx].value == "to" and toks[idx + 1].value == ":":
                    res = _read_ruby_dotted_path(toks, idx + 2, req_var, var_prefixes=local_var_prefixes)
                    if res:
                        field_path, _ = res
                        line_no = toks[idx].line
                        snippet = rb_lines[line_no - 1].strip() if line_no <= len(rb_lines) else field_path
                        eh = normalized_expr_hash(
                            "IDENTITY",
                            [f"{req_ns}/{req_ds_name}#{field_path}"],
                            f"{svc_ns}/{svc_name}#{field_path}",
                            f"erbMail({field_path})",
                        )
                        key = ("DERIVES", req_ns, req_ds_name, svc_ns, svc_name, field_path, field_path)
                        if key not in seen:
                            seen.add(key)
                            proposals.append(
                                {
                                    "edge": {
                                        "type": "DERIVES",
                                        "from": {"namespace": req_ns, "name": req_ds_name},
                                        "to": {"namespace": svc_ns, "name": svc_name},
                                        "elements": [
                                            {
                                                "from": field_path,
                                                "to": field_path,
                                                "class": "DIRECT",
                                                "subtype": "IDENTITY",
                                                "exprHash": eh,
                                            }
                                        ],
                                    },
                                    "location": {"path": rb_path, "line": line_no, "text": snippet},
                                }
                            )

            # Template binding: erb(:confirmation, locals: { order: data.order })
            for idx in range(ntoks - 8):
                if (
                    toks[idx].kind == "IDENT"
                    and toks[idx].value == "erb"
                    and toks[idx + 1].value == "("
                    and toks[idx + 2].value == ":"
                    and toks[idx + 3].kind == "IDENT"
                    and toks[idx + 4].value == ","
                    and toks[idx + 5].kind == "IDENT"
                    and toks[idx + 5].value == "locals"
                    and toks[idx + 6].value == ":"
                    and toks[idx + 7].value == "{"
                ):
                    tpl_name = toks[idx + 3].value
                    end_b = _find_ruby_matching(toks, idx + 7, "{", "}")
                    bindings: dict[str, str] = {}
                    k = idx + 8
                    while k < end_b - 2:
                        if toks[k].kind in ("IDENT", "STRING") and toks[k + 1].value in (":", "=>"):
                            res = _read_ruby_dotted_path(
                                toks,
                                k + 2,
                                req_var,
                                allow_bare=True,
                                var_prefixes=local_var_prefixes,
                            )
                            if res is not None:
                                bindings[toks[k].value] = res[0]
                                k = res[1]
                                continue
                        k += 1
                    erb_locals[tpl_name] = bindings

        # Parse ERB templates (proposes ALL template field paths, including nonexistent ones for verifier testing!)
        req_ns = f"api://{env}"
        req_ds_name = f"{svc_name}/{rpc_name}/request"
        svc_ns = f"svc://{env}"

        for erb_path, raw_erb in erb_files.items():
            tpl_stem = erb_path.rsplit("/", 1)[-1].split(".", 1)[0]
            bindings = dict(erb_locals.get(tpl_stem, {"order": "order"}))
            erb_lines = raw_erb.splitlines()

            # Track `.each do |loop_var|` bindings
            for each_m in re.finditer(
                r"<%\s*([A-Za-z_][A-Za-z0-9_.]*)\.each\s+do\s+\|([A-Za-z_][A-Za-z0-9_]*)\|\s*%>",
                raw_erb,
            ):
                coll_expr, loop_var = each_m.group(1), each_m.group(2)
                parts = coll_expr.split(".")
                if parts[0] in bindings:
                    prefix = bindings[parts[0]]
                    resolved_parts = ([prefix] if prefix else []) + parts[1:]
                    if resolved_parts:
                        bindings[loop_var] = ".".join(resolved_parts) + "[]"

            for expr_m in re.finditer(r"<%=\s*([A-Za-z_][A-Za-z0-9_.]*)\s*%>", raw_erb):
                expr = expr_m.group(1)
                parts = expr.split(".")
                if parts[0] not in bindings:
                    continue
                prefix = bindings[parts[0]]
                resolved_parts = ([prefix] if prefix else []) + parts[1:]
                if not resolved_parts:
                    continue
                full_field = ".".join(resolved_parts)
                target_field = full_field.removeprefix("order.") if full_field.startswith("order.") else full_field
                line_no = raw_erb[: expr_m.start()].count("\n") + 1
                snippet = erb_lines[line_no - 1].strip() if line_no <= len(erb_lines) else expr_m.group(0)
                eh = normalized_expr_hash(
                    "IDENTITY",
                    [f"{req_ns}/{req_ds_name}#{full_field}"],
                    f"{svc_ns}/{svc_name}#{target_field}",
                    f"erbRender({full_field})",
                )
                key = ("DERIVES", req_ns, req_ds_name, svc_ns, svc_name, full_field, target_field)
                if key not in seen:
                    seen.add(key)
                    proposals.append(
                        {
                            "edge": {
                                "type": "DERIVES",
                                "from": {"namespace": req_ns, "name": req_ds_name},
                                "to": {"namespace": svc_ns, "name": svc_name},
                                "elements": [
                                    {
                                        "from": full_field,
                                        "to": target_field,
                                        "class": "DIRECT",
                                        "subtype": "IDENTITY",
                                        "exprHash": eh,
                                    }
                                ],
                            },
                            "location": {"path": erb_path, "line": line_no, "text": snippet},
                        }
                    )

        # Canonicalize proposal edges (line numbers excluded from output_hash payload for metamorphic stability)
        canonical_proposals = sorted(
            (p["edge"] for p in proposals),
            key=canonical,
        )
        raw_output = json.dumps(canonical_proposals, sort_keys=True, separators=(",", ":"))
        output_hash = "sha256:" + hashlib.sha256(raw_output.encode()).hexdigest()
        return ModelResponse(
            raw_output=raw_output,
            proposals=proposals,
            model_name=self.model_name,
            prompt_version=self.prompt_version,
            output_hash=output_hash,
        )


class BedrockAdapter:
    """Amazon Bedrock Runtime adapter (D19) with pre-egress XC-6 allow-list enforcement."""

    def __init__(
        self,
        *,
        region: str = "us-east-1",
        model_name: str = "anthropic.claude-3-5-sonnet-20241022-v2:0",
        prompt_version: str = "wp29-v1",
        endpoint_url: str | None = None,
    ) -> None:
        self.region = region
        self.model_name = model_name
        self.prompt_version = prompt_version
        self.endpoint_url = endpoint_url or f"https://bedrock-runtime.{region}.amazonaws.com"

    def complete(self, request: EgressRequest) -> ModelResponse:
        # Strict XC-6 check BEFORE touching boto3 or network
        validate_egress_request(request)
        if request.endpoint_url.rstrip("/") != self.endpoint_url.rstrip("/"):
            raise EgressPolicyViolation(
                f"XC-6 egress blocked: request endpoint {request.endpoint_url!r} does not match {self.endpoint_url!r}"
            )
        try:
            import boto3  # type: ignore[import-not-found]
        except ImportError as exc:
            raise EndpointUnavailableError("boto3 is not installed for BedrockAdapter") from exc

        try:
            client = boto3.client("bedrock-runtime", region_name=self.region)
            body = json.dumps(
                {
                    "anthropic_version": "bedrock-2023-05-31",
                    "max_tokens": 2048,
                    "messages": [
                        {
                            "role": "user",
                            "content": json.dumps(
                                {
                                    "promptVersion": self.prompt_version,
                                    "unit": request.unit_urn,
                                    "sourceFiles": request.source_files,
                                    "schemas": request.schemas,
                                },
                                sort_keys=True,
                            ),
                        }
                    ],
                }
            )
            resp = client.invoke_model(modelId=self.model_name, body=body)
            raw_bytes = resp["body"].read()
            raw_text = raw_bytes.decode("utf-8") if isinstance(raw_bytes, bytes) else str(raw_bytes)
            parsed = json.loads(raw_text)
            proposals = parsed.get("proposals", [])
            if not isinstance(proposals, list):
                proposals = []
            output_hash = "sha256:" + hashlib.sha256(raw_text.encode()).hexdigest()
            return ModelResponse(
                raw_output=raw_text,
                proposals=proposals,
                model_name=self.model_name,
                prompt_version=self.prompt_version,
                output_hash=output_hash,
            )
        except Exception as exc:
            raise EndpointUnavailableError(f"Bedrock invocation unavailable: {type(exc).__name__}") from exc
