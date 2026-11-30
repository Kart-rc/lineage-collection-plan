"""Genuine HCL2 recursive-descent parser and static security policy checker (WP-52)."""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class Token:
    kind: str  # IDENT, STRING, NUMBER, SYMBOL, NEWLINE, EOF
    value: str
    line: int
    col: int


class HCLParseError(ValueError):
    """Raised when an HCL2 file cannot be tokenized or parsed."""


class _HCLLexer:
    def __init__(self, text: str, filename: str = "<input>"):
        self.text = text
        self.filename = filename
        self.n = len(text)
        self.pos = 0
        self.line = 1
        self.col = 1

    def _peek(self, offset: int = 0) -> str:
        idx = self.pos + offset
        return self.text[idx] if idx < self.n else ""

    def _advance(self, count: int = 1) -> str:
        out = self.text[self.pos : self.pos + count]
        for ch in out:
            if ch == "\n":
                self.line += 1
                self.col = 1
            else:
                self.col += 1
        self.pos += count
        return out

    def _skip_ws_and_comments(self) -> list[Token]:
        tokens: list[Token] = []
        while self.pos < self.n:
            ch = self._peek()
            if ch in " \t\r":
                self._advance()
            elif ch == "\n":
                tokens.append(Token("NEWLINE", "\n", self.line, self.col))
                self._advance()
            elif ch == "#":
                while self.pos < self.n and self._peek() != "\n":
                    self._advance()
            elif ch == "/" and self._peek(1) == "/":
                while self.pos < self.n and self._peek() != "\n":
                    self._advance()
            elif ch == "/" and self._peek(1) == "*":
                start_line, start_col = self.line, self.col
                self._advance(2)
                while self.pos < self.n and not (self._peek() == "*" and self._peek(1) == "/"):
                    self._advance()
                if self.pos >= self.n:
                    raise HCLParseError(f"{self.filename}:{start_line}:{start_col}: unterminated block comment")
                self._advance(2)
            else:
                break
        return tokens

    def _read_quoted_string(self) -> Token:
        start_line, start_col = self.line, self.col
        self._advance()  # opening quote
        chars: list[str] = []
        while self.pos < self.n:
            ch = self._peek()
            if ch == "\\":
                self._advance()
                esc = self._advance()
                if not esc:
                    raise HCLParseError(f"{self.filename}:{start_line}:{start_col}: unterminated escape")
                chars.append({"n": "\n", "t": "\t", "r": "\r", '"': '"', "\\": "\\"}.get(esc, esc))
            elif ch == '"':
                self._advance()
                return Token("STRING", "".join(chars), start_line, start_col)
            elif ch == "$" and self._peek(1) == "{":
                chars.append(self._advance(2))
                depth = 1
                while self.pos < self.n and depth > 0:
                    c = self._peek()
                    if c == '"':
                        nested = self._read_quoted_string()
                        chars.append('"' + nested.value + '"')
                        continue
                    if c == "{":
                        depth += 1
                    elif c == "}":
                        depth -= 1
                    chars.append(self._advance())
                if depth != 0:
                    raise HCLParseError(f"{self.filename}:{start_line}:{start_col}: unterminated interpolation")
            else:
                chars.append(self._advance())
        raise HCLParseError(f"{self.filename}:{start_line}:{start_col}: unterminated string")

    def _read_heredoc(self) -> Token:
        start_line, start_col = self.line, self.col
        self._advance(2)  # <<
        strip_indent = False
        if self._peek() == "-":
            strip_indent = True
            self._advance()
        marker_chars: list[str] = []
        while self.pos < self.n and (self._peek().isalnum() or self._peek() in "_-"):
            marker_chars.append(self._advance())
        marker = "".join(marker_chars)
        if not marker:
            raise HCLParseError(f"{self.filename}:{start_line}:{start_col}: missing heredoc marker")
        while self.pos < self.n and self._peek() != "\n":
            if self._peek() not in " \t\r":
                raise HCLParseError(f"{self.filename}:{start_line}:{start_col}: unexpected char after heredoc marker")
            self._advance()
        if self._peek() == "\n":
            self._advance()
        lines: list[str] = []
        while self.pos < self.n:
            line_chars: list[str] = []
            while self.pos < self.n and self._peek() != "\n":
                line_chars.append(self._advance())
            line_str = "".join(line_chars)
            if self._peek() == "\n":
                self._advance()
            check = line_str.lstrip(" \t") if strip_indent else line_str
            if check.rstrip("\r") == marker:
                return Token("STRING", "\n".join(lines), start_line, start_col)
            lines.append(line_str)
        raise HCLParseError(f"{self.filename}:{start_line}:{start_col}: unterminated heredoc {marker!r}")

    def tokenize(self) -> list[Token]:
        tokens: list[Token] = []
        while True:
            tokens.extend(self._skip_ws_and_comments())
            if self.pos >= self.n:
                tokens.append(Token("EOF", "", self.line, self.col))
                return tokens
            ch = self._peek()
            start_line, start_col = self.line, self.col
            if ch == '"':
                tokens.append(self._read_quoted_string())
            elif ch == "<" and self._peek(1) == "<":
                tokens.append(self._read_heredoc())
            elif ch.isdigit():
                num: list[str] = []
                while self.pos < self.n and (self._peek().isdigit() or self._peek() == "."):
                    num.append(self._advance())
                tokens.append(Token("NUMBER", "".join(num), start_line, start_col))
            elif ch.isalpha() or ch == "_":
                ident: list[str] = []
                while self.pos < self.n and (self._peek().isalnum() or self._peek() in "_-"):
                    ident.append(self._advance())
                tokens.append(Token("IDENT", "".join(ident), start_line, start_col))
            else:
                two = ch + self._peek(1)
                if two in ("==", "!=", "<=", ">=", "&&", "||", "=>", "::"):
                    self._advance(2)
                    tokens.append(Token("SYMBOL", two, start_line, start_col))
                else:
                    self._advance()
                    tokens.append(Token("SYMBOL", ch, start_line, start_col))


@dataclass
class HCLBlock:
    kind: str
    labels: list[str]
    attributes: dict[str, Any] = field(default_factory=dict)
    blocks: list["HCLBlock"] = field(default_factory=list)
    source_file: str = ""
    line: int = 0


@dataclass
class HCLRef:
    expr: str

    def __repr__(self) -> str:
        return f"HCLRef({self.expr!r})"


class _HCLParser:
    def __init__(self, tokens: list[Token], filename: str = "<input>"):
        self.tokens = tokens
        self.filename = filename
        self.idx = 0

    def _peek(self, offset: int = 0) -> Token:
        i = self.idx + offset
        return self.tokens[i] if i < len(self.tokens) else self.tokens[-1]

    def _consume(self) -> Token:
        tok = self._peek()
        if self.idx < len(self.tokens) - 1:
            self.idx += 1
        return tok

    def _skip_newlines(self) -> None:
        while self._peek().kind == "NEWLINE":
            self._consume()

    def parse_file(self) -> dict[str, Any]:
        attributes: dict[str, Any] = {}
        blocks: list[HCLBlock] = []
        while True:
            self._skip_newlines()
            tok = self._peek()
            if tok.kind == "EOF":
                return {"attributes": attributes, "blocks": blocks}
            if tok.kind != "IDENT":
                raise HCLParseError(f"{self.filename}:{tok.line}:{tok.col}: unexpected token {tok.value!r}")
            name = self._consume().value
            if self._peek().kind == "SYMBOL" and self._peek().value == "=":
                self._consume()
                attributes[name] = self._parse_expr()
                self._expect_item_end()
            else:
                blocks.append(self._parse_block_after_type(name, tok.line))

    def _expect_item_end(self) -> None:
        while self._peek().kind == "NEWLINE":
            self._consume()

    def _parse_block_after_type(self, block_type: str, line: int) -> HCLBlock:
        labels: list[str] = []
        while self._peek().kind in ("STRING", "IDENT"):
            labels.append(self._consume().value)
        open_tok = self._peek()
        if open_tok.kind != "SYMBOL" or open_tok.value != "{":
            raise HCLParseError(
                f"{self.filename}:{open_tok.line}:{open_tok.col}: expected '{{' for block {block_type!r}, got {open_tok.value!r}"
            )
        self._consume()
        block = HCLBlock(kind=block_type, labels=labels, source_file=self.filename, line=line)
        while True:
            self._skip_newlines()
            tok = self._peek()
            if tok.kind == "EOF":
                raise HCLParseError(f"{self.filename}:{line}: unclosed block {block_type!r}")
            if tok.kind == "SYMBOL" and tok.value == "}":
                self._consume()
                return block
            if tok.kind != "IDENT":
                raise HCLParseError(f"{self.filename}:{tok.line}:{tok.col}: expected identifier inside block, got {tok.value!r}")
            item_name = self._consume().value
            if self._peek().kind == "SYMBOL" and self._peek().value == "=":
                self._consume()
                block.attributes[item_name] = self._parse_expr()
            else:
                block.blocks.append(self._parse_block_after_type(item_name, tok.line))

    def _parse_expr(self) -> Any:
        val = self._parse_or()
        if self._peek().kind == "SYMBOL" and self._peek().value == "?":
            self._consume()
            t_val = self._parse_expr()
            colon = self._peek()
            if colon.kind != "SYMBOL" or colon.value != ":":
                raise HCLParseError(f"{self.filename}:{colon.line}:{colon.col}: expected ':' in ternary")
            self._consume()
            f_val = self._parse_expr()
            return {"ternary": [val, t_val, f_val]}
        return val

    def _parse_or(self) -> Any:
        left = self._parse_and()
        while self._peek().kind == "SYMBOL" and self._peek().value == "||":
            op = self._consume().value
            right = self._parse_and()
            left = HCLRef(f"({left} {op} {right})")
        return left

    def _parse_and(self) -> Any:
        left = self._parse_cmp()
        while self._peek().kind == "SYMBOL" and self._peek().value == "&&":
            op = self._consume().value
            right = self._parse_cmp()
            left = HCLRef(f"({left} {op} {right})")
        return left

    def _parse_cmp(self) -> Any:
        left = self._parse_add()
        while self._peek().kind == "SYMBOL" and self._peek().value in ("==", "!=", "<", ">", "<=", ">="):
            op = self._consume().value
            right = self._parse_add()
            left = HCLRef(f"({left} {op} {right})")
        return left

    def _parse_add(self) -> Any:
        left = self._parse_mul()
        while self._peek().kind == "SYMBOL" and self._peek().value in ("+", "-"):
            op = self._consume().value
            right = self._parse_mul()
            left = HCLRef(f"({left} {op} {right})")
        return left

    def _parse_mul(self) -> Any:
        left = self._parse_unary()
        while self._peek().kind == "SYMBOL" and self._peek().value in ("*", "/", "%"):
            op = self._consume().value
            right = self._parse_unary()
            left = HCLRef(f"({left} {op} {right})")
        return left

    def _parse_unary(self) -> Any:
        if self._peek().kind == "SYMBOL" and self._peek().value in ("!", "-"):
            op = self._consume().value
            val = self._parse_unary()
            if op == "-" and isinstance(val, (int, float)):
                return -val
            return HCLRef(f"{op}{val}")
        return self._parse_postfix()

    def _parse_postfix(self) -> Any:
        val = self._parse_primary()
        while True:
            tok = self._peek()
            if tok.kind == "SYMBOL" and tok.value == ".":
                self._consume()
                attr_tok = self._peek()
                if attr_tok.kind in ("IDENT", "NUMBER") or (attr_tok.kind == "SYMBOL" and attr_tok.value == "*"):
                    attr = self._consume().value
                else:
                    raise HCLParseError(f"{self.filename}:{attr_tok.line}:{attr_tok.col}: unexpected token after '.'")
                val = HCLRef(f"{val.expr if isinstance(val, HCLRef) else val}.{attr}")
            elif tok.kind == "SYMBOL" and tok.value == "[":
                self._consume()
                if self._peek().kind == "SYMBOL" and self._peek().value == "*":
                    self._consume()
                    idx_repr = "*"
                else:
                    idx_repr = repr(self._parse_expr())
                end_tok = self._peek()
                if end_tok.kind != "SYMBOL" or end_tok.value != "]":
                    raise HCLParseError(f"{self.filename}:{end_tok.line}:{end_tok.col}: expected ']'")
                self._consume()
                val = HCLRef(f"{val.expr if isinstance(val, HCLRef) else val}[{idx_repr}]")
            else:
                return val

    def _parse_primary(self) -> Any:
        tok = self._peek()
        if tok.kind == "STRING":
            self._consume()
            return tok.value
        if tok.kind == "NUMBER":
            self._consume()
            return float(tok.value) if "." in tok.value else int(tok.value)
        if tok.kind == "IDENT":
            self._consume()
            if tok.value == "true":
                return True
            if tok.value == "false":
                return False
            if tok.value == "null":
                return None
            if self._peek().kind == "SYMBOL" and self._peek().value == "(":
                self._consume()
                args: list[Any] = []
                while True:
                    self._skip_newlines()
                    if self._peek().kind == "SYMBOL" and self._peek().value == ")":
                        self._consume()
                        return {"call": tok.value, "args": args}
                    args.append(self._parse_expr())
                    if self._peek().kind == "SYMBOL" and self._peek().value == "...":
                        self._consume()
                    self._skip_newlines()
                    if self._peek().kind == "SYMBOL" and self._peek().value == ",":
                        self._consume()
                    elif self._peek().kind == "SYMBOL" and self._peek().value == ")":
                        continue
                    elif self._peek().kind == "EOF":
                        raise HCLParseError(f"{self.filename}:{tok.line}: unclosed call to {tok.value}")
            return HCLRef(tok.value)
        if tok.kind == "SYMBOL" and tok.value == "[":
            return self._parse_list()
        if tok.kind == "SYMBOL" and tok.value == "{":
            return self._parse_map()
        if tok.kind == "SYMBOL" and tok.value == "(":
            self._consume()
            inner = self._parse_expr()
            end_tok = self._peek()
            if end_tok.kind != "SYMBOL" or end_tok.value != ")":
                raise HCLParseError(f"{self.filename}:{end_tok.line}:{end_tok.col}: expected ')'")
            self._consume()
            return inner
        raise HCLParseError(f"{self.filename}:{tok.line}:{tok.col}: unexpected token {tok.value!r}")

    def _parse_list(self) -> Any:
        open_tok = self._consume()
        self._skip_newlines()
        if self._peek().kind == "IDENT" and self._peek().value == "for":
            return self._parse_for_expr(end_symbol="]", start_line=open_tok.line)
        items: list[Any] = []
        while True:
            self._skip_newlines()
            if self._peek().kind == "SYMBOL" and self._peek().value == "]":
                self._consume()
                return items
            if self._peek().kind == "EOF":
                raise HCLParseError(f"{self.filename}:{open_tok.line}: unclosed '['")
            items.append(self._parse_expr())
            self._skip_newlines()
            if self._peek().kind == "SYMBOL" and self._peek().value == ",":
                self._consume()

    def _parse_map(self) -> Any:
        open_tok = self._consume()
        self._skip_newlines()
        if self._peek().kind == "IDENT" and self._peek().value == "for":
            return self._parse_for_expr(end_symbol="}", start_line=open_tok.line)
        result: dict[str, Any] = {}
        while True:
            self._skip_newlines()
            if self._peek().kind == "SYMBOL" and self._peek().value == "}":
                self._consume()
                return result
            if self._peek().kind == "EOF":
                raise HCLParseError(f"{self.filename}:{open_tok.line}: unclosed '{{'")
            key_tok = self._peek()
            if key_tok.kind in ("IDENT", "STRING"):
                key = self._consume().value
            else:
                key = str(self._parse_expr())
            sep = self._peek()
            if sep.kind != "SYMBOL" or sep.value not in ("=", ":"):
                raise HCLParseError(f"{self.filename}:{sep.line}:{sep.col}: expected '=' or ':' in map literal")
            self._consume()
            result[key] = self._parse_expr()
            self._skip_newlines()
            if self._peek().kind == "SYMBOL" and self._peek().value == ",":
                self._consume()

    def _parse_for_expr(self, end_symbol: str, start_line: int) -> HCLRef:
        depth = 1
        parts: list[str] = ["for"]
        self._consume()  # for
        open_sym = "[" if end_symbol == "]" else "{"
        while self.idx < len(self.tokens) - 1 and depth > 0:
            t = self._consume()
            if t.kind == "SYMBOL" and t.value == open_sym:
                depth += 1
            elif t.kind == "SYMBOL" and t.value == end_symbol:
                depth -= 1
                if depth == 0:
                    break
            parts.append(t.value)
        if depth != 0:
            raise HCLParseError(f"{self.filename}:{start_line}: unterminated for-expression")
        return HCLRef(" ".join(parts))


def parse_hcl_file(path: Path) -> dict[str, Any]:
    text = path.read_text(encoding="utf-8")
    tokens = _HCLLexer(text, str(path)).tokenize()
    parsed = _HCLParser(tokens, str(path)).parse_file()
    # Optional cross-check with python-hcl2 if installed in environment
    try:
        import hcl2  # type: ignore

        with path.open("r", encoding="utf-8") as handle:
            hcl2.load(handle)
    except ImportError:
        pass
    return parsed


def _blocks_by_kind(blocks: list[HCLBlock], kind: str, rtype: str | None = None) -> list[HCLBlock]:
    out: list[HCLBlock] = []
    for b in blocks:
        if b.kind == kind and (rtype is None or (b.labels and b.labels[0] == rtype)):
            out.append(b)
    return out


def _subblocks(block: HCLBlock, kind: str) -> list[HCLBlock]:
    return [b for b in block.blocks if b.kind == kind]


def _flatten_strings(val: Any) -> list[str]:
    if isinstance(val, str):
        return [val]
    if isinstance(val, HCLRef):
        return [val.expr]
    if isinstance(val, list):
        out: list[str] = []
        for item in val:
            out.extend(_flatten_strings(item))
        return out
    if isinstance(val, dict):
        out = []
        for v in val.values():
            out.extend(_flatten_strings(v))
        return out
    return []


def _resolve_value(val: Any, mod_locals: dict[str, Any], _seen: frozenset[str] = frozenset()) -> Any:
    """Resolve local.<name> references and ${local.<name>} interpolations within a module."""
    if isinstance(val, HCLRef):
        m = re.fullmatch(r"local\.([A-Za-z0-9_-]+)", val.expr.strip())
        if m:
            name = m.group(1)
            if name in mod_locals and name not in _seen:
                return _resolve_value(mod_locals[name], mod_locals, _seen | {name})
        return val
    if isinstance(val, str):
        def _sub(match: re.Match[str]) -> str:
            name = match.group(1)
            if name in mod_locals and name not in _seen:
                resolved = _resolve_value(mod_locals[name], mod_locals, _seen | {name})
                if isinstance(resolved, (str, int, float, bool)):
                    return str(resolved)
            return match.group(0)

        return re.sub(r"\$\{local\.([A-Za-z0-9_-]+)\}", _sub, val)
    if isinstance(val, list):
        return [_resolve_value(item, mod_locals, _seen) for item in val]
    if isinstance(val, dict):
        if "call" in val and "args" in val and isinstance(val["args"], list):
            return {**val, "args": [_resolve_value(a, mod_locals, _seen) for a in val["args"]]}
        return {k: _resolve_value(v, mod_locals, _seen) for k, v in val.items()}
    return val


def _extract_policy_doc_refs(val: Any, mod_locals: dict[str, Any]) -> set[str]:
    resolved = _resolve_value(val, mod_locals)
    refs: set[str] = set()
    for s in _flatten_strings(resolved):
        for m in re.finditer(r"\bdata\.aws_iam_policy_document\.([A-Za-z0-9_-]+)\b", s):
            refs.add(m.group(1))
    return refs


def _extract_json_policy_dict(val: Any, mod_locals: dict[str, Any]) -> dict[str, Any] | None:
    resolved = _resolve_value(val, mod_locals)
    if isinstance(resolved, dict) and resolved.get("call") == "jsonencode" and len(resolved.get("args", [])) == 1:
        arg = resolved["args"][0]
        if isinstance(arg, dict):
            return arg
    if isinstance(resolved, str) and resolved.lstrip().startswith("{"):
        text = resolved.strip()
        for candidate in (text, re.sub(r",(\s*[}\]])", r"\1", text)):
            try:
                parsed = json.loads(candidate)
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                continue
    return None


def _scan_credentials(
    obj: Any,
    source_file: str,
    line: int,
    sensitive_keys: set[str],
    findings: list[str],
) -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str) and k.lower() in sensitive_keys and isinstance(v, str):
                if not re.fullmatch(r"(?:\$\{[^}]+\})+", v.strip()):
                    findings.append(f"{source_file}:{line}: hardcoded credential literal in {k!r}")
            _scan_credentials(v, source_file, line, sensitive_keys, findings)
    elif isinstance(obj, list):
        for item in obj:
            _scan_credentials(item, source_file, line, sensitive_keys, findings)
    elif isinstance(obj, (str, HCLRef)):
        s = obj.expr if isinstance(obj, HCLRef) else obj
        if re.search(r"AKIA[0-9A-Z]{16}", s):
            findings.append(f"{source_file}:{line}: hardcoded AWS access key pattern")


def _scan_block_credentials(
    blk: HCLBlock,
    sensitive_keys: set[str],
    findings: list[str],
) -> None:
    for k, v in blk.attributes.items():
        if k.lower() in sensitive_keys and isinstance(v, str):
            if not re.fullmatch(r"(?:\$\{[^}]+\})+", v.strip()):
                findings.append(f"{blk.source_file}:{blk.line}: hardcoded credential literal in {k!r}")
        _scan_credentials(v, blk.source_file, blk.line, sensitive_keys, findings)
    for sub in blk.blocks:
        _scan_block_credentials(sub, sensitive_keys, findings)


def _as_str_list(val: Any) -> list[str]:
    if val is None:
        return []
    if isinstance(val, (str, HCLRef)):
        return [val.expr if isinstance(val, HCLRef) else val]
    if isinstance(val, list):
        return _flatten_strings(val)
    return _flatten_strings(val)


def _is_concrete_vpce_value(val: Any) -> bool:
    if isinstance(val, HCLRef):
        expr = val.expr.strip()
        return bool(expr) and "*" not in expr and "?" not in expr
    if isinstance(val, str):
        s = val.strip()
        if not s or "*" in s or "?" in s:
            return False
        if re.fullmatch(r"(?:\$\{[^}]+\})+", s):
            return True
        return bool(re.fullmatch(r"vpce-[A-Za-z0-9-]+", s))
    return False


_ALLOWED_VPCE_OPERATORS = {"stringequals", "arnequals", "stringequalsifexists"}


def _is_forbidden_action_wildcard(action: str, *, is_kms_key_policy: bool, only_kms_actions: bool) -> bool:
    if "*" not in action and "?" not in action:
        return False
    low = action.strip().lower()
    if low in ("*", "*:*") or low.endswith(":*"):
        return True
    if low == "kms:generatedatakey*":
        return False
    if is_kms_key_policy and only_kms_actions and low.startswith("kms:") and "?" not in low and low != "kms:*":
        return False
    return True


def _is_forbidden_resource_wildcard(resource: str, *, is_kms_key_policy: bool, only_kms_actions: bool) -> bool:
    r = resource.strip()
    if not r:
        return False
    if r == "*":
        return not (is_kms_key_policy and only_kms_actions)
    if "?" in r:
        return True
    if r.lower().startswith("arn:"):
        parts = r.split(":", 5)
        if len(parts) == 6:
            _arn, _part, svc, _reg, _acct, res_part = parts
            if "*" in svc or "?" in svc:
                return True
            if res_part in ("*", "*/*"):
                return True
            if svc.lower() == "s3" and res_part.startswith("*"):
                return True
    return False


def _check_iam_statement(
    *,
    source_file: str,
    line: int,
    policy_name: str,
    effect: str,
    actions: list[str],
    resources: list[str],
    not_actions: list[str] | None = None,
    not_resources: list[str] | None = None,
    principals: list[tuple[str, list[str]]],
    condition_vars: set[str],
    conditions: list[tuple[str, str, list[Any]]] | None = None,
    is_kms_key_policy: bool,
    is_s3_bucket_policy: bool,
    is_vpce_policy: bool,
    findings: list[str],
) -> None:
    if effect.lower() != "allow":
        return

    if not_actions:
        findings.append(f"{source_file}:{line}: forbidden NotAction {not_actions} in Allow statement {policy_name}")
    if not_resources:
        findings.append(f"{source_file}:{line}: forbidden NotResource {not_resources} in Allow statement {policy_name}")

    only_kms_actions = bool(actions) and all(a.lower().startswith("kms:") for a in actions)
    if any(_is_forbidden_action_wildcard(a, is_kms_key_policy=is_kms_key_policy, only_kms_actions=only_kms_actions) for a in actions):
        findings.append(f"{source_file}:{line}: forbidden wildcard action {actions} in {policy_name}")

    if any(_is_forbidden_resource_wildcard(r, is_kms_key_policy=is_kms_key_policy, only_kms_actions=only_kms_actions) for r in resources):
        findings.append(f"{source_file}:{line}: wildcard '*' resource in Allow statement {policy_name}")

    has_bedrock_invoke = any(
        a.lower().startswith("bedrock:invokemodel") or a.lower() == "bedrock:*" for a in actions
    )
    if has_bedrock_invoke:
        if not resources or any("*" in r for r in resources):
            findings.append(
                f"{source_file}:{line}: Bedrock InvokeModel Allow must target concrete approved model IDs without wildcards, not {resources} in {policy_name}"
            )
        if not is_vpce_policy:
            cond_list = conditions or []
            vpce_ok = any(
                var.lower() == "aws:sourcevpce"
                and op.lower() in _ALLOWED_VPCE_OPERATORS
                and bool(vals)
                and all(_is_concrete_vpce_value(v) for v in vals)
                for op, var, vals in cond_list
            )
            if not vpce_ok:
                findings.append(
                    f"{source_file}:{line}: Bedrock InvokeModel Allow missing valid positive equality aws:SourceVpce condition with concrete vpce-* value in {policy_name}"
                )

    for ptype, pids in principals:
        if (ptype == "*" or "*" in pids) and not condition_vars:
            findings.append(f"{source_file}:{line}: unconditioned '*' principal in Allow {policy_name}")
        if is_s3_bucket_policy and (ptype == "*" or "*" in pids):
            findings.append(f"{source_file}:{line}: wildcard principal in S3 Allow {policy_name}")


def _check_json_policy_dict(
    policy_dict: dict[str, Any],
    *,
    source_file: str,
    line: int,
    policy_name: str,
    is_kms_key_policy: bool,
    is_s3_bucket_policy: bool,
    is_vpce_policy: bool,
    findings: list[str],
) -> None:
    raw_stmts = policy_dict.get("Statement", policy_dict.get("statement", []))
    if isinstance(raw_stmts, dict):
        stmts = [raw_stmts]
    elif isinstance(raw_stmts, list):
        stmts = [s for s in raw_stmts if isinstance(s, dict)]
    else:
        return

    for stmt in stmts:
        effect = str(stmt.get("Effect", stmt.get("effect", "Allow")))
        actions = _as_str_list(stmt.get("Action", stmt.get("action", [])))
        resources = _as_str_list(stmt.get("Resource", stmt.get("resource", [])))
        not_actions = _as_str_list(stmt.get("NotAction", stmt.get("not_action", [])))
        not_resources = _as_str_list(stmt.get("NotResource", stmt.get("not_resource", [])))

        principals: list[tuple[str, list[str]]] = []
        raw_principal = stmt.get("Principal", stmt.get("principal"))
        if raw_principal == "*":
            principals.append(("*", ["*"]))
        elif isinstance(raw_principal, dict):
            for ptype, pvals in raw_principal.items():
                principals.append((str(ptype), _as_str_list(pvals)))

        condition_vars: set[str] = set()
        conditions: list[tuple[str, str, list[Any]]] = []
        raw_cond = stmt.get("Condition", stmt.get("condition"))
        if isinstance(raw_cond, dict):
            for op, op_map in raw_cond.items():
                if isinstance(op_map, dict):
                    for k, v in op_map.items():
                        k_str = str(k)
                        condition_vars.add(k_str)
                        vals_list = v if isinstance(v, list) else ([v] if v is not None else [])
                        conditions.append((str(op), k_str, vals_list))

        _check_iam_statement(
            source_file=source_file,
            line=line,
            policy_name=policy_name,
            effect=effect,
            actions=actions,
            resources=resources,
            not_actions=not_actions,
            not_resources=not_resources,
            principals=principals,
            condition_vars=condition_vars,
            conditions=conditions,
            is_kms_key_policy=is_kms_key_policy,
            is_s3_bucket_policy=is_s3_bucket_policy,
            is_vpce_policy=is_vpce_policy,
            findings=findings,
        )


def check_infra_policies(infra_dir: Path) -> list[str]:
    """Run deterministic WP-52 security & architectural policy checks across infra/."""
    findings: list[str] = []
    tf_files = sorted(infra_dir.rglob("*.tf"))
    tfvars_files = sorted(infra_dir.rglob("*.tfvars"))
    if not tf_files:
        return [f"No .tf files found under {infra_dir}"]

    parsed_files: dict[Path, dict[str, Any]] = {}
    all_blocks: list[HCLBlock] = []

    for path in tf_files + tfvars_files:
        try:
            parsed = parse_hcl_file(path)
            parsed_files[path] = parsed
            all_blocks.extend(parsed["blocks"])
        except HCLParseError as exc:
            findings.append(f"HCL parse error: {exc}")

    if findings:
        return findings

    locals_by_dir: dict[Path, dict[str, Any]] = defaultdict(dict)
    for blk in _blocks_by_kind(all_blocks, "locals"):
        locals_by_dir[Path(blk.source_file).parent].update(blk.attributes)

    # 1. Zero static access keys or hardcoded credentials (recursively across locals, blocks, nested maps)
    for res in _blocks_by_kind(all_blocks, "resource", "aws_iam_access_key"):
        findings.append(f"{res.source_file}:{res.line}: static aws_iam_access_key is forbidden")

    sensitive_keys = {"password", "master_password", "secret_key", "access_key", "aws_secret_access_key"}
    for path, parsed in parsed_files.items():
        _scan_credentials(parsed["attributes"], str(path), 1, sensitive_keys, findings)
        for blk in parsed["blocks"]:
            _scan_block_credentials(blk, sensitive_keys, findings)

    # 2. KMS CMKs: all 9 stores + enable_key_rotation = true + multi_region = false + least-privilege key policy
    kms_keys = _blocks_by_kind(all_blocks, "resource", "aws_kms_key")
    if not kms_keys:
        findings.append("No aws_kms_key resources found")
    kms_key_policy_docs: set[tuple[Path, str]] = set()
    for kblk in kms_keys:
        mod_dir = Path(kblk.source_file).parent
        if kblk.attributes.get("enable_key_rotation") is not True:
            findings.append(f"{kblk.source_file}:{kblk.line}: KMS key missing enable_key_rotation = true")
        if kblk.attributes.get("multi_region") is not False:
            findings.append(f"{kblk.source_file}:{kblk.line}: KMS key should set multi_region = false")
        del_win = kblk.attributes.get("deletion_window_in_days", 30)
        if isinstance(del_win, (int, float)) and int(del_win) < 7:
            findings.append(f"{kblk.source_file}:{kblk.line}: KMS deletion_window_in_days < 7")
        if "policy" not in kblk.attributes:
            findings.append(f"{kblk.source_file}:{kblk.line}: KMS key missing explicit policy")
        else:
            for ref in _extract_policy_doc_refs(kblk.attributes["policy"], locals_by_dir[mod_dir]):
                kms_key_policy_docs.add((mod_dir, ref))

    kms_main = infra_dir / "modules" / "platform" / "kms" / "main.tf"
    if kms_main in parsed_files:
        locals_blocks = _blocks_by_kind(parsed_files[kms_main]["blocks"], "locals")
        stores_map = locals_blocks[0].attributes.get("stores", {}) if locals_blocks else {}
        expected_stores = {
            "neptune", "msk", "aurora", "archive_s3_iceberg", "opensearch",
            "cloudwatch_logs", "eks_secrets", "glue_catalog", "secrets_manager",
        }
        missing_stores = expected_stores - set(stores_map.keys())
        if missing_stores:
            findings.append(f"kms/main.tf missing CMK definitions for: {sorted(missing_stores)}")

    s3_bucket_policy_docs: set[tuple[Path, str]] = set()
    for s3p in _blocks_by_kind(all_blocks, "resource", "aws_s3_bucket_policy"):
        mod_dir = Path(s3p.source_file).parent
        if "policy" in s3p.attributes:
            for ref in _extract_policy_doc_refs(s3p.attributes["policy"], locals_by_dir[mod_dir]):
                s3_bucket_policy_docs.add((mod_dir, ref))

    vpce_policy_docs: set[tuple[Path, str]] = set()
    for vpce in _blocks_by_kind(all_blocks, "resource", "aws_vpc_endpoint"):
        mod_dir = Path(vpce.source_file).parent
        if "policy" in vpce.attributes:
            for ref in _extract_policy_doc_refs(vpce.attributes["policy"], locals_by_dir[mod_dir]):
                vpce_policy_docs.add((mod_dir, ref))

    non_kms_policy_docs: set[tuple[Path, str]] = set(s3_bucket_policy_docs | vpce_policy_docs)
    for res_type in ("aws_iam_role_policy", "aws_iam_policy", "aws_iam_user_policy", "aws_iam_group_policy"):
        for blk in _blocks_by_kind(all_blocks, "resource", res_type):
            if "policy" in blk.attributes:
                mod_dir = Path(blk.source_file).parent
                for ref in _extract_policy_doc_refs(blk.attributes["policy"], locals_by_dir[mod_dir]):
                    non_kms_policy_docs.add((mod_dir, ref))
    for role_blk in _blocks_by_kind(all_blocks, "resource", "aws_iam_role"):
        mod_dir = Path(role_blk.source_file).parent
        mod_locals = locals_by_dir[mod_dir]
        inline_blocks = _subblocks(role_blk, "inline_policy") + [
            sub
            for dyn in _subblocks(role_blk, "dynamic")
            if dyn.labels == ["inline_policy"]
            for sub in _subblocks(dyn, "content")
        ]
        for inline in inline_blocks:
            if "policy" in inline.attributes:
                for ref in _extract_policy_doc_refs(inline.attributes["policy"], mod_locals):
                    non_kms_policy_docs.add((mod_dir, ref))

    # 3. IAM policy documents + inline jsonencode/heredoc JSON policies
    for doc in _blocks_by_kind(all_blocks, "data", "aws_iam_policy_document"):
        mod_dir = Path(doc.source_file).parent
        mod_locals = locals_by_dir[mod_dir]
        doc_label = doc.labels[1] if len(doc.labels) > 1 else ""
        is_kms_key_policy = (mod_dir, doc_label) in kms_key_policy_docs and (mod_dir, doc_label) not in non_kms_policy_docs
        is_s3_bucket_policy = (mod_dir, doc_label) in s3_bucket_policy_docs
        is_vpce_policy = (mod_dir, doc_label) in vpce_policy_docs
        stmts = _subblocks(doc, "statement") + [
            sub for dyn in _subblocks(doc, "dynamic") if dyn.labels == ["statement"] for sub in _subblocks(dyn, "content")
        ]
        for stmt in stmts:
            effect = str(_resolve_value(stmt.attributes.get("effect", "Allow"), mod_locals))
            actions = _flatten_strings(_resolve_value(stmt.attributes.get("actions", []), mod_locals))
            resources = _flatten_strings(_resolve_value(stmt.attributes.get("resources", []), mod_locals))
            not_actions = _flatten_strings(_resolve_value(stmt.attributes.get("not_actions", []), mod_locals))
            not_resources = _flatten_strings(_resolve_value(stmt.attributes.get("not_resources", []), mod_locals))
            principals = [
                (
                    str(_resolve_value(p.attributes.get("type", ""), mod_locals)),
                    _flatten_strings(_resolve_value(p.attributes.get("identifiers", []), mod_locals)),
                )
                for p in _subblocks(stmt, "principals")
            ]
            cond_blocks = _subblocks(stmt, "condition") + [
                sub
                for dyn in _subblocks(stmt, "dynamic")
                if dyn.labels == ["condition"]
                for sub in _subblocks(dyn, "content")
            ]
            conditions: list[tuple[str, str, list[Any]]] = []
            for c in cond_blocks:
                if c.attributes.get("variable") is None:
                    continue
                test = str(_resolve_value(c.attributes.get("test", ""), mod_locals))
                var = str(_resolve_value(c.attributes.get("variable", ""), mod_locals))
                raw_vals = _resolve_value(c.attributes.get("values", []), mod_locals)
                vals_list = raw_vals if isinstance(raw_vals, list) else ([raw_vals] if raw_vals is not None else [])
                conditions.append((test, var, vals_list))
            condition_vars = {var for _, var, _ in conditions}
            _check_iam_statement(
                source_file=doc.source_file,
                line=stmt.line,
                policy_name=doc_label,
                effect=effect,
                actions=actions,
                resources=resources,
                not_actions=not_actions,
                not_resources=not_resources,
                principals=principals,
                condition_vars=condition_vars,
                conditions=conditions,
                is_kms_key_policy=is_kms_key_policy,
                is_s3_bucket_policy=is_s3_bucket_policy,
                is_vpce_policy=is_vpce_policy,
                findings=findings,
            )

    for res_type in (
        "aws_iam_role_policy",
        "aws_iam_policy",
        "aws_iam_user_policy",
        "aws_iam_group_policy",
        "aws_s3_bucket_policy",
        "aws_vpc_endpoint",
        "aws_kms_key",
    ):
        for blk in _blocks_by_kind(all_blocks, "resource", res_type):
            if "policy" not in blk.attributes:
                continue
            mod_dir = Path(blk.source_file).parent
            policy_dict = _extract_json_policy_dict(blk.attributes["policy"], locals_by_dir[mod_dir])
            if policy_dict is None:
                continue
            res_label = blk.labels[1] if len(blk.labels) > 1 else res_type
            _check_json_policy_dict(
                policy_dict,
                source_file=blk.source_file,
                line=blk.line,
                policy_name=f"{res_type}.{res_label}",
                is_kms_key_policy=(res_type == "aws_kms_key"),
                is_s3_bucket_policy=(res_type == "aws_s3_bucket_policy"),
                is_vpce_policy=(res_type == "aws_vpc_endpoint"),
                findings=findings,
            )

    for role_blk in _blocks_by_kind(all_blocks, "resource", "aws_iam_role"):
        mod_dir = Path(role_blk.source_file).parent
        mod_locals = locals_by_dir[mod_dir]
        role_label = role_blk.labels[1] if len(role_blk.labels) > 1 else "aws_iam_role"
        inline_blocks = _subblocks(role_blk, "inline_policy") + [
            sub
            for dyn in _subblocks(role_blk, "dynamic")
            if dyn.labels == ["inline_policy"]
            for sub in _subblocks(dyn, "content")
        ]
        for inline in inline_blocks:
            if "policy" not in inline.attributes:
                continue
            policy_dict = _extract_json_policy_dict(inline.attributes["policy"], mod_locals)
            if policy_dict is None:
                continue
            inline_name = str(_resolve_value(inline.attributes.get("name", "inline_policy"), mod_locals))
            _check_json_policy_dict(
                policy_dict,
                source_file=inline.source_file,
                line=inline.line,
                policy_name=f"aws_iam_role.{role_label}.inline_policy.{inline_name}",
                is_kms_key_policy=False,
                is_s3_bucket_policy=False,
                is_vpce_policy=False,
                findings=findings,
            )

    # 4. VPC & Security Groups: zero 0.0.0.0/0 ingress, descriptions on every SG/rule, private subnets, flow logs
    for subnet in _blocks_by_kind(all_blocks, "resource", "aws_subnet"):
        if subnet.attributes.get("map_public_ip_on_launch") is not False:
            findings.append(f"{subnet.source_file}:{subnet.line}: subnet must set map_public_ip_on_launch = false")

    for vpc in _blocks_by_kind(all_blocks, "resource", "aws_vpc"):
        if vpc.attributes.get("enable_dns_support") is not True or vpc.attributes.get("enable_dns_hostnames") is not True:
            findings.append(f"{vpc.source_file}:{vpc.line}: VPC must enable DNS support and hostnames")
    if not _blocks_by_kind(all_blocks, "resource", "aws_default_security_group"):
        findings.append("Missing aws_default_security_group lockdown")
    if not _blocks_by_kind(all_blocks, "resource", "aws_flow_log"):
        findings.append("Missing aws_flow_log")

    for sg in _blocks_by_kind(all_blocks, "resource", "aws_security_group"):
        mod_locals = locals_by_dir[Path(sg.source_file).parent]
        if not str(sg.attributes.get("description", "")).strip():
            findings.append(f"{sg.source_file}:{sg.line}: security group missing description")
        for ing in _subblocks(sg, "ingress"):
            cidrs = _flatten_strings(_resolve_value(ing.attributes.get("cidr_blocks", []), mod_locals))
            cidrs6 = _flatten_strings(_resolve_value(ing.attributes.get("ipv6_cidr_blocks", []), mod_locals))
            if "0.0.0.0/0" in cidrs or "::/0" in cidrs or "::/0" in cidrs6:
                findings.append(f"{sg.source_file}:{ing.line}: inline SG ingress allows 0.0.0.0/0")

    for rule in _blocks_by_kind(all_blocks, "resource", "aws_security_group_rule"):
        mod_locals = locals_by_dir[Path(rule.source_file).parent]
        if not str(rule.attributes.get("description", "")).strip():
            findings.append(f"{rule.source_file}:{rule.line}: security group rule missing description")
        if _resolve_value(rule.attributes.get("type"), mod_locals) == "ingress":
            cidrs = _flatten_strings(_resolve_value(rule.attributes.get("cidr_blocks", []), mod_locals))
            cidrs6 = _flatten_strings(_resolve_value(rule.attributes.get("ipv6_cidr_blocks", []), mod_locals))
            if "0.0.0.0/0" in cidrs or "::/0" in cidrs or "::/0" in cidrs6:
                findings.append(f"{rule.source_file}:{rule.line}: legacy aws_security_group_rule ingress allows 0.0.0.0/0")

    for rule in _blocks_by_kind(all_blocks, "resource", "aws_vpc_security_group_ingress_rule"):
        mod_locals = locals_by_dir[Path(rule.source_file).parent]
        if not str(rule.attributes.get("description", "")).strip():
            findings.append(f"{rule.source_file}:{rule.line}: ingress rule missing description")
        if (
            _resolve_value(rule.attributes.get("cidr_ipv4"), mod_locals) == "0.0.0.0/0"
            or _resolve_value(rule.attributes.get("cidr_ipv6"), mod_locals) == "::/0"
        ):
            findings.append(f"{rule.source_file}:{rule.line}: ingress rule allows public 0.0.0.0/0")

    for rule in _blocks_by_kind(all_blocks, "resource", "aws_vpc_security_group_egress_rule"):
        if not str(rule.attributes.get("description", "")).strip():
            findings.append(f"{rule.source_file}:{rule.line}: egress rule missing description")

    # 5. CloudWatch Log Groups: KMS + >= 365d retention
    for lg in _blocks_by_kind(all_blocks, "resource", "aws_cloudwatch_log_group"):
        if "kms_key_id" not in lg.attributes:
            findings.append(f"{lg.source_file}:{lg.line}: CloudWatch log group missing kms_key_id")
        if int(lg.attributes.get("retention_in_days", 0)) < 365:
            findings.append(f"{lg.source_file}:{lg.line}: CloudWatch log group retention < 365 days")

    # 6. Neptune: encrypted, KMS, IAM auth, audit logs, SSL param, private instances
    for nep in _blocks_by_kind(all_blocks, "resource", "aws_neptune_cluster"):
        if nep.attributes.get("storage_encrypted") is not True or "kms_key_arn" not in nep.attributes:
            findings.append(f"{nep.source_file}:{nep.line}: Neptune cluster missing KMS encryption")
        if nep.attributes.get("iam_database_authentication_enabled") is not True:
            findings.append(f"{nep.source_file}:{nep.line}: Neptune missing IAM auth")
        if nep.attributes.get("deletion_protection") is not True:
            findings.append(f"{nep.source_file}:{nep.line}: Neptune missing deletion_protection")
        if "audit" not in _flatten_strings(nep.attributes.get("enable_cloudwatch_logs_exports", [])):
            findings.append(f"{nep.source_file}:{nep.line}: Neptune missing audit log export")
    for ni in _blocks_by_kind(all_blocks, "resource", "aws_neptune_cluster_instance"):
        if ni.attributes.get("publicly_accessible") is not False:
            findings.append(f"{ni.source_file}:{ni.line}: Neptune instance must not be publicly_accessible")

    # 7. MSK: KMS at rest, TLS client_broker & in_cluster, SASL/IAM
    for msk in _blocks_by_kind(all_blocks, "resource", "aws_msk_cluster"):
        enc_blocks = _subblocks(msk, "encryption_info")
        if not enc_blocks or "encryption_at_rest_kms_key_arn" not in enc_blocks[0].attributes:
            findings.append(f"{msk.source_file}:{msk.line}: MSK missing KMS encryption at rest")
        else:
            transit = _subblocks(enc_blocks[0], "encryption_in_transit")
            if not transit or transit[0].attributes.get("client_broker") != "TLS" or transit[0].attributes.get("in_cluster") is not True:
                findings.append(f"{msk.source_file}:{msk.line}: MSK must enforce TLS client_broker and in_cluster")
        auth = _subblocks(msk, "client_authentication")
        sasl = _subblocks(auth[0], "sasl") if auth else []
        if not sasl or sasl[0].attributes.get("iam") is not True:
            findings.append(f"{msk.source_file}:{msk.line}: MSK must enforce SASL/IAM auth")

    # 8. Aurora: encrypted, KMS, IAM auth, manage_master_user_password, PI KMS, non-public
    for rds in _blocks_by_kind(all_blocks, "resource", "aws_rds_cluster"):
        if rds.attributes.get("storage_encrypted") is not True or "kms_key_id" not in rds.attributes:
            findings.append(f"{rds.source_file}:{rds.line}: Aurora cluster missing KMS encryption")
        if rds.attributes.get("iam_database_authentication_enabled") is not True:
            findings.append(f"{rds.source_file}:{rds.line}: Aurora missing IAM DB auth")
        if rds.attributes.get("manage_master_user_password") is not True or "master_user_secret_kms_key_id" not in rds.attributes:
            findings.append(f"{rds.source_file}:{rds.line}: Aurora must use KMS-encrypted managed master secret")
        if rds.attributes.get("deletion_protection") is not True:
            findings.append(f"{rds.source_file}:{rds.line}: Aurora missing deletion_protection")
    for ri in _blocks_by_kind(all_blocks, "resource", "aws_rds_cluster_instance"):
        if ri.attributes.get("publicly_accessible") is not False:
            findings.append(f"{ri.source_file}:{ri.line}: Aurora instance must not be publicly_accessible")
        if ri.attributes.get("performance_insights_enabled") is not True or "performance_insights_kms_key_id" not in ri.attributes:
            findings.append(f"{ri.source_file}:{ri.line}: Aurora instance must enable KMS-encrypted Performance Insights")

    # 9. S3 + Glue + Firehose (module-scoped bucket matching)
    pabs_by_dir: dict[Path, list[HCLBlock]] = defaultdict(list)
    for b in _blocks_by_kind(all_blocks, "resource", "aws_s3_bucket_public_access_block"):
        pabs_by_dir[Path(b.source_file).parent].append(b)
    sse_by_dir: dict[Path, list[HCLBlock]] = defaultdict(list)
    for b in _blocks_by_kind(all_blocks, "resource", "aws_s3_bucket_server_side_encryption_configuration"):
        sse_by_dir[Path(b.source_file).parent].append(b)
    vers_by_dir: dict[Path, list[HCLBlock]] = defaultdict(list)
    for b in _blocks_by_kind(all_blocks, "resource", "aws_s3_bucket_versioning"):
        vers_by_dir[Path(b.source_file).parent].append(b)
    policies_by_dir: dict[Path, list[HCLBlock]] = defaultdict(list)
    for b in _blocks_by_kind(all_blocks, "resource", "aws_s3_bucket_policy"):
        policies_by_dir[Path(b.source_file).parent].append(b)

    def _matches_bucket(cfg: HCLBlock, bucket_label: str, bkt_blk: HCLBlock, mod_locals: dict[str, Any]) -> bool:
        bucket_attr = _resolve_value(cfg.attributes.get("bucket", ""), mod_locals)
        candidates = _flatten_strings(bucket_attr)
        ref_prefixes = (
            f"aws_s3_bucket.{bucket_label}.id",
            f"aws_s3_bucket.{bucket_label}.bucket",
            f"aws_s3_bucket.{bucket_label}.arn",
        )
        if any(p in c for c in candidates for p in ref_prefixes):
            return True
        static_name = _resolve_value(bkt_blk.attributes.get("bucket"), mod_locals)
        if isinstance(static_name, str) and static_name in candidates:
            return True
        return False

    for bkt in _blocks_by_kind(all_blocks, "resource", "aws_s3_bucket"):
        mod_dir = Path(bkt.source_file).parent
        mod_locals = locals_by_dir[mod_dir]
        name = bkt.labels[1] if len(bkt.labels) > 1 else ""
        pab = next((c for c in pabs_by_dir[mod_dir] if _matches_bucket(c, name, bkt, mod_locals)), None)
        if not pab or not all(
            pab.attributes.get(flag) is True
            for flag in ("block_public_acls", "block_public_policy", "ignore_public_acls", "restrict_public_buckets")
        ):
            findings.append(f"{bkt.source_file}:{bkt.line}: S3 bucket {name!r} missing complete public access block")
        sse = next((c for c in sse_by_dir[mod_dir] if _matches_bucket(c, name, bkt, mod_locals)), None)
        if not sse:
            findings.append(f"{bkt.source_file}:{bkt.line}: S3 bucket {name!r} missing KMS SSE configuration")
        ver = next((c for c in vers_by_dir[mod_dir] if _matches_bucket(c, name, bkt, mod_locals)), None)
        if not ver:
            findings.append(f"{bkt.source_file}:{bkt.line}: S3 bucket {name!r} missing versioning")
        pol = next((c for c in policies_by_dir[mod_dir] if _matches_bucket(c, name, bkt, mod_locals)), None)
        if not pol:
            findings.append(f"{bkt.source_file}:{bkt.line}: S3 bucket {name!r} missing TLS bucket policy")

    for fh in _blocks_by_kind(all_blocks, "resource", "aws_kinesis_firehose_delivery_stream"):
        sse = _subblocks(fh, "server_side_encryption")
        if not sse or sse[0].attributes.get("enabled") is not True or sse[0].attributes.get("key_type") != "CUSTOMER_MANAGED_CMK":
            findings.append(f"{fh.source_file}:{fh.line}: Firehose must use CUSTOMER_MANAGED_CMK")

    # 10. OpenSearch: KMS at rest, node-to-node, HTTPS TLS 1.2+, VPC-only, IAM FGAC
    for osd in _blocks_by_kind(all_blocks, "resource", "aws_opensearch_domain"):
        ear = _subblocks(osd, "encrypt_at_rest")
        n2n = _subblocks(osd, "node_to_node_encryption")
        deo = _subblocks(osd, "domain_endpoint_options")
        aso = _subblocks(osd, "advanced_security_options")
        if not ear or ear[0].attributes.get("enabled") is not True or "kms_key_id" not in ear[0].attributes:
            findings.append(f"{osd.source_file}:{osd.line}: OpenSearch missing KMS encrypt_at_rest")
        if not n2n or n2n[0].attributes.get("enabled") is not True:
            findings.append(f"{osd.source_file}:{osd.line}: OpenSearch missing node_to_node_encryption")
        if not deo or deo[0].attributes.get("enforce_https") is not True:
            findings.append(f"{osd.source_file}:{osd.line}: OpenSearch missing enforce_https")
        if not _subblocks(osd, "vpc_options"):
            findings.append(f"{osd.source_file}:{osd.line}: OpenSearch must be VPC-only")
        if not aso or aso[0].attributes.get("enabled") is not True or aso[0].attributes.get("internal_user_database_enabled") is not False:
            findings.append(f"{osd.source_file}:{osd.line}: OpenSearch must use IAM FGAC with internal_user_database_enabled = false")

    # 11. EKS: private endpoint only, secrets KMS encryption, 5 log types
    for eks in _blocks_by_kind(all_blocks, "resource", "aws_eks_cluster"):
        vpc_cfg = _subblocks(eks, "vpc_config")
        if not vpc_cfg or vpc_cfg[0].attributes.get("endpoint_public_access") is not False or vpc_cfg[0].attributes.get("endpoint_private_access") is not True:
            findings.append(f"{eks.source_file}:{eks.line}: EKS must be private-endpoint only")
        enc_cfg = _subblocks(eks, "encryption_config")
        if not enc_cfg or "secrets" not in _flatten_strings(enc_cfg[0].attributes.get("resources", [])):
            findings.append(f"{eks.source_file}:{eks.line}: EKS must encrypt Kubernetes secrets with KMS")
        logs = set(_flatten_strings(eks.attributes.get("enabled_cluster_log_types", [])))
        if not {"api", "audit", "authenticator", "controllerManager", "scheduler"}.issubset(logs):
            findings.append(f"{eks.source_file}:{eks.line}: EKS missing control-plane log types")

    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("infra_dir", nargs="?", type=Path, default=Path("infra"))
    args = parser.parse_args(argv)
    findings = check_infra_policies(args.infra_dir)
    if findings:
        for item in findings:
            print(f"FINDING: {item}", file=sys.stderr)
        print(f"Policy checks: {len(findings)} findings", file=sys.stderr)
        return 1
    print("Policy checks: 0 findings")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
