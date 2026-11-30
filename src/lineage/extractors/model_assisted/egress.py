"""XC-6 strict egress allow-list enforcement for model-assisted extraction (WP-29, D19)."""
from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Any, Iterable


class EgressPolicyViolation(PermissionError):
    """Raised before any model call when an egress payload or endpoint violates XC-6."""


_ALLOWED_ENDPOINT_RE = re.compile(
    r"^(?:local://bedrock-twin|https://bedrock-runtime\.(?:us|eu|ap|ca|sa|me|af|il)-(?:gov-)?(?:north|south|east|west|central|northeast|northwest|southeast|southwest)-\d+\.amazonaws\.com(?:/.*)?)$"
)

_FORBIDDEN_FILE_PATTERNS = (
    re.compile(r"(?:^|/)\.env(?:\.|$)", re.IGNORECASE),
    re.compile(
        r"\.(?:pem|key|p12|pfx|jks|keystore|tfvars(?:\.json)?|tfstate(?:\.[^/]+)?|sqlite3?|db|parquet|csv|tsv|jsonl)$",
        re.IGNORECASE,
    ),
    re.compile(r"(?:^|/)(?:secrets?|credentials?|id_rsa|id_ed25519)(?:\.|/|$)", re.IGNORECASE),
    re.compile(r"(?:^|/)\.(?:npmrc|pypirc|netrc|pgpass|htpasswd)(?:\.|$)", re.IGNORECASE),
    re.compile(r"(?:^|/)\.docker/config\.json$", re.IGNORECASE),
    re.compile(r"(?:^|/)\.aws/(?:credentials|config)$", re.IGNORECASE),
)

_ALLOWED_SCHEMA_EXTENSIONS = (".proto", ".sql", ".avsc", ".graphql", ".gql", ".yaml", ".yml", ".json")

_SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("AWS access key", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("Private key block", re.compile(r"-----BEGIN (?:(?:[A-Z0-9]+ ){1,6})?PRIVATE KEY-----")),
    ("OpenAI/API secret token", re.compile(r"\bsk-[A-Za-z0-9]{16,}\b")),
    ("GitHub personal access token", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b")),
    ("Slack token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b")),
    ("Bearer token", re.compile(r"\bBearer\s+[A-Za-z0-9._-]{16,}\b")),
    ("Credentialed URI", re.compile(r"\b(?:https?|postgres(?:ql)?|mysql|redis|amqp|mongodb)://[^/\s:@]+:[^/\s:@]+@")),
    ("JWT token", re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")),
    (
        "Credential assignment (quoted)",
        re.compile(
            r"(?i)\b(?:aws_secret_access_key|api_key|api_secret|client_secret|secret_key|access_token|auth_token|bearer_token|jwt_secret|private_key|db_password|password|passwd|secret|token)[\"']?\s*[:=]\s*[\"'][^\"'\n]{4,}[\"']"
        ),
    ),
    (
        "Credential assignment (unquoted)",
        re.compile(
            r"(?i)\b(?:aws_secret_access_key|api_key|api_secret|client_secret|secret_key|access_token|auth_token|bearer_token|jwt_secret|private_key|db_password|password|passwd|secret|token)\s*[:=]\s*(?!(?:none|null|nil|true|false|undefined|empty)\b)[A-Za-z0-9_!@#$%^&*+=~/-]{4,}(?=$|[\s,;\"')])"
        ),
    ),
)

_RUNTIME_ROW_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "Runtime row payload",
        re.compile(
            r"(?i)[\"']?(?:credit_card|credit_card_number|card_number|cvv|ssn)[\"']?\s*(?::|=>|=)\s*(?:[\"'][0-9][0-9 -]{1,22}[0-9][\"']|[0-9]{3,20}\b)"
        ),
    ),
    (
        "Runtime email PII payload",
        re.compile(
            r"(?i)[\"']?(?:user_email|customer_email|personal_email|email_address|email)[\"']?\s*(?::|=>|=)\s*[\"']?[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}[\"']?"
        ),
    ),
    (
        "Generic runtime rows payload",
        re.compile(
            r"(?i)[\"'](?:rows?|records?|sample_rows?|runtime_rows?|db_rows?|data_rows?|table_rows?|span_payloads?)[\"']\s*(?::|=>)\s*[\[{]"
        ),
    ),
    (
        "YAML runtime rows payload",
        re.compile(
            r"(?im)^[ \t]*(?:rows?|records?|sample_rows?|runtime_rows?|db_rows?|data_rows?|table_rows?|span_payloads?|data)[ \t]*:[ \t]*(?:#[^\n]*)?\n[ \t]*(?:-\s+|\w+\s*:)"
        ),
    ),
    ("Runtime trace payload", re.compile(r"(?i)\b(?:resourceSpans|resourceMetrics|spanId|traceId)\b")),
    (
        "Runtime SSN literal",
        re.compile(r"\b(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}\b"),
    ),
)

_UNQUOTED_ROWS_OPEN_RE = re.compile(
    r"(?im)(?:^[ \t]*|[{,]\s*)(?:rows?|records?|sample_rows?|runtime_rows?|db_rows?|data_rows?|table_rows?|span_payloads?)\s*:\s*([\[{])"
)
_EMAIL_ARRAY_OPEN_RE = re.compile(
    r"(?i)(?:email_address(?:es)?|emails?|users?|recipients?|contacts?|members?)[\"']?\s*[:=]\s*([\[({])"
)
_EMAIL_ARRAY_CLOSE_FOR = {"[": "]", "(": ")", "{": "}"}

_SQL_STMT_BOUNDARY_RE = re.compile(
    r"[ \t]*(CREATE|ALTER|DROP|GRANT|REVOKE|INSERT|REPLACE(?=\s+(?:(?:LOW_PRIORITY|DELAYED)\s+)?INTO\b)|UPDATE|DELETE|SELECT|COMMENT\s+ON|COPY|MERGE)\b",
    re.IGNORECASE,
)
_SQL_CONTINUATION_BOUNDARY_KWS = frozenset({"SELECT", "INSERT", "REPLACE", "UPDATE", "DELETE", "MERGE"})
_SQL_MAIN_QUERY_KWS = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"})
_SQL_SET_OP_KWS = frozenset({"UNION", "INTERSECT", "EXCEPT"})
_SQL_SET_MODIFIER_KWS = frozenset({"ALL", "DISTINCT"})
_NON_ALIAS_SQL_KEYWORDS = frozenset(
    {
        "VALUES",
        "VALUE",
        "SELECT",
        "WITH",
        "SET",
        "DEFAULT",
        "TABLE",
        "OUTPUT",
        "PARTITION",
        "OVERRIDING",
        "ON",
        "RETURNING",
        "EXEC",
        "EXECUTE",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "INTO",
        "FROM",
        "WHERE",
        "USING",
        "WHEN",
        "THEN",
        "AND",
        "OR",
        "AS",
        "IF",
        "NOT",
    }
)
_SQL_KW_BEFORE_IDENT = frozenset(
    {
        "SELECT",
        "DISTINCT",
        "ALL",
        "TOP",
        "FROM",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "OUTER",
        "APPLY",
        "INTO",
        "USING",
        "MERGE",
        "UPDATE",
        "DELETE",
        "INSERT",
        "REPLACE",
        "TABLE",
        "OVERWRITE",
        "TRUNCATE",
        "CREATE",
        "ALTER",
        "DROP",
        "WHERE",
        "AND",
        "OR",
        "NOT",
        "ON",
        "AS",
        "BY",
        "GROUP",
        "ORDER",
        "HAVING",
        "QUALIFY",
        "WINDOW",
        "PARTITION",
        "SET",
        "VALUES",
        "VALUE",
        "OUTPUT",
        "RETURNING",
        "WHEN",
        "THEN",
        "ELSE",
        "CASE",
        "END",
        "IN",
        "IS",
        "LIKE",
        "ILIKE",
        "SIMILAR",
        "BETWEEN",
        "EXISTS",
        "ANY",
        "SOME",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "WITH",
        "OVER",
        "FETCH",
        "OFFSET",
        "LIMIT",
        "ASC",
        "DESC",
        "NULLS",
        "FIRST",
        "LAST",
        "CAST",
        "TRY_CAST",
        "CONVERT",
        "TRY_CONVERT",
    }
)
_DDL_USER_ROLE_START_RE = re.compile(r"\s*(?:CREATE(?:\s+OR\s+REPLACE)?|ALTER)\s+(?:USER|ROLE)\b", re.IGNORECASE)
_DDL_USER_ROLE_HEAD_RE = re.compile(r"(?i)\b(?:CREATE(?:\s+OR\s+REPLACE)?|ALTER)\s+(?:ROLE|USER)\b")
_DDL_PASSWORD_CLAUSE_RE = re.compile(
    r"(?is)(?:\bPASSWORD\b|\bIDENTIFIED\s+BY\b)\s*(?:'[^']+'|\"[^\"]+\"|'[^\s;]+|\"[^\s;]+|[^\s;'\"]+)"
)
_DDL_IDENTIFIED_BY_CLAUSE_RE = re.compile(
    r"(?is)\bIDENTIFIED\s+BY\s+(?:'[^']+'|\"[^\"]+\"|'[^\s;]+|\"[^\s;]+|[^\s;'\"]+)"
)

_PII_VALUE_RE = re.compile(
    r"(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}|\b(?!000|666|9\d\d)\d{3}-(?!00)\d{2}-(?!0000)\d{4}\b|\b\d{13,19}\b|\b\d{4}[ -]\d{4}[ -]\d{4}[ -]\d{4}\b"
)
_SENSITIVE_COL_RE = re.compile(
    r"(?i)\b(?:email|user_email|customer_email|personal_email|email_address|ssn|cvv|credit_card|credit_card_number|card_number|password|passwd|secret)\b"
)
_INSERT_HEAD = (
    r"(?:INSERT(?:\s+IGNORE|\s+OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK))?\s+INTO"
    r"|INSERT\s+(?:ALL|FIRST)\s+INTO"
    r"|INSERT\s+OVERWRITE(?:\s+TABLE)?"
    r"|REPLACE(?:\s+(?:LOW_PRIORITY|DELAYED))?\s+INTO)"
)
_INSERT_ALL_RE = re.compile(r"(?is)\bINSERT\s+(?:ALL|FIRST)\b")
_MERGE_STMT_RE = re.compile(r"(?is)\bMERGE\b")
_THEN_INSERT_HEAD_RE = re.compile(r"THEN\s+INSERT(?:\s+(INTO))?\b", re.IGNORECASE)
_THEN_UPDATE_SET_RE = re.compile(r"THEN\s+UPDATE\s+SET\b", re.IGNORECASE)
_INSERT_INTO_RE = re.compile(rf"(?is)\b(?:{_INSERT_HEAD}|INSERT\s+(?:ALL|FIRST))\b")
_INSERT_TBL_HEAD_RE = re.compile(rf"{_INSERT_HEAD}\b", re.IGNORECASE)
_INSERT_ALL_TBL_HEAD_RE = re.compile(rf"(?:{_INSERT_HEAD}|INTO)\b", re.IGNORECASE)
_INSERT_SET_HEAD_RE = re.compile(
    r"(?:INSERT(?:\s+(?:IGNORE|OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK)))?|REPLACE(?:\s+(?:LOW_PRIORITY|DELAYED))?)\s+INTO\b",
    re.IGNORECASE,
)
_ON_DUPLICATE_KEY_UPDATE_RE = re.compile(r"\s+DUPLICATE\s+KEY\s+UPDATE\b", re.IGNORECASE)
_UPDATE_SET_AFTER_DO_RE = re.compile(r"\s+UPDATE\s+SET\b", re.IGNORECASE)
_ON_DUPLICATE_KEY_UPDATE_WORD_RE = re.compile(r"ON\s+DUPLICATE\s+KEY\s+UPDATE\b", re.IGNORECASE)
_DO_UPDATE_SET_WORD_RE = re.compile(r"DO\s+UPDATE\s+SET\b", re.IGNORECASE)
_OVERRIDING_VALUE_RE = re.compile(r"(?is)OVERRIDING\s+(?:SYSTEM|USER)\s+VALUE\b\s*")
_VALUES_AFTER_PAREN_RE = re.compile(r"(?is)\s*VALUES?(?:\s+ROW)?\s*\(")
_MERGE_VALUES_AFTER_PAREN_RE = re.compile(r"(?is)\s*(?:VALUES?(?:\s+ROW)?|ROW)\s*\(")
_HAS_LITERAL_HINT_RE = re.compile(r"['$0-9]")
_VALUES_WORD_PAREN_RE = re.compile(r"VALUES?(?:\s+ROW)?\s*\(", re.IGNORECASE)
_SELECT_AFTER_PAREN_RE = re.compile(r"(?is)\s*(?:SELECT|WITH)\b")
_SELECT_WORD_RE = re.compile(r"SELECT\b", re.IGNORECASE)
_WITH_WORD_RE = re.compile(r"WITH\b", re.IGNORECASE)
_SELECT_CLAUSE_END_RE = re.compile(
    r"(?:FROM|WHERE|GROUP|HAVING|ORDER|LIMIT|OFFSET|FETCH|FOR|UNION|INTERSECT|EXCEPT|INTO)\b",
    re.IGNORECASE,
)
_NUMERIC_OP_CHARS = "+-*/%|&^<>=!~"
_NUMERIC_TERM_CHARS = ",);:]" + _NUMERIC_OP_CHARS
_UNAMBIGUOUS_SQL_TYPE_NAMES = frozenset(
    {
        "VARCHAR",
        "VARCHAR2",
        "NVARCHAR",
        "NVARCHAR2",
        "NCHAR",
        "DECIMAL",
        "NUMERIC",
        "VARBINARY",
        "DATETIME2",
        "DATETIMEOFFSET",
        "TIMESTAMPTZ",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_LTZ",
        "TIMESTAMP_TZ",
        "BIGNUMERIC",
    }
)
_SQL_TYPE_NAMES = _UNAMBIGUOUS_SQL_TYPE_NAMES | frozenset(
    {
        "CHAR",
        "CHARACTER",
        "VARYING",
        "DEC",
        "NUMBER",
        "FLOAT",
        "DOUBLE",
        "REAL",
        "INT",
        "INTEGER",
        "INT2",
        "INT4",
        "INT8",
        "BIGINT",
        "SMALLINT",
        "TINYINT",
        "MEDIUMINT",
        "FLOAT4",
        "FLOAT8",
        "BIT",
        "BINARY",
        "RAW",
        "TIME",
        "TIMESTAMP",
        "DATETIME",
        "INTERVAL",
        "YEAR",
        "VECTOR",
        "BYTES",
        "STRING",
    }
)
_SQL_TYPE_MODIFIER_WORDS = frozenset(
    {
        "CHARACTER",
        "CHAR",
        "NATIONAL",
        "BIT",
        "VARYING",
        "TIMESTAMP",
        "TIME",
        "WITH",
        "WITHOUT",
        "ZONE",
        "DOUBLE",
        "PRECISION",
    }
)

_COPY_START_RE = re.compile(r"\s*COPY\b", re.IGNORECASE)
_FROM_STDIN_AT_POS_RE = re.compile(r"FROM\s+stdin(?![A-Za-z0-9_\"'$])", re.IGNORECASE)
_COPY_TAIL_START_RE = re.compile(
    r"\s*(?:$|\(|(?:WITH|CSV|BINARY|OIDS|FREEZE|DELIMITER|NULL|HEADER|QUOTE|ESCAPE|FORCE|ENCODING|WHERE)\b)",
    re.IGNORECASE,
)
_COPY_END_RE = re.compile(r"(?m)^\\\.[ \t]*\r?$")
_COPY_DATA_ROW_RE = re.compile(r"\r?\n[ \t]*[^\s\r\n]")


def _is_pg_escape_string(text: str, quote_pos: int) -> bool:
    """Return True iff the single quote at ``quote_pos`` is a PostgreSQL ``E'...'`` / ``e'...'`` literal."""
    if quote_pos <= 0:
        return False
    prev = text[quote_pos - 1]
    if prev != "e" and prev != "E":
        return False
    return quote_pos == 1 or not (text[quote_pos - 2].isalnum() or text[quote_pos - 2] in "_$")


def _match_dollar_tag(text: str, i: int, limit: int | None = None) -> str | None:
    """Match a PostgreSQL dollar-quote tag (``$$`` or ``$[A-Za-z_][A-Za-z0-9_]*$``) at ``i`` within ``limit``."""
    n = len(text) if limit is None else min(len(text), limit)
    if i + 1 >= n or text[i] != "$":
        return None
    nxt = text[i + 1]
    if nxt == "$":
        return "$$"
    if not (("a" <= nxt <= "z") or ("A" <= nxt <= "Z") or nxt == "_"):
        return None
    k = i + 2
    while k < n:
        c = text[k]
        if ("a" <= c <= "z") or ("A" <= c <= "Z") or ("0" <= c <= "9") or c == "_":
            k += 1
        elif c == "$":
            return text[i : k + 1]
        else:
            return None
    return None


def _index_last_dollar_tags(text: str, start: int = 0, limit: int | None = None) -> dict[str, int]:
    """Return the last start index of every dollar-quote tag in ``text[start:limit]`` in O(N) time."""
    end = len(text) if limit is None else min(len(text), limit)
    last_pos: dict[str, int] = {}
    p = text.find("$", start, end)
    while p != -1:
        tag = _match_dollar_tag(text, p, end)
        if tag is not None:
            last_pos[tag] = p
            p = text.find("$", p + len(tag) - 1, end)
        else:
            p = text.find("$", p + 1, end)
    return last_pos


def _is_array_or_subscript_lbracket(text: str, bracket_pos: int, start_bound: int = 0) -> bool:
    """Return True iff ``[`` at ``bracket_pos`` is an ``ARRAY[...]`` constructor or ``expr[...]`` subscript."""
    p = bracket_pos - 1
    while p >= start_bound and text[p].isspace():
        p -= 1
    if p < start_bound:
        return False
    pch = text[p]
    if pch in (")", "]", '"', "`"):
        return p == bracket_pos - 1
    if pch.isalnum() or pch in ("_", "$", "#"):
        w_start = p
        while w_start > start_bound and (text[w_start - 1].isalnum() or text[w_start - 1] in ("_", "$", "#")):
            w_start -= 1
        if "0" <= text[w_start] <= "9":
            return False
        word = text[w_start : p + 1].upper()
        if w_start > start_bound and text[w_start - 1] == ".":
            return p == bracket_pos - 1
        if word == "ARRAY":
            return True
        if p < bracket_pos - 1:
            return False
        return word not in _SQL_KW_BEFORE_IDENT
    return False


def _skip_sql_quoted_at(
    text: str,
    i: int,
    limit: int,
    failed_dollar_tags: set[str],
    last_dollar_pos_box: list[dict[str, int] | None],
) -> int:
    """Advance ``i`` past a single/double/backtick/dollar-quoted token starting at ``i`` in O(N) amortized time."""
    ch = text[i]
    if ch == "'":
        allow_backslash = _is_pg_escape_string(text, i)
        i += 1
        while i < limit:
            c = text[i]
            if allow_backslash and c == "\\" and i + 1 < limit:
                i += 2
            elif c == "'":
                if i + 1 < limit and text[i + 1] == "'":
                    i += 2
                else:
                    return i + 1
            else:
                i += 1
        return i
    if ch == '"':
        i += 1
        while i < limit:
            if text[i] == '"':
                if i + 1 < limit and text[i + 1] == '"':
                    i += 2
                else:
                    return i + 1
            else:
                i += 1
        return i
    if ch == "`":
        pos = i + 1
        while pos < limit:
            end_bt = text.find("`", pos, limit)
            if end_bt == -1:
                return limit
            if end_bt + 1 < limit and text[end_bt + 1] == "`":
                pos = end_bt + 2
                continue
            return end_bt + 1
        return limit
    if ch == "$":
        tag = _match_dollar_tag(text, i, limit)
        if tag is None:
            return i + 1
        last_dollar_pos = last_dollar_pos_box[0]
        if tag in failed_dollar_tags or (
            last_dollar_pos is not None and last_dollar_pos.get(tag, -1) <= i
        ):
            failed_dollar_tags.add(tag)
            return i + len(tag)
        end_dq = text.find(tag, i + len(tag), limit)
        if end_dq == -1:
            failed_dollar_tags.add(tag)
            if last_dollar_pos is None:
                last_dollar_pos_box[0] = _index_last_dollar_tags(text, i + len(tag), limit)
            return i + len(tag)
        return end_dq + len(tag)
    return i + 1


def _is_copy_from_stdin_header(masked: str, start: int, end: int) -> bool:
    """Return True iff ``masked[start:end]`` is a PostgreSQL ``COPY ... FROM stdin [options];`` header."""
    if end <= start or masked[end - 1] != ";":
        return False
    m_copy = _COPY_START_RE.match(masked, start, end)
    if m_copy is None:
        return False
    limit = end - 1
    if "stdin" not in masked[m_copy.end() : limit].lower():
        return False

    failed_dollar_tags: set[str] = set()
    last_dollar_pos_box: list[dict[str, int] | None] = [None]
    no_rbracket_box = [False]
    rbracket_cache = [-1, -2]
    bracket_scan_state = _BracketScanState()
    k = m_copy.end()
    while k < limit:
        ch = masked[k]
        if ch == "'" or ch == '"' or ch == "`" or ch == "$":
            k = _skip_sql_quoted_at(masked, k, limit, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "[" and not _is_array_or_subscript_lbracket(masked, k, m_copy.end()):
            end_b = _skip_sql_rbracket_at(
                masked,
                k,
                limit,
                no_rbracket_box,
                rbracket_cache,
                scan_state=bracket_scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b != -1:
                k = end_b
                continue
        if (ch == "f" or ch == "F") and (
            k == m_copy.end() or not (masked[k - 1].isalnum() or masked[k - 1] in "_.")
        ):
            m_from = _FROM_STDIN_AT_POS_RE.match(masked, k, limit)
            if m_from is not None:
                if _COPY_TAIL_START_RE.match(masked, m_from.end(), limit) is not None:
                    return True
                k = m_from.end()
                continue
        k += 1
    return False


def _is_continuation_boundary(
    kw_upper: str,
    with_awaiting_main_query: bool,
    insert_awaiting_source: bool,
    last_top_kw: str | None,
) -> bool:
    if kw_upper not in _SQL_CONTINUATION_BOUNDARY_KWS:
        return False
    if with_awaiting_main_query:
        return True
    if last_top_kw == "MERGE_THEN" and kw_upper in ("INSERT", "UPDATE", "DELETE"):
        return True
    if kw_upper == "SELECT":
        return insert_awaiting_source or last_top_kw in ("SET_OP", "AS")
    if kw_upper == "UPDATE":
        return last_top_kw in ("DO", "DUPLICATE_KEY")
    return False


def _is_replace_into_at(text: str, after_replace: int, limit: int) -> bool:
    """Return True iff ``REPLACE`` ending at ``after_replace`` is followed by optional modifier and ``INTO``."""
    p = after_replace
    while p < limit and text[p].isspace():
        p += 1
    for mod in ("LOW_PRIORITY", "DELAYED"):
        mlen = len(mod)
        if (
            p + mlen <= limit
            and text[p : p + mlen].upper() == mod
            and (p + mlen == limit or not (text[p + mlen].isalnum() or text[p + mlen] == "_"))
        ):
            p += mlen
            while p < limit and text[p].isspace():
                p += 1
            break
    return (
        p + 4 <= limit
        and text[p : p + 4].upper() == "INTO"
        and (p + 4 == limit or not (text[p + 4].isalnum() or text[p + 4] == "_"))
    )


def _is_paren_query_start_kw(text: str, word_upper: str, after_word: int, limit: int) -> bool:
    """Return True iff ``word_upper`` right after ``(`` starts a parenthesized query or ``VALUES`` clause."""
    p = after_word
    while p < limit and text[p].isspace():
        p += 1
    if word_upper == "SELECT" or word_upper == "WITH":
        return p < limit and text[p] not in (",", ")")
    if word_upper in ("VALUE", "VALUES"):
        if p < limit and text[p] == "(":
            return True
        if (
            p + 3 <= limit
            and text[p : p + 3].upper() == "ROW"
            and (p + 3 == limit or not (text[p + 3].isalnum() or text[p + 3] == "_"))
        ):
            q = p + 3
            while q < limit and text[q].isspace():
                q += 1
            return q < limit and text[q] == "("
    return False


def _has_copy_from_stdin_header_in_block(stmt_masked: str) -> bool:
    """Return True iff the final SQL statement in a ``;``-terminated masked block is ``COPY ... FROM stdin;``."""
    lowered = stmt_masked.lower()
    if "copy" not in lowered or "stdin" not in lowered:
        return False
    n = len(stmt_masked)
    limit = n - 1
    sub_start = 0
    paren_depth = 0
    stmt_has_tokens = False
    with_awaiting_main_query = False
    insert_awaiting_source = False
    in_insert_stmt = False
    in_merge_stmt = False
    in_on_conflict = False
    awaiting_paren_query_start = False
    last_top_kw: str | None = None
    has_dollar = "$" in stmt_masked
    failed_dollar_tags: set[str] = set()
    last_dollar_pos_box: list[dict[str, int] | None] = [None]
    no_rbracket_box = [False]
    rbracket_cache = [-1, -2]
    bracket_scan_state = _BracketScanState()
    k = 0
    while k < limit:
        ch = stmt_masked[k]
        if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and has_dollar):
            awaiting_paren_query_start = False
            k = _skip_sql_quoted_at(stmt_masked, k, limit, failed_dollar_tags, last_dollar_pos_box)
            if paren_depth == 0:
                stmt_has_tokens = True
                last_top_kw = None
            continue
        if ch == "[" and not _is_array_or_subscript_lbracket(stmt_masked, k, sub_start):
            end_b = _skip_sql_rbracket_at(
                stmt_masked,
                k,
                limit,
                no_rbracket_box,
                rbracket_cache,
                scan_state=bracket_scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b != -1:
                awaiting_paren_query_start = False
                if paren_depth == 0:
                    stmt_has_tokens = True
                    last_top_kw = None
                k = end_b
                continue
        if ch == "(":
            if paren_depth == 0:
                stmt_has_tokens = True
                last_top_kw = None
                awaiting_paren_query_start = insert_awaiting_source
            paren_depth += 1
            k += 1
            continue
        if ch == ")":
            awaiting_paren_query_start = False
            if paren_depth > 0:
                paren_depth -= 1
            else:
                stmt_has_tokens = True
            if paren_depth == 0:
                last_top_kw = None
            k += 1
            continue
        if ch == "\n":
            if paren_depth == 0 and stmt_has_tokens:
                m_bnd = _SQL_STMT_BOUNDARY_RE.match(stmt_masked, k + 1)
                if m_bnd is not None and not _is_continuation_boundary(
                    m_bnd.group(1).upper(),
                    with_awaiting_main_query,
                    insert_awaiting_source,
                    last_top_kw,
                ):
                    sub_start = k + 1
                    stmt_has_tokens = False
                    with_awaiting_main_query = False
                    insert_awaiting_source = False
                    in_insert_stmt = False
                    in_merge_stmt = False
                    in_on_conflict = False
                    awaiting_paren_query_start = False
                    last_top_kw = None
            k += 1
            continue
        if paren_depth == 0:
            awaiting_paren_query_start = False
            if ch.isalpha() or ch == "_":
                j = k + 1
                while j < limit and (stmt_masked[j].isalnum() or stmt_masked[j] == "_"):
                    j += 1
                if (k == 0 or stmt_masked[k - 1] != ".") and 2 <= (j - k) <= 9:
                    word = stmt_masked[k:j].upper()
                    if word == "WITH":
                        if not stmt_has_tokens or insert_awaiting_source or last_top_kw in ("AS", "SET_OP"):
                            with_awaiting_main_query = True
                        if not stmt_has_tokens:
                            in_insert_stmt = False
                            in_merge_stmt = False
                            in_on_conflict = False
                        insert_awaiting_source = False
                        last_top_kw = None
                    elif word == "INSERT":
                        with_awaiting_main_query = False
                        insert_awaiting_source = True
                        in_insert_stmt = True
                        if last_top_kw != "MERGE_THEN":
                            in_merge_stmt = False
                        in_on_conflict = False
                        last_top_kw = None
                    elif word == "REPLACE":
                        if _is_replace_into_at(stmt_masked, j, limit):
                            with_awaiting_main_query = False
                            insert_awaiting_source = True
                            in_insert_stmt = True
                            in_merge_stmt = False
                            in_on_conflict = False
                        last_top_kw = None
                    elif word in _SQL_MAIN_QUERY_KWS:
                        with_awaiting_main_query = False
                        insert_awaiting_source = False
                        if word == "MERGE":
                            in_merge_stmt = True
                            in_insert_stmt = False
                            in_on_conflict = False
                        else:
                            if word != "SELECT":
                                in_insert_stmt = False
                                in_on_conflict = False
                            if not (in_merge_stmt and last_top_kw == "MERGE_THEN" and word in ("UPDATE", "DELETE")):
                                in_merge_stmt = False
                        last_top_kw = None
                    elif word == "VALUES" or (
                        word == "VALUE" and _is_paren_query_start_kw(stmt_masked, "VALUE", j, limit)
                    ):
                        insert_awaiting_source = False
                        last_top_kw = None
                    elif word == "THEN":
                        last_top_kw = "MERGE_THEN" if in_merge_stmt else None
                    elif word == "ON":
                        last_top_kw = "ON"
                    elif word == "CONFLICT":
                        if in_insert_stmt and last_top_kw == "ON":
                            in_on_conflict = True
                        last_top_kw = None
                    elif word == "DO":
                        if in_on_conflict and last_top_kw != "AS":
                            last_top_kw = "DO"
                        else:
                            last_top_kw = None
                    elif word == "NOTHING":
                        in_on_conflict = False
                        last_top_kw = None
                    elif word == "DUPLICATE":
                        if in_insert_stmt and last_top_kw == "ON":
                            last_top_kw = "DUPLICATE"
                        else:
                            last_top_kw = None
                    elif word == "KEY":
                        if last_top_kw == "DUPLICATE":
                            last_top_kw = "DUPLICATE_KEY"
                        else:
                            last_top_kw = None
                    elif word in _SQL_SET_OP_KWS:
                        last_top_kw = "SET_OP"
                    elif word in _SQL_SET_MODIFIER_KWS:
                        if last_top_kw != "SET_OP":
                            last_top_kw = None
                    elif word == "AS":
                        last_top_kw = "AS"
                    else:
                        last_top_kw = None
                else:
                    last_top_kw = None
                stmt_has_tokens = True
                k = j
                continue
            if not ch.isspace():
                stmt_has_tokens = True
                last_top_kw = None
        elif awaiting_paren_query_start and not ch.isspace():
            awaiting_paren_query_start = False
            if ch.isalpha() or ch == "_":
                j = k + 1
                while j < limit and (stmt_masked[j].isalnum() or stmt_masked[j] == "_"):
                    j += 1
                if (k == 0 or stmt_masked[k - 1] != ".") and (j - k) in (4, 5, 6):
                    word = stmt_masked[k:j].upper()
                    if _is_paren_query_start_kw(stmt_masked, word, j, limit):
                        insert_awaiting_source = False
                k = j
                continue
        k += 1
    return _is_copy_from_stdin_header(stmt_masked, sub_start, n)


def _skip_ws_and_open_parens(stmt: str, pos: int) -> tuple[int, int]:
    """Skip whitespace and balanced leading ``(`` before ``SELECT``/``WITH``, returning ``(new_pos, open_parens)``."""
    n = len(stmt)
    k = pos
    open_parens = 0
    while k < n:
        ch = stmt[k]
        if ch.isspace():
            k += 1
        elif ch == "(":
            open_parens += 1
            k += 1
        else:
            break
    return k, open_parens


@dataclass(frozen=True)
class _StmtSelectAnalysis:
    """Single-pass O(N) summary of ``SELECT`` projections, ``WITH`` mappings, and ``VALUES`` tuples."""

    select_projections: dict[int, tuple[int, bool]]
    with_to_select: dict[int, int]
    any_select_has_literal: bool
    any_values_has_tuple: bool
    any_nested_values_has_tuple: bool = False


def _is_sql_type_param_paren(stmt: str, paren_pos: int) -> bool:
    """Return True iff ``(`` at ``paren_pos`` opens a SQL type parameter list preceded by ``AS``, ``::``, or ``CONVERT(``/``TRY_CONVERT(``."""
    j = paren_pos - 1
    while j >= 0 and stmt[j].isspace():
        j -= 1
    if j < 0 or not (stmt[j].isalnum() or stmt[j] == "_"):
        return False
    start = j
    while start >= 0 and (stmt[start].isalnum() or stmt[start] == "_"):
        start -= 1
    ident = stmt[start + 1 : j + 1].upper()
    if ident not in _SQL_TYPE_NAMES:
        return False

    cur = start
    for _ in range(4):
        p = cur
        while p >= 0 and stmt[p].isspace():
            p -= 1
        if p >= 1 and stmt[p] == ":" and stmt[p - 1] == ":":
            return True
        if p >= 0 and stmt[p] == "(":
            q = p - 1
            while q >= 0 and stmt[q].isspace():
                q -= 1
            if q >= 0 and (stmt[q].isalnum() or stmt[q] == "_"):
                q_start = q
                while q_start >= 0 and (stmt[q_start].isalnum() or stmt[q_start] == "_"):
                    q_start -= 1
                fn_name = stmt[q_start + 1 : q + 1].upper()
                if fn_name in ("CONVERT", "TRY_CONVERT"):
                    return True
            return False
        if p >= 0 and (stmt[p].isalnum() or stmt[p] == "_"):
            w_start = p
            while w_start >= 0 and (stmt[w_start].isalnum() or stmt[w_start] == "_"):
                w_start -= 1
            prev_word = stmt[w_start + 1 : p + 1].upper()
            if prev_word == "AS":
                return True
            if prev_word in _SQL_TYPE_MODIFIER_WORDS:
                cur = w_start
                continue
            return False
        return False
    return False


def _analyze_stmt_select_and_values(stmt: str) -> _StmtSelectAnalysis:
    """Analyze ``SELECT`` projection intervals, literals, ``WITH`` mappings, and ``VALUES`` tuples in one O(N) pass."""
    n = len(stmt)
    depth = 0
    type_param_depth: int | None = None
    type_param_has_number = False
    type_param_nums = 0
    type_param_commas = 0
    pending_with_by_depth: dict[int, list[int]] = {}
    select_stack: list[list[Any]] = []
    select_projections: dict[int, tuple[int, bool]] = {}
    with_to_select: dict[int, int] = {}
    any_select_has_literal = False
    any_values_has_tuple = False
    any_nested_values_has_tuple = False
    last_rparen: int | None = None
    has_dollar = "$" in stmt
    failed_dollar_tags: set[str] = set()
    last_dollar_pos_box: list[dict[str, int] | None] = [None]
    no_rbracket_box = [False]
    rbracket_cache = [-1, -2]
    bracket_scan_state = _BracketScanState()

    def _close_top_frame(end_pos: int) -> None:
        nonlocal any_select_has_literal
        sel_end_f, _, f_lit = select_stack.pop()
        select_projections[sel_end_f] = (end_pos, f_lit)
        if f_lit:
            any_select_has_literal = True
            if select_stack:
                select_stack[-1][2] = True

    def _invalidate_type_param() -> None:
        nonlocal type_param_depth, type_param_has_number, type_param_nums, type_param_commas
        if type_param_has_number and select_stack:
            select_stack[-1][2] = True
        type_param_depth = None
        type_param_has_number = False
        type_param_nums = 0
        type_param_commas = 0

    k = 0
    while k < n:
        ch = stmt[k]
        if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and has_dollar):
            if type_param_depth is not None:
                _invalidate_type_param()
            if select_stack:
                if ch == "'":
                    select_stack[-1][2] = True
                elif ch == "$" and _match_dollar_tag(stmt, k, n) is not None:
                    select_stack[-1][2] = True
            k = _skip_sql_quoted_at(stmt, k, n, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "[" and not _is_array_or_subscript_lbracket(stmt, k, 0):
            if type_param_depth is not None:
                _invalidate_type_param()
            end_b = _skip_sql_rbracket_at(
                stmt,
                k,
                n,
                no_rbracket_box,
                rbracket_cache,
                scan_state=bracket_scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b != -1:
                k = end_b
                continue
            k += 1
            continue
        if ch == "(":
            if type_param_depth is not None:
                _invalidate_type_param()
            elif select_stack and _is_sql_type_param_paren(stmt, k):
                type_param_depth = depth
                type_param_has_number = False
                type_param_nums = 0
                type_param_commas = 0
            depth += 1
            k += 1
            continue
        if ch == ")":
            pending_with_by_depth.pop(depth, None)
            if depth > 0:
                depth -= 1
            if type_param_depth is not None and depth <= type_param_depth:
                type_param_depth = None
                type_param_has_number = False
                type_param_nums = 0
                type_param_commas = 0
            while select_stack and select_stack[-1][1] > depth:
                _close_top_frame(k)
            k += 1
            continue
        if ch == ";":
            if type_param_depth is not None:
                _invalidate_type_param()
            pending_with_by_depth.clear()
            depth = 0
            while select_stack:
                _close_top_frame(k)
            k += 1
            continue

        is_word_start = k == 0 or not (stmt[k - 1].isalnum() or stmt[k - 1] in "_.")
        if type_param_depth is not None:
            if ch.isspace():
                k += 1
                continue
            if ch == ",":
                type_param_commas += 1
                if type_param_commas > 1:
                    _invalidate_type_param()
                else:
                    k += 1
                    continue
            elif "0" <= ch <= "9":
                p = k + 1
                while p < n and "0" <= stmt[p] <= "9":
                    p += 1
                if p == n or stmt[p].isspace() or stmt[p] in (",", ")"):
                    type_param_nums += 1
                    if type_param_nums > 2:
                        _invalidate_type_param()
                        if select_stack:
                            select_stack[-1][2] = True
                        k = p
                        continue
                    type_param_has_number = True
                    k = p
                    continue
                _invalidate_type_param()
            elif is_word_start and (ch.isalpha() or ch == "_"):
                j = k + 1
                while j < n and (stmt[j].isalnum() or stmt[j] == "_"):
                    j += 1
                if stmt[k:j].upper() in ("MAX", "BYTE", "CHAR"):
                    k = j
                    continue
                _invalidate_type_param()
            else:
                _invalidate_type_param()

        if is_word_start:
            if ch == "w" or ch == "W":
                m_w = _WITH_WORD_RE.match(stmt, k)
                if m_w is not None:
                    pending_with_by_depth.setdefault(depth, []).append(m_w.end())
                    k = m_w.end()
                    continue
            elif ch == "s" or ch == "S":
                m_s = _SELECT_WORD_RE.match(stmt, k)
                if m_s is not None:
                    sel_end = m_s.end()
                    waiting = pending_with_by_depth.pop(depth, None)
                    if waiting:
                        for w_end in waiting:
                            with_to_select[w_end] = sel_end
                    select_stack.append([sel_end, depth, False])
                    k = sel_end
                    continue
            elif ch == "v" or ch == "V":
                m_val = _VALUES_WORD_PAREN_RE.match(stmt, k)
                if m_val is not None:
                    matched_val = m_val.group(0)
                    is_singular_no_row = (
                        matched_val[5:6] not in ("s", "S") and "row" not in matched_val.lower()
                    )
                    if not (select_stack and is_singular_no_row):
                        need_nested_check = depth > 0 and not any_nested_values_has_tuple
                        if not any_values_has_tuple or need_nested_check:
                            p = m_val.end()
                            while p < n and stmt[p].isspace():
                                p += 1
                            if p < n and stmt[p] != ")":
                                if last_rparen is None:
                                    last_rparen = stmt.rfind(")")
                                if p < last_rparen:
                                    any_values_has_tuple = True
                                    if need_nested_check:
                                        q = k - 1
                                        while q >= 0 and stmt[q].isspace():
                                            q -= 1
                                        if q >= 0 and stmt[q] == "(":
                                            any_nested_values_has_tuple = True
                                        elif q >= 0 and (stmt[q].isalnum() or stmt[q] == "_"):
                                            w_start = q - 1
                                            while w_start >= 0 and (stmt[w_start].isalnum() or stmt[w_start] == "_"):
                                                w_start -= 1
                                            if stmt[w_start + 1 : q + 1].upper() in (
                                                "UNION",
                                                "INTERSECT",
                                                "EXCEPT",
                                                "ALL",
                                                "DISTINCT",
                                            ):
                                                any_nested_values_has_tuple = True
                    depth += 1
                    k = m_val.end()
                    continue
            if select_stack and select_stack[-1][1] == depth and ch in "fFwWgGhHoOlLuUiIeE":
                m_end = _SELECT_CLAUSE_END_RE.match(stmt, k)
                if m_end is not None:
                    if m_end.group(0).upper() == "EXCEPT":
                        p = m_end.end()
                        while p < n and stmt[p].isspace():
                            p += 1
                        if p < n and stmt[p] == "(":
                            q = p + 1
                            while q < n and stmt[q].isspace():
                                q += 1
                            is_set_op_paren = False
                            if q < n and stmt[q] == "(":
                                is_set_op_paren = True
                            elif q < n and (stmt[q].isalpha() or stmt[q] == "_"):
                                r = q + 1
                                while r < n and (stmt[r].isalnum() or stmt[r] == "_"):
                                    r += 1
                                if stmt[q:r].upper() in ("SELECT", "WITH", "VALUES"):
                                    is_set_op_paren = True
                            if not is_set_op_paren:
                                k = m_end.end()
                                continue
                    while select_stack and select_stack[-1][1] >= depth:
                        _close_top_frame(k)
                    k = m_end.end()
                    continue

        if select_stack and type_param_depth is None and (ch == "+" or ch == "-" or ch == "." or ("0" <= ch <= "9")):
            d_pos = k + 1 if (ch == "+" or ch == "-") else k
            is_leading_dot = d_pos + 1 < n and stmt[d_pos] == "." and ("0" <= stmt[d_pos + 1] <= "9")
            if d_pos < n and (("0" <= stmt[d_pos] <= "9") or is_leading_dot):
                top_sel_end = select_stack[-1][0]
                prev_ch = stmt[k - 1] if k > 0 else ""
                prev_ok = (
                    k == top_sel_end
                    or prev_ch.isspace()
                    or prev_ch == ","
                    or prev_ch in _NUMERIC_OP_CHARS
                    or prev_ch == "("
                )
                if not prev_ok and prev_ch == "[":
                    if k - 1 == top_sel_end or k < 2:
                        prev_ok = True
                    elif stmt[k - 2] in (")", "]", '"', "`"):
                        prev_ok = False
                    elif not (stmt[k - 2].isalnum() or stmt[k - 2] == "_"):
                        prev_ok = True
                    else:
                        id_start = k - 2
                        while id_start >= 0 and (stmt[id_start].isalnum() or stmt[id_start] == "_"):
                            id_start -= 1
                        prev_word = stmt[id_start + 1 : k - 1].upper()
                        if (id_start < 0 or stmt[id_start] != ".") and (
                            prev_word == "ARRAY" or prev_word in _SQL_KW_BEFORE_IDENT
                        ):
                            prev_ok = True
                if not prev_ok and (ch == "+" or ch == "-" or ch == "."):
                    k += 1
                    continue
                if (
                    stmt[d_pos] == "0"
                    and d_pos + 2 < n
                    and stmt[d_pos + 1] in ("x", "X")
                    and (
                        ("0" <= stmt[d_pos + 2] <= "9")
                        or ("a" <= stmt[d_pos + 2] <= "f")
                        or ("A" <= stmt[d_pos + 2] <= "F")
                        or (
                            stmt[d_pos + 2] == "_"
                            and d_pos + 3 < n
                            and (
                                ("0" <= stmt[d_pos + 3] <= "9")
                                or ("a" <= stmt[d_pos + 3] <= "f")
                                or ("A" <= stmt[d_pos + 3] <= "F")
                            )
                        )
                    )
                ):
                    p = d_pos + 2
                    while p < n:
                        cp = stmt[p]
                        if ("0" <= cp <= "9") or ("a" <= cp <= "f") or ("A" <= cp <= "F"):
                            p += 1
                        elif (
                            cp == "_"
                            and p + 1 < n
                            and (
                                ("0" <= stmt[p + 1] <= "9")
                                or ("a" <= stmt[p + 1] <= "f")
                                or ("A" <= stmt[p + 1] <= "F")
                            )
                        ):
                            p += 1
                        else:
                            break
                else:
                    if is_leading_dot:
                        p = d_pos + 2
                        while p < n and (
                            ("0" <= stmt[p] <= "9")
                            or (stmt[p] == "_" and p + 1 < n and "0" <= stmt[p + 1] <= "9")
                        ):
                            p += 1
                    else:
                        p = d_pos + 1
                        while p < n and (
                            ("0" <= stmt[p] <= "9")
                            or (stmt[p] == "_" and p + 1 < n and "0" <= stmt[p + 1] <= "9")
                        ):
                            p += 1
                        if p + 1 < n and stmt[p] == "." and "0" <= stmt[p + 1] <= "9":
                            p += 2
                            while p < n and (
                                ("0" <= stmt[p] <= "9")
                                or (stmt[p] == "_" and p + 1 < n and "0" <= stmt[p + 1] <= "9")
                            ):
                                p += 1
                        elif (
                            p < n
                            and stmt[p] == "."
                            and (
                                p + 1 == n
                                or stmt[p + 1].isspace()
                                or stmt[p + 1] in _NUMERIC_TERM_CHARS
                                or stmt[p + 1] in "eE"
                            )
                        ):
                            p += 1
                    if p < n and (stmt[p] == "e" or stmt[p] == "E"):
                        ep = p + 1
                        if ep < n and (stmt[ep] == "+" or stmt[ep] == "-"):
                            ep += 1
                        if ep < n and "0" <= stmt[ep] <= "9":
                            p = ep + 1
                            while p < n and (
                                ("0" <= stmt[p] <= "9")
                                or (stmt[p] == "_" and p + 1 < n and "0" <= stmt[p + 1] <= "9")
                            ):
                                p += 1
                if prev_ok and (p == n or stmt[p].isspace() or stmt[p] in _NUMERIC_TERM_CHARS):
                    select_stack[-1][2] = True
                k = p
                continue

        k += 1

    if type_param_depth is not None:
        _invalidate_type_param()

    while select_stack:
        _close_top_frame(n)

    return _StmtSelectAnalysis(
        select_projections=select_projections,
        with_to_select=with_to_select,
        any_select_has_literal=any_select_has_literal,
        any_values_has_tuple=any_values_has_tuple,
        any_nested_values_has_tuple=any_nested_values_has_tuple,
    )


def _map_with_to_select(stmt: str) -> dict[int, int]:
    """Map every ``WITH`` end position in ``stmt`` to its matching same-depth ``SELECT`` end position in O(N) time."""
    return _analyze_stmt_select_and_values(stmt).with_to_select


def _has_literal_in_any_select_projection(stmt: str) -> bool:
    """Return True iff any ``SELECT`` projection in ``stmt`` (outside quotes) contains a literal or ``VALUES`` tuple."""
    analysis = _analyze_stmt_select_and_values(stmt)
    return analysis.any_select_has_literal or analysis.any_values_has_tuple


def _mask_sql_comments(text: str, *, mask_line_comments: bool = True) -> str:
    """Return a same-length copy of ``text`` with SQL comments outside quotes and COPY data replaced by spaces."""
    has_block = "/*" in text
    has_line = mask_line_comments and ("--" in text)
    if not has_block and not has_line:
        return text

    n = len(text)
    parts: list[str] = []
    stmt_parts: list[str] = []
    last = 0
    i = 0
    unclosed_block_opens: set[int] = set()
    cmt_end_cache: dict[int, int] = {}
    has_dollar = "$" in text
    failed_dollar_tags: set[str] = set()
    last_dollar_pos_box: list[dict[str, int] | None] = [None]
    no_rbracket_box = [False]
    rbracket_cache = [-1, -2]
    bracket_scan_state = _BracketScanState(
        unclosed_block_opens=unclosed_block_opens,
        cmt_end_cache=cmt_end_cache,
    )

    while i < n:
        ch = text[i]
        if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and has_dollar):
            i = _skip_sql_quoted_at(text, i, n, failed_dollar_tags, last_dollar_pos_box)
        elif ch == "[" and not _is_array_or_subscript_lbracket(text, i, 0):
            end_b = _skip_sql_rbracket_at(
                text,
                i,
                n,
                no_rbracket_box,
                rbracket_cache,
                scan_state=bracket_scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            i = end_b if end_b != -1 else i + 1
        elif mask_line_comments and ch == "-" and i + 1 < n and text[i + 1] == "-":
            nl = text.find("\n", i + 2)
            end_cmt = nl if nl != -1 else n
            prefix = text[last:i]
            spaces = " " * (end_cmt - i)
            parts.append(prefix)
            parts.append(spaces)
            stmt_parts.append(prefix)
            stmt_parts.append(spaces)
            last = end_cmt
            i = end_cmt
        elif ch == "/" and has_block and i + 1 < n and text[i + 1] == "*":
            if i in unclosed_block_opens:
                i += 2
                continue
            cached_end = cmt_end_cache.get(i)
            if cached_end is not None:
                end_pos = cached_end
            else:
                block_stack = [i]
                j = i + 2
                while j + 1 < n and block_stack:
                    c0 = text[j]
                    if c0 == "/" and text[j + 1] == "*":
                        block_stack.append(j)
                        j += 2
                    elif c0 == "*" and text[j + 1] == "/":
                        open_pos = block_stack.pop()
                        j += 2
                        cmt_end_cache[open_pos] = j
                    else:
                        j += 1
                if block_stack:
                    unclosed_block_opens.update(block_stack)
                    i += 2
                    continue
                end_pos = j
            prefix = text[last:i]
            cmt_body = text[i:end_pos]
            if "\n" in cmt_body:
                masked_cmt = "\n".join(" " * len(seg) for seg in cmt_body.split("\n"))
            else:
                masked_cmt = " " * (end_pos - i)
            parts.append(prefix)
            parts.append(masked_cmt)
            stmt_parts.append(prefix)
            stmt_parts.append(masked_cmt)
            last = end_pos
            i = end_pos
        elif ch == ";":
            chunk = text[last : i + 1]
            parts.append(chunk)
            stmt_parts.append(chunk)
            last = i + 1
            stmt_masked = stmt_parts[0] if len(stmt_parts) == 1 else "".join(stmt_parts)
            stmt_parts.clear()
            if _has_copy_from_stdin_header_in_block(stmt_masked):
                end_match = _COPY_END_RE.search(text, i + 1)
                if end_match is None:
                    parts.append(text[last:])
                    return "".join(parts)
                raw_copy = text[last : end_match.end()]
                parts.append(raw_copy)
                last = end_match.end()
                i = end_match.end()
                continue
            i += 1
        else:
            i += 1

    if last == 0:
        return text
    parts.append(text[last:])
    return "".join(parts)


def _split_sql_statements(masked: str, raw_text: str | None = None) -> list[tuple[int, int]]:
    """Split comment-masked SQL into ``(start, end)`` spans in strictly O(N) time."""
    n = len(masked)
    if n == 0:
        return []

    copy_src = masked if raw_text is None else raw_text
    spans: list[tuple[int, int]] = []
    stmt_start = 0
    paren_depth = 0
    stmt_has_tokens = False
    with_awaiting_main_query = False
    insert_awaiting_source = False
    in_insert_stmt = False
    in_merge_stmt = False
    in_on_conflict = False
    awaiting_paren_query_start = False
    last_top_kw: str | None = None
    has_dollar = "$" in masked
    failed_dollar_tags: set[str] = set()
    last_dollar_pos_box: list[dict[str, int] | None] = [None]
    no_rbracket_box = [False]
    rbracket_cache = [-1, -2]
    bracket_scan_state = _BracketScanState()
    i = 0

    while i < n:
        ch = masked[i]
        if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and has_dollar):
            awaiting_paren_query_start = False
            i = _skip_sql_quoted_at(masked, i, n, failed_dollar_tags, last_dollar_pos_box)
            if paren_depth == 0:
                stmt_has_tokens = True
                last_top_kw = None
            continue
        if ch == "[" and not _is_array_or_subscript_lbracket(masked, i, stmt_start):
            end_b = _skip_sql_rbracket_at(
                masked,
                i,
                n,
                no_rbracket_box,
                rbracket_cache,
                scan_state=bracket_scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b != -1:
                awaiting_paren_query_start = False
                if paren_depth == 0:
                    stmt_has_tokens = True
                    last_top_kw = None
                i = end_b
                continue
        if ch == "(":
            if paren_depth == 0:
                stmt_has_tokens = True
                last_top_kw = None
                awaiting_paren_query_start = insert_awaiting_source
            paren_depth += 1
            i += 1
            continue
        if ch == ")":
            awaiting_paren_query_start = False
            if paren_depth > 0:
                paren_depth -= 1
            else:
                stmt_has_tokens = True
            if paren_depth == 0:
                last_top_kw = None
            i += 1
            continue
        if ch == ";":
            stmt_end = i + 1
            spans.append((stmt_start, stmt_end))
            stmt_has_tokens = False
            with_awaiting_main_query = False
            insert_awaiting_source = False
            in_insert_stmt = False
            in_merge_stmt = False
            in_on_conflict = False
            awaiting_paren_query_start = False
            last_top_kw = None
            if _is_copy_from_stdin_header(masked, stmt_start, stmt_end):
                end_match = _COPY_END_RE.search(copy_src, stmt_end)
                if end_match is None:
                    stmt_start = n
                    i = n
                    break
                i = end_match.end()
                stmt_start = i
                paren_depth = 0
                continue
            stmt_start = stmt_end
            paren_depth = 0
            i += 1
            continue
        if ch == "\n":
            if paren_depth == 0 and stmt_has_tokens:
                m_bnd = _SQL_STMT_BOUNDARY_RE.match(masked, i + 1)
                if m_bnd is not None and not _is_continuation_boundary(
                    m_bnd.group(1).upper(),
                    with_awaiting_main_query,
                    insert_awaiting_source,
                    last_top_kw,
                ):
                    spans.append((stmt_start, i + 1))
                    stmt_start = i + 1
                    stmt_has_tokens = False
                    with_awaiting_main_query = False
                    insert_awaiting_source = False
                    in_insert_stmt = False
                    in_merge_stmt = False
                    in_on_conflict = False
                    awaiting_paren_query_start = False
                    last_top_kw = None
            i += 1
            continue
        if paren_depth == 0:
            awaiting_paren_query_start = False
            if ch.isalpha() or ch == "_":
                j = i + 1
                while j < n and (masked[j].isalnum() or masked[j] == "_"):
                    j += 1
                if (i == 0 or masked[i - 1] != ".") and 2 <= (j - i) <= 9:
                    word = masked[i:j].upper()
                    if word == "WITH":
                        if not stmt_has_tokens or insert_awaiting_source or last_top_kw in ("AS", "SET_OP"):
                            with_awaiting_main_query = True
                        if not stmt_has_tokens:
                            in_insert_stmt = False
                            in_merge_stmt = False
                            in_on_conflict = False
                        insert_awaiting_source = False
                        last_top_kw = None
                    elif word == "INSERT":
                        with_awaiting_main_query = False
                        insert_awaiting_source = True
                        in_insert_stmt = True
                        if last_top_kw != "MERGE_THEN":
                            in_merge_stmt = False
                        in_on_conflict = False
                        last_top_kw = None
                    elif word == "REPLACE":
                        if _is_replace_into_at(masked, j, n):
                            with_awaiting_main_query = False
                            insert_awaiting_source = True
                            in_insert_stmt = True
                            in_merge_stmt = False
                            in_on_conflict = False
                        last_top_kw = None
                    elif word in _SQL_MAIN_QUERY_KWS:
                        with_awaiting_main_query = False
                        insert_awaiting_source = False
                        if word == "MERGE":
                            in_merge_stmt = True
                            in_insert_stmt = False
                            in_on_conflict = False
                        else:
                            if word != "SELECT":
                                in_insert_stmt = False
                                in_on_conflict = False
                            if not (in_merge_stmt and last_top_kw == "MERGE_THEN" and word in ("UPDATE", "DELETE")):
                                in_merge_stmt = False
                        last_top_kw = None
                    elif word == "VALUES" or (
                        word == "VALUE" and _is_paren_query_start_kw(masked, "VALUE", j, n)
                    ):
                        insert_awaiting_source = False
                        last_top_kw = None
                    elif word == "THEN":
                        last_top_kw = "MERGE_THEN" if in_merge_stmt else None
                    elif word == "ON":
                        last_top_kw = "ON"
                    elif word == "CONFLICT":
                        if in_insert_stmt and last_top_kw == "ON":
                            in_on_conflict = True
                        last_top_kw = None
                    elif word == "DO":
                        if in_on_conflict and last_top_kw != "AS":
                            last_top_kw = "DO"
                        else:
                            last_top_kw = None
                    elif word == "NOTHING":
                        in_on_conflict = False
                        last_top_kw = None
                    elif word == "DUPLICATE":
                        if in_insert_stmt and last_top_kw == "ON":
                            last_top_kw = "DUPLICATE"
                        else:
                            last_top_kw = None
                    elif word == "KEY":
                        if last_top_kw == "DUPLICATE":
                            last_top_kw = "DUPLICATE_KEY"
                        else:
                            last_top_kw = None
                    elif word in _SQL_SET_OP_KWS:
                        last_top_kw = "SET_OP"
                    elif word in _SQL_SET_MODIFIER_KWS:
                        if last_top_kw != "SET_OP":
                            last_top_kw = None
                    elif word == "AS":
                        last_top_kw = "AS"
                    else:
                        last_top_kw = None
                else:
                    last_top_kw = None
                stmt_has_tokens = True
                i = j
                continue
            if not ch.isspace():
                stmt_has_tokens = True
                last_top_kw = None
        elif awaiting_paren_query_start and not ch.isspace():
            awaiting_paren_query_start = False
            if ch.isalpha() or ch == "_":
                j = i + 1
                while j < n and (masked[j].isalnum() or masked[j] == "_"):
                    j += 1
                if (i == 0 or masked[i - 1] != ".") and (j - i) in (4, 5, 6):
                    word = masked[i:j].upper()
                    if _is_paren_query_start_kw(masked, word, j, n):
                        insert_awaiting_source = False
                i = j
                continue
        i += 1

    if stmt_start < n and masked[stmt_start:].strip():
        spans.append((stmt_start, n))
    elif stmt_start < n and not spans:
        spans.append((stmt_start, n))
    return spans


def _has_unquoted_runtime_rows(text: str) -> bool:
    pos = 0
    has_closer = {"]": True, "}": True}
    while pos < len(text):
        m = _UNQUOTED_ROWS_OPEN_RE.search(text, pos)
        if m is None:
            return False
        closer = "]" if m.group(1) == "[" else "}"
        if not has_closer[closer]:
            pos = m.end()
            continue
        close_idx = text.find(closer, m.end())
        if close_idx == -1:
            has_closer[closer] = False
            if not has_closer["]"] and not has_closer["}"]:
                return False
            pos = m.end()
            continue
        if close_idx > m.end():
            return True
        pos = close_idx + 1
    return False


def _has_runtime_email_array(text: str) -> bool:
    if "@" not in text:
        return False
    n = len(text)
    pos = 0
    while pos < n:
        m = _EMAIL_ARRAY_OPEN_RE.search(text, pos)
        if m is None:
            return False
        i = m.end()
        stack: list[str] = [_EMAIL_ARRAY_CLOSE_FOR[m.group(1)]]
        has_at = False
        in_quote: str | None = None
        while i < n and stack:
            ch = text[i]
            if in_quote is not None:
                if ch == "\\" and i + 1 < n:
                    if text[i + 1] == "@":
                        has_at = True
                    i += 2
                    continue
                if ch == in_quote or ch == "\n":
                    in_quote = None
                elif ch == "@":
                    has_at = True
                i += 1
                continue
            if ch == "'" or ch == '"':
                in_quote = ch
            elif ch in _EMAIL_ARRAY_CLOSE_FOR:
                stack.append(_EMAIL_ARRAY_CLOSE_FOR[ch])
            elif ch == stack[-1]:
                stack.pop()
            elif ch == "@":
                has_at = True
            i += 1
        if has_at:
            return True
        if stack:
            return False
        pos = i
    return False


@dataclass(frozen=True)
class EgressRequest:
    """Payload transmitted to a model endpoint under XC-6."""

    endpoint_url: str
    model_name: str
    prompt_version: str
    unit_urn: str
    source_files: dict[str, str]
    schemas: dict[str, str] = field(default_factory=dict)
    extra: dict[str, Any] = field(default_factory=dict)
    environment: str = "otel-demo"


def sanitize_schema_for_egress(path: str, text: str) -> str:
    """Strip DDL user/password statements from SQL schemas so only table/column definitions leave."""
    if path.lower().endswith(".sql"):
        masked = _mask_sql_comments(text, mask_line_comments=True)
        spans = _split_sql_statements(masked, text)
        kept_chunks: list[str] = []
        last = 0
        for start, end in spans:
            if start > last:
                kept_chunks.append(text[last:start])
            if _DDL_USER_ROLE_START_RE.match(masked, start) or _DDL_IDENTIFIED_BY_CLAUSE_RE.search(masked, start, end):
                last = end
                continue
            kept_chunks.append(text[start:end])
            last = end
        if last < len(text):
            kept_chunks.append(text[last:])
        stripped = "".join(kept_chunks)

        lines: list[str] = []
        in_role_ddl = False
        for line in stripped.splitlines():
            if in_role_ddl:
                masked_line = _mask_sql_comments(line, mask_line_comments=True)
                if ";" in masked_line:
                    in_role_ddl = False
                    continue
                if _SQL_STMT_BOUNDARY_RE.match(masked_line) and not _DDL_USER_ROLE_START_RE.match(masked_line):
                    in_role_ddl = False
                else:
                    continue
            if _DDL_USER_ROLE_START_RE.match(line):
                masked_line = _mask_sql_comments(line, mask_line_comments=True)
                if ";" not in masked_line:
                    in_role_ddl = True
                continue
            if (
                re.search(r"\b(?:WITH\s+)?PASSWORD\b", line, re.IGNORECASE)
                or re.search(r"\bIDENTIFIED\s+BY\b", line, re.IGNORECASE)
            ):
                continue
            lines.append(line)
        cleaned = "\n".join(lines)
        cleaned = re.sub(
            r"(?i)(\b(?:PASSWORD|IDENTIFIED\s+BY)\s+)(?:['\"][^'\"]*['\"]|\S+)",
            r"\1'[REDACTED]'",
            cleaned,
        )
        return cleaned
    return text


def _match_sql_numeric_literal_at(
    text: str,
    pos: int,
    limit: int,
    *,
    allow_colon_term: bool = False,
) -> int:
    """Return end index of a SQL numeric literal starting at ``pos`` within ``limit``, or ``-1``."""
    if pos >= limit:
        return -1
    ch = text[pos]
    d_pos = pos + 1 if (ch == "+" or ch == "-") else pos
    if d_pos >= limit:
        return -1
    is_leading_dot = d_pos + 1 < limit and text[d_pos] == "." and ("0" <= text[d_pos + 1] <= "9")
    if not (("0" <= text[d_pos] <= "9") or is_leading_dot):
        return -1

    if (
        text[d_pos] == "0"
        and d_pos + 2 < limit
        and text[d_pos + 1] in ("x", "X")
        and (
            ("0" <= text[d_pos + 2] <= "9")
            or ("a" <= text[d_pos + 2] <= "f")
            or ("A" <= text[d_pos + 2] <= "F")
            or (
                text[d_pos + 2] == "_"
                and d_pos + 3 < limit
                and (
                    ("0" <= text[d_pos + 3] <= "9")
                    or ("a" <= text[d_pos + 3] <= "f")
                    or ("A" <= text[d_pos + 3] <= "F")
                )
            )
        )
    ):
        p = d_pos + 2
        while p < limit:
            cp = text[p]
            if ("0" <= cp <= "9") or ("a" <= cp <= "f") or ("A" <= cp <= "F"):
                p += 1
            elif (
                cp == "_"
                and p + 1 < limit
                and (
                    ("0" <= text[p + 1] <= "9")
                    or ("a" <= text[p + 1] <= "f")
                    or ("A" <= text[p + 1] <= "F")
                )
            ):
                p += 1
            else:
                break
    else:
        if is_leading_dot:
            p = d_pos + 2
            while p < limit and (
                ("0" <= text[p] <= "9")
                or (text[p] == "_" and p + 1 < limit and "0" <= text[p + 1] <= "9")
            ):
                p += 1
        else:
            p = d_pos + 1
            while p < limit and (
                ("0" <= text[p] <= "9")
                or (text[p] == "_" and p + 1 < limit and "0" <= text[p + 1] <= "9")
            ):
                p += 1
            if p + 1 < limit and text[p] == "." and "0" <= text[p + 1] <= "9":
                p += 2
                while p < limit and (
                    ("0" <= text[p] <= "9")
                    or (text[p] == "_" and p + 1 < limit and "0" <= text[p + 1] <= "9")
                ):
                    p += 1
            elif (
                p < limit
                and text[p] == "."
                and (
                    p + 1 == limit
                    or text[p + 1].isspace()
                    or text[p + 1] in _NUMERIC_TERM_CHARS
                    or text[p + 1] in "eE"
                    or (allow_colon_term and text[p + 1] == ":")
                )
            ):
                p += 1
        if p < limit and (text[p] == "e" or text[p] == "E"):
            ep = p + 1
            if ep < limit and (text[ep] == "+" or text[ep] == "-"):
                ep += 1
            if ep < limit and "0" <= text[ep] <= "9":
                p = ep + 1
                while p < limit and (
                    ("0" <= text[p] <= "9")
                    or (text[p] == "_" and p + 1 < limit and "0" <= text[p + 1] <= "9")
                ):
                    p += 1

    if p == limit or text[p].isspace() or text[p] in _NUMERIC_TERM_CHARS or (allow_colon_term and text[p] == ":"):
        return p
    return -1


def _is_numeric_array_body(text: str, start: int, end: int) -> bool:
    """Return True iff ``text[start:end]`` is a standalone SQL numeric literal (optionally cast/arith/commented)."""
    p = start
    while p < end and text[p].isspace():
        p += 1
    if p >= end:
        return True
    num_end = _match_sql_numeric_literal_at(text, p, end, allow_colon_term=True)
    if num_end == -1:
        return False
    q = num_end
    while q < end:
        while q < end and text[q].isspace():
            q += 1
        if q >= end:
            return True
        if text[q] == "/" and q + 1 < end and text[q + 1] == "*":
            depth = 1
            c = q + 2
            while c + 1 < end and depth > 0:
                if text[c] == "/" and text[c + 1] == "*":
                    depth += 1
                    c += 2
                elif text[c] == "*" and text[c + 1] == "/":
                    depth -= 1
                    c += 2
                else:
                    c += 1
            if depth > 0:
                return True
            q = c
            continue
        if text[q] == "-" and q + 1 < end and text[q + 1] == "-":
            nl = text.find("\n", q + 2, end)
            if nl == -1:
                return True
            q = nl + 1
            continue
        if q + 1 < end and text[q] == ":" and text[q + 1] == ":":
            return True
        if text[q] in ("+", "-", "*", "/", "%"):
            q += 1
            while q < end and text[q].isspace():
                q += 1
            nxt_num = _match_sql_numeric_literal_at(text, q, end, allow_colon_term=True)
            if nxt_num == -1:
                return False
            q = nxt_num
            continue
        return False
    return True


@dataclass
class _BracketScanState:
    """Shared O(N) amortized state for ``[`` / ``]`` classification and comment/quote lookaheads."""

    last_squote: int | None = None
    last_dquote: int | None = None
    failed_e_squote: bool = False
    raw_rbracket_q: int = -1
    raw_rbracket_pos: int = -2
    nl_q: int = -1
    nl_pos: int = -2
    unclosed_lbrackets: set[int] = field(default_factory=set)
    failed_body_entries: set[int] = field(default_factory=set)
    unclosed_block_opens: set[int] = field(default_factory=set)
    cmt_end_cache: dict[int, int] = field(default_factory=dict)


def _cached_find_rbracket(text: str, start: int, limit: int, state: _BracketScanState) -> int:
    """Return ``text.find(']', start, limit)`` in O(1) amortized time across monotonic ``start``."""
    if state.raw_rbracket_pos != -2 and start >= state.raw_rbracket_q:
        if state.raw_rbracket_pos == -1 or state.raw_rbracket_pos < limit:
            return state.raw_rbracket_pos
    pos = text.find("]", start, limit)
    state.raw_rbracket_q = start
    state.raw_rbracket_pos = pos
    return pos


def _cached_find_nl(text: str, start: int, limit: int, state: _BracketScanState) -> int:
    """Return ``text.find('\\n', start, limit)`` in O(1) amortized time across monotonic ``start``."""
    if state.nl_pos != -2 and start >= state.nl_q:
        if state.nl_pos == -1 or state.nl_pos < limit:
            return state.nl_pos
    pos = text.find("\n", start, limit)
    state.nl_q = start
    state.nl_pos = pos
    return pos


def _skip_sql_rbracket_at(
    text: str,
    bracket_pos: int,
    limit: int,
    no_rbracket_box: list[bool] | None = None,
    rbracket_cache: list[int] | None = None,
    *,
    scan_state: _BracketScanState | None = None,
    failed_dollar_tags: set[str] | None = None,
    last_dollar_pos_box: list[dict[str, int] | None] | None = None,
) -> int:
    """Return index after matching ``]`` for a T-SQL ``[ident]`` at ``bracket_pos``, or ``-1`` if array/unclosed (O(1) amortized)."""
    if no_rbracket_box is not None and no_rbracket_box[0]:
        return -1
    if rbracket_cache is not None and rbracket_cache[1] == -1 and bracket_pos + 1 >= rbracket_cache[0]:
        if no_rbracket_box is not None:
            no_rbracket_box[0] = True
        return -1

    if scan_state is None:
        scan_state = _BracketScanState()
    if failed_dollar_tags is None:
        failed_dollar_tags = set()
    if last_dollar_pos_box is None:
        last_dollar_pos_box = [None]

    p = bracket_pos + 1
    while p < limit and text[p].isspace():
        p += 1
    p_init = p
    skipped_comment = False
    saw_comment_with_rbracket = False

    while p < limit:
        if text[p].isspace():
            p += 1
            continue
        if text[p] == "/" and p + 1 < limit and text[p + 1] == "*":
            if p in scan_state.unclosed_block_opens:
                break
            cached_end = scan_state.cmt_end_cache.get(p)
            if cached_end is not None and cached_end <= limit:
                cmt_end = cached_end
            else:
                block_stack = [p]
                j = p + 2
                while j + 1 < limit and block_stack:
                    c0 = text[j]
                    if c0 == "/" and text[j + 1] == "*":
                        block_stack.append(j)
                        j += 2
                    elif c0 == "*" and text[j + 1] == "/":
                        open_pos = block_stack.pop()
                        j += 2
                        scan_state.cmt_end_cache[open_pos] = j
                    else:
                        j += 1
                if block_stack:
                    scan_state.unclosed_block_opens.update(block_stack)
                    break
                cmt_end = j
            rbr = _cached_find_rbracket(text, p, limit, scan_state)
            if rbr != -1 and rbr < cmt_end:
                saw_comment_with_rbracket = True
            skipped_comment = True
            p = cmt_end
            continue
        if text[p] == "-" and p + 1 < limit and text[p + 1] == "-":
            nl = _cached_find_nl(text, p + 2, limit, scan_state)
            if nl == -1:
                break
            rbr = _cached_find_rbracket(text, p, limit, scan_state)
            if rbr != -1 and rbr < nl:
                saw_comment_with_rbracket = True
            skipped_comment = True
            p = nl + 1
            continue
        break

    if saw_comment_with_rbracket:
        is_expr_after_cmt = False
        if p < limit:
            c_after = text[p]
            if c_after in ("'", '"', "[", "("):
                is_expr_after_cmt = True
            elif c_after == "$" and _match_dollar_tag(text, p, limit) is not None:
                is_expr_after_cmt = True
            elif c_after in "eEnNbBxX" and p + 1 < limit and text[p + 1] == "'":
                is_expr_after_cmt = True
            elif _match_sql_numeric_literal_at(text, p, limit, allow_colon_term=True) != -1:
                is_expr_after_cmt = True
        if not is_expr_after_cmt:
            p = p_init
            skipped_comment = False

    if p >= limit:
        if not skipped_comment:
            if no_rbracket_box is not None:
                no_rbracket_box[0] = True
            if rbracket_cache is not None:
                rbracket_cache[0] = bracket_pos + 1
                rbracket_cache[1] = -1
        return -1

    if _cached_find_rbracket(text, p, limit, scan_state) == -1:
        if not skipped_comment:
            if no_rbracket_box is not None:
                no_rbracket_box[0] = True
            if rbracket_cache is not None:
                rbracket_cache[0] = p
                rbracket_cache[1] = -1
        return -1

    first_ch = text[p]
    if first_ch in ("'", '"', "[", "(", "]"):
        return -1

    if p in scan_state.failed_body_entries:
        return -1

    if first_ch == "$":
        tag = _match_dollar_tag(text, p, limit)
        if tag is not None:
            last_dollar_pos = last_dollar_pos_box[0]
            if tag not in failed_dollar_tags and not (
                last_dollar_pos is not None and last_dollar_pos.get(tag, -1) <= p
            ):
                end_dq = text.find(tag, p + len(tag), limit)
                if end_dq != -1:
                    return -1
                failed_dollar_tags.add(tag)
                if last_dollar_pos is None:
                    last_dollar_pos_box[0] = _index_last_dollar_tags(text, p + len(tag), limit)

    content_start = p
    starts_with_num = _match_sql_numeric_literal_at(text, content_start, limit, allow_colon_term=True) != -1
    has_lparen = False
    paren_depth = 0
    has_unmatched_rparen = False
    has_paren_numeric = False
    q = p

    def _fail_body() -> int:
        if not starts_with_num and paren_depth == 0 and not has_lparen and not has_unmatched_rparen:
            scan_state.failed_body_entries.add(content_start)
        return -1

    while q < limit:
        if (
            q in scan_state.failed_body_entries
            and not starts_with_num
            and paren_depth == 0
            and not has_lparen
            and not has_unmatched_rparen
        ):
            return _fail_body()
        ch = text[q]
        if ch == "]":
            if q + 1 < limit and text[q + 1] == "]":
                q += 2
                continue
            if has_lparen and paren_depth == 0 and not has_unmatched_rparen and has_paren_numeric:
                return -1
            if _is_numeric_array_body(text, content_start, q):
                return -1
            return q + 1
        if ch == "[" or ch == ",":
            return _fail_body()
        if ch == "(":
            has_lparen = True
            paren_depth += 1
            q += 1
            continue
        if ch == ")":
            if paren_depth > 0:
                paren_depth -= 1
            else:
                has_unmatched_rparen = True
            q += 1
            continue
        if ch == "'":
            is_sep = q > content_start and not (text[q - 1].isalnum() or text[q - 1] in ("_", "$", "#"))
            is_pref = (
                (not is_sep)
                and q > content_start
                and text[q - 1] in "eEnNbBxX"
                and (q - 1 == content_start or not (text[q - 2].isalnum() or text[q - 2] in ("_", "$", "#")))
            )
            if is_sep or is_pref:
                if scan_state.last_squote is None:
                    scan_state.last_squote = text.rfind("'", 0, limit)
                if q < scan_state.last_squote:
                    if _is_pg_escape_string(text, q):
                        if not scan_state.failed_e_squote:
                            k_sq = q + 1
                            while k_sq < limit:
                                c_sq = text[k_sq]
                                if c_sq == "\\" and k_sq + 1 < limit:
                                    k_sq += 2
                                elif c_sq == "'":
                                    if k_sq + 1 < limit and text[k_sq + 1] == "'":
                                        k_sq += 2
                                    else:
                                        return _fail_body()
                                else:
                                    k_sq += 1
                            scan_state.failed_e_squote = True
                    else:
                        pos_sq = q + 1
                        while pos_sq < limit:
                            end_sq = text.find("'", pos_sq, limit)
                            if end_sq == -1:
                                break
                            if end_sq + 1 < limit and text[end_sq + 1] == "'":
                                pos_sq = end_sq + 2
                                continue
                            return _fail_body()
            q += 1
            continue
        if ch == '"':
            if q > content_start and not (text[q - 1].isalnum() or text[q - 1] in ("_", "$", "#")):
                if scan_state.last_dquote is None:
                    scan_state.last_dquote = text.rfind('"', 0, limit)
                if q < scan_state.last_dquote:
                    pos_dq = q + 1
                    while pos_dq < limit:
                        end_dq = text.find('"', pos_dq, limit)
                        if end_dq == -1:
                            break
                        if end_dq + 1 < limit and text[end_dq + 1] == '"':
                            pos_dq = end_dq + 2
                            continue
                        return _fail_body()
            q += 1
            continue
        if ch == "$":
            tag = _match_dollar_tag(text, q, limit)
            if tag is not None:
                last_dollar_pos = last_dollar_pos_box[0]
                if tag not in failed_dollar_tags and not (
                    last_dollar_pos is not None and last_dollar_pos.get(tag, -1) <= q
                ):
                    end_dq = text.find(tag, q + len(tag), limit)
                    if end_dq != -1:
                        return _fail_body()
                    failed_dollar_tags.add(tag)
                    if last_dollar_pos is None:
                        last_dollar_pos_box[0] = _index_last_dollar_tags(text, q + len(tag), limit)
                q += len(tag)
                continue
        if (
            paren_depth > 0
            and not has_paren_numeric
            and (ch == "+" or ch == "-" or ch == "." or ("0" <= ch <= "9"))
            and (q == content_start or not (text[q - 1].isalnum() or text[q - 1] in "_$."))
        ):
            if _match_sql_numeric_literal_at(text, q, limit, allow_colon_term=True) != -1:
                has_paren_numeric = True
        q += 1

    if not skipped_comment:
        if no_rbracket_box is not None:
            no_rbracket_box[0] = True
        if rbracket_cache is not None:
            rbracket_cache[0] = bracket_pos + 1
            rbracket_cache[1] = -1
    return _fail_body()


def _find_sql_closing_rbracket(
    text: str,
    start: int,
    has_dollar: bool,
    failed_dollar_tags: set[str],
    last_dollar_pos_box: list[dict[str, int] | None],
    no_rbracket_box: list[bool] | None = None,
    rbracket_cache: list[int] | None = None,
    scan_state: _BracketScanState | None = None,
) -> int:
    """Find the matching ``]`` for an array/subscript ``[`` ending at ``start`` in O(N) amortized time."""
    if scan_state is None:
        scan_state = _BracketScanState()
    if (start - 1) in scan_state.unclosed_lbrackets:
        return -1
    n = len(text)
    if no_rbracket_box is None:
        no_rbracket_box = [False]
    depth_stack: list[int] = [start - 1]
    i = start
    while i < n:
        ch = text[i]
        if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and has_dollar):
            i = _skip_sql_quoted_at(text, i, n, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "[":
            if not _is_array_or_subscript_lbracket(text, i, start):
                end_b = _skip_sql_rbracket_at(
                    text,
                    i,
                    n,
                    no_rbracket_box,
                    rbracket_cache,
                    scan_state=scan_state,
                    failed_dollar_tags=failed_dollar_tags,
                    last_dollar_pos_box=last_dollar_pos_box,
                )
                if end_b != -1:
                    i = end_b
                    continue
            depth_stack.append(i)
        elif ch == "]":
            depth_stack.pop()
            if not depth_stack:
                return i
        i += 1
    scan_state.unclosed_lbrackets.update(depth_stack)
    return -1


def _find_sql_closing_paren(
    text: str,
    start: int,
    has_dollar: bool,
    failed_dollar_tags: set[str],
    last_dollar_pos_box: list[dict[str, int] | None],
    no_rbracket_box: list[bool] | None = None,
    rbracket_cache: list[int] | None = None,
    unclosed_lparens_box: list[set[int]] | None = None,
    scan_state: _BracketScanState | None = None,
) -> int:
    """Find the matching ``)`` for an opening ``(`` ending at ``start``, skipping SQL quotes in O(N) time."""
    if unclosed_lparens_box is not None and (start - 1) in unclosed_lparens_box[0]:
        return -1
    n = len(text)
    if no_rbracket_box is None:
        no_rbracket_box = [False]
    if scan_state is None:
        scan_state = _BracketScanState()
    depth_stack: list[int] = [start - 1]
    i = start
    while i < n:
        ch = text[i]
        if ch == "'" or ch == '"' or (ch == "$" and has_dollar):
            i = _skip_sql_quoted_at(text, i, n, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "`":
            i += 1
            while i < n:
                if text[i] == "`":
                    if i + 1 < n and text[i + 1] == "`":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            continue
        if ch == "[" and not _is_array_or_subscript_lbracket(text, i, 0):
            end_b = _skip_sql_rbracket_at(
                text,
                i,
                n,
                no_rbracket_box,
                rbracket_cache,
                scan_state=scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b != -1:
                i = end_b
                continue
            i += 1
            continue
        if ch == "(":
            depth_stack.append(i)
        elif ch == ")":
            depth_stack.pop()
            if not depth_stack:
                return i
        i += 1
    if unclosed_lparens_box is not None:
        unclosed_lparens_box[0].update(depth_stack)
    return -1


def _extract_set_lhs_col(lhs: str) -> str:
    s = lhs.strip()
    n = len(s)
    last_dot = -1
    i = 0
    while i < n:
        ch = s[i]
        if ch == '"':
            i += 1
            while i < n:
                if s[i] == '"':
                    if i + 1 < n and s[i + 1] == '"':
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            continue
        if ch == "`":
            i += 1
            while i < n:
                if s[i] == "`":
                    if i + 1 < n and s[i + 1] == "`":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            continue
        if ch == "[":
            i += 1
            while i < n:
                if s[i] == "]":
                    if i + 1 < n and s[i + 1] == "]":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            continue
        if ch == ".":
            last_dot = i
        i += 1
    if last_dot != -1:
        s = s[last_dot + 1 :].strip()
    if len(s) >= 2:
        if s[0] == '"' and s[-1] == '"':
            s = s[1:-1].replace('""', '"')
        elif s[0] == "`" and s[-1] == "`":
            s = s[1:-1].replace("``", "`")
        elif s[0] == "[" and s[-1] == "]":
            s = s[1:-1].replace("]]", "]")
    return s


def _extract_set_lhs_cols(lhs: str) -> list[str]:
    s = lhs.strip()
    if len(s) >= 2 and s[0] == "(" and s[-1] == ")":
        inner = s[1:-1]
        cols: list[str] = []
        n = len(inner)
        depth = 0
        seg_start = 0
        i = 0
        while i < n:
            ch = inner[i]
            if ch == '"':
                i += 1
                while i < n:
                    if inner[i] == '"':
                        if i + 1 < n and inner[i + 1] == '"':
                            i += 2
                        else:
                            i += 1
                            break
                    else:
                        i += 1
                continue
            if ch == "`":
                i += 1
                while i < n:
                    if inner[i] == "`":
                        if i + 1 < n and inner[i + 1] == "`":
                            i += 2
                        else:
                            i += 1
                            break
                    else:
                        i += 1
                continue
            if ch == "[":
                i += 1
                while i < n:
                    if inner[i] == "]":
                        if i + 1 < n and inner[i + 1] == "]":
                            i += 2
                        else:
                            i += 1
                            break
                    else:
                        i += 1
                continue
            if ch == "(":
                depth += 1
            elif ch == ")":
                if depth == 0:
                    return [_extract_set_lhs_col(s)]
                depth -= 1
            elif ch == "," and depth == 0:
                cols.append(_extract_set_lhs_col(inner[seg_start:i]))
                seg_start = i + 1
            i += 1
        if depth == 0:
            cols.append(_extract_set_lhs_col(inner[seg_start:]))
            return cols
    return [_extract_set_lhs_col(s)]


def _parse_single_sql_ident_until_rparen(
    text: str,
    pos: int,
    limit: int,
    no_rbracket_box: list[bool] | None = None,
    rbracket_cache: list[int] | None = None,
    scan_state: _BracketScanState | None = None,
    failed_dollar_tags: set[str] | None = None,
    last_dollar_pos_box: list[dict[str, int] | None] | None = None,
) -> int:
    """If ``text[pos:limit]`` starts with a single (optionally qualified) SQL identifier followed by ``)``, return index after ``)``."""
    p = pos
    while True:
        while p < limit and text[p].isspace():
            p += 1
        if p >= limit:
            return -1
        ch = text[p]
        if ch == '"':
            p += 1
            while p < limit:
                if text[p] == '"':
                    if p + 1 < limit and text[p + 1] == '"':
                        p += 2
                    else:
                        p += 1
                        break
                else:
                    p += 1
            else:
                return -1
        elif ch == "`":
            p += 1
            while p < limit:
                if text[p] == "`":
                    if p + 1 < limit and text[p + 1] == "`":
                        p += 2
                    else:
                        p += 1
                        break
                else:
                    p += 1
            else:
                return -1
        elif ch == "[":
            end_b = _skip_sql_rbracket_at(
                text,
                p,
                limit,
                no_rbracket_box,
                rbracket_cache,
                scan_state=scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b == -1:
                return -1
            p = end_b
        elif ch.isalpha() or ch == "_":
            p += 1
            while p < limit and (text[p].isalnum() or text[p] == "_"):
                p += 1
        else:
            return -1
        while p < limit and text[p].isspace():
            p += 1
        if p < limit and text[p] == ".":
            p += 1
            continue
        if p < limit and text[p] == ")":
            return p + 1
        return -1


def _rewrite_mysql_values_col_refs(rhs: str) -> str:
    """Replace MySQL ``VALUES(col)`` column references with ``EXCLUDED_COL`` outside quotes in O(N) time."""
    m = len(rhs)
    has_dollar = "$" in rhs
    failed_dollar_tags: set[str] = set()
    last_dollar_pos_box: list[dict[str, int] | None] = [None]
    no_rbracket_box = [False]
    rbracket_cache = [-1, -2]
    bracket_scan_state = _BracketScanState()
    parts: list[str] = []
    last = 0
    i = 0
    while i < m:
        ch = rhs[i]
        if ch == "'" or ch == '"' or (ch == "$" and has_dollar):
            i = _skip_sql_quoted_at(rhs, i, m, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "`":
            i += 1
            while i < m:
                if rhs[i] == "`":
                    if i + 1 < m and rhs[i + 1] == "`":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            continue
        if (ch == "v" or ch == "V") and (i == 0 or not (rhs[i - 1].isalnum() or rhs[i - 1] in "_.")):
            if (
                i + 6 <= m
                and rhs[i : i + 6].upper() == "VALUES"
                and (i + 6 == m or not (rhs[i + 6].isalnum() or rhs[i + 6] == "_"))
            ):
                p = i + 6
                while p < m and rhs[p].isspace():
                    p += 1
                if p < m and rhs[p] == "(":
                    end_pos = _parse_single_sql_ident_until_rparen(
                        rhs,
                        p + 1,
                        m,
                        no_rbracket_box,
                        rbracket_cache,
                        bracket_scan_state,
                        failed_dollar_tags,
                        last_dollar_pos_box,
                    )
                    if end_pos != -1:
                        parts.append(rhs[last:i])
                        parts.append("EXCLUDED_COL")
                        last = end_pos
                        i = end_pos
                        continue
                    i = p + 1
                    continue
                i = p
                continue
        i += 1
    if last == 0:
        return rhs
    parts.append(rhs[last:])
    return "".join(parts)


def _skip_sql_table_name(
    stmt: str,
    pos: int,
    limit: int,
    no_rbracket_box: list[bool],
    rbracket_cache: list[int] | None = None,
    scan_state: _BracketScanState | None = None,
    failed_dollar_tags: set[str] | None = None,
    last_dollar_pos_box: list[dict[str, int] | None] | None = None,
) -> int:
    """Skip an optionally schema-qualified SQL table identifier starting at ``pos`` in O(1) amortized time."""

    def _skip_ident_seg(p: int) -> int:
        while p < limit and stmt[p].isspace():
            p += 1
        if p >= limit:
            return -1
        ch = stmt[p]
        if ch == '"':
            p += 1
            while p < limit:
                if stmt[p] == '"':
                    if p + 1 < limit and stmt[p + 1] == '"':
                        p += 2
                    else:
                        return p + 1
                else:
                    p += 1
            return -1
        if ch == "`":
            p += 1
            while p < limit:
                if stmt[p] == "`":
                    if p + 1 < limit and stmt[p + 1] == "`":
                        p += 2
                    else:
                        return p + 1
                else:
                    p += 1
            return -1
        if ch == "[":
            return _skip_sql_rbracket_at(
                stmt,
                p,
                limit,
                no_rbracket_box,
                rbracket_cache,
                scan_state=scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
        q = p
        while q < limit and not stmt[q].isspace() and stmt[q] not in '().=`"[];,':
            q += 1
        return q if q > p else -1

    p = _skip_ident_seg(pos)
    if p == -1:
        return -1
    saw_omitted_seg = False
    while True:
        q = p
        while q < limit and stmt[q].isspace():
            q += 1
        if q < limit and stmt[q] == ".":
            nxt = q + 1
            while nxt < limit and stmt[nxt].isspace():
                nxt += 1
            if nxt < limit and stmt[nxt] == ".":
                if saw_omitted_seg:
                    return -1
                saw_omitted_seg = True
                p = _skip_ident_seg(nxt + 1)
            else:
                p = _skip_ident_seg(q + 1)
            if p == -1:
                return -1
            continue
        break
    return p


def _skip_optional_partition_clause(
    stmt: str,
    pos: int,
    limit: int,
    has_dollar: bool,
    failed_dollar_tags: set[str],
    last_dollar_pos_box: list[dict[str, int] | None],
    no_rbracket_box: list[bool] | None = None,
    rbracket_cache: list[int] | None = None,
    unclosed_lparens_box: list[set[int]] | None = None,
    scan_state: _BracketScanState | None = None,
) -> tuple[int, bool]:
    """Skip optional MySQL ``PARTITION (...)`` clause after a table name."""
    p = pos
    while p < limit and stmt[p].isspace():
        p += 1
    if (
        p + 9 <= limit
        and stmt[p : p + 9].upper() == "PARTITION"
        and (p + 9 == limit or not (stmt[p + 9].isalnum() or stmt[p + 9] == "_"))
        and (p > pos or (pos > 0 and stmt[pos - 1] in ('"', "`", "]")))
    ):
        q = p + 9
        while q < limit and stmt[q].isspace():
            q += 1
        if q < limit and stmt[q] == "(":
            close_p = _find_sql_closing_paren(
                stmt,
                q + 1,
                has_dollar,
                failed_dollar_tags,
                last_dollar_pos_box,
                no_rbracket_box,
                rbracket_cache,
                unclosed_lparens_box,
                scan_state=scan_state,
            )
            if close_p == -1:
                return -1, False
            return close_p + 1, True
    return pos, False


def _skip_optional_table_alias(
    stmt: str,
    pos: int,
    limit: int,
    no_rbracket_box: list[bool],
    rbracket_cache: list[int] | None = None,
    scan_state: _BracketScanState | None = None,
    failed_dollar_tags: set[str] | None = None,
    last_dollar_pos_box: list[dict[str, int] | None] | None = None,
) -> tuple[int, bool]:
    """Skip optional ``[AS] <alias>`` after a table name in ``INSERT``/``REPLACE`` without consuming SQL keywords."""

    def _skip_alias_ident(start_p: int) -> int:
        if start_p >= limit:
            return -1
        c0 = stmt[start_p]
        if c0 == '"':
            q = start_p + 1
            while q < limit:
                if stmt[q] == '"':
                    if q + 1 < limit and stmt[q + 1] == '"':
                        q += 2
                    else:
                        return q + 1
                else:
                    q += 1
            return -1
        if c0 == "`":
            q = start_p + 1
            while q < limit:
                end_bt = stmt.find("`", q, limit)
                if end_bt == -1:
                    return -1
                if end_bt + 1 < limit and stmt[end_bt + 1] == "`":
                    q = end_bt + 2
                    continue
                return end_bt + 1
            return -1
        if c0 == "[":
            return _skip_sql_rbracket_at(
                stmt,
                start_p,
                limit,
                no_rbracket_box,
                rbracket_cache,
                scan_state=scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
        if c0.isalpha() or c0 == "_":
            q = start_p + 1
            while q < limit and (stmt[q].isalnum() or stmt[q] in ("_", "$", "#")):
                q += 1
            if stmt[start_p:q].upper() in _NON_ALIAS_SQL_KEYWORDS:
                return -1
            return q
        return -1

    p = pos
    while p < limit and stmt[p].isspace():
        p += 1
    if p >= limit:
        return pos, False
    has_sep = p > pos or (pos > 0 and stmt[pos - 1] in ('"', "`", "]"))
    if not has_sep:
        return pos, False

    if (
        p + 2 <= limit
        and stmt[p : p + 2].upper() == "AS"
        and (p + 2 == limit or not (stmt[p + 2].isalnum() or stmt[p + 2] == "_"))
    ):
        q = p + 2
        while q < limit and stmt[q].isspace():
            q += 1
        if q >= limit:
            return pos, False
        if q == p + 2 and stmt[q] not in ('"', "`", "["):
            return pos, False
        end_alias = _skip_alias_ident(q)
        if end_alias != -1:
            return end_alias, True
        return pos, False

    end_alias = _skip_alias_ident(p)
    if end_alias != -1:
        return end_alias, True
    return pos, False


def _match_insert_set_end(
    stmt: str,
    pos: int,
    limit: int,
    no_rbracket_box: list[bool],
    has_dollar: bool = False,
    failed_dollar_tags: set[str] | None = None,
    last_dollar_pos_box: list[dict[str, int] | None] | None = None,
    rbracket_cache: list[int] | None = None,
    unclosed_lparens_box: list[set[int]] | None = None,
    scan_state: _BracketScanState | None = None,
) -> int:
    """Match ``INSERT/REPLACE ... INTO <tbl> [PARTITION (...)] [[AS] alias] SET`` at ``pos`` in O(1) amortized time."""
    m = _INSERT_SET_HEAD_RE.match(stmt, pos, limit)
    if m is None:
        return -1

    p = _skip_sql_table_name(
        stmt,
        m.end(),
        limit,
        no_rbracket_box,
        rbracket_cache,
        scan_state,
        failed_dollar_tags,
        last_dollar_pos_box,
    )
    if p == -1:
        return -1

    if failed_dollar_tags is None:
        failed_dollar_tags = set()
    if last_dollar_pos_box is None:
        last_dollar_pos_box = [None]
    p_after_part, skipped_part = _skip_optional_partition_clause(
        stmt,
        p,
        limit,
        has_dollar,
        failed_dollar_tags,
        last_dollar_pos_box,
        no_rbracket_box,
        rbracket_cache,
        unclosed_lparens_box,
        scan_state=scan_state,
    )
    if p_after_part == -1:
        return -1
    p, skipped_alias = _skip_optional_table_alias(
        stmt,
        p_after_part,
        limit,
        no_rbracket_box,
        rbracket_cache,
        scan_state,
        failed_dollar_tags,
        last_dollar_pos_box,
    )
    p_after_part2, skipped_part2 = _skip_optional_partition_clause(
        stmt,
        p,
        limit,
        has_dollar,
        failed_dollar_tags,
        last_dollar_pos_box,
        no_rbracket_box,
        rbracket_cache,
        unclosed_lparens_box,
        scan_state=scan_state,
    )
    if p_after_part2 == -1:
        return -1
    p = p_after_part2
    skipped_any = skipped_part or skipped_alias or skipped_part2

    q = p
    while q < limit and stmt[q].isspace():
        q += 1
    if (
        (q > p or skipped_any or stmt[p - 1] in ('"', "`", "]"))
        and q + 3 <= limit
        and stmt[q : q + 3].upper() == "SET"
        and (q + 3 == limit or not (stmt[q + 3].isalnum() or stmt[q + 3] == "_"))
    ):
        return q + 3
    return -1


def _check_insert_set_assignments(
    label: str,
    path: str,
    stmt: str,
    set_end: int,
    *,
    limit: int | None = None,
    stop_on_unmatched_rparen: bool = False,
    stop_on_when: bool = False,
    is_odku: bool = False,
    is_merge: bool = False,
    stmt_has_source_query: bool | None = None,
    stmt_analysis_box: list[_StmtSelectAnalysis | None] | None = None,
    has_dollar: bool | None = None,
    failed_dollar_tags: set[str] | None = None,
    last_dollar_pos_box: list[dict[str, int] | None] | None = None,
    no_rbracket_box: list[bool] | None = None,
    rbracket_cache: list[int] | None = None,
    scan_state: _BracketScanState | None = None,
) -> int:
    """Inspect ``INSERT ... SET`` / ``ON DUPLICATE KEY UPDATE`` / ``DO UPDATE SET`` / ``MERGE ... THEN UPDATE SET`` in O(N) time."""
    n = len(stmt) if limit is None else min(len(stmt), limit)
    if is_merge:
        if stmt_has_source_query is None:
            lowered = stmt[:n].lower()
            stmt_has_source_query = ("select" in lowered) or ("value" in lowered)
        if stmt_analysis_box is None:
            stmt_analysis_box = [None]
    if has_dollar is None:
        has_dollar = stmt.find("$", 0, n) != -1
    if failed_dollar_tags is None:
        failed_dollar_tags = set()
    if last_dollar_pos_box is None:
        last_dollar_pos_box = [None]
    if no_rbracket_box is None:
        no_rbracket_box = [False]
    if rbracket_cache is None:
        rbracket_cache = [-1, -2]
    if scan_state is None:
        scan_state = _BracketScanState()
    depth = 0
    case_depth = 0
    seg_start = set_end
    eq_pos: int | None = None
    cur_is_odku = is_odku
    i = set_end

    def _check_segment(s_start: int, s_end: int, eq_idx: int | None, segment_is_odku: bool) -> None:
        if eq_idx is None or eq_idx <= s_start:
            return
        lhs_cols = _extract_set_lhs_cols(stmt[s_start:eq_idx])
        if any(_SENSITIVE_COL_RE.search(col) for col in lhs_cols):
            rhs = stmt[eq_idx + 1 : s_end].strip()
            if not rhs:
                return
            if segment_is_odku and "values" in rhs.lower():
                rhs = _rewrite_mysql_values_col_refs(rhs)
            if (
                _HAS_LITERAL_HINT_RE.search(rhs) is not None or "values" in rhs.lower()
            ) and _has_literal_in_any_select_projection(f"SELECT {rhs}"):
                raise EgressPolicyViolation(
                    f"XC-6 egress blocked: SQL INSERT sensitive column row detected in {label} ({path})"
                )
            if is_merge and stmt_has_source_query:
                if stmt_analysis_box[0] is None:
                    stmt_analysis_box[0] = _analyze_stmt_select_and_values(stmt)
                if (
                    stmt_analysis_box[0].any_select_has_literal
                    or stmt_analysis_box[0].any_nested_values_has_tuple
                ):
                    raise EgressPolicyViolation(
                        f"XC-6 egress blocked: SQL INSERT sensitive column row detected in {label} ({path})"
                    )

    while i < n:
        ch = stmt[i]
        if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and has_dollar):
            i = _skip_sql_quoted_at(stmt, i, n, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "[":
            if not _is_array_or_subscript_lbracket(stmt, i, 0):
                end_b = _skip_sql_rbracket_at(
                    stmt,
                    i,
                    n,
                    no_rbracket_box,
                    rbracket_cache,
                    scan_state=scan_state,
                    failed_dollar_tags=failed_dollar_tags,
                    last_dollar_pos_box=last_dollar_pos_box,
                )
                if end_b != -1:
                    i = end_b
                    continue
            close_b = _find_sql_closing_rbracket(
                stmt,
                i + 1,
                has_dollar,
                failed_dollar_tags,
                last_dollar_pos_box,
                no_rbracket_box,
                rbracket_cache,
                scan_state=scan_state,
            )
            if close_b != -1:
                i = close_b + 1
                continue
            i += 1
            continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            if depth == 0:
                if stop_on_unmatched_rparen:
                    _check_segment(seg_start, i, eq_pos, cur_is_odku)
                    return i
            else:
                depth -= 1
            i += 1
            continue
        if depth == 0:
            if ch == "=" and eq_pos is None:
                eq_pos = i
                i += 1
                continue
            if ch == ",":
                _check_segment(seg_start, i, eq_pos, cur_is_odku)
                seg_start = i + 1
                eq_pos = None
                i += 1
                continue
            if ch == ";":
                _check_segment(seg_start, i, eq_pos, cur_is_odku)
                return i
            if (ch.isalpha() or ch == "_") and (i == set_end or not (stmt[i - 1].isalnum() or stmt[i - 1] in "_.")):
                j = i + 1
                while j < n and (stmt[j].isalnum() or stmt[j] == "_"):
                    j += 1
                word = stmt[i:j].upper()
                if word == "CASE":
                    case_depth += 1
                elif word == "END" and case_depth > 0:
                    case_depth -= 1
                elif stop_on_when and word == "WHEN" and case_depth == 0:
                    _check_segment(seg_start, i, eq_pos, cur_is_odku)
                    return i
                if word in ("RETURNING", "WHERE"):
                    _check_segment(seg_start, i, eq_pos, cur_is_odku)
                    return i
                if word == "ON":
                    m_odku = _ON_DUPLICATE_KEY_UPDATE_RE.match(stmt, j, n)
                    if m_odku is not None:
                        _check_segment(seg_start, i, eq_pos, cur_is_odku)
                        i = m_odku.end()
                        seg_start = i
                        eq_pos = None
                        cur_is_odku = True
                        continue
                if word == "DO":
                    m_du = _UPDATE_SET_AFTER_DO_RE.match(stmt, j, n)
                    if m_du is not None:
                        _check_segment(seg_start, i, eq_pos, cur_is_odku)
                        i = m_du.end()
                        seg_start = i
                        eq_pos = None
                        cur_is_odku = False
                        continue
                i = j
                continue
        i += 1
    _check_segment(seg_start, n, eq_pos, cur_is_odku)
    return n


def _check_insert_set_and_upsert_clauses(
    label: str,
    path: str,
    stmt: str,
    *,
    has_dollar: bool,
    failed_dollar_tags: set[str],
    last_dollar_pos_box: list[dict[str, int] | None],
    is_merge: bool = False,
    stmt_has_source_query: bool | None = None,
    stmt_analysis_box: list[_StmtSelectAnalysis | None] | None = None,
) -> None:
    """Inspect all ``INSERT/REPLACE ... SET``, ``ON DUPLICATE KEY UPDATE``, ``DO UPDATE SET``, and ``MERGE ... THEN UPDATE SET`` clauses in O(N) time."""
    stmt_lower = stmt.lower()
    has_set = "set" in stmt_lower
    has_update = "update" in stmt_lower
    if not has_set and not has_update:
        return
    if is_merge and stmt_has_source_query is None:
        stmt_has_source_query = ("select" in stmt_lower) or ("value" in stmt_lower)
    if stmt_analysis_box is None:
        stmt_analysis_box = [None]

    n = len(stmt)
    no_rbracket_box = [False]
    rbracket_cache = [-1, -2]
    unclosed_lparens_box: list[set[int]] = [set()]
    bracket_scan_state = _BracketScanState()
    depth = 0
    i = 0
    while i < n:
        ch = stmt[i]
        if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and has_dollar):
            i = _skip_sql_quoted_at(stmt, i, n, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "[" and not _is_array_or_subscript_lbracket(stmt, i, 0):
            end_b = _skip_sql_rbracket_at(
                stmt,
                i,
                n,
                no_rbracket_box,
                rbracket_cache,
                scan_state=bracket_scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b != -1:
                i = end_b
                continue
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            if depth > 0:
                depth -= 1
            i += 1
            continue
        if ch == ";":
            depth = 0
            i += 1
            continue
        if (ch.isalpha() or ch == "_") and (i == 0 or not (stmt[i - 1].isalnum() or stmt[i - 1] in "_.")):
            if has_set and ch in ("i", "I", "r", "R"):
                set_end = _match_insert_set_end(
                    stmt,
                    i,
                    n,
                    no_rbracket_box,
                    has_dollar,
                    failed_dollar_tags,
                    last_dollar_pos_box,
                    rbracket_cache,
                    unclosed_lparens_box,
                    scan_state=bracket_scan_state,
                )
                if set_end != -1:
                    i = _check_insert_set_assignments(
                        label,
                        path,
                        stmt,
                        set_end,
                        limit=n,
                        stop_on_unmatched_rparen=(depth > 0),
                        is_odku=False,
                        has_dollar=has_dollar,
                        failed_dollar_tags=failed_dollar_tags,
                        last_dollar_pos_box=last_dollar_pos_box,
                        no_rbracket_box=no_rbracket_box,
                        rbracket_cache=rbracket_cache,
                        scan_state=bracket_scan_state,
                    )
                    continue
            if has_update and ch in ("o", "O", "d", "D"):
                m_up = (
                    _ON_DUPLICATE_KEY_UPDATE_WORD_RE.match(stmt, i, n)
                    if ch in ("o", "O")
                    else (_DO_UPDATE_SET_WORD_RE.match(stmt, i, n) if has_set else None)
                )
                if m_up is not None:
                    i = _check_insert_set_assignments(
                        label,
                        path,
                        stmt,
                        m_up.end(),
                        limit=n,
                        stop_on_unmatched_rparen=(depth > 0),
                        is_odku=(ch in ("o", "O")),
                        has_dollar=has_dollar,
                        failed_dollar_tags=failed_dollar_tags,
                        last_dollar_pos_box=last_dollar_pos_box,
                        no_rbracket_box=no_rbracket_box,
                        rbracket_cache=rbracket_cache,
                        scan_state=bracket_scan_state,
                    )
                    continue
            if is_merge and has_update and has_set and ch in ("t", "T"):
                m_then_up = _THEN_UPDATE_SET_RE.match(stmt, i, n)
                if m_then_up is not None:
                    i = _check_insert_set_assignments(
                        label,
                        path,
                        stmt,
                        m_then_up.end(),
                        limit=n,
                        stop_on_unmatched_rparen=(depth > 0),
                        stop_on_when=True,
                        is_odku=False,
                        is_merge=True,
                        stmt_has_source_query=stmt_has_source_query,
                        stmt_analysis_box=stmt_analysis_box,
                        has_dollar=has_dollar,
                        failed_dollar_tags=failed_dollar_tags,
                        last_dollar_pos_box=last_dollar_pos_box,
                        no_rbracket_box=no_rbracket_box,
                        rbracket_cache=rbracket_cache,
                        scan_state=bracket_scan_state,
                    )
                    continue
            j = i + 1
            while j < n and (stmt[j].isalnum() or stmt[j] == "_"):
                j += 1
            i = j
            continue
        i += 1


def _scan_tsql_output_clause(
    stmt: str,
    scan_pos: int,
    has_dollar: bool,
    failed_dollar_tags: set[str],
    last_dollar_pos_box: list[dict[str, int] | None],
    no_rbracket_box: list[bool],
    rbracket_cache: list[int] | None = None,
    unclosed_lparens_box: list[set[int]] | None = None,
    scan_state: _BracketScanState | None = None,
) -> tuple[int, str] | None:
    """Scan optional T-SQL ``OUTPUT ... [INTO ...]`` clause at ``scan_pos`` in O(N) time."""
    n = len(stmt)
    if not (
        scan_pos + 6 <= n
        and stmt[scan_pos : scan_pos + 6].upper() == "OUTPUT"
        and (scan_pos + 6 == n or not (stmt[scan_pos + 6].isalnum() or stmt[scan_pos + 6] == "_"))
    ):
        return None

    if scan_state is None:
        scan_state = _BracketScanState()
    body_start = scan_pos + 6
    depth = 0
    into_pos: int | None = None
    k = body_start
    while k < n:
        ch = stmt[k]
        if ch == "'" or ch == '"' or (ch == "$" and has_dollar):
            k = _skip_sql_quoted_at(stmt, k, n, failed_dollar_tags, last_dollar_pos_box)
            continue
        if ch == "`":
            k += 1
            while k < n:
                if stmt[k] == "`":
                    if k + 1 < n and stmt[k + 1] == "`":
                        k += 2
                    else:
                        k += 1
                        break
                else:
                    k += 1
            continue
        if ch == "[" and not _is_array_or_subscript_lbracket(stmt, k, body_start):
            end_b = _skip_sql_rbracket_at(
                stmt,
                k,
                n,
                no_rbracket_box,
                rbracket_cache,
                scan_state=scan_state,
                failed_dollar_tags=failed_dollar_tags,
                last_dollar_pos_box=last_dollar_pos_box,
            )
            if end_b != -1:
                k = end_b
                continue
            k += 1
            continue
        if ch == "(":
            depth += 1
            k += 1
            continue
        if ch == ")":
            if depth == 0:
                break
            depth -= 1
            k += 1
            continue
        if ch == ";" and depth == 0:
            break
        if (ch.isalpha() or ch == "_") and (k == body_start or not (stmt[k - 1].isalnum() or stmt[k - 1] in "_.")):
            if ch in ("i", "I", "r", "R") and _INSERT_TBL_HEAD_RE.match(stmt, k, n) is not None:
                break
            j = k + 1
            while j < n and (stmt[j].isalnum() or stmt[j] == "_"):
                j += 1
            if depth == 0:
                word = stmt[k:j].upper()
                if word in ("VALUES", "VALUE", "SELECT", "WITH"):
                    break
                if word == "INTO":
                    into_pos = k
                    after_target = _skip_sql_table_name(
                        stmt,
                        j,
                        n,
                        no_rbracket_box,
                        rbracket_cache,
                        scan_state,
                        failed_dollar_tags,
                        last_dollar_pos_box,
                    )
                    if after_target == -1:
                        k = j
                        break
                    k = after_target
                    q = after_target
                    while q < n and stmt[q].isspace():
                        q += 1
                    if q < n and stmt[q] == "(":
                        r = q + 1
                        while r < n and stmt[r].isspace():
                            r += 1
                        is_query_open = False
                        if r < n and stmt[r] == "(":
                            is_query_open = True
                        elif r < n and (stmt[r].isalpha() or stmt[r] == "_"):
                            w_end = r + 1
                            while w_end < n and (stmt[w_end].isalnum() or stmt[w_end] == "_"):
                                w_end += 1
                            if stmt[r:w_end].upper() in ("SELECT", "WITH", "VALUE", "VALUES"):
                                is_query_open = True
                        if not is_query_open:
                            close_col = _find_sql_closing_paren(
                                stmt,
                                q + 1,
                                has_dollar,
                                failed_dollar_tags,
                                last_dollar_pos_box,
                                no_rbracket_box,
                                rbracket_cache,
                                unclosed_lparens_box,
                                scan_state=scan_state,
                            )
                            if close_col != -1:
                                k = close_col + 1
                    break
            k = j
            continue
        k += 1

    expr_end = into_pos if into_pos is not None else k
    return k, stmt[body_start:expr_end].strip()


def _check_sql_statements(label: str, path: str, text: str, masked: str) -> None:
    text_len = len(text)
    for start, end in _split_sql_statements(masked, text):
        stmt = masked[start:end]

        m_head = _DDL_USER_ROLE_HEAD_RE.search(stmt)
        if (m_head is not None and _DDL_PASSWORD_CLAUSE_RE.search(stmt, m_head.end())) or (
            _DDL_IDENTIFIED_BY_CLAUSE_RE.search(stmt) is not None
        ):
            raise EgressPolicyViolation(f"XC-6 egress blocked: SQL DDL password detected in {label} ({path})")

        m_ins = _INSERT_INTO_RE.search(stmt)
        is_merge = _MERGE_STMT_RE.search(stmt) is not None
        if m_ins is not None or is_merge:
            if _PII_VALUE_RE.search(stmt):
                raise EgressPolicyViolation(f"XC-6 egress blocked: SQL INSERT PII row detected in {label} ({path})")

            stmt_analysis_box: list[_StmtSelectAnalysis | None] = [None]
            last_rparen: int | None = None
            stmt_has_dollar = "$" in stmt
            stmt_failed_dollar_tags: set[str] = set()
            stmt_last_dollar_pos_box: list[dict[str, int] | None] = [None]
            no_rbracket_box = [False]
            rbracket_cache = [-1, -2]
            unclosed_lparens_box: list[set[int]] = [set()]
            bracket_scan_state = _BracketScanState()
            is_insert_all = _INSERT_ALL_RE.search(stmt) is not None
            head_re = _INSERT_ALL_TBL_HEAD_RE if is_insert_all else _INSERT_TBL_HEAD_RE
            stmt_has_source_query: bool | None = None
            if is_merge:
                stmt_lower = stmt.lower()
                stmt_has_source_query = ("select" in stmt_lower) or ("value" in stmt_lower)
            stmt_len = len(stmt)

            def _check_insert_cols_source(
                p_col: int,
                *,
                from_merge: bool,
            ) -> int:
                nonlocal last_rparen
                close_paren = _find_sql_closing_paren(
                    stmt,
                    p_col + 1,
                    stmt_has_dollar,
                    stmt_failed_dollar_tags,
                    stmt_last_dollar_pos_box,
                    no_rbracket_box,
                    rbracket_cache,
                    unclosed_lparens_box,
                    scan_state=bracket_scan_state,
                )
                if close_paren == -1:
                    return -1
                next_pos = close_paren + 1
                if _SENSITIVE_COL_RE.search(stmt, p_col + 1, close_paren):
                    scan_pos, _ = _skip_ws_and_open_parens(stmt, close_paren + 1)
                    m_ovr = _OVERRIDING_VALUE_RE.match(stmt, scan_pos)
                    if m_ovr is not None:
                        scan_pos, _ = _skip_ws_and_open_parens(stmt, m_ovr.end())
                    out_res = _scan_tsql_output_clause(
                        stmt,
                        scan_pos,
                        stmt_has_dollar,
                        stmt_failed_dollar_tags,
                        stmt_last_dollar_pos_box,
                        no_rbracket_box,
                        rbracket_cache,
                        unclosed_lparens_box,
                        scan_state=bracket_scan_state,
                    )
                    if out_res is not None:
                        after_output, output_expr = out_res
                        if output_expr and _has_literal_in_any_select_projection(f"SELECT {output_expr}"):
                            raise EgressPolicyViolation(
                                f"XC-6 egress blocked: SQL INSERT sensitive column row detected in {label} ({path})"
                            )
                        scan_pos, _ = _skip_ws_and_open_parens(stmt, after_output)
                    vals_re = _MERGE_VALUES_AFTER_PAREN_RE if from_merge else _VALUES_AFTER_PAREN_RE
                    m_vals_after = vals_re.match(stmt, scan_pos)
                    if m_vals_after is not None:
                        if from_merge:
                            cur_open = m_vals_after.end() - 1
                            first_paren = cur_open
                            vals_end = cur_open + 1
                            while True:
                                close_v = _find_sql_closing_paren(
                                    stmt,
                                    cur_open + 1,
                                    stmt_has_dollar,
                                    stmt_failed_dollar_tags,
                                    stmt_last_dollar_pos_box,
                                    no_rbracket_box,
                                    rbracket_cache,
                                    unclosed_lparens_box,
                                    scan_state=bracket_scan_state,
                                )
                                if close_v == -1:
                                    vals_end = stmt_len
                                    break
                                vals_end = close_v + 1
                                p_next = vals_end
                                while p_next < stmt_len and stmt[p_next].isspace():
                                    p_next += 1
                                if p_next < stmt_len and stmt[p_next] == ",":
                                    p_next += 1
                                    while p_next < stmt_len and stmt[p_next].isspace():
                                        p_next += 1
                                    if (
                                        p_next + 3 <= stmt_len
                                        and stmt[p_next : p_next + 3].upper() == "ROW"
                                        and (
                                            p_next + 3 == stmt_len
                                            or not (stmt[p_next + 3].isalnum() or stmt[p_next + 3] == "_")
                                        )
                                    ):
                                        p_next += 3
                                        while p_next < stmt_len and stmt[p_next].isspace():
                                            p_next += 1
                                    if p_next < stmt_len and stmt[p_next] == "(":
                                        cur_open = p_next
                                        continue
                                break
                            vals_expr = stmt[first_paren:vals_end]
                            if (
                                _HAS_LITERAL_HINT_RE.search(vals_expr) is not None
                                and _analyze_stmt_select_and_values(f"SELECT {vals_expr}").any_select_has_literal
                            ):
                                raise EgressPolicyViolation(
                                    f"XC-6 egress blocked: SQL INSERT sensitive column row detected in {label} ({path})"
                                )
                            if stmt_has_source_query:
                                if stmt_analysis_box[0] is None:
                                    stmt_analysis_box[0] = _analyze_stmt_select_and_values(stmt)
                                if (
                                    stmt_analysis_box[0].any_select_has_literal
                                    or stmt_analysis_box[0].any_nested_values_has_tuple
                                ):
                                    raise EgressPolicyViolation(
                                        f"XC-6 egress blocked: SQL INSERT sensitive column row detected in {label} ({path})"
                                    )
                            next_pos = vals_end
                        else:
                            p = m_vals_after.end()
                            while p < stmt_len and stmt[p].isspace():
                                p += 1
                            if p < stmt_len and stmt[p] != ")":
                                if last_rparen is None:
                                    last_rparen = stmt.rfind(")")
                                if p < last_rparen:
                                    raise EgressPolicyViolation(
                                        f"XC-6 egress blocked: SQL INSERT sensitive column row detected in {label} ({path})"
                                    )
                    elif _SELECT_AFTER_PAREN_RE.match(stmt, scan_pos) is not None:
                        if stmt_analysis_box[0] is None:
                            stmt_analysis_box[0] = _analyze_stmt_select_and_values(stmt)
                        if (
                            stmt_analysis_box[0].any_select_has_literal
                            or stmt_analysis_box[0].any_nested_values_has_tuple
                            or (not from_merge and stmt_analysis_box[0].any_values_has_tuple)
                        ):
                            raise EgressPolicyViolation(
                                f"XC-6 egress blocked: SQL INSERT sensitive column row detected in {label} ({path})"
                            )
                return next_pos

            ins_pos = 0
            while ins_pos < stmt_len:
                ch = stmt[ins_pos]
                if ch == "'" or ch == '"' or ch == "`" or (ch == "$" and stmt_has_dollar):
                    ins_pos = _skip_sql_quoted_at(
                        stmt, ins_pos, stmt_len, stmt_failed_dollar_tags, stmt_last_dollar_pos_box
                    )
                    continue
                if ch == "[" and not _is_array_or_subscript_lbracket(stmt, ins_pos, 0):
                    end_b = _skip_sql_rbracket_at(
                        stmt,
                        ins_pos,
                        stmt_len,
                        no_rbracket_box,
                        rbracket_cache,
                        scan_state=bracket_scan_state,
                        failed_dollar_tags=stmt_failed_dollar_tags,
                        last_dollar_pos_box=stmt_last_dollar_pos_box,
                    )
                    if end_b != -1:
                        ins_pos = end_b
                        continue
                if (ch.isalpha() or ch == "_") and (
                    ins_pos == 0 or not (stmt[ins_pos - 1].isalnum() or stmt[ins_pos - 1] in "_.")
                ):
                    if is_merge and ch in ("t", "T"):
                        m_then_ins = _THEN_INSERT_HEAD_RE.match(stmt, ins_pos, stmt_len)
                        if m_then_ins is not None:
                            cur_pos = m_then_ins.end()
                            if m_then_ins.group(1) is not None:
                                after_tbl = _skip_sql_table_name(
                                    stmt,
                                    cur_pos,
                                    stmt_len,
                                    no_rbracket_box,
                                    rbracket_cache,
                                    bracket_scan_state,
                                    stmt_failed_dollar_tags,
                                    stmt_last_dollar_pos_box,
                                )
                                if after_tbl == -1:
                                    ins_pos = cur_pos
                                    continue
                                after_part, _ = _skip_optional_partition_clause(
                                    stmt,
                                    after_tbl,
                                    stmt_len,
                                    stmt_has_dollar,
                                    stmt_failed_dollar_tags,
                                    stmt_last_dollar_pos_box,
                                    no_rbracket_box,
                                    rbracket_cache,
                                    unclosed_lparens_box,
                                    scan_state=bracket_scan_state,
                                )
                                if after_part == -1:
                                    ins_pos = cur_pos
                                    continue
                                after_alias, _ = _skip_optional_table_alias(
                                    stmt,
                                    after_part,
                                    stmt_len,
                                    no_rbracket_box,
                                    rbracket_cache,
                                    bracket_scan_state,
                                    stmt_failed_dollar_tags,
                                    stmt_last_dollar_pos_box,
                                )
                                after_part2, _ = _skip_optional_partition_clause(
                                    stmt,
                                    after_alias,
                                    stmt_len,
                                    stmt_has_dollar,
                                    stmt_failed_dollar_tags,
                                    stmt_last_dollar_pos_box,
                                    no_rbracket_box,
                                    rbracket_cache,
                                    unclosed_lparens_box,
                                    scan_state=bracket_scan_state,
                                )
                                if after_part2 == -1:
                                    ins_pos = cur_pos
                                    continue
                                cur_pos = after_part2
                            p_col = cur_pos
                            while p_col < stmt_len and stmt[p_col].isspace():
                                p_col += 1
                            if p_col < stmt_len and stmt[p_col] == "(":
                                next_pos = _check_insert_cols_source(p_col, from_merge=True)
                                if next_pos == -1:
                                    break
                                ins_pos = next_pos
                                continue
                            ins_pos = cur_pos
                            continue
                    if ch in ("i", "I", "r", "R"):
                        m_cols_head = head_re.match(stmt, ins_pos, stmt_len)
                        if m_cols_head is not None:
                            after_tbl = _skip_sql_table_name(
                                stmt,
                                m_cols_head.end(),
                                stmt_len,
                                no_rbracket_box,
                                rbracket_cache,
                                bracket_scan_state,
                                stmt_failed_dollar_tags,
                                stmt_last_dollar_pos_box,
                            )
                            if after_tbl != -1:
                                after_part, _ = _skip_optional_partition_clause(
                                    stmt,
                                    after_tbl,
                                    stmt_len,
                                    stmt_has_dollar,
                                    stmt_failed_dollar_tags,
                                    stmt_last_dollar_pos_box,
                                    no_rbracket_box,
                                    rbracket_cache,
                                    unclosed_lparens_box,
                                    scan_state=bracket_scan_state,
                                )
                                if after_part != -1:
                                    after_alias, _ = _skip_optional_table_alias(
                                        stmt,
                                        after_part,
                                        stmt_len,
                                        no_rbracket_box,
                                        rbracket_cache,
                                        bracket_scan_state,
                                        stmt_failed_dollar_tags,
                                        stmt_last_dollar_pos_box,
                                    )
                                    after_part2, _ = _skip_optional_partition_clause(
                                        stmt,
                                        after_alias,
                                        stmt_len,
                                        stmt_has_dollar,
                                        stmt_failed_dollar_tags,
                                        stmt_last_dollar_pos_box,
                                        no_rbracket_box,
                                        rbracket_cache,
                                        unclosed_lparens_box,
                                        scan_state=bracket_scan_state,
                                    )
                                    if after_part2 != -1:
                                        p_col = after_part2
                                        while p_col < stmt_len and stmt[p_col].isspace():
                                            p_col += 1
                                        if p_col < stmt_len and stmt[p_col] == "(":
                                            next_pos = _check_insert_cols_source(p_col, from_merge=False)
                                            if next_pos == -1:
                                                break
                                            ins_pos = next_pos
                                            continue
                            ins_pos = m_cols_head.end()
                            continue
                    j = ins_pos + 1
                    while j < stmt_len and (stmt[j].isalnum() or stmt[j] == "_"):
                        j += 1
                    ins_pos = j
                    continue
                ins_pos += 1

            _check_insert_set_and_upsert_clauses(
                label,
                path,
                stmt,
                has_dollar=stmt_has_dollar,
                failed_dollar_tags=stmt_failed_dollar_tags,
                last_dollar_pos_box=stmt_last_dollar_pos_box,
                is_merge=is_merge,
                stmt_has_source_query=stmt_has_source_query,
                stmt_analysis_box=stmt_analysis_box,
            )

        if _is_copy_from_stdin_header(masked, start, end):
            end_match = _COPY_END_RE.search(text, end)
            data_end = end_match.start() if end_match is not None else text_len
            data = text[end:data_end]
            if _SENSITIVE_COL_RE.search(stmt) and _COPY_DATA_ROW_RE.search(data):
                raise EgressPolicyViolation(
                    f"XC-6 egress blocked: SQL COPY sensitive column row detected in {label} ({path})"
                )
            if _PII_VALUE_RE.search(data):
                raise EgressPolicyViolation(f"XC-6 egress blocked: SQL COPY PII row detected in {label} ({path})")


def _scan_text_for_violations(label: str, path: str, text: str) -> None:
    for desc, pattern in _SECRET_PATTERNS:
        if pattern.search(text):
            raise EgressPolicyViolation(f"XC-6 egress blocked: {desc} detected in {label} ({path})")
    for desc, pattern in _RUNTIME_ROW_PATTERNS:
        if pattern.search(text):
            raise EgressPolicyViolation(f"XC-6 egress blocked: {desc} detected in {label} ({path})")
    if _has_unquoted_runtime_rows(text):
        raise EgressPolicyViolation(f"XC-6 egress blocked: Unquoted runtime rows payload detected in {label} ({path})")
    if _has_runtime_email_array(text):
        raise EgressPolicyViolation(f"XC-6 egress blocked: Runtime email array detected in {label} ({path})")

    lowered = text.lower()
    if not (
        "insert" in lowered
        or "replace" in lowered
        or "merge" in lowered
        or "user" in lowered
        or "role" in lowered
        or "identified" in lowered
        or "copy" in lowered
    ):
        return

    masked = _mask_sql_comments(text, mask_line_comments=True)
    _check_sql_statements(label, path, text, masked)
    if not path.lower().endswith(".sql") and "--" in text:
        masked_block_only = _mask_sql_comments(text, mask_line_comments=False)
        _check_sql_statements(label, path, text, masked_block_only)


def validate_egress_request(
    request: EgressRequest,
    *,
    allowed_unit_files: Iterable[str] | None = None,
    allowed_schema_paths: Iterable[str] | None = None,
) -> None:
    """Enforce XC-6 / D19: only unit source code and commit schemas may leave to an approved endpoint."""
    if not isinstance(request, EgressRequest):
        raise EgressPolicyViolation("XC-6 egress blocked: expected EgressRequest")
    if not _ALLOWED_ENDPOINT_RE.fullmatch(request.endpoint_url or ""):
        raise EgressPolicyViolation(f"XC-6 egress blocked: unapproved endpoint {request.endpoint_url!r}")
    if request.extra:
        raise EgressPolicyViolation(
            f"XC-6 egress blocked: disallowed payload fields {sorted(request.extra.keys())}"
        )
    if not request.source_files:
        raise EgressPolicyViolation("XC-6 egress blocked: source_files cannot be empty")

    allowed_sources = set(allowed_unit_files) if allowed_unit_files is not None else None
    for path, content in request.source_files.items():
        if not isinstance(content, str):
            raise EgressPolicyViolation(f"XC-6 egress blocked: non-text source file {path}")
        if any(pat.search(path) for pat in _FORBIDDEN_FILE_PATTERNS):
            raise EgressPolicyViolation(f"XC-6 egress blocked: forbidden non-source file {path}")
        if allowed_sources is not None and path not in allowed_sources:
            raise EgressPolicyViolation(f"XC-6 egress blocked: file {path} is outside unit.files")
        _scan_text_for_violations("source", path, content)

    allowed_schemas = set(allowed_schema_paths) if allowed_schema_paths is not None else None
    for path, content in request.schemas.items():
        if not isinstance(content, str):
            raise EgressPolicyViolation(f"XC-6 egress blocked: non-text schema {path}")
        if any(pat.search(path) for pat in _FORBIDDEN_FILE_PATTERNS):
            raise EgressPolicyViolation(f"XC-6 egress blocked: forbidden non-schema file {path}")
        if not path.endswith(_ALLOWED_SCHEMA_EXTENSIONS):
            raise EgressPolicyViolation(f"XC-6 egress blocked: non-schema file {path}")
        if allowed_schemas is not None and path not in allowed_schemas:
            raise EgressPolicyViolation(f"XC-6 egress blocked: schema {path} not in unit input_refs")
        _scan_text_for_violations("schema", path, content)
