"""Loopback HTTP server serving site/ and bridging page questions to Antigravity.

Backends (auto-detected in priority order unless explicitly configured):
1. ``antigravity_ls``: Local Antigravity Language Server ConversationService
   (``ANTIGRAVITY_LS_ADDRESS`` + ``ANTIGRAVITY_CSRF_TOKEN``).
2. ``gemini_api``: Direct Gemini REST API (``GEMINI_API_KEY``).
3. ``local_docs``: Offline grounded retrieval over repository docs & page context.

Credentials are read strictly from runtime environment variables and are never
returned in HTTP responses or error payloads.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
from pathlib import Path
import re
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen

ALLOWED_MODELS = frozenset({"flash", "flash_lite", "pro"})
GEMINI_MODEL_MAP = {
    "flash": "gemini-2.5-flash",
    "flash_lite": "gemini-2.5-flash-lite",
    "pro": "gemini-2.5-pro",
}
CONVERSATION_ID_RE = re.compile(r"^[0-9a-fA-F][0-9a-fA-F-]{7,63}$")
MAX_BODY_BYTES = 64 * 1024
MAX_QUESTION_CHARS = 4000
MAX_SELECTION_CHARS = 4000
MAX_EXCERPT_CHARS = 8000
STOP_WORDS = frozenset({
    "a", "an", "and", "are", "as", "at", "be", "by", "can", "do", "does", "for",
    "from", "how", "i", "in", "is", "it", "me", "my", "of", "on", "or", "our",
    "that", "the", "their", "this", "to", "us", "was", "we", "what", "when",
    "where", "which", "who", "why", "will", "with", "you", "your",
})


def _tokenize(text: str) -> list[str]:
    return [
        tok for tok in re.findall(r"[a-z0-9][a-z0-9_-]{1,}", text.lower())
        if tok not in STOP_WORDS
    ]


def _default_repo_root() -> Path:
    return Path(__file__).resolve().parents[4]


def _default_brain_dir() -> Path:
    configured = os.environ.get("ANTIGRAVITY_BRAIN_DIR")
    if configured:
        return Path(configured).expanduser()
    return Path.home() / ".gemini" / "antigravity" / "brain"


def build_grounded_prompt(payload: dict[str, Any]) -> str:
    """Format a concise, repo-grounded prompt for Antigravity from page context."""
    page = str(payload.get("page") or "index.html").strip()
    title = str(payload.get("title") or "").strip()
    section = str(payload.get("section") or "").strip()
    selection = str(payload.get("selection") or "").strip()
    excerpt = str(payload.get("pageExcerpt") or "").strip()
    question = str(payload.get("question") or "").strip()

    lines = [
        f"The user is viewing the local documentation page `site/{page}`"
        + (f" ({title})" if title else "")
        + " in the `lineage-collection-plan` repository.",
    ]
    if section:
        lines.append(f"Active section: {section}")
    if selection:
        lines.append(f"Highlighted text on page:\n> {selection}")
    if excerpt:
        lines.append(f"Visible page excerpt:\n{excerpt[:2000]}")
    lines.append(
        "Answer the user's question concisely and accurately, grounding references "
        "in this repository's docs, specs, and implementation files."
    )
    lines.append(f"\nQuestion:\n{question}")
    return "\n".join(lines)


def extract_transcript_answer(conversation_id: str, brain_dir: Path | None = None) -> str | None:
    """Read the latest assistant text reply from a documented Antigravity transcript."""
    if not CONVERSATION_ID_RE.fullmatch(conversation_id):
        raise ValueError("Invalid conversation ID")
    base = (brain_dir or _default_brain_dir()).resolve()
    transcript = (base / conversation_id / ".system_generated" / "logs" / "transcript.jsonl").resolve()
    if not transcript.is_relative_to(base) or not transcript.is_file():
        return None

    last_text: str | None = None
    try:
        with transcript.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(entry, dict):
                    continue
                candidate = _extract_text_from_entry(entry)
                if candidate:
                    last_text = candidate
    except OSError:
        return None
    return last_text


def _extract_text_from_entry(entry: dict[str, Any]) -> str | None:
    """Extract assistant response text from common transcript JSONL shapes."""
    role = str(entry.get("role") or entry.get("author") or entry.get("type") or "").lower()
    is_assistant = any(k in role for k in ("model", "assistant", "agent", "planner_response"))
    if not is_assistant and "response" not in entry and "assistantMessage" not in entry:
        return None

    for key in ("text", "content", "message", "response", "assistantMessage"):
        val = entry.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
        if isinstance(val, dict):
            nested = val.get("text") or val.get("content") or val.get("markdown")
            if isinstance(nested, str) and nested.strip():
                return nested.strip()
            parts = val.get("parts")
            if isinstance(parts, list):
                joined = _join_parts(parts)
                if joined:
                    return joined
        if isinstance(val, list):
            joined = _join_parts(val)
            if joined:
                return joined
    parts = entry.get("parts")
    if isinstance(parts, list):
        return _join_parts(parts)
    return None


def _join_parts(parts: list[Any]) -> str | None:
    chunks: list[str] = []
    for part in parts:
        if isinstance(part, str) and part.strip():
            chunks.append(part.strip())
        elif isinstance(part, dict):
            if part.get("thought") is True:
                continue
            text = part.get("text")
            if isinstance(text, str) and text.strip():
                chunks.append(text.strip())
    return "\n\n".join(chunks) if chunks else None


class AntigravityLSClient:
    """Client for the local Antigravity Language Server ConversationService."""

    def __init__(
        self,
        address: str,
        csrf_token: str,
        *,
        project_id: str | None = None,
        timeout: float = 15.0,
        brain_dir: Path | None = None,
        transport: Callable[[str, dict[str, str], dict[str, Any]], dict[str, Any]] | None = None,
    ) -> None:
        self.address = address.strip().removeprefix("http://").removeprefix("https://").rstrip("/")
        self.csrf_token = csrf_token
        self.project_id = project_id or None
        self.timeout = timeout
        self.brain_dir = brain_dir or _default_brain_dir()
        self._transport = transport

    def _call(self, method: str, body: dict[str, Any]) -> dict[str, Any]:
        url = f"http://{self.address}/product.v1.ConversationService/{method}"
        headers = {
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": self.csrf_token,
        }
        if self._transport is not None:
            return self._transport(url, headers, body)
        data = json.dumps(body).encode("utf-8")
        req = Request(url, data=data, method="POST", headers=headers)
        try:
            with urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
        except HTTPError as exc:
            raise RuntimeError(f"Antigravity ConversationService returned HTTP {exc.code}") from None
        except URLError:
            raise RuntimeError("Could not reach local Antigravity Language Server") from None
        return json.loads(raw) if raw.strip() else {}

    def create_conversation(self, payload: dict[str, Any]) -> dict[str, Any]:
        page = str(payload.get("page") or "index.html").strip()
        slug = re.sub(r"[^a-z0-9-]+", "-", Path(page).stem.lower()).strip("-") or "site"
        question = str(payload.get("question") or "").strip()
        short_q = (question[:60] + "...") if len(question) > 60 else question
        model = str(payload.get("model") or "flash")
        if model not in ALLOWED_MODELS:
            model = "flash"

        body: dict[str, Any] = {
            "title": f"Site Q&A ({slug}): {short_q}",
            "model": model,
            "tags": ["site-qa", slug],
            "prompt": [{"text": build_grounded_prompt(payload)}],
        }
        if self.project_id:
            body["projectId"] = self.project_id

        result = self._call("CreateConversation", body)
        conv = result.get("conversation", result)
        state = conv.get("state", {}) if isinstance(conv, dict) else {}
        return {
            "status": "running",
            "backend": "antigravity_ls",
            "conversationId": conv.get("id"),
            "title": (conv.get("annotations") or {}).get("title") or body["title"],
            "runState": state.get("runState", "RUN_STATE_RUNNING"),
            "summary": state.get("summary", ""),
        }

    def get_conversation(self, conversation_id: str) -> dict[str, Any]:
        if not CONVERSATION_ID_RE.fullmatch(conversation_id):
            raise ValueError("Invalid conversation ID")
        result = self._call("GetConversation", {"conversationId": conversation_id})
        conv = result.get("conversation", result)
        state = conv.get("state", {}) if isinstance(conv, dict) else {}
        run_state = state.get("runState", "RUN_STATE_IDLE")
        answer = None
        if run_state == "RUN_STATE_IDLE":
            answer = extract_transcript_answer(conversation_id, self.brain_dir)
        return {
            "backend": "antigravity_ls",
            "conversationId": conv.get("id", conversation_id),
            "runState": run_state,
            "summary": state.get("summary", ""),
            "updateTime": state.get("updateTime", ""),
            "answer": answer,
        }

    def list_conversations(self, page_size: int = 10) -> list[dict[str, Any]]:
        body: dict[str, Any] = {
            "pageSize": max(1, min(page_size, 25)),
            "tags": ["site-qa"],
            "includeArchived": False,
        }
        if self.project_id:
            body["projectId"] = self.project_id
        result = self._call("ListConversations", body)
        rows = []
        for conv in result.get("conversations", []):
            state = conv.get("state") or {}
            ann = conv.get("annotations") or {}
            rows.append({
                "conversationId": conv.get("id"),
                "title": ann.get("title") or state.get("summary") or "Untitled",
                "runState": state.get("runState", "RUN_STATE_IDLE"),
                "updateTime": state.get("updateTime", ""),
            })
        return rows


class LocalDocsRetriever:
    """Offline grounded retriever over repository markdown docs and current page context."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root.resolve()
        self._passages: list[dict[str, Any]] | None = None

    def _load_passages(self) -> list[dict[str, Any]]:
        if self._passages is not None:
            return self._passages
        passages: list[dict[str, Any]] = []
        candidates: list[Path] = []
        readme = self.repo_root / "README.md"
        if readme.is_file():
            candidates.append(readme)
        docs_dir = self.repo_root / "docs"
        if docs_dir.is_dir():
            candidates.extend(sorted(docs_dir.glob("*.md")))
            adr_dir = docs_dir / "adr"
            if adr_dir.is_dir():
                candidates.extend(sorted(adr_dir.glob("*.md")))
        for extra in (
            self.repo_root / "factory" / "constitution.md",
            self.repo_root / "factory" / "parameters.yaml",
            self.repo_root / "lineage-ci" / "README.md",
            self.repo_root / "twin" / "README.md",
        ):
            if extra.is_file():
                candidates.append(extra)

        for path in candidates:
            rel = str(path.relative_to(self.repo_root))
            try:
                text = path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                continue
            heading = path.name
            buf: list[str] = []
            for line in text.splitlines():
                if line.startswith("#"):
                    if buf:
                        passages.append(self._make_passage(rel, heading, "\n".join(buf)))
                        buf = []
                    heading = line.lstrip("# ").strip() or heading
                else:
                    buf.append(line)
            if buf:
                passages.append(self._make_passage(rel, heading, "\n".join(buf)))
        self._passages = [p for p in passages if p["body"]]
        return self._passages

    @staticmethod
    def _make_passage(source: str, heading: str, body: str) -> dict[str, Any]:
        cleaned = re.sub(r"\n{3,}", "\n\n", body.strip())
        if len(cleaned) > 700:
            cleaned = cleaned[:700].rsplit(" ", 1)[0] + "..."
        return {
            "source": source,
            "heading": heading,
            "body": cleaned,
            "tokens": set(_tokenize(heading + " " + cleaned)),
            "heading_tokens": set(_tokenize(heading)),
        }

    def answer(self, payload: dict[str, Any]) -> dict[str, Any]:
        question = str(payload.get("question") or "").strip()
        section = str(payload.get("section") or "").strip()
        selection = str(payload.get("selection") or "").strip()
        page = str(payload.get("page") or "index.html").strip()
        q_tokens = set(_tokenize(question + " " + selection))
        if not q_tokens:
            q_tokens = set(_tokenize(section))

        scored: list[tuple[float, dict[str, Any]]] = []
        for passage in self._load_passages():
            overlap = len(q_tokens & passage["tokens"])
            if overlap == 0:
                continue
            heading_bonus = 1.5 * len(q_tokens & passage["heading_tokens"])
            score = overlap + heading_bonus
            scored.append((score, passage))

        scored.sort(key=lambda item: (-item[0], item[1]["source"], item[1]["heading"]))
        top = [item[1] for item in scored[:3]]

        lines = [
            "Local grounded repo search (Antigravity live session not connected to this server process):",
        ]
        if top:
            for item in top:
                lines.append(f"\n### {item['heading']} (`{item['source']}`)\n{item['body']}")
        else:
            lines.append(
                f"\nNo direct keyword match found in `docs/` for your question on `site/{page}`. "
                "Start the server from inside Antigravity or copy the grounded prompt below into Antigravity chat for a full multi-file answer."
            )

        return {
            "status": "completed",
            "backend": "local_docs",
            "answer": "\n".join(lines),
            "citations": [{"source": item["source"], "heading": item["heading"]} for item in top],
            "prompt": build_grounded_prompt(payload),
        }


def call_gemini_api(
    payload: dict[str, Any],
    api_key: str,
    retriever: LocalDocsRetriever,
    *,
    timeout: float = 30.0,
) -> dict[str, Any]:
    """Query Gemini generateContent directly when GEMINI_API_KEY is configured."""
    model_key = str(payload.get("model") or "flash")
    model_name = GEMINI_MODEL_MAP.get(model_key, GEMINI_MODEL_MAP["flash"])
    local_ctx = retriever.answer(payload)
    prompt = build_grounded_prompt(payload) + "\n\nRelevant repository excerpts:\n" + local_ctx["answer"]

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent"
    req = Request(
        url,
        data=json.dumps({
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        }).encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "x-goog-api-key": api_key,
        },
    )
    try:
        with urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except HTTPError as exc:
        raise RuntimeError(f"Gemini API returned HTTP {exc.code}") from None
    except URLError:
        raise RuntimeError("Could not reach Gemini API endpoint") from None

    candidates = data.get("candidates") or []
    parts = ((candidates[0].get("content") or {}).get("parts") or []) if candidates else []
    text = _join_parts(parts) or "No text response returned by model."
    return {
        "status": "completed",
        "backend": "gemini_api",
        "model": model_name,
        "answer": text,
        "citations": local_ctx.get("citations", []),
    }


@dataclass
class SiteAskConfig:
    repo_root: Path = field(default_factory=_default_repo_root)
    site_dir: Path | None = None
    host: str = "127.0.0.1"
    port: int = 8765
    backend: str = "auto"
    allow_file_origin: bool = False
    ls_address: str | None = field(default_factory=lambda: os.environ.get("ANTIGRAVITY_LS_ADDRESS"))
    csrf_token: str | None = field(default_factory=lambda: os.environ.get("ANTIGRAVITY_CSRF_TOKEN"))
    project_id: str | None = field(default_factory=lambda: os.environ.get("ANTIGRAVITY_PROJECT_ID"))
    gemini_api_key: str | None = field(default_factory=lambda: os.environ.get("GEMINI_API_KEY"))
    brain_dir: Path = field(default_factory=_default_brain_dir)
    ask_override: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    ls_transport: Callable[[str, dict[str, str], dict[str, Any]], dict[str, Any]] | None = None

    @property
    def resolved_site_dir(self) -> Path:
        return (self.site_dir or (self.repo_root / "site")).resolve()

    @property
    def active_backend(self) -> str:
        if self.backend != "auto":
            return self.backend
        if self.ls_address and self.csrf_token:
            return "antigravity_ls"
        if self.gemini_api_key:
            return "gemini_api"
        return "local_docs"


class SiteAskApp:
    """Protocol-agnostic request dispatcher shared by HTTP server and tests."""

    def __init__(self, config: SiteAskConfig, *, bound_port: int | None = None) -> None:
        self.config = config
        self.bound_port = bound_port if bound_port is not None else config.port
        self.retriever = LocalDocsRetriever(config.repo_root)
        self.ls_client: AntigravityLSClient | None = None
        if config.ls_address and config.csrf_token:
            self.ls_client = AntigravityLSClient(
                config.ls_address,
                config.csrf_token,
                project_id=config.project_id,
                brain_dir=config.brain_dir,
                transport=config.ls_transport,
            )

    def _allowed_origin(self, headers: dict[str, str]) -> tuple[bool, str | None]:
        origin = next((v for k, v in headers.items() if k.lower() == "origin"), None)
        if not origin:
            return True, None
        if origin == "null":
            if self.config.allow_file_origin:
                return True, "null"
            return False, None
        parsed = urlsplit(origin)
        if parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "localhost", "::1"}:
            if parsed.port in (None, self.bound_port):
                return True, origin
        return False, None

    @staticmethod
    def _json_response(status: int, body: dict[str, Any], cors_origin: str | None = None) -> tuple[int, dict[str, str], bytes]:
        encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers = {
            "Content-Type": "application/json; charset=utf-8",
            "Content-Length": str(len(encoded)),
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
        }
        if cors_origin:
            headers["Access-Control-Allow-Origin"] = cors_origin
            headers["Vary"] = "Origin"
        return int(status), headers, encoded

    def handle(
        self,
        method: str,
        raw_path: str,
        headers: dict[str, str] | None = None,
        body: bytes = b"",
    ) -> tuple[int, dict[str, str], bytes]:
        hdrs = dict(headers or {})
        path = urlsplit(raw_path).path
        verb = method.upper()

        if verb == "OPTIONS":
            ok, origin = self._allowed_origin(hdrs)
            if not ok:
                return self._json_response(HTTPStatus.FORBIDDEN, {"error": "Origin not allowed"})
            out_headers: dict[str, str] = {}
            if origin:
                out_headers["Access-Control-Allow-Origin"] = origin
                out_headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
                out_headers["Access-Control-Allow-Headers"] = "Content-Type"
                out_headers["Vary"] = "Origin"
            return int(HTTPStatus.NO_CONTENT), out_headers, b""

        if verb == "GET":
            if path.startswith("/api/"):
                ok, origin = self._allowed_origin(hdrs)
                if not ok:
                    return self._json_response(HTTPStatus.FORBIDDEN, {"error": "Origin not allowed"})
                return self._handle_api_get(path, origin)
            return self._serve_static(path)

        if verb == "POST":
            ok, origin = self._allowed_origin(hdrs)
            if not ok:
                return self._json_response(HTTPStatus.FORBIDDEN, {"error": "Origin not allowed"})
            if path != "/api/ask":
                return self._json_response(HTTPStatus.NOT_FOUND, {"error": "Not found"}, origin)
            if not body or len(body) > MAX_BODY_BYTES:
                return self._json_response(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    {"error": "Request body too large or empty"},
                    origin,
                )
            try:
                payload = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                return self._json_response(HTTPStatus.BAD_REQUEST, {"error": "Malformed JSON body"}, origin)
            if not isinstance(payload, dict):
                return self._json_response(HTTPStatus.BAD_REQUEST, {"error": "Expected a JSON object"}, origin)
            question = payload.get("question")
            if not isinstance(question, str) or not question.strip():
                return self._json_response(HTTPStatus.BAD_REQUEST, {"error": "question must be a non-empty string"}, origin)
            if len(question) > MAX_QUESTION_CHARS:
                return self._json_response(HTTPStatus.BAD_REQUEST, {"error": "question exceeds maximum length"}, origin)
            if isinstance(payload.get("selection"), str) and len(payload["selection"]) > MAX_SELECTION_CHARS:
                payload["selection"] = payload["selection"][:MAX_SELECTION_CHARS]
            if isinstance(payload.get("pageExcerpt"), str) and len(payload["pageExcerpt"]) > MAX_EXCERPT_CHARS:
                payload["pageExcerpt"] = payload["pageExcerpt"][:MAX_EXCERPT_CHARS]
            try:
                result = self._dispatch_ask(payload)
            except ValueError as exc:
                return self._json_response(HTTPStatus.BAD_REQUEST, {"error": str(exc)}, origin)
            except RuntimeError as exc:
                return self._json_response(HTTPStatus.BAD_GATEWAY, {"error": str(exc)}, origin)
            return self._json_response(HTTPStatus.OK, result, origin)

        return self._json_response(HTTPStatus.METHOD_NOT_ALLOWED, {"error": "Method not allowed"})

    def _handle_api_get(self, path: str, origin: str | None) -> tuple[int, dict[str, str], bytes]:
        cfg = self.config
        if path == "/api/ask/health":
            return self._json_response(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "backend": cfg.active_backend,
                    "models": sorted(ALLOWED_MODELS),
                    "projectConfigured": bool(cfg.project_id),
                    "siteDir": cfg.resolved_site_dir.name,
                },
                origin,
            )
        if path == "/api/ask/conversations":
            if cfg.active_backend != "antigravity_ls" or self.ls_client is None:
                return self._json_response(HTTPStatus.OK, {"backend": cfg.active_backend, "conversations": []}, origin)
            try:
                rows = self.ls_client.list_conversations()
            except RuntimeError as exc:
                return self._json_response(HTTPStatus.BAD_GATEWAY, {"error": str(exc)}, origin)
            return self._json_response(HTTPStatus.OK, {"backend": "antigravity_ls", "conversations": rows}, origin)
        if path.startswith("/api/ask/conversations/"):
            conv_id = path.removeprefix("/api/ask/conversations/").strip("/")
            if not CONVERSATION_ID_RE.fullmatch(conv_id):
                return self._json_response(HTTPStatus.BAD_REQUEST, {"error": "Invalid conversation ID"}, origin)
            if self.ls_client is None:
                return self._json_response(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"error": "Antigravity Language Server not connected"},
                    origin,
                )
            try:
                status_payload = self.ls_client.get_conversation(conv_id)
            except RuntimeError as exc:
                return self._json_response(HTTPStatus.BAD_GATEWAY, {"error": str(exc)}, origin)
            return self._json_response(HTTPStatus.OK, status_payload, origin)
        return self._json_response(HTTPStatus.NOT_FOUND, {"error": "Not found"}, origin)

    def _dispatch_ask(self, payload: dict[str, Any]) -> dict[str, Any]:
        cfg = self.config
        if cfg.ask_override is not None:
            return cfg.ask_override(payload)
        backend = cfg.active_backend
        if backend == "antigravity_ls":
            if self.ls_client is None:
                raise RuntimeError("Antigravity Language Server credentials unavailable")
            return self.ls_client.create_conversation(payload)
        if backend == "gemini_api":
            if not cfg.gemini_api_key:
                raise RuntimeError("GEMINI_API_KEY is not configured")
            return call_gemini_api(payload, cfg.gemini_api_key, self.retriever)
        return self.retriever.answer(payload)

    def _serve_static(self, raw_path: str) -> tuple[int, dict[str, str], bytes]:
        site_root = self.config.resolved_site_dir
        rel = unquote(raw_path).lstrip("/")
        if not rel or rel.endswith("/"):
            rel = rel + "index.html"
        target = (site_root / rel).resolve()
        if not target.is_relative_to(site_root) or not target.is_file():
            return int(HTTPStatus.NOT_FOUND), {"Content-Type": "text/plain; charset=utf-8"}, b"File not found"
        mime, _ = mimetypes.guess_type(str(target))
        content = target.read_bytes()
        content_type = (mime or "application/octet-stream") + (
            "; charset=utf-8" if (mime or "").startswith(("text/", "application/javascript", "application/json")) else ""
        )
        return int(HTTPStatus.OK), {
            "Content-Type": content_type,
            "Content-Length": str(len(content)),
            "X-Content-Type-Options": "nosniff",
        }, content


class SiteAskServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(self, config: SiteAskConfig) -> None:
        self.config = config
        super().__init__((config.host, config.port), SiteAskHandler)
        self.app = SiteAskApp(config, bound_port=self.server_address[1])


class SiteAskHandler(BaseHTTPRequestHandler):
    server: SiteAskServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _dispatch(self, method: str) -> None:
        body = b""
        if method == "POST":
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = -1
            if length < 0 or length > MAX_BODY_BYTES:
                status, hdrs, out = self.server.app._json_response(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    {"error": "Request body too large or invalid"},
                )
                self._write(status, hdrs, out)
                return
            body = self.rfile.read(length) if length > 0 else b""
        status, hdrs, out = self.server.app.handle(method, self.path, dict(self.headers.items()), body)
        self._write(status, hdrs, out)

    def _write(self, status: int, headers: dict[str, str], body: bytes) -> None:
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._dispatch("OPTIONS")

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")


def create_server(config: SiteAskConfig | None = None) -> SiteAskServer:
    return SiteAskServer(config or SiteAskConfig())
