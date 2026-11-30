"""Tests for the Ask Antigravity site widget and loopback bridge server."""
from __future__ import annotations

from http import HTTPStatus
import json
from pathlib import Path
import re
import shutil
import subprocess

import pytest

from lineage.services.site_ask.server import (
    SiteAskApp,
    SiteAskConfig,
    extract_transcript_answer,
)

ROOT = Path(__file__).resolve().parent.parent
SITE_DIR = ROOT / "site"
ASK_JS = SITE_DIR / "assets" / "ask-antigravity.js"
ASK_CSS = SITE_DIR / "assets" / "ask-antigravity.css"
NODE_BIN = shutil.which("node") or "/opt/homebrew/bin/node"

ALL_SITE_HTML = [
    "index.html",
    "lineage-onboarding-guide.html",
    "lineage-components.html",
    "lineage-plan-walkthrough.html",
    "lineage-readiness-brief.html",
    "lineage-starter-kit.html",
    "element-lineage-blueprint.html",
]


def test_all_site_pages_include_ask_antigravity_assets() -> None:
    assert ASK_JS.is_file()
    assert ASK_CSS.is_file()
    for name in ALL_SITE_HTML:
        content = (SITE_DIR / name).read_text(encoding="utf-8")
        assert 'href="assets/ask-antigravity.css"' in content, f"{name} missing ask-antigravity.css"
        assert 'src="assets/ask-antigravity.js"' in content, f"{name} missing ask-antigravity.js"


def test_ask_antigravity_js_syntax_and_zero_dangerous_sinks() -> None:
    proc = subprocess.run([NODE_BIN, "--check", str(ASK_JS)], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"node --check failed: {proc.stderr}"

    source = ASK_JS.read_text(encoding="utf-8")
    forbidden = re.findall(r"\b(?:innerHTML|outerHTML|document\.write|eval\s*\()", source)
    assert forbidden == [], f"Forbidden DOM sinks in ask-antigravity.js: {forbidden}"

    script = f"""
const mod = require({json.dumps(str(ASK_JS))});
const prompt = mod.buildCopyablePrompt(
  {{ page: "lineage-components.html", title: "Components", section: "Evidence Bus", selection: "lineage.evidence" }},
  "How does Kafka join work?"
);
console.log(JSON.stringify({{ prompt }}));
"""
    node_out = subprocess.run([NODE_BIN, "-e", script], capture_output=True, text=True, check=True)
    data = json.loads(node_out.stdout)
    assert "@[site/lineage-components.html]" in data["prompt"]
    assert "Selected text:\n> lineage.evidence" in data["prompt"]
    assert "Question: How does Kafka join work?" in data["prompt"]


def test_extract_transcript_answer_and_rejects_traversal(tmp_path: Path) -> None:
    conv_id = "420fad01-d871-4c5a-bfd1-be466c5093a6"
    logs_dir = tmp_path / conv_id / ".system_generated" / "logs"
    logs_dir.mkdir(parents=True)
    transcript = logs_dir / "transcript.jsonl"
    transcript.write_text(
        "\n".join([
            json.dumps({"role": "user", "text": "What is noisy-OR?"}),
            json.dumps({"role": "model", "parts": [{"thought": True, "text": "internal"}, {"text": "Noisy-OR computes 1 - prod(1 - w)."}]}),
        ]) + "\n",
        encoding="utf-8",
    )
    assert extract_transcript_answer(conv_id, tmp_path) == "Noisy-OR computes 1 - prod(1 - w)."
    with pytest.raises(ValueError):
        extract_transcript_answer("../etc/passwd", tmp_path)


def test_local_docs_backend_static_serving_and_origin_enforcement() -> None:
    app = SiteAskApp(
        SiteAskConfig(
            repo_root=ROOT,
            port=8765,
            backend="local_docs",
            ls_address=None,
            csrf_token=None,
            gemini_api_key=None,
        ),
        bound_port=8765,
    )

    # Static serving works and blocks traversal
    status, headers, raw = app.handle("GET", "/index.html")
    assert status == HTTPStatus.OK
    assert "text/html" in headers["Content-Type"]
    assert b"ask-antigravity.js" in raw

    status, _, _ = app.handle("GET", "/../README.md")
    assert status == HTTPStatus.NOT_FOUND

    # Health reports local_docs
    status, _, raw = app.handle("GET", "/api/ask/health")
    assert status == HTTPStatus.OK
    health = json.loads(raw.decode("utf-8"))
    assert health["ok"] is True
    assert health["backend"] == "local_docs"

    # Grounded ask returns citations from docs/
    body = json.dumps({
        "question": "How does noisy-OR confidence and Neptune deployment work in AWS?",
        "page": "lineage-components.html",
        "title": "Lineage Collection Components",
        "section": "Core",
    }).encode("utf-8")
    status, headers, raw = app.handle("POST", "/api/ask", {"Origin": "http://127.0.0.1:8765"}, body)
    assert status == HTTPStatus.OK
    assert headers["Access-Control-Allow-Origin"] == "http://127.0.0.1:8765"
    payload = json.loads(raw.decode("utf-8"))
    assert payload["status"] == "completed"
    assert payload["backend"] == "local_docs"
    assert payload["citations"], "Expected grounded repo citations"
    assert "Neptune" in payload["answer"] or "noisy-OR" in payload["answer"]

    # Disallowed external Origin and file:// without opt-in are rejected with 403
    status, _, _ = app.handle("POST", "/api/ask", {"Origin": "https://evil.example"}, body)
    assert status == HTTPStatus.FORBIDDEN
    status, _, _ = app.handle("POST", "/api/ask", {"Origin": "null"}, body)
    assert status == HTTPStatus.FORBIDDEN


def test_antigravity_ls_bridge_roundtrip(tmp_path: Path) -> None:
    conv_id = "11111111-2222-3333-4444-555555555555"
    logs_dir = tmp_path / conv_id / ".system_generated" / "logs"
    logs_dir.mkdir(parents=True)
    (logs_dir / "transcript.jsonl").write_text(
        json.dumps({"role": "assistant", "text": "Answer from Antigravity LS about WP-18."}) + "\n",
        encoding="utf-8",
    )

    seen_calls: list[dict] = []

    def _mock_transport(url: str, headers: dict[str, str], body: dict) -> dict:
        seen_calls.append({"url": url, "headers": headers, "body": body})
        if url.endswith("/CreateConversation"):
            return {
                "conversation": {
                    "id": conv_id,
                    "annotations": {"title": body["title"]},
                    "state": {"runState": "RUN_STATE_RUNNING", "summary": ""},
                }
            }
        if url.endswith("/GetConversation"):
            return {
                "conversation": {
                    "id": conv_id,
                    "state": {"runState": "RUN_STATE_IDLE", "summary": "Explained WP-18"},
                }
            }
        return {
            "conversations": [
                {"id": conv_id, "annotations": {"title": "Site Q&A"}, "state": {"runState": "RUN_STATE_IDLE"}}
            ]
        }

    app = SiteAskApp(
        SiteAskConfig(
            repo_root=ROOT,
            port=8765,
            backend="auto",
            ls_address="127.0.0.1:41234",
            csrf_token="test-csrf-token-secret",
            project_id="proj-lineage",
            brain_dir=tmp_path,
            ls_transport=_mock_transport,
        ),
        bound_port=8765,
    )

    status, _, raw = app.handle("GET", "/api/ask/health")
    assert status == HTTPStatus.OK
    health = json.loads(raw.decode("utf-8"))
    assert health["backend"] == "antigravity_ls"
    assert health["projectConfigured"] is True
    assert "test-csrf-token-secret" not in raw.decode("utf-8")

    ask_body = json.dumps({
        "question": "Explain WP-18 fail-open behavior.",
        "page": "lineage-onboarding-guide.html",
        "title": "Onboarding Workbench",
        "section": "Step 2",
        "model": "pro",
    }).encode("utf-8")
    status, _, raw = app.handle("POST", "/api/ask", {"Origin": "http://127.0.0.1:8765"}, ask_body)
    assert status == HTTPStatus.OK
    created = json.loads(raw.decode("utf-8"))
    assert created["status"] == "running"
    assert created["conversationId"] == conv_id
    assert seen_calls[0]["headers"]["x-antigravity-csrf-token"] == "test-csrf-token-secret"
    assert seen_calls[0]["headers"]["Connect-Protocol-Version"] == "1"
    assert seen_calls[0]["body"]["projectId"] == "proj-lineage"
    assert seen_calls[0]["body"]["model"] == "pro"
    assert "site-qa" in seen_calls[0]["body"]["tags"]

    status, _, raw = app.handle("GET", f"/api/ask/conversations/{conv_id}")
    assert status == HTTPStatus.OK
    polled = json.loads(raw.decode("utf-8"))
    assert polled["runState"] == "RUN_STATE_IDLE"
    assert polled["answer"] == "Answer from Antigravity LS about WP-18."

    status, _, raw = app.handle("GET", "/api/ask/conversations")
    assert status == HTTPStatus.OK
    listed = json.loads(raw.decode("utf-8"))
    assert len(listed["conversations"]) == 1

    # Invalid conversation ID is rejected cleanly
    status, _, _ = app.handle("GET", "/api/ask/conversations/not-valid/../id")
    assert status == HTTPStatus.BAD_REQUEST
