"""PR comment provider protocol and local GitHubPRTwin adapter (WP-33)."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from typing import Any, Protocol, runtime_checkable


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@runtime_checkable
class PRCommentProvider(Protocol):
    """Protocol for PR comment and check-run backends (GitHub API or local twin)."""

    def post_comment(
        self,
        repository: str,
        pr: int,
        body: str,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        ...

    def list_comments(self, repository: str, pr: int) -> list[dict[str, Any]]:
        ...

    def set_check_run(
        self,
        repository: str,
        pr: int,
        *,
        name: str = "lineage-impact",
        status: str = "completed",
        conclusion: str = "neutral",
        summary: str = "",
    ) -> dict[str, Any]:
        ...


class GitHubPRTwin:
    """Twin-compatible GitHub PR backend with optional JSON or SQLite persistence."""

    def __init__(self, state_path: Path | str | None = None) -> None:
        self.state_path = Path(state_path) if state_path is not None else None
        self._state: dict[str, list[dict[str, Any]]] = {
            "comments": [],
            "check_runs": [],
            "webhook_events": [],
            "dispute_events": [],
        }
        if self.state_path is not None:
            if self.state_path.suffix in {".db", ".sqlite", ".sqlite3"}:
                self._init_sqlite()
            elif self.state_path.exists():
                loaded = json.loads(self.state_path.read_text(encoding="utf-8"))
                for k in self._state:
                    if isinstance(loaded.get(k), list):
                        self._state[k] = loaded[k]

    def _is_sqlite(self) -> bool:
        return self.state_path is not None and self.state_path.suffix in {".db", ".sqlite", ".sqlite3"}

    def _init_sqlite(self) -> None:
        assert self.state_path is not None
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.state_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pr_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    kind TEXT NOT NULL,
                    repository TEXT NOT NULL,
                    pr INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.commit()

    def _persist_json(self) -> None:
        if self.state_path is None or self._is_sqlite():
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        tmp.write_text(json.dumps(self._state, indent=2, sort_keys=True), encoding="utf-8")
        tmp.replace(self.state_path)

    def _record_event(self, kind: str, repository: str, pr: int, record: dict[str, Any]) -> dict[str, Any]:
        if self._is_sqlite():
            assert self.state_path is not None
            with sqlite3.connect(self.state_path) as conn:
                cur = conn.execute(
                    "INSERT INTO pr_events (kind, repository, pr, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                    (kind, repository, int(pr), json.dumps(record, sort_keys=True), record["created_at"]),
                )
                conn.commit()
                record["id"] = cur.lastrowid
        else:
            record["id"] = len(self._state[kind]) + 1
            self._state[kind].append(deepcopy(record))
            self._persist_json()
        return deepcopy(record)

    def _query_events(self, kind: str, repository: str | None = None, pr: int | None = None) -> list[dict[str, Any]]:
        if self._is_sqlite():
            assert self.state_path is not None
            clauses = ["kind = ?"]
            params: list[Any] = [kind]
            if repository is not None:
                clauses.append("repository = ?")
                params.append(repository)
            if pr is not None:
                clauses.append("pr = ?")
                params.append(int(pr))
            sql = f"SELECT id, payload_json FROM pr_events WHERE {' AND '.join(clauses)} ORDER BY id"
            with sqlite3.connect(self.state_path) as conn:
                rows = conn.execute(sql, params).fetchall()
            out = []
            for row_id, raw in rows:
                item = json.loads(raw)
                item["id"] = row_id
                out.append(item)
            return out
        return [
            deepcopy(item)
            for item in self._state[kind]
            if (repository is None or item.get("repository") == repository)
            and (pr is None or item.get("pr") == int(pr))
        ]

    def post_comment(
        self,
        repository: str,
        pr: int,
        body: str,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        record = {
            "repository": repository,
            "pr": int(pr),
            "body": body,
            "metadata": deepcopy(metadata or {}),
            "created_at": _utc_now(),
        }
        return self._record_event("comments", repository, pr, record)

    def list_comments(self, repository: str, pr: int) -> list[dict[str, Any]]:
        return self._query_events("comments", repository=repository, pr=pr)

    def set_check_run(
        self,
        repository: str,
        pr: int,
        *,
        name: str = "lineage-impact",
        status: str = "completed",
        conclusion: str = "neutral",
        summary: str = "",
    ) -> dict[str, Any]:
        record = {
            "repository": repository,
            "pr": int(pr),
            "name": name,
            "status": status,
            "conclusion": conclusion,
            "summary": summary,
            "created_at": _utc_now(),
        }
        return self._record_event("check_runs", repository, pr, record)

    def get_check_runs(self, repository: str, pr: int) -> list[dict[str, Any]]:
        return self._query_events("check_runs", repository=repository, pr=pr)

    def emit_webhook(self, event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        pr = int(payload.get("pr") or 0)
        repo = str(payload.get("repository") or "opentelemetry-demo")
        record = {
            "event_type": event_type,
            "repository": repo,
            "pr": pr,
            "payload": deepcopy(payload),
            "created_at": _utc_now(),
        }
        return self._record_event("webhook_events", repo, pr, record)

    def record_dispute(self, pr: int, edge_key: str, actor: str, comment: str, *, repository: str = "opentelemetry-demo") -> dict[str, Any]:
        record = {
            "repository": repository,
            "pr": int(pr),
            "edge_key": edge_key,
            "actor": actor,
            "comment": comment,
            "created_at": _utc_now(),
        }
        return self._record_event("dispute_events", repository, pr, record)
