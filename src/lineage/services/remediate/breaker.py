"""Circuit breaker for opted-in scheduled jobs with human-only resume (WP-43, IR-8)."""
from __future__ import annotations

from pathlib import Path
import re
from typing import Any, Iterable, Mapping, Sequence

import yaml

from lineage.catalog import Catalog
from lineage.config import repository_root
from lineage.urn import normalize, parse


_NON_HUMAN_EXACT = frozenset(
    {
        "system",
        "cron",
        "bot",
        "auto",
        "scheduler",
        "ci",
        "automation",
        "automated",
        "svc",
        "service",
        "robot",
        "github",
        "actions",
        "airflow",
        "dagster",
        "prefect",
        "jenkins",
        "pipeline",
        "runner",
        "workflow",
        "daemon",
    }
)
_NON_HUMAN_PREFIXES = (
    "bot:",
    "cron:",
    "service:",
    "svc:",
    "system:",
    "auto:",
    "automated:",
    "ci:",
    "scheduler:",
    "automation:",
    "github:",
    "actions:",
    "airflow:",
    "dagster:",
    "prefect:",
    "jenkins:",
    "pipeline:",
    "runner:",
    "workflow:",
)
_NON_HUMAN_TOKENS_ANYWHERE = frozenset(
    {
        "bot",
        "cron",
        "cronjob",
        "dependabot",
        "renovate",
        "scheduler",
        "serviceaccount",
        "svcacct",
        "automation",
        "automated",
        "robot",
        "github",
        "actions",
        "airflow",
        "dagster",
        "prefect",
        "jenkins",
        "workflow",
    }
)
_NON_HUMAN_TOKENS_LOCAL = _NON_HUMAN_TOKENS_ANYWHERE | frozenset(
    {
        "system",
        "auto",
        "ci",
        "svc",
        "service",
        "noreply",
        "pipeline",
        "runner",
        "daemon",
        "worker",
        "agent",
        "script",
    }
)
_NON_HUMAN_MARKER_RE = re.compile(
    r"[\[(]\s*(?:bot|auto|automated|automation|ci|cron|pipeline|runner|system|workflow|svc|service|daemon|agent)\s*[\])]"
)
_TOKEN_SPLIT_RE = re.compile(r"[^a-z0-9]+")


def _safe_normalize(urn: str) -> str:
    try:
        return normalize(urn)
    except ValueError:
        return str(urn).strip()


def _dataset_urn(urn: str) -> str:
    norm = _safe_normalize(urn)
    try:
        return parse(norm).dataset
    except ValueError:
        return norm.split("#", 1)[0]


class CircuitBreaker:
    """Pause opted-in jobs when an upstream tier-1 element fails; require a person to resume."""

    def __init__(self, jobs: Sequence[Mapping[str, Any]], *, catalog: Any = None) -> None:
        self._jobs: list[dict[str, Any]] = [dict(j) for j in jobs]
        self._jobs_by_id: dict[str, dict[str, Any]] = {j["id"]: j for j in self._jobs}
        self._catalog = catalog
        self._default_catalog: Catalog | None = None
        self.paused: dict[str, dict[str, Any]] = {}
        self.audit_log: list[dict[str, Any]] = []

    def _get_tier(self, urn: str) -> int | None:
        norm = _safe_normalize(urn)
        if isinstance(self._catalog, Catalog):
            try:
                return int(self._catalog.attributes(norm)["tier"])
            except KeyError:
                return None
        if isinstance(self._catalog, Mapping):
            for group in ("datasets", "flags"):
                for k, row in self._catalog.get(group, {}).items():
                    if _safe_normalize(k) == norm and "tier" in row:
                        return int(row["tier"])
            if norm.startswith("svc://"):
                svc_name = norm.rsplit("/", 1)[-1]
                svc_row = self._catalog.get("services", {}).get(svc_name, {})
                if "tier" in svc_row:
                    return int(svc_row["tier"])
            return None

        if self._default_catalog is None:
            cat_path = repository_root() / "fixtures/otel-demo-3.1.0/catalog.yaml"
            if cat_path.is_file():
                self._default_catalog = Catalog(path=cat_path)
        if self._default_catalog is not None:
            try:
                return int(self._default_catalog.attributes(norm)["tier"])
            except KeyError:
                return None
        return None

    def _is_tier1_or_unlisted(self, urn: str) -> bool:
        tier = self._get_tier(urn)
        return tier is None or tier == 1

    def evaluate(self, failing_nodes: Iterable[str]) -> dict[str, Any]:
        """Evaluate failing nodes against job circuit_breaker policies."""
        norm_failing = {_safe_normalize(str(n)) for n in failing_nodes}
        norm_failing_ds = {_dataset_urn(n) for n in norm_failing}
        all_failing = norm_failing | norm_failing_ds

        paused_jobs: list[str] = []
        not_paused: list[str] = []
        notifications: list[dict[str, Any]] = []

        for job in self._jobs:
            job_id = job["id"]
            cb = job.get("circuit_breaker") or {}
            opt_in = bool(cb.get("opt_in", False))
            raw_watch = cb.get("watch") if "watch" in cb else cb.get("watches", [])
            watch = [_safe_normalize(str(w)) for w in (raw_watch or [])]
            matched = [
                w for w in watch
                if (w in all_failing or _dataset_urn(w) in all_failing)
                and self._is_tier1_or_unlisted(w)
            ]

            if opt_in and matched:
                paused_jobs.append(job_id)
                owner = job.get("owner") or "unknown"
                note = {
                    "job": job_id,
                    "owner": owner,
                    "matched_nodes": matched,
                    "resume_policy": cb.get("resume", "person"),
                    "message": f"Paused {job_id} due to failing upstream tier-1 watch {matched}; notify {owner}",
                }
                self.paused[job_id] = note
                notifications.append(note)
                self.audit_log.append({"action": "pause", "job": job_id, "matched_nodes": matched})
            else:
                not_paused.append(job_id)

        return {
            "paused_jobs": paused_jobs,
            "not_paused": not_paused,
            "notifications": notifications,
        }

    def resume(self, job_id: str, actor: str | None = None, is_human: bool = False) -> dict[str, Any]:
        """Resume a paused job only on explicit human instruction (IR-8)."""
        if is_human is not True:
            raise PermissionError(f"Refused non-human resume of {job_id}: human instruction required")
        if not isinstance(actor, str) or not actor.strip():
            raise PermissionError(f"Refused resume of {job_id}: non-empty human actor identity required")
        cleaned = actor.strip().lower()
        local_part = cleaned.split("@", 1)[0]
        all_tokens = {tok for tok in _TOKEN_SPLIT_RE.split(cleaned) if tok}
        local_tokens = {tok for tok in _TOKEN_SPLIT_RE.split(local_part) if tok}
        if (
            cleaned in _NON_HUMAN_EXACT
            or cleaned.startswith(_NON_HUMAN_PREFIXES)
            or "[bot]" in cleaned
            or _NON_HUMAN_MARKER_RE.search(cleaned) is not None
            or bool(all_tokens & _NON_HUMAN_TOKENS_ANYWHERE)
            or bool(local_tokens & _NON_HUMAN_TOKENS_LOCAL)
        ):
            raise PermissionError(f"Refused resume of {job_id}: actor {actor!r} is not human")
        if job_id not in self._jobs_by_id:
            raise ValueError(f"Unknown job: {job_id}")

        self.paused.pop(job_id, None)
        event = {
            "job": job_id,
            "status": "resumed",
            "actor": actor.strip(),
            "is_human": True,
        }
        self.audit_log.append({"action": "resume", **event})
        return event
