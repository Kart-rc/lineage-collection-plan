"""Stateful & batch OpenLineage collector with 1m UTC rollup, EvidenceEmitter, and EventArchive (WP-27)."""
from __future__ import annotations

from collections import Counter
import json
from pathlib import Path
from typing import Iterable, Mapping

from lineage.archive import EventArchive
from lineage.evidence import EvidenceEmitter, prepare_event
from lineage.resolve import Resolver

from .mapper import DEFAULT_PRODUCER, ingest_run_event


class OpenLineageCollector:
    """Ingest OpenLineage RunEvents into validated ``envelope-v2`` events with 1m rollup."""

    def __init__(
        self,
        *,
        resolver: Resolver | None = None,
        producer: str = DEFAULT_PRODUCER,
        emitter: EvidenceEmitter | None = None,
        archive: EventArchive | None = None,
        rollup_minute: bool = True,
        event_types: tuple[str, ...] = ("COMPLETE",),
    ):
        self.resolver = resolver or Resolver()
        self.producer = producer
        self.emitter = emitter
        self.archive = archive
        self.rollup_minute = rollup_minute
        self.event_types = event_types
        self.diagnostics: Counter = Counter()
        self._buckets: dict[tuple[str, str, str, str, str], dict] = {}
        self.archived_digests: list[str] = []

    def ingest_event(self, run_event: Mapping, *, raw_ref: str | None = None) -> list[dict]:
        """Ingest one OpenLineage ``RunEvent``, optionally stage/emit, and return v2 events."""
        try:
            events = ingest_run_event(
                run_event,
                resolver=self.resolver,
                raw_ref=raw_ref,
                producer=self.producer,
                event_types=self.event_types,
                rollup_minute=self.rollup_minute,
            )
        except ValueError:
            self.diagnostics["invalid_run_events"] += 1
            raise

        self.diagnostics["run_events_processed"] += 1
        if not events:
            self.diagnostics["skipped_run_events"] += 1
            return []

        for event in events:
            edge = event["edge"]
            key = (
                edge["from"]["namespace"],
                edge["from"]["name"],
                edge["to"]["namespace"],
                edge["to"]["name"],
                event["eventTime"],
            )
            bucket = self._buckets.get(key)
            if bucket is None:
                self._buckets[key] = {
                    "event": event,
                    "count": event["evidence"].get("count", 1),
                    "elements": {
                        (
                            el.get("from"),
                            el.get("to"),
                            el["class"],
                            el["subtype"],
                            bool(el.get("masking", False)),
                            el.get("exprHash"),
                        ): dict(el)
                        for el in edge.get("elements") or ()
                    },
                }
            else:
                bucket["count"] += event["evidence"].get("count", 1)
                for el in edge.get("elements") or ():
                    el_key = (
                        el.get("from"),
                        el.get("to"),
                        el["class"],
                        el["subtype"],
                        bool(el.get("masking", False)),
                        el.get("exprHash"),
                    )
                    bucket["elements"][el_key] = dict(el)

        return events

    def ingest_batch(self, run_events: Iterable[Mapping], *, raw_ref: str | None = None) -> list[dict]:
        collected: list[dict] = []
        for ev in run_events:
            collected.extend(self.ingest_event(ev, raw_ref=raw_ref))
        return collected

    def ingest_file(self, path: str | Path, *, strict: bool = False) -> list[dict]:
        file_path = Path(path)
        raw_ref = file_path.resolve().as_uri()
        text = file_path.read_text(encoding="utf-8").strip()
        if not text:
            return []
        if file_path.suffix.lower() != ".jsonl" and (text.startswith("[") or text.startswith("{")):
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                parsed = None
            if isinstance(parsed, dict):
                return self.ingest_event(parsed, raw_ref=raw_ref)
            if isinstance(parsed, list):
                if strict:
                    return self.ingest_batch(parsed, raw_ref=raw_ref)
                collected_list: list[dict] = []
                for item in parsed:
                    if not isinstance(item, Mapping):
                        self.diagnostics["malformed_jsonl_lines"] += 1
                        continue
                    try:
                        collected_list.extend(self.ingest_event(item, raw_ref=raw_ref))
                    except ValueError:
                        continue
                return collected_list
        collected: list[dict] = []
        for line in text.splitlines():
            if not line.strip():
                continue
            try:
                doc = json.loads(line)
            except ValueError:
                self.diagnostics["malformed_jsonl_lines"] += 1
                if strict:
                    raise
                continue
            if not isinstance(doc, Mapping):
                self.diagnostics["malformed_jsonl_lines"] += 1
                if strict:
                    raise ValueError("JSONL line must decode to a JSON object")
                continue
            try:
                collected.extend(self.ingest_event(doc, raw_ref=raw_ref))
            except ValueError:
                if strict:
                    raise
                continue
        return collected

    def flush(self) -> list[dict]:
        """Finalize rolled-up events, stage in ``EventArchive`` if set, and send to ``EvidenceEmitter``."""
        out: list[dict] = []
        for key in sorted(self._buckets):
            bucket = self._buckets[key]
            base = dict(bucket["event"])
            edge = dict(base["edge"])
            edge["elements"] = [
                bucket["elements"][k]
                for k in sorted(
                    bucket["elements"],
                    key=lambda item: (
                        item[0] or "",
                        item[1] or "",
                        item[2],
                        item[3],
                        item[4],
                        item[5] or "",
                    ),
                )
            ]
            evidence = dict(base["evidence"])
            evidence.pop("weight", None)
            evidence["count"] = bucket["count"]
            prepared = prepare_event(
                {
                    "schemaVersion": "2",
                    "eventType": "EVIDENCE",
                    "eventTime": base["eventTime"],
                    "producer": self.producer,
                    "edge": edge,
                    "evidence": evidence,
                }
            )
            if self.archive is not None:
                digest = self.archive.stage(prepared, prepared["eventTime"])
                self.archive.accept(digest, [])
                self.archived_digests.append(digest)
            if self.emitter is not None:
                if not self.emitter.emit(prepared):
                    self.diagnostics["emitter_dropped"] += 1
            out.append(prepared)
        self._buckets.clear()
        return out
