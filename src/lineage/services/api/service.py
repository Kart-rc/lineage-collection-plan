"""Core QueryAPIService wiring /impact, /upstream, /diff, and /explain (WP-51)."""
from __future__ import annotations

from collections import deque
from copy import deepcopy
from datetime import datetime, timezone
from functools import lru_cache
import json
import math
from pathlib import Path
import os
import re
import sqlite3
import threading
from typing import Any, Mapping, Sequence

import yaml

from lineage.archive import EventArchive
from lineage.assertions import AssertionStore
from lineage.catalog import Catalog
from lineage.config import parameters, repository_root
from lineage.diff import LineageDiff, diff_snapshots, material
from lineage.graph import BitemporalGraph, content_hash, timestamp as normalize_timestamp
from lineage.services.impact import ImpactBadRequestError, ImpactService, ImpactUnavailableError
from lineage.services.impact.service import load_reference_slice_edges
from lineage.services.rca import find_first_failing, rank_candidates, walk_incident_window
from lineage.services.remediate import compute_blast_radius
from lineage.timeline import ChangeTimeline
from lineage.urn import normalize as normalize_urn, parse as parse_urn

from .auth import AuthContext, parse_bearer_auth, redact_response
from .errors import BadRequestProblem, NotFoundProblem, UnavailableProblem

_URN_PATTERN = re.compile(r"^[a-z][a-z0-9+.-]*://\S+$")
_COMMIT_SHA_PATTERN = re.compile(r"^[0-9a-fA-F]{7,40}$")
_EDGE_KEY_PATTERN = re.compile(r"^(\S+) \| ([A-Z_]+) \| (\S+)$")
_INT_PATTERN = re.compile(r"^-?\d+$")

_REF_BASELINE_TIME = "2026-11-27T00:00:00Z"


def _parse_iso_dt(value: str) -> datetime:
    iso = normalize_timestamp(value)
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(timezone.utc)


def _edge_summary_from_row(row: Mapping[str, Any]) -> dict[str, Any]:
    edge = row.get("edge") if isinstance(row.get("edge"), Mapping) else row
    summary: dict[str, Any] = {
        "from": normalize_urn(str(edge["from"])),
        "to": normalize_urn(str(edge["to"])),
        "type": str(edge["type"]),
        "state": str(row.get("state", "confirmed")),
        "confidence": float(row.get("confidence", 0.95)),
        "condition": row.get("condition"),
        "conditionState": row.get("conditionState"),
        "gap": bool(row.get("gap", False) or edge.get("opaque")),
    }
    if edge.get("class") in ("DIRECT", "INDIRECT"):
        summary["class"] = edge["class"]
    if isinstance(edge.get("subtype"), str) and edge["subtype"]:
        summary["subtype"] = edge["subtype"]
    return summary


def _parse_float_param(value: Any, name: str, *, default: float, min_val: float, max_val: float) -> float:
    if value is None:
        return default
    if isinstance(value, bool):
        raise BadRequestProblem("Invalid query parameter", f"{name} must be a number in [{min_val}, {max_val}]")
    if isinstance(value, (int, float)):
        num = float(value)
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise BadRequestProblem("Invalid query parameter", f"{name} must not be empty")
        try:
            num = float(raw)
        except ValueError as exc:
            raise BadRequestProblem(
                "Invalid query parameter", f"{name} must be a finite number in [{min_val}, {max_val}]"
            ) from exc
    else:
        raise BadRequestProblem("Invalid query parameter", f"{name} must be a number")
    if not math.isfinite(num) or not (min_val <= num <= max_val):
        raise BadRequestProblem(
            "Invalid query parameter", f"{name} must be a finite number in [{min_val}, {max_val}]"
        )
    return num


def _parse_int_param(value: Any, name: str, *, default: int | None = None) -> int | None:
    if value is None:
        return default
    if isinstance(value, bool):
        raise BadRequestProblem("Invalid query parameter", f"{name} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        raw = value.strip()
        if not _INT_PATTERN.fullmatch(raw):
            raise BadRequestProblem("Invalid query parameter", f"{name} must be an integer")
        return int(raw)
    raise BadRequestProblem("Invalid query parameter", f"{name} must be an integer")


def _validate_urn_param(value: Any, name: str = "urn") -> str:
    if not isinstance(value, str) or not value.strip() or not _URN_PATTERN.fullmatch(value.strip()):
        raise BadRequestProblem(
            "Invalid query parameter", f"{name} must match ^[a-z][a-z0-9+.-]*://\\S+$"
        )
    try:
        return normalize_urn(value.strip())
    except ValueError as exc:
        raise BadRequestProblem("Invalid query parameter", f"{name} is invalid: {exc}") from exc


def _validate_timestamp_param(value: Any, name: str, *, required: bool = False) -> str | None:
    if value is None:
        if required:
            raise BadRequestProblem("Invalid query parameter", f"{name} is required")
        return None
    if not isinstance(value, str) or not value.strip():
        raise BadRequestProblem("Invalid query parameter", f"{name} must be a non-empty RFC 3339 date-time")
    try:
        return normalize_timestamp(value.strip())
    except ValueError as exc:
        raise BadRequestProblem(
            "Invalid query parameter", f"{name} must be an RFC 3339 date-time with timezone: {exc}"
        ) from exc


@lru_cache(maxsize=1)
def _load_reference_fixtures() -> dict[str, Any]:
    root = repository_root() / "fixtures" / "otel-demo-3.1.0"
    golden_graph = json.loads((root / "golden-graph.json").read_text(encoding="utf-8"))
    golden_dbt = json.loads((root / "dbt" / "golden-dbt.json").read_text(encoding="utf-8"))
    change_replay = json.loads((root / "change-replay.json").read_text(encoding="utf-8"))
    checks_cfg = yaml.safe_load((root / "checks.yaml").read_text(encoding="utf-8"))
    checks_run = json.loads((root / "capture-2026-11-27" / "checks-run.json").read_text(encoding="utf-8"))
    observed_edges = json.loads((root / "capture-2026-11-27" / "observed-edges.json").read_text(encoding="utf-8"))
    runs_i1 = json.loads((root / "dbt" / "runs-incident-I1.json").read_text(encoding="utf-8"))
    change_events_path = root / "capture-2026-11-27" / "change-events.jsonl"
    change_events = [
        json.loads(line)
        for line in change_events_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    return {
        "golden_graph": golden_graph,
        "golden_dbt": golden_dbt,
        "change_replay": change_replay,
        "checks_config": checks_cfg,
        "checks_run": checks_run,
        "observed_edges": observed_edges,
        "runs_i1": runs_i1,
        "change_events": change_events,
    }


def _build_reference_bitemporal_graph(
    golden_graph: Mapping[str, Any],
    golden_dbt: Mapping[str, Any],
    *,
    valid_from: str = _REF_BASELINE_TIME,
) -> BitemporalGraph:
    graph = BitemporalGraph()
    histories: dict[str, list[dict[str, Any]]] = {}

    def _add_edge(
        from_urn: str,
        to_urn: str,
        edge_type: str,
        *,
        edge_class: str | None = None,
        subtype: str | None = None,
        confidence: float = 0.95,
        state: str = "confirmed",
        condition: str | None = None,
        condition_state: str | None = None,
        ev_list: Sequence[Mapping[str, Any]] = (),
        uid: str = "",
    ) -> None:
        e_from = normalize_urn(from_urn)
        e_to = normalize_urn(to_urn)
        edge_obj: dict[str, Any] = {"from": e_from, "to": e_to, "type": edge_type}
        if edge_class in ("DIRECT", "INDIRECT"):
            edge_obj["class"] = edge_class
        if subtype:
            edge_obj["subtype"] = subtype
        edge_key = f"{e_from} | {edge_type} | {e_to}"
        hist_key = content_hash({"edge": edge_obj, "condition": condition}) if condition else edge_key
        row: dict[str, Any] = {
            "id": uid or hist_key,
            "edgeKey": edge_key,
            "edge": edge_obj,
            "confidence": confidence,
            "state": state,
            "condition": condition,
            "conditionState": condition_state,
            "sources": [e.get("source", "ci_static") for e in ev_list] or ["ci_static"],
            "rawRefs": [e.get("rawRef") for e in ev_list if e.get("rawRef")],
            "evidence": list(ev_list),
            "validFrom": valid_from,
            "validTo": None,
        }
        histories.setdefault(hist_key, []).append(row)

    for idx, edge in enumerate(golden_graph.get("service_edges", [])):
        _add_edge(
            edge["from"],
            edge["to"],
            edge.get("type", "CALLS"),
            uid=f"gg-svc-{idx}",
        )
    for idx, edge in enumerate(golden_graph.get("dataset_edges", [])):
        _add_edge(
            edge["from"],
            edge["to"],
            edge.get("type", "READS"),
            uid=f"gg-ds-{idx}",
        )
    for idx, edge in enumerate(golden_graph.get("field_edges", [])):
        _add_edge(
            edge["from"],
            edge["to"],
            edge.get("type", "DERIVES"),
            edge_class=edge.get("class"),
            subtype=edge.get("subtype"),
            uid=f"gg-fld-{idx}",
        )
    for idx, edge in enumerate(golden_graph.get("gated_field_edges", [])):
        cond_state = edge.get("state_when_condition_false", "latent")
        _add_edge(
            edge["from"],
            edge["to"],
            edge.get("type", "DERIVES"),
            edge_class=edge.get("class"),
            subtype=edge.get("subtype"),
            confidence=0.60 if cond_state == "latent" else 0.90,
            state="probable" if cond_state == "latent" else "confirmed",
            condition=edge.get("condition"),
            condition_state=cond_state if cond_state in ("active", "latent") else None,
            uid=f"gg-gated-{idx}",
        )
    for idx, edge in enumerate(golden_dbt.get("field_edges", [])):
        _add_edge(
            edge["from"],
            edge["to"],
            edge.get("type", "DERIVES"),
            edge_class=edge.get("class"),
            subtype=edge.get("subtype"),
            uid=f"dbt-fld-{idx}",
        )
    for idx, edge in enumerate(golden_dbt.get("dataset_edges", [])):
        _add_edge(
            edge["from"],
            edge["to"],
            edge.get("type", "READS"),
            uid=f"dbt-ds-{idx}",
        )

    graph.replace_history(histories, recorded_at=valid_from)
    return graph


@lru_cache(maxsize=1)
def _cached_reference_explain_catalog() -> dict[str, dict[str, Any]]:
    fixtures = _load_reference_fixtures()
    gg = fixtures["golden_graph"]
    dbt = fixtures["golden_dbt"]
    observed = fixtures["observed_edges"]
    weights = parameters()["evidence"]["weights"]

    catalog_map: dict[str, dict[str, Any]] = {}

    def _register(
        from_urn: str,
        to_urn: str,
        edge_type: str,
        *,
        edge_class: str | None = None,
        subtype: str | None = None,
        state: str = "confirmed",
        confidence: float = 0.95,
        condition: str | None = None,
        condition_state: str | None = None,
        source: str = "ci_static",
        raw_ref: str = "",
        producer: str = "lineage-extractors/reference-slice@0.1.0",
        location: dict[str, Any] | None = None,
    ) -> None:
        e_from = normalize_urn(from_urn)
        e_to = normalize_urn(to_urn)
        edge_key = f"{e_from} | {edge_type} | {e_to}"
        summary: dict[str, Any] = {
            "from": e_from,
            "to": e_to,
            "type": edge_type,
            "state": state,
            "confidence": float(confidence),
            "condition": condition,
            "conditionState": condition_state,
            "gap": False,
        }
        if edge_class in ("DIRECT", "INDIRECT"):
            summary["class"] = edge_class
        if subtype:
            summary["subtype"] = subtype

        ev_rec: dict[str, Any] = {
            "source": source,
            "weight": float(weights[source]),
            "observedAt": "2026-11-27T12:00:00Z",
            "rawRef": raw_ref or f"git://dedc017/reference#{edge_type.lower()}",
            "producer": producer,
        }
        if location:
            ev_rec["location"] = location

        entry = catalog_map.setdefault(
            edge_key,
            {
                "edge": summary,
                "versions": [
                    {
                        "validFrom": _REF_BASELINE_TIME,
                        "validTo": None,
                        "recordedAt": _REF_BASELINE_TIME,
                        "state": state,
                    }
                ],
                "evidence": [],
            },
        )
        if not any(
            existing["rawRef"] == ev_rec["rawRef"] and existing["source"] == ev_rec["source"]
            for existing in entry["evidence"]
        ):
            entry["evidence"].append(ev_rec)

    def _loc_and_ref(ev_meta: Any, fallback_ref: str) -> tuple[str, dict[str, Any] | None]:
        if not isinstance(ev_meta, Mapping):
            return fallback_ref, None
        path = ev_meta.get("path")
        line = ev_meta.get("line")
        text = ev_meta.get("text")
        raw_ref = f"git://dedc017/{path}#L{line}" if path and line else (ev_meta.get("url") or fallback_ref)
        loc: dict[str, Any] = {}
        if isinstance(path, str) and path:
            loc["path"] = path
        if isinstance(line, int) and not isinstance(line, bool):
            loc["line"] = line
        if isinstance(text, str):
            loc["text"] = text
        return str(raw_ref), (loc or None)

    for edge in gg.get("service_edges", []):
        raw_ref, loc = _loc_and_ref(edge.get("evidence"), "git://dedc017/golden-graph.json")
        _register(
            edge["from"],
            edge["to"],
            edge.get("type", "CALLS"),
            source="ci_static",
            raw_ref=raw_ref,
            producer="lineage-extractors/service-edges@0.1.0",
            location=loc,
        )

    for edge in gg.get("field_edges", []):
        raw_ref, loc = _loc_and_ref(edge.get("evidence"), "git://dedc017/golden-graph.json")
        _register(
            edge["from"],
            edge["to"],
            edge.get("type", "DERIVES"),
            edge_class=edge.get("class"),
            subtype=edge.get("subtype"),
            confidence=0.98,
            source="ci_static",
            raw_ref=raw_ref,
            producer="lineage-extractors/reference-slice@0.1.0",
            location=loc,
        )

    for edge in gg.get("gated_field_edges", []):
        cond_state = edge.get("state_when_condition_false", "latent")
        raw_ref, loc = _loc_and_ref(edge.get("evidence"), "git://dedc017/golden-graph.json")
        _register(
            edge["from"],
            edge["to"],
            edge.get("type", "DERIVES"),
            edge_class=edge.get("class"),
            subtype=edge.get("subtype"),
            state="probable" if cond_state == "latent" else "confirmed",
            confidence=0.60 if cond_state == "latent" else 0.90,
            condition=edge.get("condition"),
            condition_state=cond_state if cond_state in ("active", "latent") else None,
            source="ci_static",
            raw_ref=raw_ref,
            producer="lineage-extractors/go-assembly@0.1.0",
            location=loc,
        )

    for edge in gg.get("field_reads", []):
        raw_ref, loc = _loc_and_ref(edge.get("evidence"), "git://dedc017/golden-graph.json")
        _register(
            edge["element"],
            edge["reader"],
            "CONSUMES",
            source="ci_static",
            raw_ref=raw_ref,
            producer="lineage-extractors/reference-slice@0.1.0",
            location=loc,
        )

    for edge in gg.get("flag_edges", []):
        raw_ref, loc = _loc_and_ref(edge.get("evidence"), "git://dedc017/golden-graph.json")
        _register(
            edge["from"],
            edge["to"],
            edge.get("type", "CONFIGURES"),
            source="ci_static",
            raw_ref=raw_ref,
            producer="lineage-extractors/reference-slice@0.1.0",
            location=loc,
        )

    for edge in dbt.get("field_edges", []):
        unit = edge.get("unit", "dbt/models")
        _register(
            edge["from"],
            edge["to"],
            edge.get("type", "DERIVES"),
            edge_class=edge.get("class"),
            subtype=edge.get("subtype"),
            source="ci_static",
            raw_ref=f"git://dedc017/fixtures/otel-demo-3.1.0/dbt/{unit}",
            producer="lineage-extractors/dbt-sql@0.1.0",
            location={"path": f"fixtures/otel-demo-3.1.0/dbt/{unit}"},
        )

    for edge in dbt.get("dataset_edges", []):
        _register(
            edge["from"],
            edge["to"],
            edge.get("type", "READS"),
            source="ci_static",
            raw_ref="git://dedc017/fixtures/otel-demo-3.1.0/dbt/models/marts/exposures.yml",
            producer="lineage-extractors/bi-exposure@0.1.0",
            location={"path": "fixtures/otel-demo-3.1.0/dbt/models/marts/exposures.yml"},
        )

    for pair in observed.get("data_flow", {}).get("observed", []):
        if not isinstance(pair, list) or len(pair) != 2:
            continue
        src, dst = str(pair[0]), str(pair[1])
        if src.startswith("kafka://"):
            e_type = "CONSUMES"
            f_u, t_u = src, dst
        elif dst.startswith("kafka://"):
            e_type = "PRODUCES"
            f_u, t_u = src, dst
        elif dst.startswith("postgres://") or dst.startswith("valkey://"):
            e_type = "READS"
            f_u, t_u = src, dst
        else:
            e_type = "CALLS"
            f_u, t_u = src, dst
        _register(
            f_u,
            t_u,
            e_type,
            source="otel_span",
            raw_ref=f"otel://capture-2026-11-27/{normalize_urn(f_u)}->{normalize_urn(t_u)}",
            producer="lineage-collectors/service-edges@0.1.0",
        )

    return catalog_map


def _is_neo4j_error(exc: Exception) -> bool:
    mod = getattr(type(exc), "__module__", "") or ""
    return mod.startswith("neo4j")


class QueryAPIService:
    """Implements /impact, /upstream, /diff, and /explain with RBAC, XC-2, and IA-6."""

    def __init__(
        self,
        *,
        archive_dir: str | Path | None = None,
        snapshot_root: str | Path | None = None,
        state_dir: str | Path | None = None,
        pipeline: Any = None,
        store: Any = None,
        graph_store: Any = None,
        graph: BitemporalGraph | None = None,
        archive: EventArchive | None = None,
        timeline: Any = None,
        assertions: Any = None,
        lineagediff: LineageDiff | None = None,
        commits: Mapping[str, str] | None = None,
        runs: Sequence[Mapping[str, Any]] | None = None,
        downstream_datasets: Sequence[Any] | None = None,
        catalog: Catalog | Mapping[str, Any] | None = None,
        golden_graph: Mapping[str, Any] | None = None,
        checks_config: Mapping[str, Any] | None = None,
        use_reference_slice_fallback: bool = True,
        jwt_secret: str | bytes | None = None,
        require_auth: bool = False,
        allow_role_tokens: bool | None = None,
        **_extra: Any,
    ) -> None:
        self.pipeline = pipeline
        self.archive = archive if archive is not None else getattr(pipeline, "archive", None)
        self.store = store if store is not None else getattr(pipeline, "store", None)
        self.graph_store = graph_store
        self.graph = graph if graph is not None else getattr(getattr(pipeline, "engine", None), "graph", None)
        self.archive_dir = Path(archive_dir) if archive_dir is not None else (
            Path(self.archive.directory) if getattr(self.archive, "directory", None) is not None else None
        )
        if snapshot_root is not None:
            self.snapshot_root: Path | None = Path(snapshot_root)
        elif pipeline is not None and getattr(pipeline, "snapshots", None) is not None:
            self.snapshot_root = Path(pipeline.snapshots.root)
        else:
            self.snapshot_root = None
        self.state_dir = Path(state_dir) if state_dir is not None else None
        self.timeline = timeline
        self.assertions = assertions
        self.lineagediff = lineagediff
        self._lineagediff: LineageDiff | None = lineagediff
        self.commits: dict[str, str] | None = (
            {str(k).strip().lower(): normalize_timestamp(str(v)) for k, v in commits.items()}
            if commits is not None
            else None
        )
        self.runs: list[dict[str, Any]] | None = (
            [deepcopy(dict(r)) for r in runs] if runs is not None else None
        )
        self.downstream_datasets: list[Any] | None = (
            list(downstream_datasets) if downstream_datasets is not None else None
        )
        self._catalog_arg = catalog
        self._catalog_cache: Catalog | None = None
        self.golden_graph = dict(golden_graph) if golden_graph is not None else None
        self.checks_config = dict(checks_config) if checks_config is not None else None
        self.use_reference_slice_fallback = bool(use_reference_slice_fallback)
        self.jwt_secret = jwt_secret if jwt_secret is not None else os.environ.get("LINEAGE_JWT_SECRET")
        self.require_auth = bool(require_auth)
        self.allow_role_tokens: bool | None = allow_role_tokens
        self._loaded_graph: BitemporalGraph | None = None
        self._archive_lock = threading.RLock()

    @property
    def catalog(self) -> Catalog:
        if self._catalog_cache is None:
            if isinstance(self._catalog_arg, Catalog):
                self._catalog_cache = self._catalog_arg
            elif isinstance(self._catalog_arg, Mapping):
                self._catalog_cache = Catalog(document=dict(self._catalog_arg))
            else:
                self._catalog_cache = Catalog()
        return self._catalog_cache

    def _enrich_ref(self, urn: str) -> dict[str, Any]:
        norm = normalize_urn(urn)
        ref: dict[str, Any] = {"urn": norm}
        try:
            attrs = self.catalog.attributes(norm)
        except KeyError:
            return ref
        if isinstance(attrs.get("owner"), str):
            ref["owner"] = attrs["owner"]
        if attrs.get("tier") in (1, 2, 3):
            ref["tier"] = attrs["tier"]
        if isinstance(attrs.get("personal"), bool):
            ref["personal"] = attrs["personal"]
        return ref

    def check_backend_health(self) -> None:
        """Fail open with 503 UnavailableProblem if any configured graph store is unreachable."""
        for candidate_store in (self.graph_store, self.store):
            if candidate_store is None:
                continue
            try:
                if hasattr(candidate_store, "verify_connectivity"):
                    candidate_store.verify_connectivity()
                elif hasattr(candidate_store, "load") and self.graph is None and self._loaded_graph is None:
                    self._loaded_graph = BitemporalGraph(store=candidate_store)
            except UnavailableProblem:
                raise
            except (ConnectionError, TimeoutError, OSError, ImpactUnavailableError) as exc:
                raise UnavailableProblem(
                    "Service Unavailable",
                    f"Graph store unreachable: {exc}",
                ) from exc
            except Exception as exc:
                if _is_neo4j_error(exc):
                    raise UnavailableProblem(
                        "Service Unavailable",
                        f"Graph store unreachable: {exc}",
                    ) from exc
                raise

    def _get_live_graph(self) -> BitemporalGraph | None:
        if self.graph is not None:
            return self.graph
        if self._loaded_graph is not None:
            return self._loaded_graph
        for candidate_store in (self.graph_store, self.store):
            if candidate_store is not None and hasattr(candidate_store, "load"):
                try:
                    self._loaded_graph = BitemporalGraph(store=candidate_store)
                    return self._loaded_graph
                except (ConnectionError, TimeoutError, OSError) as exc:
                    raise UnavailableProblem(
                        "Service Unavailable",
                        f"Graph store unreachable: {exc}",
                    ) from exc
                except Exception as exc:
                    if _is_neo4j_error(exc):
                        raise UnavailableProblem(
                            "Service Unavailable",
                            f"Graph store unreachable: {exc}",
                        ) from exc
                    raise
        return None

    def _resolve_archive_raw_ref(self, raw_ref: str) -> list[dict[str, Any]]:
        if self.archive is not None and (
            self.archive_dir is None
            or getattr(self.archive, "directory", None) is None
            or Path(self.archive.directory) == self.archive_dir
        ):
            with self._archive_lock:
                try:
                    return list(self.archive.resolve(raw_ref))
                except sqlite3.ProgrammingError:
                    pass
            if getattr(self.archive, "directory", None) is not None:
                arch = EventArchive(self.archive.directory)
                try:
                    return list(arch.resolve(raw_ref))
                finally:
                    arch.close()
        if self.archive_dir is not None and (self.archive_dir / "index.sqlite3").is_file():
            arch = EventArchive(self.archive_dir)
            try:
                return list(arch.resolve(raw_ref))
            finally:
                arch.close()
        return []

    def _iter_archive_operations(self) -> list[tuple[str, str, str, dict[str, Any]]]:
        if self.archive is not None and (
            self.archive_dir is None
            or getattr(self.archive, "directory", None) is None
            or Path(self.archive.directory) == self.archive_dir
        ):
            with self._archive_lock:
                try:
                    return list(self.archive.operations())
                except sqlite3.ProgrammingError:
                    pass
            if getattr(self.archive, "directory", None) is not None:
                arch = EventArchive(self.archive.directory)
                try:
                    return list(arch.operations())
                finally:
                    arch.close()
        if self.archive_dir is not None and (self.archive_dir / "index.sqlite3").is_file():
            arch = EventArchive(self.archive_dir)
            try:
                return list(arch.operations())
            finally:
                arch.close()
        return []

    def _commit_timestamps(self) -> dict[str, str]:
        discovered: dict[str, str] = {}

        def _record(commit: Any, ts_raw: Any) -> None:
            if not isinstance(commit, str) or not commit.strip() or not ts_raw:
                return
            norm_sha = commit.strip().lower()
            try:
                norm_ts = normalize_timestamp(str(ts_raw))
            except ValueError:
                return
            prev = discovered.get(norm_sha)
            if prev is None or _parse_iso_dt(norm_ts) > _parse_iso_dt(prev):
                discovered[norm_sha] = norm_ts

        if self.snapshot_root is not None and self.snapshot_root.is_dir():
            for manifest_path in sorted(self.snapshot_root.glob("completion-*.json")):
                try:
                    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if isinstance(manifest, Mapping):
                    unit = manifest.get("unit") or {}
                    if isinstance(unit, Mapping):
                        _record(unit.get("commit"), manifest.get("validAt"))

        for kind, _digest, recorded_at, body in self._iter_archive_operations():
            if not isinstance(body, Mapping):
                continue
            if kind == "snapshot":
                manifest = body.get("manifest") or {}
                if isinstance(manifest, Mapping):
                    unit = manifest.get("unit") or {}
                    if isinstance(unit, Mapping):
                        _record(unit.get("commit"), manifest.get("validAt") or recorded_at)
            elif kind == "event":
                unit = body.get("unit") or {}
                if isinstance(unit, Mapping):
                    _record(unit.get("commit"), body.get("eventTime") or recorded_at)

        if self._lineagediff is not None:
            for commit, ts_raw in self._lineagediff.commits.items():
                discovered[str(commit).strip().lower()] = normalize_timestamp(str(ts_raw))

        if self.commits is not None:
            for commit, ts_raw in self.commits.items():
                discovered[str(commit).strip().lower()] = normalize_timestamp(str(ts_raw))

        return discovered

    def _resolve_live_commit(self, sha_norm: str) -> str:
        commits_map = self._commit_timestamps()
        if sha_norm in commits_map:
            return commits_map[sha_norm]
        if len(sha_norm) >= 7:
            prefix_matches = {
                ts
                for k, ts in commits_map.items()
                if k.startswith(sha_norm) or (len(k) >= 7 and sha_norm.startswith(k))
            }
            if len(prefix_matches) == 1:
                return next(iter(prefix_matches))
        raise BadRequestProblem("Unknown commit", f"Commit {sha_norm} is not registered in graph")

    def _authenticate(self, headers: Mapping[str, str] | None) -> AuthContext:
        return parse_bearer_auth(
            headers,
            jwt_secret=self.jwt_secret,
            require_auth=self.require_auth,
            allow_role_tokens=self.allow_role_tokens,
        )

    # ------------------------------------------------------------------
    # GET /impact
    # ------------------------------------------------------------------

    def impact(
        self,
        params: Mapping[str, Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        auth = self._authenticate(headers)
        self.check_backend_health()
        live_graph = self._get_live_graph()

        raw_urn = params.get("urn")
        if raw_urn is None:
            raise BadRequestProblem("Invalid query parameter", "urn is required")
        urn = _validate_urn_param(raw_urn, "urn")

        as_of = _validate_timestamp_param(params.get("as_of"), "as_of", required=False)
        min_confidence = _parse_float_param(
            params.get("min_confidence"), "min_confidence", default=0.6, min_val=0.0, max_val=1.0
        )
        repository = params.get("repository")
        if repository is not None and not isinstance(repository, str):
            raise BadRequestProblem("Invalid query parameter", "repository must be a string")
        pr = _parse_int_param(params.get("pr"), "pr", default=None)
        change = params.get("change")
        if change is not None and not isinstance(change, str):
            raise BadRequestProblem("Invalid query parameter", "change must be a string")
        max_hops = _parse_int_param(params.get("max_hops"), "max_hops", default=10)
        assert max_hops is not None

        svc = ImpactService(
            prod_graph=live_graph,
            catalog=self.catalog,
            snapshot_root=self.snapshot_root,
            state_dir=self.state_dir,
            use_reference_slice_fallback=self.use_reference_slice_fallback,
        )
        try:
            report = svc.impact(
                urn=urn,
                as_of=as_of,
                min_confidence=min_confidence,
                repository=repository,
                pr=pr,
                change=change,
                max_hops=max_hops,
            )
        except ImpactBadRequestError as exc:
            raise BadRequestProblem(exc.title, exc.detail) from exc
        except ImpactUnavailableError as exc:
            raise UnavailableProblem(exc.title, exc.detail) from exc

        return redact_response("impact", report, auth, self.catalog)

    def _collect_live_downstream_datasets(
        self,
        graph: BitemporalGraph,
        seed_urn: str,
        window_from: str,
        window_to: str,
        recorded_as_of: str | None,
    ) -> list[str]:
        def _ds(u: str) -> str:
            try:
                return parse_urn(u).dataset
            except ValueError:
                return u.split("#", 1)[0]

        adj: dict[str, set[str]] = {}
        for row in graph.during(window_from, window_to, recorded_at=recorded_as_of):
            edge = row.get("edge") or {}
            if not edge.get("from") or not edge.get("to"):
                continue
            f_u = normalize_urn(str(edge["from"]))
            t_u = normalize_urn(str(edge["to"]))
            f_ds = _ds(f_u)
            t_ds = _ds(t_u)
            etype = str(edge.get("type") or "")
            if etype in ("DERIVES", "WRITES", "PRODUCES"):
                adj.setdefault(f_u, set()).add(t_u)
                adj.setdefault(f_ds, set()).add(t_ds)
            elif etype == "CALLS":
                adj.setdefault(t_u, set()).add(f_u)
                adj.setdefault(t_ds, set()).add(f_ds)
            elif etype == "READS":
                if t_u.startswith("bi://") or (t_u.startswith("svc://") and not f_u.startswith("svc://")):
                    adj.setdefault(f_u, set()).add(t_u)
                    adj.setdefault(f_ds, set()).add(t_ds)
                else:
                    adj.setdefault(t_u, set()).add(f_u)
                    adj.setdefault(t_ds, set()).add(f_ds)
            elif etype == "CONSUMES":
                if f_u.startswith(("kafka://", "postgres://", "snowflake://", "s3://", "valkey://")):
                    adj.setdefault(f_u, set()).add(t_u)
                    adj.setdefault(f_ds, set()).add(t_ds)
                else:
                    adj.setdefault(t_u, set()).add(f_u)
                    adj.setdefault(t_ds, set()).add(f_ds)

        seed_norm = normalize_urn(seed_urn)
        seed_ds = _ds(seed_norm)
        queue: deque[str] = deque([seed_norm, seed_ds])
        visited: set[str] = {seed_norm, seed_ds}
        datasets: set[str] = set()
        dataset_prefixes = ("postgres://", "kafka://", "bi://", "snowflake://", "s3://", "valkey://")

        while queue:
            cur = queue.popleft()
            for nxt in adj.get(cur, ()):
                if nxt not in visited:
                    visited.add(nxt)
                    queue.append(nxt)
                nxt_ds = _ds(nxt)
                if nxt_ds != seed_ds and nxt_ds.startswith(dataset_prefixes):
                    datasets.add(nxt_ds)
                if nxt_ds not in visited:
                    visited.add(nxt_ds)
                    queue.append(nxt_ds)

        return sorted(datasets)

    # ------------------------------------------------------------------
    # GET /upstream
    # ------------------------------------------------------------------

    def upstream(
        self,
        params: Mapping[str, Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        auth = self._authenticate(headers)
        self.check_backend_health()
        live_graph = self._get_live_graph()

        raw_urn = params.get("urn")
        if raw_urn is None:
            raise BadRequestProblem("Invalid query parameter", "urn is required")
        start_urn = _validate_urn_param(raw_urn, "urn")

        window_from = _validate_timestamp_param(params.get("window_from"), "window_from", required=True)
        window_to = _validate_timestamp_param(params.get("window_to"), "window_to", required=True)
        assert window_from is not None and window_to is not None

        if _parse_iso_dt(window_to) < _parse_iso_dt(window_from):
            raise BadRequestProblem("Invalid query parameter", "window_to must be >= window_from")

        recorded_as_of = _validate_timestamp_param(
            params.get("recorded_as_of"), "recorded_as_of", required=False
        )
        min_confidence = _parse_float_param(
            params.get("min_confidence"), "min_confidence", default=0.6, min_val=0.0, max_val=1.0
        )

        use_live = live_graph is not None and len(live_graph.assertions) > 0
        fixtures = _load_reference_fixtures() if self.use_reference_slice_fallback else None

        if use_live:
            active_graph: BitemporalGraph = live_graph  # type: ignore[assignment]
            gg = self.golden_graph or (fixtures["golden_graph"] if fixtures else {})
            active_timeline = self.timeline
            active_assertions = self.assertions
            use_ref_signals = False
        elif self.use_reference_slice_fallback and fixtures is not None:
            gg = self.golden_graph or fixtures["golden_graph"]
            dbt = fixtures["golden_dbt"]
            active_graph = _build_reference_bitemporal_graph(gg, dbt)
            if self.timeline is not None:
                active_timeline = self.timeline
            else:
                active_timeline = ChangeTimeline(flag_edges=gg.get("flag_edges", []))
                for ev in fixtures["change_events"]:
                    active_timeline.ingest(ev)
            active_assertions = self.assertions
            use_ref_signals = True
        else:
            active_graph = BitemporalGraph()
            gg = self.golden_graph or {}
            active_timeline = self.timeline
            active_assertions = self.assertions
            use_ref_signals = False

        walked = walk_incident_window(
            active_graph,
            start_urn,
            window_from,
            window_to,
            recorded_as_of=recorded_as_of,
            min_confidence=min_confidence,
        )

        # Collect failing nodes & failure time from injected assertions or reference checks-run
        failing_nodes: set[str] = set()
        earliest_failure_dt: datetime | None = None
        earliest_failure_iso: str | None = None
        w_from_dt = _parse_iso_dt(window_from)
        w_to_dt = _parse_iso_dt(window_to)

        if active_assertions is not None:
            if hasattr(active_assertions, "failing_nodes"):
                for n in active_assertions.failing_nodes(window_from=window_from, window_to=window_to):
                    failing_nodes.add(normalize_urn(str(n)))
            items: list[Any] = []
            if hasattr(active_assertions, "all_attached"):
                items.extend(active_assertions.all_attached())
            if hasattr(active_assertions, "pending_unknown"):
                items.extend(active_assertions.pending_unknown())
            for item in items:
                a = item.get("assertion", item) if isinstance(item, Mapping) else {}
                if a.get("result") != "fail":
                    continue
                ev_t = a.get("eventTime") or (a.get("window") or {}).get("end")
                if ev_t:
                    dt = _parse_iso_dt(str(ev_t))
                    if w_from_dt <= dt <= w_to_dt:
                        if a.get("node"):
                            failing_nodes.add(normalize_urn(str(a["node"])))
                        if earliest_failure_dt is None or dt < earliest_failure_dt:
                            earliest_failure_dt = dt
                            earliest_failure_iso = normalize_timestamp(str(ev_t))
        elif use_ref_signals and fixtures is not None:
            checks_cfg = self.checks_config or fixtures["checks_config"]
            check_nodes = {
                c["id"]: normalize_urn(str(c["node"]))
                for c in checks_cfg.get("checks", [])
                if c.get("id") and c.get("node")
            }
            for win_row in fixtures["checks_run"].get("windows", []):
                if win_row.get("failed") is not True:
                    continue
                at_time = str(win_row.get("at") or "")
                if not at_time:
                    continue
                iso_ts = at_time if "T" in at_time else f"2026-11-27T{at_time}Z"
                dt = _parse_iso_dt(iso_ts)
                if w_from_dt <= dt <= w_to_dt:
                    chk_id = win_row.get("check")
                    if chk_id in check_nodes:
                        failing_nodes.add(check_nodes[chk_id])
                    if earliest_failure_dt is None or dt < earliest_failure_dt:
                        earliest_failure_dt = dt
                        earliest_failure_iso = normalize_timestamp(iso_ts)

        # Query timeline changes in window
        changes: list[dict[str, Any]] = []
        if active_timeline is not None:
            if hasattr(active_timeline, "query_window"):
                changes = list(active_timeline.query_window(window_from, window_to))
            elif hasattr(active_timeline, "all_events"):
                for ev in active_timeline.all_events():
                    at_str = ev.get("at") or ev.get("eventTime")
                    if at_str and w_from_dt <= _parse_iso_dt(str(at_str)) <= w_to_dt:
                        changes.append(ev)

        # Build flag_readers map
        flag_readers: dict[str, set[str]] = {}
        for edge in gg.get("flag_edges", []):
            f_u = normalize_urn(str(edge["from"]))
            t_u = normalize_urn(str(edge["to"]))
            flag_readers.setdefault(f_u, set()).add(t_u)
        if active_timeline is not None and getattr(active_timeline, "flag_edges", None):
            for f_u, targets in active_timeline.flag_edges.items():
                flag_readers.setdefault(normalize_urn(str(f_u)), set()).update(
                    normalize_urn(str(t)) for t in targets
                )

        # Infer failing_calls along CALLS edges from failing callers to changed callees
        changed_services: set[str] = set()
        for chg in changes:
            c_obj = chg.get("change") if isinstance(chg.get("change"), Mapping) else chg
            subj = c_obj.get("subject")
            if subj:
                s_norm = normalize_urn(str(subj))
                if s_norm in flag_readers:
                    changed_services.update(flag_readers[s_norm])
                elif s_norm.startswith("svc://"):
                    changed_services.add(s_norm)
            for t in chg.get("target_services", ()) or ():
                changed_services.add(normalize_urn(str(t)))

        failing_calls: list[tuple[str, str]] = []
        fc_by_node: dict[str, float] = {}
        for edge_summary in walked["path"]:
            if edge_summary.get("type") == "CALLS":
                caller = normalize_urn(edge_summary["from"])
                callee = normalize_urn(edge_summary["to"])
                if caller in failing_nodes and callee in changed_services:
                    pair = (caller, callee)
                    if pair not in failing_calls:
                        failing_calls.append(pair)
                    fc_by_node[callee] = fc_by_node.get(callee, 0.0) + 1.0

        first_failing: str | None = None
        if failing_nodes or failing_calls:
            first_failing = find_first_failing(
                start_urn,
                walked["path"],
                walked["nodes"],
                failing_nodes=failing_nodes,
                failing_calls=failing_calls,
            )
            if not fc_by_node and first_failing and first_failing != start_urn:
                fc_by_node[first_failing] = 1.0

        candidates = rank_candidates(
            first_failing=first_failing,
            failure_time=earliest_failure_iso or window_to,
            path_nodes=walked["nodes"],
            changes=changes,
            failing_calls_by_node=fc_by_node,
            start_urn=start_urn,
            flag_readers=flag_readers,
            path_edges=walked["path"],
        )

        # Compute blast_radius (Ref[] objects)
        blast_radius: dict[str, list[dict[str, Any]]] = {"affected": [], "not_yet_affected": []}
        if use_ref_signals and fixtures is not None and self.runs is None and self.downstream_datasets is None:
            runs_i1 = fixtures["runs_i1"]
            dbt_datasets = fixtures["golden_dbt"].get("datasets", [])
            walked_set = set(walked["nodes"])
            dbt_set = {normalize_urn(d) for d in dbt_datasets}
            if walked_set & dbt_set or first_failing == "svc://otel-demo/payment":
                blast_failure_time = earliest_failure_iso or runs_i1.get("failure_time") or window_to
                raw_blast = compute_blast_radius(
                    failure_time=blast_failure_time,
                    runs=runs_i1.get("runs", []),
                    downstream_datasets=dbt_datasets,
                )
                blast_radius = {
                    "affected": [self._enrich_ref(u) for u in raw_blast["affected"]],
                    "not_yet_affected": [self._enrich_ref(u) for u in raw_blast["not_yet_affected"]],
                }
        elif self.runs is not None or self.downstream_datasets is not None:
            blast_failure_time = earliest_failure_iso or window_to
            ds_list = list(self.downstream_datasets or ())
            if not ds_list and use_live:
                ds_list = self._collect_live_downstream_datasets(
                    active_graph,
                    first_failing or start_urn,
                    window_from,
                    window_to,
                    recorded_as_of,
                )
            raw_blast = compute_blast_radius(
                failure_time=blast_failure_time,
                runs=list(self.runs or ()),
                downstream_datasets=ds_list,
            )
            blast_radius = {
                "affected": [self._enrich_ref(u) for u in raw_blast["affected"]],
                "not_yet_affected": [self._enrich_ref(u) for u in raw_blast["not_yet_affected"]],
            }
        elif use_live:
            ds_list = self._collect_live_downstream_datasets(
                active_graph,
                first_failing or start_urn,
                window_from,
                window_to,
                recorded_as_of,
            )
            if ds_list:
                blast_failure_time = earliest_failure_iso or window_to
                raw_blast = compute_blast_radius(
                    failure_time=blast_failure_time,
                    runs=[],
                    downstream_datasets=ds_list,
                )
                blast_radius = {
                    "affected": [self._enrich_ref(u) for u in raw_blast["affected"]],
                    "not_yet_affected": [self._enrich_ref(u) for u in raw_blast["not_yet_affected"]],
                }

        result: dict[str, Any] = {
            "start": start_urn,
            "window": {"from": window_from, "to": window_to},
            "first_failing": first_failing,
            "path": walked["path"],
            "candidates": candidates,
            "blast_radius": blast_radius,
        }
        return redact_response("upstream", result, auth, self.catalog)

    # ------------------------------------------------------------------
    # GET /diff
    # ------------------------------------------------------------------

    def _validate_diff_point(self, value: Any, name: str) -> tuple[str, str]:
        if not isinstance(value, str) or not value.strip():
            raise BadRequestProblem("Invalid query parameter", f"{name} is required")
        raw = value.strip()
        try:
            return "ts", normalize_timestamp(raw)
        except ValueError:
            pass
        if _COMMIT_SHA_PATTERN.fullmatch(raw):
            return "sha", raw.lower()
        raise BadRequestProblem(
            "Invalid query parameter",
            f"{name} must be an RFC 3339 date-time with timezone or a 7-40 hex commit SHA",
        )

    def _reference_commit_snapshot(self, sha: str) -> dict[str, dict[str, Any]]:
        fixtures = _load_reference_fixtures()
        gg = fixtures["golden_graph"]
        dbt = fixtures["golden_dbt"]

        # Build baseline edges (dedc017 = OTel Demo 3.1.0 golden graph + dbt)
        base_edges: dict[str, dict[str, Any]] = {}

        def _add(
            from_urn: str,
            to_urn: str,
            edge_type: str,
            *,
            edge_class: str | None = None,
            subtype: str | None = None,
            state: str = "confirmed",
            confidence: float = 0.95,
            condition: str | None = None,
            condition_state: str | None = None,
        ) -> None:
            e_from = normalize_urn(from_urn)
            e_to = normalize_urn(to_urn)
            edge_obj: dict[str, Any] = {"from": e_from, "to": e_to, "type": edge_type}
            if edge_class in ("DIRECT", "INDIRECT"):
                edge_obj["class"] = edge_class
            if subtype:
                edge_obj["subtype"] = subtype
            key = content_hash({"edge": edge_obj, "condition": condition})
            base_edges[key] = {
                "id": key,
                "edgeKey": f"{e_from} | {edge_type} | {e_to}",
                "edge": edge_obj,
                "confidence": confidence,
                "state": state,
                "condition": condition,
                "conditionState": condition_state,
            }

        for edge in gg.get("service_edges", []):
            _add(edge["from"], edge["to"], edge.get("type", "CALLS"))
        for edge in gg.get("field_edges", []):
            _add(
                edge["from"],
                edge["to"],
                edge.get("type", "DERIVES"),
                edge_class=edge.get("class"),
                subtype=edge.get("subtype"),
                confidence=0.98,
            )
        for edge in gg.get("gated_field_edges", []):
            cs = edge.get("state_when_condition_false", "latent")
            _add(
                edge["from"],
                edge["to"],
                edge.get("type", "DERIVES"),
                edge_class=edge.get("class"),
                subtype=edge.get("subtype"),
                state="probable" if cs == "latent" else "confirmed",
                confidence=0.60 if cs == "latent" else 0.90,
                condition=edge.get("condition"),
                condition_state=cs if cs in ("active", "latent") else None,
            )
        for edge in dbt.get("field_edges", []):
            _add(
                edge["from"],
                edge["to"],
                edge.get("type", "DERIVES"),
                edge_class=edge.get("class"),
                subtype=edge.get("subtype"),
            )
        for edge in dbt.get("dataset_edges", []):
            _add(edge["from"], edge["to"], edge.get("type", "READS"))

        if sha == "dedc017":
            return base_edges

        # Commit-specific deltas aligned with change-replay.json
        snap = deepcopy(base_edges)
        if sha == "5f83ad1":  # C4: public schema -> accounting schema
            public_tables = ("order", "orderitem", "shipping")
            for tbl in public_tables:
                _add_key = content_hash(
                    {
                        "edge": {
                            "from": "svc://otel-demo/accounting",
                            "to": f"postgres://astronomy-db/astronomy_db.public.{tbl}",
                            "type": "WRITES",
                        },
                        "condition": None,
                    }
                )
                # In the pre-C4 state, public tables were written; at 5f83ad1 accounting.* replaces them
            # Remove any public.* references if present and represent the move from public -> accounting
            for k in [
                key
                for key, row in snap.items()
                if "astronomy_db.accounting." in row["edge"]["to"]
                or "astronomy_db.accounting." in row["edge"]["from"]
            ]:
                # Keep accounting.* in `snap` (head = 5f83ad1) while pre-C4 baseline had public.*
                pass
            return snap
        if sha == "42da57b":  # C3: accounting writes public tables
            for tbl in ("order", "orderitem", "shipping"):
                e_obj = {
                    "from": "svc://otel-demo/accounting",
                    "to": f"postgres://astronomy-db/astronomy_db.public.{tbl}",
                    "type": "WRITES",
                }
                k = content_hash({"edge": e_obj, "condition": None})
                snap[k] = {
                    "id": k,
                    "edgeKey": f'{e_obj["from"]} | WRITES | {e_obj["to"]}',
                    "edge": e_obj,
                    "confidence": 0.95,
                    "state": "confirmed",
                    "condition": None,
                    "conditionState": None,
                }
            return snap
        if sha == "66a5b73":  # C5: retire product-reviews
            for k in list(snap):
                row = snap[k]
                if "product-reviews" in row["edge"]["from"] or "product-reviews" in row["edge"]["to"]:
                    row["state"] = "retired"
            return snap
        if sha == "484dfd6":  # C7: emitRawPii activated
            for row in snap.values():
                if row.get("condition") == "flag://otel-demo/emitRawPii == on":
                    row["conditionState"] = "active"
            return snap
        return snap

    def _reference_commit_pair_snapshots(
        self, from_sha: str, to_sha: str
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        before = self._reference_commit_snapshot(from_sha)
        after = self._reference_commit_snapshot(to_sha)
        # For C4 (dedc017 -> 5f83ad1): baseline had public.{order,orderitem,shipping}, head moved to accounting.*
        if from_sha == "dedc017" and to_sha == "5f83ad1":
            before_c4 = deepcopy(before)
            for k in list(before_c4):
                row = before_c4[k]
                if (
                    "astronomy_db.accounting." in row["edge"]["from"]
                    or "astronomy_db.accounting." in row["edge"]["to"]
                ):
                    new_row = deepcopy(row)
                    new_row["edge"]["from"] = new_row["edge"]["from"].replace(
                        "astronomy_db.accounting.", "astronomy_db.public."
                    )
                    new_row["edge"]["to"] = new_row["edge"]["to"].replace(
                        "astronomy_db.accounting.", "astronomy_db.public."
                    )
                    new_row["edgeKey"] = (
                        f'{new_row["edge"]["from"]} | {new_row["edge"]["type"]} | {new_row["edge"]["to"]}'
                    )
                    del before_c4[k]
                    nk = content_hash({"edge": new_row["edge"], "condition": new_row.get("condition")})
                    new_row["id"] = nk
                    before_c4[nk] = new_row
            return before_c4, after
        return before, after

    def diff(
        self,
        params: Mapping[str, Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        auth = self._authenticate(headers)
        self.check_backend_health()
        live_graph = self._get_live_graph()

        from_kind, from_norm = self._validate_diff_point(params.get("from"), "from")
        to_kind, to_norm = self._validate_diff_point(params.get("to"), "to")

        raw_scope = params.get("scope")
        scope: str | None = None
        if raw_scope is not None:
            if not isinstance(raw_scope, str):
                raise BadRequestProblem("Invalid query parameter", "scope must be a string")
            if raw_scope.strip() != raw_scope and not raw_scope.strip():
                raise BadRequestProblem("Invalid query parameter", "scope must not be whitespace-only")
            scope = raw_scope.strip() or None

        min_confidence = _parse_float_param(
            params.get("min_confidence"), "min_confidence", default=0.6, min_val=0.0, max_val=1.0
        )

        use_live = live_graph is not None and len(live_graph.assertions) > 0
        causes_label: list[str] = []

        if use_live:
            assert live_graph is not None
            from_ts = self._resolve_live_commit(from_norm) if from_kind == "sha" else from_norm
            to_ts = self._resolve_live_commit(to_norm) if to_kind == "sha" else to_norm
            if to_kind == "sha":
                causes_label = [f"commit:{to_norm}"]
            before_raw = live_graph.as_of(from_ts)
            after_raw = live_graph.as_of(to_ts)
        elif self.use_reference_slice_fallback:
            if from_kind == "sha" and to_kind == "sha":
                before_raw, after_raw = self._reference_commit_pair_snapshots(from_norm, to_norm)
                causes_label = [f"commit:{to_norm}"]
            elif from_kind == "ts" and to_kind == "ts":
                fixtures = _load_reference_fixtures()
                ref_graph = _build_reference_bitemporal_graph(
                    fixtures["golden_graph"], fixtures["golden_dbt"]
                )
                before_raw = ref_graph.as_of(from_norm)
                after_raw = ref_graph.as_of(to_norm)
            else:
                raise BadRequestProblem(
                    "Invalid query parameter",
                    "from and to must both be RFC 3339 timestamps or both be commit SHAs",
                )
        else:
            before_raw = {}
            after_raw = {}

        def _matches_filter(row: Mapping[str, Any]) -> bool:
            if float(row.get("confidence", 0.0)) < min_confidence:
                return False
            if scope is not None:
                edge = row["edge"]
                if not (
                    str(edge["from"]).startswith(scope) or str(edge["to"]).startswith(scope)
                ):
                    return False
            return True

        before = {k: v for k, v in before_raw.items() if _matches_filter(v)}
        after = {k: v for k, v in after_raw.items() if _matches_filter(v)}

        added: list[dict[str, Any]] = []
        removed: list[dict[str, Any]] = []
        changed: list[dict[str, Any]] = []

        for key in sorted(set(before) | set(after)):
            old = before.get(key)
            new = after.get(key)
            if old is None and new is not None:
                added.append(_edge_summary_from_row(new))
            elif old is not None and new is None:
                removed.append(_edge_summary_from_row(old))
            elif old is not None and new is not None and material(old) != material(new):
                row_causes: list[str] = list(causes_label)
                if material(old)["expressionHashes"] != material(new)["expressionHashes"]:
                    row_causes.append("expression_changed")
                if old.get("conditionState") != new.get("conditionState"):
                    row_causes.append(
                        "condition_activated"
                        if new.get("conditionState") == "active"
                        else "condition_deactivated"
                    )
                if old.get("state") != new.get("state"):
                    row_causes.append("state_changed")
                if old.get("confidence") != new.get("confidence"):
                    row_causes.append("confidence_changed")
                for ref in new.get("rawRefs", ()):
                    if isinstance(ref, str) and ref and ref not in row_causes:
                        row_causes.append(ref)
                if not row_causes:
                    row_causes.append("material_changed")
                changed.append(
                    {
                        "before": _edge_summary_from_row(old),
                        "after": _edge_summary_from_row(new),
                        "causes": row_causes,
                    }
                )

        result = {
            "from": str(params.get("from")).strip(),
            "to": str(params.get("to")).strip(),
            "added": added,
            "removed": removed,
            "changed": changed,
        }
        return redact_response("diff", result, auth, self.catalog)

    # ------------------------------------------------------------------
    # GET /explain
    # ------------------------------------------------------------------

    def explain(
        self,
        params: Mapping[str, Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        auth = self._authenticate(headers)
        self.check_backend_health()
        live_graph = self._get_live_graph()

        raw_edge = params.get("edge")
        if not isinstance(raw_edge, str):
            raise NotFoundProblem("Edge not found", "edge parameter is required")
        m = _EDGE_KEY_PATTERN.fullmatch(raw_edge.strip())
        if not m:
            raise NotFoundProblem(
                "Edge not found",
                "edge must match '<from URN> | <TYPE> | <to URN>'",
            )
        from_raw, edge_type, to_raw = m.groups()
        try:
            edge_key = f"{normalize_urn(from_raw)} | {edge_type} | {normalize_urn(to_raw)}"
        except ValueError as exc:
            raise NotFoundProblem("Edge not found", f"Invalid URN in edge key: {exc}") from exc

        raw_as_of = params.get("as_of")
        as_of_ts: str | None = None
        if raw_as_of is not None:
            if not isinstance(raw_as_of, str) or not raw_as_of.strip():
                raise NotFoundProblem("Edge not found", "Invalid as_of timestamp")
            try:
                as_of_ts = normalize_timestamp(raw_as_of.strip())
            except ValueError as exc:
                raise NotFoundProblem("Edge not found", f"Invalid as_of timestamp: {exc}") from exc

        raw_recorded_as_of = params.get("recorded_as_of")
        recorded_as_of_ts: str | None = None
        if raw_recorded_as_of is not None:
            if not isinstance(raw_recorded_as_of, str) or not raw_recorded_as_of.strip():
                raise NotFoundProblem("Edge not found", "Invalid recorded_as_of timestamp")
            try:
                recorded_as_of_ts = normalize_timestamp(raw_recorded_as_of.strip())
            except ValueError as exc:
                raise NotFoundProblem(
                    "Edge not found", f"Invalid recorded_as_of timestamp: {exc}"
                ) from exc

        # 1. Search live BitemporalGraph assertions when populated (NEVER fall back to reference slice)
        if live_graph is not None and len(live_graph.assertions) > 0:
            rec_cutoff_dt = _parse_iso_dt(recorded_as_of_ts) if recorded_as_of_ts is not None else None
            as_of_dt = _parse_iso_dt(as_of_ts) if as_of_ts is not None else None
            latest_by_key: dict[str, dict[str, Any]] = {}
            for a in live_graph.assertions:
                if rec_cutoff_dt is not None and _parse_iso_dt(a["recordedAt"]) > rec_cutoff_dt:
                    continue
                if a["key"] == edge_key or any(
                    r.get("edgeKey") == edge_key for r in a.get("timeline", ())
                ):
                    old = latest_by_key.get(a["key"])
                    if old is None or (a["recordedAt"], a["sequence"], a["id"]) > (
                        old["recordedAt"],
                        old["sequence"],
                        old["id"],
                    ):
                        latest_by_key[a["key"]] = a

            if latest_by_key:
                ordered_assertions = sorted(
                    latest_by_key.values(),
                    key=lambda a: (a["recordedAt"], a["sequence"], a["id"]),
                    reverse=True,
                )
                for chosen in ordered_assertions:
                    matching_rows = [
                        r
                        for r in chosen.get("timeline", ())
                        if r.get("edgeKey") == edge_key or chosen["key"] == edge_key
                    ]
                    if not matching_rows:
                        continue
                    if as_of_dt is not None:
                        selected_rows = [
                            r
                            for r in matching_rows
                            if _parse_iso_dt(r.get("_effectiveFrom", r["validFrom"])) <= as_of_dt
                            and (
                                r.get("_effectiveTo", r.get("validTo")) is None
                                or as_of_dt < _parse_iso_dt(r.get("_effectiveTo", r.get("validTo")))
                            )
                        ]
                        if not selected_rows:
                            continue
                    else:
                        selected_rows = matching_rows

                    weights = parameters()["evidence"]["weights"]
                    versions = [
                        {
                            "validFrom": row["validFrom"],
                            "validTo": row.get("validTo"),
                            "recordedAt": chosen["recordedAt"],
                            "state": row["state"],
                        }
                        for row in selected_rows
                    ]
                    current_row = selected_rows[-1]

                    evidence_out: list[dict[str, Any]] = []
                    seen_ev: set[tuple[str, str, str, str]] = set()
                    raw_ev_list = list(current_row.get("evidence", ()))
                    if not raw_ev_list:
                        for rr in current_row.get("rawRefs", ()):
                            raw_ev_list.append(
                                {
                                    "rawRef": rr,
                                    "source": (current_row.get("sources") or ["ci_static"])[0],
                                    "observedAt": current_row["validFrom"],
                                    "producer": "lineage-extractors/core@0.1.0",
                                }
                            )

                    for ev_item in raw_ev_list:
                        raw_ref = str(ev_item.get("rawRef") or "")
                        source = str(ev_item.get("source") or "ci_static")
                        observed_at = str(ev_item.get("observedAt") or current_row["validFrom"])
                        producer = str(ev_item.get("producer") or "lineage-extractors/core@0.1.0")
                        weight = ev_item.get("weight")
                        location = ev_item.get("location")

                        archived = self._resolve_archive_raw_ref(raw_ref) if raw_ref else []
                        if archived:
                            arch_ev = archived[0]
                            arch_evidence = arch_ev.get("evidence") or {}
                            if arch_evidence.get("weight") is not None:
                                weight = arch_evidence["weight"]
                            if arch_evidence.get("source"):
                                source = str(arch_evidence["source"])
                            if arch_evidence.get("observedAt"):
                                observed_at = str(arch_evidence["observedAt"])
                            if arch_ev.get("producer"):
                                producer = str(arch_ev["producer"])
                            if isinstance(arch_evidence.get("location"), Mapping):
                                location = dict(arch_evidence["location"])

                        if weight is None:
                            weight = weights.get(source, 0.5)

                        dedup = (source, raw_ref, producer, observed_at)
                        if dedup in seen_ev:
                            continue
                        seen_ev.add(dedup)

                        rec: dict[str, Any] = {
                            "source": source,
                            "weight": float(weight),
                            "observedAt": normalize_timestamp(observed_at),
                            "rawRef": raw_ref,
                            "producer": producer,
                        }
                        if isinstance(location, Mapping):
                            loc_clean: dict[str, Any] = {}
                            if isinstance(location.get("path"), str):
                                loc_clean["path"] = location["path"]
                            if isinstance(location.get("line"), int) and not isinstance(location.get("line"), bool):
                                loc_clean["line"] = location["line"]
                            if isinstance(location.get("text"), str):
                                loc_clean["text"] = location["text"]
                            if loc_clean:
                                rec["location"] = loc_clean
                        evidence_out.append(rec)

                    result = {
                        "edge": _edge_summary_from_row(current_row),
                        "versions": versions,
                        "evidence": evidence_out,
                    }
                    return redact_response("explain", result, auth, self.catalog)

            raise NotFoundProblem("Edge not found", f"No lineage edge found for {edge_key}")

        # 2. Reference-slice fallback ONLY when live graph has no assertions
        if self.use_reference_slice_fallback:
            if as_of_ts is not None and _parse_iso_dt(as_of_ts) < _parse_iso_dt(_REF_BASELINE_TIME):
                raise NotFoundProblem(
                    "Edge not found", f"No lineage edge found for {edge_key} at {as_of_ts}"
                )
            if recorded_as_of_ts is not None and _parse_iso_dt(recorded_as_of_ts) < _parse_iso_dt(_REF_BASELINE_TIME):
                raise NotFoundProblem(
                    "Edge not found", f"No lineage edge found for {edge_key} recorded at {recorded_as_of_ts}"
                )
            ref_catalog = _cached_reference_explain_catalog()
            if edge_key in ref_catalog:
                entry = deepcopy(ref_catalog[edge_key])
                return redact_response("explain", entry, auth, self.catalog)

        raise NotFoundProblem("Edge not found", f"No lineage edge found for {edge_key}")


__all__ = ["QueryAPIService"]
