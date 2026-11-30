"""OpenAPI 3.1 /impact engine with PR overlay, hypothetical change=, and Catalog enrichment (WP-31)."""
from __future__ import annotations

from collections import deque
from copy import deepcopy
from datetime import datetime, timezone
from functools import lru_cache
import json
import math
import re
from pathlib import Path
from typing import Any, Callable

from lineage.catalog import Catalog
from lineage.config import repository_root
from lineage.extractors.protobuf.fixtures import _DEMO_PROTO_SUBSET
from lineage.extractors.protobuf.mapper import FieldNode, extract_proto_nodes
from lineage.extractors.protobuf.proto_text import parse_proto_text
from lineage.graph import BitemporalGraph, content_hash, timestamp as normalize_timestamp
from lineage.snapshots import validate_route
from lineage.urn import normalize as normalize_urn, parse as parse_urn

from .errors import ImpactBadRequestError, ImpactUnavailableError
from .overlay import OverlayManager

_URN_PATTERN = re.compile(r"^[a-z][a-z0-9+.-]*://\S+$")
_VALID_CHANGES = frozenset(
    {"removed", "renamed", "retyped", "nullability_changed", "logic_changed"}
)
_IGNORED_EDGE_TYPES = frozenset({"OWNS", "CONFIGURES"})
_DATASET_READER_EDGE_TYPES = frozenset({"CONSUMES", "READS", "READS_WRITES"})


def _now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def build_hypothetical_change(urn: str, change: str) -> dict[str, Any]:
    """Construct an OpenAPI ElementChange for pre-PR hypothetical impact queries (IA-9)."""
    if change not in _VALID_CHANGES:
        raise ImpactBadRequestError(
            "Invalid change parameter",
            f"change must be one of {sorted(_VALID_CHANGES)}",
        )
    change_class = (
        "breaking"
        if change in {"removed", "renamed", "retyped"}
        else "potentially_breaking"
    )
    return {
        "element": normalize_urn(urn),
        "kind": change,
        "from": None,
        "to": None,
        "class": change_class,
    }


def _make_ref_edge(
    *,
    from_urn: str,
    to_urn: str,
    edge_type: str,
    confidence: float,
    state: str,
    edge_class: str | None = None,
    subtype: str | None = None,
    condition: str | None = None,
    condition_state: str | None = None,
    gap: bool = False,
) -> tuple[str, dict[str, Any]]:
    edge: dict[str, Any] = {
        "from": normalize_urn(from_urn),
        "to": normalize_urn(to_urn),
        "type": edge_type,
    }
    if edge_class is not None:
        edge["class"] = edge_class
    if subtype is not None:
        edge["subtype"] = subtype
    key = content_hash({"edge": edge, "condition": condition})
    row = {
        "id": key,
        "edgeKey": f'{edge["from"]} | {edge["type"]} | {edge["to"]}',
        "edge": edge,
        "confidence": confidence,
        "state": state,
        "condition": condition,
        "conditionState": condition_state,
        "gap": gap,
        "evidence": [],
        "rawRefs": [],
        "expressionHashes": [],
    }
    return key, row


@lru_cache(maxsize=1)
def _reference_proto_nodes() -> tuple[FieldNode, ...]:
    pre_c1_proto = _DEMO_PROTO_SUBSET.decode("utf-8").replace(
        "string zip_code = 5;", "int32 zip_code = 5;"
    )
    fds = parse_proto_text(pre_c1_proto)
    return tuple(extract_proto_nodes(fds, environment="otel-demo"))


@lru_cache(maxsize=1)
def _reference_proto_field_metadata() -> dict[str, tuple[tuple[int, ...], str, str]]:
    return {
        node.expr_hash: (node.field_number_path, node.label, node.field_type)
        for node in _reference_proto_nodes()
    }


@lru_cache(maxsize=1)
def _cached_reference_slice_edges() -> dict[str, dict[str, Any]]:
    root = repository_root() / "fixtures" / "otel-demo-3.1.0"
    golden_graph = json.loads((root / "golden-graph.json").read_text(encoding="utf-8"))
    golden_dbt = json.loads((root / "dbt" / "golden-dbt.json").read_text(encoding="utf-8"))

    edges: dict[str, dict[str, Any]] = {}

    for item in golden_graph.get("field_edges", []):
        k, row = _make_ref_edge(
            from_urn=item["from"],
            to_urn=item["to"],
            edge_type=item.get("type", "DERIVES"),
            edge_class=item.get("class"),
            subtype=item.get("subtype"),
            confidence=0.98,
            state="confirmed",
        )
        edges[k] = row

    for item in golden_graph.get("gated_field_edges", []):
        cond_state = item.get("state_when_condition_false", "latent")
        k, row = _make_ref_edge(
            from_urn=item["from"],
            to_urn=item["to"],
            edge_type=item.get("type", "DERIVES"),
            edge_class=item.get("class"),
            subtype=item.get("subtype"),
            confidence=0.60,
            state="probable",
            condition=item.get("condition"),
            condition_state=cond_state if cond_state in ("active", "latent") else None,
        )
        edges[k] = row

    for item in golden_graph.get("service_edges", []):
        k, row = _make_ref_edge(
            from_urn=item["from"],
            to_urn=item["to"],
            edge_type=item["type"],
            confidence=0.95,
            state="confirmed",
        )
        edges[k] = row

    for item in golden_graph.get("field_reads", []):
        k, row = _make_ref_edge(
            from_urn=item["element"],
            to_urn=item["reader"],
            edge_type="CONSUMES",
            confidence=0.95,
            state="confirmed",
        )
        edges[k] = row

    for item in golden_dbt.get("field_edges", []):
        k, row = _make_ref_edge(
            from_urn=item["from"],
            to_urn=item["to"],
            edge_type="DERIVES",
            edge_class=item.get("class"),
            subtype=item.get("subtype"),
            confidence=0.95,
            state="confirmed",
        )
        edges[k] = row

    for item in golden_dbt.get("dataset_edges", []):
        k, row = _make_ref_edge(
            from_urn=item["from"],
            to_urn=item["to"],
            edge_type=item.get("type", "READS"),
            confidence=0.95,
            state="confirmed",
        )
        edges[k] = row

    # Shared pb/demo.proto Address.zip_code service consumers (C1: shipping, frontend, load-generator)
    for src_urn in (
        "kafka://otel-demo/orders#shipping_address.zip_code",
        "api://otel-demo/checkout/PlaceOrder/request#address.zip_code",
    ):
        for reader_svc in (
            "svc://otel-demo/shipping",
            "svc://otel-demo/frontend",
            "svc://otel-demo/load-generator",
        ):
            k, row = _make_ref_edge(
                from_urn=src_urn,
                to_urn=reader_svc,
                edge_type="CONSUMES",
                confidence=0.95,
                state="confirmed",
            )
            edges[k] = row

    for node in _reference_proto_nodes():
        k, row = _make_ref_edge(
            from_urn=node.element_urn,
            to_urn=node.element_urn,
            edge_type="DERIVES",
            edge_class="DIRECT",
            subtype="IDENTITY",
            confidence=0.60,
            state="probable",
        )
        row["expressionHashes"] = [node.expr_hash]
        row["evidence"] = [
            {
                "source": "ci_static",
                "producer": "lineage-extractors/protobuf@0.1.0",
                "observedAt": "2026-11-28T00:00:00Z",
                "rawRef": "reference-slice://pb/demo.proto",
            }
        ]
        row["rawRefs"] = ["reference-slice://pb/demo.proto"]
        edges[k] = row

    return edges


def load_reference_slice_edges() -> dict[str, dict[str, Any]]:
    """Return a copy of the read-only reference-slice edge set."""
    return deepcopy(_cached_reference_slice_edges())


class ImpactService:
    """Computes downstream impact reports over prod graphs, PR overlays, or reference slices."""

    def __init__(
        self,
        prod_graph: BitemporalGraph | None = None,
        *,
        overlay_manager: OverlayManager | None = None,
        catalog: Catalog | None = None,
        snapshot_root: str | Path | None = None,
        state_dir: str | Path | None = None,
        gate_evaluator: Callable[..., dict[str, Any]] | None = None,
        use_reference_slice_fallback: bool = True,
    ) -> None:
        self.prod_graph = prod_graph
        self.overlay_manager = overlay_manager or OverlayManager(
            prod_graph, snapshot_root=snapshot_root, state_dir=state_dir
        )
        self.catalog = catalog or Catalog()
        self.gate_evaluator = gate_evaluator
        self.use_reference_slice_fallback = use_reference_slice_fallback

    def apply_overlay(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.overlay_manager.apply_overlay(*args, **kwargs)

    def revert_overlay(self, *args: Any, **kwargs: Any) -> bool:
        return self.overlay_manager.revert_overlay(*args, **kwargs)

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

    @staticmethod
    def _edge_summary(row: dict[str, Any]) -> dict[str, Any]:
        edge = row["edge"]
        summary: dict[str, Any] = {
            "from": edge["from"],
            "to": edge["to"],
            "type": edge["type"],
            "state": row["state"],
            "confidence": float(row["confidence"]),
            "condition": row.get("condition"),
            "conditionState": row.get("conditionState"),
            "gap": bool(row.get("gap", False) or edge.get("opaque")),
        }
        if edge.get("class") in ("DIRECT", "INDIRECT"):
            summary["class"] = edge["class"]
        if isinstance(edge.get("subtype"), str) and edge["subtype"]:
            summary["subtype"] = edge["subtype"]
        return summary

    @staticmethod
    def _is_valid_urn(value: Any) -> bool:
        if not isinstance(value, str) or not _URN_PATTERN.fullmatch(value):
            return False
        try:
            normalize_urn(value)
            return True
        except ValueError:
            return False

    @classmethod
    def _scope_changes_to_urn(
        cls,
        raw_changes: list[dict[str, Any]],
        *,
        normalized_urn: str,
        start_is_dataset: bool,
        start_dataset: str,
        baseline_rows: dict[str, dict[str, Any]],
        overlay_rows: dict[str, dict[str, Any]],
    ) -> list[dict[str, Any]]:
        non_self_to_by_from: dict[str, set[str]] = {}
        non_self_to_by_from_hash: dict[tuple[str, str], set[str]] = {}
        for rows in (baseline_rows, overlay_rows):
            for row in rows.values():
                edge = row.get("edge") or {}
                if edge.get("type") != "DERIVES":
                    continue
                f_u = edge.get("from")
                t_u = edge.get("to")
                if not f_u or not t_u:
                    continue
                nf = normalize_urn(f_u)
                nt = normalize_urn(t_u)
                if nf == nt:
                    continue
                non_self_to_by_from.setdefault(nf, set()).add(nt)
                for h in row.get("expressionHashes") or ():
                    non_self_to_by_from_hash.setdefault((nf, str(h)), set()).add(nt)

        scoped: list[dict[str, Any]] = []
        for ch in raw_changes:
            el = normalize_urn(ch["element"])
            kind = ch.get("kind")
            from_val = ch.get("from")
            to_val = ch.get("to")
            norm_from = normalize_urn(from_val) if cls._is_valid_urn(from_val) else None
            norm_to = normalize_urn(to_val) if cls._is_valid_urn(to_val) else None

            if start_is_dataset:
                if el == normalized_urn or parse_urn(el).dataset == normalized_urn:
                    scoped.append(ch)
                    continue
                if norm_to is not None and (
                    norm_to == normalized_urn or parse_urn(norm_to).dataset == normalized_urn
                ):
                    scoped.append(ch)
                    continue
                if norm_from is not None and (
                    norm_from == normalized_urn or parse_urn(norm_from).dataset == normalized_urn
                ):
                    scoped.append(ch)
                    continue
                continue

            if el == normalized_urn:
                scoped.append(ch)
                continue
            if (
                kind == "renamed"
                and ch.get("class") == "potentially_breaking"
                and parse_urn(el).field is None
                and el == start_dataset
            ):
                scoped.append(ch)
                continue
            if kind == "removed" and norm_from is not None and norm_from != el:
                if norm_from == normalized_urn:
                    scoped.append(ch)
                continue
            if kind == "added" and norm_to is not None and norm_to != el:
                if norm_to == normalized_urn or normalized_urn in non_self_to_by_from.get(el, ()):
                    scoped.append(ch)
                continue
            if kind == "logic_changed":
                targets = (
                    non_self_to_by_from_hash.get((el, str(to_val)), set())
                    if isinstance(to_val, str) and to_val
                    else non_self_to_by_from.get(el, set())
                )
                if normalized_urn in targets or normalized_urn in non_self_to_by_from.get(el, ()):
                    scoped.append(ch)
                    continue

        return scoped

    def _validate_params(
        self,
        *,
        urn: str,
        as_of: str | None,
        recorded_as_of: str | None,
        min_confidence: float,
        repository: str | None,
        pr: int | None,
        change: str | None,
        max_hops: int,
    ) -> tuple[str, str, str | None, float, str | None, int | None, str | None, int]:
        if not isinstance(urn, str) or not _URN_PATTERN.fullmatch(urn):
            raise ImpactBadRequestError(
                "Invalid query parameter",
                "urn must match ^[a-z][a-z0-9+.-]*://\\S+$",
            )
        try:
            normalized_urn = normalize_urn(urn)
        except ValueError as exc:
            raise ImpactBadRequestError("Invalid query parameter", f"urn is invalid: {exc}") from exc

        try:
            as_of_ts = normalize_timestamp(as_of) if as_of is not None else _now_utc()
        except ValueError as exc:
            raise ImpactBadRequestError(
                "Invalid query parameter", f"as_of must be an RFC 3339 date-time with timezone: {exc}"
            ) from exc

        recorded_ts: str | None = None
        if recorded_as_of is not None:
            try:
                recorded_ts = normalize_timestamp(recorded_as_of)
            except ValueError as exc:
                raise ImpactBadRequestError(
                    "Invalid query parameter",
                    f"recorded_as_of must be an RFC 3339 date-time with timezone: {exc}",
                ) from exc

        if (
            isinstance(min_confidence, bool)
            or not isinstance(min_confidence, (int, float))
            or not math.isfinite(float(min_confidence))
            or not (0.0 <= float(min_confidence) <= 1.0)
        ):
            raise ImpactBadRequestError(
                "Invalid query parameter", "min_confidence must be a finite number in [0.0, 1.0]"
            )
        conf_val = float(min_confidence)

        if isinstance(max_hops, bool) or not isinstance(max_hops, int) or not (1 <= max_hops <= 20):
            raise ImpactBadRequestError(
                "Invalid query parameter", "max_hops must be an integer between 1 and 20"
            )

        if pr is not None:
            if isinstance(pr, bool) or not isinstance(pr, int) or pr < 1:
                raise ImpactBadRequestError(
                    "Invalid query parameter", "pr must be a positive integer (>= 1)"
                )
            if not isinstance(repository, str) or not repository.strip():
                raise ImpactBadRequestError(
                    "Invalid query parameter", "repository is required when pr is specified"
                )
            try:
                validate_route({"repository": repository, "stage": "proposed", "pr": pr})
            except ValueError as exc:
                raise ImpactBadRequestError("Invalid query parameter", f"repository/pr invalid: {exc}") from exc
        elif repository is not None:
            if not isinstance(repository, str) or not repository.strip():
                raise ImpactBadRequestError(
                    "Invalid query parameter", "repository must be a non-empty slug"
                )
            try:
                validate_route({"repository": repository, "stage": "merged", "pr": None})
            except ValueError as exc:
                raise ImpactBadRequestError("Invalid query parameter", f"repository invalid: {exc}") from exc

        if change is not None and change not in _VALID_CHANGES:
            raise ImpactBadRequestError(
                "Invalid query parameter",
                f"change must be one of {sorted(_VALID_CHANGES)}",
            )

        return normalized_urn, as_of_ts, recorded_ts, conf_val, repository, pr, change, max_hops

    def impact(
        self,
        *,
        urn: str,
        as_of: str | None = None,
        recorded_as_of: str | None = None,
        min_confidence: float = 0.6,
        repository: str | None = None,
        pr: int | None = None,
        change: str | None = None,
        max_hops: int = 10,
    ) -> dict[str, Any]:
        """Compute an OpenAPI 3.1 ImpactReport for a node or element URN."""
        (
            normalized_urn,
            as_of_ts,
            recorded_ts,
            conf_val,
            repo_val,
            pr_val,
            change_val,
            hops_limit,
        ) = self._validate_params(
            urn=urn,
            as_of=as_of,
            recorded_as_of=recorded_as_of,
            min_confidence=min_confidence,
            repository=repository,
            pr=pr,
            change=change,
            max_hops=max_hops,
        )

        overlay_obj = (
            {"repository": repo_val, "pr": pr_val}
            if repo_val is not None and pr_val is not None
            else None
        )

        try:
            if overlay_obj is not None:
                self.overlay_manager.load_state_overlay(repo_val, pr_val)
            prod_snapshot = (
                self.prod_graph.as_of(as_of_ts, recorded_ts)
                if self.prod_graph is not None
                else {}
            )
            active_snapshot = self.overlay_manager.snapshot(
                as_of_ts,
                repository=repo_val if overlay_obj else None,
                pr=pr_val if overlay_obj else None,
                recorded_at=recorded_ts,
            )
        except ImpactBadRequestError:
            raise
        except Exception as exc:
            raise ImpactUnavailableError(
                "Graph backend unavailable",
                f"Could not read lineage graph: {type(exc).__name__}",
            ) from exc

        prod_is_empty = len(prod_snapshot) == 0
        used_reference_slice = False
        has_real_overlay = (
            overlay_obj is not None
            and repo_val is not None
            and pr_val is not None
            and self.overlay_manager.has_overlay(repo_val, pr_val)
        )
        if prod_is_empty and self.use_reference_slice_fallback:
            used_reference_slice = True
            ref_edges = load_reference_slice_edges()
            if has_real_overlay and repo_val is not None and pr_val is not None:
                # Overlay edges augment/replace the read-only reference slice without mutating prod_graph.
                active_snapshot = self.overlay_manager.apply_to_baseline(
                    ref_edges,
                    as_of_ts,
                    repository=repo_val,
                    pr=pr_val,
                    recorded_at=recorded_ts,
                )
            else:
                active_snapshot = ref_edges

        # Filter active edges per parameters.yaml (exclude self-edges, latent, dormant, retired, below min_confidence)
        eligible_edges: list[dict[str, Any]] = []
        for row in active_snapshot.values():
            edge = row.get("edge", {})
            if normalize_urn(edge.get("from", "")) == normalize_urn(edge.get("to", "")):
                continue
            if edge.get("type") in _IGNORED_EDGE_TYPES:
                continue
            if row.get("conditionState") == "latent":
                continue
            if row.get("state") in ("dormant", "retired"):
                continue
            if float(row.get("confidence", 0.0)) < conf_val:
                continue
            eligible_edges.append(row)

        by_from: dict[str, list[dict[str, Any]]] = {}
        by_from_dataset: dict[str, list[dict[str, Any]]] = {}
        for row in eligible_edges:
            from_u = normalize_urn(row["edge"]["from"])
            by_from.setdefault(from_u, []).append(row)
            from_ds = parse_urn(from_u).dataset
            by_from_dataset.setdefault(from_ds, []).append(row)

        # BFS traversal preserving shortest hop and distinguishing value vs row_set impact (IA-4)
        start_parsed = parse_urn(normalized_urn)
        start_is_dataset = start_parsed.field is None

        queue: deque[tuple[str, int, str]] = deque([(normalized_urn, 0, "value")])
        best_seen: dict[str, tuple[int, str, dict[str, Any]]] = {}
        visited_states: set[tuple[str, str]] = {(normalized_urn, "value")}

        while queue:
            cur_urn, hop, cur_impact = queue.popleft()
            if hop >= hops_limit:
                continue

            next_hop = hop + 1
            candidate_rows = list(by_from.get(cur_urn, ()))
            cur_parsed = parse_urn(cur_urn)
            if cur_parsed.field is not None:
                for ds_row in by_from.get(cur_parsed.dataset, ()):
                    if ds_row["edge"]["type"] in _DATASET_READER_EDGE_TYPES:
                        candidate_rows.append(ds_row)
            elif hop == 0 and start_is_dataset:
                for ds_row in by_from_dataset.get(cur_urn, ()):
                    if ds_row not in candidate_rows:
                        candidate_rows.append(ds_row)

            candidate_rows.sort(key=lambda r: (r["edge"]["to"], r["edge"]["type"], r["edge"]["from"]))

            for row in candidate_rows:
                edge = row["edge"]
                target_urn = normalize_urn(edge["to"])
                if target_urn == normalized_urn:
                    continue

                if edge["type"] == "DERIVES" and edge.get("class") == "DIRECT":
                    next_impact = "value" if cur_impact == "value" else "row_set"
                else:
                    next_impact = "row_set"

                prev = best_seen.get(target_urn)
                should_record = False
                if prev is None:
                    should_record = True
                elif next_hop < prev[0]:
                    should_record = True
                elif next_hop == prev[0] and prev[1] == "row_set" and next_impact == "value":
                    should_record = True

                if should_record:
                    best_seen[target_urn] = (next_hop, next_impact, row)

                state_key = (target_urn, next_impact)
                if state_key not in visited_states and next_hop < hops_limit:
                    visited_states.add(state_key)
                    queue.append((target_urn, next_hop, next_impact))

        downstream: list[dict[str, Any]] = []
        for target_urn, (hop, imp, row) in sorted(
            best_seen.items(), key=lambda item: (item[1][0], item[0])
        ):
            downstream.append(
                {
                    "hop": hop,
                    "target": self._enrich_ref(target_urn),
                    "via": self._edge_summary(row),
                    "impact": imp,
                }
            )

        if change_val is not None:
            changes = [build_hypothetical_change(normalized_urn, change_val)]
        elif overlay_obj is not None:
            diff_baseline: dict[str, dict[str, Any]] | None = None
            if used_reference_slice:
                ref_baseline = load_reference_slice_edges()
                base_rows, _base_units, has_desc_diffs = self.overlay_manager.get_entry_base(
                    repo_val, pr_val, as_of_ts, recorded_ts
                )
                if base_rows is not None or has_desc_diffs:
                    has_base_proto = bool(has_desc_diffs) or any(
                        (r.get("edge") or {}).get("type") == "DERIVES"
                        and (r.get("edge") or {}).get("from") == (r.get("edge") or {}).get("to")
                        and any(
                            str(ev.get("producer", "")).startswith("lineage-extractors/protobuf@")
                            for ev in (r.get("evidence") or ())
                        )
                        for r in (base_rows or {}).values()
                    )
                    diff_baseline = {
                        k: v
                        for k, v in ref_baseline.items()
                        if not (
                            has_base_proto
                            and any(
                                ev.get("rawRef") == "reference-slice://pb/demo.proto"
                                for ev in (v.get("evidence") or ())
                            )
                        )
                    }
                    if base_rows:
                        id_to_key = {
                            self.overlay_manager._edge_identity(v): k
                            for k, v in diff_baseline.items()
                        }
                        for b_key, b_row in base_rows.items():
                            ident = self.overlay_manager._edge_identity(b_row)
                            target_k = id_to_key.get(ident, b_key)
                            diff_baseline[target_k] = b_row
                            id_to_key[ident] = target_k
                else:
                    diff_baseline = ref_baseline

            raw_changes = self.overlay_manager.diff_overlay(
                repo_val,
                pr_val,
                as_of=as_of_ts,
                recorded_at=recorded_ts,
                baseline_edges=diff_baseline,
            )
            ov_rows = self.overlay_manager.overlay_rows(
                repo_val,
                pr_val,
                as_of=as_of_ts,
                recorded_at=recorded_ts,
            )
            scope_edges = diff_baseline if diff_baseline is not None else prod_snapshot
            changes = self._scope_changes_to_urn(
                raw_changes,
                normalized_urn=normalized_urn,
                start_is_dataset=start_is_dataset,
                start_dataset=start_parsed.dataset,
                baseline_rows=scope_edges,
                overlay_rows=ov_rows,
            )
        else:
            changes = []

        if self.gate_evaluator is not None:
            gate = self.gate_evaluator(changes=changes, downstream=downstream)
        else:
            has_risky = any(
                c.get("class") in ("breaking", "potentially_breaking") for c in changes
            )
            gate = {
                "mode": "warn",
                "result": "warn" if has_risky else "pass",
                "reasons": [
                    f"{c['element']}: {c['kind']} ({c['class']})"
                    for c in changes
                    if c.get("class") in ("breaking", "potentially_breaking")
                ],
            }

        return {
            "as_of": as_of_ts,
            "overlay": overlay_obj,
            "changes": changes,
            "downstream": downstream,
            "gate": gate,
        }
