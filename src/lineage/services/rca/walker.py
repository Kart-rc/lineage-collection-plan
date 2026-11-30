"""Bitemporal upstream window walk and first-failing callee narrowing (WP-42, IR-2, IR-3)."""
from __future__ import annotations

from collections import defaultdict, deque
import re
from typing import Any, Iterable, Mapping, Sequence

from lineage.urn import normalize, parse


# Edge types where walking upstream follows from -> to vs to -> from:
# - CALLS: `from` depends on `to` (walk from -> to)
# - WRITES, PRODUCES, CONSUMES, DERIVES: `to` depends on `from` (walk to -> from)
# - READS: scheme-aware (`to` is bi:// or svc:// from non-svc:// -> data-flow to -> from;
#   otherwise reader-to-source dependency from -> to)
# - READS_WRITES: bidirectional dependency between `from` and `to`
_FORWARD_DEPENDENCY_TYPES = frozenset({"CALLS", "READS_WRITES"})
_REVERSE_DEPENDENCY_TYPES = frozenset({"WRITES", "PRODUCES", "CONSUMES", "DERIVES", "READS_WRITES"})
_DEPENDENCY_TYPES = _FORWARD_DEPENDENCY_TYPES | _REVERSE_DEPENDENCY_TYPES | frozenset({"READS"})


def _reads_is_data_flow(e_from: str, e_to: str) -> bool:
    """Return True when READS is oriented upstream-source -> downstream-consumer."""
    return e_to.startswith("bi://") or (
        e_to.startswith("svc://") and not e_from.startswith("svc://")
    )


def _walks_forward(edge_type: str, e_from: str, e_to: str) -> bool:
    if edge_type == "READS":
        return not _reads_is_data_flow(e_from, e_to)
    return edge_type in _FORWARD_DEPENDENCY_TYPES


def _walks_reverse(edge_type: str, e_from: str, e_to: str) -> bool:
    if edge_type == "READS":
        return _reads_is_data_flow(e_from, e_to)
    return edge_type in _REVERSE_DEPENDENCY_TYPES


def safe_normalize(urn: str) -> str:
    """Normalize a URN if valid, otherwise return stripped string."""
    if not isinstance(urn, str):
        return str(urn)
    try:
        return normalize(urn)
    except ValueError:
        return urn.strip()


def dataset_urn(urn: str) -> str:
    """Return the dataset portion of a normalized URN (strip #field if present)."""
    norm = safe_normalize(urn)
    try:
        return parse(norm).dataset
    except ValueError:
        return norm.split("#", 1)[0]


def urn_matches(pattern_or_urn: str, target_urn: str) -> bool:
    """Match normalized URNs, supporting '*' wildcards in either dataset or field."""
    pat = safe_normalize(pattern_or_urn)
    tgt = safe_normalize(target_urn)
    if pat == tgt:
        return True
    if "*" in pat:
        regex = re.compile(re.escape(pat).replace(r"\*", ".*"))
        if regex.fullmatch(tgt) is not None:
            return True
        if "#" not in pat and regex.fullmatch(dataset_urn(tgt)) is not None:
            return True
    if "*" in tgt:
        regex = re.compile(re.escape(tgt).replace(r"\*", ".*"))
        if regex.fullmatch(pat) is not None:
            return True
        if "#" not in tgt and regex.fullmatch(dataset_urn(pat)) is not None:
            return True
    return False


def _endpoint_matches_node(
    edge_endpoint: str,
    node: str,
    *,
    edge_type: str,
    allow_field_fanout: bool = True,
) -> bool:
    """Determine if a graph edge endpoint matches the current BFS node."""
    ep = safe_normalize(edge_endpoint)
    nd = safe_normalize(node)
    if urn_matches(ep, nd):
        return True
    nd_has_field = "#" in nd
    ep_has_field = "#" in ep
    if not nd_has_field and ep_has_field:
        # Dataset-level starts walk field-level edges; field-level walks stay column-precise on DERIVES.
        if edge_type == "DERIVES" and not allow_field_fanout:
            return False
        return urn_matches(dataset_urn(ep), nd)
    if nd_has_field and not ep_has_field and edge_type != "DERIVES":
        # A field-level node still inherits dataset-level service/storage dependencies.
        return urn_matches(ep, dataset_urn(nd))
    return False


def _rows_from_graph(
    graph: Any,
    window_from: str,
    window_to: str,
    recorded_as_of: str | None,
) -> list[dict[str, Any]]:
    if hasattr(graph, "during"):
        return list(graph.during(window_from, window_to, recorded_at=recorded_as_of))
    if isinstance(graph, Mapping):
        rows: list[dict[str, Any]] = []
        for group in ("service_edges", "dataset_edges", "field_edges", "gated_field_edges"):
            for edge in graph.get(group, []):
                e_type = edge.get("type", "DERIVES" if "field" in group else "CALLS")
                cond_state = edge.get("conditionState")
                if cond_state is None:
                    cond_state = edge.get("condition_state")
                if cond_state is None and edge.get("condition"):
                    cond_state = edge.get("state_when_condition_false")
                rows.append(
                    {
                        "edge": {
                            "from": edge["from"],
                            "to": edge["to"],
                            "type": e_type,
                            **({k: edge[k] for k in ("class", "subtype", "condition", "opaque") if k in edge}),
                        },
                        "state": edge.get("state", "confirmed"),
                        "confidence": float(edge.get("confidence", 1.0)),
                        "condition": edge.get("condition"),
                        "conditionState": cond_state,
                    }
                )
        return rows
    raise TypeError("graph must implement during(...) or be a mapping of edge lists")


def _to_edge_summary(row: Mapping[str, Any], edge: Mapping[str, Any]) -> dict[str, Any]:
    e_from = safe_normalize(edge["from"])
    e_to = safe_normalize(edge["to"])
    e_type = edge.get("type", "CALLS")
    summary: dict[str, Any] = {
        "from": e_from,
        "to": e_to,
        "type": e_type,
        "state": row.get("state", "confirmed"),
        "confidence": float(row.get("confidence", 1.0)),
    }
    for key in ("class", "subtype", "condition", "conditionState"):
        val = row.get(key) if key in row else edge.get(key)
        if val is not None:
            summary[key] = val
    opaque = row.get("opaque") or edge.get("opaque")
    if opaque or row.get("gap") or edge.get("gap"):
        summary["gap"] = True
    return summary


def walk_incident_window(
    graph: Any,
    start_urn: str,
    window_from: str,
    window_to: str,
    *,
    recorded_as_of: str | None = None,
    min_confidence: float = 0.0,
    max_hops: int = 20,
) -> dict[str, Any]:
    """Walk upstream dependencies over every edge valid at any time in [window_from, window_to].

    Uses ``BitemporalGraph.during(...)`` so edges that closed inside the window
    remain visible while post-incident knowledge or edges starting after
    ``window_to`` are excluded (IR-2, S-IR-01, S-IR-02).
    """
    rows = _rows_from_graph(graph, window_from, window_to, recorded_as_of)
    start_norm = safe_normalize(start_urn)

    active_edges: list[tuple[dict[str, Any], dict[str, Any], list[Any]]] = []
    for row in rows:
        if row.get("state") == "retired":
            continue
        if row.get("conditionState") == "latent":
            continue
        if float(row.get("confidence", 1.0)) < float(min_confidence):
            continue
        edge = row.get("edge") if isinstance(row.get("edge"), Mapping) else row
        e_type = edge.get("type", "")
        if e_type not in _DEPENDENCY_TYPES:
            continue
        opaque = row.get("opaque") or edge.get("opaque") or []
        summary = _to_edge_summary(row, edge)
        active_edges.append((summary, dict(edge), list(opaque) if isinstance(opaque, list) else [opaque]))

    allow_field_fanout = "#" not in start_norm
    visited_nodes: set[str] = {start_norm}
    ordered_nodes: list[str] = [start_norm]
    queue: deque[tuple[str, int]] = deque([(start_norm, 0)])

    walked_edges: list[dict[str, Any]] = []
    seen_edge_keys: set[tuple[str, str, str, str]] = set()
    gaps: list[str] = []
    seen_gaps: set[str] = set()

    while queue:
        current, depth = queue.popleft()
        if depth >= max_hops:
            continue

        candidates: list[tuple[str, dict[str, Any], list[Any]]] = []
        for summary, _raw_edge, opaque in active_edges:
            e_from = summary["from"]
            e_to = summary["to"]
            e_type = summary["type"]
            if _walks_forward(e_type, e_from, e_to) and _endpoint_matches_node(
                e_from, current, edge_type=e_type, allow_field_fanout=allow_field_fanout
            ):
                candidates.append((e_to, summary, opaque))
            if _walks_reverse(e_type, e_from, e_to) and _endpoint_matches_node(
                e_to, current, edge_type=e_type, allow_field_fanout=allow_field_fanout
            ):
                candidates.append((e_from, summary, opaque))

        # Sort deterministically by (target, type, from, to)
        candidates.sort(key=lambda item: (item[0], item[1]["type"], item[1]["from"], item[1]["to"]))
        for nxt, summary, opaque in candidates:
            edge_sig = (summary["from"], summary["type"], summary["to"], summary["state"])
            if edge_sig not in seen_edge_keys:
                seen_edge_keys.add(edge_sig)
                walked_edges.append(summary)
                if summary.get("gap"):
                    reasons = ", ".join(
                        str(o.get("reason", o) if isinstance(o, Mapping) else o) for o in opaque
                    ) or "OPAQUE"
                    gap_msg = f"Opaque hop on {summary['from']} -> {summary['to']} ({reasons})"
                    if gap_msg not in seen_gaps:
                        seen_gaps.add(gap_msg)
                        gaps.append(gap_msg)

            if nxt not in visited_nodes:
                visited_nodes.add(nxt)
                ordered_nodes.append(nxt)
                queue.append((nxt, depth + 1))

    return {
        "path": walked_edges,
        "nodes": ordered_nodes,
        "gaps": gaps,
    }


def _normalize_service_or_urn(value: str) -> str:
    val = str(value).strip()
    if "://" in val:
        return safe_normalize(val)
    return safe_normalize(f"svc://otel-demo/{val}")


def find_first_failing(
    start_urn: str,
    path_edges: Sequence[Mapping[str, Any]],
    path_nodes: Sequence[str],
    *,
    failing_nodes: Iterable[str] = (),
    failing_calls: Sequence[tuple[str, str]] = (),
) -> str:
    """Identify the furthest upstream failing element whose own inputs pass (IR-3, S-IR-03)."""
    start_norm = safe_normalize(start_urn)
    walked_set = {safe_normalize(n) for n in path_nodes} | {start_norm}
    walked_set |= {dataset_urn(n) for n in list(walked_set)}

    upstream_of: dict[str, set[str]] = defaultdict(set)
    for edge in path_edges:
        e_from = safe_normalize(edge["from"])
        e_to = safe_normalize(edge["to"])
        e_type = edge.get("type", "CALLS")
        if _walks_forward(e_type, e_from, e_to):
            upstream_of[e_from].add(e_to)
            upstream_of[dataset_urn(e_from)].add(dataset_urn(e_to))
        if _walks_reverse(e_type, e_from, e_to):
            upstream_of[e_to].add(e_from)
            upstream_of[dataset_urn(e_to)].add(dataset_urn(e_from))

    # BFS distances from start_norm along walked edges
    dist: dict[str, int] = {start_norm: 0, dataset_urn(start_norm): 0}
    q: deque[str] = deque([start_norm])
    if dataset_urn(start_norm) != start_norm:
        q.append(dataset_urn(start_norm))
    while q:
        cur = q.popleft()
        for nxt in sorted(upstream_of.get(cur, ())):
            if nxt not in dist:
                dist[nxt] = dist[cur] + 1
                q.append(nxt)

    norm_calls = [
        (_normalize_service_or_urn(c), _normalize_service_or_urn(s))
        for c, s in failing_calls
        if c and s
    ]
    in_walk_calls = [(c, s) for c, s in norm_calls if c in walked_set and s in walked_set]
    if in_walk_calls:
        origins = {s for _, s in in_walk_calls}
        deepest = [
            o for o in origins
            if not any(c == o and s in walked_set for c, s in in_walk_calls)
        ]
        if deepest:
            deepest.sort(key=lambda u: (-dist.get(u, 0), u))
            return deepest[0]
        sorted_origins = sorted(origins, key=lambda u: (-dist.get(u, 0), u))
        return sorted_origins[0]

    norm_failing = {_normalize_service_or_urn(n) for n in failing_nodes}
    norm_failing |= {dataset_urn(n) for n in list(norm_failing)}
    failing_in_walk = [n for n in walked_set if n in norm_failing]
    if failing_in_walk:
        # Furthest upstream failing node whose own upstream dependencies do not fail
        roots = [
            n for n in failing_in_walk
            if not any(
                (u in norm_failing)
                for u in upstream_of.get(n, ())
                if u != n
            )
        ]
        candidates = roots or failing_in_walk
        # Prefer concrete service/dataset URNs in path_nodes over generic ones, max distance
        candidates.sort(key=lambda u: (-dist.get(u, 0), 0 if u in path_nodes else 1, u))
        return candidates[0]

    return start_norm
