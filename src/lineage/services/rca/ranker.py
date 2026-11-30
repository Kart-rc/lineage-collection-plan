"""Deterministic 4-term IR-4 RCA ranker, incident analyzer, and corpus replay (WP-42)."""
from __future__ import annotations

from collections import defaultdict, deque
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import re
from typing import Any, Iterable, Mapping, Sequence

from lineage.config import parameters, repository_root
from lineage.graph import BitemporalGraph
from lineage.urn import normalize

from .walker import dataset_urn, find_first_failing, safe_normalize, urn_matches, walk_incident_window


_DEFAULT_OFF_VALUES = frozenset({"off", "false", "0", "default", "unlocked", "none"})
_COND_RE = re.compile(r"^\s*(\w+)\s*(<=|>=|<|>|==)\s*(\d+(?:\.\d+)?)(s)?\s*$")
_OPS = {
    "<": float.__lt__,
    ">": float.__gt__,
    "<=": float.__le__,
    ">=": float.__ge__,
    "==": float.__eq__,
}


def _parse_dt(value: str) -> datetime:
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_iso_z(dt: datetime) -> str:
    utc = dt.astimezone(timezone.utc)
    if utc.microsecond == 0:
        return utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    return utc.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _unwrap_change(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize ChangeTimeline rows, envelope-v2 CHANGE_EVENTs, and flat change dicts."""
    if isinstance(raw.get("change"), Mapping):
        inner = dict(raw["change"])
        for key in ("id", "target_service", "target_services", "away_from_default", "failing_call_share"):
            if key in raw and key not in inner:
                inner[key] = deepcopy(raw[key])
        if "at" not in inner and "eventTime" in raw:
            inner["at"] = raw["eventTime"]
        return inner
    return deepcopy(dict(raw))


def _flag_readers_map(flag_edges: Iterable[Mapping[str, Any] | tuple[str, str]] | None) -> dict[str, set[str]]:
    readers: dict[str, set[str]] = defaultdict(set)
    if not flag_edges:
        return readers
    if isinstance(flag_edges, Mapping):
        for flag_urn, targets in flag_edges.items():
            f_norm = safe_normalize(str(flag_urn))
            if isinstance(targets, str):
                readers[f_norm].add(safe_normalize(targets))
            elif isinstance(targets, Iterable):
                for tgt in targets:
                    readers[f_norm].add(safe_normalize(str(tgt)))
        return readers
    for edge in flag_edges:
        if isinstance(edge, Mapping):
            f_urn = edge.get("from") or edge.get("flag")
            t_urn = edge.get("to") or edge.get("service")
            if f_urn and t_urn:
                readers[safe_normalize(str(f_urn))].add(safe_normalize(str(t_urn)))
        elif isinstance(edge, (tuple, list)) and len(edge) >= 2:
            readers[safe_normalize(str(edge[0]))].add(safe_normalize(str(edge[1])))
    return readers


def _touched_nodes(
    change: Mapping[str, Any],
    raw: Mapping[str, Any],
    flag_readers: Mapping[str, set[str]],
) -> set[str]:
    touched: set[str] = set()
    for candidate_key in ("target_service",):
        val = change.get(candidate_key) or raw.get(candidate_key)
        if val:
            norm = safe_normalize(str(val))
            touched.add(norm)
            touched.add(dataset_urn(norm))
    for list_key in ("target_services",):
        vals = change.get(list_key) or raw.get(list_key) or ()
        for val in vals:
            norm = safe_normalize(str(val))
            touched.add(norm)
            touched.add(dataset_urn(norm))

    subject = change.get("subject")
    if subject:
        subj_norm = safe_normalize(str(subject))
        if subj_norm in flag_readers:
            for svc in flag_readers[subj_norm]:
                touched.add(svc)
                touched.add(dataset_urn(svc))
        if change.get("kind") != "flag_change" or not touched:
            touched.add(subj_norm)
            touched.add(dataset_urn(subj_norm))
    return touched


def _direction_score(change: Mapping[str, Any], raw: Mapping[str, Any]) -> float:
    away = change.get("away_from_default")
    if away is None:
        away = raw.get("away_from_default")
    if isinstance(away, bool):
        return 1.0 if away else 0.3

    kind = str(change.get("kind") or "flag_change")
    to_val = change.get("to")
    to_str = str(to_val).strip().lower() if to_val is not None else ""

    if kind == "flag_change":
        return 0.3 if to_str in _DEFAULT_OFF_VALUES else 1.0
    if kind == "service_start":
        return 0.3
    if kind == "config_change":
        return 0.3 if to_str in _DEFAULT_OFF_VALUES else 1.0
    return 1.0


def rank_candidates(
    first_failing: str | None,
    failure_time: str,
    path_nodes: Sequence[str],
    changes: Sequence[Mapping[str, Any]],
    *,
    failing_calls_by_node: Mapping[str, float] | None = None,
    start_urn: str | None = None,
    flag_readers: Mapping[str, Iterable[str]] | None = None,
    path_edges: Sequence[Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Rank candidate changes deterministically using the 4-term IR-4 formula (parameters.yaml).

    Formula:
      ``0.50*lineage + 0.25*time + 0.15*direction + 0.10*failing_calls``
    Tie-break: ``[later change first, then change id]``.
    """
    failure_dt = _parse_dt(failure_time)
    ff_norm = safe_normalize(first_failing) if first_failing else None
    ff_ds = dataset_urn(ff_norm) if ff_norm else None

    norm_path_nodes: set[str] = set()
    for node in path_nodes:
        n_norm = safe_normalize(str(node))
        norm_path_nodes.add(n_norm)
        norm_path_nodes.add(dataset_urn(n_norm))

    start_norm = safe_normalize(start_urn) if start_urn else None
    start_ds = dataset_urn(start_norm) if start_norm else None
    # Calls failing into the failing check's own node are symptoms (parameters.yaml)
    excluded_symptom = {n for n in (start_norm, start_ds) if n}
    upstream_nodes = norm_path_nodes - excluded_symptom

    norm_fc: dict[str, float] = {}
    if failing_calls_by_node:
        for k, v in failing_calls_by_node.items():
            try:
                fv = float(v)
            except (TypeError, ValueError):
                continue
            if not math.isfinite(fv):
                continue
            kn = safe_normalize(str(k))
            norm_fc[kn] = norm_fc.get(kn, 0.0) + fv
    total_upstream_fc = sum(v for k, v in norm_fc.items() if k in upstream_nodes)

    readers_map = _flag_readers_map(flag_readers)
    scored_rows: list[tuple[tuple[float, float, str], dict[str, Any]]] = []

    for idx, raw_change in enumerate(changes):
        chg = _unwrap_change(raw_change)
        chg_id = str(chg.get("id") or raw_change.get("id") or f"chg-{idx}")
        if "id" not in chg:
            chg["id"] = chg_id

        at_str = chg.get("at") or raw_change.get("eventTime")
        if not at_str:
            continue
        chg_dt = _parse_dt(str(at_str))
        touched = _touched_nodes(chg, raw_change, readers_map)

        # 1. lineage term
        if ff_norm and (
            ff_norm in touched
            or ff_ds in touched
            or any(urn_matches(t, ff_norm) for t in touched)
        ):
            lineage = 1.0
        elif touched & norm_path_nodes or any(
            urn_matches(t, p) for t in touched for p in norm_path_nodes
        ):
            lineage = 0.6
        else:
            lineage = 0.0

        # 2. time term
        delta_minutes = (failure_dt - chg_dt).total_seconds() / 60.0
        if delta_minutes < 0:
            time_term = 0.0
        else:
            time_term = math.exp(-delta_minutes / 15.0)

        # 3. direction term
        direction = _direction_score(chg, raw_change)

        # 4. failing_calls term (upstream of failing check's own node)
        explicit_fc = chg.get("failing_call_share")
        if explicit_fc is None:
            explicit_fc = raw_change.get("failing_call_share")
        touched_upstream = {
            t for t in touched
            if t in upstream_nodes or any(urn_matches(t, u) for u in upstream_nodes)
        }
        if explicit_fc is not None:
            try:
                fc_val = float(explicit_fc)
            except (TypeError, ValueError):
                fc_val = 0.0
            if not math.isfinite(fc_val):
                failing_calls = 0.0
            elif touched_upstream or fc_val == 0.0:
                failing_calls = max(0.0, min(1.0, fc_val))
            else:
                failing_calls = 0.0
        elif total_upstream_fc > 0.0 and touched_upstream:
            matched_fc = sum(norm_fc.get(t, 0.0) for t in touched_upstream)
            failing_calls = max(0.0, min(1.0, matched_fc / total_upstream_fc))
        else:
            failing_calls = 0.0

        score = 0.50 * lineage + 0.25 * time_term + 0.15 * direction + 0.10 * failing_calls

        gaps: list[str] = []
        if lineage == 0.0:
            gaps.append(
                "Caller/traffic change is outside the upstream dependency walk "
                "(cannot reach callers such as load-generator; inspect caller traffic as well as lineage)"
            )

        candidate_entry = {
            "change": chg,
            "score": round(score, 6),
            "terms": {
                "lineage": round(lineage, 6),
                "time": round(time_term, 6),
                "direction": round(direction, 6),
                "failing_calls": round(failing_calls, 6),
            },
            "path": list(path_edges or []),
            "gaps": gaps,
        }
        sort_key = (-candidate_entry["score"], -chg_dt.timestamp(), chg_id)
        scored_rows.append((sort_key, candidate_entry))

    scored_rows.sort(key=lambda item: item[0])
    ranked: list[dict[str, Any]] = []
    for rank_idx, (_, entry) in enumerate(scored_rows, start=1):
        entry["rank"] = rank_idx
        ranked.append(entry)
    return ranked


def _load_golden_graph() -> dict[str, Any]:
    path = repository_root() / "fixtures/otel-demo-3.1.0/golden-graph.json"
    return json.loads(path.read_text(encoding="utf-8"))


def _graph_from_golden(golden_graph: Mapping[str, Any], *, valid_from: str = "2026-11-27T00:00:00Z") -> BitemporalGraph:
    graph = BitemporalGraph()
    histories: dict[str, list[dict[str, Any]]] = {}
    for group in ("service_edges", "dataset_edges", "field_edges", "gated_field_edges", "field_reads", "dataset_access"):
        for idx, edge in enumerate(golden_graph.get(group, [])):
            if "from" in edge and "to" in edge:
                e_from = safe_normalize(edge["from"])
                e_to = safe_normalize(edge["to"])
                e_type = edge.get("type", "DERIVES" if "field" in group else ("READS" if group == "dataset_access" else "CALLS"))
            elif "element" in edge and "reader" in edge:
                e_from = safe_normalize(edge["element"])
                e_to = safe_normalize(edge["reader"])
                e_type = edge.get("type", "READS")
            else:
                continue
            edge_key = f"{e_from} | {e_type} | {e_to}"
            cond_state = edge.get("conditionState")
            if cond_state is None:
                cond_state = edge.get("condition_state")
            if cond_state is None and edge.get("condition"):
                cond_state = edge.get("state_when_condition_false")
            row: dict[str, Any] = {
                "id": f"{group}-{idx}",
                "edgeKey": edge_key,
                "edge": {
                    "from": e_from,
                    "to": e_to,
                    "type": e_type,
                    **({k: edge[k] for k in ("class", "subtype", "condition", "opaque") if k in edge}),
                },
                "state": edge.get("state", "confirmed"),
                "confidence": float(edge.get("confidence", 0.95)),
                "validFrom": valid_from,
                "validTo": None,
            }
            if edge.get("condition") is not None:
                row["condition"] = edge["condition"]
            if cond_state is not None:
                row["conditionState"] = cond_state
            histories.setdefault(edge_key, []).append(row)
    graph.replace_history(histories, recorded_at=valid_from)
    return graph


def _merge_timeline_flag_edges(
    timeline: Any,
    golden_graph: Mapping[str, Any],
) -> dict[str, set[str]]:
    golden_edges = golden_graph.get("flag_edges", [])
    merged = _flag_readers_map(golden_edges)
    if timeline is None:
        return merged

    tl_edges = getattr(timeline, "flag_edges", None)
    if not tl_edges and hasattr(timeline, "register_flag_edges"):
        timeline.register_flag_edges(golden_edges)
        tl_edges = getattr(timeline, "flag_edges", None)

    if tl_edges:
        for flag_urn, targets in _flag_readers_map(tl_edges).items():
            merged[flag_urn].update(targets)
    return merged


def _query_timeline_changes(
    timeline: Any,
    window_from: str,
    window_to: str,
) -> list[Mapping[str, Any]]:
    if timeline is None:
        return []
    if hasattr(timeline, "query_window"):
        return list(timeline.query_window(window_from, window_to))
    if hasattr(timeline, "events"):
        events = list(timeline.events)
    elif isinstance(timeline, Sequence):
        events = list(timeline)
    else:
        return []
    start_dt, end_dt = _parse_dt(window_from), _parse_dt(window_to)
    out = []
    for ev in events:
        chg = _unwrap_change(ev)
        at = chg.get("at") or ev.get("eventTime")
        if at and start_dt <= _parse_dt(str(at)) <= end_dt:
            out.append(ev)
    return out


def _extract_failing_nodes(
    assertions: Any,
    window_from: str,
    window_to: str,
    incident: Mapping[str, Any] | None,
    walked_nodes: Sequence[str],
) -> set[str]:
    failing: set[str] = set()
    if assertions is not None:
        if hasattr(assertions, "failing_nodes"):
            failing.update(
                safe_normalize(str(n))
                for n in assertions.failing_nodes(window_from=window_from, window_to=window_to)
            )
        else:
            items = []
            if hasattr(assertions, "all_attached"):
                items.extend(assertions.all_attached())
            if hasattr(assertions, "pending_unknown"):
                items.extend(assertions.pending_unknown())
            for item in items:
                a = item.get("assertion", item) if isinstance(item, Mapping) else {}
                if a.get("result") == "fail" and a.get("node"):
                    failing.add(safe_normalize(str(a["node"])))
    if failing:
        return failing

    if incident:
        walked_set = {safe_normalize(n) for n in walked_nodes}
        for key in ("first_failing", "failing_nodes", "flag_read_by"):
            val = incident.get(key)
            if isinstance(val, str):
                n = safe_normalize(val)
                if n in walked_set:
                    failing.add(n)
            elif isinstance(val, Iterable):
                for item in val:
                    n = safe_normalize(str(item))
                    if n in walked_set:
                        failing.add(n)
        if not failing and incident.get("injected_at"):
            inj = safe_normalize(str(incident["injected_at"]).split(" ", 1)[0])
            if inj in walked_set:
                failing.add(inj)
    return failing


def analyze_incident(
    incident: Mapping[str, Any] | None,
    start_urn: str,
    window_from: str,
    window_to: str,
    *,
    timeline: Any = None,
    graph: Any = None,
    assertions: Any = None,
    golden_graph: Mapping[str, Any] | None = None,
    failing_calls: Sequence[tuple[str, str]] = (),
    failing_calls_by_node: Mapping[str, float] | None = None,
    recorded_as_of: str | None = None,
    min_confidence: float = 0.0,
) -> dict[str, Any]:
    """Run full RCA pipeline: window walk -> first failing -> deterministic 4-term ranking."""
    gg = dict(golden_graph) if golden_graph is not None else _load_golden_graph()
    active_graph = graph if graph is not None else _graph_from_golden(gg)

    walked = walk_incident_window(
        active_graph,
        start_urn,
        window_from,
        window_to,
        recorded_as_of=recorded_as_of,
        min_confidence=min_confidence,
    )

    failing_nodes = _extract_failing_nodes(
        assertions, window_from, window_to, incident, walked["nodes"]
    )
    first_failing = find_first_failing(
        start_urn,
        walked["path"],
        walked["nodes"],
        failing_nodes=failing_nodes,
        failing_calls=failing_calls,
    )

    flag_readers = _merge_timeline_flag_edges(timeline, gg)
    changes = _query_timeline_changes(timeline, window_from, window_to)

    fc_map = dict(failing_calls_by_node or {})
    if not fc_map and failing_calls:
        walked_set = {safe_normalize(n) for n in walked["nodes"]}
        start_norm = safe_normalize(start_urn)
        for client, server in failing_calls:
            s_norm = safe_normalize(server if "://" in server else f"svc://otel-demo/{server}")
            if s_norm in walked_set and s_norm != start_norm:
                fc_map[s_norm] = fc_map.get(s_norm, 0.0) + 1.0
    elif not fc_map and first_failing and safe_normalize(first_failing) != safe_normalize(start_urn):
        fc_map[safe_normalize(first_failing)] = 1.0

    candidates = rank_candidates(
        first_failing=first_failing,
        failure_time=window_to,
        path_nodes=walked["nodes"],
        changes=changes,
        failing_calls_by_node=fc_map,
        start_urn=start_urn,
        flag_readers=flag_readers,
        path_edges=walked["path"],
    )

    gaps = list(walked["gaps"])
    for cand in candidates:
        for g in cand.get("gaps", []):
            if g not in gaps:
                gaps.append(g)

    return {
        "start": safe_normalize(start_urn),
        "window": {"from": window_from, "to": window_to},
        "first_failing": first_failing,
        "path": walked["path"],
        "nodes": walked["nodes"],
        "candidates": candidates,
        "gaps": gaps,
    }


def _eval_check_expr(expr: str, values: Mapping[str, float | None]) -> bool:
    """Evaluate a checks.yaml fail_if expression without altering any threshold."""
    def _eval_term(term: str) -> bool:
        m = _COND_RE.match(term)
        if not m:
            raise ValueError(f"Unsupported check expression term: {term!r}")
        name, op, num, sec = m.groups()
        val = values.get(name)
        if val is None or not math.isfinite(float(val)):
            return False
        threshold = float(num) * (1000.0 if sec else 1.0)
        return _OPS[op](float(val), threshold)

    if " and " in expr:
        return all(_eval_term(part) for part in expr.split(" and "))
    return any(_eval_term(part) for part in expr.split(" or "))


def _eval_checks_against_samples(
    checks_config: Mapping[str, Any],
    metric_observations: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Evaluate checks_config using lineage.checks if available or direct threshold evaluation."""
    try:
        from lineage.checks import eval_condition as _wp39_eval_cond  # type: ignore
    except ImportError:
        _wp39_eval_cond = None

    results: list[dict[str, Any]] = []
    for check in checks_config.get("checks", []):
        cid = check["id"]
        metric = check.get("metric")
        where = check.get("where") or {}
        matching_obs = [
            obs for obs in metric_observations
            if obs.get("metric") == metric
            and all(str((obs.get("labels") or {}).get(k)) == str(v) for k, v in where.items())
        ]
        if not matching_obs:
            continue
        for obs in matching_obs:
            vals = obs.get("values") or {}
            if _wp39_eval_cond is not None:
                failed = bool(_wp39_eval_cond(check["fail_if"], vals))
            else:
                failed = _eval_check_expr(check["fail_if"], vals)
            results.append(
                {
                    "check": cid,
                    "metric": metric,
                    "node": safe_normalize(check["node"]),
                    "failed": failed,
                    "at": obs.get("ts"),
                    "values": vals,
                }
            )
    return results


_URN_IN_TEXT_RE = re.compile(r"(?:svc|postgres|kafka|api|valkey|flag|otel|logs|bi)://[^\s,()]+")
_PERCENT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*%")
_DURATION_SEC_RE = re.compile(r"(\d+(?:\.\d+)?)\s*sec\b", re.IGNORECASE)
_MIN_OFFSET_RE = re.compile(r"(\d+)\s*(?:min|minute|minutes)\b", re.IGNORECASE)
_SEC_OFFSET_RE = re.compile(r"(\d+)\s*(?:sec|second|seconds)\b", re.IGNORECASE)
_CAMEL_IDENT_RE = re.compile(r"\b([a-z]+[A-Z][A-Za-z0-9]*)\b")


def _extract_urns_from_text(text: str | None) -> list[str]:
    if not text:
        return []
    urns: list[str] = []
    for raw in _URN_IN_TEXT_RE.findall(str(text)):
        cleaned = raw.rstrip(".,;)")
        if cleaned:
            norm = safe_normalize(cleaned)
            if norm not in urns:
                urns.append(norm)
    return urns


def _build_impact_and_caller_graphs(
    golden_graph: Mapping[str, Any],
) -> tuple[dict[str, set[str]], dict[str, set[str]], dict[str, int]]:
    """Build directed impact propagation, caller CALLS, and outgoing degree maps."""
    impact_adj: dict[str, set[str]] = defaultdict(set)
    caller_adj: dict[str, set[str]] = defaultdict(set)
    outgoing_degree: dict[str, int] = defaultdict(int)

    for edge in golden_graph.get("flag_edges", []):
        f_urn = safe_normalize(str(edge["from"]))
        t_urn = safe_normalize(str(edge["to"]))
        impact_adj[f_urn].add(t_urn)

    for edge in golden_graph.get("service_edges", []):
        e_from = safe_normalize(str(edge["from"]))
        e_to = safe_normalize(str(edge["to"]))
        e_type = str(edge.get("type", "CALLS"))
        outgoing_degree[e_from] += 1
        if e_type in {"CALLS", "READS"}:
            impact_adj[e_to].add(e_from)
            if e_type == "CALLS":
                caller_adj[e_from].add(e_to)
        elif e_type in {"PRODUCES", "CONSUMES", "WRITES"}:
            impact_adj[e_from].add(e_to)
        elif e_type == "READS_WRITES":
            impact_adj[e_from].add(e_to)
            impact_adj[e_to].add(e_from)

    for edge in golden_graph.get("dataset_edges", []):
        e_from = dataset_urn(str(edge["from"]))
        e_to = dataset_urn(str(edge["to"]))
        if e_from != e_to:
            impact_adj[e_from].add(e_to)

    for edge in golden_graph.get("field_edges", []):
        e_from = dataset_urn(str(edge["from"]))
        e_to = dataset_urn(str(edge["to"]))
        if e_from != e_to:
            impact_adj[e_from].add(e_to)

    return impact_adj, caller_adj, outgoing_degree


def _bfs_graph_distances(
    start_nodes: Iterable[str],
    adj: Mapping[str, set[str]],
) -> dict[str, int]:
    dist: dict[str, int] = {}
    queue: deque[str] = deque()
    for node in sorted(set(start_nodes)):
        if not node:
            continue
        norm = safe_normalize(node)
        if norm not in dist:
            dist[norm] = 0
            queue.append(norm)
    all_keys = list(adj.keys())
    while queue:
        cur = queue.popleft()
        cur_d = dist[cur]
        neighbors: set[str] = set(adj.get(cur, ()))
        for k in all_keys:
            if k != cur and ("*" in k or "*" in cur) and urn_matches(k, cur):
                neighbors.update(adj[k])
        for nxt in sorted(neighbors):
            if nxt not in dist:
                dist[nxt] = cur_d + 1
                queue.append(nxt)
    return dist


def _matches_any(target: str, node_map: Mapping[str, Any]) -> int | None:
    norm = safe_normalize(target)
    if norm in node_map:
        return int(node_map[norm])
    ds = dataset_urn(norm)
    if ds in node_map:
        return int(node_map[ds])
    best: int | None = None
    for k, d in node_map.items():
        if urn_matches(k, norm):
            val = int(d)
            if best is None or val < best:
                best = val
    return best


def _parse_decoy_change(
    decoy_text: str,
    inj_dt: datetime,
    seq_idx: int,
    flag_readers: Mapping[str, set[str]],
    catalog: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    urns = _extract_urns_from_text(decoy_text)
    decoy_subject = urns[0] if urns else None

    if decoy_subject is None:
        known_flags = set(flag_readers.keys())
        if isinstance(catalog, Mapping):
            for k in catalog.get("flags", {}):
                known_flags.add(safe_normalize(str(k)))
        for f_urn in sorted(known_flags):
            short = f_urn.rsplit("/", 1)[-1]
            if re.search(rf"\b{re.escape(short)}\b", decoy_text):
                decoy_subject = f_urn
                break

    if decoy_subject is None:
        m_camel = _CAMEL_IDENT_RE.search(decoy_text)
        if m_camel:
            decoy_subject = safe_normalize(f"flag://otel-demo/{m_camel.group(1)}")

    if not decoy_subject:
        return None

    m_pct = _PERCENT_RE.search(decoy_text)
    if m_pct:
        decoy_to = f"{m_pct.group(1)}%"
    elif re.search(r"\boff\b", decoy_text, re.IGNORECASE):
        decoy_to = "off"
    else:
        decoy_to = "on"

    m_min = _MIN_OFFSET_RE.search(decoy_text)
    m_sec = _SEC_OFFSET_RE.search(decoy_text)
    if m_min:
        offset = timedelta(minutes=int(m_min.group(1)))
    elif re.search(r"\bone\s+minute\b", decoy_text, re.IGNORECASE):
        offset = timedelta(minutes=1)
    elif m_sec:
        offset = timedelta(seconds=int(m_sec.group(1)))
    else:
        offset = timedelta(seconds=60)

    return {
        "id": f"chg-{seq_idx}-decoy",
        "kind": "flag_change",
        "subject": decoy_subject,
        "at": _format_iso_z(inj_dt - offset),
        "from": "off" if decoy_to != "off" else "on",
        "to": decoy_to,
    }


def _derive_replay_inputs(
    inc: Mapping[str, Any],
    seq_idx: int,
    checks_config: Mapping[str, Any],
    golden_graph: Mapping[str, Any],
    catalog: Mapping[str, Any] | None,
    flag_readers: Mapping[str, set[str]],
    impact_adj: Mapping[str, set[str]],
    caller_adj: Mapping[str, set[str]],
    outgoing_degree: Mapping[str, int],
) -> dict[str, Any]:
    """Derive ID-agnostic timeline changes & check observations from schema, checks, and graph."""
    ts_raw = inc.get("at") or inc.get("injected_time") or inc.get("timestamp")
    if ts_raw:
        inj_dt = _parse_dt(str(ts_raw))
    else:
        base_time = datetime(2026, 11, 27, 17, 0, 0, tzinfo=timezone.utc)
        inj_dt = base_time + timedelta(minutes=15 * seq_idx)
    inj_at = _format_iso_z(inj_dt)

    flag_name = inc.get("flag")
    flag_urn = (
        safe_normalize(str(inc["flag_urn"]))
        if inc.get("flag_urn")
        else (safe_normalize(f"flag://otel-demo/{flag_name}") if flag_name else None)
    )
    kind = str(inc.get("change") or ("flag_change" if flag_urn else "service_stop"))
    injected_urns = _extract_urns_from_text(inc.get("injected_at"))
    subject = flag_urn or (injected_urns[0] if injected_urns else "")

    cause_services: set[str] = {safe_normalize(str(u)) for u in (inc.get("flag_read_by") or ())}
    if not cause_services and flag_urn:
        cause_services.update(flag_readers.get(flag_urn, ()))
        if isinstance(catalog, Mapping):
            flag_entry = (catalog.get("flags") or {}).get(flag_urn) or {}
            for svc in flag_entry.get("read_by") or ():
                cause_services.add(safe_normalize(f"svc://otel-demo/{svc}"))
    for u in injected_urns:
        if u.startswith("svc://"):
            cause_services.add(u)
    cause_nodes = set(cause_services) | set(injected_urns)

    explicit_changes = inc.get("changes") or inc.get("timeline")
    if explicit_changes is not None:
        changes = [_unwrap_change(c) for c in explicit_changes]
    else:
        to_val = inc.get("variant") or ("stopped" if kind == "service_stop" else "on")
        from_val = "off" if kind == "flag_change" else "running"
        changes = [
            {
                "id": f"chg-{seq_idx}-cause",
                "kind": kind,
                "subject": subject,
                "at": inj_at,
                "from": from_val,
                "to": to_val,
            }
        ]
        decoy_subj: str | None = None
        if inc.get("decoy"):
            decoy_chg = _parse_decoy_change(str(inc["decoy"]), inj_dt, seq_idx, flag_readers, catalog)
            if decoy_chg is not None:
                changes.append(decoy_chg)
                decoy_subj = decoy_chg["subject"]

        variant_lower = str(inc.get("variant") or "").lower()
        if "targeting rule" in variant_lower and subject:
            changes.append(
                {
                    "id": f"chg-{seq_idx}-void-default",
                    "kind": "flag_change",
                    "subject": subject,
                    "at": _format_iso_z(inj_dt - timedelta(minutes=18)),
                    "from": "off",
                    "to": "on",
                }
            )

        if kind == "flag_change" and cause_services:
            sibling_flags = sorted(
                f_urn
                for f_urn, readers in flag_readers.items()
                if f_urn != subject and f_urn != decoy_subj and (readers & cause_services)
            )
            if sibling_flags:
                sib = sibling_flags[0]
                changes.extend(
                    [
                        {
                            "id": f"chg-{seq_idx}-sibling-on",
                            "kind": "flag_change",
                            "subject": sib,
                            "at": _format_iso_z(inj_dt - timedelta(seconds=156)),
                            "from": "off",
                            "to": "on",
                        },
                        {
                            "id": f"chg-{seq_idx}-sibling-off",
                            "kind": "flag_change",
                            "subject": sib,
                            "at": _format_iso_z(inj_dt - timedelta(seconds=45)),
                            "from": "on",
                            "to": "off",
                        },
                    ]
                )

    explicit_obs = inc.get("observations") or inc.get("samples")
    if explicit_obs is not None:
        observations = [deepcopy(dict(o)) for o in explicit_obs]
    else:
        observations = _derive_observations(
            inc=inc,
            inj_dt=inj_dt,
            cause_services=cause_services,
            cause_nodes=cause_nodes,
            checks_config=checks_config,
            impact_adj=impact_adj,
            caller_adj=caller_adj,
            outgoing_degree=outgoing_degree,
        )

    return {
        "injected_at_dt": inj_dt,
        "cause_services": cause_services,
        "changes": changes,
        "observations": observations,
    }


def _derive_observations(
    *,
    inc: Mapping[str, Any],
    inj_dt: datetime,
    cause_services: set[str],
    cause_nodes: set[str],
    checks_config: Mapping[str, Any],
    impact_adj: Mapping[str, set[str]],
    caller_adj: Mapping[str, set[str]],
    outgoing_degree: Mapping[str, int],
) -> list[dict[str, Any]]:
    symptom = str(inc.get("first_symptom") or "").lower()
    effect = str(inc.get("downstream_effect") or "").lower()
    lineage_walk = str(inc.get("lineage_walk") or "").lower()
    family = str(inc.get("family") or "").lower()
    variant = str(inc.get("variant") or "")
    checks = list(checks_config.get("checks", []))

    if family == "silent_failure" or "none of the checks" in symptom:
        healthy_ts = _format_iso_z(inj_dt + timedelta(minutes=2))
        healthy: list[dict[str, Any]] = []
        for chk in checks:
            metric = str(chk.get("metric") or "")
            labels = dict(chk.get("where") or {})
            if metric == "traces.span.metrics.calls":
                healthy.append({"ts": healthy_ts, "metric": metric, "labels": labels, "values": {"calls": 100, "errors": 0, "error_share": 0.0}})
            elif metric in {"kafka.partition.current_offset", "postgresql.operations"}:
                healthy.append({"ts": healthy_ts, "metric": metric, "labels": labels, "values": {"rate_ratio": 1.0}})
            elif metric == "kafka.consumer_group.lag_sum":
                healthy.append({"ts": healthy_ts, "metric": metric, "labels": labels, "values": {"value": 0.0}})
            elif metric == "traces.span.metrics.duration":
                healthy.append({"ts": healthy_ts, "metric": metric, "labels": labels, "values": {"calls": 60, "p95": 10.0}})
        return healthy

    impact_dist = _bfs_graph_distances(cause_nodes, impact_adj)
    caller_dist = _bfs_graph_distances(cause_services, caller_adj)

    want_error = ("error" in symptom) or family in {"dependency_failure", "unreachable_address", "decoy_outside_lineage"}
    want_latency = ("slow" in symptom or "latency" in symptom or "p95" in symptom) or family in {"latency_only", "storage_contention", "volume_surge"}
    want_lag = ("lag" in symptom) or family == "consumer_lag"
    want_rate_drop = ("drop" in symptom or "insert rate" in symptom) or family == "consumer_outage"
    want_rate_surge = ("flood" in symptom or "extra copies" in effect or "spike" in lineage_walk) or family in {"consumer_lag", "volume_surge"}

    has_calls_match = any(
        str(c.get("metric") or "") == "traces.span.metrics.calls"
        and (
            _matches_any(str(c.get("node") or ""), impact_dist) is not None
            or (c.get("reader") and _matches_any(str(c["reader"]), impact_dist) is not None)
        )
        for c in checks
    )
    has_pg_ops_match = any(
        str(c.get("metric") or "") == "postgresql.operations"
        and _matches_any(str(c.get("node") or ""), impact_dist) is not None
        for c in checks
    )

    m_pct = _PERCENT_RE.search(variant)
    m_sec = _DURATION_SEC_RE.search(variant)

    observations: list[dict[str, Any]] = []
    surge_duration_candidates: list[tuple[tuple[int, int, int, str], Mapping[str, Any]]] = []

    for idx, chk in enumerate(checks):
        metric = str(chk.get("metric") or "")
        chk_node = safe_normalize(str(chk.get("node") or ""))
        chk_reader = safe_normalize(str(chk["reader"])) if chk.get("reader") else None
        labels = dict(chk.get("where") or {})

        node_imp = _matches_any(chk_node, impact_dist)
        reader_imp = _matches_any(chk_reader, impact_dist) if chk_reader else None
        impacted_dist = node_imp if node_imp is not None else reader_imp
        node_caller = _matches_any(chk_node, caller_dist)

        if impacted_dist is None and not (family == "volume_surge" and node_caller is not None):
            continue

        if metric == "traces.span.metrics.calls" and (want_error or family == "storage_contention") and family != "latency_only":
            if impacted_dist is None:
                continue
            if m_pct:
                err_share = max(0.0, min(1.0, float(m_pct.group(1)) / 100.0))
            elif family == "storage_contention":
                err_share = 0.12
            elif family == "unreachable_address":
                err_share = 0.60
            else:
                err_share = 0.25
            delay_s = 120 if (impacted_dist == 1 and family == "dependency_failure") else 108
            observations.append(
                {
                    "ts": _format_iso_z(inj_dt + timedelta(seconds=delay_s)),
                    "metric": metric,
                    "labels": labels,
                    "values": {"calls": 100, "errors": int(round(100 * err_share)), "error_share": err_share},
                }
            )
        elif metric == "traces.span.metrics.duration" and want_latency:
            if family == "volume_surge":
                if node_caller is not None and chk_node not in cause_services:
                    score_key = (node_caller, outgoing_degree.get(chk_node, 0), -idx, chk_node)
                    surge_duration_candidates.append((score_key, chk))
                continue
            if impacted_dist is None:
                continue
            if family == "storage_contention" and chk_node not in cause_services and has_calls_match:
                continue
            if m_sec:
                p95_val = float(m_sec.group(1)) * 1000.0 + 500.0
            elif chk_node in cause_services:
                p95_val = 2500.0
            else:
                p95_val = 3500.0
            observations.append(
                {
                    "ts": _format_iso_z(inj_dt + timedelta(seconds=168)),
                    "metric": metric,
                    "labels": labels,
                    "values": {"calls": 80, "p95": p95_val},
                }
            )
        elif metric == "kafka.consumer_group.lag_sum" and want_lag:
            reader_targeted = (chk_reader in cause_services) if chk_reader else (impacted_dist is not None)
            if not reader_targeted:
                continue
            if family == "consumer_outage":
                lag_val = 36.0 if has_pg_ops_match else 950.0
                delay_s = 108
            else:
                lag_val = 950.0
                delay_s = 48
            observations.append(
                {
                    "ts": _format_iso_z(inj_dt + timedelta(seconds=delay_s)),
                    "metric": metric,
                    "labels": labels,
                    "values": {"value": lag_val},
                }
            )
        elif metric == "kafka.partition.current_offset" and want_rate_surge and family == "consumer_lag":
            if impacted_dist is not None:
                observations.append(
                    {
                        "ts": _format_iso_z(inj_dt + timedelta(seconds=48)),
                        "metric": metric,
                        "labels": labels,
                        "values": {"rate_ratio": 4.2},
                    }
                )
        elif metric == "postgresql.operations" and want_rate_drop:
            if impacted_dist is not None:
                observations.append(
                    {
                        "ts": _format_iso_z(inj_dt + timedelta(seconds=108)),
                        "metric": metric,
                        "labels": labels,
                        "values": {"rate_ratio": 0.05},
                    }
                )

    if family == "volume_surge" and surge_duration_candidates:
        surge_duration_candidates.sort(key=lambda item: item[0], reverse=True)
        chosen = surge_duration_candidates[0][1]
        p95_val = float(m_sec.group(1)) * 1000.0 + 500.0 if m_sec else 3500.0
        observations.append(
            {
                "ts": _format_iso_z(inj_dt + timedelta(seconds=120)),
                "metric": str(chosen.get("metric") or ""),
                "labels": dict(chosen.get("where") or {}),
                "values": {"calls": 240, "p95": p95_val},
            }
        )

    return observations


def _derive_failing_calls(
    inc: Mapping[str, Any],
    first_check: Mapping[str, Any],
    cause_services: set[str],
    golden_graph: Mapping[str, Any],
) -> list[tuple[str, str]]:
    if inc.get("failing_calls") is not None:
        return [
            (safe_normalize(str(c)), safe_normalize(str(s)))
            for c, s in inc["failing_calls"]
        ]
    family = str(inc.get("family") or "").lower()
    if family == "unreachable_address":
        return []
    if first_check.get("metric") not in {"traces.span.metrics.calls", "traces.span.metrics.duration"}:
        return []
    start_urn = safe_normalize(str(first_check["node"]))
    calls: list[tuple[str, str]] = []
    for edge in golden_graph.get("service_edges", []):
        if str(edge.get("type", "")) != "CALLS":
            continue
        e_from = safe_normalize(str(edge["from"]))
        e_to = safe_normalize(str(edge["to"]))
        if e_from == start_urn and e_to in cause_services:
            pair = (e_from, e_to)
            if pair not in calls:
                calls.append(pair)
    return calls


def _cause_label(change: Mapping[str, Any], direction_score: float) -> str:
    subject = str(change.get("subject") or "")
    label = subject.rsplit("/", 1)[-1] if "/" in subject else subject
    if direction_score != 1.0:
        return f"{label}#revert"
    return label


def replay_visible_incidents(
    incident_scenarios: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    checks_config: Mapping[str, Any],
    golden_graph: Mapping[str, Any],
    catalog: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Replay the visible incident corpus through checks -> bitemporal walk -> IR-4 ranker (IR-5)."""
    incidents_list = (
        list(incident_scenarios.get("incidents", []))
        if isinstance(incident_scenarios, Mapping)
        else list(incident_scenarios)
    )
    graph = _graph_from_golden(golden_graph)
    flag_readers = _flag_readers_map(golden_graph.get("flag_edges", []))
    impact_adj, caller_adj, outgoing_degree = _build_impact_and_caller_graphs(golden_graph)
    params = parameters().get("detect_resolve", {})
    back_minutes = int(params.get("incident_window", {}).get("before_first_failure_minutes", 60))

    incident_rows: list[dict[str, Any]] = []
    details: list[dict[str, Any]] = []
    coverage_findings: list[dict[str, Any]] = []

    for seq_idx, inc in enumerate(incidents_list):
        inc_id = inc["id"]
        sim = _derive_replay_inputs(
            inc=inc,
            seq_idx=seq_idx,
            checks_config=checks_config,
            golden_graph=golden_graph,
            catalog=catalog,
            flag_readers=flag_readers,
            impact_adj=impact_adj,
            caller_adj=caller_adj,
            outgoing_degree=outgoing_degree,
        )
        eval_results = _eval_checks_against_samples(checks_config, sim["observations"])
        failing_checks = [r for r in eval_results if r["failed"]]

        if not failing_checks:
            incident_rows.append(
                {
                    "id": inc_id,
                    "detected": False,
                    "ranking": [],
                    "minutes_to_detect": None,
                }
            )
            finding = {
                "incident_id": inc_id,
                "detected": False,
                "finding": f"Coverage gap: no registered check failed for {inc_id} ({inc.get('family', 'silent_failure')})",
            }
            coverage_findings.append(finding)
            details.append({"id": inc_id, **finding, "candidates": [], "gaps": [finding["finding"]]})
            continue

        failing_checks.sort(key=lambda r: (_parse_dt(r["at"]), r["check"]))
        first_check = failing_checks[0]
        failure_time = str(first_check["at"])
        failure_dt = _parse_dt(failure_time)
        window_from = _format_iso_z(failure_dt - timedelta(minutes=back_minutes))
        start_urn = first_check["node"]

        walked = walk_incident_window(
            graph=graph,
            start_urn=start_urn,
            window_from=window_from,
            window_to=failure_time,
        )
        failing_nodes = {r["node"] for r in failing_checks}
        failing_calls = _derive_failing_calls(inc, first_check, sim["cause_services"], golden_graph)
        first_failing = find_first_failing(
            start_urn,
            walked["path"],
            walked["nodes"],
            failing_nodes=failing_nodes,
            failing_calls=failing_calls,
        )

        fc_by_node: dict[str, float] = {}
        walked_set = {safe_normalize(n) for n in walked["nodes"]}
        for _client, server in failing_calls:
            s_norm = safe_normalize(server)
            if s_norm in walked_set and s_norm != safe_normalize(start_urn):
                fc_by_node[s_norm] = fc_by_node.get(s_norm, 0.0) + 1.0

        ranked = rank_candidates(
            first_failing=first_failing,
            failure_time=failure_time,
            path_nodes=walked["nodes"],
            changes=sim["changes"],
            failing_calls_by_node=fc_by_node,
            start_urn=start_urn,
            flag_readers=flag_readers,
            path_edges=walked["path"],
        )

        ranking_labels: list[str] = []
        for cand in ranked:
            lbl = _cause_label(cand["change"], cand["terms"]["direction"])
            if lbl not in ranking_labels:
                ranking_labels.append(lbl)

        mtd = round(max(0.0, (failure_dt - sim["injected_at_dt"]).total_seconds() / 60.0), 2)
        incident_rows.append(
            {
                "id": inc_id,
                "detected": True,
                "ranking": ranking_labels,
                "minutes_to_detect": mtd,
            }
        )
        details.append(
            {
                "id": inc_id,
                "detected": True,
                "first_check": first_check["check"],
                "first_failing": first_failing,
                "minutes_to_detect": mtd,
                "candidates": ranked,
                "path": walked["path"],
                "gaps": sorted({g for c in ranked for g in c.get("gaps", [])}),
            }
        )

    detected_count = sum(1 for row in incident_rows if row["detected"])
    return {
        "incidents": incident_rows,
        "details": details,
        "coverage_findings": coverage_findings,
        "summary": {
            "total": len(incident_rows),
            "detected": detected_count,
        },
    }


class RCAService:
    """Facade wrapping WP-42 RCA operations for API and pipeline callers."""

    def __init__(
        self,
        *,
        graph: Any = None,
        timeline: Any = None,
        assertions: Any = None,
        golden_graph: Mapping[str, Any] | None = None,
        checks_config: Mapping[str, Any] | None = None,
        catalog: Mapping[str, Any] | None = None,
    ) -> None:
        self.graph = graph
        self.timeline = timeline
        self.assertions = assertions
        self.golden_graph = golden_graph
        self.checks_config = checks_config
        self.catalog = catalog

    def walk_incident_window(
        self,
        start_urn: str,
        window_from: str,
        window_to: str,
        *,
        graph: Any = None,
        recorded_as_of: str | None = None,
        min_confidence: float = 0.0,
    ) -> dict[str, Any]:
        active_graph = graph or self.graph or _graph_from_golden(self.golden_graph or _load_golden_graph())
        return walk_incident_window(
            active_graph,
            start_urn,
            window_from,
            window_to,
            recorded_as_of=recorded_as_of,
            min_confidence=min_confidence,
        )

    def find_first_failing(self, *args: Any, **kwargs: Any) -> str:
        return find_first_failing(*args, **kwargs)

    def rank_candidates(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return rank_candidates(*args, **kwargs)

    def analyze_incident(
        self,
        incident: Mapping[str, Any] | None,
        start_urn: str,
        window_from: str,
        window_to: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        kwargs.setdefault("timeline", self.timeline)
        kwargs.setdefault("graph", self.graph)
        kwargs.setdefault("assertions", self.assertions)
        kwargs.setdefault("golden_graph", self.golden_graph)
        return analyze_incident(incident, start_urn, window_from, window_to, **kwargs)

    def replay_visible_incidents(
        self,
        incident_scenarios: Mapping[str, Any] | Sequence[Mapping[str, Any]],
        checks_config: Mapping[str, Any] | None = None,
        golden_graph: Mapping[str, Any] | None = None,
        catalog: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return replay_visible_incidents(
            incident_scenarios,
            checks_config or self.checks_config or {},
            golden_graph or self.golden_graph or _load_golden_graph(),
            catalog or self.catalog,
        )
