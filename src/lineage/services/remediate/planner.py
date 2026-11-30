"""Blast radius computation and topological remediation planning (WP-43, IR-6, IR-7)."""
from __future__ import annotations

from collections import defaultdict, deque
from datetime import datetime, timezone
import heapq
import json
from pathlib import Path
import re
from typing import Any, Iterable, Mapping, Sequence

import yaml

from lineage.catalog import Catalog
from lineage.config import repository_root
from lineage.urn import normalize, parse


def _parse_dt(value: str) -> datetime:
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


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


def _urn_matches(pattern_or_urn: str, target_urn: str) -> bool:
    pat = _safe_normalize(pattern_or_urn)
    tgt = _safe_normalize(target_urn)
    if pat == tgt:
        return True
    if "*" in pat:
        regex = re.compile(re.escape(pat).replace(r"\*", ".*"))
        if regex.fullmatch(tgt) is not None:
            return True
        if "#" not in pat and regex.fullmatch(_dataset_urn(tgt)) is not None:
            return True
    if "*" in tgt:
        regex = re.compile(re.escape(tgt).replace(r"\*", ".*"))
        if regex.fullmatch(pat) is not None:
            return True
        if "#" not in tgt and regex.fullmatch(_dataset_urn(pat)) is not None:
            return True
    return False


def _normalize_dataset_urn(name: str) -> str:
    raw = str(name).strip()
    if "://" not in raw:
        if raw.startswith("astronomy_db."):
            raw = f"postgres://astronomy-db/{raw}"
        else:
            raw = f"postgres://astronomy-db/astronomy_db.{raw}"
    return _safe_normalize(raw)


def _load_catalog_dict(catalog: Any) -> dict[str, Any]:
    if catalog is None:
        path = repository_root() / "fixtures/otel-demo-3.1.0/catalog.yaml"
        return yaml.safe_load(path.read_text(encoding="utf-8"))
    if isinstance(catalog, Catalog):
        return dict(catalog.document)
    if isinstance(catalog, Mapping):
        return dict(catalog)
    if isinstance(catalog, (str, Path)):
        return yaml.safe_load(Path(catalog).read_text(encoding="utf-8"))
    return {}


def _resolve_owner(urn: str, catalog: Any) -> str:
    norm = _safe_normalize(urn)
    if isinstance(catalog, Catalog):
        try:
            return catalog.owner_for(norm)
        except KeyError:
            pass

    doc = _load_catalog_dict(catalog)
    try:
        parsed = parse(norm)
        ds = parsed.dataset
        scheme = parsed.scheme
        name = parsed.name
    except ValueError:
        ds = norm.split("#", 1)[0]
        scheme = norm.split("://", 1)[0] if "://" in norm else ""
        name = norm.split("/", 3)[-1] if "/" in norm else norm

    # 1. Exact or dataset match in datasets / flags
    for group in ("datasets", "flags"):
        entries = doc.get(group, {})
        for k, row in entries.items():
            if _safe_normalize(k) in (norm, ds):
                owner = row.get("owner")
                if owner:
                    return str(owner)
        # Try flag read_by fallback
        if group == "flags":
            for k, row in entries.items():
                if _safe_normalize(k) in (norm, ds) and row.get("read_by"):
                    svc = row["read_by"][0]
                    svc_row = doc.get("services", {}).get(svc, {})
                    if svc_row.get("owner"):
                        return str(svc_row["owner"])

    # 2. Service lookup for svc://, api://, otel://, logs://
    services = doc.get("services", {})
    if scheme in {"svc", "api", "otel", "logs"} and name:
        svc_name = name.split("/", 1)[0]
        if svc_name in services and services[svc_name].get("owner"):
            return str(services[svc_name]["owner"])

    # 3. Catalog instance fallback
    try:
        return Catalog().owner_for(norm)
    except KeyError:
        return "team-platform"


def _stage_rank(urn: str) -> int:
    norm = _safe_normalize(urn)
    if norm.startswith("flag://"):
        return 0
    if norm.startswith("svc://"):
        return 1
    if norm.startswith(("api://", "otel://", "logs://")):
        return 2
    if norm.startswith("kafka://"):
        return 3
    if norm.startswith("postgres://") and "analytics_staging." in norm:
        return 5
    if norm.startswith("postgres://") and "analytics_marts." in norm:
        return 6
    if norm.startswith("postgres://") or norm.startswith("valkey://"):
        return 4
    if norm.startswith("bi://"):
        return 7
    return 8


def _action_for_target(urn: str, *, is_cause: bool, impact: str | None = None) -> str:
    norm = _safe_normalize(urn)
    if is_cause:
        if norm.startswith("flag://"):
            return "revert_flag"
        if norm.startswith("postgres://"):
            return "release_lock_and_verify_table"
        if norm.startswith("kafka://"):
            return "verify_topic_schema_and_compatibility"
        if norm.startswith("svc://"):
            return "recover_or_rollback_service"
        if norm.startswith("api://"):
            return "update_api_contract_and_clients"
        return "remediate_cause"
    if norm.startswith("bi://"):
        return "refresh_dashboard"
    if norm.startswith("postgres://") and ("analytics_staging." in norm or "analytics_marts." in norm):
        return "rerun_dbt_model"
    if norm.startswith("postgres://"):
        return "catch_up_or_backfill_table"
    if norm.startswith("svc://"):
        return "verify_or_regenerate_service"
    if norm.startswith("kafka://"):
        return "drain_or_verify_topic"
    return "verify_value_impact" if impact == "value" else "verify_downstream"


def compute_blast_radius(
    failure_time: str,
    runs: Sequence[Mapping[str, Any]],
    downstream_datasets: Sequence[Any] | None = None,
    *,
    catalog: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Split downstream assets into affected vs not_yet_affected using post-failure runs (IR-6)."""
    _ = catalog
    failure_dt = _parse_dt(failure_time)
    affected: set[str] = set()
    all_seen: set[str] = set()

    for run in runs:
        ended_raw = run.get("ended") or run.get("started")
        started_raw = run.get("started") or ended_raw
        is_affected = False
        if ended_raw and _parse_dt(str(ended_raw)) > failure_dt:
            is_affected = True
        elif started_raw and _parse_dt(str(started_raw)) > failure_dt:
            is_affected = True

        for out in run.get("outputs", []):
            urn = _normalize_dataset_urn(str(out))
            all_seen.add(urn)
            if is_affected:
                affected.add(urn)

    for item in downstream_datasets or ():
        if isinstance(item, Mapping):
            target = item.get("target")
            raw = target.get("urn") if isinstance(target, Mapping) else (item.get("urn") or target)
        else:
            raw = item
        if raw:
            all_seen.add(_normalize_dataset_urn(str(raw)))

    not_yet_affected = all_seen - affected
    return {
        "failure_time": failure_time,
        "affected": sorted(affected),
        "not_yet_affected": sorted(not_yet_affected),
    }


def _extract_downstream_items(downstream: Sequence[Any] | None) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for entry in downstream or ():
        if isinstance(entry, str):
            items.append({"urn": _normalize_dataset_urn(entry), "hop": None, "owner": None, "impact": None})
        elif isinstance(entry, Mapping):
            target = entry.get("target")
            if isinstance(target, Mapping):
                urn = target.get("urn")
                owner = target.get("owner")
            else:
                urn = entry.get("urn") or target
                owner = entry.get("owner")
            if urn:
                items.append(
                    {
                        "urn": _normalize_dataset_urn(str(urn)),
                        "hop": entry.get("hop"),
                        "owner": owner,
                        "impact": entry.get("impact"),
                    }
                )
    return items


def _load_default_graph() -> dict[str, Any]:
    root = repository_root()
    gg_path = root / "fixtures/otel-demo-3.1.0/golden-graph.json"
    dbt_path = root / "fixtures/otel-demo-3.1.0/dbt/golden-dbt.json"
    merged: dict[str, list[Any]] = {
        "service_edges": [],
        "dataset_edges": [],
        "field_edges": [],
        "gated_field_edges": [],
        "flag_edges": [],
    }
    if gg_path.is_file():
        gg = json.loads(gg_path.read_text(encoding="utf-8"))
        for key in merged:
            merged[key].extend(gg.get(key, []))
    if dbt_path.is_file():
        dbt = json.loads(dbt_path.read_text(encoding="utf-8"))
        for key in merged:
            merged[key].extend(dbt.get(key, []))
    return merged


def _build_impact_graph(
    graph: Mapping[str, Any],
    seed_nodes: Iterable[str],
) -> tuple[dict[str, set[str]], dict[str, list[str]]]:
    """Build directed downstream impact adjacency and flag->reader service map."""
    raw_edges: list[tuple[str, str]] = []
    flag_readers: dict[str, list[str]] = defaultdict(list)
    concrete_nodes: set[str] = {
        _dataset_urn(str(n)) for n in seed_nodes if n and "*" not in str(n)
    }

    def _note_node(u: str) -> str:
        norm = _safe_normalize(u)
        ds = _dataset_urn(norm)
        if "*" not in ds:
            concrete_nodes.add(ds)
        return ds

    for edge in graph.get("flag_edges", []):
        f_urn = _safe_normalize(str(edge["from"]))
        t_urn = _safe_normalize(str(edge["to"]))
        raw_edges.append((f_urn, t_urn))
        _note_node(f_urn)
        _note_node(t_urn)
        if t_urn not in flag_readers[f_urn]:
            flag_readers[f_urn].append(t_urn)

    for edge in graph.get("service_edges", []):
        e_from = _note_node(str(edge["from"]))
        e_to = _note_node(str(edge["to"]))
        e_type = str(edge.get("type", "CALLS"))
        if e_type in {"CALLS", "READS"}:
            raw_edges.append((e_to, e_from))
        elif e_type in {"PRODUCES", "CONSUMES", "WRITES"}:
            raw_edges.append((e_from, e_to))
        elif e_type == "READS_WRITES":
            raw_edges.append((e_from, e_to))
            raw_edges.append((e_to, e_from))

    for edge in graph.get("field_edges", []):
        e_from = _note_node(str(edge["from"]))
        e_to = _note_node(str(edge["to"]))
        if e_from != e_to:
            raw_edges.append((e_from, e_to))

    for edge in graph.get("gated_field_edges", []):
        cond_state = edge.get("conditionState") or edge.get("condition_state")
        if cond_state is None and edge.get("condition"):
            cond_state = edge.get("state_when_condition_false")
        if cond_state == "latent":
            continue
        e_from = _note_node(str(edge["from"]))
        e_to = _note_node(str(edge["to"]))
        if e_from != e_to:
            raw_edges.append((e_from, e_to))

    for edge in graph.get("dataset_edges", []):
        e_from = _note_node(str(edge["from"]))
        e_to = _note_node(str(edge["to"]))
        if e_from != e_to:
            raw_edges.append((e_from, e_to))

    adj: dict[str, set[str]] = defaultdict(set)
    for src, dst in raw_edges:
        srcs = [c for c in concrete_nodes if _urn_matches(src, c)] if "*" in src else [src]
        dsts = [c for c in concrete_nodes if _urn_matches(dst, c)] if "*" in dst else [dst]
        if "*" in dst:
            dsts.append(dst)
        for s in srcs:
            for d in dsts:
                if s != d:
                    adj[s].add(d)
    return adj, flag_readers


def _bfs_impact(
    start_nodes: Iterable[str],
    adj: Mapping[str, set[str]],
) -> tuple[dict[str, int], dict[str, set[str]]]:
    dist: dict[str, int] = {}
    preds: dict[str, set[str]] = defaultdict(set)
    queue: deque[str] = deque()
    for node in sorted(set(start_nodes)):
        if node and node not in dist:
            dist[node] = 0
            queue.append(node)
    while queue:
        cur = queue.popleft()
        cur_d = dist[cur]
        for nxt in sorted(adj.get(cur, ())):
            if nxt not in dist:
                dist[nxt] = cur_d + 1
                preds[nxt].add(cur)
                queue.append(nxt)
            elif dist[nxt] == cur_d + 1:
                preds[nxt].add(cur)
    return dist, preds


def _reachable_set(start: str, adj: Mapping[str, set[str]]) -> set[str]:
    seen: set[str] = set()
    queue: deque[str] = deque([start])
    while queue:
        cur = queue.popleft()
        for nxt in adj.get(cur, ()):
            if nxt not in seen:
                seen.add(nxt)
                queue.append(nxt)
    return seen


def build_remediation_plan(
    cause_urn: str,
    downstream: Sequence[Any] | None = None,
    catalog: Any = None,
    *,
    graph: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a topological remediation plan with an owner per step (IR-7, S-IR-06)."""
    cause_norm = _safe_normalize(cause_urn)
    doc = _load_catalog_dict(catalog)
    ds_items = _extract_downstream_items(downstream)
    graph_doc = dict(graph) if graph is not None else _load_default_graph()

    seed_nodes: set[str] = {cause_norm, _dataset_urn(cause_norm)}
    for item in ds_items:
        seed_nodes.add(item["urn"])
        seed_nodes.add(_dataset_urn(item["urn"]))
    for ds_key in doc.get("datasets", {}):
        seed_nodes.add(_safe_normalize(str(ds_key)))

    impact_adj, flag_readers = _build_impact_graph(graph_doc, seed_nodes)

    root_readers: list[str] = []
    if cause_norm.startswith("flag://"):
        for k, row in doc.get("flags", {}).items():
            if _safe_normalize(k) == cause_norm:
                for svc in row.get("read_by", []):
                    svc_urn = _safe_normalize(f"svc://otel-demo/{svc}")
                    if svc_urn not in root_readers:
                        root_readers.append(svc_urn)
        for svc_urn in flag_readers.get(cause_norm, []):
            if svc_urn not in root_readers:
                root_readers.append(svc_urn)
    root_svc = root_readers[0] if len(root_readers) == 1 else None

    root_step: dict[str, Any] = {
        "step": 1,
        "hop": 0,
        "target": cause_norm,
        "action": _action_for_target(cause_norm, is_cause=True),
        "owner": _resolve_owner(cause_norm, catalog),
        "description": f"Remediate root cause {cause_norm}",
    }
    if root_svc:
        root_step["service"] = root_svc
    steps: list[dict[str, Any]] = [root_step]

    # When downstream is empty for a dataset/flag cause (e.g. I3 catalog.products),
    # include only its immediate consumer/producer verification step(s) from catalog/graph.
    if not ds_items:
        ds_key = _dataset_urn(cause_norm)
        for k, row in doc.get("datasets", {}).items():
            if _safe_normalize(k) == ds_key and row.get("producer"):
                prod = str(row["producer"])
                if not prod.startswith("dbt ") and " " not in prod:
                    prod_urn = _safe_normalize(f"svc://otel-demo/{prod}")
                    ds_items.append({"urn": prod_urn, "hop": 1, "owner": _resolve_owner(prod_urn, catalog), "impact": None})
        for svc_urn in root_readers:
            ds_items.append({"urn": svc_urn, "hop": 1, "owner": _resolve_owner(svc_urn, catalog), "impact": None})
        dist_from_cause: dict[str, int] = {it["urn"]: 1 for it in ds_items}
    else:
        starts = {cause_norm, _dataset_urn(cause_norm)}
        dist_from_cause, _preds = _bfs_impact(starts, impact_adj)

        # Include intermediate svc:// nodes reachable from cause_norm that can reach
        # at least one caller-supplied downstream target (even when field edges provide
        # a shorter dataset hop around a writer service such as accounting).
        explicit_urns = {it["urn"] for it in ds_items}
        explicit_ds = {_dataset_urn(u) for u in explicit_urns}
        for node in sorted(dist_from_cause):
            if (
                node.startswith("svc://")
                and node != cause_norm
                and node not in explicit_urns
                and node not in explicit_ds
                and node != root_svc
                and (_reachable_set(node, impact_adj) & explicit_ds)
            ):
                ds_items.append({"urn": node, "hop": None, "owner": None, "impact": None})

    dedup: dict[str, dict[str, Any]] = {}
    for item in ds_items:
        urn = item["urn"]
        if urn == cause_norm:
            continue
        caller_hop = int(item["hop"]) if item["hop"] is not None else None
        existing = dedup.get(urn)
        if existing is None:
            dedup[urn] = {
                "urn": urn,
                "caller_hop": caller_hop,
                "owner": item["owner"] or _resolve_owner(urn, catalog),
                "impact": item["impact"],
            }
        else:
            if caller_hop is not None and (existing["caller_hop"] is None or caller_hop < existing["caller_hop"]):
                existing["caller_hop"] = caller_hop
            if item["owner"] and not existing["owner"]:
                existing["owner"] = item["owner"]
            if item["impact"] and not existing["impact"]:
                existing["impact"] = item["impact"]

    included = sorted(dedup)
    reach_cache: dict[str, set[str]] = {
        _dataset_urn(u): _reachable_set(_dataset_urn(u), impact_adj) for u in included
    }
    induced_adj: dict[str, set[str]] = defaultdict(set)
    induced_preds: dict[str, set[str]] = defaultdict(set)
    in_degree: dict[str, int] = {u: 0 for u in included}
    for u in included:
        u_ds = _dataset_urn(u)
        for v in included:
            if u == v:
                continue
            v_ds = _dataset_urn(v)
            if u_ds != v_ds and v_ds in reach_cache[u_ds] and u_ds not in reach_cache[v_ds]:
                induced_adj[u].add(v)
                induced_preds[v].add(u)
                in_degree[v] += 1

    def _priority_key(u: str) -> tuple[int, int, str]:
        ch = dedup[u]["caller_hop"]
        rank_or_dist = ch if ch is not None else dist_from_cause.get(_dataset_urn(u), _stage_rank(u) + 100)
        return (rank_or_dist, _stage_rank(u), u)

    heap: list[tuple[tuple[int, int, str], str]] = [
        (_priority_key(u), u) for u in included if in_degree[u] == 0
    ]
    heapq.heapify(heap)
    ordered_urns: list[str] = []
    visited_kahn: set[str] = set()

    while len(ordered_urns) < len(included):
        if not heap:
            remaining = min((u for u in included if u not in visited_kahn), key=_priority_key)
            heapq.heappush(heap, (_priority_key(remaining), remaining))
        _, u = heapq.heappop(heap)
        if u in visited_kahn:
            continue
        visited_kahn.add(u)
        ordered_urns.append(u)
        for v in sorted(induced_adj.get(u, ())):
            in_degree[v] -= 1
            if in_degree[v] <= 0 and v not in visited_kahn:
                heapq.heappush(heap, (_priority_key(v), v))

    hop_map: dict[str, int] = {}
    for urn in ordered_urns:
        item = dedup[urn]
        pred_hop = max((hop_map[p] + 1 for p in induced_preds.get(urn, ()) if p in hop_map), default=1)
        if item["caller_hop"] is not None:
            step_hop = max(int(item["caller_hop"]), pred_hop)
        else:
            step_hop = pred_hop
        hop_map[urn] = step_hop
        steps.append(
            {
                "step": len(steps) + 1,
                "hop": step_hop,
                "target": urn,
                "action": _action_for_target(urn, is_cause=False, impact=item["impact"]),
                "owner": item["owner"],
                "description": f"Remediate/verify downstream {urn}",
            }
        )

    return {"cause_urn": cause_norm, "steps": steps}
