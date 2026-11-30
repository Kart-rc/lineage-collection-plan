"""Active and latent must-not-flow rule evaluator (WP-34, IA-5, S-XC-07, S-XC-08)."""
from __future__ import annotations

from collections import deque
from fnmatch import fnmatchcase
import re
from typing import Any, Iterable

from lineage.urn import normalize, parse

_COND_RE = re.compile(r"^\s*(flag://[^\s]+)\s*(==|!=)\s*(\S+)\s*$")


def _safe_normalize(urn: str) -> str:
    try:
        return normalize(urn)
    except ValueError:
        return urn


def _matches_pattern(candidate_urn: str, pattern_urn: str) -> bool:
    cand_norm = _safe_normalize(candidate_urn).lower()
    pat_norm = _safe_normalize(pattern_urn).lower()
    if cand_norm == pat_norm:
        return True

    try:
        cand = parse(cand_norm)
        pat = parse(pat_norm)
    except ValueError:
        return fnmatchcase(cand_norm, pat_norm)

    if cand.scheme.lower() != pat.scheme.lower() or cand.authority.lower() != pat.authority.lower():
        return False

    cand_path = cand.path.lower()
    pat_path = pat.path.lower()
    # Dataset matching (supports trailing .* wildcard in path, e.g., astronomy_db.accounting.*)
    if pat_path.endswith(".*"):
        prefix = pat_path[:-1]
        if not (cand_path == pat_path or cand_path.startswith(prefix)):
            return False
    elif "*" in pat_path:
        if not fnmatchcase(cand_path, pat_path):
            return False
    elif cand_path != pat_path:
        return False

    # If pattern specifies no field, any field (or dataset itself) on matching dataset matches.
    if pat.field is None:
        return True
    if cand.field is None:
        return False

    cand_field = cand.field.lower()
    pat_field = pat.field.lower()
    if pat_field.endswith(".*"):
        f_prefix = pat_field[:-1]
        return cand_field == pat_field or cand_field.startswith(f_prefix)
    if "*" in pat_field:
        return fnmatchcase(cand_field, pat_field)
    return cand_field == pat_field


def _eval_condition(
    condition: str | None,
    flags: dict[str, str] | None,
    *,
    edge_state: str | None = None,
    condition_state: str | None = None,
    state_when_false: str | None = None,
) -> tuple[bool, bool]:
    """Return (is_active, is_latent) for an edge."""
    if not condition:
        if edge_state == "latent" or condition_state == "latent":
            return False, True
        return True, False

    m = _COND_RE.match(condition)
    if not m:
        if condition_state == "active":
            return True, False
        return False, True

    flag_urn, op, expected = m.group(1), m.group(2), m.group(3)
    norm_flag = _safe_normalize(flag_urn)
    try:
        short_flag = parse(norm_flag).path
    except ValueError:
        short_flag = norm_flag.rsplit("/", 1)[-1]
    if flags is not None:
        actual = flags.get(norm_flag)
        if actual is None:
            actual = flags.get(flag_urn)
        if actual is None:
            actual = flags.get(short_flag)
        if actual is None:
            # Unset flags default to shipped "off" unless conditionState explicitly says active
            if condition_state == "active":
                return True, False
            actual = "off"
        cond_true = (str(actual) == expected) if op == "==" else (str(actual) != expected)
        if cond_true:
            return True, False
        return False, True

    # No explicit flags provided: inspect conditionState / state_when_condition_false
    if condition_state == "active" or edge_state == "active":
        return True, False
    if state_when_false == "latent" or condition_state == "latent" or edge_state == "latent":
        return False, True
    return False, True


def _normalize_flags(flags: dict[str, str] | None) -> dict[str, str] | None:
    if flags is None:
        return None
    normalized: dict[str, str] = {}
    for k, v in flags.items():
        key_str = str(k)
        val_str = str(v)
        norm_k = _safe_normalize(key_str)
        normalized[key_str] = val_str
        normalized[norm_k] = val_str
        if key_str.startswith("flag://"):
            try:
                short = parse(norm_k).path
            except ValueError:
                short = norm_k.rsplit("/", 1)[-1]
            normalized.setdefault(short, val_str)
    return normalized


def _extract_edges(graph: dict[str, Any] | Iterable[dict[str, Any]], flags: dict[str, str] | None) -> list[dict[str, Any]]:
    raw_edges: list[dict[str, Any]] = []
    if isinstance(graph, dict):
        for group in ("field_edges", "gated_field_edges", "dataset_edges", "service_edges", "edges"):
            items = graph.get(group)
            if isinstance(items, list):
                raw_edges.extend(items)
        if not raw_edges:
            for val in graph.values():
                if hasattr(val, "as_dict"):
                    val = val.as_dict()
                if isinstance(val, dict) and (
                    isinstance(val.get("edge"), dict) or ("from" in val and "to" in val)
                ):
                    raw_edges.append(val)
    else:
        raw_edges.extend(graph)

    normalized: list[dict[str, Any]] = []
    seen_edges: set[tuple[Any, ...]] = set()
    for item in raw_edges:
        if not isinstance(item, dict):
            continue
        edge_obj = item.get("edge") if isinstance(item.get("edge"), dict) and "from" not in item else item
        src = edge_obj.get("from")
        dst = edge_obj.get("to")
        if not isinstance(src, str) or not isinstance(dst, str):
            continue
        condition = item.get("condition") or edge_obj.get("condition")
        edge_state = item.get("state")
        condition_state = item.get("conditionState") or item.get("condition_state")
        state_when_false = item.get("state_when_condition_false")
        is_active, is_latent = _eval_condition(
            condition,
            flags,
            edge_state=edge_state,
            condition_state=condition_state,
            state_when_false=state_when_false,
        )
        norm_src = _safe_normalize(src)
        norm_dst = _safe_normalize(dst)
        edge_type = edge_obj.get("type", "DERIVES")
        masking = bool(edge_obj.get("masking", False))
        dedup_key = (norm_src.lower(), norm_dst.lower(), edge_type, condition, is_active, is_latent, masking)
        if dedup_key in seen_edges:
            continue
        seen_edges.add(dedup_key)
        normalized.append(
            {
                "from": norm_src,
                "to": norm_dst,
                "type": edge_type,
                "masking": masking,
                "condition": condition,
                "active": is_active,
                "latent": is_latent,
                "evidence": item.get("evidence") or {},
            }
        )
    return normalized


def _is_collector_rule(rule_to: str) -> bool:
    norm = _safe_normalize(rule_to)
    return norm.startswith("otel://") and "otel-collector" in norm


def _is_span_attribute_node(urn: str) -> bool:
    return urn.startswith("otel://") and "/span#" in urn


def check_must_not_flow(
    graph: dict[str, Any] | Iterable[dict[str, Any]],
    rules: Iterable[dict[str, Any]],
    *,
    flags: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Evaluate all must_not_flow rules across active and latent (gated) graph edges."""
    rule_list = [dict(r) for r in rules]
    norm_flags = _normalize_flags(flags)
    edges = _extract_edges(graph, norm_flags)

    adj: dict[str, list[dict[str, Any]]] = {}
    node_display: dict[str, str] = {}
    for e in edges:
        f_key = e["from"].lower()
        t_key = e["to"].lower()
        adj.setdefault(f_key, []).append(e)
        node_display.setdefault(f_key, e["from"])
        node_display.setdefault(t_key, e["to"])

    active_violations: list[dict[str, Any]] = []
    latent_paths: list[dict[str, Any]] = []
    collector_redactions: list[dict[str, Any]] = []

    for rule in rule_list:
        rule_from = _safe_normalize(str(rule["from"]))
        rule_to = _safe_normalize(str(rule["to"]))
        why = str(rule.get("why") or "")
        start_nodes = sorted(k for k, disp in node_display.items() if _matches_pattern(disp, rule_from))

        # 1. Active-only BFS
        q_active: deque[tuple[str, list[dict[str, Any]]]] = deque((s, []) for s in start_nodes)
        visited_active: set[str] = set(start_nodes)
        while q_active:
            curr, path = q_active.popleft()
            if path and _matches_pattern(node_display.get(curr, curr), rule_to):
                active_violations.append(
                    {
                        "rule": rule,
                        "from": path[0]["from"],
                        "to": path[-1]["to"],
                        "path": path,
                        "why": why,
                    }
                )
            for edge in adj.get(curr, ()):
                if not edge["active"]:
                    continue
                nxt = edge["to"].lower()
                if nxt not in visited_active:
                    visited_active.add(nxt)
                    q_active.append((nxt, [*path, edge]))

        # 2. Latent + active BFS (to catch latent gated flows before activation)
        q_all: deque[tuple[str, list[dict[str, Any]], bool]] = deque((s, [], False) for s in start_nodes)
        best_seen: dict[str, bool] = {s: False for s in start_nodes}
        collector_rule = _is_collector_rule(rule_to)

        while q_all:
            curr, path, has_latent = q_all.popleft()
            curr_disp = node_display.get(curr, curr)
            if path and has_latent:
                conditions = sorted({e["condition"] for e in path if e.get("condition")})
                if _matches_pattern(curr_disp, rule_to):
                    latent_paths.append(
                        {
                            "rule": rule,
                            "from": path[0]["from"],
                            "to": path[-1]["to"],
                            "target": rule_to,
                            "conditions": conditions,
                            "condition": conditions[0] if conditions else None,
                            "state": "latent",
                            "stopped_by_collector": False,
                            "path": path,
                            "why": why,
                        }
                    )
                elif collector_rule and _is_span_attribute_node(curr_disp):
                    # Check whether collector deletes/masks this span attribute before exporting to rule_to
                    outgoing_to_target = [
                        e for e in adj.get(curr, ()) if _matches_pattern(e["to"], rule_to)
                    ]
                    if not outgoing_to_target:
                        redaction_note = why or "collector deletes attribute before export (otelcol-config.yml:222)"
                        entry = {
                            "rule": rule,
                            "from": path[0]["from"],
                            "to": path[-1]["to"],
                            "target": rule_to,
                            "conditions": conditions,
                            "condition": conditions[0] if conditions else None,
                            "state": "latent",
                            "stopped_by_collector": True,
                            "collector_redaction": redaction_note,
                            "path": path,
                            "why": redaction_note,
                        }
                        latent_paths.append(entry)
                        collector_redactions.append(
                            {
                                "rule_from": rule_from,
                                "rule_to": rule_to,
                                "span_attribute": curr_disp,
                                "reason": redaction_note,
                                "conditions": conditions,
                            }
                        )

            for edge in adj.get(curr, ()):
                if not (edge["active"] or edge["latent"]):
                    continue
                nxt = edge["to"].lower()
                nxt_has_latent = has_latent or edge["latent"]
                prev = best_seen.get(nxt)
                # Explore if unvisited or if we found a latent path where previously only active was seen
                if prev is None or (nxt_has_latent and not prev):
                    best_seen[nxt] = nxt_has_latent
                    q_all.append((nxt, [*path, edge], nxt_has_latent))

        # Also record collector redaction summary when flag is ON and span attr stops at collector
        if collector_rule and not any(r["rule_to"] == rule_to and r["rule_from"] == rule_from for r in collector_redactions):
            for s in start_nodes:
                for edge in adj.get(s, ()):
                    if edge["active"] and _is_span_attribute_node(edge["to"]):
                        outgoing_to_target = [
                            e for e in adj.get(edge["to"].lower(), ()) if _matches_pattern(e["to"], rule_to)
                        ]
                        if not outgoing_to_target:
                            collector_redactions.append(
                                {
                                    "rule_from": rule_from,
                                    "rule_to": rule_to,
                                    "span_attribute": edge["to"],
                                    "reason": why or "collector deletes/hashes attribute before export",
                                    "conditions": [edge["condition"]] if edge.get("condition") else [],
                                }
                            )

    return {
        "passed": len(active_violations) == 0,
        "rules_checked": len(rule_list),
        "active_violations": active_violations,
        "latent_paths": latent_paths,
        "collector_redactions": collector_redactions,
    }


evaluate_must_not_flow = check_must_not_flow
