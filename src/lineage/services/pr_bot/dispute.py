"""Per-row 'this is wrong' dispute handling and owner reconciliation queueing (WP-33, IA-7)."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import uuid

from lineage.catalog import CRITICALITY_TIERS, Catalog
from lineage.merge import MergeEngine
from lineage.reconcile import Reconciler
from lineage.urn import normalize, parse


class _DictCatalogAdapter:
    """Lightweight Catalog-compatible lookup for minimal synthetic catalog dicts."""

    def __init__(self, document: dict[str, Any]) -> None:
        self.document = document
        self.nodes: dict[str, dict[str, Any]] = {}
        for name, row in (document.get("services") or {}).items():
            tier = CRITICALITY_TIERS.get(row.get("criticality", ""), row.get("tier", 3))
            self.nodes[normalize(f"svc://otel-demo/{name}")] = {"owner": row["owner"], "tier": tier}
        for group in ("datasets", "flags"):
            for urn, row in (document.get(group) or {}).items():
                self.nodes[normalize(urn)] = {"owner": row["owner"], "tier": row.get("tier", 3)}

    def attributes(self, urn: str) -> dict[str, Any]:
        norm = normalize(urn)
        parsed = parse(norm)
        row = self.nodes.get(parsed.dataset)
        if row is None and parsed.scheme in {"svc", "api", "otel", "logs"}:
            service = parsed.name.split("/", 1)[0]
            row = self.nodes.get(f"svc://{parsed.authority}/{service}")
        if row is None:
            raise KeyError(f"No catalog ownership for {urn}")
        return {**row, "personal": False}

    def owner_for(self, urn: str) -> str:
        return self.attributes(urn)["owner"]


def _coerce_catalog(catalog: Catalog | dict[str, Any] | None) -> Any:
    if catalog is None:
        return Catalog()
    if isinstance(catalog, Catalog):
        return catalog
    if isinstance(catalog, dict):
        try:
            return Catalog(document=catalog)
        except (ValueError, KeyError, TypeError):
            return _DictCatalogAdapter(catalog)
    return catalog


def _parse_edge_key(edge_key: str) -> tuple[str, str, str]:
    parts = [p.strip() for p in edge_key.split("|")]
    if len(parts) != 3 or not all(parts):
        raise ValueError(f"Expected '<from URN> | <TYPE> | <to URN>' edge key, got: {edge_key!r}")
    return normalize(parts[0]), parts[1].upper(), normalize(parts[2])


def _resolve_owner_node(cat: Any, from_urn: str, to_urn: str) -> str:
    for candidate in (to_urn, from_urn):
        try:
            cat.attributes(candidate)
            return candidate
        except KeyError:
            continue
    return to_urn


def handle_dispute(
    *,
    edge_key: str,
    comment: str,
    actor: str,
    catalog: Catalog | dict[str, Any] | None = None,
    reconciler: Reconciler | None = None,
    engine: MergeEngine | None = None,
    day: str | None = None,
    at: str | None = None,
    state_path: Path | str | None = None,
    action: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Handle a 'this is wrong' dispute on a report row (IA-7).

    Drops the edge state to candidate (disputed, confidence < 0.60) and queues a
    'disagreeing' reconciliation item to the responsible downstream reader owner.
    """
    _ = kwargs
    text = (comment or "").strip()
    if "this is wrong" not in text.lower() and action != "dispute":
        raise ValueError("Dispute requires comment containing 'this is wrong' or action='dispute'")

    from_urn, edge_type, to_urn = _parse_edge_key(edge_key)
    norm_edge_key = f"{from_urn} | {edge_type} | {to_urn}"
    cat = _coerce_catalog(catalog)
    responsible_urn = _resolve_owner_node(cat, from_urn, to_urn)

    at_ts = at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    day_str = day or at_ts[:10]
    action_id = f"dispute:{uuid.uuid4().hex[:12]}"

    engine_recorded = False
    if engine is not None:
        snap = engine.snapshot(at_ts)
        for eid, estate in snap.items():
            if (
                estate.edge_key == norm_edge_key
                or (
                    normalize(estate.from_urn) == from_urn
                    and estate.type == edge_type
                    and normalize(estate.to_urn) == to_urn
                )
            ):
                engine.owner_action(eid, "dispute", action_id, at_ts)
                engine_recorded = True
                break

    rec = reconciler if reconciler is not None else Reconciler(cat, state_path=state_path)
    edge_dict = {"from": from_urn, "type": edge_type, "to": to_urn}
    try:
        queue_item = rec.queue(edge_dict, day_str, "disagreeing", owner_node=responsible_urn)
    except KeyError:
        owner = "unowned"
        queue_item = {
            "day": day_str,
            "from": from_urn,
            "type": edge_type,
            "to": to_urn,
            "owner": owner,
            "reasons": ["disagreeing"],
        }

    return {
        "edge_key": norm_edge_key,
        "state": "disputed",
        "effective_state": "candidate",
        "confidence": 0.50,
        "owner": queue_item["owner"],
        "owner_node": responsible_urn,
        "queue_item": queue_item,
        "actor": actor,
        "action_id": action_id,
        "comment": text,
        "engine_recorded": engine_recorded,
    }


submit_feedback = handle_dispute
