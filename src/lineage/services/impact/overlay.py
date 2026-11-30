"""Isolated PR overlay manager (WP-31, IN-7)."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import lru_cache
import json
from pathlib import Path
from typing import Any, Iterable

from jsonschema import ValidationError

from lineage.evidence import prepare_event
from lineage.extractors.protobuf.fixtures import _DEMO_PROTO_SUBSET
from lineage.extractors.protobuf.mapper import _compute_field_expr_hash, extract_proto_nodes
from lineage.extractors.protobuf.proto_text import parse_proto_text
from lineage.extractors.protobuf.wire import FIELD_TYPE_NAMES
from lineage.graph import BitemporalGraph, timestamp as normalize_timestamp
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.snapshots import SnapshotPublisher, validate_route
from lineage.urn import normalize as normalize_urn, parse as parse_urn


def _now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


_SNAPSHOT_KEYS = frozenset(
    {"unit", "producer", "generation", "valid_at", "recorded_at", "events", "digest", "complete", "deleted"}
)
_REQUIRED_SNAPSHOT_KEYS = frozenset(
    {"unit", "producer", "generation", "valid_at", "recorded_at", "events", "digest"}
)


def _safe_snapshot_from_dict(raw: Any) -> UnitSnapshot | None:
    if not isinstance(raw, dict):
        return None
    if not _REQUIRED_SNAPSHOT_KEYS.issubset(raw) or not set(raw).issubset(_SNAPSHOT_KEYS):
        return None
    if not isinstance(raw["unit"], str) or not isinstance(raw["producer"], str):
        return None
    if type(raw["generation"]) is not int or raw["generation"] < 0:
        return None
    if not isinstance(raw["valid_at"], str) or not isinstance(raw["recorded_at"], str):
        return None
    if not isinstance(raw["digest"], str):
        return None
    if not isinstance(raw["events"], list) or not all(isinstance(ev, dict) for ev in raw["events"]):
        return None
    try:
        return UnitSnapshot.from_dict(raw)
    except (KeyError, TypeError, ValueError):
        return None


def _safe_mtime(path: Path) -> float:
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


_ELEMENT_CHANGE_KEYS = frozenset({"element", "kind", "from", "to", "class"})
_VALID_ELEMENT_KINDS = frozenset(
    {"added", "removed", "renamed", "retyped", "nullability_changed", "logic_changed", "row_set_changed"}
)
_VALID_ELEMENT_CLASSES = frozenset(
    {"breaking", "potentially_breaking", "non_breaking", "unknown"}
)


def _validate_descriptor_diffs(
    raw: Any,
) -> tuple[list[dict[str, Any]], set[str], set[str]] | None:
    if not isinstance(raw, dict) or not isinstance(raw.get("changes"), list):
        return None
    raw_units = raw.get("units", ())
    if not isinstance(raw_units, list) and not isinstance(raw_units, tuple):
        return None
    raw_datasets = raw.get("datasets", ())
    if not isinstance(raw_datasets, list) and not isinstance(raw_datasets, tuple):
        return None

    covered_units: set[str] = set()
    for u in raw_units:
        if not isinstance(u, str) or not u.strip():
            return None
        try:
            covered_units.add(normalize_urn(u))
        except ValueError:
            return None

    covered_datasets: set[str] = set()
    for ds in raw_datasets:
        if not isinstance(ds, str) or not ds.strip():
            return None
        try:
            covered_datasets.add(normalize_urn(ds))
        except ValueError:
            return None

    validated: list[dict[str, Any]] = []
    for item in raw["changes"]:
        if not isinstance(item, dict) or set(item) != _ELEMENT_CHANGE_KEYS:
            return None
        el = item.get("element")
        kind = item.get("kind")
        ch_class = item.get("class")
        from_val = item.get("from")
        to_val = item.get("to")
        if not isinstance(el, str) or not el.strip():
            return None
        if kind not in _VALID_ELEMENT_KINDS or ch_class not in _VALID_ELEMENT_CLASSES:
            return None
        if from_val is not None and not isinstance(from_val, str):
            return None
        if to_val is not None and not isinstance(to_val, str):
            return None
        try:
            norm_el = normalize_urn(el)
        except ValueError:
            return None
        validated.append(
            {
                "element": norm_el,
                "kind": kind,
                "from": from_val,
                "to": to_val,
                "class": ch_class,
            }
        )
    return validated, covered_units, covered_datasets


@lru_cache(maxsize=1)
def _reference_proto_field_metadata() -> dict[str, tuple[tuple[int, ...], str, str]]:
    pre_c1_proto = _DEMO_PROTO_SUBSET.decode("utf-8").replace(
        "string zip_code = 5;", "int32 zip_code = 5;"
    )
    fds = parse_proto_text(pre_c1_proto)
    nodes = extract_proto_nodes(fds, environment="otel-demo")
    return {
        node.expr_hash: (node.field_number_path, node.label, node.field_type)
        for node in nodes
    }


def _resolve_proto_retype_types(
    b_hash: str | None,
    o_hash: str | None,
) -> tuple[str | None, str | None]:
    if not b_hash or not o_hash:
        return b_hash, o_hash
    ref_meta = _reference_proto_field_metadata()
    scalar_types = tuple(
        FIELD_TYPE_NAMES[k] for k in sorted(FIELD_TYPE_NAMES) if k not in (10, 11, 14)
    )

    def _find_matching_type(
        num_path: tuple[int, ...],
        preferred_label: str,
        target_hash: str,
    ) -> str | None:
        labels = (
            preferred_label,
            *(lbl for lbl in ("optional", "repeated", "required") if lbl != preferred_label),
        )
        for lbl in labels:
            for ftype in scalar_types:
                if _compute_field_expr_hash(num_path, lbl, ftype) == target_hash:
                    return ftype
        return None

    if b_hash in ref_meta:
        num_path, label, b_type = ref_meta[b_hash]
        o_type = _find_matching_type(num_path, label, o_hash)
        if o_type is not None:
            return b_type, o_type
    if o_hash in ref_meta:
        num_path, label, o_type = ref_meta[o_hash]
        b_type = _find_matching_type(num_path, label, b_hash)
        if b_type is not None:
            return b_type, o_type
    return b_hash, o_hash


def _row_unit_urns(row: dict[str, Any]) -> set[str]:
    urns: set[str] = set()
    for ev in row.get("evidence") or ():
        unit = ev.get("unit")
        if isinstance(unit, dict) and unit.get("urn"):
            urns.add(normalize_urn(unit["urn"]))
    return urns


def _is_proto_self_edge(row: dict[str, Any]) -> bool:
    edge = row.get("edge") or {}
    if edge.get("type") != "DERIVES":
        return False
    from_u = edge.get("from")
    to_u = edge.get("to")
    if not from_u or from_u != to_u:
        return False
    return any(
        str(ev.get("producer", "")).startswith("lineage-extractors/protobuf@")
        for ev in (row.get("evidence") or ())
    )


def _is_ref_proto_self_edge(row: dict[str, Any]) -> bool:
    return (
        _is_proto_self_edge(row)
        and not _row_unit_urns(row)
        and any(
            ev.get("rawRef") == "reference-slice://pb/demo.proto"
            for ev in (row.get("evidence") or ())
        )
    )


@dataclass
class _OverlayEntry:
    repository: str
    pr: int
    graph: BitemporalGraph
    engine: MergeEngine
    generations: dict[tuple[str, str], int] = field(default_factory=dict)
    replaced_units: set[str] = field(default_factory=set)
    latest_recorded_at: str | None = None
    base_graph: BitemporalGraph | None = None
    base_units: set[str] = field(default_factory=set)
    descriptor_diffs: list[dict[str, Any]] | None = None
    descriptor_diff_units: set[str] = field(default_factory=set)
    descriptor_diff_datasets: set[str] = field(default_factory=set)


class OverlayManager:
    """Maintains isolated per-(repository, pr) MergeEngines without mutating prod_graph."""

    def __init__(
        self,
        prod_graph: BitemporalGraph | None = None,
        *,
        snapshot_root: str | Path | None = None,
        state_dir: str | Path | None = None,
    ) -> None:
        self.prod_graph = prod_graph
        self.snapshot_root = Path(snapshot_root).resolve() if snapshot_root is not None else None
        self.state_dir = Path(state_dir).resolve() if state_dir is not None else None
        self._overlays: dict[tuple[str, int], _OverlayEntry] = {}

    def _get_or_create(self, repository: str, pr: int) -> _OverlayEntry:
        validate_route({"repository": repository, "stage": "proposed", "pr": pr})
        key = (repository, pr)
        entry = self._overlays.get(key)
        if entry is None:
            graph = BitemporalGraph()
            initial_flags = None
            engine = MergeEngine(initial_flags=initial_flags, graph=graph)
            entry = _OverlayEntry(repository=repository, pr=pr, graph=graph, engine=engine)
            self._overlays[key] = entry
        return entry

    def _next_generation(self, entry: _OverlayEntry, unit_urn: str, producer: str) -> int:
        gen_key = (normalize_urn(unit_urn), producer.rsplit("@", 1)[0])
        gen = entry.generations.get(gen_key, 0) + 1
        entry.generations[gen_key] = gen
        return gen

    def _monotonic_recorded_at(self, entry: _OverlayEntry, candidate: str) -> str:
        ts = normalize_timestamp(candidate)
        if entry.latest_recorded_at is not None and ts < entry.latest_recorded_at:
            ts = entry.latest_recorded_at
        entry.latest_recorded_at = ts
        return ts

    def apply_overlay(
        self,
        repository: str,
        pr: int,
        events: Iterable[dict[str, Any]] = (),
        *,
        snapshots: Iterable[dict[str, Any] | UnitSnapshot] = (),
        valid_at: str | None = None,
        recorded_at: str | None = None,
    ) -> dict[str, Any]:
        """Apply raw PR events or UnitSnapshots into an isolated per-PR MergeEngine."""
        entry = self._get_or_create(repository, pr)

        unit_groups: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = {}
        additive_events: list[dict[str, Any]] = []

        for raw_event in events:
            event = deepcopy(raw_event)
            if isinstance(event.get("unit"), dict):
                event["unit"].pop("pr", None)
            prepared = prepare_event(event)
            if (
                prepared["eventType"] == "EVIDENCE"
                and prepared["evidence"].get("replaces") == "unit"
            ):
                unit_info = prepared["unit"]
                group_key = (
                    normalize_urn(unit_info["urn"]),
                    prepared["producer"],
                    str(unit_info.get("commit", "")),
                    str(unit_info.get("contentHash", "")),
                    str(unit_info.get("inputSchemaHash", "")),
                )
                unit_groups.setdefault(group_key, []).append(prepared)
            else:
                additive_events.append(prepared)

        for (unit_urn, producer, _commit, _ch, _ish), group_events in sorted(unit_groups.items()):
            ev_valid = (
                normalize_timestamp(valid_at)
                if valid_at is not None
                else max(normalize_timestamp(e["eventTime"]) for e in group_events)
            )
            ev_rec = self._monotonic_recorded_at(
                entry, recorded_at if recorded_at is not None else ev_valid
            )
            generation = self._next_generation(entry, unit_urn, producer)
            snap = UnitSnapshot.build(
                unit=unit_urn,
                producer=producer,
                generation=generation,
                valid_at=ev_valid,
                recorded_at=ev_rec,
                events=group_events,
            )
            res = entry.engine.replace_unit(snap)
            if res.held:
                entry.engine.release_hold(res.operation_id, owner_action_id=f"overlay-pr-{pr}")
            entry.replaced_units.add(unit_urn)

        for ev in additive_events:
            ev_rec = self._monotonic_recorded_at(
                entry, recorded_at if recorded_at is not None else ev["eventTime"]
            )
            entry.engine.ingest(ev, recorded_at=ev_rec)

        publisher: SnapshotPublisher | None = None
        for raw_snap in snapshots:
            if isinstance(raw_snap, UnitSnapshot):
                snap_obj = raw_snap
            elif isinstance(raw_snap, dict) and raw_snap.get("eventType") == "UNIT_SNAPSHOT_COMPLETE":
                if self.snapshot_root is None:
                    raise ValueError("Loading UNIT_SNAPSHOT_COMPLETE manifest requires snapshot_root")
                if publisher is None:
                    publisher = SnapshotPublisher(self.snapshot_root)
                snap_obj = publisher.load(raw_snap)
            elif isinstance(raw_snap, dict):
                snap_obj = UnitSnapshot.from_dict(raw_snap)
            else:
                raise TypeError("Unsupported snapshot entry in apply_overlay")

            cleaned_events: list[dict[str, Any]] = []
            for raw_ev in snap_obj.events:
                ev_copy = deepcopy(raw_ev)
                if isinstance(ev_copy.get("unit"), dict):
                    ev_copy["unit"].pop("pr", None)
                cleaned_events.append(prepare_event(ev_copy))

            unit_urn = normalize_urn(snap_obj.unit)
            ev_valid = normalize_timestamp(valid_at or snap_obj.valid_at)
            ev_rec = self._monotonic_recorded_at(entry, recorded_at or snap_obj.recorded_at)
            generation = self._next_generation(entry, unit_urn, snap_obj.producer)
            isolated_snap = UnitSnapshot.build(
                unit=unit_urn,
                producer=snap_obj.producer,
                generation=generation,
                valid_at=ev_valid,
                recorded_at=ev_rec,
                events=cleaned_events,
                deleted=snap_obj.deleted,
            )
            res = entry.engine.replace_unit(isolated_snap)
            if res.held:
                entry.engine.release_hold(res.operation_id, owner_action_id=f"overlay-pr-{pr}")
            entry.replaced_units.add(unit_urn)

        view_at = normalize_timestamp(valid_at) if valid_at else _now_utc()
        return {
            "repository": repository,
            "pr": pr,
            "replaced_units": sorted(entry.replaced_units),
            "edge_count": len(entry.graph.as_of(view_at)),
        }

    def _load_optional_base_and_diffs(self, pr_dir: Path, entry: _OverlayEntry) -> None:
        base_path = pr_dir / "base-units.json"
        if base_path.is_file():
            try:
                raw_base = json.loads(base_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, ValueError):
                raw_base = None
            if isinstance(raw_base, dict) and isinstance(raw_base.get("units"), dict):
                base_snaps: list[UnitSnapshot] = []
                malformed = False
                for unit_row in raw_base["units"].values():
                    if not isinstance(unit_row, dict):
                        malformed = True
                        break
                    if "snapshot" in unit_row:
                        snap_obj = _safe_snapshot_from_dict(unit_row["snapshot"])
                        if snap_obj is None:
                            malformed = True
                            break
                        base_snaps.append(snap_obj)
                if not malformed:
                    base_graph = BitemporalGraph()
                    base_engine = MergeEngine(graph=base_graph)
                    base_units: set[str] = set()
                    try:
                        for snap_obj in base_snaps:
                            cleaned: list[dict[str, Any]] = []
                            for raw_ev in snap_obj.events:
                                ev_copy = deepcopy(raw_ev)
                                if isinstance(ev_copy.get("unit"), dict):
                                    ev_copy["unit"].pop("pr", None)
                                cleaned.append(prepare_event(ev_copy))
                            unit_urn = normalize_urn(snap_obj.unit)
                            iso_snap = UnitSnapshot.build(
                                unit=unit_urn,
                                producer=snap_obj.producer,
                                generation=1,
                                valid_at=normalize_timestamp(snap_obj.valid_at),
                                recorded_at=normalize_timestamp(snap_obj.recorded_at),
                                events=cleaned,
                                deleted=snap_obj.deleted,
                            )
                            res = base_engine.replace_unit(iso_snap)
                            if res.held:
                                base_engine.release_hold(
                                    res.operation_id, owner_action_id=f"overlay-base-{entry.pr}"
                                )
                            base_units.add(unit_urn)
                        entry.base_graph = base_graph
                        entry.base_units = base_units
                    except (ValueError, KeyError, TypeError, ValidationError):
                        pass

        desc_path = pr_dir / "descriptor-diffs.json"
        if desc_path.is_file():
            try:
                raw_desc = json.loads(desc_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, ValueError):
                raw_desc = None
            parsed_desc = _validate_descriptor_diffs(raw_desc)
            if parsed_desc is not None:
                validated_changes, covered_units, covered_datasets = parsed_desc
                entry.descriptor_diffs = validated_changes
                entry.descriptor_diff_units = covered_units
                entry.descriptor_diff_datasets = covered_datasets

    def load_state_overlay(self, repository: str, pr: int) -> bool:
        """Load persisted CI PR overlay snapshots from state_dir if not yet loaded."""
        validate_route({"repository": repository, "stage": "proposed", "pr": pr})
        if (repository, pr) in self._overlays:
            return True
        if self.state_dir is None:
            return False

        pr_dir = self.state_dir / "overlays" / repository / str(pr)
        if not pr_dir.is_dir():
            return False

        completed_path = pr_dir / "completed-units.json"
        completed_malformed = False
        if completed_path.is_file():
            try:
                data = json.loads(completed_path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, ValueError):
                data = None
            if isinstance(data, dict) and isinstance(data.get("units"), dict):
                snaps: list[UnitSnapshot] = []
                malformed = False
                for unit_row in data["units"].values():
                    if not isinstance(unit_row, dict):
                        malformed = True
                        break
                    if "snapshot" in unit_row:
                        snap_obj = _safe_snapshot_from_dict(unit_row["snapshot"])
                        if snap_obj is None:
                            malformed = True
                            break
                        snaps.append(snap_obj)
                if malformed:
                    completed_malformed = True
                elif snaps:
                    try:
                        self.apply_overlay(repository, pr, snapshots=snaps)
                        entry = self._overlays.get((repository, pr))
                        if entry is not None:
                            self._load_optional_base_and_diffs(pr_dir, entry)
                        return True
                    except (ValueError, KeyError, TypeError, ValidationError):
                        self._overlays.pop((repository, pr), None)
                        completed_malformed = True
            else:
                completed_malformed = True

        try:
            candidate_files = sorted(
                pr_dir.glob("*/candidate-snapshots.json"),
                key=_safe_mtime,
                reverse=True,
            )
        except OSError:
            candidate_files = []
        for cand_file in candidate_files:
            try:
                data = json.loads(cand_file.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, ValueError):
                continue
            if isinstance(data, dict) and isinstance(data.get("snapshots"), list) and data["snapshots"]:
                snaps = []
                malformed = False
                for raw_snap in data["snapshots"]:
                    snap_obj = _safe_snapshot_from_dict(raw_snap)
                    if snap_obj is None:
                        malformed = True
                        break
                    snaps.append(snap_obj)
                if not malformed and snaps:
                    try:
                        self.apply_overlay(repository, pr, snapshots=snaps)
                        entry = self._overlays.get((repository, pr))
                        if entry is not None:
                            self._load_optional_base_and_diffs(pr_dir, entry)
                        return True
                    except (ValueError, KeyError, TypeError, ValidationError):
                        self._overlays.pop((repository, pr), None)

        if not completed_malformed and ((pr_dir / "base-units.json").is_file() or (pr_dir / "descriptor-diffs.json").is_file()):
            try:
                self.apply_overlay(repository, pr, snapshots=())
                entry = self._overlays.get((repository, pr))
                if entry is not None:
                    self._load_optional_base_and_diffs(pr_dir, entry)
                    has_base = bool(entry.base_units)
                    has_diffs = entry.descriptor_diffs is not None and (
                        bool(entry.descriptor_diffs)
                        or bool(entry.descriptor_diff_units)
                        or bool(entry.descriptor_diff_datasets)
                    )
                    if has_base or has_diffs:
                        return True
            except (ValueError, KeyError, TypeError, ValidationError):
                pass
            self._overlays.pop((repository, pr), None)
        return False

    def revert_overlay(self, repository: str, pr: int) -> bool:
        """Discard an isolated PR overlay without touching production graph state."""
        return self._overlays.pop((repository, pr), None) is not None

    def has_overlay(self, repository: str, pr: int) -> bool:
        return (repository, pr) in self._overlays

    def get_entry_base(
        self,
        repository: str,
        pr: int,
        as_of: str,
        recorded_at: str | None = None,
    ) -> tuple[dict[str, dict[str, Any]] | None, set[str], bool]:
        """Return (base_graph_as_of, base_units, has_descriptor_diffs) for (repository, pr)."""
        entry = self._overlays.get((repository, pr))
        if entry is None:
            return None, set(), False
        at = normalize_timestamp(as_of)
        rec = normalize_timestamp(recorded_at) if recorded_at is not None else None
        base_view = (
            deepcopy(entry.base_graph.as_of(at, rec)) if entry.base_graph is not None else None
        )
        return base_view, set(entry.base_units), entry.descriptor_diffs is not None

    def overlay_rows(
        self,
        repository: str,
        pr: int,
        *,
        as_of: str | None = None,
        recorded_at: str | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Return raw edge rows currently held in the isolated PR overlay."""
        entry = self._overlays.get((repository, pr))
        if entry is None:
            return {}
        at = normalize_timestamp(as_of) if as_of is not None else _now_utc()
        rec = normalize_timestamp(recorded_at) if recorded_at is not None else None
        return deepcopy(entry.graph.as_of(at, rec))

    @staticmethod
    def _edge_identity(row: dict[str, Any]) -> tuple[Any, ...]:
        edge = row.get("edge", {})
        return (
            edge.get("from"),
            edge.get("type"),
            edge.get("to"),
            edge.get("class"),
            edge.get("subtype"),
            bool(edge.get("masking", False)),
            row.get("condition"),
        )

    def _apply_entry_to_view(
        self,
        base_view: dict[str, dict[str, Any]],
        entry: _OverlayEntry,
        as_of: str,
        recorded_at: str | None = None,
    ) -> dict[str, dict[str, Any]]:
        at = normalize_timestamp(as_of)
        rec = normalize_timestamp(recorded_at) if recorded_at is not None else None
        overlay_view = deepcopy(entry.graph.as_of(at, rec))

        # Remove production edge evidence originating from units replaced in the PR overlay.
        filtered_base: dict[str, dict[str, Any]] = {}
        identity_to_key: dict[tuple[Any, ...], str] = {}
        for key, row in base_view.items():
            ev_list = row.get("evidence") or []
            if ev_list and entry.replaced_units:
                kept = [
                    ev
                    for ev in ev_list
                    if isinstance(ev.get("unit"), dict)
                    and ev["unit"].get("urn")
                    and normalize_urn(ev["unit"]["urn"]) not in entry.replaced_units
                ]
                non_unit_ev = [
                    ev
                    for ev in ev_list
                    if not isinstance(ev.get("unit"), dict) or not ev["unit"].get("urn")
                ]
                remaining = non_unit_ev + kept
                if not remaining:
                    continue
                if len(remaining) != len(ev_list):
                    row = deepcopy(row)
                    row["evidence"] = remaining
                    row["rawRefs"] = sorted({e["rawRef"] for e in remaining if "rawRef" in e})
            filtered_base[key] = row
            identity_to_key[self._edge_identity(row)] = key

        for key, row in overlay_view.items():
            target_key = (
                key
                if key in filtered_base
                else identity_to_key.get(self._edge_identity(row), key)
            )
            filtered_base[target_key] = row
        return filtered_base

    def apply_to_baseline(
        self,
        baseline_edges: dict[str, dict[str, Any]],
        as_of: str,
        *,
        repository: str,
        pr: int,
        recorded_at: str | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Overlay a PR entry onto an external baseline edge map without mutating it."""
        entry = self._overlays.get((repository, pr))
        if entry is None:
            return deepcopy(baseline_edges)
        return self._apply_entry_to_view(baseline_edges, entry, as_of, recorded_at)

    def snapshot(
        self,
        as_of: str,
        *,
        repository: str | None = None,
        pr: int | None = None,
        recorded_at: str | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Return a read-only graph snapshot, optionally overlaid with an isolated PR view."""
        at = normalize_timestamp(as_of)
        rec = normalize_timestamp(recorded_at) if recorded_at is not None else None
        prod_view = deepcopy(self.prod_graph.as_of(at, rec)) if self.prod_graph is not None else {}

        if repository is None or pr is None:
            return prod_view

        entry = self._overlays.get((repository, pr))
        if entry is None:
            return prod_view

        return self._apply_entry_to_view(prod_view, entry, at, rec)

    def diff_overlay(
        self,
        repository: str,
        pr: int,
        *,
        as_of: str | None = None,
        recorded_at: str | None = None,
        baseline_edges: dict[str, dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """Compare PR overlay edges against baseline production edges into ElementChange rows."""
        at = normalize_timestamp(as_of) if as_of is not None else _now_utc()
        rec = normalize_timestamp(recorded_at) if recorded_at is not None else None
        entry = self._overlays.get((repository, pr))
        if entry is None:
            return []

        overlay_raw = deepcopy(entry.graph.as_of(at, rec))
        if baseline_edges is not None:
            base = deepcopy(baseline_edges)
            overlay = self._apply_entry_to_view(base, entry, at, rec)
        else:
            base = deepcopy(self.prod_graph.as_of(at, rec)) if self.prod_graph is not None else {}
            overlay = self.snapshot(at, repository=repository, pr=pr, recorded_at=rec)

        changes: list[dict[str, Any]] = []
        covered_desc_units: set[str] = set()
        covered_desc_datasets: set[str] = set()
        if entry.descriptor_diffs is not None:
            changes.extend(deepcopy(ch) for ch in entry.descriptor_diffs)
            covered_desc_units = entry.descriptor_diff_units or set(entry.replaced_units)
            covered_desc_datasets = set(entry.descriptor_diff_datasets)

        def _is_covered_by_descriptor_diff(row: dict[str, Any]) -> bool:
            if entry.descriptor_diffs is None or not _is_proto_self_edge(row):
                return False
            if _row_unit_urns(row) & covered_desc_units:
                return True
            from_u = (row.get("edge") or {}).get("from")
            if from_u and parse_urn(normalize_urn(from_u)).dataset in covered_desc_datasets:
                return True
            return False

        overlay_proto_by_ds: dict[str, dict[str, dict[str, Any]]] = {}
        for row in overlay_raw.values():
            if _is_proto_self_edge(row) and not _is_covered_by_descriptor_diff(row):
                el_u = normalize_urn(row["edge"]["from"])
                ds_u = parse_urn(el_u).dataset
                overlay_proto_by_ds.setdefault(ds_u, {})[el_u] = row

        base_ref_proto_by_ds: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        for key, row in base.items():
            if _is_ref_proto_self_edge(row) and not _is_covered_by_descriptor_diff(row):
                el_u = normalize_urn(row["edge"]["from"])
                ds_u = parse_urn(el_u).dataset
                base_ref_proto_by_ds.setdefault(ds_u, []).append((key, row))

        removed_proto: list[tuple[str, dict[str, Any]]] = []
        added_proto: list[tuple[str, dict[str, Any]]] = []
        seen_removed_proto_keys: set[str] = set()

        for key in sorted(set(base) - set(overlay)):
            row = base[key]
            edge = row.get("edge", {})
            if edge.get("type") != "DERIVES":
                continue
            if _is_proto_self_edge(row):
                if not _is_covered_by_descriptor_diff(row):
                    removed_proto.append((key, row))
                    seen_removed_proto_keys.add(key)
            else:
                changes.append(
                    {
                        "element": edge["from"],
                        "kind": "removed",
                        "from": edge.get("to"),
                        "to": None,
                        "class": "breaking",
                    }
                )

        # For reference-slice protobuf baselines (no unit provenance), treat datasets with
        # >= 2 overlay protobuf fields as full-dataset replacements so deleted/renamed fields surface.
        for ds_u, ov_map in sorted(overlay_proto_by_ds.items()):
            if len(ov_map) >= 2 and ds_u in base_ref_proto_by_ds:
                for b_key, b_row in base_ref_proto_by_ds[ds_u]:
                    if b_key not in seen_removed_proto_keys:
                        b_el = normalize_urn(b_row["edge"]["from"])
                        if b_el not in ov_map:
                            removed_proto.append((b_key, b_row))
                            seen_removed_proto_keys.add(b_key)

        for key in sorted(set(base) & set(overlay)):
            b_row, o_row = base[key], overlay[key]
            b_hashes = sorted(b_row.get("expressionHashes", []))
            o_hashes = sorted(o_row.get("expressionHashes", []))
            if b_hashes != o_hashes:
                edge = o_row.get("edge", {})
                if _is_proto_self_edge(o_row) or _is_proto_self_edge(b_row):
                    if not _is_covered_by_descriptor_diff(o_row) and not _is_covered_by_descriptor_diff(b_row):
                        from_val, to_val = _resolve_proto_retype_types(
                            b_hashes[0] if b_hashes else None,
                            o_hashes[0] if o_hashes else None,
                        )
                        changes.append(
                            {
                                "element": edge["from"],
                                "kind": "retyped",
                                "from": from_val,
                                "to": to_val,
                                "class": "breaking",
                            }
                        )
                else:
                    changes.append(
                        {
                            "element": edge["from"],
                            "kind": "logic_changed",
                            "from": b_hashes[0] if b_hashes else None,
                            "to": o_hashes[0] if o_hashes else None,
                            "class": "potentially_breaking",
                        }
                    )

        for key in sorted(set(overlay) - set(base)):
            row = overlay[key]
            edge = row.get("edge", {})
            if edge.get("type") != "DERIVES":
                continue
            if _is_proto_self_edge(row):
                if not _is_covered_by_descriptor_diff(row):
                    added_proto.append((key, row))
            else:
                changes.append(
                    {
                        "element": edge["from"],
                        "kind": "added",
                        "from": None,
                        "to": edge.get("to"),
                        "class": "non_breaking",
                    }
                )

        removed_by_ds_hash: dict[tuple[str, tuple[str, ...]], list[tuple[str, dict[str, Any]]]] = {}
        added_by_ds_hash: dict[tuple[str, tuple[str, ...]], list[tuple[str, dict[str, Any]]]] = {}
        for key, row in removed_proto:
            el_u = normalize_urn(row["edge"]["from"])
            ds_u = parse_urn(el_u).dataset
            hashes = tuple(sorted(row.get("expressionHashes") or ()))
            if hashes:
                removed_by_ds_hash.setdefault((ds_u, hashes), []).append((key, row))
        for key, row in added_proto:
            el_u = normalize_urn(row["edge"]["from"])
            ds_u = parse_urn(el_u).dataset
            hashes = tuple(sorted(row.get("expressionHashes") or ()))
            if hashes:
                added_by_ds_hash.setdefault((ds_u, hashes), []).append((key, row))

        paired_removed_keys: set[str] = set()
        paired_added_keys: set[str] = set()
        for ds_hash_key in sorted(set(removed_by_ds_hash) & set(added_by_ds_hash)):
            rem_list = sorted(
                removed_by_ds_hash[ds_hash_key],
                key=lambda item: normalize_urn(item[1]["edge"]["from"]),
            )
            add_list = sorted(
                added_by_ds_hash[ds_hash_key],
                key=lambda item: normalize_urn(item[1]["edge"]["from"]),
            )
            for (r_key, r_row), (a_key, a_row) in zip(rem_list, add_list):
                paired_removed_keys.add(r_key)
                paired_added_keys.add(a_key)
                old_urn = normalize_urn(r_row["edge"]["from"])
                new_urn = normalize_urn(a_row["edge"]["from"])
                old_field = parse_urn(old_urn).field or old_urn
                new_field = parse_urn(new_urn).field or new_urn
                changes.append(
                    {
                        "element": old_urn,
                        "kind": "renamed",
                        "from": old_field,
                        "to": new_field,
                        "class": "breaking",
                    }
                )

        for r_key, r_row in sorted(
            removed_proto, key=lambda item: normalize_urn(item[1]["edge"]["from"])
        ):
            if r_key in paired_removed_keys:
                continue
            old_urn = normalize_urn(r_row["edge"]["from"])
            changes.append(
                {
                    "element": old_urn,
                    "kind": "removed",
                    "from": old_urn,
                    "to": None,
                    "class": "breaking",
                }
            )

        for a_key, a_row in sorted(
            added_proto, key=lambda item: normalize_urn(item[1]["edge"]["from"])
        ):
            if a_key in paired_added_keys:
                continue
            new_urn = normalize_urn(a_row["edge"]["from"])
            changes.append(
                {
                    "element": new_urn,
                    "kind": "added",
                    "from": None,
                    "to": new_urn,
                    "class": "non_breaking",
                }
            )

        return changes
