"""ODCS v3.0.2 contract gate evaluation in block/warn/observe mode (WP-34, IA-5, IA-6, D41)."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
from typing import Any, Iterable

import yaml

from lineage.config import parameters, repository_root
from lineage.evidence import prepare_event
from lineage.urn import normalize, parse

from .must_not_flow import check_must_not_flow

_CONFIRMED_STATES = frozenset({"confirmed", "verified"})
_BLOCKING_KINDS = frozenset({"removed", "renamed", "retyped"})


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_contracts(contracts_dir: Path | str | None = None) -> list[dict[str, Any]]:
    """Load ODCS v3.0.2 contract YAML documents from disk."""
    directory = Path(contracts_dir) if contracts_dir is not None else repository_root() / "fixtures/otel-demo-3.1.0/contracts"
    loaded: list[dict[str, Any]] = []
    for path in sorted(directory.glob("*.yaml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(doc, dict):
            doc.setdefault("_source_file", path.name)
            loaded.append(doc)
    return loaded


def _safe_parse(urn: str):
    try:
        return parse(normalize(urn))
    except ValueError:
        return None


def _contract_filename(contract: dict[str, Any]) -> str:
    if contract.get("_source_file"):
        return str(contract["_source_file"])
    name = str(contract.get("name") or contract.get("id") or "contract")
    if name.endswith(".contract.yaml"):
        return name
    return f"{name}.contract.yaml"


def _matches_contract(element_urn: str, contract: dict[str, Any]) -> bool:
    parsed = _safe_parse(element_urn)
    if parsed is None:
        return False
    server = contract.get("server") or {}
    stype = str(server.get("type") or "").lower()
    if stype == "kafka":
        topic = server.get("topic")
        return parsed.scheme == "kafka" and bool(topic) and parsed.path == str(topic)
    if stype == "postgres":
        if parsed.scheme != "postgres":
            return False
        host = str(server.get("host") or "")
        database = str(server.get("database") or "")
        schema_name = str(server.get("schema") or "")
        if host and parsed.authority != host:
            return False
        for record in contract.get("schema") or ():
            phys = record.get("physicalName") or record.get("name")
            if phys and database:
                expected_ds = normalize(f"postgres://{parsed.authority}/{database}.{phys}")
                if parsed.dataset == expected_ds:
                    return True
        if database and schema_name:
            return parsed.path.startswith(f"{database}.{schema_name}.")
    return False


def _field_matches_pattern(field_path: str | None, pattern: str) -> bool:
    if field_path is None:
        return True
    if pattern == "*" or pattern == field_path:
        return True
    if pattern.endswith(".*"):
        prefix = pattern[:-1]
        return field_path == pattern[:-2] or field_path.startswith(prefix)
    if pattern.endswith("[]"):
        return field_path == pattern or field_path.startswith(pattern + ".")
    return False


def _consumers_from_contract(contract: dict[str, Any], field_path: str | None) -> list[dict[str, Any]]:
    matched: list[dict[str, Any]] = []
    for consumer in contract.get("consumers") or ():
        if not isinstance(consumer, dict):
            continue
        reads = consumer.get("reads") or ()
        if not reads or any(_field_matches_pattern(field_path, str(pat)) for pat in reads):
            matched.append(consumer)
    return matched


def _resolve_owner_tokens(
    reader_target: dict[str, Any],
    catalog: Any | None = None,
) -> set[str]:
    tokens: set[str] = set()
    if reader_target.get("owner"):
        tokens.add(str(reader_target["owner"]))
    urn = reader_target.get("urn")
    if urn:
        tokens.add(str(urn))
        parsed = _safe_parse(str(urn))
        if parsed is not None and parsed.scheme == "svc":
            tokens.add(parsed.path.split("/", 1)[0])
        if catalog is not None:
            try:
                if hasattr(catalog, "owner_for"):
                    tokens.add(str(catalog.owner_for(str(urn))))
                elif isinstance(catalog, dict) and parsed is not None and parsed.scheme == "svc":
                    svc_row = (catalog.get("services") or {}).get(parsed.path.split("/", 1)[0])
                    if isinstance(svc_row, dict) and svc_row.get("owner"):
                        tokens.add(str(svc_row["owner"]))
            except Exception:
                pass
    return tokens


def _make_quality_assertion(
    *,
    contract_name: str,
    compat_mode: str,
    node_urn: str,
    result: str,
    event_time: str,
    reader_urn: str | None = None,
) -> dict[str, Any]:
    check_id = re.sub(r"[^a-z0-9-]+", "-", f"odcs-{contract_name}-contract".lower()).strip("-") or "odcs-contract"
    assertion: dict[str, Any] = {
        "check": check_id,
        "node": node_urn,
        "result": result,
        "window": {"start": event_time, "end": event_time},
        "rule": f"{contract_name}.contract.yaml ({compat_mode})",
    }
    if reader_urn and reader_urn.startswith("svc://"):
        assertion["reader"] = reader_urn
    return prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "QUALITY_ASSERTION",
            "eventTime": event_time,
            "producer": "lineage-services/gate@0.1.0",
            "assertion": assertion,
        }
    )


def evaluate_gate(
    changes: Iterable[dict[str, Any]] = (),
    downstream: Iterable[dict[str, Any]] = (),
    contracts: Iterable[dict[str, Any]] | None = None,
    *,
    must_not_flow_rules: Iterable[dict[str, Any]] | None = None,
    graph: dict[str, Any] | Iterable[dict[str, Any]] | None = None,
    flags: dict[str, str] | None = None,
    version_bumped: bool = False,
    sign_offs: Iterable[str] = (),
    mode: str = "block",
    available: bool = True,
    as_of: str | None = None,
    catalog: Any | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Evaluate ODCS v3.0.2 contract gate (IA-5) and optional must-not-flow rules.

    Fails open (IA-6) with result="unavailable" and exit_code=0 when available=False
    or an external contract/graph provider raises ConnectionError/TimeoutError.
    """
    _ = kwargs
    if not available:
        return {
            "mode": mode,
            "result": "unavailable",
            "hard_block": False,
            "reasons": ["lineage check unavailable"],
            "violations": [],
            "latent_paths": [],
            "assertions": [],
            "alerts": [{"code": "LINEAGE_CHECK_UNAVAILABLE", "message": "lineage check unavailable"}],
            "exit_code": 0,
        }

    try:
        if callable(contracts):
            contract_list = list(contracts())
        elif contracts is None:
            contract_list = []
        else:
            contract_list = list(contracts)
        if callable(graph):
            graph = graph()
    except (ConnectionError, TimeoutError, OSError) as exc:
        return {
            "mode": mode,
            "result": "unavailable",
            "hard_block": False,
            "reasons": ["lineage check unavailable"],
            "violations": [],
            "latent_paths": [],
            "assertions": [],
            "alerts": [{"code": "LINEAGE_CHECK_UNAVAILABLE", "message": f"lineage check unavailable: {exc}"}],
            "exit_code": 0,
        }

    gate_params = parameters().get("impact", {}).get("gate", {})
    block_policy = gate_policy = gate_params.get("block_when", {})
    target_tier = int(block_policy.get("tier", 1))
    edge_states_required = set(block_policy.get("edge_states", ["confirmed", "verified"]))
    blocking_kinds = set(block_policy.get("change_kinds", ["removed", "renamed", "retyped"]))

    change_list = [dict(c) for c in changes]
    downstream_list = [dict(d) for d in downstream]
    sign_off_set = {str(s).strip() for s in (sign_offs or ()) if str(s).strip()}
    event_time = as_of or _utc_now()

    reasons: list[str] = []
    assertions: list[dict[str, Any]] = []
    blocked_items: list[dict[str, Any]] = []
    warned = False

    confirmed_downstream = [
        d for d in downstream_list
        if str((d.get("via") or {}).get("state") or "").lower() in (edge_states_required | _CONFIRMED_STATES)
    ]

    for ch in change_list:
        element = str(ch.get("element") or "")
        kind = str(ch.get("kind") or "")
        raw_kind = str(ch.get("raw_kind") or kind)
        ch_class = str(ch.get("class") or "")
        parsed_el = _safe_parse(element)
        field_path = parsed_el.field if parsed_el is not None else None

        if ch_class == "unknown":
            warned = True
            reasons.append(f"unknown change class for {element}; treated as potentially_breaking")
            continue

        matched_contracts = [c for c in contract_list if _matches_contract(element, c)]
        # C2 package_renamed is dataset-level wire-compatible build break -> warn only
        if raw_kind == "package_renamed" or (
            kind == "renamed"
            and ch_class == "potentially_breaking"
            and field_path is None
            and ch.get("wire_compatible") is not False
        ):
            warned = True
            if matched_contracts:
                cname = _contract_filename(matched_contracts[0])
                reasons.append(f"{cname}: package rename is wire-compatible; clients must regenerate (warn)")
            else:
                reasons.append(f"{element}: package rename is wire-compatible; warn")
            continue

        if kind not in (blocking_kinds | _BLOCKING_KINDS):
            if ch_class in {"breaking", "potentially_breaking"}:
                warned = True
                reasons.append(f"{element}: {kind} ({ch_class})")
            continue

        if not matched_contracts:
            if ch_class in {"breaking", "potentially_breaking"}:
                warned = True
                reasons.append(f"{element}: {kind} outside tier-1 contract (warn)")
            continue

        for contract in matched_contracts:
            contract_tier = contract.get("tier")
            contract_name = str(contract.get("name") or contract.get("id") or "contract")
            contract_file = _contract_filename(contract)
            compat_mode = str((contract.get("compatibility") or {}).get("mode") or "BACKWARD")

            if contract_tier != target_tier:
                warned = True
                reasons.append(f"{contract_file} (tier {contract_tier}): {kind} on {element} does not block")
                continue

            # Determine confirmed readers (explicit downstream first; fallback to contract consumers when downstream=[])
            if downstream_list:
                readers = confirmed_downstream
                reader_owner_sets = [_resolve_owner_tokens(d.get("target") or {}, catalog=catalog) for d in readers]
                reader_urns = [str((d.get("target") or {}).get("urn") or "") for d in readers]
            else:
                contract_consumers = _consumers_from_contract(contract, field_path)
                readers = contract_consumers
                reader_owner_sets = []
                reader_urns = []
                for cons in contract_consumers:
                    svc = str(cons.get("service") or "")
                    svc_urn = f"svc://otel-demo/{svc}" if svc else ""
                    tokens = _resolve_owner_tokens(
                        {"urn": svc_urn, "owner": cons.get("owner")},
                        catalog=catalog,
                    )
                    if svc:
                        tokens.add(svc)
                    reader_owner_sets.append(tokens)
                    if svc_urn:
                        reader_urns.append(svc_urn)

            if not readers:
                warned = True
                reasons.append(f"{contract_file}: no confirmed/verified downstream readers for {element}")
                continue

            if version_bumped or bool(ch.get("version_bumped")):
                reasons.append(f"{contract_file}: version bumped for {element}")
                continue

            if sign_off_set and ("*" in sign_off_set or all(tokens & sign_off_set for tokens in reader_owner_sets)):
                reasons.append(f"{contract_file}: signed off by all reader owners for {element}")
                continue

            reason_msg = (
                f"{contract_file} ({compat_mode}): tier-{contract_tier} {kind} on {element} "
                f"affects {len(readers)} confirmed reader(s) without version bump or sign-off"
            )
            reasons.append(reason_msg)
            blocked_items.append({"contract": contract_file, "element": element, "kind": kind})
            if parsed_el is not None:
                assertions.append(
                    _make_quality_assertion(
                        contract_name=contract_name,
                        compat_mode=compat_mode,
                        node_urn=normalize(element),
                        result="fail",
                        event_time=event_time,
                        reader_urn=reader_urns[0] if reader_urns else None,
                    )
                )

    mnf_violations: list[dict[str, Any]] = []
    mnf_latent: list[dict[str, Any]] = []
    if must_not_flow_rules is not None and graph is not None:
        mnf_res = check_must_not_flow(graph, must_not_flow_rules, flags=flags)
        mnf_violations = list(mnf_res.get("active_violations") or [])
        mnf_latent = list(mnf_res.get("latent_paths") or [])
        for viol in mnf_violations:
            reasons.append(f"must_not_flow violation: {viol['from']} -> {viol['to']}")
        for lat in mnf_latent:
            reasons.append(
                f"must_not_flow latent path ({lat.get('condition')}): {lat['from']} -> {lat['to']}"
            )

    # D41 (G1 amendment 4): an active must-not-flow violation blocks in every mode.
    # The warn period protects against false positives on contract breaks; it does
    # not apply to card data or personal data reaching a forbidden destination.
    hard_block = bool(mnf_violations)
    if hard_block:
        result = "fail"
        exit_code = 1
    elif blocked_items:
        # Contract breaks follow the mode: block fails, warn warns, observe records only.
        if mode == "block":
            result = "fail"
            exit_code = 1
        elif mode == "warn":
            result = "warn"
            exit_code = 0
        else:
            result = "pass"
            exit_code = 0
    elif warned or mnf_latent:
        result = "warn"
        exit_code = 0
    else:
        result = "pass"
        exit_code = 0

    return {
        "mode": mode,
        "result": result,
        "hard_block": hard_block,
        "reasons": reasons,
        "violations": [*blocked_items, *mnf_violations],
        "latent_paths": mnf_latent,
        "assertions": assertions,
        "alerts": [],
        "exit_code": exit_code,
    }


check_contracts = evaluate_gate
check_gate = evaluate_gate
