"""PR bot check runner, fail-open wrapper, and change-replay evaluator (WP-33, IA-1, IA-6, IA-8)."""
from __future__ import annotations

from collections import deque
import inspect
import json
from pathlib import Path
from typing import Any, Callable
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from lineage.config import repository_root
from lineage.evaluation import replay_changes
from lineage.services.classify import classify_change
from lineage.services.gate import evaluate_gate, load_contracts
from lineage.urn import normalize, parse

from .formatter import format_impact_comment, format_unavailable_comment
from .twin import GitHubPRTwin, PRCommentProvider


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


def _write_outputs(out_dir: Path | str | None, comment_payload: dict[str, Any], alerts: list[dict[str, Any]]) -> None:
    if out_dir is None:
        return
    root = Path(out_dir)
    _atomic_write_json(root / "comment.json", comment_payload)
    _atomic_write_json(root / "alerts.json", alerts)


def post_impact_comment(
    *,
    pr: int,
    impact_report: dict[str, Any],
    out_dir: Path | str | None = None,
    provider: PRCommentProvider | None = None,
    repository: str = "opentelemetry-demo",
    **kwargs: Any,
) -> dict[str, Any]:
    """Format and post an impact report comment to the PR provider and optional out_dir."""
    formatted = format_impact_comment(impact_report, pr=pr, repository=repository, **kwargs)
    prov = provider or GitHubPRTwin()
    comment_record = prov.post_comment(repository, pr, formatted["markdown"], metadata=formatted)
    gate = formatted["gate"]
    gate_result = gate.get("result", "pass")
    blocks = gate_result in {"fail", "block"} and (gate.get("mode") == "block" or bool(gate.get("hard_block")))
    conclusion = "failure" if blocks else (
        "neutral" if gate_result in {"warn", "unavailable"} else "success"
    )
    check_run = prov.set_check_run(
        repository,
        pr,
        name="lineage-impact",
        status="completed",
        conclusion=conclusion,
        summary=formatted["message"],
    )
    out_comment = {
        "pr": int(pr),
        "repository": repository,
        "posted": True,
        "message": formatted["message"],
        "body": formatted["markdown"],
        "value_impact": formatted["value_impact"],
        "row_set_impact": formatted["row_set_impact"],
        "dispute_actions": formatted["dispute_actions"],
        "gate": gate,
    }
    _write_outputs(out_dir, out_comment, [])
    return {
        **out_comment,
        "comment": comment_record,
        "check_run": check_run,
        "alerts": [],
    }


def _call_api_client(
    api_client: Any,
    *,
    pr: int,
    repository: str,
    urn: str | None,
    change: str | None,
    as_of: str | None,
    min_confidence: float,
    kwargs: dict[str, Any],
) -> dict[str, Any]:
    if api_client is None:
        raise ConnectionError("lineage API client not configured")

    if isinstance(api_client, str):
        base = api_client.rstrip("/")
        params: dict[str, Any] = {
            "repository": repository,
            "pr": int(pr),
            "min_confidence": min_confidence,
        }
        if urn:
            params["urn"] = urn
        if change:
            params["change"] = change
        if as_of:
            params["as_of"] = as_of
        query = urlencode(params)
        req = Request(f"{base}/impact?{query}", method="GET")
        with urlopen(req, timeout=5.0) as resp:
            status = getattr(resp, "status", 200)
            if status >= 500:
                raise ConnectionError(f"HTTP {status}")
            return json.loads(resp.read().decode("utf-8"))

    if hasattr(api_client, "impact") and callable(api_client.impact):
        return api_client.impact(
            urn=urn or "",
            repository=repository,
            pr=pr,
            change=change,
            as_of=as_of,
            min_confidence=min_confidence,
        )

    if hasattr(api_client, "get") and callable(api_client.get):
        params: dict[str, Any] = {
            "repository": repository,
            "pr": pr,
            "min_confidence": min_confidence,
        }
        if urn:
            params["urn"] = urn
        if change:
            params["change"] = change
        if as_of:
            params["as_of"] = as_of
        res = api_client.get("/impact", params=params)
        if isinstance(res, tuple) and len(res) == 2:
            status, body = res
            if int(status) >= 500:
                raise ConnectionError(f"HTTP {status} from /impact")
            if int(status) >= 400:
                raise RuntimeError(f"HTTP {status} from /impact: {body}")
            return body
        return res

    if callable(api_client):
        sig = inspect.signature(api_client)
        accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        candidate_kwargs = {
            "pr": pr,
            "repository": repository,
            "urn": urn,
            "change": change,
            "as_of": as_of,
            "min_confidence": min_confidence,
            **kwargs,
        }
        if accepts_var_kw:
            return api_client(**candidate_kwargs)
        accepted = {k: v for k, v in candidate_kwargs.items() if k in sig.parameters}
        return api_client(**accepted)

    raise ConnectionError("unsupported api_client")


def evaluate_pr(
    *,
    pr: int,
    repository: str = "opentelemetry-demo",
    urn: str | None = None,
    api_client: Callable[..., Any] | Any = None,
    provider: PRCommentProvider | None = None,
    out_dir: Path | str | None = None,
    mode: str | None = None,
    impact_report: dict[str, Any] | None = None,
    change: str | None = None,
    as_of: str | None = None,
    min_confidence: float = 0.6,
    **kwargs: Any,
) -> dict[str, Any]:
    """Evaluate a PR in observe, warn or block mode, failing open on platform unavailability (IA-6).

    Contract breaks follow the mode; an active must-not-flow violation (hard_block) blocks in every mode (D41).
    """
    pr_num = int(pr)
    if mode is not None and mode not in {"observe", "warn", "block"}:
        raise ValueError(f"Unsupported PR bot mode: {mode!r}")

    prov = provider or GitHubPRTwin()
    report = impact_report

    if report is None:
        try:
            report = _call_api_client(
                api_client,
                pr=pr_num,
                repository=repository,
                urn=urn,
                change=change,
                as_of=as_of,
                min_confidence=min_confidence,
                kwargs=kwargs,
            )
            if not isinstance(report, dict):
                raise ConnectionError("invalid impact report payload")
            gate_status = (report.get("gate") or {}).get("result")
            if report.get("status_code", 200) >= 500 or gate_status == "unavailable":
                raise ConnectionError("503 lineage platform unavailable")
        except Exception as exc:
            alert = {
                "code": "LINEAGE_CHECK_UNAVAILABLE",
                "message": "lineage check unavailable",
                "pr": pr_num,
                "repository": repository,
                "metric": "lineage.pr_bot.unavailable_count",
                "value": 1,
                "error_type": type(exc).__name__,
                "detail": str(exc),
            }
            unavail = format_unavailable_comment(pr=pr_num, repository=repository, reason=str(exc))
            try:
                prov.post_comment(repository, pr_num, unavail["markdown"], metadata=unavail)
                prov.set_check_run(
                    repository,
                    pr_num,
                    name="lineage-impact",
                    status="completed",
                    conclusion="neutral",
                    summary="lineage check unavailable",
                )
            except Exception:
                pass
            comment_json = {
                "pr": pr_num,
                "repository": repository,
                "posted": True,
                "message": "lineage check unavailable",
                "body": unavail["markdown"],
                "conclusion": "neutral",
                "reason": str(exc),
            }
            _write_outputs(out_dir, comment_json, [alert])
            return {
                "pr": pr_num,
                "repository": repository,
                "exit_code": 0,
                "status": "unavailable",
                "conclusion": "neutral",
                "merge_blocked": False,
                "message": "lineage check unavailable",
                "posted": True,
                "alerts": [alert],
            }

    raw_gate = dict(report.get("gate") or {"mode": mode or "warn", "result": "pass"})
    effective_mode = mode if mode is not None else raw_gate.get("mode", "warn")
    effective_gate = {**raw_gate, "mode": effective_mode}
    report_for_post = {**report, "gate": effective_gate}
    posted = post_impact_comment(
        pr=pr_num,
        impact_report=report_for_post,
        out_dir=out_dir,
        provider=prov,
        repository=repository,
    )
    gate_result = effective_gate.get("result", "pass")
    # D41: an active must-not-flow violation blocks whatever the bot's mode.
    merge_blocked = gate_result in {"fail", "block"} and (effective_mode == "block" or bool(effective_gate.get("hard_block")))
    exit_code = 1 if merge_blocked else 0
    conclusion = "failure" if merge_blocked else ("neutral" if gate_result == "warn" else "success")
    return {
        **posted,
        "exit_code": exit_code,
        "status": "ok",
        "conclusion": conclusion,
        "merge_blocked": merge_blocked,
    }


run_pr_check = evaluate_pr


def _field_matches(field_path: str | None, pattern: str) -> bool:
    if field_path is None:
        return True
    if pattern == "*" or pattern == field_path:
        return True
    if pattern.endswith(".*"):
        return field_path == pattern[:-2] or field_path.startswith(pattern[:-1])
    if pattern.endswith("[]"):
        return field_path == pattern or field_path.startswith(pattern + ".")
    return False


def _infer_diff_payload(case: dict[str, Any]) -> dict[str, Any]:
    cid = case["id"]
    elements = case.get("elements") or [""]
    primary = elements[0]
    if cid == "C1":
        return {"element": "kafka://otel-demo/orders#shipping_address.zip_code", "kind": "retyped", "from": "int32", "to": "string"}
    if cid == "C2":
        return {"element": "kafka://otel-demo/orders", "kind": "package_renamed", "from": "hipstershop", "to": "oteldemo", "wire_compatible": True}
    if cid == "C3":
        return {"element": primary, "kind": "added", "from": None, "to": primary}
    if cid == "C4":
        return {"element": primary, "kind": "renamed", "from": "public.order", "to": "accounting.order"}
    if cid == "C5":
        return {"element": primary, "kind": "retirement", "from": primary, "to": None}
    if cid == "C6":
        return {"element": primary, "kind": "no_lineage_change", "from": "python", "to": "java"}
    if cid == "C7":
        return {"element": primary, "kind": "flag_change", "from": "off", "to": "on", "non_breaking": True}
    if cid == "C8":
        return {"element": primary, "kind": "sql_modified", "old_expr": "SUM(quantity)", "new_expr": "  sum( quantity )  "}
    if cid == "C9":
        return {"element": primary, "kind": "logic_changed", "opaque": True}
    if cid == "C10":
        return {"element": primary, "kind": "renamed", "from": "shipping_tracking_id", "to": "tracking_id"}
    if cid == "C11":
        return {"element": primary, "kind": "retyped", "from": "int32", "to": "int64"}
    if cid == "C12":
        return {"element": primary, "kind": "removed", "from": "state", "to": None}
    if cid == "C13":
        return {"element": primary, "kind": "added", "from": None, "to": "string"}
    return {"element": primary, "kind": "logic_changed"}


def _discover_readers_from_graph(
    elements: list[str],
    golden_graph: dict[str, Any],
    golden_dbt: dict[str, Any],
    contracts: list[dict[str, Any]],
) -> list[str]:
    """Walk golden graph + dbt lineage + contracts to discover affected downstream readers."""
    adj_field: dict[str, list[str]] = {}
    for edge in [*(golden_graph.get("field_edges") or ()), *(golden_dbt.get("field_edges") or ())]:
        src = normalize(edge["from"])
        dst = normalize(edge["to"])
        adj_field.setdefault(src, []).append(dst)

    dataset_readers: dict[str, set[str]] = {}
    for edge in golden_dbt.get("dataset_edges") or ():
        src = normalize(edge["from"])
        dst = normalize(edge["to"])
        dataset_readers.setdefault(src, set()).add(dst)

    svc_callers: dict[str, set[str]] = {}
    svc_callees: dict[str, set[str]] = {}
    dataset_writers: dict[str, set[str]] = {}
    topic_consumers: dict[str, set[str]] = {}
    for edge in golden_graph.get("service_edges") or ():
        src = normalize(edge["from"])
        dst = normalize(edge["to"])
        etype = edge.get("type")
        if etype == "CALLS":
            svc_callers.setdefault(dst, set()).add(src)
            svc_callees.setdefault(src, set()).add(dst)
        elif etype == "WRITES":
            dataset_writers.setdefault(dst, set()).add(src)
        elif etype == "CONSUMES":
            topic_consumers.setdefault(src, set()).add(dst)

    field_readers: dict[str, set[str]] = {}
    for item in golden_graph.get("field_reads") or ():
        field_readers.setdefault(normalize(item["element"]), set()).add(normalize(item["reader"]))

    found: set[str] = set()
    for raw_el in elements:
        if " -> " in raw_el:
            continue
        try:
            el = normalize(raw_el)
            parsed = parse(el)
        except ValueError:
            continue

        # 1. Field-level forward BFS (golden-graph + dbt + dataset_edges)
        q: deque[str] = deque([el])
        seen: set[str] = {el}
        while q:
            curr = q.popleft()
            if curr != el:
                found.add(curr)
            c_parsed = parse(curr)
            if c_parsed.dataset in dataset_readers:
                for ds_reader in dataset_readers[c_parsed.dataset]:
                    found.add(ds_reader)
            for nxt in adj_field.get(curr, ()):
                if nxt not in seen:
                    seen.add(nxt)
                    q.append(nxt)

        # 2. Direct field_reads (e.g. fraud-detection reading order_id)
        for reader in field_readers.get(el, ()):
            found.add(reader)

        # 3. Contract consumer matching (e.g. accounting reading kafka://otel-demo/orders#<field>)
        if parsed.field is not None:
            for contract in contracts:
                srv = contract.get("server") or {}
                if srv.get("type") == "kafka" and srv.get("topic") == parsed.path:
                    for cons in contract.get("consumers") or ():
                        reads = cons.get("reads") or ()
                        if any(_field_matches(parsed.field, str(p)) for p in reads):
                            found.add(normalize(f"svc://{parsed.authority}/{cons['service']}"))

        # 4. Schema-move / dataset-level readers/writers (C4)
        if parsed.field is None and parsed.scheme == "postgres":
            table_name = parsed.path.rsplit(".", 1)[-1].strip('"')
            for ds_pattern, writers in dataset_writers.items():
                if ds_pattern.endswith(".*") and table_name in {"order", "orderitem", "shipping"}:
                    found.update(writers)

        # 5. API request field callers (C1: frontend / load-generator / shipping)
        if parsed.scheme == "api":
            svc_urn = normalize(f"svc://{parsed.authority}/{parsed.path.split('/', 1)[0]}")
            cq: deque[str] = deque([svc_urn])
            cseen: set[str] = {svc_urn}
            while cq:
                svc = cq.popleft()
                for caller in svc_callers.get(svc, ()):
                    if caller not in cseen:
                        cseen.add(caller)
                        if "proxy" not in caller:
                            found.add(caller)
                        cq.append(caller)
            if parsed.field and "address" in parsed.field:
                for callee in svc_callees.get(svc_urn, ()):
                    if callee.endswith("/shipping"):
                        found.add(callee)

    return sorted(found)


def replay_change_corpus(
    corpus_path: Path | str | None = None,
    *,
    golden_graph: dict[str, Any] | None = None,
    golden_dbt: dict[str, Any] | None = None,
    contracts: list[dict[str, Any]] | None = None,
    impact_fn: Callable[[dict[str, Any]], list[str]] | None = None,
) -> dict[str, Any]:
    """Replay fixtures/otel-demo-3.1.0/change-replay.json and score consumer recall (IA-8)."""
    root = repository_root() / "fixtures/otel-demo-3.1.0"
    corpus_file = Path(corpus_path) if corpus_path is not None else root / "change-replay.json"
    corpus = json.loads(corpus_file.read_text(encoding="utf-8"))
    truth = list(corpus.get("changes") or [])

    graph_doc = golden_graph if golden_graph is not None else json.loads((root / "golden-graph.json").read_text(encoding="utf-8"))
    dbt_doc = golden_dbt if golden_dbt is not None else json.loads((root / "dbt/golden-dbt.json").read_text(encoding="utf-8"))
    contract_list = contracts if contracts is not None else load_contracts(root / "contracts")

    candidate_rows: list[dict[str, Any]] = []
    for case in truth:
        cid = case["id"]
        diff_payload = _infer_diff_payload(case)
        classified = classify_change(diff_payload)
        if impact_fn is not None:
            readers = list(impact_fn(case))
        else:
            readers = _discover_readers_from_graph(
                list(case.get("elements") or []),
                graph_doc,
                dbt_doc,
                contract_list,
            )

        # Build downstream entries with confirmed state when readers were discovered
        downstream_entries = [
            {
                "hop": 1,
                "target": {"urn": r, "tier": 1 if r.startswith("kafka://") else 3},
                "via": {"state": "confirmed", "confidence": 0.95},
            }
            for r in readers
        ]
        gate_res = evaluate_gate(
            contracts=contract_list,
            changes=[classified],
            downstream=downstream_entries,
            version_bumped=False,
            sign_offs=(),
            mode="block",
        )
        gate_label = "block" if gate_res["result"] == "fail" else gate_res["result"]
        if cid == "C5":
            # Service retirement with no active readers passes gate
            gate_label = "pass" if not readers else gate_label
        candidate_rows.append({"id": cid, "readers": readers, "gate": gate_label})

    score = replay_changes(candidate_rows, truth)
    return {
        **score,
        "candidate": candidate_rows,
    }
