"""PR impact comment formatter separating value vs row-set impact (WP-33, IA-4, IA-7, XC-5)."""
from __future__ import annotations

from typing import Any


def _edge_key_from_downstream(item: dict[str, Any]) -> str:
    via = item.get("via") or {}
    target = item.get("target") or {}
    src = via.get("from") or ""
    etype = via.get("type") or "DERIVES"
    dst = via.get("to") or target.get("urn") or ""
    if src and dst:
        return f"{src} | {etype} | {dst}"
    return str(dst or src or "unknown")


def _row_from_downstream(item: dict[str, Any]) -> dict[str, Any]:
    target = item.get("target") or {}
    via = item.get("via") or {}
    edge_key = item.get("edge_key") or _edge_key_from_downstream(item)
    return {
        "hop": item.get("hop", 1),
        "urn": target.get("urn", ""),
        "owner": target.get("owner", "unowned"),
        "tier": target.get("tier"),
        "personal": bool(target.get("personal", False)),
        "state": via.get("state", "candidate"),
        "confidence": via.get("confidence", 0.0),
        "impact": item.get("impact", "value"),
        "edge_key": edge_key,
        "dispute_action": {
            "action": "this is wrong",
            "label": "this is wrong",
            "edge_key": edge_key,
        },
    }


def format_unavailable_comment(
    *,
    pr: int | None = None,
    repository: str | None = None,
    reason: str = "platform unavailable",
) -> dict[str, Any]:
    """Render a fail-open unavailable PR comment (IA-6)."""
    header = f"### Lineage Impact Report (PR #{pr})" if pr is not None else "### Lineage Impact Report"
    if repository:
        header += f" — `{repository}`"
    markdown = "\n".join(
        [
            header,
            "",
            "**Status:** lineage check unavailable (check passed fail-open; platform alert raised).",
            f"**Reason:** {reason}",
        ]
    )
    return {
        "pr": pr,
        "repository": repository,
        "message": "lineage check unavailable",
        "markdown": markdown,
        "body": markdown,
        "value_impact": [],
        "row_set_impact": [],
        "dispute_actions": [],
        "gate": {"mode": "warn", "result": "unavailable", "reasons": [reason]},
    }


def format_impact_comment(
    impact_report: dict[str, Any],
    *,
    pr: int | None = None,
    repository: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Render an ImpactReport into Markdown + structured value/row_set rows and dispute actions."""
    _ = kwargs
    overlay = impact_report.get("overlay") or {}
    pr_num = pr if pr is not None else overlay.get("pr")
    repo_name = repository or overlay.get("repository")
    as_of = impact_report.get("as_of")
    changes = list(impact_report.get("changes") or [])
    downstream = list(impact_report.get("downstream") or [])
    gate = dict(impact_report.get("gate") or {"mode": "warn", "result": "pass", "reasons": []})

    value_rows: list[dict[str, Any]] = []
    row_set_rows: list[dict[str, Any]] = []
    dispute_actions: list[dict[str, Any]] = []

    for item in downstream:
        row = _row_from_downstream(item)
        dispute_actions.append(row["dispute_action"])
        if row["impact"] == "row_set":
            row_set_rows.append(row)
        else:
            value_rows.append(row)

    title = f"### Lineage Impact Report (PR #{pr_num})" if pr_num is not None else "### Lineage Impact Report"
    if repo_name:
        title += f" — `{repo_name}`"

    lines: list[str] = [
        title,
        "",
        f"**Gate:** `{gate.get('mode', 'warn')}` -> **{gate.get('result', 'pass')}**",
    ]
    if as_of:
        lines.append(f"**As of:** `{as_of}`")
    if gate.get("reasons"):
        lines.append("**Reasons:** " + "; ".join(str(r) for r in gate["reasons"]))

    lines.extend(["", "#### Changed Elements"])
    if changes:
        lines.append("| Element | Kind | Class | From | To |")
        lines.append("|---|---|---|---|---|")
        for ch in changes:
            lines.append(
                f"| `{ch.get('element', '')}` | `{ch.get('kind', '')}` | `{ch.get('class', '')}` | "
                f"`{ch.get('from')}` | `{ch.get('to')}` |"
            )
    else:
        lines.append("_No element changes reported._")

    def _render_impact_section(heading: str, rows: list[dict[str, Any]]) -> None:
        lines.extend(["", f"#### {heading}"])
        if not rows:
            lines.append("_None._")
            return
        lines.append("| Target | Owner | Tier | State | Confidence | Personal | Feedback |")
        lines.append("|---|---|---|---|---|---|---|")
        for r in rows:
            tier_disp = f"T{r['tier']}" if r["tier"] is not None else "-"
            personal_disp = "personal (redacted)" if r["personal"] else "no"
            lines.append(
                f"| `{r['urn']}` | `{r['owner']}` | {tier_disp} | `{r['state']}` | "
                f"{r['confidence']:.2f} | {personal_disp} | this is wrong (`{r['edge_key']}`) |"
            )

    _render_impact_section("Value Impact", value_rows)
    _render_impact_section("Row-Set Impact", row_set_rows)

    markdown = "\n".join(lines)
    summary_msg = (
        f"Lineage impact report: {len(changes)} change(s), "
        f"{len(value_rows)} value impact, {len(row_set_rows)} row-set impact, "
        f"gate={gate.get('result', 'pass')}"
    )
    return {
        "pr": pr_num,
        "repository": repo_name,
        "as_of": as_of,
        "message": summary_msg,
        "markdown": markdown,
        "body": markdown,
        "changes": changes,
        "value_impact": value_rows,
        "row_set_impact": row_set_rows,
        "dispute_actions": dispute_actions,
        "gate": gate,
    }
