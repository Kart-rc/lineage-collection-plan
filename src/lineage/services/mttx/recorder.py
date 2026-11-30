"""MTTD and MTTR recorder with baseline comparison (WP-44, IR-9)."""
from __future__ import annotations

from datetime import datetime, timezone
from statistics import mean
from typing import Any, Mapping, Sequence


def _parse_dt(value: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Expected a timezone-aware ISO-8601 timestamp")
    dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include timezone information")
    return dt.astimezone(timezone.utc)


def _format_z(dt: datetime) -> str:
    utc = dt.astimezone(timezone.utc)
    if utc.microsecond == 0:
        return utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    return utc.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _extract_injection_at(change_event: Mapping[str, Any]) -> str:
    if not isinstance(change_event, Mapping):
        raise ValueError("change_event must be a mapping containing exact injection time 'at'")
    at_val = change_event.get("at")
    if not at_val and isinstance(change_event.get("change"), Mapping):
        at_val = change_event["change"].get("at")
    if not isinstance(at_val, str) or not at_val.strip():
        raise ValueError("change_event must provide exact injection timestamp 'at' (never estimated)")
    return _format_z(_parse_dt(at_val))


def _compute_metrics(row: Mapping[str, Any]) -> tuple[float | None, float | None, float | None]:
    landed = _parse_dt(str(row["bad_data_landed_at"])) if row.get("bad_data_landed_at") else None
    alert = _parse_dt(str(row["alert_fired_at"])) if row.get("alert_fired_at") else None
    cause = _parse_dt(str(row["cause_identified_at"])) if row.get("cause_identified_at") else None
    remediated = _parse_dt(str(row["remediation_completed_at"])) if row.get("remediation_completed_at") else None

    mttd = (alert - landed).total_seconds() if (landed is not None and alert is not None) else None
    identify = (cause - alert).total_seconds() if (alert is not None and cause is not None) else None
    mttr = (remediated - landed).total_seconds() if (landed is not None and remediated is not None) else None
    return mttd, identify, mttr


class MttxRecorder:
    """Record 4 incident lifecycle timestamps and compare MTTD/MTTR against baseline."""

    def __init__(self) -> None:
        self._records: dict[str, dict[str, Any]] = {}

    @property
    def records(self) -> list[dict[str, Any]]:
        return list(self._records.values())

    def record(
        self,
        incident_id: str,
        change_event: Mapping[str, Any],
        alert_fired_at: str | None,
        cause_identified_at: str | None,
        remediation_completed_at: str | None,
        *,
        baseline_without_lineage: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Record exact timestamps; bad_data_landed_at comes strictly from change_event['at']."""
        landed_str = _extract_injection_at(change_event)
        alert_str = _format_z(_parse_dt(alert_fired_at)) if alert_fired_at is not None else None
        cause_str = _format_z(_parse_dt(cause_identified_at)) if cause_identified_at is not None else None
        rem_str = _format_z(_parse_dt(remediation_completed_at)) if remediation_completed_at is not None else None

        entry: dict[str, Any] = {
            "incident_id": incident_id,
            "bad_data_landed_at": landed_str,
            "alert_fired_at": alert_str,
            "cause_identified_at": cause_str,
            "remediation_completed_at": rem_str,
        }
        mttd, identify, mttr = _compute_metrics(entry)
        entry["mttd_seconds"] = mttd
        entry["identify_seconds"] = identify
        entry["mttr_seconds"] = mttr
        entry["mttd_minutes"] = round(mttd / 60.0, 3) if mttd is not None else None
        entry["mttr_minutes"] = round(mttr / 60.0, 3) if mttr is not None else None

        if baseline_without_lineage is not None:
            entry["baseline_without_lineage"] = dict(baseline_without_lineage)

        self._records[incident_id] = entry
        return entry

    def compare_with_baseline(
        self,
        with_lineage: Sequence[Mapping[str, Any]],
        without_lineage: Sequence[Mapping[str, Any]],
    ) -> dict[str, Any]:
        """Compare MTTD and MTTR with lineage against a baseline replay without lineage."""
        with_by_id = {str(r["incident_id"]): dict(r) for r in with_lineage}
        without_by_id = {str(r["incident_id"]): dict(r) for r in without_lineage}
        ordered_ids = list(with_by_id.keys())
        for iid in without_by_id:
            if iid not in with_by_id:
                ordered_ids.append(iid)

        comparisons: list[dict[str, Any]] = []
        mttd_with_vals: list[float] = []
        mttd_without_vals: list[float] = []
        mttr_with_vals: list[float] = []
        mttr_without_vals: list[float] = []

        for iid in ordered_ids:
            w_row = with_by_id.get(iid)
            wo_row = without_by_id.get(iid)

            w_mttd, _, w_mttr = _compute_metrics(w_row) if w_row else (None, None, None)
            if w_row and w_row.get("mttd_seconds") is not None:
                w_mttd = float(w_row["mttd_seconds"])
            if w_row and w_row.get("mttr_seconds") is not None:
                w_mttr = float(w_row["mttr_seconds"])

            wo_mttd, _, wo_mttr = _compute_metrics(wo_row) if wo_row else (None, None, None)
            if wo_row and wo_row.get("mttd_seconds") is not None:
                wo_mttd = float(wo_row["mttd_seconds"])
            if wo_row and wo_row.get("mttr_seconds") is not None:
                wo_mttr = float(wo_row["mttr_seconds"])

            if w_mttd is not None:
                mttd_with_vals.append(w_mttd)
            if wo_mttd is not None:
                mttd_without_vals.append(wo_mttd)
            if w_mttr is not None:
                mttr_with_vals.append(w_mttr)
            if wo_mttr is not None:
                mttr_without_vals.append(wo_mttr)

            mttd_reduction = (wo_mttd - w_mttd) if (w_mttd is not None and wo_mttd is not None) else None
            mttr_reduction = (wo_mttr - w_mttr) if (w_mttr is not None and wo_mttr is not None) else None

            comparisons.append(
                {
                    "incident_id": iid,
                    "with_lineage": {
                        "mttd_seconds": w_mttd,
                        "mttr_seconds": w_mttr,
                    },
                    "without_lineage": {
                        "mttd_seconds": wo_mttd,
                        "mttr_seconds": wo_mttr,
                    },
                    "mttd_improvement_seconds": mttd_reduction,
                    "mttr_improvement_seconds": mttr_reduction,
                }
            )

        mean_mttd_w = round(mean(mttd_with_vals), 3) if mttd_with_vals else None
        mean_mttd_wo = round(mean(mttd_without_vals), 3) if mttd_without_vals else None
        mean_mttr_w = round(mean(mttr_with_vals), 3) if mttr_with_vals else None
        mean_mttr_wo = round(mean(mttr_without_vals), 3) if mttr_without_vals else None

        return {
            "incidents": comparisons,
            "summary": {
                "incident_count": len(comparisons),
                "mean_mttd_with_lineage_seconds": mean_mttd_w,
                "mean_mttd_without_lineage_seconds": mean_mttd_wo,
                "mean_mttd_reduction_seconds": (
                    round(mean_mttd_wo - mean_mttd_w, 3)
                    if (mean_mttd_w is not None and mean_mttd_wo is not None)
                    else None
                ),
                "mean_mttr_with_lineage_seconds": mean_mttr_w,
                "mean_mttr_without_lineage_seconds": mean_mttr_wo,
                "mean_mttr_reduction_seconds": (
                    round(mean_mttr_wo - mean_mttr_w, 3)
                    if (mean_mttr_w is not None and mean_mttr_wo is not None)
                    else None
                ),
            },
        }
