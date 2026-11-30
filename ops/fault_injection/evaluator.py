"""Deterministic alarm rule evaluator against ops/alarms/alarms.yaml (WP-53)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator, FormatChecker

OPS_DIR = Path(__file__).resolve().parent.parent
ALARMS_YAML = OPS_DIR / "alarms" / "alarms.yaml"
ALARMS_SCHEMA = OPS_DIR / "alarms" / "schema.json"
RUNBOOKS_YAML = OPS_DIR / "runbooks" / "runbooks.yaml"
RUNBOOKS_SCHEMA = OPS_DIR / "runbooks" / "schema.json"


def load_alarms_catalog(path: Path = ALARMS_YAML) -> dict[str, Any]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    schema = json.loads(ALARMS_SCHEMA.read_text(encoding="utf-8"))
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(data)
    return data


def load_runbooks_catalog(path: Path = RUNBOOKS_YAML) -> dict[str, Any]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    schema = json.loads(RUNBOOKS_SCHEMA.read_text(encoding="utf-8"))
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(data)
    return data


def _compare(value: float, comparator: str, threshold: float) -> bool:
    if comparator == "gt":
        return value > threshold
    if comparator == "gte":
        return value >= threshold
    if comparator == "lt":
        return value < threshold
    if comparator == "lte":
        return value <= threshold
    if comparator == "eq":
        return value == threshold
    raise ValueError(f"Unsupported comparator: {comparator}")


def evaluate_alarm(
    alarm: dict[str, Any],
    metrics: dict[str, float | int],
    *,
    detection_seconds: float,
) -> dict[str, Any]:
    """Evaluate one alarm definition against a metric snapshot."""
    if detection_seconds <= 0:
        raise ValueError("detection_seconds must be positive")
    triggered = False
    triggered_by: list[str] = []

    primary_metric = alarm["metric"]
    if primary_metric in metrics:
        val = float(metrics[primary_metric])
        if _compare(val, alarm["comparator"], float(alarm["threshold"])):
            triggered = True
            triggered_by.append(f"{primary_metric}={val}")

    for cond in alarm.get("secondary_conditions", []):
        m_name = cond["metric"]
        if m_name in metrics:
            val = float(metrics[m_name])
            if _compare(val, cond["comparator"], float(cond["threshold"])):
                triggered = True
                triggered_by.append(f"{m_name}={val}")

    window = int(alarm["evaluation_window_seconds"])
    within_5m = triggered and window <= 300 and detection_seconds <= 300.0
    return {
        "alarm_id": alarm["id"],
        "alarm_name": alarm["name"],
        "state": "ALARM" if triggered else "OK",
        "evaluation_window_seconds": window,
        "detection_seconds": round(float(detection_seconds), 4),
        "alarm_fired_within_5m": within_5m,
        "triggered_by": triggered_by,
        "runbook_id": alarm["runbook_id"],
        "runbook_step": alarm["runbook_step"],
        "fault_scenario_id": alarm["fault_scenario_id"],
    }


def evaluate_all_alarms(
    catalog: dict[str, Any],
    metrics: dict[str, float | int],
    *,
    detection_seconds: float,
) -> list[dict[str, Any]]:
    return [evaluate_alarm(alarm, metrics, detection_seconds=detection_seconds) for alarm in catalog["alarms"]]
