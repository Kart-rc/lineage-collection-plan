"""Fault-injection CLI and library runner emitting lineage-eval compatible reports (WP-53)."""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from lineage.evaluation import ZERO_OBSERVATIONS
from ops.fault_injection.evaluator import (
    ALARMS_YAML,
    RUNBOOKS_YAML,
    evaluate_alarm,
    load_alarms_catalog,
    load_runbooks_catalog,
)
from ops.fault_injection.scenarios import SCENARIO_REGISTRY


def _execute_and_evaluate(
    scenario_id: str,
    work_dir: Path,
    *,
    alarms_catalog: dict[str, Any],
    runbooks_catalog: dict[str, Any],
) -> dict[str, Any]:
    if scenario_id not in SCENARIO_REGISTRY:
        raise KeyError(f"Unknown fault scenario: {scenario_id}")

    scenario_dir = work_dir / scenario_id
    scenario_dir.mkdir(parents=True, exist_ok=True)
    raw = SCENARIO_REGISTRY[scenario_id](scenario_dir, runbooks_catalog)

    alarms_by_id = {a["id"]: a for a in alarms_catalog["alarms"]}
    alarm_evals = []
    for alarm_id in raw["expected_alarms"]:
        alarm_def = alarms_by_id[alarm_id]
        before = evaluate_alarm(alarm_def, raw["fault_metrics"], detection_seconds=raw["detection_seconds"])
        after = evaluate_alarm(alarm_def, raw["recovery_metrics"], detection_seconds=raw["detection_seconds"])
        alarm_evals.append({"before": before, "after": after})

    primary_eval = alarm_evals[0]["before"]
    all_fired_within_5m = all(item["before"]["alarm_fired_within_5m"] for item in alarm_evals)
    all_cleared = all(item["after"]["state"] == "OK" for item in alarm_evals)
    passed = bool(
        all_fired_within_5m
        and all_cleared
        and raw["service_restored"]
        and raw["blocked_producers"] == 0
        and raw["blocked_merges"] == 0
    )
    return {
        "scenario_id": scenario_id,
        "alarm_id": primary_eval["alarm_id"],
        "alarms_triggered": [item["before"]["alarm_id"] for item in alarm_evals],
        "runbook_id": primary_eval["runbook_id"],
        "runbook_step": primary_eval["runbook_step"],
        "exercised_runbook_steps": [list(pair) for pair in raw["exercised_runbook_steps"]],
        "detection_seconds": round(float(raw["detection_seconds"]), 4),
        "alarm_fired_within_5m": all_fired_within_5m,
        "alarms_cleared_after_recovery": all_cleared,
        "service_restored": raw["service_restored"],
        "blocked_producers": raw["blocked_producers"],
        "blocked_merges": raw["blocked_merges"],
        "passed": passed,
        "details": raw["details"],
    }


def run_scenario(
    scenario_id: str,
    work_dir: Path | None = None,
    *,
    alarms_path: Path = ALARMS_YAML,
    runbooks_path: Path = RUNBOOKS_YAML,
) -> dict[str, Any]:
    alarms_catalog = load_alarms_catalog(alarms_path)
    runbooks_catalog = load_runbooks_catalog(runbooks_path)
    cleanup = work_dir is None
    base_dir = (Path(tempfile.mkdtemp(prefix="lineage-fault-")) if work_dir is None else Path(work_dir)).resolve()
    try:
        return _execute_and_evaluate(
            scenario_id,
            base_dir,
            alarms_catalog=alarms_catalog,
            runbooks_catalog=runbooks_catalog,
        )
    finally:
        if cleanup:
            shutil.rmtree(base_dir, ignore_errors=True)


def run_all_scenarios(
    work_dir: Path | None = None,
    *,
    run_id: str | None = None,
    alarms_path: Path = ALARMS_YAML,
    runbooks_path: Path = RUNBOOKS_YAML,
) -> dict[str, Any]:
    alarms_catalog = load_alarms_catalog(alarms_path)
    runbooks_catalog = load_runbooks_catalog(runbooks_path)
    effective_run_id = run_id or ("wp53-fault-drill-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))

    cleanup = work_dir is None
    base_dir = (Path(tempfile.mkdtemp(prefix="lineage-fault-suite-")) if work_dir is None else Path(work_dir)).resolve()
    try:
        results = [
            _execute_and_evaluate(
                scenario_id,
                base_dir,
                alarms_catalog=alarms_catalog,
                runbooks_catalog=runbooks_catalog,
            )
            for scenario_id in SCENARIO_REGISTRY
        ]
    finally:
        if cleanup:
            shutil.rmtree(base_dir, ignore_errors=True)

    fault_scenarios = {
        "source_run_id": effective_run_id,
        "observations": [
            {"name": r["scenario_id"], "count": r["blocked_producers"] + r["blocked_merges"]}
            for r in results
        ],
    }
    Draft202012Validator(ZERO_OBSERVATIONS).validate(fault_scenarios)

    exercised_steps = {
        tuple(step)
        for r in results
        for step in r["exercised_runbook_steps"]
    }
    all_alarms_linked_and_exercised = all(
        (alarm["runbook_id"], alarm["runbook_step"]) in exercised_steps
        for alarm in alarms_catalog["alarms"]
    )
    all_passed = all(r["passed"] for r in results) and all_alarms_linked_and_exercised

    return {
        "schema_version": 1,
        "run_id": effective_run_id,
        "all_passed": all_passed,
        "all_alarms_linked_and_exercised": all_alarms_linked_and_exercised,
        "total_blocked_producers_or_merges": sum(o["count"] for o in fault_scenarios["observations"]),
        "scenarios": results,
        "fault_scenarios": fault_scenarios,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        default="all",
        choices=["all", *SCENARIO_REGISTRY.keys()],
        help="Fault scenario to execute (or 'all').",
    )
    parser.add_argument("--work-dir", type=Path, help="Optional workspace directory for temporary scenario state.")
    parser.add_argument("--out", type=Path, help="Optional output JSON report path.")
    parser.add_argument("--run-id", help="Optional run ID for lineage-eval fault_scenarios binding.")
    args = parser.parse_args(argv)

    if args.scenario == "all":
        report = run_all_scenarios(args.work_dir, run_id=args.run_id)
        ok = report["all_passed"]
    else:
        result = run_scenario(args.scenario, args.work_dir)
        report = result
        ok = result["passed"]

    encoded = json.dumps(report, indent=2)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(encoded + "\n", encoding="utf-8")
    print(encoded)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
