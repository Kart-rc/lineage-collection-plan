"""Fault-injection alarm evaluator and 5-scenario runner (WP-53)."""
from .evaluator import evaluate_alarm, evaluate_all_alarms, load_alarms_catalog, load_runbooks_catalog

__all__ = [
    "evaluate_alarm",
    "evaluate_all_alarms",
    "load_alarms_catalog",
    "load_runbooks_catalog",
    "run_all_scenarios",
    "run_scenario",
]


def __getattr__(name: str):
    if name in {"run_all_scenarios", "run_scenario"}:
        from . import runner

        return getattr(runner, name)
    raise AttributeError(name)
