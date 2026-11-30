"""Twin metric check runner emitting envelope-v2 QUALITY_ASSERTION events (WP-39, D26, D38)."""
from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import re
from typing import Any, Mapping, Sequence

import yaml

from lineage.config import parameters
from lineage.evidence import validate_event
from lineage.urn import normalize

DEFAULT_PRODUCER = "lineage-collectors/checks@0.1.0"
_DURATION_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(s|m|h)?\s*$")
_COND_RE = re.compile(
    r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(<=|>=|<|>|==)\s*(\d+(?:\.\d+)?)(ms|s|m)?\s*$"
)
_OPS = {
    "<": float.__lt__,
    ">": float.__gt__,
    "<=": float.__le__,
    ">=": float.__ge__,
    "==": float.__eq__,
}


def _parse_duration_seconds(value: str | int | float | None, default_seconds: int) -> int:
    if value is None:
        return default_seconds
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    match = _DURATION_RE.match(str(value))
    if not match:
        raise ValueError(f"Invalid duration specification: {value!r}")
    amount = float(match.group(1))
    unit = match.group(2) or "s"
    scale = {"s": 1, "m": 60, "h": 3600}[unit]
    return int(round(amount * scale))


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    else:
        raise ValueError(f"Expected ISO timestamp, got {type(value).__name__}")
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include a timezone")
    return dt.astimezone(timezone.utc)


def _iso_utc(dt: datetime) -> str:
    utc = dt.astimezone(timezone.utc)
    if utc.microsecond:
        return utc.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return utc.isoformat(timespec="seconds").replace("+00:00", "Z")


def _load_checks_config(checks_config: Mapping[str, Any] | str | Path) -> dict[str, Any]:
    if isinstance(checks_config, (str, Path)):
        raw = yaml.safe_load(Path(checks_config).read_text(encoding="utf-8"))
        if not isinstance(raw, Mapping):
            raise ValueError("checks_config file must decode to a mapping")
        return dict(raw)
    if isinstance(checks_config, Mapping):
        return dict(checks_config)
    raise TypeError(f"Unsupported checks_config type: {type(checks_config).__name__}")


def _sanitize_values(values: Mapping[str, Any] | None) -> dict[str, int | float | None] | None:
    if values is None:
        return None
    out: dict[str, int | float | None] = {}
    for key, val in values.items():
        if val is None:
            out[str(key)] = None
        elif isinstance(val, bool):
            continue
        elif isinstance(val, int):
            out[str(key)] = val
        elif isinstance(val, float):
            out[str(key)] = val if math.isfinite(val) else None
    return out


def _values_for_eval(values: Mapping[str, Any] | None) -> dict[str, float | None] | None:
    if values is None:
        return None
    out: dict[str, float | None] = {}
    for key, val in values.items():
        if val is None or isinstance(val, bool):
            out[str(key)] = None
        elif isinstance(val, (int, float)):
            fval = float(val)
            if str(key) in ("p95", "p95_ms") and fval == float("inf"):
                out[str(key)] = fval
            else:
                out[str(key)] = fval if math.isfinite(fval) else None
    if "p95_ms" in out and "p95" not in out:
        out["p95"] = out["p95_ms"]
    return out


def eval_condition(expr: str, values: Mapping[str, Any] | None) -> bool | None:
    """Evaluate a check's ``fail_if`` expression against metric values.

    Returns ``True`` (fail), ``False`` (pass), or ``None`` (insufficient data).
    Thresholds with trailing ``s`` are converted to milliseconds to match ``p95``.
    """
    val_map = _values_for_eval(values)
    if val_map is None:
        return None

    def _eval_term(term_str: str) -> bool | None:
        match = _COND_RE.match(term_str)
        if not match:
            raise ValueError(f"Cannot parse condition term: {term_str!r}")
        name, op, num, unit = match.groups()
        if name not in val_map or val_map[name] is None:
            return None
        scale = {"ms": 1.0, "s": 1000.0, "m": 60000.0, None: 1.0}[unit]
        threshold = float(num) * scale
        return _OPS[op](float(val_map[name]), threshold)

    if " and " in expr:
        results = [_eval_term(t) for t in expr.split(" and ")]
        if any(r is False for r in results):
            return False
        if any(r is None for r in results):
            return None
        return True

    results = [_eval_term(t) for t in expr.split(" or ")]
    if any(r is True for r in results):
        return True
    if any(r is None for r in results):
        return None
    return False


def _build_assertion_event(
    check_def: Mapping[str, Any],
    *,
    result: str,
    window_start: datetime,
    window_end: datetime,
    values: Mapping[str, Any] | None = None,
    producer: str = DEFAULT_PRODUCER,
) -> dict[str, Any]:
    assertion: dict[str, Any] = {
        "check": str(check_def["id"]),
        "node": normalize(str(check_def["node"])),
        "result": result,
        "window": {
            "start": _iso_utc(window_start),
            "end": _iso_utc(window_end),
        },
    }
    if check_def.get("reader"):
        assertion["reader"] = normalize(str(check_def["reader"]))
    sanitized = _sanitize_values(values)
    if sanitized is not None:
        assertion["values"] = sanitized
    if check_def.get("fail_if"):
        assertion["rule"] = str(check_def["fail_if"])

    event = {
        "schemaVersion": "2",
        "eventType": "QUALITY_ASSERTION",
        "eventTime": _iso_utc(window_end),
        "producer": producer,
        "assertion": assertion,
    }
    validate_event(event)
    return event


def _otlp_attrs(items: Sequence[Mapping[str, Any]] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items or ():
        key = item.get("key")
        value = item.get("value") or {}
        if key and isinstance(value, Mapping) and value:
            raw = next(iter(value.values()))
            if raw is not None:
                out[str(key)] = str(raw)
    return out


def _load_otlp_series(metrics_path: Path, metric_names: set[str]) -> dict[tuple[str, frozenset[tuple[str, str]]], list[tuple[float, Any]]]:
    series: dict[tuple[str, frozenset[tuple[str, str]]], list[tuple[float, Any]]] = defaultdict(list)
    with metrics_path.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            try:
                doc = json.loads(line)
            except ValueError:
                continue
            for rm in doc.get("resourceMetrics", ()):
                res = _otlp_attrs(rm.get("resource", {}).get("attributes"))
                for sm in rm.get("scopeMetrics", ()):
                    for metric in sm.get("metrics", ()):
                        name = metric.get("name")
                        if name not in metric_names:
                            continue
                        body = metric.get("sum") or metric.get("gauge") or metric.get("histogram") or {}
                        for dp in body.get("dataPoints", ()):
                            attrs = {**res, **_otlp_attrs(dp.get("attributes"))}
                            attrs.pop("collector.instance.id", None)
                            ts = int(dp["timeUnixNano"]) / 1e9
                            if "histogram" in metric:
                                val: Any = (
                                    int(dp.get("count", 0)),
                                    [int(x) for x in dp.get("bucketCounts", ())],
                                    [float(b) for b in dp.get("explicitBounds", ())],
                                )
                            else:
                                raw_val = dp.get("asInt", dp.get("asDouble", 0))
                                val = float(raw_val or 0)
                            key = (name, frozenset(attrs.items()))
                            series[key].append((ts, val))
    for pts in series.values():
        pts.sort(key=lambda pair: pair[0])
    return series


def _at(points: Sequence[tuple[float, Any]], t_sec: float) -> Any:
    last = None
    for ts, val in points:
        if ts > t_sec:
            break
        last = val
    return last


def _matching_series(
    series: Mapping[tuple[str, frozenset[tuple[str, str]]], list[tuple[float, Any]]],
    metric: str,
    where: Mapping[str, Any] | None,
) -> dict[tuple[str, frozenset[tuple[str, str]]], list[tuple[float, Any]]]:
    want = {(str(k), str(v)) for k, v in (where or {}).items()}
    return {k: pts for k, pts in series.items() if k[0] == metric and want <= k[1]}


def _evaluate_otlp_check_at(
    check: Mapping[str, Any],
    series: Mapping[tuple[str, frozenset[tuple[str, str]]], list[tuple[float, Any]]],
    t_sec: float,
    window_s: int,
    baseline_s: int,
    default_min_events: int,
) -> tuple[dict[str, Any] | None, bool | None, int]:
    sel = _matching_series(series, check["metric"], check.get("where"))
    if not sel:
        return None, None, window_s
    metric = check["metric"]
    used_window = window_s

    def total(when: float, key_pred=None) -> float | None:
        vals = [_at(pts, when) for k, pts in sel.items() if key_pred is None or key_pred(k)]
        if all(v is None for v in vals):
            return None
        return sum(float(v) for v in vals if v is not None)

    if metric in ("kafka.partition.current_offset", "postgresql.operations"):
        w = window_s
        min_events = int(check.get("min_events", default_min_events))
        while True:
            now, w0, b0 = total(t_sec), total(t_sec - w), total(t_sec - w - baseline_s)
            if None in (now, w0, b0) or now < w0 or w0 < b0:
                return None, None, w
            base = (w0 - b0) / (baseline_s / 60.0)
            if base * (w / 60.0) >= min_events or w >= baseline_s:
                break
            w += 60
        used_window = w
        rate = (now - w0) / (w / 60.0)
        values: dict[str, Any] = {
            "window_min": w // 60,
            "per_min": round(rate, 2),
            "baseline_per_min": round(base, 2),
            "rate_ratio": round(rate / base, 2) if base else None,
        }
        if values["rate_ratio"] is None or base * (w / 60.0) < min_events:
            return values, None, used_window
    elif metric == "kafka.consumer_group.lag_sum":
        vals = [float(v) for pts in sel.values() for ts, v in pts if t_sec - window_s < ts <= t_sec]
        if not vals:
            return None, None, used_window
        values = {"value": max(vals)}
    elif metric == "traces.span.metrics.calls":
        err_pred = lambda k: ("status.code", "STATUS_CODE_ERROR") in k[1]
        a_now, a_w0 = total(t_sec), total(t_sec - window_s)
        e_now, e_w0 = total(t_sec, err_pred) or 0.0, total(t_sec - window_s, err_pred) or 0.0
        if a_now is None or a_w0 is None or (a_now - a_w0) <= 0:
            return None, None, used_window
        calls = int(a_now - a_w0)
        errors = int(e_now - e_w0)
        values = {
            "calls": calls,
            "errors": errors,
            "error_share": round(errors / calls, 3),
        }
    elif metric == "traces.span.metrics.duration":
        buckets: list[int] | None = None
        bounds: list[float] | None = None
        for pts in sel.values():
            now, w0 = _at(pts, t_sec), _at(pts, t_sec - window_s)
            if now is None or w0 is None:
                continue
            delta = [x - y for x, y in zip(now[1], w0[1])]
            buckets = delta if buckets is None else [x + y for x, y in zip(buckets, delta)]
            bounds = now[2]
        if not buckets or sum(buckets) == 0:
            return None, None, used_window
        total_n = sum(buckets)
        running = 0
        p95 = float("inf")
        for idx, cnt in enumerate(buckets):
            running += cnt
            if running >= 0.95 * total_n:
                p95 = bounds[idx] if bounds is not None and idx < len(bounds) else float("inf")
                break
        values = {"calls": total_n, "p95": p95}
    else:
        return None, None, used_window

    failed = eval_condition(check["fail_if"], values)
    return values, failed, used_window


def _evaluate_checks_run_dict(
    cfg: Mapping[str, Any],
    checks_run: Mapping[str, Any],
    *,
    at: str | None = None,
    default_window_s: int,
    producer: str,
) -> list[dict[str, Any]]:
    checks_by_id = {c["id"]: c for c in cfg.get("checks", ()) if c.get("id")}
    base_date: str | None = None
    for ev in checks_run.get("events") or ():
        if isinstance(ev, Mapping) and isinstance(ev.get("at"), str) and "T" in ev["at"]:
            base_date = _parse_ts(ev["at"]).date().isoformat()
            break
    raw_date = checks_run.get("date") or checks_run.get("base_date")
    if base_date is None and isinstance(raw_date, str) and raw_date.strip():
        base_date = raw_date.strip()
    if base_date is None and at is not None:
        base_date = _parse_ts(at).date().isoformat()

    out: list[dict[str, Any]] = []
    for row in checks_run.get("windows") or ():
        if not isinstance(row, Mapping):
            continue
        cid = row.get("check")
        check_def = checks_by_id.get(cid)
        if check_def is None:
            continue
        at_str = str(row["at"])
        if "T" in at_str:
            end_dt = _parse_ts(at_str)
        elif base_date is not None:
            end_dt = _parse_ts(f"{base_date}T{at_str}Z")
        else:
            raise ValueError("Time-only window 'at' requires 'events' with ISO date or explicit 'at' date")
        raw_values = row.get("values")
        w_sec = default_window_s
        if isinstance(raw_values, Mapping) and isinstance(raw_values.get("window_min"), (int, float)):
            w_sec = int(raw_values["window_min"]) * 60
        start_dt = end_dt - timedelta(seconds=w_sec)
        failed = row.get("failed")
        if failed is None and "failed" not in row and raw_values is not None and check_def.get("fail_if"):
            failed = eval_condition(check_def["fail_if"], raw_values)
        result = "fail" if failed is True else ("pass" if failed is False else "no_data")
        out.append(
            _build_assertion_event(
                check_def,
                result=result,
                window_start=start_dt,
                window_end=end_dt,
                values=raw_values,
                producer=producer,
            )
        )
    return out


def _evaluate_summary_metrics_dict(
    cfg: Mapping[str, Any],
    payload: Mapping[str, Any],
    *,
    at: str | None,
    window_s: int,
    default_min_events: int,
    producer: str,
) -> list[dict[str, Any]]:
    win_raw = payload.get("window") or {}
    if win_raw.get("start") and win_raw.get("end"):
        start_dt = _parse_ts(win_raw["start"])
        end_dt = _parse_ts(win_raw["end"])
    elif at is not None:
        end_dt = _parse_ts(at)
        start_dt = end_dt - timedelta(seconds=window_s)
    else:
        raise ValueError("Summary metrics payload must provide 'window' or 'at'")

    metrics_map = payload.get("metrics") or {}
    out: list[dict[str, Any]] = []
    for check_def in cfg.get("checks", ()):
        cid = check_def["id"]
        raw_vals = metrics_map.get(cid)
        if raw_vals is None:
            out.append(
                _build_assertion_event(
                    check_def,
                    result="no_data",
                    window_start=start_dt,
                    window_end=end_dt,
                    values=None,
                    producer=producer,
                )
            )
            continue
        vals = dict(raw_vals)
        if "p95_ms" in vals and "p95" not in vals:
            vals["p95"] = vals["p95_ms"]
        min_ev = int(check_def.get("min_events", default_min_events))
        is_rate = check_def.get("metric") in ("kafka.partition.current_offset", "postgresql.operations")
        events_count = vals.get("events", vals.get("calls"))
        if is_rate and events_count is not None and float(events_count) < min_ev:
            failed: bool | None = None
        else:
            failed = eval_condition(check_def["fail_if"], vals)
        result = "fail" if failed is True else ("pass" if failed is False else "no_data")
        out.append(
            _build_assertion_event(
                check_def,
                result=result,
                window_start=start_dt,
                window_end=end_dt,
                values=vals,
                producer=producer,
            )
        )
    return out


def _sample_matches(sample: Mapping[str, Any], metric: str, where: Mapping[str, Any] | None) -> bool:
    if sample.get("metric") != metric:
        return False
    labels = sample.get("labels") or {}
    for k, v in (where or {}).items():
        if str(labels.get(k)) != str(v):
            return False
    return True


def _is_cumulative_counter(pts: Sequence[tuple[float, float]]) -> bool:
    if len(pts) < 2:
        return False
    return all(pts[i][1] >= pts[i - 1][1] for i in range(1, len(pts))) and pts[-1][1] > pts[0][1]


def _evaluate_samples_list(
    cfg: Mapping[str, Any],
    samples: Sequence[Mapping[str, Any]],
    *,
    at: str | None,
    window_s: int,
    baseline_s: int,
    default_min_events: int,
    producer: str,
) -> list[dict[str, Any]]:
    parsed_samples: list[tuple[float, Mapping[str, Any]]] = []
    for item in samples:
        if not isinstance(item, Mapping):
            continue
        ts_raw = item.get("ts") or item.get("at") or item.get("timestamp")
        if ts_raw is None:
            continue
        parsed_samples.append((_parse_ts(ts_raw).timestamp(), item))
    parsed_samples.sort(key=lambda pair: pair[0])

    if at is not None:
        end_dt = _parse_ts(at)
    elif parsed_samples:
        end_dt = datetime.fromtimestamp(parsed_samples[-1][0], tz=timezone.utc)
    else:
        raise ValueError("Cannot evaluate empty samples list without 'at' timestamp")
    t_sec = end_dt.timestamp()

    out: list[dict[str, Any]] = []
    for check_def in cfg.get("checks", ()):
        metric = check_def["metric"]
        where = check_def.get("where")
        matched = [(ts, s) for ts, s in parsed_samples if ts <= t_sec and _sample_matches(s, metric, where)]
        used_w = window_s
        values: dict[str, Any] | None = None
        failed: bool | None = None

        if not matched:
            out.append(
                _build_assertion_event(
                    check_def,
                    result="no_data",
                    window_start=end_dt - timedelta(seconds=used_w),
                    window_end=end_dt,
                    values=None,
                    producer=producer,
                )
            )
            continue

        if metric in ("kafka.partition.current_offset", "postgresql.operations"):
            min_events = int(check_def.get("min_events", default_min_events))
            by_series: dict[frozenset[tuple[str, str]], list[tuple[float, float]]] = defaultdict(list)
            for ts, s in matched:
                if s.get("value") is None:
                    continue
                val = float(s["value"])
                if not math.isfinite(val):
                    continue
                lbls = frozenset((str(k), str(v)) for k, v in (s.get("labels") or {}).items())
                by_series[lbls].append((ts, val))

            if by_series:
                use_cumulative = (
                    all(_is_cumulative_counter(pts) for pts in by_series.values())
                    and min(pts[0][0] for pts in by_series.values()) <= t_sec - window_s - baseline_s
                )
                if use_cumulative:
                    series_map = {(metric, lbls): [(ts, v) for ts, v in pts] for lbls, pts in by_series.items()}
                    values, failed, used_w = _evaluate_otlp_check_at(
                        check_def, series_map, t_sec, window_s, baseline_s, default_min_events
                    )
                else:
                    # Per-minute delta/count samples (e.g. 10 samples at 14:10..14:19 for at=14:20)
                    per_ts: dict[float, float] = defaultdict(float)
                    for ts, s in matched:
                        if s.get("value") is None:
                            continue
                        val = float(s["value"])
                        if not math.isfinite(val):
                            continue
                        per_ts[ts] += val
                    pts = sorted(per_ts.items())
                    has_exact_end = any(abs(ts - t_sec) < 1e-6 for ts, _ in pts)

                    def _window_pts(w_sec: int) -> list[tuple[float, float]]:
                        w_start = t_sec - w_sec
                        if has_exact_end:
                            return [(ts, v) for ts, v in pts if w_start < ts <= t_sec]
                        return [(ts, v) for ts, v in pts if w_start <= ts < t_sec]

                    def _base_pts(w_sec: int) -> list[tuple[float, float]]:
                        w_start = t_sec - w_sec
                        b_start = w_start - baseline_s
                        if has_exact_end:
                            return [(ts, v) for ts, v in pts if b_start < ts <= w_start]
                        return [(ts, v) for ts, v in pts if b_start <= ts < w_start]

                    w = window_s
                    base_rate: float | None = None
                    win_rate: float | None = None
                    while True:
                        w_pts = _window_pts(w)
                        b_pts = _base_pts(w)
                        if not b_pts:
                            # Fallback to earlier baseline points in [t - baseline_s, t) excluding window if none before w_start
                            b_pts = [(ts, v) for ts, v in pts if t_sec - baseline_s <= ts < t_sec - w]
                        if not w_pts:
                            values, failed, used_w = None, None, w
                            break
                        win_rate = sum(v for _, v in w_pts) / (w / 60.0)
                        if b_pts:
                            w_start = t_sec - w
                            earliest = min(ts for ts, _ in b_pts)
                            b_span_min = max(1.0, min(baseline_s / 60.0, (w_start - earliest) / 60.0))
                            # If points are aligned with 1m spacing, ensure denominator matches count when exact
                            if not has_exact_end and len(b_pts) > b_span_min:
                                b_span_min = float(len(b_pts))
                            base_rate = sum(v for _, v in b_pts) / b_span_min
                        else:
                            base_rate = win_rate
                        if base_rate * (w / 60.0) >= min_events or w >= baseline_s:
                            break
                        w += 60
                    used_w = w
                    if win_rate is not None and base_rate is not None:
                        values = {
                            "window_min": w // 60,
                            "per_min": round(win_rate, 2),
                            "baseline_per_min": round(base_rate, 2),
                            "rate_ratio": round(win_rate / base_rate, 2) if base_rate else None,
                        }
                        if values["rate_ratio"] is None or base_rate * (w / 60.0) < min_events:
                            failed = None
                        else:
                            failed = eval_condition(check_def["fail_if"], values)

        elif metric == "kafka.consumer_group.lag_sum":
            vals = [
                float(s["value"])
                for ts, s in matched
                if t_sec - window_s <= ts <= t_sec
                and s.get("value") is not None
                and math.isfinite(float(s["value"]))
            ]
            if vals:
                values = {"value": max(vals)}
                failed = eval_condition(check_def["fail_if"], values)

        elif metric == "traces.span.metrics.calls":
            in_win = [(ts, s) for ts, s in matched if t_sec - window_s <= ts <= t_sec]
            if in_win:
                precomputed = [
                    float(s["error_share"])
                    for _ts, s in in_win
                    if "error_share" in s
                    and "value" not in s
                    and s["error_share"] is not None
                    and math.isfinite(float(s["error_share"]))
                ]
                if precomputed:
                    values = {"error_share": precomputed[-1]}
                    failed = eval_condition(check_def["fail_if"], values)
                else:
                    total_calls = 0.0
                    err_calls = 0.0
                    for _ts, s in in_win:
                        if s.get("value") is None:
                            continue
                        val = float(s["value"])
                        if not math.isfinite(val):
                            continue
                        total_calls += val
                        status = str((s.get("labels") or {}).get("status.code", ""))
                        if status == "STATUS_CODE_ERROR":
                            err_calls += val
                    if total_calls > 0:
                        values = {
                            "calls": int(round(total_calls)),
                            "errors": int(round(err_calls)),
                            "error_share": round(err_calls / total_calls, 3),
                        }
                        failed = eval_condition(check_def["fail_if"], values)

        elif metric == "traces.span.metrics.duration":
            in_win = [(ts, s) for ts, s in matched if t_sec - window_s <= ts <= t_sec]
            if in_win:
                p95_vals = []
                for _ts, s in in_win:
                    raw_p95: float | None = None
                    if s.get("p95_ms") is not None:
                        raw_p95 = float(s["p95_ms"])
                    elif s.get("p95") is not None:
                        raw_p95 = float(s["p95"])
                    elif s.get("value") is not None:
                        raw_p95 = float(s["value"])
                    if raw_p95 is not None and (math.isfinite(raw_p95) or raw_p95 > 0):
                        p95_vals.append(raw_p95)
                if p95_vals:
                    p95 = max(p95_vals)
                    values = {"p95": p95}
                    failed = eval_condition(check_def["fail_if"], values)

        result = "fail" if failed is True else ("pass" if failed is False else "no_data")
        out.append(
            _build_assertion_event(
                check_def,
                result=result,
                window_start=end_dt - timedelta(seconds=used_w),
                window_end=end_dt,
                values=values,
                producer=producer,
            )
        )
    return out


def evaluate_capture(
    checks_config: Mapping[str, Any] | str | Path,
    capture_path: str | Path,
    *,
    at: str | None = None,
    window: str | int | None = None,
    baseline: str | int | None = None,
    min_events: int | None = None,
    producer: str = DEFAULT_PRODUCER,
) -> list[dict[str, Any]]:
    """Evaluate ``checks.yaml`` over an OTLP ``metrics.jsonl`` file or capture directory."""
    cfg = _load_checks_config(checks_config)
    param_checks = parameters().get("checks", {})
    window_s = _parse_duration_seconds(window if window is not None else cfg.get("window"), _parse_duration_seconds(param_checks.get("window"), 120))
    baseline_s = _parse_duration_seconds(baseline if baseline is not None else cfg.get("baseline"), _parse_duration_seconds(param_checks.get("baseline"), 600))
    step_s = _parse_duration_seconds(param_checks.get("evaluate_every"), 60)
    default_min_events = int(min_events if min_events is not None else param_checks.get("min_events_for_rate_checks", 20))

    path = Path(capture_path)
    metrics_file = path / "metrics.jsonl" if path.is_dir() else path
    if not metrics_file.is_file():
        raise FileNotFoundError(f"OTLP metrics file not found: {metrics_file}")

    names = {c["metric"] for c in cfg.get("checks", ()) if c.get("metric")}
    series = _load_otlp_series(metrics_file, names)
    times = [ts for pts in series.values() for ts, _ in pts]
    if not times:
        return []

    if at is not None:
        eval_points = [_parse_ts(at).timestamp()]
    else:
        t0, t1 = min(times), max(times)
        eval_points = []
        t = t0 + window_s + baseline_s
        while t <= t1:
            eval_points.append(t)
            t += step_s

    out: list[dict[str, Any]] = []
    for t_sec in eval_points:
        end_dt = datetime.fromtimestamp(t_sec, tz=timezone.utc)
        for check_def in cfg.get("checks", ()):
            if not check_def.get("metric"):
                continue
            values, failed, used_w = _evaluate_otlp_check_at(
                check_def, series, t_sec, window_s, baseline_s, default_min_events
            )
            result = "fail" if failed is True else ("pass" if failed is False else "no_data")
            out.append(
                _build_assertion_event(
                    check_def,
                    result=result,
                    window_start=end_dt - timedelta(seconds=used_w),
                    window_end=end_dt,
                    values=values,
                    producer=producer,
                )
            )
    return out


def evaluate_checks(
    checks_config: Mapping[str, Any] | str | Path,
    metrics_input: Any,
    *,
    at: str | None = None,
    window: str | int | None = None,
    baseline: str | int | None = None,
    min_events: int | None = None,
    producer: str = DEFAULT_PRODUCER,
) -> list[dict[str, Any]]:
    """Evaluate ``checks.yaml`` against capture runs, summary dicts, sample lists, or OTLP captures.

    Every returned item is a schema-validated envelope-v2 ``QUALITY_ASSERTION`` dict.
    """
    cfg = _load_checks_config(checks_config)
    param_checks = parameters().get("checks", {})
    window_s = _parse_duration_seconds(window if window is not None else cfg.get("window"), _parse_duration_seconds(param_checks.get("window"), 120))
    baseline_s = _parse_duration_seconds(baseline if baseline is not None else cfg.get("baseline"), _parse_duration_seconds(param_checks.get("baseline"), 600))
    default_min_events = int(min_events if min_events is not None else param_checks.get("min_events_for_rate_checks", 20))

    if isinstance(metrics_input, (str, Path)):
        p = Path(metrics_input)
        if p.is_file() and p.suffix == ".json":
            loaded = json.loads(p.read_text(encoding="utf-8"))
            return evaluate_checks(
                cfg,
                loaded,
                at=at,
                window=window,
                baseline=baseline,
                min_events=min_events,
                producer=producer,
            )
        return evaluate_capture(
            cfg,
            p,
            at=at,
            window=window,
            baseline=baseline,
            min_events=min_events,
            producer=producer,
        )

    if isinstance(metrics_input, Mapping):
        if "windows" in metrics_input:
            return _evaluate_checks_run_dict(cfg, metrics_input, at=at, default_window_s=window_s, producer=producer)
        if "metrics" in metrics_input:
            return _evaluate_summary_metrics_dict(
                cfg,
                metrics_input,
                at=at,
                window_s=window_s,
                default_min_events=default_min_events,
                producer=producer,
            )
        raise ValueError("Unsupported metrics_input mapping: expected 'windows' or 'metrics'")

    if isinstance(metrics_input, Sequence):
        return _evaluate_samples_list(
            cfg,
            metrics_input,
            at=at,
            window_s=window_s,
            baseline_s=baseline_s,
            default_min_events=default_min_events,
            producer=producer,
        )

    raise TypeError(f"Unsupported metrics_input type: {type(metrics_input).__name__}")


run_checks = evaluate_checks


def detect_coverage_gaps(
    incident: Mapping[str, Any],
    *,
    checks_config: Mapping[str, Any] | str | Path | None = None,
    check_results: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Record undetected/silent incidents and emit an actionable coverage-gap finding (D38, S-IR-18/19)."""
    inc_id = str(incident.get("id") or "")
    has_failure = False
    parsed_dts: list[datetime] = []
    raw_times: list[str] = []
    failing_checks: list[str] = []
    for item in check_results:
        if not isinstance(item, Mapping):
            continue
        ts_str = ""
        if item.get("eventType") == "QUALITY_ASSERTION" and isinstance(item.get("assertion"), Mapping):
            a = item["assertion"]
            if a.get("result") == "fail":
                has_failure = True
                ts_str = str(item.get("eventTime") or a.get("window", {}).get("end") or "").strip()
                failing_checks.append(str(a.get("check") or ""))
        elif item.get("result") == "fail" or item.get("failed") is True:
            has_failure = True
            ts_str = str(item.get("eventTime") or item.get("at") or "").strip()
            failing_checks.append(str(item.get("check") or ""))
        if ts_str:
            try:
                parsed_dts.append(_parse_ts(ts_str))
            except ValueError:
                raw_times.append(ts_str)

    if has_failure:
        earliest = _iso_utc(min(parsed_dts)) if parsed_dts else (min(raw_times) if raw_times else None)
        return {
            "incident_id": inc_id,
            "family": incident.get("family"),
            "detected": True,
            "detection_time": earliest,
            "failing_checks": sorted(set(failing_checks)),
            "finding": None,
            "requires_fresh_run_validation": False,
        }

    cfg_catches = []
    if checks_config is not None:
        cfg = _load_checks_config(checks_config)
        cfg_catches = [c["id"] for c in cfg.get("checks", ()) if inc_id and inc_id in (c.get("catches") or ())]

    flag = incident.get("flag") or incident.get("change") or "unknown_change"
    injected_at = incident.get("injected_at") or "unknown_node"
    walk_note = incident.get("lineage_walk") or ""
    downstream = incident.get("downstream_effect") or ""
    true_cause = incident.get("true_cause") or ""
    detail_parts = [p for p in (true_cause, downstream, walk_note) if p]
    detail_text = "; ".join(detail_parts)
    finding = (
        f"Coverage gap for undetected incident {inc_id} ({flag} at {injected_at}): "
        f"no check fired ({detail_text}). "
        "Any new check added for this gap must be validated on a fresh run, not the run that revealed it (D38)."
    )
    return {
        "incident_id": inc_id,
        "family": incident.get("family"),
        "detected": False,
        "detection_time": None,
        "affected_node": injected_at,
        "flag": incident.get("flag"),
        "configured_catches": cfg_catches,
        "recommended_coverage": walk_note or incident.get("first_symptom"),
        "finding": finding,
        "requires_fresh_run_validation": True,
    }


__all__ = [
    "DEFAULT_PRODUCER",
    "detect_coverage_gaps",
    "eval_condition",
    "evaluate_capture",
    "evaluate_checks",
    "run_checks",
]
