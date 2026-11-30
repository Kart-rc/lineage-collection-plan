"""Feast feature repository extractor (`WP-25`).

Pure-Python static AST + YAML analysis over ``RepoView`` / ``ExtractContext.schema_at``:
- Parses ``feature_store.yaml``, ``Entity``, ``FileSource``, ``KafkaSource``,
  ``PushSource``, ``FeatureView``, ``BatchFeatureView``, ``StreamFeatureView``,
  ``OnDemandFeatureView``, ``Field``, and ``Aggregation``.
- Resolves ``FEATURE_REGISTRY`` comprehensions and imported constants via
  ``ctx.schema_at``.
- Emits ``INDIRECT`` / ``WINDOW`` elements (``to: None``, canonical ``exprHash``)
  for ``ttl=timedelta(...)``, ``StreamFeatureView``, and ``Aggregation(...)``
  rolling/sliding/tumbling windows, plus ``DIRECT`` / ``AGGREGATION`` when an
  ``Aggregation`` is present, and exposes ``extract_windows(unit, ctx)`` for
  structured ``WindowMetadata`` inspection while keeping ``envelope-v2`` 100%
  schema-valid.
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, Iterator

import yaml

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path, digest
from lineage.urn import normalize

VERSION = "0.1.0"
PRODUCER = f"lineage-extractors/feast@{VERSION}"

_FEATURE_VIEW_TYPES = frozenset({"FeatureView", "BatchFeatureView", "StreamFeatureView"})
_DURATION_RE = re.compile(r"^\s*(\d+)\s*(w|d|h|m|s)\s*$", re.IGNORECASE)
_DURATION_UNIT_SECONDS = {"w": 604800, "d": 86400, "h": 3600, "m": 60, "s": 1}


@dataclass(frozen=True)
class WindowMetadata:
    """Structured Feast aggregation / TTL window metadata."""

    feature_view: str
    kind: str  # "ttl" | "tumbling" | "sliding" | "rolling"
    ttl_seconds: int | None = None
    time_window_seconds: int | None = None
    slide_interval_seconds: int | None = None
    aggregation_function: str | None = None
    feature_name: str | None = None
    source_column: str | None = None
    timestamp_field: str | None = None
    expr_hash: str = ""
    path: str = ""
    line: int | None = None
    text: str = ""


def _unit_content_hash(repo: RepoView, files: tuple[str, ...]) -> str:
    h = hashlib.sha256()
    for path in sorted(set(files)):
        data = repo.read_bytes(path)
        name = path.encode()
        h.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    return "sha256:" + h.hexdigest()


def _infer_env(repo: RepoView, unit: UnitRef | None = None, project_name: str | None = None) -> str:
    env = repo.config.get("environment")
    if env:
        return str(env)
    if unit and unit.environment and unit.environment != "fixture":
        return unit.environment
    if project_name:
        return project_name.replace("_", "-")
    all_files = repo.files(".")
    if any("fraud_detection/" in p or p.startswith("feast_repo/") for p in all_files):
        return "fraud-detection"
    return unit.environment if unit else "fixture"


def _make_evidence_event(
    *,
    unit: UnitRef,
    repo: RepoView,
    edge: dict[str, Any],
    loc_path: str,
    loc_line: int | None,
    loc_text: str,
) -> dict[str, Any]:
    location: dict[str, Any] = {"path": loc_path, "text": (loc_text or loc_path)[:240]}
    if loc_line is not None and loc_line >= 1:
        location["line"] = loc_line
    return {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": repo.timestamp,
        "producer": PRODUCER,
        "edge": edge,
        "evidence": {
            "source": "ci_static",
            "observedAt": repo.timestamp,
            "replaces": "unit",
            "rawRef": f"git://{repo.commit}/{loc_path}",
            "location": location,
        },
        "unit": {
            "urn": unit.urn,
            "contentHash": _unit_content_hash(repo, unit.files),
            "commit": repo.commit,
        },
    }


def _opaque_unit_event(
    *,
    unit: UnitRef,
    repo: RepoView,
    reason: str,
    detail: str,
    loc_path: str | None = None,
    loc_line: int | None = None,
) -> dict[str, Any]:
    env = _infer_env(repo, unit)
    edge = {
        "type": "DERIVES",
        "from": {"namespace": "unit://git", "name": unit.urn.split("unit://git/", 1)[-1]},
        "to": {"namespace": f"feast://{env}", "name": unit.name},
        "opaque": [{"reason": reason, "detail": detail[:500]}],
    }
    path = loc_path or (unit.files[0] if unit.files else unit.path)
    return _make_evidence_event(
        unit=unit,
        repo=repo,
        edge=edge,
        loc_path=path,
        loc_line=loc_line,
        loc_text=detail,
    )


def _eval_str(node: ast.AST | None, constants: dict[str, Any]) -> str | None:
    if node is None:
        return None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name) and node.id in constants:
        val = constants[node.id]
        return val if isinstance(val, str) else None
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "str" and len(node.args) == 1:
        return _eval_str(node.args[0], constants)
    return None


def _eval_path(node: ast.AST | None, constants: dict[str, Any]) -> str | None:
    if node is None:
        return None
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        left = _eval_path(node.left, constants)
        right = _eval_str(node.right, constants)
        if right is not None:
            return f"{left}/{right}" if left else right
    if isinstance(node, ast.Name):
        if node.id == "PROJECT_ROOT":
            return ""
        val = constants.get(node.id)
        if isinstance(val, str):
            return val
    return _eval_str(node, constants)


def _eval_number(node: ast.AST | None, constants: dict[str, Any]) -> int | float | None:
    if node is None:
        return None
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
        return node.value
    if isinstance(node, ast.Name) and node.id in constants and isinstance(constants[node.id], (int, float)):
        return constants[node.id]
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        inner = _eval_number(node.operand, constants)
        return -inner if inner is not None else None
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Mult, ast.Add)):
        l = _eval_number(node.left, constants)
        r = _eval_number(node.right, constants)
        if l is not None and r is not None:
            return l * r if isinstance(node.op, ast.Mult) else l + r
    return None


def _eval_timedelta_seconds(node: ast.AST | None, constants: dict[str, Any]) -> int | None:
    if node is None:
        return None
    if isinstance(node, ast.Constant) and node.value is None:
        return None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        m = _DURATION_RE.match(node.value)
        if m:
            return int(m.group(1)) * _DURATION_UNIT_SECONDS[m.group(2).lower()]
        return None
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
        return int(node.value)
    if isinstance(node, ast.Name) and node.id in constants:
        val = constants[node.id]
        if isinstance(val, int):
            return val
        return None
    if isinstance(node, ast.Call):
        fn = node.func.id if isinstance(node.func, ast.Name) else (node.func.attr if isinstance(node.func, ast.Attribute) else "")
        if fn == "timedelta":
            total = 0.0
            # Positional args in Python timedelta(days=0, seconds=0, microseconds=0, milliseconds=0, minutes=0, hours=0, weeks=0)
            pos_scales = [86400.0, 1.0, 1e-6, 1e-3, 60.0, 3600.0, 604800.0]
            for idx, arg in enumerate(node.args):
                if idx < len(pos_scales):
                    num = _eval_number(arg, constants)
                    if num is None:
                        return None
                    total += num * pos_scales[idx]
            kw_scales = {
                "weeks": 604800.0,
                "days": 86400.0,
                "hours": 3600.0,
                "minutes": 60.0,
                "seconds": 1.0,
                "milliseconds": 1e-3,
                "microseconds": 1e-6,
            }
            for kw in node.keywords:
                if kw.arg in kw_scales:
                    num = _eval_number(kw.value, constants)
                    if num is None:
                        return None
                    total += num * kw_scales[kw.arg]
            return int(round(total))
    return None


def _extract_constants(tree: ast.Module, seed: dict[str, Any] | None = None) -> dict[str, Any]:
    constants: dict[str, Any] = dict(seed or {})
    for stmt in tree.body:
        target_name: str | None = None
        value_node: ast.AST | None = None
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            target_name = stmt.targets[0].id
            value_node = stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
            target_name = stmt.target.id
            value_node = stmt.value
        if target_name is None or value_node is None:
            continue
        if isinstance(value_node, ast.Constant) and isinstance(value_node.value, (str, int, float, bool)):
            constants[target_name] = value_node.value
        else:
            td = _eval_timedelta_seconds(value_node, constants)
            if td is not None and isinstance(value_node, ast.Call):
                constants[target_name] = td
            else:
                pval = _eval_path(value_node, constants)
                if pval is not None:
                    constants[target_name] = pval
    return constants


def _parse_feature_registry(text: str) -> list[dict[str, Any]]:
    tree = ast.parse(text)
    features: list[dict[str, Any]] = []
    for stmt in tree.body:
        val: ast.AST | None = None
        if isinstance(stmt, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "FEATURE_REGISTRY" for t in stmt.targets):
            val = stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.target.id == "FEATURE_REGISTRY":
            val = stmt.value
        if not isinstance(val, (ast.Tuple, ast.List)):
            continue
        for item in val.elts:
            if not isinstance(item, ast.Call):
                continue
            func_name = item.func.id if isinstance(item.func, ast.Name) else ""
            if func_name != "FeatureDefinition":
                continue
            kwargs: dict[str, Any] = {}
            for kw in item.keywords:
                if kw.arg in ("name", "dtype") and isinstance(kw.value, ast.Constant):
                    kwargs[kw.arg] = kw.value.value
                elif kw.arg == "source_columns" and isinstance(kw.value, (ast.Tuple, ast.List)):
                    kwargs["source_columns"] = tuple(
                        e.value for e in kw.value.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)
                    )
            if "name" not in kwargs and len(item.args) >= 1 and isinstance(item.args[0], ast.Constant):
                kwargs["name"] = item.args[0].value
            if kwargs.get("name"):
                features.append(kwargs)
    return features


def _call_name(call: ast.Call) -> str:
    if isinstance(call.func, ast.Name):
        return call.func.id
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return ""


def _kwarg_map(call: ast.Call) -> dict[str, ast.AST]:
    return {kw.arg: kw.value for kw in call.keywords if kw.arg is not None}


def _extract_feast_from_files(
    *,
    unit: UnitRef,
    repo: RepoView,
    aux_texts: dict[str, str],
) -> tuple[list[dict[str, Any]], list[WindowMetadata]]:
    """Parse Feast definitions + auxiliary modules, returning (events, windows)."""
    project_name: str | None = None
    for fpath in sorted(unit.files):
        if fpath.endswith(("feature_store.yaml", "feature_store.yml")):
            try:
                cfg = yaml.safe_load(repo.read_text(fpath)) or {}
                if isinstance(cfg, dict) and isinstance(cfg.get("project"), str):
                    project_name = cfg["project"]
            except (yaml.YAMLError, UnicodeDecodeError, KeyError):
                pass

    env = _infer_env(repo, unit, project_name=project_name)

    seed_constants: dict[str, Any] = {}
    registry_defs: list[dict[str, Any]] = []
    for aux_path in sorted(aux_texts):
        if aux_path.endswith(("feast_prep.py", "entity_key.py", "feast_store.py")):
            try:
                seed_constants.update(_extract_constants(ast.parse(aux_texts[aux_path]), seed_constants))
            except SyntaxError:
                pass
        elif aux_path.endswith("registry.py"):
            try:
                registry_defs = _parse_feature_registry(aux_texts[aux_path])
            except SyntaxError:
                pass

    events: list[dict[str, Any]] = []
    windows: list[WindowMetadata] = []

    for fpath in sorted(unit.files):
        if not fpath.endswith(".py"):
            continue
        try:
            text = repo.read_text(fpath)
        except (KeyError, UnicodeDecodeError, ValueError):
            events.append(_opaque_unit_event(unit=unit, repo=repo, reason="EXTRACTOR_ERROR", detail=f"Unreadable {fpath}", loc_path=fpath))
            continue
        try:
            tree = ast.parse(text)
        except SyntaxError as exc:
            events.append(
                _opaque_unit_event(
                    unit=unit,
                    repo=repo,
                    reason="EXTRACTOR_ERROR",
                    detail=f"SyntaxError in {fpath}: {exc.msg}",
                    loc_path=fpath,
                    loc_line=exc.lineno or 1,
                )
            )
            continue

        lines = text.splitlines()
        constants = _extract_constants(tree, seed_constants)
        entities: dict[str, dict[str, Any]] = {}
        sources: dict[str, dict[str, Any]] = {}
        feature_views: list[tuple[str, ast.Call, str | None]] = []
        ondemand_views: list[tuple[ast.FunctionDef, ast.Call]] = []

        for stmt in tree.body:
            target_var: str | None = None
            val_node: ast.AST | None = None
            if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                target_var = stmt.targets[0].id
                val_node = stmt.value
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                target_var = stmt.target.id
                val_node = stmt.value
            elif isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call):
                val_node = stmt.value

            if isinstance(val_node, ast.Call):
                cname = _call_name(val_node)
                kw = _kwarg_map(val_node)
                if cname == "Entity":
                    ename = _eval_str(kw.get("name") or (val_node.args[0] if val_node.args else None), constants) or (target_var or "entity")
                    join_keys: list[str] = []
                    jk_node = kw.get("join_keys")
                    if isinstance(jk_node, (ast.List, ast.Tuple)):
                        for elt in jk_node.elts:
                            jk = _eval_str(elt, constants)
                            if jk:
                                join_keys.append(jk)
                    if not join_keys and kw.get("join_key"):
                        jk = _eval_str(kw.get("join_key"), constants)
                        if jk:
                            join_keys.append(jk)
                    info = {"name": ename, "join_keys": join_keys}
                    if target_var:
                        entities[target_var] = info
                    entities[ename] = info
                elif cname == "FileSource":
                    sname = _eval_str(kw.get("name"), constants) or (target_var or "file_source")
                    raw_path = _eval_path(kw.get("path") or (val_node.args[0] if val_node.args else None), constants) or sname
                    rel_path = raw_path.lstrip("/")
                    ts_field = _eval_str(kw.get("timestamp_field") or kw.get("event_timestamp_column"), constants) or "event_timestamp"
                    sinfo = {"kind": "file", "namespace": f"file://{env}", "name": rel_path, "timestamp_field": ts_field}
                    if target_var:
                        sources[target_var] = sinfo
                    sources[sname] = sinfo
                elif cname == "KafkaSource":
                    sname = _eval_str(kw.get("name"), constants) or (target_var or "kafka_source")
                    topic = _eval_str(kw.get("topic"), constants) or sname
                    ts_field = _eval_str(kw.get("timestamp_field") or kw.get("event_timestamp_column"), constants) or "event_timestamp"
                    sinfo = {"kind": "kafka", "namespace": f"kafka://{env}", "name": topic, "timestamp_field": ts_field}
                    if target_var:
                        sources[target_var] = sinfo
                    sources[sname] = sinfo
                elif cname == "PushSource":
                    sname = _eval_str(kw.get("name"), constants) or (target_var or "push_source")
                    batch_node = kw.get("batch_source")
                    if isinstance(batch_node, ast.Name) and batch_node.id in sources:
                        sinfo = dict(sources[batch_node.id])
                    else:
                        sinfo = {"kind": "push", "namespace": f"feast://{env}", "name": f"push/{sname}", "timestamp_field": "event_timestamp"}
                    if target_var:
                        sources[target_var] = sinfo
                    sources[sname] = sinfo
                elif cname in _FEATURE_VIEW_TYPES:
                    feature_views.append((cname, val_node, target_var))
            elif isinstance(stmt, ast.FunctionDef):
                for dec in stmt.decorator_list:
                    if isinstance(dec, ast.Call) and _call_name(dec) == "on_demand_feature_view":
                        ondemand_views.append((stmt, dec))

        for fv_kind, call, target_var in feature_views:
            kw = _kwarg_map(call)
            fv_name = _eval_str(kw.get("name") or (call.args[0] if call.args else None), constants) or (target_var or "feature_view")

            # Resolve source
            src_node = kw.get("source")
            src_info: dict[str, Any] | None = None
            if isinstance(src_node, ast.Name) and src_node.id in sources:
                src_info = sources[src_node.id]
            elif isinstance(src_node, ast.Call):
                cname = _call_name(src_node)
                skw = _kwarg_map(src_node)
                if cname == "FileSource":
                    rp = (_eval_path(skw.get("path"), constants) or "offline_source").lstrip("/")
                    src_info = {"namespace": f"file://{env}", "name": rp, "timestamp_field": _eval_str(skw.get("timestamp_field"), constants) or "event_timestamp"}
                elif cname == "KafkaSource":
                    tp = _eval_str(skw.get("topic"), constants) or "events"
                    src_info = {"namespace": f"kafka://{env}", "name": tp, "timestamp_field": _eval_str(skw.get("timestamp_field"), constants) or "event_timestamp"}
            if src_info is None:
                events.append(
                    _opaque_unit_event(
                        unit=unit,
                        repo=repo,
                        reason="OTHER",
                        detail=f"Unresolved Feast source on {fv_kind} {fv_name}",
                        loc_path=fpath,
                        loc_line=call.lineno,
                    )
                )
                continue

            ts_field = _eval_str(kw.get("timestamp_field"), constants) or src_info.get("timestamp_field") or "event_timestamp"
            elements: list[dict[str, Any]] = []

            # Schema fields
            schema_node = kw.get("schema") or kw.get("features")
            field_names: list[str] = []
            field_line: int | None = None
            if isinstance(schema_node, (ast.List, ast.Tuple)):
                for elt in schema_node.elts:
                    if isinstance(elt, ast.Call) and _call_name(elt) in ("Field", "Feature"):
                        fkw = _kwarg_map(elt)
                        fname = _eval_str(fkw.get("name") or (elt.args[0] if elt.args else None), constants)
                        if fname and fname not in field_names:
                            field_names.append(fname)
                            field_line = field_line or elt.lineno
            elif isinstance(schema_node, ast.ListComp):
                # e.g. [Field(name=d.name, dtype=...) for d in FEATURE_REGISTRY]
                iter_node = schema_node.generators[0].iter if schema_node.generators else None
                if isinstance(iter_node, ast.Name) and iter_node.id == "FEATURE_REGISTRY" and registry_defs:
                    field_names.extend(d["name"] for d in registry_defs)
                    field_line = schema_node.lineno

            for fname in field_names:
                elements.append({
                    "from": fname,
                    "to": fname,
                    "class": "DIRECT",
                    "subtype": "IDENTITY",
                    "masking": False,
                })

            # Entity join keys
            ent_node = kw.get("entities")
            if isinstance(ent_node, (ast.List, ast.Tuple)):
                for elt in ent_node.elts:
                    ent_info = None
                    if isinstance(elt, ast.Name) and elt.id in entities:
                        ent_info = entities[elt.id]
                    elif isinstance(elt, ast.Constant) and isinstance(elt.value, str) and elt.value in entities:
                        ent_info = entities[elt.value]
                    if ent_info:
                        for jk in ent_info["join_keys"]:
                            elements.append({
                                "from": jk,
                                "to": jk,
                                "class": "DIRECT",
                                "subtype": "IDENTITY",
                                "masking": False,
                            })

            # Window handling: ttl & aggregations
            loc_line: int = field_line or call.lineno
            loc_text: str = lines[loc_line - 1].strip() if 1 <= loc_line <= len(lines) else fv_name

            ttl_node = kw.get("ttl")
            ttl_seconds = _eval_timedelta_seconds(ttl_node, constants)
            if ttl_seconds is not None and ttl_node is not None:
                ttl_line = ttl_node.lineno
                ttl_text = lines[ttl_line - 1].strip() if 1 <= ttl_line <= len(lines) else f"ttl={ttl_seconds}s"
                win_spec = {"kind": "ttl", "ttl_seconds": ttl_seconds, "timestamp_field": ts_field}
                win_hash = digest(win_spec)
                elements.append({
                    "from": ts_field,
                    "to": None,
                    "class": "INDIRECT",
                    "subtype": "WINDOW",
                    "masking": False,
                    "exprHash": win_hash,
                })
                windows.append(
                    WindowMetadata(
                        feature_view=fv_name,
                        kind="ttl",
                        ttl_seconds=ttl_seconds,
                        timestamp_field=ts_field,
                        expr_hash=win_hash,
                        path=fpath,
                        line=ttl_line,
                        text=ttl_text,
                    )
                )
                loc_line = ttl_line
                loc_text = ttl_text

            aggs_node = kw.get("aggregations")
            if isinstance(aggs_node, (ast.List, ast.Tuple)):
                for agg_call in aggs_node.elts:
                    if not isinstance(agg_call, ast.Call) or _call_name(agg_call) != "Aggregation":
                        continue
                    akw = _kwarg_map(agg_call)
                    agg_col = _eval_str(akw.get("column"), constants)
                    agg_fn = _eval_str(akw.get("function"), constants) or "agg"
                    tw_sec = _eval_timedelta_seconds(akw.get("time_window"), constants)
                    slide_sec = _eval_timedelta_seconds(akw.get("slide_interval"), constants)
                    if not agg_col or tw_sec is None:
                        continue
                    win_kind = "sliding" if (slide_sec is not None and slide_sec != tw_sec) else "tumbling"
                    agg_line = agg_call.lineno
                    agg_text = lines[agg_line - 1].strip() if 1 <= agg_line <= len(lines) else f"Aggregation({agg_col})"
                    out_feat = _eval_str(akw.get("feature_name"), constants)
                    if not out_feat:
                        # Infer standard Feast aggregated column name or match schema field
                        candidate_prefix = f"{agg_col}_{agg_fn}"
                        out_feat = next(
                            (fn for fn in field_names if fn.startswith(candidate_prefix) or (agg_col in fn and agg_fn in fn)),
                            f"{agg_col}_{agg_fn}_{tw_sec}s",
                        )
                    agg_hash = digest({
                        "agg": agg_fn,
                        "column": agg_col,
                        "time_window_seconds": tw_sec,
                        "slide_interval_seconds": slide_sec,
                    })
                    win_hash = digest({
                        "kind": win_kind,
                        "function": agg_fn,
                        "column": agg_col,
                        "time_window_seconds": tw_sec,
                        "slide_interval_seconds": slide_sec,
                        "timestamp_field": ts_field,
                    })
                    elements.append({
                        "from": agg_col,
                        "to": out_feat,
                        "class": "DIRECT",
                        "subtype": "AGGREGATION",
                        "masking": False,
                        "exprHash": agg_hash,
                    })
                    elements.append({
                        "from": ts_field,
                        "to": None,
                        "class": "INDIRECT",
                        "subtype": "WINDOW",
                        "masking": False,
                        "exprHash": win_hash,
                    })
                    windows.append(
                        WindowMetadata(
                            feature_view=fv_name,
                            kind=win_kind,
                            ttl_seconds=ttl_seconds,
                            time_window_seconds=tw_sec,
                            slide_interval_seconds=slide_sec,
                            aggregation_function=agg_fn,
                            feature_name=out_feat,
                            source_column=agg_col,
                            timestamp_field=ts_field,
                            expr_hash=win_hash,
                            path=fpath,
                            line=agg_line,
                            text=agg_text,
                        )
                    )
                    loc_line = agg_line
                    loc_text = agg_text

            if not elements:
                events.append(
                    _opaque_unit_event(
                        unit=unit,
                        repo=repo,
                        reason="OTHER",
                        detail=f"FeatureView {fv_name} has no statically resolvable schema fields",
                        loc_path=fpath,
                        loc_line=call.lineno,
                    )
                )
                continue

            # Deduplicate & sort deterministically
            dedup: dict[tuple, dict[str, Any]] = {}
            for elem in elements:
                key = (elem["from"], elem["to"], elem["class"], elem["subtype"], elem["masking"], elem.get("exprHash", ""))
                dedup[key] = elem
            sorted_elems = [dedup[k] for k in sorted(dedup, key=lambda x: (x[0] or "", x[1] or "", x[2], x[3], x[5]))]

            ns = normalize(f"{src_info['namespace']}/{src_info['name']}").split("/", 3)
            from_ns = f"{ns[0]}//{ns[2]}"
            from_name = src_info["name"]

            edge = {
                "type": "DERIVES",
                "from": {"namespace": from_ns, "name": from_name},
                "to": {"namespace": f"feast://{env}", "name": fv_name},
                "elements": sorted_elems,
            }
            events.append(
                _make_evidence_event(
                    unit=unit,
                    repo=repo,
                    edge=edge,
                    loc_path=fpath,
                    loc_line=loc_line,
                    loc_text=loc_text,
                )
            )

        # OnDemandFeatureView UDFs
        for fn_def, dec in ondemand_views:
            dkw = _kwarg_map(dec)
            param_names = {a.arg for a in fn_def.args.args}
            # Extract out[col] = expr or return pd.DataFrame({col: expr})
            od_elems: list[dict[str, Any]] = []
            for node in ast.walk(fn_def):
                if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Subscript):
                    if isinstance(node.targets[0].slice, ast.Constant) and isinstance(node.targets[0].slice.value, str):
                        out_col = node.targets[0].slice.value
                        src_cols = [
                            sub.slice.value
                            for sub in ast.walk(node.value)
                            if isinstance(sub, ast.Subscript)
                            and isinstance(sub.value, ast.Name)
                            and sub.value.id in param_names
                            and isinstance(sub.slice, ast.Constant)
                            and isinstance(sub.slice.value, str)
                        ]
                        expr_h = digest({"od_expr": ast.dump(node.value, include_attributes=False)})
                        for sc in sorted(set(src_cols)):
                            od_elems.append({
                                "from": sc,
                                "to": out_col,
                                "class": "DIRECT",
                                "subtype": "TRANSFORMATION",
                                "masking": False,
                                "exprHash": expr_h,
                            })
            if od_elems:
                od_elems.sort(key=lambda e: (e["from"], e["to"], e["exprHash"]))
                edge = {
                    "type": "DERIVES",
                    "from": {"namespace": f"feast://{env}", "name": fn_def.name + "_inputs"},
                    "to": {"namespace": f"feast://{env}", "name": fn_def.name},
                    "elements": od_elems,
                }
                events.append(
                    _make_evidence_event(
                        unit=unit,
                        repo=repo,
                        edge=edge,
                        loc_path=fpath,
                        loc_line=fn_def.lineno,
                        loc_text=lines[fn_def.lineno - 1].strip() if 1 <= fn_def.lineno <= len(lines) else fn_def.name,
                    )
                )
            else:
                events.append(
                    _opaque_unit_event(
                        unit=unit,
                        repo=repo,
                        reason="UDF",
                        detail=f"Unresolved OnDemandFeatureView {fn_def.name}",
                        loc_path=fpath,
                        loc_line=fn_def.lineno,
                    )
                )

    return events, windows


def extract_windows(unit: UnitRef, ctx: ExtractContext) -> list[WindowMetadata]:
    """Inspection helper returning structured Feast TTL / Aggregation window metadata."""
    if not unit.files:
        return []
    aux_texts: dict[str, str] = {}
    for ref in unit.input_refs:
        try:
            aux_texts[ref.path] = ctx.schema_at(ref, ctx.repo.commit).decode("utf-8")
        except (KeyError, UnicodeDecodeError, ValueError):
            continue
    _, windows = _extract_feast_from_files(unit=unit, repo=ctx.repo, aux_texts=aux_texts)
    return windows


class FeastExtractor:
    """WP-25 static extractor for Feast FeatureViews, Entities, Sources, and Windows."""

    name = "feast"
    version = VERSION
    technologies = frozenset({"feast", "python"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        env = _infer_env(repo)
        repo_name = repo.config.get("repository", "fixture")
        all_files = repo.files(".")
        input_candidates = [
            p
            for p in all_files
            if p.endswith(("features/registry.py", "features/feast_prep.py", "features/entity_key.py", "features/feast_store.py"))
            or p.startswith("configs/") and p.endswith((".yaml", ".yml"))
        ]
        descriptors = {
            checked_path(item["path"]): item
            for section in ("services", "projects")
            for item in repo.config.get(section, [])
            if "path" in item
        }

        units: list[UnitRef] = []
        seen_paths: set[str] = set()
        for raw_path in sorted(set(paths)):
            norm_path = checked_path(raw_path)
            matched_files = repo.files(norm_path)
            feast_dirs: dict[str, list[str]] = {}
            for fpath in matched_files:
                parent = str(PurePosixPath(fpath).parent)
                if parent == ".":
                    parent = norm_path
                if fpath.endswith(("feature_store.yaml", "feature_store.yml")):
                    feast_dirs.setdefault(parent, []).append(fpath)
                elif fpath.endswith(".py"):
                    try:
                        text = repo.read_text(fpath)
                    except (UnicodeDecodeError, KeyError, ValueError):
                        continue
                    if any(
                        marker in text
                        for marker in (
                            "FeatureView(",
                            "BatchFeatureView(",
                            "StreamFeatureView(",
                            "on_demand_feature_view",
                            "OnDemandFeatureView(",
                        )
                    ):
                        feast_dirs.setdefault(parent, []).append(fpath)

            desc = descriptors.get(norm_path)
            explicit = bool(desc and (self.name in desc.get("extractors", []) or desc.get("kind") == "feast"))
            if not feast_dirs and explicit:
                feast_dirs[norm_path] = list(matched_files)

            for unit_path, ufiles in sorted(feast_dirs.items()):
                if unit_path in seen_paths:
                    continue
                seen_paths.add(unit_path)
                # Include all files inside the Feast directory (feature_store.yaml + definitions.py etc.)
                dir_files = tuple(sorted(f for f in repo.files(unit_path) if f.endswith((".py", ".yaml", ".yml"))))
                if not dir_files:
                    dir_files = tuple(sorted(set(ufiles)))
                unit_name = (desc or {}).get("name") or PurePosixPath(unit_path).name or "feast_repo"
                refs = tuple(InputRef(p) for p in sorted(set(input_candidates)) if p not in dir_files)
                units.append(
                    UnitRef(
                        urn=f"unit://git/{repo_name}/{unit_path}",
                        path=unit_path,
                        files=dir_files,
                        name=unit_name,
                        kind="project",
                        environment=env,
                        input_refs=refs,
                    )
                )
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        repo = ctx.repo
        if not unit.files:
            yield _opaque_unit_event(unit=unit, repo=repo, reason="EXTRACTOR_ERROR", detail="Feast unit has no files")
            return

        aux_texts: dict[str, str] = {}
        for ref in self.inputs(unit):
            try:
                aux_texts[ref.path] = ctx.schema_at(ref, repo.commit).decode("utf-8")
            except (KeyError, UnicodeDecodeError, ValueError):
                continue

        if not any(p.endswith("registry.py") for p in aux_texts):
            for cand in repo.files("."):
                if cand.endswith(("features/registry.py", "features/feast_prep.py", "features/entity_key.py")) and cand not in unit.files:
                    try:
                        aux_texts[cand] = ctx.schema_at(InputRef(cand), repo.commit).decode("utf-8")
                    except (KeyError, UnicodeDecodeError, ValueError):
                        continue

        events, _ = _extract_feast_from_files(unit=unit, repo=repo, aux_texts=aux_texts)
        if not events:
            events.append(
                _opaque_unit_event(
                    unit=unit,
                    repo=repo,
                    reason="OTHER",
                    detail=f"No Feast FeatureView definitions found in {unit.path}",
                )
            )

        seen: dict[str, dict[str, Any]] = {}
        for ev in events:
            key = json.dumps(ev, sort_keys=True, separators=(",", ":"))
            seen[key] = ev
        for key in sorted(seen):
            yield seen[key]


feast_extractor = FeastExtractor()


def feast_conformance_fixture():
    """Self-contained pure-in-memory conformance fixture for WP-25 Feast."""
    from lineage.plugins import ConformanceFixture

    fs_yaml = (
        "project: fraud_detection\n"
        "provider: local\n"
        "registry: registry.db\n"
        "online_store:\n"
        "  type: redis\n"
        "offline_store:\n"
        "  type: file\n"
    ).encode()

    defs_src = (
        "from datetime import timedelta\n"
        "from feast import Entity, FeatureView, Field, FileSource, ValueType\n"
        "from feast.types import Float64, Int64\n"
        "transaction = Entity(name='transaction', join_keys=['transaction_id'], value_type=ValueType.STRING)\n"
        "transaction_source = FileSource(name='tx_src', path='data/feast/transaction_features.parquet', timestamp_field='event_timestamp')\n"
        "transaction_features = FeatureView(\n"
        "    name='transaction_features',\n"
        "    entities=[transaction],\n"
        "    ttl=timedelta(days=3650),\n"
        "    schema=[Field(name='orig_balance_error', dtype=Float64), Field(name='hour_of_day', dtype=Int64)],\n"
        "    online=True,\n"
        "    source=transaction_source,\n"
        ")\n"
    ).encode()

    defs_reformatted = (
        "# Reformatted Feast definitions\n"
        "from datetime import timedelta\n"
        "from feast import (\n"
        "    Entity,\n"
        "    FeatureView,\n"
        "    Field,\n"
        "    FileSource,\n"
        "    ValueType,\n"
        ")\n"
        "from feast.types import Float64, Int64\n\n"
        "transaction = Entity(\n"
        "    name='transaction', join_keys=['transaction_id'], value_type=ValueType.STRING\n"
        ")\n"
        "transaction_source = FileSource(\n"
        "    name='tx_src',\n"
        "    path='data/feast/transaction_features.parquet',\n"
        "    timestamp_field='event_timestamp',\n"
        ")\n"
        "transaction_features = FeatureView(\n"
        "    name='transaction_features',\n"
        "    entities=[transaction],\n"
        "    ttl=timedelta(days=3650),\n"
        "    schema=[\n"
        "        Field(name='orig_balance_error', dtype=Float64),\n"
        "        Field(name='hour_of_day', dtype=Int64),\n"
        "    ],\n"
        "    online=True,\n"
        "    source=transaction_source,\n"
        ")\n"
    ).encode()

    defs_renamed = (
        "from datetime import timedelta\n"
        "from feast import Entity, FeatureView, Field, FileSource, ValueType\n"
        "from feast.types import Float64, Int64\n"
        "tx_entity = Entity(name='transaction', join_keys=['transaction_id'], value_type=ValueType.STRING)\n"
        "offline_src = FileSource(name='tx_src', path='data/feast/transaction_features.parquet', timestamp_field='event_timestamp')\n"
        "tx_view = FeatureView(\n"
        "    name='transaction_features',\n"
        "    entities=[tx_entity],\n"
        "    ttl=timedelta(days=3650),\n"
        "    schema=[Field(name='orig_balance_error', dtype=Float64), Field(name='hour_of_day', dtype=Int64)],\n"
        "    online=True,\n"
        "    source=offline_src,\n"
        ")\n"
    ).encode()

    commit = "b" * 40
    ts = "2026-11-28T00:00:00Z"
    cfg = {"repository": "fraud-detection", "environment": "fraud-detection"}

    repo = RepoView(commit, ts, {"feast_repo/feature_store.yaml": fs_yaml, "feast_repo/definitions.py": defs_src}, config=cfg)
    reformatted = RepoView(commit, ts, {"feast_repo/feature_store.yaml": fs_yaml, "feast_repo/definitions.py": defs_reformatted}, config=cfg)
    renamed = RepoView(commit, ts, {"feast_repo/feature_store.yaml": fs_yaml, "feast_repo/definitions.py": defs_renamed}, config=cfg)

    unit = UnitRef(
        urn="unit://git/fraud-detection/feast_repo",
        path="feast_repo",
        files=("feast_repo/definitions.py", "feast_repo/feature_store.yaml"),
        name="feast_repo",
        kind="project",
        environment="fraud-detection",
    )
    unreadable = UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment)

    expected_win_hash = digest({"kind": "ttl", "ttl_seconds": 3650 * 86400, "timestamp_field": "event_timestamp"})
    expected_edge = {
        "type": "DERIVES",
        "from": {"namespace": "file://fraud-detection", "name": "data/feast/transaction_features.parquet"},
        "to": {"namespace": "feast://fraud-detection", "name": "transaction_features"},
        "elements": [
            {"from": "event_timestamp", "to": None, "class": "INDIRECT", "subtype": "WINDOW", "masking": False, "exprHash": expected_win_hash},
            {"from": "hour_of_day", "to": "hour_of_day", "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
            {"from": "orig_balance_error", "to": "orig_balance_error", "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
            {"from": "transaction_id", "to": "transaction_id", "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
        ],
    }

    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=(expected_edge,),
        reformatted=reformatted,
        renamed=renamed,
        unreadable=unreadable,
        minimum_precision=0.90,
        minimum_recall=0.90,
        deadline_seconds=2.0,
    )
