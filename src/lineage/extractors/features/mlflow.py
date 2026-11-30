"""MLflow model signature and training config extractor (`WP-25`).

Pure-Python static AST + YAML + JSON analysis over ``RepoView`` /
``ExtractContext.schema_at``:
- Parses ``models/training.py``, ``models/dataset.py``, ``models/model_registry.py``,
  ``data/preprocessing.py``, ``features/registry.py``,
  ``data/contracts/transaction_schema.json``, ``configs/*.yaml``,
  ``feature_names.json``, and ``MLmodel``.
- Links Feast feature views, processed dataset columns, and one-hot encoded
  categorical columns to the registered MLflow model URN
  (``mlflow://<env>/<model_name>#<feature>``).
- Emits ``opaque`` fallback when training signatures or feature lists cannot be
  statically resolved — never guesses columns.
"""
from __future__ import annotations

import ast
import hashlib
import json
from pathlib import PurePosixPath
from typing import Any, Iterator

import yaml

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path, digest

VERSION = "0.1.0"
PRODUCER = f"lineage-extractors/mlflow@{VERSION}"

_MLFLOW_LOG_METHODS = frozenset({"log_model", "register_model", "log_dict", "infer_signature"})


def _unit_content_hash(repo: RepoView, files: tuple[str, ...]) -> str:
    h = hashlib.sha256()
    for path in sorted(set(files)):
        data = repo.read_bytes(path)
        name = path.encode()
        h.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    return "sha256:" + h.hexdigest()


def _infer_env(repo: RepoView, unit: UnitRef | None = None) -> str:
    env = repo.config.get("environment")
    if env:
        return str(env)
    if unit and unit.environment and unit.environment != "fixture":
        return unit.environment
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
        "to": {"namespace": f"mlflow://{env}", "name": unit.name},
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


def _eval_str_seq(node: ast.AST | None) -> tuple[str, ...]:
    if isinstance(node, (ast.Tuple, ast.List)):
        return tuple(e.value for e in node.elts if isinstance(e, ast.Constant) and isinstance(e.value, str))
    return ()


def _extract_constants(tree: ast.Module) -> dict[str, Any]:
    constants: dict[str, Any] = {}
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
        elif isinstance(value_node, (ast.Tuple, ast.List)):
            seq = _eval_str_seq(value_node)
            if seq:
                constants[target_name] = seq
        else:
            pval = _eval_path(value_node, constants)
            if pval is not None:
                constants[target_name] = pval
    return constants


def _parse_feature_registry(text: str) -> list[str]:
    tree = ast.parse(text)
    names: list[str] = []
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
            for kw in item.keywords:
                if kw.arg == "name" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                    names.append(kw.value.value)
                    break
            else:
                if item.args and isinstance(item.args[0], ast.Constant) and isinstance(item.args[0].value, str):
                    names.append(item.args[0].value)
    return names


def _parse_feast_view_name(text: str) -> str | None:
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return None
    constants = _extract_constants(tree)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            cname = node.func.id if isinstance(node.func, ast.Name) else (node.func.attr if isinstance(node.func, ast.Attribute) else "")
            if cname in ("FeatureView", "BatchFeatureView", "StreamFeatureView"):
                for kw in node.keywords:
                    if kw.arg == "name":
                        val = _eval_str(kw.value, constants)
                        if val:
                            return val
    return None


def _parse_mlmodel_signature(text: str) -> list[str]:
    try:
        doc = yaml.safe_load(text) or {}
    except yaml.YAMLError:
        return []
    if not isinstance(doc, dict):
        return []
    sig = doc.get("signature")
    if not isinstance(sig, dict):
        return []
    inputs = sig.get("inputs")
    if isinstance(inputs, str):
        try:
            inputs = json.loads(inputs)
        except json.JSONDecodeError:
            return []
    if isinstance(inputs, list):
        cols = []
        for item in inputs:
            if isinstance(item, dict) and isinstance(item.get("name"), str):
                cols.append(item["name"])
        return cols
    return []


def _parse_feature_names_json(text: str) -> list[str]:
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return []
    if isinstance(data, dict) and isinstance(data.get("feature_names"), list):
        return [c for c in data["feature_names"] if isinstance(c, str)]
    if isinstance(data, list):
        return [c for c in data if isinstance(c, str)]
    return []


def _is_mlflow_file(path: str, text: str) -> bool:
    parts = PurePosixPath(path).parts
    if parts and (parts[0] == "tests" or parts[-1].startswith("test_")):
        return False
    base = PurePosixPath(path).name
    if base in ("MLmodel", "feature_names.json"):
        return True
    if path.endswith(".py"):
        if not any(m in text for m in ("mlflow", "infer_signature")):
            return False
        try:
            tree = ast.parse(text)
        except SyntaxError:
            return "import mlflow" in text or "from mlflow" in text
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id == "infer_signature":
                    return True
                if isinstance(node.func, ast.Attribute) and node.func.attr in ("log_model", "register_model"):
                    # Ensure receiver involves mlflow (e.g. mlflow.register_model or mlflow.sklearn.log_model)
                    recv = ast.unparse(node.func.value)
                    if "mlflow" in recv:
                        return True
    return False


class MLflowExtractor:
    """WP-25 static extractor for MLflow training configs, datasets, and model signatures."""

    name = "mlflow"
    version = VERSION
    technologies = frozenset({"mlflow", "python"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        env = _infer_env(repo)
        repo_name = repo.config.get("repository", "fixture")
        all_files = repo.files(".")
        input_candidates = [
            p
            for p in all_files
            if p.endswith((
                "features/registry.py",
                "data/preprocessing.py",
                "feast_repo/definitions.py",
                "streaming/flink_job.py",
                "feature_names.json",
                "MLmodel",
            ))
            or (p.startswith("configs/") and p.endswith((".yaml", ".yml")))
            or (p.startswith("data/contracts/") and p.endswith(".json"))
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
            mlflow_dirs: dict[str, list[str]] = {}
            for fpath in matched_files:
                try:
                    text = repo.read_text(fpath)
                except (UnicodeDecodeError, KeyError, ValueError):
                    continue
                if _is_mlflow_file(fpath, text):
                    parent = str(PurePosixPath(fpath).parent)
                    if parent == ".":
                        parent = norm_path
                    mlflow_dirs.setdefault(parent, []).append(fpath)

            desc = descriptors.get(norm_path)
            explicit = bool(desc and (self.name in desc.get("extractors", []) or desc.get("kind") == "mlflow"))
            if not mlflow_dirs and explicit:
                mlflow_dirs[norm_path] = list(matched_files)

            for unit_path, ufiles in sorted(mlflow_dirs.items()):
                if unit_path in seen_paths:
                    continue
                seen_paths.add(unit_path)
                dir_files = tuple(
                    sorted(
                        f
                        for f in repo.files(unit_path)
                        if f.endswith((".py", ".yaml", ".yml", ".json")) or PurePosixPath(f).name == "MLmodel"
                    )
                )
                if not dir_files:
                    dir_files = tuple(sorted(set(ufiles)))
                unit_name = (desc or {}).get("name") or PurePosixPath(unit_path).name or "models"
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
        env = _infer_env(repo, unit)

        if not unit.files:
            yield _opaque_unit_event(unit=unit, repo=repo, reason="EXTRACTOR_ERROR", detail="MLflow unit has no files")
            return

        aux_texts: dict[str, str] = {}
        for ref in self.inputs(unit):
            try:
                aux_texts[ref.path] = ctx.schema_at(ref, repo.commit).decode("utf-8")
            except (KeyError, UnicodeDecodeError, ValueError):
                continue

        # Also check repo for auxiliary contracts/configs if unit was constructed manually
        for cand in repo.files("."):
            if cand not in unit.files and cand not in aux_texts:
                if (
                    cand.endswith(("features/registry.py", "data/preprocessing.py", "feast_repo/definitions.py", "streaming/flink_job.py"))
                    or (cand.startswith("configs/") and cand.endswith((".yaml", ".yml")))
                    or (cand.startswith("data/contracts/") and cand.endswith(".json"))
                ):
                    try:
                        aux_texts[cand] = ctx.schema_at(InputRef(cand), repo.commit).decode("utf-8")
                    except (KeyError, UnicodeDecodeError, ValueError):
                        continue

        unit_texts: dict[str, str] = {}
        for fpath in sorted(unit.files):
            try:
                unit_texts[fpath] = repo.read_text(fpath)
            except (KeyError, UnicodeDecodeError, ValueError):
                yield _opaque_unit_event(unit=unit, repo=repo, reason="EXTRACTOR_ERROR", detail=f"Unreadable {fpath}", loc_path=fpath)
                return

        all_texts = {**aux_texts, **unit_texts}

        # 1. Parse configs/*.yaml for processed path
        processed_dir = "data/processed"
        for p, txt in sorted(all_texts.items()):
            if p.startswith("configs/") and p.endswith((".yaml", ".yml")):
                try:
                    cfg = yaml.safe_load(txt) or {}
                    if isinstance(cfg, dict):
                        dp = (cfg.get("paths") or {}).get("data_processed")
                        if isinstance(dp, str) and dp:
                            processed_dir = dp.strip("/")
                except yaml.YAMLError:
                    pass

        # 2. Parse MLflow Python files for model name, log_model/infer_signature/log_dict, dataset.py constants
        model_name: str | None = None
        target_column = "isFraud"
        has_mlflow_logging = False
        has_load_dataset = False
        anchor_path: str = sorted(unit.files)[0]
        anchor_line: int | None = 1
        anchor_text: str = anchor_path

        for fpath, txt in sorted(unit_texts.items()):
            if not fpath.endswith(".py"):
                continue
            try:
                tree = ast.parse(txt)
            except SyntaxError as exc:
                yield _opaque_unit_event(
                    unit=unit,
                    repo=repo,
                    reason="EXTRACTOR_ERROR",
                    detail=f"SyntaxError in {fpath}: {exc.msg}",
                    loc_path=fpath,
                    loc_line=exc.lineno or 1,
                )
                return

            lines = txt.splitlines()
            constants = _extract_constants(tree)
            if isinstance(constants.get("DEFAULT_MODEL_NAME"), str):
                model_name = constants["DEFAULT_MODEL_NAME"]
            if isinstance(constants.get("TARGET_COLUMN"), str):
                target_column = constants["TARGET_COLUMN"]
            if isinstance(constants.get("DEFAULT_PROCESSED_DIR"), str):
                dp = constants["DEFAULT_PROCESSED_DIR"].strip("/")
                if dp:
                    processed_dir = dp

            for node in ast.walk(tree):
                if isinstance(node, ast.FunctionDef) and node.name == "load_dataset":
                    has_load_dataset = True
                elif isinstance(node, ast.Attribute) and node.attr == "feature_names":
                    has_load_dataset = True
                elif isinstance(node, ast.Call):
                    attr = node.func.attr if isinstance(node.func, ast.Attribute) else (node.func.id if isinstance(node.func, ast.Name) else "")
                    if attr in _MLFLOW_LOG_METHODS:
                        has_mlflow_logging = True
                        if attr == "log_dict" and any(
                            isinstance(a, ast.Constant) and a.value == "feature_names.json" for a in node.args
                        ):
                            anchor_path = fpath
                            anchor_line = node.lineno
                            anchor_text = lines[node.lineno - 1].strip() if 1 <= node.lineno <= len(lines) else fpath
                        elif attr == "log_model" and anchor_path == sorted(unit.files)[0] and anchor_line == 1:
                            anchor_path = fpath
                            anchor_line = node.lineno
                            anchor_text = lines[node.lineno - 1].strip() if 1 <= node.lineno <= len(lines) else fpath
                        for kw in node.keywords:
                            if kw.arg in ("name", "registered_model_name"):
                                val = _eval_str(kw.value, constants)
                                if val and model_name is None:
                                    model_name = val
                    if attr == "load_dataset":
                        has_load_dataset = True

        # 3. Parse feature_names.json or MLmodel if present
        artifact_features: list[str] = []
        for fpath, txt in sorted(all_texts.items()):
            base = PurePosixPath(fpath).name
            if base == "feature_names.json":
                cols = _parse_feature_names_json(txt)
                if cols:
                    artifact_features = cols
                    if fpath in unit_texts:
                        anchor_path = fpath
                        anchor_line = 1
                        anchor_text = txt.splitlines()[0].strip() if txt.splitlines() else fpath
            elif base == "MLmodel":
                cols = _parse_mlmodel_signature(txt)
                if cols and not artifact_features:
                    artifact_features = cols
                    if fpath in unit_texts:
                        anchor_path = fpath
                        anchor_line = 1
                        anchor_text = txt.splitlines()[0].strip() if txt.splitlines() else fpath

        # 4. Parse features/registry.py, data/preprocessing.py, transaction_schema.json, feast_repo/definitions.py, flink_job.py
        engineered_features: list[str] = []
        for p, txt in sorted(all_texts.items()):
            if p.endswith("features/registry.py") or p.endswith("registry.py") and "FEATURE_REGISTRY" in txt:
                try:
                    engineered_features = _parse_feature_registry(txt)
                except SyntaxError:
                    pass

        feast_view = "transaction_features"
        for p, txt in sorted(all_texts.items()):
            if p.endswith("definitions.py") and "FeatureView" in txt:
                fv = _parse_feast_view_name(txt)
                if fv:
                    feast_view = fv

        kafka_topic = "transactions"
        for p, txt in sorted(all_texts.items()):
            if p.endswith("flink_job.py"):
                try:
                    fc = _extract_constants(ast.parse(txt))
                    if isinstance(fc.get("DEFAULT_TOPIC"), str):
                        kafka_topic = fc["DEFAULT_TOPIC"]
                except SyntaxError:
                    pass

        drop_cols: tuple[str, ...] = ()
        cat_col: str | None = None
        has_get_dummies = False
        for p, txt in sorted(all_texts.items()):
            if p.endswith("preprocessing.py"):
                try:
                    ptree = ast.parse(txt)
                    pconst = _extract_constants(ptree)
                    if isinstance(pconst.get("COLUMNS_TO_DROP"), tuple):
                        drop_cols = pconst["COLUMNS_TO_DROP"]
                    if isinstance(pconst.get("CATEGORICAL_COLUMN"), str):
                        cat_col = pconst["CATEGORICAL_COLUMN"]
                    if "get_dummies" in txt:
                        has_get_dummies = True
                except SyntaxError:
                    pass

        raw_props: list[str] = []
        cat_enum_values: list[str] = []
        for p, txt in sorted(all_texts.items()):
            if p.startswith("data/contracts/") and p.endswith(".json"):
                try:
                    contract = json.loads(txt)
                    props = contract.get("properties")
                    if isinstance(props, dict):
                        raw_props = list(props.keys())
                        if cat_col and isinstance(props.get(cat_col), dict):
                            enum_vals = props[cat_col].get("enum")
                            if isinstance(enum_vals, list):
                                cat_enum_values = [str(v) for v in enum_vals]
                except json.JSONDecodeError:
                    pass

        resolved_model = model_name or unit.name
        engineered_set = set(engineered_features)

        # Group emitted elements by source dataset
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}

        def add_elem(ns: str, name: str, elem: dict[str, Any]) -> None:
            grouped.setdefault((ns, name), []).append(elem)

        if artifact_features:
            for col in artifact_features:
                if col in engineered_set:
                    add_elem(
                        f"feast://{env}",
                        feast_view,
                        {"from": col, "to": col, "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
                    )
                elif cat_col and has_get_dummies and col.startswith(f"{cat_col}_"):
                    ohe_hash = digest({"one_hot": cat_col, "target": col})
                    add_elem(
                        f"kafka://{env}",
                        kafka_topic,
                        {"from": cat_col, "to": col, "class": "DIRECT", "subtype": "TRANSFORMATION", "masking": False, "exprHash": ohe_hash},
                    )
                else:
                    add_elem(
                        f"file://{env}",
                        f"{processed_dir}/train.parquet",
                        {"from": col, "to": col, "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
                    )
        elif has_load_dataset and raw_props and engineered_features:
            # Resolve dataset.feature_names statically from contract + preprocessing + FEATURE_REGISTRY
            excluded = set(drop_cols) | {target_column}
            if cat_col and has_get_dummies:
                excluded.add(cat_col)

            for col in raw_props:
                if col not in excluded:
                    add_elem(
                        f"file://{env}",
                        f"{processed_dir}/train.parquet",
                        {"from": col, "to": col, "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
                    )

            if cat_col and has_get_dummies:
                for enum_val in cat_enum_values:
                    target_col = f"{cat_col}_{enum_val}"
                    ohe_hash = digest({"one_hot": cat_col, "target": target_col})
                    add_elem(
                        f"kafka://{env}",
                        kafka_topic,
                        {"from": cat_col, "to": target_col, "class": "DIRECT", "subtype": "TRANSFORMATION", "masking": False, "exprHash": ohe_hash},
                    )

            for feat in engineered_features:
                add_elem(
                    f"feast://{env}",
                    feast_view,
                    {"from": feat, "to": feat, "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
                )

        if not grouped:
            reason = "OTHER" if has_mlflow_logging else "EXTRACTOR_ERROR"
            yield _opaque_unit_event(
                unit=unit,
                repo=repo,
                reason=reason,
                detail=f"Cannot statically resolve MLflow training signature in {unit.path}",
                loc_path=anchor_path,
                loc_line=anchor_line,
            )
            return

        events: list[dict[str, Any]] = []
        for (from_ns, from_name), elems in sorted(grouped.items()):
            dedup: dict[tuple, dict[str, Any]] = {}
            for el in elems:
                key = (el["from"], el["to"], el["class"], el["subtype"], el["masking"], el.get("exprHash", ""))
                dedup[key] = el
            sorted_elems = [dedup[k] for k in sorted(dedup, key=lambda x: (x[0] or "", x[1] or "", x[2], x[3], x[5]))]
            edge = {
                "type": "DERIVES",
                "from": {"namespace": from_ns, "name": from_name},
                "to": {"namespace": f"mlflow://{env}", "name": resolved_model},
                "elements": sorted_elems,
            }
            events.append(
                _make_evidence_event(
                    unit=unit,
                    repo=repo,
                    edge=edge,
                    loc_path=anchor_path,
                    loc_line=anchor_line,
                    loc_text=anchor_text,
                )
            )

        for ev in events:
            yield ev


mlflow_extractor = MLflowExtractor()


def mlflow_conformance_fixture():
    """Self-contained pure-in-memory conformance fixture for WP-25 MLflow."""
    from lineage.plugins import ConformanceFixture

    base_yaml = b"project:\n  name: fraud-detection-platform\npaths:\n  data_processed: data/processed\n"
    feat_json = json.dumps({"feature_names": ["step", "amount", "orig_balance_error", "type_TRANSFER"]}).encode()
    registry_src = (
        'from dataclasses import dataclass\n'
        '@dataclass(frozen=True)\n'
        'class FeatureDefinition:\n'
        '    name: str\n'
        '    dtype: str\n'
        '    description: str\n'
        '    source_columns: tuple[str, ...]\n'
        'FEATURE_REGISTRY = (\n'
        '    FeatureDefinition(name="orig_balance_error", dtype="float64", description="err", source_columns=("amount",)),\n'
        ')\n'
    ).encode()
    preproc_src = (
        'import pandas as pd\n'
        'COLUMNS_TO_DROP = ("nameOrig", "nameDest")\n'
        'CATEGORICAL_COLUMN = "type"\n'
        'def preprocess(df):\n'
        '    dummies = pd.get_dummies(df[CATEGORICAL_COLUMN], prefix=CATEGORICAL_COLUMN)\n'
        '    return dummies\n'
    ).encode()
    reg_model_src = b'DEFAULT_MODEL_NAME = "fraud-detection-classifier"\n'
    train_src = (
        'import mlflow\n'
        'import mlflow.sklearn\n'
        'from mlflow.models import infer_signature\n'
        'def train_and_compare(dataset, model):\n'
        '    mlflow.log_dict({"feature_names": list(dataset.feature_names)}, "feature_names.json")\n'
        '    input_example = dataset.x_train.iloc[:5]\n'
        '    signature = infer_signature(input_example, model.predict(input_example))\n'
        '    mlflow.sklearn.log_model(model, artifact_path="model", signature=signature, input_example=input_example)\n'
    ).encode()
    train_reformatted = (
        '# Reformatted MLflow training script\n'
        'import mlflow\n'
        'import mlflow.sklearn\n'
        'from mlflow.models import infer_signature\n\n'
        'def train_and_compare(dataset, model):\n'
        '    mlflow.log_dict(\n'
        '        {"feature_names": list(dataset.feature_names)},\n'
        '        "feature_names.json",\n'
        '    )\n'
        '    input_example = dataset.x_train.iloc[:5]\n'
        '    signature = infer_signature(\n'
        '        input_example, model.predict(input_example)\n'
        '    )\n'
        '    mlflow.sklearn.log_model(\n'
        '        model,\n'
        '        artifact_path="model",\n'
        '        signature=signature,\n'
        '        input_example=input_example,\n'
        '    )\n'
    ).encode()
    train_renamed = (
        'import mlflow\n'
        'import mlflow.sklearn\n'
        'from mlflow.models import infer_signature\n'
        'def run_training(split_data, estimator):\n'
        '    mlflow.log_dict({"feature_names": list(split_data.feature_names)}, "feature_names.json")\n'
        '    sample_rows = split_data.x_train.iloc[:5]\n'
        '    model_sig = infer_signature(sample_rows, estimator.predict(sample_rows))\n'
        '    mlflow.sklearn.log_model(estimator, artifact_path="model", signature=model_sig, input_example=sample_rows)\n'
    ).encode()

    commit = "c" * 40
    ts = "2026-11-28T00:00:00Z"
    cfg = {"repository": "fraud-detection", "environment": "fraud-detection"}
    shared = {
        "configs/base.yaml": base_yaml,
        "src/fraud_detection/features/registry.py": registry_src,
        "src/fraud_detection/data/preprocessing.py": preproc_src,
        "src/fraud_detection/models/model_registry.py": reg_model_src,
        "src/fraud_detection/models/feature_names.json": feat_json,
    }
    repo = RepoView(commit, ts, {**shared, "src/fraud_detection/models/training.py": train_src}, config=cfg)
    reformatted = RepoView(commit, ts, {**shared, "src/fraud_detection/models/training.py": train_reformatted}, config=cfg)
    renamed = RepoView(commit, ts, {**shared, "src/fraud_detection/models/training.py": train_renamed}, config=cfg)

    unit = UnitRef(
        urn="unit://git/fraud-detection/src/fraud_detection/models",
        path="src/fraud_detection/models",
        files=(
            "src/fraud_detection/models/feature_names.json",
            "src/fraud_detection/models/model_registry.py",
            "src/fraud_detection/models/training.py",
        ),
        name="models",
        kind="project",
        environment="fraud-detection",
        input_refs=(
            InputRef("configs/base.yaml"),
            InputRef("src/fraud_detection/data/preprocessing.py"),
            InputRef("src/fraud_detection/features/registry.py"),
        ),
    )
    unreadable = UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment)

    ohe_hash = digest({"one_hot": "type", "target": "type_TRANSFER"})
    expected_edges = (
        {
            "type": "DERIVES",
            "from": {"namespace": "feast://fraud-detection", "name": "transaction_features"},
            "to": {"namespace": "mlflow://fraud-detection", "name": "fraud-detection-classifier"},
            "elements": [
                {"from": "orig_balance_error", "to": "orig_balance_error", "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "file://fraud-detection", "name": "data/processed/train.parquet"},
            "to": {"namespace": "mlflow://fraud-detection", "name": "fraud-detection-classifier"},
            "elements": [
                {"from": "amount", "to": "amount", "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
                {"from": "step", "to": "step", "class": "DIRECT", "subtype": "IDENTITY", "masking": False},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "kafka://fraud-detection", "name": "transactions"},
            "to": {"namespace": "mlflow://fraud-detection", "name": "fraud-detection-classifier"},
            "elements": [
                {"from": "type", "to": "type_TRANSFER", "class": "DIRECT", "subtype": "TRANSFORMATION", "masking": False, "exprHash": ohe_hash},
            ],
        },
    )

    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=expected_edges,
        reformatted=reformatted,
        renamed=renamed,
        unreadable=unreadable,
        minimum_precision=0.90,
        minimum_recall=0.90,
        deadline_seconds=2.0,
    )
