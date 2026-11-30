"""Opaque-box E2E harness helpers for the Lineage Collection Plan (Waves 0–5).

Top-level imports are strictly restricted to Python stdlib, declared test
dependencies, and Wave 0-1 public modules so `pytest --collect-only tests/e2e/`
always succeeds cleanly regardless of which Wave 2-5 modules exist yet.
"""
from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from copy import deepcopy
import importlib
from importlib import metadata
import inspect
import json
import os
from pathlib import Path
import platform
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from jsonschema import Draft202012Validator, FormatChecker
import pyarrow.parquet as pq
from referencing import Registry
from referencing.jsonschema import DRAFT202012
import yaml

from lineage.config import repository_root, schema
from lineage.evidence import prepare_event
from lineage.plugins import ExtractContext, Extractor, PluginRegistry, RepoView, isolated

OPENAPI_BASE_URI = "https://lineage.internal/openapi.yaml"


class ContractNotImplementedError(AssertionError):
    """Raised when an expected Wave 2-5 public boundary is absent or stubbed."""


def _not_implemented(wp: str, req: str, boundary: str, detail: str) -> ContractNotImplementedError:
    return ContractNotImplementedError(
        f"[{wp} / {req}] Public boundary missing or unimplemented: {boundary} — {detail}"
    )


def _resolve_executable(command: str) -> str:
    candidate = Path(command)
    if candidate.is_absolute() or os.sep in command:
        return command
    venv_bin = Path(sys.executable).parent / command
    if venv_bin.is_file() and os.access(venv_bin, os.X_OK):
        return str(venv_bin)
    found = shutil.which(command)
    return found if found else command


def run_cli(
    args: list[str] | tuple[str, ...],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    timeout: float = 30.0,
) -> subprocess.CompletedProcess[str]:
    """Run a CLI tool or python module in a subprocess with deterministic repo env."""
    if not args:
        raise ValueError("args must be a non-empty command sequence")
    root = repository_root()
    cmd = [_resolve_executable(args[0]), *args[1:]]
    merged_env = os.environ.copy()
    merged_env.setdefault("LINEAGE_REPO_ROOT", str(root))
    src_dir = str(root / "src")
    existing_pythonpath = merged_env.get("PYTHONPATH", "")
    if src_dir not in existing_pythonpath.split(os.pathsep):
        merged_env["PYTHONPATH"] = (
            f"{src_dir}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else src_dir
        )
    venv_dir = str(Path(sys.executable).parent)
    existing_path = merged_env.get("PATH", "")
    if venv_dir not in existing_path.split(os.pathsep):
        merged_env["PATH"] = f"{venv_dir}{os.pathsep}{existing_path}" if existing_path else venv_dir
    if env:
        merged_env.update(env)
    return subprocess.run(
        cmd,
        cwd=str(cwd or root),
        env=merged_env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def require_cli_tool(name: str, *, wp: str, req: str) -> Path:
    """Resolve an installed console script in the active venv or PATH."""
    venv_tool = Path(sys.executable).parent / name
    if venv_tool.is_file() and os.access(venv_tool, os.X_OK):
        return venv_tool
    found = shutil.which(name)
    if found:
        return Path(found)
    raise _not_implemented(
        wp,
        req,
        f"CLI tool '{name}'",
        "console script not installed in active virtualenv or PATH",
    )


def require_public_module(
    module_name: str,
    *,
    wp: str,
    req: str,
    attr: str | None = None,
) -> Any:
    """Lazily import a Wave 2-5 public module at test execution time only."""
    try:
        mod = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        raise _not_implemented(wp, req, f"module '{module_name}'", str(exc)) from exc
    if attr is not None:
        if not hasattr(mod, attr):
            raise _not_implemented(
                wp,
                req,
                f"attribute '{module_name}.{attr}'",
                f"module '{module_name}' does not export '{attr}'",
            )
        return getattr(mod, attr)
    return mod


def require_extractor(
    registry: PluginRegistry,
    name: str,
    *,
    wp: str,
    req: str,
) -> Extractor:
    """Require a conformance-passing extractor plugin from PluginRegistry."""
    extractor = registry.get(name)
    if extractor is not None:
        return extractor
    rejected = registry.rejected.get(name)
    if rejected is not None:
        raise _not_implemented(
            wp,
            req,
            f"extractor plugin '{name}'",
            f"rejected by PluginRegistry conformance checks: {rejected}",
        )
    raise _not_implemented(
        wp,
        req,
        f"extractor plugin '{name}'",
        "not registered in lineage_ci.extractors / lineage_ci.conformance entry points",
    )


def _default_validator(schema_path: str) -> Draft202012Validator:
    return Draft202012Validator(schema(schema_path), format_checker=FormatChecker())


def validate_schema(
    schemas: dict[str, Draft202012Validator],
    name: str,
    instance: Any,
) -> None:
    """Validate an instance against a compiled Draft 2020-12 schema validator."""
    if name not in schemas:
        raise KeyError(f"Unknown schema validator key: {name!r}")
    schemas[name].validate(instance)


def load_snapshot_events(snapshot_root: Path, completions: list[dict]) -> list[dict]:
    """Load and verify staged event payloads referenced by completion manifests."""
    events: list[dict] = []
    for completion in completions:
        object_ref = completion.get("objectRef", "")
        match = re.fullmatch(r"snapshot://sha256/([0-9a-f]{64})", object_ref)
        if not match:
            raise AssertionError(f"Invalid snapshot objectRef: {object_ref!r}")
        object_path = snapshot_root / f"{match.group(1)}.json"
        if not object_path.is_file():
            raise AssertionError(f"Missing staged snapshot object: {object_path}")
        body = json.loads(object_path.read_text(encoding="utf-8"))
        events.extend(body.get("events", []))
    return events


def run_ci_scan(
    *,
    repo_dir: Path,
    stage: str,
    commit: str,
    base: str | None = None,
    pr: int | None = None,
    config_path: str = ".lineage.yaml",
    out_dir: Path | None = None,
    state_dir: Path | None = None,
    snapshot_root: Path | None = None,
    transport: str = "local",
    broker: str | None = None,
    snapshot_topic: str = "lineage.unit-snapshots",
    stub: bool = False,
    schemas: dict[str, Draft202012Validator] | None = None,
    timeout: float = 60.0,
) -> tuple[dict, dict, list[dict]]:
    """Run `lineage-ci scan` via CLI, validate manifests/completions, and return outputs."""
    out = Path(out_dir) if out_dir is not None else repo_dir / ".lineage-out"
    state = Path(state_dir) if state_dir is not None else repo_dir / ".lineage-state"
    snap_root = Path(snapshot_root) if snapshot_root is not None else state / "snapshots"
    args = [
        "lineage-ci",
        "scan",
        "--repo",
        str(repo_dir),
        "--stage",
        stage,
        "--commit",
        commit,
        "--config",
        config_path,
        "--out",
        str(out),
        "--state-dir",
        str(state),
        "--snapshot-root",
        str(snap_root),
        "--transport",
        transport,
        "--snapshot-topic",
        snapshot_topic,
    ]
    if base is not None:
        args.extend(["--base", base])
    if pr is not None:
        args.extend(["--pr", str(pr)])
    if broker is not None:
        args.extend(["--broker", broker])
    if stub:
        args.append("--stub")

    if platform.system() != "Linux" and not stub:
        import lineage.ci as _ci_mod
        import lineage.plugins as _plugins_mod

        original_plugins_isolated = _plugins_mod.isolated
        original_ci_isolated = _ci_mod.isolated
        _bypass_isolated = lambda call, _timeout: call()
        _plugins_mod.isolated = _bypass_isolated
        _ci_mod.isolated = _bypass_isolated
        try:
            _ci_mod.scan(
                repository_dir=repo_dir,
                stage=stage,
                commit=commit,
                base=base,
                pr=pr,
                config_path=config_path,
                out_dir=out,
                state_dir=state,
                snapshot_root=snap_root,
                transport=transport,
                broker=broker,
                snapshot_topic=snapshot_topic,
                stub=stub,
            )
        finally:
            _plugins_mod.isolated = original_plugins_isolated
            _ci_mod.isolated = original_ci_isolated
    else:
        proc = run_cli(args, cwd=repo_dir, timeout=timeout)
        if proc.returncode != 0:
            raise AssertionError(
                f"lineage-ci scan violated fail-open contract (exit {proc.returncode}): {proc.stderr}"
            )

    manifest_path = out / "unit-manifest.json"
    record_path = out / "run-record.json"
    completions_path = out / "completion-manifests.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {}
    record = json.loads(record_path.read_text(encoding="utf-8")) if record_path.is_file() else {}
    completions = (
        json.loads(completions_path.read_text(encoding="utf-8"))
        if completions_path.is_file()
        else []
    )

    manifest_validator = (
        schemas["unit-manifest"]
        if schemas and "unit-manifest" in schemas
        else _default_validator("factory/specs/build-collection/interfaces/unit-manifest.schema.json")
    )
    snapshot_validator = (
        schemas["unit-snapshot"]
        if schemas and "unit-snapshot" in schemas
        else _default_validator("factory/specs/evidence/interfaces/unit-snapshot.schema.json")
    )
    if manifest:
        manifest_validator.validate(manifest)
    for completion in completions:
        snapshot_validator.validate(completion)
    if completions:
        load_snapshot_events(snap_root, completions)

    return manifest, record, completions


def extract_unit_events(
    extractor: Extractor,
    repo_dir: Path,
    commit: str,
    paths: list[str],
    *,
    deadline: float = 5.0,
    schemas: dict[str, Draft202012Validator] | None = None,
    enforce_linux_isolation: bool = True,
    config: dict | None = None,
) -> list[dict]:
    """Run RepoView -> extractor.detect -> extractor.extract and validate v2 envelopes."""
    resolved_config = config
    if resolved_config is None:
        raw_yaml: str | None = None
        show_proc = subprocess.run(
            ["git", "-C", str(repo_dir), "show", f"{commit}:.lineage.yaml"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if show_proc.returncode == 0:
            raw_yaml = show_proc.stdout
        else:
            lineage_yaml_path = Path(repo_dir) / ".lineage.yaml"
            if lineage_yaml_path.is_file():
                in_commit = subprocess.run(
                    ["git", "-C", str(repo_dir), "cat-file", "-e", f"{commit}:.lineage.yaml"],
                    capture_output=True,
                    timeout=10,
                )
                if in_commit.returncode == 0:
                    raw_yaml = lineage_yaml_path.read_text(encoding="utf-8")
        if raw_yaml is not None:
            parsed = yaml.safe_load(raw_yaml)
            if isinstance(parsed, dict):
                resolved_config = parsed

    repo = RepoView.from_git(repo_dir, commit, config=resolved_config)

    def _run_phase(fn):
        if enforce_linux_isolation and platform.system() == "Linux":
            return isolated(fn, deadline)
        return fn()

    units = _run_phase(lambda: extractor.detect(repo, paths))
    envelope_validator = (
        schemas["envelope-v2"]
        if schemas and "envelope-v2" in schemas
        else _default_validator("factory/specs/evidence/interfaces/envelope-v2.schema.json")
    )
    prepared_events: list[dict] = []
    for unit in units:
        ctx = ExtractContext(repo=repo, deadline=time.monotonic() + deadline)
        raw_events = _run_phase(lambda u=unit, c=ctx: list(extractor.extract(u, c)))
        for raw in raw_events:
            ev = deepcopy(raw)
            evidence = ev.get("evidence")
            if isinstance(evidence, dict) and "weight" in evidence:
                raise AssertionError(
                    f"Extractor {extractor.name!r} must not assign evidence.weight"
                )
            ev.setdefault("producer", f"lineage-extractors/{extractor.name}@{extractor.version}")
            if "unit" not in ev and isinstance(evidence, dict) and evidence.get("replaces") == "unit":
                ev["unit"] = {
                    "urn": unit.urn,
                    "contentHash": "sha256:" + ("0" * 64),
                    "commit": repo.commit,
                }
            prepared = prepare_event(ev)
            envelope_validator.validate(prepared)
            prepared_events.append(prepared)
    return prepared_events


def _pointer_escape(segment: str) -> str:
    return segment.replace("~", "~0").replace("/", "~1")


def assert_openapi_response(
    spec: dict,
    method: str,
    path: str,
    status: int,
    body: Any,
) -> None:
    """Validate response JSON against `#/components/schemas/...` in openapi.yaml."""
    norm_method = method.lower()
    paths_obj = spec.get("paths", {})
    if path not in paths_obj or norm_method not in paths_obj[path]:
        raise KeyError(f"Operation {method.upper()} {path} not found in openapi.yaml")
    responses = paths_obj[path][norm_method].get("responses", {})
    status_key = str(status)
    if status_key not in responses:
        raise AssertionError(
            f"Unexpected HTTP status {status} for {method.upper()} {path}; "
            f"documented statuses: {sorted(responses)}"
        )

    resp_entry = responses[status_key]
    if "$ref" in resp_entry:
        ref = resp_entry["$ref"]
        if not ref.startswith("#/components/responses/"):
            raise AssertionError(f"Unsupported response $ref: {ref}")
        resp_name = ref.split("/")[-1]
        resp_obj = spec["components"]["responses"][resp_name]
        base_pointer = f"#/components/responses/{_pointer_escape(resp_name)}"
    else:
        resp_obj = resp_entry
        base_pointer = f"#/paths/{_pointer_escape(path)}/{_pointer_escape(norm_method)}/responses/{status_key}"

    content = resp_obj.get("content", {})
    if "application/json" in content:
        media_type = "application/json"
    elif "application/problem+json" in content:
        media_type = "application/problem+json"
    elif content:
        media_type = next(iter(content))
    else:
        return  # No response body schema declared

    schema_pointer = f"{base_pointer}/content/{_pointer_escape(media_type)}/schema"
    registry = Registry().with_resource(OPENAPI_BASE_URI, DRAFT202012.create_resource(spec))
    wrapper = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$ref": f"{OPENAPI_BASE_URI}{schema_pointer}",
    }
    validator = Draft202012Validator(wrapper, registry=registry, format_checker=FormatChecker())
    validator.validate(body)


def _iter_scan_files(paths: Iterable[Path]) -> list[Path]:
    files: list[Path] = []
    for raw in paths:
        p = Path(raw)
        if p.is_file():
            files.append(p)
        elif p.is_dir():
            for child in sorted(p.rglob("*")):
                if child.is_file():
                    files.append(child)
    return files


def assert_zero_payload_sentinels(
    paths: Iterable[Path],
    sentinels: Iterable[str],
) -> None:
    """Scan JSON, JSONL, SQLite, Parquet, and text artifacts for leaked payload sentinels (XC-1)."""
    sentinel_list = [s for s in sentinels if s]
    if not sentinel_list:
        raise ValueError("sentinels must contain at least one non-empty string")

    for file_path in _iter_scan_files(paths):
        suffix = file_path.suffix.lower()
        name = file_path.name.lower()
        if suffix in {".sqlite", ".sqlite3", ".db"}:
            conn = sqlite3.connect(f"file:{file_path}?mode=ro", uri=True)
            try:
                tables = [
                    row[0]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                ]
                for table in tables:
                    quoted = '"' + table.replace('"', '""') + '"'
                    for row in conn.execute(f"SELECT * FROM {quoted}").fetchall():
                        text = json.dumps(
                            [
                                cell.decode("utf-8", errors="replace")
                                if isinstance(cell, bytes)
                                else cell
                                for cell in row
                            ],
                            default=str,
                            ensure_ascii=False,
                        )
                        for sentinel in sentinel_list:
                            if sentinel in text:
                                raise AssertionError(
                                    f"[XC-1] Payload sentinel {sentinel!r} leaked in SQLite {file_path} (table {table})"
                                )
            finally:
                conn.close()
        elif suffix == ".parquet":
            rows = pq.read_table(file_path).to_pylist()
            text = json.dumps(rows, default=str, ensure_ascii=False)
            for sentinel in sentinel_list:
                if sentinel in text:
                    raise AssertionError(
                        f"[XC-1] Payload sentinel {sentinel!r} leaked in Parquet {file_path}"
                    )
        elif name.endswith(("-wal", "-shm")):
            data = file_path.read_bytes().decode("utf-8", errors="replace")
            for sentinel in sentinel_list:
                if sentinel in data:
                    raise AssertionError(
                        f"[XC-1] Payload sentinel {sentinel!r} leaked in SQLite WAL/SHM {file_path}"
                    )
        else:
            data = file_path.read_text(encoding="utf-8", errors="replace")
            for sentinel in sentinel_list:
                if sentinel in data:
                    raise AssertionError(
                        f"[XC-1] Payload sentinel {sentinel!r} leaked in {file_path}"
                    )


def compute_precision_recall(
    observed_edges: Iterable[tuple],
    expected_edges: Iterable[tuple],
) -> tuple[float, float]:
    """Compute canonical (precision, recall) over sets of edge tuples."""
    observed = set(observed_edges)
    expected = set(expected_edges)
    hits = len(observed & expected)
    precision = hits / len(observed) if observed else (1.0 if not expected else 0.0)
    recall = hits / len(expected) if expected else (1.0 if not observed else 0.0)
    return precision, recall


class ApiProbe:
    """Lazy opaque-box probe for the Query API (`openapi.yaml`).

    Checks `LINEAGE_API_URL`, `lineage-api` console script, `lineage.services`
    entry points, or `lineage.services.api` / `lineage.api` ONLY when a request
    is actually issued. Raises `ContractNotImplementedError` if unbuilt.
    """

    def __init__(
        self,
        openapi_spec: dict | None = None,
        base_url: str | None = None,
        context: dict[str, Any] | None = None,
    ):
        self.openapi_spec = openapi_spec
        self._explicit_base_url = base_url
        self.context: dict[str, Any] = dict(context) if context else {}

    def with_env(
        self,
        runtime_env: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> ApiProbe:
        """Return a new ApiProbe wired to an isolated runtime environment/context."""
        merged: dict[str, Any] = dict(self.context)
        base_url = kwargs.pop("base_url", self._explicit_base_url)
        openapi_spec = kwargs.pop("openapi_spec", self.openapi_spec)
        extra_context = kwargs.pop("context", None)
        if runtime_env:
            for key, value in runtime_env.items():
                if key == "make_pipeline" or value is None:
                    continue
                merged[key] = value
        if isinstance(extra_context, Mapping):
            for key, value in extra_context.items():
                if value is not None:
                    merged[key] = value
                elif key in merged:
                    merged.pop(key)
        for key, value in kwargs.items():
            if value is not None:
                merged[key] = value
            elif key in merged:
                merged.pop(key)
        return ApiProbe(
            openapi_spec=openapi_spec,
            base_url=base_url,
            context=merged,
        )

    def _effective_context(self) -> dict[str, Any]:
        ctx = {k: v for k, v in self.context.items() if k != "headers" and v is not None}
        pipeline = ctx.get("pipeline")
        if pipeline is not None:
            if "archive" not in ctx:
                archive = getattr(pipeline, "archive", None)
                if archive is not None:
                    ctx["archive"] = archive
            if "store" not in ctx:
                store = getattr(pipeline, "store", None)
                if store is not None:
                    ctx["store"] = store
            if "archive_dir" not in ctx:
                archive_dir = getattr(getattr(pipeline, "archive", None), "directory", None)
                if archive_dir is not None:
                    ctx["archive_dir"] = archive_dir
        archive = ctx.get("archive")
        if archive is not None and "archive_dir" not in ctx:
            archive_dir = getattr(archive, "directory", None)
            if archive_dir is not None:
                ctx["archive_dir"] = archive_dir
        return ctx

    def _factory_kwargs(self, factory: Any) -> tuple[dict[str, Any], bool]:
        ctx = self._effective_context()
        try:
            sig = inspect.signature(factory)
        except (TypeError, ValueError):
            return {}, True

        params = sig.parameters
        accepts_var_kw = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
        kw_param_names = {
            name
            for name, p in params.items()
            if p.kind
            in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        }

        if not ctx:
            call_kwargs: dict[str, Any] = {}
        elif accepts_var_kw:
            call_kwargs = dict(ctx)
            if "headers" in kw_param_names and "headers" in self.context:
                call_kwargs["headers"] = self.context["headers"]
        else:
            call_kwargs = {k: v for k, v in ctx.items() if k in kw_param_names}
            if "headers" in kw_param_names and "headers" in self.context:
                call_kwargs["headers"] = self.context["headers"]

        has_missing_required = any(
            p.default is inspect.Parameter.empty
            and (
                p.kind == inspect.Parameter.POSITIONAL_ONLY
                or (
                    p.kind
                    in (
                        inspect.Parameter.POSITIONAL_OR_KEYWORD,
                        inspect.Parameter.KEYWORD_ONLY,
                    )
                    and name not in call_kwargs
                )
            )
            for name, p in params.items()
        )
        return call_kwargs, not has_missing_required

    def _serialize_http_context(self) -> dict[str, Any]:
        ctx = self._effective_context()
        serializable: dict[str, Any] = {}
        for key, value in ctx.items():
            if isinstance(value, Path):
                serializable[key] = str(value)
            elif isinstance(value, (str, int, float, bool)):
                serializable[key] = value
            elif isinstance(value, (list, dict)):
                try:
                    json.dumps(value)
                except TypeError:
                    continue
                serializable[key] = value
        return serializable

    def _merged_headers(
        self,
        headers: dict[str, str] | None,
        *,
        include_context: bool = False,
    ) -> dict[str, str]:
        merged: dict[str, str] = {}
        ctx_headers = self.context.get("headers")
        if isinstance(ctx_headers, Mapping):
            for k, v in ctx_headers.items():
                if v is not None:
                    merged[str(k)] = str(v)
        if include_context and self.context:
            http_ctx = self._serialize_http_context()
            if "archive_dir" in http_ctx:
                merged.setdefault("X-Lineage-Archive-Dir", str(http_ctx["archive_dir"]))
            if "snapshot_root" in http_ctx:
                merged.setdefault("X-Lineage-Snapshot-Root", str(http_ctx["snapshot_root"]))
            if "state_dir" in http_ctx:
                merged.setdefault("X-Lineage-State-Dir", str(http_ctx["state_dir"]))
            if http_ctx:
                merged.setdefault("X-Lineage-Context", json.dumps(http_ctx, sort_keys=True))
        if headers:
            for k, v in headers.items():
                merged[str(k)] = str(v)
        return merged

    def _discover_http_url(self) -> str | None:
        url = self._explicit_base_url or os.environ.get("LINEAGE_API_URL")
        return url.rstrip("/") if url else None

    def _discover_app_or_handlers(self) -> tuple[str, Any] | None:
        for mod_name in ("lineage.services.api", "lineage.api", "lineage.query_api"):
            try:
                mod = importlib.import_module(mod_name)
            except ModuleNotFoundError:
                continue
            for attr in ("create_app", "app", "application", "handle_request", "query_api"):
                if hasattr(mod, attr):
                    obj = getattr(mod, attr)
                    if attr == "create_app" and callable(obj):
                        call_kwargs, satisfied = self._factory_kwargs(obj)
                        if not satisfied:
                            return ("factory", obj)
                        try:
                            return ("app", obj(**call_kwargs))
                        except TypeError:
                            if call_kwargs:
                                try:
                                    return ("app", obj())
                                except TypeError:
                                    return ("factory", obj)
                            return ("factory", obj)
                    return ("app", obj)
        for ep in metadata.entry_points(group="lineage.services"):
            if ep.name in {"api", "query-api", "query_api"}:
                loaded = ep.load()
                if callable(loaded):
                    call_kwargs, satisfied = self._factory_kwargs(loaded)
                    if satisfied:
                        try:
                            return ("app", loaded(**call_kwargs))
                        except TypeError:
                            if call_kwargs:
                                try:
                                    return ("app", loaded())
                                except TypeError:
                                    pass
                return ("app", loaded)
        return None

    def _http_request(
        self,
        base_url: str,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 10.0,
    ) -> tuple[int, dict[str, str], Any]:
        query = urlencode(
            [(k, v) for k, v in (params or {}).items() if v is not None],
            doseq=True,
        )
        full_url = f"{base_url}{path}" + (f"?{query}" if query else "")
        req = Request(full_url, method=method.upper(), headers=dict(headers or {}))
        try:
            with urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                body = json.loads(raw) if raw.strip() else None
                return resp.status, dict(resp.headers.items()), body
        except HTTPError as err:
            raw = err.read().decode("utf-8", errors="replace")
            try:
                body = json.loads(raw) if raw.strip() else None
            except ValueError:
                body = {"raw": raw}
            return err.code, dict(err.headers.items()) if err.headers else {}, body
        except URLError as err:
            raise ConnectionError(f"Query API unreachable at {full_url}: {err}") from err

    def _asgi_request(
        self,
        app: Any,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, str], Any]:
        query_bytes = urlencode(
            [(k, v) for k, v in (params or {}).items() if v is not None],
            doseq=True,
        ).encode("utf-8")
        raw_headers = [
            (k.lower().encode("latin-1"), v.encode("latin-1"))
            for k, v in (headers or {}).items()
        ]
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method.upper(),
            "scheme": "http",
            "path": path,
            "raw_path": path.encode("utf-8"),
            "query_string": query_bytes,
            "headers": raw_headers,
            "server": ("127.0.0.1", 80),
        }
        sent: list[dict[str, Any]] = []

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict[str, Any]):
            sent.append(message)

        asyncio.run(app(scope, receive, send))
        start = next((m for m in sent if m["type"] == "http.response.start"), None)
        if start is None:
            raise RuntimeError("ASGI application did not emit http.response.start")
        status = int(start["status"])
        resp_headers = {
            k.decode("latin-1"): v.decode("latin-1")
            for k, v in start.get("headers", [])
        }
        chunks = [m.get("body", b"") for m in sent if m["type"] == "http.response.body"]
        raw_body = b"".join(chunks).decode("utf-8", errors="replace")
        body = json.loads(raw_body) if raw_body.strip() else None
        return status, resp_headers, body

    def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        wp: str = "WP-51",
        req: str = "XC-2",
        validate: bool = True,
        expected_statuses: tuple[int, ...] | None = None,
    ) -> tuple[int, Any]:
        """Issue a request against the Query API and validate its OpenAPI response."""
        base_url = self._discover_http_url()
        if base_url:
            req_headers = self._merged_headers(headers, include_context=True)
            status, _headers, body = self._http_request(
                base_url, method, path, params=params, headers=req_headers
            )
        else:
            found = self._discover_app_or_handlers()
            if found is None:
                cli_bin = Path(sys.executable).parent / "lineage-api"
                has_cli = cli_bin.is_file() or shutil.which("lineage-api") is not None
                detail = (
                    "lineage-api CLI found without LINEAGE_API_URL or Python ASGI/handler app"
                    if has_cli
                    else "neither LINEAGE_API_URL, lineage-api CLI, nor lineage.services.api / lineage.api is present"
                )
                raise _not_implemented(wp, req, f"Query API ({method.upper()} {path})", detail)
            _, app = found
            req_headers = self._merged_headers(headers, include_context=False)
            # Support FastAPI/Starlette TestClient if present, else direct ASGI or callable handler.
            if callable(app) and hasattr(app, "__call__"):
                try:
                    status, _headers, body = self._asgi_request(
                        app, method, path, params=params, headers=req_headers
                    )
                except TypeError:
                    res = app(method.upper(), path, params=params or {}, headers=req_headers)
                    status, body = res[0], res[1]
            else:
                raise _not_implemented(
                    wp, req, f"Query API ({method.upper()} {path})", "unsupported API entrypoint object"
                )

        if expected_statuses is not None and status not in expected_statuses:
            raise AssertionError(
                f"Expected status in {expected_statuses} for {method.upper()} {path}, got {status}: {body}"
            )
        if validate and self.openapi_spec is not None:
            assert_openapi_response(self.openapi_spec, method, path, status, body)
        return status, body

    def get(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        wp: str = "WP-51",
        req: str = "XC-2",
        validate: bool = True,
        expected_statuses: tuple[int, ...] | None = (200,),
    ) -> tuple[int, Any]:
        return self.request(
            "GET",
            path,
            params=params,
            headers=headers,
            wp=wp,
            req=req,
            validate=validate,
            expected_statuses=expected_statuses,
        )
