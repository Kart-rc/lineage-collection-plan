"""BI metadata adapter interface (Slice 2 ready) and dbt exposures.yml adapter (WP-28)."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
import hashlib
from pathlib import PurePosixPath
import re

import yaml

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path
from lineage.urn import normalize as normalize_urn, parse as parse_urn

_REF_RE = re.compile(r"ref\(\s*['\"]([^'\"]+)['\"](?:\s*,\s*['\"]([^'\"]+)['\"])?\s*\)")
_SOURCE_RE = re.compile(r"source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)")


@dataclass(frozen=True)
class ExposureFieldMapping:
    from_field: str
    to_field: str | None
    dep_class: str = "DIRECT"  # DIRECT or INDIRECT
    subtype: str = "IDENTITY"
    expr_hash: str | None = None

    def to_element(self) -> dict:
        payload = f"bi:{self.dep_class}:{self.subtype}:{self.from_field}->{self.to_field or ''}"
        computed_hash = self.expr_hash or ("sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest())
        return {
            "from": self.from_field,
            "to": self.to_field,
            "class": self.dep_class,
            "subtype": self.subtype,
            "exprHash": computed_hash,
        }


@dataclass(frozen=True)
class ExposureDataset:
    exposure_urn: str
    upstream_urn: str
    source_path: str
    line: int = 1
    text: str = "exposure"
    fields: tuple[ExposureFieldMapping, ...] = ()
    unresolved: bool = False


class BIMetadataAdapter(ABC):
    """Abstract BI metadata adapter for Slice 1 exposures and Slice 2 BI tool integrations."""

    @abstractmethod
    def supports(self, repo: RepoView, path: str) -> bool:
        """Return True if this adapter can extract exposure metadata from ``path``."""

    @abstractmethod
    def read_exposures(self, unit: UnitRef, ctx: ExtractContext) -> list[ExposureDataset]:
        """Extract exposure-to-dataset (and optional field-level) mappings via ``ctx.schema_at``."""


def _read_text(ctx: ExtractContext, path: str) -> str | None:
    try:
        return ctx.schema_at(InputRef(path), ctx.repo.commit).decode("utf-8")
    except (KeyError, ValueError, UnicodeDecodeError):
        return None


def _safe_yaml(text: str | None) -> dict | None:
    if not text:
        return None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    return data if isinstance(data, dict) else None


def _slugify_authority(value: str, fallback: str = "bi") -> str:
    cleaned = value.strip().lower()
    if cleaned.startswith("team-"):
        cleaned = cleaned[len("team-") :]
    elif cleaned.startswith(("team ", "team_")):
        cleaned = cleaned[5:]
    cleaned = re.sub(r"[^a-z0-9._-]+", "-", cleaned)
    cleaned = re.sub(r"-{2,}", "-", cleaned).strip(".-_")
    return cleaned or fallback


def _find_dbt_root(exposure_path: str, all_files: tuple[str, ...], config: dict | None = None) -> str:
    cur = PurePosixPath(exposure_path).parent
    while True:
        prefix = "" if str(cur) == "." else str(cur) + "/"
        if f"{prefix}dbt_project.yml" in all_files:
            return "." if str(cur) == "." else str(cur)
        if str(cur) == ".":
            break
        cur = cur.parent

    if config:
        matches: list[str] = []
        for entry in config.get("projects", []):
            if not isinstance(entry, dict) or entry.get("kind") != "dbt" or not entry.get("path"):
                continue
            cand = checked_path(str(entry["path"]))
            if cand == "." or exposure_path == cand or exposure_path.startswith(cand + "/"):
                matches.append(cand)
        if matches:
            return max(matches, key=lambda p: 0 if p == "." else len(p))

    parts = PurePosixPath(exposure_path).parts
    if "models" in parts:
        idx = parts.index("models")
        if idx > 0:
            return "/".join(parts[:idx])
    return "."


def _infer_schema_from_parts(
    parts: tuple[str, ...],
    proj_models_cfg: dict,
    default_schema: str,
    target_name: str,
    non_prod_default_only: bool,
    *,
    has_proj_cfg: bool,
) -> str:
    custom_schema: str | None = None
    if isinstance(proj_models_cfg, dict) and proj_models_cfg:
        if "+schema" in proj_models_cfg or "schema" in proj_models_cfg:
            custom_schema = proj_models_cfg.get("+schema") or proj_models_cfg.get("schema")
        cursor = proj_models_cfg
        for part in parts[:-1]:
            if isinstance(cursor, dict) and isinstance(cursor.get(part), dict):
                cursor = cursor[part]
                if "+schema" in cursor or "schema" in cursor:
                    custom_schema = cursor.get("+schema") or cursor.get("schema")
            else:
                break
    elif not has_proj_cfg and len(parts) > 1:
        custom_schema = parts[0]

    if not custom_schema:
        return default_schema
    if non_prod_default_only and target_name != "prod":
        return default_schema
    return f"{default_schema}_{str(custom_schema).strip()}"


def _resolve_dbt_context(
    dbt_root: str,
    unit: UnitRef,
    ctx: ExtractContext,
) -> tuple[dict[str, str], dict[tuple[str, str], str], dict[str, object]]:
    """Resolve dbt model refs and sources to normalized postgres:// dataset URNs via ctx.schema_at."""
    prefix = "" if dbt_root == "." else dbt_root + "/"
    candidate_paths = sorted(set(unit.files) | {ref.path for ref in unit.input_refs} | set(ctx.repo.files(dbt_root)))

    proj_cfg = _safe_yaml(_read_text(ctx, f"{prefix}dbt_project.yml")) or {}
    has_proj_cfg = bool(proj_cfg)
    raw_root_name = PurePosixPath(dbt_root).name
    project_name = str(proj_cfg.get("name") or raw_root_name or "dbt")
    profile_name = str(proj_cfg.get("profile") or "default")

    target_name = "twin"
    for proj_entry in ctx.repo.config.get("projects", []):
        if checked_path(proj_entry.get("path", "")) == dbt_root and proj_entry.get("target"):
            target_name = str(proj_entry["target"])
            break

    if project_name == "otel_orders" or (not has_proj_cfg and raw_root_name in ("", ".", "dbt", "models")):
        database = "astronomy_db"
    else:
        database = project_name
    default_schema = "analytics"
    non_prod_default_only = False

    dbt_overrides = ctx.repo.config.get("dbt", {}) if isinstance(ctx.repo.config, dict) else {}
    if isinstance(dbt_overrides, dict):
        if dbt_overrides.get("database"):
            database = str(dbt_overrides["database"])
        if dbt_overrides.get("default_schema"):
            default_schema = str(dbt_overrides["default_schema"])

    for fpath in candidate_paths:
        fname = PurePosixPath(fpath).name
        if fname in ("profiles.yml", "profiles.example.yml"):
            prof = _safe_yaml(_read_text(ctx, fpath))
            if prof and isinstance(prof.get(profile_name), dict):
                p_entry = prof[profile_name]
                target_name = str(p_entry.get("target") or target_name)
                outputs = p_entry.get("outputs") or {}
                out_cfg = outputs.get(target_name) or (
                    next(iter(outputs.values())) if isinstance(outputs, dict) and outputs else {}
                )
                if isinstance(out_cfg, dict):
                    database = str(out_cfg.get("dbname") or out_cfg.get("database") or database)
                    default_schema = str(out_cfg.get("schema") or default_schema)
        elif fname == "generate_schema_name.sql":
            text = _read_text(ctx, fpath) or ""
            if "target.name == 'prod'" in text:
                non_prod_default_only = True

    namespace: str | None = (
        str(dbt_overrides["namespace"])
        if isinstance(dbt_overrides, dict) and dbt_overrides.get("namespace")
        else None
    )
    source_urns: dict[tuple[str, str], str] = {}
    for fpath in candidate_paths:
        if not fpath.endswith((".yml", ".yaml")):
            continue
        doc = _safe_yaml(_read_text(ctx, fpath))
        if not doc or not doc.get("sources"):
            continue
        for src in doc.get("sources") or []:
            if not isinstance(src, dict) or not src.get("name"):
                continue
            src_name = str(src["name"])
            meta = src.get("meta") if isinstance(src.get("meta"), dict) else {}
            urn_prefix = meta.get("urn_prefix")
            if urn_prefix and isinstance(urn_prefix, str):
                parsed = parse_urn(urn_prefix)
                src_ns = parsed.namespace
                namespace = namespace or src_ns
                parts = parsed.path.split(".")
                src_db = parts[0] if len(parts) >= 2 else database
                src_schema = parts[1] if len(parts) >= 2 else str(src.get("schema") or src_name)
            else:
                src_db = str(src.get("database") or database)
                src_schema = str(src.get("schema") or src_name)
                src_ns = namespace or f"postgres://{database.replace('_', '-')}"
            for tbl in src.get("tables") or []:
                if not isinstance(tbl, dict) or not tbl.get("name"):
                    continue
                t_name = str(tbl["name"])
                ident = str(tbl.get("identifier") or t_name)
                source_urns[(src_name, t_name)] = normalize_urn(f"{src_ns}/{src_db}.{src_schema}.{ident}")

    namespace = namespace or f"postgres://{database.replace('_', '-')}"
    models_cfg = proj_cfg.get("models") or {}
    proj_models_cfg = models_cfg.get(project_name, models_cfg) if isinstance(models_cfg, dict) else {}
    model_dirs = [str(p).strip("/") for p in (proj_cfg.get("model-paths") or ["models"])]

    model_urns: dict[str, str] = {}
    for fpath in candidate_paths:
        if not fpath.endswith(".sql"):
            continue
        rel = fpath[len(prefix) :] if prefix and fpath.startswith(prefix) else fpath
        matched_dir = next((d for d in model_dirs if rel.startswith(d + "/")), None)
        if matched_dir is None:
            continue
        inner = rel[len(matched_dir) + 1 :]
        parts = PurePosixPath(inner).parts
        model_name = PurePosixPath(inner).stem

        schema = _infer_schema_from_parts(
            parts,
            proj_models_cfg,
            default_schema,
            target_name,
            non_prod_default_only,
            has_proj_cfg=has_proj_cfg,
        )
        model_urns[model_name] = normalize_urn(f"{namespace}/{database}.{schema}.{model_name}")

    meta_ctx: dict[str, object] = {
        "prefix": prefix,
        "namespace": namespace,
        "database": database,
        "default_schema": default_schema,
        "proj_models_cfg": proj_models_cfg,
        "model_dirs": model_dirs,
        "target_name": target_name,
        "non_prod_default_only": non_prod_default_only,
        "has_proj_cfg": has_proj_cfg,
    }
    return model_urns, source_urns, meta_ctx


class DbtExposureAdapter(BIMetadataAdapter):
    """Slice 1 adapter reading dbt ``exposures.yml`` / ``exposures.yaml`` files."""

    def supports(self, repo: RepoView, path: str) -> bool:
        return PurePosixPath(path).name in ("exposures.yml", "exposures.yaml")

    def read_exposures(self, unit: UnitRef, ctx: ExtractContext) -> list[ExposureDataset]:
        all_files = ctx.repo.files(".")
        results: list[ExposureDataset] = []
        for fpath in unit.files:
            if not self.supports(ctx.repo, fpath):
                continue
            raw = _read_text(ctx, fpath)
            if raw is None:
                raise ValueError("unreadable exposure file")
            try:
                doc = yaml.safe_load(raw)
            except yaml.YAMLError as exc:
                raise ValueError("invalid exposure YAML") from exc
            if not isinstance(doc, dict) or not isinstance(doc.get("exposures"), list):
                raise ValueError("exposures YAML missing exposures list")

            dbt_root = _find_dbt_root(fpath, all_files, ctx.repo.config)
            model_urns, source_urns, meta_ctx = _resolve_dbt_context(dbt_root, unit, ctx)
            prefix = str(meta_ctx["prefix"])
            model_dirs = list(meta_ctx["model_dirs"])  # type: ignore[arg-type]
            rel_exp = fpath[len(prefix) :] if prefix and fpath.startswith(prefix) else fpath
            matched_dir = next((d for d in model_dirs if rel_exp.startswith(d + "/")), None)
            inner_exp = rel_exp[len(matched_dir) + 1 :] if matched_dir else rel_exp
            exp_parts = PurePosixPath(inner_exp).parts
            inferred_schema = _infer_schema_from_parts(
                exp_parts,
                meta_ctx["proj_models_cfg"],  # type: ignore[arg-type]
                str(meta_ctx["default_schema"]),
                str(meta_ctx["target_name"]),
                bool(meta_ctx["non_prod_default_only"]),
                has_proj_cfg=bool(meta_ctx["has_proj_cfg"]),
            )
            ns = str(meta_ctx["namespace"])
            db = str(meta_ctx["database"])

            lines = raw.splitlines()
            for entry in doc["exposures"]:
                if not isinstance(entry, dict) or not entry.get("name"):
                    continue
                exp_name = str(entry["name"])
                meta = entry.get("meta") if isinstance(entry.get("meta"), dict) else {}
                owner = entry.get("owner") if isinstance(entry.get("owner"), dict) else {}
                owner_slug = _slugify_authority(str(owner.get("name") or "bi"))
                exp_urn = normalize_urn(str(meta.get("urn") or f"bi://{owner_slug}/{exp_name}"))

                line_no = 1
                for idx, ln in enumerate(lines, start=1):
                    if exp_name in ln:
                        line_no = idx
                        break

                entry_emitted = 0
                for dep in entry.get("depends_on") or []:
                    dep_str = str(dep).strip()
                    upstream_urn: str | None = None
                    ref_m = _REF_RE.fullmatch(dep_str)
                    src_m = _SOURCE_RE.fullmatch(dep_str)
                    if ref_m:
                        model_name = ref_m.group(2) or ref_m.group(1)
                        upstream_urn = model_urns.get(model_name) or normalize_urn(
                            f"{ns}/{db}.{inferred_schema}.{model_name}"
                        )
                    elif src_m:
                        s_name, t_name = src_m.group(1), src_m.group(2)
                        upstream_urn = source_urns.get((s_name, t_name)) or normalize_urn(
                            f"{ns}/{db}.{s_name}.{t_name}"
                        )
                    elif "://" in dep_str:
                        upstream_urn = normalize_urn(dep_str)
                    if upstream_urn:
                        entry_emitted += 1
                        results.append(
                            ExposureDataset(
                                exposure_urn=exp_urn,
                                upstream_urn=upstream_urn,
                                source_path=fpath,
                                line=line_no,
                                text=f"exposure {exp_name}",
                                fields=(),
                            )
                        )
                if entry_emitted == 0:
                    results.append(
                        ExposureDataset(
                            exposure_urn=exp_urn,
                            upstream_urn="",
                            source_path=fpath,
                            line=line_no,
                            text=f"exposure {exp_name}",
                            fields=(),
                            unresolved=True,
                        )
                    )
        return results
