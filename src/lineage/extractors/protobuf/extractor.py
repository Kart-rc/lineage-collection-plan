"""WP-21 protobuf static extractor (pure Python, in-memory, zero protoc subprocesses)."""
from __future__ import annotations

import hashlib
from pathlib import PurePosixPath
from typing import Callable, Iterator, Mapping

from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, canonical, checked_path, digest
from lineage.urn import normalize as normalize_urn

from .mapper import build_proto_events, extract_proto_nodes
from .proto_text import ProtoParseError, _tokenize, parse_proto_files, parse_proto_text
from .wire import FileDescriptorSetIR, ProtoWireError, decode_file_descriptor_set

VERSION = "0.1.0"
PRODUCER = f"lineage-extractors/protobuf@{VERSION}"


def _ancestor_import_candidates(owner_path: str, dep: str) -> list[str]:
    """Return candidate repo-relative paths walking from owner_path's parent up to '.'."""
    candidates: list[str] = []
    cur = PurePosixPath(owner_path).parent
    while True:
        cand = dep if str(cur) == "." else f"{cur}/{dep}"
        if cand not in candidates:
            candidates.append(cand)
        if str(cur) == ".":
            break
        cur = cur.parent
    return candidates


def _extract_import_deps(text: str) -> list[str]:
    """Extract imported .proto paths purely in memory using the proto tokenizer."""
    try:
        tokens = _tokenize(text)
    except ProtoParseError:
        return []
    deps: list[str] = []
    i = 0
    n = len(tokens)
    while i < n:
        tok = tokens[i]
        if tok.kind == "IDENT" and tok.value == "import":
            j = i + 1
            if j < n and tokens[j].kind == "IDENT" and tokens[j].value in ("public", "weak"):
                j += 1
            if j < n and tokens[j].kind == "STRING":
                deps.append(tokens[j].value)
                i = j + 1
                continue
        i += 1
    return deps


def _hash_paths_via_ctx(ctx: ExtractContext, paths: tuple[str, ...] | list[str]) -> str:
    hasher = hashlib.sha256()
    for path in sorted(set(paths)):
        try:
            data = ctx.schema_at(InputRef(path), ctx.repo.commit)
        except (KeyError, ValueError):
            continue
        name = path.encode("utf-8")
        hasher.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    return "sha256:" + hasher.hexdigest()


def _unit_envelope_block(unit: UnitRef, ctx: ExtractContext) -> dict:
    content_hash = _hash_paths_via_ctx(ctx, unit.files)
    input_schema_hash = digest(
        {
            "schemas": _hash_paths_via_ctx(ctx, [ref.path for ref in unit.input_refs]),
            "identity": {"name": unit.name, "kind": unit.kind, "environment": unit.environment},
        }
    )
    return {
        "urn": normalize_urn(unit.urn),
        "contentHash": content_hash,
        "inputSchemaHash": input_schema_hash,
        "commit": ctx.repo.commit,
    }


def _opaque_unit_event(unit: UnitRef, ctx: ExtractContext, unit_block: dict, reason: str, detail: str) -> dict:
    return {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": ctx.repo.timestamp,
        "producer": PRODUCER,
        "edge": {
            "type": "DERIVES",
            "from": {"namespace": "unit://git", "name": unit.urn.split("unit://git/", 1)[-1]},
            "to": {"namespace": f"svc://{unit.environment}", "name": unit.name},
            "opaque": [{"reason": reason, "detail": detail[:500]}],
        },
        "evidence": {
            "source": "ci_static",
            "runtime": False,
            "observedAt": ctx.repo.timestamp,
            "replaces": "unit",
            "rawRef": f"git://{ctx.repo.commit}/{unit.path}",
            "location": {"path": unit.path, "line": 1, "text": f"protobuf unit {unit.name}"},
        },
        "unit": unit_block,
    }


def load_unit_descriptor_set(
    unit: UnitRef,
    read_bytes: Callable[[str], bytes],
    config: Mapping[str, object] | None = None,
) -> tuple[FileDescriptorSetIR | None, str]:
    """Load and decode/parse the FileDescriptorSetIR for a protobuf UnitRef."""
    reuse_artifacts = bool((config or {}).get("build", {}).get("reuse_artifacts", True)) if isinstance(config, Mapping) else True
    artifact_path: str | None = None
    if reuse_artifacts and isinstance(config, Mapping):
        for item in config.get("schemas", ()) or ():
            if isinstance(item, dict) and item.get("kind") == "protobuf" and item.get("artifact"):
                if checked_path(item.get("path", "")) == checked_path(unit.path):
                    artifact_path = checked_path(item["artifact"])
                    break

    source_path = unit.files[0] if unit.files else unit.path
    if artifact_path:
        try:
            raw_art = read_bytes(artifact_path)
            return decode_file_descriptor_set(raw_art), artifact_path
        except (KeyError, ValueError, ProtoWireError):
            pass

    binary_files = [f for f in unit.files if f.endswith((".pb", ".desc", ".fds"))]
    text_files = [f for f in unit.files if f.endswith(".proto")]
    parsed_files = []
    for bpath in binary_files:
        raw = read_bytes(bpath)
        decoded = decode_file_descriptor_set(raw)
        parsed_files.extend(decoded.files)
        source_path = bpath
    if not parsed_files and text_files:
        loaded_texts: dict[str, str] = {}
        for tpath in text_files:
            loaded_texts[tpath] = read_bytes(tpath).decode("utf-8")
            source_path = tpath
        parsed = parse_proto_files(loaded_texts)
        queue = [
            (tpath, dep)
            for f_ir in parsed.files
            for tpath in [f_ir.name]
            for dep in f_ir.dependencies
        ]
        while queue:
            owner_path, dep = queue.pop(0)
            for cand in _ancestor_import_candidates(owner_path, dep):
                try:
                    norm_cand = checked_path(cand)
                except ValueError:
                    continue
                if norm_cand in loaded_texts:
                    break
                try:
                    raw_dep = read_bytes(norm_cand).decode("utf-8")
                except (KeyError, ValueError, UnicodeDecodeError):
                    continue
                loaded_texts[norm_cand] = raw_dep
                sub_parsed = parse_proto_files([(norm_cand, raw_dep)])
                for sub_f in sub_parsed.files:
                    for sub_dep in sub_f.dependencies:
                        queue.append((norm_cand, sub_dep))
                break
        if len(loaded_texts) > len(text_files):
            parsed = parse_proto_files(loaded_texts)
        parsed_files.extend(parsed.files)

    if not parsed_files:
        return None, source_path
    return FileDescriptorSetIR(files=tuple(parsed_files)), source_path


class ProtobufExtractor:
    name = "protobuf"
    version = VERSION
    technologies = frozenset({"protobuf"})

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        repo_name = repo.config.get("repository", "fixture")
        env = repo.config.get("environment", "fixture")
        schemas_by_path = {
            checked_path(item["path"]): item
            for item in repo.config.get("schemas", [])
            if isinstance(item, dict) and item.get("path")
        }
        all_repo_files = set(repo.files("."))

        units: list[UnitRef] = []
        for raw_path in sorted(set(paths)):
            p = checked_path(raw_path)
            schema_item = schemas_by_path.get(p)
            if schema_item is not None and schema_item.get("kind") != "protobuf":
                continue

            p_files = repo.files(p)
            proto_files = tuple(
                f for f in p_files if f.endswith((".proto", ".pb", ".desc", ".fds"))
            )
            if schema_item is None and not proto_files:
                continue

            input_paths = list(proto_files)
            parent_dir = PurePosixPath(p).parent
            for rf in all_repo_files:
                if rf.endswith(".proto") and (
                    str(parent_dir) == "." or rf.startswith(str(parent_dir) + "/")
                ):
                    input_paths.append(rf)

            visited_import_owners: set[str] = set()
            import_queue: list[tuple[str, str]] = []
            for pf in proto_files:
                if pf.endswith(".proto"):
                    visited_import_owners.add(pf)
                    try:
                        text = repo.read_text(pf)
                        parsed_pf = parse_proto_files([(pf, text)])
                        for f_ir in parsed_pf.files:
                            for dep in f_ir.dependencies:
                                import_queue.append((pf, dep))
                    except (KeyError, ValueError, UnicodeDecodeError):
                        continue
                    except ProtoParseError:
                        for dep in _extract_import_deps(text):
                            import_queue.append((pf, dep))
                elif pf.endswith((".pb", ".desc", ".fds")):
                    try:
                        decoded = decode_file_descriptor_set(repo.read_bytes(pf))
                        for f_ir in decoded.files:
                            owner = f_ir.name or pf
                            for dep in f_ir.dependencies:
                                import_queue.append((owner, dep))
                    except (KeyError, ValueError, ProtoWireError):
                        continue

            while import_queue:
                owner_path, dep = import_queue.pop(0)
                for cand in _ancestor_import_candidates(owner_path, dep):
                    try:
                        norm_cand = checked_path(cand)
                    except ValueError:
                        continue
                    if norm_cand not in all_repo_files:
                        continue
                    input_paths.append(norm_cand)
                    if norm_cand not in visited_import_owners:
                        visited_import_owners.add(norm_cand)
                        try:
                            dep_text = repo.read_text(norm_cand)
                            sub_parsed = parse_proto_files([(norm_cand, dep_text)])
                            for sub_f in sub_parsed.files:
                                for sub_dep in sub_f.dependencies:
                                    import_queue.append((norm_cand, sub_dep))
                        except (KeyError, ValueError, UnicodeDecodeError):
                            pass
                        except ProtoParseError:
                            for sub_dep in _extract_import_deps(dep_text):
                                import_queue.append((norm_cand, sub_dep))
                    break

            if schema_item and schema_item.get("artifact"):
                art_path = checked_path(schema_item["artifact"])
                if art_path in all_repo_files:
                    input_paths.append(art_path)

            unit_files = proto_files if proto_files else p_files
            unit_name = PurePosixPath(p).stem or repo_name
            units.append(
                UnitRef(
                    urn=f"unit://git/{repo_name}/{p}",
                    path=p,
                    files=unit_files,
                    name=unit_name,
                    kind="schemas",
                    environment=env,
                    input_refs=tuple(InputRef(path) for path in sorted(set(input_paths))),
                )
            )
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        unit_block = _unit_envelope_block(unit, ctx)
        if not unit.files:
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", "empty or unreadable protobuf unit")
            return

        source_path = unit.files[0]
        try:
            fds, source_path = load_unit_descriptor_set(
                unit,
                lambda path: ctx.schema_at(InputRef(path), ctx.repo.commit),
                ctx.repo.config,
            )
        except (KeyError, ValueError, UnicodeDecodeError, ProtoParseError, ProtoWireError):
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", "malformed protobuf descriptor or source")
            return

        if fds is None:
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", "no protobuf descriptors parsed")
            return

        proto_cfg = ctx.repo.config.get("protobuf", {}) if isinstance(ctx.repo.config, dict) else {}
        call_aliases = None
        if isinstance(proto_cfg.get("call_aliases"), dict):
            call_aliases = {
                tuple(k.split(".", 1)): str(v)
                for k, v in proto_cfg["call_aliases"].items()
                if "." in k
            }
        topic_bindings = proto_cfg.get("topic_bindings") if isinstance(proto_cfg.get("topic_bindings"), dict) else None

        nodes = extract_proto_nodes(
            fds,
            environment=unit.environment,
            call_aliases=call_aliases,
            topic_bindings=topic_bindings,
        )
        if not nodes:
            yield _opaque_unit_event(unit, ctx, unit_block, "OTHER", "no mapped service or topic fields in protobuf")
            return

        events = build_proto_events(
            nodes,
            timestamp=ctx.repo.timestamp,
            commit=ctx.repo.commit,
            source_path=source_path,
            unit_block=unit_block,
            producer=PRODUCER,
        )
        events.sort(key=canonical)
        for ev in events:
            yield ev


extractor = ProtobufExtractor()
