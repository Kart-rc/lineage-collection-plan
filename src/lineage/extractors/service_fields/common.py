"""Shared pure-Python helpers for service field-level extractors (WP-23)."""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import re
from typing import Iterable

from lineage.catalog import dataset_ref
from lineage.plugins import InputRef, RepoView, UnitRef, canonical, checked_path, opaque_event
from lineage.urn import normalize

_PROTO_COMMENT_LINE_RE = re.compile(r"//[^\n]*")
_PROTO_COMMENT_BLOCK_RE = re.compile(r"/\*.*?\*/", re.DOTALL)


def camel_to_snake(name: str) -> str:
    """Convert PascalCase or camelCase identifiers (including ID/USD acronyms) to snake_case."""
    if not name:
        return name
    step1 = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
    step2 = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", step1)
    return step2.lower()


def camel_to_kebab(name: str) -> str:
    """Convert PascalCase service names (e.g. ProductCatalog) to kebab-case (product-catalog)."""
    return camel_to_snake(name).replace("_", "-")


def normalized_expr_hash(
    op_kind: str,
    sources: Iterable[str],
    target: str,
    template: str = "",
) -> str:
    """Compute a whitespace- and local-variable-invariant SHA-256 expression hash."""
    payload = {
        "op": op_kind,
        "sources": sorted(sources),
        "target": target,
        "template": " ".join(template.split()),
    }
    return "sha256:" + hashlib.sha256(canonical(payload)).hexdigest()


def hash_unit_files(repo: RepoView, paths: Iterable[str]) -> str:
    """Compute length-delimited SHA-256 over unit files matching ci._hash_files."""
    digest = hashlib.sha256()
    for path in sorted(set(paths)):
        data = repo.read_bytes(path)
        name = path.encode()
        digest.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    return "sha256:" + digest.hexdigest()


def unit_envelope_block(unit: UnitRef, repo: RepoView) -> dict:
    """Build an envelope-v2 compliant root ``unit`` block."""
    schema_digest = hashlib.sha256()
    for ref in sorted(unit.input_refs, key=lambda r: r.path):
        data = repo.read_bytes(ref.path)
        name = ref.path.encode()
        schema_digest.update(len(name).to_bytes(8, "big") + name + len(data).to_bytes(8, "big") + data)
    input_schema_hash = "sha256:" + hashlib.sha256(
        canonical(
            {
                "schemas": "sha256:" + schema_digest.hexdigest(),
                "identity": {"name": unit.name, "kind": unit.kind, "environment": unit.environment},
            }
        )
    ).hexdigest()
    return {
        "urn": unit.urn,
        "contentHash": hash_unit_files(repo, unit.files),
        "inputSchemaHash": input_schema_hash,
        "commit": repo.commit,
    }


def collect_schema_input_refs(repo: RepoView, *, extensions: tuple[str, ...] = (".proto", ".sql")) -> tuple[InputRef, ...]:
    """Return InputRefs only for schema files that actually exist in ``repo``."""
    available = set(repo.files("."))
    candidates: list[str] = []
    for item in repo.config.get("schemas", []):
        if isinstance(item, dict) and isinstance(item.get("path"), str):
            try:
                rel = checked_path(item["path"])
            except ValueError:
                continue
            if rel in available:
                candidates.append(rel)
    for rel in sorted(available):
        if rel.endswith(extensions):
            candidates.append(rel)
    seen: set[str] = set()
    refs: list[InputRef] = []
    for rel in candidates:
        if rel not in seen:
            seen.add(rel)
            refs.append(InputRef(rel))
    return tuple(refs)


def service_descriptor_map(repo: RepoView) -> dict[str, tuple[str, dict]]:
    descriptors: dict[str, tuple[str, dict]] = {}
    for section in ("services", "schemas", "projects"):
        for item in repo.config.get(section, []):
            if isinstance(item, dict) and isinstance(item.get("path"), str):
                try:
                    descriptors[checked_path(item["path"])] = (section, item)
                except ValueError:
                    continue
    return descriptors


def make_unit_ref(repo: RepoView, path: str, descriptors: dict[str, tuple[str, dict]], input_refs: tuple[InputRef, ...]) -> UnitRef:
    rel = checked_path(path)
    repo_name = repo.config.get("repository", "fixture")
    env = repo.config.get("environment", "fixture")
    kind, item = descriptors.get(rel, ("services", {"name": rel.rsplit("/", 1)[-1]}))
    return UnitRef(
        urn=f"unit://git/{repo_name}/{rel}",
        path=rel,
        files=repo.files(rel),
        name=item.get("name", rel.rsplit("/", 1)[-1]),
        kind=kind,
        environment=env,
        input_refs=input_refs,
    )


@dataclass(frozen=True)
class ProtoField:
    name: str
    field_type: str
    number: int
    repeated: bool = False


@dataclass(frozen=True)
class ProtoRpc:
    service: str
    name: str
    request_type: str
    response_type: str


@dataclass
class ProtoSchema:
    package: str = ""
    messages: dict[str, dict[str, ProtoField]] = field(default_factory=dict)
    services: dict[str, dict[str, ProtoRpc]] = field(default_factory=dict)

    def resolve_message_name(self, type_name: str) -> str | None:
        clean = type_name.lstrip("*").split(".")[-1]
        return clean if clean in self.messages else None

    def expand_fields(self, type_name: str, prefix: str = "", *, max_depth: int = 4) -> list[str]:
        msg_name = self.resolve_message_name(type_name)
        if msg_name is None or max_depth <= 0:
            return [prefix] if prefix else []
        msg = self.messages[msg_name]
        if not msg:
            return [prefix] if prefix else []
        out: list[str] = []
        for fld in msg.values():
            seg = f"{fld.name}[]" if fld.repeated else fld.name
            full = f"{prefix}.{seg}" if prefix else seg
            if self.resolve_message_name(fld.field_type) is not None:
                out.extend(self.expand_fields(fld.field_type, full, max_depth=max_depth - 1))
            else:
                out.append(full)
        return out

    def has_field_path(self, root_type: str, field_path: str) -> bool:
        """Check whether a dotted/[] field path exists starting at ``root_type``."""
        msg_name = self.resolve_message_name(root_type)
        if msg_name is None:
            return False
        segments = [seg for seg in field_path.split(".") if seg]
        if not segments:
            return False
        current = msg_name
        for idx, raw_seg in enumerate(segments):
            is_arr = raw_seg.endswith("[]")
            seg_name = raw_seg[:-2] if is_arr else raw_seg
            msg = self.messages.get(current)
            if msg is None or seg_name not in msg:
                return False
            fld = msg[seg_name]
            if is_arr and not fld.repeated:
                return False
            if idx < len(segments) - 1:
                next_msg = self.resolve_message_name(fld.field_type)
                if next_msg is None:
                    return False
                current = next_msg
        return True


def _strip_proto_comments(text: str) -> str:
    text = _PROTO_COMMENT_BLOCK_RE.sub(" ", text)
    return _PROTO_COMMENT_LINE_RE.sub("", text)


def parse_proto_schema(text: str) -> ProtoSchema:
    """Parse package, messages, fields, and services from proto2/proto3 text."""
    clean = _strip_proto_comments(text)
    schema = ProtoSchema()
    pkg_match = re.search(r"\bpackage\s+([A-Za-z_][A-Za-z0-9_.]*)\s*;", clean)
    if pkg_match:
        schema.package = pkg_match.group(1)

    # Parse brace-delimited service and message blocks
    idx = 0
    n = len(clean)
    while idx < n:
        msg_m = re.search(r"\b(message|service)\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{", clean[idx:])
        if not msg_m:
            break
        kind = msg_m.group(1)
        name = msg_m.group(2)
        body_start = idx + msg_m.end()
        depth = 1
        pos = body_start
        while pos < n and depth > 0:
            ch = clean[pos]
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
            pos += 1
        body = clean[body_start : pos - 1] if depth == 0 else clean[body_start:]
        if kind == "message":
            fields: dict[str, ProtoField] = {}
            for line in body.split(";"):
                line = line.strip()
                if not line or line.startswith(("option ", "reserved ", "enum ", "message ", "oneof ")):
                    continue
                fm = re.match(
                    r"^(?:(repeated|optional|required)\s+)?([A-Za-z_][A-Za-z0-9_.<>]*)\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(\d+)",
                    line,
                )
                if fm:
                    mod, ftype, fname, fnum = fm.groups()
                    fields[fname] = ProtoField(
                        name=fname,
                        field_type=ftype.split(".")[-1],
                        number=int(fnum),
                        repeated=(mod == "repeated"),
                    )
            schema.messages[name] = fields
        elif kind == "service":
            rpcs: dict[str, ProtoRpc] = {}
            for rm in re.finditer(
                r"\brpc\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(\s*(?:stream\s+)?([A-Za-z_][A-Za-z0-9_.]*)\s*\)\s*returns\s*\(\s*(?:stream\s+)?([A-Za-z_][A-Za-z0-9_.]*)\s*\)",
                body,
            ):
                rpc_name, req_t, resp_t = rm.groups()
                rpcs[rpc_name] = ProtoRpc(
                    service=name,
                    name=rpc_name,
                    request_type=req_t.split(".")[-1],
                    response_type=resp_t.split(".")[-1],
                )
            schema.services[name] = rpcs
        idx = pos
    return schema


def merge_proto_schemas(texts: Iterable[str]) -> ProtoSchema:
    merged = ProtoSchema()
    for text in texts:
        parsed = parse_proto_schema(text)
        if parsed.package and not merged.package:
            merged.package = parsed.package
        merged.messages.update(parsed.messages)
        for svc, rpcs in parsed.services.items():
            merged.services.setdefault(svc, {}).update(rpcs)
    return merged


def parse_sql_database_name(sql_texts: Iterable[str]) -> str | None:
    for text in sql_texts:
        m = re.search(r"(?im)^\s*(?:CREATE\s+DATABASE|\\connect)\s+\"?([A-Za-z_][A-Za-z0-9_]*)\"?", text)
        if m:
            return m.group(1)
    return None


def build_derives_event(
    *,
    unit: UnitRef,
    repo: RepoView,
    producer: str,
    from_dataset: str,
    to_dataset: str,
    from_field: str,
    to_field: str,
    dep_class: str,
    subtype: str,
    location_path: str,
    location_line: int,
    location_text: str,
    expr_hash: str,
    condition: str | None = None,
    masking: bool = False,
) -> dict:
    element: dict = {
        "from": from_field,
        "to": to_field,
        "class": dep_class,
        "subtype": subtype,
        "exprHash": expr_hash,
    }
    if masking:
        element["masking"] = True
    edge: dict = {
        "type": "DERIVES",
        "from": dataset_ref(normalize(from_dataset)),
        "to": dataset_ref(normalize(to_dataset)),
        "elements": [element],
    }
    if condition is not None:
        edge["condition"] = condition
    return {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": repo.timestamp,
        "producer": producer,
        "unit": unit_envelope_block(unit, repo),
        "edge": edge,
        "evidence": {
            "source": "ci_static",
            "runtime": False,
            "replaces": "unit",
            "observedAt": repo.timestamp,
            "rawRef": f"git://{repo.commit}/{location_path}",
            "location": {
                "path": location_path,
                "line": max(1, int(location_line)),
                "text": (location_text.strip() or location_path)[:240],
            },
        },
    }


def build_edge_event(
    *,
    unit: UnitRef,
    repo: RepoView,
    producer: str,
    edge_type: str,
    from_dataset: str,
    to_dataset: str,
    location_path: str,
    location_line: int,
    location_text: str,
    columns: Iterable[str] | None = None,
) -> dict:
    edge: dict = {
        "type": edge_type,
        "from": dataset_ref(normalize(from_dataset)),
        "to": dataset_ref(normalize(to_dataset)),
    }
    if columns is not None:
        cols = sorted({c for c in columns if c})
        if cols:
            edge["columns"] = cols
    return {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": repo.timestamp,
        "producer": producer,
        "unit": unit_envelope_block(unit, repo),
        "edge": edge,
        "evidence": {
            "source": "ci_static",
            "runtime": False,
            "replaces": "unit",
            "observedAt": repo.timestamp,
            "rawRef": f"git://{repo.commit}/{location_path}",
            "location": {
                "path": location_path,
                "line": max(1, int(location_line)),
                "text": (location_text.strip() or location_path)[:240],
            },
        },
    }


def build_opaque_fallback(unit: UnitRef, repo: RepoView, producer: str, reason: str = "UNPARSED_LANGUAGE") -> dict:
    return opaque_event(unit, repo, reason, producer)
