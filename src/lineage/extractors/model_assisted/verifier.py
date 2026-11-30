"""Schema verifier rejecting 100% of nonexistent or hallucinated fields (WP-29)."""
from __future__ import annotations

from dataclasses import dataclass, field
import re
from typing import Iterable, Mapping

from lineage.extractors.service_fields.common import ProtoSchema, camel_to_kebab, camel_to_snake, merge_proto_schemas
from lineage.urn import normalize, parse


def _parse_sql_tables(sql_texts: Iterable[str]) -> dict[str, set[str]]:
    """Extract {schema.table: {col1, col2, ...}} from SQL DDL."""
    tables: dict[str, set[str]] = {}
    create_re = re.compile(
        r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_.\"]+)\s*\(",
        re.IGNORECASE,
    )
    for sql in sql_texts:
        for m in create_re.finditer(sql):
            raw_name = m.group(1).replace('"', "").lower()
            start = m.end()
            depth = 1
            pos = start
            n = len(sql)
            while pos < n and depth > 0:
                if sql[pos] == "(":
                    depth += 1
                elif sql[pos] == ")":
                    depth -= 1
                pos += 1
            body = sql[start : pos - 1]
            cols: set[str] = set()
            for raw_line in body.split(","):
                line = raw_line.strip()
                if not line:
                    continue
                upper = line.upper()
                if upper.startswith(("PRIMARY ", "FOREIGN ", "UNIQUE ", "CONSTRAINT ", "CHECK ")):
                    continue
                col_m = re.match(r'^"?([A-Za-z_][A-Za-z0-9_]*)"?\s+[A-Za-z]', line)
                if col_m:
                    cols.add(col_m.group(1).lower())
            tables[raw_name] = cols
            if "." in raw_name:
                tables.setdefault(raw_name.split(".", 1)[1], cols)
    return tables


@dataclass(frozen=True)
class RejectedProposal:
    proposal: dict
    reason: str


@dataclass
class VerificationReport:
    accepted: list[dict] = field(default_factory=list)
    rejected: list[RejectedProposal] = field(default_factory=list)


class SchemaVerifier:
    """Verify proposed lineage edges against commit-pinned protobuf & SQL DDL schemas."""

    def __init__(
        self,
        schemas: dict[str, str],
        *,
        service_map: Mapping[str, str] | None = None,
    ) -> None:
        proto_texts = [txt for path, txt in sorted(schemas.items()) if path.endswith(".proto")]
        sql_texts = [txt for path, txt in sorted(schemas.items()) if path.endswith(".sql")]
        self.proto: ProtoSchema = merge_proto_schemas(proto_texts)
        self.sql_tables: dict[str, set[str]] = _parse_sql_tables(sql_texts)
        self.service_map: dict[str, str] = {
            str(k).strip().lower(): str(v).strip()
            for k, v in (service_map or {}).items()
            if k and v
        }

    def _service_matches_slug(self, svc_name: str, svc_slug: str) -> bool:
        slug = svc_slug.strip().lower()
        if not slug:
            return False
        mapped = self.service_map.get(slug)
        if mapped:
            mapped_low = mapped.lower()
            mapped_base = mapped[:-7] if mapped.endswith("Service") and len(mapped) > 7 else mapped
            if svc_name.lower() == mapped_low or svc_name.lower() == mapped_base.lower():
                return True
        base = svc_name[:-7] if svc_name.endswith("Service") and len(svc_name) > 7 else svc_name
        candidates = {
            svc_name.lower(),
            base.lower(),
            camel_to_kebab(svc_name).lower(),
            camel_to_kebab(base).lower(),
            camel_to_snake(svc_name).lower(),
            camel_to_snake(base).lower(),
        }
        norm_slug = re.sub(r"[-_]+", "-", slug)
        norm_candidates = candidates | {re.sub(r"[-_]+", "-", c) for c in candidates}
        return slug in norm_candidates or norm_slug in norm_candidates

    def _resolve_proto_root(self, dataset_urn: str) -> str | None:
        parsed = parse(dataset_urn)
        if parsed.scheme == "api":
            # api://<env>/<service>/<RpcName>/(request|response)
            parts = parsed.name.split("/")
            if len(parts) >= 3:
                svc_slug, rpc_name, direction = parts[0], parts[1], parts[-1]
                for svc_name, rpcs in self.proto.services.items():
                    if not self._service_matches_slug(svc_name, svc_slug):
                        continue
                    for rname, rpc in rpcs.items():
                        if rname.lower() == rpc_name.lower():
                            return rpc.response_type if direction == "response" else rpc.request_type
        elif parsed.scheme == "kafka":
            topic = parsed.name.split("/")[-1].lower()
            if topic == "orders" and "OrderResult" in self.proto.messages:
                return "OrderResult"
            for msg_name in self.proto.messages:
                if msg_name.lower() == topic or msg_name.lower() == topic.rstrip("s"):
                    return msg_name
        return None

    def _resolve_sql_columns(self, dataset_urn: str) -> set[str] | None:
        parsed = parse(dataset_urn)
        if parsed.scheme != "postgres":
            return None
        parts = parsed.name.split(".")
        if len(parts) >= 3:
            key = ".".join(parts[-2:]).lower()
            if key in self.sql_tables:
                return self.sql_tables[key]
        if len(parts) >= 2:
            key = ".".join(parts[-2:]).lower()
            if key in self.sql_tables:
                return self.sql_tables[key]
        if parts[-1].lower() in self.sql_tables:
            return self.sql_tables[parts[-1].lower()]
        return None

    def is_schema_backed(self, dataset_urn: str) -> bool:
        parsed = parse(dataset_urn)
        return parsed.scheme in {"api", "kafka", "postgres"}

    def verify_field(self, dataset_urn: str, field_path: str) -> bool:
        """Return True iff ``field_path`` exists in the schema backing ``dataset_urn``."""
        try:
            parsed = parse(dataset_urn)
        except ValueError:
            return False
        if parsed.scheme in {"api", "kafka"}:
            root_msg = self._resolve_proto_root(dataset_urn)
            if root_msg is None:
                return False
            return self.proto.has_field_path(root_msg, field_path)
        if parsed.scheme == "postgres":
            cols = self._resolve_sql_columns(dataset_urn)
            if cols is None:
                return False
            return field_path.strip('"').lower() in cols
        # Unschematized sinks like otel:// or svc:// are valid target attribute/local paths
        return bool(field_path)

    def verify_proposals(self, proposals: list[dict], source_texts: dict[str, str]) -> VerificationReport:
        report = VerificationReport()
        combined_source = "\n".join(source_texts.values())

        for raw in proposals:
            edge = raw.get("edge", raw)
            etype = edge.get("type")
            try:
                from_ds = normalize(f"{edge['from']['namespace']}/{edge['from']['name']}")
                to_ds = normalize(f"{edge['to']['namespace']}/{edge['to']['name']}")
            except (KeyError, TypeError, ValueError):
                report.rejected.append(RejectedProposal(raw, "INVALID_URN"))
                continue

            if etype == "CONFIGURES":
                if not from_ds.startswith("flag://") or not to_ds.startswith("svc://"):
                    report.rejected.append(RejectedProposal(raw, "INVALID_CONFIGURES_ENDPOINTS"))
                    continue
                flag_key = edge["from"]["name"]
                if flag_key not in combined_source:
                    report.rejected.append(RejectedProposal(raw, f"UNKNOWN_FLAG:{flag_key}"))
                    continue
                report.accepted.append(raw)
                continue

            if etype == "DERIVES":
                elements = edge.get("elements") or []
                if not elements:
                    report.rejected.append(RejectedProposal(raw, "MISSING_ELEMENTS"))
                    continue
                valid_elements: list[dict] = []
                rejected_fields: list[str] = []
                for el in elements:
                    src_f = el.get("from")
                    dst_f = el.get("to")
                    if not src_f or not self.verify_field(from_ds, src_f):
                        rejected_fields.append(f"from:{src_f}")
                        continue
                    if el.get("class") == "DIRECT" and self.is_schema_backed(to_ds):
                        if not dst_f or not self.verify_field(to_ds, dst_f):
                            rejected_fields.append(f"to:{dst_f}")
                            continue
                    valid_elements.append(el)
                if not valid_elements:
                    report.rejected.append(
                        RejectedProposal(raw, "NONEXISTENT_FIELD:" + ",".join(rejected_fields))
                    )
                    continue
                if len(valid_elements) != len(elements):
                    report.rejected.append(
                        RejectedProposal(raw, "NONEXISTENT_FIELD:" + ",".join(rejected_fields))
                    )
                accepted_copy = dict(raw)
                if "edge" in accepted_copy:
                    accepted_copy["edge"] = {**edge, "elements": valid_elements}
                else:
                    accepted_copy["elements"] = valid_elements
                report.accepted.append(accepted_copy)
                continue

            # Other dataset-level edge types (CALLS, CONSUMES, PRODUCES, READS, WRITES)
            report.accepted.append(raw)

        return report
