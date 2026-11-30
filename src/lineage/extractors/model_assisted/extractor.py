"""Model-assisted extractor with schema verification and candidate preservation (WP-29)."""
from __future__ import annotations

import hashlib
from typing import Iterator

from lineage.extractors.service_fields.common import (
    collect_schema_input_refs,
    make_unit_ref,
    service_descriptor_map,
    unit_envelope_block,
)
from lineage.plugins import ExtractContext, InputRef, RepoView, UnitRef, checked_path

from .egress import (
    EgressPolicyViolation,
    EgressRequest,
    sanitize_schema_for_egress,
    validate_egress_request,
)
from .endpoint import EndpointUnavailableError, LocalBedrockTwin, ModelEndpoint
from .verifier import SchemaVerifier, VerificationReport

_SOURCE_EXTENSIONS = (".rb", ".erb", ".py", ".js", ".ts", ".php", ".java", ".rs", ".cpp", ".c", ".h", ".go", ".kt", ".cs")


class ModelAssistedExtractor:
    """Model-assisted extractor emitting schema-verified `declared` candidate evidence."""

    name = "model-assisted"
    version = "0.1.0"
    technologies = frozenset({"ruby", "opaque", "llm"})

    def __init__(self, endpoint: ModelEndpoint | None = None) -> None:
        self.endpoint: ModelEndpoint = endpoint or LocalBedrockTwin()
        self.last_report: VerificationReport | None = None

    def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
        descriptors = service_descriptor_map(repo)
        input_refs = collect_schema_input_refs(repo, extensions=(".proto", ".sql"))
        units: list[UnitRef] = []
        seen_paths: set[str] = set()
        for path in sorted(set(paths)):
            try:
                rel = checked_path(path)
            except ValueError:
                continue
            if rel in seen_paths:
                continue
            seen_paths.add(rel)
            files = repo.files(rel)
            _, item = descriptors.get(rel, ("services", {}))
            explicit = self.name in item.get("extractors", [])
            has_ruby = any(f.endswith((".rb", ".erb")) for f in files)
            if explicit or (has_ruby and not item.get("extractors")):
                units.append(make_unit_ref(repo, rel, descriptors, input_refs))
        return units

    def inputs(self, unit: UnitRef) -> list[InputRef]:
        return list(unit.input_refs)

    def _opaque_declared_event(
        self,
        unit: UnitRef,
        repo: RepoView,
        reason: str,
        *,
        output_hash: str | None = None,
    ) -> dict:
        producer = f"lineage-extractors/{self.name}@{self.version}"
        if output_hash is None:
            output_hash = "sha256:" + hashlib.sha256(f"opaque:{unit.urn}:{reason}".encode()).hexdigest()
        return {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": repo.timestamp,
            "producer": producer,
            "unit": unit_envelope_block(unit, repo),
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "unit://git", "name": unit.urn.split("unit://git/", 1)[-1]},
                "to": {"namespace": "svc://" + unit.environment, "name": unit.name},
                "opaque": [{"reason": reason}],
            },
            "evidence": {
                "source": "declared",
                "runtime": False,
                "replaces": "unit",
                "observedAt": repo.timestamp,
                "rawRef": f"git://{repo.commit}/{unit.path}",
                "model": {
                    "name": self.endpoint.model_name,
                    "promptVersion": self.endpoint.prompt_version,
                    "outputHash": output_hash,
                },
            },
        }

    def extract(self, unit: UnitRef, ctx: ExtractContext) -> Iterator[dict]:
        producer = f"lineage-extractors/{self.name}@{self.version}"
        source_paths = [f for f in unit.files if f.endswith(_SOURCE_EXTENSIONS)]
        if not unit.files or not source_paths:
            self.last_report = None
            yield self._opaque_declared_event(unit, ctx.repo, "UNPARSED_LANGUAGE")
            return

        source_files: dict[str, str] = {}
        for fpath in sorted(source_paths):
            try:
                source_files[fpath] = ctx.repo.read_text(fpath)
            except (UnicodeDecodeError, KeyError, ValueError):
                self.last_report = None
                yield self._opaque_declared_event(unit, ctx.repo, "UNPARSED_LANGUAGE")
                return

        raw_schemas: dict[str, str] = {}
        egress_schemas: dict[str, str] = {}
        for ref in unit.input_refs:
            try:
                text = ctx.schema_at(ref, ctx.repo.commit).decode("utf-8", errors="ignore")
            except (KeyError, ValueError):
                continue
            raw_schemas[ref.path] = text
            egress_schemas[ref.path] = sanitize_schema_for_egress(ref.path, text)

        request = EgressRequest(
            endpoint_url=self.endpoint.endpoint_url,
            model_name=self.endpoint.model_name,
            prompt_version=self.endpoint.prompt_version,
            unit_urn=unit.urn,
            source_files=source_files,
            schemas=egress_schemas,
            environment=unit.environment or "otel-demo",
        )

        try:
            validate_egress_request(
                request,
                allowed_unit_files=unit.files,
                allowed_schema_paths=[r.path for r in unit.input_refs],
            )
            response = self.endpoint.complete(request)
        except EgressPolicyViolation:
            self.last_report = None
            yield self._opaque_declared_event(unit, ctx.repo, "EXTERNAL_CALL")
            return
        except EndpointUnavailableError:
            self.last_report = None
            yield self._opaque_declared_event(unit, ctx.repo, "EXTERNAL_CALL")
            return

        raw_service_map = ctx.repo.config.get("service_map") or ctx.repo.config.get("serviceMap") or {}
        service_map = {str(k): str(v) for k, v in raw_service_map.items()} if isinstance(raw_service_map, dict) else {}
        verifier = SchemaVerifier(raw_schemas, service_map=service_map)
        if len(verifier.proto.services) == 1 and unit.name:
            only_svc = next(iter(verifier.proto.services))
            if len(only_svc) == 1 and unit.name.lower().startswith(only_svc.lower()):
                service_map.setdefault(unit.name, only_svc)
                verifier = SchemaVerifier(raw_schemas, service_map=service_map)
        report = verifier.verify_proposals(response.proposals, source_files)
        self.last_report = report

        if not report.accepted:
            yield self._opaque_declared_event(
                unit,
                ctx.repo,
                "UNPARSED_LANGUAGE",
                output_hash=response.output_hash,
            )
            return

        unit_block = unit_envelope_block(unit, ctx.repo)
        model_meta = {
            "name": response.model_name,
            "promptVersion": response.prompt_version,
            "outputHash": response.output_hash,
        }

        for item in report.accepted:
            edge = item.get("edge", item)
            loc = item.get("location") or {"path": source_paths[0], "line": 1, "text": unit.name}
            loc_path = loc.get("path", source_paths[0])
            yield {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": ctx.repo.timestamp,
                "producer": producer,
                "unit": unit_block,
                "edge": edge,
                "evidence": {
                    "source": "declared",
                    "runtime": False,
                    "replaces": "unit",
                    "observedAt": ctx.repo.timestamp,
                    "rawRef": f"git://{ctx.repo.commit}/{loc_path}",
                    "location": {
                        "path": loc_path,
                        "line": max(1, int(loc.get("line", 1))),
                        "text": (str(loc.get("text", unit.name)).strip() or unit.name)[:240],
                    },
                    "model": dict(model_meta),
                },
            }


extractor = ModelAssistedExtractor()
