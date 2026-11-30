"""WP-29 Model-Assisted Extractor with Schema Verifier & XC-6 Egress Allow-List (`model-assisted`)."""
from __future__ import annotations

import json
from typing import Any, Iterable

from lineage.urn import normalize, parse

from .egress import EgressPolicyViolation, EgressRequest, validate_egress_request
from .endpoint import BedrockAdapter, EndpointUnavailableError, LocalBedrockTwin, ModelEndpoint, ModelResponse
from .extractor import ModelAssistedExtractor, extractor
from .fixtures import conformance_fixture
from .verifier import RejectedProposal, SchemaVerifier, VerificationReport

_SCHEMA_BACKED_SCHEMES = frozenset({"api", "kafka", "postgres"})


def verify_candidate_edges(
    proposed: Iterable[dict[str, Any]],
    *,
    known_schemas: dict[str, Iterable[str]] | None = None,
    schemas: dict[str, str] | None = None,
    source_texts: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[RejectedProposal]]:
    """Compatibility wrapper returning ``(accepted, rejected)`` for candidate edges."""
    items = list(proposed)
    if known_schemas is None:
        report = SchemaVerifier(schemas or {}).verify_proposals(items, source_texts or {})
        return report.accepted, report.rejected

    normalized_schemas = {
        normalize(ds): {str(field) for field in fields}
        for ds, fields in known_schemas.items()
    }
    accepted: list[dict[str, Any]] = []
    rejected: list[RejectedProposal] = []

    def _split_field_urn(raw: str) -> tuple[str, str | None]:
        if "#" in raw:
            ds_part, field_part = raw.split("#", 1)
            return normalize(ds_part), field_part
        return normalize(raw), None

    def _field_allowed(ds_urn: str, field_name: str | None) -> bool:
        if ds_urn in normalized_schemas:
            return bool(field_name) and field_name in normalized_schemas[ds_urn]
        if parse(ds_urn).scheme in _SCHEMA_BACKED_SCHEMES:
            return False
        return bool(field_name)

    for raw in items:
        if "edge" in raw or "elements" in raw:
            edge = raw.get("edge", raw)
            try:
                from_ds = normalize(f"{edge['from']['namespace']}/{edge['from']['name']}")
                to_ds = normalize(f"{edge['to']['namespace']}/{edge['to']['name']}")
            except (KeyError, TypeError, ValueError):
                rejected.append(RejectedProposal(raw, "INVALID_URN"))
                continue
            elements = edge.get("elements") or []
            if not elements:
                rejected.append(RejectedProposal(raw, "MISSING_ELEMENTS"))
                continue
            valid_elements = []
            bad_fields = []
            for el in elements:
                src_f = el.get("from")
                dst_f = el.get("to")
                if not _field_allowed(from_ds, src_f):
                    bad_fields.append(f"from:{src_f}")
                    continue
                if el.get("class") == "DIRECT" and (
                    to_ds in normalized_schemas or parse(to_ds).scheme in _SCHEMA_BACKED_SCHEMES
                ):
                    if not _field_allowed(to_ds, dst_f):
                        bad_fields.append(f"to:{dst_f}")
                        continue
                valid_elements.append(el)
            if bad_fields:
                rejected.append(RejectedProposal(raw, "NONEXISTENT_FIELD:" + ",".join(bad_fields)))
            if valid_elements:
                copy_item = dict(raw)
                if "edge" in copy_item:
                    copy_item["edge"] = {**edge, "elements": valid_elements}
                else:
                    copy_item["elements"] = valid_elements
                accepted.append(copy_item)
            continue

        try:
            from_ds, from_field = _split_field_urn(str(raw.get("from", "")))
            to_ds, to_field = _split_field_urn(str(raw.get("to", "")))
        except ValueError:
            rejected.append(RejectedProposal(raw, "INVALID_URN"))
            continue

        bad = []
        if not _field_allowed(from_ds, from_field):
            bad.append(f"from:{from_field}")
        if raw.get("class", "DIRECT") == "DIRECT" and (
            to_ds in normalized_schemas or parse(to_ds).scheme in _SCHEMA_BACKED_SCHEMES
        ):
            if not _field_allowed(to_ds, to_field):
                bad.append(f"to:{to_field}")
        if bad:
            rejected.append(RejectedProposal(raw, "NONEXISTENT_FIELD:" + ",".join(bad)))
        else:
            accepted.append(raw)

    return accepted, rejected


def validate_egress(
    endpoint: str,
    payload: str | dict[str, Any] | EgressRequest,
    *,
    unit_urn: str = "unit://git/compat/unit",
    model_name: str = "compat",
    prompt_version: str = "wp29-v1",
    allowed_unit_files: Iterable[str] | None = None,
    allowed_schema_paths: Iterable[str] | None = None,
) -> None:
    """Compatibility wrapper enforcing XC-6 egress rules, raising ``ValueError`` on violation."""
    if isinstance(payload, EgressRequest):
        request = payload
    elif isinstance(payload, dict) and "source_files" in payload:
        request = EgressRequest(
            endpoint_url=endpoint,
            model_name=model_name,
            prompt_version=prompt_version,
            unit_urn=unit_urn,
            source_files=payload["source_files"],
            schemas=payload.get("schemas", {}),
            extra=payload.get("extra", {}),
        )
    elif isinstance(payload, dict):
        request = EgressRequest(
            endpoint_url=endpoint,
            model_name=model_name,
            prompt_version=prompt_version,
            unit_urn=unit_urn,
            source_files={"payload.json": json.dumps(payload, sort_keys=True)},
        )
    else:
        request = EgressRequest(
            endpoint_url=endpoint,
            model_name=model_name,
            prompt_version=prompt_version,
            unit_urn=unit_urn,
            source_files={"payload.txt": str(payload)},
        )
    try:
        validate_egress_request(
            request,
            allowed_unit_files=allowed_unit_files,
            allowed_schema_paths=allowed_schema_paths,
        )
    except EgressPolicyViolation as exc:
        raise ValueError(str(exc)) from exc


__all__ = [
    "BedrockAdapter",
    "EgressPolicyViolation",
    "EgressRequest",
    "EndpointUnavailableError",
    "LocalBedrockTwin",
    "ModelAssistedExtractor",
    "ModelEndpoint",
    "ModelResponse",
    "RejectedProposal",
    "SchemaVerifier",
    "VerificationReport",
    "conformance_fixture",
    "extractor",
    "validate_egress",
    "validate_egress_request",
    "verify_candidate_edges",
]
