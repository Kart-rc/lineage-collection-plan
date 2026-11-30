"""Comprehensive unit, contract, and integration tests for Wave 5 WP-50 (Projections) and WP-51 (Read API & MCP)."""
from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import threading
import time
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
import pytest
from referencing import Registry
from referencing.jsonschema import DRAFT202012
import yaml

import lineage.services
from lineage.archive import EventArchive
from lineage.assertions import AssertionStore
from lineage.catalog import Catalog
from lineage.collectors.openlineage import (
    DIRECT_SUBTYPES,
    INDIRECT_SUBTYPES,
    ColumnLineageEdge,
    edge_tuples,
    ingest_run_event,
    validate_run_event,
)
from lineage.config import parameters, repository_root
from lineage.diff import event_id
from lineage.evidence import prepare_event
from lineage.graph import BitemporalGraph
from lineage.merge import UnitSnapshot
from lineage.pipeline import RuntimePipeline
from lineage.projections import (
    CapacityLimitExceededError,
    CatalogProjector,
    HorizonOpenLineageTwin,
    MAX_HORIZON_EDGES_PER_ACCOUNT,
    MAX_HORIZON_EDGES_PER_EVENT,
    MAX_UC_OBJECTS,
    MAX_UC_RELATIONSHIPS,
    ProjectedEdge,
    ProjectionService,
    SnowflakeHorizonAdapter,
    UnityCatalogAdapter,
    UnityCatalogOpenLineageTwin,
    fold_edge_changes,
    project,
    project_to_snowflake_horizon,
    project_to_unity_catalog,
    validate_edge_change,
)
from lineage.services.api import (
    MCPServer,
    MCP_TOOLS,
    call_tool,
    create_app,
    create_http_server,
    encode_hs256_jwt,
    list_tools,
)
from lineage.services.api.errors import CONTENT_TYPE as PROBLEM_CONTENT_TYPE
from lineage.services.impact import OverlayManager
from lineage.snapshots import SnapshotPublisher
from lineage.timeline import ChangeTimeline
from lineage.urn import normalize as normalize_urn

REPO_ROOT = repository_root()
OPENAPI_PATH = REPO_ROOT / "factory" / "specs" / "query-api" / "interfaces" / "openapi.yaml"
OPENAPI_BASE_URI = "https://lineage.internal/specs/query-api/openapi.yaml"
FIXTURES_OL = REPO_ROOT / "fixtures" / "openlineage"
FIXTURES_OTEL = REPO_ROOT / "fixtures" / "otel-demo-3.1.0"
SEMVER_PRODUCER_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]*@\d+\.\d+\.\d+")


# ---------------------------------------------------------------------------
# Shared test helpers
# ---------------------------------------------------------------------------


def _load_openapi_spec() -> dict[str, Any]:
    return yaml.safe_load(OPENAPI_PATH.read_text(encoding="utf-8"))


def _pointer_escape(segment: str) -> str:
    return segment.replace("~", "~0").replace("/", "~1")


def _assert_openapi_response(
    spec: dict[str, Any],
    method: str,
    path: str,
    status: int,
    body: Any,
) -> None:
    norm_method = method.lower()
    responses = spec["paths"][path][norm_method]["responses"]
    status_key = str(status)
    assert status_key in responses, (
        f"Unexpected HTTP status {status} for {method.upper()} {path}; documented={sorted(responses)}"
    )
    resp_entry = responses[status_key]
    if "$ref" in resp_entry:
        resp_name = resp_entry["$ref"].split("/")[-1]
        resp_obj = spec["components"]["responses"][resp_name]
        base_pointer = f"#/components/responses/{_pointer_escape(resp_name)}"
    else:
        resp_obj = resp_entry
        base_pointer = f"#/paths/{_pointer_escape(path)}/{_pointer_escape(norm_method)}/responses/{status_key}"

    content = resp_obj["content"]
    media_type = "application/json" if "application/json" in content else "application/problem+json"
    schema_pointer = f"{base_pointer}/content/{_pointer_escape(media_type)}/schema"
    registry = Registry().with_resource(OPENAPI_BASE_URI, DRAFT202012.create_resource(spec))
    wrapper = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$ref": f"{OPENAPI_BASE_URI}{schema_pointer}",
    }
    validator = Draft202012Validator(wrapper, registry=registry, format_checker=FormatChecker())
    validator.validate(body)


def _asgi_request(
    app: Any,
    method: str,
    path: str,
    *,
    query_string: str = "",
    headers: dict[str, str] | None = None,
    body: bytes = b"",
) -> tuple[int, dict[str, str], bytes]:
    raw_headers = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in (headers or {}).items()
    ]
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method.upper(),
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": query_string.encode("utf-8"),
        "headers": raw_headers,
    }
    sent: list[dict[str, Any]] = []
    request_sent = False

    async def receive() -> dict[str, Any]:
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    asyncio.run(app(scope, receive, send))
    start = next(m for m in sent if m["type"] == "http.response.start")
    resp_headers = {
        k.decode("latin-1").lower(): v.decode("latin-1")
        for k, v in start.get("headers", [])
    }
    resp_body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    return int(start["status"]), resp_headers, resp_body


def _http_wire_request(
    app: Any,
    method: str,
    target_path_and_query: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
) -> tuple[int, dict[str, str], bytes]:
    """Exercise ThreadingHTTPServer + BaseHTTPRequestHandler over an AF_UNIX socketpair."""
    srv = create_http_server(app, host="127.0.0.1", port=0)
    client_sock, server_sock = socket.socketpair()

    def _serve_one() -> None:
        try:
            srv.finish_request(server_sock, ("127.0.0.1", 0))
        finally:
            srv.shutdown_request(server_sock)

    thread = threading.Thread(target=_serve_one, daemon=True)
    thread.start()
    try:
        req_headers = {"Host": "localhost", "Connection": "close"}
        if headers:
            req_headers.update(headers)
        if body:
            req_headers["Content-Length"] = str(len(body))
        header_lines = "".join(f"{k}: {v}\r\n" for k, v in req_headers.items())
        raw_req = f"{method.upper()} {target_path_and_query} HTTP/1.1\r\n{header_lines}\r\n".encode("utf-8") + body
        client_sock.sendall(raw_req)

        resp = http.client.HTTPResponse(client_sock)
        resp.begin()
        resp_body = resp.read()
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        return int(resp.status), resp_headers, resp_body
    finally:
        client_sock.close()
        thread.join(timeout=3)
        srv.server_close()


def _make_edge_change(
    *,
    schema_version: str = "2",
    recorded_at: str = "2026-11-27T14:30:00Z",
    from_urn: str = "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
    to_urn: str = "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
    edge_type: str = "DERIVES",
    dep_class: str | None = "DIRECT",
    subtype: str | None = "IDENTITY",
    masking: bool = False,
    change: str = "opened",
    state: str = "confirmed",
    confidence: float = 0.95,
    valid_from: str = "2026-11-27T14:30:00Z",
    valid_to: str | None = None,
    condition: str | None = None,
    condition_state: str | None = None,
    sources: list[str] | None = None,
    expression_hashes: list[str] | None = None,
    previous: dict[str, Any] | None = None,
    causes: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    edge: dict[str, Any] = {"from": from_urn, "to": to_urn, "type": edge_type}
    if dep_class is not None:
        edge["class"] = dep_class
    if subtype is not None:
        edge["subtype"] = subtype
    if masking:
        edge["masking"] = True

    current: dict[str, Any] = {
        "state": state,
        "confidence": confidence,
        "validFrom": valid_from,
        "validTo": valid_to,
        "sources": sources if sources is not None else ["openlineage"],
    }
    if condition is not None:
        current["condition"] = condition
    if condition_state is not None:
        current["conditionState"] = condition_state
    if schema_version == "2":
        current["expressionHashes"] = list(expression_hashes) if expression_hashes is not None else []

    ev: dict[str, Any] = {
        "schemaVersion": schema_version,
        "eventType": "EDGE_CHANGE",
        "recordedAt": recorded_at,
        "edgeKey": f"{from_urn} | {edge_type} | {to_urn}",
        "edge": edge,
        "change": change,
        "current": current,
        "causes": causes if causes is not None else [{"kind": "evidence", "ref": "openlineage://run/1"}],
    }
    if previous is not None:
        ev["previous"] = previous
    return ev


def _make_projected_edge(idx: int, *, dep_class: str = "DIRECT", subtype: str = "IDENTITY") -> ProjectedEdge:
    from_ns = "postgres://astronomy-db"
    from_name = f"astronomy_db.raw.tbl_{idx // 50}"
    from_field = f"col_{idx}"
    to_ns = "snowflake://acme-prod"
    to_name = f"ANALYTICS.MARTS.OUT_{idx // 50}"
    to_field = None if dep_class == "INDIRECT" else f"out_{idx}"
    ce = ColumnLineageEdge(
        from_namespace=from_ns,
        from_name=from_name,
        from_field=from_field,
        to_namespace=to_ns,
        to_name=to_name,
        to_field=to_field,
        dep_class=dep_class,
        subtype=subtype,
        masking=False,
        expr_hash=None,
    )
    to_urn = f"{to_ns}/{to_name}" if to_field is None else f"{to_ns}/{to_name}#{to_field}"
    return ProjectedEdge(
        edge_key=f"{from_ns}/{from_name}#{from_field} | DERIVES | {to_urn}",
        column_edge=ce,
        state="confirmed",
        confidence=0.95,
        valid_from="2026-11-27T12:00:00Z",
        recorded_at="2026-11-27T12:00:00Z",
        condition=None,
        condition_state=None,
        expression_hashes=(),
        sources=("openlineage",),
        schema_version="2",
    )


# ===========================================================================
# WP-50: Catalog Projections Tests
# ===========================================================================


def test_wp50_edge_change_v1_v2_schema_validation_and_xc1_error_safety() -> None:
    v1_ev = json.loads(
        (REPO_ROOT / "factory/specs/changes/example-condition-activated.json").read_text(encoding="utf-8")
    )
    validate_edge_change(v1_ev)

    v2_ev = _make_edge_change(
        schema_version="2",
        expression_hashes=["sha256:1234567890abcdef"],
    )
    validate_edge_change(v2_ev)

    secret = "SECRET_PAYLOAD_LEAK_TOKEN_98765"
    invalid_cases: list[Any] = [
        "not-a-mapping",
        # v1 forbidding expressionHashes
        {
            **deepcopy(v1_ev),
            "current": {**deepcopy(v1_ev["current"]), "expressionHashes": ["sha256:abcdef12"]},
            "edgeKey": f"postgres://db/tbl#{secret} | DERIVES | postgres://db/dst#out",
        },
        # v1 forbidding expression_changed
        {
            **deepcopy(v1_ev),
            "change": "expression_changed",
            "edgeKey": f"postgres://db/tbl#{secret} | DERIVES | postgres://db/dst#out",
        },
        # v2 missing expressionHashes
        {
            **deepcopy(v2_ev),
            "current": {k: v for k, v in v2_ev["current"].items() if k != "expressionHashes"},
            "causes": [{"kind": "evidence", "ref": f"ref://{secret}"}],
        },
        # invalid class/subtype pairing
        _make_edge_change(
            from_urn=f"postgres://astronomy-db/astronomy_db.accounting.{secret}#zip_code",
            dep_class="DIRECT",
            subtype="FILTER",
        ),
        # malformed recordedAt
        _make_edge_change(
            from_urn=f"postgres://astronomy-db/astronomy_db.accounting.{secret}#zip_code",
            recorded_at="not-a-timestamp",
        ),
    ]

    for bad in invalid_cases:
        with pytest.raises(ValueError) as exc_info:
            validate_edge_change(bad)
        assert secret not in str(exc_info.value)


def test_wp50_state_filtering_confirmed_and_verified_only() -> None:
    changes = [
        _make_edge_change(
            from_urn="postgres://db/t#c_conf",
            to_urn="postgres://db/o#c_conf",
            state="confirmed",
            confidence=0.95,
        ),
        _make_edge_change(
            from_urn="postgres://db/t#c_ver",
            to_urn="postgres://db/o#c_ver",
            state="verified",
            confidence=1.0,
            sources=["owner"],
        ),
        _make_edge_change(
            from_urn="postgres://db/t#c_cand",
            to_urn="postgres://db/o#c_cand",
            state="candidate",
            confidence=0.4,
            sources=["ci_static"],
        ),
        _make_edge_change(
            from_urn="postgres://db/t#c_prob",
            to_urn="postgres://db/o#c_prob",
            state="probable",
            confidence=0.7,
            sources=["ci_static"],
        ),
        _make_edge_change(
            from_urn="postgres://db/t#c_dorm",
            to_urn="postgres://db/o#c_dorm",
            state="dormant",
            confidence=0.7,
        ),
        _make_edge_change(
            from_urn="postgres://db/t#c_ret",
            to_urn="postgres://db/o#c_ret",
            state="retired",
            confidence=0.7,
        ),
        _make_edge_change(
            from_urn="postgres://db/t#c_disp",
            to_urn="postgres://db/o#c_disp",
            state="disputed",
            confidence=0.4,
        ),
        _make_edge_change(
            from_urn="postgres://db/t#c_validto",
            to_urn="postgres://db/o#c_validto",
            state="confirmed",
            valid_to="2026-11-27T14:35:00Z",
        ),
    ]

    h_out = project_to_snowflake_horizon(changes)
    u_out = project_to_unity_catalog(changes)

    assert h_out["edgeCount"] == 2
    assert u_out["relationshipCount"] == 2
    projected_fields = {
        rel["source"]["column"] for rel in u_out["relationships"]
    }
    assert projected_fields == {"c_conf", "c_ver"}

    h_tuples = edge_tuples(h_out["events"])
    assert {t[2] for t in h_tuples} == {"c_conf", "c_ver"}


def test_wp50_condition_state_latent_excluded_and_activate_deactivate_lifecycle() -> None:
    latent_open = _make_edge_change(
        schema_version="1",
        recorded_at="2026-11-27T12:00:00Z",
        from_urn="api://otel-demo/checkout/PlaceOrder/request#credit_card.number",
        to_urn="otel://otel-demo/checkout/span#demo.payment.card_number",
        state="confirmed",
        confidence=0.95,
        condition="flag://otel-demo/emitRawPii == on",
        condition_state="latent",
        valid_from="2026-11-27T12:00:00Z",
    )
    activated = _make_edge_change(
        schema_version="1",
        recorded_at="2026-11-27T14:22:20Z",
        from_urn="api://otel-demo/checkout/PlaceOrder/request#credit_card.number",
        to_urn="otel://otel-demo/checkout/span#demo.payment.card_number",
        change="condition_activated",
        state="confirmed",
        confidence=0.95,
        condition="flag://otel-demo/emitRawPii == on",
        condition_state="active",
        valid_from="2026-11-27T14:22:19Z",
        previous={
            "state": "confirmed",
            "confidence": 0.95,
            "condition": "flag://otel-demo/emitRawPii == on",
            "conditionState": "latent",
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": "2026-11-27T14:22:19Z",
            "sources": ["openlineage"],
        },
    )
    deactivated = _make_edge_change(
        schema_version="1",
        recorded_at="2026-11-27T14:25:00Z",
        from_urn="api://otel-demo/checkout/PlaceOrder/request#credit_card.number",
        to_urn="otel://otel-demo/checkout/span#demo.payment.card_number",
        change="condition_deactivated",
        state="confirmed",
        confidence=0.95,
        condition="flag://otel-demo/emitRawPii == on",
        condition_state="latent",
        valid_from="2026-11-27T14:25:00Z",
        previous={
            "state": "confirmed",
            "confidence": 0.95,
            "condition": "flag://otel-demo/emitRawPii == on",
            "conditionState": "active",
            "validFrom": "2026-11-27T14:22:19Z",
            "validTo": "2026-11-27T14:25:00Z",
            "sources": ["openlineage"],
        },
    )

    projector = CatalogProjector()
    # Step 1: latent edge must NOT be projected even though state == confirmed
    res_latent = projector.apply([latent_open])
    assert projector.snapshot_edges() == []
    assert res_latent == []
    assert projector.twins["snowflake_horizon"].edge_count == 0
    assert projector.twins["unity_catalog"].relationship_count == 0

    # Step 2: condition_activated promotes into both twins
    res_active = projector.apply([activated])
    assert len(res_active) == 2
    assert projector.twins["snowflake_horizon"].edge_count == 1
    assert projector.twins["unity_catalog"].relationship_count == 1

    # Step 3: condition_deactivated removes from both twins
    res_deact = projector.apply([deactivated])
    assert len(res_deact) == 2
    assert projector.twins["snowflake_horizon"].edge_count == 0
    assert projector.twins["unity_catalog"].relationship_count == 0


def test_wp50_out_of_order_close_and_reopen_folding() -> None:
    t1_open = _make_edge_change(
        recorded_at="2026-11-27T12:00:00Z",
        change="opened",
        state="confirmed",
        valid_from="2026-11-27T12:00:00Z",
    )
    t2_close = _make_edge_change(
        recorded_at="2026-11-27T12:10:00Z",
        change="closed",
        state="retired",
        valid_from="2026-11-27T12:00:00Z",
        valid_to="2026-11-27T12:10:00Z",
        previous={
            "state": "confirmed",
            "confidence": 0.95,
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": None,
            "sources": ["openlineage"],
            "expressionHashes": [],
        },
    )
    t3_reopen = _make_edge_change(
        recorded_at="2026-11-27T12:20:00Z",
        change="opened",
        state="confirmed",
        valid_from="2026-11-27T12:20:00Z",
        valid_to=None,
        previous={
            "state": "retired",
            "confidence": 0.95,
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": "2026-11-27T12:10:00Z",
            "sources": ["openlineage"],
            "expressionHashes": [],
        },
    )

    # Out-of-order [closed(t2), opened(t1)] -> resolved closed
    closed_res = project_to_snowflake_horizon([t2_close, t1_open])
    assert closed_res["edgeCount"] == 0
    assert closed_res["closedEdgeKeys"] == [t1_open["edgeKey"]]

    # Out-of-order [reopened(t3), closed(t2), opened(t1)] -> resolved active
    reopened_res = project_to_snowflake_horizon([t3_reopen, t2_close, t1_open])
    assert reopened_res["edgeCount"] == 1
    assert reopened_res["closedEdgeKeys"] == []


def test_wp50_v2_expression_changed_and_empty_expression_hashes() -> None:
    hash_v1 = "sha256:11111111aaaaaaaa"
    hash_v2 = "sha256:22222222bbbbbbbb"
    opened = _make_edge_change(
        schema_version="2",
        recorded_at="2026-11-27T12:00:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        change="opened",
        state="confirmed",
        expression_hashes=[hash_v1],
    )
    expr_updated = _make_edge_change(
        schema_version="2",
        recorded_at="2026-11-27T12:05:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        change="expression_changed",
        state="confirmed",
        expression_hashes=[hash_v2],
        previous={
            "state": "confirmed",
            "confidence": 0.95,
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": None,
            "sources": ["openlineage"],
            "expressionHashes": [hash_v1],
        },
    )
    expr_cleared = _make_edge_change(
        schema_version="2",
        recorded_at="2026-11-27T12:10:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        change="expression_changed",
        state="confirmed",
        expression_hashes=[],
        previous={
            "state": "confirmed",
            "confidence": 0.95,
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": None,
            "sources": ["openlineage"],
            "expressionHashes": [hash_v2],
        },
    )

    u_updated = project_to_unity_catalog([opened, expr_updated])
    assert u_updated["relationships"][0]["expressionHashes"] == [hash_v2]
    h_updated = project_to_snowflake_horizon([opened, expr_updated])
    out_facet = h_updated["events"][0]["outputs"][0]["facets"]["columnLineage"]
    assert out_facet["fields"]["zip_code"]["inputFields"][0]["transformations"][0]["description"] == hash_v2

    u_cleared = project_to_unity_catalog([opened, expr_updated, expr_cleared])
    assert u_cleared["relationships"][0]["expressionHashes"] == []
    h_cleared = project_to_snowflake_horizon([opened, expr_updated, expr_cleared])
    cleared_facet = h_cleared["events"][0]["outputs"][0]["facets"]["columnLineage"]
    assert "description" not in cleared_facet["fields"]["zip_code"]["inputFields"][0]["transformations"][0]


def test_wp50_non_derives_and_dataset_level_derives_skipped() -> None:
    non_derives = [
        _make_edge_change(
            from_urn="svc://otel-demo/checkout",
            to_urn="svc://otel-demo/payment",
            edge_type=etype,
            dep_class=None,
            subtype=None,
        )
        for etype in ("CALLS", "READS", "WRITES", "PRODUCES", "CONSUMES", "OWNS", "CONFIGURES")
    ]
    dataset_derives = _make_edge_change(
        from_urn="postgres://astronomy-db/astronomy_db.accounting.shipping",
        to_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
        edge_type="DERIVES",
        dep_class=None,
        subtype=None,
    )
    valid_derives = _make_edge_change()

    fold = fold_edge_changes([*non_derives, dataset_derives, valid_derives])
    assert len(fold.active) == 1
    assert fold.skipped_counts["non_derives"] == 7
    assert fold.skipped_counts["non_element_derives"] == 1

    h_out = project_to_snowflake_horizon([*non_derives, dataset_derives, valid_derives])
    assert h_out["edgeCount"] == 1
    assert h_out["skipped"]["non_derives"] == 7
    assert h_out["skipped"]["non_element_derives"] == 1


def test_wp50_catalog_projector_idempotent_dedup_and_chronological_updates() -> None:
    assert ProjectionService is CatalogProjector
    projector = CatalogProjector()
    ev1 = _make_edge_change(
        recorded_at="2026-11-27T14:00:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        expression_hashes=["sha256:aaaa1111"],
    )
    first = projector.apply([ev1])
    assert len(first) >= 1
    assert projector.seen_count == 1
    assert projector.twins["snowflake_horizon"].edge_count == 1
    assert projector.twins["unity_catalog"].relationship_count == 1

    # Exact duplicate redelivery produces 0 projections
    second = projector.apply([deepcopy(ev1)])
    assert second == []
    assert projector.seen_count == 1
    assert len(projector.twins["snowflake_horizon"].events) == 1

    # Chronological expression_changed produces new update and deduplicates on redelivery
    ev2 = _make_edge_change(
        recorded_at="2026-11-27T14:05:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        change="expression_changed",
        expression_hashes=["sha256:bbbb2222"],
        previous={
            "state": "confirmed",
            "confidence": 0.95,
            "validFrom": "2026-11-27T14:30:00Z",
            "validTo": None,
            "sources": ["openlineage"],
            "expressionHashes": ["sha256:aaaa1111"],
        },
    )
    third = projector.apply([ev2])
    assert len(third) == 2
    assert event_id(ev1) != event_id(ev2)
    assert projector.seen_count == 2
    assert projector.twins["unity_catalog"].relationships[0]["expressionHashes"] == ["sha256:bbbb2222"]
    assert projector.apply([ev2]) == []

    # Chronological close removes from twins and deduplicates on redelivery
    ev3 = _make_edge_change(
        recorded_at="2026-11-27T14:10:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        change="closed",
        state="retired",
        valid_to="2026-11-27T14:10:00Z",
        expression_hashes=["sha256:bbbb2222"],
        previous=ev2["current"],
    )
    fourth = projector.apply([ev3])
    assert len(fourth) == 2
    assert projector.twins["snowflake_horizon"].edge_count == 0
    assert projector.twins["unity_catalog"].relationship_count == 0
    assert projector.apply([ev3]) == []


def test_wp50_snowflake_horizon_complete_only_15k_batching_and_20k_account_cap() -> None:
    assert MAX_HORIZON_EDGES_PER_EVENT == 15_000
    assert MAX_HORIZON_EDGES_PER_ACCOUNT == 20_000

    twin = HorizonOpenLineageTwin()
    for bad_type in ("START", "RUNNING", "ABORT", "FAIL"):
        bad_ev = {
            "eventType": bad_type,
            "eventTime": "2026-11-27T12:00:00Z",
            "run": {"runId": "00000000-0000-0000-0000-000000000001"},
            "job": {"namespace": "lineage://projections/test", "name": "job"},
            "inputs": [],
            "outputs": [],
            "producer": "https://lineage.internal/test",
            "schemaURL": "https://openlineage.io/spec/1-0-2/OpenLineage.json#/$defs/RunEvent",
        }
        with pytest.raises(ValueError, match="COMPLETE"):
            twin.ingest(bad_ev)

    # 15,005 edges split into 2 COMPLETE RunEvents (15,000 + 5)
    adapter = SnowflakeHorizonAdapter(twin=twin)
    edges_15005 = [_make_projected_edge(i) for i in range(15_005)]
    res_15005 = adapter.project_edges(edges_15005, event_time="2026-11-27T12:00:00Z", replace_all=True)
    assert len(res_15005["events"]) == 2
    assert res_15005["edgeCount"] == 15_005
    assert res_15005["capReport"]["eventBatches"] == 2
    assert res_15005["capReport"]["accountCapExceeded"] is False
    counts_per_event = []
    for ev in res_15005["events"]:
        assert ev["eventType"] == "COMPLETE"
        validate_run_event(ev)
        counts_per_event.append(len(edge_tuples(ev)))
    assert counts_per_event == [15_000, 5]
    assert twin.edge_count == 15_005

    # Exact 20,000 account cap succeeds
    twin_20k = HorizonOpenLineageTwin()
    adapter_20k = SnowflakeHorizonAdapter(twin=twin_20k)
    edges_20k = [_make_projected_edge(i) for i in range(20_000)]
    res_20k = adapter_20k.project_edges(edges_20k, event_time="2026-11-27T12:01:00Z", replace_all=True)
    assert res_20k["edgeCount"] == 20_000
    assert res_20k["capReport"]["accountCapExceeded"] is False
    assert twin_20k.edge_count == 20_000

    # 20,001 edges -> capReport drop on strict_cap=False, CapacityLimitExceededError on strict_cap=True
    edges_20001 = edges_20k + [_make_projected_edge(20_000)]
    twin_cap = HorizonOpenLineageTwin()
    adapter_cap = SnowflakeHorizonAdapter(twin=twin_cap)
    res_cap = adapter_cap.project_edges(edges_20001, event_time="2026-11-27T12:02:00Z", strict_cap=False)
    assert res_cap["edgeCount"] == 20_000
    assert res_cap["capReport"]["accountCapExceeded"] is True
    assert res_cap["capReport"]["droppedDueToAccountCap"] == 1
    assert len(res_cap["capReport"]["droppedEdgeKeys"]) == 1
    assert twin_cap.edge_count == 20_000

    with pytest.raises(CapacityLimitExceededError):
        SnowflakeHorizonAdapter().project_edges(edges_20001, strict_cap=True)

    # Incremental push via project_to_snowflake_horizon respects existing twin edges
    extra_change = _make_edge_change(
        from_urn="postgres://db/extra#f1",
        to_urn="postgres://db/extra_out#f1",
    )
    with pytest.raises(CapacityLimitExceededError):
        project_to_snowflake_horizon([extra_change], twin=twin_cap, strict_cap=True)


def test_wp50_databricks_unity_catalog_bl5_indirect_and_caps() -> None:
    assert MAX_UC_OBJECTS == 10_000
    assert MAX_UC_RELATIONSHIPS == 100_000

    indirect_filter = _make_edge_change(
        schema_version="2",
        from_urn="postgres://astronomy-db/astronomy_db.accounting.shipping#country",
        to_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
        dep_class="INDIRECT",
        subtype="FILTER",
        masking=False,
        expression_hashes=["sha256:fedcba9876543210"],
    )
    direct_masked = _make_edge_change(
        schema_version="2",
        from_urn="postgres://astronomy-db/astronomy_db.accounting.shipping#street_address",
        to_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#masked_street",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        masking=True,
        expression_hashes=["sha256:0123456789abcdef"],
    )

    twin = UnityCatalogOpenLineageTwin()
    u_out = project_to_unity_catalog([indirect_filter, direct_masked], twin=twin)
    assert u_out["objectCount"] == 2
    assert u_out["relationshipCount"] == 2
    assert twin.object_count == 2
    assert twin.relationship_count == 2

    by_class = {r["class"]: r for r in u_out["relationships"]}
    assert by_class["INDIRECT"]["target"]["column"] is None
    assert by_class["INDIRECT"]["subtype"] == "FILTER"
    assert by_class["INDIRECT"]["expressionHashes"] == ["sha256:fedcba9876543210"]
    assert by_class["DIRECT"]["target"]["column"] == "masked_street"
    assert by_class["DIRECT"]["masking"] is True

    # Object cap exact 10,000 vs 10,001 enforcement
    # Create 5,000 disjoint edges -> 10,000 distinct objects
    disjoint_edges: list[ProjectedEdge] = []
    for i in range(5_001):
        ce = ColumnLineageEdge(
            from_namespace="postgres://db",
            from_name=f"src_{i}",
            from_field="id",
            to_namespace="snowflake://acct",
            to_name=f"dst_{i}",
            to_field="id",
            dep_class="DIRECT",
            subtype="IDENTITY",
            masking=False,
        )
        disjoint_edges.append(
            ProjectedEdge(
                edge_key=f"postgres://db/src_{i}#id | DERIVES | snowflake://acct/dst_{i}#id",
                column_edge=ce,
                state="confirmed",
                confidence=0.95,
                valid_from="2026-11-27T12:00:00Z",
                recorded_at="2026-11-27T12:00:00Z",
                condition=None,
                condition_state=None,
                expression_hashes=(),
                sources=("openlineage",),
                schema_version="2",
            )
        )
    res_obj_ok = UnityCatalogAdapter().project_edges(disjoint_edges[:5_000], strict_cap=True)
    assert res_obj_ok["objectCount"] == 10_000
    assert res_obj_ok["capReport"]["objectCapExceeded"] is False

    res_obj_cap = UnityCatalogAdapter().project_edges(disjoint_edges, strict_cap=False)
    assert res_obj_cap["objectCount"] == 10_000
    assert res_obj_cap["capReport"]["objectCapExceeded"] is True
    assert res_obj_cap["capReport"]["droppedDueToObjectCap"] == 1
    with pytest.raises(CapacityLimitExceededError):
        UnityCatalogAdapter().project_edges(disjoint_edges, strict_cap=True)

    # Relationship cap: 100,000 vs 100,001 via existing_relationships boundary & adapter
    c1 = _make_edge_change(from_urn="postgres://db/t#a", to_urn="postgres://db/o#a")
    c2 = _make_edge_change(from_urn="postgres://db/t#b", to_urn="postgres://db/o#b")
    res_rel_cap = project_to_unity_catalog(
        [c1, c2],
        existing_relationships=MAX_UC_RELATIONSHIPS - 1,
        strict_cap=False,
    )
    assert res_rel_cap["relationshipCount"] == 1
    assert res_rel_cap["capReport"]["relationshipCapExceeded"] is True
    assert res_rel_cap["capReport"]["droppedDueToRelationshipCap"] == 1
    with pytest.raises(CapacityLimitExceededError):
        project_to_unity_catalog(
            [c1, c2],
            existing_relationships=MAX_UC_RELATIONSHIPS - 1,
            strict_cap=True,
        )


def test_wp50_read_only_copy_immutability_and_generic_project_dispatch() -> None:
    graph = BitemporalGraph()
    raw_changes = [
        _make_edge_change(
            from_urn="postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
            to_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
            dep_class="DIRECT",
            subtype="IDENTITY",
        ),
        _make_edge_change(
            from_urn="postgres://astronomy-db/astronomy_db.accounting.shipping#country",
            to_urn="postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
            dep_class="INDIRECT",
            subtype="FILTER",
        ),
    ]
    snapshot_changes = deepcopy(raw_changes)
    hash_before = graph.graph_hash("2026-11-27T14:30:00Z")

    h_out = project(raw_changes, target="snowflake_horizon")
    u_out = project(raw_changes, target="unity_catalog")
    assert raw_changes == snapshot_changes
    assert graph.graph_hash("2026-11-27T14:30:00Z") == hash_before
    assert h_out["authoritative"] is False and h_out["readOnlyCopy"] is True
    assert u_out["authoritative"] is False and u_out["readOnlyCopy"] is True

    with pytest.raises(ValueError, match="Unsupported projection target"):
        project(raw_changes, target="unknown_catalog")


@pytest.mark.parametrize(
    "fixture_name,expected_min_edges",
    [
        ("dbt_ol_orders.json", 35),
        ("feast_materialization.json", 8),
        ("all_subtypes_roundtrip.json", 12),
    ],
)
def test_wp50_full_fixture_roundtrip_zero_confirmed_edges_lost(
    tmp_path: Path,
    fixture_name: str,
    expected_min_edges: int,
) -> None:
    payload = json.loads((FIXTURES_OL / fixture_name).read_text(encoding="utf-8"))
    ol_events = payload if isinstance(payload, list) else [payload]

    expected_tuples = edge_tuples(ol_events)
    assert len(expected_tuples) >= expected_min_edges

    archive = EventArchive(tmp_path / "archive")
    pipeline = RuntimePipeline(archive)
    all_changes: list[dict[str, Any]] = []
    for idx, ol_ev in enumerate(ol_events):
        validate_run_event(ol_ev)
        for v2_ev in ingest_run_event(ol_ev):
            recorded_at = f"2026-11-27T14:30:{idx:02d}Z"
            all_changes.extend(pipeline.process(v2_ev, recorded_at=recorded_at))
    archive.close()

    h_twin = HorizonOpenLineageTwin()
    u_twin = UnityCatalogOpenLineageTwin()
    h_out = project_to_snowflake_horizon(all_changes, twin=h_twin)
    u_out = project_to_unity_catalog(all_changes, twin=u_twin)

    assert h_twin.edge_tuples() == expected_tuples
    assert u_twin.edge_tuples() == expected_tuples
    assert edge_tuples(h_out["events"]) == expected_tuples
    assert edge_tuples(u_out["events"]) == expected_tuples

    if fixture_name == "all_subtypes_roundtrip.json":
        seen_pairs = {(t[6], t[7]) for t in h_twin.edge_tuples()}
        expected_pairs = {("DIRECT", s) for s in DIRECT_SUBTYPES} | {
            ("INDIRECT", s) for s in INDIRECT_SUBTYPES
        }
        assert seen_pairs == expected_pairs
        assert any(t[8] is True for t in u_twin.edge_tuples())


# ===========================================================================
# WP-51: Read API, RBAC, XC-2 Explain, & MCP Agent Tool Server Tests
# ===========================================================================


def test_wp51_pep420_namespace_and_cli_help_and_print_openapi() -> None:
    services_dir = REPO_ROOT / "src" / "lineage" / "services"
    assert not (services_dir / "__init__.py").exists()
    assert lineage.services.__file__ is None

    cli_bin = Path(sys.executable).parent / "lineage-api"
    cmd_base = [str(cli_bin)] if cli_bin.exists() else [sys.executable, "-m", "lineage.services.api.cli"]

    res_help = subprocess.run(
        [*cmd_base, "--help"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res_help.returncode == 0
    assert "--mcp" in res_help.stdout
    assert "--jwt-secret" in res_help.stdout
    assert "--require-auth" in res_help.stdout

    res_spec = subprocess.run(
        [*cmd_base, "--print-openapi"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res_spec.returncode == 0
    printed_spec = json.loads(res_spec.stdout)
    assert printed_spec["openapi"].startswith("3.1")
    assert {"/impact", "/upstream", "/diff", "/explain"}.issubset(printed_spec["paths"])


def test_wp51_openapi_31_contract_validation_asgi_and_http_wire() -> None:
    spec = _load_openapi_spec()
    app = create_app()

    class _DownStore:
        def verify_connectivity(self) -> None:
            raise ConnectionError("Neo4j bolt down")

    down_app = create_app(graph_store=_DownStore())

    c4_commit = next(
        c["commit"]
        for c in json.loads((FIXTURES_OTEL / "change-replay.json").read_text(encoding="utf-8"))["changes"]
        if c["id"] == "C4"
    )
    valid_edge = (
        "api://otel-demo/checkout/PlaceOrder/request#address.zip_code | DERIVES | "
        "kafka://otel-demo/orders#shipping_address.zip_code"
    )

    cases = [
        (
            app,
            "/impact",
            "urn=kafka%3A%2F%2Fotel-demo%2Forders%23shipping_address.zip_code",
            200,
        ),
        (app, "/impact", "urn=not-a-valid-urn", 400),
        (down_app, "/impact", "urn=kafka%3A%2F%2Fotel-demo%2Forders%23shipping_address.zip_code", 503),
        (
            app,
            "/upstream",
            "urn=svc%3A%2F%2Fotel-demo%2Fcheckout&window_from=2026-11-27T14%3A20%3A00Z&window_to=2026-11-27T14%3A30%3A00Z",
            200,
        ),
        (
            app,
            "/upstream",
            "urn=svc%3A%2F%2Fotel-demo%2Fcheckout&window_from=2026-11-27T14%3A30%3A00Z&window_to=2026-11-27T14%3A20%3A00Z",
            400,
        ),
        (
            down_app,
            "/upstream",
            "urn=svc%3A%2F%2Fotel-demo%2Fcheckout&window_from=2026-11-27T14%3A20%3A00Z&window_to=2026-11-27T14%3A30%3A00Z",
            503,
        ),
        (app, "/diff", f"from=dedc017&to={c4_commit}", 200),
        (app, "/diff", "from=invalid-point&to=2026-11-27T12:00:00Z", 400),
        (app, "/explain", f"edge={valid_edge.replace(' ', '%20').replace('#', '%23').replace('|', '%7C').replace(':', '%3A').replace('/', '%2F')}", 200),
        (app, "/explain", "edge=svc%3A%2F%2Fotel-demo%2Fnonexistent%20%7C%20CALLS%20%7C%20svc%3A%2F%2Fotel-demo%2Fghost", 404),
    ]

    for target_app, path, qs, expected_status in cases:
        # 1. ASGI 3.0 check
        s_asgi, h_asgi, b_asgi = _asgi_request(target_app, "GET", path, query_string=qs)
        assert s_asgi == expected_status
        expected_ct = "application/json" if expected_status == 200 else PROBLEM_CONTENT_TYPE
        assert h_asgi["content-type"].startswith(expected_ct)
        _assert_openapi_response(spec, "GET", path, s_asgi, json.loads(b_asgi.decode("utf-8")))

        # 2. ThreadingHTTPServer HTTP/1.1 wire check
        s_http, h_http, b_http = _http_wire_request(target_app, "GET", f"{path}?{qs}")
        assert s_http == expected_status
        assert h_http["content-type"].startswith(expected_ct)
        _assert_openapi_response(spec, "GET", path, s_http, json.loads(b_http.decode("utf-8")))


def test_wp51_impact_wiring_pr_overlay_isolation_retyped_and_value_vs_row_set(tmp_path: Path) -> None:
    spec = _load_openapi_spec()
    archive = EventArchive(tmp_path / "archive")
    pipeline = RuntimePipeline(archive)
    t0 = "2026-11-27T12:00:00Z"

    # Production graph: kafka#zip_code --(DIRECT)--> shipping#zip_code AND --(INDIRECT)--> fct_orders
    prod_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t0,
            "producer": "lineage-extractors/dbt-sql@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                "elements": [
                    {
                        "from": "shipping_address.zip_code",
                        "to": "zip_code",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    }
                ],
            },
            "evidence": {
                "source": "openlineage",
                "runtime": True,
                "observedAt": t0,
                "rawRef": "ol://prod/orders-to-shipping",
                "replaces": "none",
            },
        }
    )
    prod_indirect = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t0,
            "producer": "lineage-extractors/dbt-sql@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_orders"},
                "elements": [
                    {
                        "from": "shipping_address.zip_code",
                        "to": None,
                        "class": "INDIRECT",
                        "subtype": "FILTER",
                    }
                ],
            },
            "evidence": {
                "source": "openlineage",
                "runtime": True,
                "observedAt": t0,
                "rawRef": "ol://prod/orders-to-fct",
                "replaces": "none",
            },
        }
    )
    pipeline.process(prod_ev, recorded_at=t0)
    pipeline.process(prod_indirect, recorded_at="2026-11-27T12:00:01Z")
    prod_graph = pipeline.engine.graph
    prod_hash_before = prod_graph.graph_hash(t0)

    # PR #42 overlay adds a new downstream table stg_shipping without touching prod_graph
    state_dir = tmp_path / "overlay_state"
    pr_dir = state_dir / "overlays" / "astronomy/dbt" / "42"
    pr_dir.mkdir(parents=True)
    pr_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T12:10:00Z",
            "producer": "lineage-extractors/dbt-sql@0.1.0",
            "unit": {
                "urn": "unit://git/astronomy-dbt/models/staging/stg_shipping",
                "contentHash": "sha256:" + ("a" * 64),
                "commit": "b" * 40,
                "pr": 42,
            },
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_shipping"},
                "elements": [
                    {
                        "from": "zip_code",
                        "to": "zip_code",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    }
                ],
            },
            "evidence": {
                "source": "ci_static",
                "runtime": False,
                "observedAt": "2026-11-27T12:10:00Z",
                "replaces": "unit",
                "rawRef": "git://bbbbbbb/models/staging/stg_shipping.sql#L10",
            },
        }
    )
    pr_snap = UnitSnapshot.build(
        unit="unit://git/astronomy-dbt/models/staging/stg_shipping",
        producer="lineage-extractors/dbt-sql@0.1.0",
        generation=1,
        valid_at="2026-11-27T12:10:00Z",
        recorded_at="2026-11-27T12:10:00Z",
        events=[pr_ev],
    )
    (pr_dir / "completed-units.json").write_text(
        json.dumps(
            {
                "repository": "astronomy/dbt",
                "pr": 42,
                "units": {pr_snap.unit: {"complete": True, "snapshot": pr_snap.as_dict()}},
            }
        ),
        encoding="utf-8",
    )
    assert prod_graph.graph_hash(t0) == prod_hash_before

    app = create_app(pipeline=pipeline, state_dir=state_dir)

    # Production query: sees DIRECT (value) and INDIRECT (row_set), does NOT see PR 42 stg_shipping
    prod_report = app.service.impact(
        {
            "urn": "kafka://otel-demo/orders#shipping_address.zip_code",
            "change": "retyped",
            "min_confidence": "0.5",
        }
    )
    _assert_openapi_response(spec, "GET", "/impact", 200, prod_report)
    assert prod_report["overlay"] is None
    assert prod_report["changes"][0]["kind"] == "retyped"
    impact_by_target = {d["target"]["urn"]: d["impact"] for d in prod_report["downstream"]}
    assert impact_by_target["postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"] == "value"
    assert impact_by_target["postgres://astronomy-db/astronomy_db.analytics_marts.fct_orders"] == "row_set"
    assert "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code" not in impact_by_target

    # PR overlay query: sees stg_shipping#zip_code while prod_graph.graph_hash remains invariant
    pr_report = app.service.impact(
        {
            "urn": "kafka://otel-demo/orders#shipping_address.zip_code",
            "repository": "astronomy/dbt",
            "pr": "42",
            "min_confidence": "0.5",
        }
    )
    _assert_openapi_response(spec, "GET", "/impact", 200, pr_report)
    assert pr_report["overlay"] == {"repository": "astronomy/dbt", "pr": 42}
    pr_targets = {d["target"]["urn"] for d in pr_report["downstream"]}
    assert "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code" in pr_targets
    assert prod_graph.graph_hash(t0) == prod_hash_before

    # Boundary validation -> 400
    s_bad_conf, _, _ = _asgi_request(
        app,
        "GET",
        "/impact",
        query_string="urn=kafka%3A%2F%2Fotel-demo%2Forders%23shipping_address.zip_code&min_confidence=1.5",
    )
    assert s_bad_conf == 400
    s_bad_hops, _, _ = _asgi_request(
        app,
        "GET",
        "/impact",
        query_string="urn=kafka%3A%2F%2Fotel-demo%2Forders%23shipping_address.zip_code&max_hops=99",
    )
    assert s_bad_hops == 400
    archive.close()


def test_wp51_upstream_wiring_rca_first_failing_4term_blast_radius_and_503(tmp_path: Path) -> None:
    spec = _load_openapi_spec()

    # 1. Reference-slice end-to-end RCA wiring (I1/I3) -> first_failing + 4-term candidates + blast_radius Ref[]
    app_ref = create_app()
    status, headers, body = _asgi_request(
        app_ref,
        "GET",
        "/upstream",
        query_string=(
            "urn=postgres%3A%2F%2Fastronomy-db%2Fastronomy_db.accounting.%22order%22"
            "&window_from=2026-11-27T14%3A20%3A00Z"
            "&window_to=2026-11-27T14%3A35%3A00Z"
        ),
    )
    assert status == 200
    assert headers["content-type"].startswith("application/json")
    payload = json.loads(body.decode("utf-8"))
    _assert_openapi_response(spec, "GET", "/upstream", 200, payload)
    assert payload["first_failing"] == "svc://otel-demo/payment"
    assert payload["candidates"]
    top = payload["candidates"][0]
    assert {"lineage", "time", "direction", "failing_calls"}.issubset(top["terms"])
    assert payload["blast_radius"]["affected"]
    assert all(isinstance(ref, dict) and "urn" in ref for ref in payload["blast_radius"]["affected"])
    assert all(isinstance(ref, dict) and "urn" in ref for ref in payload["blast_radius"]["not_yet_affected"])

    # 2. Live RuntimePipeline + ChangeTimeline + AssertionStore wiring
    archive = EventArchive(tmp_path / "archive")
    pipeline = RuntimePipeline(archive)
    t0 = "2026-11-27T10:00:00Z"
    ev_call = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t0,
            "producer": "lineage-collectors/service-edges@0.1.0",
            "edge": {
                "type": "CALLS",
                "from": {"namespace": "svc://otel-demo", "name": "checkout"},
                "to": {"namespace": "svc://otel-demo", "name": "payment"},
            },
            "evidence": {
                "source": "otel_span",
                "runtime": True,
                "observedAt": t0,
                "rawRef": "otel://span/checkout-payment",
                "replaces": "none",
            },
        }
    )
    pipeline.process(ev_call, recorded_at=t0)

    timeline = ChangeTimeline()
    deploy_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "CHANGE_EVENT",
            "eventTime": "2026-11-27T10:05:00Z",
            "producer": "lineage-collectors/deploy@0.1.0",
            "change": {
                "kind": "deploy",
                "subject": "svc://otel-demo/payment",
                "at": "2026-11-27T10:05:00Z",
                "from": "v1.0.0",
                "to": "v1.0.1",
                "ref": "deploy://payment/101",
            },
        }
    )
    timeline.ingest(deploy_ev)

    assertions = AssertionStore(known_nodes=["svc://otel-demo/checkout", "svc://otel-demo/payment"])
    fail_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "QUALITY_ASSERTION",
            "eventTime": "2026-11-27T10:06:00Z",
            "producer": "lineage-checks/runner@0.1.0",
            "assertion": {
                "check": "payment-errors",
                "node": "svc://otel-demo/payment",
                "result": "fail",
                "window": {
                    "start": "2026-11-27T10:05:00Z",
                    "end": "2026-11-27T10:06:00Z",
                },
            },
        }
    )
    assertions.ingest(fail_ev)

    app_live = create_app(pipeline=pipeline, timeline=timeline, assertions=assertions)
    live_up = app_live.service.upstream(
        {
            "urn": "svc://otel-demo/checkout",
            "window_from": "2026-11-27T10:04:00Z",
            "window_to": "2026-11-27T10:08:00Z",
        }
    )
    _assert_openapi_response(spec, "GET", "/upstream", 200, live_up)
    assert live_up["first_failing"] == "svc://otel-demo/payment"
    assert live_up["candidates"][0]["change"]["subject"] == "svc://otel-demo/payment"
    archive.close()

    # 3. 503 when graph_store raises ConnectionError
    class _BrokenStore:
        def verify_connectivity(self) -> None:
            raise ConnectionError("bolt://neo4j:7687 unreachable")

    app_down = create_app(graph_store=_BrokenStore())
    s_503, h_503, b_503 = _asgi_request(
        app_down,
        "GET",
        "/upstream",
        query_string=(
            "urn=svc%3A%2F%2Fotel-demo%2Fcheckout"
            "&window_from=2026-11-27T14%3A20%3A00Z"
            "&window_to=2026-11-27T14%3A30%3A00Z"
        ),
    )
    assert s_503 == 503
    assert h_503["content-type"].startswith(PROBLEM_CONTENT_TYPE)
    _assert_openapi_response(spec, "GET", "/upstream", 503, json.loads(b_503.decode("utf-8")))


def test_wp51_diff_live_c7_latent_to_active_commit_sha_filters_and_400(tmp_path: Path) -> None:
    spec = _load_openapi_spec()

    # 1. Live BitemporalGraph C7 latent -> active transition
    archive = EventArchive(tmp_path / "archive")
    snapshots_root = tmp_path / "snapshots"
    publisher = SnapshotPublisher(snapshots_root)
    route = {"repository": "otel-demo", "stage": "merged", "pr": None}
    pipeline = RuntimePipeline(archive, snapshot_root=snapshots_root, route=route)

    unit_urn = "unit://git/otel-demo/src/checkout"
    t1 = "2026-11-27T14:10:00Z"
    t2 = "2026-11-27T14:22:20Z"

    ev_latent = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t1,
            "producer": "lineage-extractors/go-assembly@0.1.0",
            "unit": {
                "urn": unit_urn,
                "contentHash": "sha256:" + ("1" * 64),
                "commit": "dedc017",
            },
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
                "to": {"namespace": "otel://otel-demo", "name": "checkout/span"},
                "condition": "flag://otel-demo/emitRawPii == on",
                "elements": [
                    {
                        "from": "credit_card.credit_card_number",
                        "to": "demo.payment.card_number",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    }
                ],
            },
            "evidence": {
                "source": "ci_static",
                "runtime": False,
                "observedAt": t1,
                "replaces": "unit",
                "rawRef": "git://dedc017/src/checkout/main.go#L112",
            },
        }
    )
    generation = publisher.coordinator.reserve(
        route, unit_urn, "lineage-extractors/go-assembly@0.1.0", "req-c7-1"
    )
    snap1 = UnitSnapshot.build(
        unit=unit_urn,
        producer="lineage-extractors/go-assembly@0.1.0",
        generation=generation,
        valid_at=t1,
        recorded_at=t1,
        events=[ev_latent],
    )
    m1 = publisher.publish(snap1, route, "req-c7-1")
    pipeline.process_snapshot(m1, recorded_at=t1)

    # Activate flag condition at t2 via runtime/condition activation or updated snapshot
    # In MergeEngine, conditional edge starts latent and becomes active on flag CHANGE_EVENT / active assertion
    # Simulate C7 latent -> active update directly via BitemporalGraph / MergeEngine condition activation
    graph = pipeline.engine.graph
    from lineage.merge import MergeEngine

    # Close latent row and assert active row at t2 on the same live graph via replace_history
    for row in graph.as_of(t1).values():
        assert row["conditionState"] == "latent"
    before_row = next(iter(graph.as_of(t1).values()))
    closed_row = deepcopy(before_row)
    closed_row["validTo"] = t2
    activated_row = deepcopy(before_row)
    activated_row["validFrom"] = t2
    activated_row["validTo"] = None
    activated_row["conditionState"] = "active"
    activated_row["confidence"] = 0.9
    activated_row["state"] = "confirmed"
    activated_row["rawRefs"] = [*before_row.get("rawRefs", []), "flag://otel-demo/emitRawPii#on"]
    histories = {a["key"]: deepcopy(a["timeline"]) for a in graph.assertions}
    histories[before_row["id"]] = [closed_row, activated_row]
    graph.replace_history(histories, recorded_at=t2)

    app_live = create_app(pipeline=pipeline)
    diff_c7 = app_live.service.diff({"from": t1, "to": t2})
    _assert_openapi_response(spec, "GET", "/diff", 200, diff_c7)
    assert len(diff_c7["changed"]) == 1
    chg = diff_c7["changed"][0]
    assert chg["before"]["conditionState"] == "latent"
    assert chg["after"]["conditionState"] == "active"
    assert "condition_activated" in chg["causes"]

    # Scope & min_confidence filters
    diff_filtered = app_live.service.diff(
        {"from": t1, "to": t2, "scope": "postgres://", "min_confidence": "0.5"}
    )
    assert diff_filtered["changed"] == []
    diff_high_conf = app_live.service.diff({"from": t1, "to": t2, "min_confidence": "0.95"})
    assert diff_high_conf["changed"] == []
    archive.close()

    # 2. Commit SHA diff (dedc017 -> 5f83ad1) + scope filter + 400 on invalid SHA/timestamp
    app_ref = create_app()
    diff_c4 = app_ref.service.diff({"from": "dedc017", "to": "5f83ad1"})
    _assert_openapi_response(spec, "GET", "/diff", 200, diff_c4)
    assert diff_c4["added"] or diff_c4["removed"]
    diff_c4_scoped = app_ref.service.diff(
        {"from": "dedc017", "to": "5f83ad1", "scope": "postgres://astronomy-db/astronomy_db.accounting."}
    )
    assert all(
        e["from"].startswith("postgres://astronomy-db/astronomy_db.accounting.")
        or e["to"].startswith("postgres://astronomy-db/astronomy_db.accounting.")
        for e in diff_c4_scoped["added"]
    )

    s_400, h_400, b_400 = _asgi_request(
        app_ref, "GET", "/diff", query_string="from=not-a-sha-or-ts&to=2026-11-27T12:00:00Z"
    )
    assert s_400 == 400
    assert h_400["content-type"].startswith(PROBLEM_CONTENT_TYPE)
    _assert_openapi_response(spec, "GET", "/diff", 400, json.loads(b_400.decode("utf-8")))


def test_wp51_explain_traces_25_golden_edges_via_live_archive_xc2_as_of_and_404(tmp_path: Path) -> None:
    spec = _load_openapi_spec()
    gg = json.loads((FIXTURES_OTEL / "golden-graph.json").read_text(encoding="utf-8"))
    weights = parameters()["evidence"]["weights"]

    archive = EventArchive(tmp_path / "archive")
    pipeline = RuntimePipeline(archive)

    sampled_keys: list[tuple[str, str, dict[str, Any]]] = []
    # Mix service_edges and field_edges from golden-graph.json (>= 25 distinct edges)
    for idx, se in enumerate(gg["service_edges"][:12]):
        t_iso = f"2026-11-27T12:00:{idx:02d}Z"
        raw_ref = f"otel://capture-2026-11-27/svc-edge-{idx}"
        from_ns, from_name = se["from"].split("://", 1)[0] + "://" + se["from"].split("://", 1)[1].split("/", 1)[0], se["from"].split("://", 1)[1].split("/", 1)[1]
        to_ns, to_name = se["to"].split("://", 1)[0] + "://" + se["to"].split("://", 1)[1].split("/", 1)[0], se["to"].split("://", 1)[1].split("/", 1)[1]
        loc = {
            "path": se["evidence"]["path"],
            "line": int(se["evidence"]["line"]),
            "text": se["evidence"]["text"],
        }
        ev = prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": t_iso,
                "producer": "lineage-collectors/service-edges@0.2.0",
                "edge": {
                    "type": se.get("type", "CALLS"),
                    "from": {"namespace": from_ns, "name": from_name},
                    "to": {"namespace": to_ns, "name": to_name},
                },
                "evidence": {
                    "source": "otel_span",
                    "runtime": True,
                    "observedAt": t_iso,
                    "rawRef": raw_ref,
                    "replaces": "none",
                    "location": loc,
                },
            }
        )
        pipeline.process(ev, recorded_at=t_iso)
        sampled_keys.append((f"{normalize_urn(se['from'])} | {se.get('type', 'CALLS')} | {normalize_urn(se['to'])}", raw_ref, loc))

    for idx, fe in enumerate(gg["field_edges"][:15]):
        t_iso = f"2026-11-27T12:01:{idx:02d}Z"
        raw_ref = f"ol://capture-2026-11-27/field-edge-{idx}"
        f_base, f_col = fe["from"].split("#", 1)
        t_base, t_col = fe["to"].split("#", 1)
        f_scheme_host, f_name = f_base.split("://", 1)[0] + "://" + f_base.split("://", 1)[1].split("/", 1)[0], f_base.split("://", 1)[1].split("/", 1)[1]
        t_scheme_host, t_name = t_base.split("://", 1)[0] + "://" + t_base.split("://", 1)[1].split("/", 1)[0], t_base.split("://", 1)[1].split("/", 1)[1]
        loc = {
            "path": fe["evidence"]["path"],
            "line": int(fe["evidence"]["line"]),
            "text": fe["evidence"]["text"],
        }
        ev = prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": t_iso,
                "producer": "lineage-extractors/go-assembly@0.3.1",
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": f_scheme_host, "name": f_name},
                    "to": {"namespace": t_scheme_host, "name": t_name},
                    "elements": [
                        {
                            "from": f_col,
                            "to": t_col,
                            "class": fe["class"],
                            "subtype": fe["subtype"],
                        }
                    ],
                },
                "evidence": {
                    "source": "openlineage",
                    "runtime": True,
                    "observedAt": t_iso,
                    "rawRef": raw_ref,
                    "replaces": "none",
                    "location": loc,
                },
            }
        )
        pipeline.process(ev, recorded_at=t_iso)
        sampled_keys.append((f"{normalize_urn(fe['from'])} | DERIVES | {normalize_urn(fe['to'])}", raw_ref, loc))

    assert len(sampled_keys) >= 25

    # Add a second version to the first edge at t2 to verify as_of filtering
    first_key, first_ref, _ = sampled_keys[0]
    first_se = gg["service_edges"][0]
    f_ns, f_name = first_se["from"].split("://", 1)[0] + "://" + first_se["from"].split("://", 1)[1].split("/", 1)[0], first_se["from"].split("://", 1)[1].split("/", 1)[1]
    t_ns, t_name = first_se["to"].split("://", 1)[0] + "://" + first_se["to"].split("://", 1)[1].split("/", 1)[0], first_se["to"].split("://", 1)[1].split("/", 1)[1]
    ev_v2 = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T13:00:00Z",
            "producer": "lineage-collectors/service-edges@0.2.1",
            "edge": {
                "type": first_se.get("type", "CALLS"),
                "from": {"namespace": f_ns, "name": f_name},
                "to": {"namespace": t_ns, "name": t_name},
            },
            "evidence": {
                "source": "gateway_log",
                "runtime": True,
                "observedAt": "2026-11-27T13:00:00Z",
                "rawRef": "gw://capture-2026-11-27/svc-edge-0-v2",
                "replaces": "none",
            },
        }
    )
    pipeline.process(ev_v2, recorded_at="2026-11-27T13:00:00Z")

    app = create_app(pipeline=pipeline, use_reference_slice_fallback=False)

    # Verify all >= 25 edges trace directly through EventArchive.resolve(rawRef)
    for edge_key, expected_ref, expected_loc in sampled_keys:
        explanation = app.service.explain(
            {"edge": edge_key},
            headers={"Authorization": "Bearer role:personal-data"},
        )
        _assert_openapi_response(spec, "GET", "/explain", 200, explanation)
        assert explanation["evidence"]
        refs = {rec["rawRef"] for rec in explanation["evidence"]}
        assert expected_ref in refs
        for rec in explanation["evidence"]:
            assert archive.resolve(rec["rawRef"]), f"rawRef {rec['rawRef']} missing from EventArchive"
            assert SEMVER_PRODUCER_RE.match(rec["producer"])
            assert rec["weight"] == pytest.approx(weights[rec["source"]])
            if rec["rawRef"] == expected_ref:
                assert rec["location"] == expected_loc

    # as_of=12:30:00Z excludes the 13:00:00Z gateway_log version
    exp_as_of = app.service.explain({"edge": first_key, "as_of": "2026-11-27T12:30:00Z"})
    _assert_openapi_response(spec, "GET", "/explain", 200, exp_as_of)
    assert all(rec["rawRef"] == first_ref for rec in exp_as_of["evidence"])

    # 404 on unknown edge
    s_404, h_404, b_404 = _asgi_request(
        app,
        "GET",
        "/explain",
        query_string="edge=svc%3A%2F%2Fotel-demo%2Funknown%20%7C%20CALLS%20%7C%20svc%3A%2F%2Fotel-demo%2Fmissing",
    )
    assert s_404 == 404
    assert h_404["content-type"].startswith(PROBLEM_CONTENT_TYPE)
    _assert_openapi_response(spec, "GET", "/explain", 404, json.loads(b_404.decode("utf-8")))
    archive.close()


def test_wp51_jwt_sso_bearer_rbac_xc5_and_xc1_no_sample_leak(tmp_path: Path) -> None:
    spec = _load_openapi_spec()
    secret = "test-hmac-secret-key"
    archive = EventArchive(tmp_path / "archive")
    pipeline = RuntimePipeline(archive)
    t0 = "2026-11-27T12:00:00Z"

    # Personal edge touching kafka://otel-demo/orders#shipping_address.zip_code (personal=True in Catalog)
    personal_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t0,
            "producer": "lineage-extractors/ef-core-orm@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                "elements": [
                    {
                        "from": "shipping_address.zip_code",
                        "to": "zip_code",
                        "class": "DIRECT",
                        "subtype": "IDENTITY",
                    }
                ],
            },
            "evidence": {
                "source": "openlineage",
                "runtime": True,
                "observedAt": t0,
                "rawRef": "git://dedc017/src/accounting/Consumer.cs#L126",
                "replaces": "none",
                "location": {
                    "path": "src/accounting/Consumer.cs",
                    "line": 126,
                    "text": "entity.ZipCode = msg.ShippingAddress.ZipCode; // sensitive PII",
                },
            },
        }
    )
    pipeline.process(personal_ev, recorded_at=t0)
    edge_key = (
        "kafka://otel-demo/orders#shipping_address.zip_code | DERIVES | "
        "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"
    )

    # App with require_auth=False and jwt_secret, plus dev app (jwt_secret=None, require_auth=False)
    app_open = create_app(pipeline=pipeline, jwt_secret=secret, require_auth=False)
    app_dev = create_app(pipeline=pipeline, jwt_secret=None, require_auth=False)

    now = time.time()
    jwt_viewer = encode_hs256_jwt({"sub": "u-view", "roles": ["viewer"], "exp": now + 300}, secret)
    jwt_pii = encode_hs256_jwt({"sub": "u-pii", "roles": ["personal-data"], "exp": now + 300}, secret)
    jwt_expired = encode_hs256_jwt({"sub": "u-exp", "roles": ["personal-data"], "exp": now - 10}, secret)
    jwt_future = encode_hs256_jwt({"sub": "u-nbf", "roles": ["personal-data"], "nbf": now + 600, "exp": now + 900}, secret)
    jwt_wrong_sig = encode_hs256_jwt({"sub": "u-bad", "roles": ["personal-data"], "exp": now + 300}, "wrong-secret")
    # alg: none JWT must be rejected
    import base64

    hdr_none = base64.urlsafe_b64encode(b'{"alg":"none","typ":"JWT"}').rstrip(b"=").decode("ascii")
    pay_none = base64.urlsafe_b64encode(b'{"sub":"attacker","roles":["personal-data"]}').rstrip(b"=").decode("ascii")
    jwt_alg_none = f"{hdr_none}.{pay_none}."

    # 1. Anonymous (require_auth=False) -> 200 redacted, Ref.personal=True preserved, no sampleValue
    imp_anon = app_open.service.impact(
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        headers=None,
    )
    _assert_openapi_response(spec, "GET", "/impact", 200, imp_anon)
    assert any(d["target"].get("personal") is True for d in imp_anon["downstream"])
    assert "sampleValue" not in json.dumps(imp_anon)
    assert "samples" not in json.dumps(imp_anon)

    exp_anon = app_open.service.explain({"edge": edge_key}, headers=None)
    assert exp_anon["evidence"][0]["location"]["text"] == "[REDACTED]"

    # 2. Viewer JWT (on app_open) & "Bearer role:viewer" (on dev app jwt_secret=None) -> location.text redacted
    for target_app, hdr in (
        (app_open, {"Authorization": f"Bearer {jwt_viewer}"}),
        (app_dev, {"Authorization": "Bearer role:viewer"}),
    ):
        exp_v = target_app.service.explain({"edge": edge_key}, headers=hdr)
        _assert_openapi_response(spec, "GET", "/explain", 200, exp_v)
        assert exp_v["evidence"][0]["location"]["text"] == "[REDACTED]"
        assert "sampleValue" not in json.dumps(exp_v)

    # 3. Privileged personal-data JWT (on app_open) & "Bearer role:personal-data" (on dev app jwt_secret=None) -> visible
    for target_app, hdr in (
        (app_open, {"Authorization": f"Bearer {jwt_pii}"}),
        (app_dev, {"Authorization": "Bearer role:personal-data"}),
    ):
        exp_p = target_app.service.explain({"edge": edge_key}, headers=hdr)
        _assert_openapi_response(spec, "GET", "/explain", 200, exp_p)
        assert "ZipCode = msg.ShippingAddress.ZipCode" in exp_p["evidence"][0]["location"]["text"]

    # 4. require_auth=True rejects anonymous with 401; bad/expired/nbf/alg-none JWTs always return 401
    app_strict = create_app(pipeline=pipeline, jwt_secret=secret, require_auth=True)
    s_unauth, h_unauth, _ = _asgi_request(
        app_strict,
        "GET",
        "/impact",
        query_string="urn=kafka%3A%2F%2Fotel-demo%2Forders%23shipping_address.zip_code",
    )
    assert s_unauth == 401
    assert h_unauth["content-type"].startswith(PROBLEM_CONTENT_TYPE)

    for bad_token in (jwt_expired, jwt_future, jwt_wrong_sig, jwt_alg_none, "not.a.jwt"):
        s_bad, h_bad, _ = _asgi_request(
            app_open,
            "GET",
            "/impact",
            query_string="urn=kafka%3A%2F%2Fotel-demo%2Forders%23shipping_address.zip_code",
            headers={"Authorization": f"Bearer {bad_token}"},
        )
        assert s_bad == 401
        assert h_bad["content-type"].startswith(PROBLEM_CONTENT_TYPE)

    # Forged JWTs must be rejected with 401 when jwt_secret is None, and Bearer role:* rejected when jwt_secret is set
    s_forged, _, _ = _asgi_request(
        app_dev,
        "GET",
        "/explain",
        query_string=f"edge={edge_key.replace(' ', '%20').replace('#', '%23').replace('|', '%7C').replace(':', '%3A').replace('/', '%2F')}",
        headers={"Authorization": f"Bearer {jwt_pii}"},
    )
    assert s_forged == 401
    for restricted_app in (app_open, app_strict):
        s_role, _, _ = _asgi_request(
            restricted_app,
            "GET",
            "/explain",
            query_string=f"edge={edge_key.replace(' ', '%20').replace('#', '%23').replace('|', '%7C').replace(':', '%3A').replace('/', '%2F')}",
            headers={"Authorization": "Bearer role:personal-data"},
        )
        assert s_role == 401

    # 5. XC-1: sampleValue / samples stripped from any response payload via redact_response
    from lineage.services.api.auth import AuthContext, redact_response

    tainted = {
        "edge": {"from": "a#b", "to": "c#d", "type": "DERIVES", "state": "confirmed", "confidence": 0.9},
        "versions": [],
        "evidence": [{"source": "openlineage", "weight": 0.95, "observedAt": t0, "rawRef": "x", "producer": "p@0.1.0", "sampleValue": "4111-secret", "samples": ["s1"]}],
    }
    cleaned = redact_response("explain", tainted, AuthContext("u", frozenset({"personal-data"}), True), Catalog())
    assert "sampleValue" not in json.dumps(cleaned)
    assert "samples" not in json.dumps(cleaned)
    archive.close()


def test_wp51_mcp_agent_tool_server_ia9_asgi_and_live_stdio_subprocess() -> None:
    spec = _load_openapi_spec()
    tools = list_tools()
    assert len(tools) == len(MCP_TOOLS) == 4
    expected_ops = {
        op["operationId"]
        for path_item in spec["paths"].values()
        for op in path_item.values()
        if isinstance(op, dict) and "operationId" in op
    }
    assert {t["name"] for t in tools} == expected_ops == {"impact", "upstream", "diff", "explain"}

    # Verify inputSchema required parameters match openapi.yaml parameters
    by_name = {t["name"]: t for t in tools}
    assert set(by_name["impact"]["inputSchema"]["required"]) == {"urn"}
    assert set(by_name["upstream"]["inputSchema"]["required"]) == {"urn", "window_from", "window_to"}
    assert set(by_name["diff"]["inputSchema"]["required"]) == {"from", "to"}
    assert set(by_name["explain"]["inputSchema"]["required"]) == {"edge"}

    # 1. Direct ASGI POST /mcp JSON-RPC 2.0 round-trip + RBAC + error handling
    app = create_app()
    s_init, _, b_init = _asgi_request(
        app,
        "POST",
        "/mcp",
        body=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}).encode("utf-8"),
    )
    assert s_init == 200
    assert json.loads(b_init.decode("utf-8"))["result"]["protocolVersion"] == MCPServer.PROTOCOL_VERSION

    s_notif, _, _ = _asgi_request(
        app,
        "POST",
        "/mcp",
        body=json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}).encode("utf-8"),
    )
    assert s_notif == 204

    s_list, _, b_list = _asgi_request(
        app,
        "POST",
        "/mcp",
        body=json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).encode("utf-8"),
    )
    assert s_list == 200
    assert {t["name"] for t in json.loads(b_list.decode("utf-8"))["result"]["tools"]} == expected_ops

    # Valid tool call with RBAC header
    s_call, _, b_call = _asgi_request(
        app,
        "POST",
        "/mcp",
        headers={"Authorization": "Bearer role:viewer"},
        body=json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "impact",
                    "arguments": {"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
                },
            }
        ).encode("utf-8"),
    )
    assert s_call == 200
    call_res = json.loads(b_call.decode("utf-8"))["result"]
    assert call_res["isError"] is False
    _assert_openapi_response(spec, "GET", "/impact", 200, call_res["structuredContent"])

    # Error cases -> isError: true (400 invalid args, 404 unknown edge, 503 backend down, unknown tool)
    err_400 = call_tool("upstream", {"urn": "svc://otel-demo/checkout", "window_from": "2026-11-27T14:30:00Z", "window_to": "2026-11-27T14:20:00Z"})
    assert err_400["isError"] is True
    assert err_400["structuredContent"]["status"] == 400

    err_404 = call_tool("explain", {"edge": "svc://otel-demo/nonexistent | CALLS | svc://otel-demo/ghost"})
    assert err_404["isError"] is True
    assert err_404["structuredContent"]["status"] == 404

    class _DownStore:
        def verify_connectivity(self) -> None:
            raise ConnectionError("backend offline")

    down_app = create_app(graph_store=_DownStore())
    err_503 = call_tool(
        "impact",
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        service=down_app.service,
    )
    assert err_503["isError"] is True
    assert err_503["structuredContent"]["status"] == 503

    err_unknown = call_tool("nonexistent_tool", {})
    assert err_unknown["isError"] is True

    # RBAC parity via MCP _meta.headers & schema validation 400 status
    err_schema = call_tool("impact", {"urn": "bad_urn"})
    assert err_schema["isError"] is True
    assert err_schema["structuredContent"]["status"] == 400

    mcp_secret = "mcp-hmac-secret"
    strict_app = create_app(jwt_secret=mcp_secret, require_auth=True)
    err_unauth = call_tool(
        "impact",
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        service=strict_app.service,
    )
    assert err_unauth["isError"] is True
    assert err_unauth["structuredContent"]["status"] == 401
    err_role_strict = call_tool(
        "impact",
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        headers={"Authorization": "Bearer role:viewer"},
        service=strict_app.service,
    )
    assert err_role_strict["isError"] is True
    assert err_role_strict["structuredContent"]["status"] == 401

    mcp_jwt = encode_hs256_jwt({"sub": "mcp-user", "roles": ["viewer"], "exp": time.time() + 300}, mcp_secret)
    ok_auth = call_tool(
        "impact",
        {"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        headers={"Authorization": f"Bearer {mcp_jwt}"},
        service=strict_app.service,
    )
    assert ok_auth["isError"] is False

    # 2. Live `lineage-api --mcp` stdio subprocess JSON-RPC 2.0 round-trip
    cli_bin = Path(sys.executable).parent / "lineage-api"
    cmd = [str(cli_bin), "--mcp"] if cli_bin.exists() else [sys.executable, "-m", "lineage.services.api.cli", "--mcp"]
    rpc_lines = [
        json.dumps({"jsonrpc": "2.0", "id": 10, "method": "initialize", "params": {}}),
        json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        json.dumps({"jsonrpc": "2.0", "id": 11, "method": "tools/list"}),
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "diff",
                    "arguments": {"from": "dedc017", "to": "5f83ad1"},
                },
            }
        ),
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {
                    "name": "explain",
                    "arguments": {"edge": "svc://otel-demo/nonexistent | CALLS | svc://otel-demo/ghost"},
                },
            }
        ),
    ]
    proc = subprocess.run(
        cmd,
        input="\n".join(rpc_lines) + "\n",
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc.returncode == 0, proc.stderr
    responses = [json.loads(line) for line in proc.stdout.strip().splitlines() if line.strip()]
    by_id = {r["id"]: r for r in responses}
    assert set(by_id) == {10, 11, 12, 13}
    assert by_id[10]["result"]["serverInfo"]["name"] == "lineage-api-mcp"
    assert {t["name"] for t in by_id[11]["result"]["tools"]} == expected_ops
    assert by_id[12]["result"]["isError"] is False
    _assert_openapi_response(spec, "GET", "/diff", 200, by_id[12]["result"]["structuredContent"])
    assert by_id[13]["result"]["isError"] is True
    assert by_id[13]["result"]["structuredContent"]["status"] == 404


# ===========================================================================
# Iteration 2 Regression Tests (WP-50 & WP-51)
# ===========================================================================


def test_wp50_closed_event_omitting_masking_and_incremental_multi_subtype_close() -> None:
    # 1. Closing a masking=True edge with a closed EDGE_CHANGE that omits optional masking
    ev_open_mask = _make_edge_change(
        recorded_at="2026-11-27T12:00:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        masking=True,
        change="opened",
        state="confirmed",
        valid_from="2026-11-27T12:00:00Z",
    )
    ev_close_nomask = _make_edge_change(
        recorded_at="2026-11-27T12:10:00Z",
        dep_class="DIRECT",
        subtype="TRANSFORMATION",
        masking=False,
        change="closed",
        state="retired",
        valid_from="2026-11-27T12:00:00Z",
        valid_to="2026-11-27T12:10:00Z",
    )
    # Explicitly omit "masking" from ev_close_nomask["edge"]
    ev_close_nomask["edge"].pop("masking", None)

    h_closed = project_to_snowflake_horizon([ev_open_mask, ev_close_nomask])
    u_closed = project_to_unity_catalog([ev_open_mask, ev_close_nomask])
    assert h_closed["edgeCount"] == 0
    assert h_closed["closedEdgeKeys"] == [ev_open_mask["edgeKey"]]
    assert u_closed["relationshipCount"] == 0

    # Incremental close against already-populated twins omitting masking
    h_mask_twin = HorizonOpenLineageTwin()
    u_mask_twin = UnityCatalogOpenLineageTwin()
    project_to_snowflake_horizon([ev_open_mask], twin=h_mask_twin)
    project_to_unity_catalog([ev_open_mask], twin=u_mask_twin)
    assert h_mask_twin.edge_count == 1
    assert u_mask_twin.relationship_count == 1

    h_inc_close = project_to_snowflake_horizon([ev_close_nomask], twin=h_mask_twin)
    u_inc_close = project_to_unity_catalog([ev_close_nomask], twin=u_mask_twin)
    assert h_inc_close["edgeCount"] == 0
    assert h_mask_twin.edge_count == 0
    assert u_inc_close["metastoreRelationshipCount"] == 0
    assert u_mask_twin.relationship_count == 0

    # 2. Incremental close of INDIRECT/JOIN preserves sibling INDIRECT/FILTER sharing the same edgeKey
    shared_from = "postgres://astronomy-db/astronomy_db.accounting.shipping#flag_col"
    shared_to = "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping"
    ev_open_join = _make_edge_change(
        recorded_at="2026-11-27T12:00:00Z",
        from_urn=shared_from,
        to_urn=shared_to,
        dep_class="INDIRECT",
        subtype="JOIN",
        change="opened",
        state="confirmed",
    )
    ev_open_filter = _make_edge_change(
        recorded_at="2026-11-27T12:00:01Z",
        from_urn=shared_from,
        to_urn=shared_to,
        dep_class="INDIRECT",
        subtype="FILTER",
        change="opened",
        state="confirmed",
    )
    ev_close_join = _make_edge_change(
        recorded_at="2026-11-27T12:15:00Z",
        from_urn=shared_from,
        to_urn=shared_to,
        dep_class="INDIRECT",
        subtype="JOIN",
        change="closed",
        state="retired",
        valid_to="2026-11-27T12:15:00Z",
    )

    h_twin = HorizonOpenLineageTwin()
    u_twin = UnityCatalogOpenLineageTwin()
    project_to_snowflake_horizon([ev_open_join, ev_open_filter], twin=h_twin)
    project_to_unity_catalog([ev_open_join, ev_open_filter], twin=u_twin)
    assert h_twin.edge_count == 2
    assert u_twin.relationship_count == 2

    project_to_snowflake_horizon([ev_close_join], twin=h_twin)
    project_to_unity_catalog([ev_close_join], twin=u_twin)
    assert h_twin.edge_count == 1
    remaining_h = h_twin.edge_tuples()
    assert len(remaining_h) == 1 and next(iter(remaining_h))[7] == "FILTER"
    assert u_twin.relationship_count == 1
    assert [r["subtype"] for r in u_twin.relationships] == ["FILTER"]


def test_wp51_auth_hardening_forged_jwt_and_role_token_gating() -> None:
    import base64

    spec = _load_openapi_spec()
    forged_jwt = encode_hs256_jwt(
        {"sub": "attacker", "roles": ["personal-data", "admin"], "exp": time.time() + 300},
        "attacker-known-secret",
    )
    hdr_b64 = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').rstrip(b"=").decode("ascii")
    pay_b64 = base64.urlsafe_b64encode(b'{"sub":"attacker","roles":["personal-data"]}').rstrip(b"=").decode("ascii")
    dummy_sig_jwt = f"{hdr_b64}.{pay_b64}.ZmFrZS1zaWduYXR1cmU"

    # 1. jwt_secret=None MUST reject any JWT (forged/unverified) with 401
    app_no_secret = create_app(jwt_secret=None, require_auth=False)
    edge_qs = (
        "edge=kafka%3A%2F%2Fotel-demo%2Forders%23shipping_address.zip_code"
        "%20%7C%20DERIVES%20%7C%20postgres%3A%2F%2Fastronomy-db%2Fastronomy_db.accounting.shipping%23zip_code"
    )
    for bad_jwt in (forged_jwt, dummy_sig_jwt):
        s, h, b = _asgi_request(
            app_no_secret,
            "GET",
            "/explain",
            query_string=edge_qs,
            headers={"Authorization": f"Bearer {bad_jwt}"},
        )
        assert s == 401
        assert h["content-type"].startswith(PROBLEM_CONTENT_TYPE)
        assert "title" in json.loads(b.decode("utf-8"))

    # Dev mode (jwt_secret=None, require_auth=False) still allows Bearer role:<r>
    s_dev, _, b_dev = _asgi_request(
        app_no_secret,
        "GET",
        "/explain",
        query_string=edge_qs,
        headers={"Authorization": "Bearer role:personal-data"},
    )
    assert s_dev == 200
    _assert_openapi_response(spec, "GET", "/explain", 200, json.loads(b_dev.decode("utf-8")))

    # 2. Bearer role:personal-data MUST return 401 when jwt_secret is set (both require_auth=False and True)
    #    and when require_auth=True (even if jwt_secret is None)
    for app_case in (
        create_app(jwt_secret="prod-secret", require_auth=False),
        create_app(jwt_secret="prod-secret", require_auth=True),
        create_app(jwt_secret=None, require_auth=True),
    ):
        s_role, h_role, _ = _asgi_request(
            app_case,
            "GET",
            "/explain",
            query_string=edge_qs,
            headers={"Authorization": "Bearer role:personal-data"},
        )
        assert s_role == 401
        assert h_role["content-type"].startswith(PROBLEM_CONTENT_TYPE)


def test_wp51_live_diff_commit_sha_and_header_context_preserves_stores(tmp_path: Path) -> None:
    from lineage.diff import LineageDiff

    spec = _load_openapi_spec()
    archive = EventArchive(tmp_path / "archive")
    snapshots_root = tmp_path / "snapshots"
    route = {"repository": "otel-demo", "stage": "merged", "pr": None}
    pipeline = RuntimePipeline(archive, snapshot_root=snapshots_root, route=route)
    publisher = SnapshotPublisher(snapshots_root)

    unit_urn = "unit://git/otel-demo/src/checkout"
    t1 = "2026-11-27T11:00:00Z"
    t2 = "2026-11-27T12:00:00Z"
    sha1 = "a" * 40
    sha2 = "b" * 40

    ev1 = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t1,
            "producer": "lineage-extractors/go-assembly@0.1.0",
            "unit": {"urn": unit_urn, "contentHash": "sha256:" + ("1" * 64), "commit": sha1},
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
                "to": {"namespace": "kafka://otel-demo", "name": "orders"},
                "elements": [{"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY"}],
            },
            "evidence": {
                "source": "ci_static",
                "runtime": False,
                "observedAt": t1,
                "replaces": "unit",
                "rawRef": f"git://{sha1}/main.go#L10",
            },
        }
    )
    gen1 = publisher.coordinator.reserve(route, unit_urn, "lineage-extractors/go-assembly@0.1.0", "req-sha-1")
    m1 = publisher.publish(
        UnitSnapshot.build(unit_urn, "lineage-extractors/go-assembly@0.1.0", gen1, t1, t1, [ev1]),
        route,
        "req-sha-1",
    )
    pipeline.process_snapshot(m1, recorded_at=t1)

    ev2 = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": t2,
            "producer": "lineage-extractors/go-assembly@0.1.0",
            "unit": {"urn": unit_urn, "contentHash": "sha256:" + ("2" * 64), "commit": sha2},
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
                "to": {"namespace": "kafka://otel-demo", "name": "orders"},
                "elements": [
                    {"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY"},
                    {"from": "customer_id", "to": "customer_id", "class": "DIRECT", "subtype": "IDENTITY"},
                ],
            },
            "evidence": {
                "source": "ci_static",
                "runtime": False,
                "observedAt": t2,
                "replaces": "unit",
                "rawRef": f"git://{sha2}/main.go#L12",
            },
        }
    )
    gen2 = publisher.coordinator.reserve(route, unit_urn, "lineage-extractors/go-assembly@0.1.0", "req-sha-2")
    m2 = publisher.publish(
        UnitSnapshot.build(unit_urn, "lineage-extractors/go-assembly@0.1.0", gen2, t2, t2, [ev2]),
        route,
        "req-sha-2",
    )
    pipeline.process_snapshot(m2, recorded_at=t2)

    # 1. Auto-discovered commit SHAs from snapshot_root / archive resolve /diff
    app_auto = create_app(pipeline=pipeline)
    diff_auto = app_auto.service.diff({"from": sha1, "to": sha2})
    _assert_openapi_response(spec, "GET", "/diff", 200, diff_auto)
    assert any("customer_id" in e["to"] for e in diff_auto["added"])

    # Short 7-char prefix SHA also resolves
    diff_short = app_auto.service.diff({"from": sha1[:7], "to": sha2[:7]})
    _assert_openapi_response(spec, "GET", "/diff", 200, diff_short)
    assert any("customer_id" in e["to"] for e in diff_short["added"])

    # 2. Explicit commits mapping and LineageDiff also resolve /diff on a live graph
    ldiff = LineageDiff(pipeline.engine.graph)
    ldiff.register_commit("1111111", t1)
    ldiff.register_commit("2222222", t2)
    app_ldiff = create_app(pipeline=pipeline, lineagediff=ldiff)
    diff_ld = app_ldiff.service.diff({"from": "1111111", "to": "2222222"})
    _assert_openapi_response(spec, "GET", "/diff", 200, diff_ld)
    assert any("customer_id" in e["to"] for e in diff_ld["added"])

    app_commits = create_app(pipeline=pipeline, commits={"aaaaaaa": t1, "bbbbbbb": t2})
    diff_cm = app_commits.service.diff({"from": "aaaaaaa", "to": "bbbbbbb"})
    _assert_openapi_response(spec, "GET", "/diff", 200, diff_cm)
    assert any("customer_id" in e["to"] for e in diff_cm["added"])

    # 3. X-Lineage-State-Dir header must preserve graph_store 503 checks and live pipeline/commits
    class _BrokenStore:
        def verify_connectivity(self) -> None:
            raise ConnectionError("Neo4j unreachable")

    down_app = create_app(pipeline=pipeline, graph_store=_BrokenStore())
    s_503, _, _ = _asgi_request(
        down_app,
        "GET",
        "/impact",
        query_string="urn=kafka%3A%2F%2Fotel-demo%2Forders%23order_id",
        headers={"X-Lineage-State-Dir": str(tmp_path / "overlay")},
    )
    assert s_503 == 503

    # 4. allow_header_context defaults to False when require_auth=True
    strict_app = create_app(jwt_secret="s", require_auth=True)
    assert strict_app.allow_header_context is False
    archive.close()


def test_wp51_explain_as_of_valid_time_no_fallback_leak_and_live_blast_radius(tmp_path: Path) -> None:
    spec = _load_openapi_spec()
    archive = EventArchive(tmp_path / "archive")
    pipeline = RuntimePipeline(archive)

    # Late-arriving edge: validFrom=11:00Z, recordedAt=13:00Z
    ev_late = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T11:00:00Z",
            "producer": "lineage-collectors/service-edges@0.2.0",
            "edge": {
                "type": "CALLS",
                "from": {"namespace": "svc://otel-demo", "name": "checkout"},
                "to": {"namespace": "svc://otel-demo", "name": "payment"},
            },
            "evidence": {
                "source": "otel_span",
                "runtime": True,
                "observedAt": "2026-11-27T11:00:00Z",
                "rawRef": "otel://late-arrival/checkout-payment",
                "replaces": "none",
            },
        }
    )
    pipeline.process(ev_late, recorded_at="2026-11-27T13:00:00Z")

    # Also add a golden edge (validFrom=12:00Z) so we can verify as_of=2020-01-01 doesn't leak reference slice
    ev_golden = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T12:00:00Z",
            "producer": "lineage-extractors/dbt-sql@0.1.0",
            "edge": {
                "type": "DERIVES",
                "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                "elements": [{"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY"}],
            },
            "evidence": {
                "source": "openlineage",
                "runtime": True,
                "observedAt": "2026-11-27T12:00:00Z",
                "rawRef": "ol://live/orders-shipping",
                "replaces": "none",
            },
        }
    )
    pipeline.process(ev_golden, recorded_at="2026-11-27T12:00:00Z")

    app_live = create_app(pipeline=pipeline, use_reference_slice_fallback=True)

    # 1. Live-populated /explain with as_of=2020-01-01T00:00:00Z MUST return 404 (never leak reference slice)
    golden_edge = "api://otel-demo/checkout/PlaceOrder/request#address.zip_code | DERIVES | kafka://otel-demo/orders#shipping_address.zip_code"
    s_404_ref, _, _ = _asgi_request(
        app_live,
        "GET",
        "/explain",
        query_string=f"edge={golden_edge.replace(' ', '%20').replace('#', '%23').replace('|', '%7C').replace(':', '%3A').replace('/', '%2F')}&as_of=2020-01-01T00%3A00%3A00Z",
    )
    assert s_404_ref == 404

    s_404_live, _, _ = _asgi_request(
        app_live,
        "GET",
        "/explain",
        query_string="edge=svc%3A%2F%2Fotel-demo%2Fcheckout%20%7C%20CALLS%20%7C%20svc%3A%2F%2Fotel-demo%2Fpayment&as_of=2020-01-01T00%3A00%3A00Z",
    )
    assert s_404_live == 404

    # 2. Late-arriving edge (validFrom=11:00Z, recordedAt=13:00Z) queried at as_of=12:00Z MUST return 200
    exp_late = app_live.service.explain(
        {
            "edge": "svc://otel-demo/checkout | CALLS | svc://otel-demo/payment",
            "as_of": "2026-11-27T12:00:00Z",
        }
    )
    _assert_openapi_response(spec, "GET", "/explain", 200, exp_late)
    assert exp_late["versions"][0]["validFrom"].startswith("2026-11-27T11:00:00")
    assert exp_late["versions"][0]["recordedAt"].startswith("2026-11-27T13:00:00")

    # 3. Reference-slice fallback with as_of before baseline also returns 404
    app_ref_only = create_app(use_reference_slice_fallback=True)
    s_ref_404, _, _ = _asgi_request(
        app_ref_only,
        "GET",
        "/explain",
        query_string=f"edge={golden_edge.replace(' ', '%20').replace('#', '%23').replace('|', '%7C').replace(':', '%3A').replace('/', '%2F')}&as_of=2020-01-01T00%3A00%3A00Z",
    )
    assert s_ref_404 == 404

    # 4. Live /upstream with runs + downstream_datasets computes blast_radius
    runs = [
        {
            "run_id": "r1",
            "started": "2026-11-27T12:05:00Z",
            "ended": "2026-11-27T12:06:00Z",
            "outputs": ["postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping"],
        }
    ]
    app_blast = create_app(
        pipeline=pipeline,
        runs=runs,
        downstream_datasets=[
            "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping",
            "postgres://astronomy-db/astronomy_db.analytics_marts.fct_orders",
        ],
    )
    up_res = app_blast.service.upstream(
        {
            "urn": "svc://otel-demo/checkout",
            "window_from": "2026-11-27T11:00:00Z",
            "window_to": "2026-11-27T12:00:00Z",
        }
    )
    _assert_openapi_response(spec, "GET", "/upstream", 200, up_res)
    assert [r["urn"] for r in up_res["blast_radius"]["affected"]] == [
        "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping"
    ]
    assert [r["urn"] for r in up_res["blast_radius"]["not_yet_affected"]] == [
        "postgres://astronomy-db/astronomy_db.analytics_marts.fct_orders"
    ]
    archive.close()


def test_wp51_upstream_reads_direction_bi_exposure_vs_service_reader(tmp_path: Path) -> None:
    """READS to bi:// traces upstream to svc://otel-demo/payment without reversing svc:// -> postgres:// READS."""
    spec = _load_openapi_spec()
    app_ref = create_app()

    bi_up = app_ref.service.upstream(
        {
            "urn": "bi://finance/finance_orders_dashboard",
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:35:00Z",
        }
    )
    _assert_openapi_response(spec, "GET", "/upstream", 200, bi_up)
    assert bi_up["first_failing"] == "svc://otel-demo/payment"
    assert bi_up["path"]
    assert bi_up["candidates"]
    assert bi_up["candidates"][0]["terms"]["lineage"] == 1.0

    prod_up = app_ref.service.upstream(
        {
            "urn": "postgres://astronomy-db/astronomy_db.catalog.products",
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:35:00Z",
        }
    )
    _assert_openapi_response(spec, "GET", "/upstream", 200, prod_up)
    walked_endpoints = {e["from"] for e in prod_up["path"]} | {e["to"] for e in prod_up["path"]}
    assert "svc://otel-demo/product-catalog" not in walked_endpoints

    # Live graph: _collect_live_downstream_datasets follows postgres:// -> bi:// READS downstream
    archive = EventArchive(tmp_path / "archive-reads")
    pipeline = RuntimePipeline(archive)
    t0 = "2026-11-27T14:00:00Z"
    for edge in (
        {
            "type": "WRITES",
            "from": {"namespace": "svc://otel-demo", "name": "accounting"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"},
        },
        {
            "type": "READS",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"},
            "to": {"namespace": "bi://finance", "name": "finance_orders_dashboard"},
        },
        {
            "type": "READS",
            "from": {"namespace": "svc://otel-demo", "name": "product-catalog"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.catalog.products"},
        },
    ):
        pipeline.process(
            prepare_event(
                {
                    "schemaVersion": "2",
                    "eventType": "EVIDENCE",
                    "eventTime": t0,
                    "producer": "lineage-extractors/bi-exposure@0.1.0",
                    "edge": edge,
                    "evidence": {
                        "source": "openlineage",
                        "runtime": True,
                        "observedAt": t0,
                        "rawRef": "ol://live/reads-dir",
                        "replaces": "none",
                    },
                }
            ),
            recorded_at=t0,
        )

    app_live = create_app(pipeline=pipeline, runs=[])
    live_down = app_live.service._collect_live_downstream_datasets(
        pipeline.engine.graph,
        "svc://otel-demo/accounting",
        "2026-11-27T14:00:00Z",
        "2026-11-27T14:30:00Z",
        None,
    )
    assert "bi://finance/finance_orders_dashboard" in live_down
    assert "postgres://astronomy-db/astronomy_db.catalog.products" not in live_down
    archive.close()
