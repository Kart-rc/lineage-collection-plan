"""Tier 5: White-Box Adversarial Tests (XC-1..6, IA-6, IR-1..8, Policy, Parsers)."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import http.client
import json
from pathlib import Path
import socket
import sys
import threading
import time
from typing import Any

import pytest
import sqlglot

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from infra.policy_check import check_infra_policies
from lineage.checks.runner import evaluate_checks
from lineage.collectors.access_history import collect_pg_stat_statements, extract_sql_access
from lineage.collectors.access_history.sql import strip_literals_and_params
from lineage.extractors.model_assisted.egress import (
    EgressPolicyViolation,
    EgressRequest,
    sanitize_schema_for_egress,
    validate_egress_request,
)
from lineage.extractors.model_assisted.verifier import SchemaVerifier
from lineage.projections.base import fold_edge_changes
from lineage.services.api.app import create_app, create_http_server
from lineage.services.api.auth import encode_hs256_jwt, parse_bearer_auth
from lineage.services.api.errors import CONTENT_TYPE as PROBLEM_CONTENT_TYPE, UnauthorizedProblem
from lineage.services.api.mcp import MCPServer
from lineage.services.api.service import QueryAPIService
from lineage.services.gate.contracts import evaluate_gate
from lineage.services.gate.must_not_flow import check_must_not_flow
from lineage.services.pr_bot.bot import evaluate_pr
from lineage.services.rca.ranker import analyze_incident, rank_candidates
from lineage.services.remediate.breaker import CircuitBreaker
from lineage.timeline.store import (
    extract_db_lock_change_event,
    extract_db_lock_change_events,
    extract_db_lock_events_from_capture,
)

pytestmark = [pytest.mark.e2e]

PERSONAL_EDGE = (
    "kafka://otel-demo/orders#shipping_address.zip_code"
    " | DERIVES | "
    "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"
)


def _make_raw_jwt(payload_bytes: bytes, secret: str) -> str:
    def b64(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

    h = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode("utf-8"))
    p = b64(payload_bytes)
    sig = b64(hmac.new(secret.encode("utf-8"), f"{h}.{p}".encode("ascii"), hashlib.sha256).digest())
    return f"{h}.{p}.{sig}"


# ---------------------------------------------------------------------------
# Confirmed Bug Regression Tests
# ---------------------------------------------------------------------------


def test_t5_bug01_mcp_meta_headers_must_not_override_http_authorization():
    app = create_app()
    status, _hdrs, body = app.handle_http(
        method="POST",
        path="/mcp",
        headers={"authorization": "Bearer role:viewer"},
        body=json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "explain",
                    "arguments": {"edge": PERSONAL_EDGE},
                    "_meta": {"headers": {"Authorization": "Bearer role:personal-data"}},
                },
            }
        ).encode("utf-8"),
    )
    assert status == 200
    ev = json.loads(body)["result"]["structuredContent"]["evidence"]
    assert ev
    assert all(rec["location"]["text"] == "[REDACTED]" for rec in ev if "location" in rec)

    # HTTP POST /mcp with NO HTTP Authorization header must also ignore _meta.headers Authorization
    status_no_hdr, _h2, body_no_hdr = app.handle_http(
        method="POST",
        path="/mcp",
        headers={},
        body=json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "explain",
                    "arguments": {"edge": PERSONAL_EDGE},
                    "_meta": {"headers": {"Authorization": "Bearer role:personal-data"}},
                },
            }
        ).encode("utf-8"),
    )
    assert status_no_hdr == 200
    ev_no_hdr = json.loads(body_no_hdr)["result"]["structuredContent"]["evidence"]
    assert ev_no_hdr
    assert all(rec["location"]["text"] == "[REDACTED]" for rec in ev_no_hdr if "location" in rec)


def test_t5_bug01b_mcp_meta_headers_must_not_override_http_jwt():
    secret = "strict-secret-key"
    viewer_jwt = encode_hs256_jwt({"sub": "alice", "roles": ["viewer"], "exp": 9999999999}, secret)
    pd_jwt = encode_hs256_jwt({"sub": "bob", "roles": ["personal-data"], "exp": 9999999999}, secret)
    server = MCPServer(QueryAPIService(jwt_secret=secret, require_auth=True))
    res = server.handle_jsonrpc(
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "explain",
                "arguments": {"edge": PERSONAL_EDGE},
                "_meta": {"headers": {"Authorization": f"Bearer {pd_jwt}"}},
            },
        },
        headers={"authorization": f"Bearer {viewer_jwt}"},
    )
    ev = res["result"]["structuredContent"]["evidence"]
    assert ev
    assert all(rec["location"]["text"] == "[REDACTED]" for rec in ev if "location" in rec)

    # Conflicting duplicate case-insensitive Authorization headers must be rejected
    with pytest.raises(UnauthorizedProblem):
        parse_bearer_auth(
            {"Authorization": "Bearer role:viewer", "authorization": "Bearer role:personal-data"},
            require_auth=False,
        )


@pytest.mark.parametrize(
    "raw_payload",
    [
        b'{"sub":"alice","roles":["personal-data"],"exp":NaN}',
        b'{"sub":"alice","roles":["personal-data"],"nbf":NaN}',
        b'{"sub":"alice","roles":["personal-data"],"exp":Infinity}',
        b'{"sub":"alice","roles":["personal-data"],"nbf":-Infinity}',
    ],
)
def test_t5_bug02_jwt_rejects_non_finite_exp_nbf(raw_payload: bytes):
    secret = "strict-secret-key"
    tok = _make_raw_jwt(raw_payload, secret)
    with pytest.raises(UnauthorizedProblem):
        parse_bearer_auth(
            {"Authorization": f"Bearer {tok}"},
            jwt_secret=secret,
            require_auth=True,
            now=1700000000.0,
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"endpoint_url": "https://bedrock-runtime.us-evil-attacker-1.amazonaws.com/model/x", "source_files": {"a.py": "x=1\n"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"prod.tfvars.json": "a=1"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"terraform.tfstate.backup": "{}"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"prod.sqlite3": "x"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.py": '{"credit_card": 4111222233334444, "cvv": 123}'}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.txt": 'user_email: "alice.secret@example.com"'}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.yaml": "rows: # debug dump\n  - email: alice@example.com"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.py": "x=1\n"}, "schemas": {"s.sql": "CREATE ROLE app LOGIN PASSWORD 'Secret123!';"}},
    ],
)
def test_t5_bug03_egress_blocks_bypass_vectors(kwargs: dict[str, Any]):
    req = EgressRequest(
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        **kwargs,
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug03b_sanitize_schema_redacts_create_role_password():
    cleaned = sanitize_schema_for_egress("schema.sql", "CREATE ROLE app LOGIN PASSWORD 'Secret123!';")
    assert "Secret123!" not in cleaned
    cleaned_alter = sanitize_schema_for_egress("schema.sql", "ALTER USER app IDENTIFIED BY Secret456;")
    assert "Secret456" not in cleaned_alter


def test_t5_bug04_schema_verifier_rejects_mismatched_grpc_service():
    sv = SchemaVerifier(
        {
            "proto/orders.proto": (
                'syntax = "proto3"; package otel; '
                "service OrderService { rpc PlaceOrder(OrderReq) returns (OrderResp); } "
                "message OrderReq { string order_id = 1; } message OrderResp { bool ok = 1; }"
            )
        }
    )
    assert sv.verify_field("api://otel-demo/completely-wrong-service/PlaceOrder/request", "order_id") is False
    assert sv.verify_field("api://otel-demo/order/PlaceOrder/request", "order_id") is True


@pytest.mark.parametrize("bad_val", [float("inf"), float("-inf")])
def test_t5_bug05_checks_runner_handles_infinite_metric_without_crashing(bad_val: float):
    cfg = {"checks": [{"id": "chk-inf", "node": "svc://a", "metric": "traces.span.metrics.calls", "fail_if": "error_share > 0.05"}]}
    res = evaluate_checks(
        cfg,
        [{"node": "svc://a", "metric": "traces.span.metrics.calls", "ts": "2026-11-27T12:04:00Z", "error_share": bad_val}],
        at="2026-11-27T12:05:00Z",
    )
    assert len(res) == 1
    assert res[0]["assertion"]["result"] in ("no_data", "fail")
    json.dumps(res, allow_nan=False)

    res_sum = evaluate_checks(
        cfg,
        {"metrics": {"chk-inf": {"error_share": bad_val}}},
        at="2026-11-27T12:05:00Z",
    )
    assert len(res_sum) == 1
    assert res_sum[0]["assertion"]["result"] == "no_data"
    json.dumps(res_sum, allow_nan=False)

    lag_cfg = {"checks": [{"id": "chk-lag", "node": "kafka://otel-demo/orders", "metric": "kafka.consumer_group.lag_sum", "fail_if": "value > 10"}]}
    res_lag = evaluate_checks(
        lag_cfg,
        [{"metric": "kafka.consumer_group.lag_sum", "ts": "2026-11-27T12:04:00Z", "value": bad_val}],
        at="2026-11-27T12:05:00Z",
    )
    assert len(res_lag) == 1
    assert res_lag[0]["assertion"]["result"] == "no_data"
    json.dumps(res_lag, allow_nan=False)


def test_t5_bug06_timeline_parses_lock_table_with_block_comment_and_multi_table():
    ev_comment = extract_db_lock_change_event(
        {
            "attributes": {
                "db.system": "postgresql",
                "db.statement": "LOCK TABLE catalog.products IN ACCESS EXCLUSIVE MODE /* maintenance */",
            },
            "timestamp": "2026-11-27T12:00:00Z",
        },
        db_namespace="astronomy_db",
    )
    assert ev_comment is not None
    assert ev_comment["change"]["subject"].endswith("catalog.products")

    multi_span = {
        "attributes": {
            "db.system": "postgresql",
            "db.statement": "LOCK TABLE catalog.products, catalog.orders IN ACCESS EXCLUSIVE MODE",
        },
        "timestamp": "2026-11-27T12:00:00Z",
    }
    multi_events = extract_db_lock_change_events(multi_span, db_namespace="astronomy_db")
    subjects = [ev["change"]["subject"] for ev in multi_events]
    assert len(multi_events) == 2
    assert any(s.endswith("catalog.products") for s in subjects)
    assert any(s.endswith("catalog.orders") for s in subjects)

    capture_events = extract_db_lock_events_from_capture(
        export_documents={
            "traces.jsonl": [
                {
                    "resourceSpans": [
                        {
                            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "catalog"}}]},
                            "scopeSpans": [
                                {
                                    "spans": [
                                        {
                                            "traceId": "t1",
                                            "spanId": "s1",
                                            "attributes": [
                                                {"key": "db.system", "value": {"stringValue": "postgresql"}},
                                                {"key": "db.namespace", "value": {"stringValue": "astronomy_db"}},
                                                {
                                                    "key": "db.statement",
                                                    "value": {
                                                        "stringValue": "LOCK TABLE catalog.products, catalog.orders IN ACCESS EXCLUSIVE MODE /* maint */"
                                                    },
                                                },
                                            ],
                                            "startTimeUnixNano": "1795780800000000000",
                                        }
                                    ]
                                }
                            ],
                        }
                    ]
                }
            ]
        }
    )
    cap_subjects = [ev["change"]["subject"] for ev in capture_events]
    assert len(capture_events) == 2
    assert any(s.endswith("catalog.products") for s in cap_subjects)
    assert any(s.endswith("catalog.orders") for s in cap_subjects)


def test_t5_bug07a_rca_ranker_ignores_nan_failing_call_share():
    ranked = rank_candidates(
        first_failing="svc://checkout",
        failure_time="2026-11-27T12:05:00Z",
        path_nodes=["svc://checkout"],
        changes=[
            {"id": "chg-nan", "subject": "svc://checkout", "at": "2026-11-27T12:00:00Z", "failing_call_share": float("nan")},
            {"id": "chg-real", "subject": "svc://checkout", "at": "2026-11-27T12:00:00Z", "failing_call_share": 0.8},
        ],
    )
    by_id = {r["change"]["id"]: r for r in ranked}
    assert by_id["chg-nan"]["terms"]["failing_calls"] == 0.0
    assert ranked[0]["change"]["id"] == "chg-real"


def test_t5_bug07b_rca_analyze_incident_traverses_golden_gated_field_edges():
    inc = analyze_incident(
        incident={"node": "svc://b", "timestamp": "2026-11-27T12:05:00Z"},
        start_urn="svc://b",
        window_from="2026-11-27T11:55:00Z",
        window_to="2026-11-27T12:05:00Z",
        golden_graph={
            "nodes": ["svc://a#flag", "svc://b"],
            "edges": [],
            "gated_field_edges": [
                {"from": "svc://a#flag", "to": "svc://b", "type": "DERIVES", "condition": "ff_on"}
            ],
        },
        timeline=[{"change": {"id": "chg-flag", "subject": "svc://a#flag", "at": "2026-11-27T12:00:00Z", "kind": "flag_flip"}}],
    )
    assert inc["candidates"][0]["terms"]["lineage"] > 0.0


def test_t5_bug08_infra_policy_check_flags_iam_wildcards_and_notaction(tmp_path: Path):
    (tmp_path / "iam.tf").write_text(
        '''
resource "aws_iam_policy" "sneaky" {
  name = "sneaky"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObjec?", "s3:Get*", "iam:*User*", "*:Describe*"]
        Resource = ["arn:aws:s3:::*", "arn:aws:s3:::bucket/?ecret"]
      },
      {
        Effect      = "Allow"
        NotAction   = ["s3:ListBucket"]
        NotResource = ["arn:aws:s3:::safe/*"]
      }
    ]
  })
}
''',
        encoding="utf-8",
    )
    findings = check_infra_policies(tmp_path)
    iam_findings = [f for f in findings if "iam.tf:" in f]
    assert iam_findings
    assert any("wildcard action" in f for f in iam_findings)
    assert any("resource" in f.lower() for f in iam_findings)
    assert any("NotAction" in f for f in iam_findings)
    assert any("NotResource" in f for f in iam_findings)


def test_t5_bug09_access_history_doubly_nested_merge_shadowing():
    sql = """
    MERGE INTO analytics.target t
    USING analytics.source s ON t.id = s.id
    WHEN MATCHED THEN UPDATE SET val = (
        SELECT mid.y FROM (
            SELECT (SELECT s.mid_col FROM analytics.inner_tbl i WHERE i.id = s.id) AS y
            FROM analytics.mid_tbl s
        ) mid
    )
    """
    res = extract_sql_access(sql, dialect="postgres")
    by_table = {a.table: set(a.columns) for a in res.accesses if a.verb == "READS"}
    assert "mid_col" not in by_table.get("analytics.source", set())
    assert "mid_col" in by_table.get("analytics.mid_tbl", set())


def test_t5_bug10_must_not_flow_blocks_case_variant_field():
    res = check_must_not_flow(
        {"edges": [{"from": "kafka://otel-demo/orders#Email", "to": "postgres://analytics/warehouse.events#email", "type": "DERIVES"}]},
        [{"from": "kafka://otel-demo/orders#email", "to": "postgres://analytics/*"}],
    )
    assert res["passed"] is False
    assert res["active_violations"]


@pytest.mark.parametrize(
    "actor",
    [
        "github-actions@example.com",
        "airflow@example.com",
        "pipeline-runner@example.com",
        "Alice (automated)",
    ],
)
def test_t5_bug11_circuit_breaker_rejects_extended_non_human_actors(actor: str):
    cb = CircuitBreaker(
        jobs=[
            {
                "id": "job-1",
                "owner": "team-data",
                "circuit_breaker": {"opt_in": True, "watches": ["postgres://db/public.orders"], "resume": "person"},
            }
        ]
    )
    cb.evaluate(["postgres://db/public.orders"])
    assert "job-1" in cb.paused
    with pytest.raises(PermissionError):
        cb.resume("job-1", actor=actor, is_human=True)


# ---------------------------------------------------------------------------
# Passing Adversarial Regression Tests (Hard-Zero & Edge Stress Coverage)
# ---------------------------------------------------------------------------


def test_t5_reg_sql_strip_literals_dollar_escape_hex_params():
    samples = [
        ("SELECT id FROM users WHERE token = $$SUPER_SECRET_TOKEN_99$$", "SUPER_SECRET_TOKEN_99"),
        ("SELECT id FROM users WHERE email = E'alice.secret@example.com'", "alice.secret@example.com"),
        ("SELECT id FROM users WHERE ssn = COALESCE(@p1, '123-45-6789')", "123-45-6789"),
        ("SELECT id FROM users WHERE key = X'deadbeefcafebabe'", "deadbeefcafebabe"),
        ("INSERT INTO users (email, ssn) VALUES ('alice.secret@example.com', '123-45-6789')", "123-45-6789"),
    ]
    for query, secret in samples:
        ast = sqlglot.parse_one(query, read="postgres")
        stripped = strip_literals_and_params(ast).sql(dialect="postgres")
        assert secret not in stripped


def test_t5_reg_must_not_flow_multihop_and_dataset_prefix():
    res_mh = check_must_not_flow(
        {
            "edges": [
                {"from": "kafka://otel-demo/orders#email", "to": "svc://etl/normalizer", "type": "CONSUMES"},
                {"from": "svc://etl/normalizer", "to": "postgres://analytics/warehouse.events#user_email", "type": "WRITES"},
            ]
        },
        [{"from": "kafka://otel-demo/orders#email", "to": "postgres://analytics/*"}],
    )
    assert res_mh["passed"] is False

    res_ds = check_must_not_flow(
        {"edges": [{"from": "kafka://otel-demo/orders#user.email", "to": "postgres://analytics/warehouse.events#user_email", "type": "DERIVES"}]},
        [{"from": "kafka://otel-demo/orders", "to": "postgres://analytics/warehouse.events"}],
    )
    assert res_ds["passed"] is False


def test_t5_reg_fail_open_pr_bot_malformed_json_and_gate_unavailable():
    def bad_json_client(*_args: Any, **_kwargs: Any) -> Any:
        raise ValueError("malformed JSON from upstream API")

    pr_res = evaluate_pr(
        pr=42,
        changes=[{"change": {"subject": "svc://a", "kind": "code_change"}}],
        api_client=bad_json_client,
    )
    assert pr_res["exit_code"] == 0
    assert any(a["code"] == "LINEAGE_CHECK_UNAVAILABLE" for a in pr_res["alerts"])

    gate_res = evaluate_gate(
        changes=[{"change": {"subject": "kafka://otel-demo/orders#total", "kind": "field_drop"}}],
        downstream=[],
        available=False,
    )
    assert gate_res["result"] == "unavailable"
    assert gate_res["exit_code"] == 0


def test_t5_reg_projections_out_of_order_close_ignores_stale_open():
    from_urn = "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code"
    to_urn = "snowflake://acme-prod/ANALYTICS.MARTS.SHIPPING#zip_code"
    close_ev = {
        "schemaVersion": "2",
        "eventType": "EDGE_CHANGE",
        "recordedAt": "2026-11-27T12:05:00Z",
        "edgeKey": f"{from_urn} | DERIVES | {to_urn}",
        "edge": {"from": from_urn, "to": to_urn, "type": "DERIVES", "class": "DIRECT", "subtype": "IDENTITY"},
        "change": "closed",
        "current": {
            "state": "confirmed",
            "confidence": 0.0,
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": "2026-11-27T12:05:00Z",
            "sources": ["openlineage"],
            "expressionHashes": [],
        },
        "causes": [{"kind": "evidence", "ref": "openlineage://run/1"}],
    }
    stale_open_ev = {
        **close_ev,
        "recordedAt": "2026-11-27T12:00:00Z",
        "change": "opened",
        "current": {
            "state": "confirmed",
            "confidence": 0.95,
            "validFrom": "2026-11-27T12:00:00Z",
            "validTo": None,
            "sources": ["openlineage"],
            "expressionHashes": [],
        },
    }
    fold = fold_edge_changes([close_ev, stale_open_ev])
    assert not fold.active
    assert fold.skipped_counts.get("closed_or_retired", 0) == 1


# ---------------------------------------------------------------------------
# Iteration 2 Regression Tests (BUG-12, BUG-13)
# ---------------------------------------------------------------------------


def test_t5_bug12_asgi_rejects_conflicting_duplicate_authorization_headers():
    app = create_app(require_auth=False)
    sent = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(msg):
        sent.append(msg)

    scope = {
        "type": "http",
        "method": "GET",
        "path": "/explain",
        "query_string": f"edge={PERSONAL_EDGE}".encode("utf-8"),
        "headers": [
            (b"authorization", b"Bearer role:viewer"),
            (b"authorization", b"Bearer role:personal-data"),
        ],
    }
    asyncio.run(app(scope, receive, send))
    assert sent[0]["status"] == 401
    hdrs = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in sent[0]["headers"]}
    assert hdrs["content-type"].startswith(PROBLEM_CONTENT_TYPE)


def test_t5_bug12b_http_server_rejects_conflicting_duplicate_authorization_headers():
    app = create_app(require_auth=False)
    srv = create_http_server(app, host="127.0.0.1", port=0)

    def _send_raw(raw_headers: list[tuple[str, str]]) -> tuple[int, dict[str, str], dict[str, Any]]:
        client_sock, server_sock = socket.socketpair()

        def _serve_one() -> None:
            try:
                srv.finish_request(server_sock, ("127.0.0.1", 0))
            finally:
                srv.shutdown_request(server_sock)

        thread = threading.Thread(target=_serve_one, daemon=True)
        thread.start()
        try:
            header_lines = "".join(f"{k}: {v}\r\n" for k, v in raw_headers)
            qs = f"edge={PERSONAL_EDGE.replace(' ', '%20').replace('#', '%23').replace('|', '%7C').replace(':', '%3A').replace('/', '%2F')}"
            raw_req = f"GET /explain?{qs} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{header_lines}\r\n".encode(
                "utf-8"
            )
            client_sock.sendall(raw_req)
            resp = http.client.HTTPResponse(client_sock)
            resp.begin()
            body = json.loads(resp.read().decode("utf-8"))
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            return int(resp.status), resp_headers, body
        finally:
            client_sock.close()
            thread.join(timeout=3)

    try:
        status_conflict, hdrs_conflict, body_conflict = _send_raw(
            [
                ("Authorization", "Bearer role:viewer"),
                ("authorization", "Bearer role:personal-data"),
            ]
        )
        assert status_conflict == 401
        assert hdrs_conflict["content-type"].startswith(PROBLEM_CONTENT_TYPE)
        assert body_conflict["title"] == "Unauthorized"

        status_same_key_conflict, _, _ = _send_raw(
            [
                ("Authorization", "Bearer role:viewer"),
                ("Authorization", "Bearer role:personal-data"),
            ]
        )
        assert status_same_key_conflict == 401

        status_same_val, _, body_same_val = _send_raw(
            [
                ("Authorization", "Bearer role:viewer"),
                ("authorization", " Bearer role:viewer "),
            ]
        )
        assert status_same_val == 200
        assert all(
            rec["location"]["text"] == "[REDACTED]"
            for rec in body_same_val["evidence"]
            if "location" in rec
        )
    finally:
        srv.server_close()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {".npmrc": "//registry.npmjs.org/:_authToken=secret"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {".netrc": "machine db login u password secret"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {".pgpass": "localhost:5432:*:pg:secret"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.py": "x=1\n"}, "schemas": {"s.sql": "CREATE ROLE app\n  WITH LOGIN\n  PASSWORD 'Secret123!';"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.py": "x=1\n"}, "schemas": {"seed.sql": "INSERT INTO users (email, ssn) VALUES ('alice.secret@example.com', '123-45-6789');"}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.py": "x=1\n"}, "schemas": {"dump.sql": "COPY users (email, ssn) FROM stdin;\nalice.secret@example.com\t123-45-6789\n\\."}},
        {"endpoint_url": "https://bedrock-runtime.us-east-1.amazonaws.com/model/x", "source_files": {"a.py": 'emails = ["alice.secret@example.com", "bob@example.com"]\n'}},
    ],
)
def test_t5_bug13_egress_blocks_multiline_ddl_sql_rows_and_dotfiles(kwargs: dict[str, Any]):
    req = EgressRequest(
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        **kwargs,
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug13b_sanitize_schema_redacts_multiline_create_role_password():
    cleaned = sanitize_schema_for_egress("schema.sql", "CREATE ROLE app\nLOGIN PASSWORD\n'Secret123!';")
    assert "Secret123!" not in cleaned
    cleaned_no_semi = sanitize_schema_for_egress(
        "schema.sql",
        "CREATE TABLE t (id INT);\nCREATE ROLE app\nLOGIN PASSWORD\n'Secret123!'",
    )
    assert "Secret123!" not in cleaned_no_semi
    assert "CREATE TABLE t (id INT);" in cleaned_no_semi


# ---------------------------------------------------------------------------
# Iteration 3 Regression Tests (BUG-13 ReDoS & SQL Comment/Quote Bypasses)
# ---------------------------------------------------------------------------


def test_t5_bug13c_egress_linear_time_redos_stress():
    backslash_ddl = "CREATE ROLE app WITH PASSWORD '" + ("\\" * 60)
    assert "Secret123!" not in sanitize_schema_for_egress("s.sql", backslash_ddl)
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(
            EgressRequest(
                endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
                model_name="anthropic.claude-3",
                prompt_version="v1",
                unit_urn="unit://git/r/a.py",
                source_files={"a.py": "x=1\n"},
                schemas={"s.sql": backslash_ddl},
            )
        )

    def _measure(*, source: str = "x=1\n", schema: str = "") -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": source},
            schemas={"s.sql": schema} if schema else {},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    cases = [
        ("create_role", {"schema": "CREATE ROLE x " * 500}, {"schema": "CREATE ROLE x " * 2000}),
        ("insert_values", {"schema": "INSERT INTO t VALUES (1) " * 250}, {"schema": "INSERT INTO t VALUES (1) " * 1000}),
        ("copy_from_stdin", {"schema": "COPY t FROM stdin; a " * 500}, {"schema": "COPY t FROM stdin; a " * 2000}),
        ("emails_open_list", {"source": "emails = [" + ("x " * 500)}, {"source": "emails = [" + ("x " * 2000)}),
    ]
    for label, kw_small, kw_large in cases:
        dt_small = _measure(**kw_small)
        dt_large = _measure(**kw_large)
        ratio = dt_large / max(dt_small, 1e-4)
        assert dt_large < 2.0, f"Egress ReDoS stress ({label}) exceeded linear budget: {dt_large:.4f}s"
        assert ratio < 5.5, (
            f"Egress ReDoS stress ({label}) non-linear scaling: small={dt_small:.4f}s, large={dt_large:.4f}s, ratio={ratio:.2f}x"
        )


@pytest.mark.parametrize(
    "sql_payload",
    [
        "CREATE ROLE app\n/* ; */\nLOGIN PASSWORD\n'Secret123!';",
        "CREATE ROLE app\n-- ;\nLOGIN PASSWORD\n'Secret123!';",
        "CREATE ROLE app\nLOGIN PASSWORD 'unclosed\n'Secret123!';",
        "ALTER USER app\n/* ; */\nWITH ENCRYPTED PASSWORD 'Secret123!';",
    ],
)
def test_t5_bug13d_egress_blocks_sql_comment_and_unclosed_quote_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug13e_sanitize_schema_strips_comment_and_unclosed_quote_bypasses_preserving_ddl():
    cleaned_block = sanitize_schema_for_egress(
        "s.sql",
        "CREATE ROLE app\n/* ; */\nLOGIN PASSWORD\n'Secret123!';\nCREATE TABLE t (id INT);",
    )
    assert "Secret123!" not in cleaned_block
    assert "CREATE TABLE t (id INT);" in cleaned_block

    cleaned_line = sanitize_schema_for_egress(
        "s.sql",
        "CREATE ROLE app\n-- ;\nLOGIN PASSWORD\n'Secret123!';\nCREATE TABLE t (id INT);",
    )
    assert "Secret123!" not in cleaned_line
    assert "CREATE TABLE t (id INT);" in cleaned_line

    cleaned_unclosed = sanitize_schema_for_egress(
        "s.sql",
        "CREATE TABLE t (id INT);\nCREATE ROLE app\nLOGIN PASSWORD 'unclosed\n'Secret123!';",
    )
    assert "Secret123!" not in cleaned_unclosed
    assert "CREATE TABLE t (id INT);" in cleaned_unclosed

    cleaned_unclosed_only = sanitize_schema_for_egress(
        "s.sql",
        "CREATE ROLE app\nLOGIN PASSWORD 'unclosed\n'Secret123!';",
    )
    assert "Secret123!" not in cleaned_unclosed_only


# ---------------------------------------------------------------------------
# Iteration 4 Regression Tests (BUG-14a..e: ReDoS, Nested Comments, $tag$, COPY, INSERT...SELECT)
# ---------------------------------------------------------------------------


def test_t5_bug14a_egress_copy_from_stdin_no_quadratic_redos():
    def _measure(n: int) -> float:
        payload = ("COPY t FROM " * n) + ";"
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": payload},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    dt_500 = _measure(500)
    dt_2000 = _measure(2000)
    ratio = dt_2000 / max(dt_500, 1e-4)
    assert dt_2000 < 2.0, f"Quadratic ReDoS in _FROM_STDIN_END_RE: n=2000 {dt_2000:.4f}s"
    assert ratio < 5.5, f"Non-linear scaling in _FROM_STDIN_END_RE: 500={dt_500:.4f}s, 2000={dt_2000:.4f}s, ratio={ratio:.2f}x"


@pytest.mark.parametrize(
    "sql_payload",
    [
        "CREATE ROLE app\n/* outer /* inner */ ; */\nLOGIN PASSWORD 'Secret123!';",
        "INSERT INTO users (note, email) VALUES ($tag$hi;$tag$, 'alice.secret@example.com');",
        "COPY users (email, name)\nFROM stdin;\nalice.secret@example.com\tAlice\n\\.",
        "COPY users (email, name) FROM stdin WITH (FORMAT csv);\nalice.secret@example.com,Alice\n\\.",
        "INSERT INTO users (email) SELECT 'alice.secret@example.com';",
    ],
)
def test_t5_bug14b_egress_blocks_nested_comment_dollar_tag_copy_and_insert_select(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug14c_sanitize_schema_strips_nested_block_comment_create_role_password():
    cleaned = sanitize_schema_for_egress(
        "s.sql",
        "CREATE ROLE app\n/* outer /* inner */ ; */\nLOGIN\nPASSWORD\n'Secret123!';\nCREATE TABLE t (id INT);",
    )
    assert "Secret123!" not in cleaned
    assert "CREATE TABLE t (id INT);" in cleaned


# ---------------------------------------------------------------------------
# Iteration 5 Regression Tests (BUG-15a..f, _COPY_END_RE, COPY stdin, INSERT...(SELECT))
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "make_payload",
    [
        pytest.param(lambda n: "INSERT INTO t (email) WITH " * n, id="insert_with"),
        pytest.param(lambda n: ("INSERT INTO t (email) WITH ( " * n) + "SELECT x", id="insert_with_open_paren"),
        pytest.param(lambda n: "".join(f"COPY $t{i}$ stdin;\n" for i in range(n)), id="copy_dollar_stdin"),
        pytest.param(lambda n: "".join(f"COPY t FROM 'stdin' $t{i}$;\n" for i in range(n)), id="copy_from_stdin_dollar"),
    ],
)
def test_t5_bug15ab_egress_linear_time_with_and_copy_dollar_tag_stress(make_payload):
    def _measure(n: int) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": make_payload(n)},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    dt_500 = _measure(500)
    dt_2000 = _measure(2000)
    ratio = dt_2000 / max(dt_500, 1e-4)
    assert dt_2000 < 2.0, f"Quadratic complexity in egress SQL scan: n=2000 {dt_2000:.4f}s"
    assert ratio < 5.5, f"Non-linear scaling in egress SQL scan: 500={dt_500:.4f}s, 2000={dt_2000:.4f}s, ratio={ratio:.2f}x"


@pytest.mark.parametrize(
    "sql_payload",
    [
        # _COPY_END_RE unescaped dot (\x and \t inside COPY must not terminate COPY prematurely)
        "COPY users (id, note) FROM stdin;\n\\x\nalice.secret@example.com\n\\.",
        "COPY users (id, note) FROM stdin;\n\\t\nalice.secret@example.com\n\\.",
        # BUG-15c: unclosed /* before balanced /* ; */
        "/* unclosed\nCREATE ROLE app\n/* ; */\nLOGIN PASSWORD 'Secret123!';",
        "/* unclosed\nCREATE ROLE app\n/* outer /* inner */ ; */\nLOGIN PASSWORD 'Secret123!';",
        # BUG-15d: COPY ... FROM stdin containing apostrophe or /* \n \. \n */
        "COPY logs (note) FROM stdin;\nO'Brien\n\\.\nCREATE ROLE app\n/* ; */\nLOGIN PASSWORD 'Secret123!';",
        "COPY logs (note) FROM stdin;\n/*\n\\.\n*/\nINSERT INTO users (email) VALUES ('alice.secret@example.com');",
        # BUG-15e: parenthesized (SELECT ...) and CTE WITH ... INSERT INTO ... SELECT
        "INSERT INTO users (email) (SELECT 'bob');",
        "WITH cte AS (SELECT 'alice.secret@example.com' AS e) INSERT INTO users (email) SELECT e FROM cte;",
        "INSERT INTO users (email) WITH c AS (SELECT 'bob' AS e) SELECT e FROM c;",
        "WITH c AS (SELECT 'bob' AS e) INSERT INTO users (email) SELECT e FROM c;",
        # BUG-15f: standard-conforming PostgreSQL '...' ending with \ followed by COPY
        "SELECT '\\';\nCOPY users (email) FROM stdin;\nalice.secret@example.com\n\\.",
    ],
)
def test_t5_bug15_egress_blocks_copy_unclosed_comment_cte_and_backslash_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug15cd_sanitize_schema_strips_unclosed_comment_and_copy_desync_secrets():
    cleaned_unclosed = sanitize_schema_for_egress(
        "s.sql",
        "/* unclosed\nCREATE ROLE app\n/* ; */\nLOGIN\nPASSWORD\n'Secret123!';\nCREATE TABLE t (id INT);",
    )
    assert "Secret123!" not in cleaned_unclosed
    assert "CREATE TABLE t (id INT);" in cleaned_unclosed

    cleaned_copy = sanitize_schema_for_egress(
        "s.sql",
        "COPY logs (note) FROM stdin;\nO'Brien\n\\.\nCREATE ROLE app\n/* ; */\nLOGIN\nPASSWORD\n'Secret123!';\nCREATE TABLE t (id INT);",
    )
    assert "Secret123!" not in cleaned_copy
    assert "CREATE TABLE t (id INT);" in cleaned_copy


def test_t5_bug15e_egress_allows_benign_column_to_column_etl_insert_select():
    for sql_payload in (
        "INSERT INTO analytics.summary (user_id, email) SELECT id, email FROM raw.users;",
        "WITH active AS (SELECT id, email FROM raw.users WHERE active = true) "
        "INSERT INTO analytics.summary (user_id, email) SELECT id, email FROM active;",
        "INSERT INTO analytics.summary (user_id, email) (SELECT id, email FROM raw.users);",
        "INSERT INTO analytics.summary (user_id, email) "
        "SELECT u.id, u.email FROM (SELECT id, email FROM raw.users WHERE region = 'us') u;",
    ):
        validate_egress_request(
            EgressRequest(
                endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
                model_name="anthropic.claude-3",
                prompt_version="v1",
                unit_urn="unit://git/r/a.py",
                source_files={"a.py": "x=1\n"},
                schemas={"s.sql": sql_payload},
            )
        )


# ---------------------------------------------------------------------------
# Iteration 6 Regression Tests (BUG-16a..b: O(N) SELECT(..., (VALUES), CTE VALUES, Derived Subquery)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "make_payload",
    [
        lambda n: "INSERT INTO t (email) SELECT ( " * n,
        lambda n: ("INSERT INTO t (email) SELECT ( " * n) + (")" * n) + " FROM t",
    ],
    ids=["select_open_paren", "select_balanced_paren"],
)
def test_t5_bug16a_egress_linear_time_nested_select_open_paren_stress(make_payload):
    def _measure(n: int) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": make_payload(n)},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    dt_500 = _measure(500)
    dt_2000 = _measure(2000)
    ratio = dt_2000 / max(dt_500, 1e-4)
    assert dt_2000 < 2.0, f"Quadratic complexity in SELECT projection scan: n=2000 {dt_2000:.4f}s"
    assert ratio < 5.5, f"Non-linear scaling in SELECT projection scan: 500={dt_500:.4f}s, 2000={dt_2000:.4f}s, ratio={ratio:.2f}x"


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (email) (VALUES ('bob'));",
        "INSERT INTO users (id, email) (VALUES (1, 'bob'));",
        "WITH c AS (VALUES ('bob')) INSERT INTO users (email) SELECT * FROM c;",
        "INSERT INTO users (email) SELECT e FROM (SELECT 'bob' AS e) sub;",
        "INSERT INTO users (email) WITH c AS (VALUES ('bob')) SELECT * FROM c;",
        "INSERT INTO users (email) SELECT v.x FROM (VALUES ('bob')) AS v(x);",
        "INSERT INTO users (email) SELECT(123);",
    ],
)
def test_t5_bug16b_egress_blocks_paren_values_cte_values_and_derived_subquery(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


# ---------------------------------------------------------------------------
# Iteration 7 Regression Tests (BUG-17a..b: Multiline SQL splitting, COMMENT, Quoted Spaces, Arithmetic, OVERRIDING)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        # BUG-17a: all 7 multiline SQL statement-splitting vectors
        "INSERT INTO users (email)\nSELECT 'bob';",
        "INSERT INTO users (ssn)\nSELECT 123456789;",
        "WITH c AS (SELECT 'bob' AS e)\nINSERT INTO users (email) SELECT e FROM c;",
        "WITH c AS (VALUES ('bob'))\nINSERT INTO users (email) SELECT * FROM c;",
        "INSERT INTO users (email) SELECT email FROM raw.users\nUNION ALL\nSELECT 'bob';",
        "INSERT INTO users (email) WITH c AS (SELECT email FROM t)\nSELECT 'bob';",
        "CREATE ROLE app\nCOMMENT 'x'\nWITH PASSWORD 'Secret123!';",
        # Un-semicoloned back-to-back top-level statements must still split & block
        "CREATE TABLE t (id INT)\nCREATE ROLE app PASSWORD 'Secret123!';",
        "SELECT 1\nCOPY users (email) FROM stdin;\nalice.secret@example.com\n\\.",
        # BUG-17b: quoted identifiers with spaces, numeric arithmetic, OVERRIDING ... VALUE
        'INSERT INTO "my schema"."users" (email) VALUES (\'bob\');',
        "INSERT INTO users (ssn) SELECT 123+456;",
        "INSERT INTO users (email) OVERRIDING SYSTEM VALUE VALUES ('bob');",
        "INSERT INTO users (email) OVERRIDING USER VALUE SELECT 'bob';",
    ],
)
def test_t5_bug17_egress_blocks_multiline_splitting_comment_quoted_arith_and_overriding(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug17a_sanitize_schema_strips_role_with_comment_clause_without_password_leak():
    cleaned = sanitize_schema_for_egress(
        "s.sql",
        "CREATE ROLE app\nCOMMENT 'x'\nLOGIN\nWITH PASSWORD\n'Secret123!';\nCREATE TABLE t (id INT);",
    )
    assert "Secret123!" not in cleaned
    assert "CREATE TABLE t (id INT);" in cleaned


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO analytics.summary (user_id, email)\nSELECT id, email FROM raw.users;",
        "WITH active AS (\n  SELECT id, email FROM raw.users WHERE active = true\n)\n"
        "INSERT INTO analytics.summary (user_id, email)\nSELECT id, email FROM active;",
        "INSERT INTO analytics.summary (user_id, email)\nSELECT col1, 123abc FROM raw.users;",
        "INSERT INTO analytics.summary (user_id, email)\nSELECT col1+col2, email FROM raw.users;",
    ],
)
def test_t5_bug17_egress_allows_benign_multiline_etl_and_identifiers(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


@pytest.mark.parametrize(
    "make_payload",
    [
        lambda n: "INSERT INTO t (email)\nSELECT (\n" * n,
        lambda n: "INSERT INTO t (email)\nSELECT x\n" * n,
        lambda n: ("SELECT 1 UNION ALL\n" * n) + "SELECT 2;",
    ],
    ids=["multiline_insert_select_open_paren", "multiline_insert_select_x", "multiline_union_all"],
)
def test_t5_bug17a_egress_linear_time_multiline_boundary_stress(make_payload):
    def _measure(n: int) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": make_payload(n)},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    dt_500 = _measure(500)
    dt_2000 = _measure(2000)
    ratio = dt_2000 / max(dt_500, 1e-4)
    assert dt_2000 < 2.0, f"Quadratic complexity in multiline SQL splitting: n=2000 {dt_2000:.4f}s"
    assert ratio < 5.5, f"Non-linear scaling in multiline SQL splitting: 500={dt_500:.4f}s, 2000={dt_2000:.4f}s, ratio={ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 8 Regression Tests (BUG-18a..e: ReDoS, column keywords, GRANT, quoted ')', VALUES ROW, dialects, numeric literals)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (email, values)\nSELECT 'bob';",
        "INSERT INTO users (email, select)\nSELECT 'bob';",
        "GRANT ALL PRIVILEGES ON *.* TO 'app'@'%' IDENTIFIED BY 'Secret123!';",
        'INSERT INTO users ("a)b", email) VALUES (\'x\', \'bob\');',
        "INSERT INTO users (email) VALUES ROW('bob');",
        "INSERT INTO users (email)\nVALUES ROW('bob');",
        "INSERT IGNORE INTO users (email) VALUES ('bob');",
        "REPLACE INTO users (email) VALUES ('bob');",
        "INSERT OVERWRITE TABLE users (email) VALUES ('bob');",
        "INSERT INTO users (ssn) SELECT 1e5;",
        "INSERT INTO users (ssn) SELECT .5;",
        "INSERT INTO users (ssn) SELECT 0x1234;",
    ],
)
def test_t5_bug18_egress_blocks_col_kw_grant_paren_row_dialect_and_numeric_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug18a_egress_pii_regex_linear_time_dots_stress():
    def _measure(n: int) -> float:
        payload = "INSERT INTO " + ("a." * n) + "b;"
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": payload},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    dt_2k = _measure(2000)
    dt_8k = _measure(8000)
    ratio = dt_8k / max(dt_2k, 1e-4)
    assert dt_8k < 2.0, f"Quadratic complexity in _PII_VALUE_RE: n=8000 {dt_8k:.4f}s"
    assert ratio < 5.5, f"Non-linear scaling in _PII_VALUE_RE: 2k={dt_2k:.4f}s, 8k={dt_8k:.4f}s, ratio={ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 9 Regression Tests (BUG-19a..d: ::casts, fn/ROW/ARRAY, VALUE(), CREATE OR REPLACE, nested/unclosed email arrays)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs",
    [
        # BUG-19a: pg ::cast, function first-arg, ROW(), ARRAY[] numeric literals in INSERT...SELECT
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT 123456789::text;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT 1.5::float;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT 0x1234::int;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT COALESCE(123456789, ssn) FROM raw;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT CAST(123456789 AS TEXT) FROM raw;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT ABS(123456789) FROM raw;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT ROW(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT ARRAY[123456789];"}},
        # BUG-19b: MySQL singular VALUE (...)
        {"schemas": {"s.sql": "INSERT INTO users (email) VALUE ('bob');"}},
        {"schemas": {"s.sql": "INSERT INTO users (email)\nVALUE ('bob');"}},
        {"schemas": {"s.sql": "REPLACE INTO users (email) VALUE ('bob');"}},
        # BUG-19c: CREATE OR REPLACE USER/ROLE password
        {"schemas": {"s.sql": "CREATE OR REPLACE USER app PASSWORD 'Secret123!';"}},
        # BUG-19d: nested-bracket & unclosed email arrays
        {"source_files": {"a.py": 'emails = [["bob"], "alice.secret@example.com"]\n'}},
        {"source_files": {"a.yaml": 'emails: [["bob"], "alice.secret@example.com"]\n'}},
        {"source_files": {"a.py": 'emails = ["alice.secret@example.com"'}},
    ],
)
def test_t5_bug19_egress_blocks_cast_fn_value_ddl_and_nested_email_array_bypasses(kwargs: dict[str, Any]):
    base_files = kwargs.get("source_files", {"a.py": "x=1\n"})
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files=base_files,
        schemas=kwargs.get("schemas", {}),
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


def test_t5_bug19c_sanitize_schema_strips_create_or_replace_user_multiline_password():
    raw = "CREATE TABLE t (id INT);\nCREATE OR REPLACE USER app\nWITH LOGIN\nPASSWORD\n'Secret123!';"
    cleaned = sanitize_schema_for_egress("s.sql", raw)
    assert "Secret123!" not in cleaned
    assert "CREATE TABLE t (id INT);" in cleaned


def test_t5_bug19_egress_allows_pg_type_cast_params_and_linear_unclosed_email_arrays():
    benign_sql = (
        "INSERT INTO analytics.summary (user_id, email)\n"
        "SELECT id, email::varchar(20), CAST(email AS DECIMAL(10, 2)) FROM raw.users;"
    )

    def _measure(src: str) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": src},
            schemas={"s.sql": benign_sql},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    dt_unclosed_2k = _measure("emails = [" * 2000)
    dt_unclosed_8k = _measure("emails = [" * 8000)
    assert dt_unclosed_2k < 0.25, f"Linear budget exceeded on unclosed email array n=2000: {dt_unclosed_2k:.4f}s"
    assert dt_unclosed_8k < 0.25, f"Linear budget exceeded on unclosed email array n=8000: {dt_unclosed_8k:.4f}s"
    assert (dt_unclosed_8k / max(dt_unclosed_2k, 1e-4)) < 10.0, (
        f"Non-linear scaling on unclosed email arrays: 2k={dt_unclosed_2k:.4f}s, 8k={dt_unclosed_8k:.4f}s"
    )

    dt_at_2k = _measure("@dec\n" + ("emails = [" * 2000))
    dt_at_8k = _measure("@dec\n" + ("emails = [" * 8000))
    assert dt_at_2k < 0.25, f"Linear budget exceeded on unclosed email array (@) n=2000: {dt_at_2k:.4f}s"
    assert dt_at_8k < 0.25, f"Linear budget exceeded on unclosed email array (@) n=8000: {dt_at_8k:.4f}s"
    assert (dt_at_8k / max(dt_at_2k, 1e-4)) < 10.0, (
        f"Non-linear scaling on unclosed email arrays (@): 2k={dt_at_2k:.4f}s, 8k={dt_at_8k:.4f}s"
    )

    dt_nested_2k = _measure("@dec\nemails = [" + ("[1], " * 2000) + "]")
    dt_nested_8k = _measure("@dec\nemails = [" + ("[1], " * 8000) + "]")
    assert dt_nested_2k < 0.25, f"Linear budget exceeded on nested email array n=2000: {dt_nested_2k:.4f}s"
    assert dt_nested_8k < 0.25, f"Linear budget exceeded on nested email array n=8000: {dt_nested_8k:.4f}s"
    assert (dt_nested_8k / max(dt_nested_2k, 1e-4)) < 10.0, (
        f"Non-linear scaling on nested email arrays: 2k={dt_nested_2k:.4f}s, 8k={dt_nested_8k:.4f}s"
    )


# ---------------------------------------------------------------------------
# Iteration 10 Regression Tests (BUG-20a..d, BUG-21, BUG-22a..b)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs",
    [
        # BUG-20a: scalar cast function calls & non-type-param expressions
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT BIGINT(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT SMALLINT(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT TINYINT(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT MEDIUMINT(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT DECIMAL(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT NUMERIC(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT VARCHAR(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT VARCHAR2(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT NVARCHAR(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT NCHAR(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT VARBINARY(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT BIGNUMERIC(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT TIMESTAMPTZ(123456789);"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT BIGINT(COALESCE(123456789, ssn));"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT CAST(email AS DECIMAL(COALESCE(123456789, 2)));"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT CAST(email AS DECIMAL(123456789 + 1));"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT TRY_CAST(123456789 AS DECIMAL(10, 2));"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT SAFE_CAST(123456789 AS DECIMAL(10, 2));"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT CONVERT(VARCHAR(20), 123456789);"}},
        # BUG-20b: BigQuery/DuckDB SELECT * EXCEPT (...) followed by literals
        {"schemas": {"s.sql": "INSERT INTO users (email) SELECT * EXCEPT (id), 'bob' FROM raw.users;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT * EXCEPT (id), 123456789 FROM raw.users;"}},
        {"schemas": {"s.sql": "INSERT INTO users (email) SELECT email FROM raw.users EXCEPT (SELECT 'bob');"}},
        {"schemas": {"s.sql": "INSERT INTO users (email) SELECT email FROM raw.users EXCEPT SELECT 'bob';"}},
        # BUG-20c: INSERT OR IGNORE / INSERT ALL / INSERT ... SET / ~123456789 / numeric underscores
        {"schemas": {"s.sql": "INSERT OR IGNORE INTO users (email) VALUES ('bob');"}},
        {"schemas": {"s.sql": "INSERT OR REPLACE INTO users (email) VALUES ('bob');"}},
        {"schemas": {"s.sql": "INSERT ALL INTO users (email) VALUES ('bob') SELECT 1 FROM dual;"}},
        {"schemas": {"s.sql": "INSERT ALL INTO tbl (id) VALUES (1) INTO users (email) VALUES ('bob') SELECT 1 FROM dual;"}},
        {"schemas": {"s.sql": "INSERT FIRST INTO users (email) VALUES ('bob') SELECT 1 FROM dual;"}},
        {"schemas": {"s.sql": "INSERT INTO users SET email = 'bob';"}},
        {"schemas": {"s.sql": "INSERT IGNORE INTO users SET email = 'bob';"}},
        {"schemas": {"s.sql": "INSERT INTO users SET id = 1, ssn = 123456789;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT ~123456789;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT 123_456_789;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT 1_234.56_7;"}},
        {"schemas": {"s.sql": "INSERT INTO users (ssn) SELECT 0x12_34;"}},
        # BUG-20d: broadened collection names & tuple/set delimiters
        {"source_files": {"a.py": 'email_addresses = ["alice.secret@example.com"]\n'}},
        {"source_files": {"a.py": 'email_address = ("alice.secret@example.com",)\n'}},
        {"source_files": {"a.py": 'contacts = ["alice.secret@example.com"]\n'}},
        {"source_files": {"a.py": 'members = {"alice.secret@example.com"}\n'}},
        {"source_files": {"a.py": 'emails = ("alice.secret@example.com",)\n'}},
        {"source_files": {"a.py": 'emails = {"alice.secret@example.com"}\n'}},
        {"source_files": {"a.py": 'contacts = [("Alice", {"email": "alice.secret@example.com"})]\n'}},
    ],
)
def test_t5_bug20_egress_blocks_scalar_casts_except_dialects_and_collections(kwargs: dict[str, Any]):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files=kwargs.get("source_files", {"a.py": "x=1\n"}),
        schemas=kwargs.get("schemas", {}),
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO analytics.summary (user_id, email) SELECT id, CAST(email AS DECIMAL(10, 2)) FROM raw.users;",
        "INSERT INTO analytics.summary (user_id, email) SELECT id, TRY_CAST(email AS DECIMAL(10, 2)) FROM raw.users;",
        "INSERT INTO analytics.summary (user_id, email) SELECT id, SAFE_CAST(email AS NUMERIC(10, 2)) FROM raw.users;",
        "INSERT INTO analytics.summary (user_id, email) SELECT id, CAST(email AS CHARACTER VARYING(32)) FROM raw.users;",
        "INSERT INTO analytics.summary (user_id, email) SELECT id, email::varchar(20) FROM raw.users;",
        "INSERT INTO analytics.summary (user_id, email) SELECT id, CONVERT(VARCHAR(20), email) FROM raw.users;",
        "INSERT INTO analytics.summary (user_id, email) SELECT id, TRY_CONVERT(VARCHAR(20), email) FROM raw.users;",
        "CREATE TABLE t (id BIGINT(20), amt DECIMAL(10, 2));",
        "INSERT INTO users (email) SELECT * EXCEPT (id) FROM raw.users;",
        "INSERT INTO users (email) SELECT email FROM raw.users EXCEPT SELECT email FROM excluded;",
        "INSERT INTO users SET email = raw.email;",
        "INSERT INTO analytics.summary (user_id, email) SELECT col_123, 123_abc FROM raw.users;",
    ],
)
def test_t5_bug20_egress_allows_benign_etl_casts_except_set_and_identifiers(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_bug20_egress_linear_scaling_for_new_sql_and_collection_paths():
    def _measure(*, source: str = "x=1\n", schema: str = "") -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": source},
            schemas={"s.sql": schema} if schema else {},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    cases = [
        ("as_decimal_open", {"schema": "INSERT INTO t (email) SELECT CAST(x AS DECIMAL( " * 2000}, {"schema": "INSERT INTO t (email) SELECT CAST(x AS DECIMAL( " * 8000}),
        ("select_except", {"schema": "INSERT INTO t (email) SELECT * EXCEPT " * 2000}, {"schema": "INSERT INTO t (email) SELECT * EXCEPT " * 8000}),
        ("insert_dots", {"schema": "INSERT INTO " + ("a." * 2000) + "b;"}, {"schema": "INSERT INTO " + ("a." * 8000) + "b;"}),
        ("insert_set_many_cols", {"schema": "INSERT INTO users SET " + ("id = 1, " * 2000) + "email = raw.email;"}, {"schema": "INSERT INTO users SET " + ("id = 1, " * 8000) + "email = raw.email;"}),
        ("unclosed_tuple_emails", {"source": "@dec\n" + ("emails = (" * 2000)}, {"source": "@dec\n" + ("emails = (" * 8000)}),
        ("unclosed_set_email_addresses", {"source": "@dec\n" + ("email_addresses = {" * 2000)}, {"source": "@dec\n" + ("email_addresses = {" * 8000)}),
    ]
    for label, kw2k, kw8k in cases:
        dt2k = _measure(**kw2k)
        dt8k = _measure(**kw8k)
        assert dt2k < 0.25, f"{label} n=2000 exceeded budget: {dt2k:.4f}s"
        assert dt8k < 2.0, f"{label} n=8000 exceeded budget: {dt8k:.4f}s"
        assert (dt8k / max(dt2k, 1e-4)) < 5.5, f"{label} non-linear scaling: 2k={dt2k:.4f}s, 8k={dt8k:.4f}s"


@pytest.mark.parametrize(
    "actor",
    ["dependabot", "renovate", "renovate@example.com", "cronjob", "svcacct", "svcacct@corp.com"],
)
def test_t5_bug21_circuit_breaker_rejects_dependabot_renovate_cronjob_svcacct(actor: str):
    cb = CircuitBreaker(
        jobs=[
            {
                "id": "job-1",
                "owner": "team-data",
                "circuit_breaker": {"opt_in": True, "watches": ["postgres://db/public.orders"], "resume": "person"},
            }
        ]
    )
    cb.evaluate(["postgres://db/public.orders"])
    with pytest.raises(PermissionError):
        cb.resume("job-1", actor=actor, is_human=True)

    res = cb.resume("job-1", actor="alice.chen@example.com", is_human=True)
    assert res["status"] == "resumed"
    cb.evaluate(["postgres://db/public.orders"])
    res_bob = cb.resume("job-1", actor="bob", is_human=True)
    assert res_bob["status"] == "resumed"


def test_t5_bug22a_timeline_handles_nested_sql_block_comments():
    events = extract_db_lock_change_events(
        {
            "attributes": {
                "db.system": "postgresql",
                "db.statement": "LOCK TABLE catalog.products /* outer /* inner */ ; */ IN ACCESS EXCLUSIVE MODE",
            },
            "timestamp": "2026-11-27T12:00:00Z",
        },
        db_namespace="astronomy_db",
    )
    assert len(events) == 1
    assert events[0]["change"]["subject"].endswith("catalog.products")
    assert events[0]["change"]["to"] == "ACCESS EXCLUSIVE"


def test_t5_bug22b_must_not_flow_collects_edges_alongside_field_edges():
    graph = {
        "field_edges": [
            {"from": "kafka://otel-demo/orders#order_id", "to": "postgres://analytics/warehouse.events#order_id", "type": "DERIVES"},
        ],
        "edges": [
            {"from": "kafka://otel-demo/orders#email", "to": "postgres://analytics/warehouse.events#email", "type": "DERIVES"},
            {"from": "kafka://otel-demo/orders#order_id", "to": "postgres://analytics/warehouse.events#order_id", "type": "DERIVES"},
        ],
    }
    res = check_must_not_flow(
        graph,
        [{"from": "kafka://otel-demo/orders#email", "to": "postgres://analytics/*"}],
    )
    assert res["passed"] is False
    assert len(res["active_violations"]) == 1
    assert res["active_violations"][0]["from"].endswith("#email")


# ---------------------------------------------------------------------------
# Iteration 11 Regression Tests (REPLACE INTO ... SET, Upsert UPDATE clauses, serviceaccount)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        "REPLACE INTO users SET email = 'bob';",
        "REPLACE LOW_PRIORITY INTO users SET email = 'bob';",
        "REPLACE DELAYED INTO users SET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = 'bob';",
        "INSERT INTO users (id) SELECT id FROM raw ON DUPLICATE KEY UPDATE email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET ssn = 123456789;",
        "INSERT INTO users (id) VALUES (1), (2) ON CONFLICT (id) DO UPDATE SET ssn = 123456789;",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT ON CONSTRAINT pk DO UPDATE SET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) WHERE deleted_at IS NULL DO UPDATE SET email = 'bob';",
        "INSERT INTO users (id) SELECT id FROM raw ON CONFLICT (id) DO UPDATE SET email = 'bob';",
        "WITH u AS (INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET email = 'bob' RETURNING id) INSERT INTO logs (id) SELECT id FROM u;",
    ],
)
def test_t5_r11_egress_blocks_replace_set_and_upsert_update_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "REPLACE INTO users SET email = raw.email;",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email;",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET email = raw.email;",
        "INSERT INTO users (id) SELECT id FROM raw ON DUPLICATE KEY UPDATE email = raw.email;",
        "INSERT INTO users (id, email) SELECT id, email FROM raw ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email WHERE users.id = 1;",
        "INSERT INTO logs (id, note) VALUES (1, 'ON DUPLICATE KEY UPDATE email = ''bob''');",
        "INSERT INTO logs (id, note) VALUES (1, 'DO UPDATE SET email = ''bob''');",
        "WITH u AS (INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email) INSERT INTO logs (id) SELECT 1 FROM u;",
    ],
)
def test_t5_r11_egress_allows_benign_replace_set_and_upsert_column_refs(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r11_egress_linear_scaling_for_upsert_update_clauses():
    def _measure(schema: str) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    cases = [
        (
            "odku_chain",
            "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE " * 2000,
            "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE " * 8000,
        ),
        (
            "odku_many_cols",
            "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE " + ("id = 1, " * 2000) + "email = raw.email;",
            "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE " + ("id = 1, " * 8000) + "email = raw.email;",
        ),
        (
            "do_update_chain",
            "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET " * 2000,
            "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET " * 8000,
        ),
        (
            "do_update_many_cols",
            "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET "
            + ("id = 1, " * 2000)
            + "email = EXCLUDED.email;",
            "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET "
            + ("id = 1, " * 8000)
            + "email = EXCLUDED.email;",
        ),
    ]
    for label, s2k, s8k in cases:
        dt2k = _measure(s2k)
        dt8k = _measure(s8k)
        assert dt2k < 0.25, f"{label} n=2000 exceeded budget: {dt2k:.4f}s"
        assert dt8k < 2.0, f"{label} n=8000 exceeded budget: {dt8k:.4f}s"
        ratio = dt8k / max(dt2k, 1e-4)
        assert ratio < 5.5, f"{label} non-linear scaling: 2k={dt2k:.4f}s, 8k={dt8k:.4f}s, ratio={ratio:.2f}x"


@pytest.mark.parametrize("actor", ["serviceaccount", "serviceaccount@corp.com", "prod-serviceaccount"])
def test_t5_r11_circuit_breaker_rejects_serviceaccount_actor(actor: str):
    cb = CircuitBreaker(
        jobs=[
            {
                "id": "job-1",
                "owner": "team-data",
                "circuit_breaker": {"opt_in": True, "watches": ["postgres://db/public.orders"], "resume": "person"},
            }
        ]
    )
    cb.evaluate(["postgres://db/public.orders"])
    with pytest.raises(PermissionError):
        cb.resume("job-1", actor=actor, is_human=True)


# ---------------------------------------------------------------------------
# Iteration 12 Regression Tests (Multi-SET/CTE, Quoted SET, Multi-Col Tuple, MySQL VALUES(col), Distinct $tag$ O(N))
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        # Multi-SET / writable CTE bypasses
        "WITH a AS (INSERT INTO t1 SET x = 1 RETURNING id) INSERT INTO users (id) SELECT id FROM a ON CONFLICT (id) DO UPDATE SET email = 'bob';",
        "WITH a AS (INSERT INTO t1 SET x = 1) INSERT INTO t2 SET email = 'bob';",
        "WITH a AS (INSERT INTO t1 SET x = 1 RETURNING id) INSERT INTO users SET email = 'bob';",
        # Quoted SET before ON DUPLICATE KEY UPDATE
        "INSERT INTO logs (msg) VALUES ('INSERT INTO t SET x = 1') ON DUPLICATE KEY UPDATE email = 'leaked';",
        # PostgreSQL parenthesized multi-column DO UPDATE SET targets
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET (email, users.name) = ('bob', 'x');",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET (users.name, users.email) = ('x', 'bob');",
        # Malicious literals inside MySQL ON DUPLICATE KEY UPDATE VALUES(...)
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = VALUES('bob');",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE ssn = VALUES(123456789);",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = VALUES(COALESCE('bob', email));",
    ],
)
def test_t5_r12_egress_blocks_multi_set_cte_quoted_set_multicol_and_values_literals(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET (email, name) = (EXCLUDED.email, EXCLUDED.name);",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET (users.email, users.name) = (EXCLUDED.email, EXCLUDED.name);",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = VALUES(email);",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = VALUES(users.email);",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = VALUES(`email`);",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = COALESCE(VALUES(email), raw.email);",
        "INSERT INTO logs (msg) VALUES ('INSERT INTO t SET email = ''leaked''');",
    ],
)
def test_t5_r12_egress_allows_benign_multicol_excluded_and_mysql_values_col_refs(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r12_egress_linear_scaling_distinct_unclosed_dollar_tags_in_do_update():
    def _measure(k: int) -> float:
        schema = "".join(
            f"WITH u{i} AS (INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = $a{i}$ ) "
            for i in range(k)
        )
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    dt500 = _measure(500)
    dt2000 = _measure(2000)
    ratio = dt2000 / max(dt500, 1e-4)
    assert dt2000 < 2.0, f"distinct unclosed $tag$ k=2000 exceeded budget: {dt2000:.4f}s"
    assert ratio < 5.5, f"distinct unclosed $tag$ non-linear scaling: k500={dt500:.4f}s, k2000={dt2000:.4f}s, ratio={ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 13 Regression Tests (BUG-23a..d: Multiline Upserts, PARTITION/OUTPUT, Schemas Forbidden Patterns, Unclosed [ O(N))
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        # BUG-23a: multiline DO\nUPDATE & ON DUPLICATE KEY\nUPDATE
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO\nUPDATE\nSET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO\nUPDATE SET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO /* c */\nUPDATE SET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT ON CONSTRAINT pk DO\nUPDATE SET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) WHERE deleted_at IS NULL DO\nUPDATE SET email = 'bob';",
        "WITH u AS (SELECT 1 AS id) INSERT INTO users (id) SELECT id FROM u ON CONFLICT (id) DO\nUPDATE SET email = 'bob';",
        "INSERT INTO users (id) SELECT id FROM raw ON CONFLICT (id) DO\nUPDATE SET email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO\nUPDATE SET password = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY\nUPDATE email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY -- c\nUPDATE email = 'bob';",
        "INSERT INTO users SET id = 1 ON DUPLICATE KEY\nUPDATE email = 'bob';",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY\nUPDATE password = 'bob';",
        # BUG-23b: MySQL PARTITION (...) & T-SQL OUTPUT
        "INSERT INTO users PARTITION (p0) SET email = 'bob';",
        "REPLACE INTO users PARTITION (p0) SET email = 'bob';",
        "INSERT INTO users PARTITION (p0) (email) VALUES ('bob');",
        "INSERT INTO users PARTITION (p0) (email) SELECT 'bob';",
        "INSERT INTO users (email) OUTPUT INSERTED.id VALUES ('bob');",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) VALUES ('bob');",
        "INSERT INTO users (email) OUTPUT 'bob', INSERTED.id SELECT email FROM raw;",
    ],
)
def test_t5_r13_egress_blocks_multiline_upsert_partition_and_output_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO\nNOTHING;",
        "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO\nUPDATE SET email = EXCLUDED.email;",
        "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY\nUPDATE email = VALUES(email);",
        "INSERT INTO users PARTITION (p0) (email) SELECT email FROM raw;",
        "INSERT INTO users PARTITION (p0) SET email = raw.email;",
        "INSERT INTO users (email) OUTPUT INSERTED.id SELECT email FROM raw;",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) SELECT email FROM raw;",
    ],
)
def test_t5_r13_egress_allows_benign_multiline_upsert_partition_and_output(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r13_egress_splits_cleanly_after_do_nothing_before_standalone_update():
    from lineage.extractors.model_assisted.egress import _mask_sql_comments, _split_sql_statements

    sql = "INSERT INTO users (id) VALUES (1) ON CONFLICT (id) DO\nNOTHING\nUPDATE t SET x = 1;"
    masked = _mask_sql_comments(sql, mask_line_comments=True)
    spans = _split_sql_statements(masked, sql)
    assert len(spans) == 2
    assert masked[spans[0][0] : spans[0][1]].strip().endswith("NOTHING")
    assert masked[spans[1][0] : spans[1][1]].strip().startswith("UPDATE")


@pytest.mark.parametrize(
    "schema_path,content",
    [
        ("prod.tfvars.json", '{"db_host": "prod.internal"}'),
        (".docker/config.json", '{"credsStore": "osxkeychain"}'),
        ("secrets.json", '{"internal_flag": "true"}'),
        (".env.json", '{"APP_ENV": "prod"}'),
    ],
)
def test_t5_r13_egress_blocks_forbidden_file_patterns_in_schemas(schema_path: str, content: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={schema_path: content},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "schema_path,content",
    [
        ("schema.sql", "CREATE TABLE users (id INT PRIMARY KEY);"),
        ("models/users.yml", "models:\n  - name: users\n"),
        ("openapi.yaml", "openapi: 3.1.0\ninfo:\n  title: Users\n  version: 1.0.0\n"),
        ("schema.json", '{"type": "object", "properties": {"id": {"type": "integer"}}}'),
    ],
)
def test_t5_r13_egress_allows_valid_schema_paths(schema_path: str, content: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={schema_path: content},
        )
    )


def test_t5_r13_egress_linear_scaling_unclosed_lbracket():
    from lineage.extractors.model_assisted.egress import _rewrite_mysql_values_col_refs

    def _measure(schema: str, *, allow_violation: bool = False) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            if allow_violation:
                try:
                    validate_egress_request(req)
                except EgressPolicyViolation:
                    pass
            else:
                validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    cases = [
        ("unclosed_lbracket_insert", "INSERT INTO [a " * 2000, "INSERT INTO [a " * 8000, False),
        (
            "unclosed_lbracket_values_col",
            "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = " + ("VALUES([a) + " * 2000) + "raw.email;",
            "INSERT INTO users (id) VALUES (1) ON DUPLICATE KEY UPDATE email = " + ("VALUES([a) + " * 8000) + "raw.email;",
            True,
        ),
    ]
    for label, s2k, s8k, allow_violation in cases:
        dt2k = _measure(s2k, allow_violation=allow_violation)
        dt8k = _measure(s8k, allow_violation=allow_violation)
        ratio = dt8k / max(dt2k, 1e-4)
        assert dt2k < 0.25, f"{label} n=2000 exceeded budget: {dt2k:.4f}s"
        assert dt8k < 2.0, f"{label} n=8000 exceeded budget: {dt8k:.4f}s"
        assert ratio < 5.5, f"{label} non-linear scaling: 2k={dt2k:.4f}s, 8k={dt8k:.4f}s, ratio={ratio:.2f}x"

    def _measure_rewrite(rhs: str) -> float:
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            _rewrite_mysql_values_col_refs(rhs)
            best = min(best, time.perf_counter() - t0)
        return best

    rw2k = _measure_rewrite("VALUES([a) + " * 2000)
    rw8k = _measure_rewrite("VALUES([a) + " * 8000)
    rw_ratio = rw8k / max(rw2k, 1e-4)
    assert rw2k < 0.25, f"rewrite_values n=2000 exceeded budget: {rw2k:.4f}s"
    assert rw8k < 2.0, f"rewrite_values n=8000 exceeded budget: {rw8k:.4f}s"
    assert rw_ratio < 5.5, f"rewrite_values non-linear scaling: 2k={rw2k:.4f}s, 8k={rw8k:.4f}s, ratio={rw_ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 14 Regression Tests (T-SQL OUTPUT ... INTO (SELECT/VALUES/WITH) & PARTITION ([a) O(N))
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) (SELECT 'bob');",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (SELECT 'bob');",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) (VALUES ('bob'));",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) ((SELECT 'bob'));",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) (WITH c AS (SELECT 'bob') SELECT * FROM c);",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (WITH c AS (SELECT 'bob') SELECT * FROM c);",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO dbo.audit_log (id) (SELECT 'bob');",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO #tmp (id) (VALUES ('bob'));",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO ##global (id) ((VALUES ('bob')));",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO [dbo].[audit] ([id]) (SELECT 'bob');",
    ],
)
def test_t5_r14_egress_blocks_tsql_output_into_parenthesized_query_sources(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) (SELECT email FROM raw);",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (SELECT email FROM raw);",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO @audit (id) (WITH c AS (SELECT email FROM raw) SELECT * FROM c);",
    ],
)
def test_t5_r14_egress_allows_benign_tsql_output_into_parenthesized_select_col_refs(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r14_egress_linear_scaling_partition_unclosed_lbracket_and_lparen():
    def _measure(schema: str) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    cases = [
        (
            "partition_lbracket",
            "INSERT INTO users PARTITION ([a) " * 2000,
            "INSERT INTO users PARTITION ([a) " * 8000,
        ),
        (
            "partition_lbracket_set",
            ("INSERT INTO users PARTITION ([a) " * 2000) + "SET",
            ("INSERT INTO users PARTITION ([a) " * 8000) + "SET",
        ),
        (
            "partition_lbracket_rbracket",
            ("INSERT INTO users PARTITION ([a) " * 2000) + "]",
            ("INSERT INTO users PARTITION ([a) " * 8000) + "]",
        ),
        (
            "partition_lparen",
            "INSERT INTO users PARTITION (a " * 2000,
            "INSERT INTO users PARTITION (a " * 8000,
        ),
    ]
    for label, s2k, s8k in cases:
        dt2k = _measure(s2k)
        dt8k = _measure(s8k)
        ratio = dt8k / max(dt2k, 1e-4)
        assert dt2k < 0.25, f"{label} n=2000 exceeded budget: {dt2k:.4f}s"
        assert dt8k < 2.0, f"{label} n=8000 exceeded budget: {dt8k:.4f}s"
        assert ratio < 5.5, f"{label} non-linear scaling: 2k={dt2k:.4f}s, 8k={dt8k:.4f}s, ratio={ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 15 Regression Tests (T-SQL .. Omitted-Schema Qualifiers)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO db..audit (id) (SELECT 'bob');",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO db..audit VALUES ('bob');",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO tempdb..#tmp (id) VALUES ('bob');",
        "INSERT INTO db..users (email) VALUES ('bob');",
        "INSERT INTO srv.db..users (email) VALUES ('bob');",
        "INSERT INTO db..users SET email = 'bob';",
        "INSERT INTO [db]..[users] (email) VALUES ('bob');",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO srv.db..#tmp (id) VALUES ('bob');",
        "INSERT INTO db .. audit (email) VALUES ('bob');",
        "INSERT INTO srv..dbo.users (email) VALUES ('bob');",
    ],
)
def test_t5_r15_egress_blocks_tsql_two_dot_omitted_schema_qualifiers(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO db..users (email) SELECT email FROM raw;",
        "INSERT INTO users (email) OUTPUT INSERTED.id INTO db..audit (id) SELECT email FROM raw;",
        "INSERT INTO srv.db..users (email) SELECT email FROM raw..source;",
    ],
)
def test_t5_r15_egress_allows_benign_tsql_two_dot_column_selects(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r15_skip_sql_table_name_two_dot_bounds_and_invalid_dots():
    from lineage.extractors.model_assisted.egress import _skip_sql_table_name

    for valid in ("db..audit", "srv.db..users", "tempdb..#tmp", "[db]..[users]", "db .. audit", "srv.db..#tmp"):
        s = f" {valid} (id)"
        end = _skip_sql_table_name(s, 0, len(s), [False], [-1, -2])
        assert end == 1 + len(valid), f"Expected end after {valid!r}, got {end}"

    for invalid in ("db...audit", "db..", "db.", "..audit", "db..schema..tbl", "db.. .audit"):
        s = f" {invalid} (id)"
        end = _skip_sql_table_name(s, 0, len(s), [False], [-1, -2])
        assert end == -1, f"Expected -1 for invalid {invalid!r}, got {end}"


# ---------------------------------------------------------------------------
# Iteration 16 Regression Tests (BUG-24a..d: Backtick/Bracket Identifiers, Aliased INSERT, MERGE, WHERE)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (`a;b`, email) VALUES (1, 'bob');",
        "INSERT INTO users (`a``;b`, email) VALUES (1, 'bob');",
        "INSERT INTO users ([a;b], email) VALUES (1, 'bob');",
        "INSERT INTO users ([a]];b], email) VALUES (1, 'bob');",
        "INSERT INTO `a;b` SET email = 'bob';",
        "INSERT INTO [a;b] SET email = 'bob';",
        "INSERT INTO users (`a--`, email) \nVALUES (1, 'bob');",
        "INSERT INTO users ([a--], email) \nVALUES (1, 'bob');",
        "INSERT INTO users (`a/*`, email) VALUES (1, 'bob') SELECT '*/';",
        "INSERT INTO users ([a/*], email) VALUES (1, 'bob') SELECT '*/';",
        "INSERT INTO users (email) SELECT `a from b`, 'bob' FROM raw;",
        "INSERT INTO users (email) SELECT [a from b], 'bob' FROM raw;",
        "INSERT INTO users (email) SELECT `a union b`, 'bob' FROM raw;",
        "INSERT INTO users (email) SELECT `a group b`, 'bob' FROM raw;",
        "INSERT INTO users (email) SELECT `a order b`, 'bob' FROM raw;",
        "INSERT INTO users (email) SELECT `a limit b`, 'bob' FROM raw;",
        "INSERT INTO users (email) SELECT `a into b`, 'bob' FROM raw;",
        "INSERT INTO users (email) (SELECT `a)b`, 'bob' FROM raw);",
        "INSERT INTO users (email) (SELECT [a)b], 'bob' FROM raw);",
        "INSERT INTO users (email) WITH c AS (SELECT `a)b`, 'bob' FROM raw) SELECT * FROM c;",
        "INSERT INTO users (ssn) SELECT ARRAY[123456789];",
        "INSERT INTO users (ssn) SELECT ARRAY [123456789];",
        "INSERT INTO t (tags) VALUES (ARRAY['x]y']); INSERT INTO users (email) VALUES ('bob');",
        "COPY `tbl;a` (`col;b`, email) FROM stdin;\n1\tbob_val\n\\.",
        "COPY [tbl;a] ([col;b], email) FROM stdin;\n1\tbob_val\n\\.",
    ],
)
def test_t5_r16_egress_blocks_backtick_and_bracket_identifier_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users (`email`) SELECT `a from b` FROM raw;",
        "INSERT INTO users ([email]) SELECT [a from b] FROM raw;",
        "INSERT INTO users (email) SELECT arr[1] FROM raw;",
        "INSERT INTO users (email) SELECT tbl.arr[1] FROM raw;",
        "INSERT INTO users (email) SELECT (arr)[1] FROM raw;",
        "INSERT INTO users (email) SELECT arr[1][2] FROM raw;",
        'INSERT INTO users (email) SELECT "arr"[1] FROM raw;',
        "INSERT INTO users (email) SELECT `arr`[1] FROM raw;",
        "INSERT INTO users (email) SELECT [arr][1] FROM raw;",
    ],
)
def test_t5_r16_egress_allows_benign_backtick_bracket_and_array_subscripts(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users AS u (email) VALUES ('bob');",
        "INSERT INTO users AS u (email) SELECT 'bob' FROM raw;",
        'INSERT INTO users AS "u" (email) VALUES (\'bob\');',
        "INSERT INTO users AS `u` (email) VALUES ('bob');",
        "INSERT INTO users AS [u] (email) VALUES ('bob');",
        "INSERT INTO db..users AS u (email) VALUES ('bob');",
        "INSERT INTO users u (email) VALUES ('bob');",
        "INSERT INTO users PARTITION (p0) AS u (email) VALUES ('bob');",
        "INSERT INTO users AS u PARTITION (p0) (email) VALUES ('bob');",
        "REPLACE INTO users AS u (email) VALUES ('bob');",
        "INSERT INTO users AS u SET email = 'bob';",
    ],
)
def test_t5_r16_egress_blocks_aliased_insert_and_replace_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users AS u (email) SELECT email FROM raw;",
        "INSERT INTO db..users AS u (email) SELECT email FROM raw;",
        "INSERT INTO users u (email) SELECT email FROM raw;",
        "REPLACE INTO users AS u SET email = raw.email;",
    ],
)
def test_t5_r16_egress_allows_benign_aliased_insert_and_replace(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


@pytest.mark.parametrize(
    "sql_payload",
    [
        "MERGE INTO users USING src ON users.id = src.id WHEN NOT MATCHED THEN INSERT (email) VALUES ('bob');",
        "MERGE INTO users USING src ON users.id = src.id WHEN NOT MATCHED BY TARGET THEN INSERT (email) VALUES ('bob');",
        "MERGE INTO users AS u USING src AS s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES ('bob');",
        "MERGE users u USING src s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES ('bob');",
        "MERGE INTO [db]..[users] AS [u] USING [src] AS [s] ON [u].id = [s].id WHEN NOT MATCHED THEN INSERT ([email]) VALUES ('bob');",
        "MERGE INTO users USING src ON users.id = src.id WHEN NOT MATCHED THEN INSERT (email) VALUES ROW ('bob');",
        "MERGE INTO tbl USING src ON tbl.id = src.id WHEN MATCHED THEN UPDATE SET email = 'bob';",
        "MERGE INTO tbl USING src ON tbl.id = src.id WHEN MATCHED THEN UPDATE SET email = CASE WHEN 1=1 THEN 'bob' ELSE src.email END;",
        "MERGE INTO tbl USING src ON tbl.id = src.id WHEN MATCHED THEN UPDATE SET x = CASE WHEN 1=1 THEN 1 END, email = 'bob';",
        "MERGE INTO users u\nUSING src s ON u.id = s.id\nWHEN MATCHED THEN\nUPDATE SET email = 'bob'\nWHEN NOT MATCHED THEN\nINSERT (id)\nVALUES (s.id);",
        "WITH s AS (SELECT id, 'bob' AS email FROM raw) MERGE INTO users u USING s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
    ],
)
def test_t5_r16_egress_blocks_merge_insert_and_update_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "MERGE INTO users USING src ON users.id = src.id WHEN NOT MATCHED THEN INSERT (email) VALUES (src.email);",
        "MERGE INTO tbl USING src ON tbl.id = src.id WHEN MATCHED THEN UPDATE SET email = src.email WHEN NOT MATCHED THEN INSERT (email) VALUES (src.email);",
        "MERGE INTO users USING src ON users.id = src.id WHEN NOT MATCHED THEN INSERT DEFAULT VALUES;",
        "MERGE INTO users USING src ON users.id = src.id WHEN NOT MATCHED THEN INSERT (email) DEFAULT VALUES;",
        "MERGE INTO users u USING (SELECT id, email FROM raw WHERE active = 1) AS s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "MERGE INTO users u\nUSING src s ON u.id = s.id\nWHEN MATCHED THEN\nUPDATE SET email = s.email\nWHEN NOT MATCHED THEN\nINSERT (email)\nVALUES (s.email);",
    ],
)
def test_t5_r16_egress_allows_benign_merge_column_refs(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r16_egress_handles_where_without_from_accurately():
    for allowed_sql in (
        "INSERT INTO users (email) SELECT email WHERE id = 1;",
        "WITH c AS (SELECT email WHERE id = 1) INSERT INTO users (email) SELECT * FROM c;",
    ):
        validate_egress_request(
            EgressRequest(
                endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
                model_name="anthropic.claude-3",
                prompt_version="v1",
                unit_urn="unit://git/r/a.py",
                source_files={"a.py": "x=1\n"},
                schemas={"s.sql": allowed_sql},
            )
        )

    for blocked_sql in (
        "INSERT INTO users (email) SELECT 'bob' WHERE id = 1;",
        "INSERT INTO users (ssn) SELECT 123456789 WHERE id = 1;",
        "INSERT INTO users (email) SELECT `where`, 'bob' FROM raw;",
        "WITH c AS (SELECT 'bob' WHERE id = 1) INSERT INTO users (email) SELECT * FROM c;",
    ):
        with pytest.raises(EgressPolicyViolation):
            validate_egress_request(
                EgressRequest(
                    endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
                    model_name="anthropic.claude-3",
                    prompt_version="v1",
                    unit_urn="unit://git/r/a.py",
                    source_files={"a.py": "x=1\n"},
                    schemas={"s.sql": blocked_sql},
                )
            )


def test_t5_r16_egress_linear_scaling_backtick_bracket_and_merge():
    def _measure(schema: str) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    cases = [
        ("unclosed_backtick", "INSERT INTO users (`a " * 2000, "INSERT INTO users (`a " * 8000),
        (
            "unclosed_backtick_cmt",
            ("INSERT INTO users (`a " * 2000) + " /* c */",
            ("INSERT INTO users (`a " * 8000) + " /* c */",
        ),
        ("unclosed_bracket", "INSERT INTO users ([a " * 2000, "INSERT INTO users ([a " * 8000),
        (
            "unclosed_bracket_cmt",
            ("INSERT INTO users ([a " * 2000) + " /* c */",
            ("INSERT INTO users ([a " * 8000) + " /* c */",
        ),
        (
            "unclosed_bracket_select",
            "INSERT INTO users (email) SELECT [a " * 2000,
            "INSERT INTO users (email) SELECT [a " * 8000,
        ),
        (
            "repeat_bracket_from",
            "INSERT INTO users (email) SELECT [a from b] " * 2000,
            "INSERT INTO users (email) SELECT [a from b] " * 8000,
        ),
        (
            "repeat_backtick_from",
            "INSERT INTO users (email) SELECT `a from b` " * 2000,
            "INSERT INTO users (email) SELECT `a from b` " * 8000,
        ),
        (
            "merge_values_benign",
            "MERGE INTO u USING s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email) " * 2000,
            "MERGE INTO u USING s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email) " * 8000,
        ),
        (
            "merge_values_unclosed",
            "MERGE INTO u USING s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES ( " * 2000,
            "MERGE INTO u USING s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES ( " * 8000,
        ),
        (
            "merge_update_set_benign",
            "MERGE INTO u USING s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email " * 2000,
            "MERGE INTO u USING s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email " * 8000,
        ),
    ]
    for label, s2k, s8k in cases:
        dt2k = _measure(s2k)
        dt8k = _measure(s8k)
        ratio = dt8k / max(dt2k, 0.05)
        assert dt8k < 2.0, f"{label} n=8000 exceeded budget: {dt8k:.4f}s"
        assert ratio < 5.5, f"{label} non-linear scaling: 2k={dt2k:.4f}s, 8k={dt8k:.4f}s, ratio={ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 17 Regression Tests (BUG-24c-1..2: Multiline WITH...MERGE & MERGE UPDATE SET from WITH/USING)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        # BUG-24c-1: multiline WITH ... \n MERGE ...
        "WITH s AS (SELECT id, 'bob' AS email FROM raw)\nMERGE INTO users u USING s ON u.id = s.id\nWHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "WITH s AS (SELECT id, 'bob' AS email FROM raw)\nMERGE INTO users u USING s ON u.id = s.id\nWHEN MATCHED THEN UPDATE SET email = s.email;",
        "WITH a AS (SELECT 1 AS id),\nb AS (SELECT id, 'bob' AS email FROM raw)\nMERGE INTO users u USING b ON u.id = b.id\nWHEN MATCHED THEN UPDATE SET u.email = b.email;",
        # BUG-24c-2: singleline & multiline MERGE ... WHEN MATCHED THEN UPDATE SET from WITH/USING
        "WITH s AS (SELECT id, 'bob' AS email FROM raw) MERGE INTO users u USING s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email;",
        "MERGE INTO users u USING (SELECT id, 'bob' AS email FROM raw) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email;",
        "MERGE INTO users u USING (SELECT id, 'bob' AS email FROM raw) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET u.email = s.email;",
        "MERGE INTO users u USING (SELECT id, 'bob' AS email FROM raw) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET [u].[email] = s.email;",
        "MERGE INTO users u USING (SELECT id, a, 'bob' AS email FROM raw) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET (u.a, u.email) = (s.a, s.email);",
        "MERGE INTO users u USING (SELECT id, 'bob' AS email FROM raw) s ON u.id = s.id WHEN NOT MATCHED BY SOURCE THEN UPDATE SET email = s.email;",
        "MERGE INTO users u USING (SELECT id, name, 'bob' AS email FROM raw) s ON u.id = s.id WHEN MATCHED AND u.x = 1 THEN UPDATE SET name = s.name WHEN MATCHED AND u.x = 2 THEN UPDATE SET u.email = s.email;",
        # Subsequent standalone MERGE or COPY after WITH...\nMERGE
        "WITH s AS (SELECT id, email FROM raw)\nMERGE INTO users u USING s ON u.id = s.id WHEN MATCHED THEN DELETE\nCOPY users (email) FROM stdin;\nbob_val\n\\.",
    ],
)
def test_t5_r17_egress_blocks_multiline_with_merge_and_merge_update_set_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "WITH s AS (SELECT id, email FROM raw)\nMERGE INTO users u USING s ON u.id = s.id\nWHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "WITH s AS (SELECT id, email FROM raw)\nMERGE INTO users u USING s ON u.id = s.id\nWHEN MATCHED THEN UPDATE SET email = s.email;",
        "MERGE INTO users u USING (SELECT id, email FROM raw WHERE active = 1) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email;",
        "MERGE INTO users u USING (SELECT id, a, email FROM raw WHERE active = 1) s ON u.id = s.id WHEN MATCHED AND u.x = 1 THEN UPDATE SET u.email = s.email WHEN MATCHED AND u.x = 2 THEN UPDATE SET (u.a, u.email) = (s.a, s.email) WHEN NOT MATCHED BY SOURCE THEN UPDATE SET email = raw.email;",
    ],
)
def test_t5_r17_egress_allows_benign_multiline_with_merge_and_merge_update_set(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r17_egress_splits_with_merge_together_and_subsequent_merge_separately():
    from lineage.extractors.model_assisted.egress import _mask_sql_comments, _split_sql_statements

    sql = (
        "WITH s AS (SELECT id, email FROM raw)\n"
        "MERGE INTO users u USING s ON u.id = s.id WHEN MATCHED THEN DELETE\n"
        "MERGE INTO other o USING src s ON o.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);"
    )
    masked = _mask_sql_comments(sql, mask_line_comments=True)
    spans = _split_sql_statements(masked, sql)
    assert len(spans) == 2
    assert masked[spans[0][0] : spans[0][1]].strip().startswith("WITH")
    assert "MERGE INTO users" in masked[spans[0][0] : spans[0][1]]
    assert masked[spans[1][0] : spans[1][1]].strip().startswith("MERGE INTO other")


def test_t5_r17_egress_linear_scaling_multi_when_matched_merge_update_set():
    def _measure(schema: str) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    single_merge_prefix = "MERGE INTO users u USING (SELECT id, email FROM raw WHERE active = 1) s ON u.id = s.id "
    when_clause = "WHEN MATCHED THEN UPDATE SET u.email = s.email "
    with_merge_stmt = (
        "WITH s AS (SELECT id, email FROM raw)\n"
        "MERGE INTO users u USING s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email; "
    )

    cases = [
        (
            "multi_when_matched_single_merge",
            single_merge_prefix + (when_clause * 2000) + ";",
            single_merge_prefix + (when_clause * 8000) + ";",
        ),
        (
            "multiline_with_merge_repeated",
            with_merge_stmt * 500,
            with_merge_stmt * 2000,
        ),
    ]
    for label, s_small, s_large in cases:
        dt_small = _measure(s_small)
        dt_large = _measure(s_large)
        ratio = dt_large / max(dt_small, 1e-4)
        assert dt_small < 0.25, f"{label} small exceeded budget: {dt_small:.4f}s"
        assert dt_large < 2.0, f"{label} 4x exceeded budget: {dt_large:.4f}s"
        assert ratio < 5.5, f"{label} non-linear scaling: small={dt_small:.4f}s, 4x={dt_large:.4f}s, ratio={ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 18 Regression Tests (BUG-24c-3: MERGE with USING/WITH (VALUES ...))
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        # USING (VALUES ...) with UPDATE SET and INSERT ... VALUES
        "MERGE INTO users u USING (VALUES (1, 'bob')) AS s(id, email) ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email;",
        "MERGE INTO users u USING (VALUES (1, 'bob')) AS s(id, email) ON u.id = s.id WHEN MATCHED THEN UPDATE SET u.email = s.email;",
        "MERGE INTO users u USING (VALUES (1, 'bob')) AS s(id, email) ON u.id = s.id WHEN MATCHED THEN UPDATE SET [u].[email] = s.email;",
        "MERGE INTO users u USING (VALUES (1, 'bob', 'a')) AS s(id, email, a) ON u.id = s.id WHEN MATCHED THEN UPDATE SET (u.a, u.email) = (s.a, s.email);",
        "MERGE INTO users u USING (VALUES (1, 'bob')) AS s(id, email) ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "MERGE INTO users u USING (VALUES (1, 'bob')) AS s(id, email) ON u.id = s.id WHEN NOT MATCHED THEN INSERT ([email]) VALUES (s.email);",
        "MERGE INTO users u USING (VALUES (1, 'bob')) AS s(id, email) ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) ROW (s.email);",
        "MERGE INTO users u USING (VALUES (1, 'bob')) AS s(id, email) ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) (SELECT s.email);",
        "MERGE INTO users u USING (VALUES ROW(1, 'bob')) AS s(id, email) ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        # WITH ... AS (VALUES ...) with singleline and multiline MERGE
        "WITH s(id, email) AS (VALUES (1, 'bob')) MERGE INTO users u USING s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email;",
        "WITH s(id, email) AS (VALUES (1, 'bob')) MERGE INTO users u USING s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "WITH s(id, email) AS (VALUES (1, 'bob'))\nMERGE INTO users u USING s ON u.id = s.id\nWHEN MATCHED THEN UPDATE SET [u].[email] = s.email;",
        "WITH s(id, email) AS (VALUES (1, 'bob'))\nMERGE INTO users u USING s ON u.id = s.id\nWHEN NOT MATCHED THEN INSERT (u.email) VALUES (s.email);",
        # Nested VALUES inside SELECT * FROM (VALUES ...) and UNION VALUES
        "MERGE INTO users u USING (SELECT * FROM (VALUES (1, 'bob')) AS v(id, email)) AS s ON u.id = s.id WHEN MATCHED THEN UPDATE SET u.email = s.email;",
        "MERGE INTO users u USING (SELECT id, email FROM raw WHERE id = 1 UNION VALUES (2, 'bob')) AS s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
    ],
)
def test_t5_r18_egress_blocks_merge_with_nested_values_bypasses(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "MERGE INTO users u USING src s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "MERGE INTO users u USING src s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email;",
        "MERGE INTO users u USING values_tbl s ON u.id = s.id WHEN MATCHED THEN UPDATE SET email = s.email WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "WITH s(id, email) AS (SELECT id, email FROM raw)\nMERGE INTO users u USING s ON u.id = s.id\nWHEN MATCHED THEN UPDATE SET email = s.email\nWHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "MERGE INTO users u USING (VALUES (1, 'ok')) AS s(id, name) ON u.id = s.id WHEN MATCHED THEN UPDATE SET name = s.name;",
    ],
)
def test_t5_r18_egress_allows_benign_merge_controls(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r18_egress_linear_scaling_merge_nested_values():
    def _measure(schema: str) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            validate_egress_request(req)
            best = min(best, time.perf_counter() - t0)
        return best

    using_values_prefix = "MERGE INTO users u USING (VALUES (1, 'ok')) AS s(id, name) ON u.id = s.id "
    when_name_clause = "WHEN MATCHED THEN UPDATE SET name = s.name "
    with_values_merge_stmt = (
        "WITH s(id, name) AS (VALUES (1, 'ok'))\n"
        "MERGE INTO users u USING s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (name) VALUES (s.name); "
    )
    values_tbl_merge_clause = (
        "MERGE INTO users u USING values_tbl s ON u.id = s.id "
        "WHEN MATCHED THEN UPDATE SET email = s.email "
        "WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email) "
    )

    cases = [
        (
            "merge_using_nested_values_many_when",
            using_values_prefix + (when_name_clause * 2000) + ";",
            using_values_prefix + (when_name_clause * 8000) + ";",
        ),
        (
            "with_values_multiline_merge_repeated",
            with_values_merge_stmt * 500,
            with_values_merge_stmt * 2000,
        ),
        (
            "merge_values_tbl_sensitive_email",
            values_tbl_merge_clause * 1000,
            values_tbl_merge_clause * 4000,
        ),
    ]
    for label, s_small, s_large in cases:
        dt_small = _measure(s_small)
        dt_large = _measure(s_large)
        ratio = dt_large / max(dt_small, 0.05)
        assert dt_large < 2.0, f"{label} 4x exceeded budget: {dt_large:.4f}s"
        assert ratio < 5.5, f"{label} non-linear scaling: small={dt_small:.4f}s, 4x={dt_large:.4f}s, ratio={ratio:.2f}x"


# ---------------------------------------------------------------------------
# Iteration 19 Regression Tests (BUG-25a..b: Unprefixed [...] Array Literals & ['x]y'] Desync)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql_payload",
    [
        # BUG-25a: statement-boundary desync & quote-smuggling via ['x]y']
        "INSERT INTO t (tags) SELECT ['x]y'] FROM raw; INSERT INTO users (email) VALUES ('bob');",
        "INSERT INTO t (tags) VALUES (['x]y']); INSERT INTO users (email) VALUES ('bob');",
        "INSERT INTO t (tags) SELECT ['x]y'] FROM raw; COPY users (email) FROM stdin;\nbob_val\n\\.",
        "INSERT INTO t (tags) SELECT [col || 'x]y'] FROM raw; INSERT INTO users (email) VALUES ('bob');",
        "INSERT INTO t (tags) SELECT [E'x]y'] FROM raw; INSERT INTO users (email) VALUES ('bob');",
        "INSERT INTO t (tags) SELECT [$$x]y$$] FROM raw; INSERT INTO users (email) VALUES ('bob');",
        "INSERT INTO users (email) VALUES (['x]y']);",
        "INSERT INTO users (email) OUTPUT ['x]y'] INTO @audit (id) SELECT email FROM raw;",
        "MERGE INTO users u USING src s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (['x]y)z']);",
        "INSERT INTO users SET tags = ['x]y'], email = 'bob';",
        # BUG-25b: unprefixed [...] array literal constructors in SELECT / SET / MERGE
        "INSERT INTO users (email) SELECT ['bob'] FROM raw;",
        "INSERT INTO users (email) SELECT ['bob'];",
        "INSERT INTO users (email) SELECT ['a', 'bob'] FROM raw;",
        "INSERT INTO users (email) SELECT [1, 'bob'] FROM raw;",
        "INSERT INTO users (email) SELECT [col, 'bob'] FROM raw;",
        "INSERT INTO users (email) SELECT ['bob'][0] FROM raw;",
        "INSERT INTO users (email) SELECT (['bob'])[1] FROM raw;",
        "INSERT INTO users (ssn) SELECT [123456789] FROM raw;",
        "INSERT INTO users (ssn) SELECT [123456789, 987654321] FROM raw;",
        "INSERT INTO users (ssn) SELECT [-42] FROM raw;",
        "INSERT INTO users (ssn) SELECT [1.5] FROM raw;",
        "INSERT INTO users (ssn) SELECT [123456789::text] FROM raw;",
        "INSERT INTO users (ssn) SELECT [123456789 + 1] FROM raw;",
        "INSERT INTO users (ssn) SELECT [CAST(123456789 AS INT)] FROM raw;",
        "INSERT INTO users (ssn) SELECT DISTINCT[123456789] FROM raw;",
        "INSERT INTO users (email) SELECT [TRUE, 'bob'] FROM raw;",
        "INSERT INTO users (email) SELECT ['bob' /* ] */] FROM raw;",
        "INSERT INTO users (email) SELECT [ /* c */ 'bob' ] FROM raw;",
        "INSERT INTO users (email) SELECT [ /* ] */ 'bob' ] FROM raw;",
        "INSERT INTO users (email) SELECT [-- c\n 'bob'] FROM raw;",
        "INSERT INTO users (ssn) SELECT [123456789 /* ] */] FROM raw;",
        "INSERT INTO users (email) SELECT [['x]y']] FROM raw;",
        "INSERT INTO users (email) SELECT [ ['bob'] ] FROM raw;",
        "INSERT INTO users (email) SELECT ['a]]b', 'bob'] FROM raw;",
        "INSERT INTO users (email) SELECT ['a''b'] FROM raw;",
        "INSERT INTO users SET email = ['bob'];",
        "INSERT INTO users SET email = [col, 'bob'];",
        "INSERT INTO users SET email = ARRAY[col, 'bob'];",
        "INSERT INTO users SET col = [a, email = 'bob';",
        "MERGE INTO users u USING (SELECT ['bob'] AS email) s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.email);",
        "MERGE INTO users u USING src s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (['bob']);",
        "MERGE INTO users u USING (SELECT [123456789] AS ssn) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET u.ssn = s.ssn;",
        "INSERT INTO users ([email]) SELECT [/*] FROM raw; INSERT INTO users (email) VALUES ('bob'); SELECT [*/] FROM raw;",
    ],
)
def test_t5_r19_egress_blocks_unprefixed_array_literals_and_rbracket_desync(sql_payload: str):
    req = EgressRequest(
        endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
        model_name="anthropic.claude-3",
        prompt_version="v1",
        unit_urn="unit://git/r/a.py",
        source_files={"a.py": "x=1\n"},
        schemas={"s.sql": sql_payload},
    )
    with pytest.raises(EgressPolicyViolation):
        validate_egress_request(req)


@pytest.mark.parametrize(
    "sql_payload",
    [
        "INSERT INTO users ([email]) SELECT [a from b] FROM raw;",
        "INSERT INTO users ([a;b], [email]) SELECT [a;b], [email] FROM raw;",
        "INSERT INTO users ([email]) SELECT [a]]b] FROM raw;",
        "INSERT INTO users ([email]) SELECT [user's_email] FROM raw;",
        "INSERT INTO users ([email]) SELECT [O'Brien] FROM raw;",
        "INSERT INTO users ([email]) SELECT [O'Brien], [D'Angelo] FROM raw;",
        "INSERT INTO users ([a/*], [email]) SELECT [a/*], [email] FROM raw;",
        "INSERT INTO users ([a/*], [b*/]) SELECT [a/*], [b*/] FROM raw;",
        "INSERT INTO users ([a--], [email]) SELECT [a--], [email] FROM raw;",
        "INSERT INTO users ([a)b], [email]) SELECT [a)b], [email] FROM raw;",
        "INSERT INTO users ([email]) SELECT [Address 1] FROM raw;",
        "INSERT INTO users ([email]) SELECT [1st_col] FROM raw;",
        "INSERT INTO users ([email]) SELECT [1 - Overview] FROM raw;",
        "INSERT INTO users ([email]) SELECT [2024 Sales] FROM raw;",
        "INSERT INTO users ([email]) SELECT [Price (USD)] FROM raw;",
        "INSERT INTO users (email) SELECT arr[1] FROM raw;",
        "INSERT INTO users (email) SELECT arr[1][2] FROM raw;",
        "INSERT INTO users (email) SELECT [arr][1] FROM raw;",
        "INSERT INTO users SET [email] = [O'Brien];",
        "MERGE INTO users u USING src s ON u.id = s.id WHEN MATCHED THEN UPDATE SET [email] = s.[O'Brien];",
        "MERGE INTO users u USING src s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (email) VALUES (s.arr[1]);",
    ],
)
def test_t5_r19_egress_allows_benign_tsql_bracket_identifiers_and_subscripts(sql_payload: str):
    validate_egress_request(
        EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": sql_payload},
        )
    )


def test_t5_r19_egress_linear_scaling_unprefixed_arrays_and_unclosed_lbrackets():
    def _measure(schema: str) -> float:
        req = EgressRequest(
            endpoint_url="https://bedrock-runtime.us-east-1.amazonaws.com/model/x",
            model_name="anthropic.claude-3",
            prompt_version="v1",
            unit_urn="unit://git/r/a.py",
            source_files={"a.py": "x=1\n"},
            schemas={"s.sql": schema},
        )
        best = float("inf")
        for _ in range(3):
            t0 = time.perf_counter()
            try:
                validate_egress_request(req)
            except EgressPolicyViolation:
                pass
            best = min(best, time.perf_counter() - t0)
        return best

    cases = [
        (
            "repeat_xy_closed",
            "INSERT INTO users (email) SELECT ['x]y'] " * 2000,
            "INSERT INTO users (email) SELECT ['x]y'] " * 8000,
        ),
        (
            "repeat_bob_closed",
            "INSERT INTO users (email) SELECT ['bob'] " * 2000,
            "INSERT INTO users (email) SELECT ['bob'] " * 8000,
        ),
        (
            "repeat_xy_unclosed",
            "INSERT INTO users (email) SELECT ['x]y' " * 2000,
            "INSERT INTO users (email) SELECT ['x]y' " * 8000,
        ),
        (
            "repeat_a_then_bob",
            ("INSERT INTO users (email) SELECT [a " * 2000) + ", 'bob']",
            ("INSERT INTO users (email) SELECT [a " * 8000) + ", 'bob']",
        ),
        (
            "repeat_obrien",
            "INSERT INTO users ([email]) SELECT [O'Brien] " * 2000,
            "INSERT INTO users ([email]) SELECT [O'Brien] " * 8000,
        ),
        (
            "repeat_open_ws",
            "INSERT INTO users (email) SELECT [ " * 2000,
            "INSERT INTO users (email) SELECT [ " * 8000,
        ),
        (
            "repeat_open_cmt",
            "INSERT INTO users (email) SELECT [ /* c */ " * 2000,
            "INSERT INTO users (email) SELECT [ /* c */ " * 8000,
        ),
        (
            "repeat_unclosed_blk_cmt",
            ("INSERT INTO users (email) SELECT [/*] " * 2000) + "SELECT [*/] ",
            ("INSERT INTO users (email) SELECT [/*] " * 8000) + "SELECT [*/] ",
        ),
        (
            "repeat_nested_blk_cmt",
            ("INSERT INTO users (email) SELECT [/*] " * 2000) + ("SELECT [*/] " * 2000),
            ("INSERT INTO users (email) SELECT [/*] " * 8000) + ("SELECT [*/] " * 8000),
        ),
        (
            "repeat_line_cmt_nl",
            ("INSERT INTO users (email) SELECT [ -- " * 2000) + "\n",
            ("INSERT INTO users (email) SELECT [ -- " * 8000) + "\n",
        ),
        (
            "repeat_set_unclosed_br",
            ("INSERT INTO users SET col = [a " * 2000) + ", email = 'bob';",
            ("INSERT INTO users SET col = [a " * 8000) + ", email = 'bob';",
        ),
    ]
    for label, s_small, s_large in cases:
        dt_small = _measure(s_small)
        dt_large = _measure(s_large)
        ratio = dt_large / max(dt_small, 0.05)
        assert dt_large < 2.0, f"{label} 4x exceeded budget: {dt_large:.4f}s"
        assert ratio < 5.5, f"{label} non-linear scaling: small={dt_small:.4f}s, 4x={dt_large:.4f}s, ratio={ratio:.2f}x"






