"""Unit and contract tests for WP-33 PR bot service (src/lineage/services/pr_bot/)."""
from __future__ import annotations

import json
from pathlib import Path
from urllib.error import URLError

import pytest
import yaml

from lineage.evidence import prepare_event
from lineage.merge import MergeEngine
from lineage.reconcile import Reconciler
from lineage.services.impact import ImpactService
from lineage.services.pr_bot import (
    GitHubPRTwin,
    PRCommentProvider,
    evaluate_pr,
    format_impact_comment,
    handle_dispute,
    post_impact_comment,
    replay_change_corpus,
    run_pr_check,
    submit_feedback,
)
from lineage.services.pr_bot.__main__ import main as pr_bot_main

ROOT = Path(__file__).resolve().parents[1]


def _sample_report() -> dict:
    return {
        "as_of": "2026-11-27T12:00:00Z",
        "overlay": {"repository": "opentelemetry-demo", "pr": 133},
        "changes": [
            {
                "element": "kafka://otel-demo/orders#shipping_address.zip_code",
                "kind": "retyped",
                "from": "int32",
                "to": "string",
                "class": "breaking",
            }
        ],
        "downstream": [
            {
                "hop": 1,
                "impact": "value",
                "target": {
                    "urn": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
                    "owner": "team-finance-data",
                    "tier": 3,
                    "personal": True,
                },
                "via": {
                    "from": "kafka://otel-demo/orders#shipping_address.zip_code",
                    "to": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
                    "type": "DERIVES",
                    "state": "confirmed",
                    "confidence": 0.95,
                },
            },
            {
                "hop": 2,
                "impact": "row_set",
                "target": {
                    "urn": "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value",
                    "owner": "team-finance-data",
                    "tier": 3,
                    "personal": False,
                },
                "via": {
                    "from": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_order_items#quantity",
                    "to": "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value",
                    "type": "DERIVES",
                    "state": "probable",
                    "confidence": 0.72,
                },
            },
        ],
        "gate": {
            "mode": "warn",
            "result": "warn",
            "reasons": ["orders.contract.yaml (BACKWARD_TRANSITIVE): retyped zip_code"],
        },
    }


def test_format_and_post_comment_separates_value_and_row_set_with_dispute_actions(tmp_path: Path):
    report = _sample_report()
    formatted = format_impact_comment(report)
    assert len(formatted["value_impact"]) == 1
    assert len(formatted["row_set_impact"]) == 1
    assert formatted["value_impact"][0]["personal"] is True
    assert all(action["action"] == "this is wrong" for action in formatted["dispute_actions"])
    assert "Value Impact" in formatted["markdown"]
    assert "Row-Set Impact" in formatted["markdown"]
    assert "this is wrong" in formatted["markdown"]

    twin = GitHubPRTwin(state_path=tmp_path / "twin.json")
    assert isinstance(twin, PRCommentProvider)
    posted = post_impact_comment(pr=133, impact_report=report, out_dir=tmp_path / "out", provider=twin)
    assert posted["posted"] is True
    assert len(twin.list_comments("opentelemetry-demo", 133)) == 1
    assert len(twin.get_check_runs("opentelemetry-demo", 133)) == 1
    comment_json = json.loads((tmp_path / "out/comment.json").read_text(encoding="utf-8"))
    assert comment_json["posted"] is True
    assert len(comment_json["value_impact"]) == 1
    assert len(comment_json["row_set_impact"]) == 1


def test_github_pr_twin_sqlite_persistence_and_webhooks(tmp_path: Path):
    db_path = tmp_path / "pr_twin.db"
    twin = GitHubPRTwin(state_path=db_path)
    twin.post_comment("opentelemetry-demo", 7, "hello", metadata={"k": "v"})
    twin.set_check_run("opentelemetry-demo", 7, conclusion="neutral", summary="warn")
    twin.emit_webhook("pull_request", {"repository": "opentelemetry-demo", "pr": 7, "action": "opened"})
    twin.record_dispute(7, "a | READS | b", "alice", "this is wrong")

    reloaded = GitHubPRTwin(state_path=db_path)
    assert len(reloaded.list_comments("opentelemetry-demo", 7)) == 1
    assert len(reloaded.get_check_runs("opentelemetry-demo", 7)) == 1


@pytest.mark.parametrize(
    "exc",
    [
        ConnectionError("503 Service Unavailable"),
        TimeoutError("timed out"),
        URLError("connection refused"),
    ],
)
def test_evaluate_pr_fails_open_on_outages_and_records_alm05_alert(tmp_path: Path, exc: Exception):
    def _failing_api(**_kwargs):
        raise exc

    twin = GitHubPRTwin()
    res = run_pr_check(pr=42, api_client=_failing_api, provider=twin, out_dir=tmp_path)
    assert res["exit_code"] == 0
    assert res["merge_blocked"] is False
    assert res["status"] == "unavailable"
    assert res["conclusion"] == "neutral"
    assert "lineage check unavailable" in res["message"].lower()
    assert res["alerts"][0]["code"] == "LINEAGE_CHECK_UNAVAILABLE"

    comment_doc = json.loads((tmp_path / "comment.json").read_text(encoding="utf-8"))
    alerts_doc = json.loads((tmp_path / "alerts.json").read_text(encoding="utf-8"))
    assert comment_doc["message"] == "lineage check unavailable"
    assert alerts_doc[0]["code"] == "LINEAGE_CHECK_UNAVAILABLE"
    assert twin.get_check_runs("opentelemetry-demo", 42)[0]["conclusion"] == "neutral"


def test_evaluate_pr_warn_vs_block_modes():
    blocking_report = _sample_report()
    blocking_report["gate"] = {"mode": "block", "result": "fail", "reasons": ["orders.contract.yaml"]}

    warn_report = _sample_report()
    warn_report["gate"] = {"mode": "warn", "result": "fail", "reasons": ["orders.contract.yaml"]}

    res_warn = evaluate_pr(pr=10, api_client=lambda **_kw: warn_report, mode="warn")
    assert res_warn["exit_code"] == 0
    assert res_warn["merge_blocked"] is False

    res_block = evaluate_pr(pr=11, api_client=lambda **_kw: blocking_report, mode="block")
    assert res_block["exit_code"] == 1
    assert res_block["merge_blocked"] is True
    assert res_block["conclusion"] == "failure"


def test_handle_dispute_drops_to_disputed_candidate_and_queues_reader_owner(tmp_path: Path):
    catalog = yaml.safe_load((ROOT / "fixtures/otel-demo-3.1.0/catalog.yaml").read_text(encoding="utf-8"))
    reconciler_path = tmp_path / "reconcile.json"
    reconciler = Reconciler(state_path=reconciler_path)

    engine = MergeEngine()
    ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T12:00:00Z",
            "producer": "lineage-collectors/access_history@0.1.0",
            "edge": {
                "type": "READS",
                "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                "to": {"namespace": "svc://otel-demo", "name": "load-generator"},
            },
            "evidence": {
                "source": "access_history",
                "observedAt": "2026-11-27T12:00:00Z",
                "rawRef": "archive://test/dispute",
            },
        }
    )
    engine.ingest(ev, recorded_at="2026-11-27T12:00:00Z")

    res = submit_feedback(
        edge_key="kafka://otel-demo/orders | READS | svc://otel-demo/load-generator",
        comment="this is wrong",
        actor="pr-author@otel-demo.invalid",
        catalog=catalog,
        reconciler=reconciler,
        engine=engine,
        at="2026-11-27T12:05:00Z",
    )
    assert res["state"] == "disputed"
    assert res["effective_state"] == "candidate"
    assert res["confidence"] < 0.60
    assert res["owner"] == "team-platform"
    assert res["engine_recorded"] is True
    assert "disagreeing" in res["queue_item"]["reasons"]

    snap = engine.snapshot("2026-11-27T12:05:00Z")
    edge_state = next(iter(snap.values()))
    assert edge_state.state == "candidate"


def test_handle_dispute_accepts_minimal_synthetic_catalog_dict():
    minimal_catalog = {
        "services": {
            "consumer-svc": {"criticality": "high", "owner": "team-consumer"},
        }
    }
    res = handle_dispute(
        edge_key="kafka://otel-demo/orders#zip_code | READS | svc://otel-demo/consumer-svc",
        comment="this is wrong",
        actor="dev@example.invalid",
        catalog=minimal_catalog,
    )
    assert res["state"] == "disputed"
    assert res["owner"] == "team-consumer"


def test_replay_change_corpus_meets_ia8_recall_bar():
    res = replay_change_corpus()
    assert res["status"] == "pass"
    assert res["consumer_recall"] is not None
    assert res["consumer_recall"] >= 0.80


def test_pr_bot_cli_fail_open_without_api_url(tmp_path: Path, capsys):
    rc = pr_bot_main(["--pr", "55", "--out", str(tmp_path)])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "unavailable"
    assert out["merge_blocked"] is False
    assert (tmp_path / "comment.json").exists()
    assert (tmp_path / "alerts.json").exists()


def test_call_api_client_url_encodes_hash_fragment_and_mode_block_overrides_warn_gate(monkeypatch):
    seen_urls: list[str] = []

    class _FakeResp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self) -> bytes:
            report = _sample_report()
            report["gate"] = {"mode": "warn", "result": "fail", "reasons": ["orders.contract.yaml"]}
            return json.dumps(report).encode("utf-8")

    def _fake_urlopen(req, timeout=5.0):
        _ = timeout
        seen_urls.append(req.full_url)
        return _FakeResp()

    monkeypatch.setattr("lineage.services.pr_bot.bot.urlopen", _fake_urlopen)
    res = evaluate_pr(
        pr=99,
        repository="opentelemetry-demo",
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        api_client="http://127.0.0.1:8080",
        mode="block",
    )
    assert len(seen_urls) == 1
    assert "%23shipping_address.zip_code" in seen_urls[0]
    assert "#shipping_address" not in seen_urls[0]
    assert res["exit_code"] == 1
    assert res["merge_blocked"] is True
    assert res["conclusion"] == "failure"


def test_evaluate_pr_fails_open_when_api_client_is_broken_impact_service(tmp_path: Path):
    class _BrokenGraph:
        def as_of(self, *_args, **_kwargs):
            raise ConnectionError("graph store unreachable")

    svc = ImpactService(prod_graph=_BrokenGraph())
    res = evaluate_pr(
        pr=11,
        repository="opentelemetry-demo",
        urn="kafka://otel-demo/orders#shipping_address.zip_code",
        api_client=svc,
        out_dir=tmp_path,
    )
    assert res["exit_code"] == 0
    assert res["merge_blocked"] is False
    assert res["status"] == "unavailable"
    assert "lineage check unavailable" in res["message"].lower()
    assert res["alerts"][0]["code"] == "LINEAGE_CHECK_UNAVAILABLE"

    # Also fail-open when ImpactService raises ImpactBadRequestError (e.g. missing urn)
    res_bad = evaluate_pr(
        pr=12,
        repository="opentelemetry-demo",
        api_client=ImpactService(),
    )
    assert res_bad["exit_code"] == 0
    assert res_bad["merge_blocked"] is False
    assert res_bad["status"] == "unavailable"
    assert res_bad["alerts"][0]["code"] == "LINEAGE_CHECK_UNAVAILABLE"


def test_handle_dispute_accepts_minimal_dict_catalog_without_criticality():
    minimal_catalog = {
        "services": {
            "load-generator": {"owner": "team-custom", "tier": 2},
        },
        "datasets": {
            "kafka://otel-demo/orders": {"owner": "team-orders", "tier": 1},
        },
    }
    res = handle_dispute(
        edge_key="kafka://otel-demo/orders#zip_code | READS | svc://otel-demo/load-generator",
        comment="this is wrong",
        actor="dev@example.invalid",
        catalog=minimal_catalog,
    )
    assert res["state"] == "disputed"
    assert res["effective_state"] == "candidate"
    assert res["owner"] == "team-custom"


def test_d41_pr_bot_blocks_hard_block_in_warn_and_observe_but_not_contract_breaks(tmp_path):
    base = {"pr": 0, "changes": [], "downstream": [], "as_of": "2026-11-30T00:00:00Z"}
    for mode in ("observe", "warn"):
        hard = {**base, "gate": {"mode": mode, "result": "fail", "hard_block": True,
                                 "reasons": ["must_not_flow violation: card -> orders"]}}
        res = evaluate_pr(pr=21, api_client=lambda **_kw: hard, mode=mode, out_dir=tmp_path / f"h-{mode}")
        assert res["merge_blocked"] is True and res["exit_code"] == 1 and res["conclusion"] == "failure"
        soft = {**base, "gate": {"mode": mode, "result": "fail", "hard_block": False, "reasons": ["orders.contract.yaml"]}}
        res = evaluate_pr(pr=22, api_client=lambda **_kw: soft, mode=mode, out_dir=tmp_path / f"s-{mode}")
        assert res["merge_blocked"] is False and res["exit_code"] == 0
