"""E2E harness self-checks covering Wave 0-1, specs/schemas, twin static topology, and probe mechanics."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import platform
import sqlite3
import sys

from jsonschema import Draft202012Validator, ValidationError
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from lineage.archive import EventArchive
from lineage.ci import _hash_files
from lineage.evidence import EvidenceEmitter, prepare_event, validate_event
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.pipeline import RuntimePipeline
from lineage.plugins import ExtractContext, RepoView, StubExtractor, digest
from lineage.service_edges import collect_capture, is_control_edge, score_summary
from lineage.snapshots import SnapshotCoordinator, SnapshotPublisher, route_namespace

_E2E_DIR = str(Path(__file__).resolve().parent)
if _E2E_DIR not in sys.path:
    sys.path.insert(0, _E2E_DIR)

from helpers import (
    ApiProbe,
    ContractNotImplementedError,
    assert_openapi_response,
    assert_zero_payload_sentinels,
    compute_precision_recall,
    require_cli_tool,
    require_extractor,
    require_public_module,
    run_ci_scan,
    run_cli,
    validate_schema,
)

pytestmark = [pytest.mark.e2e, pytest.mark.e2e_selfcheck]

BASE_NS = int(datetime(2026, 11, 27, 14, 17, tzinfo=timezone.utc).timestamp()) * 1_000_000_000


def _otlp_attrs(**values: str) -> list[dict]:
    return [
        {"key": k.replace("__", "."), "value": {"stringValue": v}}
        for k, v in values.items()
    ]


def _otlp_span(
    trace_id: str,
    span_id: str,
    kind: int,
    *,
    parent: str = "",
    offset_ns: int = 0,
    attrs: list[dict] | None = None,
) -> dict:
    return {
        "traceId": trace_id,
        "spanId": span_id,
        "parentSpanId": parent,
        "kind": kind,
        "startTimeUnixNano": str(BASE_NS + offset_ns),
        "attributes": attrs or [],
    }


def _demo_files_from_onboarding(onboarding_yaml: str) -> dict[str, str]:
    config = yaml.safe_load(onboarding_yaml)
    files: dict[str, str] = {".lineage.yaml": onboarding_yaml, ".gitignore": ".lineage-state/\n.lineage-out/\n"}
    for item in config.get("services", []):
        files[f"{item['path']}/main.go"] = f"package {item['name'].replace('-', '_')}\n"
    for item in config.get("schemas", []):
        files[item["path"]] = "syntax = \"proto3\";\n"
    return files


def _build_stub_completions(
    repo_dir: Path,
    commit: str,
    snapshot_root: Path,
    route: dict,
) -> tuple[list[dict], list[dict]]:
    repo = RepoView.from_git(repo_dir, commit)
    config = yaml.safe_load(repo.read_bytes(".lineage.yaml"))
    repo = RepoView(
        repo.commit,
        repo.timestamp,
        repo._files,
        exclude=tuple(config.get("exclude", [])),
        config=config,
    )
    plugin = StubExtractor()
    paths = [
        item["path"]
        for section in ("services", "schemas", "projects")
        for item in config.get(section, [])
    ]
    units = plugin.detect(repo, paths)
    coordinator = SnapshotCoordinator(snapshot_root)
    publisher = SnapshotPublisher(snapshot_root)
    producer = f"lineage-extractors/{plugin.name}@{plugin.version}"

    completions: list[dict] = []
    all_events: list[dict] = []
    for unit in units:
        content_hash = _hash_files(repo, unit.files)
        input_hash = digest({"schemas": _hash_files(repo, []), "identity": {"name": unit.name, "kind": unit.kind, "environment": unit.environment}})
        revision = {
            "urn": unit.urn,
            "contentHash": content_hash,
            "inputSchemaHash": input_hash,
            "commit": repo.commit,
        }
        if route["pr"] is not None:
            revision["pr"] = route["pr"]
        raw_events = list(plugin.extract(unit, ExtractContext(repo=repo, deadline=10.0)))
        finalized = []
        for ev in raw_events:
            copy_ev = deepcopy(ev)
            copy_ev["producer"] = producer
            copy_ev["unit"] = deepcopy(revision)
            copy_ev["evidence"]["replaces"] = "unit"
            finalized.append(prepare_event(copy_ev))
        req_id = digest({"route": route, "revision": revision, "producer": producer, "deleted": False})
        generation = coordinator.reserve(route, unit.urn, producer, req_id)
        snapshot = UnitSnapshot.build(
            unit.urn,
            producer,
            generation,
            repo.timestamp,
            repo.timestamp,
            finalized,
            deleted=False,
        )
        completion = publisher.publish(snapshot, route, req_id, unit_revision=revision)
        completions.append(completion)
        all_events.extend(finalized)
    return completions, all_events


def test_all_contract_schemas_and_openapi_valid(repo_root: Path, schemas: dict, openapi_spec: dict):
    assert set(schemas) == {
        "envelope-v2",
        "unit-manifest",
        "unit-snapshot",
        "lineage-repo",
        "lineage-changes",
    }
    for validator in schemas.values():
        Draft202012Validator.check_schema(validator.schema)

    assert openapi_spec["openapi"] == "3.1.0"
    assert set(openapi_spec["paths"]) == {"/impact", "/upstream", "/diff", "/explain"}

    valid_examples = sorted((repo_root / "factory/specs/evidence/examples").glob("*.json"))
    assert len(valid_examples) == 7
    for example_path in valid_examples:
        payload = json.loads(example_path.read_text(encoding="utf-8"))
        validate_schema(schemas, "envelope-v2", payload)
        validate_event(payload)

    change_example = json.loads(
        (repo_root / "factory/specs/changes/example-condition-activated.json").read_text(encoding="utf-8")
    )
    validate_schema(schemas, "lineage-changes", change_example)

    invalid_examples = sorted((repo_root / "factory/specs/evidence/examples/invalid").glob("*.json"))
    assert len(invalid_examples) == 7
    for bad_path in invalid_examples:
        bad_payload = json.loads(bad_path.read_text(encoding="utf-8"))
        with pytest.raises(ValidationError):
            validate_schema(schemas, "envelope-v2", bad_payload)

    sample_impact = {
        "as_of": "2026-11-27T12:00:00Z",
        "overlay": None,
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
                    "class": "DIRECT",
                    "subtype": "IDENTITY",
                    "state": "confirmed",
                    "confidence": 0.9,
                    "condition": None,
                    "conditionState": None,
                },
                "impact": "value",
            }
        ],
        "gate": {"mode": "block", "result": "fail", "reasons": ["orders.contract.yaml"]},
    }
    assert_openapi_response(openapi_spec, "GET", "/impact", 200, sample_impact)
    assert_openapi_response(
        openapi_spec,
        "GET",
        "/explain",
        404,
        {"title": "Not Found", "detail": "No such edge"},
    )
    with pytest.raises(ValidationError):
        assert_openapi_response(openapi_spec, "GET", "/impact", 200, {"missing": "fields"})


def test_lineage_ci_validate_onboarding_fixtures(fixtures_dir: Path):
    onboarding = fixtures_dir / "onboarding"
    for valid_name in ("opentelemetry-demo.lineage.yaml", "otel-orders-dbt.lineage.yaml"):
        proc = run_cli(["lineage-ci", "validate", "--config", str(onboarding / valid_name)])
        assert proc.returncode == 0
        assert "configuration valid" in proc.stdout

    invalid_cases = [
        ("missing-owner.lineage.yaml", "owner"),
        ("service-name-not-runtime-form.lineage.yaml", "services[0].name"),
        ("unknown-extractor.lineage.yaml", "services[0].extractors[0]"),
        ("over-budget.lineage.yaml", "build.max_minutes"),
        ("nothing-to-scan.lineage.yaml", "services, schemas or projects"),
    ]
    for filename, expected_field in invalid_cases:
        proc = run_cli(["lineage-ci", "validate", "--config", str(onboarding / "invalid" / filename)])
        assert proc.returncode == 0
        assert expected_field in proc.stdout


def test_wave1_stub_ci_scan_to_snapshot_pipeline_to_archive_rawref_and_rebuild(
    fixtures_dir: Path,
    schemas: dict,
    e2e_git_repo,
    e2e_runtime_env: dict,
    tmp_path: Path,
):
    onboarding_text = (fixtures_dir / "onboarding/opentelemetry-demo.lineage.yaml").read_text(encoding="utf-8")
    repo_dir, base_sha = e2e_git_repo(_demo_files_from_onboarding(onboarding_text), message="demo onboarding")

    out_one = tmp_path / "scan-one"
    out_two = tmp_path / "scan-two"
    state_one = tmp_path / "state-one"
    state_two = tmp_path / "state-two"
    snap_one = tmp_path / "snap-one"
    snap_two = tmp_path / "snap-two"

    manifest_1, record_1, completions_1 = run_ci_scan(
        repo_dir=repo_dir,
        stage="merged",
        commit=base_sha,
        out_dir=out_one,
        state_dir=state_one,
        snapshot_root=snap_one,
        stub=True,
        schemas=schemas,
    )
    manifest_2, _record_2, _completions_2 = run_ci_scan(
        repo_dir=repo_dir,
        stage="merged",
        commit=base_sha,
        out_dir=out_two,
        state_dir=state_two,
        snapshot_root=snap_two,
        stub=True,
        schemas=schemas,
    )
    assert manifest_1["repository"] == "opentelemetry-demo"
    assert (out_one / "scan-content.json").read_bytes() == (out_two / "scan-content.json").read_bytes()

    if manifest_1["outcome"] == "emitted":
        assert len(manifest_1["units"]) == 16
        assert len(completions_1) == 16
        snapshot_root = snap_one
        merged_completions = completions_1
    else:
        # On macOS, Wave 1 kernel seccomp isolation in `lineage.plugins.isolated` is unavailable,
        # so `lineage-ci scan` must fail open (`outcome == "unavailable"`, exit 0, alert raised),
        # while the Wave 1 snapshot -> RuntimePipeline -> EventArchive path still runs natively.
        assert platform.system() != "Linux"
        assert manifest_1["outcome"] == "unavailable"
        assert any(a["code"] == "LINEAGE_CHECK_UNAVAILABLE" for a in record_1["alerts"])
        snapshot_root = e2e_runtime_env["snapshot_root"]
        merged_completions, _ = _build_stub_completions(
            repo_dir,
            base_sha,
            snapshot_root,
            {"repository": "opentelemetry-demo", "stage": "merged", "pr": None},
        )
        assert len(merged_completions) == 16

    for comp in merged_completions:
        validate_schema(schemas, "unit-snapshot", comp)

    prod_archive_dir = e2e_runtime_env["archive_dir"]
    prod_route = {"repository": "opentelemetry-demo", "stage": "merged", "pr": None}
    pipeline = e2e_runtime_env["make_pipeline"](
        archive_path=prod_archive_dir,
        snapshot_path=snapshot_root,
        route=prod_route,
    )
    for comp in merged_completions:
        changes = pipeline.process_snapshot(comp, recorded_at=comp["validAt"])
        for ch in changes:
            validate_schema(schemas, "lineage-changes", ch)

    valid_at = merged_completions[0]["validAt"]
    live_hash = pipeline.engine.graph.graph_hash(valid_at)
    assert len(pipeline.engine.snapshot()) == 16

    # BL-7: 3 rebuilds from EventArchive produce identical BitemporalGraph hash.
    rebuilt_hashes = []
    for _ in range(3):
        rebuilt_archive = EventArchive(prod_archive_dir)
        try:
            rebuilt = RuntimePipeline(rebuilt_archive, snapshot_root=snapshot_root, route=prod_route)
            rebuilt_hashes.append(rebuilt.engine.graph.graph_hash(valid_at))
        finally:
            rebuilt_archive.close()
    assert rebuilt_hashes == [live_hash, live_hash, live_hash]

    # XC-2: EventArchive.resolve(rawRef) returns the accepted snapshot event.
    sample_snapshot = SnapshotPublisher(snapshot_root).load(merged_completions[0])
    sample_raw_ref = sample_snapshot.events[0]["evidence"]["rawRef"]
    resolved = pipeline.archive.resolve(sample_raw_ref)
    assert resolved and resolved[0]["evidence"]["rawRef"] == sample_raw_ref

    # IN-7: Proposed PR 42 overlay isolation leaves production archive & graph hash untouched.
    _repo_dir, pr_sha = e2e_git_repo(
        {"src/checkout/main.go": "package checkout\n// PR 42 update\n"},
        repo_dir=repo_dir,
        message="pr 42 checkout edit",
    )
    pr_route = {"repository": "opentelemetry-demo", "stage": "proposed", "pr": 42}
    pr_snapshot_root = tmp_path / "pr-snapshots"
    pr_completions, _ = _build_stub_completions(repo_dir, pr_sha, pr_snapshot_root, pr_route)
    for comp in pr_completions:
        validate_schema(schemas, "unit-snapshot", comp)
        assert comp["route"] == pr_route
        assert comp["unit"]["pr"] == 42

    pr_pipeline = e2e_runtime_env["make_pipeline"](
        archive_path=tmp_path / "pr-archive",
        snapshot_path=pr_snapshot_root,
        route=pr_route,
    )
    for comp in pr_completions:
        pr_pipeline.process_snapshot(comp, recorded_at=comp["validAt"])
    assert len(pr_pipeline.engine.snapshot()) == 16
    # Merged MergeEngine must reject proposed snapshots directly.
    with pytest.raises(ValueError, match="isolated overlay"):
        MergeEngine().replace_unit(SnapshotPublisher(pr_snapshot_root).load(pr_completions[0]))
    # Production graph hash remains identical after PR overlay activity.
    assert pipeline.engine.graph.graph_hash(valid_at) == live_hash


def test_wave1_runtime_capture_collector_to_pipeline_and_fail_open_emitter(
    schemas: dict,
    e2e_runtime_env: dict,
):
    capture_dir = e2e_runtime_env["capture_dir"]
    sentinel = "SYNTHETIC_SECRET_SENTINEL_42"
    traces = {
        "resourceSpans": [
            {
                "resource": {"attributes": _otlp_attrs(service__name="frontend")},
                "scopeSpans": [
                    {
                        "spans": [
                            _otlp_span(
                                "t1",
                                "s1",
                                3,
                                attrs=_otlp_attrs(
                                    server__address="172.18.0.9",
                                    rpc__service="oteldemo.CheckoutService",
                                ),
                            )
                        ]
                    }
                ],
            },
            {
                "resource": {"attributes": _otlp_attrs(service__name="checkout")},
                "scopeSpans": [
                    {
                        "spans": [
                            _otlp_span("t1", "s2", 2, parent="s1"),
                            _otlp_span(
                                "t1",
                                "s3",
                                4,
                                parent="s2",
                                attrs=_otlp_attrs(
                                    messaging__system="kafka",
                                    messaging__destination__name="orders",
                                ),
                            ),
                            _otlp_span(
                                "t1",
                                "s4",
                                3,
                                parent="s2",
                                attrs=_otlp_attrs(server__address="flagd", server__port="8013"),
                            ),
                        ]
                    }
                ],
            },
            {
                "resource": {"attributes": _otlp_attrs(service__name="flagd")},
                "scopeSpans": [{"spans": [_otlp_span("t1", "s5", 2, parent="s4")]}],
            },
            {
                "resource": {"attributes": _otlp_attrs(service__name="accounting")},
                "scopeSpans": [
                    {
                        "spans": [
                            _otlp_span(
                                "t2",
                                "s6",
                                5,
                                attrs=_otlp_attrs(
                                    messaging__system="kafka",
                                    messaging__destination__name="orders",
                                ),
                            ),
                            _otlp_span(
                                "t2",
                                "s7",
                                3,
                                parent="s6",
                                attrs=_otlp_attrs(
                                    db__system__name="postgresql",
                                    db__user="astronomy_user",
                                    db__query__text=f"INSERT INTO accounting.shipping (order_id, zip_code) VALUES ('{sentinel}', '90210')",
                                ),
                            ),
                        ]
                    }
                ],
            },
        ]
    }
    logs = {
        "resourceLogs": [
            {
                "resource": {"attributes": _otlp_attrs(service__name="frontend-proxy")},
                "scopeLogs": [
                    {
                        "logRecords": [
                            {
                                "timeUnixNano": str(BASE_NS),
                                "body": {"stringValue": sentinel},
                                "attributes": _otlp_attrs(
                                    event__name="proxy.access",
                                    upstream__cluster="frontend",
                                    upstream__host="172.18.0.4:8080",
                                ),
                            }
                        ]
                    }
                ],
            }
        ]
    }
    (capture_dir / "traces.jsonl").write_text(json.dumps(traces) + "\n", encoding="utf-8")
    (capture_dir / "logs.jsonl").write_text(json.dumps(logs) + "\n", encoding="utf-8")

    collected = collect_capture(capture_dir)
    assert len(collected.control_events) == 1
    assert any(is_control_edge(e) and e["edge"]["to"]["name"] == "flagd" for e in collected.events)
    edge_keys = {
        (f"{e['edge']['from']['namespace']}/{e['edge']['from']['name']}", e["edge"]["type"], f"{e['edge']['to']['namespace']}/{e['edge']['to']['name']}")
        for e in collected.events
    }
    assert ("svc://otel-demo/frontend-proxy", "CALLS", "svc://otel-demo/frontend") in edge_keys
    assert ("svc://otel-demo/frontend", "CALLS", "svc://otel-demo/checkout") in edge_keys
    assert ("svc://otel-demo/checkout", "PRODUCES", "kafka://otel-demo/orders") in edge_keys
    assert ("kafka://otel-demo/orders", "CONSUMES", "svc://otel-demo/accounting") in edge_keys
    assert ("svc://otel-demo/accounting", "WRITES", "postgres://astronomy-db/astronomy_db.accounting.shipping") in edge_keys

    events_file = e2e_runtime_env["out_dir"] / "collected-events.jsonl"
    events_file.write_text("\n".join(json.dumps(ev) for ev in collected.events) + "\n", encoding="utf-8")
    assert_zero_payload_sentinels([events_file], [sentinel, "172.18.0.9", "172.18.0.4", "90210", "astronomy_user"])

    # XC-3: EvidenceEmitter never raises or blocks producer on failing/stopped/full transport.
    def broken_transport(_event: dict) -> None:
        raise ConnectionError("broker down")

    emitter = EvidenceEmitter(broken_transport, max_queue=max(8, len(collected.events)))
    for ev in collected.events:
        assert emitter.emit(ev) is True
    emitter.close(timeout=1.0)
    assert emitter.failed == len(collected.events)
    assert emitter.emit(collected.events[0]) is False
    assert emitter.dropped == 1

    import threading

    gate = threading.Event()

    def slow_transport(_event: dict) -> None:
        gate.wait(timeout=1.0)

    bounded = EvidenceEmitter(slow_transport, max_queue=1)
    try:
        results = [bounded.emit(collected.events[0]) for _ in range(5)]
        assert results[0] is True
        assert bounded.dropped >= 1
    finally:
        gate.set()
        bounded.close(timeout=0.5)

    # Pipeline acceptance -> outbox validation -> rawRef resolution -> archive XC-1 sentinel scan.
    pipeline = e2e_runtime_env["make_pipeline"]()
    for ev in collected.events:
        validate_schema(schemas, "envelope-v2", ev)
        changes = pipeline.process(ev, recorded_at=ev["eventTime"])
        assert len(changes) == 1
        validate_schema(schemas, "lineage-changes", changes[0])
        resolved = pipeline.archive.resolve(ev["evidence"]["rawRef"])
        assert any(r["edge"] == ev["edge"] for r in resolved)

    assert_zero_payload_sentinels(
        [e2e_runtime_env["archive_dir"]],
        [sentinel, "172.18.0.9", "172.18.0.4", "90210", "astronomy_user"],
    )


def test_wave0_lineage_eval_cli_gate_score_and_replay_determinism(
    fixtures_dir: Path,
    golden_graph: dict,
    golden_dbt: dict,
    incident_scenarios: dict,
    tmp_path: Path,
):
    gate_proc = run_cli(["lineage-eval", "gate", "verify"])
    assert gate_proc.returncode == 0, gate_proc.stderr
    gate_report = json.loads(gate_proc.stdout)
    assert gate_report["status"] == "pass"
    assert len(gate_report["files"]) == 8
    assert all(row["matches"] for row in gate_report["files"])

    summary = json.loads((fixtures_dir / "capture-2026-11-27/observed-edges.json").read_text(encoding="utf-8"))
    summary_score = score_summary(summary, golden_graph)
    assert summary_score["precision"] == 1.0
    assert summary_score["recall"] == 0.90
    assert summary_score["upstream_asserted_hit"] == 13

    candidate_graph = {
        "service_edges": [
            {k: e[k] for k in ("from", "to", "type") if k in e}
            for e in golden_graph["service_edges"]
        ],
        "field_edges": [
            {k: e[k] for k in ("from", "to", "class", "subtype") if k in e}
            for e in golden_graph["field_edges"]
        ]
        + [
            {k: e[k] for k in ("from", "to", "class", "subtype") if k in e}
            for e in golden_dbt["field_edges"]
        ],
        "gated_field_edges": [
            {k: e[k] for k in ("from", "to", "class", "subtype", "masking", "condition") if k in e}
            for e in golden_graph["gated_field_edges"]
        ],
        "flag_edges": [
            {k: e[k] for k in ("from", "to", "type") if k in e}
            for e in golden_graph["flag_edges"]
        ],
        "dataset_edges": [
            {k: e[k] for k in ("from", "to", "type") if k in e}
            for e in golden_dbt["dataset_edges"]
        ],
    }
    candidate_graph_path = tmp_path / "candidate-graph.json"
    candidate_graph_path.write_text(json.dumps(candidate_graph), encoding="utf-8")

    score_1 = run_cli(["lineage-eval", "score", "--candidate", str(candidate_graph_path)])
    score_2 = run_cli(["lineage-eval", "score", "--candidate", str(candidate_graph_path)])
    assert score_1.returncode == 0, score_1.stderr
    assert score_1.stdout == score_2.stdout
    score_payload = json.loads(score_1.stdout)
    assert score_payload["status"] == "pass"
    assert score_payload["metrics"]["field_edges"]["recall"] == 1.0
    assert score_payload["metrics"]["service_edges"]["precision"] == 1.0

    candidate_incidents = [
        {
            "id": row["id"],
            "detected": True,
            "ranking": [row.get("flag") or row.get("service") or row["injected_at"].removeprefix("svc://otel-demo/")],
            "minutes_to_detect": 2.0,
        }
        for row in incident_scenarios["incidents"]
    ]
    incidents_path = tmp_path / "candidate-incidents.json"
    incidents_path.write_text(json.dumps(candidate_incidents), encoding="utf-8")

    replay_1 = run_cli(["lineage-eval", "replay", "incidents", "--candidate", str(incidents_path)])
    replay_2 = run_cli(["lineage-eval", "replay", "incidents", "--candidate", str(incidents_path)])
    assert replay_1.returncode == 0, replay_1.stderr
    assert replay_1.stdout == replay_2.stdout
    replay_payload = json.loads(replay_1.stdout)
    assert replay_payload["status"] == "pass"
    assert replay_payload["rank_first_share"] == 1.0


def test_twin_static_topology_and_flip_schema_contract(
    repo_root: Path,
    discovered_plugins,
    query_api_probe: ApiProbe,
    tmp_path: Path,
):
    compose = yaml.safe_load((repo_root / "twin/compose.yaml").read_text(encoding="utf-8"))
    worker_compose = yaml.safe_load((repo_root / "twin/worker.compose.yaml").read_text(encoding="utf-8"))
    collector_compose = yaml.safe_load((repo_root / "twin/collector.compose.yaml").read_text(encoding="utf-8"))
    lock = json.loads((repo_root / "twin/images.lock.json").read_text(encoding="utf-8"))

    assert set(compose["services"]) == {"lineage-kafka", "lineage-neo4j", "lineage-postgres"}
    for svc in compose["services"].values():
        assert svc["networks"] == ["lineage"]
        assert all(p.startswith("127.0.0.1:") for p in svc["ports"])
        assert ":latest" not in svc["image"]
        assert "@sha256:" in lock[svc["image"]]

    topics_cmd = "\n".join(worker_compose["services"]["lineage-topics"]["command"])
    for required_topic in ("lineage.evidence", "lineage.changes", "lineage.unit-snapshots"):
        assert required_topic in topics_cmd
    assert collector_compose["services"]["lineage-collector"]["read_only"] is True

    flip_help = run_cli([sys.executable, str(repo_root / "twin/flip.py"), "--help"])
    assert flip_help.returncode == 0
    assert "flag" in flip_help.stdout and "stop" in flip_help.stdout

    outside_state = tmp_path / "outside-state"
    outside_state.mkdir()
    flip_guard = run_cli(
        [sys.executable, str(repo_root / "twin/flip.py"), "flag", "paymentFailure", "50%", "--state", str(outside_state)]
    )
    assert flip_guard.returncode != 0
    assert "twin/.state" in flip_guard.stderr

    # Verify harness probe contracts fail loudly with [WP-XX / REQ] diagnostics when unbuilt.
    with pytest.raises(ContractNotImplementedError, match=r"\[WP-99 / XC-99\]"):
        require_public_module("lineage.nonexistent_wave_module", wp="WP-99", req="XC-99")
    with pytest.raises(ContractNotImplementedError, match=r"\[WP-99 / XC-99\]"):
        require_cli_tool("nonexistent-lineage-cli", wp="WP-99", req="XC-99")
    with pytest.raises(ContractNotImplementedError, match=r"\[WP-99 / XC-99\]"):
        require_extractor(discovered_plugins, "nonexistent-extractor", wp="WP-99", req="XC-99")
    if query_api_probe._discover_http_url() is None and query_api_probe._discover_app_or_handlers() is None:
        with pytest.raises(ContractNotImplementedError, match=r"\[WP-51 / XC-2\]"):
            query_api_probe.get("/impact", params={"urn": "svc://otel-demo/checkout"})

    # Verify compute_precision_recall and assert_zero_payload_sentinels detect leaks across formats.
    p, r = compute_precision_recall({("a", "b"), ("c", "d")}, {("a", "b"), ("e", "f")})
    assert (p, r) == (0.5, 0.5)

    leak_dir = tmp_path / "leak-check"
    leak_dir.mkdir()
    (leak_dir / "clean.json").write_text('{"edge": "ok"}\n', encoding="utf-8")
    assert_zero_payload_sentinels([leak_dir], ["SECRET_LEAK_TOKEN"])

    pq_path = leak_dir / "leaked.parquet"
    pq.write_table(pa.table({"payload": ["prefix SECRET_LEAK_TOKEN suffix"]}), pq_path)
    with pytest.raises(AssertionError, match="XC-1"):
        assert_zero_payload_sentinels([pq_path], ["SECRET_LEAK_TOKEN"])

    db_path = leak_dir / "leaked.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE t (v TEXT)")
    conn.execute("INSERT INTO t VALUES ('SECRET_LEAK_TOKEN')")
    conn.commit()
    conn.close()
    with pytest.raises(AssertionError, match="XC-1"):
        assert_zero_payload_sentinels([db_path], ["SECRET_LEAK_TOKEN"])
