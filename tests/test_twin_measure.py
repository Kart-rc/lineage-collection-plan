"""Measurement integrity and actual loopback request-path checks; no Docker/DB."""
from copy import deepcopy
import json
from pathlib import Path
import socket
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from twin import measure


@pytest.mark.parametrize("count", [0, -1, 99, True, 100001, 1.5])
def test_request_sample_count_is_validated_before_acquiring_resources(count):
    with pytest.raises(ValueError):
        measure.Settings(request_samples=count).validate()


@pytest.mark.parametrize("count", [0, -1, 19, True, 501, 2.5])
def test_visibility_requires_a_bounded_nonempty_p95_population(count):
    with pytest.raises(ValueError):
        measure.Settings(visibility_samples=count).validate()


def test_censored_samples_remain_in_percentile_denominator():
    rows = [{"sequence": i, "status": "ok", "duration_ns": 1000000} for i in range(100)]
    for row in rows[-6:]:
        row.update(status="timed_out", duration_ns=None, lower_bound_ns=5000000)
    result = measure.distribution(rows, expected=100, percentile=95)
    assert result["denominator"] == 100
    assert result["completed"] == 94 and result["censored_or_failed"] == 6
    assert result["percentile_ms"] is None and result["percentile_censored"]
    assert not result["all_successful"]


def test_missing_samples_are_censored_instead_of_silently_removed():
    result = measure.distribution([{"sequence": 0, "status": "ok", "duration_ns": 1000000}],
                                  expected=100, percentile=99)
    assert result["denominator"] == 100 and result["censored_or_failed"] == 99
    assert result["percentile_ms"] is None


@pytest.mark.parametrize("rows", [
    [{"sequence": 0, "status": "ok", "duration_ns": -1}],
    [{"sequence": 0, "status": "ok", "duration_ns": float("nan")}],
    [{"sequence": 0, "status": "ok", "duration_ns": True}],
    [{"sequence": 0, "status": "ok", "duration_ns": 1}] * 2,
    [{"sequence": 2, "status": "ok", "duration_ns": 1}],
])
def test_invalid_clocks_and_duplicate_or_unknown_sample_identity_fail(rows):
    with pytest.raises(ValueError):
        measure.distribution(rows, expected=2, percentile=99)


def test_elapsed_time_rejects_backward_or_foreign_clock_values():
    assert measure.elapsed_ns(10, 15) == 5
    for start, end in [(10, 9), (False, 1), (0, float("inf")), (-1, 0)]:
        with pytest.raises(ValueError):
            measure.elapsed_ns(start, end)


def test_matched_event_needs_exact_archive_and_projected_edge_identity():
    event = measure.make_event("a" * 32, 3, "2026-11-28T16:00:00Z")
    projected = measure.expected_projection(event)
    assert measure.correlate(event, deepcopy(event), projected)
    other = measure.make_event("b" * 32, 3, "2026-11-28T16:00:00Z")
    with pytest.raises(ValueError):
        measure.correlate(event, other, projected)
    projected["edge"]["to"] = "svc://measurement/incorrect"
    with pytest.raises(ValueError):
        measure.correlate(event, event, projected)


def test_raw_ref_alone_does_not_prove_expected_evidence_reached_graph():
    event = measure.make_event("a" * 32, 0, "2026-11-28T16:00:00Z")
    projected = measure.expected_projection(event)
    projected["evidence"][0]["producer"] = "different@1.0.0"
    with pytest.raises(ValueError):
        measure.correlate(event, event, projected)


def test_scope_can_never_claim_demo_instrumentation_or_full_acceptance():
    claims = measure.scope_claims()
    assert claims["request_boundary"] == "twin_python_http_producer"
    assert claims["visibility_boundary"] == "http_request_to_runtime_archive_and_neo4j_edge"
    for key in ("demo_language_producers_measured", "git_merge_to_edge_measured", "wp11_complete",
                "wp13_complete", "full_in10_acceptance", "g4_approved", "stopped_broker_verified"):
        assert claims[key] is False


def test_owned_names_are_generated_only_from_exact_invocation_uuid():
    names = measure.owned_names("a" * 32)
    assert names["namespace"] == "lineage-measure-" + "a" * 32
    assert all("a" * 32 in value for value in names.values())
    for identity in ["lineage-runtime", "a" * 31, "../" + "a" * 32, "A" * 32]:
        with pytest.raises(ValueError):
            measure.owned_names(identity)


def test_load_summary_never_copies_route_names_urls_errors_or_values():
    secret = "PRIVATE_REQUEST_VALUE"
    document = {"state": "running", "user_count": 5,
                "stats": [{"name": "Aggregated", "method": None, "num_requests": 123},
                          {"name": secret, "num_requests": 999}], "errors": [secret]}
    assert measure.sanitize_load(document) == {"available": True, "state": "running",
                                               "user_count": 5, "num_requests": 123}
    assert secret not in json.dumps(measure.sanitize_load(document))
    document["stats"].append(document["stats"][0])
    with pytest.raises(ValueError):
        measure.sanitize_load(document)


def test_failed_external_request_is_recorded_with_elapsed_time():
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        row = measure.request_once(reserved.getsockname()[1], "/work/off", 0, "off", 0.2)
    assert row["status"] == "client_error"
    assert row["duration_ns"] >= 0
    assert row["sequence"] == 0


def test_actual_separate_process_http_requests_with_real_unavailable_kafka(tmp_path):
    """Not a p99 gate: real transport/request-path functionality only."""
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        config = {"run_id": "c" * 32, "event_time": "2026-11-28T16:00:00Z",
                  "unavailable_broker": "127.0.0.1:" + str(reserved.getsockname()[1]),
                  "broker": None, "visibility_samples": 20, "queue_size": 32,
                  "send_timeout": 0.2}
        result, stats = measure.measure_requests(tmp_path, config,
            measure.Settings(request_samples=100, clients=2, warmup_requests=2))
    assert result["off"]["denominator"] == result["on"]["denominator"] == 100
    assert result["off"]["completed"] == result["on"]["completed"] == 100
    assert len(result["samples"]) == 200
    assert {row["mode"] for row in result["samples"]} == {"off", "on"}
    assert stats["fault_emitter"]["failed"] >= 1
    assert stats["fault_emitter"]["sent"] == 0 and stats["handler_errors"] == 0
    assert [block["mode"] for block in result["blocks"]] == ["off", "on", "on", "off"]
    assert len({block["process_identity_sha256"] for block in result["blocks"]}) == 4
    for block in result["blocks"]:
        assert block["final"]["fault_emitter_created"] is (block["mode"] == "on")
        assert not block["final"]["visibility_emitter_created"]
        assert block["samples_attempted"] == block["samples_planned"] == 50


def test_existing_state_is_never_adopted_or_deleted(tmp_path):
    state = tmp_path / "existing"
    state.mkdir()
    (state / "sentinel").write_text("keep")
    with pytest.raises(FileExistsError):
        measure.acquire_state(state, "d" * 32)
    assert (state / "sentinel").read_text() == "keep"


def test_request_deadline_retains_both_full_planned_populations(monkeypatch, tmp_path):
    def expired(*args, **kwargs):
        raise measure.MeasurementDeadline()
    monkeypatch.setattr(measure.ProducerProcess, "__enter__", expired)
    report, final = measure.measure_requests(tmp_path, {"run_id": "a" * 32}, measure.Settings(request_samples=100))
    assert report["failure_category"] == "overall_deadline"
    assert len(report["samples"]) == 200
    for arm in ("off", "on"):
        assert report[arm]["denominator"] == report[arm]["censored_or_failed"] == 100
        assert report[arm]["percentile_ms"] is None


def test_visibility_deadline_preserves_attempted_events_as_censored(monkeypatch):
    def request(port, path, sequence, mode, timeout):
        return {"sequence": sequence, "status": "ok", "started_ns": time.perf_counter_ns(), "duration_ns": 10}
    def expired(events):
        raise measure.MeasurementDeadline()
    monkeypatch.setattr(measure, "request_once", request)
    resources = SimpleNamespace(worker=SimpleNamespace(poll=lambda: None), observations=expired)
    events = [measure.make_event("a" * 32, i, "2026-11-28T16:00:00Z") for i in range(20)]
    result = measure.measure_visibility(1, measure.Settings(visibility_samples=20), resources, events)
    assert result["failure_category"] == "overall_deadline"
    assert result["denominator"] == result["censored_or_failed"] == 20
    assert result["percentile_ms"] is None
    assert all(row["status"] == "overall_deadline" and row["lower_bound_ns"] >= 0 for row in result["samples"])


@pytest.fixture
def failed_report(tmp_path, monkeypatch):
    def unavailable(self):
        raise ConnectionError("PRIVATE_CONNECTION_STRING")
    monkeypatch.setattr(measure.RuntimeResources, "start", unavailable)
    args = SimpleNamespace(state_dir=tmp_path / "measurement", output=tmp_path / "result.json",
                           broker="127.0.0.1:19092", unavailable_broker=None, bolt_url="bolt://127.0.0.1:17687",
                           load_url=None, source_sha256="a" * 64, config_sha256="b" * 64)
    return measure.run_measurement(args, measure.Settings(request_samples=100, visibility_samples=20),
                                   load_probe=lambda: {"available": False})


def test_blocked_runtime_report_preserves_population_and_has_no_exception_values(failed_report):
    measure.validate_metadata_report(failed_report)
    assert failed_report["request_unavailable_population"]["censored_or_failed"] == 200
    assert failed_report["visibility_unavailable_population"]["censored_or_failed"] == 20
    assert failed_report["status"] == "failed"
    assert "PRIVATE_CONNECTION_STRING" not in json.dumps(failed_report)


@pytest.mark.parametrize("mutation", ["payload", "scope", "source_hash", "ownership", "status", "load", "clock"])
def test_artifact_validator_rejects_unbound_or_overclaiming_reports(failed_report, mutation):
    changed = deepcopy(failed_report)
    if mutation == "payload":
        changed["response_body"] = "PRIVATE_REQUEST_VALUE"
    elif mutation == "scope":
        changed["claims"]["wp11_complete"] = True
    elif mutation == "source_hash":
        changed["source_binding"]["runtime_files_sha256"] = "0" * 64
    elif mutation == "ownership":
        changed["owned_resources"]["namespace"] = "lineage-measure-" + "0" * 32
    elif mutation == "status":
        changed["status"] = "measured_scoped_checks_passed"
    elif mutation == "load":
        changed["load"]["holds"] = True
    else:
        changed["finished_monotonic_ns"] = changed["started_monotonic_ns"] - 1
    with pytest.raises(ValueError, match="^Invalid metadata measurement report$"):
        measure.validate_metadata_report(changed)


def test_host_api_restores_previous_alarm_handler(tmp_path, monkeypatch):
    def unavailable(self):
        raise ConnectionError()
    monkeypatch.setattr(measure.RuntimeResources, "start", unavailable)
    args = SimpleNamespace(state_dir=tmp_path / "measurement", broker="127.0.0.1:19092", unavailable_broker=None,
                           bolt_url="bolt://127.0.0.1:17687", load_url=None, source_sha256="a" * 64, config_sha256="b" * 64)
    original = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.setitimer(signal.ITIMER_REAL, 0)
    handler = lambda signum, frame: None
    try:
        signal.signal(signal.SIGALRM, handler)
        signal.setitimer(signal.ITIMER_REAL, 10)
        measure.run_measurement(args, measure.Settings(), load_probe=lambda: {"available": False})
        assert signal.getsignal(signal.SIGALRM) is handler
        assert 0 < signal.getitimer(signal.ITIMER_REAL)[0] <= 10
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, original)
        if previous_timer[0]:
            signal.setitimer(signal.ITIMER_REAL, *previous_timer)


@pytest.fixture
def complete_report(failed_report):
    """Synthetic validator fixture only, never emitted as execution evidence."""
    report = deepcopy(failed_report)
    report.pop("request_unavailable_population")
    report.pop("visibility_unavailable_population")
    report.update(started_monotonic_ns=100, finished_monotonic_ns=1000, failure_categories=[],
                  synthetic_event_time="2026-11-28T16:00:00Z")
    counts = {key: 0 for key in ("accepted", "sent", "dropped", "invalid", "failed", "pending")}
    stats = {"handler_errors": 0, "handled_requests": 200,
             "fault_emitter_created": True, "visibility_emitter_created": False,
             "fault_emitter": {**counts, "accepted": 100, "failed": 100}, "visibility_emitter": counts}
    rows = [{"sequence": i, "mode": arm, "started_ns": 200, "status": "ok", "duration_ns": 10}
            for i in range(100) for arm in ("off", "on")]
    report["request"] = {arm: measure.distribution([row for row in rows if row["mode"] == arm], expected=100, percentile=99)
                         for arm in ("off", "on")}
    report["request"].update(samples=rows, p99_delta_ms=0, bar_ms_exclusive=1, warmup_planned_per_arm=20,
        warmup_attempted=40, additional_fault_probe_planned=0, warmup_errors=0, counterbalance="separate_process_off_on_on_off", before=stats,
        actual_fault_observed_before_samples=True, failure_category=None)
    report["request"]["blocks"] = [{"block": i, "mode": mode,
        "process_role": "emitter_" + ("disabled" if mode == "off" else "enabled") + "_http_producer",
        "process_identity_sha256": str(i) * 64, "samples_planned": 50, "samples_attempted": 50,
        "warmup_planned": 10, "fault_observed_before_samples": mode == "on",
        "final": {**stats, "fault_emitter_created": mode == "on", "fault_emitter": stats["fault_emitter"] if mode == "on" else counts}}
        for i, mode in enumerate(("off", "on", "on", "off"))]
    rows = [{"sequence": i, "event_sha256": measure.digest(measure.make_event(report["run_id"], i, report["synthetic_event_time"])),
             "started_ns": 300, "status": "ok", "duration_ns": 20, "http_duration_ns": 5} for i in range(20)]
    report["visibility"] = {**measure.distribution(rows, expected=20, percentile=95), "samples": rows,
        "bar_ms_inclusive": 900000, "poll_interval_seconds": 0.1, "elapsed_ns": 20, "failure_category": None,
        "observation": "accepted_receipt_parquet_hash_plus_exact_graph_relationship_and_evidence_identity"}
    report["producer_final"] = stats
    sampler = {**report["load"]["sampler"], "started": True, "joined": True, "forced_termination": False,
               "failure_category": None, "python_threads_at_start": 1, "os_threads_at_start": 1,
               "process_identity_sha256": "c" * 64}
    report["load"] = measure.load_summary([load_read(303,304,100), load_read(315,316,101)],
                                          report["visibility"]["samples"], sampler)
    report["scoped_checks"] = measure.scoped_checks(report)
    report["status"] = "measured_scoped_checks_passed"
    return report


def test_complete_metadata_schema_validates_but_retains_scope_limits(complete_report):
    measure.validate_metadata_report(complete_report)
    assert not complete_report["claims"]["full_in10_acceptance"]
    assert not complete_report["claims"]["wp11_complete"]


@pytest.mark.parametrize("mutation", ["dropped_row", "p99", "event_identity", "clock", "value_in_known_field"])
def test_complete_report_cannot_lose_samples_or_falsify_metrics(complete_report, mutation):
    report = deepcopy(complete_report)
    if mutation == "dropped_row":
        report["request"]["samples"].pop()
    elif mutation == "p99":
        report["request"]["p99_delta_ms"] = -1
    elif mutation == "event_identity":
        report["visibility"]["samples"][0]["event_sha256"] = "0" * 64
    elif mutation == "clock":
        report["request"]["samples"][0]["started_ns"] = 99
    else:
        report["load"]["samples"][0]["state"] = "PRIVATE_REQUEST_VALUE"
    with pytest.raises(ValueError):
        measure.validate_metadata_report(report)


def test_correlation_accepts_real_local_archive_and_merge_projection(tmp_path):
    from lineage.archive import EventArchive
    from lineage.pipeline import RuntimePipeline
    event = measure.make_event("a" * 32, 0, "2026-11-28T16:00:00Z")
    archive = EventArchive(tmp_path / "archive")
    try:
        pipeline = RuntimePipeline(archive)
        pipeline.process(event, recorded_at="2026-11-28T16:00:01Z")
        row = next(iter(pipeline.engine.graph.as_of("2026-11-28T16:00:01Z").values()))
        assert measure.correlate(event, archive.read(measure.digest(event)), row)
    finally:
        archive.close()


def test_counter_reset_never_becomes_a_loaded_measurement_pass():
    result = measure.load_summary([{"available": True, "state": "running", "user_count": 5,
                                    "num_requests": count} for count in (100, 1)])
    assert result["request_count_delta"] == -99
    assert not result["holds"] and not result["counter_monotonic"]


def test_largest_allowed_metadata_report_stays_below_one_mib(complete_report):
    report = deepcopy(complete_report)
    report["configuration"].update(request_samples=2000, visibility_samples=500)
    request_rows = [{"sequence": i, "mode": arm, "started_ns": 200, "status": "ok", "duration_ns": 10}
                    for i in range(2000) for arm in ("off", "on")]
    report["request"]["samples"] = request_rows
    for arm in ("off", "on"):
        report["request"][arm] = measure.distribution([row for row in request_rows if row["mode"] == arm], expected=2000, percentile=99)
    for block in report["request"]["blocks"]:
        block.update(samples_planned=1000, samples_attempted=1000)
    rows = [{"sequence": i, "event_sha256": measure.digest(measure.make_event(report["run_id"], i, report["synthetic_event_time"])),
             "started_ns": 300, "status": "ok", "duration_ns": 20, "http_duration_ns": 5} for i in range(500)]
    report["visibility"].update(samples=rows, **measure.distribution(rows, expected=500, percentile=95))
    measure.validate_metadata_report(report)
    assert len(measure.canonical(report).encode()) < 1024 * 1024


def test_observer_error_cannot_pass_even_when_completed_rows_exist(complete_report):
    complete_report["visibility"]["failure_category"] = "visibility_observation_unavailable"
    assert not measure.scoped_checks(complete_report)["runtime_http_to_visible_p95_at_most_15_minutes"]


def test_real_cli_loopback_infrastructure_refusal_retains_blocked_populations(tmp_path):
    """Real driver failures only; no listener, Kafka service or DB is contacted."""
    with socket.socket() as kafka, socket.socket() as bolt:
        kafka.bind(("127.0.0.1", 0))
        bolt.bind(("127.0.0.1", 0))
        output = tmp_path / "result.json"
        result = subprocess.run([sys.executable, str(ROOT / "twin/measure.py"),
            "--state-dir", str(tmp_path / "state"), "--output", str(output),
            "--source-sha256", "a" * 64, "--config-sha256", "b" * 64,
            "--broker", "127.0.0.1:" + str(kafka.getsockname()[1]),
            "--bolt-url", "bolt://127.0.0.1:" + str(bolt.getsockname()[1]),
            "--load-url", "http://127.0.0.1:1/stats/requests", "--request-samples", "100",
            "--visibility-samples", "20"], cwd=ROOT, capture_output=True, text=True, timeout=15)
    assert result.returncode == 1, result.stdout
    report = json.loads(output.read_text())
    measure.validate_metadata_report(report)
    assert report["status"] == "failed" and report["request"] is report["visibility"] is None
    assert report["request_unavailable_population"]["censored_or_failed"] == 200
    assert report["visibility_unavailable_population"]["censored_or_failed"] == 20


def test_actual_worker_profile_uses_known_nodes_and_unique_provenance():
    first = measure.make_event("a" * 32, 0, "2026-11-28T16:00:00Z", "actual_reference_worker")
    second = measure.make_event("a" * 32, 1, "2026-11-28T16:00:00Z", "actual_reference_worker")
    assert first["edge"] == second["edge"] == {"type": "CALLS",
        "from": {"namespace": "svc://otel-demo", "name": "frontend"},
        "to": {"namespace": "svc://otel-demo", "name": "checkout"}}
    assert first["producer"] == second["producer"]
    assert first["evidence"]["rawRef"] != second["evidence"]["rawRef"]
    projection = measure.expected_projection(first)
    assert measure.projected_membership(first, projection)
    assert not measure.projected_membership(second, projection), "Preexisting edge falsely satisfied a new event"
    projection["evidence"][0]["producer"] = "different@1.0.0"
    with pytest.raises(ValueError):
        measure.projected_membership(first, projection)


def test_real_merger_keeps_same_producer_probe_references_in_current_view(tmp_path):
    from lineage.archive import EventArchive
    from lineage.pipeline import RuntimePipeline
    events = [measure.make_event("a" * 32, i, "2026-11-28T16:00:00Z", "actual_reference_worker") for i in range(20)]
    archive = EventArchive(tmp_path / "archive")
    try:
        pipeline = RuntimePipeline(archive)
        for sequence, event in enumerate(events):
            pipeline.process(event, recorded_at=f"2026-11-28T16:00:{sequence + 1:02d}Z")
        rows = pipeline.engine.graph.as_of("2026-11-28T16:00:30Z")
        assert len(rows) == 1
        current = next(iter(rows.values()))
        assert len(current["evidenceRefs"]) == 20
        assert all(measure.projected_membership(event, current) for event in events)
    finally:
        archive.close()


def test_actual_worker_observer_rejects_foreign_archive_proof_before_graph_read(tmp_path):
    events = [measure.make_event("a" * 32, 0, "2026-11-28T16:00:00Z", "actual_reference_worker")]
    observer = measure.ExistingRuntimeResources(tmp_path, "a" * 32, "127.0.0.1:1", "bolt://127.0.0.1:1",
                                                receipt_probe=lambda digests: {"0" * 64: True})
    with pytest.raises(ValueError, match="Invalid actual-worker archive proof"):
        observer.observations(events)
    assert observer.worker is observer.admin is None
    assert not observer.namespace_acquired and not observer.created_topics


def test_actual_worker_cleanup_cannot_delete_or_stop_shared_resources(tmp_path):
    actions = []
    class ReadDriver:
        def session(self):
            raise AssertionError("Cleanup attempted a shared graph query")
        def close(self):
            actions.append("close_read_driver")
    observer = measure.ExistingRuntimeResources(tmp_path, "a" * 32, "127.0.0.1:1", "bolt://127.0.0.1:1",
                                                receipt_probe=lambda digests: {})
    observer.driver = ReadDriver()
    result = observer.close()
    assert actions == ["close_read_driver"]
    assert result["topics_created"] == result["topics_removed"] == 0
    assert observer.worker is None and not observer.namespace_acquired


def test_validator_rejects_background_emitter_in_disabled_block(complete_report):
    complete_report["request"]["blocks"][0]["final"]["fault_emitter_created"] = True
    with pytest.raises(ValueError):
        measure.validate_metadata_report(complete_report)


def load_read(start, end, count, *, available=True):
    return {"at": "2026-11-28T16:00:00Z", "monotonic_ns": end, "probe_started_ns": start,
            "probe_finished_ns": end, "probe_status": "complete" if available else "unavailable",
            "available": available, **({"state": "running", "user_count": 5, "num_requests": count} if available else {})}


def visibility_row(start, end, *, sequence=0, status="ok"):
    return {"sequence": sequence, "started_ns": start, "status": status,
            "duration_ns": end-start if status == "ok" else None,
            **({"lower_bound_ns": end-start} if status != "ok" else {})}


@pytest.mark.parametrize("samples,coverage,observed", [
    ([load_read(150,150,100), load_read(250,250,200), load_read(305,305,200), load_read(325,325,200)], [(300,320)], False),
    ([load_read(305,306,200), load_read(325,326,201)], [(300,320)], False),
    ([load_read(303,304,200), load_read(316,318,201)], [(300,320)], True),
    ([load_read(295,306,200), load_read(310,315,201)], [(300,320)], False),
    ([load_read(299,300,200), load_read(301,302,201)], [(300,301)], False),
    ([load_read(307,308,200), load_read(332,334,201)], [(300,310),(330,340)], False),
])
def test_candidate11_visibility_overlap_cannot_credit_outside_or_gap_progress(samples, coverage, observed):
    rows = [visibility_row(start, end, sequence=i) for i,(start,end) in enumerate(coverage)]
    result = measure.visibility_overlap(samples, rows)
    assert (result["status"] == "observed") is observed
    if observed:
        assert result["proof_sample_indices"] == [0,1] and result["request_count_delta"] == 1
    else:
        assert result["proof_sample_indices"] == []


def test_candidate11_zero_and_missing_success_durations_remain_failed_in_population():
    rows = [{"sequence": i, "status": "ok", "duration_ns": 0 if i % 2 else None} for i in range(100)]
    result = measure.distribution(rows, expected=100, percentile=99)
    assert result["denominator"] == result["censored_or_failed"] == result["invalid_success_durations"] == 100
    assert not result["all_successful"] and result["percentile_ms"] is None


def test_candidate11_observed_zero_baseline_cannot_pass(complete_report):
    for arm in ("off", "on"):
        complete_report["request"][arm]["percentile_ms"] = 0
    assert not measure.scoped_checks(complete_report)["python_request_p99_delta_under_1ms_with_real_transport_failure"]


def test_candidate11_load_sampler_starts_and_joins_an_owned_process():
    script = '''
from scripts import run_operational_pilot
from twin import measure
measure.source_binding()
count = 0
def probe():
    global count
    count += 1
    return {"available": True, "state": "running", "user_count": 5, "num_requests": count}
sampler = measure.LoadSampler(probe, "a" * 32)
try:
    sampler.start()
    sampler.sample_once()
    sampler.sample_once()
    assert [row["num_requests"] for row in sampler.samples] == [1,2]
    assert count == 0, "The callback was called in the parent"
    assert all(row["probe_started_ns"] <= row["probe_finished_ns"] for row in sampler.samples)
finally:
    sampler.close()
assert sampler.metadata()["joined"] and not sampler.metadata()["forced_termination"]
assert sampler.metadata()["os_threads_at_start"] == 1
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=ROOT, capture_output=True, text=True, timeout=8)
    assert result.returncode == 0, result.stderr


def test_candidate11_saved_review_case_is_now_unproven(complete_report):
    rows = [load_read(ns, ns, count) for ns,count in ((150,100),(250,200),(305,200),(325,200))]
    result = measure.load_summary(rows, complete_report["visibility"]["samples"], complete_report["load"]["sampler"])
    assert result["request_count_delta"] == 100
    assert result["visibility_overlap"]["status"] == "overlap_unproven"
    assert not result["holds"]
    complete_report["load"] = result
    complete_report["scoped_checks"] = measure.scoped_checks(complete_report)
    complete_report["status"] = "failed"
    measure.validate_metadata_report(complete_report)
    complete_report["load"]["holds"] = True
    with pytest.raises(ValueError):
        measure.validate_metadata_report(complete_report)


@pytest.mark.parametrize("mutation", ["post", "straddle", "gap", "proof", "zero", "missing"])
def test_candidate11_validator_recomputes_overlap_and_duration_validity(complete_report, mutation):
    report = deepcopy(complete_report)
    if mutation == "post":
        report["load"]["samples"][1].update(probe_started_ns=325, probe_finished_ns=326, monotonic_ns=326)
    elif mutation == "straddle":
        report["load"]["samples"][0]["probe_started_ns"] = 299
    elif mutation == "gap":
        for row in report["visibility"]["samples"]:
            row.update(started_ns=300 if row["sequence"] < 10 else 340, duration_ns=10)
    elif mutation == "proof":
        report["load"]["visibility_overlap"]["proof_sample_indices"] = [1,0]
    else:
        report["request"]["samples"][0]["duration_ns"] = 0 if mutation == "zero" else None
        rows = [row for row in report["request"]["samples"] if row["mode"] == "off"]
        report["request"]["off"] = measure.distribution(rows, expected=100, percentile=99)
        assert report["request"]["off"]["denominator"] == 100
        assert report["request"]["off"]["censored_or_failed"] == 1
        report["scoped_checks"] = measure.scoped_checks(report)
        report["status"] = "failed"
    with pytest.raises(ValueError):
        measure.validate_metadata_report(report)


def test_candidate11_failed_duration_keeps_a_reviewable_fixed_population(complete_report):
    report = deepcopy(complete_report)
    report["request"]["samples"][0].update(status="invalid_duration", duration_ns=None)
    rows = [row for row in report["request"]["samples"] if row["mode"] == "off"]
    report["request"]["off"] = measure.distribution(rows, expected=100, percentile=99)
    report["scoped_checks"] = measure.scoped_checks(report)
    report["status"] = "failed"
    measure.validate_metadata_report(report)
    assert report["request"]["off"]["denominator"] == 100
    assert report["request"]["off"]["censored_or_failed"] == 1


def test_candidate11_fast_visibility_does_not_wait_for_load_progress(monkeypatch):
    class Sampler:
        failure = None
        def begin(self):
            self.began = True
        def drain(self):
            self.drained = True
        def pause(self):
            self.paused = True
    sampler = Sampler()
    def request(port, path, sequence, mode, timeout):
        return {"sequence": sequence, "started_ns": time.perf_counter_ns(), "status": "ok", "duration_ns": 1}
    monkeypatch.setattr(measure, "request_once", request)
    resources = SimpleNamespace(worker=None, observations=lambda events: {i: True for i in range(len(events))})
    events = [measure.make_event("a" * 32, i, "2026-11-28T16:00:00Z") for i in range(20)]
    result = measure.measure_visibility(1, measure.Settings(visibility_samples=20), resources, events, sampler)
    assert result["all_successful"] and result["failure_category"] is None
    assert sampler.began and sampler.drained and sampler.paused
    assert measure.visibility_overlap([], result["samples"])["status"] == "overlap_unproven"


def test_candidate11_forced_sampler_stop_cannot_supply_load_proof(complete_report):
    sampler = {**complete_report["load"]["sampler"], "forced_termination": True, "failure_category": "load_sampler_forced_stop"}
    result = measure.load_summary(complete_report["load"]["samples"], complete_report["visibility"]["samples"], sampler)
    assert not result["holds"]
    assert result["visibility_overlap"]["reason"] == "sampler_lifecycle_unproven"


def test_candidate11_native_thread_guard_refuses_before_fork(monkeypatch):
    original = Path.iterdir
    monkeypatch.setattr(Path, "iterdir", lambda path: iter([Path("one"),Path("two")]) if str(path)=="/proc/self/task" else original(path))
    monkeypatch.setattr(measure.threading, "active_count", lambda: 1)
    sampler = measure.LoadSampler(lambda: {"available": False}, "a" * 32)
    with pytest.raises(ValueError, match="quiescent main thread"):
        sampler.start()
    assert sampler.process is None and sampler.metadata()["failure_category"] == "unsafe_fork_context"


def test_candidate11_sampler_timeout_and_count_limit_are_bounded_in_fresh_process():
    script = '''
import time
from twin import measure
measure.LOAD_PROBE_TIMEOUT = 0.05
measure.LOAD_STOP_GRACE = 0.2
measure.LOAD_MAX_SAMPLES = 2
sampler = measure.LoadSampler(lambda: time.sleep(10), "a" * 32)
try:
    sampler.start()
    sampler.sample_once()
    sampler.sample_once()
    assert len(sampler.samples) == 2
    assert all(row["probe_status"] == "timed_out" and row["available"] is False for row in sampler.samples)
    try:
        sampler.sample_once()
    except ValueError:
        pass
    else:
        raise AssertionError("Sample count limit was ignored")
finally:
    sampler.close()
assert sampler.metadata()["joined"] and not sampler.metadata()["forced_termination"]
assert sampler.metadata()["failure_category"] == "load_sampler_limit"
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=ROOT, capture_output=True, text=True, timeout=8)
    assert result.returncode == 0, result.stderr


def test_candidate11_owned_sampler_hard_stop_is_joined_and_not_claimed_clean():
    script = '''
import signal, tempfile, time
from pathlib import Path
from twin import measure
measure.LOAD_STOP_GRACE = 0.05
with tempfile.TemporaryDirectory() as folder:
    marker = Path(folder) / "entered"
    def probe():
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGALRM, signal.SIG_IGN)
        marker.write_text("entered")
        while True:
            time.sleep(1)
    sampler = measure.LoadSampler(probe, "a" * 32)
    try:
        sampler.start()
        sampler.begin()
        deadline = time.monotonic()+2
        while not marker.exists() and time.monotonic()<deadline:
            time.sleep(0.01)
        assert marker.exists()
    finally:
        sampler.close()
    assert sampler.metadata()["joined"] and sampler.metadata()["forced_termination"]
    assert sampler.metadata()["failure_category"] == "load_sampler_forced_stop"
    sampler.close()
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=ROOT, capture_output=True, text=True, timeout=8)
    assert result.returncode == 0, result.stderr


def test_candidate11_public_api_contains_prelude_deadline_and_restores_alarm(tmp_path, monkeypatch):
    def deadline():
        raise measure.MeasurementDeadline("private setup diagnostic")
    monkeypatch.setattr(measure, "source_binding", deadline)
    args = SimpleNamespace(state_dir=tmp_path / "measurement", broker="127.0.0.1:19092", unavailable_broker=None,
                           bolt_url="bolt://127.0.0.1:17687", load_url=None, source_sha256="a" * 64, config_sha256="b" * 64)
    original = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.setitimer(signal.ITIMER_REAL, 0)
    handler = lambda signum, frame: None
    try:
        signal.signal(signal.SIGALRM, handler)
        signal.setitimer(signal.ITIMER_REAL, 10)
        with pytest.raises(TimeoutError, match="^Measurement deadline exceeded$") as error:
            measure.run_measurement(args, measure.Settings(), load_probe=lambda: {"available": False})
        assert error.value.__suppress_context__
        assert signal.getsignal(signal.SIGALRM) is handler
        assert 0 < signal.getitimer(signal.ITIMER_REAL)[0] <= 10
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, original)
        if previous_timer[0]:
            signal.setitimer(signal.ITIMER_REAL, *previous_timer)


def test_candidate11_public_api_contains_deadline_while_arming_timer(monkeypatch):
    original = signal.getsignal(signal.SIGALRM)
    setitimer = signal.setitimer
    previous_timer = setitimer(signal.ITIMER_REAL, 0)
    handler = lambda signum, frame: None
    injected = False
    def immediate_deadline(which, seconds, interval=0):
        nonlocal injected
        if seconds > 0 and not injected:
            injected = True
            signal.getsignal(signal.SIGALRM)(signal.SIGALRM, None)
        return setitimer(which, seconds, interval)
    monkeypatch.setattr(measure, "_run_measurement", lambda *args, **kwargs: pytest.fail("Deadline must precede setup"))
    try:
        signal.signal(signal.SIGALRM, handler)
        setitimer(signal.ITIMER_REAL, 10)
        monkeypatch.setattr(signal, "setitimer", immediate_deadline)
        with pytest.raises(TimeoutError, match="^Measurement deadline exceeded$"):
            measure.run_measurement(None, measure.Settings())
        assert injected and signal.getsignal(signal.SIGALRM) is handler
        assert 0 < signal.getitimer(signal.ITIMER_REAL)[0] <= 10
    finally:
        setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, original)
        if previous_timer[0]:
            setitimer(signal.ITIMER_REAL, *previous_timer)
