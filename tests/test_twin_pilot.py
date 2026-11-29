"""One-trial pilot orchestration with fake clocks and commands, never a live demo."""
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("twin_pilot", ROOT / "twin/pilot.py")
pilot = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pilot)
SECRET = "synthetic-payload-never-in-pilot-artifacts"
IMAGE = "sha256:" + "a" * 64


class FakeClock:
    def __init__(self):
        self.seconds = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.seconds

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.seconds += seconds

    def utc(self):
        return (datetime(2026, 11, 28, tzinfo=timezone.utc) + timedelta(seconds=self.seconds)).isoformat()


class FakeCommands:
    def __init__(self, state, clock):
        self.state, self.clock = state, clock
        self.calls = []
        self.started = self.stopped = False
        self.preexisting_container = self.preexisting_volume = False
        self.driver = "overlay2"
        self.start_elapsed = 12
        self.start_code = 0
        self.start_exception = None
        self.report_mutation = lambda report: None
        self.health_mutation = lambda rows, count: None
        self.health_calls = self.flow_calls = 0
        self.locust_calls = 0
        self.locust_mutation = lambda value, count: None
        self.no_receipt_growth = False
        self.stop_fails = False
        self.containers = {f"{index:064x}": name for index, name in enumerate(sorted(pilot.EXPECTED), 1)}
        self.stopped_containers = set()

    def __call__(self, args, **kwargs):
        self.calls.append((list(args), kwargs))
        stdout, code = "", 0
        if args[0] == "git":
            stdout = "b" * 40 if args[2] == str(ROOT) else pilot.start.DEMO_COMMIT
        elif args[:2] == ["docker", "info"]:
            stdout = json.dumps({"driver": self.driver, "root": "/actual-docker-root", "secret": SECRET})
        elif args[:3] == ["docker", "image", "inspect"]:
            stdout = IMAGE
        elif args[:3] == ["docker", "volume", "ls"]:
            stdout = SECRET if self.preexisting_volume else ""
        elif args[:2] == ["docker", "ps"]:
            if self.preexisting_container or self.started and not self.stopped:
                if "--format" in args:
                    stdout = "\n".join(f"{key} {name}" for key, name in self.containers.items()
                                       if "-a" in args or key not in self.stopped_containers)
                else:
                    stdout = "c" * 64
        elif args[:2] == ["docker", "stop"]:
            if self.stop_fails:
                code = 1
            else:
                self.stopped_containers.update(args[4:])
                self.stopped = self.stopped_containers == set(self.containers)
        elif len(args) > 1 and args[1].endswith("start.py"):
            assert args[args.index("--timeout") + 1] == "900"
            assert kwargs["timeout"] == 900 and kwargs["capture"] is False
            self.started = True
            self.clock.seconds += self.start_elapsed
            rows = [{"service": name, "state": "running", "health": "healthy"} for name in sorted(pilot.EXPECTED)]
            report = {"demoCommit": pilot.start.DEMO_COMMIT, "scope": "full-demo", "status": "passed", "phase": "complete",
                      "elapsedSeconds": self.start_elapsed, "timeoutSeconds": 900, "expectedServices": 28,
                      "expectedServiceNames": sorted(pilot.EXPECTED), "services": rows, "allRunning": True,
                      "allContainersHealthy": True, "exactServiceSet": True,
                      "workerImageId": IMAGE, "probeSha256": __import__("hashlib").sha256(b"synthetic-probe").hexdigest(),
                      "oneShotPrerequisites": [{"service": "lineage-topics", "status": "completed", "exitCode": 0}],
                      "raw_exception": SECRET}
            self.report_mutation(report)
            (self.state / "startup.json").write_text(json.dumps(report))
            if self.start_exception:
                raise self.start_exception
            code = self.start_code
        elif args[:2] == ["docker", "compose"] and "ps" in args:
            self.health_calls += 1
            rows = [{"Service": name, "State": "running", "Health": "healthy", "Command": SECRET} for name in sorted(pilot.EXPECTED)]
            self.health_mutation(rows, self.health_calls)
            stdout = json.dumps(rows)
        elif args[:2] == ["docker", "compose"] and "exec" in args:
            if "load-generator" in args:
                assert kwargs["timeout"] == 10
                self.locust_calls += 1
                value = {"available": True, "state": "running", "user_count": 5,
                         "num_requests": 100 + self.locust_calls * 10, "raw": SECRET}
                self.locust_mutation(value, self.locust_calls)
                stdout = json.dumps(value)
            else:
                self.flow_calls += 1
                stdout = json.dumps({"accepted_receipts": 5 if self.flow_calls == 1 or self.no_receipt_growth else 10,
                                     "outbox_total": 3, "outbox_sent": 3, "graph_revisions": 4, "graph_nodes": 4,
                                     "graph_versions": 4, "raw": SECRET})
        else:
            raise AssertionError(f"unexpected fake command {args[:3]}")
        return subprocess.CompletedProcess(args, code, stdout, SECRET)


@pytest.fixture
def trial(tmp_path, monkeypatch):
    twin = tmp_path / "twin"
    state = twin / ".state"
    (state / "bin").mkdir(parents=True)
    probe = state / "bin/lineage-healthcheck"
    probe.write_bytes(b"synthetic-probe")
    probe.chmod(0o700)
    monkeypatch.setattr(pilot, "TWIN", twin)
    clock = FakeClock()
    commands = FakeCommands(state, clock)
    stats_calls, score_calls, disks = [], [], []

    def stats(path, **kwargs):
        stats_calls.append((path, kwargs))
        return {"raw_files": {"traces.jsonl": {"present": True, "size_bytes": 42, "sha256": "f" * 64,
                                                 "complete_jsonl_lines": 1, "max_complete_jsonl_line_bytes": 42,
                                                 "trailing_bytes": 0, "jsonl_validated": False, "processed": False,
                                                 "raw": SECRET}}, "failure_categories": []}

    def score(path, window, **kwargs):
        assert commands.stopped, "offline scoring competed with the running demo"
        assert window["duration_seconds"] >= 600
        assert kwargs == {"timeout_seconds": 180, "memory_limit_mb": 8192, "max_capture_bytes": 4 * pilot.GIB,
                          "max_line_bytes": 128 * 1024 ** 2}
        score_calls.append((path, window, kwargs))
        return {"status": "pass", "precision": {"hit": 19, "observed": 20, "expected": 20, "bar": 0.95},
                "raw_capture_replayed": True, "raw_files": stats(path)["raw_files"], "failure_categories": [],
                "edges": {"extra": [{"from": SECRET}]}, "raw": SECRET,
                "counts": {"data_edges": 20, "control_edges": 1, "collector_events": 44, "redacted_endpoints": 0}}

    def disk(path, run):
        assert path == Path("/actual-docker-root"), "workspace substituted for the Docker root"
        disks.append(path)
        return {"free_bytes": 60 * pilot.GIB, "total_bytes": 100 * pilot.GIB, "method": "statvfs", "raw": SECRET}

    kwargs = {"demo": tmp_path / "reference-demo", "state": state, "output": tmp_path / "results", "clock": clock,
              "run": commands, "stats": stats, "score": score, "disk_probe": disk,
              "memory_probe": lambda: {"total_bytes": 16 * pilot.GIB, "available_bytes": 8 * pilot.GIB, "raw": SECRET}}
    return kwargs, commands, clock, stats_calls, score_calls, disks


def test_full_ten_minute_trial_stops_before_scoring_and_records_only_metadata(trial):
    kwargs, commands, clock, stats_calls, score_calls, disks = trial
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "passed", report["failure_categories"]
    assert report["purpose"] == "readiness_feasibility_pilot"
    assert report["run_window"]["duration_seconds"] == 600
    assert len(report["load"]["samples"]) == 21
    assert clock.sleeps == [30] * 20
    assert len(disks) == 22 and report["flow"]["holds"]
    assert report["flow"]["baseline"]["outbox_total"] == report["flow"]["final"]["outbox_total"]
    assert report["load"]["traffic"]["holds"] and report["load"]["traffic"]["all_active"]
    assert report["load"]["traffic"]["request_count_delta"] == 210 and commands.locust_calls == 22
    assert len(score_calls) == 1 and stats_calls
    assert report["startup_scope"]["image_preparation_included"] is False
    assert not any(report["claims"].values())
    marker = json.loads((kwargs["state"] / "pilot-attempt.json").read_text())
    assert marker == {"schema_version": 1, "project": pilot.PROJECT, "run_id": report["run_id"], "fresh_project_acquired": True}
    for name in ("pilot.json", "startup.json", "smoke.json"):
        assert SECRET not in (kwargs["output"] / name).read_text()
    assert all("down" not in args and "rm" not in args for args, _ in commands.calls)


@pytest.mark.parametrize("kind", ["container", "volume", "state", "stale_marker"])
def test_refuses_existing_baselines_without_stopping_or_owning_project(trial, kind):
    kwargs, commands, _, stats_calls, score_calls, _ = trial
    if kind == "container":
        commands.preexisting_container = True
    elif kind == "volume":
        commands.preexisting_volume = True
    elif kind == "state":
        (kwargs["state"] / "capture").mkdir()
    else:
        (kwargs["state"] / "pilot-attempt.json").write_text(json.dumps({"run_id": "0" * 32, "fresh_project_acquired": True}))
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and not commands.started and not commands.stopped
    assert not report["ownership"]["acquired"] and not report["shutdown"]["attempted"]
    assert all("stop" not in args for args, _ in commands.calls)
    assert stats_calls and not score_calls
    if kind == "stale_marker":
        assert report["run_id"] != json.loads((kwargs["state"] / "pilot-attempt.json").read_text())["run_id"]


def test_vfs_capacity_uses_actual_docker_root_and_never_starts(trial):
    kwargs, commands, _, _, score_calls, _ = trial
    commands.driver = "vfs"
    seen = []

    def disk(path, _run):
        seen.append(path)
        return {"free_bytes": 49 * pilot.GIB, "total_bytes": 100 * pilot.GIB, "method": "statvfs"}

    report = pilot.run_pilot(**{**kwargs, "disk_probe": disk})
    assert seen == [Path("/actual-docker-root")]
    assert report["first_failure"] == "insufficient_vfs_capacity"
    assert not commands.started and not commands.stopped and not score_calls


def test_docker_root_permission_fallback_is_bounded_read_only_sudo(monkeypatch):
    def denied(path):
        raise PermissionError(SECRET)
    monkeypatch.setattr(pilot.os, "statvfs", denied)
    calls = []

    def command(args, **kwargs):
        calls.append((args, kwargs))
        return subprocess.CompletedProcess(args, 0, "4096:123:456", SECRET)

    result = pilot.docker_disk(Path("/private/docker"), command)
    assert result == {"free_bytes": 4096 * 123, "total_bytes": 4096 * 456, "method": "sudo_stat_read_only"}
    assert calls == [(["sudo", "-n", "stat", "-f", "--format=%S:%a:%b", "--", "/private/docker"], {"timeout": 10})]


@pytest.mark.parametrize("mode", ["actual_elapsed", "reported_elapsed", "loosened_starter_timeout"])
def test_startup_900_seconds_is_enforced_independently(trial, mode):
    kwargs, commands, clock, stats_calls, score_calls, _ = trial
    if mode == "actual_elapsed":
        commands.start_elapsed = 901
        commands.report_mutation = lambda value: value.update(elapsedSeconds=20)
    elif mode == "reported_elapsed":
        commands.report_mutation = lambda value: value.update(elapsedSeconds=901)
    else:
        commands.report_mutation = lambda value: value.update(timeoutSeconds=3600)
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and "startup_deadline_exceeded" in report["failure_categories"]
    assert commands.stopped and commands.health_calls >= 1 and not clock.sleeps
    assert stats_calls and not score_calls


def test_starter_failure_still_observes_health_stops_and_retains_capture_stats(trial):
    kwargs, commands, _, stats_calls, score_calls, _ = trial
    commands.start_exception = subprocess.TimeoutExpired([SECRET], 900, output=SECRET, stderr=SECRET)
    commands.report_mutation = lambda value: value.update(status="failed", phase="full_start", category="command_failed")
    report = pilot.run_pilot(**kwargs)
    assert report["first_failure"] == "startup_deadline_exceeded"
    assert len(report["startup_observation"]["services"]) == 28
    assert commands.stopped and stats_calls and not score_calls
    assert SECRET not in (kwargs["output"] / "pilot.json").read_text()
    assert sum(len(args) > 1 and args[1].endswith("start.py") for args, _ in commands.calls) == 1


def test_fixed_28_services_do_not_trust_rendered_27_service_success(trial):
    kwargs, commands, _, _, score_calls, _ = trial
    commands.report_mutation = lambda value: value.update(expectedServices=27, expectedServiceNames=sorted(pilot.EXPECTED)[:-1])
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and "startup_not_ready" in report["failure_categories"]
    assert not score_calls and commands.stopped


def test_unhealthy_sample_fails_but_retains_full_measurement_window(trial):
    kwargs, commands, clock, _, score_calls, _ = trial

    def unhealthy(rows, count):
        if count == 3:
            rows[0]["Health"] = "unhealthy"

    commands.health_mutation = unhealthy
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and report["first_failure"] == "load_services_not_healthy"
    assert report["run_window"]["duration_seconds"] == 600 and len(clock.sleeps) == 20
    assert not report["load"]["all_healthy"] and score_calls


def test_resource_unsafe_is_the_only_early_load_stop(trial):
    kwargs, commands, clock, stats_calls, score_calls, _ = trial
    samples = [0]

    def disk(path, _run):
        samples[0] += 1
        return {"free_bytes": (60 * pilot.GIB if samples[0] < 3 else pilot.GIB - 1),
                "total_bytes": 100 * pilot.GIB, "method": "statvfs"}

    report = pilot.run_pilot(**{**kwargs, "disk_probe": disk})
    assert report["first_failure"] == "host_resource_unsafe"
    assert report["run_window"]["duration_seconds"] == 30
    assert commands.stopped and stats_calls and not score_calls


def test_forwarding_requires_receipt_growth_not_just_nonzero_counts(trial):
    kwargs, commands, _, _, _, _ = trial
    commands.no_receipt_growth = True
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and "forwarding_proof_failed" in report["failure_categories"]
    assert report["run_window"]["duration_seconds"] >= 600


def test_cannot_score_while_owned_containers_remain_running(trial):
    kwargs, commands, _, stats_calls, score_calls, _ = trial
    commands.stop_fails = True
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and "shutdown_failed" in report["failure_categories"]
    assert report["shutdown"]["drain"]["reason"] == "source_writers_not_stopped"
    assert not report["shutdown"]["drain"]["broker_acknowledged"]
    assert stats_calls and not score_calls


def test_cli_has_no_short_load_or_longer_startup_escape(monkeypatch, tmp_path):
    for option in ("--load-seconds", "--timeout"):
        with pytest.raises(SystemExit) as error:
            pilot.main(["--demo", "reference", "--output", str(tmp_path), option, "1"])
        assert error.value.code == 2


def test_precision_report_rechecks_exact_counts_instead_of_trusting_pass():
    with pytest.raises(ValueError):
        pilot.smoke_summary({"status": "pass", "raw_capture_replayed": True, "failure_categories": [],
                             "precision": {"hit": 18, "observed": 19, "expected": 20, "bar": 0.95, "holds": True}})


@pytest.mark.parametrize("mode,category", [("idle", "load_generator_inactive"), ("no_users", "load_user_count_mismatch"),
                                          ("no_progress", "load_progress_unproven"), ("reset", "load_request_counter_reset"),
                                          ("unavailable", "load_generator_probe_unavailable")])
def test_actual_load_requires_active_users_and_monotonic_increasing_requests(trial, mode, category):
    kwargs, commands, clock, _, _, _ = trial

    def mutate(value, count):
        if mode == "idle":
            value.update(state="stopped", user_count=0)
        elif mode == "no_users" and count == 5:
            value["user_count"] = 0
        elif mode == "no_progress":
            value["num_requests"] = 100
        elif mode == "reset" and count == 10:
            value["num_requests"] = 0
        elif mode == "unavailable" and count == 3:
            value["available"] = False

    commands.locust_mutation = mutate
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and category in report["failure_categories"]
    assert not report["load"]["traffic"]["holds"]
    assert report["run_window"]["duration_seconds"] >= 600 and len(clock.sleeps) == 20
    assert SECRET not in (kwargs["output"] / "pilot.json").read_text()


def test_locust_projection_matches_pinned_2444_shape_and_discards_raw_fields(monkeypatch, capsys):
    import signal
    import urllib.request
    document = {"state": "running", "user_count": 5,
                "stats": [{"name": SECRET, "method": "GET", "num_requests": 123},
                          {"name": "Aggregated", "method": None, "num_requests": 999}],
                "errors": [{"error": SECRET}], "other": SECRET}
    requests = []

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def read(self, limit):
            assert limit == 1048577
            return json.dumps(document).encode()

    class Opener:
        def open(self, url, *, timeout):
            requests.append((url, timeout))
            return Response()

    alarms = []
    monkeypatch.setattr(urllib.request, "build_opener", lambda *handlers: Opener())
    monkeypatch.setattr(signal, "alarm", alarms.append)
    exec(pilot.LOCUST_SCRIPT, {})
    output = capsys.readouterr().out
    assert json.loads(output) == {"available": True, "state": "running", "user_count": 5, "num_requests": 999}
    assert SECRET not in output
    assert requests == [("http://127.0.0.1:8089/stats/requests", 5)]
    assert alarms == [8, 0]


@pytest.mark.parametrize("fault", ["oversized", "ambiguous_total", "exception", "boolean_counter"])
def test_locust_child_rejects_bad_responses_without_raw_diagnostics(monkeypatch, capsys, fault):
    import signal
    import urllib.request

    class Response:
        status = 200

        def __enter__(self):
            if fault == "exception":
                raise ValueError(SECRET)
            return self

        def __exit__(self, *args):
            pass

        def read(self, limit):
            if fault == "oversized":
                return b"x" * limit
            rows = [{"name": "Aggregated", "method": None, "num_requests": True if fault == "boolean_counter" else 9}]
            if fault == "ambiguous_total":
                rows *= 2
            return json.dumps({"state": "running", "user_count": 5, "stats": rows, "raw": SECRET}).encode()

    class Opener:
        def open(self, *args, **kwargs):
            return Response()

    monkeypatch.setattr(urllib.request, "build_opener", lambda *handlers: Opener())
    monkeypatch.setattr(signal, "alarm", lambda seconds: None)
    exec(pilot.LOCUST_SCRIPT, {})
    output = capsys.readouterr().out
    assert json.loads(output) == {"available": False}
    assert SECRET not in output


def test_workflow_supplied_invocation_id_binds_marker_and_report(trial):
    kwargs, _, _, _, _, _ = trial
    invocation = "d" * 32
    report = pilot.run_pilot(**kwargs, invocation_id=invocation)
    marker = json.loads((kwargs["state"] / "pilot-attempt.json").read_text())
    stored = json.loads((kwargs["output"] / "pilot.json").read_text())
    assert invocation == marker["run_id"] == stored["run_id"] == report["run_id"]
    assert report["status"] == "passed"


def test_ownership_is_persisted_before_starter_can_be_interrupted(trial):
    kwargs, commands, _, _, _, _ = trial
    invocation = "e" * 32
    observed = []

    def guarded(args, **options):
        if len(args) > 1 and args[1].endswith("start.py"):
            stored = json.loads((kwargs["output"] / "pilot.json").read_text())
            marker = json.loads((kwargs["state"] / "pilot-attempt.json").read_text())
            assert stored["ownership"]["acquired"] is True
            assert marker["fresh_project_acquired"] is True
            assert stored["run_id"] == marker["run_id"] == invocation
            observed.append(True)
        return commands(args, **options)

    report = pilot.run_pilot(**{**kwargs, "run": guarded}, invocation_id=invocation)
    assert report["status"] == "passed" and observed == [True]


def test_stale_pair_cannot_authorize_fresh_invocation_cleanup_when_report_write_fails(trial, monkeypatch):
    kwargs, commands, _, _, _, _ = trial
    previous, invocation = "a" * 32, "b" * 32
    kwargs["output"].mkdir()
    (kwargs["output"] / "pilot.json").write_text(json.dumps({"run_id": previous, "ownership": {"project": pilot.PROJECT, "acquired": True}}))
    (kwargs["state"] / "pilot-attempt.json").write_text(json.dumps({"schema_version": 1, "project": pilot.PROJECT,
                                                                  "run_id": previous, "fresh_project_acquired": True}))
    monkeypatch.setenv("LINEAGE_PILOT_INVOCATION", invocation)

    def denied(*args, **kwargs):
        raise PermissionError(SECRET)

    monkeypatch.setattr(pilot, "write_json", denied)
    report = pilot.run_pilot(**kwargs, invocation_id=invocation)
    marker = json.loads((kwargs["state"] / "pilot-attempt.json").read_text())
    stored = json.loads((kwargs["output"] / "pilot.json").read_text())
    assert report["status"] == "blocked" and report["run_id"] == invocation
    assert not (invocation == marker["run_id"] == stored["run_id"])
    assert not report["ownership"]["acquired"] and not commands.started and not commands.stopped


def test_invalid_invocation_id_is_not_echoed_or_used_for_ownership(trial):
    kwargs, commands, _, _, _, _ = trial
    report = pilot.run_pilot(**kwargs, invocation_id=SECRET)
    assert report["run_id"] is None and report["first_failure"] == "invalid_invocation_id"
    assert not commands.started and not commands.stopped
    assert SECRET not in (kwargs["output"] / "pilot.json").read_text()


def test_passed_startup_report_requires_its_own_service_rows_to_be_healthy(trial):
    kwargs, commands, _, _, score_calls, _ = trial
    commands.report_mutation = lambda value: value["services"][0].update(health="unhealthy")
    report = pilot.run_pilot(**kwargs)
    assert report["first_failure"] == "startup_report_invalid"
    assert commands.stopped and not score_calls


def test_candidate6_starter_failure_categories_are_retained(trial):
    kwargs, commands, _, _, _, _ = trial
    commands.start_code = 1
    commands.report_mutation = lambda value: value.update(status="failed", phase="validate", category="invalid_timeout", timeoutSeconds=None)
    report = pilot.run_pilot(**kwargs)
    assert report["startup"]["category"] == "invalid_timeout"
    assert report["startup"]["phase"] == "validate" and report["startup"]["timeoutSeconds"] is None


def collector_database(state, value):
    import sqlite3
    folder = state / "collector"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "progress.sqlite"
    with sqlite3.connect(path) as database:
        database.execute("CREATE TABLE health (id INTEGER PRIMARY KEY, value TEXT NOT NULL)")
        database.execute("INSERT INTO health VALUES (1, ?)", (json.dumps(value),))
    return path


def test_collector_diagnostic_is_read_only_bounded_and_discards_new_fields(tmp_path, monkeypatch):
    value = {"status": "error", "category": "input_limit", "updated_at": 1795867200.25,
             "sent": 3, "pending": 4, "input_bytes": 100, "partial_lines": 1, "new_field": SECRET}
    path = collector_database(tmp_path, value)
    before = path.read_bytes()
    original, calls = pilot.sqlite3.connect, []

    def read_only(database_uri, **kwargs):
        assert database_uri == path.as_uri() + "?mode=ro" and kwargs == {"uri": True, "timeout": 0.2}
        calls.append(database_uri)
        connection = original(database_uri, **kwargs)
        with pytest.raises(pilot.sqlite3.OperationalError):
            connection.execute("UPDATE health SET value='changed'")
        return connection

    monkeypatch.setattr(pilot.sqlite3, "connect", read_only)
    assert pilot.collector_health(tmp_path) == {"available": True, **{key: item for key, item in value.items() if key != "new_field"}}
    assert path.read_bytes() == before and len(calls) == 1


@pytest.mark.parametrize("field,value", [("status", SECRET), ("category", SECRET), ("sent", True), ("pending", -1),
                                        ("input_bytes", 2 ** 63), ("partial_lines", 1.5), ("updated_at", float("nan")),
                                        ("updated_at", 1e100), ("updated_at", SECRET), ("snapshot_sha256", SECRET),
                                        ("snapshot_event_sha256", [SECRET]), ("snapshot_events", True),
                                        ("snapshot_acknowledged_events", -1), ("snapshot_complete_lines", 1.5),
                                        ("cycle_started_at", float("nan")), ("cycle_started_at", 1795867201)])
def test_collector_diagnostic_rejects_malicious_values(tmp_path, field, value):
    collector_database(tmp_path, {"status": "ok", "category": "complete", "updated_at": 1795867200, field: value})
    result = pilot.collector_health(tmp_path)
    assert result == {"available": False, "reason": "invalid_record"}
    assert SECRET not in json.dumps(result)


def test_collector_diagnostic_missing_and_oversized_state(tmp_path):
    assert pilot.collector_health(tmp_path) == {"available": False, "reason": "missing_state"}
    collector_database(tmp_path, {"status": "ok", "category": "complete", "updated_at": 1, "raw": SECRET * 4096})
    assert pilot.collector_health(tmp_path) == {"available": False, "reason": "record_too_large"}


@pytest.mark.parametrize("existing", ["container", "volume", "state"])
def test_no_collector_diagnostic_read_when_trial_does_not_own_project(trial, monkeypatch, existing):
    kwargs, commands, _, _, _, _ = trial
    if existing == "container":
        commands.preexisting_container = True
    elif existing == "volume":
        commands.preexisting_volume = True
    else:
        collector_database(kwargs["state"], {"status": "ok", "category": "complete", "updated_at": 1})
    monkeypatch.setattr(pilot, "collector_health", lambda state: pytest.fail("read unowned collector state"))
    report = pilot.run_pilot(**kwargs)
    assert report["collector_health"] == {"available": False, "reason": "not_owned"}


@pytest.mark.parametrize("startup_fails", [False, True])
def test_collector_health_before_and_after_shutdown_is_retained_without_changing_original_gate(trial, monkeypatch, startup_fails):
    kwargs, commands, _, _, _, _ = trial
    commands.start_code = 1 if startup_fails else 0
    reads = []

    def diagnostic(state):
        reads.append((state, commands.stopped))
        return {"available": True, "status": "error", "category": "input_limit", "updated_at": 1}

    original_score = kwargs["score"]

    def score(*args, **options):
        assert reads[-1] == (kwargs["state"], True)
        return original_score(*args, **options)

    monkeypatch.setattr(pilot, "collector_health", diagnostic)
    report = pilot.run_pilot(**{**kwargs, "score": score})
    assert [stopped for _, stopped in reads] == ([False, True] if startup_fails else [False, False, True])
    assert report["shutdown"]["pre_shutdown"]["collector_health"]["category"] == "input_limit"
    assert report["collector_health"]["category"] == "input_limit"
    assert report["status"] == ("blocked" if startup_fails else "passed")


def frozen_capture(state, content=b'{"resourceSpans": []}\n'):
    (state / "capture").mkdir(parents=True, exist_ok=True)
    (state / "capture/traces.jsonl").write_bytes(content)
    (state / "capture/logs.jsonl").write_bytes(b"")
    (state / "changes.jsonl").write_bytes(b"")
    return pilot.source_snapshot(state)


def completed_snapshot(boundary, clock):
    epoch = datetime.fromisoformat(clock.utc()).timestamp()
    return {"available": True, "status": "ok", "category": "complete", "updated_at": epoch, "cycle_started_at": epoch,
            "sent": 0, "pending": 0, "snapshot_sha256": boundary["sha256"], "snapshot_event_sha256": "d" * 64,
            "snapshot_events": 3, "snapshot_acknowledged_events": 3, "input_bytes": boundary["input_bytes"],
            "partial_lines": boundary["partial_lines"], "snapshot_sources": boundary["source_count"],
            "snapshot_complete_bytes": boundary["complete_bytes"], "snapshot_complete_lines": boundary["complete_lines"]}


def test_ordered_shutdown_keeps_delivery_services_alive_until_source_boundary_is_acknowledged(trial, monkeypatch):
    kwargs, commands, clock, _, _, _ = trial
    # The real starter creates sources; avoid preexisting-state rejection.
    base = kwargs["run"]

    def run(args, **options):
        result = base(args, **options)
        if len(args) > 1 and args[1].endswith("start.py"):
            frozen_capture(kwargs["state"])
        return result

    def health(state):
        value = completed_snapshot(pilot.source_snapshot(state), clock)
        if "otel-collector" in {commands.containers[key] for key in commands.stopped_containers}:
            live = {name for key, name in commands.containers.items() if key not in commands.stopped_containers}
            if not commands.stopped:
                assert pilot.LINEAGE_SERVICES <= live
        return value

    monkeypatch.setattr(pilot, "collector_health", health)
    report = pilot.run_pilot(**{**kwargs, "run": run})
    assert report["status"] == "passed"
    shutdown = report["shutdown"]
    assert [row["phase"] for row in shutdown["phases"]] == [name for name, _ in pilot.SHUTDOWN_PHASES]
    stops = [args for args, options in commands.calls if args[:2] == ["docker", "stop"]]
    assert len(stops) == len(pilot.SHUTDOWN_PHASES)
    for args, (_, services) in zip(stops, pilot.SHUTDOWN_PHASES):
        assert {commands.containers[key] for key in args[4:]} == services - {"lineage-topics"}
    assert shutdown["drain"]["broker_acknowledged"] and not shutdown["drain"]["source_to_graph_drained"]
    assert shutdown["drain"]["metadata_event_count"] == 3
    assert shutdown["frozen_source"]["stable_through_shutdown"]
    assert shutdown["frozen_source"]["sha256"] == shutdown["final_source"]["sha256"]
    assert report["run_window"]["ended_at"] <= report["flow"]["final_observation_started_at"] <= shutdown["started_at"]
    assert len(report["load"]["samples"]) == 21 and report["run_window"]["duration_seconds"] == 600


@pytest.mark.parametrize("fault,reason", [
    ("mismatch", "collector_snapshot_mismatch"), ("old", "collector_snapshot_stale"),
    ("missing_event_count", "collector_pending"), ("missing_pending", "collector_pending"),
    ("unacknowledged", "collector_pending"), ("error", "collector_delivery_error"),
    ("unavailable", "collector_health_unavailable"), ("wrong_count", "collector_snapshot_mismatch"),
    ("future", "collector_timestamp_invalid"),
])
def test_zero_pending_cannot_certify_an_unmatched_or_incomplete_boundary(tmp_path, monkeypatch, fault, reason):
    boundary, clock = frozen_capture(tmp_path), FakeClock()
    value = completed_snapshot(boundary, clock)
    if fault == "mismatch":
        value["snapshot_sha256"] = "e" * 64
    elif fault == "old":
        value["cycle_started_at"] -= 1
    elif fault == "missing_event_count":
        del value["snapshot_events"]
    elif fault == "missing_pending":
        del value["pending"]
    elif fault == "unacknowledged":
        value["snapshot_acknowledged_events"] = 2
    elif fault == "error":
        value.update(status="error", category="delivery_unavailable")
    elif fault == "unavailable":
        value = {"available": False, "reason": "missing_health"}
    elif fault == "wrong_count":
        value["snapshot_complete_lines"] += 1
    elif fault == "future":
        value["updated_at"] += pilot.COLLECTOR_DRAIN_SECONDS + 1
    monkeypatch.setattr(pilot, "collector_health", lambda state: value)
    result = pilot.collector_drain(tmp_path, boundary, clock.utc(), clock)
    assert result["status"] == "unproven" and result["reason"] == reason
    assert not result["broker_acknowledged"] and not result["source_to_graph_drained"]
    assert result["elapsed_seconds"] == 120 and len(result["observations"]) == 25
    assert clock.sleeps == [5] * 24


def test_drain_retains_delivery_error_even_when_matching_snapshot_later_recovers(tmp_path, monkeypatch):
    boundary, clock = frozen_capture(tmp_path), FakeClock()
    values = [dict(completed_snapshot(boundary, clock), status="error", category="delivery_unavailable", pending=1),
              completed_snapshot(boundary, clock)]
    monkeypatch.setattr(pilot, "collector_health", lambda state: values.pop(0))
    result = pilot.collector_drain(tmp_path, boundary, clock.utc(), clock)
    assert result["broker_acknowledged"] and result["elapsed_seconds"] == 5
    assert result["observations"][0]["health"]["category"] == "delivery_unavailable"
    assert result["observations"][1]["health"]["category"] == "complete"


def test_partial_source_record_remains_visible_after_all_parsed_events_are_acknowledged(tmp_path, monkeypatch):
    boundary, clock = frozen_capture(tmp_path, b'{}\n{"unfinished"'), FakeClock()
    monkeypatch.setattr(pilot, "collector_health", lambda state: completed_snapshot(boundary, clock))
    result = pilot.collector_drain(tmp_path, boundary, clock.utc(), clock)
    assert result["status"] == "unproven" and result["reason"] == "partial_source_record"
    assert not result["all_raw_records_represented"] and not result["broker_acknowledged"]
    assert boundary["complete_bytes"] == 3 and boundary["complete_lines"] == 1 and boundary["partial_lines"] == 1
    assert not clock.sleeps


def test_source_change_after_acknowledgement_withdraws_frozen_boundary_claim(trial, monkeypatch):
    kwargs, commands, clock, _, _, _ = trial
    base = kwargs["run"]

    def run(args, **options):
        result = base(args, **options)
        if len(args) > 1 and args[1].endswith("start.py"):
            frozen_capture(kwargs["state"])
        if args[:2] == ["docker", "stop"] and any(commands.containers[key] == "lineage-collector" for key in args[4:]):
            with (kwargs["state"] / "capture/traces.jsonl").open("ab") as stream:
                stream.write(b'{}\n')
        return result

    monkeypatch.setattr(pilot, "collector_health", lambda state: completed_snapshot(pilot.source_snapshot(state), clock))
    report = pilot.run_pilot(**{**kwargs, "run": run})
    assert report["status"] == "passed"  # Original pilot gate remains independently measured.
    assert report["shutdown"]["drain"]["status"] == "unproven"
    assert report["shutdown"]["drain"]["reason"] == "source_changed_after_freeze"
    assert not report["shutdown"]["drain"]["broker_acknowledged"]
    assert not report["shutdown"]["frozen_source"]["stable_through_shutdown"]


def test_changed_invocation_marker_cannot_authorize_any_owned_stop(trial):
    kwargs, commands, _, _, _, _ = trial

    def callback(**context):
        marker = kwargs["state"] / "pilot-attempt.json"
        changed = json.loads(marker.read_text())
        changed["run_id"] = "0" * 32
        marker.write_text(json.dumps(changed))

    report = pilot.run_pilot(**kwargs, before_shutdown=callback)
    assert report["status"] == "blocked" and "shutdown_failed" in report["failure_categories"]
    assert not any(args[:2] == ["docker", "stop"] for args, _ in commands.calls)
    assert not report["shutdown"]["stopped"]


@pytest.mark.parametrize("raises", [False, True])
def test_measurement_hook_runs_live_and_cannot_mutate_old_results_or_emit_raw_content(trial, raises):
    kwargs, commands, _, _, _, _ = trial
    seen = []

    def callback(**context):
        assert not commands.stopped_containers and context["run_window"]["duration_seconds"] == 600
        assert context["load_probe"]()["user_count"] == 5
        context["load"]["traffic"]["holds"] = False
        context["run_window"]["duration_seconds"] = 0
        seen.append(context["run_id"])
        if raises:
            raise ValueError(SECRET)
        return {"raw": SECRET}

    report = pilot.run_pilot(**kwargs, before_shutdown=callback)
    assert report["status"] == "passed" and seen == [report["run_id"]]
    assert report["before_shutdown_measurement"]["status"] == ("error" if raises else "completed")
    assert report["run_window"]["duration_seconds"] == 600 and report["load"]["traffic"]["holds"]
    assert commands.stopped and SECRET not in (kwargs["output"] / "pilot.json").read_text()


def test_measurement_hook_does_not_run_after_startup_failure(trial):
    kwargs, commands, _, _, _, _ = trial
    commands.start_code = 1
    report = pilot.run_pilot(**kwargs, before_shutdown=lambda **context: pytest.fail("incomplete load hook"))
    assert report["status"] == "blocked" and commands.stopped
    assert "before_shutdown_measurement" not in report


def test_source_boundary_hashes_split_chunk_prefix_without_exporting_contents(tmp_path):
    import hashlib
    content = (SECRET.encode() * 40000) + b'\n' + b'partial'
    boundary = frozen_capture(tmp_path, content)
    row = boundary["files"]["traces.jsonl"]
    assert row["sha256"] == hashlib.sha256(content).hexdigest()
    assert row["complete_sha256"] == hashlib.sha256(content[:-7]).hexdigest()
    assert row["complete_bytes"] == len(content) - 7 and row["complete_lines"] == 1
    assert SECRET not in json.dumps(boundary)


def test_source_boundary_rejects_symlinks_and_nonregular_files(tmp_path):
    import os
    frozen_capture(tmp_path)
    path = tmp_path / "capture/traces.jsonl"
    path.unlink()
    path.symlink_to(tmp_path / "changes.jsonl")
    with pytest.raises(ValueError):
        pilot.source_snapshot(tmp_path)
    path.unlink()
    os.mkfifo(path)
    with pytest.raises(ValueError):
        pilot.source_snapshot(tmp_path)


def test_safe_structural_failure_survives_metadata_reports(trial):
    kwargs, _, _, _, _, _ = trial
    detail = {"filename": "traces.jsonl", "line": 9, "field_path": "$", "category": "expected_object"}

    def score(*args, **options):
        return {"status": "blocked", "failure_categories": ["invalid_otlp"], "structural_failure": detail,
                "raw_exception": SECRET}

    report = pilot.run_pilot(**{**kwargs, "score": score})
    assert report["status"] == "blocked" and report["smoke"]["structural_failure"] == detail
    for filename in ("pilot.json", "smoke.json"):
        raw = (kwargs["output"] / filename).read_text()
        saved = json.loads(raw)
        assert (saved["smoke"] if filename == "pilot.json" else saved)["structural_failure"] == detail
        assert SECRET not in raw


@pytest.mark.parametrize("detail", [
    None, SECRET, [], {},
    {"filename": "traces.jsonl", "line": 1, "field_path": "$", "category": "expected_object", "raw": SECRET},
    *[{"filename": "traces.jsonl", "line": 1, "field_path": "$", "category": "expected_object", key: bad}
      for key, bad in [("filename", SECRET), ("filename", [SECRET]), ("field_path", SECRET),
                       ("field_path", {"raw": SECRET}), ("category", SECRET), ("category", None),
                       ("line", True), ("line", 0), ("line", -1), ("line", 1.0),
                       ("line", 2 ** 63), ("line", SECRET)]],
])
def test_malicious_structural_detail_is_discarded_without_affecting_acceptance(detail):
    value = {"status": "pass", "raw_capture_replayed": True, "failure_categories": [],
             "precision": {"hit": 19, "observed": 20, "expected": 20, "bar": 0.95},
             "structural_failure": detail}
    result = pilot.smoke_summary(value)
    assert result["status"] == "pass" and result["structural_failure"] is None
    assert SECRET not in json.dumps(result)


def reference_capacity_profile():
    return {"name": "reference-ten-minute-v1", "scope": "ten-minute-reference-twin",
            "limits": {"max_input_bytes": 67108864, "max_line_bytes": 1048576, "max_events": 4096,
                       "max_metadata_bytes": 8388608, "max_memory_bytes": 1610612736, "parse_timeout": 30.0,
                       "send_timeout": 5.0, "max_sends_per_cycle": 128, "max_acknowledged": 100000},
            "container_memory_bytes": 2147483648, "parent_headroom_bytes": 536870912}


@pytest.mark.parametrize("tightened", [False, True])
def test_effective_capacity_profile_and_compose_hash_survive_hosted_reports(trial, tightened):
    import hashlib
    kwargs, commands, _, _, _, _ = trial
    profile = reference_capacity_profile()
    if tightened:
        profile["limits"].update(max_input_bytes=33554432, max_memory_bytes=1073741824, parse_timeout=20.0)
    commands.report_mutation = lambda value: value.update(collectorCapacityProfile=profile)
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "passed" and report["startup"]["collectorCapacityProfile"] == profile
    saved = json.loads((kwargs["output"] / "startup.json").read_text())
    assert saved["collectorCapacityProfile"] == profile
    name = "twin/collector.compose.yaml"
    assert report["identities"]["source_sha256"][name] == hashlib.sha256((ROOT / name).read_bytes()).hexdigest()


@pytest.mark.parametrize("key", list(reference_capacity_profile()["limits"]))
def test_capacity_summary_rejects_every_expanded_profile_limit(key):
    profile = reference_capacity_profile()
    profile["limits"][key] += 1
    with pytest.raises(ValueError):
        pilot.collector_capacity_summary(profile)


@pytest.mark.parametrize("field,bad", [
    ("name", SECRET), ("scope", SECRET), ("raw", SECRET), ("limits", []), ("limits", {}),
    ("container_memory_bytes", 2147483649), ("container_memory_bytes", 2147483648.0),
    ("parent_headroom_bytes", 0), ("parent_headroom_bytes", True),
])
def test_capacity_summary_rejects_unknown_or_malformed_profile_metadata(field, bad):
    profile = reference_capacity_profile()
    profile[field] = bad
    with pytest.raises(ValueError):
        pilot.collector_capacity_summary(profile)


@pytest.mark.parametrize("key,bad", [
    ("max_events", True), ("max_events", 1.0), ("max_events", 0), ("max_events", -1),
    ("parse_timeout", float("nan")), ("send_timeout", float("inf")), ("parse_timeout", SECRET),
    ("max_input_bytes", 524288), ("max_memory_bytes", 67108864), ("raw", SECRET),
])
def test_capacity_summary_rejects_unsafe_types_and_inconsistent_relationships(key, bad):
    profile = reference_capacity_profile()
    profile["limits"][key] = bad
    with pytest.raises(ValueError):
        pilot.collector_capacity_summary(profile)


def test_malformed_capacity_profile_rejects_startup_summary_without_leaking_raw_metadata(trial):
    kwargs, commands, _, _, score_calls, _ = trial
    commands.report_mutation = lambda value: value.update(collectorCapacityProfile={"raw": SECRET})
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and report["first_failure"] == "startup_report_invalid"
    assert commands.stopped and not score_calls
    assert SECRET not in (kwargs["output"] / "pilot.json").read_text()


@pytest.mark.parametrize("users", [1, 4, 6])
@pytest.mark.parametrize("observation", [1, 10])
def test_load_requires_exactly_five_users_at_baseline_and_throughout(trial, users, observation):
    kwargs, commands, _, _, _, _ = trial
    commands.locust_mutation = lambda value, count: value.update(user_count=users) if count == observation else None
    report = pilot.run_pilot(**kwargs)
    assert report["status"] == "blocked" and report["first_failure"] == "load_user_count_mismatch"
    assert not report["load"]["traffic"]["holds"] and not report["load"]["traffic"]["all_active"]
    assert report["run_window"]["duration_seconds"] == 600 and commands.stopped


@pytest.mark.parametrize("mode", ["flat", "final_burst", "long_inflight", "flat_tail"])
def test_prolonged_flat_request_counts_are_unproven_not_inactive(trial, mode):
    kwargs, commands, _, _, _, _ = trial

    def mutate(value, count):
        if mode == "flat":
            value["num_requests"] = 100
        elif mode == "final_burst":
            value["num_requests"] = 100 + int(count == 22)
        elif mode == "long_inflight":
            # A completion every 90s cannot establish the 60s evidence window.
            value["num_requests"] = 100 + max(0, count - 2) // 3
        else:
            value["num_requests"] = 100 + min(count, 20)

    commands.locust_mutation = mutate
    report = pilot.run_pilot(**kwargs)
    traffic = report["load"]["traffic"]
    assert report["status"] == "blocked" and report["first_failure"] == "load_progress_unproven"
    assert "load_generator_inactive" not in report["failure_categories"]
    assert not traffic["holds"] and not traffic["progress_proven"]
    assert traffic["max_no_progress_interval_seconds"] >= 60
    assert report["run_window"]["duration_seconds"] == 600 and commands.stopped


@pytest.mark.parametrize("mode,max_interval", [("steady", 30), ("short_flat", 60)])
def test_observed_progress_within_each_bounded_window_passes(trial, mode, max_interval):
    kwargs, commands, _, _, _, _ = trial
    if mode == "short_flat":
        commands.locust_mutation = lambda value, count: value.update(num_requests=100 + max(0, count - 2) // 2)
    report = pilot.run_pilot(**kwargs)
    traffic = report["load"]["traffic"]
    assert report["status"] == "passed" and traffic["holds"] and traffic["progress_proven"]
    assert traffic["policy"] == {"expected_users": 5, "sample_interval_seconds": 30,
                                  "progress_window_seconds": 60, "evidence": "aggregate_request_count_increase"}
    assert traffic["max_no_progress_interval_seconds"] == max_interval
    assert report["run_window"]["duration_seconds"] == 600
    if mode == "short_flat":
        assert traffic["baseline"]["num_requests"] == traffic["samples"][0]["num_requests"]


def test_delayed_progress_probe_cannot_hide_an_excessive_actual_time_gap(trial):
    kwargs, commands, clock, _, _, _ = trial

    def delay(value, count):
        if count == 4:
            clock.seconds += 31

    commands.locust_mutation = delay
    report = pilot.run_pilot(**kwargs)
    traffic = report["load"]["traffic"]
    assert report["status"] == "blocked" and report["first_failure"] == "load_progress_unproven"
    assert traffic["max_no_progress_interval_seconds"] == 61
    assert traffic["request_count_increased"] and not traffic["progress_proven"]


def test_resource_probe_delay_cannot_hide_unproven_window_tail(trial):
    kwargs, commands, clock, _, _, _ = trial
    commands.locust_mutation = lambda value, count: value.update(num_requests=100 + max(0, count - 2) // 2)
    memory_probe = kwargs["memory_probe"]
    calls = 0

    def delayed_memory():
        nonlocal calls
        calls += 1
        if calls == 21:  # Resource sample at570s, after last progress at540s.
            clock.seconds += 31
        return memory_probe()

    report = pilot.run_pilot(**{**kwargs, "memory_probe": delayed_memory})
    assert report["first_failure"] == "load_progress_unproven" and report["status"] == "blocked"
    assert report["run_window"]["duration_seconds"] == 601
    assert report["load"]["traffic"]["max_no_progress_interval_seconds"] == 61


def command_process_probe(tmp_path, body, *, timeout=12):
    """Isolate real cancellation signals; every spawned command is benign/owned."""
    import os
    import signal
    import sys
    import textwrap
    program = f"""
import json, os, signal, stat, subprocess, sys, time
from pathlib import Path
from types import SimpleNamespace
sys.path.insert(0, {str(ROOT)!r})
from twin import pilot, measure
state = Path(sys.argv[1])
commands = pilot.Commands(state)
secret = {SECRET!r}
def watchdog(*args):
    raise TimeoutError('Owned command probe watchdog')
signal.signal(signal.SIGTERM, watchdog)
original_popen = subprocess.Popen
original_wait = subprocess.Popen.wait
original_killpg = os.killpg
children = []
def track(*args, **kwargs):
    process = original_popen(*args, **kwargs)
    children.append(process)
    (state / ('owned-' + str(process.pid) + '.pid')).write_text(str(process.pid))
    return process
pilot.subprocess.Popen = track
def sleeper():
    return [sys.executable, '-c', 'import time; time.sleep(20)']
def reaped(process):
    assert process.returncode is not None
    try:
        os.waitpid(process.pid, os.WNOHANG)
    except ChildProcessError:
        pass
    else:
        raise AssertionError('Direct child was not reaped by its owner')
    try:
        os.kill(process.pid, 0)
    except ProcessLookupError:
        return
    raise AssertionError('Owned direct child survives command return')
try:
{textwrap.indent(textwrap.dedent(body), '    ')}
finally:
    signal.setitimer(signal.ITIMER_REAL, 0)
    signal.signal(signal.SIGALRM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    pilot.subprocess.Popen = original_popen
    os.killpg = original_killpg
    for process in children:
        try:
            original_killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        original_wait(process, timeout=2)
print(json.dumps({{'status': 'passed', 'owned_commands': len(children)}}))
"""
    process = subprocess.Popen([sys.executable, "-c", program, str(tmp_path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            # Let the isolated probe unwind its finally block and reap its
            # children before the final watchdog can force termination.
            process.terminate()
            try:
                process.communicate(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=2)
            raise AssertionError("Owned command probe exceeded its local watchdog") from None
        assert process.returncode == 0, stderr
        return json.loads(stdout)
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)
        # A failed/externally timed-out test must not leave its fresh sessions.
        # These IDs are written solely by this probe's tracking Popen wrapper.
        for marker in tmp_path.glob("owned-*.pid"):
            process_id = int(marker.read_text())
            try:
                if os.getpgid(process_id) == process_id:
                    os.killpg(process_id, signal.SIGKILL)
            except ProcessLookupError:
                pass


@pytest.mark.parametrize("publication_delay", [0, 13])
def test_candidate13_actual_sampler_shutdown_reaps_acquired_command(tmp_path, publication_delay):
    command_process_probe(tmp_path, f"""
        import ctypes
        libc = ctypes.CDLL(None, use_errno=True)
        assert libc.prctl(36, 1, 0, 0, 0) == 0
        marker = state / 'sampler-command.pid'
        publication_delay = {publication_delay!r}
        def probe():
            def acquire(*args, **kwargs):
                process = track(*args, **kwargs)
                marker.write_text(str(process.pid))
                # Widen only the acquisition/publication window. The actual
                # ten-second probe timer and twelve-second close grace stay.
                time.sleep(publication_delay)
                return process
            pilot.subprocess.Popen = acquire
            try:
                commands(sleeper(), timeout=15)
            finally:
                pilot.subprocess.Popen = track
            return {{'available': False}}
        sampler = measure.LoadSampler(probe, 'c' * 32)
        pid = None
        try:
            sampler.start()
            sampler.begin()
            deadline = time.monotonic() + 3
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(.01)
            assert marker.exists(), 'Sampler did not acquire its command'
            pid = int(marker.read_text())
            began = time.monotonic()
            sampler.close()
            assert time.monotonic() - began < 16
            metadata = sampler.metadata()
            assert metadata['joined'] and sampler.process.exitcode == 0
            assert metadata['forced_termination'] is bool(publication_delay)
            assert metadata['failure_category'] == ('load_sampler_forced_stop' if publication_delay else None)
            assert not Path('/proc/' + str(pid)).exists(), 'Owned sampler command survived shutdown'
            diagnostics = list(commands.folder.glob('*.cleanup.json'))
            assert len(diagnostics) == 1
            cleanup = json.loads(diagnostics[0].read_text())
            assert cleanup['category'] == 'owned_command_reaped'
            assert cleanup['leader_reaped'] and cleanup['group_signalled']
            assert cleanup['scope'] == 'owned_host_process_group'
            assert cleanup['elapsed_seconds'] < cleanup['grace_seconds'] == 5
        finally:
            if sampler.process is not None and sampler.process.is_alive():
                sampler.process.kill()
                sampler.process.join(timeout=2)
            if pid is not None:
                try:
                    original_killpg(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    os.waitpid(pid, 0)
                except ChildProcessError:
                    pass
            if sampler.connection is not None:
                sampler.connection.close()
    """, timeout=25)


def test_candidate12_public_measurement_deadline_reaps_real_owned_command(tmp_path):
    result = command_process_probe(tmp_path, """
        measure._run_measurement = lambda *args, **kwargs: commands(sleeper(), timeout=15)
        previous = lambda *args: None
        signal.signal(signal.SIGALRM, previous)
        signal.setitimer(signal.ITIMER_REAL, .15)
        began = time.monotonic()
        try:
            measure.run_measurement(None, measure.Settings())
        except TimeoutError as error:
            assert str(error) == 'Measurement deadline exceeded' and error.__suppress_context__
        else:
            raise AssertionError('Public deadline escaped its expected boundary')
        assert time.monotonic() - began < 3
        assert signal.getsignal(signal.SIGALRM) is previous
        # The restored earlier alarm may already have fired: its remaining
        # budget was exhausted by this deadline, so only 1ms is rearmed.
        assert 0 <= signal.getitimer(signal.ITIMER_REAL)[0] <= .15
        signal.setitimer(signal.ITIMER_REAL, 0)
        assert len(children) == 1
        reaped(children[0])
        assert commands.last_cleanup['category'] == 'owned_command_reaped'
    """)
    assert result == {"status": "passed", "owned_commands": 1}


def test_candidate12_visibility_deadline_keeps_twenty_censored_observations_and_reaps_command(tmp_path):
    result = command_process_probe(tmp_path, """
        measure.request_once = lambda port, path, seq, mode, timeout: {
            'sequence':seq, 'mode':mode, 'status':'ok', 'started_ns':time.perf_counter_ns(), 'duration_ns':1}
        def observe(events):
            commands(sleeper(), timeout=15)
            return {}
        def expired(*args):
            raise measure.MeasurementDeadline()
        signal.signal(signal.SIGALRM, expired)
        signal.setitimer(signal.ITIMER_REAL, .15)
        events = [measure.make_event('a' * 32, i, measure.utc()) for i in range(20)]
        report = measure.measure_visibility(1, measure.Settings(visibility_samples=20),
            SimpleNamespace(worker=None, observations=observe), events)
        signal.setitimer(signal.ITIMER_REAL, 0)
        assert report['failure_category'] == 'overall_deadline'
        assert report['denominator'] == report['censored_or_failed'] == 20
        assert {row['status'] for row in report['samples']} == {'overall_deadline'}
        assert signal.getsignal(signal.SIGALRM) is expired
        assert len(children) == 1
        reaped(children[0])
    """)
    assert result["owned_commands"] == 1


@pytest.mark.parametrize("failure", ["timeout", "keyboard", "custom_base", "system_exit"])
def test_candidate12_command_preserves_timeout_and_cancellation_after_reaping(tmp_path, failure):
    result = command_process_probe(tmp_path, f"""
        kind = {failure!r}
        class Cancelled(BaseException):
            pass
        interruption = {{'keyboard': KeyboardInterrupt(secret), 'custom_base': Cancelled(secret),
                        'system_exit': SystemExit(73)}}.get(kind)
        def expired(*args):
            raise interruption
        if interruption is not None:
            signal.signal(signal.SIGALRM, expired)
            signal.setitimer(signal.ITIMER_REAL, .1)
        try:
            commands(sleeper(), timeout=.05 if kind == 'timeout' else 15)
        except BaseException as error:
            assert isinstance(error, subprocess.TimeoutExpired) if kind == 'timeout' else error is interruption
        else:
            raise AssertionError('Failed command returned normally')
        signal.setitimer(signal.ITIMER_REAL, 0)
        reaped(children[0])
        diagnostic = commands.last_cleanup
        assert diagnostic['leader_reaped'] and diagnostic['group_signalled']
        assert diagnostic['elapsed_seconds'] < diagnostic['grace_seconds'] == 5
        encoded = (commands.folder / '0001.cleanup.json').read_text()
        assert secret not in encoded and json.loads(encoded) == diagnostic
        assert stat.S_IMODE(commands.folder.stat().st_mode) == 0o700
        assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in commands.folder.iterdir())
    """)
    assert result["owned_commands"] == 1


@pytest.mark.parametrize("signal_name", ["SIGALRM", "SIGTERM"])
def test_candidate12_signal_during_spawn_waits_for_handle_then_reaps(tmp_path, signal_name):
    command_process_probe(tmp_path, f"""
        cancellation = getattr(signal, {signal_name!r})
        interruption = measure.MeasurementDeadline(secret)
        def expired(*args):
            raise interruption
        signal.signal(cancellation, expired)
        after_signal = []
        def spawn(*args, **kwargs):
            process = track(*args, **kwargs)
            signal.raise_signal(cancellation)
            after_signal.append(True)
            return process
        pilot.subprocess.Popen = spawn
        try:
            commands(sleeper(), timeout=15)
        except BaseException as error:
            assert error is interruption
        else:
            raise AssertionError('Deferred spawn deadline was swallowed')
        assert after_signal == [True] and signal.getsignal(cancellation) is expired
        reaped(children[0])
    """)


def test_candidate12_unrelated_outer_exception_cannot_swallow_spawn_deadline(tmp_path):
    command_process_probe(tmp_path, """
        interruption = measure.MeasurementDeadline()
        def expired(*args):
            raise interruption
        signal.signal(signal.SIGALRM, expired)
        def spawn(*args, **kwargs):
            process = track(*args, **kwargs)
            signal.raise_signal(signal.SIGALRM)
            return process
        pilot.subprocess.Popen = spawn
        try:
            raise SystemExit(19)
        except SystemExit:
            try:
                commands(sleeper(), timeout=15)
            except BaseException as error:
                assert error is interruption
            else:
                raise AssertionError('An unrelated handled exception swallowed the new deadline')
        reaped(children[0])
    """)


@pytest.mark.parametrize("signal_name", ["SIGINT", "SIGTERM"])
def test_candidate12_signal_during_handler_restoration_cannot_leave_child_or_handler_behind(tmp_path, signal_name):
    command_process_probe(tmp_path, f"""
        cancellation = getattr(signal, {signal_name!r})
        interruption = measure.MeasurementDeadline()
        def alarm(*args):
            raise interruption
        def keyboard(*args):
            raise interruption
        signal.signal(signal.SIGALRM, alarm)
        signal.signal(cancellation, keyboard)
        original_signal = signal.signal
        injected = []
        def restore(number, handler):
            result = original_signal(number, handler)
            if children and number == cancellation and handler is keyboard and not injected:
                injected.append(True)
                signal.raise_signal(cancellation)
            return result
        signal.signal = restore
        try:
            try:
                commands(sleeper(), timeout=.05)
            except BaseException as error:
                assert error is interruption
            else:
                raise AssertionError('Restoration cancellation was swallowed')
            assert injected == [True]
            assert signal.getsignal(signal.SIGALRM) is alarm and signal.getsignal(cancellation) is keyboard
            reaped(children[0])
        finally:
            signal.signal = original_signal
    """)


@pytest.mark.parametrize("moment", ["before_kill", "after_kill"])
@pytest.mark.parametrize("signal_name", ["SIGALRM", "SIGTERM"])
def test_candidate12_deadline_during_cleanup_reaps_before_superseding_ordinary_timeout(tmp_path, moment, signal_name):
    command_process_probe(tmp_path, f"""
        moment = {moment!r}
        cancellation = getattr(signal, {signal_name!r})
        interruption = measure.MeasurementDeadline(secret)
        def expired(*args):
            raise interruption
        signal.signal(cancellation, expired)
        reached = []
        def interrupted_kill(group, sig):
            if moment == 'before_kill':
                signal.raise_signal(cancellation)
            original_killpg(group, sig)
            if moment == 'after_kill':
                signal.raise_signal(cancellation)
            reached.append(True)
        os.killpg = interrupted_kill
        try:
            commands(sleeper(), timeout=.05)
        except BaseException as error:
            assert error is interruption
        else:
            raise AssertionError('Overall deadline was swallowed by command timeout')
        assert reached == [True] and signal.getsignal(cancellation) is expired
        reaped(children[0])
        assert commands.last_cleanup['leader_reaped']
        assert (commands.folder / '0001.cleanup.json').is_file()
    """)


@pytest.mark.parametrize("signal_name", ["SIGALRM", "SIGTERM"])
def test_candidate12_second_cancellation_cannot_skip_reap_or_replace_first_fatal_exception(tmp_path, signal_name):
    command_process_probe(tmp_path, f"""
        cancellation = getattr(signal, {signal_name!r})
        first = measure.MeasurementDeadline(secret)
        calls = []
        def expired(*args):
            calls.append(True)
            if len(calls) == 1:
                raise first
            raise KeyboardInterrupt(secret)
        signal.signal(cancellation, expired)
        if cancellation != signal.SIGALRM:
            signal.signal(signal.SIGALRM, lambda *args: signal.raise_signal(cancellation))
        signal.setitimer(signal.ITIMER_REAL, .1)
        def interrupted_kill(group, sig):
            signal.raise_signal(cancellation)
            original_killpg(group, sig)
        os.killpg = interrupted_kill
        try:
            commands(sleeper(), timeout=15)
        except BaseException as error:
            assert error is first
        else:
            raise AssertionError('Fatal cancellation was swallowed')
        assert calls == [True, True]
        reaped(children[0])
    """)


@pytest.mark.parametrize("signal_name", ["SIGALRM", "SIGTERM"])
def test_candidate12_second_signal_at_cleanup_entry_cannot_escape_owned_lifecycle(tmp_path, signal_name):
    command_process_probe(tmp_path, f"""
        cancellation = getattr(signal, {signal_name!r})
        import inspect
        interruption = measure.MeasurementDeadline()
        def expired(*args):
            raise interruption
        signal.signal(cancellation, expired)
        lines, first_line = inspect.getsourcelines(pilot.Commands.__call__)
        entry_line = first_line + next(index for index, line in enumerate(lines) if 'if process is not None:' in line)
        injected = []
        def trace(frame, event, arg):
            if (event == 'line' and frame.f_code is pilot.Commands.__call__.__code__
                    and frame.f_lineno == entry_line and not injected):
                injected.append(True)
                signal.raise_signal(cancellation)
            return trace
        sys.settrace(trace)
        try:
            try:
                commands(sleeper(), timeout=.05)
            except BaseException as error:
                assert error is interruption
            else:
                raise AssertionError('Overall deadline at cleanup entry was swallowed')
        finally:
            sys.settrace(None)
        assert injected == [True]
        reaped(children[0])
    """)


def test_candidate12_command_child_has_no_added_signal_mask_and_success_behavior_is_unchanged(tmp_path):
    command_process_probe(tmp_path, """
        handler = lambda *args: None
        signal.signal(signal.SIGALRM, handler)
        signal.setitimer(signal.ITIMER_REAL, 10)
        expected_mask = sorted(int(number) for number in signal.pthread_sigmask(signal.SIG_BLOCK, []))
        code = 'import json,signal,sys; print(json.dumps(sorted(int(n) for n in signal.pthread_sigmask(signal.SIG_BLOCK, [])))); print(' + repr(secret) + ', file=sys.stderr)'
        result = commands([sys.executable, '-c', code], timeout=3)
        assert result.returncode == 0 and json.loads(result.stdout) == expected_mask and result.stderr == ''
        assert signal.getsignal(signal.SIGALRM) is handler and 0 < signal.getitimer(signal.ITIMER_REAL)[0] <= 10
        assert commands.last_cleanup is None
        assert (commands.folder / '0001.stderr').read_text().strip() == secret
        assert not (commands.folder / '0001.cleanup.json').exists()
        reaped(children[0])
    """)


def test_candidate12_non_main_thread_commands_do_not_mutate_signal_handlers(tmp_path):
    command_process_probe(tmp_path, """
        from concurrent.futures import ThreadPoolExecutor
        original_signal = signal.signal
        def forbidden(*args):
            raise AssertionError('Worker thread changed process signal handlers')
        signal.signal = forbidden
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                result = pool.submit(commands, [sys.executable, '-c', 'print(7)'], timeout=2).result(timeout=3)
            assert result.returncode == 0 and result.stdout.strip() == '7'
            reaped(children[0])
        finally:
            signal.signal = original_signal
    """)


@pytest.mark.parametrize("term_disposition", ["SIG_IGN", "SIG_DFL"])
def test_candidate12_existing_ignore_dispositions_are_inherited_unchanged(tmp_path, term_disposition):
    command_process_probe(tmp_path, f"""
        term_disposition = getattr(signal, {term_disposition!r})
        signal.signal(signal.SIGALRM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, term_disposition)
        original_signal = signal.signal
        def forbidden(*args):
            raise AssertionError('Ignored signal disposition was replaced')
        signal.signal = forbidden
        try:
            code = 'import json,signal; print(json.dumps([int(signal.getsignal(signal.SIGALRM)), int(signal.getsignal(signal.SIGINT)), int(signal.getsignal(signal.SIGTERM))]))'
            result = commands([sys.executable, '-c', code], timeout=2)
            assert result.returncode == 0 and json.loads(result.stdout) == [int(signal.SIG_IGN), int(signal.SIG_IGN), int(term_disposition)]
            assert signal.getsignal(signal.SIGALRM) == signal.getsignal(signal.SIGINT) == signal.SIG_IGN
            assert signal.getsignal(signal.SIGTERM) == term_disposition
            reaped(children[0])
        finally:
            signal.signal = original_signal
    """)


def test_candidate12_spawn_failure_closes_private_logs_without_claiming_process_cleanup(tmp_path):
    command_process_probe(tmp_path, """
        before = len(list(Path('/proc/self/fd').iterdir()))
        try:
            commands([str(state / 'missing-command')], timeout=2)
        except FileNotFoundError:
            pass
        else:
            raise AssertionError('Missing executable returned success')
        assert not children and commands.last_cleanup is None
        assert len(list(Path('/proc/self/fd').iterdir())) == before
        assert {path.suffix for path in commands.folder.iterdir()} == {'.stdout', '.stderr'}
        assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in commands.folder.iterdir())
    """)


def test_candidate12_cleanup_failure_is_bounded_explicit_and_metadata_only(tmp_path):
    command_process_probe(tmp_path, """
        interruption = measure.MeasurementDeadline(secret)
        waits = []
        def spawn(*args, **kwargs):
            process = track(*args, **kwargs)
            def wait(timeout=None):
                waits.append(timeout)
                if len(waits) == 1:
                    raise interruption
                raise subprocess.TimeoutExpired([secret], timeout)
            process.wait = wait
            return process
        def denied(*args):
            raise PermissionError(secret)
        pilot.subprocess.Popen = spawn
        os.killpg = denied
        try:
            commands(sleeper(), timeout=15)
        except BaseException as error:
            assert error is interruption
            assert error.__notes__ == ['Owned command cleanup is unconfirmed']
        else:
            raise AssertionError('Unconfirmed cleanup returned success')
        assert len(waits) == 2 and 0 <= waits[1] <= 5
        assert commands.last_cleanup['category'] == 'cleanup_unconfirmed'
        assert not commands.last_cleanup['leader_reaped'] and not commands.last_cleanup['group_signalled']
        encoded = (commands.folder / '0001.cleanup.json').read_text()
        assert secret not in encoded and json.loads(encoded) == commands.last_cleanup
        # The fixture below restores real kill/wait and reaps this benign child.
        assert original_popen.poll(children[0]) is None
    """)


@pytest.mark.parametrize("signal_name", ["SIGALRM", "SIGTERM"])
def test_candidate12_owned_process_group_cleanup_leaves_unrelated_session_alive(tmp_path, signal_name):
    command_process_probe(tmp_path, f"""
        cancellation = getattr(signal, {signal_name!r})
        import ctypes
        libc = ctypes.CDLL(None, use_errno=True)
        assert libc.prctl(36, 1, 0, 0, 0) == 0  # This isolated process is its descendants' subreaper.
        control = original_popen(sleeper(), start_new_session=True)
        child_pid = None
        marker = state / 'descendant.pid'
        program = 'import os,pathlib,subprocess,sys,time; child=subprocess.Popen([sys.executable,"-c","import time; time.sleep(20)"]); pathlib.Path(' + repr(str(marker)) + ').write_text(str(child.pid)); time.sleep(20)'
        def expired(*args):
            raise measure.MeasurementDeadline()
        try:
            signal.signal(cancellation, expired)
            if cancellation != signal.SIGALRM:
                signal.signal(signal.SIGALRM, lambda *args: signal.raise_signal(cancellation))
            signal.setitimer(signal.ITIMER_REAL, .3)
            try:
                commands([sys.executable, '-c', program], timeout=15)
            except measure.MeasurementDeadline:
                pass
            else:
                raise AssertionError('Owned command was not interrupted')
            signal.setitimer(signal.ITIMER_REAL, 0)
            reaped(children[0])
            child_pid = int(marker.read_text())
            deadline = time.monotonic() + 2
            while True:
                adopted, status = os.waitpid(child_pid, os.WNOHANG)
                if adopted:
                    assert adopted == child_pid and os.WIFSIGNALED(status) and os.WTERMSIG(status) == signal.SIGKILL
                    child_pid = None
                    break
                assert time.monotonic() < deadline
                time.sleep(.01)
            assert control.poll() is None
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            original_killpg(control.pid, signal.SIGKILL)
            control.wait(timeout=2)
            if child_pid is None and marker.exists():
                child_pid = int(marker.read_text())
            if child_pid is not None:
                try:
                    os.kill(child_pid, signal.SIGKILL)
                    os.waitpid(child_pid, 0)
                except (ProcessLookupError, ChildProcessError):
                    pass
    """)
