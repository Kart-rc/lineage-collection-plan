"""Controller ownership/provenance checks with no Docker or external services."""
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Barrier, Event

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import run_operational_pilot as controller
from twin import measure, pilot, start

RUN = "a" * 32
CID = "b" * 64
NETWORK = "c" * 64
SECRET = "raw-command-output-must-not-leave-private-state"


class Clock:
    now = 0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def utc(self):
        return "2026-11-28T16:00:00Z"


@pytest.fixture
def state(tmp_path):
    folder = tmp_path / "state"
    folder.mkdir()
    pilot.write_json(folder / "pilot-attempt.json", {"schema_version": 1, "project": pilot.PROJECT,
                     "run_id": RUN, "fresh_project_acquired": True})
    (folder / "compose.yaml").write_text("services: {}\n")
    return folder


class FakeSocket:
    def __init__(self):
        self.bound = None
        self.closed = False

    def bind(self, address):
        self.bound = address

    def close(self):
        self.closed = True


class DockerCommands:
    def __init__(self, state):
        self.state = state
        self.calls = []
        self.running = False
        self.removed = False
        self.owner = RUN
        self.ready = True
        self.created = False
        self.timeout_after_create = False
        self.image = json.loads((ROOT / "twin/images.lock.json").read_text())["apache/kafka:3.9.1"]

    def __call__(self, args, *, timeout=30, capture=True):
        self.calls.append((args, timeout))
        result = ""
        if args[:2] == ["docker", "info"]:
            result = json.dumps({"root": "/tmp"})
        elif args[:3] == ["docker", "network", "inspect"]:
            result = json.dumps({"id": NETWORK, "project": pilot.PROJECT, "driver": "bridge"})
        elif args[:2] == ["docker", "create"]:
            self.created = True
            Path(args[args.index("--cidfile") + 1]).write_text(CID)
            if self.timeout_after_create:
                raise subprocess.TimeoutExpired(args, timeout)
            result = CID
        elif args[:2] == ["docker", "inspect"]:
            if "NetworkSettings.Ports" in args[-1]:
                result = json.dumps([{"HostIp": "127.0.0.1", "HostPort": "23456"}])
            else:
                result = json.dumps({"id": CID, "name": "/lineage-measure-" + RUN, "owner": self.owner,
                    "role": controller.ROLE, "status": "running" if self.running else "exited",
                    "running": self.running, "image": self.image})
        elif args[:2] == ["docker", "start"]:
            assert args[-1] == CID
            self.running = True
        elif args[:2] == ["docker", "stop"]:
            assert args[-1] == CID
            self.running = False
        elif args[:2] == ["docker", "rm"]:
            assert args[-1] == CID
            self.removed = True
        elif controller.PROBE in args:
            result = json.dumps({"kafka_metadata_reachable": self.running and self.ready})
        else:
            raise AssertionError(args)
        return subprocess.CompletedProcess(args, 0, result, "")


def broker(state, monkeypatch, *, memory=2 * controller.GIB, disk=3 * controller.GIB):
    commands = DockerCommands(state)
    port = FakeSocket()
    monkeypatch.setattr(controller.socket, "socket", lambda: port)
    value = controller.StoppedBroker(state, RUN, commands, clock=Clock(),
        memory_probe=lambda: {"total_bytes": 4 * controller.GIB, "available_bytes": memory},
        disk_probe=lambda root, run: {"total_bytes": 10 * controller.GIB, "free_bytes": disk, "method": "statvfs"})
    return value, commands, port


def test_one_ready_broker_is_stopped_by_owned_id_and_only_it_is_removed(state, monkeypatch):
    value, commands, port = broker(state, monkeypatch)
    assert value.start_and_stop() == "127.0.0.1:23456"
    assert value.facts["worker_kafka_api_reachable_before_stop"]
    assert value.facts["host_kafka_api_reachable_before_stop"]
    assert value.facts["controller_verified_stop"]
    assert value.facts["core_broker_stopped"] is False
    assert port.bound == ("127.0.0.1", 23456)
    create = next(args for args, _ in commands.calls if args[:2] == ["docker", "create"])
    assert create[-1] == value.image and "@sha256:" in create[-1]
    assert create[create.index("--network") + 1] == NETWORK
    assert create[create.index("--memory") + 1] == "768m"
    assert create[create.index("--publish") + 1] == "127.0.0.1::9092"
    assert not any("com.docker.compose.project" in part for part in create)
    assert value.cleanup() == {"attempted": True, "removed": True}
    assert port.closed and commands.removed
    assert not (state / "operational-broker.json").exists()
    destructive = [args for args, _ in commands.calls if args[:2] in (["docker", "stop"], ["docker", "rm"])]
    assert all(args[-1] == CID for args in destructive)
    assert all(not any(word in args for word in ("prune", "down", "lineage-kafka")) for args in destructive)


@pytest.mark.parametrize("memory,disk", [(controller.GIB - 1, 3 * controller.GIB), (2 * controller.GIB, 2 * controller.GIB - 1)])
def test_resource_guard_prevents_any_container_acquisition(state, monkeypatch, memory, disk):
    value, commands, _ = broker(state, monkeypatch, memory=memory, disk=disk)
    with pytest.raises(controller.OperationalFailure, match="broker_resource_budget_unavailable"):
        value.start_and_stop()
    assert not commands.created
    assert value.cleanup() == {"attempted": False, "removed": False}


def test_stale_pilot_owner_prevents_all_docker_actions(state, monkeypatch):
    value, commands, _ = broker(state, monkeypatch)
    marker = json.loads((state / "pilot-attempt.json").read_text())
    marker["run_id"] = "d" * 32
    pilot.write_json(state / "pilot-attempt.json", marker)
    with pytest.raises(controller.OperationalFailure, match="pilot_ownership_unavailable"):
        value.start_and_stop()
    assert commands.calls == []


def test_label_mismatch_never_stops_or_removes_a_container(state, monkeypatch):
    value, commands, _ = broker(state, monkeypatch)
    commands.owner = "d" * 32
    with pytest.raises(controller.OperationalFailure, match="broker_ownership_unavailable"):
        value.start_and_stop()
    assert value.cleanup()["removed"] is False
    assert not any(args[:2] in (["docker", "stop"], ["docker", "rm"]) for args, _ in commands.calls)


def test_creation_timeout_still_acquires_only_the_verified_cidfile_for_cleanup(state, monkeypatch):
    value, commands, _ = broker(state, monkeypatch)
    commands.timeout_after_create = True
    with pytest.raises(subprocess.TimeoutExpired):
        value.start_and_stop()
    assert value.cid == CID
    assert json.loads((state / "operational-broker.json").read_text())["container_id"] == CID
    assert value.cleanup()["removed"] is True
    assert not any(args[:2] == ["docker", "stop"] for args, _ in commands.calls)


def test_readiness_timeout_has_no_verified_stop_claim(state, monkeypatch):
    value, commands, _ = broker(state, monkeypatch)
    commands.ready = False
    with pytest.raises(controller.OperationalFailure, match="broker_readiness_unavailable"):
        value.start_and_stop()
    assert value.clock.now == controller.READY_SECONDS
    assert value.facts["controller_verified_stop"] is False
    assert value.cleanup()["removed"] is True


def test_absent_owned_marker_is_a_safe_cleanup_noop(tmp_path):
    assert controller.cleanup_owned_broker(tmp_path, RUN) == {
        "attempted": False, "removed": False, "reason": "no_owned_broker_marker"}


def test_stale_fallback_marker_cannot_acquire_a_different_invocation(state):
    pilot.write_json(state / "operational-broker.json", {"schema_version": 1, "run_id": "d" * 32, "container_id": CID})
    with pytest.raises(controller.OperationalFailure, match="broker_ownership_unavailable"):
        controller.cleanup_owned_broker(state, RUN)


@pytest.fixture
def catalog_repo(tmp_path):
    # Read-only Git subprocesses are faked; no repository/index is mutated.
    (tmp_path / controller.CONTRACTS).mkdir(parents=True)
    (tmp_path / controller.CATALOG).write_text("services: {}\n")
    (tmp_path / controller.CONTRACTS / "one.yaml").write_text("schema: []\n")
    return tmp_path


def install_git_tree(monkeypatch, root):
    files = {controller.CATALOG: (root / controller.CATALOG).read_bytes(),
             controller.CONTRACTS + "/one.yaml": (root / controller.CONTRACTS / "one.yaml").read_bytes()}
    def git_bytes(path, *args):
        assert path == root
        if args == ("rev-parse", "HEAD"):
            return ("e" * 40 + "\n").encode()
        if args[0] == "ls-tree":
            return ("\n".join(sorted(files)) + "\n").encode()
        if args[0] == "show":
            return files[args[1].removeprefix("HEAD:")]
        raise AssertionError(args)
    monkeypatch.setattr(controller, "git_bytes", git_bytes)
    return files


def test_catalog_identity_names_a_real_matching_tree(catalog_repo, monkeypatch):
    install_git_tree(monkeypatch, catalog_repo)
    binding = controller.catalog_binding(catalog_repo)
    assert binding["commit"] == "e" * 40
    assert binding["bundleHash"].startswith("sha256:")


@pytest.mark.parametrize("change", ["catalog", "contract", "added", "removed"])
def test_catalog_binding_rejects_uncommitted_content_or_inventory(catalog_repo, monkeypatch, change):
    install_git_tree(monkeypatch, catalog_repo)
    if change == "catalog":
        (catalog_repo / controller.CATALOG).write_text("services: {uncommitted: {}}\n")
    elif change == "contract":
        (catalog_repo / controller.CONTRACTS / "one.yaml").write_text("schema: [uncommitted]\n")
    elif change == "added":
        (catalog_repo / controller.CONTRACTS / "extra.yaml").write_text("schema: []\n")
    else:
        (catalog_repo / controller.CONTRACTS / "one.yaml").unlink()
    with pytest.raises(controller.OperationalFailure, match="catalog_.*uncommitted"):
        controller.catalog_binding(catalog_repo)


@pytest.fixture
def hook_setup(state, monkeypatch, tmp_path):
    files = {"src/lineage/evidence.py": "1" * 64, "twin/measure.py": "2" * 64,
             "factory/parameters.yaml": "3" * 64, "factory/specs/evidence/interfaces/envelope-v2.schema.json": "4" * 64,
             "factory/specs/changes/interfaces/lineage-changes.schema.json": "6" * 64}
    identity = {"git_commit": "e" * 40, "source_files": files, "source_manifest_sha256": controller.digest(files)}
    binding = {"commit": "e" * 40, "bundleHash": "sha256:" + "5" * 64}
    monkeypatch.setattr(controller, "source_identity", lambda: deepcopy(identity))
    monkeypatch.setattr(controller, "catalog_binding", lambda: deepcopy(binding))
    brokers = []
    class Broker:
        facts = {"controller_verified_stop": True, "core_broker_stopped": False}
        def __init__(self, *args, **kwargs):
            self.cleaned = False
            brokers.append(self)
        def start_and_stop(self):
            return "127.0.0.1:23456"
        def cleanup(self):
            self.cleaned = True
            return {"attempted": True, "removed": True}
    monkeypatch.setattr(controller, "StoppedBroker", Broker)
    def run(args, **kwargs):
        if controller.OPERATIONS_PROBE in args:
            return subprocess.CompletedProcess(args, 0, json.dumps({"catalog_revision_bindings": 1,
                "projected_nodes": 100, "owned_nodes": 95, "personal_nodes": 10, "reconciliation_checkpoints": 1, "queued_items": 20}), "")
        return subprocess.CompletedProcess(args, 0, json.dumps({"files": files, "catalog_binding": binding}), "")
    measured = {"status": "measured_scoped_checks_passed", "event_profile": "actual_reference_worker", "scoped_checks": {"scoped_check": True},
        "source_manifest_sha256": identity["source_manifest_sha256"],
        "orchestrator_config_sha256": hashlib.sha256((state / "compose.yaml").read_bytes()).hexdigest(),
        "fault": {"broker_endpoint_sha256": hashlib.sha256(b"127.0.0.1:23456").hexdigest()},
        "source_binding": {"runtime_files": {("lineage/evidence.py" if name.startswith("src/") else name): value for name, value in files.items()}}}
    calls = []
    def run_measurement(args, settings, *, load_probe, receipt_probe):
        calls.append((args, settings, load_probe, receipt_probe))
        return deepcopy(measured)
    monkeypatch.setattr(measure, "run_measurement", run_measurement)
    monkeypatch.setattr(measure, "validate_metadata_report", lambda value: None)
    output = tmp_path / "output"
    kwargs = {"run_id": RUN, "state": state, "output": output, "run_window": {"started_at": "2026-11-28T16:00:00Z"},
        "load": {"all_healthy": True, "traffic": {"holds": True}},
        "load_probe": lambda: {"available": True, "state": "running", "user_count": 5, "num_requests": 100},
        "run": run, "clock": Clock()}
    return kwargs, measured, calls, brokers


def test_host_hook_binds_scoped_report_and_keeps_network_access_unchanged(hook_setup):
    kwargs, measured, calls, brokers = hook_setup
    controller.measurement_hook(**kwargs)
    report = pilot.read_json(kwargs["output"] / "operational.json")
    assert report["status"] == "measured_scoped_checks_passed"
    assert report["claims"]["full_wave_accepted"] is False
    assert report["worker_source_verified"] is True
    args, settings, probe, receipts = calls[0]
    assert args.broker == "127.0.0.1:19092" and args.bolt_url == "bolt://127.0.0.1:17687"
    assert args.load_url is None and callable(probe) and probe is not kwargs["load_probe"]
    assert callable(receipts)
    assert args.state_dir == kwargs["state"] / ("timing-" + RUN)
    assert settings.overall_timeout == controller.MEASURE_SECONDS
    assert brokers[0].cleaned
    assert pilot.read_json(kwargs["output"] / "measurements.json") == measured


@pytest.mark.parametrize("execution_mode", ["thread", "fork"])
def test_load_sampler_and_receipt_observer_use_distinct_command_recorders(hook_setup, monkeypatch, execution_mode):
    """The actual recorder/files run concurrently; subprocess transport is fake."""
    kwargs, measured, _, brokers = hook_setup
    default_run = kwargs.pop("run")
    real_commands = pilot.Commands
    load_commands = real_commands(kwargs["state"])
    controller_commands = []
    parallel = Event()
    rendezvous = Barrier(2, timeout=2)

    def recorder(state):
        instance = real_commands(state)
        controller_commands.append(instance)
        return instance

    class Process:
        def __init__(self, args, *, stdout, stderr, start_new_session):
            assert start_new_session is True
            self.callback = pilot.LOCUST_SCRIPT in args or controller.RECEIPT_PROBE in args
            if pilot.LOCUST_SCRIPT in args:
                answer = {"available": True, "state": "running", "user_count": 5, "num_requests": 100}
            elif controller.RECEIPT_PROBE in args:
                answer = {value: True for value in json.loads(args[-1])}
            else:
                answer = json.loads(default_run(args).stdout)
            stdout.write(json.dumps(answer).encode())

        def wait(self, timeout=None):
            if parallel.is_set() and self.callback:
                rendezvous.wait()
            return 0

    def concurrent_measurement(args, settings, *, load_probe, receipt_probe):
        if execution_mode == "fork":
            process = multiprocessing.get_context("fork").Process(target=load_probe)
            process.start()
            try:
                assert receipt_probe(["a" * 64]) == {"a" * 64: True}
                process.join(3)
                assert process.exitcode == 0
            finally:
                if process.is_alive():
                    process.kill()
                    process.join(3)
        else:
            parallel.set()
            try:
                with ThreadPoolExecutor(max_workers=2) as pool:
                    load = pool.submit(load_probe)
                    receipts = pool.submit(receipt_probe, ["a" * 64])
                    assert load.result(timeout=3)["available"] is True
                    assert receipts.result(timeout=3) == {"a" * 64: True}
            finally:
                parallel.clear()
        return deepcopy(measured)

    monkeypatch.setattr(pilot, "Commands", recorder)
    monkeypatch.setattr(pilot.subprocess, "Popen", Process)
    monkeypatch.setattr(measure, "run_measurement", concurrent_measurement)
    kwargs["load_probe"] = lambda: pilot.locust_proof(load_commands, kwargs["state"])
    controller.measurement_hook(**kwargs)
    assert len(controller_commands) == 2
    observer, sampler = controller_commands
    assert len({observer.folder, sampler.folder, load_commands.folder}) == 3
    for instance in (load_commands, observer, sampler):
        count = 1 if execution_mode == "fork" and instance is sampler else instance.count
        assert len(list(instance.folder.glob("*.stdout"))) == count
        assert len(list(instance.folder.glob("*.stderr"))) == count
    assert load_commands.count == 2  # Original parent callback before/after only.
    assert sampler.count == (0 if execution_mode == "fork" else 1)
    assert pilot.read_json(kwargs["output"] / "operational.json")["status"] == "measured_scoped_checks_passed"
    assert brokers[0].cleaned


@pytest.mark.parametrize("field", ["source", "config", "endpoint", "runtime"])
def test_mismatched_harness_provenance_never_leaves_artifact_boundary(hook_setup, field):
    kwargs, measured, _, brokers = hook_setup
    if field == "source":
        measured["source_manifest_sha256"] = "0" * 64
    elif field == "config":
        measured["orchestrator_config_sha256"] = "0" * 64
    elif field == "endpoint":
        measured["fault"]["broker_endpoint_sha256"] = "0" * 64
    else:
        measured["source_binding"]["runtime_files"]["lineage/evidence.py"] = "0" * 64
    controller.measurement_hook(**kwargs)
    report = pilot.read_json(kwargs["output"] / "operational.json")
    assert report["status"] == "failed" and report["failure_categories"] == ["measurement_binding_mismatch"]
    assert not (kwargs["output"] / "measurements.json").exists()
    assert brokers[0].cleaned


def test_validator_rejection_discards_raw_diagnostics_but_cleans_owned_resources(hook_setup, monkeypatch):
    kwargs, _, _, brokers = hook_setup
    def reject(value):
        raise ValueError(SECRET)
    monkeypatch.setattr(measure, "validate_metadata_report", reject)
    controller.measurement_hook(**kwargs)
    encoded = (kwargs["output"] / "operational.json").read_text()
    assert SECRET not in encoded
    assert "operational_measurement_unavailable" in encoded
    assert not (kwargs["output"] / "measurements.json").exists()
    assert brokers[0].cleaned


def test_measurement_timeout_retains_fixed_failure_and_cleans_owned_broker(hook_setup, monkeypatch):
    kwargs, _, _, brokers = hook_setup

    def expired(*args, **options):
        raise TimeoutError(SECRET)

    monkeypatch.setattr(measure, "run_measurement", expired)
    controller.measurement_hook(**kwargs)
    encoded = (kwargs["output"] / "operational.json").read_text()
    report = json.loads(encoded)
    assert report["status"] == "failed"
    assert report["failure_categories"] == ["operational_measurement_unavailable"]
    assert report["owned_broker_cleanup"] == {"attempted": True, "removed": True}
    assert report["stopped_broker_controller_facts"]["core_broker_stopped"] is False
    assert SECRET not in encoded
    assert not (kwargs["output"] / "measurements.json").exists()
    assert brokers[0].cleaned


@pytest.mark.parametrize("field", ["all_healthy", "traffic"])
def test_unproven_original_load_prevents_new_acquisition(hook_setup, field):
    kwargs, _, calls, brokers = hook_setup
    kwargs["load"][field] = False if field == "all_healthy" else {"holds": False}
    controller.measurement_hook(**kwargs)
    report = pilot.read_json(kwargs["output"] / "operational.json")
    assert report["failure_categories"] == ["original_load_window_unproven"]
    assert not calls and not brokers


def test_new_scoped_failure_is_visible_independently_of_original_pilot(hook_setup):
    kwargs, measured, _, brokers = hook_setup
    measured["status"] = "failed"
    measured["scoped_checks"]["scoped_check"] = False
    controller.measurement_hook(**kwargs)
    report = pilot.read_json(kwargs["output"] / "operational.json")
    assert report["failure_categories"] == ["scoped_measurement_failed"]
    assert pilot.read_json(kwargs["output"] / "measurements.json")["status"] == "failed"
    assert brokers[0].cleaned


def test_hosted_wrapper_rejects_a_standalone_replica_result(hook_setup):
    kwargs, measured, _, brokers = hook_setup
    measured["event_profile"] = "isolated_receiver"
    controller.measurement_hook(**kwargs)
    report = pilot.read_json(kwargs["output"] / "operational.json")
    assert report["failure_categories"] == ["measurement_worker_boundary_mismatch"]
    assert not (kwargs["output"] / "measurements.json").exists()
    assert brokers[0].cleaned


def test_effective_configuration_must_still_match_after_measurement(hook_setup, monkeypatch):
    kwargs, measured, _, brokers = hook_setup
    def change_configuration(*args, **options):
        (kwargs["state"] / "compose.yaml").write_text("services: {changed: {}}\n")
        return deepcopy(measured)
    monkeypatch.setattr(measure, "run_measurement", change_configuration)
    controller.measurement_hook(**kwargs)
    report = pilot.read_json(kwargs["output"] / "operational.json")
    assert report["failure_categories"] == ["configuration_changed_during_measurement"]
    assert report["status"] == "failed" and brokers[0].cleaned


def test_worker_configuration_enables_operations_without_filtering_other_repository_snapshots():
    config = yaml.safe_load((ROOT / "twin/worker.compose.yaml").read_text())
    worker = config["services"]["lineage-worker"]
    assert set(config["services"]) == {"lineage-topics", "lineage-worker"}
    assert worker["networks"] == ["lineage"]
    assert "--repository" not in worker["command"]
    assert worker["command"][worker["command"].index("--catalog-repository") + 1] == "Kart-rc/lineage-collection-plan"
    assert "--snapshot-root" in worker["command"]
    assert worker["depends_on"]["lineage-postgres"] == {"condition": "service_healthy"}
    assert len(pilot.EXPECTED) == 28 and set(start.FULL_SERVICES) == pilot.EXPECTED


def test_hosted_workflows_keep_original_budget_and_upload_only_declared_metadata():
    workflow = yaml.safe_load((ROOT / ".github/workflows/full-reference-pilot.yml").read_text())
    job = workflow["jobs"]["pilot"]
    assert job["timeout-minutes"] == 45
    steps = job["steps"]
    run = next(step for step in steps if step.get("id") == "measurement")
    assert "scripts/run_operational_pilot.py run" in run["run"]
    upload = next(step for step in steps if step.get("uses") == "actions/upload-artifact@v4")
    assert set(upload["with"]["path"].split()) == {"pilot-results/" + name for name in (
        "pilot.json", "startup.json", "smoke.json", "operational.json", "measurements.json")}
    integration = yaml.safe_load((ROOT / ".github/workflows/verify.yml").read_text())["jobs"]["docker-integration"]
    assert "LINEAGE_TEST_POSTGRES_DSN" in integration["env"]
    assert any("tests/test_operations_databases.py" in step.get("run", "") and "tests/test_alerts.py" in step["run"] for step in integration["steps"])


@pytest.mark.parametrize("pilot_status,operational_status,matching_run,expected", [
    ("passed", "measured_scoped_checks_passed", True, 0),
    ("blocked", "measured_scoped_checks_passed", True, 1),
    ("passed", "failed", True, 1),
    ("passed", "missing", True, 1),
    ("passed", "measured_scoped_checks_passed", False, 1),
])
def test_combined_cli_verdict_requires_both_independent_results(tmp_path, monkeypatch, pilot_status, operational_status, matching_run, expected):
    output = tmp_path / "output"
    def run_pilot(*args, **kwargs):
        assert kwargs["before_shutdown"] is controller.measurement_hook
        if operational_status != "missing":
            pilot.write_json(output / "operational.json", {"run_id": RUN if matching_run else "f" * 32, "status": operational_status})
        return {"status": pilot_status}
    monkeypatch.setattr(pilot, "run_pilot", run_pilot)
    assert controller.main(["run", "--demo", str(tmp_path), "--state", str(tmp_path / "state"),
                            "--output", str(output), "--invocation-id", RUN]) == expected


@pytest.mark.parametrize("field,value", [("catalog_revision_bindings", 0), ("reconciliation_checkpoints", 0),
    ("projected_nodes", 0), ("personal_nodes", 0), ("queued_items", -1), ("queued_items", True)])
def test_operations_probe_rejects_missing_or_invalid_evidence(state, field, value):
    observed = {"catalog_revision_bindings": 1, "projected_nodes": 100, "owned_nodes": 90,
                "personal_nodes": 10, "reconciliation_checkpoints": 1, "queued_items": 20}
    observed[field] = value
    def run(args, **kwargs):
        return subprocess.CompletedProcess(args, 0, json.dumps(observed), "")
    with pytest.raises(controller.OperationalFailure, match="live_operations_unproven"):
        controller.operations_proof(run, state, {"commit": "e" * 40, "bundleHash": "sha256:" + "5" * 64}, "2026-11-28")


@pytest.mark.parametrize("matching_hash", [True, False])
def test_image_binding_build_command_validates_the_packaged_bytes(catalog_repo, matching_hash):
    from lineage.operations import catalog_bundle_hash
    recipe = (ROOT / "twin/worker.Dockerfile").read_text()
    command = re.search(r'&& python -c "([^"]+)"', recipe)[1]
    bundle = catalog_bundle_hash(catalog_repo / controller.CATALOG, catalog_repo / controller.CONTRACTS)
    environment = dict(os.environ, PYTHONPATH=str(ROOT / "src"), LINEAGE_REPO_ROOT=str(ROOT),
                       LINEAGE_CATALOG_COMMIT="e" * 40,
                       LINEAGE_CATALOG_BUNDLE_HASH=bundle if matching_hash else "sha256:" + "0" * 64)
    result = subprocess.run([sys.executable, "-c", command], cwd=catalog_repo, env=environment,
                            capture_output=True, text=True, timeout=10)
    path = catalog_repo / "fixtures/otel-demo-3.1.0/catalog-binding.json"
    if matching_hash:
        assert result.returncode == 0
        assert json.loads(path.read_text()) == {"commit": "e" * 40, "bundleHash": bundle}
    else:
        assert result.returncode != 0
        assert not path.exists()


def test_controller_expected_modules_match_the_actual_measurement_runtime_binding():
    identity = controller.source_identity()
    assert controller.runtime_manifest(identity) == measure.source_binding()["runtime_files"]


def test_fresh_controller_keeps_one_os_thread_until_measurement_start():
    """Native clients stay in probe children before the sampler's safe fork."""
    script = """
from pathlib import Path
import json, sys
rows = []
def observe(step):
    rows.append({'step':step,'os_threads':len(list(Path('/proc/self/task').iterdir())),
                 'native_clients_loaded':any(name in sys.modules for name in
                    ('pyarrow','numpy','pandas','neo4j','confluent_kafka'))})
observe('fresh_interpreter')
from scripts import run_operational_pilot as controller
observe('controller_imported')
controller.source_identity()
observe('source_identity_read')
controller.catalog_binding()
observe('catalog_binding_read')
from twin.measure import Settings
Settings(overall_timeout=300).validate()
observe('measurement_settings_validated')
print(json.dumps(rows,sort_keys=True))
"""
    result = subprocess.run([sys.executable, "-c", script], cwd=ROOT,
                            env={**os.environ, "PYTHONPATH": str(ROOT / "src")},
                            capture_output=True, text=True, timeout=20)
    assert result.returncode == 0
    rows = json.loads(result.stdout)
    assert len(rows) == 5
    assert all(row["os_threads"] == 1 and row["native_clients_loaded"] is False for row in rows)


def test_cleanup_cli_reports_failed_owned_removal(tmp_path, monkeypatch):
    monkeypatch.setattr(controller, "cleanup_owned_broker", lambda state, run_id: {
        "attempted": True, "removed": False, "category": "owned_broker_cleanup_unavailable"})
    assert controller.main(["cleanup-owned-broker", "--state", str(tmp_path), "--invocation-id", RUN]) == 1


def test_existing_evidence_is_not_overwritten_or_reused(tmp_path, monkeypatch):
    output = tmp_path / "output"
    old = output / "operational.json"
    pilot.write_json(old, {"status": "failed", "run_id": "f" * 32})
    original = old.read_bytes()
    def forbidden(*args, **kwargs):
        pytest.fail("Existing evidence must prevent a new pilot")
    monkeypatch.setattr(pilot, "run_pilot", forbidden)
    assert controller.main(["run", "--demo", str(tmp_path), "--output", str(output), "--invocation-id", RUN]) == 1
    assert old.read_bytes() == original


@pytest.mark.parametrize("digests", [[], ["x"], ["a" * 64] * 2, [True], ["a" * 64] * 501])
def test_receipt_probe_rejects_unbounded_or_invalid_requests_without_docker(state, digests):
    def forbidden(*args, **kwargs):
        pytest.fail("Invalid receipt input must not reach Docker")
    with pytest.raises(controller.OperationalFailure, match="worker_receipt_observation_unavailable"):
        controller.receipt_proof(forbidden, state, digests)


@pytest.mark.parametrize("answer", [{}, {"a" * 64: 1}, {"a" * 64: SECRET}, {"a" * 64: True, "b" * 64: True}])
def test_receipt_response_requires_exact_bool_for_every_requested_digest(state, answer):
    def run(args, **kwargs):
        assert args[-2] == "/archive" and kwargs["timeout"] == 15
        return subprocess.CompletedProcess(args, 0, json.dumps(answer), "")
    with pytest.raises(controller.OperationalFailure, match="worker_receipt_observation_unavailable"):
        controller.receipt_proof(run, state, ["a" * 64])


def test_actual_receipt_probe_requires_accepted_index_and_matching_parquet_bytes(tmp_path):
    from lineage.archive import EventArchive
    import pyarrow as pa
    import pyarrow.parquet as parquet
    event = json.loads((ROOT / "factory/specs/evidence/examples/runtime-service-edge.json").read_text())
    archive = EventArchive(tmp_path / "archive")
    accepted = archive.stage(event, event["eventTime"])
    archive.accept(accepted, [])
    event["evidence"]["rawRef"] += "-pending"
    pending = archive.stage(event, event["eventTime"])
    archive.close()
    def probe():
        return subprocess.run([sys.executable, "-c", controller.RECEIPT_PROBE, str(tmp_path / "archive"),
                               json.dumps([accepted, pending, "0" * 64])], capture_output=True, text=True, timeout=10)
    result = probe()
    assert result.returncode == 0
    assert json.loads(result.stdout) == {accepted: True, pending: False, "0" * 64: False}
    parquet.write_table(pa.table({"sha256": [accepted], "event_json": ["{}"]}), tmp_path / "archive" / (accepted + ".parquet"))
    assert probe().returncode != 0
