#!/usr/bin/env python3
"""Run one owned reference pilot plus bounded, scoped operational measurements.

Docker control belongs here, never in the measurement harness. All command
streams remain in the ignored state directory. Only validated metadata leaves it.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from twin import pilot

CATALOG = "fixtures/otel-demo-3.1.0/catalog.yaml"
CONTRACTS = "fixtures/otel-demo-3.1.0/contracts"
SOURCE_PATHS = (
    "scripts/run_operational_pilot.py", "twin/pilot.py", "twin/start.py", "twin/smoke.py", "twin/measure.py",
    "twin/worker.Dockerfile", "twin/worker.compose.yaml", "twin/collector.compose.yaml", "twin/compose.yaml",
    "twin/images.lock.json", "twin/postgres-init.sql", "twin/probe-toolchain.json", "factory/parameters.yaml",
    "requirements.lock", "pyproject.toml", "setup.py", "MANIFEST.in", CATALOG,
    "code/observed_edges.py", "fixtures/otel-demo-3.1.0/aliases.json",
    ".github/workflows/full-reference-pilot.yml", ".github/workflows/verify.yml",
)
GIB = 1024 ** 3
ROLE = "stopped-broker-measurement"
READY_SECONDS = 90
MEASURE_SECONDS = 300
CALLBACK_SECONDS = 480
INSPECT = ('{"id":{{json .Id}},"name":{{json .Name}},"owner":'
           '{{json (index .Config.Labels "lineage.operational.owner")}},"role":'
           '{{json (index .Config.Labels "lineage.operational.role")}},'
           '"status":{{json .State.Status}},"running":{{json .State.Running}},'
           '"image":{{json .Config.Image}}}')
PROBE = """
import json, signal, sys
signal.alarm(6)
from confluent_kafka.admin import AdminClient
reachable = False
try:
    result = AdminClient({'bootstrap.servers':sys.argv[1], 'socket.timeout.ms':4000,
                          'log_level':0}).list_topics(timeout=4)
    reachable = len(result.brokers) == 1
except Exception:
    pass
print(json.dumps({'kafka_metadata_reachable':reachable}))
"""
OPERATIONS_PROBE = """
import json, os, signal, sqlite3, sys
signal.alarm(20)
import psycopg
from neo4j import GraphDatabase, Query
commit, bundle, day = sys.argv[1:]
with sqlite3.connect('file:/archive/index.sqlite3?mode=ro', uri=True, timeout=5) as archive:
    count = archive.execute('SELECT count(*) FROM catalog_revision_bindings WHERE revision=? AND bundle_hash=?', (commit,bundle)).fetchone()[0]
result = {'catalog_revision_bindings':count}
with GraphDatabase.driver('bolt://lineage-neo4j:7687', auth=(os.environ['LINEAGE_DB_USER'],os.environ['LINEAGE_DB_PASSWORD']),
                          connection_timeout=5, max_connection_pool_size=1) as driver:
    with driver.session(default_access_mode='READ') as session:
        record = session.run(Query('''MATCH (n:LineageNode {namespace:$namespace,catalogVersion:$bundle,catalogCommit:$commit})
            RETURN count(n) AS projected_nodes,
                   sum(CASE WHEN n.owner IS NOT NULL AND n.tier IN [1,2,3] THEN 1 ELSE 0 END) AS owned_nodes,
                   sum(CASE WHEN n.personal=true THEN 1 ELSE 0 END) AS personal_nodes''',timeout=5),
            namespace='lineage-runtime', bundle=bundle, commit=commit).single()
        result.update(dict(record))
with psycopg.connect(os.environ['LINEAGE_OPERATIONS_POSTGRES_DSN'], connect_timeout=5,
                     options='-c statement_timeout=5000 -c default_transaction_read_only=on') as connection:
    row = connection.execute('''SELECT count(*), COALESCE(max(item_count),0) FROM reconciliation_runs
        WHERE namespace=%s AND utc_day=%s AND catalog_hash=%s''', ('lineage-runtime',day,bundle)).fetchone()
    result.update(reconciliation_checkpoints=row[0], queued_items=row[1])
print(json.dumps(result, sort_keys=True))
"""
RECEIPT_PROBE = """
import hashlib, json, re, signal, sqlite3, sys
signal.alarm(12)
from pathlib import Path
import pyarrow.parquet as parquet
root = Path(sys.argv[1])
digests = json.loads(sys.argv[2])
if (not isinstance(digests,list) or not 0 < len(digests) <= 500 or len(set(digests)) != len(digests)
        or any(not isinstance(value,str) or not re.fullmatch('[0-9a-f]{64}',value) for value in digests)):
    raise ValueError('Invalid receipt identities')
result = {value:False for value in digests}
with sqlite3.connect('file:' + str(root/'index.sqlite3') + '?mode=ro',uri=True,timeout=2) as archive:
    accepted = archive.execute("SELECT digest FROM receipts WHERE accepted=1 AND kind='event' AND digest IN ("
                               + ','.join('?' for _ in digests) + ')', digests).fetchall()
for (value,) in accepted:
    path = root/(value+'.parquet')
    if path.is_symlink() or not 0 < path.stat().st_size <= 1024*1024:
        raise ValueError('Invalid receipt file')
    table = parquet.read_table(path)
    if table.num_rows != 1 or set(table.column_names) != {'sha256','event_json'}:
        raise ValueError('Invalid receipt shape')
    row = table.to_pylist()[0]
    if (row['sha256'] != value or not isinstance(row['event_json'],str)
            or hashlib.sha256(row['event_json'].encode()).hexdigest() != value):
        raise ValueError('Receipt identity mismatch')
    result[value] = True
print(json.dumps(result,sort_keys=True))
"""


class OperationalFailure(Exception):
    pass


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def valid_id(value, size=32):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{" + str(size) + "}", value) is not None


def git_bytes(root, *args):
    result = subprocess.run(["git", "-C", str(root), *args], capture_output=True, timeout=15)
    if result.returncode != 0 or len(result.stdout) > 4 * 1024 * 1024:
        raise OperationalFailure("source_identity_unavailable")
    return result.stdout


def catalog_binding(root=ROOT):
    """Bind only bytes actually present at this Git commit, including inventory."""
    from lineage.operations import catalog_bundle_hash
    root = Path(root)
    commit = git_bytes(root, "rev-parse", "HEAD").decode().strip()
    if not valid_id(commit, 40):
        raise OperationalFailure("catalog_revision_unavailable")
    actual = {CATALOG, *(path.relative_to(root).as_posix() for path in (root / CONTRACTS).glob("*.yaml"))}
    tracked = git_bytes(root, "ls-tree", "-r", "--name-only", "HEAD", "--", CATALOG, CONTRACTS).decode().splitlines()
    expected = {path for path in tracked if path == CATALOG or path.endswith(".yaml")}
    if actual != expected or len(actual) < 2:
        raise OperationalFailure("catalog_inventory_uncommitted")
    for relative in sorted(actual):
        path = root / relative
        if path.is_symlink() or path.read_bytes() != git_bytes(root, "show", "HEAD:" + relative):
            raise OperationalFailure("catalog_content_uncommitted")
    return {"commit": commit, "bundleHash": catalog_bundle_hash(root / CATALOG, root / CONTRACTS)}


def source_identity(root=ROOT):
    root = Path(root)
    paths = set(SOURCE_PATHS)
    for directory, pattern in (("src/lineage", "*.py"), ("factory/specs", "*"), (CONTRACTS, "*.yaml")):
        paths.update(path.relative_to(root).as_posix() for path in (root / directory).rglob(pattern) if path.is_file())
    files = {}
    for relative in sorted(paths):
        path = root / relative
        if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):
            raise OperationalFailure("source_identity_unavailable")
        files[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
    commit = git_bytes(root, "rev-parse", "HEAD").decode().strip()
    if not valid_id(commit, 40):
        raise OperationalFailure("source_identity_unavailable")
    return {"git_commit": commit, "source_files": files, "source_manifest_sha256": digest(files)}


def worker_manifest(identity):
    return {name: value for name, value in identity["source_files"].items()
            if name.startswith(("src/lineage/", "factory/", "fixtures/"))
            or name in {"twin/measure.py", "requirements.lock", "pyproject.toml", "setup.py", "MANIFEST.in", "code/observed_edges.py"}}


def runtime_manifest(identity):
    files = identity["source_files"]
    result = {"lineage/" + Path(name).name: value for name, value in files.items()
              if name.startswith("src/lineage/") and len(Path(name).parts) == 3}
    for name in ("twin/measure.py", "factory/parameters.yaml", "factory/specs/evidence/interfaces/envelope-v2.schema.json",
                 "factory/specs/changes/interfaces/lineage-changes.schema.json"):
        result[name] = files[name]
    return result


def require_pilot_owner(state, run_id):
    if not valid_id(run_id) or pilot.read_json(Path(state) / "pilot-attempt.json", limit=4096) != {
            "schema_version": 1, "project": pilot.PROJECT, "run_id": run_id, "fresh_project_acquired": True}:
        raise OperationalFailure("pilot_ownership_unavailable")


def operations_proof(run, state, binding, day):
    """Current attributes and durable daily checkpoint, not a restart claim."""
    try:
        encoded = pilot.checked(run, pilot.compose(state) + ["exec", "-T", "lineage-worker", "python", "-c",
            OPERATIONS_PROBE, binding["commit"], binding["bundleHash"], day], timeout=25)
        value = json.loads(encoded)
        fields = {"catalog_revision_bindings", "projected_nodes", "owned_nodes", "personal_nodes", "reconciliation_checkpoints", "queued_items"}
        if set(value) != fields:
            raise ValueError()
        result = {key: pilot.integer(value[key]) for key in sorted(fields)}
        if (result["catalog_revision_bindings"] != 1 or result["reconciliation_checkpoints"] != 1
                or not 0 < result["personal_nodes"] <= result["owned_nodes"] <= result["projected_nodes"]):
            raise ValueError()
        return {"status": "current_projection_and_daily_checkpoint_observed", "utc_day": day,
                "restart_verified": False, **result}
    except Exception:
        raise OperationalFailure("live_operations_unproven") from None


def receipt_proof(run, state, digests):
    """One bounded read-only batch from the configured worker's real archive."""
    try:
        if (not isinstance(digests, list) or not 0 < len(digests) <= 500
                or any(not valid_id(value, 64) for value in digests) or len(set(digests)) != len(digests)):
            raise ValueError()
        encoded = pilot.checked(run, pilot.compose(state) + ["exec", "-T", "lineage-worker", "python", "-c",
            RECEIPT_PROBE, "/archive", json.dumps(digests)], timeout=15)
        value = json.loads(encoded)
        if not isinstance(value, dict) or set(value) != set(digests) or any(type(item) is not bool for item in value.values()):
            raise ValueError()
        return value
    except Exception:
        raise OperationalFailure("worker_receipt_observation_unavailable") from None


class StoppedBroker:
    """Acquire one labeled container; every destructive command uses that ID."""
    def __init__(self, state, run_id, run, *, clock=None, memory_probe=pilot.memory_info, disk_probe=pilot.docker_disk):
        self.state, self.run_id, self.run = Path(state), run_id, run
        self.clock = clock or pilot.Clock()
        self.memory_probe, self.disk_probe = memory_probe, disk_probe
        self.name = "lineage-measure-" + run_id
        self.cid = None
        self.reserved_port = None
        self.image = json.loads((ROOT / "twin/images.lock.json").read_text())["apache/kafka:3.9.1"]
        if not re.fullmatch(r"apache/kafka@sha256:[0-9a-f]{64}", self.image):
            raise OperationalFailure("broker_image_unpinned")
        self.facts = {"scope": "one_separate_invocation_owned_kafka", "status": "not_started",
                      "image": self.image, "core_broker_stopped": False, "controller_verified_stop": False}

    def checked(self, args, timeout=15):
        return pilot.checked(self.run, args, timeout=timeout)

    def inspect_owned(self):
        require_pilot_owner(self.state, self.run_id)
        if not valid_id(self.cid, 64):
            raise OperationalFailure("broker_ownership_unavailable")
        value = json.loads(self.checked(["docker", "inspect", self.cid, "--format", INSPECT]))
        if (value.get("id") != self.cid or value.get("name") != "/" + self.name
                or value.get("owner") != self.run_id or value.get("role") != ROLE or value.get("image") != self.image
                or type(value.get("running")) is not bool):
            raise OperationalFailure("broker_ownership_unavailable")
        return value

    def probe(self, *, host_endpoint=None):
        args = ([sys.executable, "-c", PROBE, host_endpoint] if host_endpoint else
                pilot.compose(self.state) + ["exec", "-T", "lineage-worker", "python", "-c", PROBE, self.name + ":9092"])
        value = json.loads(self.checked(args, timeout=8))
        if set(value) != {"kafka_metadata_reachable"} or type(value["kafka_metadata_reachable"]) is not bool:
            raise OperationalFailure("broker_probe_invalid")
        return value["kafka_metadata_reachable"]

    def start_and_stop(self):
        require_pilot_owner(self.state, self.run_id)
        info = json.loads(self.checked(["docker", "info", "--format", '{"root":{{json .DockerRootDir}}}']))
        docker_root = Path(info["root"])
        if not docker_root.is_absolute():
            raise OperationalFailure("resource_probe_unavailable")
        memory, disk = pilot.resource_summary(self.memory_probe(), self.disk_probe(docker_root, self.run))
        self.facts["resources_before"] = {"memory_available_bytes": memory["available_bytes"], "disk_free_bytes": disk["free_bytes"]}
        if memory["available_bytes"] < GIB or disk["free_bytes"] < 2 * GIB:
            raise OperationalFailure("broker_resource_budget_unavailable")
        network = json.loads(self.checked(["docker", "network", "inspect", pilot.PROJECT + "_lineage", "--format",
            '{"id":{{json .Id}},"project":{{json (index .Labels "com.docker.compose.project")}},"driver":{{json .Driver}}}']))
        if not valid_id(network.get("id"), 64) or network.get("project") != pilot.PROJECT or network.get("driver") != "bridge":
            raise OperationalFailure("pilot_network_unavailable")
        cidfile = self.state / ("operational-broker-" + self.run_id + ".cid")
        if cidfile.exists():
            raise OperationalFailure("broker_state_not_fresh")
        environments = {
            "CLUSTER_ID": base64.urlsafe_b64encode(bytes.fromhex(self.run_id)).decode().rstrip("="),
            "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_LISTENERS": "INTERNAL://:9092,CONTROLLER://:9093",
            "KAFKA_ADVERTISED_LISTENERS": "INTERNAL://" + self.name + ":9092",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER", "KAFKA_INTER_BROKER_LISTENER_NAME": "INTERNAL",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@" + self.name + ":9093",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
            "KAFKA_HEAP_OPTS": "-Xms256m -Xmx256m",
        }
        args = ["docker", "create", "--name", self.name, "--cidfile", str(cidfile),
                "--label", "lineage.operational.owner=" + self.run_id, "--label", "lineage.operational.role=" + ROLE,
                "--network", network["id"], "--network-alias", self.name, "--memory", "768m", "--cpus", "1",
                "--pids-limit", "256", "--log-driver", "local", "--log-opt", "max-size=1m", "--log-opt", "max-file=1",
                "--publish", "127.0.0.1::9092",
                "--tmpfs", "/var/lib/kafka/data:rw,size=256m,mode=1777"]
        for name, value in environments.items():
            args += ["--env", name + "=" + value]
        try:
            self.checked(args + [self.image])
        finally:
            # The CID file survives a timeout after Docker accepted creation.
            if cidfile.is_file():
                candidate = cidfile.read_text().strip()
                if valid_id(candidate, 64):
                    self.cid = candidate
                    self.inspect_owned()
                    pilot.write_json(self.state / "operational-broker.json", {
                        "schema_version": 1, "run_id": self.run_id, "container_id": self.cid})
        if not self.cid:
            raise OperationalFailure("broker_creation_unavailable")
        self.facts.update(container_id=self.cid, network_id=network["id"], created_at=self.clock.utc(), status="created")
        self.checked(["docker", "start", self.cid])
        deadline = self.clock.monotonic() + READY_SECONDS
        while not self.probe():
            if self.clock.monotonic() >= deadline or not self.inspect_owned()["running"]:
                raise OperationalFailure("broker_readiness_unavailable")
            self.clock.sleep(min(2, max(0, deadline - self.clock.monotonic())))
        self.facts.update(ready_at=self.clock.utc(), worker_kafka_api_reachable_before_stop=True)
        ports = json.loads(self.checked(["docker", "inspect", self.cid, "--format",
                                        '{{json (index .NetworkSettings.Ports "9092/tcp")}}']))
        if (not isinstance(ports, list) or len(ports) != 1 or ports[0].get("HostIp") != "127.0.0.1"
                or not re.fullmatch(r"[0-9]{1,5}", ports[0].get("HostPort", ""))
                or not 1024 <= int(ports[0]["HostPort"]) <= 65535):
            raise OperationalFailure("broker_loopback_binding_unavailable")
        port = int(ports[0]["HostPort"])
        endpoint = "127.0.0.1:" + str(port)
        if not self.probe(host_endpoint=endpoint):
            raise OperationalFailure("host_broker_readiness_unavailable")
        self.facts.update(loopback_port=port, host_kafka_api_reachable_before_stop=True)
        self.inspect_owned()
        self.facts["stop_started_at"] = self.clock.utc()
        self.checked(["docker", "stop", "--time", "10", self.cid], timeout=20)
        stopped = self.inspect_owned()
        if stopped["running"] or stopped["status"] != "exited" or self.probe() or self.probe(host_endpoint=endpoint):
            raise OperationalFailure("broker_stop_unproven")
        # Hold the old published endpoint without listening so another process
        # cannot take it over while the stopped-broker experiment is running.
        self.reserved_port = socket.socket()
        self.reserved_port.bind(("127.0.0.1", port))
        self.facts.update(status="stopped_verified", stopped_at=self.clock.utc(), worker_kafka_api_reachable_after_stop=False,
                          host_kafka_api_reachable_after_stop=False, controller_verified_stop=True,
                          stopped_endpoint_reserved_without_listener=True)
        return endpoint

    def cleanup(self):
        if self.reserved_port is not None:
            self.reserved_port.close()
        if self.cid is None:
            return {"attempted": False, "removed": False}
        try:
            self.inspect_owned()
            self.checked(["docker", "rm", "--force", "--volumes", self.cid], timeout=20)
            marker = self.state / "operational-broker.json"
            if marker.is_file() and pilot.read_json(marker, limit=4096) == {
                    "schema_version": 1, "run_id": self.run_id, "container_id": self.cid}:
                marker.unlink()
            return {"attempted": True, "removed": True}
        except Exception:
            return {"attempted": True, "removed": False, "category": "owned_broker_cleanup_unavailable"}


def measurement_hook(*, run_id, state, output, run_window, load, load_probe, run=None, clock=None):
    """Preserve the original pilot verdict and write a separate scoped verdict."""
    clock = clock or pilot.Clock()
    started = clock.monotonic()
    run = run or pilot.Commands(state)
    report = {"schema_version": 1, "run_id": run_id, "status": "failed", "started_at": clock.utc(),
              "failure_categories": [], "original_load_window": run_window,
              "claims": {"full_wave_accepted": False, "demo_language_producers_measured": False,
                         "git_merge_to_edge_measured": False, "g4_approved": False}}
    broker = None
    try:
        require_pilot_owner(state, run_id)
        if load.get("traffic", {}).get("holds") is not True or load.get("all_healthy") is not True:
            raise OperationalFailure("original_load_window_unproven")
        identity = source_identity()
        binding = catalog_binding()
        report["source"] = identity
        report["catalog_binding"] = binding
        config_sha256 = hashlib.sha256((Path(state) / "compose.yaml").read_bytes()).hexdigest()
        report["effective_compose_sha256"] = config_sha256
        expected = worker_manifest(identity)
        script = ("import hashlib,json,pathlib,sys; root=pathlib.Path('/app'); "
                  "print(json.dumps({'files':{p:hashlib.sha256((root/p).read_bytes()).hexdigest() for p in json.loads(sys.argv[1])},"
                  "'catalog_binding':json.loads((root/'fixtures/otel-demo-3.1.0/catalog-binding.json').read_text())},sort_keys=True))")
        actual = json.loads(pilot.checked(run, pilot.compose(state) + ["exec", "-T", "lineage-worker", "python", "-c",
            script, json.dumps(sorted(expected))], timeout=20))
        if actual != {"files": expected, "catalog_binding": binding}:
            raise OperationalFailure("worker_source_mismatch")
        report["worker_source_verified"] = True
        report["live_operations"] = operations_proof(run, state, binding, clock.utc()[:10])
        report["load_before"] = load_probe()
        broker = StoppedBroker(state, run_id, run, clock=clock)
        unavailable = broker.start_and_stop()
        remaining = CALLBACK_SECONDS - (clock.monotonic() - started) - 30
        if remaining < MEASURE_SECONDS + 15:
            raise OperationalFailure("measurement_budget_unavailable")
        from twin.measure import Settings, run_measurement, validate_metadata_report
        args = SimpleNamespace(state_dir=Path(state) / ("timing-" + run_id),
            source_sha256=identity["source_manifest_sha256"], config_sha256=config_sha256,
            broker="127.0.0.1:19092", bolt_url="bolt://127.0.0.1:17687", load_url=None, unavailable_broker=unavailable)
        # The owned sampler may fork. Its copied log counter must never share
        # a folder with the original pilot or the receipt observer, and this
        # recorder must not be used by the parent after the sampler returns.
        measurement_load_commands = pilot.Commands(state)
        measured = run_measurement(args, Settings(overall_timeout=MEASURE_SECONDS),
                                   load_probe=lambda: pilot.locust_proof(measurement_load_commands, state),
                                   receipt_probe=lambda digests: receipt_proof(run, state, digests))
        validate_metadata_report(measured)
        if measured.get("event_profile") != "actual_reference_worker":
            raise OperationalFailure("measurement_worker_boundary_mismatch")
        if (measured["source_manifest_sha256"] != identity["source_manifest_sha256"]
                or measured["orchestrator_config_sha256"] != config_sha256
                or measured["fault"]["broker_endpoint_sha256"] != hashlib.sha256(unavailable.encode()).hexdigest()
                or measured["source_binding"]["runtime_files"] != runtime_manifest(identity)):
            raise OperationalFailure("measurement_binding_mismatch")
        pilot.write_json(Path(output) / "measurements.json", measured)
        report["measurement_sha256"] = hashlib.sha256((Path(output) / "measurements.json").read_bytes()).hexdigest()
        report["measurement_status"] = measured["status"]
        report["load_after"] = load_probe()
        report["scoped_checks"] = measured["scoped_checks"]
        if source_identity() != identity:
            raise OperationalFailure("source_changed_during_measurement")
        if hashlib.sha256((Path(state) / "compose.yaml").read_bytes()).hexdigest() != config_sha256:
            raise OperationalFailure("configuration_changed_during_measurement")
        if measured["status"] != "measured_scoped_checks_passed":
            raise OperationalFailure("scoped_measurement_failed")
        report["status"] = "measured_scoped_checks_passed"
    except (Exception, KeyboardInterrupt) as error:
        report["failure_categories"].append(str(error) if isinstance(error, OperationalFailure) else "operational_measurement_unavailable")
    finally:
        if broker is not None:
            report["stopped_broker_controller_facts"] = broker.facts
            report["owned_broker_cleanup"] = broker.cleanup()
            if report["owned_broker_cleanup"].get("attempted") and not report["owned_broker_cleanup"]["removed"]:
                report["status"] = "failed"
                report["failure_categories"].append("owned_broker_cleanup_unavailable")
        report.update(finished_at=clock.utc(), elapsed_seconds=round(clock.monotonic() - started, 6))
        pilot.write_json(Path(output) / "operational.json", report)


def cleanup_owned_broker(state, run_id):
    """Workflow cancellation fallback, still requiring the exact current owner."""
    state = Path(state)
    if not (state / "operational-broker.json").is_file():
        return {"attempted": False, "removed": False, "reason": "no_owned_broker_marker"}
    require_pilot_owner(state, run_id)
    marker = pilot.read_json(state / "operational-broker.json", limit=4096)
    if set(marker) != {"schema_version", "run_id", "container_id"} or marker["schema_version"] != 1 or marker["run_id"] != run_id:
        raise OperationalFailure("broker_ownership_unavailable")
    broker = StoppedBroker(state, run_id, pilot.Commands(state))
    broker.cid = marker["container_id"]
    return broker.cleanup()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("catalog-binding", help="Print the Git-verified catalog binding for Docker build arguments")
    cleanup = actions.add_parser("cleanup-owned-broker")
    cleanup.add_argument("--state", type=Path, required=True)
    cleanup.add_argument("--invocation-id", required=True)
    run = actions.add_parser("run")
    run.add_argument("--demo", type=Path, required=True)
    run.add_argument("--state", type=Path, default=ROOT / "twin/.state")
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--worker-image", default="lineage-platform:pilot")
    run.add_argument("--invocation-id", required=True)
    args = parser.parse_args(argv)
    try:
        if args.action == "catalog-binding":
            print(json.dumps(catalog_binding(), sort_keys=True))
            return 0
        if args.action == "cleanup-owned-broker":
            result = cleanup_owned_broker(args.state, args.invocation_id)
            print(json.dumps(result, sort_keys=True))
            return 1 if result["attempted"] and not result["removed"] else 0
        if any((args.output / name).exists() for name in (
                "pilot.json", "startup.json", "smoke.json", "operational.json", "measurements.json")):
            raise OperationalFailure("operational_output_not_fresh")
        report = pilot.run_pilot(args.demo, args.state, args.output, worker_image=args.worker_image,
                                 invocation_id=args.invocation_id, before_shutdown=measurement_hook)
        operational = pilot.read_json(args.output / "operational.json") if (args.output / "operational.json").is_file() else {}
        passed = report["status"] == "passed" and operational.get("run_id") == args.invocation_id and operational.get("status") == "measured_scoped_checks_passed"
        print(json.dumps({"pilot_status": report["status"], "operational_status": operational.get("status", "not_run"),
                          "combined_scoped_status": "passed" if passed else "failed", "full_wave_accepted": False}, sort_keys=True))
        return 0 if passed else 1
    except (Exception, KeyboardInterrupt) as error:
        print(json.dumps({"status": "failed", "category": str(error) if isinstance(error, OperationalFailure)
                          else "operational_controller_unavailable"}, sort_keys=True))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
