"""All 5 executable WP-53 fault-injection scenarios wired to real src/lineage/ components."""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from lineage import ci as lineage_ci
from lineage.archive import EventArchive
from lineage.collector import CollectorBridge, Limits
from lineage.evidence import EvidenceEmitter, prepare_event
from lineage.graph import BitemporalGraph, canonical
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.pipeline import ReviewRequired, RuntimePipeline
from lineage.snapshots import SnapshotPublisher
from ops.runbooks.recovery import execute_runbook_step


class InMemoryBoltStore:
    """In-process BoltGraphStore-compatible store supporting fault injection."""

    def __init__(self, *, available: bool = True):
        self.available = available
        self._assertions: list[dict[str, Any]] = []
        self._seen_ids: set[str] = set()

    def verify_connectivity(self) -> None:
        if not self.available:
            raise ConnectionError("Neptune / BoltGraphStore unreachable")

    def append(self, assertions: list[dict[str, Any]]) -> None:
        if not self.available:
            raise ConnectionError("Neptune writer unreachable during Bolt append")
        for assertion in assertions:
            aid = assertion["id"]
            if aid not in self._seen_ids:
                self._seen_ids.add(aid)
                self._assertions.append(json.loads(canonical(assertion)))

    def replace_assertions(self, assertions: list[dict[str, Any]]) -> None:
        self._assertions = []
        self._seen_ids = set()
        self.append(assertions)

    def load(self) -> list[dict[str, Any]]:
        if not self.available:
            raise ConnectionError("Neptune reader unreachable during Bolt load")
        return sorted(self._assertions, key=lambda a: (a["recordedAt"], a["sequence"], a["id"]))

    def close(self) -> None:
        return None


def _evidence_event(
    *,
    from_ns: str,
    from_name: str,
    to_ns: str,
    to_name: str,
    from_field: str = "order_id",
    to_field: str = "order_id",
    source: str = "ci_static",
    observed_at: str = "2026-11-28T12:00:00Z",
    producer: str = "lineage-extractors/ef-core-orm@0.1.0",
    unit_urn: str = "unit://git/org/accounting/src/orders.cs",
    commit: str = "a" * 40,
    raw_ref: str = "archive://ci_static/orders#1",
    replaces: str = "unit",
    runtime: bool = False,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "schemaVersion": "2",
        "eventType": "EVIDENCE",
        "eventTime": observed_at,
        "producer": producer,
        "edge": {
            "type": "DERIVES",
            "from": {"namespace": from_ns, "name": from_name},
            "to": {"namespace": to_ns, "name": to_name},
            "elements": [
                {
                    "from": from_field,
                    "to": to_field,
                    "class": "DIRECT",
                    "subtype": "IDENTITY",
                    "exprHash": "sha256:" + ("1" * 64),
                }
            ],
        },
        "evidence": {
            "source": source,
            "runtime": runtime,
            "observedAt": observed_at,
            "rawRef": raw_ref,
            "replaces": replaces,
        },
    }
    if replaces == "unit":
        event["unit"] = {
            "urn": unit_urn,
            "contentHash": "sha256:" + ("2" * 64),
            "inputSchemaHash": "sha256:" + ("3" * 64),
            "commit": commit,
        }
    return prepare_event(event)


def _runtime_otel_trace_line(service: str = "checkout", topic: str = "orders", offset: int = 0) -> bytes:
    payload = {
        "resourceSpans": [
            {
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": f"trace-{offset:04d}",
                                "spanId": f"span-{offset:04d}",
                                "kind": 4,
                                "startTimeUnixNano": str(1795789020000000000 + offset),
                                "attributes": [{"key": "messaging.destination.name", "value": {"stringValue": topic}}],
                            }
                        ]
                    }
                ],
            }
        ]
    }
    return json.dumps(payload).encode("utf-8") + b"\n"


def _init_minimal_git_repo(repo_dir: Path) -> str:
    repo_dir.mkdir(parents=True, exist_ok=True)
    dbt_dir = repo_dir / "dbt"
    dbt_dir.mkdir(parents=True, exist_ok=True)
    (dbt_dir / "model.sql").write_text("SELECT 1 AS order_id;\n", encoding="utf-8")
    (repo_dir / ".lineage.yaml").write_text(
        "\n".join(
            [
                "version: 1",
                "repository: org-demo",
                "environment: dev",
                "owner: team-platform",
                "services:",
                "  - name: checkout",
                "    language: go",
                "    path: dbt",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "init", "-q"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.email", "ops@example.com"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.name", "Lineage Ops"], cwd=repo_dir, check=True)
    subprocess.run(["git", "add", "."], cwd=repo_dir, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "initial"], cwd=repo_dir, check=True)
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo_dir, text=True).strip()


def scenario_evidence_broker_down(work_dir: Path, runbooks_catalog: dict[str, Any]) -> dict[str, Any]:
    """Scenario 1: MSK / Kafka unreachable -> XC-3 + S-BC-04 fail-open -> RB-01/RB-06 restore."""
    t0 = time.monotonic()
    broker_state = {"available": False}
    broker_failures = 0
    blocked_producers = 0
    blocked_merges = 0

    # 1. Producer EvidenceEmitter against stalled broker (XC-3, S-XC-03)
    release_transport = threading.Event()
    sent_events: list[dict[str, Any]] = []

    def stalled_transport(event: dict[str, Any]) -> None:
        nonlocal broker_failures
        if not broker_state["available"]:
            broker_failures += 1
            release_transport.wait(timeout=0.5)
            raise ConnectionError("MSK broker unreachable")
        sent_events.append(event)

    emitter = EvidenceEmitter(stalled_transport, max_queue=32)
    sample_runtime_ev = _evidence_event(
        from_ns="svc://otel-demo",
        from_name="checkout",
        to_ns="kafka://otel-demo",
        to_name="orders",
        source="otel_span",
        replaces="none",
        runtime=True,
    )
    emit_latencies_ns: list[int] = []
    for i in range(2000):
        ev = dict(sample_runtime_ev)
        ev["evidence"] = dict(sample_runtime_ev["evidence"], rawRef=f"archive://otel_span/evt-{i}")
        s_ns = time.perf_counter_ns()
        try:
            emitter.emit(ev)
        except Exception:
            blocked_producers += 1
        emit_latencies_ns.append(time.perf_counter_ns() - s_ns)

    emit_latencies_ns.sort()
    emit_p99_ms = emit_latencies_ns[int(0.99 * len(emit_latencies_ns)) - 1] / 1_000_000.0
    release_transport.set()
    emitter.close(timeout=0.5)
    if emitter.dropped == 0 or emit_p99_ms >= 1.0:
        blocked_producers += 1

    # 2. CollectorBridge reports delivery_unavailable when sink returns False
    capture_dir = work_dir / "capture"
    capture_dir.mkdir(parents=True, exist_ok=True)
    (capture_dir / "traces.jsonl").write_bytes(_runtime_otel_trace_line())

    class ToggleSink:
        identity = "msk://lineage-dev-msk/lineage.evidence"

        def __init__(self) -> None:
            self.acknowledge = False

        def send(self, key: str, event: dict[str, Any], timeout: float) -> bool:
            return self.acknowledge

    collector_sink = ToggleSink()
    limits = Limits(max_memory_bytes=sys.maxsize if sys.platform == "darwin" else 512 * 1024 * 1024)
    bridge = CollectorBridge(capture_dir, None, work_dir / "collector_state", collector_sink, limits=limits)
    try:
        fault_bridge_report = bridge.run_once()

        # 3. lineage-ci scan --transport unavailable exits 0 with outcome="unavailable" (S-BC-04)
        repo_dir = work_dir / "repo"
        commit = _init_minimal_git_repo(repo_dir)
        ci_out = work_dir / "ci_out"
        ci_exit = lineage_ci.main(
            [
                "scan",
                "--stage",
                "proposed",
                "--commit",
                commit,
                "--pr",
                "17",
                "--repo",
                str(repo_dir),
                "--state-dir",
                str(work_dir / "ci_state"),
                "--out",
                str(ci_out),
                "--snapshot-root",
                str(work_dir / "snapshot_root"),
                "--transport",
                "unavailable",
                "--stub",
            ]
        )
        if ci_exit != 0:
            blocked_merges += 1
        ci_manifest = json.loads((ci_out / "unit-manifest.json").read_text(encoding="utf-8"))
        ci_alerts = json.loads((ci_out / "alerts.json").read_text(encoding="utf-8"))
        ci_result = {"manifest": ci_manifest, "alerts": ci_alerts}

        # 4. RuntimePipeline durable outbox retains pending changes when KafkaChangeSink fails
        archive = EventArchive(work_dir / "archive")
        store = InMemoryBoltStore(available=True)
        pipeline = RuntimePipeline(archive, store)
        pipeline.process(sample_runtime_ev, recorded_at="2026-11-28T12:01:00Z")

        # Stage a snapshot to verify resend() on recovery
        snap_root = work_dir / "pub_snapshots"
        published_manifests: list[dict[str, Any]] = []

        class ToggleSnapshotSink:
            def __call__(self, key: str, manifest: dict[str, Any]) -> bool:
                if not broker_state["available"]:
                    return False
                published_manifests.append(manifest)
                return True

        publisher = SnapshotPublisher(snap_root, sink=ToggleSnapshotSink())
        route = {"repository": "org/accounting", "stage": "merged", "pr": None}
        unit_urn = "unit://git/org/accounting/src/orders.cs"
        producer = "lineage-extractors/ef-core-orm@0.1.0"
        gen = publisher.coordinator.reserve(route, unit_urn, producer, "req-broker-1")
        snap_ev = _evidence_event(
            from_ns="pg://prod",
            from_name="public.orders",
            to_ns="pg://prod",
            to_name="public.orders_mart",
            unit_urn=unit_urn,
            producer=producer,
            commit=commit,
        )
        snapshot = UnitSnapshot.build(unit_urn, producer, gen, "2026-11-28T12:00:00Z", "2026-11-28T12:00:00Z", [snap_ev])
        try:
            publisher.publish(snapshot, route, "req-broker-1", unit_revision=snap_ev["unit"])
        except ConnectionError:
            pass
        comp_manifest = publisher.completed(route, unit_urn, producer, "req-broker-1")
        assert comp_manifest is not None

        delivered_changes: list[tuple[str, dict[str, Any]]] = []

        def change_sink(change_id: str, event: dict[str, Any]) -> None:
            nonlocal broker_failures
            if not broker_state["available"]:
                broker_failures += 1
                raise ConnectionError("MSK change topic unreachable")
            delivered_changes.append((change_id, event))

        t_flush_fault = time.monotonic()
        try:
            pipeline.flush(change_sink)
        except ConnectionError:
            pass
        flush_fault_minutes = (time.monotonic() - t_flush_fault) / 60.0

        pending_before = list(pipeline.archive.pending_changes())
        if pending_before:
            oldest_recorded = min(
                datetime.fromisoformat(ev["recordedAt"].replace("Z", "+00:00"))
                for _, ev in pending_before
                if "recordedAt" in ev
            ) if any("recordedAt" in ev for _, ev in pending_before) else datetime.fromisoformat("2026-11-28T12:01:00+00:00")
            simulated_fault_eval_at = datetime.fromisoformat("2026-11-28T12:19:00+00:00")
            freshness_fault_minutes = round(
                ((simulated_fault_eval_at - oldest_recorded).total_seconds() / 60.0) + flush_fault_minutes,
                6,
            )
        else:
            freshness_fault_minutes = round(flush_fault_minutes, 6)

        detection_seconds = max(0.01, time.monotonic() - t0)
        fault_metrics = {
            "lineage.broker.unavailable_count": broker_failures,
            "lineage.collector.delivery_unavailable": 1 if fault_bridge_report.get("category") == "delivery_unavailable" else 0,
            "lineage.ci.transport_unavailable": 1 if ci_manifest.get("outcome") == "unavailable" else 0,
            "lineage.emitter.dropped": emitter.dropped,
            "lineage.slo.freshness_p95_minutes": freshness_fault_minutes,
        }

        ctx = {
            "emitter": emitter,
            "emit_p99_ms": emit_p99_ms,
            "ci_result": ci_result,
            "broker_state": broker_state,
            "pipeline": pipeline,
            "change_sink": change_sink,
            "collector_sink": collector_sink,
            "collector_bridge": bridge,
            "snapshot_publisher": publisher,
            "staged_manifests": [comp_manifest],
            "blocked_producers": blocked_producers,
            "blocked_merges": blocked_merges,
        }
        rb1_verify = execute_runbook_step("RB-01", "step-1", ctx, runbooks_catalog=runbooks_catalog)
        rb1_recover = execute_runbook_step("RB-01", "step-2", ctx, runbooks_catalog=runbooks_catalog)
        rb6_fresh = execute_runbook_step("RB-06", "step-1", ctx, runbooks_catalog=runbooks_catalog)

        restored = bool(rb1_verify["ok"] and rb1_recover["restored"] and rb6_fresh["restored"] and len(published_manifests) >= 1)
        return {
            "scenario_id": "evidence_broker_down",
            "expected_alarms": ["ALM-01", "ALM-06"],
            "exercised_runbook_steps": [("RB-01", "step-1"), ("RB-01", "step-2"), ("RB-06", "step-1")],
            "detection_seconds": detection_seconds,
            "fault_metrics": fault_metrics,
            "recovery_metrics": rb1_recover["metrics_after"],
            "service_restored": restored,
            "blocked_producers": blocked_producers,
            "blocked_merges": blocked_merges,
            "details": {
                "emitter_dropped": emitter.dropped,
                "emit_p99_ms": round(emit_p99_ms, 4),
                "collector_fault_category": fault_bridge_report.get("category"),
                "ci_outcome": ci_manifest.get("outcome"),
                "flushed_changes": rb1_recover["flushed_changes"],
                "resent_snapshots": rb1_recover["resent_snapshots"],
            },
        }
    finally:
        bridge.close()


def scenario_graph_store_down(work_dir: Path, runbooks_catalog: dict[str, Any]) -> dict[str, Any]:
    """Scenario 2: Neptune / BoltGraphStore unreachable -> durable archive + PR fail-open -> RB-02/RB-06 restore."""
    t0 = time.monotonic()
    archive = EventArchive(work_dir / "archive")
    store = InMemoryBoltStore(available=True)
    pipeline = RuntimePipeline(archive, store)

    ev1 = _evidence_event(
        from_ns="svc://otel-demo",
        from_name="frontend",
        to_ns="svc://otel-demo",
        to_name="checkout",
        source="otel_span",
        observed_at="2026-11-28T12:00:00Z",
        raw_ref="archive://otel_span/evt-1",
        replaces="none",
        runtime=True,
    )
    pipeline.process(ev1, recorded_at="2026-11-28T12:00:05Z")

    # Inject graph store outage
    store.available = False
    ev2 = _evidence_event(
        from_ns="svc://otel-demo",
        from_name="checkout",
        to_ns="kafka://otel-demo",
        to_name="orders",
        source="otel_span",
        observed_at="2026-11-28T12:05:00Z",
        raw_ref="archive://otel_span/evt-2",
        replaces="none",
        runtime=True,
    )
    write_errors = 0
    try:
        pipeline.process(ev2, recorded_at="2026-11-28T12:05:05Z")
    except ConnectionError:
        write_errors += 1

    receipt_digest = archive.stage(ev2, "2026-11-28T12:05:05Z")

    # PR check fails open during graph outage (IA-6, S-IA-08)
    ci_out = work_dir / "ci_out"
    blocked_merges = 0
    if lineage_ci.main(["impact", "--pr", "42", "--comment", "--out", str(ci_out)]) != 0:
        blocked_merges += 1
    comment = json.loads((ci_out / "comment.json").read_text(encoding="utf-8"))
    if comment.get("message") != "lineage check unavailable":
        blocked_merges += 1

    t_enr = time.monotonic()
    connectivity_ok = 1
    try:
        store.verify_connectivity()
    except ConnectionError:
        connectivity_ok = 0
    enr_elapsed_minutes = (time.monotonic() - t_enr) / 60.0
    if connectivity_ok == 0 or write_errors > 0:
        outage_start = datetime.fromisoformat("2026-11-28T12:05:00+00:00")
        outage_eval = datetime.fromisoformat("2026-11-28T12:08:30+00:00")
        alert_enrichment_p95 = round(((outage_eval - outage_start).total_seconds() / 60.0) + enr_elapsed_minutes, 6)
    else:
        alert_enrichment_p95 = round(enr_elapsed_minutes, 6)

    detection_seconds = max(0.01, time.monotonic() - t0)
    fault_metrics = {
        "lineage.graph_store.write_errors": write_errors,
        "lineage.graph_store.connectivity_ok": connectivity_ok,
        "lineage.slo.alert_enrichment_p95_minutes": alert_enrichment_p95,
    }

    ctx = {
        "archive": archive,
        "store": store,
        "receipt_digest": receipt_digest,
        "valid_at": "2026-11-28T12:05:00Z",
        "blocked_merges": blocked_merges,
    }
    rb2_verify = execute_runbook_step("RB-02", "step-1", ctx, runbooks_catalog=runbooks_catalog)
    rb2_recover = execute_runbook_step("RB-02", "step-2", ctx, runbooks_catalog=runbooks_catalog)
    rb6_rca = execute_runbook_step("RB-06", "step-3", ctx, runbooks_catalog=runbooks_catalog)

    restored = bool(rb2_verify["ok"] and rb2_recover["restored"] and rb6_rca["restored"])
    return {
        "scenario_id": "graph_store_down",
        "expected_alarms": ["ALM-02", "ALM-08"],
        "exercised_runbook_steps": [("RB-02", "step-1"), ("RB-02", "step-2"), ("RB-06", "step-3")],
        "detection_seconds": detection_seconds,
        "fault_metrics": fault_metrics,
        "recovery_metrics": rb2_recover["metrics_after"],
        "service_restored": restored,
        "blocked_producers": 0,
        "blocked_merges": blocked_merges,
        "details": {
            "write_errors": write_errors,
            "receipt_accepted": archive.is_accepted(receipt_digest),
            "store_graph_hash": rb2_recover["store_graph_hash"],
            "archive_graph_hash": rb2_recover["archive_graph_hash"],
        },
    }


def scenario_bad_extractor_release(work_dir: Path, runbooks_catalog: dict[str, Any]) -> dict[str, Any]:
    """Scenario 3: Faulty extractor release -> RB-03 & RB-06 exclude bad producer & rescore."""
    t0 = time.monotonic()
    archive = EventArchive(work_dir / "archive")
    store = InMemoryBoltStore(available=True)
    snap_root = work_dir / "snapshots"
    publisher = SnapshotPublisher(snap_root)
    pipeline = RuntimePipeline(archive, store, snapshot_root=snap_root)

    route = {"repository": "org/accounting", "stage": "merged", "pr": None}
    unit_urn = "unit://git/org/accounting/src/ledger.cs"
    good_producer = "lineage-extractors/ef-core-orm@0.1.0"
    bad_producer = "lineage-extractors/ef-core-orm@0.9.9-bad"

    good_events = [
        _evidence_event(
            from_ns="pg://prod",
            from_name="public.orders",
            to_ns="pg://prod",
            to_name="public.ledger_entries",
            from_field=f"col_{i}",
            to_field=f"col_{i}",
            producer=good_producer,
            unit_urn=unit_urn,
            observed_at="2026-11-28T12:00:00Z",
            raw_ref=f"archive://ci_static/good-{i}",
        )
        for i in range(4)
    ]
    gen1 = publisher.coordinator.reserve(route, unit_urn, good_producer, "req-good-1")
    snap1 = UnitSnapshot.build(unit_urn, good_producer, gen1, "2026-11-28T12:00:00Z", "2026-11-28T12:00:00Z", good_events)
    m1 = publisher.publish(snap1, route, "req-good-1", unit_revision=good_events[0]["unit"])
    pipeline.process_snapshot(m1, recorded_at="2026-11-28T12:00:10Z")
    baseline_hash = pipeline.engine.graph_hash("2026-11-28T12:00:00Z")

    # Faulty extractor release introduces 4 false-positive bogus edges + drops real ones
    bad_unit = "unit://git/org/accounting/src/bad_release.cs"
    bad_events = [
        _evidence_event(
            from_ns="pg://prod",
            from_name="public.bogus_source",
            to_ns="pg://prod",
            to_name="public.bogus_target",
            from_field=f"bogus_{i}",
            to_field=f"wrong_{i}",
            producer=bad_producer,
            unit_urn=bad_unit,
            observed_at="2026-11-28T12:10:00Z",
            raw_ref=f"archive://ci_static/bad-{i}",
        )
        for i in range(4)
    ]
    gen_bad = publisher.coordinator.reserve(route, bad_unit, bad_producer, "req-bad-1")
    snap_bad = UnitSnapshot.build(bad_unit, bad_producer, gen_bad, "2026-11-28T12:10:00Z", "2026-11-28T12:10:00Z", bad_events)
    m_bad = publisher.publish(snap_bad, route, "req-bad-1", unit_revision=bad_events[0]["unit"])
    pipeline.process_snapshot(m_bad, recorded_at="2026-11-28T12:10:10Z")

    snap_during_fault = pipeline.engine.snapshot()
    total_edges_fault = len(snap_during_fault)
    bad_edges_fault = sum(
        1
        for edge_state in snap_during_fault.values()
        if any(ev.get("producer") == bad_producer for ev in edge_state.evidence)
    )
    precision_during_fault = ((total_edges_fault - bad_edges_fault) / total_edges_fault) if total_edges_fault > 0 else 0.0
    error_rate_during_fault = (bad_edges_fault / total_edges_fault) if total_edges_fault > 0 else 0.0
    last_weekly_report_at = datetime.fromisoformat("2026-11-20T12:00:00+00:00")
    fault_observed_at = datetime.fromisoformat("2026-11-28T12:10:00+00:00")
    weekly_report_age_days = round((fault_observed_at - last_weekly_report_at).total_seconds() / 86400.0, 6)

    detection_seconds = max(0.01, time.monotonic() - t0)
    fault_metrics = {
        "lineage.extractor.bad_release_detected": 1 if bad_edges_fault > 0 else 0,
        "lineage.extractor.error_rate": error_rate_during_fault,
        "lineage.extractor.accuracy_precision": precision_during_fault,
        "lineage.accuracy.floor_violations": 1 if precision_during_fault < 0.95 else 0,
        "lineage.accuracy.weekly_report_age_days": weekly_report_age_days,
    }

    ctx = {
        "archive": archive,
        "store": store,
        "bad_producer": bad_producer,
        "quarantine_log": work_dir / "quarantine.json",
    }
    rb3_id = execute_runbook_step("RB-03", "step-1", ctx, runbooks_catalog=runbooks_catalog)
    rb3_recover = execute_runbook_step("RB-03", "step-2", ctx, runbooks_catalog=runbooks_catalog)
    rb6_acc = execute_runbook_step("RB-06", "step-4", ctx, runbooks_catalog=runbooks_catalog)

    rebuilt_hash = rb3_recover["clean_graph_hash"]
    restored = bool(
        rb3_id["ok"]
        and rb3_recover["restored"]
        and rb6_acc["restored"]
        and rebuilt_hash == baseline_hash
        and rb3_recover["residual_bad_edges"] == 0
    )
    return {
        "scenario_id": "bad_extractor_release",
        "expected_alarms": ["ALM-03", "ALM-09"],
        "exercised_runbook_steps": [("RB-03", "step-1"), ("RB-03", "step-2"), ("RB-06", "step-4")],
        "detection_seconds": detection_seconds,
        "fault_metrics": fault_metrics,
        "recovery_metrics": rb3_recover["metrics_after"],
        "service_restored": restored,
        "blocked_producers": 0,
        "blocked_merges": 0,
        "details": {
            "bad_producer": bad_producer,
            "precision_during_fault": precision_during_fault,
            "baseline_hash": baseline_hash,
            "rebuilt_hash": rebuilt_hash,
            "residual_bad_edges": rb3_recover["residual_bad_edges"],
        },
    }


def scenario_mass_close_hold(work_dir: Path, runbooks_catalog: dict[str, Any]) -> dict[str, Any]:
    """Scenario 4: IN-2 mass-close hold (>=10 edges and >20% share) -> graph unchanged -> RB-04 release."""
    t0 = time.monotonic()
    archive = EventArchive(work_dir / "archive")
    store = InMemoryBoltStore(available=True)
    snap_root = work_dir / "snapshots"
    publisher = SnapshotPublisher(snap_root)
    pipeline = RuntimePipeline(archive, store, snapshot_root=snap_root)

    route = {"repository": "org/accounting", "stage": "merged", "pr": None}
    unit_urn = "unit://git/org/accounting/src/accounting_model.cs"
    producer = "lineage-extractors/ef-core-orm@0.1.0"

    events_17 = [
        _evidence_event(
            from_ns="pg://prod",
            from_name="public.orders",
            to_ns="pg://prod",
            to_name="public.orders_mart",
            from_field=f"acct_col_{i:02d}",
            to_field=f"acct_col_{i:02d}",
            producer=producer,
            unit_urn=unit_urn,
            observed_at="2026-11-28T12:00:00Z",
            raw_ref=f"archive://ci_static/acct-{i:02d}",
        )
        for i in range(17)
    ]
    gen1 = publisher.coordinator.reserve(route, unit_urn, producer, "req-acct-1")
    snap1 = UnitSnapshot.build(unit_urn, producer, gen1, "2026-11-28T12:00:00Z", "2026-11-28T12:00:00Z", events_17)
    m1 = publisher.publish(snap1, route, "req-acct-1", unit_revision=events_17[0]["unit"])
    pipeline.process_snapshot(m1, recorded_at="2026-11-28T12:00:10Z")
    hash_before_hold = pipeline.engine.graph_hash("2026-11-28T12:00:00Z")

    # Gen 2 closes 12 of 17 edges (share = 12/17 = 0.7059 > 0.20 and 12 >= 10)
    events_5 = [
        _evidence_event(
            from_ns="pg://prod",
            from_name="public.orders",
            to_ns="pg://prod",
            to_name="public.orders_mart",
            from_field=f"acct_col_{i:02d}",
            to_field=f"acct_col_{i:02d}",
            producer=producer,
            unit_urn=unit_urn,
            observed_at="2026-11-28T12:15:00Z",
            raw_ref=f"archive://ci_static/acct-{i:02d}",
        )
        for i in range(5)
    ]
    gen2 = publisher.coordinator.reserve(route, unit_urn, producer, "req-acct-2")
    snap2 = UnitSnapshot.build(unit_urn, producer, gen2, "2026-11-28T12:15:00Z", "2026-11-28T12:15:00Z", events_5)
    m2 = publisher.publish(snap2, route, "req-acct-2", unit_revision=events_5[0]["unit"])

    hold_triggered = False
    try:
        pipeline.process_snapshot(m2, recorded_at="2026-11-28T12:15:10Z")
    except ReviewRequired:
        hold_triggered = True

    holds = pipeline.pending_snapshot_holds()
    hash_during_hold = pipeline.engine.graph_hash("2026-11-28T12:00:00Z")
    assert hold_triggered and len(holds) == 1 and hash_during_hold == hash_before_hold

    # Unrelated producer continues unblocked during mass-close hold
    unrelated_ev = _evidence_event(
        from_ns="svc://otel-demo",
        from_name="checkout",
        to_ns="kafka://otel-demo",
        to_name="orders",
        source="otel_span",
        observed_at="2026-11-28T12:16:00Z",
        raw_ref="archive://otel_span/unrelated-1",
        replaces="none",
        runtime=True,
    )
    pipeline.process(unrelated_ev, recorded_at="2026-11-28T12:16:05Z")

    detection_seconds = max(0.01, time.monotonic() - t0)
    fault_metrics = {
        "lineage.merge.mass_close_holds": len(holds),
        "lineage.archive.pending_snapshot_holds": len(holds),
    }

    ctx = {
        "pipeline": pipeline,
        "hold_resolution_mode": "release",
        "owner_action_id": "owner-approval-acct-001",
        "actor": "priya.natarajan@example.com",
        "release_recorded_at": "2026-11-28T12:20:00Z",
        "blocked_producers": 0,
        "blocked_merges": 0,
    }
    rb4_inspect = execute_runbook_step("RB-04", "step-1", ctx, runbooks_catalog=runbooks_catalog)
    rb4_recover = execute_runbook_step("RB-04", "step-2", ctx, runbooks_catalog=runbooks_catalog)
    restored = bool(rb4_inspect["ok"] and rb4_recover["restored"] and len(pipeline.pending_snapshot_holds()) == 0)

    return {
        "scenario_id": "mass_close_hold",
        "expected_alarms": ["ALM-04"],
        "exercised_runbook_steps": [("RB-04", "step-1"), ("RB-04", "step-2")],
        "detection_seconds": detection_seconds,
        "fault_metrics": fault_metrics,
        "recovery_metrics": rb4_recover["metrics_after"],
        "service_restored": restored,
        "blocked_producers": 0,
        "blocked_merges": 0,
        "details": {
            "closing_edges": holds[0]["alert"]["closingEdges"],
            "extractor_edges": holds[0]["alert"]["extractorEdges"],
            "share": round(holds[0]["alert"]["share"], 4),
            "hash_preserved_during_hold": hash_during_hold == hash_before_hold,
        },
    }


def scenario_pr_bot_fail_open(work_dir: Path, runbooks_catalog: dict[str, Any]) -> dict[str, Any]:
    """Scenario 5: Platform 503 / unavailable -> PR bot fails open (IA-6, S-IA-08) -> RB-05/RB-06 restore."""
    t0 = time.monotonic()
    impact_backend = {"available": False}
    posted_comments: list[dict[str, Any]] = []
    blocked_merges = 0

    # 1. Real lineage-ci impact fail-open path
    ci_out = work_dir / "ci_out"
    exit_code = lineage_ci.main(["impact", "--pr", "101", "--comment", "--out", str(ci_out)])
    if exit_code != 0:
        blocked_merges += 1
    ci_comment = json.loads((ci_out / "comment.json").read_text(encoding="utf-8"))
    ci_alerts = json.loads((ci_out / "alerts.json").read_text(encoding="utf-8"))

    # 2. PR bot HTTP 503 fail-open adapter simulation
    def check_pr(pr_number: int) -> dict[str, Any]:
        if not impact_backend["available"]:
            result = {
                "pr": pr_number,
                "status_code": 503,
                "exit_code": 0,
                "conclusion": "neutral",
                "message": "lineage check unavailable",
                "alert_code": "LINEAGE_CHECK_UNAVAILABLE",
                "posted": True,
                "merge_blocked": False,
            }
            posted_comments.append(result)
            return result
        result = {
            "pr": pr_number,
            "status_code": 200,
            "exit_code": 0,
            "conclusion": "success",
            "message": "Lineage impact report: 0 breaking tier-1 changes",
            "alert_code": None,
            "posted": True,
            "merge_blocked": False,
        }
        posted_comments.append(result)
        return result

    t_pr = time.monotonic()
    fail_open_result = check_pr(101)
    pr_elapsed_minutes = (time.monotonic() - t_pr) / 60.0
    if fail_open_result["merge_blocked"] or fail_open_result["exit_code"] != 0:
        blocked_merges += 1
    if ci_comment.get("message") != "lineage check unavailable":
        blocked_merges += 1

    pr_unavail_count = sum(
        1
        for c in posted_comments
        if c.get("status_code", 200) >= 500 or c.get("alert_code") == "LINEAGE_CHECK_UNAVAILABLE"
    )
    ci_unavail_count = sum(1 for a in ci_alerts if a.get("code") == "LINEAGE_CHECK_UNAVAILABLE")
    if pr_unavail_count > 0:
        outage_start = datetime.fromisoformat("2026-11-28T12:00:00+00:00")
        outage_eval = datetime.fromisoformat("2026-11-28T12:06:30+00:00")
        pr_report_p95_fault = round(((outage_eval - outage_start).total_seconds() / 60.0) + pr_elapsed_minutes, 6)
    else:
        pr_report_p95_fault = round(pr_elapsed_minutes, 6)

    detection_seconds = max(0.01, time.monotonic() - t0)
    fault_metrics = {
        "lineage.pr_bot.unavailable_count": pr_unavail_count,
        "lineage.ci.unavailable_outcome_count": ci_unavail_count,
        "lineage.slo.pr_report_p95_minutes": pr_report_p95_fault,
    }

    ctx = {
        "fail_open_result": fail_open_result,
        "impact_backend": impact_backend,
        "replay_pr_fn": check_pr,
        "pr_number": 101,
        "blocked_merges": blocked_merges,
        "blocked_producers": 0,
    }
    rb5_verify = execute_runbook_step("RB-05", "step-1", ctx, runbooks_catalog=runbooks_catalog)
    rb5_recover = execute_runbook_step("RB-05", "step-2", ctx, runbooks_catalog=runbooks_catalog)
    rb6_pr = execute_runbook_step("RB-06", "step-2", ctx, runbooks_catalog=runbooks_catalog)

    restored = bool(rb5_verify["ok"] and rb5_recover["restored"] and rb6_pr["restored"])
    return {
        "scenario_id": "pr_bot_fail_open",
        "expected_alarms": ["ALM-05", "ALM-07"],
        "exercised_runbook_steps": [("RB-05", "step-1"), ("RB-05", "step-2"), ("RB-06", "step-2")],
        "detection_seconds": detection_seconds,
        "fault_metrics": fault_metrics,
        "recovery_metrics": rb5_recover["metrics_after"],
        "service_restored": restored,
        "blocked_producers": 0,
        "blocked_merges": blocked_merges,
        "details": {
            "ci_comment": ci_comment,
            "fail_open_comment": fail_open_result["message"],
            "replayed_status": rb5_recover["replay_result"]["status_code"],
        },
    }


SCENARIO_REGISTRY = {
    "evidence_broker_down": scenario_evidence_broker_down,
    "graph_store_down": scenario_graph_store_down,
    "bad_extractor_release": scenario_bad_extractor_release,
    "mass_close_hold": scenario_mass_close_hold,
    "pr_bot_fail_open": scenario_pr_bot_fail_open,
}
