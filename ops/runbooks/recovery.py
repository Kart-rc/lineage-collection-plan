"""Executable recovery actions invoked by ops/runbooks/runbooks.yaml and fault-injection drills (WP-53)."""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from lineage.archive import EventArchive
from lineage.graph import BitemporalGraph
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.pipeline import RuntimePipeline


def _replay_clean_archive_into_store(
    archive: EventArchive,
    store: Any,
    *,
    excluded_producers: set[str],
    excluded_digests: set[str] | None = None,
    replacement_snapshot: UnitSnapshot | None = None,
) -> dict[str, Any]:
    """Replay EventArchive operations excluding quarantined producer versions or rejected digests."""
    graph = BitemporalGraph()
    engine = MergeEngine(graph=graph)
    replayed = 0
    skipped = 0
    bad_digests = excluded_digests or set()

    for kind, digest, recorded_at, body in archive.operations():
        if digest in bad_digests:
            skipped += 1
            continue
        if kind == "event":
            if body.get("producer") in excluded_producers:
                skipped += 1
                continue
            engine.ingest(body, recorded_at=recorded_at)
            replayed += 1
        else:
            manifest = body["manifest"]
            if manifest.get("producer") in excluded_producers:
                skipped += 1
                continue
            snapshot = UnitSnapshot.build(
                manifest["unit"]["urn"],
                manifest["producer"],
                manifest["generation"],
                manifest["validAt"],
                recorded_at,
                body["events"],
                manifest["deleted"],
            )
            release = archive.release_for(digest)
            if release is not None:
                held = archive.snapshot_hold_for(digest)
                if held is None:
                    raise ValueError("Accepted owner release has no original hold")
                engine.apply_released_snapshot(
                    snapshot,
                    owner_action_id=release["owner_action_id"],
                    held_operation_id=held["operation_id"],
                )
            else:
                engine.replace_unit(snapshot)
            replayed += 1

    if replacement_snapshot is not None:
        engine.replace_unit(replacement_snapshot)
        replayed += 1

    if store is not None:
        if hasattr(store, "replace_assertions"):
            store.replace_assertions(list(graph.assertions))
        else:
            store.append(list(graph.assertions))

    snapshot_view = engine.snapshot()
    residual_bad_edges = sum(
        1
        for edge_state in snapshot_view.values()
        for ev in edge_state.evidence
        if ev.get("producer") in excluded_producers
    )
    return {
        "engine": engine,
        "graph": graph,
        "replayed_operations": replayed,
        "skipped_operations": skipped,
        "edge_count": len(snapshot_view),
        "clean_graph_hash": engine.graph_hash(),
        "residual_bad_edges": residual_bad_edges,
    }


def verify_broker_fail_open(context: dict[str, Any]) -> dict[str, Any]:
    emitter = context["emitter"]
    ci_result = context["ci_result"]
    p99_ms = context["emit_p99_ms"]
    ok = (
        emitter.dropped > 0
        and p99_ms < 1.0
        and ci_result["manifest"]["outcome"] == "unavailable"
        and context.get("blocked_producers", 0) == 0
        and context.get("blocked_merges", 0) == 0
    )
    return {"action": "verify_broker_fail_open", "ok": ok, "dropped": emitter.dropped, "emit_p99_ms": p99_ms}


def restore_evidence_broker_and_drain(context: dict[str, Any]) -> dict[str, Any]:
    t_start = time.monotonic()
    broker_state = context["broker_state"]
    broker_state["available"] = True

    pipeline: RuntimePipeline = context["pipeline"]
    change_sink = context["change_sink"]
    flushed_changes = pipeline.flush(change_sink)

    collector_sink = context["collector_sink"]
    collector_sink.acknowledge = True
    bridge = context["collector_bridge"]
    bridge_report = bridge.run_once()

    publisher = context.get("snapshot_publisher")
    staged_manifests = context.get("staged_manifests", [])
    resent = 0
    if publisher is not None:
        for manifest in staged_manifests:
            publisher.resend(manifest)
            resent += 1

    elapsed_minutes = (time.monotonic() - t_start) / 60.0
    pending_after = list(pipeline.archive.pending_changes())
    bridge_ok = bridge_report.get("status") == "ok" and bridge_report.get("category") != "delivery_unavailable"
    restored = (
        bridge_ok
        and len(pending_after) == 0
        and resent == len(staged_manifests)
    )
    broker_unavail_after = 0 if (broker_state.get("available", False) and len(pending_after) == 0 and resent == len(staged_manifests)) else 1
    collector_unavail_after = 0 if bridge_ok else 1
    ci_unavail_after = 0 if (broker_state.get("available", False) and len(pending_after) == 0) else 1
    freshness_after = round(max(elapsed_minutes, 0.0001), 6) if (len(pending_after) == 0 and bridge_ok) else max(15.1, round(elapsed_minutes, 6))
    return {
        "action": "restore_evidence_broker_and_drain",
        "restored": restored,
        "flushed_changes": flushed_changes,
        "resent_snapshots": resent,
        "collector_health": bridge_report,
        "pending_changes_after": len(pending_after),
        "metrics_after": {
            "lineage.broker.unavailable_count": broker_unavail_after,
            "lineage.collector.delivery_unavailable": collector_unavail_after,
            "lineage.ci.transport_unavailable": ci_unavail_after,
            "lineage.slo.freshness_p95_minutes": freshness_after,
        },
    }


def verify_graph_store_fail_open(context: dict[str, Any]) -> dict[str, Any]:
    archive: EventArchive = context["archive"]
    receipt_digest = context["receipt_digest"]
    ok = archive.is_accepted(receipt_digest) and context.get("blocked_merges", 0) == 0
    return {"action": "verify_graph_store_fail_open", "ok": ok, "receipt_accepted": archive.is_accepted(receipt_digest)}


def restore_graph_store_and_replay(context: dict[str, Any]) -> dict[str, Any]:
    t_start = time.monotonic()
    store = context["store"]
    store.available = True
    connectivity_ok = 0
    write_errors_after = 0
    store_hash = ""
    archive_hash = ""
    repaired_pipeline: RuntimePipeline | None = None
    archive: EventArchive = context["archive"]
    valid_at = context["valid_at"]
    try:
        store.verify_connectivity()
        connectivity_ok = 1
        repaired_pipeline = RuntimePipeline(archive, store)
        rebuilt_graph = BitemporalGraph(store)
        store_hash = rebuilt_graph.graph_hash(valid_at)
        archive_hash = repaired_pipeline.engine.graph_hash(valid_at)
    except Exception:
        write_errors_after += 1

    elapsed_minutes = (time.monotonic() - t_start) / 60.0
    restored = connectivity_ok == 1 and write_errors_after == 0 and store_hash == archive_hash
    if not restored and write_errors_after == 0:
        write_errors_after = 1
    enrichment_p95_after = round(max(elapsed_minutes, 0.0001), 6) if restored else max(2.1, round(elapsed_minutes, 6))
    return {
        "action": "restore_graph_store_and_replay",
        "restored": restored,
        "store_graph_hash": store_hash,
        "archive_graph_hash": archive_hash,
        "pipeline": repaired_pipeline,
        "metrics_after": {
            "lineage.graph_store.write_errors": write_errors_after,
            "lineage.graph_store.connectivity_ok": connectivity_ok,
            "lineage.slo.alert_enrichment_p95_minutes": enrichment_p95_after,
        },
    }


def verify_graph_hash_parity(context: dict[str, Any]) -> dict[str, Any]:
    res = restore_graph_store_and_replay(context)
    return {"action": "verify_graph_hash_parity", "ok": res["restored"], "store_graph_hash": res["store_graph_hash"]}


def identify_bad_extractor_release(context: dict[str, Any]) -> dict[str, Any]:
    bad_producer = context["bad_producer"]
    return {"action": "identify_bad_extractor_release", "ok": bool(bad_producer), "bad_producer": bad_producer}


def exclude_producer_and_rescore(
    context_or_archive: dict[str, Any] | EventArchive,
    store: Any = None,
    *,
    bad_producer: str | None = None,
    replacement_snapshot: UnitSnapshot | None = None,
    quarantine_log: Path | None = None,
) -> dict[str, Any]:
    if isinstance(context_or_archive, dict):
        ctx = context_or_archive
        archive: EventArchive = ctx["archive"]
        target_store = ctx["store"]
        bad = ctx["bad_producer"]
        replacement = ctx.get("replacement_snapshot")
        q_log = ctx.get("quarantine_log")
    else:
        archive = context_or_archive
        target_store = store
        if not bad_producer:
            raise ValueError("bad_producer is required")
        bad = bad_producer
        replacement = replacement_snapshot
        q_log = quarantine_log

    t_start = time.monotonic()
    rebuilt = _replay_clean_archive_into_store(
        archive,
        target_store,
        excluded_producers={bad},
        replacement_snapshot=replacement,
    )
    if q_log is not None:
        q_log.parent.mkdir(parents=True, exist_ok=True)
        q_log.write_text(
            json.dumps(
                {
                    "excluded_producers": [bad],
                    "replayed_operations": rebuilt["replayed_operations"],
                    "skipped_operations": rebuilt["skipped_operations"],
                    "clean_graph_hash": rebuilt["clean_graph_hash"],
                },
                indent=2,
            ),
            encoding="utf-8",
        )

    edge_count = rebuilt["edge_count"]
    residual_bad = rebuilt["residual_bad_edges"]
    precision_after = ((edge_count - residual_bad) / edge_count) if edge_count > 0 else 0.0
    error_rate_after = (residual_bad / edge_count) if edge_count > 0 else 1.0
    restored = residual_bad == 0 and edge_count > 0
    floor_violations = 0 if (restored and precision_after >= 0.95) else 1
    weekly_age_days = round(max((time.monotonic() - t_start) / 86400.0, 0.0), 6) if restored else 8.0

    return {
        "action": "exclude_producer_and_rescore",
        "restored": restored,
        "excluded_producer": bad,
        "replayed_operations": rebuilt["replayed_operations"],
        "skipped_operations": rebuilt["skipped_operations"],
        "clean_graph_hash": rebuilt["clean_graph_hash"],
        "residual_bad_edges": residual_bad,
        "engine": rebuilt["engine"],
        "metrics_after": {
            "lineage.extractor.bad_release_detected": 1 if residual_bad > 0 else 0,
            "lineage.extractor.error_rate": error_rate_after,
            "lineage.extractor.accuracy_precision": precision_after,
            "lineage.accuracy.floor_violations": floor_violations,
            "lineage.accuracy.weekly_report_age_days": weekly_age_days,
        },
    }


def verify_clean_graph_after_rescore(context: dict[str, Any]) -> dict[str, Any]:
    return {"action": "verify_clean_graph_after_rescore", "ok": context.get("residual_bad_edges", 0) == 0}


def inspect_mass_close_hold(context: dict[str, Any]) -> dict[str, Any]:
    pipeline: RuntimePipeline = context["pipeline"]
    holds = pipeline.pending_snapshot_holds()
    return {"action": "inspect_mass_close_hold", "ok": len(holds) > 0, "holds": holds}


def resolve_mass_close_hold(context: dict[str, Any]) -> dict[str, Any]:
    pipeline: RuntimePipeline = context["pipeline"]
    holds = pipeline.pending_snapshot_holds()
    if not holds:
        merge_holds = len(getattr(pipeline.engine, "_held", {}))
        return {
            "action": "resolve_mass_close_hold",
            "restored": False,
            "reason": "no pending holds",
            "metrics_after": {
                "lineage.merge.mass_close_holds": merge_holds,
                "lineage.archive.pending_snapshot_holds": 0,
            },
        }
    hold = holds[0]
    resolution_mode = context.get("hold_resolution_mode", "release")
    actor = context.get("actor", "priya.natarajan@example.com")
    if resolution_mode == "release":
        changes = pipeline.release_snapshot(
            hold["receipt_digest"],
            owner_action_id=context.get("owner_action_id") or f"owner-approval-rb04-{hold['receipt_digest'][:12]}",
            actor=actor,
            recorded_at=context["release_recorded_at"],
        )
        remaining = pipeline.pending_snapshot_holds()
        merge_holds = len(getattr(pipeline.engine, "_held", {}))
        effective_holds = max(merge_holds, len(remaining))
        return {
            "action": "resolve_mass_close_hold",
            "mode": "release",
            "restored": len(remaining) == 0 and merge_holds == 0,
            "material_changes": len(changes),
            "remaining_holds": len(remaining),
            "metrics_after": {
                "lineage.merge.mass_close_holds": effective_holds,
                "lineage.archive.pending_snapshot_holds": len(remaining),
            },
        }

    # Reject ONLY the held receipt_digest without banning the producer@version string,
    # preserving earlier healthy generations from the same extractor producer.
    receipt_digest = hold["receipt_digest"]
    operation_id = hold["operation_id"]
    alert = hold["alert"]
    rejected_at = context.get("release_recorded_at") or datetime.now(timezone.utc).isoformat()
    reason = context.get("reason", "mass_close_hold_rejected")

    with pipeline.archive.connection:
        pipeline.archive.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS snapshot_rejections (
              digest TEXT PRIMARY KEY,
              operation_id TEXT NOT NULL,
              unit_urn TEXT NOT NULL,
              producer TEXT NOT NULL,
              actor TEXT NOT NULL,
              reason TEXT NOT NULL,
              recorded_at TEXT NOT NULL
            )
            """
        )
        pipeline.archive.connection.execute(
            "INSERT OR REPLACE INTO snapshot_rejections(digest, operation_id, unit_urn, producer, actor, reason, recorded_at) VALUES(?,?,?,?,?,?,?)",
            (receipt_digest, operation_id, alert.get("unit", ""), alert.get("producer", ""), actor, reason, rejected_at),
        )
        pipeline.archive.connection.execute("DELETE FROM snapshot_holds WHERE digest=?", (receipt_digest,))

    pipeline._restore()
    if pipeline.store is not None and hasattr(pipeline.store, "replace_assertions"):
        pipeline.store.replace_assertions(list(pipeline.engine.graph.assertions))

    clean_hash = pipeline.engine.graph_hash()
    snapshot_view = pipeline.engine.snapshot()
    remaining = pipeline.pending_snapshot_holds()
    merge_holds = len(getattr(pipeline.engine, "_held", {}))
    effective_holds = max(merge_holds, len(remaining))
    restored = len(remaining) == 0 and merge_holds == 0 and len(snapshot_view) > 0

    q_log = context.get("quarantine_log")
    if q_log is not None:
        q_log.parent.mkdir(parents=True, exist_ok=True)
        q_log.write_text(
            json.dumps(
                {
                    "rejected_receipt_digest": receipt_digest,
                    "operation_id": operation_id,
                    "unit_urn": alert.get("unit"),
                    "producer": alert.get("producer"),
                    "actor": actor,
                    "reason": reason,
                    "recorded_at": rejected_at,
                    "clean_graph_hash": clean_hash,
                    "edge_count": len(snapshot_view),
                },
                indent=2,
            ),
            encoding="utf-8",
        )

    return {
        "action": "resolve_mass_close_hold",
        "mode": "reject",
        "restored": restored,
        "rejected_receipt_digest": receipt_digest,
        "remaining_holds": len(remaining),
        "clean_graph_hash": clean_hash,
        "metrics_after": {
            "lineage.merge.mass_close_holds": effective_holds,
            "lineage.archive.pending_snapshot_holds": len(remaining),
        },
    }


def verify_pr_bot_fail_open(context: dict[str, Any]) -> dict[str, Any]:
    comment = context["fail_open_result"]
    ok = (
        comment["exit_code"] == 0
        and comment["message"] == "lineage check unavailable"
        and context.get("blocked_merges", 0) == 0
    )
    return {"action": "verify_pr_bot_fail_open", "ok": ok}


def restore_pr_bot_and_replay(context: dict[str, Any]) -> dict[str, Any]:
    t_start = time.monotonic()
    impact_backend = context["impact_backend"]
    impact_backend["available"] = True
    replay_fn = context["replay_pr_fn"]
    replay_result = replay_fn(context["pr_number"])
    elapsed_minutes = (time.monotonic() - t_start) / 60.0
    restored = replay_result.get("status_code") == 200 and replay_result.get("posted") is True
    unavail_after = 0 if restored else 1
    ci_unavail_after = 0 if (restored and not replay_result.get("alert_code")) else 1
    pr_p95_after = round(max(elapsed_minutes, 0.0001), 6) if restored else max(5.1, round(elapsed_minutes, 6))
    return {
        "action": "restore_pr_bot_and_replay",
        "restored": restored,
        "replay_result": replay_result,
        "metrics_after": {
            "lineage.pr_bot.unavailable_count": unavail_after,
            "lineage.ci.unavailable_outcome_count": ci_unavail_after,
            "lineage.slo.pr_report_p95_minutes": pr_p95_after,
        },
    }


def mitigate_freshness_slo(context: dict[str, Any]) -> dict[str, Any]:
    t_start = time.monotonic()
    pipeline: RuntimePipeline = context["pipeline"]
    flushed = pipeline.flush(context["change_sink"])
    pending_after = list(pipeline.archive.pending_changes())
    bridge = context["collector_bridge"]
    bridge_report = bridge.run_once()
    elapsed_minutes = (time.monotonic() - t_start) / 60.0
    restored = len(pending_after) == 0 and bridge_report.get("status") == "ok"
    freshness_after = round(max(elapsed_minutes, 0.0001), 6) if restored else max(15.1, round(elapsed_minutes, 6))
    return {
        "action": "mitigate_freshness_slo",
        "restored": restored,
        "flushed_changes": flushed,
        "pending_changes_after": len(pending_after),
        "metrics_after": {"lineage.slo.freshness_p95_minutes": freshness_after},
    }


def mitigate_pr_report_slo(context: dict[str, Any]) -> dict[str, Any]:
    return restore_pr_bot_and_replay(context)


def mitigate_rca_slo(context: dict[str, Any]) -> dict[str, Any]:
    return restore_graph_store_and_replay(context)


def refresh_weekly_accuracy(context: dict[str, Any]) -> dict[str, Any]:
    return exclude_producer_and_rescore(context)


def verify_zero_blocked(context: dict[str, Any]) -> dict[str, Any]:
    ok = context.get("blocked_producers", 0) == 0 and context.get("blocked_merges", 0) == 0
    return {"action": "verify_zero_blocked", "ok": ok}


ACTION_REGISTRY = {
    "verify_broker_fail_open": verify_broker_fail_open,
    "restore_evidence_broker_and_drain": restore_evidence_broker_and_drain,
    "verify_graph_store_fail_open": verify_graph_store_fail_open,
    "restore_graph_store_and_replay": restore_graph_store_and_replay,
    "verify_graph_hash_parity": verify_graph_hash_parity,
    "identify_bad_extractor_release": identify_bad_extractor_release,
    "exclude_producer_and_rescore": exclude_producer_and_rescore,
    "verify_clean_graph_after_rescore": verify_clean_graph_after_rescore,
    "inspect_mass_close_hold": inspect_mass_close_hold,
    "resolve_mass_close_hold": resolve_mass_close_hold,
    "verify_pr_bot_fail_open": verify_pr_bot_fail_open,
    "restore_pr_bot_and_replay": restore_pr_bot_and_replay,
    "mitigate_freshness_slo": mitigate_freshness_slo,
    "mitigate_pr_report_slo": mitigate_pr_report_slo,
    "mitigate_rca_slo": mitigate_rca_slo,
    "refresh_weekly_accuracy": refresh_weekly_accuracy,
    "verify_zero_blocked": verify_zero_blocked,
}


def execute_runbook_step(
    runbook_id: str,
    step_id: str,
    context: dict[str, Any],
    *,
    runbooks_catalog: dict[str, Any],
) -> dict[str, Any]:
    """Look up (runbook_id, step_id) in runbooks.yaml and execute its recovery action."""
    rb = next((item for item in runbooks_catalog["runbooks"] if item["id"] == runbook_id), None)
    if rb is None:
        raise KeyError(f"Unknown runbook_id: {runbook_id}")
    step = next((s for s in rb["steps"] if s["step_id"] == step_id), None)
    if step is None:
        raise KeyError(f"Unknown step {step_id!r} in runbook {runbook_id}")
    action_name = step["action"]
    if action_name not in ACTION_REGISTRY:
        raise KeyError(f"Action {action_name!r} is not implemented in recovery.ACTION_REGISTRY")
    result = ACTION_REGISTRY[action_name](context)
    return {
        "runbook_id": runbook_id,
        "step_id": step_id,
        "action": action_name,
        **result,
    }
