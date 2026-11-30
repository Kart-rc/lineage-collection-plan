# RB-01: Evidence Broker Down (`ALM-01`)

## Trigger & Linked Alarm
- **Alarm**: `ALM-01` (`evidence_broker_down`, window `<= 60s`)
- **Resources**: MSK cluster `lineage-dev-msk` (`lineage.evidence`, `lineage.unit-snapshots`, `lineage.changes`), `CollectorBridge`, `EvidenceEmitter`.

## Procedure

### `step-1`: Verify producer & CI fail-open (`XC-3`, `S-XC-03`, `S-BC-04`)
1. Confirm `EvidenceEmitter` drops excess queued events cleanly (`dropped > 0`) while keeping producer p99 added latency `< 1 ms` and raising `0` exceptions.
2. Confirm `lineage-ci scan` exits `0` with `outcome == "unavailable"` and `LINEAGE_CHECK_UNAVAILABLE` alert, leaving PR merges unblocked.

### `step-2`: Restore broker connectivity & drain backlog (`recovery.restore_evidence_broker_and_drain`)
1. Restore MSK broker / network reachability.
2. Drain `RuntimePipeline.flush(sink)` durable `EventArchive` outbox to `lineage.changes`.
3. Re-run `CollectorBridge.run_once()` and verify `health.status == "ok"` (`category == "complete"`).
4. Re-publish staged snapshots via `SnapshotPublisher.resend()` to `lineage.unit-snapshots`.

### `step-3`: Post-restore verification
- Confirm `lineage.broker.unavailable_count == 0`, `lineage.collector.delivery_unavailable == 0`, and `blocked_producers_or_merges == 0`.
