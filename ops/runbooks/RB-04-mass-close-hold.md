# RB-04: Mass-Close Hold (`ALM-04`)

## Trigger & Linked Alarm
- **Alarm**: `ALM-04` (`mass_close_hold`, window `<= 60s`)
- **Thresholds (`factory/parameters.yaml` IN-2)**: `closingEdges >= 10` AND `share > 0.20` of extractor's open edges.

## Procedure

### `step-1`: Inspect pending hold
1. Query `RuntimePipeline.pending_snapshot_holds()` to inspect `receipt_digest`, `operation_id`, `unit`, `producer`, `closingEdges`, `extractorEdges`, and `share`.

### `step-2`: Resolve hold (`recovery.resolve_mass_close_hold`)
- **If intentional deletion**: Invoke `RuntimePipeline.release_snapshot(receipt_digest, owner_action_id=..., actor=..., recorded_at=...)` with named human attribution.
- **If accidental regression**: Reject the held receipt and restore from clean baseline (`exclude_producer_and_rescore`).

### `step-3`: Post-restore verification
- Confirm `pending_snapshot_holds()` is empty and `blocked_producers_or_merges == 0`.
