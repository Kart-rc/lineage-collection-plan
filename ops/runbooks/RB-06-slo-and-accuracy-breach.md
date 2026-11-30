# RB-06: SLO & Weekly Accuracy Breach (`ALM-06`..`ALM-09`)

## Trigger & Linked Alarms
- `ALM-06`: `freshness_p95_minutes > 15` (`IN-10`)
- `ALM-07`: `pr_report_p95_minutes > 5` (`IA-1`)
- `ALM-08`: `alert_enrichment_p95_minutes > 2` (`IR-1`)
- `ALM-09`: `weekly_report_age_days > 7` or `floor_violations > 0`

## Procedure

### `step-1`: Freshness p95 > 15m (`recovery.mitigate_freshness_slo`)
- Drain `RuntimePipeline` outbox (`lineage.changes`), verify MSK consumer lag clears, and confirm `freshness_p95_minutes <= 15`.

### `step-2`: PR report p95 > 5m (`recovery.mitigate_pr_report_slo`)
- Restore `/impact` backend responsiveness, verify `IN-1` unit-hash cache hits, and confirm `pr_report_p95_minutes <= 5`.

### `step-3`: RCA alert enrichment p95 > 2m (`recovery.mitigate_rca_slo`)
- Restore Neptune reader connectivity and verify `alert_enrichment_p95_minutes <= 2`.

### `step-4`: Weekly accuracy publication stale or floor drop (`recovery.refresh_weekly_accuracy`)
- Quarantine any offending extractor release (`RB-03`), re-run weekly `lineage-eval` accuracy publication, and confirm all floors (`0.90`/`0.95`/`0.80`/`0.70`) pass with `weekly_report_age_days <= 7`.
