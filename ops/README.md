# Lineage Platform Operations (`ops/`)

Operational monitoring, alerting, executable runbooks, and fault-injection
verification (`WP-53`), serving `XC-3` (fail-open non-blocking producers) and
`IA-6` (fail-open PR checks) with SLO alignment to `factory/parameters.yaml`
and AWS resource alignment to `infra/` (`WP-52`).

## Structure

- `ops/dashboards/`:
  - `platform-health.json` — MSK topics (`lineage.evidence`, `lineage.unit-snapshots`, `lineage.changes`), Neptune writer/readers, Aurora, S3/Iceberg, OpenSearch, EKS workers, `CollectorBridge`, `RuntimePipeline` outbox/holds.
  - `slo-freshness-pr-rca.json` — `IN-10` (`<= 15m`), `IA-1` (`<= 5m`), `IR-1` (`<= 2m`), `XC-7` (`<= 60m`).
  - `weekly-accuracy.json` — Weekly accuracy publication (`BL-6`, `IA-8`, `IR-5`), opaque gap count, dispute queue depth.
  - `fail-open-and-extractors.json` — `EvidenceEmitter` drops/latency (`< 1ms`), `LINEAGE_CHECK_UNAVAILABLE` rate, `blocked_producers_or_merges_in_fault_scenarios == 0`, per-extractor status & mass-close holds.
- `ops/alarms/`:
  - `schema.json` + `alarms.yaml` (`ALM-01`..`ALM-09`, all `evaluation_window_seconds <= 300`, 1:1 linked to runbook steps and fault scenarios).
- `ops/runbooks/`:
  - `schema.json` + `runbooks.yaml` + `recovery.py` + `RB-01`..`RB-06` Markdown procedures.
- `ops/fault_injection/`:
  - `evaluator.py`, `scenarios.py`, `runner.py` (`python -m ops.fault_injection.runner --scenario all`).
