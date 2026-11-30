# RB-03: Bad Extractor Release (`ALM-03`)

## Trigger & Linked Alarm
- **Alarm**: `ALM-03` (`bad_extractor_release`, window `<= 120s`)
- **Resources**: EKS `lineage-dev-eks`, `lineage.unit-snapshots`, `EventArchive`, `MergeEngine`.

## Procedure

### `step-1`: Identify faulty extractor `producer@version`
1. Inspect `unit-manifest.json` and `EventArchive` operations to isolate the failing `lineage-extractors/<name>@<version>`.
2. Confirm other extractors, producers, and PR merges remain unblocked.

### `step-2`: Quarantine bad release & rescore from lake (`recovery.exclude_producer_and_rescore`)
1. Record the bad producer version in the exclusion list.
2. Replay all non-excluded receipts and unit snapshots from `EventArchive` into a clean `MergeEngine` + `BitemporalGraph` + `BoltGraphStore` (and optionally publish a clean rolled-back `UnitSnapshot`).

### `step-3`: Post-restore verification
- Confirm zero edges in the live graph cite the excluded `producer`, accuracy precision returns above the `factory/parameters.yaml` floor (`>= 0.90` / `>= 0.95`), and `blocked_producers_or_merges == 0`.
