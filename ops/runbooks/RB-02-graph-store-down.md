# RB-02: Graph Store Down (`ALM-02`)

## Trigger & Linked Alarm
- **Alarm**: `ALM-02` (`graph_store_down`, window `<= 60s`)
- **Resources**: Neptune cluster `lineage-dev-neptune` (`1 writer + 2 readers`), `BoltGraphStore`, `RuntimePipeline`, `EventArchive`.

## Procedure

### `step-1`: Verify fail-open & durable archive acceptance
1. Confirm `RuntimePipeline` persisted the receipt in `EventArchive` (`index.sqlite3` + `.parquet`) while leaving the Kafka source offset unacknowledged.
2. Confirm PR checks fail open with `"lineage check unavailable"` and exit code `0`.

### `step-2`: Restore Neptune/Bolt connectivity & replay projection (`recovery.restore_graph_store_and_replay`)
1. Restore writer endpoint / promote Multi-AZ Neptune reader replica.
2. Verify `store.verify_connectivity()`.
3. Instantiate `RuntimePipeline(archive, store)` (which runs `_restore()`) to project all durable `EventArchive` assertions into the graph store.

### `step-3`: Post-restore verification
- Confirm `BitemporalGraph(store).graph_hash(...)` matches the `EventArchive` replayed state and `lineage.graph_store.write_errors == 0`.
