# RB-05: PR Bot Fail-Open (`ALM-05`)

## Trigger & Linked Alarm
- **Alarm**: `ALM-05` (`pr_bot_fail_open`, window `<= 60s`)
- **Resources**: EKS `pr-bot` & `impact-service`, `lineage-ci impact`.

## Procedure

### `step-1`: Verify fail-open (`IA-6`, `S-IA-08`)
1. Confirm `pr-bot` / `lineage-ci` posted `"lineage check unavailable"` (`LINEAGE_CHECK_UNAVAILABLE`) with exit code `0` and conclusion `neutral` so PR merges are never blocked.

### `step-2`: Restore Read API / Impact backend & replay PR (`recovery.restore_pr_bot_and_replay`)
1. Restore Read API / Neptune reader connectivity and verify `/impact` returns `200 OK`.
2. Replay queued PR impact checks and post the updated lineage report within the `5m` (`IA-1`) SLO.

### `step-3`: Post-restore verification
- Confirm `lineage.pr_bot.unavailable_count == 0` and `blocked_merges == 0`.
