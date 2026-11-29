# lineage-ci candidate runner (WP-18)

The CLI validates the approved onboarding schema, reads tracked regular files
from the exact Git commit, discovers conforming extractors, hashes unit files
and input schema bytes, and publishes durable complete-unit snapshots. It never
checks out files or reads mutable worktree contents during a scan. Proposed
scans require a PR number; their candidate files live under
`overlays/<repository>/<pr>/<commit>/`. They cannot advance merged cache state.

Install the project with `pip install .`. The entry point is `lineage-ci`:

```sh
lineage-ci validate --config .lineage.yaml
lineage-ci scan --stage merged --commit "$COMMIT" --transport local --out /tmp/lineage-result
lineage-ci scan --stage proposed --commit "$COMMIT" --base "$BASE" --pr 42 --transport local
lineage-ci scan --stage merged --commit "$COMMIT" --transport kafka \
  --snapshot-root /shared/lineage-snapshots --broker redpanda:9092 \
  --snapshot-topic lineage.unit-snapshots
```

`--stub` explicitly enables the shipped fixture extractor. It produces one
metadata-only opaque unit boundary for each configured service, schema, or
project, and does not claim to extract the technology's actual dependencies.
The OpenTelemetry configuration therefore yields 16 units. Real technology
extractors belong to later work packages; unclaimed paths are reported with
`UNPARSED_LANGUAGE`. Artifact paths are visible in the exact commit view;
this version does not execute builds or acquire mutable CI build outputs.

The runner reserves a persistent per-route/unit/producer generation before
calling `extract()`. The request identity includes the commit, content hash,
input schema hash, extractor version, and deletion flag. Retrying the same
request reuses its generation and immutable content; a new revision receives
a later generation. The shared snapshot root stores reservations, immutable
evidence objects, and completion manifests. The object is flushed before its
completion is published. Complete empty sets and deletions carry explicit
unit revisions; incomplete extraction never publishes a replacement.

`--transport local` accepts a durable completion into that shared filesystem.
`--transport kafka` additionally requires acknowledgment on the separate
`lineage.unit-snapshots` topic. Individual static replacement envelopes never
enter the additive `lineage.evidence` topic. Consumers must mount the same
snapshot archive; no S3 adapter or distributed filesystem guarantee is claimed.
Publication is distinct from downstream graph acceptance: run records report
both and do not claim a graph update. `candidate: true` continues to describe
this unmerged/unreleased implementation, not a new requirement for approval of
the already accepted protocol direction.

`--transport unavailable` exercises an unreachable topic: the manifest reports
`unavailable`, the CLI exits 0, and a metadata-only alert enters a durable outbox.
An explicitly configured receiver can acknowledge actual delivery; without one,
the report says `unconfigured` and retains the pending alert. `alerts.json`
records the condition and `comment.json` prepares `lineage check unavailable`.
The comment remains unposted.
`impact --pr 42 --comment` also prepares an unavailable response, because the
impact engine and external comment adapter belong to later work packages.

Artifacts:

* `unit-manifest.json`: schema-valid manifest with real start/end timestamps and
  per-unit duration measurements.
* `scan-content.json`: deterministic manifest content without operational
  timestamps or durations, for comparing identical scans and wrappers.
* `candidate-snapshots.json`: isolated route plus complete candidate sets.
* `completion-manifests.json`: acknowledged/staged complete-unit manifests.
* `diagnostic-events.json`: opaque diagnostics for failed extraction, marked
  `replaces: none` and never published as complete replacements.
* `run-record.json`: measured timings, errors, conformance refusals and explicit
  local candidate status.
* `alerts.json`: the local alert conditions.
* `alert-delivery.json`: configured/unconfigured state, pending and acknowledged
  counts, bounded attempt results and the current alert's delivery status.

## Unavailable-alert delivery

Configure a receiver and a persistent outbox independently of the scanned
`.lineage.yaml`. The Action inherits the same environment as the plain CLI:

```sh
export LINEAGE_ALERT_ENDPOINT=http://127.0.0.1:8088/alerts
export LINEAGE_ALERT_OUTBOX=/out/durable-alerts
lineage-ci scan --stage merged --commit "$COMMIT" --transport unavailable --stub
lineage-ci deliver-alerts --alert-outbox /out/durable-alerts --out /out/delivery.json
```

The example requires an operator-started isolated receiver. It receives only
the fixed unavailable code/message, repository, commit, stage, PR, first-observed
time and stable alert ID. It must durably deduplicate the `Idempotency-Key` and
return 2xx JSON containing exactly `alert_id` and `status`, where status is
`accepted` or `duplicate`. A normal 2xx response without that acknowledgment
leaves the alert pending. Repeated failures for the same repository/commit/route
share one ID; receiver deduplication supports retry after a lost acknowledgment.

The default delivery budget is three seconds, with at most two attempts of one
second each. `LINEAGE_ALERT_TIMEOUT_SECONDS`, `LINEAGE_ALERT_MAX_ATTEMPTS`,
`LINEAGE_ALERT_RETRY_DELAY_SECONDS` and `LINEAGE_ALERT_BUDGET_SECONDS` configure
bounded retries. Optional bearer authentication comes only from
`LINEAGE_ALERT_BEARER_TOKEN`; endpoint/token values are excluded from reports and
outbox records. URL credentials, queries, fragments and redirects are rejected.

Selection and backlog accounting share the delivery budget and fixed work
limits: at most 256 directory steps and 64 examined records. When accounting
cannot finish, `pending` is null, `pending_count_complete` is false and
`backlog_state` is `incomplete`; `pending_lower_bound` reports only confirmed
remaining work. `budget_exhausted` and `work_limit_reached` explain why processing
stopped. An incomplete count is never treated as an empty or delivered outbox.
Deferred records remain inside the durable outbox and must be retained with
pending, acknowledged and blocked records. Malformed records are preserved in
`blocked/` for operator repair; `blocked` is null if counting cannot finish.
`acknowledged` counts this invocation's acknowledgments, not the lifetime total.
Outbox readers require regular files and reject symbolic links, FIFOs and other
special files before reading their contents. Regular hard links remain valid.
Later invocations can continue a finite backlog. Filesystem operations are not
preemptible, so the cooperative deadline does not guarantee a hard wall-clock
limit on stalled storage.

Use the same persistent outbox for scans and `deliver-alerts`. Failed delivery
retains pending work and the command still exits zero; inspect the delivery
report to determine whether the receiver acknowledged it. Later scans or an
operator-scheduled drain retry pending records. No background delivery service
or external comment adapter is implied. Local socket/restart checks establish
the transport behavior; deployment to a real operational destination needs its
own configuration and evidence.

Runner failures use fixed diagnostic categories. Exception text, arbitrary
exception class names and invalid command-line values are excluded from reports
and CLI diagnostics; valid onboarding field guidance remains available.
Extractor names and versions use the existing identifier contract. Rejected
invalid identities appear as `<invalid-identity>` with fixed reason categories;
valid registered metadata stays stable throughout a scan. The diagnostic
snapshot is sanitized and copied before it is retained.

The overhead check conservatively uses total scan wall time as an upper bound,
including extraction; `unit_processing_ms` also includes hashing and worker
orchestration and is not claimed as pure extractor CPU time. Passing this
stricter upper bound proves overhead is below the approved 60-second limit.

The local candidate merged cache is keyed by repository and checked against
Git ancestry and an explicit proposed base. It advances only after a complete,
available merged scan. Unavailable/partial runs retain the previous baseline;
PR state is separate. A PR refreshes unchanged units from its merged baseline
without re-extracting them, preventing stale overlays after a revert; removed
units receive empty deletion completions. Deletions are suppressed if detection
or extraction is incomplete. A separate publication-intent journal retains
possibly delivered units across ambiguous acknowledgments; it never makes a
failed run eligible for cache reuse. The cache and outputs should be outside tracked paths or
ignored by Git. Concurrent scans fail open immediately instead of waiting on
a cache lock. Missing schemas, extractor crashes and exceeded deadlines become
visible failures or opaque boundaries, with failed units retried on later runs.

## Plugin conformance and isolation

The published `detect`, `inputs`, and `extract` protocol is implemented in
`lineage.plugins`. `PluginRegistry.register(plugin, fixture)` runs golden,
three-run determinism, formatting/alias metamorphic, unreadable-input opaque,
envelope validation, deadline and isolation checks. An extractor cannot assign
the authoritative weight. The runner applies the approved `ci_static` weight.
Packages register their extractor in `lineage_ci.extractors`, with a matching
`lineage_ci.conformance` entry point whose callable returns a
`ConformanceFixture`. The companion convention leaves the three extraction
methods unchanged. Missing
or failed fixtures refuse the plugin with named checks; unknown extractors in
configuration are rejected by the approved schema.

Fixture thresholds cannot weaken the applicable approved floor. Descriptor and
ORM plugins use `baseline_accuracy.deterministic_hops`; ordinary plugins use
`per_hop_default`. Model-assisted precision follows WP-29's explicit accepted
edge threshold, with no additional platform recall bar where WP-29 defines
none. Fixtures may demand stronger precision or recall. Missing policy inputs
refuse registration rather than silently falling back to a weaker floor.

All package imports and calls run in disposable Linux workers. Linux seccomp
denies network syscalls, process creation/execution, namespace changes, ptrace,
and io_uring; inherited file descriptors are closed. Results cross the worker
boundary as JSON, never pickle. The runner kills a worker on deadline or crash.
Only `ctx.schema_at(ref, scanned_commit)` reads input schemas from the pinned
repository view. No registry networking or source-value logging is added.
Unsupported kernels/architectures fail closed for the plugin and open for CI.
This is not a sandbox against malicious filesystem access: install only trusted
extractor packages and run the container with a read-only repository mount.

Use the standalone CLI process. The current worker implementation uses Linux
`fork`; Kafka networking starts only after every extractor worker exits.
Embedding it in an application that has already started Python or
native background threads is unsupported. A child can inherit locked runtime
state and time out. Deadlines bound those failures, but do not make forking a
multithreaded application safe. The combined in-process test suite exposes
Python's fork deprecation warnings; they are not suppressed. A future worker
should start a clean interpreter and receive importable plugin requests as JSON
before embedded, multithreaded use is supported.

## Wrapper and container

The composite GitHub Action is a thin call to the installed CLI. It grants no
permissions and sends no comments. Install the same CLI version before using
`uses: ./lineage-ci`, then provide `stage`, `commit`, and `pr` for proposed scans.
The wrapper passes values as arguments through environment variables; it never
evaluates input strings. Cache restoration belongs to the host CI workflow.

```sh
docker build -f lineage-ci/Dockerfile -t lineage-ci:local .
docker run --rm --network none --read-only --tmpfs /tmp --user "$(id -u):$(id -g)" \
  -v "$PWD:/repo:ro" -v /tmp/lineage-result:/out \
  lineage-ci:local scan --stage merged --commit "$COMMIT" \
  --state-dir /out/state --out /out/result --transport local --stub
```

The container and Action run the same entry point. Compare `scan-content.json`
from fresh, identical baseline states. Actual wall-clock manifest timestamps
will differ; normalized parity follows the approved direction recorded in
`contract-proposals.md`. Holdout, external comment delivery, deployment of the
alert receiver, real technology extraction and a production release remain
unverified or deferred.

If the build environment uses an enterprise registry CA, pass the CA bundle as
`docker build --secret id=registry_ca,src=/path/to/ca-bundle ...`; certificate
verification remains enabled and the CA is not copied into the image.
