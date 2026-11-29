# Waves 2–5 implementation plan (WP-20–29, WP-30–34, WP-39–44, WP-50–53)

**Status:** Implementation plan for the Waves 2–5 candidate built on branch `codex/waves-2-5-implementation` from `codex/wave-0-1-candidate-review` (`0d6b827`). This document plans local and twin-compatible implementation and verification; it does **not** record a merged G1 amendment, G2 change approval, G3 oracle update, or G4 release approval, and it preserves all protected paths in [`factory/constitution.md`](../factory/constitution.md) untouched.

See also: [spec pack](../factory/README.md), [parameters](../factory/parameters.yaml), [work packages](../factory/work-packages/work-packages.yaml), [component build sheet](09-component-build-sheet.md), [build decisions](08-build-decisions.md), [local Wave 0–1 guide](11-local-implementation.md), [Wave 0–1 review guide](12-wave-0-1-review.md), and [proposed G1 amendment 3](../factory/gates/proposed/G1-amendment-3-2026-11-28.md).

---

## 1. Scope and gate-review boundaries

This plan covers the 25 remaining work packages across Waves 2 through 5 (`WP-20`–`WP-29`, `WP-30`–`WP-34`, `WP-39`–`WP-44`, and `WP-50`–`WP-53`) that turn the Wave 0–1 platform baseline (`0d6b827`) into an end-to-end element-level lineage, incremental impact, incident root-cause, projection, API, infrastructure, and operations candidate.

| Boundary | Rule for this branch |
| --- | --- |
| Base commit | `codex/wave-0-1-candidate-review` (`0d6b827`), which holds the Wave 0–1 candidate (`src/lineage/`, `tests/`, `twin/`, `lineage-ci/`, `evaluation/`). |
| Graph target | **Neo4j Community in Docker** (`bolt://127.0.0.1:17687`, openCypher subset) stands in locally for AWS Neptune (decision D12/D23). |
| Protected paths | Zero direct edits to `factory/constitution.md`, `factory/parameters.yaml`, `factory/specs/requirements.yaml`, `factory/specs/*/interfaces/`, `factory/oracle/`, G3-pinned `fixtures/otel-demo-3.1.0/{golden-graph.json,dbt/golden-dbt.json,change-replay.json,incident-scenarios.json,checks.yaml,contracts/}`, `code/reference_slice.py`, or `factory/gates/`. Any needed amendments go to `proposals/` or `factory/gates/proposed/`. |
| Holdout custody | Private holdout cases (`WP-02`) are absent by design ([holdout custody rules](../factory/oracle/holdout/README.md)); builders never author or reconstruct them. `IA-8` and `IR-5` claims remain scoped as `"visible only"` until an independent holdout job runs. |
| Hard zeros (G4) | `must_not_flow_violations == 0` (active + latent), `payload_values_stored == 0` (`XC-1`), and `blocked_producers_or_merges_in_fault_scenarios == 0` (`XC-3`, `IA-6`), with no waivers. |
| Autonomy & review | Per `factory/parameters.yaml` (`start_levels`), Wave 2+ packages start at **level 2** (human reads every change at G2) until Wave 1 meets its holdout pass rate, then move to each WP's target level (`2` or `3`) only under the promotion rule (5 consecutive changes at/above holdout rate, 0 escaped defects, 0 weekly sample findings). |

---

## 2. Baseline inventory and Wave 0–1 extension points

Branch `0d6b827` implements Wave 0–1 under `src/lineage/` (`pyproject.toml` `where = ["src"]`) with CLI entry points `lineage-ci` (`lineage.ci:main`) and `lineage-eval` (`lineage.evaluation:main`). Waves 2–5 extend these modules cleanly without breaking the existing 367 Wave 0–1 tests or altering `src/lineage/plugins.py` / `src/lineage/collector.py` security boundaries.

| Existing module (`src/lineage/`) | Wave 0–1 role | How Waves 2–5 extend it |
| --- | --- | --- |
| `urn.py`, `config.py` | Canonical URN parsing/formatting (`svc://`, `api://`, `kafka://`, `postgres://`, `flag://`, `otel://`, `unit://`), `parameters()` & `repository_root()`. | Reused by every Wave 2 extractor/collector (`WP-20..29`), Wave 3 classifier/gate (`WP-30..34`), Wave 4 RCA/timeline (`WP-39..44`), and Wave 5 API/projections (`WP-50..51`). |
| `evidence.py` | Validates `envelope-v2.schema.json`, injects `weight` from `parameters.yaml`, upgrades v1, strips/forbids collector weights. | `WP-20..29`, `WP-39`, and `WP-41` emit via `prepare_event()`; `WP-29` populates `evidence.model`; `WP-23`/`WP-34` use `edge.condition`; `WP-39`/`WP-40` use `QUALITY_ASSERTION`; `WP-41` uses `CHANGE_EVENT`. |
| `ci.py`, `plugins.py` | `lineage-ci` CLI (`validate`, `scan`, `impact`), `RepoView` (immutable git commit blob reader), `PluginRegistry`, `check_conformance()`, Linux `fork` + seccomp BPF `isolated()`. | `WP-20..25`, `WP-28`, and `WP-29` register paired `lineage_ci.extractors` and `lineage_ci.conformance` entry points in `pyproject.toml`. `WP-30` plugs into unit hash invalidation; `WP-33` connects `lineage-ci impact --pr <n> --comment`. `plugins.py` remains unmodified. |
| `snapshots.py`, `pipeline.py`, `archive.py` | `UNIT_SNAPSHOT_COMPLETE` staging/verification, SQLite generation reservation, atomic journal + `lineage.changes` outbox, Parquet immutable archive (`rawRef`). | `WP-30` triggers invalidation/re-extraction into `lineage.unit-snapshots`; `WP-31` binds `stage="proposed"` overlays; `WP-50` consumes `lineage.changes` (v1/v2); `WP-51` resolves `rawRef` via `archive.py` for `/explain` (`XC-2`). |
| `merge.py`, `graph.py`, `diff.py` | Noisy-OR scorer, unit replacement, mass-close hold, latent/active condition state, bitemporal Neo4j writer/reader over Bolt, `lineage.changes` v2 diffing. | `WP-31` isolates PR overlay in a dedicated graph namespace (`overlays/<repo>/<pr>`); `WP-41` toggles `condition` state; `WP-42` calls bitemporal window reads (`valid_from`/`valid_to`/`recorded_at`); `WP-51` wraps `diff.py` for `/diff`. |
| `resolve.py`, `reconcile.py`, `catalog.py` | Alias resolution (`aliases.json`, no IP aliasing), daily owner reconciliation queue, `OWNS` / `tier` / `personal` tag overlay (`catalog.yaml` + contracts). | `WP-26` resolves SQL/DB names via `resolve.py`; `WP-33` routes `"this is wrong"` disputes (`IA-7`) to `reconcile.py`; `WP-31`/`WP-34`/`WP-43`/`WP-51` read `owner`, `tier`, and `personal` tags from `catalog.py`. |
| `service_edges.py`, `collector.py` | OTel span walk (`CALLS`), topic join (`PRODUCES`/`CONSUMES`), Envoy ingress, bounded `RLIMIT_AS` JSONL bridge. | `WP-26` pairs with `service_edges.py` using SQLGlot on `db_span` and `pg_stat_statements`; `WP-41` extracts `LOCK TABLE ... ACCESS EXCLUSIVE` spans. `collector.py` remains unmodified. |
| `evaluation.py` | `lineage-eval` (`score`, `replay`, `release`, aggregate-only holdout interface). | Evaluates Wave 2 accuracy (`BL-6`), Wave 3 `replay changes` (`IA-8`), Wave 4 `replay incidents` (`IR-5`), and G4 `release` hard-zero/no-lost-case checks. |

**Pending contract note:** `factory/gates/proposed/G1-amendment-3-2026-11-28.md` (`proposals/G1-wave-0-1.md`) captures the four user-approved contract directions implemented on `0d6b827` (`unit-snapshot` boundary, `lineage.changes` v2 `expressionHashes`, normalized manifest parity, and `lineage_ci.conformance` companion fixtures) awaiting human merge into `factory/gates/`.

---

## 3. Target module architecture and work package crosswalk

`work-packages.yaml` names abstract output paths (`planned:...`). Because `pyproject.toml` discovers Python packages under `src/` (`lineage.*`), all Python modules map under `src/lineage/`, while Terraform and operational artifacts map to top-level `infra/` and `ops/`.

### 3.1 Target repository layout

```text
src/lineage/
├── extractors/                 # Wave 2 static & model-assisted plugins (WP-20..25, 28, 29)
│   ├── dbt_sql/                # WP-20: dbt-sql
│   ├── protobuf/               # WP-21: protobuf
│   ├── stream/                 # WP-22: pyflink
│   ├── service_fields/         # WP-23: go-assembly, kotlin-fields
│   ├── orm/                    # WP-24: ef-core-orm
│   ├── features/               # WP-25: feast, mlflow
│   ├── bi/                     # WP-28: bi-exposure (+ Slice 2 BI adapter ABC)
│   └── model_assisted/         # WP-29: model-assisted (+ Bedrock twin & verifier)
├── collectors/                 # Wave 2 runtime & OpenLineage collectors (WP-26, 27)
│   ├── access_history/         # WP-26: db_span, pg_stat_statements, Snowflake, Databricks
│   └── openlineage/            # WP-27: ColumnLineageDatasetFacet normalizer/emitter
├── invalidate/                 # Wave 3 WP-30: unit hash invalidation & schema-change fanout
├── checks/                     # Wave 4 WP-39: checks.yaml evaluator -> QUALITY_ASSERTION
├── assertions/                 # Wave 4 WP-40: QUALITY_ASSERTION attach/unknown-node queue
├── timeline/                   # Wave 4 WP-41: CHANGE_EVENT timeline + CONFIGURES + DB locks
├── services/
│   ├── impact/                 # Wave 3 WP-31: PR overlay & /impact query service
│   ├── classify/               # Wave 3 WP-32: AST/descriptor change classifier
│   ├── pr_bot/                 # Wave 3 WP-33: PR warn bot, GitHub twin, "this is wrong"
│   ├── gate/                   # Wave 3 WP-34: ODCS contract gate & 5 must-not-flow rules
│   ├── rca/                    # Wave 4 WP-42: bitemporal walk, IR-3, IR-4 ranker
│   ├── remediate/              # Wave 4 WP-43: blast-radius split, plan, circuit breaker
│   ├── mttx/                   # Wave 4 WP-44: 4-timestamp MTTD/MTTR & baseline comparison
│   └── api/                    # Wave 5 WP-51: OpenAPI 3.1 HTTP API + agent/MCP tool server
└── projections/                # Wave 5 WP-50: Snowflake Horizon & Unity Catalog projectors
infra/                          # Wave 5 WP-52: Terraform modules (platform, producer) + policy tests
ops/                            # Wave 5 WP-53: dashboards, alarms, runbooks, fault-injection drills
fixtures/
├── complement/                 # Unprotected candidate fixtures for WP-22/WP-25 (awaiting G3)
└── openlineage/                # Unprotected OpenLineage round-trip fixtures for WP-27
tests/
├── test_wave2_extractors_*.py  # WP-20..25, 28, 29 unit + conformance + plugin registry tests
├── test_wave2_collectors_*.py  # WP-26, 27 unit + round-trip + XC-1 literal-scan tests
├── test_wave3_*.py             # WP-30..34 tests
├── test_wave4_*.py             # WP-39..44 tests
├── test_wave5_*.py             # WP-50..53 tests (OpenAPI 3.1, RBAC, Terraform/policy, fault drills)
└── e2e/                        # Opaque-box E2E tests (Tiers 1–4 + Tier 5 adversarial)
```

### 3.2 Complete Wave 2–5 work package crosswalk

| WP | Wave | Family | Start Level | Depends | `work-packages.yaml` Output | Concrete Repository Path |
| --- | --- | --- | --- | --- | --- | --- |
| `WP-20` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-10, WP-11, WP-18` | `planned:extractors/dbt_sql/` | `src/lineage/extractors/dbt_sql/` |
| `WP-21` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-10, WP-11, WP-18` | `planned:extractors/protobuf/` | `src/lineage/extractors/protobuf/` |
| `WP-22` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-11, WP-18` | `planned:extractors/stream/` | `src/lineage/extractors/stream/` |
| `WP-23` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-10, WP-11, WP-21, WP-18` | `planned:extractors/service_fields/` | `src/lineage/extractors/service_fields/` |
| `WP-24` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-10, WP-11, WP-18` | `planned:extractors/orm/` | `src/lineage/extractors/orm/` |
| `WP-25` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-11, WP-22, WP-18` | `planned:extractors/features/` | `src/lineage/extractors/features/` |
| `WP-26` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-11, WP-15` | `planned:collectors/access_history/` | `src/lineage/collectors/access_history/` |
| `WP-27` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-11` | `planned:collectors/openlineage/` | `src/lineage/collectors/openlineage/` |
| `WP-28` | 2 | `extractors` | 3 (2 until W1 holdout) | `WP-11, WP-18` | `planned:extractors/bi/` | `src/lineage/extractors/bi/` |
| `WP-29` | 2 | `extractors` | 2 | `WP-11, WP-23, WP-18` | `planned:extractors/model_assisted/` | `src/lineage/extractors/model_assisted/` |
| `WP-30` | 3 | `impact` | 3 (2 until W1 holdout) | `WP-12, WP-20, WP-21, WP-18` | `planned:core/invalidate/` | `src/lineage/invalidate/` |
| `WP-31` | 3 | `impact` | 3 (2 until W1 holdout) | `WP-13, WP-14, WP-18` | `planned:services/impact/` | `src/lineage/services/impact/` |
| `WP-32` | 3 | `impact` | 3 (2 until W1 holdout) | `WP-21, WP-20` | `planned:services/classify/` | `src/lineage/services/classify/` |
| `WP-33` | 3 | `impact` | 3 (2 until W1 holdout) | `WP-31, WP-32` | `planned:services/pr_bot/` | `src/lineage/services/pr_bot/` |
| `WP-34` | 3 | `platform` | 2 | `WP-31, WP-32, WP-17` | `planned:services/gate/` | `src/lineage/services/gate/` |
| `WP-39` | 4 | `detect_resolve` | 3 (2 until W1 holdout) | `WP-11` | `planned:collectors/checks/` | `src/lineage/checks/` |
| `WP-40` | 4 | `detect_resolve` | 3 (2 until W1 holdout) | `WP-39, WP-34` | `planned:core/assertions/` | `src/lineage/assertions/` |
| `WP-41` | 4 | `detect_resolve` | 3 (2 until W1 holdout) | `WP-11, WP-12` | `planned:core/timeline/` | `src/lineage/timeline/` |
| `WP-42` | 4 | `detect_resolve` | 3 (2 until W1 holdout) | `WP-13, WP-40, WP-41` | `planned:services/rca/` | `src/lineage/services/rca/` |
| `WP-43` | 4 | `detect_resolve` | 2 | `WP-42` | `planned:services/remediate/` | `src/lineage/services/remediate/` |
| `WP-44` | 4 | `detect_resolve` | 3 (2 until W1 holdout) | `WP-42` | `planned:services/mttx/` | `src/lineage/services/mttx/` |
| `WP-50` | 5 | `platform` | 3 (2 until W1 holdout) | `WP-14, WP-27` | `planned:projections/` | `src/lineage/projections/` |
| `WP-51` | 5 | `platform` | 3 (2 until W1 holdout) | `WP-31, WP-42` | `planned:services/api/` | `src/lineage/services/api/` |
| `WP-52` | 5 | `platform` | 2 | `WP-00` | `planned:infra/` | `infra/` |
| `WP-53` | 5 | `platform` | 3 (2 until W1 holdout) | `WP-52` | `planned:ops/` | `ops/` |

*Note on packaging:* `setup.py` (`BuildWithSpecifications`) and `MANIFEST.in` must be updated only for packaged non-code specification fixtures if needed, while keeping `factory/runs/` and `factory/oracle/holdout/` excluded. Whenever `pyproject.toml` adds entry points, `.venv/bin/python -m pip install --no-deps --no-build-isolation -e .` must be re-run.

---

## 4. Interface contracts and cross-wave boundaries

All four interface specs under `factory/specs/*/interfaces/` are authoritative and protected:

### 4.1 Build-collection & plugin entry points (`WP-18` → `WP-20..25, 28, 29`)

Every static/model-assisted extractor implements `Extractor` (`src/lineage/plugins.py`) and registers **two identically named entry points** in `pyproject.toml`: `[project.entry-points."lineage_ci.extractors"]` and `[project.entry-points."lineage_ci.conformance"]`. Every registered name must belong to `$defs.extractorName` in `lineage-repo.schema.json`:

| `extractorName` (`lineage-repo.schema.json`) | WP | Module Path | Conformance Floor (`plugins.py`) |
| --- | --- | --- | --- |
| `dbt-sql` | `WP-20` | `lineage.extractors.dbt_sql` | `0.90` / `0.90` (`per_hop_default`) |
| `protobuf` | `WP-21` | `lineage.extractors.protobuf` | `0.95` / `0.95` (`deterministic_hops`) |
| `pyflink` | `WP-22` | `lineage.extractors.stream` | `0.90` / `0.90` (`per_hop_default`) |
| `go-assembly` | `WP-23` | `lineage.extractors.service_fields` | `0.90` / `0.90` (`per_hop_default`) |
| `kotlin-fields` | `WP-23` | `lineage.extractors.service_fields` | `0.90` / `0.90` (`per_hop_default`) |
| `ef-core-orm` | `WP-24` | `lineage.extractors.orm` | `0.95` / `0.95` (`deterministic_hops`) |
| `feast` | `WP-25` | `lineage.extractors.features` | `0.90` / `0.90` (`per_hop_default`) |
| `mlflow` | `WP-25` | `lineage.extractors.features` | `0.90` / `0.90` (`per_hop_default`) |
| `bi-exposure` | `WP-28` | `lineage.extractors.bi` | `0.90` / `0.90` (`per_hop_default`) |
| `model-assisted` | `WP-29` | `lineage.extractors.model_assisted` | `0.80` precision / `0.0` recall (`WP-29` rule) |

*(Note: `avro` is also reserved in `$defs.extractorName` for future Slice 2 schemas and is not assigned a WP in Waves 2–5.)*

Plugin invariants enforced by `PluginRegistry.discover()` and `check_conformance()`:
- **7 mandatory checks**: `golden`, `determinism` (3 runs byte-identical), `metamorphic` (reformatted + alias-renamed `RepoView` identical edges), `opaque` (unreadable unit emits opaque edge without raising), `schema` (valid `envelope-v2`, no `weight` in `evidence`), `budget` (`0 < deadline_seconds <= 5`), and `isolation`.
- **Linux `fork` + seccomp boundary**: `isolated()` runs under `multiprocessing.get_context("fork")` before networking/background threads start, closes `/proc/self/fd` descriptors, applies seccomp BPF `_deny_network_and_exec()`, and communicates over a JSON pipe (`maxlength = 16 MiB`). Extractors may read schemas **only** through `ctx.schema_at(ref, commit)` inside `detect`/`inputs`/`extract`; external LLM HTTP calls in `WP-29` are injected via a runner-controlled/explicitly authorized adapter outside the offline sandboxed conformance path.
- **No weight assignment**: Extractors never populate `evidence.weight`; `evidence.py` / `ci.py` injects weights from `parameters.yaml` (`ci_static: 0.60`, `declared: 0.50`).

### 4.2 Evidence, unit snapshots, change stream, and query API

- **Envelope v2 (`envelope-v2.schema.json`)**: Supports `EVIDENCE` (`edge`, `evidence`, `unit` when `replaces == "unit"`, `evidence.model` for `WP-29`), `QUALITY_ASSERTION` (`assertion` from `WP-39`/`WP-34`), and `CHANGE_EVENT` (`change` from `WP-41` and `twin/flip.py`). `unevaluatedProperties: false` blocks any stray/payload key (`XC-1`).
- **Unit snapshots (`unit-snapshot.schema.json`, `unit-snapshot-protocol.md`)**: `UNIT_SNAPSHOT_COMPLETE` events on `lineage.unit-snapshots` stage canonical content-addressed objects (`snapshot://sha256/...`) and reserve monotonic SQLite generations before replacing static edges atomically per `(route, unit, producer-name)`. `proposed` routes bind strictly to an overlay (`pr != null`), isolated from `merged` (`pr: null`).
- **Change stream (`lineage-changes.schema.json`)**: `EDGE_CHANGE` v1 and v2 (`expressionHashes` sorted unique array on both `previous` and `current`, plus `expression_changed` kind). `WP-50` deduplicates on stable content-hash keys and consumes both v1 and v2.
- **Query API (`openapi.yaml` 3.1)**: Exposes `GET /impact`, `GET /upstream`, `GET /diff`, `GET /explain` under JWT `sso` bearer security (`XC-5`), returning `Problem` (`application/problem+json`) on `400`/`404`/`503`. `Ref.personal` controls role-based masking (`XC-5`), and `Explanation.evidence[].rawRef` provides archive traceability (`XC-2`).

### 4.3 Cross-milestone internal service boundaries

1. **M1/M2 → M3**: `UnitSnapshot` + `envelope-v2` static/runtime events + AST/descriptor diff summaries (`WP-20` `exprHash`, `WP-21` field-number schema diff) feed `WP-30` invalidation, `WP-31` overlay impact, `WP-32` change classifier, and `WP-34` contract gate.
2. **M3 → M4**: `WP-34` contract-breach results emit `QUALITY_ASSERTION` into `WP-40`; `WP-13` `BitemporalGraph` window queries feed `WP-42` RCA; `WP-23`/`WP-41` `CONFIGURES` edges join flag flips to services.
3. **M3/M4 → M5**: `WP-31` (`ImpactService`), `WP-42` (`RCAService`), `WP-14` (`DiffService`), and `WP-13`/`archive.py` (`ExplainService`) back `WP-51` HTTP + MCP/tool handlers; `lineage.changes` outbox/topic feeds `WP-50` catalog projections.

---

## 5. Wave 2 detailed design (`WP-20..29`: extractors & collectors)

Wave 2 is split into static/model-assisted plugins (`WP-20..25, 28, 29`, Milestone M1) and runtime/OpenLineage collectors (`WP-26, 27`, Milestone M2).

### 5.1 Static and model-assisted extractors (`WP-20..25, 28, 29`)

- **`WP-20` dbt and SQL extractor (`dbt-sql`, `src/lineage/extractors/dbt_sql/`)**:
  - Uses **SQLGlot only** (`sqlglot==30.35.0`, Postgres dialect); zero regex/hand-written SQL parsing.
  - Resolves `{{ ref('...') }}` and `{{ source('...', '...') }}` against `dbt_project.yml`, `sources.yml`, and upstream SQL DDL / compiled manifest (`ctx.schema_at`), expanding `SELECT *` deterministically as of the commit.
  - Normalizes SQL AST expressions (stripping comments, whitespace, keyword case, and CTE/table aliases) before hashing `exprHash` (`sha256:...`), guaranteeing 100% metamorphic invariance (`C8`).
  - Emits `DIRECT` (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`) and single-per-dataset `INDIRECT` (`JOIN`, `FILTER`, `GROUP_BY`, `SORT`, `WINDOW` with `to: null`, preserving `BL-5`: 5 indirect edges on `fct_order_value`, not 35). Unresolved models/dynamic SQL emit `opaque` (`DYNAMIC_SQL` / `OTHER`) without raising.
  - Targets: `>= 0.90` precision and recall on `fixtures/otel-demo-3.1.0/dbt/golden-dbt.json` (30 direct, 5 indirect); 100% metamorphic invariance; `>= 0.90` precision on `dbt-labs/jaffle-shop` extraction (with open WP-02 sample oracle noted in §10).

- **`WP-21` Protobuf schema differ and registry watcher (`protobuf`, `src/lineage/extractors/protobuf/`)**:
  - Parses `.proto` definitions and compiled `FileDescriptorSet` artifacts (`build.reuse_artifacts`) into `api://<env>/<service>/<call>/<request|response>#<field>` and `kafka://<env>/<topic>#<field>` nodes using **field number** within each message as canonical identity.
  - Diffs two descriptor versions to classify field-number-preserving renames (wire-compatible, source-breaking like `C10`), wire-incompatible type changes (`C1`: `Address.zip_code` `int32` → `string`), package renames (`C2`: `hipstershop` → `oteldemo`, wire-compatible), and newly numbered optional fields (`C13`: non-breaking).
  - Registry watcher detects descriptor updates in the local/twin schema registry and emits `CHANGE_EVENT` (`kind: "schema_change"`) within 1 minute.
  - Targets: `>= 0.95` precision and recall (`deterministic_hops` floor), 100% of golden `api://` and `kafka://` element nodes present, `C1`/`C2` exact classification.

- **`WP-22` Stream job extractor (`pyflink`, `src/lineage/extractors/stream/`)**:
  - Reads `satyazm/Fraud-Detection-using-MLOps` @ `d1692f9` (`src/fraud_detection/features/registry.py` and PyFlink DataStream/Table API jobs) via AST inspection + declared registry rules.
  - Any PyFlink UDF or DataStream operator whose input/output mapping is neither declared in `registry.py` nor statically parseable emits an `opaque` edge (`DATASTREAM_API` / `UDF`), **never guessed**.
  - Targets: `>= 0.90` precision and recall against candidate `fixtures/complement/golden.json` (explicitly flagged pending G3 sign-off in §10).

- **`WP-23` Service producer and consumer field scanner (`go-assembly`, `kotlin-fields`, `src/lineage/extractors/service_fields/`)**:
  - Implements framework/AST rules for Go (`src/checkout/main.go`: gRPC request structs, `OrderResult` assembly, `flags.<Name>.Value` feature-flag checks, span attribute writes) and Kotlin (`src/fraud-detection`: Kafka `OrderResult.parseFrom`, `getFeatureFlagValue`).
  - Emits `flag://<env>/<key> CONFIGURES svc://<env>/<service>` edges and attaches `edge.condition` (`flag://otel-demo/emitRawPii == on`) on the 5 checkout/payment PII span edges (`C7`).
  - Unsupported languages (e.g., Ruby `src/email`) emit `opaque` (`UNPARSED_LANGUAGE`) so `WP-29` can inspect them while preserving `S-BL-04` and `S-BC-06`.
  - Targets: `>= 0.90` precision and recall on checkout's 18 golden field edges (including card pass-through to `payment`), `0` edges from `credit_card.*` to `kafka://otel-demo/orders` (hard zero), and all 5 `emitRawPii` conditional edges.

- **`WP-24` Sink and ORM writer extractor (`ef-core-orm`, `src/lineage/extractors/orm/`)**:
  - Parses C# EF Core entity models, `DbContext` Fluent API / `[Column]` attributes, and `Consumer.cs` mappings (`src/accounting/Consumer.cs`), applying the configured `snake_case` naming convention (e.g. `Order.Id` → `accounting."order"#order_id`, `ShippingTrackingId` → `accounting.shipping#shipping_tracking_id`).
  - Targets: `>= 0.95` precision and recall (`deterministic_hops` floor) on the 17 golden accounting edges, matching 17/17 columns observed in `accounting` `db_span` captures.

- **`WP-25` Feature repository and training config extractor (`feast`, `mlflow`, `src/lineage/extractors/features/`)**:
  - Parses Feast `FeatureView` / `Entity` / `Field` definitions and MLflow model signature/training configs in `satyazm/Fraud-Detection-using-MLOps` @ `d1692f9`.
  - Records aggregation windows (`WINDOW` subtype + window metadata on `element` / `exprHash`) whenever a `FeatureView` specifies a rolling/TTL aggregation window.
  - Targets: `>= 0.90` precision and recall on complement feature/model edges.

- **`WP-28` BI metadata extractor (`bi-exposure`, `src/lineage/extractors/bi/`)**:
  - Slice 1 reads dbt `exposures.yml` (`fixtures/otel-demo-3.1.0/dbt/models/marts/exposures.yml`) and links `bi://finance/finance_orders_dashboard` to `fct_order_value` (1/1).
  - Defines a clean `BIMetadataAdapter` interface for Slice 2 BI tools; dashboards whose fields cannot be resolved emit dataset-level `opaque` edges (`EXTERNAL_CALL`/`OTHER`). Field-level BI extraction remains explicitly marked **blocked until Slice 2 names a BI tool**.

- **`WP-29` Model-assisted extractor with verifier (`model-assisted`, `src/lineage/extractors/model_assisted/`)**:
  - Consumes opaque units flagged by `WP-23` (starting with Ruby `src/email/email_server.rb` and template files) via a pluggable `ModelEndpoint` interface (`BedrockAdapter` + offline deterministic `LocalBedrockTwin` for CI/tests).
  - Enforces **egress allow-list (`XC-6`)**: only source code and commit schemas may leave; prompts/payloads containing credentials, runtime rows, or unapproved hosts are rejected before network egress.
  - **Schema verifier**: checks every LLM-proposed `from`/`to` URN and field path against schemas from `ctx.schema_at`; rejects 100% of hallucinated/nonexistent fields.
  - Accepted edges carry `evidence.model` (`name`, `promptVersion`, `outputHash`), remain `candidate` (`ci_static: 0.60` / model-assisted capped `< 0.60` until confirmed by runtime/owner), and hit `>= 0.80` precision against the golden graph (`_accuracy_floor("model-assisted")`).

### 5.2 Runtime & OpenLineage collectors (`WP-26, 27`, Milestone M2)

- **`WP-26` Access-history collector (`src/lineage/collectors/access_history/`)**:
  - Reuses and generalizes `code/observed_edges.py` SQLGlot column extraction: inspects `db_span` client spans first (which carry `service.name` and SQL statement), then falls back to `pg_stat_statements` for clients lacking spans.
  - **Strict attribution rule (D27)**: never attributes by shared DB login (`astronomy_user` is shared by `accounting` and `product-catalog`), instead attributing by `service.name` / table ownership / `application_name`, reporting shared logins as hygiene findings.
  - **Zero literals (`XC-1`)**: strips all SQL literals/bind parameters via SQLGlot AST normalization before building `exprHash`, ensuring 0 parameter values are ever stored in `envelope-v2` or raw archive.
  - Includes twin-compatible adapters (`AccessHistorySource`) for **Snowflake `ACCESS_HISTORY`** (`BASE_OBJECTS_ACCESSED`, `DIRECT_OBJECTS_ACCESSED`, `OBJECTS_MODIFIED`) and **Databricks `system.access.column_lineage` / `table_lineage`**, tested against local/fixture datasets.
  - Targets: `accounting` writes 3 tables & 17/17 golden columns; `product-catalog` reads 8 columns of `catalog.products`; 100% `analytics_dbt` attribution (`0` to `astronomy_user`); `0` parameter values stored.

- **`WP-27` OpenLineage collector (`src/lineage/collectors/openlineage/`)**:
  - Ingests and emits OpenLineage `RunEvent` payloads carrying `ColumnLineageDatasetFacet` (`inputFields`, `transformationType`, `transformationDescription`), mapping `class` (`DIRECT`/`INDIRECT`) and `subtype` (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`, `JOIN`, `FILTER`, `GROUP_BY`, `SORT`, `WINDOW`, `CONDITIONAL`) losslessly (`XC-4`).
  - Tested on Feast 0.65 and `dbt-ol` OpenLineage fixtures under `fixtures/openlineage/` (100% round-trip equality after normalization).

---

## 6. Wave 3 detailed design (`WP-30..34`: incremental, impact & contract gate)

- **`WP-30` Change detectors and unit invalidation (`src/lineage/invalidate/`)**:
  - Tracks per-unit keys `(unit_urn, contentHash, inputSchemaHash, extractorVersion)`. Unchanged units are skipped (`IN-1`, 0 unnecessary extractor calls on `C1` replay).
  - Maintains reverse input-schema dependencies so a DDL or protobuf descriptor change on an upstream dataset (e.g., column added to `accounting.shipping`) invalidates every downstream unit reading it, triggering re-extraction of `stg_shipping` (`SELECT *`) and exposing the new edge within `<= 15m` p95 (`IN-10`).

- **`WP-31` PR overlay and impact query service (`src/lineage/services/impact/`)**:
  - Routes `stage == "proposed"` `UNIT_SNAPSHOT_COMPLETE` / `EVIDENCE` events exclusively to isolated PR namespaces (`overlay:<repo>:<pr>`) and overlay archive directories, guaranteeing **0% mutation of the production graph hash** (`IN-7`).
  - Serves `/impact` (OpenAPI 3.1 `ImpactReport`) both for live PR overlays (`repository` + `pr`) and pre-PR hypothetical queries (`change=removed|renamed|retyped|nullability_changed|logic_changed`, `IA-9`).
  - Separates `DIRECT` value impact (`impact: "value"`) from `INDIRECT` row-set impact (`impact: "row_set"`, `IA-4`), enriches every `Ref` with `owner`, `tier`, `personal` (`catalog.py`), and `EdgeSummary` (`state`, `confidence`). On `C1`, lists `accounting.shipping#zip_code`, `shipping`, `frontend`, and `load-generator`.

- **`WP-32` Change classifier (`src/lineage/services/classify/`)**:
  - Compares old and new AST/descriptor snapshots per element to emit `ElementChange` (`kind` in `{added, removed, renamed, retyped, nullability_changed, logic_changed, row_set_changed}`; `class` in `{breaking, potentially_breaking, non_breaking, unknown}`).
  - Honors `exprHash` invariance (`C8` formatting-only SQL diff → `non_breaking`), field-number semantics (`C1` `int32→string` → `retyped`/`breaking`; `C2` package rename → `potentially_breaking`/build-breaking, wire-compatible; `C13` new field number → `added`/`non_breaking`), and opaque units (`C9` Ruby email → `unknown`, treated as potentially breaking).
  - Targets: 100% accuracy on `C1..C7`, `C8`, `C9`, and `>= 0.85` holdout bar (reported as visible-only until WP-02 holdout runs).

- **`WP-33` PR bot in warn mode with feedback (`src/lineage/services/pr_bot/`)**:
  - Formats and posts PR impact comments via a `PRCommentProvider` protocol (`GitHubPRAdapter` + local `GitHubPRTwin` storing PR comments, check-runs, and webhook events).
  - Renders per-row `"this is wrong"` dispute triggers (`IA-7`); receiving a dispute drops the edge to `disputed` (`candidate` confidence) in `merge.py`/`graph.py` and opens an item in the `reconcile.py` owner queue.
  - **Fail-open (`IA-6`)**: when the lineage platform returns `503` or times out, posts `"lineage check unavailable"`, emits an operational alert, and exits `0`.
  - Targets: `<= 5m` p95 in twin (`IA-1`), `>= 80%` consumer recall on `change-replay.json` (`IA-8`), 100% pass on fail-open and dispute scenarios.

- **`WP-34` Contract gate in block mode (`src/lineage/services/gate/`)**:
  - Parses ODCS v3.0.2 contracts (`orders.contract.yaml`, `accounting.contract.yaml`) and evaluates `IA-5` policy from `parameters.yaml`: blocks **only** when `tier == 1` AND downstream readers are `confirmed` or `verified` AND `kind in {removed, renamed, retyped}` WITHOUT a contract version bump or reader-owner sign-off (`C1` blocks; `C13` new field passes; `C8` formatting passes).
  - Enforces all **5 must-not-flow rules** from `golden-graph.json` across both `active` and `latent` (`condition`-gated) edges, plus collector redaction rules (`otelcol-config.yml`):
    1. `api://otel-demo/checkout/PlaceOrder/request#credit_card.*` → `kafka://otel-demo/orders`
    2. `api://otel-demo/checkout/PlaceOrder/request#credit_card.*` → `postgres://astronomy-db/astronomy_db.accounting.*`
    3. `api://otel-demo/checkout/PlaceOrder/request#email` → `kafka://otel-demo/orders`
    4. `api://otel-demo/checkout/PlaceOrder/request#credit_card.credit_card_cvv` → `otel://otel-demo/otel-collector/traces`
    5. `api://otel-demo/checkout/PlaceOrder/request#email` → `otel://otel-demo/otel-collector/traces#user.email`
  - Reports latent card/PII paths (`C7`) before `emitRawPii` is switched on (`S-XC-07`, `S-XC-08`) and emits `QUALITY_ASSERTION` events for contract breaches to `WP-40`. Also implements fail-open when platform is unreachable (`IA-6`).

---

## 7. Wave 4 detailed design (`WP-39..44`: check runner, timeline, RCA & remediation)

- **`WP-39` Check runner (`src/lineage/checks/`)**:
  - Productizes `code/run_checks.py` to evaluate `fixtures/otel-demo-3.1.0/checks.yaml` (7 checks: `orders-rate`, `fraud-detection-lag`, `accounting-order-rate`, `checkout-errors`, `product-catalog-latency`, `checkout-latency`, `accounting-lag`) on a `1m` tick over a `2m` window against a `10m` trailing baseline.
  - Preserves all D38 fixes: adaptive window widening until `min_events: 20` on rate checks, zero-initialized missing error counters (no spurious `no_data` on `checkout-errors`), never tuning thresholds per incident, and recording undetected incidents (`I5` `cartFailure`, `I10` `loadGeneratorFloodHomepage`) as explicit coverage gaps.
  - Emits schema-valid `QUALITY_ASSERTION` events; targets `0` baseline false alarms and `>= 90%` visible incident detection within `<= 3m`.

- **`WP-40` DQ and contract assertion ingestion (`src/lineage/assertions/`)**:
  - Consumes `QUALITY_ASSERTION` events from `WP-39` and `WP-34`, attaching pass/fail/no_data history to target nodes/elements.
  - Assertions referencing an as-yet-unknown node URN are persisted in an **unknown-node pending queue** (never dropped) and automatically attached once the node is registered.

- **`WP-41` Change-event timeline (`src/lineage/timeline/`)**:
  - Ingests `CHANGE_EVENT` records (`flag_change`, `deploy`, `service_stop`, `service_start`, `merge`, `schema_change`, `config_change`) and extracts `LOCK TABLE ... ACCESS EXCLUSIVE` statements from database client spans as `CHANGE_EVENT` entries (`I3`, D38).
  - Joins flag changes to services through `CONFIGURES` edges (`WP-23`), including services that emit no `flagd` span (`checkout`, `product-catalog`, `email`, D29).
  - Supports exact `[window_from, window_to]` time-window queries across all 20 flag edges and service stop/start events.

- **`WP-42` RCA ranker (`src/lineage/services/rca/`)**:
  - Implements `UpstreamResult` (`openapi.yaml`): walks the bitemporal graph (`WP-13`) over `[window_from, window_to]` (`<= 60m` before first failure, `IR-2`), including edges that closed mid-window (`C4` scenario `S-IR-01`) and ignoring post-incident edits (`S-IR-02`).
  - Finds `first_failing` (`IR-3`: furthest upstream failing node whose own inputs pass or lack checks).
  - Computes the exact deterministic 4-term `IR-4` score from `factory/parameters.yaml:48-55`:
    `0.50 * lineage + 0.25 * time + 0.15 * direction + 0.10 * failing_calls`
    with tie-break `[later change first, then change id]`, surfacing every term, evidence path, and opaque gaps (`BL-4`, `IR-4`).
  - Explicitly reports caller-traffic caveat when a cause may originate from callers (`load-generator`, `I10`, D38).
  - Targets: `>= 70%` 1st-rank and `>= 90%` top-3 (`IR-5` visible corpus; `80%` visible achieved in run 2), `<= 2m` p95 attachment (`IR-1`).

- **`WP-43` Remediation planner and circuit breaker (`src/lineage/services/remediate/`)**:
  - Splits downstream blast radius into `affected` vs `not_yet_affected` using scheduled job definitions (`jobs.yml`) and run events after `failure_time` (`runs-incident-I1.json`: `orders_mart` ran at `14:30` after `14:26:56` → affected; `finance_dashboard_refresh` last ran prior day → not yet affected).
  - Generates a topological remediation plan annotated with node type, action, and owning team (`I1` and `C1` plan snapshots).
  - Circuit breaker pauses opted-in jobs (`orders_mart` paused, `finance_dashboard_refresh` untouched) when an upstream tier-1 element fails, and **refuses 100% of resume calls without an explicit human actor** (`IR-8`).

- **`WP-44` MTTD and MTTR recorder (`src/lineage/services/mttx/`)**:
  - Records 4 immutable timestamps per incident: `bad_data_landed_at` (exact `CHANGE_EVENT.at` injection time, never estimated), `alert_fired_at`, `cause_identified_at`, and `remediation_completed_at`.
  - Produces a deterministic MTTD/MTTR comparison report pairing every replayed incident with its no-lineage baseline (`IR-9`).

---

## 8. Wave 5 detailed design (`WP-50..53`: projections, API/tools, IaC & ops)

- **`WP-50` Catalog projections (`src/lineage/projections/`)**:
  - Idempotently consumes `lineage.changes` (`v1` & `v2`), deduplicating by stable content-hash key (per `docs/11` at-least-once delivery semantics).
  - Projects `confirmed` and `verified` element edges to **Snowflake Horizon** and **Databricks Unity Catalog** OpenLineage adapters (`CatalogProjectionAdapter`), preserving `class` and `subtype` (`WP-27`) and never overwriting the authoritative graph of record (`0` lost confirmed/verified edges).

- **`WP-51` Read API and agent tool server (`src/lineage/services/api/`)**:
  - Implements an ASGI/FastAPI-compatible HTTP server strictly conforming to `factory/specs/query-api/interfaces/openapi.yaml` 3.1 (`GET /impact`, `GET /upstream`, `GET /diff`, `GET /explain`) plus an MCP/JSON-RPC agent tool server wrapping the same four operations (`IA-9`).
  - Enforces JWT `sso` bearer auth and RBAC (`XC-5`): elements tagged `personal: true` (e.g., `shipping_address.*`, `street_address`, `city`, `zip_code`) are redacted/denied for unauthorized roles and shown to authorized roles.
  - Resolves `/explain` edge histories directly to immutable archive `rawRef` entries (`XC-2`, 100% traceability) and emits RFC 7807 `Problem` (`application/problem+json`) on `400`/`404`/`503`.

- **`WP-52` Terraform modules and service roles (`infra/`)**:
  - Authors Terraform HCL modules under `infra/modules/` (`neptune`, `msk`, `aurora`, `archive_s3_iceberg`, `eks_irsa`, `kms`, `bedrock_egress`, `producer_onboarding`) plus `infra/envs/platform/` and `infra/envs/producer/` compositions matching `docs/02-architecture-and-deployment.md`.
  - Enforces: KMS CMK encryption on every data store (`Neptune`, `MSK`, `Aurora`, `S3`), strict least-privilege IAM roles per service (no wildcard `*` resources/actions where scoped ARNs apply), and **zero production credentials** in CI/agent roles (`XC-6`).
  - Includes deterministic HCL/IAM static policy verifier (`tests/test_wave5_infra_policy.py` + `terraform validate` / `terraform fmt -check` run in containerized Terraform) targeting **0 policy findings**, plus a human plan-diff approval ledger template under `infra/approvals/`.

- **`WP-53` Dashboards, alarms, and runbooks (`ops/`)**:
  - Defines platform SLO dashboards, alarm definitions (`freshness_p95 <= 15m`, `pr_report_p95 <= 5m`, `rca_p95 <= 2m`, broker unreachable, graph store unreachable, extractor mass-close/bad-release rate), and step-by-step runbooks under `ops/dashboards/`, `ops/alarms/`, and `ops/runbooks/`.
  - Pairs every alarm with an executable fault-injection scenario test (`evidence broker down`, `graph store down`, `bad extractor release`): alarm triggers within `<= 5m`, runbook steps restore service, and **0 producers or merges are blocked** (`XC-3`, `IA-6`).

---

## 9. Twin and external service adapter matrix

All external dependencies use clean protocol abstractions in `src/lineage/` backed by offline-capable local/twin implementations so CI and unit/E2E tests run with zero production credentials (`constitution.md` rule 6).

| External system | Protocol / abstraction | Local / twin implementation | Security / contract control verified |
| --- | --- | --- | --- |
| **Amazon Bedrock** (`WP-29`) | `ModelEndpoint.complete(prompt, metadata)` | `LocalBedrockTwin` (deterministic local responder) + `BedrockAdapter` (boto3/AWS optional) | Egress allow-list (`XC-6`), only source/schemas sent, `model`/`promptVersion`/`outputHash` recorded, schema verifier rejects hallucinated fields. |
| **Snowflake (`ACCESS_HISTORY` & Horizon)** (`WP-26`, `WP-50`) | `AccessHistorySource` & `CatalogProjectionAdapter` | `SnowflakeAccessHistoryTwin` (JSON/SQLite query fixture) & `HorizonOpenLineageTwin` | SQLGlot literal stripping (`0` literals, `XC-1`), table/session attribution, OpenLineage `ColumnLineageDatasetFacet` `class`/`subtype` preservation. |
| **Databricks (System Tables & Unity Catalog)** (`WP-26`, `WP-50`) | `AccessHistorySource` & `CatalogProjectionAdapter` | `DatabricksLineageTwin` & `UnityCatalogOpenLineageTwin` | Same `XC-1` and `XC-4` invariants; idempotent projection deduplication by content hash. |
| **BI Tool** (`WP-28`) | `BIMetadataAdapter` | `DbtExposureAdapter` (reads `exposures.yml` for `finance_orders_dashboard`) | Dataset-level `opaque` fallback when field-level metadata is unavailable; ready for Slice 2 BI plugin. |
| **GitHub PR API & Webhooks** (`WP-33`) | `PRCommentProvider` & webhook handler | `GitHubPRTwin` (in-memory/SQLite PR comment & `"this is wrong"` reaction server) | `<= 5m` p95 posting (`IA-1`), fail-open `"lineage check unavailable"` (`IA-6`), `"this is wrong"` dispute → `disputed` + `reconcile.py` queue (`IA-7`). |
| **AWS Neptune / MSK / Aurora / S3** (`WP-52`, twin) | Bolt / Kafka / SQL / object archive | `twin/compose.yaml` (`Neo4j 5.26.19`, `Kafka 3.9.1`, `Postgres 17.6`, local Parquet/snapshot archive) | Loopback-only ports (`17687`, `19092`, `15432`), read-only worker rootfs, Terraform least-privilege + KMS (`WP-52`), alarms & runbooks (`WP-53`). |

**External public repositories (`D1`, `D2`):**
- `open-telemetry/opentelemetry-demo` @ `3.1.0` (`dedc0178918e260823323b8d95005a8cb924b007`)
- `satyazm/Fraud-Detection-using-MLOps` @ `d1692f9`
- `dbt-labs/jaffle-shop`

When network is available, these are cloned read-only into an untracked scratch/cache path (outside tracked repo paths and outside `/tmp` unless explicitly configured by `twin/start.py --demo`) for extractor and twin verification; when offline, deterministic pinned unit fixtures extracted from those exact commits are used and any live-repo gap is logged in `factory/runs/`.

---

## 10. Verification matrix, hard zeros, and blocked external inputs

### 10.1 Dual-environment verification strategy

| Environment | Scope verified | Canonical commands |
| --- | --- | --- |
| **macOS `.venv` (Python 3.12.12)** | Spec pack, oracle hashes, editable packaging, Wave 1 core semantics, Wave 2–5 unit/property/contract/API/policy/opaque-box E2E tests | `.venv/bin/python code/spec_pack.py --check`<br>`.venv/bin/python scripts/check_oracle.py`<br>`.venv/bin/python code/observed_edges.py --selftest`<br>`.venv/bin/python code/element_lineage_demo.py --check`<br>`.venv/bin/pytest -q tests/test_packaging.py`<br>`.venv/bin/pytest -q tests/test_ci.py -k "test_wrapper_runs_same_cli_and_normalized_manifest"`<br>`.venv/bin/pytest -q -m 'not integration and not neptune' --ignore=tests/test_collector_bridge.py --ignore=tests/test_ci.py` |
| **Linux / Docker containers** | Linux-only seccomp BPF & `/proc/self/fd` plugin isolation (`tests/test_ci.py`), `RLIMIT_AS` collector bridge (`tests/test_collector_bridge.py`), `twin/compose.yaml` integration (`Kafka`, `Neo4j`, `Postgres`, worker), and containerized `terraform validate` / `fmt -check` (`WP-52`) | `docker run --rm -v "$PWD:/repo" -w /repo python:3.12-slim ...` (running `tests/test_ci.py` and `tests/test_collector_bridge.py`)<br>`docker compose -p lineage-twin -f twin/compose.yaml up -d --wait`<br>Containerized `hashicorp/terraform` `fmt -check` & `validate` on `infra/` |

*Host capacity caveat (`docs/12`, `twin/README.md`):* The 32 GiB Docker-`vfs` host limit blocks the full 26-container demo profile (`twin/start.py` guards on `< 50 GiB` free). Platform services (`Kafka`, `Neo4j`, `Postgres`, worker, collector) and Linux isolation tests run cleanly in Docker.

### 10.2 WP-by-WP verification matrix

| WP | `must_hold` / `done_when` & Thresholds | Visible Scenarios | Target Test Suites | Hard Zeros / Invariants |
| --- | --- | --- | --- | --- |
| `WP-20` | SQLGlot only; `SELECT *` expansion; `>=0.90/0.90` on `golden-dbt.json` (30/5); 100% metamorphic; `jaffle-shop >=0.90` | `S-BL-05`, `S-IN-04`, `S-IA-04` | `tests/test_wave2_extractors_dbt.py`, `lineage_ci.conformance` | No weight in `evidence`; deterministic 3x runs; `BL-5` 5 indirect edges |
| `WP-21` | Field-number identity; 100% golden `api://` & `kafka://` fields; `C1` retyped, `C2` pkg rename; event `<=1m` | `S-BL-03`, `S-IA-01`, `S-IA-02` | `tests/test_wave2_extractors_protobuf.py`, `lineage_ci.conformance` | `>=0.95/0.95` floor (`deterministic_hops`) |
| `WP-22` | PyFlink + `registry.py`; opaque fallback (never guessed); `>=0.90/0.90` | `S-BL-04`, `S-BC-06` | `tests/test_wave2_extractors_stream.py`, `lineage_ci.conformance` | `opaque` on unparsed transforms |
| `WP-23` | Go checkout `>=0.90/0.90` (18 edges); Kotlin; 5 `emitRawPii` latent edges; Ruby `UNPARSED_LANGUAGE` | `S-BL-01`, `S-BL-04`, `S-XC-07`, `S-XC-08` | `tests/test_wave2_extractors_service_fields.py`, `lineage_ci.conformance` | **0** `credit_card.*` → `orders` edges |
| `WP-24` | C# EF Core `snake_case`; `>=0.95/0.95` on 17 accounting edges; 17/17 match `db_span` | `S-BL-02` | `tests/test_wave2_extractors_orm.py`, `lineage_ci.conformance` | `>=0.95/0.95` floor (`deterministic_hops`) |
| `WP-25` | Feast + MLflow; carries aggregation windows; `>=0.90/0.90` | `S-BL-06` | `tests/test_wave2_extractors_features.py`, `lineage_ci.conformance` | Aggregation window preserved |
| `WP-26` | `db_span` + `pg_stat_statements` (SQLGlot); 17 accounting cols, 8 `catalog.products` cols; 100% `analytics_dbt`; Snowflake & Databricks adapters | `S-XC-01` | `tests/test_wave2_collectors_access_history.py` | **0** parameter/literal values (`XC-1`); **0** shared-login attribution |
| `WP-27` | OpenLineage `ColumnLineageDatasetFacet` round-trip 100% equal (`class` & `subtype`) | `S-XC-04` | `tests/test_wave2_collectors_openlineage.py` | Lossless `class`/`subtype` round-trip |
| `WP-28` | `exposures.yml` `finance_orders_dashboard` → `fct_order_value` (1/1); dataset opaque fallback | `S-BL-04` | `tests/test_wave2_extractors_bi.py`, `lineage_ci.conformance` | Field-level explicitly blocked on Slice 2 BI tool |
| `WP-29` | Verifier rejects 100% nonexistent fields; `>=0.80` precision; `model`/`promptVersion`/`outputHash`; egress allow-list | `S-BL-04`, `S-XC-06` | `tests/test_wave2_extractors_model_assisted.py`, `lineage_ci.conformance` | `candidate`-only unless confirmed; egress allow-list holds |
| `WP-30` | Hash-unchanged units skipped; `C1` exact extractor count; DDL → `stg_shipping` `SELECT *` fanout; `<=15m` p95 | `S-IN-01`, `S-IN-04`, `S-IN-11` | `tests/test_wave3_invalidate.py` | 0 unnecessary re-extractions |
| `WP-31` | Isolated PR overlay (prod hash unchanged 100%); `/impact` for PR & hypothetical `change=`; `C1` readers; OpenAPI 100% | `S-IN-08`, `S-IA-01`, `S-IA-10` | `tests/test_wave3_impact.py` | Direct value vs indirect row-set separated |
| `WP-32` | AST/descriptor diff; 100% on `C1..C7`, `C8` (`non_breaking`), `C9` (`unknown`) | `S-IA-01..06` | `tests/test_wave3_classify.py` | `>=0.85` holdout bar (`visible only` without holdout) |
| `WP-33` | PR warn bot + GitHub twin; `<=5m` p95; `"this is wrong"` → `disputed`; `>=80%` replay consumer recall; fail-open | `S-IA-07`, `S-IA-08`, `S-IA-09` | `tests/test_wave3_pr_bot.py` | **0** blocked merges on platform outage (`IA-6`) |
| `WP-34` | ODCS contracts (`orders`, `accounting`); `C1` blocks, `C13` & `C8` pass; 5/5 must-not-flow rules across active + latent (`C7`) | `S-IA-01`, `S-XC-07`, `S-XC-08` | `tests/test_wave3_gate.py` | **0** must-not-flow violations (active + latent); fail-open on outage |
| `WP-39` | `checks.yaml` 1m tick, 2m window, `min_events: 20`; 0 baseline false alarms; `>=90%` visible detection `<=3m` | `S-IR-10..19` | `tests/test_wave4_checks.py` | Valid `QUALITY_ASSERTION`; no threshold tuning per case |
| `WP-40` | Attaches `QUALITY_ASSERTION` (`WP-39` + `WP-34`) to nodes/elements; unknown nodes queued | `S-IR-10..19` | `tests/test_wave4_assertions.py` | **0** dropped unknown-node assertions |
| `WP-41` | `CHANGE_EVENT` timeline (20 flags via `CONFIGURES`, deploys, stops/starts, `LOCK TABLE ... ACCESS EXCLUSIVE`); 100% window accuracy | `S-IR-10..19`, `S-IN-12` | `tests/test_wave4_timeline.py` | Flag joins without `flagd` spans |
| `WP-42` | Bitemporal window walk (`IR-2` incl. closed edges); `IR-3` first failing callee; `IR-4` 4-term score; caller caveat (`I10`); `<=2m` p95 | `S-IR-01..04`, `S-IR-10..19` | `tests/test_wave4_rca.py` | `>=70%` 1st / `>=90%` top-3 (`visible only` without holdout) |
| `WP-43` | Blast-radius split (`runs-incident-I1.json`); topological plan (`I1`, `C1`); circuit breaker (`orders_mart` paused, `finance_dashboard_refresh` untouched) | `S-IR-05..07` | `tests/test_wave4_remediate.py` | **100%** non-human resume calls refused (`IR-8`) |
| `WP-44` | 4 timestamps (`bad_data_landed_at` from `CHANGE_EVENT.at`); baseline no-lineage comparison for 100% incidents | `S-IR-08` | `tests/test_wave4_mttx.py` | Landing time never estimated |
| `WP-50` | Idempotent `lineage.changes` v1/v2 consumer; Horizon & Unity Catalog OpenLineage adapters | `S-XC-04` | `tests/test_wave5_projections.py` | **0** lost confirmed/verified edges |
| `WP-51` | OpenAPI 3.1 HTTP server + MCP/tool server; JWT `sso` RBAC (`XC-5` personal masking); `/explain` `rawRef` 100% (`XC-2`) | `S-IA-10`, `S-XC-02`, `S-XC-05` | `tests/test_wave5_api.py` | 100% OpenAPI 3.1 + RBAC pass |
| `WP-52` | Terraform modules (`infra/`): KMS on every store, least-privilege IAM, no agent prod creds | `S-XC-06` | `tests/test_wave5_infra.py` + `terraform validate` | **0** policy findings; approval template present |
| `WP-53` | Dashboards, alarms, runbooks (`ops/`); fault drills (broker down, graph down, bad extractor) `<=5m` alarm + recovery | `S-XC-03`, `S-IA-08` | `tests/test_wave5_ops.py` | **0** blocked producers/merges in fault scenarios |
| `E2E` | Opaque-box 4-tier E2E suite + Tier 5 adversarial + `spec_pack` + `check_oracle` + `factory/runs/` | All visible scenarios | `tests/e2e/test_tier{1..5}_*.py` | All 3 G4 hard zeros hold end-to-end |

### 10.3 Blocked external and holdout inputs register

These inputs remain unavailable on this branch and must **never** be fabricated, waived silently, or reconstructed:

| Blocked item | Affected WPs / Requirements | Status & required disclosure |
| --- | --- | --- |
| **Private holdout corpora** (`WP-02`) | `WP-32`, `WP-33`, `WP-42`, `IA-8`, `IR-5`, G4 release gate | Held outside repo per `factory/oracle/holdout/README.md`. All evaluation and run records must state `"visible only"` and withhold `IA-8`/`IR-5` holdout claims until an independent holdout run executes. |
| **G3-signed complement golden graph** (`fixtures/complement/golden.json`) | `WP-22`, `WP-25` | `planned:` in `work-packages.yaml` and explicitly un-signed in `factory/gates/G3-2026-11-28.md`. Candidate fixtures live under unprotected `fixtures/complement/` and are flagged pending G3 sign-off. |
| **Human-labeled `jaffle-shop` sample** (`WP-02`) | `WP-20` | `WP-20` tests `dbt-labs/jaffle-shop` against deterministic candidate fixtures while disclosing that the WP-02 human-labeled sample is not in `fixtures/`. |
| **Slice 2 BI tool & API fixtures** | `WP-28` | Field-level BI extraction (`>=0.90/0.90` on recorded API fixtures) stays explicitly `"blocked until Slice 2 names a BI tool"`; Slice 1 tests `exposures.yml` and opaque fallback. |
| **Full 26-container demo cold starts & historical 96/650 MiB captures** | `WP-03` timings, `IN-10`/`IA-1` reference-load scale | Original raw OTLP captures are not committed (`docs/12`); current 32 GiB Docker-`vfs` host cannot run the 26-container demo profile (`twin/start.py` guard). Platform twin and synthetic replay tests run in Docker; full-demo timings remain open for an overlay/larger host. |
