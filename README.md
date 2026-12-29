# Lineage collection: plan, architecture and starter kit

## Wave 0 and Wave 1 implementation candidate

The local implementation is on the current branch under `src/lineage/`, with
executable tests under `tests/`. It uses **Neo4j Community in Docker**, as requested
for this build. AWS Neptune compatibility is outside the current acceptance scope.

Install Python 3.12 dependencies and run the local checks:

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.lock
.venv/bin/pip install --no-deps -e .
.venv/bin/python code/spec_pack.py --check
.venv/bin/python scripts/check_oracle.py
.venv/bin/python -m pytest -m 'not integration'
```

Built wheels bundle the versioned public schemas and fixture inputs; a normal
installed CLI works without a source checkout. `LINEAGE_REPO_ROOT` can select an
explicit versioned specification checkout. Holdout cases and run records are
never bundled.

Start the local database, broker and queue store with
`python3 twin/start.py platform`; see [twin instructions](twin/README.md) for the
pinned demo checkout and full profile. The [CI runner](lineage-ci/README.md) reads
exact Git commits, and the [evaluator](evaluation/README.md) reports missing
evidence as blocked. [Runtime ingestion](docs/11-local-implementation.md) connects
Kafka, the immutable Parquet archive, Neo4j and the changes outbox.
The optional `python -m lineage.collector` bridge forwards bounded, append-only
raw exports and committed fault events using read-only inputs and persistent
metadata progress. Its Docker setup and limits are in the same runtime guide;
the follow-up evidence is in `factory/runs/wave-0-1-runtime-bridge/`.

This is a **candidate, not an approved completion of both waves**. The private
holdout, original historical captures, full-demo cold-start/load checks, and
required human gates remain outstanding. The user approved all four contract
directions; their exact interface amendments are prepared for human merge in
[draft PR #8](https://github.com/Kart-rc/lineage-collection-plan/pull/8).
The current candidate implements durable static completion, expression changes,
normalized manifest parity and companion plugin fixtures. The implementation
guide records validation and operating limits. Oracle files and thresholds remain
unchanged; this does not represent a merged G1 amendment or G2/G4 approval.

The [implementation review guide](docs/12-wave-0-1-review.md) maps the component
commits, measured checks and remaining acceptance requirements for G2 review.

End-to-end lineage across microservices, streaming, analytics and ML features and models. The approach is top down. Gateway and mesh logs come first, then catalog and component overlay, then static code and runtime edges, proven on one vertical slice before widening. The graph is stored for impact analysis and used with data contracts and data quality checks for prevention, root-cause analysis and remediation.

Every example follows one illustrative card-payments slice:

`payments-svc → auth.events.v1 → txn-enrichment → auth.enrich.v1 → raw.card_auth → fct_card_auth → mcc_decline_7d → fraud-score-v12 → fraud-svc`

Service names, volumes, PR numbers and timings are examples, not measurements.

## What is here

| Path | What it is |
| --- | --- |
| [docs/01-implementation-plan.md](docs/01-implementation-plan.md) | The phased plan, phases 0 to 6 over about 18 weeks for the first slice. Covers the value and exit gate of each phase and the why behind each one. |
| [docs/02-architecture-and-deployment.md](docs/02-architecture-and-deployment.md) | Components, the four process flows and the AWS deployment. |
| [docs/03-collection-and-build-guide.md](docs/03-collection-and-build-guide.md) | How each collector sources its data and what it emits. Shows how five collectors merge into one graph (one envelope, one key), then a seven-step build with code skeletons. |
| [docs/04-research-appendix.md](docs/04-research-appendix.md) | Options, trade-offs and how leading tech companies approach lineage. |
| [docs/05-vendor-assessment-element-level-lineage.md](docs/05-vendor-assessment-element-level-lineage.md) | How lineage vendors get to element (column and field) level and where each stops, judged against four objectives: baseline lineage, incremental lineage when the source changes, impact analysis during code changes, and faster detection and resolution. Covers scanner suites, query-log catalogs and observability products, platform catalogs, CI tools and open source, with evidence grades. |
| [docs/06-element-lineage-factory-spec.md](docs/06-element-lineage-factory-spec.md) | Build spec for element-level lineage on the slice, delivered with an AI factory: requirements with IDs, the element model and envelope v2, the incremental engine, PR impact and RCA design, then the factory itself (oracle, stations, gates, 40 work packages, autonomy ladder, controls and metrics). |
| [docs/adr/ADR-002-own-the-lineage-graph-of-record.md](docs/adr/ADR-002-own-the-lineage-graph-of-record.md) | ADR on build vs buy: own the thin lineage core, adopt the rest; the graph store is Neptune. Accepted at gate G1 on 28 November 2026. |
| [site/index.html](site/index.html) | **Start here.** A zoomable map of the reference shop. It opens on four business domains and goes down to business apps, services and the nine stages that read one service's lineage from code, each with its input and expected output. Search jumps to any service, table or field; solid lines were seen running and dotted lines were found in code only; three questions highlight a route, and one of them shows what four kinds of field change would break. Domains and business apps are an illustrative grouping. |
| [site/lineage-in-five-parts.html](site/lineage-in-five-parts.html) | A plain introduction for newcomers: one picture of the system, then the five parts (service map, trace a path, field-level lineage, incremental updates, impact analysis), each with the question it answers, a worked example from the reference slice and links to go deeper. Ends with what to read next by role, every page and a short glossary. |
| [site/lineage-readiness-brief.html](site/lineage-readiness-brief.html) | Readiness brief for leaders and engineers, with one switch between the two views. It gives the answer and the reasons, then lets you click through the real order flow in five scenarios (one field, a breaking change, the card-data guardrail, a flag that changes lineage, an incident). It shows the live run minute by minute, the 25 inputs a build needs and where each stands, the assumptions with how each gets tested, the six waves, and the three asks. |
| [site/lineage-onboarding-guide.html](site/lineage-onboarding-guide.html) | Interactive companion to doc 10. A self-check (tracing, message spans, database visibility, schemas, languages, CI, owners, criticality) returns the level to aim for, the coverage to expect hop by hop, and the first steps. It opens on the reference order flow as an example. Below it: the seven steps, switchable between covered and certified, each with the wave that makes it available; the entry points and signals, each marked by wave; the service levels with a switch that shows which hold after each wave (none today); three copyable starter files; limits and the FAQ. |
| [site/lineage-plan-walkthrough.html](site/lineage-plan-walkthrough.html) | Interactive walkthrough of the plan. Pick a phase on the timeline and one map of the slice fills in: which edges are known, how sure the graph is of each, what is downstream of any node, and what happens to PR #482 at that phase. Below it, an evidence calculator for one edge and the edge lifecycle. |
| [site/lineage-starter-kit.html](site/lineage-starter-kit.html) | Interactive starter kit with two tabs. **The 30-day plan** has the prep list, a 22-working-day checklist, the first collector walkthrough, a simulator and the gate. **Assumptions, risks and readiness** covers inflows and outflows, the cost of acting vs not acting, the assumptions, a 5 whys, 13 rated risks and the day-1 checklist. |
| [site/lineage-components.html](site/lineage-components.html) | Interactive diagram of the 26 collection components in six layers. Each component shows its input and output, and five traces follow one event end to end. |
| [site/element-lineage-blueprint.html](site/element-lineage-blueprint.html) | Interactive explainer for docs 05 and 06 with five views. **Market** shows when each vendor family first sees a change and rates 28 products. **Fit to the slice** shows who sees fields on each of the eight hops. **What to build** traces the four flows on PR #482. **AI factory** shows the stations, gates and work packages. **Decide** holds the assumptions, alternatives and open decisions. |
| [research_notes/](research_notes/) | Working notes behind doc 05, one file per research thread, each finding tagged by how it was sourced. Two `source_verification` notes hold the verbatim quotes from the pass that re-read 50 claims at the vendors' own sites. |
| [docs/07-reference-slice-otel-demo.md](docs/07-reference-slice-otel-demo.md) | The real system the build is tested against: the OpenTelemetry Demo's order flow at release 3.1.0, from web request through checkout and Kafka into Postgres. Golden graph, six real schema changes and four injectable failures, each tied to the demo's code. |
| [docs/08-build-decisions.md](docs/08-build-decisions.md) | Every build decision, made on 27 November 2026: 25 on evidence from the reference slice and its first capture run, and 7 by the platform lead (graph store Neptune, the twin under Docker, autonomy level 2 then 3, Bedrock, approvers, cost tracking, Snowflake and Databricks). Four change the plan: service edges from traces, Kafka hops joined on the topic, a separate lineage platform in the twin, and edges that exist only while a feature flag is on. |
| [docs/09-component-build-sheet.md](docs/09-component-build-sheet.md) | Each of the breakdown's components on the reference slice: what it reads, what it produces, its work package and its test. 25 ready, 2 deferred to wave 5. |
| [docs/10-onboarding-an-application-flow.md](docs/10-onboarding-an-application-flow.md) | Onboarding guide for application teams. It covers the entry points (what a team provides, what the platform collects, where the lineage is used), the two levels (covered and certified), seven steps from intake to steady state with a done-when for each, the service levels with the wave and work package that bring each (none is live today), what the platform does not do, and when each part arrives. |
| [docs/11-local-implementation.md](docs/11-local-implementation.md) | Local Wave 0 and Wave 1 operating guide covering the Docker Neo4j/Kafka/Postgres twin, immutable archive recovery, `lineage.collector`, and validation boundaries. |
| [docs/12-wave-0-1-review.md](docs/12-wave-0-1-review.md) | Wave 0/1 candidate review guide mapping commits, measured checks (367 tests), and open acceptance items for G2 review. |
| [docs/13-waves-2-5-implementation-plan.md](docs/13-waves-2-5-implementation-plan.md) | Implementation plan for Waves 2–5 (`WP-20`–`WP-29`, `WP-30`–`WP-34`, `WP-39`–`WP-44`, `WP-50`–`WP-53`): target `src/lineage/` / `infra/` / `ops/` layout, plugin and interface contracts, twin/external adapters, verification matrix, hard-zero invariants, and blocked external inputs. |
| [factory/](factory/README.md) | The spec pack agents build from, approved at gate G1 on 28 November 2026 (`factory/gates/`): the constitution and the parameters (every threshold, the root-cause score and the holdout rates); the 43 requirements, re-targeted to the reference slice; the evidence, change, query and build-collection interfaces as JSON Schema and OpenAPI; measurable done-when for all 40 work packages, including the build-time collection runner; visible Given/When/Then scenarios; and the holdout custody rules. Amendment 2 sets the rules and numbers for the release gate G4; amendment 3 makes static evidence complete per-unit snapshots; amendment 4 defines the PR gate modes and makes must-not-flow rules block in every mode. |
| [fixtures/otel-demo-3.1.0/](fixtures/otel-demo-3.1.0/) | The oracle for the reference slice: golden graph (23 service edges, 36 field edges, 8 flag-gated field edges, 20 flag edges), change replay, incident scenarios, owners and tiers, contracts, checks, the resolver's alias table, the capture add-on with a sandbox override, the thin dbt model with its golden edges, and the summaries of both capture runs. |
| [code/reference_slice.py](code/reference_slice.py) | Holds the golden graph with a citation for every edge, checks each citation against a checkout of the demo, and writes the fixtures. |
| [code/spec_pack.py](code/spec_pack.py) | Checks the spec pack: every requirement served and traced, every done-when measurable, dependencies acyclic, fixtures present, and every golden edge and run event valid against the interfaces. `--write` renders the work package and requirement pages. |
| [code/observed_edges.py](code/observed_edges.py) | Builds service, topic and database edges (down to columns, with SQLGlot) from a capture of the running demo, resolves every name through the alias table, and scores the result against the golden graph. `--selftest` runs without a capture. |
| [code/run_checks.py](code/run_checks.py) | Evaluates the twin's checks over a capture, window by window, and at the first failure narrows the change events through the graph to rank likely causes. `--replay` scores a whole incident corpus: checks fired, minutes to detect, and the rank of the true cause under the D35 score. |
| [code/element_lineage_demo.py](code/element_lineage_demo.py) | One-file reference for doc 06. Runs baseline, change impact, incremental refresh and incident root-cause on toy versions of the slice's repositories, using SQLGlot, and asserts the results. Needs `pip install sqlglot`; run `python3 code/element_lineage_demo.py --check`. |
| [code/first_edges.py](code/first_edges.py) | Pure-Python script that builds CALLS edges from mesh access logs and scores them against a hand-checked golden graph. Run `python3 code/first_edges.py` to see the sample output. |

## Opening the pages

Start with [site/index.html](site/index.html), the lineage map, then read [site/lineage-in-five-parts.html](site/lineage-in-five-parts.html) for the plain-language introduction. Every other page links back to the map. The facts on the map live in `site/assets/atlas-data.js`, and `tests/test_site_atlas.py` checks them against the golden graph and the 27 November run.

The eight HTML files under `site/` need no build step. They load Google Fonts, and the map, the five-part introduction and the onboarding guide also load files in `site/assets/`. Open any of them directly in a browser. To host them, turn on GitHub Pages for this repo with `/site` as the folder; nothing in this repo deploys them yet. Checklist ticks are saved in your browser only.

## Note on the markdown docs

The docs were exported from an editable document that also holds interactive visuals: a roadmap, a change simulator, per-phase diagrams, a component explorer and a merge visual. Markdown can't carry them. Each one appears as an `[embedded content: …]` line marking where it sits.

## Conventions used throughout

- **URNs:** `svc://prod/<name>`, `kafka://msk-prod/<topic>#field`, `warehouse://prod/<schema.table>#col`, `feast://fraud/<feature>`, `mlreg://fraud-score/12`
- **Edge types:** CALLS, PRODUCES and CONSUMES, READS and WRITES, DERIVES, FEEDS, SERVES, OWNS
- **Evidence weights:**
  - access_history and openlineage: 0.95
  - gateway_log and otel_span: 0.90
  - ci_static: 0.60
  - declared: 0.50
  - iam: 0.20
- **Confidence:** noisy-OR, `1 − ∏(1 − w)`.
- **Edge states:**
  - candidate: below 0.6
  - probable: 0.6 to 0.9
  - confirmed: 0.9 or above, with at least one runtime source
  - verified: owner confirmed
  - dormant: 30 days with no runtime evidence
  - retired
