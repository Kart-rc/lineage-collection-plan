/* Pure, deterministic, zero-DOM onboarding logic & verified repo catalog (UMD).
   Works in browsers via <script defer> (including file://) and in Node via require(). */
(function (root, factory) {
  if (typeof module === "object" && module.exports) {
    module.exports = factory();
  } else {
    root.LineageOnboardingCore = factory();
  }
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  const SCHEMA_CONSTRAINTS = Object.freeze({
    schemaId: "https://lineage.internal/schemas/lineage-repo.schema.json",
    version: 1,
    requiredKeys: Object.freeze(["version", "repository", "environment", "owner"]),
    anyOfSectionKeys: Object.freeze(["services", "schemas", "projects"]),
    topLevelKeys: Object.freeze([
      "version",
      "repository",
      "environment",
      "owner",
      "services",
      "schemas",
      "projects",
      "exclude",
      "build",
    ]),
    serviceKeys: Object.freeze(["name", "path", "language", "extractors", "owner"]),
    schemaKeys: Object.freeze(["kind", "path", "artifact"]),
    projectKeys: Object.freeze(["kind", "path", "target", "artifact"]),
    buildKeys: Object.freeze(["reuse_artifacts", "max_minutes"]),
    patterns: Object.freeze({
      repository: "^[A-Za-z0-9._-]+$",
      environment: "^[a-z0-9-]+$",
      owner: "^team-[a-z0-9-]+$",
      serviceName: "^[a-z0-9-]+$",
    }),
    languages: Object.freeze([
      "go",
      "csharp",
      "java",
      "kotlin",
      "python",
      "typescript",
      "javascript",
      "ruby",
      "rust",
      "php",
      "cpp",
      "elixir",
      "other",
    ]),
    schemaKinds: Object.freeze(["protobuf", "avro", "json-schema", "openapi", "sql-ddl"]),
    projectKinds: Object.freeze(["dbt", "pyflink", "flink-sql", "feast", "mlflow", "spark"]),
    extractorNames: Object.freeze([
      "protobuf",
      "avro",
      "go-assembly",
      "kotlin-fields",
      "ef-core-orm",
      "dbt-sql",
      "pyflink",
      "feast",
      "mlflow",
      "bi-exposure",
      "model-assisted",
    ]),
    buildDefaults: Object.freeze({
      reuse_artifacts: true,
      max_minutes: 5,
    }),
  });

  const CONFORMANCE_CHECKS = Object.freeze([
    "golden",
    "determinism",
    "metamorphic",
    "opaque",
    "schema",
    "budget",
    "isolation",
  ]);

  const EXTRACTOR_CATALOG = Object.freeze([
    {
      name: "bi-exposure",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-28",
      version: "0.1.0",
      target: "lineage.extractors.bi:extractor",
      conformanceTarget: "lineage.extractors.bi:conformance_fixture",
      technologies: ["bi", "dbt"],
      floorPrecision: 0.9,
      floorRecall: 0.9,
      deadlineSeconds: 5.0,
      badge: "registered",
      notes: "Slice 1 dbt exposures.yml + BIMetadataAdapter ABC + dataset-level opaque fallback; field-level BI extraction awaits Slice 2 BI tool selection.",
    },
    {
      name: "dbt-sql",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-20",
      version: "0.1.0",
      target: "lineage.extractors.dbt_sql:extractor",
      conformanceTarget: "lineage.extractors.dbt_sql:conformance_fixture",
      technologies: ["dbt", "sql"],
      floorPrecision: 0.9,
      floorRecall: 0.9,
      deadlineSeconds: 5.0,
      badge: "registered",
      notes: "SQLGlot-only SQL/dbt extractor with SELECT * expansion, normalized exprHash, DIRECT and dataset-level INDIRECT edges.",
    },
    {
      name: "ef-core-orm",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-24",
      version: "0.1.0",
      target: "lineage.extractors.orm:extractor",
      conformanceTarget: "lineage.extractors.orm:conformance_fixture",
      technologies: ["csharp", "ef-core"],
      floorPrecision: 0.95,
      floorRecall: 0.95,
      deadlineSeconds: 2.0,
      badge: "registered",
      notes: "C# Entity Framework Core snake_case table/column mapper with deterministic_hops 0.95/0.95 floor.",
    },
    {
      name: "feast",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-25",
      version: "0.1.0",
      target: "lineage.extractors.features.feast:feast_extractor",
      conformanceTarget: "lineage.extractors.features.feast:feast_conformance_fixture",
      technologies: ["feast", "python"],
      floorPrecision: 0.9,
      floorRecall: 0.9,
      deadlineSeconds: 2.0,
      badge: "registered",
      notes: "Feast FeatureView and Entity lineage with rolling/TTL aggregation window metadata.",
    },
    {
      name: "go-assembly",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-23",
      version: "0.1.0",
      target: "lineage.extractors.service_fields:go_extractor",
      conformanceTarget: "lineage.extractors.service_fields:go_conformance_fixture",
      technologies: ["go"],
      floorPrecision: 0.9,
      floorRecall: 0.9,
      deadlineSeconds: 2.0,
      badge: "registered",
      notes: "Go producer/consumer field scanner, CONFIGURES flag edges, condition-gated latent paths, and must-not-flow safety.",
    },
    {
      name: "kotlin-fields",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-23",
      version: "0.1.0",
      target: "lineage.extractors.service_fields:kotlin_extractor",
      conformanceTarget: "lineage.extractors.service_fields:kotlin_conformance_fixture",
      technologies: ["kotlin"],
      floorPrecision: 0.9,
      floorRecall: 0.9,
      deadlineSeconds: 2.0,
      badge: "registered",
      notes: "Kotlin service producer/consumer field extractor.",
    },
    {
      name: "mlflow",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-25",
      version: "0.1.0",
      target: "lineage.extractors.features.mlflow:mlflow_extractor",
      conformanceTarget: "lineage.extractors.features.mlflow:mlflow_conformance_fixture",
      technologies: ["mlflow", "python"],
      floorPrecision: 0.9,
      floorRecall: 0.9,
      deadlineSeconds: 2.0,
      badge: "registered",
      notes: "MLflow training signature and feature consumption extractor.",
    },
    {
      name: "model-assisted",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-29",
      version: "0.1.0",
      target: "lineage.extractors.model_assisted:extractor",
      conformanceTarget: "lineage.extractors.model_assisted:conformance_fixture",
      technologies: ["llm", "opaque", "ruby"],
      floorPrecision: 0.8,
      floorRecall: 0.0,
      deadlineSeconds: 2.0,
      badge: "registered",
      notes: "BedrockAdapter + LocalBedrockTwin with XC-6 egress allow-list and schema verifier; emits candidate (0.50) declared edges with evidence.model.",
    },
    {
      name: "protobuf",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-21",
      version: "0.1.0",
      target: "lineage.extractors.protobuf:extractor",
      conformanceTarget: "lineage.extractors.protobuf:conformance_fixture",
      technologies: ["protobuf"],
      floorPrecision: 0.95,
      floorRecall: 0.95,
      deadlineSeconds: 5.0,
      badge: "registered",
      notes: "Field-number canonical identity, api:// and kafka:// nodes, descriptor diff (descriptor-diffs.json on PRs), 0.95/0.95 floor.",
    },
    {
      name: "pyflink",
      status: "registered",
      inSchemaEnum: true,
      registered: true,
      wp: "WP-22",
      version: "0.1.0",
      target: "lineage.extractors.stream.pyflink:extractor",
      conformanceTarget: "lineage.extractors.stream.pyflink:conformance_fixture",
      technologies: ["pyflink", "python"],
      floorPrecision: 0.9,
      floorRecall: 0.9,
      deadlineSeconds: 2.0,
      badge: "registered",
      notes: "PyFlink stream job extractor with opaque fallback on unparsed transforms.",
    },
    {
      name: "avro",
      status: "schema-reserved",
      inSchemaEnum: true,
      registered: false,
      wp: "Slice 2",
      version: "reserved",
      target: null,
      conformanceTarget: null,
      technologies: ["avro"],
      floorPrecision: null,
      floorRecall: null,
      deadlineSeconds: null,
      badge: "schema-reserved / Slice 2 (not yet registered in pyproject.toml)",
      notes: "Present in lineage-repo.schema.json ($defs/extractorName and schemas[].kind), not yet registered in pyproject.toml.",
    },
    {
      name: "stub",
      status: "cli-stub",
      inSchemaEnum: false,
      registered: false,
      wp: "WP-18",
      version: "0.1.0",
      target: "lineage.plugins:StubExtractor",
      conformanceTarget: null,
      technologies: ["fixture-only"],
      floorPrecision: null,
      floorRecall: null,
      deadlineSeconds: 5.0,
      badge: "--stub CLI-only",
      notes: "Built-in fixture-only StubExtractor enabled solely via lineage-ci scan --stub.",
    },
  ]);

  const EXCLUDED_EXTRACTORS = Object.freeze([
    {
      name: "js-service-fields",
      reason: "Explicitly excluded from pyproject.toml registration (verified in tests/test_wave2_extractors_integration.py); JS/TS services emit UNPARSED_LANGUAGE opaque edges plus runtime OTel spans.",
    },
  ]);

  const VERIFIED_EVIDENCE = Object.freeze({
    registeredExtractorsCount: 10,
    schemaEnumExtractorsCount: 11,
    specPackSummary: {
      errors: 0,
      requirements: 43,
      workPackages: 40,
      visibleScenarios: 66,
      goldenNodes: 56,
      onboardingValidFixtures: 2,
      onboardingInvalidFixtures: 5,
    },
    oracleHashesMatched: "8/8 G3-pinned SHA-256 hashes match",
    infraPolicyFindings: 0,
    macosWave235Pytest: "236 passed, 5 skipped (4 Linux seccomp isolation, 1 terraform CLI not installed)",
    macosCiWrapperTest: "1 passed (test_wrapper_runs_same_cli_and_normalized_manifest)",
    caveats: Object.freeze([
      "Accuracy/replay bars IA-8 and IR-5 are visible/twin only until external WP-02 holdout corpora are supplied.",
      "Linux seccomp BPF plugin isolation (src/lineage/plugins.py) passes in Linux/Docker; on macOS, isolated() fails closed with outcome: unavailable.",
      "terraform CLI is not installed in the local macOS sandbox; Terraform syntax/least-privilege policy invariants are verified by infra/policy_check.py (0 findings).",
      "lineage-ci impact in src/lineage/ci.py remains a Wave 1 stub; the Wave 3 PR bot CLI runs via python -m lineage.services.pr_bot.",
    ]),
  });

  const WAVE_LEDGER = Object.freeze([
    {
      id: "w0-1",
      wave: "Wave 0–1",
      title: "Onboarding Schema, Runner & GitHub Action",
      wps: ["WP-18", "XC-7", "XC-8"],
      modules: [
        "src/lineage/ci.py",
        "src/lineage/plugins.py",
        "lineage-ci/action.yml",
        "lineage-ci/action.sh",
        "factory/specs/build-collection/interfaces/lineage-repo.schema.json",
        "factory/specs/build-collection/interfaces/unit-manifest.schema.json",
      ],
      summary:
        "Validates .lineage.yaml fail-open (exit 0 with exact field diagnostics), runs immutable git-blob RepoView extraction inside a Linux seccomp BPF + fork sandbox, stages/publishes UNIT_SNAPSHOT_COMPLETE manifests, and wraps CLI args via composite GitHub Action.",
      verifiedNote:
        "spec_pack.py --check reports 2 valid + 5 invalid onboarding fixtures checked; test_wrapper_runs_same_cli_and_normalized_manifest passes on macOS; full seccomp scan suite runs in Linux/Docker.",
      example: {
        intro: "A repo called payments-api with one Go service (src/checkout) and one schema (proto/orders.proto). The outputs below come from a real run.",
        steps: [
          "Validate: a .lineage.yaml without an owner prints \"owner: add this required field\" and still exits 0, so lineage config can never fail a build.",
          "Read the commit, not the checkout: files come straight from git for the exact commit SHA. An uncommitted edit to orders.proto was ignored; its hash stayed the same.",
          "Sandbox: each extractor runs in a forked child behind a Linux seccomp filter. Opening a socket or starting a process gave PermissionError, and a hang was killed at its deadline.",
          "Complete snapshots: for each unit (src/checkout, proto/orders.proto) the runner stores the edges, then publishes UNIT_SNAPSHOT_COMPLETE. Only then may the graph remove edges that disappeared, so a crashed run never deletes lineage.",
          "PR isolation: a PR scan is routed as stage proposed, pr 7, and never touches the main graph. In a PR that changed only main.go, src/checkout was re-read and orders.proto was marked unchanged.",
          "GitHub Action: action.sh runs the same lineage-ci scan command and always exits 0. Run directly and through the Action, scan-content.json was byte-identical.",
        ],
      },
    },
    {
      id: "w2",
      wave: "Wave 2",
      title: "10 Extractors, 7-Check Conformance & Runtime Collectors",
      wps: ["WP-20", "WP-21", "WP-22", "WP-23", "WP-24", "WP-25", "WP-26", "WP-27", "WP-28", "WP-29"],
      modules: [
        "pyproject.toml",
        "src/lineage/extractors/{dbt_sql,protobuf,stream,service_fields,orm,features,bi,model_assisted}/",
        "src/lineage/collectors/access_history/",
        "src/lineage/collectors/openlineage/",
      ],
      summary:
        "Registers 10 extractor & conformance pairs (plus avro reserved in schema enum for Slice 2 and --stub for fixtures). Adds Postgres/Snowflake/Databricks zero-literal access-history collectors (XC-1) and lossless OpenLineage ColumnLineageDatasetFacet round-trip (XC-4).",
      verifiedNote:
        "Wave 2 extractor & collector tests pass on macOS (4 Linux seccomp tests skipped on macOS); js-service-fields explicitly remains unregistered.",
      example: {
        intro: "The reference order flow: checkout publishes the order to the Kafka topic orders, and accounting writes it to Postgres.",
        steps: [
          "protobuf turns demo.proto into field nodes keyed by field number, so a rename (same number, new name) is told apart from a removal.",
          "go-assembly reads checkout's Go code: the shopper's address.zip_code is copied into the orders topic as shipping_address.zip_code.",
          "ef-core-orm reads accounting's C# Entity Framework mapping: the order lands in accounting.order, orderitem and shipping.",
          "At runtime, column-level collection keeps names only: accounting's 17 written columns were confirmed in the twin, with 0 values stored (XC-1).",
          "Gaps are stated, not hidden: the Ruby email service gets model-assisted candidate edges at 0.50 that never confirm on their own, and JavaScript or TypeScript services get opaque UNPARSED_LANGUAGE edges plus runtime spans.",
        ],
      },
    },
    {
      id: "w3",
      wave: "Wave 3",
      title: "Incremental Invalidation, PR Overlay, Classifier, PR Bot & ODCS Gate",
      wps: ["WP-30", "WP-31", "WP-32", "WP-33", "WP-34"],
      modules: [
        "src/lineage/invalidate/{planner,schema_index}.py",
        "src/lineage/services/impact/{service,overlay}.py",
        "src/lineage/services/classify/{rules,proto_sql}.py",
        "src/lineage/services/pr_bot/{bot,dispute,formatter,twin}.py",
        "src/lineage/services/gate/{contracts,must_not_flow}.py",
      ],
      summary:
        "Isolates proposed PR scans into overlays/<repo>/<pr>/<commit>/ without touching candidate-merged.json, caches unchanged units, diffs proto descriptors/SQL ASTs (C1–C13), posts fail-open PR comments with \"this is wrong\" dispute handling, and enforces tier-1 ODCS v3.0.2 + 5 must-not-flow rules.",
      verifiedNote:
        "Wave 3 tests pass on macOS; note lineage-ci impact stays Wave 1 stub while Wave 3 PR bot runs via python -m lineage.services.pr_bot.",
      example: {
        intro: "Change C1: a PR edits pb/demo.proto so that Address.zip_code goes from int32 to string.",
        steps: [
          "Invalidation (WP-30): the demo.proto unit and every unit that lists it as an input are re-read; the rest are reused. Today the service extractors list every schema as an input, so in a monorepo one .proto edit re-reads every service.",
          "Overlay and /impact (WP-31): the PR's lineage sits under overlays/<repo>/<pr>/<commit>/. /impact lists 4 readers: the accounting.shipping.zip_code column, shipping, frontend and load-generator, each with owner, tier and confidence.",
          "Classifier (WP-32): int32 to string is retyped and breaking. A package rename (C2) is potentially breaking; whitespace-only SQL (C8) is non-breaking because its expression hash is unchanged.",
          "Gate (WP-34): a tier 1 field with confirmed readers and no version bump or sign-off. Observe records it, warn reports it, block fails the check. An active must-not-flow violation blocks in every mode.",
          "PR bot (WP-33): the comment separates value impact from row-set impact. \"This is wrong\" drops that edge to candidate (0.50) and routes it to the owner of what it writes to. Comments go to a GitHub stand-in in tests, not github.com yet.",
        ],
      },
    },
    {
      id: "w5",
      wave: "Wave 5",
      title: "Producer Onboarding Terraform & Metadata-Only OTel Collector",
      wps: ["WP-52", "WP-53"],
      modules: [
        "infra/modules/producer_onboarding/{main,variables,outputs}.tf",
        "infra/modules/producer_onboarding/templates/otelcol-metadata-only.yaml.tftpl",
        "infra/envs/producer/",
        "infra/policy_check.py",
      ],
      summary:
        "Provisions scoped CloudWatch-to-Firehose IAM role, OIDC/IRSA openlineage_producer role (WriteData only on lineage.evidence, lineage.ol.raw, lineage.unit-snapshots; explicit Deny on neptune-db/rds-db/s3/secretsmanager/bedrock/ReadData), and PII-redacting async droppable OTel collector config.",
      verifiedNote:
        "python3 infra/policy_check.py infra/ reports 0 findings; Wave 5 infra/ops tests pass on macOS (terraform CLI validation skipped when terraform binary absent).",
      example: {
        intro: "The demo app's dev producer, infra/envs/producer/otel-demo.tfvars (its account IDs are placeholders).",
        steps: [
          "Gateway logs: subscription filters on /aws/eks/otel-demo-dev/frontend-proxy and /aws/apigateway/otel-demo-dev send access logs to the platform's Firehose stream. The role may write only to that one stream.",
          "Producer role: assumed through the cluster's OIDC by one service account, system:serviceaccount:otel-demo:openlineage-producer, with no static keys. It may write only lineage.evidence, lineage.ol.raw and lineage.unit-snapshots, and is denied Kafka reads, lineage.changes, Neptune, RDS, OpenSearch, the evidence lake, Secrets Manager and Bedrock.",
          "Collector: deletes card numbers, CVV, email, SQL parameter values, request bodies, query strings, auth headers and cookies before export, and keeps service names, span structure and SQL text.",
          "Never slows the app: export is asynchronous with a 2-second timeout and gives up after 10 seconds, so data is dropped if the platform is down (XC-3).",
          "Checks: policy_check.py reports 0 findings. Not yet proven: nothing has been applied to a real AWS account, and terraform validate has not been run.",
        ],
      },
    },
  ]);

  const ONBOARDING_STEPS = Object.freeze([
    {
      n: 0,
      title: "Intake",
      who: "Team & platform",
      certOnly: false,
      you: "Name the application flow, repositories, services, data stores, owners, and criticality tier.",
      platform: "Checks existing OTel/warehouse signals and maps each technology against the 10 registered extractors.",
      get: "A hop-by-hop coverage list: deterministic field lineage, runtime-only edges, or stated gap (e.g. UNPARSED_LANGUAGE).",
      done: "Coverage list agreed with the flow lead and self-check completed.",
      effort: "~1 hour (using the Step 0 self-check below).",
      avail: "Live across Waves 1–5.",
    },
    {
      n: 1,
      title: "Quick map",
      who: "Platform",
      certOnly: false,
      you: "Point the platform at your staging environment with service.name and topic attributes enabled.",
      platform: "Attaches metadata-only OTel capture (infra/modules/producer_onboarding) and scores observed runtime spans.",
      get: "Initial map of services, Kafka topics, and tables/columns written.",
      done: "Every service and store appears on the map or on the stated-gap list.",
      effort: "~1 day by platform team.",
      avail: "Live (code/observed_edges.py + producer_onboarding module).",
    },
    {
      n: 2,
      title: "Onboard repo",
      who: "Application team",
      certOnly: false,
      you: "Open one PR adding .lineage.yaml and the lineage-ci CLI / GitHub Action step.",
      platform: "Validates config fail-open, scans immutable git commits in isolated workers, and publishes unit-manifest.json.",
      get: "Default-branch baseline <= 1h (XC-7) and incremental PR overlay scans <= 5m p95 (IA-1) without mutating merged state.",
      done: "unit-manifest.json lists a unit for every configured service, schema, and project.",
      effort: "One small PR per repository; invalid .lineage.yaml never fails CI.",
      avail: "Live (Wave 1 WP-18 + Wave 3 WP-30/31).",
    },
    {
      n: 3,
      title: "Owners, contracts, checks",
      who: "Application team",
      certOnly: false,
      you: "Register owners and tiers in catalog.yaml, ODCS v3.0.2 contracts for tier 1 data, and checks.yaml thresholds.",
      platform: "Routes owner review queues, checks must-not-flow rules, and evaluates tier-1 compatibility breaks.",
      get: "PR impact reports (Value vs Row-Set Impact), fail-open ODCS contract checks, and check-triggered RCA.",
      done: "Every node has an owner/tier; every tier 1 dataset has a contract and check.",
      effort: "One line per node + pre-incident thresholds.",
      avail: "Live (Wave 1 catalog, Wave 3 WP-33/34, Wave 4 WP-39).",
    },
    {
      n: 4,
      title: "Reconcile",
      who: "Owners",
      certOnly: false,
      you: "Confirm or dispute edges in the owner queue or click \"this is wrong (<edge_key>)\" on a PR report.",
      platform: "Moves confirmed edges toward verified, or drops disputed edges to candidate (0.50) in the disagreeing queue.",
      get: "High-confidence graph separating code-probable, runtime-confirmed, and owner-verified paths.",
      done: "Initial queue cleared and every tier 1 path is confirmed or verified.",
      effort: "Minutes per edge; shrinks as runtime spans accumulate.",
      avail: "Live (Wave 1 WP-16 + Wave 3 WP-33 dispute).",
    },
    {
      n: 5,
      title: "Certify (G3)",
      who: "Owners & platform",
      certOnly: true,
      you: "Author cited golden graph with platform and sign at Gate G3; support change/incident corpora.",
      platform: "Scores against golden graph (BL-6 >= 90% P/R, 95% for protobuf/ef-core-orm) and reports accuracy weekly; separately tracks warn-period precision for the PR gate.",
      get: "Measured accuracy, and a tier-1 ODCS PR gate that may switch to block once the warn period shows >= 95% precision (IA-5).",
      done: "G3 signed, change and incident corpora written, and the first weekly report shows >= 90% precision and recall. Switching the gate to block is a separate step: it needs >= 95% warn-period precision (IA-5).",
      effort: "~2 hours per owner in week 1.",
      avail: "Optional for Covered flows; required for Certified tier-1 flows.",
    },
    {
      n: 6,
      title: "Steady state",
      who: "Platform",
      certOnly: false,
      you: "Keep .lineage.yaml, owners, and checks current as services evolve.",
      platform: "Invalidates only changed unit hashes and upstream schema dependents (WP-30), marks 30-day inactive edges dormant, preserves bitemporal history, and computes MTTD/MTTR.",
      get: "Freshness <= 15m p95 (IN-10), historical /upstream & /diff & /explain queries, and ranked incident causes <= 2m p95 (IR-1).",
      done: "Ongoing automated operation.",
      effort: "Zero extra work per normal PR.",
      avail: "Live across Waves 1–5.",
    },
  ]);

  const CHECKLIST_ITEMS = Object.freeze([
    {
      id: "chk-01",
      text: "Flow named with repositories, services, data stores, owners, and criticality tier",
      why: "Without a scope list nobody can tell \"done\" from \"half done\", and a missing repository looks like a gap in the graph, not a missing onboarding.",
      example: "Order flow: the opentelemetry-demo repo and the dbt repo, the orders topic and the accounting tables, owned by team-payments and team-finance-data, tier 1 because money moves.",
    },
    {
      id: "chk-02",
      text: "Step 0 self-check completed and coverage / stated-gap list reviewed",
      why: "Agree up front what will and won't be covered, so an incident doesn't reveal it.",
      example: "Go and C# services get field-level lineage from code; the Ruby email service is a stated gap, seen at runtime only.",
    },
    {
      id: "chk-03",
      text: "Quick map from stage OTel capture reviewed against expected services and topics",
      why: "A cheap reality check that needs no code change in your repositories.",
      example: "In the demo the quick map found every expected link, plus one nobody had listed: frontend calls currency.",
    },
    {
      id: "chk-04",
      text: ".lineage.yaml validated (exit 0) and lineage-ci step merged on default branch",
      why: "This makes a repository \"onboarded\": every PR and merge is scanned from then on. The step always exits 0, so read the printed message, not the exit code.",
      example: "A file without an owner prints \"owner: add this required field\" and the build still passes.",
    },
    {
      id: "chk-05",
      text: "Service names emitted in OTel service.name exactly match .lineage.yaml services[].name",
      why: "The name is the join key between code evidence and runtime evidence.",
      example: "If the file says checkout and the traces say checkout-service, you get two nodes and neither confirms the other.",
    },
    {
      id: "chk-06",
      text: "Warehouse query history access granted or DB client span statements enabled (XC-1 zero literals)",
      why: "That is how the platform learns which columns are read and written, while storing metadata only.",
      example: "Send VALUES ($1, $2), never real values like '94105'. In the demo, all 17 accounting columns were confirmed this way.",
    },
    {
      id: "chk-07",
      text: "Every service and dataset has an owner (^team-[a-z0-9-]+$) and tier in catalog.yaml",
      why: "The owner gets the questions and alerts. The tier decides how strict the gate is: only tier 1 breaks can ever block a PR.",
      example: "checkout: tier 1, owner team-payments.",
    },
    {
      id: "chk-08",
      text: "Every tier 1 dataset has an ODCS contract and pre-incident check in checks.yaml",
      why: "The contract says what readers rely on; the check says how you notice trouble. Set thresholds before any incident and never tune them afterwards.",
      example: "Contract: shipping_tracking_id is a required string. Check: alert if orders per minute fall below half of normal.",
    },
    {
      id: "chk-09",
      text: "First owner reconciliation queue cleared (tier 1 edges confirmed or verified)",
      why: "Until tier 1 edges are confirmed, impact reports and root-cause analysis rest on guesses.",
      example: "\"Code says checkout writes shipping_cost.units to orders, but runtime hasn't seen it yet. Is that right?\"",
    },
    {
      id: "chk-10",
      text: "Certified flows only: golden graph signed at G3, change and incident corpora written, and first weekly report at >= 90% precision and recall",
      why: "It measures accuracy instead of assuming it, for flows that move money, personal data or regulatory reports. Separately, the tier 1 PR gate may switch from warn to block only once the warn period shows >= 95% precision (IA-5).",
      example: "The order flow's signed golden graph has 23 service links and 36 field links, each cited to a line of code.",
    },
  ]);

  const PRESETS = Object.freeze({
    "opentelemetry-demo": {
      label: "Reference: opentelemetry-demo (14 services, 2 schemas)",
      config: {
        version: 1,
        repository: "opentelemetry-demo",
        environment: "otel-demo",
        owner: "team-platform",
        services: [
          { name: "checkout", path: "src/checkout", language: "go", extractors: ["go-assembly"] },
          { name: "product-catalog", path: "src/product-catalog", language: "go", extractors: ["go-assembly"] },
          { name: "accounting", path: "src/accounting", language: "csharp", extractors: ["ef-core-orm"] },
          { name: "cart", path: "src/cart", language: "csharp", extractors: [] },
          { name: "fraud-detection", path: "src/fraud-detection", language: "kotlin", extractors: ["kotlin-fields"] },
          { name: "payment", path: "src/payment", language: "javascript", extractors: [] },
          { name: "frontend", path: "src/frontend", language: "typescript", extractors: [] },
          { name: "shipping", path: "src/shipping", language: "rust", extractors: [] },
          { name: "currency", path: "src/currency", language: "cpp", extractors: [] },
          { name: "email", path: "src/email", language: "ruby", extractors: ["model-assisted"] },
          { name: "quote", path: "src/quote", language: "php", extractors: [] },
          { name: "recommendation", path: "src/recommendation", language: "python", extractors: [] },
          { name: "ad", path: "src/ad", language: "java", extractors: [] },
          { name: "load-generator", path: "src/load-generator", language: "python", extractors: [] },
        ],
        schemas: [
          { kind: "protobuf", path: "pb/demo.proto" },
          { kind: "sql-ddl", path: "src/postgresql/init.sql" },
        ],
        projects: [],
        exclude: ["test/**", "**/*_test.go", "src/*/tests/**"],
        build: { reuse_artifacts: true, max_minutes: 5 },
      },
    },
    "otel-orders-dbt": {
      label: "Reference: otel-orders-dbt (dbt project)",
      config: {
        version: 1,
        repository: "lineage-collection-plan",
        environment: "otel-demo",
        owner: "team-finance-data",
        services: [],
        schemas: [],
        projects: [
          {
            kind: "dbt",
            path: "fixtures/otel-demo-3.1.0/dbt",
            target: "twin",
            artifact: "fixtures/otel-demo-3.1.0/dbt/target/manifest.json",
          },
        ],
        exclude: [],
        build: { reuse_artifacts: true, max_minutes: 5 },
      },
    },
    "payments-minimal": {
      label: "Starter: payments-api (Go + Protobuf)",
      config: {
        version: 1,
        repository: "payments-api",
        environment: "prod",
        owner: "team-payments",
        services: [{ name: "checkout", path: "src/checkout", language: "go", extractors: ["go-assembly"] }],
        schemas: [{ kind: "protobuf", path: "proto/orders.proto" }],
        projects: [],
        exclude: ["test/**"],
        build: { reuse_artifacts: true, max_minutes: 5 },
      },
    },
    "invalid-missing-owner": {
      label: "Invalid demo: missing owner",
      config: {
        version: 1,
        repository: "opentelemetry-demo",
        environment: "otel-demo",
        services: [{ name: "checkout", path: "src/checkout" }],
        schemas: [],
        projects: [],
        exclude: [],
        build: { reuse_artifacts: true, max_minutes: 5 },
      },
    },
    "invalid-over-budget": {
      label: "Invalid demo: over budget (max_minutes: 12)",
      config: {
        version: 1,
        repository: "opentelemetry-demo",
        environment: "otel-demo",
        owner: "team-platform",
        services: [{ name: "checkout", path: "src/checkout" }],
        schemas: [],
        projects: [],
        exclude: [],
        build: { reuse_artifacts: true, max_minutes: 12 },
      },
    },
    "invalid-unknown-extractor": {
      label: "Invalid demo: unknown extractor (go-magic)",
      config: {
        version: 1,
        repository: "opentelemetry-demo",
        environment: "otel-demo",
        owner: "team-platform",
        services: [{ name: "checkout", path: "src/checkout", extractors: ["go-magic"] }],
        schemas: [],
        projects: [],
        exclude: [],
        build: { reuse_artifacts: true, max_minutes: 5 },
      },
    },
  });

  const CLI_COMMANDS = Object.freeze([
    {
      id: "cmd-validate",
      title: "1. Validate .lineage.yaml (valid & fail-open invalid)",
      command:
        ".venv/bin/lineage-ci validate --config fixtures/otel-demo-3.1.0/onboarding/opentelemetry-demo.lineage.yaml\n" +
        ".venv/bin/lineage-ci validate --config fixtures/otel-demo-3.1.0/onboarding/invalid/missing-owner.lineage.yaml",
      expectedOutput:
        "configuration valid\n" +
        "owner: add this required field\n" +
        "# Both commands exit 0 (fail-open XC-7)",
      note: "Exact output verified against src/lineage/ci.py:764-785.",
    },
    {
      id: "cmd-scan-merged",
      title: "2. Run merged default-branch scan & PR proposed overlay scan",
      command:
        "lineage-ci scan --stage merged --commit <MERGE_SHA> --config .lineage.yaml --out .lineage-out --state-dir .lineage-state --transport local\n" +
        "lineage-ci scan --stage proposed --commit <PR_SHA> --base <MERGE_SHA> --pr 133 --config .lineage.yaml --out .lineage-out-pr --state-dir .lineage-state --transport local",
      expectedOutput:
        '{"candidate": true, "errors": [], "outcome": "emitted", "published": true}\n' +
        "# Artifacts in --out: unit-manifest.json, scan-content.json, candidate-snapshots.json, completion-manifests.json, run-record.json, alerts.json\n" +
        "# Note: Linux seccomp BPF isolation (src/lineage/plugins.py) requires Linux/Docker.",
      note: "Proposed scans write overlays/<repo>/<pr>/<commit>/ without modifying candidate-merged.json.",
    },
    {
      id: "cmd-pr-bot",
      title: "3. Evaluate PR impact & ODCS gate (Wave 3 PR Bot vs Wave 1 CLI stub)",
      command:
        ".venv/bin/python -m lineage.services.pr_bot --pr 133 --repository opentelemetry-demo --mode warn --out .lineage-out-bot\n" +
        "# Note: `lineage-ci impact --pr 133` remains the Wave 1 stub in src/lineage/ci.py:774-779.",
      expectedOutput:
        '{"exit_code": 0, "status": "unavailable", "conclusion": "neutral", "merge_blocked": false, "message": "lineage check unavailable"}\n' +
        "# When --api-url is unreachable or omitted, PR bot fails open (IA-6) and writes comment.json + alerts.json.",
      note: "Set --mode block once IA-5 warn-period precision >= 0.95 is verified.",
    },
    {
      id: "cmd-terraform",
      title: "4. Verify Producer Onboarding Terraform & Least-Privilege Policy",
      command:
        ".venv/bin/python infra/policy_check.py infra/\n" +
        "terraform -chdir=infra/envs/producer init -backend=false && terraform -chdir=infra/envs/producer validate",
      expectedOutput:
        "Policy checks: 0 findings\n" +
        "# Outputs defined in infra/modules/producer_onboarding/outputs.tf:\n" +
        "# cw_to_firehose_role_arn, openlineage_producer_role_arn, otelcol_metadata_only_config",
      note: "If terraform CLI is not installed locally, infra/policy_check.py runs deterministic HCL security checks.",
    },
  ]);

  function isPlainObject(val) {
    return typeof val === "object" && val !== null && !Array.isArray(val);
  }

  function hasOwn(obj, key) {
    return Object.prototype.hasOwnProperty.call(obj, key) && obj[key] !== undefined;
  }

  function isCheckedRelativePath(value) {
    if (typeof value !== "string" || value.length === 0) {
      return false;
    }
    if (value.indexOf("\0") !== -1 || value.startsWith("/")) {
      return false;
    }
    const parts = value.split("/");
    for (let i = 0; i < parts.length; i += 1) {
      if (parts[i] === "..") {
        return false;
      }
    }
    return true;
  }

  function validateLineageConfig(config) {
    const errors = [];
    const addError = (field, validator, customMsg) => {
      const fixes = {
        required: "add this required field",
        pattern: "use the documented naming format",
        enum: "choose a value listed in lineage-repo.schema.json",
        const: "use version 1",
        maximum: "set this to 5 or less",
        exclusiveMinimum: "use a number greater than zero",
        anyOf: "add at least one section",
        type: "use the type required by lineage-repo.schema.json",
        additionalProperties: "remove unrecognized fields",
        uniqueItems: "remove duplicate entries",
        checked_path: "use a repository-relative path without '..'",
      };
      const text = customMsg || (field + ": " + (fixes[validator] || "follow lineage-repo.schema.json"));
      errors.push({ field: field, validator: validator, message: text });
    };

    if (!isPlainObject(config)) {
      addError("configuration", "type");
      return { valid: false, errors: errors, messages: errors.map((e) => e.message), unitCount: 0 };
    }

    // Check unknown top-level keys
    const allowedTop = new Set(SCHEMA_CONSTRAINTS.topLevelKeys);
    Object.keys(config).forEach((key) => {
      if (!allowedTop.has(key)) {
        addError(key, "additionalProperties", "configuration: remove unrecognized fields");
      }
    });

    // Required top-level keys (JSON Schema required checks property presence)
    SCHEMA_CONSTRAINTS.requiredKeys.forEach((req) => {
      if (!hasOwn(config, req)) {
        addError(req, "required");
      }
    });

    // anyOf: {"required": ["services"]}, {"required": ["schemas"]}, {"required": ["projects"]}
    const hasAnySection = SCHEMA_CONSTRAINTS.anyOfSectionKeys.some((key) => hasOwn(config, key));
    if (!hasAnySection) {
      addError("services, schemas or projects", "anyOf");
    }

    if (hasOwn(config, "version") && config.version !== 1) {
      addError("version", "const");
    }

    const repoRe = new RegExp(SCHEMA_CONSTRAINTS.patterns.repository);
    if (hasOwn(config, "repository")) {
      if (typeof config.repository !== "string") {
        addError("repository", "type");
      } else if (!repoRe.test(config.repository)) {
        addError("repository", "pattern");
      }
    }

    const envRe = new RegExp(SCHEMA_CONSTRAINTS.patterns.environment);
    if (hasOwn(config, "environment")) {
      if (typeof config.environment !== "string") {
        addError("environment", "type");
      } else if (!envRe.test(config.environment)) {
        addError("environment", "pattern");
      }
    }

    const ownerRe = new RegExp(SCHEMA_CONSTRAINTS.patterns.owner);
    if (hasOwn(config, "owner")) {
      if (typeof config.owner !== "string") {
        addError("owner", "type");
      } else if (!ownerRe.test(config.owner)) {
        addError("owner", "pattern");
      }
    }

    const svcNameRe = new RegExp(SCHEMA_CONSTRAINTS.patterns.serviceName);
    const langSet = new Set(SCHEMA_CONSTRAINTS.languages);
    const extSet = new Set(SCHEMA_CONSTRAINTS.extractorNames);
    const allowedSvcKeys = new Set(SCHEMA_CONSTRAINTS.serviceKeys);

    if (hasOwn(config, "services")) {
      if (!Array.isArray(config.services)) {
        addError("services", "type");
      } else {
        config.services.forEach((svc, idx) => {
          const prefix = "services[" + idx + "]";
          if (!isPlainObject(svc)) {
            addError(prefix, "type");
            return;
          }
          Object.keys(svc).forEach((k) => {
            if (!allowedSvcKeys.has(k)) {
              addError(prefix, "additionalProperties");
            }
          });
          if (!hasOwn(svc, "name")) {
            addError(prefix + ".name", "required");
          } else if (typeof svc.name !== "string") {
            addError(prefix + ".name", "type");
          } else if (!svcNameRe.test(svc.name)) {
            addError(prefix + ".name", "pattern");
          }
          if (!hasOwn(svc, "path")) {
            addError(prefix + ".path", "required");
          } else if (typeof svc.path !== "string") {
            addError(prefix + ".path", "type");
          } else if (svc.path.length < 1) {
            addError(prefix + ".path", "minLength");
          }
          if (hasOwn(svc, "language") && (typeof svc.language !== "string" || !langSet.has(svc.language))) {
            addError(prefix + ".language", "enum");
          }
          if (hasOwn(svc, "owner")) {
            if (typeof svc.owner !== "string") {
              addError(prefix + ".owner", "type");
            } else if (!ownerRe.test(svc.owner)) {
              addError(prefix + ".owner", "pattern");
            }
          }
          if (hasOwn(svc, "extractors")) {
            if (!Array.isArray(svc.extractors)) {
              addError(prefix + ".extractors", "type");
            } else {
              const seen = new Set();
              let dupAdded = false;
              svc.extractors.forEach((ext, j) => {
                if (typeof ext !== "string" || !extSet.has(ext)) {
                  addError(prefix + ".extractors[" + j + "]", "enum");
                }
                if (seen.has(ext) && !dupAdded) {
                  addError(prefix + ".extractors", "uniqueItems");
                  dupAdded = true;
                }
                seen.add(ext);
              });
            }
          }
        });
      }
    }

    const schemaKindSet = new Set(SCHEMA_CONSTRAINTS.schemaKinds);
    const allowedSchemaKeys = new Set(SCHEMA_CONSTRAINTS.schemaKeys);
    if (hasOwn(config, "schemas")) {
      if (!Array.isArray(config.schemas)) {
        addError("schemas", "type");
      } else {
        config.schemas.forEach((sc, idx) => {
          const prefix = "schemas[" + idx + "]";
          if (!isPlainObject(sc)) {
            addError(prefix, "type");
            return;
          }
          Object.keys(sc).forEach((k) => {
            if (!allowedSchemaKeys.has(k)) {
              addError(prefix, "additionalProperties");
            }
          });
          if (!hasOwn(sc, "kind")) {
            addError(prefix + ".kind", "required");
          } else if (typeof sc.kind !== "string" || !schemaKindSet.has(sc.kind)) {
            addError(prefix + ".kind", "enum");
          }
          if (!hasOwn(sc, "path")) {
            addError(prefix + ".path", "required");
          } else if (typeof sc.path !== "string") {
            addError(prefix + ".path", "type");
          } else if (sc.path.length < 1) {
            addError(prefix + ".path", "minLength");
          }
          if (hasOwn(sc, "artifact") && typeof sc.artifact !== "string") {
            addError(prefix + ".artifact", "type");
          }
        });
      }
    }

    const projectKindSet = new Set(SCHEMA_CONSTRAINTS.projectKinds);
    const allowedProjectKeys = new Set(SCHEMA_CONSTRAINTS.projectKeys);
    if (hasOwn(config, "projects")) {
      if (!Array.isArray(config.projects)) {
        addError("projects", "type");
      } else {
        config.projects.forEach((pr, idx) => {
          const prefix = "projects[" + idx + "]";
          if (!isPlainObject(pr)) {
            addError(prefix, "type");
            return;
          }
          Object.keys(pr).forEach((k) => {
            if (!allowedProjectKeys.has(k)) {
              addError(prefix, "additionalProperties");
            }
          });
          if (!hasOwn(pr, "kind")) {
            addError(prefix + ".kind", "required");
          } else if (typeof pr.kind !== "string" || !projectKindSet.has(pr.kind)) {
            addError(prefix + ".kind", "enum");
          }
          if (!hasOwn(pr, "path")) {
            addError(prefix + ".path", "required");
          } else if (typeof pr.path !== "string") {
            addError(prefix + ".path", "type");
          } else if (pr.path.length < 1) {
            addError(prefix + ".path", "minLength");
          }
          ["target", "artifact"].forEach((optKey) => {
            if (hasOwn(pr, optKey) && typeof pr[optKey] !== "string") {
              addError(prefix + "." + optKey, "type");
            }
          });
        });
      }
    }

    if (hasOwn(config, "exclude")) {
      if (!Array.isArray(config.exclude)) {
        addError("exclude", "type");
      } else {
        config.exclude.forEach((item, idx) => {
          if (typeof item !== "string") {
            addError("exclude[" + idx + "]", "type");
          }
        });
      }
    }

    if (hasOwn(config, "build")) {
      if (!isPlainObject(config.build)) {
        addError("build", "type");
      } else {
        const allowedBuildKeys = new Set(SCHEMA_CONSTRAINTS.buildKeys);
        Object.keys(config.build).forEach((k) => {
          if (!allowedBuildKeys.has(k)) {
            addError("build", "additionalProperties");
          }
        });
        if (hasOwn(config.build, "reuse_artifacts") && typeof config.build.reuse_artifacts !== "boolean") {
          addError("build.reuse_artifacts", "type");
        }
        if (hasOwn(config.build, "max_minutes")) {
          const mm = config.build.max_minutes;
          if (typeof mm !== "number" || !Number.isFinite(mm)) {
            addError("build.max_minutes", "type");
          } else if (mm <= 0) {
            addError("build.max_minutes", "exclusiveMinimum");
          } else if (mm > 5) {
            addError("build.max_minutes", "maximum");
          }
        }
      }
    }

    // Mirror ci.py:58-66 checked_path validation when schema checks pass
    if (errors.length === 0) {
      ["services", "schemas", "projects"].forEach((sec) => {
        const list = Array.isArray(config[sec]) ? config[sec] : [];
        list.forEach((item, idx) => {
          ["path", "artifact"].forEach((field) => {
            if (hasOwn(item, field)) {
              if (!isCheckedRelativePath(item[field])) {
                addError(sec + "[" + idx + "]." + field, "checked_path");
              }
            }
          });
        });
      });
    }

    const unitCount =
      (Array.isArray(config.services) ? config.services.length : 0) +
      (Array.isArray(config.schemas) ? config.schemas.length : 0) +
      (Array.isArray(config.projects) ? config.projects.length : 0);

    return {
      valid: errors.length === 0,
      errors: errors,
      messages: errors.map((e) => e.message),
      unitCount: unitCount,
    };
  }

  function yamlScalar(val) {
    if (typeof val === "number" || typeof val === "boolean") {
      return String(val);
    }
    const s = String(val == null ? "" : val);
    if (
      s === "" ||
      /^(y|n|yes|no|true|false|on|off|null|~)$/i.test(s) ||
      /^[-+]?0b[0-1_]+$/i.test(s) ||
      /^[-+]?0o?[0-7_]+$/i.test(s) ||
      /^[-+]?(?:0|[1-9][0-9_]*)$/.test(s) ||
      /^[-+]?0x[0-9a-f_]+$/i.test(s) ||
      /^[-+]?(?:[0-9][0-9_]*)?\.[0-9_]*(?:e[+-]?[0-9]+)?$/i.test(s) ||
      /^[-+]?[0-9][0-9_]*(?:\.[0-9_]*)?e[+-]?[0-9]+$/i.test(s) ||
      /^[-+]?\.(?:inf|nan)$/i.test(s) ||
      /^\d{4}-\d{1,2}-\d{1,2}(?:[Tt\s].*)?$/.test(s) ||
      s === "=" ||
      s === "<<" ||
      /^[-+.?~]/.test(s) ||
      /[\x00-\x1f\x7f\s:#{}\[\],&*?|<>=!%@`"'\\]/.test(s)
    ) {
      return JSON.stringify(s);
    }
    return s;
  }

  function parseExcludeGlobs(raw) {
    const out = [];
    let buf = "";
    let braceDepth = 0;
    const text = String(raw == null ? "" : raw);
    for (let i = 0; i < text.length; i += 1) {
      const ch = text[i];
      if (ch === "{") {
        braceDepth += 1;
        buf += ch;
      } else if (ch === "}") {
        if (braceDepth > 0) braceDepth -= 1;
        buf += ch;
      } else if (ch === "," && braceDepth === 0) {
        const trimmed = buf.trim();
        if (trimmed) out.push(trimmed);
        buf = "";
      } else {
        buf += ch;
      }
    }
    const tail = buf.trim();
    if (tail) out.push(tail);
    return out;
  }

  function generateLineageYaml(config) {
    const lines = [];
    if (hasOwn(config, "version")) {
      lines.push("version: " + yamlScalar(config.version));
    } else {
      lines.push("version: 1");
    }
    if (hasOwn(config, "repository") && config.repository !== "") {
      lines.push("repository: " + yamlScalar(config.repository));
    }
    if (hasOwn(config, "environment") && config.environment !== "") {
      lines.push("environment: " + yamlScalar(config.environment));
    }
    if (hasOwn(config, "owner") && config.owner !== "") {
      lines.push("owner: " + yamlScalar(config.owner));
    }

    if (Array.isArray(config.services)) {
      if (config.services.length === 0) {
        lines.push("services: []");
      } else {
        lines.push("services:");
        config.services.forEach((svc) => {
          lines.push("  - name: " + yamlScalar(svc.name || ""));
          lines.push("    path: " + yamlScalar(svc.path || ""));
          if (hasOwn(svc, "language")) {
            lines.push("    language: " + yamlScalar(svc.language));
          }
          if (Array.isArray(svc.extractors) && svc.extractors.length > 0) {
            lines.push(
              "    extractors: [" + svc.extractors.map((ext) => yamlScalar(ext)).join(", ") + "]"
            );
          }
          if (hasOwn(svc, "owner")) {
            lines.push("    owner: " + yamlScalar(svc.owner));
          }
        });
      }
    }

    if (Array.isArray(config.schemas)) {
      if (config.schemas.length === 0) {
        lines.push("schemas: []");
      } else {
        lines.push("schemas:");
        config.schemas.forEach((sc) => {
          lines.push("  - kind: " + yamlScalar(sc.kind || ""));
          lines.push("    path: " + yamlScalar(sc.path || ""));
          if (hasOwn(sc, "artifact")) {
            lines.push("    artifact: " + yamlScalar(sc.artifact));
          }
        });
      }
    }

    if (Array.isArray(config.projects)) {
      if (config.projects.length === 0) {
        lines.push("projects: []");
      } else {
        lines.push("projects:");
        config.projects.forEach((pr) => {
          lines.push("  - kind: " + yamlScalar(pr.kind || ""));
          lines.push("    path: " + yamlScalar(pr.path || ""));
          if (hasOwn(pr, "target")) {
            lines.push("    target: " + yamlScalar(pr.target));
          }
          if (hasOwn(pr, "artifact")) {
            lines.push("    artifact: " + yamlScalar(pr.artifact));
          }
        });
      }
    }

    if (Array.isArray(config.exclude) && config.exclude.length > 0) {
      lines.push("exclude: [" + config.exclude.map((item) => yamlScalar(item)).join(", ") + "]");
    }

    if (isPlainObject(config.build)) {
      const hasReuse = hasOwn(config.build, "reuse_artifacts");
      const hasMax = hasOwn(config.build, "max_minutes") && config.build.max_minutes !== "";
      if (hasReuse || hasMax) {
        const parts = [];
        if (hasReuse) {
          parts.push("reuse_artifacts: " + Boolean(config.build.reuse_artifacts));
        }
        if (hasMax) {
          parts.push("max_minutes: " + yamlScalar(config.build.max_minutes));
        }
        lines.push("build: {" + parts.join(", ") + "}");
      }
    }

    return lines.join("\n") + "\n";
  }

  function recommendExtractors(signals) {
    const langs = new Set(signals && Array.isArray(signals.languages) ? signals.languages : []);
    const schemas = new Set(signals && Array.isArray(signals.schemas) ? signals.schemas : []);
    const projects = new Set(signals && Array.isArray(signals.projects) ? signals.projects : []);
    const includeModel = Boolean(signals && signals.includeModelAssisted);

    const recommended = [];
    const reserved = [];
    const statedGaps = [];

    const addReg = (name) => {
      const entry = EXTRACTOR_CATALOG.find((e) => e.name === name);
      if (entry && !recommended.some((r) => r.name === name)) {
        recommended.push(entry);
      }
    };

    if (langs.has("go")) addReg("go-assembly");
    if (langs.has("csharp")) addReg("ef-core-orm");
    if (langs.has("kotlin")) addReg("kotlin-fields");
    if (projects.has("dbt")) addReg("dbt-sql");
    if (projects.has("pyflink")) addReg("pyflink");
    if (projects.has("feast")) addReg("feast");
    if (projects.has("mlflow")) addReg("mlflow");
    if (schemas.has("protobuf")) addReg("protobuf");
    if (signals && signals.hasBiExposures) addReg("bi-exposure");

    if (schemas.has("avro")) {
      const avroEntry = EXTRACTOR_CATALOG.find((e) => e.name === "avro");
      if (avroEntry) reserved.push(avroEntry);
    }

    ["rust", "cpp", "php", "java", "javascript", "typescript", "ruby", "elixir", "other"].forEach((lang) => {
      if (langs.has(lang)) {
        if (includeModel) {
          addReg("model-assisted");
        } else {
          statedGaps.push({
            technology: lang,
            fallback: "UNPARSED_LANGUAGE opaque unit + runtime OTel spans (or opt into model-assisted candidates)",
          });
        }
      }
    });

    return {
      recommended: recommended,
      reserved: reserved,
      statedGaps: statedGaps,
      conformanceChecks: CONFORMANCE_CHECKS.slice(),
    };
  }

  function computeChecklistProgress(checkedIds) {
    const checkedSet = new Set(Array.isArray(checkedIds) ? checkedIds : []);
    const total = CHECKLIST_ITEMS.length;
    const completed = CHECKLIST_ITEMS.filter((item) => checkedSet.has(item.id)).length;
    const percent = total > 0 ? Math.round((completed / total) * 100) : 0;
    const statusLabel =
      completed === 0
        ? "Not started"
        : completed === total
        ? "Onboarding complete"
        : completed + " of " + total + " completed (" + percent + "%)";
    return {
      completed: completed,
      total: total,
      percent: percent,
      statusLabel: statusLabel,
    };
  }

  function evaluateFlowSelfCheck(answers) {
    const A = answers || {};
    const crit = A.crit;
    const targetLevel =
      crit === "yes" ? "Certified (Steps 0–6)" : crit === "no" ? "Covered (Steps 0–4 + Steady State)" : "Covered, or Certified if critical";

    const coverage = [
      {
        area: "Service calls",
        status: A.trace === "all" ? "ok" : A.trace === "some" ? "part" : A.trace === "none" ? "gap" : "na",
        badge: A.trace === "all" ? "Confirmed at runtime" : A.trace === "some" ? "Partial" : A.trace === "none" ? "Code only" : "Unanswered",
        detail:
          A.trace === "all"
            ? "OTel spans with service.name match .lineage.yaml services[].name."
            : A.trace === "some"
            ? "Runtime confirmed where traced; probable code edges elsewhere."
            : A.trace === "none"
            ? "Probable static edges until OTel tracing is enabled."
            : "Select OTel trace coverage.",
      },
      {
        area: "Message hops",
        status: A.msg === "yes" ? "ok" : A.msg === "no" ? "part" : "na",
        badge: A.msg === "yes" ? "Topic-joined" : A.msg === "no" ? "Add topic attribute" : A.msg === "na" ? "No queues" : "Unanswered",
        detail:
          A.msg === "yes"
            ? "Producer and consumer spans join on messaging.destination.name."
            : A.msg === "no"
            ? "Add messaging.destination.name to Kafka/queue spans."
            : A.msg === "na"
            ? "No async broker hops declared."
            : "Select message span status.",
      },
      {
        area: "Warehouse / DB",
        status: A.db === "spans" || A.db === "history" ? "ok" : A.db === "neither" ? "part" : "na",
        badge:
          A.db === "spans"
            ? "DB span parser"
            : A.db === "history"
            ? "Access-history collector"
            : A.db === "neither"
            ? "Static DDL/ORM only"
            : "Unanswered",
        detail:
          A.db === "spans"
            ? "WP-26 db_span collector parses SQL columns while stripping literals (0 values stored)."
            : A.db === "history"
            ? "WP-26 Snowflake ACCESS_HISTORY / Databricks system table adapters collect zero-literal column edges."
            : A.db === "neither"
            ? "Enable db spans or grant read-only query-history access."
            : "Select database visibility.",
      },
      {
        area: "Field identity",
        status: A.schema === "typed" ? "ok" : A.schema === "orm" ? "part" : A.schema === "untyped" ? "gap" : "na",
        badge: A.schema === "typed" ? "Strong (field #)" : A.schema === "orm" ? "ORM / DDL" : A.schema === "untyped" ? "Weak" : "Unanswered",
        detail:
          A.schema === "typed"
            ? "Protobuf extractor uses field numbers for rename vs remove precision (0.95/0.95 floor)."
            : A.schema === "orm"
            ? "ef-core-orm / dbt-sql provide column mapping (0.95 / 0.90 floors)."
            : A.schema === "untyped"
            ? "Untyped JSON relies on service field scanners or model-assisted candidates."
            : "Select payload typing.",
      },
      {
        area: "PR Gate & Bot",
        status: A.ci === "github" || A.ci === "other" ? "ok" : A.ci === "none" ? "gap" : "na",
        badge: A.ci === "github" ? "Action + PR Bot" : A.ci === "other" ? "lineage-ci CLI" : A.ci === "none" ? "No CI" : "Unanswered",
        detail:
          A.ci === "github"
            ? "Run lineage-ci/action.yml on PRs (isolated overlay) + python -m lineage.services.pr_bot."
            : A.ci === "other"
            ? "Run the same lineage-ci validate/scan + pr_bot CLI steps in your CI."
            : A.ci === "none"
            ? "Without CI, only runtime evidence is collected."
            : "Select CI environment.",
      },
    ];

    const nextSteps = [
      "Run .lineage.yaml through `lineage-ci validate` (never fails CI; names exact field fixes).",
    ];
    if (A.trace !== "all") {
      nextSteps.push("Emit OTel spans with `service.name` equal to `.lineage.yaml` `services[].name`.");
    }
    if (A.msg === "no") {
      nextSteps.push("Include `messaging.destination.name` on producer and consumer spans.");
    }
    if (A.db === "neither") {
      nextSteps.push("Deploy `infra/modules/producer_onboarding` or grant Snowflake/Databricks query-history read access.");
    }
    if (A.owners !== "yes") {
      nextSteps.push("Assign `^team-[a-z0-9-]+$` owners and tiers in `catalog.yaml` so reconciliation queues route cleanly.");
    }
    if (crit === "yes") {
      nextSteps.push("Author G3-signed golden graph + ODCS tier-1 contracts (`orders.contract.yaml`), starting in `warn` mode until precision >= 0.95.");
    }

    return {
      targetLevel: targetLevel,
      coverage: coverage,
      nextSteps: nextSteps,
    };
  }

  function simulatePipeline(options) {
    const opts = options || {};
    const stage = opts.stage === "merged" ? "merged" : "proposed";
    const health = opts.health === "unavailable" ? "unavailable" : "healthy";
    const gateMode = opts.gateMode === "block" ? "block" : opts.gateMode === "observe" ? "observe" : "warn";
    const changeCase = opts.changeCase || "c1_retype_confirmed";
    const versionBumped = Boolean(opts.versionBumped);
    const signOffs = Boolean(opts.signOffs);
    const disputed = Boolean(opts.disputed);
    const prNum = stage === "proposed" ? Number(opts.pr || 133) : null;
    const repo = opts.repository || "opentelemetry-demo";
    const commit = opts.commit || "a1b2c3d4";

    if (health === "unavailable") {
      return {
        stage: stage,
        health: health,
        exitCode: 0,
        mergeBlocked: false,
        outcome: "unavailable",
        status: "unavailable",
        conclusion: "neutral",
        snapshotPath: stage === "proposed" ? "overlays/" + repo + "/" + prNum + "/" + commit + "/" : repo + "/candidate-merged.json",
        mergedStateMutated: false,
        unitManifest: {
          stage: stage,
          outcome: "unavailable",
          unitsExtracted: 0,
          unitsCached: 0,
          unparsedOpaque: 0,
          descriptorDiffsWritten: false,
        },
        gateResult: {
          mode: gateMode,
          result: "unavailable",
          hard_block: false,
          reasons: ["lineage check unavailable"],
          qualityAssertions: [],
        },
        alerts: [
          {
            code: "LINEAGE_CHECK_UNAVAILABLE",
            message: "lineage check unavailable",
            metric: "lineage.pr_bot.unavailable_count",
            value: 1,
          },
        ],
        commentJson: {
          posted: stage === "proposed",
          provider: "GitHubPRTwin (test stand-in inside the twin, not github.com)",
          message: "lineage check unavailable",
          conclusion: "neutral",
        },
        disputeResult: null,
      };
    }

    const baseManifest = {
      stage: stage,
      outcome: "emitted",
      unitsExtracted: stage === "proposed" ? 1 : 16,
      unitsCached: stage === "proposed" ? 15 : 0,
      unparsedOpaque: changeCase === "unparsed_rust" ? 1 : 0,
      descriptorDiffsWritten: stage === "proposed" && (changeCase === "c1_retype_confirmed" || changeCase === "c1_retype_candidate" || changeCase === "c2_package_rename"),
    };

    const snapshotPath =
      stage === "proposed"
        ? "overlays/" + repo + "/" + prNum + "/" + commit + "/"
        : repo + "/candidate-merged.json";
    const mergedStateMutated = stage === "merged";

    // C1 at 3.1.0: the field and its readers, as signed in the oracle (change-replay.json, catalog.yaml).
    const C1_ELEMENT = "kafka://otel-demo/orders#shipping_address.zip_code";
    const C1_READERS = [
      { urn: "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code", owner: "team-finance-data", tier: 3 },
      { urn: "svc://otel-demo/shipping", owner: "team-fulfilment", tier: 2 },
      { urn: "svc://otel-demo/frontend", owner: "team-web", tier: 1 },
      { urn: "svc://otel-demo/load-generator", owner: "team-platform", tier: 3 },
    ];
    // Contract breaks follow the mode, as services/gate/contracts.py does:
    // block -> fail, warn -> warn, observe -> pass (recorded as QUALITY_ASSERTION only).
    const contractBreakResult = gateMode === "block" ? "fail" : gateMode === "warn" ? "warn" : "pass";
    let hardBlock = false;
    let gateEval = "pass";
    let gateClass = "non_breaking";
    let reasons = ["No tier-1 contract violations detected."];
    let qualityAssertions = [];
    let prBodyLines = [];

    if (changeCase === "safe_additive") {
      gateClass = "non_breaking";
      gateEval = "pass";
      reasons = ["C13 additive optional field; backward compatible."];
      prBodyLines = ["Value Impact: 0 breaking readers", "Row-Set Impact: none"];
    } else if (changeCase === "c8_sql_whitespace") {
      gateClass = "non_breaking";
      gateEval = "pass";
      reasons = ["C8 formatting-only SQL change; exprHash unchanged, 0 downstream units invalidated."];
      prBodyLines = ["Value Impact: none (exprHash invariant)", "Row-Set Impact: none"];
    } else if (changeCase === "c2_package_rename") {
      gateClass = "potentially_breaking";
      gateEval = "warn";
      reasons = ["orders.contract.yaml: package rename is wire-compatible; clients must regenerate (warn)"];
      prBodyLines = ["Value Impact: wire-compatible package rename (warn only)"];
    } else if (changeCase === "unparsed_rust") {
      gateClass = "unknown";
      gateEval = "warn";
      reasons = ["UNPARSED_LANGUAGE on svc://otel-demo/shipping (rust); opaque unit emitted + unknown change treated as potentially_breaking"];
      prBodyLines = ["Value Impact: unknown (opaque Rust unit)", "Diagnostic: UNPARSED_LANGUAGE"];
    } else if (changeCase === "c1_retype_candidate") {
      gateClass = "breaking";
      gateEval = "warn";
      reasons = ["orders.contract.yaml: no confirmed/verified downstream readers for " + C1_ELEMENT + " (candidate only)"];
      prBodyLines = ["Value Impact: " + C1_ELEMENT + " retyped (candidate readers only; never blocks, IA-5)"];
    } else if (changeCase === "must_not_flow") {
      // D41 (G1 amendment 4): an active must-not-flow violation blocks in every gate mode.
      gateClass = "breaking";
      gateEval = "fail";
      hardBlock = true;
      reasons = [
        "must_not_flow violation: api://otel-demo/checkout/PlaceOrder/request#credit_card.credit_card_cvv -> kafka://otel-demo/orders (rule: card data never reaches the orders topic); blocks in every gate mode (D41)",
      ];
      qualityAssertions = [
        {
          type: "QUALITY_ASSERTION",
          contract: "must-not-flow",
          node: "kafka://otel-demo/orders",
          result: "fail",
        },
      ];
      prBodyLines = ["Must-not-flow violation: credit_card.credit_card_cvv -> kafka://otel-demo/orders. Merge blocked in every gate mode (D41)."];
    } else {
      // c1_retype_confirmed
      gateClass = "breaking";
      if (versionBumped) {
        gateEval = "pass";
        reasons = ["orders.contract.yaml: version bumped for " + C1_ELEMENT];
      } else if (signOffs) {
        gateEval = "pass";
        reasons = ["orders.contract.yaml: signed off by all reader owners for " + C1_ELEMENT];
      } else {
        gateEval = contractBreakResult;
        reasons = [
          "orders.contract.yaml (BACKWARD): tier-1 retyped on " + C1_ELEMENT + " affects " + C1_READERS.length +
            " confirmed readers without version bump or sign-off" +
            (gateMode === "observe" ? " (observe mode: recorded only)" : gateMode === "warn" ? " (warn mode: reported, not blocked)" : ""),
        ];
        // The real gate records the failure in every mode, even when it does not block.
        qualityAssertions = [
          {
            type: "QUALITY_ASSERTION",
            contract: "orders.contract",
            compatibility: "BACKWARD",
            node: C1_ELEMENT,
            result: "fail",
            reader: C1_READERS[0].urn,
          },
        ];
      }
      prBodyLines = [
        "Value Impact: " + C1_ELEMENT + " (int32 -> string) -> " +
          C1_READERS.map(function (r) { return r.urn + " [confirmed, " + r.owner + ", tier " + r.tier + "]"; }).join("; "),
        "this is wrong: svc://otel-demo/checkout | PRODUCES | kafka://otel-demo/orders",
        "Row-Set Impact: none",
      ];
    }

    // Same rule as services/pr_bot: block mode fails on "fail"; a must-not-flow hard block fails in any mode (D41).
    const mergeBlocked = gateEval === "fail" && (gateMode === "block" || hardBlock);
    const exitCode = mergeBlocked ? 1 : 0;
    const conclusion = mergeBlocked ? "failure" : gateEval === "warn" ? "neutral" : "success";

    const disputeResult = disputed
      ? {
          edgeKey: "svc://otel-demo/checkout | PRODUCES | kafka://otel-demo/orders",
          state: "disputed",
          effectiveState: "candidate",
          confidence: 0.5,
          reconcilerReason: "disagreeing",
          // The owner of what the edge writes to (doc 10; services/pr_bot/dispute.py): the orders topic.
          ownerNode: "kafka://otel-demo/orders",
          routedOwner: "team-payments",
        }
      : null;

    return {
      stage: stage,
      health: health,
      exitCode: exitCode,
      mergeBlocked: mergeBlocked,
      outcome: "emitted",
      status: "ok",
      conclusion: conclusion,
      changeClass: gateClass,
      snapshotPath: snapshotPath,
      mergedStateMutated: mergedStateMutated,
      unitManifest: baseManifest,
      gateResult: {
        mode: gateMode,
        result: gateEval,
        hard_block: hardBlock,
        reasons: reasons,
        qualityAssertions: qualityAssertions,
      },
      alerts: [],
      commentJson: {
        posted: stage === "proposed",
        provider: "GitHubPRTwin (test stand-in inside the twin, not github.com)",
        message: prBodyLines.join("\n"),
        conclusion: conclusion,
      },
      disputeResult: disputeResult,
    };
  }

  return {
    SCHEMA_CONSTRAINTS: SCHEMA_CONSTRAINTS,
    CONFORMANCE_CHECKS: CONFORMANCE_CHECKS,
    EXTRACTOR_CATALOG: EXTRACTOR_CATALOG,
    EXCLUDED_EXTRACTORS: EXCLUDED_EXTRACTORS,
    VERIFIED_EVIDENCE: VERIFIED_EVIDENCE,
    WAVE_LEDGER: WAVE_LEDGER,
    ONBOARDING_STEPS: ONBOARDING_STEPS,
    CHECKLIST_ITEMS: CHECKLIST_ITEMS,
    PRESETS: PRESETS,
    CLI_COMMANDS: CLI_COMMANDS,
    validateLineageConfig: validateLineageConfig,
    generateLineageYaml: generateLineageYaml,
    parseExcludeGlobs: parseExcludeGlobs,
    recommendExtractors: recommendExtractors,
    computeChecklistProgress: computeChecklistProgress,
    evaluateFlowSelfCheck: evaluateFlowSelfCheck,
    simulatePipeline: simulatePipeline,
  };
});
