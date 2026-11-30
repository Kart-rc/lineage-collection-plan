"""Wave 5 (Milestone M5a) tests for WP-52 (infra/) and WP-53 (ops/)."""
from __future__ import annotations

import json
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pytest
import yaml
from jsonschema import Draft202012Validator, FormatChecker

from infra.approvals.validate_approvals import (
    compute_plan_diff_sha256,
    validate_all_records,
    verify_approval_for_plan,
)
from infra.policy_check import check_infra_policies, parse_hcl_file
from lineage import ci as lineage_ci
from lineage.archive import EventArchive
from lineage.evaluation import ZERO_OBSERVATIONS
from lineage.evidence import EvidenceEmitter, prepare_event
from lineage.merge import UnitSnapshot
from lineage.pipeline import ReviewRequired, RuntimePipeline
from lineage.snapshots import SnapshotPublisher
from ops.fault_injection.evaluator import evaluate_alarm, load_alarms_catalog, load_runbooks_catalog
from ops.fault_injection.runner import main as fault_runner_main, run_all_scenarios, run_scenario
from ops.fault_injection.scenarios import InMemoryBoltStore, SCENARIO_REGISTRY
from ops.runbooks.recovery import ACTION_REGISTRY, execute_runbook_step

ROOT = Path(__file__).resolve().parent.parent
INFRA = ROOT / "infra"
OPS = ROOT / "ops"
PARAMS = yaml.safe_load((ROOT / "factory" / "parameters.yaml").read_text(encoding="utf-8"))


# =============================================================================
# WP-52: Terraform Modules, Policy Checks, Bedrock Egress, Producer & Approvals
# =============================================================================


def test_infra_layout_and_required_modules_exist() -> None:
    for rel in ("README.md", ".tflint.hcl", ".checkov.yaml", "policy_check.py"):
        assert (INFRA / rel).is_file(), f"Missing infra/{rel}"

    platform_modules = (
        "kms",
        "vpc",
        "neptune",
        "msk",
        "aurora",
        "archive_s3_iceberg",
        "opensearch",
        "eks_irsa",
        "bedrock_egress",
    )
    for mod in platform_modules:
        mod_dir = INFRA / "modules" / "platform" / mod
        for fname in ("main.tf", "variables.tf", "outputs.tf"):
            assert (mod_dir / fname).is_file(), f"Missing {mod_dir / fname}"

    producer_mod = INFRA / "modules" / "producer_onboarding"
    for fname in ("main.tf", "variables.tf", "outputs.tf", "templates/otelcol-metadata-only.yaml.tftpl"):
        assert (producer_mod / fname).is_file(), f"Missing {producer_mod / fname}"

    for fname in ("versions.tf", "providers.tf", "variables.tf", "main.tf", "outputs.tf", "dev.tfvars", "stage.tfvars", "prod.tfvars"):
        assert (INFRA / "envs" / "platform" / fname).is_file()
    for fname in ("versions.tf", "providers.tf", "variables.tf", "main.tf", "outputs.tf", "otel-demo.tfvars"):
        assert (INFRA / "envs" / "producer" / fname).is_file()

    for rel in (
        "approvals/README.md",
        "approvals/schema.json",
        "approvals/validate_approvals.py",
        "approvals/records/example-platform-dev-initial.json",
        "approvals/records/example-platform-dev-initial.plan.txt",
    ):
        assert (INFRA / rel).is_file(), f"Missing infra/{rel}"


def test_hcl_policy_zero_findings(tmp_path: Path) -> None:
    findings = check_infra_policies(INFRA)
    assert findings == [], f"Expected 0 policy findings, got: {findings}"

    # Negative verification: confirm the parser + checker genuinely flags violations
    bad_dir = tmp_path / "bad_infra"
    bad_dir.mkdir()
    (bad_dir / "bad.tf").write_text(
        '''
resource "aws_iam_access_key" "leaked" {
  user = "ci-bot"
}

resource "aws_vpc_security_group_ingress_rule" "public" {
  security_group_id = "sg-123"
  description       = "bad public ingress"
  from_port         = 8182
  to_port           = 8182
  ip_protocol       = "tcp"
  cidr_ipv4         = "0.0.0.0/0"
}

data "aws_iam_policy_document" "wildcard" {
  statement {
    effect    = "Allow"
    actions   = ["*:*"]
    resources = ["*"]
  }
}
''',
        encoding="utf-8",
    )
    bad_findings = check_infra_policies(bad_dir)
    assert any("aws_iam_access_key" in f for f in bad_findings)
    assert any("0.0.0.0/0" in f for f in bad_findings)
    assert any("wildcard" in f.lower() for f in bad_findings)


def test_eks_irsa_per_service_roles_and_ci_isolation() -> None:
    eks_parsed = parse_hcl_file(INFRA / "modules" / "platform" / "eks_irsa" / "main.tf")
    locals_attrs: dict = {}
    for blk in eks_parsed["blocks"]:
        if blk.kind == "locals":
            locals_attrs.update(blk.attributes)

    expected_services = {
        "identity-resolver",
        "confidence-scorer",
        "graph-writer",
        "reconciler",
        "impact-service",
        "pr-bot",
        "contract-gate",
        "rca-service",
        "circuit-breaker",
        "read-api",
        "catalog-projector",
        "check-runner",
        "model-assisted-extractor",
        "collector-consumer",
    }
    declared = set(locals_attrs["service_accounts"]["args"][0])
    assert declared == expected_services

    ci_doc = next(
        b for b in eks_parsed["blocks"]
        if b.kind == "data" and b.labels == ["aws_iam_policy_document", "ci_lineage_runner"]
    )
    allow_resources = [
        r
        for stmt in ci_doc.blocks
        if stmt.kind == "statement" and stmt.attributes.get("effect") == "Allow"
        for r in stmt.attributes.get("resources", [])
    ]
    deny_actions = {
        a
        for stmt in ci_doc.blocks
        if stmt.kind == "statement" and stmt.attributes.get("effect") == "Deny"
        for a in stmt.attributes.get("actions", [])
    }
    assert any("ci-proposed/*" in str(r) for r in allow_resources)
    assert any("lineage.unit-snapshots" in str(r) for r in allow_resources)
    assert {"neptune-db:*", "rds-db:*", "es:*", "secretsmanager:*", "bedrock:*"}.issubset(deny_actions)

    # Confirm MSK topics match Wave 0-1 codebase
    msk_parsed = parse_hcl_file(INFRA / "modules" / "platform" / "msk" / "main.tf")
    msk_locals = next(b for b in msk_parsed["blocks"] if b.kind == "locals")
    assert msk_locals.attributes["topics"] == ["lineage.evidence", "lineage.unit-snapshots", "lineage.changes"]


def test_bedrock_egress_allowlist_xc6() -> None:
    parsed = parse_hcl_file(INFRA / "modules" / "platform" / "bedrock_egress" / "main.tf")
    vpce = next(
        b for b in parsed["blocks"]
        if b.kind == "resource" and b.labels == ["aws_vpc_endpoint", "bedrock_runtime"]
    )
    assert "bedrock-runtime" in vpce.attributes["service_name"]
    assert vpce.attributes["private_dns_enabled"] is True

    extractor_doc = next(
        b for b in parsed["blocks"]
        if b.kind == "data" and b.labels == ["aws_iam_policy_document", "model_assisted_extractor_bedrock"]
    )
    allow_stmt = next(s for s in extractor_doc.blocks if s.attributes.get("effect") == "Allow")
    assert set(allow_stmt.attributes["actions"]) == {"bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"}
    assert "approved_bedrock_model_arns" in str(allow_stmt.attributes["resources"])
    assert any(
        c.attributes.get("variable") == "aws:SourceVpce"
        for c in allow_stmt.blocks
        if c.kind == "condition"
    )

    deny_stmt = next(s for s in extractor_doc.blocks if s.attributes.get("effect") == "Deny")
    assert {"neptune-db:*", "rds-db:*", "secretsmanager:*", "s3:*", "kafka-cluster:*", "es:*"}.issubset(
        set(deny_stmt.attributes["actions"])
    )


def test_producer_onboarding_isolation_and_otelcol_metadata_only() -> None:
    parsed = parse_hcl_file(INFRA / "modules" / "producer_onboarding" / "main.tf")
    sub_filters = [
        b for b in parsed["blocks"]
        if b.kind == "resource" and b.labels[0] == "aws_cloudwatch_log_subscription_filter"
    ]
    assert len(sub_filters) == 1

    prod_doc = next(
        b for b in parsed["blocks"]
        if b.kind == "data" and b.labels == ["aws_iam_policy_document", "openlineage_producer"]
    )
    deny_stmt = next(s for s in prod_doc.blocks if s.attributes.get("effect") == "Deny")
    assert {"neptune-db:*", "rds-db:*", "es:*", "s3:*", "secretsmanager:*", "bedrock:*"}.issubset(
        set(deny_stmt.attributes["actions"])
    )

    tpl_text = (
        INFRA / "modules" / "producer_onboarding" / "templates" / "otelcol-metadata-only.yaml.tftpl"
    ).read_text(encoding="utf-8")
    rendered = (
        tpl_text.replace("${producer_name}", "otel-demo")
        .replace("${platform_otlp_endpoint}", "https://vpce-lineage.internal:4318")
    )
    cfg = yaml.safe_load(rendered)

    assert "docker_stats" not in cfg.get("receivers", {})
    assert "host_metrics" not in cfg.get("receivers", {})
    assert "servicegraph" in cfg["connectors"]

    deleted_keys = {
        action["key"]
        for action in cfg["processors"]["attributes/redact_pii"]["actions"]
        if action["action"] == "delete"
    }
    assert {
        "demo.payment.card_cvv",
        "demo.payment.card_number",
        "user.email",
        "db.statement.parameters",
        "http.request.body",
        "url.query",
    }.issubset(deleted_keys)

    exporter = cfg["exporters"]["otlphttp/lineage_platform"]
    assert exporter["sending_queue"]["enabled"] is True
    assert exporter["sending_queue"]["queue_size"] >= 100
    assert exporter["retry_on_failure"]["enabled"] is True
    assert exporter["timeout"] == "2s"


def test_named_person_plan_diff_approval_validator() -> None:
    assert validate_all_records() == []

    plan_text = (INFRA / "approvals" / "records" / "example-platform-dev-initial.plan.txt").read_text(encoding="utf-8")
    record = json.loads(
        (INFRA / "approvals" / "records" / "example-platform-dev-initial.json").read_text(encoding="utf-8")
    )
    assert verify_approval_for_plan(plan_text, record) == []

    # Missing approval
    assert verify_approval_for_plan(plan_text, None)
    # Hash mismatch
    assert verify_approval_for_plan(plan_text + "\n+ extra resource", record)
    # Non-zero policy findings
    bad_findings = {**record, "policy_check_findings": 1}
    assert verify_approval_for_plan(plan_text, bad_findings)
    # Bot / agent / empty approver rejected
    for bad_name in ("", "agent", "bot", "ci", "Claude Agent", "unknown"):
        bad_approver = {**record, "approver_name": bad_name}
        assert verify_approval_for_plan(plan_text, bad_approver), f"Should reject approver {bad_name!r}"
    assert verify_approval_for_plan(plan_text, {**record, "approver_email": "ci-bot@example.com"})
    # Canonical whitespace normalization on plan diff hash
    assert compute_plan_diff_sha256(plan_text.replace("\n", "\r\n")) == record["plan_diff_sha256"]


@pytest.mark.integration
def test_optional_containerized_terraform_and_policy_scanners() -> None:
    tf_bin = shutil.which("terraform")
    if tf_bin is None:
        pytest.skip("terraform CLI not installed in environment; deterministic Python HCL policy suite executed instead")
    fmt_proc = subprocess.run([tf_bin, "fmt", "-check", "-recursive", str(INFRA)], capture_output=True, text=True)
    assert fmt_proc.returncode == 0, fmt_proc.stdout + fmt_proc.stderr


# =============================================================================
# WP-53: Dashboards, Alarms, Runbooks, Fault Injection & Fail-Open Safety
# =============================================================================


def test_ops_dashboards_valid_and_slo_aligned() -> None:
    expected_dashboards = {
        "platform-health.json",
        "slo-freshness-pr-rca.json",
        "weekly-accuracy.json",
        "fail-open-and-extractors.json",
    }
    found = {p.name for p in (OPS / "dashboards").glob("*.json")}
    assert expected_dashboards.issubset(found)

    parsed = {name: json.loads((OPS / "dashboards" / name).read_text(encoding="utf-8")) for name in expected_dashboards}
    for name, dash in parsed.items():
        assert dash["schemaVersion"] == "1.0.0"
        assert dash["panels"], f"{name} has no panels"
        for panel in dash["panels"]:
            for key in ("panelId", "title", "metric", "awsNamespace", "localMetric", "dimensions", "unit", "threshold", "linkedAlarms"):
                assert key in panel, f"{name} panel missing {key}"

    slo_dash = parsed["slo-freshness-pr-rca.json"]
    assert slo_dash["slos"]["freshness_p95_minutes"] == PARAMS["incremental"]["freshness_p95_minutes"] == 15
    assert slo_dash["slos"]["pr_report_p95_minutes"] == PARAMS["impact"]["pr_report_p95_minutes"] == 5
    assert slo_dash["slos"]["alert_enrichment_p95_minutes"] == PARAMS["detect_resolve"]["alert_enrichment_p95_minutes"] == 2

    acc_dash = parsed["weekly-accuracy.json"]
    assert acc_dash["slos"]["weekly_publication_max_age_days"] == 7
    assert acc_dash["slos"]["field_edges_precision_floor"] == PARAMS["baseline_accuracy"]["field_edges"]["precision"] == 0.90
    assert acc_dash["slos"]["deterministic_hops_precision_floor"] == PARAMS["baseline_accuracy"]["deterministic_hops"]["precision"] == 0.95
    assert acc_dash["slos"]["replay_consumer_recall_floor"] == PARAMS["impact"]["replay_consumer_recall"] == 0.80
    assert acc_dash["slos"]["rank_first_share_floor"] == PARAMS["detect_resolve"]["rank_first_share"] == 0.70

    ph_topics = set(parsed["platform-health.json"]["panels"][0]["dimensions"]["Topics"])
    assert ph_topics == {"lineage.evidence", "lineage.unit-snapshots", "lineage.changes"}


def test_ops_alarms_validate_and_cross_reference_runbook_steps() -> None:
    alarms_catalog = load_alarms_catalog()
    runbooks_catalog = load_runbooks_catalog()

    rb_index = {rb["id"]: rb for rb in runbooks_catalog["runbooks"]}
    for rb in rb_index.values():
        assert (OPS / "runbooks" / rb["markdown_file"]).is_file()
        for step in rb["steps"]:
            assert step["action"] in ACTION_REGISTRY

    for alarm in alarms_catalog["alarms"]:
        assert alarm["evaluation_window_seconds"] <= 300
        assert alarm["runbook_id"] in rb_index
        step_ids = {s["step_id"] for s in rb_index[alarm["runbook_id"]]["steps"]}
        assert alarm["runbook_step"] in step_ids
        assert alarm["fault_scenario_id"] in SCENARIO_REGISTRY

    mass_close_alarm = next(a for a in alarms_catalog["alarms"] if a["name"] == "mass_close_hold")
    assert mass_close_alarm["parameters_alignment"]["max_share_of_extractor_edges"] == PARAMS["incremental"]["mass_close_hold"]["max_share_of_extractor_edges"] == 0.20
    assert mass_close_alarm["parameters_alignment"]["min_edges"] == PARAMS["incremental"]["mass_close_hold"]["min_edges"] == 10


@pytest.mark.parametrize(
    "scenario_id",
    [
        "evidence_broker_down",
        "graph_store_down",
        "bad_extractor_release",
        "mass_close_hold",
        "pr_bot_fail_open",
    ],
)
def test_fault_injection_scenario(scenario_id: str, tmp_path: Path) -> None:
    result = run_scenario(scenario_id, tmp_path)
    assert result["passed"] is True
    assert result["alarm_fired_within_5m"] is True
    assert 0 < result["detection_seconds"] <= 300.0
    assert result["alarms_cleared_after_recovery"] is True
    assert result["service_restored"] is True
    assert result["blocked_producers"] == 0
    assert result["blocked_merges"] == 0


def test_fault_injection_suite_produces_zero_blocked_observations_for_lineage_eval(tmp_path: Path) -> None:
    report = run_all_scenarios(tmp_path / "suite", run_id="test-wp53-run")
    assert report["all_passed"] is True
    assert report["all_alarms_linked_and_exercised"] is True
    assert report["total_blocked_producers_or_merges"] == 0
    assert len(report["scenarios"]) == 5

    Draft202012Validator(ZERO_OBSERVATIONS).validate(report["fault_scenarios"])
    assert sum(obs["count"] for obs in report["fault_scenarios"]["observations"]) == 0

    cli_out = tmp_path / "cli-report.json"
    exit_code = fault_runner_main(
        ["--scenario", "all", "--work-dir", str(tmp_path / "cli"), "--out", str(cli_out), "--run-id", "cli-wp53"]
    )
    assert exit_code == 0
    cli_report = json.loads(cli_out.read_text(encoding="utf-8"))
    assert cli_report["all_passed"] is True
    assert cli_report["fault_scenarios"]["source_run_id"] == "cli-wp53"


def test_visible_scenarios_xc3_and_ia6_fail_open(tmp_path: Path) -> None:
    # S-XC-03: EvidenceEmitter with blocked broker never blocks or throws, p99 < 1 ms
    release = threading.Event()

    def hung_transport(_event: dict) -> None:
        release.wait(timeout=0.5)
        raise ConnectionError("broker stopped")

    emitter = EvidenceEmitter(hung_transport, max_queue=16)
    base_ev = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-28T12:00:00Z",
            "producer": "lineage-collectors/otel@0.1.0",
            "edge": {
                "type": "PRODUCES",
                "from": {"namespace": "svc://otel-demo", "name": "checkout"},
                "to": {"namespace": "kafka://otel-demo", "name": "orders"},
            },
            "evidence": {
                "source": "otel_span",
                "runtime": True,
                "observedAt": "2026-11-28T12:00:00Z",
                "rawRef": "archive://otel_span/s-xc-03",
                "replaces": "none",
            },
        }
    )
    samples_ns = []
    for i in range(1000):
        ev = dict(base_ev)
        ev["evidence"] = dict(base_ev["evidence"], rawRef=f"archive://otel_span/s-xc-03/{i}")
        t0 = time.perf_counter_ns()
        emitter.emit(ev)
        samples_ns.append(time.perf_counter_ns() - t0)
    release.set()
    emitter.close(timeout=0.5)
    samples_ns.sort()
    p99_ms = samples_ns[int(0.99 * len(samples_ns)) - 1] / 1_000_000.0
    assert emitter.dropped > 0
    assert p99_ms < 1.0

    # S-IA-08 / S-BC-04: lineage-ci impact exits 0 with "lineage check unavailable" & alert
    ci_out = tmp_path / "impact_out"
    assert lineage_ci.main(["impact", "--pr", "88", "--comment", "--out", str(ci_out)]) == 0
    comment = json.loads((ci_out / "comment.json").read_text(encoding="utf-8"))
    alerts = json.loads((ci_out / "alerts.json").read_text(encoding="utf-8"))
    assert comment["message"] == "lineage check unavailable"
    assert alerts[0]["code"] == "LINEAGE_CHECK_UNAVAILABLE"


def test_mass_close_hold_reject_mode_quarantines_producer(tmp_path: Path) -> None:
    resolved = tmp_path.resolve()
    archive = EventArchive(resolved / "archive")
    store = InMemoryBoltStore(available=True)
    snap_root = resolved / "snaps"
    publisher = SnapshotPublisher(snap_root)
    pipeline = RuntimePipeline(archive, store, snapshot_root=snap_root)

    route = {"repository": "org/accounting", "stage": "merged", "pr": None}
    unit_urn = "unit://git/org/accounting/src/orders.cs"
    good_prod = "lineage-extractors/ef-core-orm@0.1.0"
    bad_prod = "lineage-extractors/ef-core-orm@0.2.0-bad"

    def make_ev(i: int, prod: str, at: str) -> dict:
        return prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": at,
                "producer": prod,
                "unit": {
                    "urn": unit_urn,
                    "contentHash": "sha256:" + ("a" * 64),
                    "inputSchemaHash": "sha256:" + ("b" * 64),
                    "commit": "c" * 40,
                },
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": "pg://prod", "name": "public.orders"},
                    "to": {"namespace": "pg://prod", "name": "public.orders_mart"},
                    "elements": [
                        {
                            "from": f"c{i}",
                            "to": f"c{i}",
                            "class": "DIRECT",
                            "subtype": "IDENTITY",
                            "exprHash": "sha256:" + ("d" * 64),
                        }
                    ],
                },
                "evidence": {
                    "source": "ci_static",
                    "runtime": False,
                    "observedAt": at,
                    "rawRef": f"archive://ci_static/{i}",
                    "replaces": "unit",
                },
            }
        )

    evs_15 = [make_ev(i, good_prod, "2026-11-28T12:00:00Z") for i in range(15)]
    g1 = publisher.coordinator.reserve(route, unit_urn, good_prod, "req-1")
    m1 = publisher.publish(
        UnitSnapshot.build(unit_urn, good_prod, g1, "2026-11-28T12:00:00Z", "2026-11-28T12:00:00Z", evs_15),
        route,
        "req-1",
        unit_revision=evs_15[0]["unit"],
    )
    pipeline.process_snapshot(m1, recorded_at="2026-11-28T12:00:05Z")
    baseline_hash = pipeline.engine.graph_hash("2026-11-28T12:00:00Z")

    # Bad generation closes 12 of 15 edges -> held
    evs_3 = [make_ev(i, bad_prod, "2026-11-28T12:10:00Z") for i in range(3)]
    g2 = publisher.coordinator.reserve(route, unit_urn, bad_prod, "req-2")
    m2 = publisher.publish(
        UnitSnapshot.build(unit_urn, bad_prod, g2, "2026-11-28T12:10:00Z", "2026-11-28T12:10:00Z", evs_3),
        route,
        "req-2",
        unit_revision=evs_3[0]["unit"],
    )
    with pytest.raises(ReviewRequired):
        pipeline.process_snapshot(m2, recorded_at="2026-11-28T12:10:05Z")

    res = execute_runbook_step(
        "RB-04",
        "step-2",
        {"pipeline": pipeline, "hold_resolution_mode": "reject", "quarantine_log": resolved / "q.json"},
        runbooks_catalog=load_runbooks_catalog(),
    )
    assert res["restored"] is True
    assert res["clean_graph_hash"] == baseline_hash
    assert len(pipeline.pending_snapshot_holds()) == 0
    assert res["metrics_after"]["lineage.archive.pending_snapshot_holds"] == 0
    assert res["metrics_after"]["lineage.merge.mass_close_holds"] == 0


def _write_minimal_valid_tf_baseline(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "baseline.tf").write_text(
        '''
data "aws_iam_policy_document" "cmk_policy" {
  statement {
    effect    = "Allow"
    actions   = ["kms:Encrypt", "kms:Decrypt", "kms:DescribeKey"]
    resources = ["*"]
  }
}

resource "aws_kms_key" "cmk" {
  description             = "baseline cmk"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  multi_region            = false
  policy                  = data.aws_iam_policy_document.cmk_policy.json
}

resource "aws_vpc" "this" {
  cidr_block           = "10.0.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
}

resource "aws_default_security_group" "this" {
  vpc_id = aws_vpc.this.id
}

resource "aws_flow_log" "this" {
  vpc_id       = aws_vpc.this.id
  traffic_type = "ALL"
}
''',
        encoding="utf-8",
    )


@pytest.mark.parametrize(
    ("case_id", "tf_snippet", "expected_substr"),
    [
        (
            "a2_jsonencode_star_star",
            '''
resource "aws_iam_role_policy" "bad" {
  name = "bad"
  role = "r"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["*:*"], Resource = ["arn:aws:s3:::b/*"] }]
  })
}
''',
            "wildcard action",
        ),
        (
            "b2_jsonencode_resource_star",
            '''
resource "aws_iam_policy" "bad" {
  name = "bad"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["s3:GetObject"], Resource = ["*"] }]
  })
}
''',
            "wildcard '*'",
        ),
        (
            "b3_heredoc_json_resource_star",
            '''
resource "aws_iam_policy" "bad_heredoc" {
  name = "bad_heredoc"
  policy = <<-EOF
    {
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": ["s3:GetObject"],
        "Resource": ["*"]
      }]
    }
  EOF
}
''',
            "wildcard '*'",
        ),
        (
            "c3_legacy_sg_rule_ingress_0000",
            '''
resource "aws_security_group_rule" "bad_rule" {
  type        = "ingress"
  description = "public legacy rule"
  from_port   = 443
  to_port     = 443
  protocol    = "tcp"
  cidr_blocks = ["0.0.0.0/0"]
}
''',
            "0.0.0.0/0",
        ),
        (
            "i3_nested_locals_master_password",
            '''
locals {
  creds = {
    nested = {
      master_password = "hardcoded-secret-value"
    }
  }
}
''',
            "master_password",
        ),
        (
            "j1_bedrock_wildcard_model_arn",
            '''
data "aws_iam_policy_document" "bad_bedrock_res" {
  statement {
    effect    = "Allow"
    actions   = ["bedrock:InvokeModel"]
    resources = ["arn:aws:bedrock:us-east-1::foundation-model/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:SourceVpce"
      values   = ["vpce-123"]
    }
  }
}
''',
            "Bedrock InvokeModel",
        ),
        (
            "j2_bedrock_missing_source_vpce",
            '''
data "aws_iam_policy_document" "bad_bedrock_cond" {
  statement {
    effect    = "Allow"
    actions   = ["bedrock:InvokeModelWithResponseStream"]
    resources = ["arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-3-5-sonnet-20241022-v2:0"]
  }
}
''',
            "aws:SourceVpce",
        ),
        (
            "k1_evil_key_policy_label_bypass",
            '''
data "aws_iam_policy_document" "evil_key_policy_bypass" {
  statement {
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["*"]
  }
}
''',
            "wildcard '*'",
        ),
        (
            "k2_service_wildcard_s3_star",
            '''
data "aws_iam_policy_document" "bad_s3_star" {
  statement {
    effect    = "Allow"
    actions   = ["s3:*"]
    resources = ["arn:aws:s3:::my-bucket/*"]
  }
}
''',
            "wildcard action",
        ),
        (
            "k3_locals_indirection_actions_resources",
            '''
locals {
  bad_actions = ["s3:*"]
  bad_res     = "*"
}

data "aws_iam_policy_document" "bad_locals_doc" {
  statement {
    effect    = "Allow"
    actions   = local.bad_actions
    resources = [local.bad_res]
  }
}
''',
            "wildcard action",
        ),
    ],
)
def test_policy_check_catches_adversarial_bypasses(
    tmp_path: Path, case_id: str, tf_snippet: str, expected_substr: str
) -> None:
    proj = tmp_path / case_id
    _write_minimal_valid_tf_baseline(proj)
    assert check_infra_policies(proj) == [], "Baseline must have 0 findings before negative injection"

    (proj / "negative.tf").write_text(tf_snippet, encoding="utf-8")
    findings = check_infra_policies(proj)
    assert findings, f"Expected finding for {case_id}, got 0 findings"
    assert any(expected_substr in f for f in findings), f"{case_id} findings={findings}"


def test_policy_check_catches_cross_module_s3_label_collision(tmp_path: Path) -> None:
    proj = tmp_path / "s3_collision"
    _write_minimal_valid_tf_baseline(proj)
    mod_a = proj / "mod_a"
    mod_b = proj / "mod_b"
    mod_a.mkdir()
    mod_b.mkdir()

    (mod_a / "main.tf").write_text(
        '''
resource "aws_s3_bucket" "this" {
  bucket = "protected-bucket-a"
}

resource "aws_s3_bucket_public_access_block" "this" {
  bucket                  = aws_s3_bucket.this.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  bucket = aws_s3_bucket.this.id
}

resource "aws_s3_bucket_versioning" "this" {
  bucket = aws_s3_bucket.this.id
}

resource "aws_s3_bucket_policy" "this" {
  bucket = aws_s3_bucket.this.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = ["arn:aws:s3:::protected-bucket-a/*"]
    }]
  })
}
''',
        encoding="utf-8",
    )
    assert check_infra_policies(proj) == []

    # mod_b defines an unprotected aws_s3_bucket.this with the same local label "this"
    (mod_b / "main.tf").write_text(
        '''
resource "aws_s3_bucket" "this" {
  bucket = "unprotected-bucket-b"
}
''',
        encoding="utf-8",
    )
    findings = check_infra_policies(proj)
    assert len(findings) >= 4
    assert any("mod_b" in f and "public access block" in f for f in findings)


def test_validate_approvals_adversarial_edge_cases(tmp_path: Path) -> None:
    plan_text = (INFRA / "approvals" / "records" / "example-platform-dev-initial.plan.txt").read_text(encoding="utf-8")
    record = json.loads(
        (INFRA / "approvals" / "records" / "example-platform-dev-initial.json").read_text(encoding="utf-8")
    )

    # Punctuation, control-char, CamelCase, and LLM/bot names must all be rejected
    for bad_name in (
        "Alice (bot)",
        "Deploy [bot]",
        "CI:runner",
        "ai,bot",
        "ChatGPT",
        "BotUser",
        "Priya\nNatarajan",
        "N/A",
    ):
        assert verify_approval_for_plan(plan_text, {**record, "approver_name": bad_name}), (
            f"Should reject adversarial approver_name {bad_name!r}"
        )

    for bad_email in ("ai@example.com", "claude@example.com", "noreply@example.com", "ci-bot@example.com"):
        assert verify_approval_for_plan(plan_text, {**record, "approver_email": bad_email}), (
            f"Should reject adversarial approver_email {bad_email!r}"
        )

    # Line-1 leading indentation shift must NOT normalize to the same hash
    assert compute_plan_diff_sha256("  " + plan_text) != record["plan_diff_sha256"]
    assert verify_approval_for_plan("  " + plan_text, record)

    # applied=true without matching .plan.txt must fail validate_all_records
    rec_dir_missing = tmp_path / "missing_applied"
    rec_dir_missing.mkdir()
    applied_rec = {**record, "applied": True}
    (rec_dir_missing / "prod.json").write_text(json.dumps(applied_rec), encoding="utf-8")
    missing_errs = validate_all_records(rec_dir_missing)
    assert any("applied=true" in e for e in missing_errs), f"Expected applied=true missing-plan error, got {missing_errs}"

    # Broken .plan.txt symlink must fail validate_all_records
    rec_dir_symlink = tmp_path / "broken_symlink"
    rec_dir_symlink.mkdir()
    (rec_dir_symlink / "dev.json").write_text(json.dumps(record), encoding="utf-8")
    (rec_dir_symlink / "dev.plan.txt").symlink_to(tmp_path / "does-not-exist.plan.txt")
    symlink_errs = validate_all_records(rec_dir_symlink)
    assert any("broken symlink" in e for e in symlink_errs), f"Expected broken symlink error, got {symlink_errs}"


def test_mass_close_hold_reject_mode_single_producer_preserves_healthy_gen1(tmp_path: Path) -> None:
    resolved = tmp_path.resolve()
    archive = EventArchive(resolved / "archive")
    store = InMemoryBoltStore(available=True)
    snap_root = resolved / "snaps"
    publisher = SnapshotPublisher(snap_root)
    pipeline = RuntimePipeline(archive, store, snapshot_root=snap_root)

    route = {"repository": "org/accounting", "stage": "merged", "pr": None}
    unit_urn = "unit://git/org/accounting/src/orders_single.cs"
    unit_urn_2 = "unit://git/org/accounting/src/orders_single_2.cs"
    same_prod = "lineage-extractors/ef-core-orm@0.1.0"

    def make_ev(i: int, u: str, at: str) -> dict:
        return prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": at,
                "producer": same_prod,
                "unit": {
                    "urn": u,
                    "contentHash": "sha256:" + ("a" * 64),
                    "inputSchemaHash": "sha256:" + ("b" * 64),
                    "commit": "c" * 40,
                },
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": "pg://prod", "name": f"public.orders_{u.rsplit('/', 1)[-1]}"},
                    "to": {"namespace": "pg://prod", "name": f"public.mart_{u.rsplit('/', 1)[-1]}"},
                    "elements": [
                        {
                            "from": f"c{i}",
                            "to": f"c{i}",
                            "class": "DIRECT",
                            "subtype": "IDENTITY",
                            "exprHash": "sha256:" + ("d" * 64),
                        }
                    ],
                },
                "evidence": {
                    "source": "ci_static",
                    "runtime": False,
                    "observedAt": at,
                    "rawRef": f"archive://ci_static/{u}/{i}",
                    "replaces": "unit",
                },
            }
        )

    # Healthy gen1 (17 edges) using same_prod
    evs_17 = [make_ev(i, unit_urn, "2026-11-28T12:00:00Z") for i in range(17)]
    g1 = publisher.coordinator.reserve(route, unit_urn, same_prod, "req-single-1")
    m1 = publisher.publish(
        UnitSnapshot.build(unit_urn, same_prod, g1, "2026-11-28T12:00:00Z", "2026-11-28T12:00:00Z", evs_17),
        route,
        "req-single-1",
        unit_revision=evs_17[0]["unit"],
    )
    pipeline.process_snapshot(m1, recorded_at="2026-11-28T12:00:05Z")
    baseline_hash = pipeline.engine.graph_hash("2026-11-28T12:00:00Z")

    # Bad gen2 from the SAME producer@version closes 12 of 17 edges -> held
    evs_5 = [make_ev(i, unit_urn, "2026-11-28T12:10:00Z") for i in range(5)]
    g2 = publisher.coordinator.reserve(route, unit_urn, same_prod, "req-single-2")
    m2 = publisher.publish(
        UnitSnapshot.build(unit_urn, same_prod, g2, "2026-11-28T12:10:00Z", "2026-11-28T12:10:00Z", evs_5),
        route,
        "req-single-2",
        unit_revision=evs_5[0]["unit"],
    )
    with pytest.raises(ReviewRequired):
        pipeline.process_snapshot(m2, recorded_at="2026-11-28T12:10:05Z")
    assert len(pipeline.pending_snapshot_holds()) == 1

    # Also test that metrics_after reflects real pending count when >1 hold exists
    evs_12_u2 = [make_ev(i, unit_urn_2, "2026-11-28T12:02:00Z") for i in range(12)]
    g1_u2 = publisher.coordinator.reserve(route, unit_urn_2, same_prod, "req-u2-1")
    m1_u2 = publisher.publish(
        UnitSnapshot.build(unit_urn_2, same_prod, g1_u2, "2026-11-28T12:02:00Z", "2026-11-28T12:02:00Z", evs_12_u2),
        route,
        "req-u2-1",
        unit_revision=evs_12_u2[0]["unit"],
    )
    pipeline.process_snapshot(m1_u2, recorded_at="2026-11-28T12:02:05Z")
    baseline_with_u2 = pipeline.engine.graph_hash("2026-11-28T12:02:00Z")

    evs_1_u2 = [make_ev(0, unit_urn_2, "2026-11-28T12:12:00Z")]
    g2_u2 = publisher.coordinator.reserve(route, unit_urn_2, same_prod, "req-u2-2")
    m2_u2 = publisher.publish(
        UnitSnapshot.build(unit_urn_2, same_prod, g2_u2, "2026-11-28T12:12:00Z", "2026-11-28T12:12:00Z", evs_1_u2),
        route,
        "req-u2-2",
        unit_revision=evs_1_u2[0]["unit"],
    )
    with pytest.raises(ReviewRequired):
        pipeline.process_snapshot(m2_u2, recorded_at="2026-11-28T12:12:05Z")
    assert len(pipeline.pending_snapshot_holds()) == 2

    runbooks = load_runbooks_catalog()
    alm04 = next(a for a in load_alarms_catalog()["alarms"] if a["id"] == "ALM-04")
    res1 = execute_runbook_step(
        "RB-04",
        "step-2",
        {"pipeline": pipeline, "hold_resolution_mode": "reject", "quarantine_log": resolved / "q1.json"},
        runbooks_catalog=runbooks,
    )
    assert res1["restored"] is False
    assert res1["metrics_after"]["lineage.archive.pending_snapshot_holds"] == 1
    assert res1["metrics_after"]["lineage.merge.mass_close_holds"] == 1
    assert evaluate_alarm(alm04, res1["metrics_after"], detection_seconds=1.0)["state"] == "ALARM"
    assert len(pipeline.pending_snapshot_holds()) == 1

    res2 = execute_runbook_step(
        "RB-04",
        "step-2",
        {"pipeline": pipeline, "hold_resolution_mode": "reject", "quarantine_log": resolved / "q2.json"},
        runbooks_catalog=runbooks,
    )
    assert res2["restored"] is True
    assert res2["metrics_after"]["lineage.archive.pending_snapshot_holds"] == 0
    assert res2["metrics_after"]["lineage.merge.mass_close_holds"] == 0
    assert evaluate_alarm(alm04, res2["metrics_after"], detection_seconds=1.0)["state"] == "OK"
    assert len(pipeline.pending_snapshot_holds()) == 0
    assert res2["clean_graph_hash"] == baseline_with_u2
    assert len(pipeline.engine.snapshot()) == 29
    assert baseline_hash != baseline_with_u2


def test_real_infra_neptune_arn_and_vpc_s3_prefix_list_fixes() -> None:
    eks_parsed = parse_hcl_file(INFRA / "modules" / "platform" / "eks_irsa" / "main.tf")
    id_doc = next(
        b for b in eks_parsed["blocks"]
        if b.kind == "data" and b.labels == ["aws_iam_policy_document", "identity_resolver"]
    )
    deny_stmt = next(s for s in id_doc.blocks if s.attributes.get("effect") == "Deny")
    deny_resources = [str(r) for r in deny_stmt.attributes["resources"]]
    assert any("local.neptune_db_arn" in r for r in deny_resources)
    assert not any("var.neptune_cluster_arn" in r for r in deny_resources)

    vpc_parsed = parse_hcl_file(INFRA / "modules" / "platform" / "vpc" / "main.tf")
    prefix_lists = [
        b for b in vpc_parsed["blocks"]
        if b.kind == "data" and b.labels == ["aws_prefix_list", "s3"]
    ]
    assert len(prefix_lists) == 1
    s3_egress = [
        b for b in vpc_parsed["blocks"]
        if b.kind == "resource" and b.labels == ["aws_vpc_security_group_egress_rule", "eks_services_to_s3_vpce"]
    ]
    assert len(s3_egress) == 1
    assert "data.aws_prefix_list.s3.id" in str(s3_egress[0].attributes["prefix_list_id"])


@pytest.mark.parametrize(
    ("case_id", "tf_snippet", "expected_substr"),
    [
        (
            "n8_iam_role_inline_policy",
            '''
resource "aws_iam_role" "bad_inline" {
  name = "bad_inline"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = []
  })
  inline_policy {
    name = "bad"
    policy = jsonencode({
      Version = "2012-10-17"
      Statement = [{ Effect = "Allow", Action = ["*:*"], Resource = ["*"] }]
    })
  }
}
''',
            "wildcard action",
        ),
        (
            "n8b_iam_user_and_group_policy",
            '''
resource "aws_iam_user_policy" "bad_user" {
  name = "bad_user"
  user = "ci"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["s3:GetObject"], Resource = ["*"] }]
  })
}
''',
            "wildcard '*'",
        ),
        (
            "n4_bedrock_string_not_equals_vpce",
            '''
resource "aws_iam_role_policy" "bad_bedrock_not_eq" {
  name = "bad_bedrock_not_eq"
  role = "r"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = ["bedrock:InvokeModel"]
      Resource  = ["arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-3-5-sonnet-20241022-v2:0"]
      Condition = { StringNotEquals = { "aws:SourceVpce" = "vpce-fake" } }
    }]
  })
}
''',
            "aws:SourceVpce",
        ),
        (
            "n4b_bedrock_vpce_wildcard_value",
            '''
data "aws_iam_policy_document" "bad_bedrock_vpce_star" {
  statement {
    effect    = "Allow"
    actions   = ["bedrock:InvokeModel"]
    resources = ["arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-3-5-sonnet-20241022-v2:0"]
    condition {
      test     = "StringEquals"
      variable = "aws:SourceVpce"
      values   = ["*"]
    }
  }
}
''',
            "aws:SourceVpce",
        ),
        (
            "n4c_bedrock_vpce_prefix_wildcard_value",
            '''
data "aws_iam_policy_document" "bad_bedrock_vpce_prefix_star" {
  statement {
    effect    = "Allow"
    actions   = ["bedrock:InvokeModel"]
    resources = ["arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-3-5-sonnet-20241022-v2:0"]
    condition {
      test     = "StringEquals"
      variable = "aws:SourceVpce"
      values   = ["vpce-*"]
    }
  }
}
''',
            "aws:SourceVpce",
        ),
        (
            "n5_bedrock_partial_wildcard_model",
            '''
data "aws_iam_policy_document" "bad_bedrock_partial_model" {
  statement {
    effect    = "Allow"
    actions   = ["bedrock:InvokeModel"]
    resources = ["arn:aws:bedrock:us-east-1::foundation-model/anthropic.*"]
    condition {
      test     = "StringEquals"
      variable = "aws:SourceVpce"
      values   = ["vpce-0123456789abcdef0"]
    }
  }
}
''',
            "Bedrock InvokeModel",
        ),
        (
            "n2_shared_kms_and_role_policy_doc",
            '''
data "aws_iam_policy_document" "shared_kms" {
  statement {
    effect    = "Allow"
    actions   = ["kms:Decrypt"]
    resources = ["*"]
  }
}

resource "aws_kms_key" "k2" {
  description             = "k2"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  multi_region            = false
  policy                  = data.aws_iam_policy_document.shared_kms.json
}

resource "aws_iam_role_policy" "role_uses_kms_doc" {
  name   = "role_uses_kms_doc"
  role   = "r"
  policy = data.aws_iam_policy_document.shared_kms.json
}
''',
            "wildcard '*'",
        ),
        (
            "n11_hybrid_credential_greedy_regex",
            '''
locals {
  master_password = "${var.prefix}HardcodedSecret123${var.suffix}"
}
''',
            "master_password",
        ),
    ],
)
def test_policy_check_iter3_hardening_regression(
    tmp_path: Path, case_id: str, tf_snippet: str, expected_substr: str
) -> None:
    proj = tmp_path / case_id
    _write_minimal_valid_tf_baseline(proj)
    assert check_infra_policies(proj) == []

    (proj / "negative.tf").write_text(tf_snippet, encoding="utf-8")
    findings = check_infra_policies(proj)
    assert findings, f"Expected finding for {case_id}, got 0 findings"
    assert any(expected_substr in f for f in findings), f"{case_id} findings={findings}"


def test_validate_approvals_iter3_unicode_and_bot_tokens() -> None:
    plan_text = (INFRA / "approvals" / "records" / "example-platform-dev-initial.plan.txt").read_text(encoding="utf-8")
    record = json.loads(
        (INFRA / "approvals" / "records" / "example-platform-dev-initial.json").read_text(encoding="utf-8")
    )

    for bad_name in (
        "Priya\u200bNatarajan",
        "Priya\u202eNatarajan",
        "Priya\x85Natarajan",
        "Priya\u2028Natarajan",
        "Priya\u2029Natarajan",
        "Renovate",
        "Dependabot",
        "Devin",
        "AutoApprove",
    ):
        assert verify_approval_for_plan(plan_text, {**record, "approver_name": bad_name}), (
            f"Should reject approver_name {bad_name!r}"
        )

    assert verify_approval_for_plan(plan_text, {**record, "approver_email": "autoapprove@example.com"})
    assert verify_approval_for_plan(plan_text, {**record, "approver_email": "Priya\u200b@example.com"})

    # Positive human controls remain accepted
    for good_name, good_email in (
        ("Priya Natarajan", "priya.natarajan@example.com"),
        ("Rob O'Connor", "rob.oconnor@example.com"),
    ):
        assert verify_approval_for_plan(
            plan_text, {**record, "approver_name": good_name, "approver_email": good_email}
        ) == []


def test_mass_close_hold_release_mode_keeps_alm04_in_alarm_on_1_of_2_holds(tmp_path: Path) -> None:
    resolved = tmp_path.resolve()
    archive = EventArchive(resolved / "archive")
    store = InMemoryBoltStore(available=True)
    snap_root = resolved / "snaps"
    publisher = SnapshotPublisher(snap_root)
    pipeline = RuntimePipeline(archive, store, snapshot_root=snap_root)

    route = {"repository": "org/accounting", "stage": "merged", "pr": None}
    prod = "lineage-extractors/ef-core-orm@0.1.0"

    def make_ev(i: int, u: str, at: str) -> dict:
        return prepare_event(
            {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": at,
                "producer": prod,
                "unit": {
                    "urn": u,
                    "contentHash": "sha256:" + ("a" * 64),
                    "inputSchemaHash": "sha256:" + ("b" * 64),
                    "commit": "c" * 40,
                },
                "edge": {
                    "type": "DERIVES",
                    "from": {"namespace": "pg://prod", "name": f"public.src_{u.rsplit('/', 1)[-1]}"},
                    "to": {"namespace": "pg://prod", "name": f"public.dst_{u.rsplit('/', 1)[-1]}"},
                    "elements": [
                        {
                            "from": f"c{i}",
                            "to": f"c{i}",
                            "class": "DIRECT",
                            "subtype": "IDENTITY",
                            "exprHash": "sha256:" + ("d" * 64),
                        }
                    ],
                },
                "evidence": {
                    "source": "ci_static",
                    "runtime": False,
                    "observedAt": at,
                    "rawRef": f"archive://ci_static/{u}/{i}",
                    "replaces": "unit",
                },
            }
        )

    for idx, unit_name in enumerate(("u1.cs", "u2.cs")):
        u_urn = f"unit://git/org/accounting/src/{unit_name}"
        evs_15 = [make_ev(i, u_urn, f"2026-11-28T12:0{idx}:00Z") for i in range(15)]
        g1 = publisher.coordinator.reserve(route, u_urn, prod, f"req-{idx}-1")
        m1 = publisher.publish(
            UnitSnapshot.build(u_urn, prod, g1, f"2026-11-28T12:0{idx}:00Z", f"2026-11-28T12:0{idx}:00Z", evs_15),
            route,
            f"req-{idx}-1",
            unit_revision=evs_15[0]["unit"],
        )
        pipeline.process_snapshot(m1, recorded_at=f"2026-11-28T12:0{idx}:05Z")

        evs_2 = [make_ev(i, u_urn, f"2026-11-28T12:1{idx}:00Z") for i in range(2)]
        g2 = publisher.coordinator.reserve(route, u_urn, prod, f"req-{idx}-2")
        m2 = publisher.publish(
            UnitSnapshot.build(u_urn, prod, g2, f"2026-11-28T12:1{idx}:00Z", f"2026-11-28T12:1{idx}:00Z", evs_2),
            route,
            f"req-{idx}-2",
            unit_revision=evs_2[0]["unit"],
        )
        with pytest.raises(ReviewRequired):
            pipeline.process_snapshot(m2, recorded_at=f"2026-11-28T12:1{idx}:05Z")

    assert len(pipeline.pending_snapshot_holds()) == 2
    runbooks = load_runbooks_catalog()
    alm04 = next(a for a in load_alarms_catalog()["alarms"] if a["id"] == "ALM-04")

    res1 = execute_runbook_step(
        "RB-04",
        "step-2",
        {
            "pipeline": pipeline,
            "hold_resolution_mode": "release",
            "owner_action_id": "owner-approval-u1",
            "release_recorded_at": "2026-11-28T12:20:00Z",
        },
        runbooks_catalog=runbooks,
    )
    assert res1["restored"] is False
    assert res1["metrics_after"]["lineage.merge.mass_close_holds"] == 1
    assert res1["metrics_after"]["lineage.archive.pending_snapshot_holds"] == 1
    assert evaluate_alarm(alm04, res1["metrics_after"], detection_seconds=1.0)["state"] == "ALARM"

    res2 = execute_runbook_step(
        "RB-04",
        "step-2",
        {
            "pipeline": pipeline,
            "hold_resolution_mode": "release",
            "owner_action_id": "owner-approval-u2",
            "release_recorded_at": "2026-11-28T12:21:00Z",
        },
        runbooks_catalog=runbooks,
    )
    assert res2["restored"] is True
    assert res2["metrics_after"]["lineage.merge.mass_close_holds"] == 0
    assert res2["metrics_after"]["lineage.archive.pending_snapshot_holds"] == 0
    assert evaluate_alarm(alm04, res2["metrics_after"], detection_seconds=1.0)["state"] == "OK"
