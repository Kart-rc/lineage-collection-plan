"""Unit and integration tests for WP-30 incremental invalidation & schema fanout."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import time

from jsonschema import Draft202012Validator, FormatChecker
import pytest

from lineage.config import repository_root, schema
from lineage.invalidate import (
    InvalidationPlan,
    SchemaDependencyIndex,
    build_schema_dependency_index,
    handle_schema_change,
    invalidate_on_schema_change,
    invalidate_readers,
    plan_invalidation,
    select_units_to_extract,
)
from lineage.plugins import ExtractContext, InputRef, PluginRegistry, RepoView, UnitRef


def _git_repo(tmp_path: Path, files: dict[str, str], *, existing: Path | None = None, msg: str = "commit") -> tuple[Path, str]:
    repo = existing or (tmp_path / "repo")
    if existing is None:
        repo.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True, capture_output=True)
        subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    for rel, content in files.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", msg], cwd=repo, check=True, capture_output=True)
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
    return repo, sha


def test_in1_unchanged_units_never_reextracted(tmp_path: Path) -> None:
    fixtures = repository_root() / "fixtures" / "otel-demo-3.1.0"
    dbt_yaml = (fixtures / "onboarding" / "otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    repo_dir, commit = _git_repo(
        tmp_path,
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_orders.sql": "select order_id from orders\n",
        },
        msg="initial",
    )
    state_dir = tmp_path / "state"
    first = plan_invalidation(repo_dir, commit, state_dir=state_dir)
    second = select_units_to_extract(repo_dir, commit, state_dir=state_dir)
    assert len(first) >= 1
    assert second == []


def test_c1_proto_edit_reextracts_proto_and_dependents_never_ad(tmp_path: Path) -> None:
    fixtures = repository_root() / "fixtures" / "otel-demo-3.1.0"
    onboarding = (fixtures / "onboarding" / "opentelemetry-demo.lineage.yaml").read_text(encoding="utf-8")
    repo_dir, base_sha = _git_repo(
        tmp_path,
        {
            ".lineage.yaml": onboarding,
            "pb/demo.proto": 'syntax = "proto3";\nmessage Address { int32 zip_code = 5; }\n',
            "src/checkout/main.go": "package checkout\n// uses Address.zip_code\n",
            "src/ad/Main.java": "class Main {}\n",
        },
        msg="base",
    )
    state_dir = tmp_path / "state"
    initial = plan_invalidation(repo_dir, base_sha, state_dir=state_dir)
    assert initial

    _, c1_sha = _git_repo(
        tmp_path,
        {"pb/demo.proto": 'syntax = "proto3";\nmessage Address { string zip_code = 5; }\n'},
        existing=repo_dir,
        msg="c1 retype zip_code",
    )
    to_extract = plan_invalidation(repo_dir, c1_sha, base_commit=base_sha, state_dir=state_dir)
    paths = {u.path for u in to_extract}
    assert "pb/demo.proto" in paths
    assert "src/checkout" in paths
    assert "src/ad" not in paths

    # Repeat call at same commit extracts zero units
    assert plan_invalidation(repo_dir, c1_sha, state_dir=state_dir) == []


def test_extractor_version_bump_invalidates_only_upgraded_extractor(tmp_path: Path) -> None:
    class DummyExt:
        def __init__(self, name: str, version: str) -> None:
            self.name = name
            self.version = version
            self.technologies = frozenset({name})

        def detect(self, repo: RepoView, paths: list[str]) -> list[UnitRef]:
            repo_name = repo.config["repository"]
            return [
                UnitRef(f"unit://git/{repo_name}/{p}", p, repo.files(p), p.split("/")[-1], "services", "test")
                for p in paths
            ]

        def inputs(self, unit: UnitRef) -> list[InputRef]:
            return []

        def extract(self, unit: UnitRef, ctx: ExtractContext):
            return iter([])

    cfg = (
        "version: 1\nrepository: demo\nenvironment: test\nowner: team-platform\n"
        "services:\n"
        "  - {name: svc-a, path: svc_a, extractors: [go-assembly]}\n"
        "  - {name: svc-b, path: svc_b, extractors: [kotlin-fields]}\n"
    )
    repo_dir, sha = _git_repo(
        tmp_path,
        {".lineage.yaml": cfg, "svc_a/a.txt": "a\n", "svc_b/b.txt": "b\n"},
    )
    reg_v1 = PluginRegistry()
    reg_v1._plugins = {
        "go-assembly": DummyExt("go-assembly", "0.1.0"),
        "kotlin-fields": DummyExt("kotlin-fields", "0.1.0"),
    }
    state_dir = tmp_path / "state"
    plan1 = plan_invalidation(repo_dir, sha, state_dir=state_dir, registry=reg_v1, return_plan=True)
    assert isinstance(plan1, InvalidationPlan)
    assert len(plan1.units_to_extract) == 2

    reg_v2 = PluginRegistry()
    reg_v2._plugins = {
        "go-assembly": DummyExt("go-assembly", "0.2.0"),
        "kotlin-fields": DummyExt("kotlin-fields", "0.1.0"),
    }
    re_extract = plan_invalidation(repo_dir, sha, state_dir=state_dir, registry=reg_v2)
    assert [u.path for u in re_extract] == ["svc_a"]


def test_in3_cold_schema_dependency_index_and_ddl_select_star_fanout(tmp_path: Path) -> None:
    fixtures = repository_root() / "fixtures" / "otel-demo-3.1.0"
    dbt_yaml = (fixtures / "onboarding" / "otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    stg_shipping_sql = (fixtures / "dbt" / "models" / "staging" / "stg_shipping.sql").read_text(encoding="utf-8")
    sources_yml = (fixtures / "dbt" / "models" / "staging" / "sources.yml").read_text(encoding="utf-8")

    repo_dir, base_sha = _git_repo(
        tmp_path,
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql": stg_shipping_sql,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/sources.yml": sources_yml,
            "src/postgresql/init.sql": "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT);\n",
        },
        msg="before ddl",
    )
    _, head_sha = _git_repo(
        tmp_path,
        {
            "src/postgresql/init.sql": (
                "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT, delivery_window TEXT);\n"
            )
        },
        existing=repo_dir,
        msg="add delivery_window",
    )

    # Cold call with no prior plan_invalidation
    affected = invalidate_on_schema_change(
        repo_dir,
        head_sha,
        base_commit=base_sha,
        schema_urn="postgres://astronomy-db/astronomy_db.accounting.shipping",
        state_dir=tmp_path / "cold-state",
    )
    assert any("stg_shipping" in str(item) for item in affected)

    # Also verify SchemaDependencyIndex directly
    repo = RepoView.from_git(repo_dir, head_sha)
    idx = build_schema_dependency_index(
        RepoView(
            commit=repo.commit,
            timestamp=repo.timestamp,
            _files=repo._files,
            config={
                "version": 1,
                "repository": "lineage-collection-plan",
                "environment": "otel-demo",
                "projects": [{"kind": "dbt", "path": "fixtures/otel-demo-3.1.0/dbt", "target": "twin"}],
            },
        )
    )
    assert isinstance(idx, SchemaDependencyIndex)
    assert "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql" in idx.select_star_models
    assert idx.models_for_dataset("postgres://astronomy-db/astronomy_db.accounting.shipping") == [
        "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql"
    ]


def test_in3_handle_schema_change_without_repo_dir_emits_valid_v2_events() -> None:
    validator = Draft202012Validator(
        schema("factory/specs/evidence/interfaces/envelope-v2.schema.json"),
        format_checker=FormatChecker(),
    )
    result = invalidate_readers(
        dataset="postgres://astronomy-db/astronomy_db.accounting.shipping",
        added_columns=["delivery_window"],
        readers=["unit://git/otel-orders-dbt/dbt"],
    )
    assert result["change_event"]["eventType"] == "CHANGE_EVENT"
    assert result["change_event"]["change"]["kind"] == "schema_change"
    validator.validate(result["change_event"])

    events = result["events"]
    assert events
    for ev in events:
        validator.validate(ev)
    assert any(
        "delivery_window" in json.dumps(ev) and "stg_shipping" in json.dumps(ev)
        for ev in events
    )


def test_in3_handle_schema_change_with_repo_dir(tmp_path: Path) -> None:
    validator = Draft202012Validator(
        schema("factory/specs/evidence/interfaces/envelope-v2.schema.json"),
        format_checker=FormatChecker(),
    )
    fixtures = repository_root() / "fixtures" / "otel-demo-3.1.0"
    dbt_yaml = (fixtures / "onboarding" / "otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    stg_shipping_sql = (fixtures / "dbt" / "models" / "staging" / "stg_shipping.sql").read_text(encoding="utf-8")
    sources_yml = (fixtures / "dbt" / "models" / "staging" / "sources.yml").read_text(encoding="utf-8")
    repo_dir, sha = _git_repo(
        tmp_path,
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql": stg_shipping_sql,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/sources.yml": sources_yml,
            "src/postgresql/init.sql": "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT);\n",
        },
    )
    result = handle_schema_change(
        dataset="postgres://astronomy-db/astronomy_db.accounting.shipping",
        added_columns=["delivery_window"],
        repo_dir=repo_dir,
        commit=sha,
    )
    validator.validate(result["change_event"])
    for ev in result["events"]:
        validator.validate(ev)
    assert any(
        "delivery_window" in json.dumps(ev) and "stg_shipping" in json.dumps(ev)
        for ev in result["events"]
    )


def test_in10_invalidation_p95_within_15_minutes(tmp_path: Path) -> None:
    fixtures = repository_root() / "fixtures" / "otel-demo-3.1.0"
    dbt_yaml = (fixtures / "onboarding" / "otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    stg_shipping_sql = (fixtures / "dbt" / "models" / "staging" / "stg_shipping.sql").read_text(encoding="utf-8")
    sources_yml = (fixtures / "dbt" / "models" / "staging" / "sources.yml").read_text(encoding="utf-8")
    repo_dir, base_sha = _git_repo(
        tmp_path,
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql": stg_shipping_sql,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/sources.yml": sources_yml,
            "src/postgresql/init.sql": "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT);\n",
        },
    )
    _, head_sha = _git_repo(
        tmp_path,
        {"src/postgresql/init.sql": "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT, delivery_window TEXT);\n"},
        existing=repo_dir,
        msg="add col",
    )

    durations: list[float] = []
    for idx in range(5):
        t0 = time.monotonic()
        invalidate_on_schema_change(
            repo_dir,
            head_sha,
            base_commit=base_sha,
            schema_urn="postgres://astronomy-db/astronomy_db.accounting.shipping",
            state_dir=tmp_path / f"state-{idx}",
        )
        handle_schema_change(
            dataset="postgres://astronomy-db/astronomy_db.accounting.shipping",
            added_columns=["delivery_window"],
        )
        durations.append(time.monotonic() - t0)

    durations.sort()
    p95 = durations[int(0.95 * (len(durations) - 1))]
    assert p95 <= 15 * 60


def test_proto_service_and_message_invalidate_and_fragment_urn_lookup(tmp_path: Path) -> None:
    fixtures = repository_root() / "fixtures" / "otel-demo-3.1.0"
    onboarding = (fixtures / "onboarding" / "opentelemetry-demo.lineage.yaml").read_text(encoding="utf-8")
    proto_src = (
        'syntax = "proto3";\n'
        "package oteldemo;\n"
        "message Address {\n"
        "  string zip_code = 5;\n"
        "}\n"
        "message OrderResult {\n"
        "  string order_id = 1;\n"
        "  Address shipping_address = 2;\n"
        "}\n"
        "service CheckoutService {\n"
        "  rpc PlaceOrder(OrderResult) returns (OrderResult);\n"
        "}\n"
    )
    repo_dir, sha = _git_repo(
        tmp_path,
        {
            ".lineage.yaml": onboarding,
            "pb/demo.proto": proto_src,
            "src/checkout/main.go": "package checkout\n",
        },
        msg="proto with service and message",
    )

    affected = invalidate_on_schema_change(
        repo_dir,
        sha,
        schema_urn="kafka://otel-demo/orders#shipping_address.zip_code",
        state_dir=tmp_path / "state",
    )
    assert any(u.path == "pb/demo.proto" for u in affected)

    repo = RepoView.from_git(repo_dir, sha)
    cfg = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "services": [{"name": "checkout", "path": "src/checkout", "language": "go", "extractors": ["go-assembly"]}],
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    idx = build_schema_dependency_index(
        RepoView(commit=repo.commit, timestamp=repo.timestamp, _files=repo._files, config=cfg)
    )
    base_paths = [u.path for u in idx.units_for_dataset("kafka://otel-demo/orders")]
    frag_paths = [
        u.path for u in idx.units_for_dataset("kafka://otel-demo/orders#shipping_address.zip_code")
    ]
    api_frag_paths = [
        u.path
        for u in idx.units_for_dataset(
            "api://otel-demo/checkout/PlaceOrder/request#shipping_address.zip_code"
        )
    ]
    assert "pb/demo.proto" in base_paths
    assert frag_paths == base_paths
    assert "pb/demo.proto" in api_frag_paths


def test_handle_schema_change_removed_and_retyped_columns_with_repo_dir(tmp_path: Path) -> None:
    validator = Draft202012Validator(
        schema("factory/specs/evidence/interfaces/envelope-v2.schema.json"),
        format_checker=FormatChecker(),
    )
    fixtures = repository_root() / "fixtures" / "otel-demo-3.1.0"
    dbt_yaml = (fixtures / "onboarding" / "otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    stg_shipping_sql = (fixtures / "dbt" / "models" / "staging" / "stg_shipping.sql").read_text(encoding="utf-8")
    sources_yml = (fixtures / "dbt" / "models" / "staging" / "sources.yml").read_text(encoding="utf-8")
    init_sql = (
        "CREATE TABLE accounting.orderitem (order_id TEXT);\n"
        "CREATE TABLE accounting.shipping (order_id TEXT, state TEXT, zip_code TEXT);\n"
    )
    repo_dir, sha = _git_repo(
        tmp_path,
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql": stg_shipping_sql,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/sources.yml": sources_yml,
            "src/postgresql/init.sql": init_sql,
        },
        msg="initial shipping ddl",
    )

    removed_res = handle_schema_change(
        dataset="postgres://astronomy-db/astronomy_db.accounting.shipping",
        removed_columns=["state"],
        repo_dir=repo_dir,
        commit=sha,
    )
    validator.validate(removed_res["change_event"])
    assert removed_res["change_event"]["change"]["from"] == "removed:state"
    assert removed_res["events"]
    emitted_cols: set[str] = set()
    for ev in removed_res["events"]:
        validator.validate(ev)
        for elem in ev.get("edge", {}).get("elements", []):
            emitted_cols.add(elem["from"])
            emitted_cols.add(elem["to"])
    assert "state" not in emitted_cols
    assert {"order_id", "zip_code"}.issubset(emitted_cols)

    retyped_res = handle_schema_change(
        dataset="postgres://astronomy-db/astronomy_db.accounting.shipping",
        retyped_columns={"zip_code": ("TEXT", "VARCHAR(16)")},
        repo_dir=repo_dir,
        commit=sha,
    )
    validator.validate(retyped_res["change_event"])
    assert retyped_res["change_event"]["change"]["from"] == "zip_code:TEXT"
    assert retyped_res["change_event"]["change"]["to"] == "zip_code:VARCHAR(16)"
    assert retyped_res["events"]
    for ev in retyped_res["events"]:
        validator.validate(ev)
