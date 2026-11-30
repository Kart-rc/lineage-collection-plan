"""Tests for Wave 2 Stream & ML Complement Extractors (WP-22 pyflink, WP-25 feast & mlflow)."""
from __future__ import annotations

import json
import platform
import shutil
import subprocess
import time
from pathlib import Path

import pytest
import yaml

from lineage.ci import _finalize_events, _hash_files, read_config
from lineage.config import repository_root
from lineage.evidence import prepare_event
from lineage.extractors.features import (
    WindowMetadata,
    extract_windows,
    feast_conformance_fixture,
    feast_extractor,
    mlflow_conformance_fixture,
    mlflow_extractor,
)
from lineage.extractors.stream import conformance_fixture as pyflink_conformance_fixture
from lineage.extractors.stream import extractor as pyflink_extractor
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.plugins import (
    ExtractContext,
    InputRef,
    RepoView,
    UnitRef,
    canonical,
    check_conformance,
    digest,
)
from lineage.urn import parse as parse_urn

COMPLEMENT_DIR = repository_root() / "fixtures" / "complement"
GOLDEN_PATH = COMPLEMENT_DIR / "golden.json"
SAMPLE_DIR = COMPLEMENT_DIR / "fraud_detection_sample"
EXTERNAL_REPO = Path("/tmp/lineage-external-repos/Fraud-Detection-using-MLOps")
EXTERNAL_COMMIT = "d1692f9"


def _repo_from_directory(root: Path) -> RepoView:
    files: dict[str, bytes] = {}
    for item in sorted(root.rglob("*")):
        if item.is_file():
            rel = item.relative_to(root).as_posix()
            files[rel] = item.read_bytes()
    return RepoView(
        commit="a" * 40,
        timestamp="2026-11-28T12:00:00Z",
        _files=files,
        config={"repository": "fraud-detection", "environment": "fraud-detection"},
    )


def _flatten_events(events: list[dict]) -> set[tuple[str, str, str, str]]:
    """Flatten envelope-v2 DERIVES events into (from_urn, to_urn, class, subtype) tuples."""
    tuples: set[tuple[str, str, str, str]] = set()
    for ev in events:
        edge = ev["edge"]
        if edge["type"] != "DERIVES" or not edge.get("elements"):
            continue
        from_ds = f"{edge['from']['namespace']}/{edge['from']['name']}"
        to_ds = f"{edge['to']['namespace']}/{edge['to']['name']}"
        for el in edge["elements"]:
            from_urn = f"{from_ds}#{el['from']}" if el.get("from") else from_ds
            to_urn = f"{to_ds}#{el['to']}" if el.get("to") else to_ds
            tuples.add((from_urn, to_urn, el["class"], el["subtype"]))
    return tuples


def _golden_tuples(entries: list[dict]) -> set[tuple[str, str, str, str]]:
    return {(e["from"], e["to"], e["class"], e["subtype"]) for e in entries}


def _non_seccomp_conformance(plugin, fixture) -> dict[str, bool]:
    """Run all non-Linux-seccomp conformance checks directly (golden, determinism, metamorphic, opaque, schema, budget)."""
    t0 = time.monotonic()
    runs = [list(plugin.extract(fixture.unit, ExtractContext(fixture.repo, time.monotonic() + fixture.deadline_seconds))) for _ in range(3)]
    variants = [
        list(plugin.extract(fixture.unit, ExtractContext(repo, time.monotonic() + fixture.deadline_seconds)))
        for repo in (fixture.reformatted, fixture.renamed)
    ]
    unreadable = list(plugin.extract(fixture.unreadable, ExtractContext(fixture.repo, time.monotonic() + fixture.deadline_seconds)))
    elapsed = time.monotonic() - t0

    for ev_list in runs + variants + [unreadable]:
        for ev in ev_list:
            assert "weight" not in ev.get("evidence", {}), "extractor must not set evidence.weight"
            assert "runtime" not in ev.get("evidence", {}), "extractor must not set evidence.runtime"
            prepared = prepare_event(ev)
            assert prepared["evidence"]["weight"] == 0.6
            assert prepared["evidence"]["runtime"] is False

    edges = {canonical(ev["edge"]) for ev in runs[0]}
    golden = {canonical(edge) for edge in fixture.expected_edges}
    precision = len(edges & golden) / len(edges) if edges else float(not golden)
    recall = len(edges & golden) / len(golden) if golden else float(not edges)

    return {
        "schema": True,
        "determinism": len({canonical(ev_list) for ev_list in runs}) == 1,
        "golden": precision >= fixture.minimum_precision and recall >= fixture.minimum_recall,
        "metamorphic": all({canonical(ev["edge"]) for ev in ev_list} == edges for ev_list in variants),
        "opaque": bool(unreadable) and all(bool(ev.get("edge", {}).get("opaque")) for ev in unreadable),
        "budget": elapsed <= fixture.deadline_seconds,
    }


def _assert_all_events_valid_v2(events: list[dict]) -> None:
    assert events
    for ev in events:
        assert "weight" not in ev.get("evidence", {})
        assert "runtime" not in ev.get("evidence", {})
        assert ev["evidence"]["source"] == "ci_static"
        assert ev["evidence"]["replaces"] == "unit"
        assert ev["unit"]["urn"].startswith("unit://")
        prepared = prepare_event(ev)
        assert prepared["evidence"]["weight"] == 0.60
        assert prepared["evidence"]["runtime"] is False
        edge = prepared["edge"]
        parse_urn(f"{edge['from']['namespace']}/{edge['from']['name']}")
        parse_urn(f"{edge['to']['namespace']}/{edge['to']['name']}")
        for op in edge.get("opaque", []):
            assert "reason" in op
            assert "opaqueReason" not in op


# ---------------------------------------------------------------------------
# 1. Candidate golden fixture & citations
# ---------------------------------------------------------------------------


def test_complement_golden_metadata_and_sample_citations():
    assert GOLDEN_PATH.is_file()
    assert (SAMPLE_DIR / "LICENSE").is_file()
    assert "MIT License" in (SAMPLE_DIR / "LICENSE").read_text()

    golden = json.loads(GOLDEN_PATH.read_text())
    assert golden["status"] == "candidate_pending_G3_signoff"
    assert golden["source_repo"]["slug"] == "satyazm/Fraud-Detection-using-MLOps"
    assert golden["source_repo"]["commit"] == EXTERNAL_COMMIT
    assert golden["source_repo"]["license"] == "MIT"

    assert len(golden["pyflink_edges"]) == 19
    assert len(golden["feast_edges"]) == 11
    assert len(golden["mlflow_edges"]) == 21

    all_citations: list[dict] = []
    for section in ("pyflink_edges", "feast_edges", "mlflow_edges"):
        for entry in golden[section]:
            parse_urn(entry["from"])
            parse_urn(entry["to"])
            all_citations.append(entry["evidence"])
            if "streaming_evidence" in entry:
                all_citations.append(entry["streaming_evidence"])
    all_citations.extend(golden["streaming_pipeline"]["evidence"])
    all_citations.extend(golden["model_signature_evidence"])

    for cit in all_citations:
        target = SAMPLE_DIR / cit["path"]
        assert target.is_file(), f"Missing sample file {cit['path']}"
        lines = target.read_text().splitlines()
        idx = cit["line"] - 1
        assert 0 <= idx < len(lines), f"Line {cit['line']} out of range in {cit['path']}"
        assert cit["text"] in lines[idx], f"{cit['text']!r} not at {cit['path']}:{cit['line']}"


@pytest.mark.skipif(not EXTERNAL_REPO.is_dir(), reason="/tmp/lineage-external-repos/Fraud-Detection-using-MLOps not present")
def test_complement_golden_citations_match_external_repo():
    golden = json.loads(GOLDEN_PATH.read_text())
    citations: list[dict] = []
    for section in ("pyflink_edges", "feast_edges", "mlflow_edges"):
        for entry in golden[section]:
            citations.append(entry["evidence"])
            if "streaming_evidence" in entry:
                citations.append(entry["streaming_evidence"])
    citations.extend(golden["streaming_pipeline"]["evidence"])
    citations.extend(golden["model_signature_evidence"])

    for cit in citations:
        target = EXTERNAL_REPO / cit["path"]
        assert target.is_file()
        lines = target.read_text().splitlines()
        assert cit["text"] in lines[cit["line"] - 1]


# ---------------------------------------------------------------------------
# 2. Accuracy >= 0.90 against golden.json (offline sample & /tmp clone)
# ---------------------------------------------------------------------------


def _verify_extractors_against_golden(repo: RepoView) -> None:
    golden = json.loads(GOLDEN_PATH.read_text())

    # PyFlink
    pf_units = pyflink_extractor.detect(repo, ["."])
    assert len(pf_units) == 1
    pf_events = list(pyflink_extractor.extract(pf_units[0], ExtractContext(repo, 2.0)))
    _assert_all_events_valid_v2(pf_events)
    pf_actual = _flatten_events(pf_events)
    pf_expected = _golden_tuples(golden["pyflink_edges"])
    pf_prec = len(pf_actual & pf_expected) / len(pf_actual)
    pf_rec = len(pf_actual & pf_expected) / len(pf_expected)
    assert pf_prec >= 0.90 and pf_rec >= 0.90

    # Feast
    fe_units = feast_extractor.detect(repo, ["."])
    assert len(fe_units) == 1
    fe_events = list(feast_extractor.extract(fe_units[0], ExtractContext(repo, 2.0)))
    _assert_all_events_valid_v2(fe_events)
    fe_actual = _flatten_events(fe_events)
    fe_expected = _golden_tuples(golden["feast_edges"])
    fe_prec = len(fe_actual & fe_expected) / len(fe_actual)
    fe_rec = len(fe_actual & fe_expected) / len(fe_expected)
    assert fe_prec >= 0.90 and fe_rec >= 0.90

    # MLflow
    ml_units = mlflow_extractor.detect(repo, ["."])
    assert len(ml_units) == 1
    ml_events = list(mlflow_extractor.extract(ml_units[0], ExtractContext(repo, 2.0)))
    _assert_all_events_valid_v2(ml_events)
    ml_actual = _flatten_events(ml_events)
    ml_expected = _golden_tuples(golden["mlflow_edges"])
    ml_prec = len(ml_actual & ml_expected) / len(ml_actual)
    ml_rec = len(ml_actual & ml_expected) / len(ml_expected)
    assert ml_prec >= 0.90 and ml_rec >= 0.90

    # MergeEngine acceptance check across all 3 hops via UnitSnapshot
    engine = MergeEngine()
    for plugin, unit_obj, ev_list in (
        (pyflink_extractor, pf_units[0], pf_events),
        (feast_extractor, fe_units[0], fe_events),
        (mlflow_extractor, ml_units[0], ml_events),
    ):
        prepared_list = [prepare_event(ev) for ev in ev_list]
        snap = UnitSnapshot.build(
            unit=unit_obj.urn,
            producer=f"lineage-extractors/{plugin.name}@{plugin.version}",
            generation=0,
            valid_at=repo.timestamp,
            recorded_at=repo.timestamp,
            events=prepared_list,
        )
        res = engine.replace_unit(snap)
        assert not res.held
    assert len(engine.snapshot()) == len(pf_expected) + len(fe_expected) + len(ml_expected)


def test_complement_accuracy_on_offline_sample():
    repo = _repo_from_directory(SAMPLE_DIR)
    _verify_extractors_against_golden(repo)


@pytest.mark.skipif(not EXTERNAL_REPO.is_dir(), reason="/tmp/lineage-external-repos/Fraud-Detection-using-MLOps not present")
def test_complement_accuracy_on_external_git_repo():
    repo = RepoView.from_git(
        EXTERNAL_REPO,
        EXTERNAL_COMMIT,
        config={"repository": "fraud-detection", "environment": "fraud-detection"},
    )
    _verify_extractors_against_golden(repo)


# ---------------------------------------------------------------------------
# 3. WP-22 PyFlink conformance, opaque fallback, SQLGlot, & invariance
# ---------------------------------------------------------------------------


def test_pyflink_metadata_and_conformance():
    assert pyflink_extractor.name == "pyflink"
    assert pyflink_extractor.version == "0.1.0"
    assert pyflink_extractor.technologies == frozenset({"pyflink", "python"})

    fixture = pyflink_conformance_fixture()
    assert fixture.minimum_precision >= 0.90
    assert fixture.minimum_recall >= 0.90
    assert 0 < fixture.deadline_seconds <= 5

    checks = _non_seccomp_conformance(pyflink_extractor, fixture)
    assert all(checks.values()), checks
    if platform.system() == "Linux":
        full = check_conformance(pyflink_extractor, fixture)
        assert all(full.values()), full


def test_pyflink_opaque_fallback_for_udf_datastream_and_dynamic_sql():
    code = (
        "from pyflink.datastream import MapFunction, StreamExecutionEnvironment\n"
        "from pyflink.datastream.connectors.kafka import KafkaSource\n"
        "from pyflink.table.udf import udf\n"
        "@udf(result_type='DOUBLE')\n"
        "def custom_risk_udf(amount):\n"
        "    return amount * 1.5\n"
        "class UnknownMapper(MapFunction):\n"
        "    def map(self, value):\n"
        "        return value.upper()\n"
        "def run(tbl_env, topic_name):\n"
        "    env = StreamExecutionEnvironment.get_execution_environment()\n"
        "    src = KafkaSource.builder().set_topics('payments').build()\n"
        "    stream = env.from_source(src, None, 'kafka')\n"
        "    stream.map(UnknownMapper()).filter(lambda x: len(x) > 0).print()\n"
        "    tbl_env.execute_sql(f'SELECT * FROM {topic_name}')\n"
    ).encode()
    repo = RepoView("d" * 40, "2026-11-28T00:00:00Z", {"jobs/opaque_job.py": code}, config={"repository": "demo", "environment": "prod"})
    units = pyflink_extractor.detect(repo, ["jobs"])
    assert len(units) == 1
    events = list(pyflink_extractor.extract(units[0], ExtractContext(repo, 2.0)))
    _assert_all_events_valid_v2(events)
    reasons = {op["reason"] for ev in events for op in ev["edge"].get("opaque", [])}
    assert {"UDF", "DATASTREAM_API", "DYNAMIC_SQL"} <= reasons
    # Never guesses columns on unparsed UDF/DataStream/Dynamic SQL
    assert all("elements" not in ev["edge"] for ev in events)


def test_pyflink_table_sql_via_sqlglot_and_select_star_opaque():
    static_sql_job = (
        "from pyflink.table import StreamTableEnvironment\n"
        "def run(t_env: StreamTableEnvironment):\n"
        "    t_env.execute_sql('''\n"
        "        INSERT INTO enriched_tx\n"
        "        SELECT t.amount + 1 AS adjusted_amount, COUNT(t.step) AS step_cnt\n"
        "        FROM transactions t\n"
        "        WHERE t.amount > 0\n"
        "        GROUP BY t.step\n"
        "    ''')\n"
    ).encode()
    repo = RepoView("e" * 40, "2026-11-28T00:00:00Z", {"jobs/sql_job.py": static_sql_job}, config={"repository": "demo", "environment": "prod"})
    units = pyflink_extractor.detect(repo, ["jobs"])
    assert len(units) == 1
    events = list(pyflink_extractor.extract(units[0], ExtractContext(repo, 2.0)))
    _assert_all_events_valid_v2(events)
    edge = events[0]["edge"]
    assert edge["from"] == {"namespace": "kafka://prod", "name": "transactions"}
    assert edge["to"] == {"namespace": "feast://prod", "name": "enriched_tx"}
    pairs = {(e["from"], e["to"], e["class"], e["subtype"]) for e in edge["elements"]}
    assert ("amount", "adjusted_amount", "DIRECT", "TRANSFORMATION") in pairs
    assert ("step", "step_cnt", "DIRECT", "AGGREGATION") in pairs
    assert ("amount", None, "INDIRECT", "FILTER") in pairs
    assert ("step", None, "INDIRECT", "GROUP_BY") in pairs

    star_sql_job = (
        "from pyflink.table import StreamTableEnvironment\n"
        "def run(t_env: StreamTableEnvironment):\n"
        "    t_env.execute_sql('INSERT INTO out_tbl SELECT * FROM raw_tbl')\n"
    ).encode()
    star_repo = RepoView("e" * 40, "2026-11-28T00:00:00Z", {"jobs/star.py": star_sql_job}, config={"repository": "demo", "environment": "prod"})
    star_units = pyflink_extractor.detect(star_repo, ["jobs"])
    star_events = list(pyflink_extractor.extract(star_units[0], ExtractContext(star_repo, 2.0)))
    _assert_all_events_valid_v2(star_events)
    assert star_events[0]["edge"]["opaque"][0]["reason"] == "DYNAMIC_SQL"


# ---------------------------------------------------------------------------
# 4. WP-25 Feast conformance, WINDOW subtype, & WindowMetadata sensitivity
# ---------------------------------------------------------------------------


def test_feast_metadata_and_conformance():
    assert feast_extractor.name == "feast"
    assert feast_extractor.version == "0.1.0"
    assert feast_extractor.technologies == frozenset({"feast", "python"})

    fixture = feast_conformance_fixture()
    assert fixture.minimum_precision >= 0.90
    assert fixture.minimum_recall >= 0.90
    checks = _non_seccomp_conformance(feast_extractor, fixture)
    assert all(checks.values()), checks
    if platform.system() == "Linux":
        full = check_conformance(feast_extractor, fixture)
        assert all(full.values()), full


def test_feast_aggregation_and_ttl_windows_and_exprhash_sensitivity():
    def make_repo(ttl_days: int, tw_hours: int, slide_minutes: int) -> tuple[RepoView, UnitRef]:
        src = (
            "from datetime import timedelta\n"
            "from feast import Aggregation, Entity, Field, FileSource, StreamFeatureView, ValueType\n"
            "from feast.types import Float64, Int64\n"
            "tx = Entity(name='transaction', join_keys=['transaction_id'], value_type=ValueType.STRING)\n"
            "src = FileSource(name='tx_src', path='data/tx.parquet', timestamp_field='event_timestamp')\n"
            "view = StreamFeatureView(\n"
            "    name='tx_rolling_features',\n"
            "    entities=[tx],\n"
            f"    ttl=timedelta(days={ttl_days}),\n"
            "    schema=[Field(name='amount_sum_1h', dtype=Float64)],\n"
            "    aggregations=[\n"
            f"        Aggregation(column='amount', function='sum', time_window=timedelta(hours={tw_hours}), slide_interval=timedelta(minutes={slide_minutes})),\n"
            "    ],\n"
            "    source=src,\n"
            ")\n"
        ).encode()
        repo = RepoView("1" * 40, "2026-11-28T00:00:00Z", {"feast_repo/defs.py": src}, config={"repository": "demo", "environment": "prod"})
        unit = feast_extractor.detect(repo, ["feast_repo"])[0]
        return repo, unit

    repo_a, unit_a = make_repo(ttl_days=30, tw_hours=1, slide_minutes=5)
    repo_b, unit_b = make_repo(ttl_days=90, tw_hours=2, slide_minutes=5)

    events_a = list(feast_extractor.extract(unit_a, ExtractContext(repo_a, 2.0)))
    events_b = list(feast_extractor.extract(unit_b, ExtractContext(repo_b, 2.0)))
    _assert_all_events_valid_v2(events_a)
    _assert_all_events_valid_v2(events_b)

    elems_a = events_a[0]["edge"]["elements"]
    elems_b = events_b[0]["edge"]["elements"]
    win_a = [e for e in elems_a if e["class"] == "INDIRECT" and e["subtype"] == "WINDOW"]
    win_b = [e for e in elems_b if e["class"] == "INDIRECT" and e["subtype"] == "WINDOW"]
    assert len(win_a) == 2 and all(w["to"] is None for w in win_a)
    assert {w["exprHash"] for w in win_a} != {w["exprHash"] for w in win_b}
    assert any(e["class"] == "DIRECT" and e["subtype"] == "AGGREGATION" and e["from"] == "amount" for e in elems_a)

    meta_a = extract_windows(unit_a, ExtractContext(repo_a, 2.0))
    assert any(isinstance(m, WindowMetadata) and m.kind == "ttl" and m.ttl_seconds == 30 * 86400 for m in meta_a)
    assert any(
        isinstance(m, WindowMetadata)
        and m.kind == "sliding"
        and m.time_window_seconds == 3600
        and m.slide_interval_seconds == 300
        and m.aggregation_function == "sum"
        for m in meta_a
    )


def test_feast_tumbling_window_and_ondemand_udf_fallback():
    src = (
        "from datetime import timedelta\n"
        "from feast import Aggregation, BatchFeatureView, Entity, Field, KafkaSource\n"
        "from feast.on_demand_feature_view import on_demand_feature_view\n"
        "from feast.types import Int64\n"
        "acct = Entity(name='account', join_keys=['account_id'])\n"
        "ksrc = KafkaSource(name='ksrc', topic='payments', timestamp_field='ts')\n"
        "bfv = BatchFeatureView(\n"
        "    name='acct_counts',\n"
        "    entities=[acct],\n"
        "    schema=[Field(name='amount_count', dtype=Int64)],\n"
        "    aggregations=[Aggregation(column='amount', function='count', time_window=timedelta(minutes=15))],\n"
        "    source=ksrc,\n"
        ")\n"
        "@on_demand_feature_view(sources=[bfv], schema=[Field(name='dyn', dtype=Int64)])\n"
        "def opaque_odfv(inputs):\n"
        "    return helper_call(inputs)\n"
    ).encode()
    repo = RepoView("2" * 40, "2026-11-28T00:00:00Z", {"feast_repo/defs.py": src}, config={"repository": "demo", "environment": "prod"})
    unit = feast_extractor.detect(repo, ["feast_repo"])[0]
    events = list(feast_extractor.extract(unit, ExtractContext(repo, 2.0)))
    _assert_all_events_valid_v2(events)
    windows = extract_windows(unit, ExtractContext(repo, 2.0))
    assert any(w.kind == "tumbling" and w.time_window_seconds == 900 for w in windows)
    assert any(ev["edge"].get("opaque", [{}])[0].get("reason") == "UDF" for ev in events)


# ---------------------------------------------------------------------------
# 5. WP-25 MLflow conformance, MLmodel/feature_names.json, & opaque fallback
# ---------------------------------------------------------------------------


def test_mlflow_metadata_and_conformance():
    assert mlflow_extractor.name == "mlflow"
    assert mlflow_extractor.version == "0.1.0"
    assert mlflow_extractor.technologies == frozenset({"mlflow", "python"})

    fixture = mlflow_conformance_fixture()
    assert fixture.minimum_precision >= 0.90
    assert fixture.minimum_recall >= 0.90
    checks = _non_seccomp_conformance(mlflow_extractor, fixture)
    assert all(checks.values()), checks
    if platform.system() == "Linux":
        full = check_conformance(mlflow_extractor, fixture)
        assert all(full.values()), full


def test_mlflow_mlmodel_signature_and_opaque_fallback():
    mlmodel_yaml = (
        "artifact_path: model\n"
        "flavors:\n"
        "  sklearn:\n"
        "    model_path: model.pkl\n"
        "signature:\n"
        "  inputs: '[{\"name\": \"step\", \"type\": \"long\"}, {\"name\": \"orig_balance_error\", \"type\": \"double\"}]'\n"
    ).encode()
    reg_py = b'import mlflow\ndef reg(run_id):\n    mlflow.register_model(f"runs:/{run_id}/model", name="custom-fraud-clf")\n'
    feat_py = (
        'from dataclasses import dataclass\n'
        '@dataclass\n'
        'class FeatureDefinition:\n'
        '    name: str\n'
        'FEATURE_REGISTRY = (FeatureDefinition(name="orig_balance_error"),)\n'
    ).encode()
    repo = RepoView(
        "3" * 40,
        "2026-11-28T00:00:00Z",
        {
            "models/MLmodel": mlmodel_yaml,
            "models/reg.py": reg_py,
            "src/features/registry.py": feat_py,
        },
        config={"repository": "demo", "environment": "prod"},
    )
    units = mlflow_extractor.detect(repo, ["models"])
    assert len(units) == 1
    events = list(mlflow_extractor.extract(units[0], ExtractContext(repo, 2.0)))
    _assert_all_events_valid_v2(events)
    targets = {(ev["edge"]["to"]["namespace"], ev["edge"]["to"]["name"]) for ev in events}
    assert targets == {("mlflow://prod", "custom-fraud-clf")}
    flattened = _flatten_events(events)
    assert ("feast://prod/transaction_features#orig_balance_error", "mlflow://prod/custom-fraud-clf#orig_balance_error", "DIRECT", "IDENTITY") in flattened
    assert ("file://prod/data/processed/train.parquet#step", "mlflow://prod/custom-fraud-clf#step", "DIRECT", "IDENTITY") in flattened

    # Unresolvable dynamic MLflow training emits opaque instead of guessing
    dyn_py = b'import mlflow\ndef train(df):\n    mlflow.sklearn.log_model(fit_dynamic(df), artifact_path="model")\n'
    dyn_repo = RepoView("4" * 40, "2026-11-28T00:00:00Z", {"models/train.py": dyn_py}, config={"repository": "demo", "environment": "prod"})
    dyn_unit = mlflow_extractor.detect(dyn_repo, ["models"])[0]
    dyn_events = list(mlflow_extractor.extract(dyn_unit, ExtractContext(dyn_repo, 2.0)))
    _assert_all_events_valid_v2(dyn_events)
    assert dyn_events[0]["edge"]["opaque"][0]["reason"] == "OTHER"


# ---------------------------------------------------------------------------
# 6. Disjoint UnitRefs and ci.scan()-compatible multi-extractor setup
# ---------------------------------------------------------------------------


def test_disjoint_unit_ownership_and_ci_scan_compatibility(tmp_path):
    repo_dir = tmp_path / "fraud_repo"
    shutil.copytree(SAMPLE_DIR, repo_dir)
    lineage_cfg = {
        "version": 1,
        "repository": "fraud-detection",
        "owner": "team-ml-platform",
        "environment": "fraud-detection",
        "services": [
            {
                "name": "fraud-detection-flink-worker",
                "path": "src/fraud_detection/streaming",
                "language": "python",
                "extractors": ["pyflink"],
            }
        ],
        "projects": [
            {
                "path": "feast_repo",
                "kind": "feast",
            },
            {
                "path": "src/fraud_detection/models",
                "kind": "mlflow",
            },
        ],
    }
    (repo_dir / ".lineage.yaml").write_text(yaml.safe_dump(lineage_cfg))
    subprocess.check_call(["git", "-C", str(repo_dir), "init", "-q"])
    subprocess.check_call(["git", "-C", str(repo_dir), "add", "."])
    subprocess.check_call(
        [
            "git",
            "-C",
            str(repo_dir),
            "-c",
            "user.email=ci@example.invalid",
            "-c",
            "user.name=CI",
            "commit",
            "-qm",
            "seed",
        ]
    )
    commit_sha = subprocess.check_output(["git", "-C", str(repo_dir), "rev-parse", "HEAD"]).decode().strip()

    raw_repo = RepoView.from_git(repo_dir, commit_sha)
    cfg, errors = read_config(raw_repo.read_bytes(".lineage.yaml"))
    assert errors == []
    repo = RepoView(raw_repo.commit, raw_repo.timestamp, raw_repo._files, config=cfg)

    all_units: list[tuple[object, UnitRef]] = []
    for plugin in (pyflink_extractor, feast_extractor, mlflow_extractor):
        detected = plugin.detect(repo, ["."])
        assert len(detected) == 1
        unit = detected[0]
        assert unit.urn == f"unit://git/{cfg['repository']}/{unit.path}"
        assert all(f in repo.files(unit.path) for f in unit.files)
        for ref in plugin.inputs(unit):
            assert isinstance(ref, InputRef)
            assert repo.read_bytes(ref.path) is not None
        all_units.append((plugin, unit))

    # Disjoint ownership: no duplicate UnitRef URNs
    urns = [u.urn for _, u in all_units]
    assert len(urns) == len(set(urns)) == 3

    # Verify _finalize_events + snapshot compatibility
    for plugin, unit in all_units:
        ch = _hash_files(repo, unit.files)
        ih = digest({"schemas": _hash_files(repo, [r.path for r in plugin.inputs(unit)])})
        raw_events = list(plugin.extract(unit, ExtractContext(repo, 2.0)))
        finalized = _finalize_events(raw_events, unit, repo, plugin, ch, ih, pr=None)
        assert finalized
        assert all(ev["evidence"]["weight"] == 0.6 for ev in finalized)
        assert all(ev["unit"]["inputSchemaHash"] == ih for ev in finalized)
