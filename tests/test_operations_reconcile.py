"""Live metadata routing rather than retrospective fixture/capture assertions."""
from lineage.catalog import Catalog
from lineage.archive import EventArchive
from lineage.evidence import prepare_event
from lineage.merge import MergeEngine, UnitSnapshot
from lineage.operations import CatalogRefresh, live_issues
from lineage.pipeline import RuntimePipeline
from contextlib import closing
from copy import deepcopy

import pytest

from lineage.reconcile import Reconciler

T0 = "2026-11-28T10:00:00Z"


def evidence(source="ci_static", caller="frontend", target="currency", edge_type="CALLS"):
    def endpoint(value):
        urn = value if "://" in value else "svc://otel-demo/" + value
        namespace, name = urn.rsplit("/", 1)
        return {"namespace": namespace, "name": name}
    return prepare_event({"schemaVersion": "2", "eventType": "EVIDENCE", "eventTime": T0,
        "producer": "test/operations@0.1.0", "edge": {"type": edge_type, "from": endpoint(caller), "to": endpoint(target)},
        "evidence": {"source": source, "observedAt": T0, "rawRef": "test://metadata-only"}})


def test_all_categories_come_from_current_live_metadata_and_have_owners():
    engine = MergeEngine()
    for event in [evidence(), evidence("declared"), evidence("otel_span", "checkout", "payment"),
                  evidence("ci_static", "flag://otel-demo/cartFailure", "cart", "CONFIGURES")]:
        engine.ingest(event)
    key = next(key for key, state in engine.snapshot().items() if state.from_urn.endswith("checkout"))
    engine.owner_action(key, "dispute", "test-owner-action", T0)
    items = live_issues(engine, Catalog(), T0)
    assert len(items) == 3
    assert {reason for item in items for reason in item["reasons"]} == {
        "static-only", "runtime-only", "declared-never-seen", "disagreeing", "flag-reader-without-runtime"}
    assert next(item for item in items if item["from"].endswith("checkout"))["owner"] == "team-payments"
    assert next(item for item in items if item["from"].endswith("cart"))["owner"] == "team-commerce"


def test_observed_control_call_and_matched_evidence_do_not_make_false_queue_items():
    engine = MergeEngine()
    for event in [evidence(), evidence("otel_span"), evidence("ci_static", "flag://otel-demo/cartFailure", "cart", "CONFIGURES"),
                  evidence("otel_span", "cart", "flagd")]:
        engine.ingest(event)
    assert live_issues(engine, Catalog(), T0) == []


def test_disputed_configuration_routes_to_affected_reader():
    engine = MergeEngine()
    engine.ingest(evidence("ci_static", "flag://otel-demo/cartFailure", "cart", "CONFIGURES"))
    engine.ingest(evidence("otel_span", "cart", "flagd"))
    key = next(key for key, state in engine.snapshot().items() if state.type == "CONFIGURES")
    engine.owner_action(key, "dispute", "test-control-review", T0)
    items = live_issues(engine, Catalog(), T0)
    assert len(items) == 1
    assert items[0]["owner"] == "team-commerce" and items[0]["reasons"] == ["disagreeing"]


def test_runtime_consumer_routes_to_reader_and_day_is_utc():
    engine = MergeEngine()
    engine.ingest(evidence("otel_span", "kafka://otel-demo/orders", "accounting", "CONSUMES"))
    item = live_issues(engine, Catalog(), "2026-11-29T00:30:00+02:00")[0]
    assert item["day"] == "2026-11-28"
    assert item["owner"] == "team-finance-data"


def test_future_metadata_does_not_leak_into_daily_view():
    engine = MergeEngine()
    engine.ingest(evidence(), recorded_at="2026-11-29T00:00:00Z")
    assert live_issues(engine, Catalog(), T0) == []


def test_superseded_and_deleted_units_stay_out_of_queue_after_archive_replay(tmp_path):
    route = {"repository": "test/catalog", "stage": "merged", "pr": None}
    at1, at2, at3 = "2026-11-28T11:00:00Z", "2026-11-28T12:00:00Z", "2026-11-28T13:00:00Z"

    def complete(pipeline, request, at, target=None):
        unit, producer = "unit://git/test/catalog/frontend", "test/operations@0.1.0"
        generation = pipeline.snapshots.coordinator.reserve(route, unit, producer, request)
        revision = {"urn": unit, "commit": "c" * 40, "contentHash": "sha256:" + str(generation) * 64}
        events = []
        if target is not None:
            event = deepcopy(evidence(target=target))
            event["eventTime"] = event["evidence"]["observedAt"] = at
            event["unit"] = revision
            event["evidence"]["replaces"] = "unit"
            events.append(prepare_event(event))
        snapshot = UnitSnapshot.build(unit, producer, generation, at, at, events, deleted=target is None)
        return pipeline.snapshots.publish(snapshot, route, request, unit_revision=revision)

    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=route)
        # Catalog OWNS evidence and all contract personal tags must not create
        # declared-never-seen tasks of their own.
        CatalogRefresh(pipeline).apply(Catalog(), {"commit": "a" * 40, "bundleHash": "sha256:" + "a" * 64}, T0)
        assert live_issues(pipeline.engine, Catalog(), T0) == []
        old = complete(pipeline, "first", T0, "currency")
        current = complete(pipeline, "second", at1, "shipping")
        pipeline.process_snapshot(current, recorded_at=at1)
        pipeline.process_snapshot(old, recorded_at=at2)  # Late lower generation.
        assert [(row["to"], row["reasons"]) for row in live_issues(pipeline.engine, Catalog(), at2)] == [
            ("svc://otel-demo/shipping", ["static-only"])]
        deleted = complete(pipeline, "deleted", at3)
        pipeline.process_snapshot(deleted, recorded_at=at3)
        assert live_issues(pipeline.engine, Catalog(), at3) == []
        assert any(row["edge"]["type"] == "CALLS" for assertion in pipeline.engine.graph.assertions for row in assertion["timeline"])
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=route)
        assert live_issues(pipeline.engine, Catalog(), at3) == []


def test_daily_bucket_does_not_invent_a_runtime_retention_window():
    engine = MergeEngine()
    engine.ingest(evidence("otel_span"))
    later = "2026-12-30T10:00:00Z"
    assert next(iter(engine.snapshot(later).values())).state == "dormant"
    assert live_issues(engine, Catalog(), later)[0]["reasons"] == ["runtime-only"]
    assert live_issues(engine, Catalog(), later)[0]["day"] == "2026-12-30"


def dependency_evidence(source, *, subtype="IDENTITY", masking=False, condition=None):
    """Valid field metadata from the independent C10-F2 counterexample."""
    event = {"schemaVersion": "2", "eventType": "EVIDENCE", "eventTime": T0,
        "producer": "test/semantics@0.1.0",
        "edge": {"type": "DERIVES", "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                 "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
                 "elements": [{"from": "shipping_address.zip_code", "to": "zip_code", "class": "DIRECT",
                               "subtype": subtype, "masking": masking}]},
        "evidence": {"source": source, "observedAt": T0, "rawRef": "test://" + source + "-metadata"}}
    if condition is not None:
        event["edge"]["condition"] = condition
    return prepare_event(event)


@pytest.mark.parametrize("subtype,masking", [("TRANSFORMATION", False), ("IDENTITY", True), ("TRANSFORMATION", True)])
def test_explicit_static_runtime_semantic_conflicts_make_one_owner_item(subtype, masking):
    engine = MergeEngine()
    engine.ingest(dependency_evidence("ci_static"))
    engine.ingest(dependency_evidence("openlineage", subtype=subtype, masking=masking))
    assert len(engine.snapshot(T0)) == 2
    items = live_issues(engine, Catalog(), T0)
    assert items == [{"day": "2026-11-28", "from": "kafka://otel-demo/orders#shipping_address.zip_code",
                      "type": "DERIVES", "to": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
                      "owner": "team-payments", "reasons": ["disagreeing"]}]


def test_semantic_comparison_keeps_all_variants_but_ignores_confidence_and_provenance():
    edge = {"from": "kafka://otel-demo/orders#shipping_address.zip_code", "type": "DERIVES",
            "to": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code", "class": "DIRECT",
            "subtype": "IDENTITY", "masking": False}
    transformed = {**edge, "subtype": "TRANSFORMATION", "masking": True}
    # Opposite order and duplicate observations do not change equal semantic sets.
    assert Reconciler().reconcile([edge, transformed, edge], [transformed, edge], T0[:10]) == []
    assert Reconciler().reconcile([{**edge, "confidence": .4, "evidenceRefs": ["test://static"]}],
                                 [{**edge, "confidence": .95, "evidenceRefs": ["test://runtime"]}], T0[:10]) == []
    # A known variant must not disappear behind the last contribution for its key.
    expected = Reconciler().reconcile([transformed, edge], [edge], T0[:10])
    reversed_order = Reconciler().reconcile([edge, transformed], [edge, edge], T0[:10])
    assert len(expected) == 1 and expected[0]["reasons"] == ["disagreeing"]
    assert reversed_order == expected
    # The approved element default is false; an unqualified summary is unknown.
    absent_mask = {key: value for key, value in edge.items() if key != "masking"}
    unknown = {key: value for key, value in edge.items() if key not in {"class", "subtype", "masking"}}
    assert Reconciler().reconcile([edge], [absent_mask], T0[:10]) == []
    assert Reconciler().reconcile([edge], [unknown], T0[:10]) == []


def test_different_branch_conditions_do_not_invent_semantic_conflicts():
    engine = MergeEngine()
    engine.ingest(dependency_evidence("ci_static", condition="flag://otel-demo/cartFailure == on"))
    engine.ingest(dependency_evidence("openlineage", subtype="TRANSFORMATION", masking=True,
                                     condition="flag://otel-demo/cartFailure != on"))
    assert live_issues(engine, Catalog(), T0) == []


def test_semantic_conflicts_use_recorded_view_and_keep_other_queue_categories():
    later = "2026-11-28T12:00:00Z"
    engine = MergeEngine()
    engine.ingest(dependency_evidence("ci_static"))
    engine.ingest(dependency_evidence("openlineage", subtype="TRANSFORMATION"), recorded_at=later)
    assert live_issues(engine, Catalog(), T0)[0]["reasons"] == ["static-only"]
    engine.ingest(evidence("ci_static"))
    engine.ingest(evidence("declared"))
    engine.ingest(evidence("otel_span", "checkout", "payment"))
    items = live_issues(engine, Catalog(), later)
    assert len(items) == 3
    assert {reason for item in items for reason in item["reasons"]} == {
        "disagreeing", "static-only", "runtime-only", "declared-never-seen"}
