"""Ownership replacement, restart, and current catalog projection boundaries."""
from contextlib import closing, nullcontext
import json

import pytest

from lineage.archive import EventArchive
from lineage.catalog import Catalog
from lineage.operations import BoltCatalogProjection, CatalogInputError, CatalogRefresh, OperationalCoordinator, catalog_bundle_hash
from lineage.pipeline import RuntimePipeline
from lineage.reconcile import Reconciler
from lineage.snapshots import route_namespace

T0, T1, T2 = "2026-11-28T10:00:00Z", "2026-11-28T11:00:00Z", "2026-11-28T12:00:00Z"
ROUTE = {"repository": "test/catalog", "stage": "merged", "pr": None}


def catalog(owner="team-web", tier=1):
    return Catalog(document={"datasets": {"kafka://otel-demo/orders": {"owner": owner, "tier": tier}}}, contract_documents=[])


def binding(letter):
    return {"commit": letter * 40, "bundleHash": "sha256:" + letter * 64}


def test_ownership_changes_close_old_edge_and_restart_does_not_reemit(tmp_path):
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        refresh = CatalogRefresh(pipeline)
        refresh.apply(catalog(), binding("a"), T0)
        refresh.apply(catalog("team-new", 2), binding("b"), T1)
        assert len(list(archive.operations())) == 2
        old = list(pipeline.engine.snapshot(T0).values())
        new = list(pipeline.engine.snapshot(T1).values())
        assert old[0].from_urn == "team://catalog/team-web"
        assert new[0].from_urn == "team://catalog/team-new"
        assert old[0].confidence == new[0].confidence == .5
        assert old[0].sources == ("declared",)
        assert len(pipeline.engine.graph.as_of(T0, T0)) == 1
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        CatalogRefresh(pipeline).apply(catalog("team-new", 2), binding("b"), T2)
        assert len(list(archive.operations())) == 2
        assert list(pipeline.engine.snapshot(T2).values())[0].from_urn == "team://catalog/team-new"


def test_same_revision_cannot_acquire_new_content_after_restart(tmp_path):
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        CatalogRefresh(pipeline).apply(catalog(), binding("a"), T0)
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        changed = {**binding("a"), "bundleHash": binding("b")["bundleHash"]}
        with pytest.raises(CatalogInputError):
            CatalogRefresh(pipeline).apply(catalog("team-new"), changed, T1)
        assert len(list(archive.operations())) == 1


def test_catalog_repository_does_not_narrow_a_merged_multi_repository_worker(tmp_path):
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots")
        refresh = CatalogRefresh(pipeline, repository="catalog/source")
        refresh.apply(catalog(), binding("a"), T0)
        assert pipeline.route == {"repository": None, "stage": "merged", "pr": None}
        pipeline._check_route({"repository": "different/source", "stage": "merged", "pr": None})
        assert list(archive.operations())[0][3]["manifest"]["route"]["repository"] == "catalog/source"


def test_catalog_cannot_escape_an_existing_repository_route(tmp_path):
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        with pytest.raises(ValueError, match="another ingestion route"):
            CatalogRefresh(pipeline, repository="unrelated/repository")


def test_catalog_source_identity_is_pinned_across_unfiltered_worker_restarts(tmp_path):
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots")
        CatalogRefresh(pipeline, repository="first/source")
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots")
        with pytest.raises(ValueError, match="already bound"):
            CatalogRefresh(pipeline, repository="second/source")


def test_reverting_to_a_previously_bound_revision_uses_a_new_generation(tmp_path):
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        refresh = CatalogRefresh(pipeline)
        refresh.apply(catalog(), binding("a"), T0)
        refresh.apply(catalog("team-new"), binding("b"), T1)
        refresh.apply(catalog(), binding("a"), T2)
        assert [body["manifest"]["generation"] for _, _, _, body in archive.operations()] == [1, 2, 3]
        assert next(iter(pipeline.engine.snapshot(T2).values())).from_urn == "team://catalog/team-web"


def test_catalog_repairs_bolt_failure_after_acceptance_without_duplicate_snapshot(tmp_path):
    class Store:
        namespace = "catalog-test"
        fail = False

        def append(self, assertions):
            if self.fail:
                raise ConnectionError("unavailable")
            self.assertions = assertions

    store = Store()
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, store, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        refresh = CatalogRefresh(pipeline)
        store.fail = True
        with pytest.raises(ConnectionError):
            refresh.apply(catalog(), binding("a"), T0)
        assert len(list(archive.operations())) == 1
        store.fail = False
        refresh.apply(catalog(), binding("a"), T1)
        assert len(list(archive.operations())) == 1
        assert store.assertions and len(pipeline.engine.snapshot().values()) == 1


def test_proposed_catalog_snapshot_remains_in_its_bound_namespace(tmp_path):
    proposed_route = {**ROUTE, "stage": "proposed", "pr": 42}

    class Store:
        namespace = route_namespace(proposed_route)

        def append(self, assertions):
            self.assertions = assertions

    store = Store()
    with closing(EventArchive(tmp_path / "proposed-events")) as archive:
        proposed = RuntimePipeline(archive, store, snapshot_root=tmp_path / "snapshots", route=proposed_route)
        CatalogRefresh(proposed).apply(catalog(), binding("a"), T0)
        manifest = list(archive.operations())[0][3]["manifest"]
        assert manifest["route"] == proposed_route and manifest["unit"]["pr"] == 42
        assert store.assertions
    with closing(EventArchive(tmp_path / "merged-events")) as archive:
        merged = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots")
        with pytest.raises(ValueError, match="another ingestion route"):
            merged.process_snapshot(manifest, recorded_at=T1)
        assert not list(archive.operations())


class ProjectionStore:
    namespace = "test-namespace"

    def __init__(self):
        self.nodes = {"kafka://otel-demo/orders#address": {}, "kafka://otel-demo/removed": {"owner": "team-old", "tier": 2, "personal": True}}
        self.calls = []

    def _session(self):
        return nullcontext(self)

    def begin_transaction(self, **kwargs):
        assert kwargs == {"timeout": 5}
        return nullcontext(self)

    def run(self, query, **parameters):
        assert parameters["namespace"] == self.namespace
        self.calls.append(query)
        if query.startswith("MATCH"):
            return [{"urn": urn} for urn in self.nodes]
        for row in parameters["rows"]:
            previous = self.nodes.get(row["urn"], {})
            self.nodes[row["urn"]] = {**row, "personal": row["personal"] if row["status"] == "owned" else previous.get("personal")}
        return self

    def consume(self):
        pass

    def commit(self):
        pass


def test_projection_includes_contract_fields_and_marks_removed_ownership():
    store = ProjectionStore()
    document = {"datasets": {"kafka://otel-demo/orders": {"owner": "team-new", "tier": 2}}}
    contract = {"server": {"type": "kafka", "topic": "orders"}, "schema": [{"properties": [{"name": "address", "classification": "personal", "properties": [{"name": "zip_code"}]}]}]}
    catalog = Catalog(document=document, contract_documents=[contract])
    result = BoltCatalogProjection(store).refresh(catalog, binding("b"), T1)
    assert result == {"nodes": 4, "unowned_nodes": 1}
    assert store.nodes["kafka://otel-demo/orders#address.zip_code"]["personal"] is True
    assert store.nodes["kafka://otel-demo/orders"]["owner"] == "team-new"
    assert store.nodes["kafka://otel-demo/removed"]["owner"] is None
    assert store.nodes["kafka://otel-demo/removed"]["personal"] is True
    assert all("LineageRevision" not in query and "LINEAGE_VERSION" not in query for query in store.calls)


def test_candidate_dispute_refreshes_queue_and_preserves_day_history_on_restart(tmp_path):
    """C10-F3 dispatch regression; local JSON queue, not a Postgres durability claim."""
    from test_operations_reconcile import evidence

    catalog_path, contracts_path, binding_path = tmp_path / "catalog.yaml", tmp_path / "contracts", tmp_path / "binding.json"
    contracts_path.mkdir()
    catalog_path.write_text("services:\n  frontend: {owner: team-web, criticality: critical}\n")
    binding_path.write_text(json.dumps({"commit": "a" * 40, "bundleHash": catalog_bundle_hash(catalog_path, contracts_path)}))
    queue_path = tmp_path / "queue.json"

    class Projection:
        def refresh(self, *args):
            return {"nodes": 1, "unowned_nodes": 0}

    class LocalQueue:
        def __init__(self):
            self.calls = 0

        def merge_day(self, catalog, day, issues, **kwargs):
            self.calls += 1
            queue = Reconciler(catalog, state_path=queue_path)
            for item in issues:
                for reason in item["reasons"]:
                    queue.queue(item, day, reason)
            return sum(item["day"] == day for item in queue.items)

    queue, clock = LocalQueue(), [0]

    def worker(pipeline):
        return OperationalCoordinator(pipeline, catalog_path=catalog_path, contracts_path=contracts_path,
                                      binding_path=binding_path, queue_store=queue, projection=Projection(),
                                      monotonic=lambda: clock[0])

    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        pipeline.process(evidence("declared"), recorded_at=T0)
        operations = worker(pipeline)
        assert operations.tick(T0)["status"] == "ok"
        before_hash = operations._last_queue_key[2]
        before_view = {key: state.as_dict() for key, state in pipeline.engine.snapshot(T0, T0).items()}
        edge_id = next(key for key, state in pipeline.engine.snapshot(T0).items() if state.type == "CALLS")
        pipeline.engine.owner_action(edge_id, "dispute", "test-candidate-dispute", T1)
        assert before_view == {key: state.as_dict() for key, state in pipeline.engine.snapshot(T1, T1).items()}
        clock[0] = 61
        assert operations.tick(T1)["status"] == "ok"
        assert queue.calls == 2 and operations._last_queue_key[2] != before_hash
        persisted = json.loads(queue_path.read_text())
        assert len(persisted) == 1 and persisted[0]["reasons"] == ["declared-never-seen", "disagreeing"]
        clock[0] = 122
        assert operations.tick(T2)["status"] == "ok"
        assert queue.calls == 2  # Repeated eligible tick with unchanged effective reasons.
        assert operations.tick("2026-11-29T00:00:00Z")["queued_items"] == 1
        assert queue.calls == 3
        assert len(json.loads(queue_path.read_text())) == 2

    # Existing owner feedback is in-process. Restart must retain observed queue
    # reasons without claiming that the feedback submission gained persistence.
    queue = LocalQueue()
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        operations = worker(pipeline)
        assert operations.tick("2026-11-29T00:01:00Z")["status"] == "ok"
        rows = json.loads(queue_path.read_text())
        assert len(rows) == 2 and all(row["reasons"] == ["declared-never-seen", "disagreeing"] for row in rows)
        assert operations.tick("2026-11-30T00:00:00Z")["status"] == "ok"
        rows = json.loads(queue_path.read_text())
        assert len(rows) == 3
        assert rows[-1]["reasons"] == ["declared-never-seen"]

