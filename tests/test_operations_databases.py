"""Opt-in isolated Postgres/Neo4j evidence; no shared services are started here."""
from contextlib import closing
import json
import os
import shutil
import uuid

import pytest
import yaml

from lineage.archive import EventArchive
from lineage.catalog import Catalog
from lineage.config import repository_root
from lineage.graph import BoltGraphStore
from lineage.operations import OperationalCoordinator, PostgresQueueStore, QUEUE_DDL, catalog_bundle_hash
from lineage.pipeline import RuntimePipeline
from lineage.reconcile import Reconciler
from test_operations_reconcile import evidence, T0

T1, T2 = "2026-11-28T11:00:00Z", "2026-11-29T00:01:00Z"


def test_twin_init_and_runtime_bootstrap_use_identical_queue_schema():
    sql = (repository_root() / "twin/postgres-init.sql").read_text()
    assert " ".join(sql[sql.index("CREATE TABLE IF NOT EXISTS reconciliation_queue"):].split()) == " ".join(QUEUE_DDL.split())


@pytest.fixture
def postgres():
    dsn = os.environ.get("LINEAGE_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set LINEAGE_TEST_POSTGRES_DSN to an isolated test database")
    import psycopg
    namespace = "operations-test-" + uuid.uuid4().hex
    try:
        yield dsn, namespace
    finally:
        with psycopg.connect(dsn) as connection:
            for table in ("reconciliation_queue", "reconciliation_runs"):
                if connection.execute("SELECT to_regclass(%s)", (table,)).fetchone()[0]:
                    connection.execute("DELETE FROM " + table + " WHERE namespace IN (%s,%s)", (namespace, namespace + "-other"))


def read_queue(dsn, namespace):
    import psycopg
    with psycopg.connect(dsn) as connection:
        return connection.execute("""SELECT id, utc_day::text, from_urn, edge_type, to_urn, owner, reasons, catalog_hash
            FROM reconciliation_queue WHERE namespace=%s ORDER BY utc_day,from_urn,edge_type,to_urn""", (namespace,)).fetchall()


@pytest.mark.integration
def test_postgres_day_dedup_restart_reassignment_and_namespace_isolation(postgres):
    dsn, namespace = postgres
    catalog = Catalog()
    edge = {"from": "svc://otel-demo/frontend", "type": "CALLS", "to": "svc://otel-demo/currency"}
    reconciler = Reconciler(catalog)
    reconciler.queue(edge, T0[:10], "static-only")
    store = PostgresQueueStore(dsn, namespace)
    assert store.merge_day(catalog, T0[:10], reconciler.items, catalog_hash="a", metadata_hash="a", at=T0) == 1
    row_id = read_queue(dsn, namespace)[0][0]
    reconciler.queue(edge, T0[:10], "disagreeing")
    changed_document = yaml.safe_load((repository_root() / "fixtures/otel-demo-3.1.0/catalog.yaml").read_text())
    changed_document["services"]["frontend"]["owner"] = "team-changed"
    changed = Catalog(document=changed_document)
    restarted = PostgresQueueStore(dsn, namespace)
    assert restarted.merge_day(changed, T0[:10], reconciler.items, catalog_hash="b", metadata_hash="b", at=T1) == 1
    assert restarted.merge_day(changed, T0[:10], [], catalog_hash="b", metadata_hash="b", at=T1) == 1
    rows = read_queue(dsn, namespace)
    assert len(rows) == 1 and rows[0][0] == row_id
    assert rows[0][5:] == ("team-changed", ["disagreeing", "static-only"], "b")
    other = PostgresQueueStore(dsn, namespace + "-other")
    other.merge_day(catalog, T0[:10], reconciler.items, catalog_hash="a", metadata_hash="a", at=T0)
    assert read_queue(dsn, namespace + "-other")[0][5] == "team-web"
    restarted.merge_day(changed, T2[:10], reconciler.items, catalog_hash="b", metadata_hash="c", at=T2)
    assert len(read_queue(dsn, namespace)) == 2


@pytest.mark.integration
def test_postgres_failed_checkpoint_rolls_back_the_whole_queue_cycle(postgres):
    import psycopg
    dsn, namespace = postgres
    catalog = Catalog()
    reconciler = Reconciler(catalog)
    reconciler.queue({"from": "svc://otel-demo/frontend", "type": "CALLS", "to": "svc://otel-demo/currency"}, T0[:10], "static-only")
    PostgresQueueStore(dsn, namespace).merge_day(catalog, T0[:10], [], catalog_hash="a", metadata_hash="a", at=T0)

    class FailedCheckpoint:
        def __init__(self):
            self.connection = psycopg.connect(dsn)

        def __enter__(self):
            self.connection.__enter__()
            return self

        def __exit__(self, *args):
            return self.connection.__exit__(*args)

        def execute(self, query, params=None):
            if "INSERT INTO reconciliation_runs" in query:
                return self.connection.execute("SELECT 1/0")
            return self.connection.execute(query, params)

    failed = PostgresQueueStore(dsn, namespace, connect=FailedCheckpoint)
    with pytest.raises(psycopg.errors.DivisionByZero):
        failed.merge_day(catalog, T0[:10], reconciler.items, catalog_hash="b", metadata_hash="b", at=T1)
    assert read_queue(dsn, namespace) == []
    with psycopg.connect(dsn) as connection:
        assert connection.execute("SELECT catalog_hash, metadata_hash, item_count FROM reconciliation_runs WHERE namespace=%s", (namespace,)).fetchone() == ("a", "a", 0)
    PostgresQueueStore(dsn, namespace).merge_day(catalog, T0[:10], reconciler.items, catalog_hash="b", metadata_hash="b", at=T1)
    assert len(read_queue(dsn, namespace)) == 1


@pytest.mark.integration
def test_live_catalog_graph_refresh_and_durable_queue_survive_restart(postgres, tmp_path):
    dsn, namespace = postgres
    uri = os.environ.get("LINEAGE_TEST_BOLT_URL") or os.environ.get("LINEAGE_NEO4J_URI")
    if not uri:
        pytest.skip("Set LINEAGE_TEST_BOLT_URL or LINEAGE_NEO4J_URI to isolated Neo4j")
    store = BoltGraphStore(uri, (os.environ.get("LINEAGE_NEO4J_USER", "neo4j"), os.environ.get("LINEAGE_NEO4J_PASSWORD", "lineage-local-only")), namespace=namespace)
    fixtures = repository_root() / "fixtures/otel-demo-3.1.0"
    path, contracts, binding_path = tmp_path / "catalog.yaml", tmp_path / "contracts", tmp_path / "binding.json"
    shutil.copyfile(fixtures / "catalog.yaml", path)
    shutil.copytree(fixtures / "contracts", contracts)

    def bind(revision):
        binding_path.write_text(json.dumps({"commit": revision * 40, "bundleHash": catalog_bundle_hash(path, contracts)}))

    def nodes():
        with store._session() as session:
            return {row["urn"]: dict(row) for row in session.run("""MATCH (n:LineageNode {namespace: $namespace})
                RETURN n.urn AS urn, n.owner AS owner, n.tier AS tier, n.personal AS personal,
                       n.catalogVersion AS version, n.catalogStatus AS status""", namespace=namespace)}

    route = {"repository": "tests/" + namespace, "stage": "merged", "pr": None}
    clock = [0]

    def worker(pipeline):
        return OperationalCoordinator(pipeline, catalog_path=path, contracts_path=contracts, binding_path=binding_path,
                                      queue_store=PostgresQueueStore(dsn, namespace), monotonic=lambda: clock[0])

    try:
        bind("a")  # Synthetic test revision, not a claim of a published Git commit.
        with closing(EventArchive(tmp_path / "events")) as archive:
            pipeline = RuntimePipeline(archive, store, snapshot_root=tmp_path / "snapshots", route=route)
            pipeline.process(evidence(), recorded_at=T0)
            pipeline.process(evidence("otel_span", "kafka://otel-demo/orders", "accounting", "CONSUMES"), recorded_at=T0)
            operations = worker(pipeline)
            assert operations.tick(T0)["status"] == "ok"
            projected = nodes()
            catalog = Catalog()
            assert all(projected[urn]["owner"] and projected[urn]["tier"] in {1, 2, 3} for urn in set(catalog.nodes) | catalog.fields)
            assert {urn for urn, row in projected.items() if row["personal"]} == catalog.personal
            assert {row[5] for row in read_queue(dsn, namespace)} == {"team-web", "team-finance-data"}
            assert all(state.confidence == .5 for state in pipeline.engine.snapshot().values() if state.type == "OWNS")
            original_operations = len(list(archive.operations()))
            document = yaml.safe_load(path.read_text())
            document["services"]["frontend"].update(owner="team-changed", criticality="medium")
            path.write_text(yaml.safe_dump(document))
            orders = contracts / "orders.contract.yaml"
            orders.write_text(orders.read_text().replace("classification: personal", "classification: internal"))
            bind("b")
            clock[0] = 61
            assert operations.tick(T1)["status"] == "ok"
            refreshed = nodes()
            assert refreshed["svc://otel-demo/frontend"]["owner"] == "team-changed"
            assert refreshed["svc://otel-demo/frontend"]["tier"] == 3
            assert refreshed["kafka://otel-demo/orders#shipping_address.zip_code"]["personal"] is False
            assert {row[5] for row in read_queue(dsn, namespace)} == {"team-finance-data", "team-changed"}
            assert len(list(archive.operations())) == original_operations + 1
        with closing(EventArchive(tmp_path / "events")) as archive:
            restarted = RuntimePipeline(archive, store, snapshot_root=tmp_path / "snapshots", route=route)
            assert worker(restarted).tick(T1)["status"] == "ok"
            assert len(read_queue(dsn, namespace)) == 2
            assert len(list(archive.operations())) == original_operations + 1
            assert nodes()["svc://otel-demo/frontend"]["owner"] == "team-changed"
    finally:
        with store._session() as session:
            session.run("MATCH (n {namespace: $namespace}) DETACH DELETE n", namespace=namespace).consume()
        store.close()


@pytest.mark.integration
def test_postgres_candidate_dispute_is_persisted_once_and_survives_coordinator_restart(tmp_path):
    """Actual queue boundary, opt-in for the isolated runner; no Neo4j claim."""
    dsn = os.environ.get("LINEAGE_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set LINEAGE_TEST_POSTGRES_DSN to an isolated test database")
    import psycopg

    namespace = "operations-dispute-" + uuid.uuid4().hex
    route = {"repository": "test/catalog", "stage": "merged", "pr": None}
    catalog_path, contracts_path, binding_path = tmp_path / "catalog.yaml", tmp_path / "contracts", tmp_path / "binding.json"
    contracts_path.mkdir()
    catalog_path.write_text("services:\n  frontend: {owner: team-web, criticality: critical}\n")
    binding_path.write_text(json.dumps({"commit": "a" * 40, "bundleHash": catalog_bundle_hash(catalog_path, contracts_path)}))
    clock = [0]

    class Projection:
        def refresh(self, *args):
            return {"nodes": 1, "unowned_nodes": 0}

    def worker(pipeline):
        return OperationalCoordinator(pipeline, catalog_path=catalog_path, contracts_path=contracts_path,
                                      binding_path=binding_path, queue_store=PostgresQueueStore(dsn, namespace),
                                      projection=Projection(), monotonic=lambda: clock[0])

    def rows():
        with psycopg.connect(dsn, connect_timeout=3) as connection:
            return connection.execute("""SELECT id,utc_day::text,owner,reasons FROM reconciliation_queue
                WHERE namespace=%s ORDER BY utc_day,id""", (namespace,)).fetchall()

    try:
        with closing(EventArchive(tmp_path / "events")) as archive:
            pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=route)
            pipeline.process(evidence("declared"), recorded_at=T0)
            operations = worker(pipeline)
            assert operations.tick(T0)["status"] == "ok"
            first = rows()
            assert len(first) == 1 and first[0][3] == ["declared-never-seen"]
            edge_id = next(key for key, state in pipeline.engine.snapshot(T0).items() if state.type == "CALLS")
            pipeline.engine.owner_action(edge_id, "dispute", "test-pg-candidate-dispute", T1)
            clock[0] = 61
            assert operations.tick(T1)["status"] == "ok"
            updated = rows()
            assert updated == [(first[0][0], "2026-11-28", "team-web", ["declared-never-seen", "disagreeing"])]
        with closing(EventArchive(tmp_path / "events")) as archive:
            pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=route)
            operations = worker(pipeline)
            assert operations.tick("2026-11-28T12:00:00Z")["status"] == "ok"
            assert rows() == updated
            assert operations.tick("2026-11-29T00:00:00Z")["status"] == "ok"
            assert len(rows()) == 2
            assert rows()[0] == updated[0] and rows()[1][3] == ["declared-never-seen"]
    finally:
        with psycopg.connect(dsn, connect_timeout=3) as connection:
            for table in ("reconciliation_queue", "reconciliation_runs"):
                if connection.execute("SELECT to_regclass(%s)", (table,)).fetchone()[0]:
                    connection.execute("DELETE FROM " + table + " WHERE namespace=%s", (namespace,))
