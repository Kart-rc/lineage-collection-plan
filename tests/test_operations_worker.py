"""Worker scheduling, bounded recovery, source isolation, and hold protection."""
from contextlib import closing
import json
import signal

import pytest
import yaml

from lineage.archive import EventArchive
from lineage.operations import OperationalCoordinator, catalog_bundle_hash
from lineage.pipeline import RuntimePipeline, main
from test_operations_reconcile import evidence, T0
from test_operations_refresh import ROUTE


class Projection:
    def __init__(self):
        self.calls = []

    def refresh(self, catalog, binding, at):
        self.calls.append((catalog, binding, at))
        return {"nodes": len(catalog.nodes), "unowned_nodes": 0}


class Queue:
    def __init__(self):
        self.calls, self.fail = [], False

    def merge_day(self, catalog, day, issues, **kwargs):
        self.calls.append((catalog, day, issues, kwargs))
        if self.fail:
            raise ConnectionError("postgres://private credentials or arbitrary payload must not be logged")
        return len(issues)


def inputs(tmp_path, count=1):
    contracts = tmp_path / "contracts"
    contracts.mkdir()
    path, binding_path = tmp_path / "catalog.yaml", tmp_path / "binding.json"
    document = {"services": {name: {"owner": "team-web", "criticality": "critical"}
                            for name in (["frontend"] if count == 1 else ["service" + str(i) for i in range(count)])}}
    path.write_text(yaml.safe_dump(document))
    binding_path.write_text(json.dumps({"commit": "a" * 40, "bundleHash": catalog_bundle_hash(path, contracts)}))
    return path, contracts, binding_path


def coordinator(pipeline, paths, queue, projection, clock):
    return OperationalCoordinator(pipeline, catalog_path=paths[0], contracts_path=paths[1], binding_path=paths[2],
                                  queue_store=queue, projection=projection, monotonic=lambda: clock[0])


def test_utc_day_rollover_runs_even_inside_refresh_interval_and_same_day_is_deduplicated(tmp_path):
    paths, queue, projection, clock = inputs(tmp_path), Queue(), Projection(), [0]
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        pipeline.process(evidence(), recorded_at=T0)
        worker = coordinator(pipeline, paths, queue, projection, clock)
        assert worker.tick(T0)["queued_items"] == 1
        assert worker.tick("2026-11-28T23:00:00Z") is None
        assert worker.tick("2026-11-29T01:00:00+01:00")["day"] == "2026-11-29"
        assert [call[1] for call in queue.calls] == ["2026-11-28", "2026-11-29"]
        clock[0] += 61
        assert worker.tick("2026-11-29T00:01:00Z")["queued_items"] == 1
        assert len(queue.calls) == 2


def test_queue_failure_does_not_throw_or_prevent_ingestion_and_retries_are_bounded(tmp_path):
    paths, queue, projection, clock = inputs(tmp_path), Queue(), Projection(), [0]
    queue.fail = True
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        worker = coordinator(pipeline, paths, queue, projection, clock)
        result = worker.tick(T0)
        assert result["category"] == "reconciliation_queue_unavailable"
        assert "private" not in json.dumps(result) and "payload" not in json.dumps(result)
        assert result["retry_in_seconds"] == 5
        assert worker.tick(T0) is None
        pipeline.process(evidence(), recorded_at=T0)
        assert len(list(archive.operations())) == 2
        queue.fail = False
        clock[0] = 5
        assert worker.tick(T0)["status"] == "ok"
        assert len(queue.calls) == 2


def test_invalid_refresh_retains_prior_projection_and_catalog_hold_does_not_publish(tmp_path):
    paths, queue, projection, clock = inputs(tmp_path, count=20), Queue(), Projection(), [0]
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        worker = coordinator(pipeline, paths, queue, projection, clock)
        assert worker.tick(T0)["status"] == "ok"
        paths[0].write_text(paths[0].read_text().replace("team-web", "team-changed"))
        clock[0] = 60
        assert worker.tick("2026-11-28T11:00:00Z")["category"] == "catalog_invalid_or_unavailable"
        assert len(projection.calls) == len(queue.calls) == 1
        paths[2].write_text(json.dumps({"commit": "b" * 40, "bundleHash": catalog_bundle_hash(paths[0], paths[1])}))
        clock[0] = 120
        assert worker.tick("2026-11-28T12:00:00Z")["category"] == "catalog_review_required"
        assert len(projection.calls) == len(queue.calls) == 1
        assert len(archive.pending_snapshot_holds()) == 1
        assert all(state.from_urn == "team://catalog/team-web" for state in pipeline.engine.snapshot().values())
        assert len(list(archive.operations())) == 1


def test_partial_operations_configuration_is_explicitly_rejected(tmp_path, capsys):
    with pytest.raises(SystemExit) as error:
        main(["--archive", str(tmp_path / "events"), "--events", str(tmp_path / "input.jsonl"), "--catalog", "missing.yaml"])
    assert error.value.code == 2
    assert "Operations require" in capsys.readouterr().err


def test_unowned_live_metadata_is_reported_without_guessing_an_owner(tmp_path):
    paths, queue, projection, clock = inputs(tmp_path), Queue(), Projection(), [0]
    with closing(EventArchive(tmp_path / "events")) as archive:
        pipeline = RuntimePipeline(archive, snapshot_root=tmp_path / "snapshots", route=ROUTE)
        pipeline.process(evidence("otel_span", "unknown", "currency"), recorded_at=T0)
        result = coordinator(pipeline, paths, queue, projection, clock).tick(T0)
        assert result["status"] == "error" and result["category"] == "reconciliation_metadata_unowned"
        assert queue.calls == []


@pytest.mark.parametrize("invalid_source", [False, True])
def test_running_worker_keeps_source_ack_rules_when_queue_is_down(tmp_path, monkeypatch, capsys, invalid_source):
    import confluent_kafka
    import lineage.operations as operations_module
    import lineage.pipeline as pipeline_module
    paths = inputs(tmp_path)
    queue = Queue()
    queue.fail = True
    handlers, commits, closed = {}, [], []

    class Store:
        def __init__(self, *args, namespace, **kwargs):
            self.namespace = namespace

        def append(self, assertions):
            pass

        def close(self):
            closed.append("store")

    class Message:
        def error(self):
            return None

        def topic(self):
            return "lineage.evidence"

        def value(self):
            return json.dumps({"private": "source-payload"} if invalid_source else evidence()).encode()

    class Consumer:
        polls = 0

        def __init__(self, settings):
            assert settings["enable.auto.commit"] is False

        def subscribe(self, topics):
            assert "lineage.evidence" in topics

        def poll(self, timeout):
            self.polls += 1
            if self.polls == 1:
                return Message()
            handlers[signal.SIGTERM](signal.SIGTERM, None)
            return None

        def commit(self, **kwargs):
            assert kwargs["asynchronous"] is False
            commits.append(kwargs["message"])

        def close(self):
            closed.append("consumer")

    monkeypatch.setattr(pipeline_module, "BoltGraphStore", Store)
    monkeypatch.setattr(pipeline_module, "KafkaChangeSink", lambda *args: lambda *event: None)
    monkeypatch.setattr(operations_module, "BoltCatalogProjection", lambda store: Projection())
    monkeypatch.setattr(operations_module, "PostgresQueueStore", lambda *args: queue)
    monkeypatch.setattr(confluent_kafka, "Consumer", Consumer)
    monkeypatch.setattr(signal, "signal", lambda key, handler: handlers.__setitem__(key, handler))
    result = main(["--archive", str(tmp_path / "events"), "--broker", "metadata-broker", "--bolt-url", "bolt://test",
                   "--snapshot-root", str(tmp_path / "snapshots"), "--catalog-repository", "test/catalog",
                   "--catalog", str(paths[0]), "--contracts", str(paths[1]), "--catalog-binding", str(paths[2]),
                   "--operations-postgres-dsn", "postgres://unavailable"])
    assert result == int(invalid_source)
    assert len(commits) == int(not invalid_source)
    assert set(closed) == {"store", "consumer"}
    output = capsys.readouterr().out
    assert "reconciliation_queue_unavailable" in output
    assert "private" not in output and "payload" not in output
    with closing(EventArchive(tmp_path / "events")) as archive:
        assert len(list(archive.operations())) == (1 if invalid_source else 2)
