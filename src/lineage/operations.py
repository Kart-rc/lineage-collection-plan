"""Catalog refresh and durable UTC owner queues in the existing ingestion worker.

Node attributes are a current catalog projection; bitemporal OWNS evidence goes
through the same complete-unit acceptance journal as other static evidence.
"""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
import math
from pathlib import Path
import re
import time

import yaml

from .catalog import Catalog
from .evidence import prepare_event
from .graph import content_hash, timestamp
from .merge import UnitSnapshot
from .reconcile import Reconciler, edge_key
from .urn import normalize

CATALOG_PRODUCER = "lineage-collectors/catalog@0.1.0"

# Additive migration: old unscoped category/subject rows remain untouched.
QUEUE_DDL = """
CREATE TABLE IF NOT EXISTS reconciliation_queue (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    category text NOT NULL, subject text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(), resolved_at timestamptz
);
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS namespace text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS utc_day date;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS from_urn text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS edge_type text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS to_urn text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS owner text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS reasons text[];
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS catalog_hash text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS last_observed_at timestamptz;
CREATE UNIQUE INDEX IF NOT EXISTS reconciliation_queue_edge_day
    ON reconciliation_queue(namespace, utc_day, from_urn, edge_type, to_urn)
    WHERE namespace IS NOT NULL;
CREATE TABLE IF NOT EXISTS reconciliation_runs (
    namespace text NOT NULL, utc_day date NOT NULL,
    catalog_hash text NOT NULL, metadata_hash text NOT NULL,
    item_count integer NOT NULL, observed_at timestamptz NOT NULL,
    PRIMARY KEY(namespace, utc_day)
);
"""


class PostgresQueueStore:
    """Atomic edge/day upserts plus a durable completed-cycle checkpoint.

    One transaction reassigns today's previously queued items from the current
    catalog and merges reasons. Historical days retain observed ownership.
    """

    def __init__(self, dsn, namespace, *, connect=None):
        if not isinstance(namespace, str) or not namespace:
            raise ValueError("Queue storage requires an explicit graph namespace")
        self.dsn, self.namespace = dsn, namespace
        self._connector = connect
        self._initialized = False

    def _connect(self):
        if self._connector is not None:
            return self._connector()
        import psycopg
        return psycopg.connect(self.dsn, connect_timeout=3, application_name="lineage-operations",
                               options="-c statement_timeout=5000 -c lock_timeout=2000")

    def merge_day(self, catalog, day, issues, *, catalog_hash, metadata_hash, at):
        day = date.fromisoformat(day).isoformat()
        at = timestamp(at)
        with self._connect() as connection:
            if not self._initialized:
                connection.execute(QUEUE_DDL)
            # Serialize only this namespace/day; no global lock or unbounded wait.
            connection.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (json.dumps([self.namespace, day]),))
            previous = connection.execute("""SELECT from_urn, edge_type, to_urn, reasons
                FROM reconciliation_queue WHERE namespace=%s AND utc_day=%s FOR UPDATE""", (self.namespace, day)).fetchall()
            reconciler = Reconciler(catalog)
            for source, edge_type, target, reasons in previous:
                for reason in reasons:
                    reconciler.queue({"from": source, "type": edge_type, "to": target}, day, reason)
            for item in issues:
                for reason in item["reasons"]:
                    reconciler.queue(item, day, reason)
            for item in reconciler.items:
                connection.execute("""INSERT INTO reconciliation_queue
                    (namespace, utc_day, from_urn, edge_type, to_urn, owner, reasons,
                     catalog_hash, category, subject, observed_at, last_observed_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s::text[],%s,%s,%s,%s,%s)
                    ON CONFLICT (namespace, utc_day, from_urn, edge_type, to_urn) WHERE namespace IS NOT NULL
                    DO UPDATE SET owner=EXCLUDED.owner, reasons=EXCLUDED.reasons,
                        catalog_hash=EXCLUDED.catalog_hash, category=EXCLUDED.category,
                        last_observed_at=EXCLUDED.last_observed_at""",
                    (self.namespace, day, item["from"], item["type"], item["to"], item["owner"], item["reasons"],
                     catalog_hash, ",".join(item["reasons"]), " | ".join(edge_key(item)), at, at))
            connection.execute("""INSERT INTO reconciliation_runs VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT (namespace, utc_day) DO UPDATE SET catalog_hash=EXCLUDED.catalog_hash,
                    metadata_hash=EXCLUDED.metadata_hash, item_count=EXCLUDED.item_count,
                    observed_at=EXCLUDED.observed_at""",
                (self.namespace, day, catalog_hash, metadata_hash, len(reconciler.items), at))
        # Set only after context-manager commit succeeds, including DDL.
        self._initialized = True
        return len(reconciler.items)


def live_issues(engine, catalog, at, *, with_hash=False):
    """Reconcile current, accepted evidence metadata, never fixture truth/captures.

    Flagd call spans lack a flag identity, so missing control observations route
    once per reader, as in the existing summary reconciliation boundary.
    """
    at = timestamp(at)
    day = at[:10]
    states = engine.snapshot(at, at)
    runtime_sources = set(engine.parameters["evidence"]["runtime_sources"])
    static, runtime, declared, disputed, flags = [], [], [], [], []
    # Existing in-process owner feedback is inspected only as metadata; this
    # worker does not add an owner authentication or feedback submission API.
    _, _, actions = engine._active_events(list(engine._operations.values()), at, at)
    for key, state in states.items():
        edge, sources = {**state.edge, "condition": state.condition}, set(state.sources)
        if edge["type"] == "OWNS":
            continue
        if len(state.expression_hashes) > 1 or actions.get(key, {}).get("action") in {"dispute", "reject"}:
            disputed.append(edge)
        if edge["type"] == "CONFIGURES":
            if "ci_static" in sources or "declared" in sources:
                flags.append(edge)
            continue
        if "ci_static" in sources:
            static.append(edge)
        if sources & runtime_sources:
            runtime.append(edge)
        if "declared" in sources:
            declared.append(edge)
    reconciler = Reconciler(catalog)
    def control_call(edge):
        return edge["type"] == "CALLS" and edge["to"] == "svc://otel-demo/flagd"
    reconciler.reconcile([e for e in static if not control_call(e)],
                         [e for e in runtime if not control_call(e)], day,
                         declared_edges=declared, disputed_edges=disputed)
    readers = {normalize(e["to"]) for e in flags}
    seen = {normalize(e["from"]) for e in runtime if control_call(e)}
    for reader in sorted(readers - seen):
        reconciler.queue({"from": reader, "type": "CALLS", "to": "svc://otel-demo/flagd"},
                         day, "flag-reader-without-runtime")
    issues = reconciler.items
    if with_hash:
        # A dispute on an already-candidate edge can change reasons without
        # changing its graph state. Dispatch is bound to both effective inputs.
        return issues, content_hash({"graph": {key: state.as_dict() for key, state in states.items()}, "issues": issues})
    return issues


class CatalogInputError(ValueError):
    """Invalid, incomplete or incorrectly bound catalog metadata."""


class _CatalogLoader(yaml.SafeLoader):
    pass


def _unique_mapping(loader, node):
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node)
        if key in result:
            raise CatalogInputError("Duplicate catalog mapping key")
        result[key] = loader.construct_object(value_node)
    return result


_CatalogLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _unique_mapping)


def _bundle(path, contracts):
    directory = Path(contracts)
    if not directory.is_dir():
        raise CatalogInputError("Catalog contracts directory is unavailable")
    catalog = Path(path).read_bytes()
    documents = {p.name: p.read_bytes() for p in sorted(directory.glob("*.yaml"))}
    inventory = {"catalog": hashlib.sha256(catalog).hexdigest(),
                 "contracts": {name: hashlib.sha256(body).hexdigest() for name, body in documents.items()}}
    return "sha256:" + content_hash(inventory), catalog, documents


def catalog_bundle_hash(path, contracts) -> str:
    """Hash exact bytes, including the complete sorted *.yaml contract inventory."""
    return _bundle(path, contracts)[0]


def load_bound_catalog(path, contracts, binding_path):
    """Read one verified byte snapshot; never hash files then parse newer bytes."""
    try:
        binding = json.loads(Path(binding_path).read_bytes())
        if not isinstance(binding, dict) or set(binding) != {"commit", "bundleHash"}:
            raise CatalogInputError("Catalog binding requires commit and bundleHash")
        if not isinstance(binding["commit"], str) or not re.fullmatch(r"[0-9a-f]{7,40}", binding["commit"]):
            raise CatalogInputError("Catalog binding requires an explicit source revision")
        digest, document, contracts = _bundle(path, contracts)
        if binding["bundleHash"] != digest:
            raise CatalogInputError("Catalog input does not match its revision binding")
        catalog = Catalog(document=yaml.load(document, Loader=_CatalogLoader),
                          contract_documents=[yaml.load(body, Loader=_CatalogLoader) for body in contracts.values()])
        return catalog, binding
    except Exception:
        # Parse errors can contain arbitrary source scalars; keep them out of logs.
        raise CatalogInputError("Catalog input is unavailable, invalid or unbound") from None


class CatalogRefresh:
    """Accept ownership replacements before publishing their current attributes."""

    def __init__(self, pipeline, repository=None):
        if pipeline.snapshots is None or not (repository or pipeline.route["repository"]):
            raise ValueError("Catalog refresh requires snapshot storage and an explicit catalog repository")
        self.route = {**pipeline.route, "repository": repository or pipeline.route["repository"]}
        pipeline._check_route(self.route)
        self.pipeline = pipeline
        self.unit = "unit://git/" + self.route["repository"] + "/lineage-catalog"
        self._accepted_binding = None
        with pipeline.archive.connection:
            source = json.dumps(self.route, sort_keys=True)
            bound = pipeline.archive.connection.execute("SELECT value FROM archive_settings WHERE key='catalog_route'").fetchone()
            if bound and bound[0] != source:
                raise ValueError("Catalog source route is already bound to this archive")
            pipeline.archive.connection.execute("INSERT OR IGNORE INTO archive_settings VALUES ('catalog_route',?)", (source,))
            pipeline.archive.connection.execute("""CREATE TABLE IF NOT EXISTS catalog_revision_bindings(
                revision TEXT PRIMARY KEY, bundle_hash TEXT NOT NULL)""")

    def _bind(self, binding):
        # The existing single writer owns this transaction and the acceptance journal.
        with self.pipeline.archive.connection as connection:
            row = connection.execute("SELECT bundle_hash FROM catalog_revision_bindings WHERE revision=?", (binding["commit"],)).fetchone()
            if row and row[0] != binding["bundleHash"]:
                raise CatalogInputError("Catalog revision was already bound to different input")
            connection.execute("INSERT OR IGNORE INTO catalog_revision_bindings VALUES (?,?)", (binding["commit"], binding["bundleHash"]))

    def apply(self, catalog, binding, at):
        at = timestamp(at)
        self._bind(binding)
        if self._accepted_binding == binding:
            return
        latest = None
        for kind, _, _, body in self.pipeline.archive.operations():
            if kind == "snapshot" and body["manifest"]["producer"] == CATALOG_PRODUCER and body["manifest"]["unit"]["urn"] == self.unit:
                manifest = body["manifest"]
                revision = manifest["unit"]
                self._bind({"commit": revision["commit"], "bundleHash": revision["contentHash"]})
                if latest is None or manifest["generation"] > latest["generation"]:
                    latest = manifest
        if latest and latest["unit"]["contentHash"] == binding["bundleHash"] and latest["unit"]["commit"] == binding["commit"]:
            manifest = latest
        else:
            publisher = self.pipeline.snapshots
            request = "catalog-" + content_hash({"previous": latest["generation"] if latest else 0, "binding": binding})
            manifest = publisher.completed(self.route, self.unit, CATALOG_PRODUCER, request)
            if manifest is None:
                generation = publisher.coordinator.reserve(self.route, self.unit, CATALOG_PRODUCER, request)
                revision = {"urn": self.unit, "contentHash": binding["bundleHash"], "commit": binding["commit"]}
                if self.route["pr"] is not None:
                    revision["pr"] = self.route["pr"]
                events = []
                for event in catalog.ownership_events(at, raw_ref="catalog-bundle://" + binding["bundleHash"].split(":", 1)[1]):
                    event["unit"] = revision
                    event["evidence"]["replaces"] = "unit"
                    events.append(prepare_event(event))
                snapshot = UnitSnapshot.build(self.unit, CATALOG_PRODUCER, generation, at, at, events)
                manifest = publisher.publish(snapshot, self.route, request, unit_revision=revision)
        # Re-delivery repairs a projection failure after durable acceptance.
        # Held or rejected snapshots never advance the in-memory refresh marker.
        self.pipeline.process_snapshot(manifest, recorded_at=at)
        self._accepted_binding = dict(binding)


class BoltCatalogProjection:
    """Latest catalog attributes only; never modifies lineage assertions/versions."""

    def __init__(self, store, *, timeout_seconds=5):
        self.store = store
        self.timeout_seconds = timeout_seconds

    def refresh(self, catalog, binding, at):
        with self.store._session() as session:
            # Explicit transaction avoids the driver's automatic retry loop.
            with session.begin_transaction(timeout=self.timeout_seconds) as tx:
                urns = {row["urn"] for row in tx.run(
                    "MATCH (n:LineageNode {namespace: $namespace}) RETURN n.urn AS urn", namespace=self.store.namespace)}
                urns.update(catalog.nodes)
                urns.update(catalog.fields)
                rows, unowned = [], 0
                for urn in sorted(urns):
                    if urn.startswith("team://"):
                        continue
                    row = {"urn": normalize(urn), "owner": None, "tier": None, "personal": None, "status": "unowned"}
                    try:
                        row.update(catalog.attributes(urn), status="owned")
                    except KeyError:
                        unowned += 1
                    rows.append(row)
                tx.run("""UNWIND $rows AS row
                    MERGE (n:LineageNode {namespace: $namespace, urn: row.urn})
                    SET n.owner=row.owner, n.tier=row.tier,
                        n.personal=CASE WHEN row.status='owned' THEN row.personal ELSE n.personal END,
                        n.catalogStatus=row.status, n.catalogVersion=$version,
                        n.catalogCommit=$commit, n.catalogRefreshedAt=$at""",
                       namespace=self.store.namespace, rows=rows, version=binding["bundleHash"],
                       commit=binding["commit"], at=timestamp(at)).consume()
                tx.commit()
        return {"nodes": len(rows), "unowned_nodes": unowned}


class OperationalCoordinator:
    """Bounded periodic work, retried without stopping the source-ingestion loop.

    Reconciliation runs at startup, each UTC day, and when accepted metadata or
    catalog content changes. Same-day items/reasons survive worker restarts.
    """

    def __init__(self, pipeline, *, catalog_path, contracts_path, binding_path,
                 queue_store, projection=None, catalog_repository=None, refresh_seconds=60, monotonic=time.monotonic):
        if not isinstance(refresh_seconds, (int, float)) or not math.isfinite(refresh_seconds) or not 0 < refresh_seconds <= 86400:
            raise ValueError("Operations refresh interval must be finite and bounded")
        if pipeline.store is not None and getattr(queue_store, "namespace", pipeline.store.namespace) != pipeline.store.namespace:
            raise ValueError("Operations queue must share the worker graph namespace")
        self.pipeline = pipeline
        self.catalog_path, self.contracts_path, self.binding_path = catalog_path, contracts_path, binding_path
        self.queue_store = queue_store
        self.projection = projection or BoltCatalogProjection(pipeline.store)
        self.catalog_refresh = CatalogRefresh(pipeline, catalog_repository)
        self.refresh_seconds, self.monotonic = refresh_seconds, monotonic
        self._next_due, self._failures = 0.0, 0
        self._attempt_day = self._last_queue_key = None
        self._queued = 0

    def tick(self, at=None):
        at = timestamp(at or datetime.now(timezone.utc).isoformat())
        day, now = at[:10], self.monotonic()
        if now < self._next_due and day == self._attempt_day:
            return None
        self._attempt_day = day
        phase = "catalog_invalid_or_unavailable"
        try:
            catalog, binding = load_bound_catalog(self.catalog_path, self.contracts_path, self.binding_path)
            phase = "catalog_acceptance_unavailable"
            self.catalog_refresh.apply(catalog, binding, at)
            phase = "catalog_projection_unavailable"
            projected = self.projection.refresh(catalog, binding, at)
            phase = "reconciliation_metadata_unowned"
            issues, metadata_hash = live_issues(self.pipeline.engine, catalog, at, with_hash=True)
            key = (day, binding["bundleHash"], metadata_hash)
            phase = "reconciliation_queue_unavailable"
            if key != self._last_queue_key:
                self._queued = self.queue_store.merge_day(catalog, day, issues, catalog_hash=binding["bundleHash"],
                                                           metadata_hash=metadata_hash, at=at)
                self._last_queue_key = key
        except Exception as error:
            if isinstance(error, CatalogInputError):
                phase = "catalog_invalid_or_unavailable"
            elif isinstance(error, KeyError):
                phase = "reconciliation_metadata_unowned"
            elif type(error).__name__ == "ReviewRequired":
                phase = "catalog_review_required"
            self._failures += 1
            self._next_due = now + min(self.refresh_seconds, 5 * 2 ** min(self._failures - 1, 6))
            return {"component": "operations", "status": "error", "category": phase, "day": day,
                    "retry_in_seconds": self._next_due - now}
        self._failures = 0
        self._next_due = now + self.refresh_seconds
        return {"component": "operations", "status": "degraded" if projected["unowned_nodes"] else "ok",
                "category": "catalog_nodes_unowned" if projected["unowned_nodes"] else "reconciled",
                "day": day, "queued_items": self._queued, **projected}
