"""WP-26: Access-history collector tests (Postgres db_span + pg_stat_statements, Snowflake, Databricks, XC-1/2/3)."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import json
import logging
import sqlite3
import threading

import pytest

from lineage.archive import EventArchive
from lineage.collectors import (
    AccessHistorySource,
    DatabricksLineageAdapter,
    DatabricksLineageTwin,
    PostgresAccessHistorySource,
    SnowflakeAccessHistoryAdapter,
    SnowflakeAccessHistoryTwin,
    collect_db_spans,
    collect_pg_stat_statements,
    collect_postgres_access,
    extract_sql_access,
    strip_literals_and_params,
)
from lineage.config import repository_root
from lineage.evidence import EvidenceEmitter, validate_event
from lineage.resolve import Resolver
from lineage.urn import normalize
from sqlglot.dialects.postgres import Postgres
from sqlglot.errors import ErrorLevel

FIXTURES = repository_root() / "fixtures/otel-demo-3.1.0"
BASE_NS = int(datetime(2026, 11, 27, 14, 17, tzinfo=timezone.utc).timestamp()) * 1_000_000_000


def _attrs(**values):
    return [{"key": k.replace("__", "."), "value": {"stringValue": v}} for k, v in values.items()]


def _span(trace, sid, kind, *, parent="", offset=0, attrs=None):
    return {
        "traceId": trace,
        "spanId": sid,
        "parentSpanId": parent,
        "kind": kind,
        "startTimeUnixNano": str(BASE_NS + offset),
        "attributes": attrs or [],
    }


def _resource(service, *spans):
    return {"resource": {"attributes": _attrs(service__name=service)}, "scopeSpans": [{"spans": list(spans)}]}


def _edge_map(events):
    out = {}
    for ev in events:
        e = ev["edge"]
        key = (
            f"{e['from']['namespace']}/{e['from']['name']}",
            e["type"],
            f"{e['to']['namespace']}/{e['to']['name']}",
        )
        out[key] = ev
    return out


# ---------------------------------------------------------------------------
# 1. SQLGlot 3 fixes + multi-dialect silent parsers + literal stripping
# ---------------------------------------------------------------------------


def test_sqlglot_fix1_postgres_bind_params_never_leak_as_columns():
    res = extract_sql_access(
        "SELECT p.id, p.name FROM catalog.products p WHERE p.id = @p0 AND p.name = @p12",
        dialect="postgres",
    )
    assert len(res.accesses) == 1
    assert res.accesses[0].verb == "READS"
    assert res.accesses[0].table == "catalog.products"
    assert res.accesses[0].columns == ("id", "name")
    assert "p0" not in res.accesses[0].columns
    assert "p12" not in res.accesses[0].columns

    # Unqualified SELECT @p0 also never leaks p0
    res2 = extract_sql_access("SELECT @p0, id FROM catalog.products WHERE id = @p1", dialect="postgres")
    assert res2.accesses[0].columns == ("id",)


def test_sqlglot_fix2_insert_select_and_cte_emit_both_writes_reads_and_derives():
    sql = """
    WITH staged AS (
        SELECT order_id, quantity * 2 AS scaled_qty
        FROM analytics_staging.stg_order_items
        WHERE quantity > 5
    )
    INSERT INTO analytics_marts.fct_summary (order_id, total_qty)
    SELECT order_id, SUM(scaled_qty)
    FROM staged
    GROUP BY order_id
    """
    res = extract_sql_access(sql, dialect="postgres")
    by_verb_table = {(a.verb, a.table): set(a.columns) for a in res.accesses}
    assert ("WRITES", "analytics_marts.fct_summary") in by_verb_table
    assert by_verb_table[("WRITES", "analytics_marts.fct_summary")] == {"order_id", "total_qty"}
    assert ("READS", "analytics_staging.stg_order_items") in by_verb_table
    assert by_verb_table[("READS", "analytics_staging.stg_order_items")] == {"order_id", "quantity"}
    # CTE name 'staged' must never leak as a physical table
    assert all(a.table != "staged" for a in res.accesses)

    direct = {(d.from_table, d.from_column, d.to_table, d.to_column, d.subtype) for d in res.derivations if d.dep_class == "DIRECT"}
    assert ("analytics_staging.stg_order_items", "order_id", "analytics_marts.fct_summary", "order_id", "IDENTITY") in direct
    assert ("analytics_staging.stg_order_items", "quantity", "analytics_marts.fct_summary", "total_qty", "AGGREGATION") in direct
    for d in res.derivations:
        if d.expr_hash:
            assert d.expr_hash.startswith("sha256:")


def test_sqlglot_fix3_ctas_and_create_view_emit_writes_target_and_reads_sources_without_cte_leak():
    sql = """
    CREATE TABLE analytics_marts.fct_order_value AS
    WITH items AS (
        SELECT order_id, SUM(quantity) AS item_count
        FROM analytics_staging.stg_order_items
        GROUP BY order_id
    )
    SELECT o.order_id, i.item_count, s.country
    FROM analytics_staging.stg_orders o
    JOIN items i ON i.order_id = o.order_id
    JOIN analytics_staging.stg_shipping s ON s.order_id = o.order_id
    """
    res = extract_sql_access(sql, dialect="postgres")
    by_verb_table = {(a.verb, a.table): set(a.columns) for a in res.accesses}
    assert by_verb_table[("WRITES", "analytics_marts.fct_order_value")] == {"order_id", "item_count", "country"}
    assert by_verb_table[("READS", "analytics_staging.stg_orders")] == {"order_id"}
    assert by_verb_table[("READS", "analytics_staging.stg_order_items")] == {"order_id", "quantity"}
    assert by_verb_table[("READS", "analytics_staging.stg_shipping")] == {"order_id", "country"}
    assert all(a.table != "items" for a in res.accesses)

    view_sql = 'CREATE VIEW analytics_staging.stg_orders AS SELECT order_id FROM accounting."order"'
    vres = extract_sql_access(view_sql, dialect="postgres")
    vmap = {(a.verb, a.table): set(a.columns) for a in vres.accesses}
    assert vmap[("WRITES", "analytics_staging.stg_orders")] == {"order_id"}
    assert vmap[("READS", "accounting.order")] == {"order_id"}


def test_sqlglot_update_delete_merge_and_expr_hash_literal_invariance():
    # Update & Delete
    ures = extract_sql_access("UPDATE accounting.shipping SET zip_code = @p0, city = 'SECRET_CITY' WHERE order_id = $1")
    assert ures.accesses[0].verb == "WRITES"
    assert ures.accesses[0].table == "accounting.shipping"
    assert set(ures.accesses[0].columns) == {"zip_code", "city"}

    dres = extract_sql_access("DELETE FROM accounting.orderitem WHERE order_id = 'SECRET_ORD'")
    assert dres.accesses[0].verb == "WRITES"
    assert dres.accesses[0].table == "accounting.orderitem"

    # Merge (Snowflake/Databricks)
    mres = extract_sql_access(
        "MERGE INTO tgt.orders t USING src.orders s ON t.order_id = s.order_id "
        "WHEN MATCHED THEN UPDATE SET t.status = s.status "
        "WHEN NOT MATCHED THEN INSERT (order_id, status) VALUES (s.order_id, s.status)",
        dialect="snowflake",
    )
    mmap = {(a.verb, a.table): set(a.columns) for a in mres.accesses}
    assert mmap[("WRITES", "tgt.orders")] == {"order_id", "status"}
    assert mmap[("READS", "src.orders")] == {"order_id", "status"}

    # Literal stripping invariance on exprHash
    q1 = "INSERT INTO marts.out (id, score) SELECT id, amount * 10 FROM staging.tx WHERE status = 'SECRET_A' AND flag = TRUE"
    q2 = "/* private comment */ INSERT INTO marts.out (id, score) SELECT id, amount * 9999 FROM staging.tx WHERE status = 'SECRET_B' AND flag = FALSE"
    r1 = extract_sql_access(q1, dialect="postgres")
    r2 = extract_sql_access(q2, dialect="postgres")
    assert r1.expr_hashes == r2.expr_hashes
    assert "SECRET_A" not in json.dumps(r1.__dict__, default=str)

    # Direct strip_literals_and_params check
    d = Postgres()
    sql_sample = "SELECT id FROM t WHERE a = 'SECRET_STR' AND b = @p0 AND c = $1 AND d = NULL AND e = TRUE"
    ast = Postgres.Parser(dialect=d, error_level=ErrorLevel.IMMEDIATE).parse(
        d.tokenize(sql_sample),
        sql_sample,
    )[0]
    rendered = strip_literals_and_params(ast).sql(dialect=d)
    assert "SECRET_STR" not in rendered
    assert "p0" not in rendered


# ---------------------------------------------------------------------------
# 2. Golden accounting (3 tables, 17/17 cols) & product-catalog (8 cols)
# ---------------------------------------------------------------------------


def test_postgres_db_span_golden_accounting_17_columns_and_product_catalog_8_columns(tmp_path):
    golden = json.loads((FIXTURES / "golden-graph.json").read_text())
    expected_accounting_cols = {}
    for edge in golden["field_edges"]:
        if edge["to"].startswith("postgres://astronomy-db/astronomy_db.accounting."):
            tbl, col = edge["to"].split("#")
            expected_accounting_cols.setdefault(normalize(tbl), set()).add(col)
    assert sum(len(cols) for cols in expected_accounting_cols.values()) == 17
    assert len(expected_accounting_cols) == 3

    observed = json.loads((FIXTURES / "capture-2026-11-27/observed-edges.json").read_text())
    expected_catalog_cols = set(
        next(d["columns"] for d in observed["database"] if d["to"].endswith("catalog.products"))
    )
    assert len(expected_catalog_cols) == 8

    accounting_batch = (
        'INSERT INTO accounting."order" (order_id) VALUES (@p0);\n'
        "INSERT INTO accounting.orderitem (item_cost_currency_code, item_cost_nanos, item_cost_units, order_id, product_id, quantity) "
        "VALUES (@p1, @p2, @p3, @p4, @p5, @p6);\n"
        "INSERT INTO accounting.shipping (city, country, order_id, shipping_cost_currency_code, shipping_cost_nanos, "
        "shipping_cost_units, shipping_tracking_id, state, street_address, zip_code) "
        "VALUES (@p7, @p8, @p9, @p10, @p11, @p12, @p13, @p14, @p15, @p16);"
    )
    catalog_select = (
        "SELECT categories, description, id, name, picture, price_currency_code, price_nanos, price_units "
        "FROM catalog.products WHERE id = $1"
    )
    traces = tmp_path / "traces.jsonl"
    traces.write_text(
        json.dumps(
            {
                "resourceSpans": [
                    _resource(
                        "accounting",
                        _span("t1", "s1", 3, attrs=_attrs(db__system__name="postgresql", db__user="astronomy_user", db__query__text=accounting_batch)),
                        _span("t1", "s2", 3, attrs=_attrs(db__system__name="postgresql", db__user="astronomy_user")),  # connection span
                    ),
                    _resource(
                        "product-catalog",
                        _span("t2", "s3", 3, attrs=_attrs(db__system__name="postgresql", db__user="astronomy_user", db__query__text=catalog_select)),
                    ),
                ]
            }
        )
        + "\n"
    )

    res = collect_db_spans(tmp_path)
    emap = _edge_map(res.events)

    assert res.diagnostics["connection_spans_skipped"] == 1
    assert len(res.events) == 4
    for ev in res.events:
        validate_event(ev)
        assert ev["evidence"]["source"] == "db_span"
        assert ev["evidence"]["weight"] == pytest.approx(0.90)
        assert ev["evidence"]["runtime"] is True
        assert ev["evidence"]["replaces"] == "none"

    # Accounting 3 tables and 17/17 golden columns
    observed_acc_cols = {}
    for tbl_urn, want_cols in expected_accounting_cols.items():
        ev = emap[("svc://otel-demo/accounting", "WRITES", tbl_urn)]
        assert set(ev["edge"]["columns"]) == want_cols
        observed_acc_cols[tbl_urn] = set(ev["edge"]["columns"])
    assert sum(len(v) for v in observed_acc_cols.values()) == 17

    # Product-catalog 8 columns
    cat_ev = emap[("svc://otel-demo/product-catalog", "READS", "postgres://astronomy-db/astronomy_db.catalog.products")]
    assert set(cat_ev["edge"]["columns"]) == expected_catalog_cols

    # Shared login never attributed, hygiene finding emitted
    assert "astronomy_user" not in json.dumps(res.events)
    assert any(f.kind == "shared_login_hygiene" and f.login == "astronomy_user" for f in res.hygiene_findings)


# ---------------------------------------------------------------------------
# 3. pg_stat_statements: 100% analytics_dbt, 0% astronomy_user, adversarial login poisoning
# ---------------------------------------------------------------------------


def test_pg_stat_statements_attributes_100pct_dbt_0pct_login_including_poisoned_rows():
    rows = [
        {
            "queryid": "q-stg-orders",
            "query": 'CREATE VIEW analytics_staging.stg_orders AS SELECT order_id FROM accounting."order"',
            "usename": "astronomy_user",  # poisoned shared login!
            "observed_at": "2026-11-27T14:21:15Z",
            "calls": 3,
        },
        {
            "queryid": "q-stg-order-items",
            "query": "CREATE TABLE analytics_staging.stg_order_items AS SELECT order_id, product_id, quantity, item_cost_currency_code, item_cost_units, item_cost_nanos FROM accounting.orderitem WHERE quantity > 0",
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:21:25Z",
        },
        {
            "queryid": "q-stg-shipping",
            "query": "CREATE TABLE analytics_staging.stg_shipping AS SELECT order_id, country, zip_code FROM accounting.shipping",
            "usename": None,  # omitted login!
            "observed_at": "2026-11-27T14:21:35Z",
        },
        {
            "queryid": "q-fct-order-value",
            "query": "CREATE TABLE analytics_marts.fct_order_value AS SELECT o.order_id, i.quantity, s.country FROM analytics_staging.stg_orders o JOIN analytics_staging.stg_order_items i ON i.order_id = o.order_id JOIN analytics_staging.stg_shipping s ON s.order_id = o.order_id",
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:21:45Z",
        },
        {
            "queryid": "q-standalone-select",
            "query": "SELECT order_id FROM accounting.shipping",
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:21:55Z",
        },
        # Adversarial poisoned row: usename is "analytics_dbt" but query writes unknown table with no tag
        {
            "queryid": "q-poisoned-login",
            "query": "INSERT INTO mystery.audit_log (msg) VALUES ('SECRET_VAL')",
            "usename": "analytics_dbt",
            "observed_at": "2026-11-27T14:21:58Z",
        },
    ]
    res = collect_pg_stat_statements(rows)
    assert res.diagnostics["unattributed_statements"] == 1

    access_events = [ev for ev in res.events if ev["edge"]["type"] in ("READS", "WRITES")]
    assert len(access_events) > 0
    for ev in res.events:
        validate_event(ev)
        assert ev["evidence"]["source"] == "access_history"
        assert ev["evidence"]["weight"] == pytest.approx(0.95)

    # 100% of READS/WRITES from dbt queries attribute to analytics_dbt; 0 to astronomy_user
    sources = {f"{ev['edge']['from']['namespace']}/{ev['edge']['from']['name']}" for ev in access_events}
    assert sources == {"svc://otel-demo/analytics_dbt"}
    assert "astronomy_user" not in json.dumps(res.events)
    assert "mystery" not in json.dumps(res.events)
    assert any(f.kind == "shared_login_hygiene" and f.login == "astronomy_user" for f in res.hygiene_findings)


def test_postgres_combined_db_span_precedence_and_protocol_compliance():
    source = PostgresAccessHistorySource()
    assert isinstance(source, AccessHistorySource)
    export_docs = {
        "traces.jsonl": [
            {
                "resourceSpans": [
                    _resource(
                        "accounting",
                        _span(
                            "t1",
                            "s1",
                            3,
                            attrs=_attrs(
                                db__system__name="postgresql",
                                db__user="astronomy_user",
                                db__query__text='INSERT INTO accounting."order" (order_id) VALUES (@p0)',
                            ),
                        ),
                    )
                ]
            }
        ]
    }
    pg_rows = [
        # Covered by db_span (accounting) -> skipped cleanly without duplicating
        {
            "queryid": "q-acc",
            "query": 'INSERT INTO accounting."order" (order_id) VALUES ($1)',
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:17:30Z",
        },
        # Unspanned dbt read -> attributed to analytics_dbt via application_name / table rule
        {
            "queryid": "q-dbt",
            "application_name": "dbt",
            "query": '/* {"app": "dbt", "secret_val": "DO_NOT_STORE"} */ SELECT order_id FROM accounting."order"',
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:17:40Z",
        },
    ]
    res = source.collect(export_documents=export_docs, pg_stat_rows=pg_rows)
    assert res.diagnostics["covered_by_db_span"] == 1
    emap = _edge_map(res.events)
    assert emap[("svc://otel-demo/accounting", "WRITES", "postgres://astronomy-db/astronomy_db.accounting.order")]["evidence"]["source"] == "db_span"
    assert emap[("svc://otel-demo/analytics_dbt", "READS", "postgres://astronomy-db/astronomy_db.accounting.order")]["evidence"]["source"] == "access_history"
    assert "DO_NOT_STORE" not in json.dumps(res.events)


# ---------------------------------------------------------------------------
# 4. Snowflake ACCESS_HISTORY & Databricks system.access.* Twins
# ---------------------------------------------------------------------------


def test_snowflake_twin_json_and_sqlite_non_login_attribution_and_expr_hash_invariance(tmp_path):
    rows = [
        {
            "QUERY_ID": "01b2c3d4-0001",
            "QUERY_START_TIME": "2026-11-27T14:30:12Z",
            "USER_NAME": "SHARED_SVC_USER",
            "ROLE_NAME": "TRANSFORMER",
            "QUERY_TAG": '{"app": "analytics_dbt"}',
            "QUERY_TEXT": "INSERT INTO ANALYTICS.MARTS.FCT_ORDERS (ORDER_ID, NET_TOTAL) SELECT ORDER_ID, AMOUNT * 100 FROM ANALYTICS.RAW.ORDERS WHERE REGION = 'SECRET_REGION_X'",
            "DIRECT_OBJECTS_ACCESSED": [
                {"objectName": "ANALYTICS.RAW.ORDERS", "columns": [{"columnName": "ORDER_ID"}, {"columnName": "AMOUNT"}]}
            ],
            "BASE_OBJECTS_ACCESSED": [
                {"objectName": "ANALYTICS.RAW.ORDERS", "columns": [{"columnName": "ORDER_ID"}, {"columnName": "AMOUNT"}]}
            ],
            "OBJECTS_MODIFIED": [
                {
                    "objectName": "ANALYTICS.MARTS.FCT_ORDERS",
                    "columns": [
                        {"columnName": "ORDER_ID", "directSources": [{"objectName": "ANALYTICS.RAW.ORDERS", "columnName": "ORDER_ID"}]},
                        {"columnName": "NET_TOTAL", "directSources": [{"objectName": "ANALYTICS.RAW.ORDERS", "columnName": "AMOUNT"}]},
                    ],
                }
            ],
        }
    ]
    json_path = tmp_path / "sf_access_history.json"
    json_path.write_text(json.dumps(rows))

    db_path = tmp_path / "sf_twin.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE access_history (QUERY_ID TEXT, QUERY_START_TIME TEXT, USER_NAME TEXT, ROLE_NAME TEXT, QUERY_TAG TEXT, QUERY_TEXT TEXT, DIRECT_OBJECTS_ACCESSED TEXT, BASE_OBJECTS_ACCESSED TEXT, OBJECTS_MODIFIED TEXT)"
    )
    r = rows[0]
    conn.execute(
        "INSERT INTO access_history VALUES (?,?,?,?,?,?,?,?,?)",
        (
            r["QUERY_ID"],
            r["QUERY_START_TIME"],
            r["USER_NAME"],
            r["ROLE_NAME"],
            r["QUERY_TAG"],
            r["QUERY_TEXT"].replace("SECRET_REGION_X", "OTHER_SECRET").replace("100", "999"),
            json.dumps(r["DIRECT_OBJECTS_ACCESSED"]),
            json.dumps(r["BASE_OBJECTS_ACCESSED"]),
            json.dumps(r["OBJECTS_MODIFIED"]),
        ),
    )
    conn.commit()
    conn.close()

    adapter = SnowflakeAccessHistoryAdapter(account="acme-prod")
    assert isinstance(adapter, AccessHistorySource)
    res_json = adapter.collect(twin=SnowflakeAccessHistoryTwin(json_path))
    res_sql = adapter.collect(twin=SnowflakeAccessHistoryTwin(db_path))

    for res in (res_json, res_sql):
        assert len(res.events) == 3  # READS, WRITES, DERIVES
        for ev in res.events:
            validate_event(ev)
            assert ev["evidence"]["source"] == "access_history"
            assert ev["evidence"]["weight"] == pytest.approx(0.95)
        serialized = json.dumps(res.events)
        assert "SHARED_SVC_USER" not in serialized
        assert "SECRET_REGION_X" not in serialized
        assert "OTHER_SECRET" not in serialized

    der_json = _edge_map(res_json.events)[("snowflake://acme-prod/ANALYTICS.RAW.ORDERS", "DERIVES", "snowflake://acme-prod/ANALYTICS.MARTS.FCT_ORDERS")]
    der_sql = _edge_map(res_sql.events)[("snowflake://acme-prod/ANALYTICS.RAW.ORDERS", "DERIVES", "snowflake://acme-prod/ANALYTICS.MARTS.FCT_ORDERS")]
    assert der_json["edge"]["elements"] == der_sql["edge"]["elements"]


def test_databricks_twin_table_and_column_lineage_entity_attribution(tmp_path):
    payload = {
        "table_lineage": [
            {
                "statement_id": "dbx-stmt-1",
                "event_time": "2026-11-27T14:35:22Z",
                "entity_type": "JOB",
                "entity_id": "job-99",
                "created_by": "shared-bot@example.com",
                "source_table_full_name": "main.bronze.orders_raw",
                "target_table_full_name": "main.silver.orders_clean",
                "statement_text": "INSERT INTO main.silver.orders_clean (order_id, total_usd) SELECT order_id, amount * 1.1 FROM main.bronze.orders_raw WHERE customer_email = 'SECRET@EXAMPLE.COM'",
            }
        ],
        "column_lineage": [
            {
                "statement_id": "dbx-stmt-1",
                "event_time": "2026-11-27T14:35:22Z",
                "entity_type": "JOB",
                "entity_id": "job-99",
                "created_by": "shared-bot@example.com",
                "source_table_full_name": "main.bronze.orders_raw",
                "source_column_name": "order_id",
                "target_table_full_name": "main.silver.orders_clean",
                "target_column_name": "order_id",
                "statement_text": "INSERT INTO main.silver.orders_clean (order_id, total_usd) SELECT order_id, amount * 1.1 FROM main.bronze.orders_raw WHERE customer_email = 'SECRET@EXAMPLE.COM'",
            },
            {
                "statement_id": "dbx-stmt-1",
                "event_time": "2026-11-27T14:35:22Z",
                "entity_type": "JOB",
                "entity_id": "job-99",
                "created_by": "shared-bot@example.com",
                "source_table_full_name": "main.bronze.orders_raw",
                "source_column_name": "amount",
                "target_table_full_name": "main.silver.orders_clean",
                "target_column_name": "total_usd",
                "statement_text": "INSERT INTO main.silver.orders_clean (order_id, total_usd) SELECT order_id, amount * 1.1 FROM main.bronze.orders_raw WHERE customer_email = 'SECRET@EXAMPLE.COM'",
            },
        ],
    }
    json_path = tmp_path / "dbx_lineage.json"
    json_path.write_text(json.dumps(payload))

    adapter = DatabricksLineageAdapter(workspace="ws-prod")
    assert isinstance(adapter, AccessHistorySource)
    res = adapter.collect(twin=DatabricksLineageTwin(json_path))
    assert len(res.events) == 3  # READS, WRITES, DERIVES
    for ev in res.events:
        validate_event(ev)
        assert ev["evidence"]["source"] == "access_history"
        assert ev["evidence"]["weight"] == pytest.approx(0.95)
    serialized = json.dumps(res.events)
    assert "shared-bot@example.com" not in serialized
    assert "SECRET@EXAMPLE.COM" not in serialized

    emap = _edge_map(res.events)
    assert ("svc://databricks-ws-prod/job/job-99", "READS", "databricks://ws-prod/main.bronze.orders_raw") in emap
    assert ("svc://databricks-ws-prod/job/job-99", "WRITES", "databricks://ws-prod/main.silver.orders_clean") in emap
    der = emap[("databricks://ws-prod/main.bronze.orders_raw", "DERIVES", "databricks://ws-prod/main.silver.orders_clean")]
    assert {(el["from"], el["to"], el["subtype"]) for el in der["edge"]["elements"]} == {
        ("order_id", "order_id", "IDENTITY"),
        ("amount", "total_usd", "TRANSFORMATION"),
    }


# ---------------------------------------------------------------------------
# 5. XC-1 Literal/Param Sentinel Scan, XC-2 Archive Round-Trip, XC-3 Emitter
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_sql",
    [
        "LOCK TABLE accounting.shipping IN ACCESS EXCLUSIVE MODE -- SECRET_SENTINEL_1",
        "DO $$ BEGIN RAISE NOTICE 'SECRET_SENTINEL_1'; END $$",
        "EXECUTE proc('SECRET_SENTINEL_1', 4111111111111111)",
        "SELECT 'SECRET_SENTINEL_1",
        "INSERT INTO accounting.shipping (order_id, zip_code) VALUES ('SECRET_SENTINEL_1', '99999')",
    ],
)
def test_xc1_zero_literals_or_sqlglot_warnings_across_events_diagnostics_logs_and_archive(
    tmp_path, capsys, caplog, bad_sql
):
    caplog.set_level(logging.DEBUG)
    logger = logging.getLogger("sqlglot")
    before = (logger.level, logger.disabled, logger.propagate, list(logger.handlers), list(logger.filters))

    export_docs = {
        "traces.jsonl": [
            {
                "resourceSpans": [
                    _resource(
                        "accounting",
                        _span(
                            "t1",
                            "s1",
                            3,
                            attrs=_attrs(db__system__name="postgresql", db__user="astronomy_user", db__query__text=bad_sql),
                        ),
                    )
                ]
            }
        ]
    }
    res = collect_postgres_access(
        export_documents=export_docs,
        pg_stat_rows=[{"queryid": "q1", "query": bad_sql, "usename": "astronomy_user", "observed_at": "2026-11-27T14:17:00Z"}],
    )

    archive = EventArchive(tmp_path / "archive")
    for ev in res.events:
        digest = archive.stage(ev, ev["eventTime"])
        archive.accept(digest, [])
        loaded = archive.resolve(ev["evidence"]["rawRef"])
        assert ev in loaded

    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""
    assert not [r for r in caplog.records if r.name.startswith("sqlglot")]
    assert before == (logger.level, logger.disabled, logger.propagate, list(logger.handlers), list(logger.filters))

    haystack = json.dumps(
        {
            "events": res.events,
            "diagnostics": res.diagnostics,
            "hygiene": [f.__dict__ for f in res.hygiene_findings],
        }
    )
    for sentinel in ("SECRET_SENTINEL_1", "4111111111111111", "99999"):
        assert sentinel not in haystack
    archive.close()


def test_xc3_evidence_emitter_never_blocks_on_stalled_or_broken_transport(tmp_path):
    gate = threading.Event()

    def stalled_transport(_event):
        gate.wait(timeout=0.5)
        raise ConnectionError("broker down")

    emitter = EvidenceEmitter(stalled_transport, max_queue=2)
    export_docs = {
        "traces.jsonl": [
            {
                "resourceSpans": [
                    _resource(
                        "product-catalog",
                        _span(
                            "t1",
                            "s1",
                            3,
                            attrs=_attrs(
                                db__system__name="postgresql",
                                db__query__text="SELECT id, name FROM catalog.products WHERE id = @p0",
                            ),
                        ),
                    )
                ]
            }
        ]
    }
    res = collect_db_spans(export_documents=export_docs)
    for _ in range(10):
        emitter.emit(res.events[0])
    assert emitter.dropped >= 1
    gate.set()
    emitter.close(timeout=0.2)


# ---------------------------------------------------------------------------
# 6. Iteration 2 Remediation Regression Tests (XC-1, SQL edge cases, O(1) calls, D27)
# ---------------------------------------------------------------------------


def test_named_at_bind_params_stripped_while_genuine_abs_preserved(tmp_path):
    # Postgres: @secret_bind_token stripped & excluded from columns/EventArchive; ABS(amount) preserved
    sql = "SELECT order_id, ABS(amount) AS abs_amt, @secret_bind_token FROM accounting.shipping WHERE zip_code = @secret_zip"
    res = extract_sql_access(sql, dialect="postgres")
    assert len(res.accesses) == 1
    assert res.accesses[0].verb == "READS"
    assert res.accesses[0].table == "accounting.shipping"
    assert res.accesses[0].columns == ("amount", "order_id", "zip_code")
    assert "secret_bind_token" not in res.accesses[0].columns
    assert "secret_zip" not in res.accesses[0].columns

    # Direct strip_literals_and_params on standard Postgres.Parser AST preserves ABS(amount) and strips @secret_bind_token
    d = Postgres()
    ast = Postgres.Parser(dialect=d, error_level=ErrorLevel.IMMEDIATE).parse(d.tokenize(sql), sql)[0]
    rendered = strip_literals_and_params(ast).sql(dialect=d)
    assert "ABS(amount)" in rendered
    assert "secret_bind_token" not in rendered
    assert "secret_zip" not in rendered

    # End-to-end collect_db_spans + EventArchive check
    export_docs = {
        "traces.jsonl": [
            {
                "resourceSpans": [
                    _resource(
                        "accounting",
                        _span(
                            "t-bind",
                            "s-bind",
                            3,
                            attrs=_attrs(
                                db__system__name="postgresql",
                                db__user="astronomy_user",
                                db__query__text="SELECT order_id, ABS(amount) FROM accounting.shipping WHERE zip_code = @secret_bind_token",
                            ),
                        ),
                    )
                ]
            }
        ]
    }
    span_res = collect_db_spans(export_documents=export_docs)
    archive = EventArchive(tmp_path / "bind_archive")
    for ev in span_res.events:
        digest = archive.stage(ev, ev["eventTime"])
        archive.accept(digest, [])
        loaded = archive.resolve(ev["evidence"]["rawRef"])
        assert "secret_bind_token" not in json.dumps(loaded)
        assert set(ev["edge"]["columns"]) == {"amount", "order_id", "zip_code"}
    archive.close()

    # Snowflake named @var stripped & exprHash invariant
    sf1 = extract_sql_access("SELECT a FROM t WHERE x = :1 AND y = @var_alpha AND z = $1", dialect="snowflake")
    sf2 = extract_sql_access("SELECT a FROM t WHERE x = :2 AND y = @var_beta AND z = $2", dialect="snowflake")
    assert sf1.expr_hashes == sf2.expr_hashes
    d_sf = extract_sql_access("SELECT a, ABS(amount) FROM t WHERE y = @my_named_var", dialect="snowflake")
    assert d_sf.accesses[0].columns == ("a", "amount", "y")
    assert "my_named_var" not in d_sf.accesses[0].columns


def test_non_literal_sqlglot_nodes_stripped_and_expr_hash_invariant():
    pg1 = extract_sql_access(
        "SELECT id FROM t WHERE a = $$dollar_secret_1$$ AND b = B'101010' AND c = X'deadbeef' AND d = E'esc_secret_1' AND e = N'nat_1' AND f = U&'uni_1'",
        dialect="postgres",
    )
    pg2 = extract_sql_access(
        "SELECT id FROM t WHERE a = $$dollar_secret_2$$ AND b = B'010101' AND c = X'cafebabe' AND d = E'esc_secret_2' AND e = N'nat_2' AND f = U&'uni_2'",
        dialect="postgres",
    )
    assert pg1.expr_hashes == pg2.expr_hashes

    sf1 = extract_sql_access("SELECT id FROM t WHERE a = $$sf_sec_1$$ AND b = X'deadbeef'", dialect="snowflake")
    sf2 = extract_sql_access("SELECT id FROM t WHERE a = $$sf_sec_2$$ AND b = X'cafebabe'", dialect="snowflake")
    assert sf1.expr_hashes == sf2.expr_hashes

    dbx1 = extract_sql_access("SELECT id FROM t WHERE a = r'raw_sec_1' AND b = X'deadbeef'", dialect="databricks")
    dbx2 = extract_sql_access("SELECT id FROM t WHERE a = r'raw_sec_2' AND b = X'cafebabe'", dialect="databricks")
    assert dbx1.expr_hashes == dbx2.expr_hashes

    d = Postgres()
    raw_sql = "SELECT id FROM t WHERE a = $$dollar_secret$$ AND b = B'101010' AND c = X'deadbeef' AND d = E'esc_secret' AND e = N'nat_secret'"
    ast = Postgres.Parser(dialect=d, error_level=ErrorLevel.IMMEDIATE).parse(d.tokenize(raw_sql), raw_sql)[0]
    rendered = strip_literals_and_params(ast).sql(dialect=d)
    for secret in ("dollar_secret", "101010", "deadbeef", "esc_secret", "nat_secret"):
        assert secret not in rendered


def test_ctas_with_union_cte_union_and_update_from_lineage():
    # 1. CREATE TABLE ... AS WITH ... UNION ALL ...
    ctas_sql = (
        "CREATE TABLE analytics_marts.u AS "
        "WITH c AS (SELECT order_id FROM analytics_staging.stg_orders) "
        "SELECT order_id FROM c "
        "UNION ALL "
        "SELECT order_id FROM analytics_staging.stg_shipping"
    )
    ctas_res = extract_sql_access(ctas_sql, dialect="postgres")
    ctas_direct = {(d.from_table, d.from_column, d.to_column) for d in ctas_res.derivations if d.dep_class == "DIRECT"}
    assert ("analytics_staging.stg_orders", "order_id", "order_id") in ctas_direct
    assert ("analytics_staging.stg_shipping", "order_id", "order_id") in ctas_direct
    assert all(a.table != "c" for a in ctas_res.accesses)

    # 2. WITH c1 AS (... UNION ALL ...) INSERT INTO ...
    ins_sql = (
        'WITH c1 AS (SELECT order_id FROM accounting."order" UNION ALL SELECT order_id FROM accounting.shipping) '
        "INSERT INTO analytics_marts.fct_orders (order_id) SELECT order_id FROM c1"
    )
    ins_res = extract_sql_access(ins_sql, dialect="postgres")
    ins_direct = {(d.from_table, d.from_column, d.to_table, d.to_column) for d in ins_res.derivations if d.dep_class == "DIRECT"}
    assert ("accounting.order", "order_id", "analytics_marts.fct_orders", "order_id") in ins_direct
    assert ("accounting.shipping", "order_id", "analytics_marts.fct_orders", "order_id") in ins_direct

    # 3. UPDATE ... FROM ...
    upd_sql = 'UPDATE accounting.shipping s SET zip_code = o.zip FROM accounting."order" o WHERE s.order_id = o.order_id'
    upd_res = extract_sql_access(upd_sql, dialect="postgres")
    by_vt = {(a.verb, a.table): set(a.columns) for a in upd_res.accesses}
    assert by_vt[("WRITES", "accounting.shipping")] == {"zip_code"}
    assert by_vt[("READS", "accounting.order")] == {"order_id", "zip"}


def test_pg_stat_statements_million_calls_is_o1_and_accumulates_count():
    import time

    t0 = time.perf_counter()
    res = collect_pg_stat_statements(
        [
            {
                "queryid": "q-hot",
                "query": "SELECT id, name FROM catalog.products WHERE id = $1",
                "observed_at": "2026-11-27T14:21:00Z",
                "calls": 1_000_000,
            }
        ]
    )
    elapsed = time.perf_counter() - t0
    assert elapsed < 2.0
    assert len(res.events) == 1
    assert res.events[0]["evidence"]["count"] == 1_000_000


def test_pg_stat_statements_workload_tag_and_comment_hardening():
    rows = [
        # 1. Known db.user login in application_name on unknown table -> rejected
        {
            "queryid": "q-login-app",
            "query": "SELECT secret_col FROM private.audit_table",
            "application_name": "astronomy_user",
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:21:00Z",
        },
        # 2. Arbitrary login matching usename in application_name -> rejected
        {
            "queryid": "q-poison-user",
            "query": "SELECT secret_col FROM private.audit_table",
            "application_name": "poison_user",
            "usename": "poison_user",
            "observed_at": "2026-11-27T14:21:00Z",
        },
        # 3. Whitespace / payload comment JSON -> rejected
        {
            "queryid": "q-comment-space",
            "query": '/* {"app": "SECRET PAYLOAD VALUE"} */ SELECT secret_col FROM private.audit_table',
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:21:00Z",
        },
        # 4. String literal mimicking JSON comment -> ignored (not a SQL comment token)
        {
            "queryid": "q-literal-comment",
            "query": """SELECT secret_col FROM private.audit_table WHERE note = '/* {"app": "evil_literal"} */'""",
            "usename": "astronomy_user",
            "observed_at": "2026-11-27T14:21:00Z",
        },
        # 5. Legitimate dbt job with both usename="analytics_dbt" and application_name="analytics_dbt" -> still attributed
        {
            "queryid": "q-legit-dbt",
            "query": 'SELECT order_id FROM accounting."order"',
            "application_name": "analytics_dbt",
            "usename": "analytics_dbt",
            "observed_at": "2026-11-27T14:21:00Z",
        },
    ]
    res = collect_pg_stat_statements(rows)
    assert res.diagnostics["unattributed_statements"] == 4
    assert len(res.events) == 1
    ev = res.events[0]
    assert ev["edge"]["from"] == {"namespace": "svc://otel-demo", "name": "analytics_dbt"}
    serialized = json.dumps(res.events)
    for bad in ("astronomy_user", "poison_user", "SECRET PAYLOAD VALUE", "SECRET%20PAYLOAD%20VALUE", "evil_literal"):
        assert bad not in serialized


# ---------------------------------------------------------------------------
# 7. Iteration 3 Remediation Regression Tests (postfix @var, JSONL twins, SF hardening, empty SQLite)
# ---------------------------------------------------------------------------


def test_postfix_wrapped_at_bind_params_stripped_while_abs_cast_preserved(tmp_path):
    queries = [
        "SELECT order_id FROM accounting.shipping WHERE zip_code = @secret_cast::text",
        "SELECT order_id FROM accounting.shipping WHERE id = @secret_arr[1]",
        "SELECT order_id FROM accounting.shipping WHERE id = @secret_nested[1]::text",
        "SELECT order_id FROM accounting.shipping WHERE payload = @secret_json::jsonb['k']",
    ]
    for sql in queries:
        res = extract_sql_access(sql, dialect="postgres")
        assert len(res.accesses) == 1
        assert res.accesses[0].verb == "READS"
        assert res.accesses[0].table == "accounting.shipping"
        cols = res.accesses[0].columns
        assert "order_id" in cols
        assert not any("secret" in c for c in cols)

    # Genuine ABS(amount::int) and ABS(arr[1]) must still preserve column lineage
    abs_res = extract_sql_access('SELECT ABS(amount::int) FROM accounting."order"', dialect="postgres")
    assert abs_res.accesses[0].columns == ("amount",)

    # Direct strip_literals_and_params on standard Postgres.Parser AST
    d = Postgres()
    mixed_sql = (
        "SELECT @secret_cast::text, @secret_arr[1], @secret_nested[1]::text, "
        "@secret_json::jsonb['k'], ABS(amount::int) FROM accounting.\"order\""
    )
    ast = Postgres.Parser(dialect=d, error_level=ErrorLevel.IMMEDIATE).parse(d.tokenize(mixed_sql), mixed_sql)[0]
    rendered = strip_literals_and_params(ast).sql(dialect=d)
    for leak in ("secret_cast", "secret_arr", "secret_nested", "secret_json", "'k'"):
        assert leak not in rendered
    assert "ABS(CAST(amount AS INT))" in rendered

    # End-to-end collect_db_spans + EventArchive receipt check
    export_docs = {
        "traces.jsonl": [
            {
                "resourceSpans": [
                    _resource(
                        "accounting",
                        _span(
                            "t-postfix",
                            "s-postfix",
                            3,
                            attrs=_attrs(
                                db__system__name="postgresql",
                                db__user="astronomy_user",
                                db__query__text=(
                                    "SELECT order_id FROM accounting.shipping "
                                    "WHERE zip_code = @secret_cast::text AND id = @secret_arr[1]"
                                ),
                            ),
                        ),
                    )
                ]
            }
        ]
    }
    span_res = collect_db_spans(export_documents=export_docs)
    archive = EventArchive(tmp_path / "postfix_archive")
    for ev in span_res.events:
        digest = archive.stage(ev, ev["eventTime"])
        archive.accept(digest, [])
        loaded = archive.resolve(ev["evidence"]["rawRef"])
        serialized = json.dumps(loaded)
        assert "secret_cast" not in serialized
        assert "secret_arr" not in serialized
        assert set(ev["edge"]["columns"]) == {"id", "order_id", "zip_code"}
    archive.close()


def test_snowflake_and_databricks_twins_read_multiline_jsonl_and_empty_sqlite(tmp_path):
    sf_row_1 = {
        "QUERY_ID": "sf-q1",
        "QUERY_START_TIME": "2026-11-27T14:30:00Z",
        "USER_NAME": "SHARED_SVC",
        "QUERY_TAG": '{"app": "analytics_dbt"}',
        "DIRECT_OBJECTS_ACCESSED": [{"objectName": "ANALYTICS.RAW.ORDERS", "columns": [{"columnName": "ORDER_ID"}]}],
        "BASE_OBJECTS_ACCESSED": [],
        "OBJECTS_MODIFIED": [],
    }
    sf_row_2 = {**sf_row_1, "QUERY_ID": "sf-q2"}
    sf_jsonl = tmp_path / "sf_rows.jsonl"
    sf_jsonl.write_text(json.dumps(sf_row_1) + "\n\n" + json.dumps(sf_row_2) + "\n", encoding="utf-8")

    sf_rows = SnowflakeAccessHistoryTwin(sf_jsonl).read_rows()
    assert [r["QUERY_ID"] for r in sf_rows] == ["sf-q1", "sf-q2"]
    sf_res = SnowflakeAccessHistoryAdapter().collect(twin=SnowflakeAccessHistoryTwin(sf_jsonl))
    assert len(sf_res.events) == 1
    assert sf_res.events[0]["evidence"]["count"] == 2

    # Empty SQLite DB lacking access_history table returns [] cleanly
    sf_empty_db = tmp_path / "sf_empty.sqlite3"
    conn = sqlite3.connect(sf_empty_db)
    conn.execute("CREATE TABLE unrelated (x TEXT)")
    conn.commit()
    conn.close()
    assert SnowflakeAccessHistoryTwin(sf_empty_db).read_rows() == []

    # Databricks multi-line JSONL with both table_lineage and column_lineage lines
    dbx_tbl_1 = {
        "statement_id": "dbx-1",
        "event_time": "2026-11-27T14:35:00Z",
        "entity_type": "JOB",
        "entity_id": "job-1",
        "source_table_full_name": "main.bronze.orders",
        "target_table_full_name": "main.silver.orders",
    }
    dbx_col_1 = {
        "statement_id": "dbx-1",
        "event_time": "2026-11-27T14:35:00Z",
        "entity_type": "JOB",
        "entity_id": "job-1",
        "source_table_full_name": "main.bronze.orders",
        "source_column_name": "order_id",
        "target_table_full_name": "main.silver.orders",
        "target_column_name": "order_id",
    }
    dbx_jsonl = tmp_path / "dbx_lineage.jsonl"
    dbx_jsonl.write_text(json.dumps(dbx_tbl_1) + "\n" + json.dumps(dbx_col_1) + "\n", encoding="utf-8")
    t_rows, c_rows = DatabricksLineageTwin(dbx_jsonl).read_tables()
    assert len(t_rows) == 1 and len(c_rows) == 1
    dbx_res = DatabricksLineageAdapter().collect(twin=DatabricksLineageTwin(dbx_jsonl))
    assert len(dbx_res.events) == 3


def test_snowflake_query_tag_and_login_hardening():
    spoof_rows = [
        {
            "QUERY_ID": "q_known_login",
            "QUERY_START_TIME": "2026-11-27T14:30:00Z",
            "USER_NAME": "other_user",
            "QUERY_TAG": "astronomy_user",
            "DIRECT_OBJECTS_ACCESSED": [{"objectName": "ANALYTICS.RAW.ORDERS", "columns": [{"columnName": "ORDER_ID"}]}],
        },
        {
            "QUERY_ID": "q_row_login_match",
            "QUERY_START_TIME": "2026-11-27T14:30:00Z",
            "USER_NAME": "sf_shared_login",
            "QUERY_TAG": "sf_shared_login",
            "DIRECT_OBJECTS_ACCESSED": [{"objectName": "ANALYTICS.RAW.ORDERS", "columns": [{"columnName": "ORDER_ID"}]}],
        },
        {
            "QUERY_ID": "q_payload_space",
            "QUERY_START_TIME": "2026-11-27T14:30:00Z",
            "USER_NAME": "other_user",
            "QUERY_TAG": '{"app": "SECRET PAYLOAD VALUE"}',
            "DIRECT_OBJECTS_ACCESSED": [{"objectName": "ANALYTICS.RAW.ORDERS", "columns": [{"columnName": "ORDER_ID"}]}],
        },
    ]
    res = SnowflakeAccessHistoryAdapter().collect(spoof_rows)
    assert res.events == []
    assert res.diagnostics["unattributed_statements"] == 3
    serialized = json.dumps(res.diagnostics)
    assert "SECRET PAYLOAD VALUE" not in serialized

    # Legitimate explicit workload matching USER_NAME still attributes cleanly
    legit_row = {
        "QUERY_ID": "q_legit_dbt",
        "QUERY_START_TIME": "2026-11-27T14:30:00Z",
        "USER_NAME": "analytics_dbt",
        "QUERY_TAG": '{"app": "analytics_dbt"}',
        "DIRECT_OBJECTS_ACCESSED": [{"objectName": "ANALYTICS.RAW.ORDERS", "columns": [{"columnName": "ORDER_ID"}]}],
    }
    legit_res = SnowflakeAccessHistoryAdapter().collect([legit_row])
    assert len(legit_res.events) == 1
    assert legit_res.events[0]["edge"]["from"] == {"namespace": "svc://otel-demo", "name": "analytics_dbt"}


# ---------------------------------------------------------------------------
# 8. Iteration 4 Remediation Regression Tests (MERGE + CTE & ON/WHEN subqueries)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("dialect", ["postgres", "snowflake", "databricks"])
def test_merge_with_cte_emits_reads_from_cte_sources_without_cte_leak(dialect):
    sql = (
        "WITH cte AS (SELECT a, b FROM accounting.src_tbl) "
        "MERGE INTO accounting.tgt_tbl USING cte "
        "ON accounting.tgt_tbl.id = cte.a "
        "WHEN MATCHED THEN UPDATE SET val = cte.b "
        "WHEN NOT MATCHED THEN INSERT (id, val) VALUES (cte.a, cte.b)"
    )
    res = extract_sql_access(sql, dialect=dialect)
    by_vt = {(a.verb, a.table): set(a.columns) for a in res.accesses}
    assert by_vt[("WRITES", "accounting.tgt_tbl")] == {"id", "val"}
    assert by_vt[("READS", "accounting.src_tbl")] == {"a", "b"}
    assert all(a.table != "cte" for a in res.accesses)


@pytest.mark.parametrize("dialect", ["postgres", "snowflake", "databricks"])
def test_merge_with_on_and_when_subqueries_emits_reads_and_respects_alias_shadowing(dialect):
    sql = (
        "MERGE INTO accounting.tgt_tbl t USING accounting.src_tbl s "
        "ON t.id = s.a AND EXISTS (SELECT 1 FROM audit.allowlist al WHERE al.ref_id = s.a) "
        "WHEN MATCHED THEN UPDATE SET val = (SELECT r.new_val FROM lookup.rates r WHERE r.code = s.b)"
    )
    res = extract_sql_access(sql, dialect=dialect)
    by_vt = {(a.verb, a.table): set(a.columns) for a in res.accesses}
    assert by_vt[("WRITES", "accounting.tgt_tbl")] == {"val"}
    assert by_vt[("READS", "accounting.src_tbl")] == {"a", "b"}
    assert by_vt[("READS", "audit.allowlist")] == {"ref_id"}
    assert by_vt[("READS", "lookup.rates")] == {"code", "new_val"}

    shadow_sql = (
        "MERGE INTO accounting.tgt_tbl t USING accounting.src_tbl s "
        "ON t.id = s.a "
        "WHEN MATCHED THEN UPDATE SET val = (SELECT s.other_col FROM lookup.rates s WHERE s.id = t.id)"
    )
    shadow_res = extract_sql_access(shadow_sql, dialect=dialect)
    shadow_vt = {(a.verb, a.table): set(a.columns) for a in shadow_res.accesses}
    assert shadow_vt[("READS", "accounting.src_tbl")] == {"a"}
    assert shadow_vt[("READS", "lookup.rates")] == {"id", "other_col"}


