"""Unit and contract tests for WP-32 change classifier (src/lineage/services/classify/)."""
from __future__ import annotations

import json
from pathlib import Path

from jsonschema import Draft202012Validator
import yaml

from lineage.services.classify import (
    CANONICAL_CLASSES,
    CANONICAL_KINDS,
    ElementClassifier,
    classify,
    classify_change,
    classify_changes,
    diff_and_classify_proto,
    diff_and_classify_sql,
    hash_sql_expr,
    normalize_kind,
)

ROOT = Path(__file__).resolve().parents[1]


def _openapi_element_change_validator() -> Draft202012Validator:
    spec = yaml.safe_load((ROOT / "factory/specs/query-api/interfaces/openapi.yaml").read_text(encoding="utf-8"))
    schema = spec["components"]["schemas"]["ElementChange"]
    return Draft202012Validator(schema)


def test_classify_c1_through_c9_visible_rules_and_openapi_conformance():
    validator = _openapi_element_change_validator()
    same_hash = "sha256:" + ("b" * 64)

    cases = [
        # C1: int32 -> string retyped
        (
            {
                "element": "kafka://otel-demo/orders#shipping_address.zip_code",
                "kind": "retyped",
                "from": "int32",
                "to": "string",
                "format_kind": "protobuf",
            },
            "retyped",
            "breaking",
        ),
        # C2: package rename (wire-compatible, build-breaking -> potentially_breaking)
        (
            {
                "element": "kafka://otel-demo/orders",
                "kind": "package_renamed",
                "from": "hipstershop",
                "to": "oteldemo",
                "wire_compatible": True,
            },
            "renamed",
            "potentially_breaking",
        ),
        # C3: added dataset
        (
            {
                "element": "postgres://astronomy-db/astronomy_db.public.order",
                "kind": "added",
                "from": None,
                "to": "postgres://astronomy-db/astronomy_db.public.order",
            },
            "added",
            "non_breaking",
        ),
        # C4: schema move / rename
        (
            {
                "element": "postgres://astronomy-db/astronomy_db.public.order",
                "kind": "schema_move",
                "from": "public.order",
                "to": "accounting.order",
            },
            "renamed",
            "breaking",
        ),
        # C5: retirement
        (
            {
                "element": "svc://otel-demo/product-reviews",
                "kind": "retirement",
                "from": "svc://otel-demo/product-reviews",
                "to": None,
            },
            "removed",
            "breaking",
        ),
        # C6: rewrite without lineage change
        (
            {
                "element": "svc://otel-demo/recommendation",
                "kind": "no_lineage_change",
                "from": "python",
                "to": "java",
            },
            "logic_changed",
            "non_breaking",
        ),
        # C7: runtime flag change
        (
            {
                "element": "flag://otel-demo/emitRawPii",
                "kind": "flag_change",
                "from": "off",
                "to": "on",
            },
            "row_set_changed",
            "potentially_breaking",
        ),
        # C8: formatting-only SQL change
        (
            {
                "element": "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value",
                "kind": "sql_modified",
                "from": same_hash,
                "to": same_hash,
                "old_expr": "SUM(quantity)",
                "new_expr": "  sum( quantity )  ",
            },
            "logic_changed",
            "non_breaking",
        ),
        # C9: opaque unparsed unit
        (
            {
                "element": "svc://otel-demo/email",
                "kind": "logic_changed",
                "from": None,
                "to": None,
                "opaque": True,
            },
            "logic_changed",
            "unknown",
        ),
    ]

    for payload, expected_kind, expected_class in cases:
        res = classify_change(payload)
        assert res["kind"] == expected_kind
        assert res["class"] == expected_class
        assert res["kind"] in CANONICAL_KINDS
        assert res["class"] in CANONICAL_CLASSES
        openapi_view = {k: res[k] for k in ("element", "kind", "from", "to", "class")}
        validator.validate(openapi_view)

    c9_res = classify({"element": "svc://otel-demo/email", "kind": "logic_changed", "opaque": True})
    assert c9_res["effective_class"] == "potentially_breaking"
    assert c9_res["gate_hint"] == "warn"


def test_sql_ast_canonicalization_ignores_formatting_comments_and_cte_aliases():
    sql_a = """
    WITH raw_items AS (
        SELECT order_id, (quantity * item_cost_units) AS line_total
        FROM analytics_staging.stg_order_items AS s
    )
    SELECT order_id, SUM(line_total) AS items_value
    FROM raw_items
    GROUP BY order_id
    """
    sql_b = """
    -- reformatted with different CTE and table alias names
    with renamed_cte as (
        select "order_id", quantity * item_cost_units as line_total
        from analytics_staging.stg_order_items as t
    )
    select order_id, sum( line_total ) as items_value
    from renamed_cte
    group by order_id
    """
    sql_changed = """
    WITH raw_items AS (
        SELECT order_id, (quantity * item_cost_units) AS line_total
        FROM analytics_staging.stg_order_items AS s
    )
    SELECT order_id, COUNT(line_total) AS items_value
    FROM raw_items
    GROUP BY order_id
    """

    assert hash_sql_expr(sql_a) == hash_sql_expr(sql_b)
    assert hash_sql_expr(sql_a) != hash_sql_expr(sql_changed)

    unchanged = diff_and_classify_sql(
        sql_a,
        sql_b,
        element="postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value#items_value",
    )
    assert unchanged["kind"] == "logic_changed"
    assert unchanged["class"] == "non_breaking"

    changed = diff_and_classify_sql(
        sql_a,
        sql_changed,
        element="postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value#items_value",
    )
    assert changed["kind"] == "logic_changed"
    assert changed["class"] == "potentially_breaking"

    unparsed = diff_and_classify_sql(
        "SELECT 1",
        "NOT VALID {{{ SQL",
        element="postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value#bad",
    )
    assert unparsed["class"] == "unknown"
    assert unparsed["effective_class"] == "potentially_breaking"


def test_diff_and_classify_proto_c1_c2_c10_c11_c13():
    proto_base = """
    syntax = "proto3";
    package hipstershop;
    message Address {
      string street_address = 1;
      int32 zip_code = 5;
    }
    message CartItem {
      string product_id = 1;
      int32 quantity = 2;
    }
    message OrderResult {
      string order_id = 1;
      string shipping_tracking_id = 2;
      Address shipping_address = 4;
      repeated CartItem items = 5;
    }
    """
    proto_next = """
    syntax = "proto3";
    package oteldemo;
    message Address {
      string street_address = 1;
      string zip_code = 5;
    }
    message CartItem {
      string product_id = 1;
      int64 quantity = 2;
    }
    message OrderResult {
      string order_id = 1;
      string tracking_id = 2;
      Address shipping_address = 4;
      repeated CartItem items = 5;
      string promo_code = 6;
    }
    """
    changes = diff_and_classify_proto(proto_base, proto_next)
    by_kind = {(c["kind"], c.get("raw_kind")): c for c in changes}

    # C2: package_renamed -> renamed, potentially_breaking, wire_compatible=True
    c2 = by_kind[("renamed", "package_renamed")]
    assert c2["class"] == "potentially_breaking"
    assert c2["wire_compatible"] is True

    # C1 & C11: retyped -> breaking
    retyped = [c for c in changes if c["kind"] == "retyped"]
    assert len(retyped) >= 2
    assert all(c["class"] == "breaking" and c["wire_compatible"] is False for c in retyped)

    # C10: field rename -> renamed, breaking, wire_compatible=True
    c10 = by_kind[("renamed", None)]
    assert c10["class"] == "breaking"
    assert c10["wire_compatible"] is True

    # C13: field added -> added, non_breaking
    c13 = by_kind[("added", None)]
    assert c13["class"] == "non_breaking"


def test_batch_classification_and_nullability_rules():
    assert normalize_kind("type_changed") == "retyped"
    assert normalize_kind("unknown_custom_kind") == "logic_changed"

    classifier = ElementClassifier()
    batch = classify_changes(
        [
            {"element": "postgres://db/sch.tbl#col_a", "kind": "nullability_changed", "from": "nullable", "to": "not_null"},
            {"element": "postgres://db/sch.tbl#col_b", "kind": "nullability_changed", "from": "not_null", "to": "nullable"},
        ]
    )
    assert batch[0]["class"] == "breaking"
    assert batch[1]["class"] == "potentially_breaking"
    assert classifier.classify_many([{"element": "x", "kind": "added"}])[0]["class"] == "non_breaking"


def test_sql_ast_canonicalization_preserves_join_distinct_limit_qualify_and_set_ops():
    # INNER vs LEFT JOIN
    join_inner = "SELECT a.id FROM a INNER JOIN b ON a.id = b.id"
    join_plain = "SELECT a.id FROM a JOIN b ON a.id = b.id"
    join_left = "SELECT a.id FROM a LEFT JOIN b ON a.id = b.id"
    assert hash_sql_expr(join_inner) == hash_sql_expr(join_plain)
    assert diff_and_classify_sql(join_inner, join_left, element="x")["class"] != "non_breaking"

    # USING clause and join kind
    using_inner = "SELECT a.id FROM a JOIN b USING (id)"
    using_left = "SELECT a.id FROM a LEFT JOIN b USING (id)"
    using_other = "SELECT a.id FROM a JOIN b USING (other_id)"
    assert diff_and_classify_sql(using_inner, using_left, element="x")["class"] != "non_breaking"
    assert diff_and_classify_sql(using_inner, using_other, element="x")["class"] != "non_breaking"

    # SELECT vs SELECT DISTINCT
    assert (
        diff_and_classify_sql("SELECT x FROM t", "SELECT DISTINCT x FROM t", element="x")["class"]
        != "non_breaking"
    )

    # LIMIT / OFFSET / QUALIFY
    assert (
        diff_and_classify_sql(
            "SELECT x FROM t ORDER BY x LIMIT 10",
            "SELECT x FROM t ORDER BY x LIMIT 100",
            element="x",
        )["class"]
        != "non_breaking"
    )
    assert (
        diff_and_classify_sql(
            "SELECT x FROM t ORDER BY x LIMIT 10",
            "SELECT x FROM t ORDER BY x LIMIT 10 OFFSET 5",
            element="x",
        )["class"]
        != "non_breaking"
    )
    assert (
        diff_and_classify_sql(
            "SELECT x FROM t",
            "SELECT x FROM t QUALIFY ROW_NUMBER() OVER () = 1",
            element="x",
        )["class"]
        != "non_breaking"
    )

    # UNION ALL second-branch difference & UNION vs UNION ALL vs INTERSECT/EXCEPT
    assert (
        diff_and_classify_sql(
            "SELECT a FROM t1 UNION ALL SELECT b FROM t2",
            "SELECT a FROM t1 UNION ALL SELECT c FROM t2",
            element="x",
        )["class"]
        != "non_breaking"
    )
    assert (
        diff_and_classify_sql(
            "SELECT a FROM t1 UNION ALL SELECT b FROM t2",
            "SELECT a FROM t1 UNION SELECT b FROM t2",
            element="x",
        )["class"]
        != "non_breaking"
    )
    assert (
        diff_and_classify_sql(
            "SELECT a FROM t1 INTERSECT SELECT b FROM t2",
            "SELECT a FROM t1 EXCEPT SELECT b FROM t2",
            element="x",
        )["class"]
        != "non_breaking"
    )


def test_c8_fct_order_value_formatting_and_cte_rename_remains_non_breaking():
    sql_base = """
    with items as (
        select
            order_id,
            sum(quantity) as item_count,
            sum(line_total) as items_value,
            min(currency_code) as currency_code
        from analytics_staging.stg_order_items
        group by order_id
    )
    select
        o.order_id,
        i.item_count,
        i.items_value,
        s.shipping_cost_units + s.shipping_cost_nanos / 1e9 as shipping_cost,
        i.items_value + s.shipping_cost_units + s.shipping_cost_nanos / 1e9 as order_value,
        i.currency_code,
        s.country
    from analytics_staging.stg_orders as o
    join items as i on i.order_id = o.order_id
    join analytics_staging.stg_shipping as s on s.order_id = o.order_id
    """
    sql_reformatted = """
    -- C8 formatting + CTE/alias rename
    WITH renamed_items_cte AS (
        SELECT
            "order_id",
            SUM( quantity ) AS item_count,
            SUM( line_total ) AS items_value,
            MIN( currency_code ) AS currency_code
        FROM analytics_staging.stg_order_items
        GROUP BY order_id
    )
    SELECT
        ord.order_id,
        itm.item_count,
        itm.items_value,
        (shp.shipping_cost_units + (shp.shipping_cost_nanos / 1e9)) AS shipping_cost,
        (itm.items_value + shp.shipping_cost_units + (shp.shipping_cost_nanos / 1e9)) AS order_value,
        itm.currency_code,
        shp.country
    FROM analytics_staging.stg_orders AS ord
    INNER JOIN renamed_items_cte AS itm ON itm.order_id = ord.order_id
    INNER JOIN analytics_staging.stg_shipping AS shp ON shp.order_id = ord.order_id
    """
    res = diff_and_classify_sql(
        sql_base,
        sql_reformatted,
        element="postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value",
    )
    assert res["kind"] == "logic_changed"
    assert res["class"] == "non_breaking"
