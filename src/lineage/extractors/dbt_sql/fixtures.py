"""Self-contained ConformanceFixture for WP-20 dbt-sql extractor."""
from __future__ import annotations

from lineage.plugins import ConformanceFixture, InputRef, RepoView, UnitRef

_DBT_PROJECT_YML = b"""name: otel_orders
version: "0.1.0"
config-version: 2
profile: twin
model-paths: ["models"]
models:
  otel_orders:
    staging: {+materialized: view, +schema: staging}
    marts: {+materialized: table, +schema: marts}
"""

_PROFILES_YML = b"""twin:
  target: twin
  outputs:
    twin:
      type: postgres
      dbname: astronomy_db
      schema: analytics
"""

_SOURCES_YML = b"""version: 2
sources:
  - name: accounting
    schema: accounting
    meta: {urn_prefix: "postgres://astronomy-db/astronomy_db.accounting"}
    tables:
      - name: order
        identifier: order
        quoting: {identifier: true}
        columns: [{name: order_id}]
      - name: orderitem
        columns: [{name: order_id}, {name: product_id}, {name: quantity}, {name: item_cost_currency_code},
                  {name: item_cost_units}, {name: item_cost_nanos}]
      - name: shipping
        columns: [{name: shipping_tracking_id}, {name: shipping_cost_currency_code}, {name: shipping_cost_units},
                  {name: shipping_cost_nanos}, {name: street_address}, {name: city}, {name: state},
                  {name: country}, {name: zip_code}, {name: order_id}]
"""

_STG_ORDERS = b"""select order_id
from {{ source('accounting', 'order') }}
"""

_STG_ORDER_ITEMS = b"""select
    order_id,
    product_id,
    quantity,
    item_cost_currency_code as currency_code,
    item_cost_units + item_cost_nanos / 1e9 as item_cost,
    (item_cost_units + item_cost_nanos / 1e9) * quantity as line_total
from {{ source('accounting', 'orderitem') }}
where quantity > 0
"""

_STG_SHIPPING = b"""select *
from {{ source('accounting', 'shipping') }}
"""

_FCT_ORDER_VALUE = b"""with items as (
    select
        order_id,
        sum(quantity) as item_count,
        sum(line_total) as items_value,
        min(currency_code) as currency_code
    from {{ ref('stg_order_items') }}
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
from {{ ref('stg_orders') }} as o
join items as i on i.order_id = o.order_id
join {{ ref('stg_shipping') }} as s on s.order_id = o.order_id
"""

_FCT_REFORMATTED = b"""-- Reformatted SQL with comments and uppercase keywords
WITH items AS (
  SELECT
    order_id,
    SUM( quantity ) AS item_count,
    SUM( line_total ) AS items_value,
    MIN( currency_code ) AS currency_code
  FROM {{ ref('stg_order_items') }}
  GROUP BY order_id
)
SELECT
  o.order_id,
  i.item_count,
  i.items_value,
  s.shipping_cost_units + s.shipping_cost_nanos / 1e9 AS shipping_cost,
  i.items_value + s.shipping_cost_units + s.shipping_cost_nanos / 1e9 AS order_value,
  i.currency_code,
  s.country
FROM {{ ref('stg_orders') }} AS o
JOIN items AS i ON i.order_id = o.order_id
JOIN {{ ref('stg_shipping') }} AS s ON s.order_id = o.order_id
"""

_FCT_RENAMED = b"""with line_agg as (
    select
        order_id,
        sum(quantity) as item_count,
        sum(line_total) as items_value,
        min(currency_code) as currency_code
    from {{ ref('stg_order_items') }}
    group by order_id
)
select
    ord.order_id,
    agg.item_count,
    agg.items_value,
    ship.shipping_cost_units + ship.shipping_cost_nanos / 1e9 as shipping_cost,
    agg.items_value + ship.shipping_cost_units + ship.shipping_cost_nanos / 1e9 as order_value,
    agg.currency_code,
    ship.country
from {{ ref('stg_orders') }} as ord
join line_agg as agg on agg.order_id = ord.order_id
join {{ ref('stg_shipping') }} as ship on ship.order_id = ord.order_id
"""


def conformance_fixture() -> ConformanceFixture:
    commit = "a" * 40
    timestamp = "2026-11-28T00:00:00Z"
    base_files = {
        "dbt/dbt_project.yml": _DBT_PROJECT_YML,
        "dbt/profiles.example.yml": _PROFILES_YML,
        "dbt/models/staging/sources.yml": _SOURCES_YML,
        "dbt/models/staging/stg_orders.sql": _STG_ORDERS,
        "dbt/models/staging/stg_order_items.sql": _STG_ORDER_ITEMS,
        "dbt/models/staging/stg_shipping.sql": _STG_SHIPPING,
        "dbt/models/marts/fct_order_value.sql": _FCT_ORDER_VALUE,
    }
    config = {
        "version": 1,
        "repository": "fixture",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "dbt"}],
    }
    repo = RepoView(commit, timestamp, base_files, config=config)
    reformatted = RepoView(commit, timestamp, {**base_files, "dbt/models/marts/fct_order_value.sql": _FCT_REFORMATTED}, config=config)
    renamed = RepoView(commit, timestamp, {**base_files, "dbt/models/marts/fct_order_value.sql": _FCT_RENAMED}, config=config)

    unit = UnitRef(
        urn="unit://git/fixture/dbt",
        path="dbt",
        files=tuple(sorted(base_files)),
        name="dbt",
        kind="projects",
        environment="otel-demo",
        input_refs=(
            InputRef("dbt/dbt_project.yml"),
            InputRef("dbt/models/staging/sources.yml"),
            InputRef("dbt/profiles.example.yml"),
        ),
    )
    expected_edges = (
        {
            "type": "DERIVES",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_order_items"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"},
            "elements": [
                {"from": "currency_code", "to": "currency_code", "class": "DIRECT", "subtype": "AGGREGATION", "exprHash": "sha256:1be57b759e9c04615fc3cbd4ccc8e1b2d6efaf7c11947fdd78442ea35034da9b"},
                {"from": "line_total", "to": "items_value", "class": "DIRECT", "subtype": "AGGREGATION", "exprHash": "sha256:6900b2bf832015cb2752bef38077e1a01ae1596ef64601dcb7c79e4f107cd982"},
                {"from": "line_total", "to": "order_value", "class": "DIRECT", "subtype": "AGGREGATION", "exprHash": "sha256:b308b451f10a1123dd95ded54d5f349942eeb931af4bb7bafcc266843246c5be"},
                {"from": "quantity", "to": "item_count", "class": "DIRECT", "subtype": "AGGREGATION", "exprHash": "sha256:cb7863721c670384fbc2d999ad8e15ccaff82ff72ad0b4808e69cc76a4301c2c"},
                {"from": "order_id", "to": None, "class": "INDIRECT", "subtype": "GROUP_BY", "exprHash": "sha256:f4f7171198b4f50a0c50c52f2379e861a42f7f30d8e38ca3816ffb0d7dae78eb"},
                {"from": "order_id", "to": None, "class": "INDIRECT", "subtype": "JOIN", "exprHash": "sha256:9ee814d7283c904ca4190f983e687e3aae9dc2812cca33a9bf1f1d342ee35405"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.orderitem"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_order_items"},
            "elements": [
                {"from": "item_cost_currency_code", "to": "currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:313ff93cfc66cf981a118486577646e00876ac6af9f584fd5e2b366b0256d909"},
                {"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:8a703ba31b7ae58489f2c3af0544bdc1254c2e46e6d6a21c009c909d1262aadf"},
                {"from": "product_id", "to": "product_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:4fa27a12f553c62c6f62302559a6f16277804efe8dd340e850ddc91ca0b4184b"},
                {"from": "quantity", "to": "quantity", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:580668c9bf73d75ef743ed6f56ee41620017a681a785e4f3df986dc72977243c"},
                {"from": "item_cost_nanos", "to": "item_cost", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:4734ce86b818b83c0de959ae427ed2c0bda7cf6f360c4df5a68df538831f3bb0"},
                {"from": "item_cost_nanos", "to": "line_total", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:204705bbba897774610dfc53fa5d5a58fd989adb2bae005103dcac504dbc2d8c"},
                {"from": "item_cost_units", "to": "item_cost", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:4734ce86b818b83c0de959ae427ed2c0bda7cf6f360c4df5a68df538831f3bb0"},
                {"from": "item_cost_units", "to": "line_total", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:204705bbba897774610dfc53fa5d5a58fd989adb2bae005103dcac504dbc2d8c"},
                {"from": "quantity", "to": "line_total", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:204705bbba897774610dfc53fa5d5a58fd989adb2bae005103dcac504dbc2d8c"},
                {"from": "quantity", "to": None, "class": "INDIRECT", "subtype": "FILTER", "exprHash": "sha256:56ab20b22f9fcfe2ae04aa2c106726ad06cb0bddd821177e61da5bf613e2c353"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_orders"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"},
            "elements": [
                {"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:658ca1dbd2f6dce8528b697a998cf9b16c2efd96275e497c360a6901c692e351"},
                {"from": "order_id", "to": None, "class": "INDIRECT", "subtype": "JOIN", "exprHash": "sha256:d02debd96e3548dea01410a81557674abce664062650c111c9c59f3d5c90e8ea"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.shipping"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_shipping"},
            "elements": [
                {"from": "city", "to": "city", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:b92ac127e9e7bb3a4856fde1d24939f2528ab08a972e642a11a9b8486033f3c4"},
                {"from": "country", "to": "country", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:6d7383cab50bab5f62d584d3a0bcd8fbb2cbca562d1c0f36dc4ea6d9b37d4fe2"},
                {"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:02bab5501fe42c38af4044229c33ca868384db2ae9d7e0609f3da86a2177c31d"},
                {"from": "shipping_cost_currency_code", "to": "shipping_cost_currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:81d2c19ae9bb4ddf8c676c70d35828df368c018074ecced55d6c31a26ee71202"},
                {"from": "shipping_cost_nanos", "to": "shipping_cost_nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:993fdc63ae5a7ce109d2945a1bb90b4039c6b2c7a3dfe3b2382b8f0649609799"},
                {"from": "shipping_cost_units", "to": "shipping_cost_units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:5b67c6b7f5ea7606aef616a51e3fb599ee8907e6ce82c51e7ba7a10c007bbc36"},
                {"from": "shipping_tracking_id", "to": "shipping_tracking_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d12fef3969ff0ae097f28e97a48ce3eb73d400f5f3e8dff3274ae3b209401483"},
                {"from": "state", "to": "state", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:dd08711ec7becb06283087f33a55b67f16968c89cd8cc24d45956ec08b07b43a"},
                {"from": "street_address", "to": "street_address", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:70469fbd95003a2ee90a1eb3c366bfbc69e215256507fb33d44bc263d6172620"},
                {"from": "zip_code", "to": "zip_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d36dac815fd99752f727d31a10d7c2afc07ddcabe86a974f338d0d0330303cd6"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.accounting.order"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_orders"},
            "elements": [
                {"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:c65054be1bda22c1b14f7caf73f69f881d4769aaf8b9ce8500654be9cede743f"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_staging.stg_shipping"},
            "to": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"},
            "elements": [
                {"from": "country", "to": "country", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d1267ce6ab523a6190ae4edf2c0d8352f633c720300d25397ed56502d77e1eeb"},
                {"from": "shipping_cost_nanos", "to": "order_value", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:b308b451f10a1123dd95ded54d5f349942eeb931af4bb7bafcc266843246c5be"},
                {"from": "shipping_cost_nanos", "to": "shipping_cost", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:6b45eb5ac1cadfbaae3d69912c76dac1d2e320c85cdc576dbb9840ededc62878"},
                {"from": "shipping_cost_units", "to": "order_value", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:b308b451f10a1123dd95ded54d5f349942eeb931af4bb7bafcc266843246c5be"},
                {"from": "shipping_cost_units", "to": "shipping_cost", "class": "DIRECT", "subtype": "TRANSFORMATION", "exprHash": "sha256:6b45eb5ac1cadfbaae3d69912c76dac1d2e320c85cdc576dbb9840ededc62878"},
                {"from": "order_id", "to": None, "class": "INDIRECT", "subtype": "JOIN", "exprHash": "sha256:a28c315109c958322694a5560242aef484d8dc022a7419b8ef205988bdaa974c"},
            ],
        },
    )
    unreadable = UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment, ())
    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=expected_edges,
        reformatted=reformatted,
        renamed=renamed,
        unreadable=unreadable,
        minimum_precision=0.90,
        minimum_recall=0.90,
        deadline_seconds=5.0,
    )
