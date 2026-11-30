"""Self-contained ConformanceFixture for WP-28 bi-exposure extractor."""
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
        columns: [{name: order_id}]
"""

_FCT_SQL = b"select 1 as order_id\n"

_EXPOSURES_YML = b"""version: 2
exposures:
  - name: finance_orders_dashboard
    type: dashboard
    owner: {name: team-finance-data}
    description: Downstream finance dashboard
    depends_on: [ref('fct_order_value')]
    meta: {urn: "bi://finance/finance_orders_dashboard", tier: 3, refresh: "0 18 * * *"}
"""

_EXPOSURES_REFORMATTED = b"""# Reformatted exposure YAML
version: 2
exposures:
  - name: finance_orders_dashboard
    type: dashboard
    owner:
      name: team-finance-data
    description: "Downstream finance dashboard"
    depends_on:
      - "ref('fct_order_value')"
    meta:
      urn: "bi://finance/finance_orders_dashboard"
      tier: 3
"""

_EXPOSURES_RENAMED_META = b"""version: 2
exposures:
  - name: finance_orders_dashboard
    type: dashboard
    owner: {name: team-analytics-finance}
    description: Updated dashboard description
    depends_on: [ref('fct_order_value')]
    meta: {urn: "bi://finance/finance_orders_dashboard", tier: 2}
"""


def conformance_fixture() -> ConformanceFixture:
    commit = "c" * 40
    timestamp = "2026-11-28T00:00:00Z"
    exp_path = "dbt/models/marts/exposures.yml"
    base_files = {
        "dbt/dbt_project.yml": _DBT_PROJECT_YML,
        "dbt/profiles.example.yml": _PROFILES_YML,
        "dbt/models/staging/sources.yml": _SOURCES_YML,
        "dbt/models/marts/fct_order_value.sql": _FCT_SQL,
        exp_path: _EXPOSURES_YML,
    }
    config = {
        "version": 1,
        "repository": "fixture",
        "environment": "otel-demo",
        "owner": "team-finance-data",
        "projects": [{"kind": "dbt", "path": "dbt"}],
    }
    repo = RepoView(commit, timestamp, base_files, config=config)
    reformatted = RepoView(commit, timestamp, {**base_files, exp_path: _EXPOSURES_REFORMATTED}, config=config)
    renamed = RepoView(commit, timestamp, {**base_files, exp_path: _EXPOSURES_RENAMED_META}, config=config)

    unit = UnitRef(
        urn="unit://git/fixture/dbt/models/marts/exposures.yml",
        path="dbt/models/marts/exposures.yml",
        files=("dbt/models/marts/exposures.yml",),
        name="exposures",
        kind="projects",
        environment="otel-demo",
        input_refs=(
            InputRef("dbt/dbt_project.yml"),
            InputRef("dbt/models/marts/fct_order_value.sql"),
            InputRef("dbt/models/staging/sources.yml"),
            InputRef("dbt/profiles.example.yml"),
        ),
    )
    expected_edges = (
        {
            "type": "READS",
            "from": {"namespace": "postgres://astronomy-db", "name": "astronomy_db.analytics_marts.fct_order_value"},
            "to": {"namespace": "bi://finance", "name": "finance_orders_dashboard"},
            "opaque": [
                {
                    "reason": "EXTERNAL_CALL",
                    "detail": "field-level BI metadata unavailable until Slice 2 BI adapter",
                }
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
