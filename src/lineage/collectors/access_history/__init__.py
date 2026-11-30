"""WP-26: Metadata-only multi-dialect access-history collector package."""
from __future__ import annotations

from .base import (
    AccessHistoryResult,
    AccessHistorySource,
    AccessObservation,
    HygieneFinding,
    build_access_events,
    minute_bucket,
    resolve_table_urn,
)
from .databricks import DatabricksLineageAdapter, DatabricksLineageTwin
from .postgres import (
    DEFAULT_TABLE_RULES,
    PostgresAccessHistorySource,
    TableOwnershipRule,
    collect_db_spans,
    collect_pg_stat_statements,
    collect_postgres_access,
)
from .snowflake import SnowflakeAccessHistoryAdapter, SnowflakeAccessHistoryTwin
from .sql import (
    SqlDerivation,
    SqlExtractionResult,
    SqlTableAccess,
    extract_sql_access,
    hash_stripped_ast,
    strip_literals_and_params,
)

__all__ = [
    "AccessHistoryResult",
    "AccessHistorySource",
    "AccessObservation",
    "DEFAULT_TABLE_RULES",
    "DatabricksLineageAdapter",
    "DatabricksLineageTwin",
    "HygieneFinding",
    "PostgresAccessHistorySource",
    "SnowflakeAccessHistoryAdapter",
    "SnowflakeAccessHistoryTwin",
    "SqlDerivation",
    "SqlExtractionResult",
    "SqlTableAccess",
    "TableOwnershipRule",
    "build_access_events",
    "collect_db_spans",
    "collect_pg_stat_statements",
    "collect_postgres_access",
    "extract_sql_access",
    "hash_stripped_ast",
    "minute_bucket",
    "resolve_table_urn",
    "strip_literals_and_params",
]
