"""Incremental unit invalidation and reverse schema dependency fanout (WP-30)."""
from __future__ import annotations

from .planner import (
    InvalidationPlan,
    UnitHashRecord,
    compute_unit_hashes,
    plan_invalidation,
    select_units_to_extract,
)
from .schema_index import (
    SchemaDependencyIndex,
    build_schema_dependency_index,
    handle_schema_change,
    invalidate_on_schema_change,
    invalidate_readers,
)

__all__ = [
    "InvalidationPlan",
    "SchemaDependencyIndex",
    "UnitHashRecord",
    "build_schema_dependency_index",
    "compute_unit_hashes",
    "handle_schema_change",
    "invalidate_on_schema_change",
    "invalidate_readers",
    "plan_invalidation",
    "select_units_to_extract",
]
