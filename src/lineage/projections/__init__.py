"""Catalog projections from ``lineage.changes`` to Snowflake Horizon and Unity Catalog (WP-50, XC-4)."""
from __future__ import annotations

from typing import Any, Iterable, Mapping

from .base import (
    DEFAULT_PRODUCER_URI,
    ELIGIBLE_STATES,
    EXCLUDED_STATES,
    CapacityLimitExceededError,
    CatalogProjectionAdapter,
    CatalogProjector,
    FoldResult,
    ProjectedEdge,
    ProjectionService,
    fold_edge_changes,
    validate_edge_change,
)
from .databricks import (
    MAX_UC_OBJECTS,
    MAX_UC_RELATIONSHIPS,
    UnityCatalogAdapter,
    UnityCatalogOpenLineageTwin,
    project_to_unity_catalog,
)
from .snowflake import (
    MAX_HORIZON_EDGES_PER_ACCOUNT,
    MAX_HORIZON_EDGES_PER_EVENT,
    HorizonOpenLineageTwin,
    SnowflakeHorizonAdapter,
    project_to_snowflake_horizon,
)


def project(
    changes: Iterable[Mapping],
    target: str = "snowflake_horizon",
    **kwargs: Any,
) -> dict[str, Any]:
    """Project ``lineage.changes`` ``EDGE_CHANGE`` records to the requested catalog target."""
    if not isinstance(target, str):
        raise ValueError("Unsupported projection target")
    norm = target.strip().lower()
    if norm in {"snowflake_horizon", "snowflake", "horizon"}:
        return project_to_snowflake_horizon(changes, **kwargs)
    if norm in {"unity_catalog", "databricks", "unity"}:
        return project_to_unity_catalog(changes, **kwargs)
    raise ValueError(f"Unsupported projection target: {target!r}")


__all__ = [
    "CapacityLimitExceededError",
    "CatalogProjectionAdapter",
    "CatalogProjector",
    "DEFAULT_PRODUCER_URI",
    "ELIGIBLE_STATES",
    "EXCLUDED_STATES",
    "FoldResult",
    "HorizonOpenLineageTwin",
    "MAX_HORIZON_EDGES_PER_ACCOUNT",
    "MAX_HORIZON_EDGES_PER_EVENT",
    "MAX_UC_OBJECTS",
    "MAX_UC_RELATIONSHIPS",
    "ProjectedEdge",
    "ProjectionService",
    "SnowflakeHorizonAdapter",
    "UnityCatalogAdapter",
    "UnityCatalogOpenLineageTwin",
    "fold_edge_changes",
    "project",
    "project_to_snowflake_horizon",
    "project_to_unity_catalog",
    "validate_edge_change",
]
