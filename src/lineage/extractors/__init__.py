"""Wave 2 static & model-assisted lineage extractors package with lazy exports."""
from __future__ import annotations

import importlib
from typing import Any

EXTRACTOR_ENTRY_POINTS: dict[str, str] = {
    "dbt-sql": "lineage.extractors.dbt_sql:extractor",
    "protobuf": "lineage.extractors.protobuf:extractor",
    "bi-exposure": "lineage.extractors.bi:extractor",
    "go-assembly": "lineage.extractors.service_fields:go_extractor",
    "kotlin-fields": "lineage.extractors.service_fields:kotlin_extractor",
    "ef-core-orm": "lineage.extractors.orm:extractor",
    "model-assisted": "lineage.extractors.model_assisted:extractor",
    "pyflink": "lineage.extractors.stream.pyflink:extractor",
    "feast": "lineage.extractors.features.feast:feast_extractor",
    "mlflow": "lineage.extractors.features.mlflow:mlflow_extractor",
}

CONFORMANCE_ENTRY_POINTS: dict[str, str] = {
    "dbt-sql": "lineage.extractors.dbt_sql:conformance_fixture",
    "protobuf": "lineage.extractors.protobuf:conformance_fixture",
    "bi-exposure": "lineage.extractors.bi:conformance_fixture",
    "go-assembly": "lineage.extractors.service_fields:go_conformance_fixture",
    "kotlin-fields": "lineage.extractors.service_fields:kotlin_conformance_fixture",
    "ef-core-orm": "lineage.extractors.orm:conformance_fixture",
    "model-assisted": "lineage.extractors.model_assisted:conformance_fixture",
    "pyflink": "lineage.extractors.stream.pyflink:conformance_fixture",
    "feast": "lineage.extractors.features.feast:feast_conformance_fixture",
    "mlflow": "lineage.extractors.features.mlflow:mlflow_conformance_fixture",
}

_LAZY_SUBPACKAGES: frozenset[str] = frozenset(
    {
        "bi",
        "dbt_sql",
        "features",
        "model_assisted",
        "orm",
        "protobuf",
        "service_fields",
        "stream",
    }
)

_LAZY_ATTRS: dict[str, tuple[str, str]] = {
    "dbt_sql_extractor": ("lineage.extractors.dbt_sql", "extractor"),
    "dbt_sql_conformance_fixture": ("lineage.extractors.dbt_sql", "conformance_fixture"),
    "protobuf_extractor": ("lineage.extractors.protobuf", "extractor"),
    "protobuf_conformance_fixture": ("lineage.extractors.protobuf", "conformance_fixture"),
    "bi_extractor": ("lineage.extractors.bi", "extractor"),
    "bi_conformance_fixture": ("lineage.extractors.bi", "conformance_fixture"),
    "go_extractor": ("lineage.extractors.service_fields", "go_extractor"),
    "go_conformance_fixture": ("lineage.extractors.service_fields", "go_conformance_fixture"),
    "kotlin_extractor": ("lineage.extractors.service_fields", "kotlin_extractor"),
    "kotlin_conformance_fixture": ("lineage.extractors.service_fields", "kotlin_conformance_fixture"),
    "ef_core_extractor": ("lineage.extractors.orm", "extractor"),
    "ef_core_conformance_fixture": ("lineage.extractors.orm", "conformance_fixture"),
    "model_assisted_extractor": ("lineage.extractors.model_assisted", "extractor"),
    "model_assisted_conformance_fixture": ("lineage.extractors.model_assisted", "conformance_fixture"),
    "pyflink_extractor": ("lineage.extractors.stream.pyflink", "extractor"),
    "pyflink_conformance_fixture": ("lineage.extractors.stream.pyflink", "conformance_fixture"),
    "feast_extractor": ("lineage.extractors.features.feast", "feast_extractor"),
    "feast_conformance_fixture": ("lineage.extractors.features.feast", "feast_conformance_fixture"),
    "mlflow_extractor": ("lineage.extractors.features.mlflow", "mlflow_extractor"),
    "mlflow_conformance_fixture": ("lineage.extractors.features.mlflow", "mlflow_conformance_fixture"),
}

__all__ = [
    "CONFORMANCE_ENTRY_POINTS",
    "EXTRACTOR_ENTRY_POINTS",
    *sorted(_LAZY_ATTRS),
]


def __getattr__(name: str) -> Any:
    if name in _LAZY_SUBPACKAGES:
        return importlib.import_module(f"{__name__}.{name}")
    target = _LAZY_ATTRS.get(name)
    if target is not None:
        mod_name, attr_name = target
        mod = importlib.import_module(mod_name)
        return getattr(mod, attr_name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__) | set(_LAZY_SUBPACKAGES))
