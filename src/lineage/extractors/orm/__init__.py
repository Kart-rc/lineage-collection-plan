"""WP-24 C# Entity Framework Core ORM Extractor (`ef-core-orm`)."""
from __future__ import annotations

from .ef_core import EfCoreExtractor, extractor
from .fixtures import conformance_fixture

__all__ = ["EfCoreExtractor", "conformance_fixture", "extractor"]
