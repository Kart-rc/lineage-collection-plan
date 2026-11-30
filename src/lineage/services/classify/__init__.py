"""Change classifier service (WP-32)."""
from __future__ import annotations

from .proto_sql import diff_and_classify_proto, diff_and_classify_sql
from .rules import (
    CANONICAL_CLASSES,
    CANONICAL_KINDS,
    ElementClassifier,
    classify,
    classify_change,
    classify_changes,
    hash_sql_expr,
    normalize_kind,
)

__all__ = [
    "CANONICAL_CLASSES",
    "CANONICAL_KINDS",
    "ElementClassifier",
    "classify",
    "classify_change",
    "classify_changes",
    "diff_and_classify_proto",
    "diff_and_classify_sql",
    "hash_sql_expr",
    "normalize_kind",
]
