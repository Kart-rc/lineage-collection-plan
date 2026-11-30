"""RFC 7807 Problem error types for Impact API (WP-31)."""
from __future__ import annotations


class ImpactError(Exception):
    """Base error carrying an HTTP status code and RFC 7807 Problem payload."""

    status_code: int = 500

    def __init__(self, title: str, detail: str, *, status_code: int | None = None) -> None:
        super().__init__(f"{title}: {detail}")
        self.title = title
        self.detail = detail
        if status_code is not None:
            self.status_code = status_code

    def to_problem(self) -> dict[str, str]:
        return {"title": self.title, "detail": self.detail}


class ImpactBadRequestError(ImpactError):
    """400 Bad Request Problem when query parameters fail validation."""

    status_code: int = 400


class ImpactUnavailableError(ImpactError):
    """503 Service Unavailable Problem when graph/store backend is unreachable."""

    status_code: int = 503
