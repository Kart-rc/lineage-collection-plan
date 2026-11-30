"""RFC 7807 Problem Details error hierarchy for the Lineage Query API (WP-51)."""
from __future__ import annotations

CONTENT_TYPE = "application/problem+json"


class ProblemError(Exception):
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


class BadRequestProblem(ProblemError):
    """400 Bad Request Problem when query parameters fail validation."""

    status_code: int = 400


class UnauthorizedProblem(ProblemError):
    """401 Unauthorized Problem for missing or invalid bearer authentication."""

    status_code: int = 401


class ForbiddenProblem(ProblemError):
    """403 Forbidden Problem for insufficient role privileges."""

    status_code: int = 403


class NotFoundProblem(ProblemError):
    """404 Not Found Problem when a requested edge or resource does not exist."""

    status_code: int = 404


class UnavailableProblem(ProblemError):
    """503 Service Unavailable Problem when a backing store is unreachable (IA-6)."""

    status_code: int = 503


__all__ = [
    "BadRequestProblem",
    "CONTENT_TYPE",
    "ForbiddenProblem",
    "NotFoundProblem",
    "ProblemError",
    "UnauthorizedProblem",
    "UnavailableProblem",
]
