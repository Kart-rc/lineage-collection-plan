"""WP-51 OpenAPI 3.1 Read API and MCP Agent Tool Server package."""
from __future__ import annotations

from .app import LineageASGIApp, create_app, create_http_server, serve_http
from .auth import (
    AuthContext,
    PERSONAL_ALLOWED_ROLES,
    encode_hs256_jwt,
    parse_bearer_auth,
    redact_response,
)
from .cli import main
from .errors import (
    BadRequestProblem,
    ForbiddenProblem,
    NotFoundProblem,
    ProblemError,
    UnauthorizedProblem,
    UnavailableProblem,
)
from .mcp import MCPServer, MCP_TOOLS, call_tool, list_tools
from .service import QueryAPIService

app = create_app()

__all__ = [
    "AuthContext",
    "BadRequestProblem",
    "ForbiddenProblem",
    "LineageASGIApp",
    "MCPServer",
    "MCP_TOOLS",
    "NotFoundProblem",
    "PERSONAL_ALLOWED_ROLES",
    "ProblemError",
    "QueryAPIService",
    "UnauthorizedProblem",
    "UnavailableProblem",
    "app",
    "call_tool",
    "create_app",
    "create_http_server",
    "encode_hs256_jwt",
    "list_tools",
    "main",
    "parse_bearer_auth",
    "redact_response",
    "serve_http",
]
