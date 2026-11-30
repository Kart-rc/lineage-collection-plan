"""MCP / Agent Tool Server wrapping /impact, /upstream, /diff, and /explain (WP-51, IA-9)."""
from __future__ import annotations

from copy import deepcopy
from functools import lru_cache
import json
import sys
from typing import Any, Mapping, TextIO

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
import yaml

from lineage.config import repository_root

from .errors import ProblemError
from .service import QueryAPIService


@lru_cache(maxsize=1)
def _load_openapi_spec() -> dict[str, Any]:
    spec_path = repository_root() / "factory" / "specs" / "query-api" / "interfaces" / "openapi.yaml"
    return yaml.safe_load(spec_path.read_text(encoding="utf-8"))


def _resolve_param(param: Mapping[str, Any], spec: Mapping[str, Any]) -> dict[str, Any]:
    if "$ref" in param:
        ref = str(param["$ref"])
        if ref.startswith("#/components/parameters/"):
            key = ref.split("/")[-1]
            resolved = dict(spec["components"]["parameters"][key])
            for k, v in param.items():
                if k != "$ref":
                    resolved[k] = v
            return resolved
    return dict(param)


@lru_cache(maxsize=1)
def _build_mcp_tools() -> tuple[dict[str, Any], ...]:
    spec = _load_openapi_spec()
    tools: list[dict[str, Any]] = []
    for path, path_item in spec.get("paths", {}).items():
        if not isinstance(path_item, Mapping):
            continue
        get_op = path_item.get("get")
        if not isinstance(get_op, Mapping):
            continue
        op_id = str(get_op.get("operationId") or path.lstrip("/"))
        properties: dict[str, Any] = {}
        required: list[str] = []
        for raw_param in get_op.get("parameters", []):
            param = _resolve_param(raw_param, spec)
            name = str(param["name"])
            schema = deepcopy(param.get("schema") or {"type": "string"})
            if param.get("description") and "description" not in schema:
                schema["description"] = param["description"]
            properties[name] = schema
            if param.get("required"):
                required.append(name)

        input_schema: dict[str, Any] = {
            "type": "object",
            "properties": properties,
            "additionalProperties": False,
        }
        if required:
            input_schema["required"] = required

        tools.append(
            {
                "name": op_id,
                "description": str(get_op.get("summary") or f"Execute Query API GET {path}"),
                "inputSchema": input_schema,
            }
        )
    return tuple(tools)


MCP_TOOLS: tuple[dict[str, Any], ...] = _build_mcp_tools()


def list_tools() -> list[dict[str, Any]]:
    """Return deep copies of the OpenAPI-derived MCP tool definitions."""
    return [deepcopy(t) for t in MCP_TOOLS]


def call_tool(
    name: str,
    arguments: Mapping[str, Any] | None = None,
    *,
    headers: Mapping[str, str] | None = None,
    service: QueryAPIService | None = None,
) -> dict[str, Any]:
    """Invoke an MCP tool (`impact`, `upstream`, `diff`, `explain`) with full RBAC & OpenAPI validation."""
    svc = service or QueryAPIService()
    args = dict(arguments or {})
    tools_by_name = {t["name"]: t for t in MCP_TOOLS}
    if name not in tools_by_name:
        problem = {"title": "Unknown tool", "detail": f"Tool {name!r} is not registered"}
        return {
            "content": [{"type": "text", "text": json.dumps(problem)}],
            "structuredContent": problem,
            "isError": True,
        }

    schema = tools_by_name[name]["inputSchema"]
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    try:
        validator.validate(args)
    except ValidationError as exc:
        problem = {"status": 400, "title": "Invalid tool arguments", "detail": str(exc.message)}
        return {
            "content": [{"type": "text", "text": json.dumps(problem)}],
            "structuredContent": problem,
            "isError": True,
        }

    dispatch = {
        "impact": svc.impact,
        "upstream": svc.upstream,
        "diff": svc.diff,
        "explain": svc.explain,
    }
    try:
        result = dispatch[name](args, headers=headers)
    except ProblemError as exc:
        problem = {"status": exc.status_code, **exc.to_problem()}
        return {
            "content": [{"type": "text", "text": json.dumps(problem)}],
            "structuredContent": problem,
            "isError": True,
        }

    return {
        "content": [{"type": "text", "text": json.dumps(result)}],
        "structuredContent": result,
        "isError": False,
    }


class MCPServer:
    """JSON-RPC 2.0 MCP server supporting stdio and HTTP POST /mcp."""

    PROTOCOL_VERSION = "2024-11-05"

    def __init__(self, service: QueryAPIService | None = None) -> None:
        self.service = service or QueryAPIService()

    def handle_jsonrpc(
        self,
        request: Mapping[str, Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any] | None:
        if not isinstance(request, Mapping):
            return {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request"},
            }
        req_id = request.get("id")
        method = request.get("method")
        params = request.get("params") or {}

        # Notifications have no id (or notifications/* methods)
        if method == "notifications/initialized" or ("id" not in request and str(method).startswith("notifications/")):
            return None

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": self.PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "lineage-api-mcp", "version": "1.0.0"},
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"tools": list_tools()},
            }

        if method == "tools/call":
            if not isinstance(params, Mapping) or "name" not in params:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "Invalid params: 'name' is required"},
                }
            tool_name = str(params["name"])
            tool_args = params.get("arguments")
            if tool_args is not None and not isinstance(tool_args, Mapping):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "Invalid params: 'arguments' must be an object"},
                }
            effective_headers: dict[str, str] = {}
            meta = params.get("_meta")
            if isinstance(meta, Mapping) and isinstance(meta.get("headers"), Mapping):
                for k, v in meta["headers"].items():
                    if v is None:
                        continue
                    lk = str(k).lower()
                    # Transport headers (e.g. HTTP POST /mcp) are authoritative: never accept
                    # authorization credentials from untrusted JSON-RPC params._meta.headers.
                    if headers is not None and lk == "authorization":
                        continue
                    effective_headers[lk] = str(v)
            if headers:
                transport_auth_vals = {
                    str(v).strip()
                    for k, v in headers.items()
                    if str(k).lower() == "authorization" and v is not None
                }
                if len(transport_auth_vals) > 1:
                    # Preserve conflicting authorization keys so parse_bearer_auth rejects them
                    effective_headers = {str(k): str(v) for k, v in headers.items() if v is not None}
                else:
                    for k, v in headers.items():
                        if v is not None:
                            effective_headers[str(k).lower()] = str(v)
            tool_res = call_tool(
                tool_name,
                tool_args,
                headers=effective_headers or None,
                service=self.service,
            )
            return {"jsonrpc": "2.0", "id": req_id, "result": tool_res}

        if req_id is None:
            return None

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def serve_stdio(
        self,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
    ) -> int:
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout
        for raw_line in in_stream:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError:
                resp: dict[str, Any] | None = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": "Parse error"},
                }
            else:
                resp = self.handle_jsonrpc(req)
            if resp is not None:
                out_stream.write(json.dumps(resp, separators=(",", ":")) + "\n")
                out_stream.flush()
        return 0


__all__ = [
    "MCPServer",
    "MCP_TOOLS",
    "call_tool",
    "list_tools",
]
