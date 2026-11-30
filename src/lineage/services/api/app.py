"""Pure-stdlib ASGI 3.0 application and ThreadingHTTPServer runner (WP-51)."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.parse import parse_qs, urlsplit

import yaml

from lineage.config import repository_root

from .errors import CONTENT_TYPE as PROBLEM_CONTENT_TYPE, NotFoundProblem, ProblemError, UnauthorizedProblem
from .mcp import MCPServer
from .service import QueryAPIService

_JSON_CONTENT_TYPE = "application/json; charset=utf-8"


def _normalize_query_params(raw_query: bytes | str) -> dict[str, str]:
    qs = raw_query.decode("utf-8", errors="replace") if isinstance(raw_query, (bytes, bytearray)) else str(raw_query)
    parsed = parse_qs(qs, keep_blank_values=True)
    return {k: vals[-1] for k, vals in parsed.items() if vals}


def _collect_headers(pairs: Iterable[tuple[str, str]]) -> dict[str, str]:
    out: dict[str, str] = {}
    auth_values: list[str] = []
    for k, v in pairs:
        if k.lower() == "authorization":
            auth_values.append(v.strip())
        out[k] = v
    if len(set(auth_values)) > 1:
        raise UnauthorizedProblem("Unauthorized", "Conflicting Authorization headers")
    return out


def _decode_asgi_headers(raw_headers: Sequence[tuple[bytes, bytes]]) -> dict[str, str]:
    return _collect_headers((k.decode("latin-1"), v.decode("latin-1")) for k, v in raw_headers)


class LineageASGIApp:
    """Pure-stdlib ASGI 3.0 callable exposing the OpenAPI 3.1 Query API and /mcp."""

    def __init__(
        self,
        service: QueryAPIService,
        *,
        allow_header_context: bool | None = None,
    ) -> None:
        self.service = service
        self.mcp_server = MCPServer(service)
        if allow_header_context is None:
            self.allow_header_context = not self.service.require_auth
        else:
            self.allow_header_context = bool(allow_header_context)

    def _service_for_headers(self, headers: Mapping[str, str]) -> QueryAPIService:
        if not self.allow_header_context or not headers:
            return self.service
        lower = {str(k).lower(): str(v) for k, v in headers.items() if v is not None}
        archive_dir = lower.get("x-lineage-archive-dir")
        snapshot_root = lower.get("x-lineage-snapshot-root")
        state_dir = lower.get("x-lineage-state-dir")
        raw_ctx = lower.get("x-lineage-context")

        if not any((archive_dir, snapshot_root, state_dir, raw_ctx)):
            return self.service

        ctx_kwargs: dict[str, Any] = {}
        if raw_ctx:
            try:
                parsed = json.loads(raw_ctx)
                if isinstance(parsed, dict):
                    for key in (
                        "archive_dir",
                        "snapshot_root",
                        "state_dir",
                        "use_reference_slice_fallback",
                    ):
                        if key in parsed and parsed[key] is not None:
                            ctx_kwargs[key] = parsed[key]
            except ValueError:
                pass
        if archive_dir is not None:
            ctx_kwargs["archive_dir"] = archive_dir
        if snapshot_root is not None:
            ctx_kwargs["snapshot_root"] = snapshot_root
        if state_dir is not None:
            ctx_kwargs["state_dir"] = state_dir

        overridden_archive_dir = ctx_kwargs.get("archive_dir")
        if overridden_archive_dir is not None and (
            self.service.archive_dir is None
            or Path(overridden_archive_dir) != self.service.archive_dir
        ):
            forwarded_archive = None
        else:
            forwarded_archive = self.service.archive

        return QueryAPIService(
            archive_dir=ctx_kwargs.get("archive_dir", self.service.archive_dir),
            snapshot_root=ctx_kwargs.get("snapshot_root", self.service.snapshot_root),
            state_dir=ctx_kwargs.get("state_dir", self.service.state_dir),
            pipeline=self.service.pipeline,
            store=self.service.store,
            graph_store=self.service.graph_store,
            graph=self.service.graph,
            archive=forwarded_archive,
            timeline=self.service.timeline,
            assertions=self.service.assertions,
            lineagediff=self.service.lineagediff,
            commits=self.service.commits,
            runs=self.service.runs,
            downstream_datasets=self.service.downstream_datasets,
            catalog=self.service.catalog,
            golden_graph=self.service.golden_graph,
            checks_config=self.service.checks_config,
            use_reference_slice_fallback=ctx_kwargs.get(
                "use_reference_slice_fallback", self.service.use_reference_slice_fallback
            ),
            jwt_secret=self.service.jwt_secret,
            require_auth=self.service.require_auth,
            allow_role_tokens=self.service.allow_role_tokens,
        )

    def handle_http(
        self,
        method: str,
        path: str,
        query_string: bytes | str = b"",
        headers: Mapping[str, str] | None = None,
        body: bytes = b"",
    ) -> tuple[int, dict[str, str], bytes]:
        norm_method = method.upper()
        norm_path = path.rstrip("/") or "/"
        if norm_path.startswith("/api/v1/"):
            norm_path = norm_path[len("/api/v1"):]
        params = _normalize_query_params(query_string)

        try:
            req_headers = _collect_headers(
                (str(k), str(v)) for k, v in (headers or {}).items() if v is not None
            )
            svc = self._service_for_headers(req_headers)
            if norm_method == "GET" and norm_path == "/impact":
                payload = svc.impact(params, headers=req_headers)
                return 200, {"content-type": _JSON_CONTENT_TYPE}, json.dumps(payload).encode("utf-8")

            if norm_method == "GET" and norm_path == "/upstream":
                payload = svc.upstream(params, headers=req_headers)
                return 200, {"content-type": _JSON_CONTENT_TYPE}, json.dumps(payload).encode("utf-8")

            if norm_method == "GET" and norm_path == "/diff":
                payload = svc.diff(params, headers=req_headers)
                return 200, {"content-type": _JSON_CONTENT_TYPE}, json.dumps(payload).encode("utf-8")

            if norm_method == "GET" and norm_path == "/explain":
                payload = svc.explain(params, headers=req_headers)
                return 200, {"content-type": _JSON_CONTENT_TYPE}, json.dumps(payload).encode("utf-8")

            if norm_method == "GET" and norm_path in ("/health", "/healthz"):
                svc.check_backend_health()
                return 200, {"content-type": _JSON_CONTENT_TYPE}, json.dumps({"status": "ok"}).encode("utf-8")

            if norm_method == "GET" and norm_path == "/openapi.json":
                spec_path = (
                    repository_root() / "factory" / "specs" / "query-api" / "interfaces" / "openapi.yaml"
                )
                spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
                return 200, {"content-type": _JSON_CONTENT_TYPE}, json.dumps(spec).encode("utf-8")

            if norm_method == "POST" and norm_path == "/mcp":
                try:
                    rpc_req = json.loads(body.decode("utf-8") if body else "{}")
                except ValueError:
                    rpc_resp: dict[str, Any] | None = {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": -32700, "message": "Parse error"},
                    }
                    return 400, {"content-type": _JSON_CONTENT_TYPE}, json.dumps(rpc_resp).encode("utf-8")
                mcp_srv = MCPServer(svc) if svc is not self.service else self.mcp_server
                rpc_resp = mcp_srv.handle_jsonrpc(rpc_req, headers=req_headers)
                if rpc_resp is None:
                    return 204, {}, b""
                return 200, {"content-type": _JSON_CONTENT_TYPE}, json.dumps(rpc_resp).encode("utf-8")

            raise NotFoundProblem("Not found", f"No route matches {norm_method} {path}")
        except ProblemError as exc:
            return (
                exc.status_code,
                {"content-type": PROBLEM_CONTENT_TYPE},
                json.dumps(exc.to_problem()).encode("utf-8"),
            )

    def handle_request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        body: bytes = b"",
    ) -> tuple[int, Any]:
        """Direct synchronous request helper compatible with ApiProbe fallback."""
        norm_method = method.upper()
        norm_path = path.rstrip("/") or "/"
        if norm_path.startswith("/api/v1/"):
            norm_path = norm_path[len("/api/v1"):]
        q_params = dict(params or {})
        try:
            req_headers = _collect_headers(
                (str(k), str(v)) for k, v in (headers or {}).items() if v is not None
            )
            svc = self._service_for_headers(req_headers)
            if norm_method == "GET" and norm_path == "/impact":
                return 200, svc.impact(q_params, headers=req_headers)
            if norm_method == "GET" and norm_path == "/upstream":
                return 200, svc.upstream(q_params, headers=req_headers)
            if norm_method == "GET" and norm_path == "/diff":
                return 200, svc.diff(q_params, headers=req_headers)
            if norm_method == "GET" and norm_path == "/explain":
                return 200, svc.explain(q_params, headers=req_headers)
            if norm_method == "POST" and norm_path == "/mcp":
                rpc_req = json.loads(body.decode("utf-8") if body else "{}")
                mcp_srv = MCPServer(svc) if svc is not self.service else self.mcp_server
                return 200, mcp_srv.handle_jsonrpc(rpc_req, headers=req_headers)
            raise NotFoundProblem("Not found", f"No route matches {norm_method} {path}")
        except ProblemError as exc:
            return exc.status_code, exc.to_problem()

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[dict[str, Any]], Any],
    ) -> None:
        scope_type = scope.get("type")
        if scope_type == "lifespan":
            while True:
                msg = await receive()
                mtype = msg.get("type")
                if mtype == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif mtype == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
            return

        if scope_type != "http":
            raise NotImplementedError(f"Unsupported ASGI scope type: {scope_type!r}")

        chunks: list[bytes] = []
        while True:
            msg = await receive()
            if msg.get("type") == "http.request":
                chunks.append(msg.get("body", b""))
                if not msg.get("more_body", False):
                    break
            elif msg.get("type") == "http.disconnect":
                break

        try:
            headers = _decode_asgi_headers(scope.get("headers") or ())
        except ProblemError as exc:
            status = exc.status_code
            resp_headers = {"content-type": PROBLEM_CONTENT_TYPE}
            resp_body = json.dumps(exc.to_problem()).encode("utf-8")
        else:
            status, resp_headers, resp_body = self.handle_http(
                method=str(scope.get("method") or "GET"),
                path=str(scope.get("path") or "/"),
                query_string=scope.get("query_string") or b"",
                headers=headers,
                body=b"".join(chunks),
            )
        raw_resp_headers = [
            (k.lower().encode("latin-1"), v.encode("latin-1"))
            for k, v in resp_headers.items()
        ]
        await send({"type": "http.response.start", "status": status, "headers": raw_resp_headers})
        await send({"type": "http.response.body", "body": resp_body, "more_body": False})


def create_app(
    *,
    archive_dir: str | Path | None = None,
    snapshot_root: str | Path | None = None,
    state_dir: str | Path | None = None,
    pipeline: Any = None,
    store: Any = None,
    graph_store: Any = None,
    graph: Any = None,
    archive: Any = None,
    timeline: Any = None,
    assertions: Any = None,
    lineagediff: Any = None,
    commits: Mapping[str, str] | None = None,
    runs: Sequence[Mapping[str, Any]] | None = None,
    downstream_datasets: Sequence[Any] | None = None,
    catalog: Any = None,
    golden_graph: Mapping[str, Any] | None = None,
    checks_config: Mapping[str, Any] | None = None,
    use_reference_slice_fallback: bool = True,
    jwt_secret: str | bytes | None = None,
    require_auth: bool = False,
    allow_role_tokens: bool | None = None,
    allow_header_context: bool | None = None,
    **extra: Any,
) -> LineageASGIApp:
    """Construct the ASGI 3.0 Query API application (compatible with ApiProbe)."""
    service = QueryAPIService(
        archive_dir=archive_dir,
        snapshot_root=snapshot_root,
        state_dir=state_dir,
        pipeline=pipeline,
        store=store,
        graph_store=graph_store,
        graph=graph,
        archive=archive,
        timeline=timeline,
        assertions=assertions,
        lineagediff=lineagediff,
        commits=commits,
        runs=runs,
        downstream_datasets=downstream_datasets,
        catalog=catalog,
        golden_graph=golden_graph,
        checks_config=checks_config,
        use_reference_slice_fallback=use_reference_slice_fallback,
        jwt_secret=jwt_secret,
        require_auth=require_auth,
        allow_role_tokens=allow_role_tokens,
        **extra,
    )
    return LineageASGIApp(service, allow_header_context=allow_header_context)


class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def create_http_server(
    app_instance: LineageASGIApp | None = None,
    *,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer serving the Lineage Query API and /mcp."""
    asgi_app = app_instance or create_app()

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _dispatch(self) -> None:
            parsed = urlsplit(self.path)
            length_raw = self.headers.get("Content-Length")
            body = b""
            if length_raw:
                try:
                    nbytes = max(0, int(length_raw))
                    body = self.rfile.read(nbytes) if nbytes else b""
                except ValueError:
                    body = b""
            try:
                req_headers = _collect_headers(self.headers.items())
            except ProblemError as exc:
                status = exc.status_code
                resp_headers = {"content-type": PROBLEM_CONTENT_TYPE}
                resp_body = json.dumps(exc.to_problem()).encode("utf-8")
            else:
                status, resp_headers, resp_body = asgi_app.handle_http(
                    method=self.command,
                    path=parsed.path,
                    query_string=parsed.query,
                    headers=req_headers,
                    body=body,
                )
            self.send_response(status)
            for k, v in resp_headers.items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(resp_body)))
            self.end_headers()
            if resp_body:
                self.wfile.write(resp_body)

        def do_GET(self) -> None:
            self._dispatch()

        def do_POST(self) -> None:
            self._dispatch()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return _ReusableThreadingHTTPServer((host, port), _Handler)


def serve_http(
    app_instance: LineageASGIApp | None = None,
    *,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> None:
    """Start the HTTP server and serve forever until KeyboardInterrupt."""
    server = create_http_server(app_instance, host=host, port=port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


__all__ = [
    "LineageASGIApp",
    "create_app",
    "create_http_server",
    "serve_http",
]
