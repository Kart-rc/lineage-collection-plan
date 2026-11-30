"""CLI entrypoint for `lineage-api` HTTP Query API and stdio MCP server (WP-51)."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Sequence

import yaml

from lineage.config import repository_root
from lineage.graph import BoltGraphStore

from .app import create_app, serve_http
from .mcp import MCPServer


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="lineage-api",
        description="Lineage Read Query API (OpenAPI 3.1) and MCP Agent Tool Server",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind host for HTTP server")
    parser.add_argument("--port", type=int, default=8000, help="Bind port for HTTP server")
    parser.add_argument("--archive-dir", type=Path, default=None, help="Path to EventArchive directory")
    parser.add_argument("--snapshot-root", type=Path, default=None, help="Path to unit snapshot archive root")
    parser.add_argument("--state-dir", type=Path, default=None, help="Path to PR overlay state directory")
    parser.add_argument("--bolt-url", default=os.environ.get("LINEAGE_BOLT_URL"), help="Bolt graph store URL")
    parser.add_argument("--namespace", default="lineage-runtime", help="Bolt graph namespace")
    parser.add_argument(
        "--jwt-secret",
        default=os.environ.get("LINEAGE_JWT_SECRET"),
        help="HS256 secret for JWT bearer verification",
    )
    parser.add_argument(
        "--require-auth",
        action="store_true",
        help="Require Authorization bearer token on all requests",
    )
    parser.add_argument(
        "--no-reference-slice-fallback",
        action="store_true",
        help="Disable read-only reference-slice fallback when live graph is empty",
    )
    parser.add_argument(
        "--mcp",
        action="store_true",
        help="Run JSON-RPC 2.0 MCP tool server over stdio instead of HTTP",
    )
    parser.add_argument(
        "--print-openapi",
        action="store_true",
        help="Print the OpenAPI 3.1 specification as JSON and exit",
    )

    args = parser.parse_args(argv)

    if args.print_openapi:
        spec_path = repository_root() / "factory" / "specs" / "query-api" / "interfaces" / "openapi.yaml"
        spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
        print(json.dumps(spec, indent=2))
        return 0

    graph_store = None
    if args.bolt_url:
        graph_store = BoltGraphStore(
            args.bolt_url,
            (
                os.environ.get("LINEAGE_DB_USER", "neo4j"),
                os.environ.get("LINEAGE_DB_PASSWORD", "lineage-local-only"),
            ),
            namespace=args.namespace,
        )

    asgi_app = create_app(
        archive_dir=args.archive_dir,
        snapshot_root=args.snapshot_root,
        state_dir=args.state_dir,
        graph_store=graph_store,
        use_reference_slice_fallback=not args.no_reference_slice_fallback,
        jwt_secret=args.jwt_secret,
        require_auth=args.require_auth,
    )

    if args.mcp:
        return MCPServer(asgi_app.service).serve_stdio()

    serve_http(asgi_app, host=args.host, port=args.port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
