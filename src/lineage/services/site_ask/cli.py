"""CLI entrypoint to serve site/ with the Ask Antigravity bridge."""
from __future__ import annotations

import argparse
from pathlib import Path
import signal
import sys

from .server import SiteAskConfig, create_server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="lineage-site",
        description="Serve site/ HTML guides locally with an Ask Antigravity bridge.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1 loopback)")
    parser.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765)")
    parser.add_argument("--site-dir", type=Path, help="Override path to site/ directory")
    parser.add_argument(
        "--backend",
        choices=("auto", "antigravity_ls", "gemini_api", "local_docs"),
        default="auto",
        help="Question-answering backend (default: auto)",
    )
    parser.add_argument(
        "--allow-file-origin",
        action="store_true",
        help="Also accept cross-origin requests from local file:// pages (Origin: null)",
    )
    args = parser.parse_args(argv)
    if args.host not in {"127.0.0.1", "localhost", "::1"}:
        parser.error("lineage-site only binds to loopback addresses for local security")

    cfg = SiteAskConfig(
        site_dir=args.site_dir,
        host=args.host,
        port=args.port,
        backend=args.backend,
        allow_file_origin=args.allow_file_origin,
    )
    server = create_server(cfg)
    actual_port = server.server_address[1]

    def _stop(_signum: int, _frame: object) -> None:
        server.shutdown()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    print(
        f"Serving site/ at http://{args.host}:{actual_port}/index.html "
        f"(Ask Antigravity backend: {cfg.active_backend})",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
