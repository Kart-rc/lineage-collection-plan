"""CLI entrypoint for the PR bot service (python -m lineage.services.pr_bot)."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Sequence

from .bot import evaluate_pr


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lineage-pr-bot", description="Evaluate PR lineage impact (fail-open)")
    parser.add_argument("--pr", type=int, required=True, help="Pull request number")
    parser.add_argument("--repository", default="opentelemetry-demo")
    parser.add_argument("--urn", default=None)
    parser.add_argument("--api-url", default=None)
    parser.add_argument("--mode", choices=("observe", "warn", "block"), default="warn")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(list(argv) if argv is not None else None)

    result = evaluate_pr(
        pr=args.pr,
        repository=args.repository,
        urn=args.urn,
        api_client=args.api_url,
        out_dir=args.out,
        mode=args.mode,
    )
    print(json.dumps(result, sort_keys=True))
    return int(result.get("exit_code", 0))


if __name__ == "__main__":
    sys.exit(main())
