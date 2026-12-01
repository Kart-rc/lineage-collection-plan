#!/usr/bin/env python3
"""Convenience launcher for the local site/ server with Ask Antigravity support."""
from __future__ import annotations

import sys

from lineage.services.site_ask.cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
