#!/usr/bin/env python3
"""Entry point: python3 ipfix_bench.py …  (same as python3 -m ipfix_bench)."""

from ipfix_bench.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
