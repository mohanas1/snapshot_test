"""python -m ipfix_agent [--config PATH]"""

from __future__ import annotations

import argparse

from .server import serve_forever


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="IPFIX guest traffic-generation agent")
    parser.add_argument(
        "--config",
        default=None,
        help="Path to JSON config (default: $IPFIX_AGENT_CONFIG or /etc/ipfix-agent/config.json)",
    )
    args = parser.parse_args(argv)
    serve_forever(config_path=args.config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
