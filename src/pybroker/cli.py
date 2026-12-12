"""Command-line entry point: ``pybroker serve``."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from pybroker import __version__
from pybroker.config import BrokerConfig

_DEFAULTS = BrokerConfig()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pybroker",
        description="A durable message broker in pure Python.",
    )
    parser.add_argument("--version", action="version", version=f"pybroker {__version__}")
    subcommands = parser.add_subparsers(dest="command")

    serve = subcommands.add_parser("serve", help="start the broker")
    serve.add_argument("--host", default=_DEFAULTS.host)
    serve.add_argument("--port", type=int, default=_DEFAULTS.port)
    serve.add_argument("--data-dir", default=str(_DEFAULTS.data_dir))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        # ADR 0007: without the write-ahead log, an OK for PUBLISH would not mean
        # the message is safe, so no runnable broker is offered until it exists.
        print("pybroker serve is disabled until the write-ahead log exists (ADR 0007).")
        return 1

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
