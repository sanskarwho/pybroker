"""Command-line entry point: ``pybroker serve`` and ``pybroker stats``.

Start-up order matters: lock the data directory, recover the log, put the
recovered messages back on their queues, and only then start listening. A
client can never see a half-recovered broker.

Exit codes: 0 after a clean stop, 1 if the write-ahead log failed while
running, 2 if the broker refused to start (corrupt log, directory in use,
not allowed to follow or to take over).
``stats`` exits with 1 if it cannot get an answer.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import ssl
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import get_args

from pybroker import __version__
from pybroker.backpressure import Limits
from pybroker.broker import Broker, Log
from pybroker.client import Client, ClientError
from pybroker.compaction import Compactor
from pybroker.config import BrokerConfig, FsyncPolicy
from pybroker.replication import (
    IDENTITY_FILE,
    Follower,
    ReplicatedLog,
    ReplicationHub,
    ReplicationRefusedError,
    become_primary,
)
from pybroker.retries import RetryPolicy
from pybroker.router import Router
from pybroker.security import client_tls, read_token, server_tls
from pybroker.server import Server
from pybroker.stats import format_stats
from pybroker.storage import CorruptLogError, DataDirectoryLockedError, StorageError, open_log

logger = logging.getLogger(__name__)

_DEFAULTS = BrokerConfig()

EXIT_OK = 0
EXIT_LOG_FAILED = 1
EXIT_REFUSED = 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pybroker",
        description="A durable message broker in pure Python.",
    )
    parser.add_argument("--version", action="version", version=f"pybroker {__version__}")
    subcommands = parser.add_subparsers(dest="command")

    serve_parser = subcommands.add_parser("serve", help="start the broker")
    serve_parser.add_argument("--host", default=_DEFAULTS.host)
    serve_parser.add_argument("--port", type=int, default=_DEFAULTS.port)
    serve_parser.add_argument("--data-dir", default=str(_DEFAULTS.data_dir))
    serve_parser.add_argument(
        "--fsync",
        choices=get_args(FsyncPolicy),
        default=_DEFAULTS.fsync,
        help="when a write counts as safe; see docs/architecture.md (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--fsync-interval",
        type=float,
        default=_DEFAULTS.fsync_interval_seconds,
        help="seconds between fsyncs with --fsync batch (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--segment-bytes",
        type=int,
        default=_DEFAULTS.segment_bytes,
        help="seal a log segment at about this size (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--compact-after",
        type=int,
        default=_DEFAULTS.compact_after_segments,
        help="compact the log once this many segments are sealed; 0 never (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--ack-timeout",
        type=float,
        default=_DEFAULTS.ack_timeout_seconds,
        help="seconds a consumer may hold a message before it is retried (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--max-attempts",
        type=int,
        default=_DEFAULTS.max_delivery_attempts,
        help="deliveries before a message goes to its dead-letter queue (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--retry-base",
        type=float,
        default=_DEFAULTS.retry_base_seconds,
        help="seconds before the first retry; doubles each time (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--retry-max",
        type=float,
        default=_DEFAULTS.retry_max_seconds,
        help="longest wait before a retry, in seconds (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--replicas",
        type=int,
        metavar="N",
        help="accept followers, and confirm a publish only once N of them have it on disk",
    )
    serve_parser.add_argument(
        "--follow",
        type=_address,
        metavar="HOST:PORT",
        help="do not serve clients, but keep a copy of this primary's log",
    )
    serve_parser.add_argument(
        "--follow-tls-ca",
        type=Path,
        metavar="FILE",
        help="with --follow: connect with TLS and trust this certificate",
    )
    serve_parser.add_argument(
        "--max-connections",
        type=int,
        default=_DEFAULTS.max_connections,
        help="refuse more clients than this (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--max-queues",
        type=int,
        default=_DEFAULTS.max_queues,
        help="refuse to create more queues than this (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--max-bindings",
        type=int,
        default=_DEFAULTS.max_bindings,
        help="refuse to bind more topic patterns than this (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--max-queue-messages",
        type=int,
        default=_DEFAULTS.max_queue_messages,
        help="refuse publishes to a queue holding this many messages (default: %(default)s)",
    )
    serve_parser.add_argument(
        "--max-pending-bytes",
        type=int,
        default=_DEFAULTS.max_pending_bytes,
        help="refuse publishes once all messages held reach this size (default: %(default)s)",
    )

    stats_parser = subcommands.add_parser("stats", help="show what a running broker is doing")
    stats_parser.add_argument("--host", default=_DEFAULTS.host)
    stats_parser.add_argument("--port", type=int, default=_DEFAULTS.port)
    stats_parser.add_argument("--json", action="store_true", help="print one JSON object")
    stats_parser.add_argument(
        "--watch",
        type=float,
        metavar="SECONDS",
        help="repeat this often, with rates per second, until Ctrl+C",
    )
    _add_security_arguments(serve_parser, client=False)
    _add_security_arguments(stats_parser, client=True)
    return parser


def _add_security_arguments(parser: argparse.ArgumentParser, *, client: bool) -> None:
    parser.add_argument(
        "--auth-token-file",
        type=Path,
        metavar="FILE",
        help="file with the secret that "
        + ("the broker requires" if client else "every client must send"),
    )
    if client:
        parser.add_argument("--tls", action="store_true", help="connect with TLS")
        parser.add_argument(
            "--tls-ca", type=Path, metavar="FILE", help="certificate to trust; implies --tls"
        )
    else:
        parser.add_argument(
            "--tls-cert", type=Path, metavar="FILE", help="certificate; makes the port TLS only"
        )
        parser.add_argument("--tls-key", type=Path, metavar="FILE", help="its private key")


async def serve(
    config: BrokerConfig,
    *,
    stop: asyncio.Event | None = None,
    on_ready: Callable[[int], None] | None = None,
    fsync: Callable[[int], None] = os.fsync,
) -> int:
    """Run a broker until ``stop`` is set, the process is told to stop, or the log fails.

    ``on_ready`` gets the port once clients can connect. Returns an exit code.
    """
    try:
        log, recovery = await open_log(config, fsync=fsync)
    except DataDirectoryLockedError as exc:
        logger.error("refusing to start: %s", exc)
        return EXIT_REFUSED
    except CorruptLogError as exc:
        logger.critical(
            "refusing to start: the write-ahead log is damaged (%s). Nothing was changed; "
            "skipping the damage could lose messages that producers were told are safe.",
            exc,
        )
        return EXIT_REFUSED
    compactor = Compactor(log, min_files=config.compact_after_segments)
    try:
        hub = None
        broker_log: Log = log
        if config.replicas is not None or (config.data_dir / IDENTITY_FILE).exists():
            # Also without --replicas: a follower started this way has been promoted.
            try:
                identity = become_primary(config.data_dir)
            except ReplicationRefusedError as exc:
                logger.error("refusing to start: %s", exc)
                return EXIT_REFUSED
            if config.replicas is not None:
                hub = ReplicationHub(identity, recovery.state, config.replicas)
                broker_log = ReplicatedLog(log, hub)
        broker = Broker(config, broker_log, hub)
        broker.restore(recovery.messages, recovery.bindings)
        del recovery  # or every recovered message would stay in memory until the end
        server = Server(config, broker, hub)
        await server.start()
        try:
            if on_ready is not None:
                on_ready(server.port)
            compactor.maybe_start()  # recovery may have left enough sealed files
            await _until_stopped(stop or asyncio.Event(), log.broken)
        finally:
            await server.close()
    finally:
        await compactor.close()
        await log.close()
    if log.broken.is_set():
        logger.critical("stopped because the write-ahead log failed")
        return EXIT_LOG_FAILED
    logger.info("stopped cleanly")
    return EXIT_OK


async def follow(
    config: BrokerConfig,
    host: str,
    port: int,
    *,
    tls: ssl.SSLContext | None = None,
    stop: asyncio.Event | None = None,
    on_sync: Callable[[], None] | None = None,
) -> int:
    """Copy the log of the primary at ``host:port`` until stopped. Returns an exit code."""
    stop = stop or asyncio.Event()
    _stop_on_sigterm(stop)
    try:
        await Follower(config, host, port, tls=tls, on_sync=on_sync).run(stop)
    except (DataDirectoryLockedError, ReplicationRefusedError) as exc:
        logger.error("refusing to follow: %s", exc)
        return EXIT_REFUSED
    except StorageError as exc:
        logger.critical("stopped following: %s", exc)
        return EXIT_LOG_FAILED
    logger.info("stopped cleanly")
    return EXIT_OK


def _address(text: str) -> tuple[str, int]:
    host, separator, port = text.rpartition(":")
    if not separator or not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"{text!r} is not HOST:PORT")
    return host.strip("[]"), int(port)


def _stop_on_sigterm(stop: asyncio.Event) -> None:
    try:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    except (NotImplementedError, AttributeError):
        pass  # Windows: no SIGTERM handlers; Ctrl+C still works through asyncio.run


async def _until_stopped(stop: asyncio.Event, broken: asyncio.Event) -> None:
    _stop_on_sigterm(stop)
    waits = [asyncio.create_task(stop.wait()), asyncio.create_task(broken.wait())]
    try:
        await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in waits:
            task.cancel()


async def show_stats(
    host: str,
    port: int,
    *,
    as_json: bool = False,
    watch: float | None = None,
    token: str | None = None,
    tls: ssl.SSLContext | None = None,
) -> int:
    """Print the stats of the broker at ``host:port`` once, or every ``watch`` seconds."""
    before = None
    try:
        async with await Client.connect(host, port, token=token, tls=tls) as client:
            while True:
                now = await client.stats()
                text = json.dumps(now) if as_json else format_stats(now, before)
                sys.stdout.write(text + "\n")
                sys.stdout.flush()
                if watch is None:
                    return 0
                before = now
                await asyncio.sleep(watch)
                if not as_json:
                    sys.stdout.write("\n")
    except (OSError, ClientError) as exc:
        sys.stderr.write(f"pybroker: no answer from {host}:{port}: {exc}\n")
        return 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    token = None
    try:
        if getattr(args, "auth_token_file", None) is not None:
            token = read_token(args.auth_token_file)
        if getattr(args, "tls_cert", None) is not None:
            server_tls(args.tls_cert, args.tls_key)  # fail now, not once it is running
        elif getattr(args, "tls_key", None) is not None:
            raise ValueError("--tls-key needs --tls-cert")
        for authority in ("tls_ca", "follow_tls_ca"):
            if getattr(args, authority, None) is not None:
                client_tls(getattr(args, authority))
    except (OSError, ValueError) as exc:  # ssl.SSLError is an OSError
        parser.error(f"security settings: {exc}")

    if args.command == "serve":
        logging.basicConfig(
            level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
        )
        config = BrokerConfig(
            host=args.host,
            port=args.port,
            data_dir=Path(args.data_dir),
            fsync=args.fsync,
            fsync_interval_seconds=args.fsync_interval,
            segment_bytes=args.segment_bytes,
            compact_after_segments=args.compact_after,
            ack_timeout_seconds=args.ack_timeout,
            max_delivery_attempts=args.max_attempts,
            retry_base_seconds=args.retry_base,
            retry_max_seconds=args.retry_max,
            replicas=args.replicas,
            max_queues=args.max_queues,
            auth_token=token,
            tls_certificate=args.tls_cert,
            tls_key=args.tls_key,
            max_connections=args.max_connections,
            max_bindings=args.max_bindings,
            max_queue_messages=args.max_queue_messages,
            max_pending_bytes=args.max_pending_bytes,
        )
        try:
            RetryPolicy.from_config(config)
            Router(config.max_queues, config.max_bindings)
            Limits(
                max_queue_messages=config.max_queue_messages,
                max_pending_bytes=config.max_pending_bytes,
            )
        except ValueError as exc:
            parser.error(str(exc))
        if args.replicas is not None and args.replicas < 0:
            parser.error("--replicas must be at least 0")
        if args.follow is not None and args.replicas is not None:
            parser.error("--follow and --replicas cannot be combined: a follower has no followers")
        if args.follow_tls_ca is not None and args.follow is None:
            parser.error("--follow-tls-ca needs --follow")
        try:
            if args.follow is not None:
                tls = client_tls(args.follow_tls_ca) if args.follow_tls_ca else None
                return asyncio.run(follow(config, *args.follow, tls=tls))
            return asyncio.run(serve(config))
        except KeyboardInterrupt:
            # asyncio.run has cancelled serve(), whose finally blocks closed the
            # server and flushed the log before this was raised.
            return EXIT_OK

    if args.command == "stats":
        if args.watch is not None and not args.watch > 0:
            parser.error("--watch must be above 0")
        try:
            return asyncio.run(
                show_stats(
                    args.host,
                    args.port,
                    as_json=args.json,
                    watch=args.watch,
                    token=token,
                    tls=client_tls(args.tls_ca) if args.tls or args.tls_ca else None,
                )
            )
        except KeyboardInterrupt:
            return EXIT_OK

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
