"""Broker settings in one place, so every component reads the same values.

Defaults are chosen to be the safe option. Faster, riskier options (for example
batching fsync calls) must be turned on deliberately and are documented in
docs/architecture.md.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

# "always": fsync before acknowledging a publish (safest, slowest)
# "batch":  fsync every few milliseconds (faster, can lose the last few messages in a crash)
# "never":  leave it to the operating system (fastest, for benchmarks only)
FsyncPolicy = Literal["always", "batch", "never"]


@dataclass(frozen=True)
class BrokerConfig:
    """Immutable settings passed to every component at start-up."""

    host: str = "127.0.0.1"
    port: int = 5555  # use 0 in tests to let the OS pick a free port
    data_dir: Path = Path("data")
    # Security (ADR 0016). With a token, every client must send it in its HELLO. With a
    # certificate, the port speaks only TLS. Both are off by default, for a local broker.
    auth_token: str | None = field(default=None, repr=False)
    tls_certificate: Path | None = None
    tls_key: Path | None = None
    # How long a new connection may take to send its HELLO, so that clients that connect
    # and say nothing cannot use up the connections.
    hello_timeout_seconds: float = 10.0
    max_connections: int = 1000
    fsync: FsyncPolicy = "always"
    # With fsync="batch": the longest a write waits before an fsync makes it durable.
    fsync_interval_seconds: float = 0.005
    # A log segment is sealed and a new one started once it reaches about this size.
    # Compaction works on sealed segments, so smaller means it can start sooner.
    segment_bytes: int = 64 * 1024 * 1024
    # Compaction rewrites the sealed segments into one file once there are this many
    # sealed files. 0 turns compaction off.
    compact_after_segments: int = 4
    # Replication (ADR 0017): let followers copy the log, and require this many of them to
    # have a message on disk before its OK. 0 lets them follow without waiting for them.
    # None turns replication off.
    replicas: int | None = None
    # How long a consumer may hold a message before the broker takes it back. Must
    # cover its whole prefetch: the last of 10 buffered messages waits for the other 9.
    ack_timeout_seconds: float = 30.0
    # Deliveries before a message goes to its dead-letter queue (ADR 0011).
    max_delivery_attempts: int = 5
    # Wait before a retry: base, 2x base, 4x base, ... up to max.
    retry_base_seconds: float = 1.0
    retry_max_seconds: float = 60.0
    # Largest frame body the broker will read. Checked before the body is read, so a
    # client cannot make the broker allocate a huge buffer by lying in the header.
    max_frame_bytes: int = 1024 * 1024  # 1 MiB
    # Queues are created on first use (ADR 0004). This caps how many, so a typo-prone
    # or hostile client cannot create them without limit. Existing queues always work.
    max_queues: int = 1000
    # How many topic patterns may be bound to queues (ADR 0014). Publishing to a topic
    # checks every one of them.
    max_bindings: int = 1000
    # Backpressure (ADR 0012): past either limit a PUBLISH is refused with QUEUE_FULL.
    # Per queue, so that one queue nobody reads cannot take everything ...
    max_queue_messages: int = 100_000
    # ... and for the whole broker, in bytes of JSON plus 1 KiB per message. Large nested
    # bodies use several times their JSON size in memory, so leave headroom.
    max_pending_bytes: int = 256 * 1024 * 1024
