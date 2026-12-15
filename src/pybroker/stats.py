"""Stats: what the broker is doing, for people and monitoring (ADR 0015).

Responsibility:
    - Count events since the broker started.
    - Turn a snapshot into text for ``pybroker stats``, with rates if there is an
      earlier snapshot to compare with.

The broker only counts; it never works out a rate. Whoever asks twice can divide
the difference by the time between, over any period they like.

Counters start at zero when the broker starts and only go up. A crash loses them,
and nothing depends on them.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pybroker.protocol import JsonValue


@dataclass
class Counters:
    """Events since start-up. ``published`` counts copies: one per queue that got one."""

    published: int = 0
    delivered: int = 0  # includes redelivered
    redelivered: int = 0  # deliveries that were not the first attempt
    acked: int = 0
    dead_lettered: int = 0
    refused: int = 0  # commands refused because a limit was reached

    def snapshot(self) -> dict[str, JsonValue]:
        return dict(vars(self))


_COLUMNS = ("ready", "in_flight", "delayed", "consumers")


def format_stats(now: dict[str, Any], before: dict[str, Any] | None = None, width: int = 40) -> str:
    """A snapshot as text. With ``before``, each total also gets a rate per second."""
    lines = [
        f"up {now['uptime_seconds']:.0f} s, {now['queue_count']} queues, "
        f"{now['binding_count']} bindings, "
        f"{now['pending_bytes'] / 2**20:.1f} of {now['max_pending_bytes'] / 2**20:.0f} MiB held"
    ]
    seconds = now["uptime_seconds"] - before["uptime_seconds"] if before else 0
    for name, total in now["totals"].items():
        line = f"  {name:<14}{total:>12}"
        # seconds <= 0 means the broker restarted in between: there is no rate.
        if before is not None and seconds > 0:
            line += f"{(total - before['totals'][name]) / seconds:>12.1f}/s"
        lines.append(line)
    if now["queues"]:
        lines.append("")
        lines.append(f"{'queue':<{width}}" + "".join(f"{c:>11}" for c in _COLUMNS))
    for queue in now["queues"]:
        name = queue["name"]
        if len(name) >= width:
            name = name[: width - 4] + "..."
        lines.append(f"{name:<{width}}" + "".join(f"{queue[c]:>11}" for c in _COLUMNS))
    hidden = now["queue_count"] - len(now["queues"])
    if hidden > 0:
        lines.append(f"... and {hidden} more queues with fewer messages")
    return "\n".join(lines)
