"""Topics: names a message can be published to, and the patterns that match them.

Responsibility:
    - Decide whether a topic matches a pattern (ADR 0014).

A topic is words joined by dots: ``orders.eu.created``. In a pattern, ``*`` stands
for exactly one word and ``#`` for any number of words, also none:

    orders.*         orders.created            not orders.eu.created, not orders
    orders.#         orders, orders.created, orders.eu.created
    *.eu.*           orders.eu.created
    #                everything

Pure functions, no state. ``protocol.py`` checks the names before they get here.
"""

from __future__ import annotations


def matches(pattern: str, topic: str) -> bool:
    """True if ``topic`` matches ``pattern``.

    Keeps the set of positions in the pattern that the words so far can have
    reached, rather than trying each way to expand every ``#``. So the time is at
    most words times pattern words, and no pattern can make it explode.
    """
    parts = pattern.split(".")
    positions = _skip_hashes(parts, {0})
    for word in topic.split("."):
        reached = set()
        for position in positions:
            if position == len(parts):
                continue  # the pattern is used up, but there are words left
            part = parts[position]
            if part == "#":
                reached.add(position)  # it swallows this word and may take more
            elif part in ("*", word):
                reached.add(position + 1)
        positions = _skip_hashes(parts, reached)
    return len(parts) in positions


def _skip_hashes(parts: list[str], positions: set[int]) -> set[int]:
    """Add the positions reachable by letting a ``#`` stand for no words."""
    result = set(positions)
    for position in positions:
        while position < len(parts) and parts[position] == "#":
            position += 1
            result.add(position)
    return result
