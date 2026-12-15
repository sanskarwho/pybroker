"""Router: decides which queue(s) a message goes to.

Responsibility:
    - Direct routing: the routing key is the queue name.
    - Create queues on first use, up to ``max_queues`` (ADR 0004).
    - Later: topic routing with wildcards (``orders.*``) and fan-out, which is why
      ``route`` already returns a tuple of names.

Does not store messages and keeps nothing on disk. Its only state is the set of
known queue names, which a crash loses and start-up recovery rebuilds from the
write-ahead log through ``restore``.

Names are not validated here: ``protocol.py`` checks them when a command is
decoded.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable

logger = logging.getLogger(__name__)


class QueueLimitError(Exception):
    """A new queue was refused because ``max_queues`` queues already exist.

    Not a ProtocolError: the client sent a valid command. The handler turns this
    into a non-fatal ERR with ``code``, and the connection carries on.
    """

    code = "QUEUE_LIMIT"

    def __init__(self, name: str, max_queues: int) -> None:
        super().__init__(
            f"cannot create queue {name!r}: the limit of {max_queues} queues is reached"
        )
        self.name = name
        self.max_queues = max_queues


class Router:
    """Maps a routing key to queue names, creating queues on first use.

    Synchronous on purpose: with no ``await`` between "is this name new?" and
    "add it", no other asyncio task can run in between, so two clients cannot
    both slip past the cap.
    """

    def __init__(self, max_queues: int) -> None:
        if max_queues < 1:
            raise ValueError(f"max_queues must be at least 1, got {max_queues}")
        self._max_queues = max_queues
        self._queues: set[str] = set()

    @property
    def queues(self) -> frozenset[str]:
        """The queue names the router knows, as a snapshot."""
        return frozenset(self._queues)

    def route(self, routing_key: str) -> tuple[str, ...]:
        """Return the queues a PUBLISH with this routing key goes to.

        With direct routing that is exactly one queue, named by the key. Raises
        QueueLimitError if the queue is new and the cap is reached.
        """
        return (self._get_or_create(routing_key),)

    def declare(self, name: str) -> str:
        """Return the queue a SUBSCRIBE reads from, creating it if needed.

        Separate from ``route`` because a publish may fan out to many queues
        once topic routing exists, but a consumer always reads from one.
        """
        return self._get_or_create(name)

    def restore(self, names: Iterable[str]) -> None:
        """Re-add queues found in the write-ahead log at start-up.

        Ignores the cap: refusing a queue that still holds stored messages would
        make them unreachable, and an acknowledged message must never be lost.
        """
        before = len(self._queues)
        self._queues.update(names)
        if len(self._queues) > self._max_queues:
            logger.warning(
                "restored %d queues, more than max_queues=%d; new queues will be refused",
                len(self._queues),
                self._max_queues,
            )
        logger.debug("restored %d queues", len(self._queues) - before)

    def add_internal(self, name: str) -> None:
        """Register a queue the broker itself needs: a dead-letter queue.

        Ignores the cap, like ``restore``: refusing would leave a failed message
        with nowhere to go. There is at most one per ordinary queue.
        """
        if name not in self._queues:
            self._queues.add(name)
            logger.info("created queue %r", name)

    def _get_or_create(self, name: str) -> str:
        if name in self._queues:
            return name
        if len(self._queues) >= self._max_queues:
            raise QueueLimitError(name, self._max_queues)
        self._queues.add(name)
        logger.info("created queue %r", name)
        return name
