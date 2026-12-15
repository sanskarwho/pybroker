"""Router: decides which queue(s) a message goes to.

Responsibility:
    - Direct routing: the routing key is the queue name.
    - Create queues on first use, up to ``max_queues`` (ADR 0004).
    - Topic routing: remember which patterns are bound to which queues, and find every
      queue a topic goes to (ADR 0014). Several consumers of one bound queue share
      its messages: that is a consumer group.

Does not store messages and keeps nothing on disk. Its only state is the set of
known queue names and the bindings, which a crash loses and start-up recovery
rebuilds from the write-ahead log through ``restore``.

Names are not validated here: ``protocol.py`` checks them when a command is
decoded.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable

from pybroker.topics import matches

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


class BindingLimitError(Exception):
    """A new binding was refused because ``max_bindings`` exist. Handled like QueueLimitError."""

    code = "BINDING_LIMIT"

    def __init__(self, max_bindings: int) -> None:
        super().__init__(f"cannot bind: the limit of {max_bindings} bindings is reached")


class Router:
    """Maps a routing key to queue names, creating queues on first use.

    Synchronous on purpose: with no ``await`` between "is this name new?" and
    "add it", no other asyncio task can run in between, so two clients cannot
    both slip past the cap.
    """

    def __init__(self, max_queues: int, max_bindings: int = 1000) -> None:
        if max_queues < 1:
            raise ValueError(f"max_queues must be at least 1, got {max_queues}")
        self._max_bindings = max_bindings
        # (queue, pattern) pairs; a dict used as a set that keeps its order.
        self._bindings: dict[tuple[str, str], None] = {}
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

    @property
    def bindings(self) -> tuple[tuple[str, str], ...]:
        """Every (queue, pattern) binding, oldest first."""
        return tuple(self._bindings)

    def match(self, topic: str) -> tuple[str, ...]:
        """Return the queues a message published to ``topic`` goes to, each once.

        Empty if no pattern matches: then nobody has asked for the message.
        """
        return tuple({q: None for q, pattern in self._bindings if matches(pattern, topic)})

    def bind(self, queue: str, pattern: str) -> None:
        """Send topics matching ``pattern`` to ``queue``, creating it if needed.

        Binding the same pair again changes nothing.
        """
        if (queue, pattern) in self._bindings:
            return
        if len(self._bindings) >= self._max_bindings:
            raise BindingLimitError(self._max_bindings)
        self._get_or_create(queue)
        self._bindings[queue, pattern] = None

    def unbind(self, queue: str, pattern: str) -> None:
        """Remove a binding, if it exists. The queue and its messages stay."""
        self._bindings.pop((queue, pattern), None)

    def declare(self, name: str) -> str:
        """Return the queue a SUBSCRIBE reads from, creating it if needed.

        Separate from ``match`` because a publish to a topic may go to many
        queues, but a consumer always reads from one.
        """
        return self._get_or_create(name)

    def restore(self, names: Iterable[str], bindings: Iterable[tuple[str, str]] = ()) -> None:
        """Re-add queues and bindings found in the write-ahead log at start-up.

        Ignores the caps: refusing a queue that still holds stored messages would
        make them unreachable, and an acknowledged message must never be lost.
        """
        before = len(self._queues)
        self._queues.update(names)
        for queue, pattern in bindings:
            self._queues.add(queue)
            self._bindings[queue, pattern] = None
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
