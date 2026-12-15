"""Retry rules: how long to wait, when to give up, and where failed messages go.

Responsibility:
    - Decide the backoff delay before a failed message is delivered again.
    - Decide when a message has used up its delivery attempts.
    - Name the dead-letter queue of a queue (ADR 0011).

Pure functions of the attempt count and the queue name: no timers and no state,
so a crash loses nothing here. The dispatcher applies these rules.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from pybroker.config import BrokerConfig
from pybroker.protocol import MAX_NAME_LENGTH

DEAD_LETTER_SUFFIX = ".dlq"
_HASH_LENGTH = 16


def is_dead_letter_queue(queue: str) -> bool:
    return queue.endswith(DEAD_LETTER_SUFFIX)


def dead_letter_queue(queue: str) -> str:
    """The queue that messages from ``queue`` go to when they cannot be delivered.

    Normally ``<queue>.dlq``. A name too long for the suffix is shortened and
    given a hash, so it stays a valid name and two long names cannot collide.
    """
    name = queue + DEAD_LETTER_SUFFIX
    if len(name) <= MAX_NAME_LENGTH:
        return name
    digest = hashlib.sha256(queue.encode()).hexdigest()[:_HASH_LENGTH]
    room = MAX_NAME_LENGTH - len(DEAD_LETTER_SUFFIX) - _HASH_LENGTH - 1
    return f"{queue[:room]}-{digest}{DEAD_LETTER_SUFFIX}"


@dataclass(frozen=True)
class RetryPolicy:
    """When to take a message back, how long to wait, and when to stop trying."""

    ack_timeout: float = BrokerConfig.ack_timeout_seconds
    max_attempts: int = BrokerConfig.max_delivery_attempts
    base_delay: float = BrokerConfig.retry_base_seconds
    max_delay: float = BrokerConfig.retry_max_seconds

    def __post_init__(self) -> None:
        if not self.ack_timeout > 0:
            raise ValueError(f"the ack timeout must be above 0, got {self.ack_timeout}")
        if self.max_attempts < 1:
            raise ValueError(f"max delivery attempts must be at least 1, got {self.max_attempts}")
        if not 0 <= self.base_delay <= self.max_delay:
            raise ValueError("retry delays must satisfy 0 <= base <= max")

    @classmethod
    def from_config(cls, config: BrokerConfig) -> RetryPolicy:
        return cls(
            ack_timeout=config.ack_timeout_seconds,
            max_attempts=config.max_delivery_attempts,
            base_delay=config.retry_base_seconds,
            max_delay=config.retry_max_seconds,
        )

    def delay(self, attempt: int) -> float:
        """Seconds to wait after failed attempt number ``attempt`` (1 is the first)."""
        # The exponent is capped: a dead-letter queue has no attempt limit, and
        # 2.0 ** 1024 overflows.
        return min(self.max_delay, self.base_delay * 2.0 ** min(attempt - 1, 64))

    def exhausted(self, queue: str, attempt: int) -> bool:
        """True if a message that failed on ``attempt`` must not be tried again.

        Never true on a dead-letter queue: there is nowhere further to send it,
        and giving up would mean deleting it without anyone asking.
        """
        return attempt >= self.max_attempts and not is_dead_letter_queue(queue)
