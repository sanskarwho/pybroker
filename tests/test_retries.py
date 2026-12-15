"""Retry rules: backoff, giving up, and dead-letter queue names."""

from __future__ import annotations

import pytest

from pybroker.protocol import MAX_NAME_LENGTH
from pybroker.retries import RetryPolicy, dead_letter_queue, is_dead_letter_queue


def test_the_delay_doubles_up_to_the_maximum() -> None:
    policy = RetryPolicy(base_delay=1, max_delay=10)
    assert [policy.delay(n) for n in range(1, 7)] == [1, 2, 4, 8, 10, 10]
    assert policy.delay(100_000) == 10  # a dead-letter queue has no attempt limit


def test_a_message_is_given_up_after_the_last_attempt() -> None:
    policy = RetryPolicy(max_attempts=3)
    assert [policy.exhausted("q", n) for n in (2, 3, 4)] == [False, True, True]
    assert not policy.exhausted("q.dlq", 100)


def test_dead_letter_queue_names() -> None:
    assert dead_letter_queue("orders") == "orders.dlq"
    assert is_dead_letter_queue("orders.dlq") and not is_dead_letter_queue("orders")


def test_long_names_stay_valid_and_distinct() -> None:
    one, two = "x" * 254 + "a", "x" * 254 + "b"
    names = {dead_letter_queue(one), dead_letter_queue(two)}
    assert len(names) == 2
    assert all(len(n) <= MAX_NAME_LENGTH and is_dead_letter_queue(n) for n in names)


@pytest.mark.parametrize(
    "bad",
    [
        {"ack_timeout": 0},
        {"max_attempts": 0},
        {"base_delay": -1},
        {"base_delay": 5, "max_delay": 1},
    ],
)
def test_nonsense_settings_are_refused(bad: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(**bad)  # type: ignore[arg-type]
