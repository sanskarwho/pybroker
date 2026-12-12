"""Tests for the router: direct routing, creation on first use, and the queue cap."""

from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pybroker.config import BrokerConfig
from pybroker.router import QueueLimitError, Router


def test_route_creates_a_new_queue_and_returns_it_in_a_tuple() -> None:
    router = Router(max_queues=10)
    assert router.route("emails") == ("emails",)
    assert router.queues == frozenset({"emails"})


def test_routing_to_the_same_queue_again_does_not_count_twice() -> None:
    router = Router(max_queues=1)
    assert router.route("emails") == ("emails",)
    assert router.route("emails") == ("emails",)
    assert router.queues == frozenset({"emails"})


def test_names_are_case_sensitive() -> None:
    router = Router(max_queues=10)
    router.route("Emails")
    router.route("emails")
    assert router.queues == frozenset({"Emails", "emails"})


def test_declare_creates_a_queue_for_a_subscriber() -> None:
    router = Router(max_queues=10)
    assert router.declare("emails") == "emails"
    assert router.route("emails") == ("emails",)
    assert router.queues == frozenset({"emails"})


def test_a_new_queue_past_the_cap_is_refused() -> None:
    router = Router(max_queues=2)
    router.route("a")
    router.route("b")
    with pytest.raises(QueueLimitError) as info:
        router.route("c")
    assert info.value.code == "QUEUE_LIMIT"
    assert info.value.name == "c"
    assert info.value.max_queues == 2


def test_a_refused_queue_leaves_no_trace() -> None:
    router = Router(max_queues=1)
    router.route("a")
    with pytest.raises(QueueLimitError):
        router.route("b")
    assert router.queues == frozenset({"a"})
    # Refused again, not half-created by the first attempt.
    with pytest.raises(QueueLimitError):
        router.route("b")


def test_existing_queues_still_work_at_the_cap() -> None:
    router = Router(max_queues=1)
    router.route("a")
    assert router.route("a") == ("a",)
    assert router.declare("a") == "a"


def test_declare_counts_towards_the_cap() -> None:
    router = Router(max_queues=1)
    router.declare("a")
    with pytest.raises(QueueLimitError):
        router.route("b")
    with pytest.raises(QueueLimitError):
        router.declare("b")


def test_restore_ignores_the_cap() -> None:
    router = Router(max_queues=1)
    router.restore(["a", "b", "c"])
    assert router.queues == frozenset({"a", "b", "c"})
    # Restored queues keep working, but no new queue can be created.
    assert router.route("b") == ("b",)
    with pytest.raises(QueueLimitError):
        router.route("d")


def test_restore_twice_changes_nothing() -> None:
    router = Router(max_queues=10)
    router.restore(["a", "b"])
    router.restore(["a", "b"])
    assert router.queues == frozenset({"a", "b"})


def test_queues_is_a_snapshot_not_a_live_view() -> None:
    router = Router(max_queues=10)
    snapshot = router.queues
    router.route("a")
    assert snapshot == frozenset()


@pytest.mark.parametrize("bad", [0, -1])
def test_max_queues_must_be_at_least_one(bad: int) -> None:
    with pytest.raises(ValueError):
        Router(max_queues=bad)


def test_config_default_cap() -> None:
    assert BrokerConfig().max_queues == 1000


_names = st.sampled_from(["a", "b", "c", "d", "e", "f"])
_calls = st.lists(st.tuples(st.sampled_from(["route", "declare"]), _names), max_size=30)


@given(
    max_queues=st.integers(min_value=1, max_value=4),
    restored=st.lists(_names, max_size=6),
    calls=_calls,
)
def test_the_cap_is_never_exceeded_except_by_restore(
    max_queues: int, restored: list[str], calls: list[tuple[str, str]]
) -> None:
    router = Router(max_queues=max_queues)
    router.restore(restored)
    limit = max(max_queues, len(set(restored)))
    for method, name in calls:
        before = router.queues
        try:
            if method == "route":
                assert router.route(name) == (name,)
            else:
                assert router.declare(name) == name
        except QueueLimitError:
            # Only a new name can be refused, and refusing it changes nothing.
            assert name not in before
            assert router.queues == before
        else:
            assert name in router.queues
        assert len(router.queues) <= limit
