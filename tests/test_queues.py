"""Tests for in-memory message queues: FIFO order, in-flight tracking, acks and requeues."""

from __future__ import annotations

import pytest
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from pybroker.protocol import Ack, decode_command, encode_command
from pybroker.queues import Message, MessageQueue, UnknownMessageError, new_message_id


def _msg(message_id: str, body: str = "x", queue: str = "q") -> Message:
    return Message(id=message_id, queue=queue, body=body)


def _queue_with(*ids: str) -> MessageQueue:
    queue = MessageQueue("q")
    for message_id in ids:
        queue.put(_msg(message_id))
    return queue


# --- happy path ---


def test_messages_come_out_in_fifo_order() -> None:
    queue = _queue_with("a", "b", "c")
    assert [queue.take().id for _ in range(3)] == ["a", "b", "c"]  # type: ignore[union-attr]


def test_take_on_an_empty_queue_returns_none() -> None:
    assert MessageQueue("q").take() is None


def test_take_marks_in_flight_and_counts_the_attempt() -> None:
    queue = _queue_with("a")
    message = queue.take()
    assert message == Message(id="a", queue="q", body="x", attempt=1)
    assert queue.ready_count == 0
    assert queue.in_flight_count == 1
    assert len(queue) == 1


def test_ack_forgets_the_message() -> None:
    queue = _queue_with("a")
    queue.take()
    assert queue.ack("a").id == "a"
    assert len(queue) == 0
    assert queue.take() is None


def test_requeue_puts_the_message_at_the_front() -> None:
    queue = _queue_with("a", "b")
    queue.take()
    queue.requeue("a")
    assert queue.ready_count == 2
    assert queue.in_flight_count == 0
    again = queue.take()
    assert again is not None
    assert (again.id, again.attempt) == ("a", 2)


def test_a_delayed_message_waits_until_released() -> None:
    queue = MessageQueue("q")
    queue.put(Message(id="a", queue="q", body=None))
    queue.put(Message(id="b", queue="q", body=None))
    queue.take()
    queue.delay("a")
    assert (queue.ready_count, queue.in_flight_count, queue.delayed_count) == (1, 0, 1)
    assert len(queue) == 2
    with pytest.raises(ValueError):
        queue.put(Message(id="a", queue="q", body=None))
    queue.release("a")
    again = queue.take()
    assert again is not None and (again.id, again.attempt) == ("a", 2)


def test_an_undelivered_message_gets_its_attempt_back() -> None:
    queue = MessageQueue("q")
    queue.put(Message(id="a", queue="q", body=None))
    queue.take()
    assert queue.requeue("a", undelivered=True).attempt == 0


def test_last_requeued_is_taken_first() -> None:
    queue = _queue_with("a", "b")
    queue.take()
    queue.take()
    queue.requeue("a")
    queue.requeue("b")
    assert [queue.take().id for _ in range(2)] == ["b", "a"]  # type: ignore[union-attr]


def test_acks_can_come_in_any_order() -> None:
    queue = _queue_with("a", "b")
    queue.take()
    queue.take()
    queue.ack("b")
    queue.ack("a")
    assert len(queue) == 0


# --- failure paths ---


@pytest.mark.parametrize("operation", ["ack", "requeue"])
def test_unknown_id_is_refused_and_changes_nothing(operation: str) -> None:
    queue = _queue_with("a")
    queue.take()
    with pytest.raises(UnknownMessageError) as info:
        getattr(queue, operation)("nope")
    assert info.value.code == "UNKNOWN_MESSAGE"
    assert info.value.message_id == "nope"
    assert info.value.queue == "q"
    assert (queue.ready_count, queue.in_flight_count) == (0, 1)


@pytest.mark.parametrize("operation", ["ack", "requeue"])
def test_a_message_that_was_never_delivered_cannot_be_acked_or_requeued(operation: str) -> None:
    queue = _queue_with("a")
    with pytest.raises(UnknownMessageError):
        getattr(queue, operation)("a")
    assert (queue.ready_count, queue.in_flight_count) == (1, 0)


def test_double_ack_is_refused() -> None:
    queue = _queue_with("a")
    queue.take()
    queue.ack("a")
    with pytest.raises(UnknownMessageError):
        queue.ack("a")


def test_put_refuses_a_duplicate_id_while_ready() -> None:
    queue = _queue_with("a")
    with pytest.raises(ValueError):
        queue.put(_msg("a", body="other"))
    assert len(queue) == 1


def test_put_refuses_a_duplicate_id_while_in_flight() -> None:
    queue = _queue_with("a")
    queue.take()
    with pytest.raises(ValueError):
        queue.put(_msg("a"))
    assert len(queue) == 1


def test_put_refuses_a_message_for_another_queue() -> None:
    with pytest.raises(ValueError):
        MessageQueue("q").put(_msg("a", queue="other"))


def test_an_acked_id_can_be_put_again() -> None:
    # Recovery may legitimately see the same id after it was acked and compacted away;
    # the queue only refuses ids it currently holds.
    queue = _queue_with("a")
    queue.take()
    queue.ack("a")
    queue.put(_msg("a"))
    assert queue.ready_count == 1


# --- message ids ---


def test_message_ids_are_valid_on_the_wire() -> None:
    message_id = new_message_id()
    assert len(message_id) == 32
    assert decode_command(encode_command(Ack(rid=1, id=message_id))) == Ack(rid=1, id=message_id)


def test_message_ids_do_not_repeat() -> None:
    assert len({new_message_id() for _ in range(10_000)}) == 10_000


# --- stateful property test ---


class QueueMachine(RuleBasedStateMachine):
    """Random sequences of put/take/ack/requeue, checked against a simple model.

    The model is three plain collections: ids that are ready (in order), ids in
    flight, and ids acked. After every step the real queue must agree with it.
    """

    def __init__(self) -> None:
        super().__init__()
        self.queue = MessageQueue("q")
        self.ready: list[str] = []
        self.in_flight: set[str] = set()
        self.acked: set[str] = set()
        self.attempts: dict[str, int] = {}
        self.next_id = 0

    @rule()
    def put(self) -> None:
        message_id = f"m{self.next_id}"
        self.next_id += 1
        self.queue.put(_msg(message_id))
        self.ready.append(message_id)
        self.attempts[message_id] = 0

    @rule()
    def take(self) -> None:
        message = self.queue.take()
        if not self.ready:
            assert message is None
            return
        assert message is not None
        expected = self.ready.pop(0)
        assert message.id == expected
        assert message.id not in self.acked
        self.attempts[expected] += 1
        assert message.attempt == self.attempts[expected]
        self.in_flight.add(expected)

    @precondition(lambda self: self.in_flight)
    @rule(data=st.data())
    def ack(self, data: st.DataObject) -> None:
        message_id = data.draw(st.sampled_from(sorted(self.in_flight)))
        assert self.queue.ack(message_id).id == message_id
        self.in_flight.remove(message_id)
        self.acked.add(message_id)

    @precondition(lambda self: self.in_flight)
    @rule(data=st.data())
    def requeue(self, data: st.DataObject) -> None:
        message_id = data.draw(st.sampled_from(sorted(self.in_flight)))
        self.queue.requeue(message_id)
        self.in_flight.remove(message_id)
        self.ready.insert(0, message_id)

    @rule(message_id=st.sampled_from(["nope", "m0", "m1"]))
    def ack_something_not_in_flight(self, message_id: str) -> None:
        if message_id in self.in_flight:
            return
        with pytest.raises(UnknownMessageError):
            self.queue.ack(message_id)

    @invariant()
    def counts_match_the_model(self) -> None:
        assert self.queue.ready_count == len(self.ready)
        assert self.queue.in_flight_count == len(self.in_flight)
        assert len(self.queue) == len(self.ready) + len(self.in_flight)

    @invariant()
    def every_message_is_in_exactly_one_place(self) -> None:
        ready = set(self.ready)
        assert len(ready) == len(self.ready)
        assert not ready & self.in_flight
        assert not ready & self.acked
        assert not self.in_flight & self.acked
        assert ready | self.in_flight | self.acked == set(self.attempts)


TestQueueMachine = QueueMachine.TestCase
