"""Tests for the dispatcher, with fake connections: no network, no disk."""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Callable

import pytest
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from pybroker.dispatcher import Dispatcher
from pybroker.protocol import Deliver, Reply
from pybroker.queues import Message, UnknownMessageError, new_message_id
from pybroker.retries import RetryPolicy


class FakeConnection:
    """Records every DELIVER. Can be made to stall forever or to fail on send."""

    def __init__(self, name: str = "c") -> None:
        self.name = name
        self.sent: list[Deliver] = []
        self.stalled = False
        self.error: Exception | None = None
        self.closed = False

    async def send(self, reply: Reply) -> None:
        if self.error is not None:
            raise self.error
        if self.stalled:
            await asyncio.Event().wait()  # a client that never reads
        assert isinstance(reply, Deliver)
        self.sent.append(reply)

    def close(self) -> None:
        self.closed = True

    @property
    def ids(self) -> list[str]:
        return [d.id for d in self.sent]

    def __repr__(self) -> str:
        return f"FakeConnection({self.name!r})"


async def settle() -> None:
    """Let the sender tasks run until they have nothing left to do."""
    for _ in range(10):
        await asyncio.sleep(0)


def publish(dispatcher: Dispatcher, *ids: str, queue: str = "q") -> None:
    for message_id in ids:
        dispatcher.publish(Message(id=message_id, queue=queue, body={"n": message_id}))


@pytest.fixture
async def dispatcher() -> Dispatcher:
    return Dispatcher(RetryPolicy(base_delay=0))  # retries at once; delays have their own tests


# --- delivery and round-robin ---


async def test_a_subscriber_receives_published_messages(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=10)
    publish(dispatcher, "a", "b")
    await settle()
    assert consumer.sent == [
        Deliver(queue="q", id="a", body={"n": "a"}, attempt=1),
        Deliver(queue="q", id="b", body={"n": "b"}, attempt=1),
    ]


async def test_messages_published_before_anyone_subscribes_wait(dispatcher: Dispatcher) -> None:
    publish(dispatcher, "a", "b")
    await settle()
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=10)
    await settle()
    assert consumer.ids == ["a", "b"]


async def test_subscribe_does_not_send_before_returning(dispatcher: Dispatcher) -> None:
    # The server sends the OK right after the handler returns. If subscribe sent
    # a DELIVER itself, it would arrive before that OK.
    publish(dispatcher, "a")
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    assert consumer.sent == []
    await settle()
    assert consumer.ids == ["a"]


async def test_consumers_take_turns(dispatcher: Dispatcher) -> None:
    a, b, c = FakeConnection("a"), FakeConnection("b"), FakeConnection("c")
    for consumer in (a, b, c):
        dispatcher.subscribe(consumer, "q", prefetch=10)
    publish(dispatcher, "1", "2", "3", "4", "5", "6")
    await settle()
    assert (a.ids, b.ids, c.ids) == (["1", "4"], ["2", "5"], ["3", "6"])


async def test_a_full_consumer_is_skipped(dispatcher: Dispatcher) -> None:
    full, free = FakeConnection("full"), FakeConnection("free")
    dispatcher.subscribe(full, "q", prefetch=1)
    dispatcher.subscribe(free, "q", prefetch=10)
    publish(dispatcher, "1", "2", "3", "4")
    await settle()
    assert full.ids == ["1"]
    assert free.ids == ["2", "3", "4"]


async def test_queues_are_kept_apart(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=10)
    publish(dispatcher, "other", queue="elsewhere")
    await settle()
    assert consumer.sent == []
    queue = dispatcher.queue("elsewhere")
    assert queue is not None and queue.ready_count == 1


# --- prefetch ---


async def test_prefetch_caps_unacked_messages(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=2)
    publish(dispatcher, "1", "2", "3", "4", "5")
    await settle()
    assert consumer.ids == ["1", "2"]
    queue = dispatcher.queue("q")
    assert queue is not None and queue.ready_count == 3


async def test_an_ack_frees_exactly_one_slot(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=2)
    publish(dispatcher, "1", "2", "3", "4", "5")
    await settle()
    dispatcher.ack(consumer, "1")
    await settle()
    assert consumer.ids == ["1", "2", "3"]


async def test_subscribing_again_changes_the_prefetch(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "1", "2", "3")
    await settle()
    dispatcher.subscribe(consumer, "q", prefetch=3)
    await settle()
    assert consumer.ids == ["1", "2", "3"]  # each message once: still one subscription


async def test_lowering_the_prefetch_pauses_delivery(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=3)
    publish(dispatcher, "1", "2", "3", "4")
    await settle()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    dispatcher.ack(consumer, "1")
    dispatcher.ack(consumer, "2")
    await settle()
    assert consumer.ids == ["1", "2", "3"]  # still holds "3", which fills prefetch=1
    dispatcher.ack(consumer, "3")
    await settle()
    assert consumer.ids == ["1", "2", "3", "4"]


async def test_each_subscription_has_its_own_prefetch(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "x", prefetch=1)
    dispatcher.subscribe(consumer, "y", prefetch=1)
    publish(dispatcher, "x1", "x2", queue="x")
    publish(dispatcher, "y1", "y2", queue="y")
    await settle()
    assert sorted(consumer.ids) == ["x1", "y1"]


async def test_a_prefetch_below_one_is_refused(dispatcher: Dispatcher) -> None:
    with pytest.raises(ValueError):
        dispatcher.subscribe(FakeConnection(), "q", prefetch=0)


# --- acks ---


async def test_an_acked_message_is_gone(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "a")
    acked = dispatcher.ack(consumer, "a")
    assert acked.id == "a"
    assert len(dispatcher.queue("q") or ()) == 0
    assert dispatcher.unacked(consumer) == ()


async def test_a_second_ack_is_refused(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "a")
    dispatcher.ack(consumer, "a")
    with pytest.raises(UnknownMessageError):
        dispatcher.ack(consumer, "a")


async def test_an_unknown_id_is_refused(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    with pytest.raises(UnknownMessageError):
        dispatcher.ack(consumer, "nope")
    with pytest.raises(UnknownMessageError):
        dispatcher.nack(consumer, "nope", requeue=True)


async def test_a_ready_message_cannot_be_acked(dispatcher: Dispatcher) -> None:
    publish(dispatcher, "a")  # nobody subscribed, so never delivered
    with pytest.raises(UnknownMessageError):
        dispatcher.ack(FakeConnection(), "a")


async def test_acking_someone_elses_message_is_refused(dispatcher: Dispatcher) -> None:
    owner, stranger = FakeConnection("owner"), FakeConnection("stranger")
    dispatcher.subscribe(owner, "q", prefetch=1)
    dispatcher.subscribe(stranger, "q", prefetch=1)
    publish(dispatcher, "a")
    with pytest.raises(UnknownMessageError) as info:
        dispatcher.ack(stranger, "a")
    assert "'q'" not in str(info.value)  # does not reveal where the message is
    with pytest.raises(UnknownMessageError):
        dispatcher.nack(stranger, "a", requeue=False)
    # Untouched: the owner still holds it and can ack it.
    assert [m.id for m in dispatcher.unacked(owner)] == ["a"]
    dispatcher.ack(owner, "a")


async def test_a_connection_that_never_subscribed_cannot_ack(dispatcher: Dispatcher) -> None:
    owner = FakeConnection()
    dispatcher.subscribe(owner, "q", prefetch=1)
    publish(dispatcher, "a")
    with pytest.raises(UnknownMessageError):
        dispatcher.ack(FakeConnection("outsider"), "a")


# --- nacks ---


async def test_nack_with_requeue_redelivers_first(dispatcher: Dispatcher) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "a", "b")
    await settle()
    dispatcher.nack(consumer, "a", requeue=True)
    await settle()
    assert [(d.id, d.attempt) for d in consumer.sent] == [("a", 1), ("a", 2)]


async def test_nack_without_requeue_dead_letters_the_message(
    dispatcher: Dispatcher, caplog: pytest.LogCaptureFixture
) -> None:
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "a", "b")
    await settle()
    with caplog.at_level(logging.WARNING, logger="pybroker.dispatcher"):
        moved = dispatcher.nack(consumer, "a", requeue=False)
    assert moved == Message(id="a", queue="q.dlq", body={"n": "a"}, attempt=0)
    assert "NACK without requeue" in caplog.text
    await settle()
    assert consumer.ids == ["a", "b"]  # "a" never comes back
    dispatcher.ack(consumer, "b")
    assert len(dispatcher.queue("q") or ()) == 0


async def test_a_delivery_overtaken_by_its_ack_is_not_sent(dispatcher: Dispatcher) -> None:
    # The consumer knows the id from attempt 1, so it can ack attempt 2 before
    # the DELIVER for attempt 2 has been written. That DELIVER must be skipped.
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "a")
    await settle()
    dispatcher.nack(consumer, "a", requeue=True)  # attempt 2 is now in the outbox
    dispatcher.ack(consumer, "a")
    await settle()
    assert [(d.id, d.attempt) for d in consumer.sent] == [("a", 1)]


# --- disconnects ---


async def test_a_disconnect_requeues_in_flight_messages_in_order(dispatcher: Dispatcher) -> None:
    leaving, staying = FakeConnection("leaving"), FakeConnection("staying")
    dispatcher.subscribe(leaving, "q", prefetch=3)
    publish(dispatcher, "1", "2", "3")
    await settle()
    dispatcher.subscribe(staying, "q", prefetch=3)
    await dispatcher.disconnect(leaving)
    await settle()
    assert [(d.id, d.attempt) for d in staying.sent] == [("1", 2), ("2", 2), ("3", 2)]


async def test_a_disconnect_requeues_messages_never_sent(dispatcher: Dispatcher) -> None:
    stuck, other = FakeConnection("stuck"), FakeConnection("other")
    stuck.stalled = True
    dispatcher.subscribe(stuck, "q", prefetch=3)
    publish(dispatcher, "1", "2", "3")
    await settle()
    assert stuck.sent == []  # the first send is stalled; 2 and 3 wait in the outbox
    await dispatcher.disconnect(stuck)
    dispatcher.subscribe(other, "q", prefetch=3)
    await settle()
    assert other.ids == ["1", "2", "3"]


async def test_nothing_goes_to_a_disconnected_consumer(dispatcher: Dispatcher) -> None:
    gone, staying = FakeConnection("gone"), FakeConnection("staying")
    dispatcher.subscribe(gone, "q", prefetch=10)
    dispatcher.subscribe(staying, "q", prefetch=10)
    await dispatcher.disconnect(gone)
    publish(dispatcher, "1", "2")
    await settle()
    assert gone.sent == []
    assert staying.ids == ["1", "2"]


async def test_a_disconnected_consumers_acks_are_refused(dispatcher: Dispatcher) -> None:
    gone = FakeConnection()
    dispatcher.subscribe(gone, "q", prefetch=1)
    publish(dispatcher, "a")
    await dispatcher.disconnect(gone)
    with pytest.raises(UnknownMessageError):
        dispatcher.ack(gone, "a")
    queue = dispatcher.queue("q")
    assert queue is not None and queue.ready_count == 1


async def test_disconnecting_a_connection_that_never_subscribed(dispatcher: Dispatcher) -> None:
    await dispatcher.disconnect(FakeConnection())  # no error, nothing to do


# --- slow and broken consumers ---


async def test_a_slow_consumer_does_not_hold_up_the_others(dispatcher: Dispatcher) -> None:
    slow, fast = FakeConnection("slow"), FakeConnection("fast")
    slow.stalled = True
    dispatcher.subscribe(slow, "q", prefetch=2)
    dispatcher.subscribe(fast, "q", prefetch=100)
    publish(dispatcher, *[str(n) for n in range(20)])
    await settle()
    assert len(dispatcher.unacked(slow)) == 2  # never more than it asked for
    assert len(fast.sent) == 18
    for message_id in fast.ids:
        dispatcher.ack(fast, message_id)
    publish(dispatcher, "more")
    await settle()
    assert fast.ids[-1] == "more"  # the slow one is full, so skipped


async def test_a_failed_send_leaves_messages_in_flight(dispatcher: Dispatcher) -> None:
    broken = FakeConnection()
    broken.error = ConnectionResetError("gone")
    dispatcher.subscribe(broken, "q", prefetch=2)
    publish(dispatcher, "a", "b")
    await settle()
    assert not broken.closed  # the server notices the dead socket by itself
    assert len(dispatcher.unacked(broken)) == 2
    await dispatcher.disconnect(broken)
    queue = dispatcher.queue("q")
    assert queue is not None and queue.ready_count == 2


async def test_an_unexpected_send_error_closes_the_connection(
    dispatcher: Dispatcher, caplog: pytest.LogCaptureFixture
) -> None:
    broken = FakeConnection()
    broken.error = RuntimeError("bug")
    dispatcher.subscribe(broken, "q", prefetch=1)
    publish(dispatcher, "a")
    with caplog.at_level(logging.ERROR, logger="pybroker.dispatcher"):
        await settle()
    assert broken.closed
    assert "delivery failed" in caplog.text


# --- retries, ack timeouts and dead letters ---


async def wait_for(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.005)


def on_queue(dispatcher: Dispatcher, name: str) -> int:
    return len(dispatcher.queue(name) or ())


async def test_a_nacked_message_waits_before_its_retry() -> None:
    dispatcher = Dispatcher(RetryPolicy(base_delay=0.1))
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "a", "b")
    await settle()
    dispatcher.nack(consumer, "a", requeue=True)
    await settle()
    assert consumer.ids == ["a", "b"]  # "b" does not wait behind the delayed "a"
    dispatcher.ack(consumer, "b")
    await wait_for(lambda: len(consumer.sent) == 3)
    assert (consumer.sent[2].id, consumer.sent[2].attempt) == ("a", 2)


async def test_the_last_attempt_goes_to_the_dead_letter_queue() -> None:
    dispatcher = Dispatcher(RetryPolicy(base_delay=0, max_attempts=2))
    consumer, undertaker = FakeConnection(), FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    dispatcher.subscribe(undertaker, "q.dlq", prefetch=1)
    publish(dispatcher, "a")
    for _ in range(2):
        await settle()
        dispatcher.nack(consumer, "a", requeue=True)
    await settle()
    assert [d.attempt for d in consumer.sent] == [1, 2]
    assert undertaker.sent == [Deliver(queue="q.dlq", id="a", body={"n": "a"}, attempt=1)]


async def test_a_dead_letter_queue_retries_without_limit_and_drops_on_request() -> None:
    dispatcher = Dispatcher(RetryPolicy(base_delay=0, max_attempts=1))
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q.dlq", prefetch=1)
    publish(dispatcher, "a", queue="q.dlq")
    for _ in range(5):
        await settle()
        dispatcher.nack(consumer, "a", requeue=True)
    await settle()
    assert consumer.sent[-1].attempt == 6
    assert dispatcher.nack(consumer, "a", requeue=False) is None
    assert on_queue(dispatcher, "q.dlq") == 0
    assert dispatcher.queue("q.dlq.dlq") is None


async def test_an_unanswered_message_is_taken_back_and_retried() -> None:
    dispatcher = Dispatcher(RetryPolicy(ack_timeout=0.05, base_delay=0))
    silent, other = FakeConnection("silent"), FakeConnection("other")
    dispatcher.subscribe(silent, "q", prefetch=1)
    publish(dispatcher, "a")
    await settle()
    dispatcher.subscribe(other, "q", prefetch=1)
    await wait_for(lambda: bool(other.sent))
    assert other.sent[0].attempt >= 2  # round-robin may offer it to "silent" once more first
    assert not silent.closed  # it may only be slow
    with pytest.raises(UnknownMessageError):  # its late ack must not touch the new delivery
        dispatcher.ack(silent, "a")
    dispatcher.ack(other, "a")
    assert on_queue(dispatcher, "q") == 0


async def test_an_ack_stops_the_timer(caplog: pytest.LogCaptureFixture) -> None:
    dispatcher = Dispatcher(RetryPolicy(ack_timeout=0.03))
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    publish(dispatcher, "a")
    await settle()
    dispatcher.ack(consumer, "a")
    await asyncio.sleep(0.08)
    assert consumer.ids == ["a"] and "no answer" not in caplog.text


async def test_a_client_that_never_reads_is_disconnected() -> None:
    dispatcher = Dispatcher(RetryPolicy(ack_timeout=0.05, base_delay=0))
    stuck, other = FakeConnection("stuck"), FakeConnection("other")
    stuck.stalled = True
    dispatcher.subscribe(stuck, "q", prefetch=3)
    publish(dispatcher, "1", "2", "3")
    await wait_for(lambda: stuck.closed)
    await dispatcher.disconnect(stuck)  # what the server does next
    dispatcher.subscribe(other, "q", prefetch=3)
    await wait_for(lambda: len(other.sent) == 3)
    # Only "1" was being sent. The others were never offered to anyone.
    assert {d.id: d.attempt for d in other.sent} == {"1": 2, "2": 1, "3": 1}


async def test_a_message_that_kills_its_consumers_is_dead_lettered() -> None:
    dispatcher = Dispatcher(RetryPolicy(max_attempts=3))
    for _ in range(3):
        consumer = FakeConnection()
        dispatcher.subscribe(consumer, "q", prefetch=1)
        publish(dispatcher, *([] if on_queue(dispatcher, "q") else ["poison"]))
        await settle()
        assert consumer.ids == ["poison"]
        await dispatcher.disconnect(consumer)
    assert (on_queue(dispatcher, "q"), on_queue(dispatcher, "q.dlq")) == (0, 1)


async def test_restoring_a_message_without_attempts_left_dead_letters_it() -> None:
    moved: list[Message] = []
    dispatcher = Dispatcher(RetryPolicy(max_attempts=2), on_dead_letter=moved.append)
    dispatcher.restore(
        [
            Message(id="spent", queue="q", body=None, attempt=2),
            Message(id="fine", queue="q", body=None, attempt=1),
            Message(id="dead", queue="q.dlq", body=None, attempt=9),
        ]
    )
    assert [m.id for m in moved] == ["spent"]
    assert (on_queue(dispatcher, "q"), on_queue(dispatcher, "q.dlq")) == (1, 2)


# --- property-based: random sequences of operations keep the books balanced ---

QUEUES = ("x", "y")
SLOTS = 3


class DispatcherMachine(RuleBasedStateMachine):
    """Drive the dispatcher with random commands and check its invariants after each.

    Hypothesis runs rules synchronously, so the machine owns an event loop and
    runs every step on it.
    """

    def __init__(self) -> None:
        super().__init__()
        self.loop = asyncio.new_event_loop()
        self.dispatcher = Dispatcher(RetryPolicy(base_delay=0, max_attempts=3))
        self.connections = [FakeConnection(f"c{n}") for n in range(SLOTS)]
        self.prefetch: dict[tuple[int, str], int] = {}  # (slot, queue) -> prefetch
        # The most a subscription may hold. Usually its prefetch, but lowering the
        # prefetch takes nothing back, so until acks catch up it can hold more.
        self.ceiling: dict[tuple[int, str], int] = {}
        self.published: Counter[str] = Counter()  # per queue
        self.finished: Counter[str] = Counter()  # acked, per queue

    def run(self, coro: object) -> None:
        self.loop.run_until_complete(coro)  # type: ignore[arg-type]

    def teardown(self) -> None:
        for connection in self.connections:
            self.run(self.dispatcher.disconnect(connection))
        self.loop.close()

    def held(self, slot: int) -> list[Message]:
        return list(self.dispatcher.unacked(self.connections[slot]))

    def held_on(self, slot: int, queue: str) -> int:
        return sum(1 for m in self.held(slot) if m.queue == queue)

    @rule(queue=st.sampled_from(QUEUES))
    def publish(self, queue: str) -> None:
        self.dispatcher.publish(Message(id=new_message_id(), queue=queue, body=None))
        self.published[queue] += 1

    @rule(
        slot=st.integers(0, SLOTS - 1),
        queue=st.sampled_from(QUEUES),
        prefetch=st.integers(1, 3),
    )
    def subscribe(self, slot: int, queue: str, prefetch: int) -> None:
        async def go() -> None:
            self.dispatcher.subscribe(self.connections[slot], queue, prefetch)

        held_before = self.held_on(slot, queue)
        self.run(go())
        self.prefetch[slot, queue] = prefetch
        self.ceiling[slot, queue] = max(prefetch, held_before)

    @rule(
        slot=st.integers(0, SLOTS - 1),
        pick=st.integers(0, 10),
        how=st.sampled_from(["ack", "requeue", "drop"]),
    )
    def answer(self, slot: int, pick: int, how: str) -> None:
        held = self.held(slot)
        if not held:
            return
        message = held[pick % len(held)]
        connection = self.connections[slot]
        if how == "ack":
            self.dispatcher.ack(connection, message.id)
            self.finished[message.queue] += 1
        else:
            self.dispatcher.nack(connection, message.id, requeue=how == "requeue")

    @rule(slot=st.integers(0, SLOTS - 1), owner=st.integers(0, SLOTS - 1))
    def ack_someone_elses(self, slot: int, owner: int) -> None:
        held = self.held(owner)
        if slot == owner or not held:
            return
        try:
            self.dispatcher.ack(self.connections[slot], held[0].id)
        except UnknownMessageError:
            pass
        else:
            raise AssertionError("acked a message held by another connection")

    @rule(slot=st.integers(0, SLOTS - 1))
    def disconnect(self, slot: int) -> None:
        self.run(self.dispatcher.disconnect(self.connections[slot]))
        self.connections[slot] = FakeConnection(f"c{slot}'")  # a new client in its place
        for key in [k for k in self.prefetch if k[0] == slot]:
            del self.prefetch[key]
            del self.ceiling[key]

    @rule()
    def let_senders_run(self) -> None:
        self.run(settle())

    @invariant()
    def every_message_is_in_exactly_one_place(self) -> None:
        all_held = [m.id for slot in range(SLOTS) for m in self.held(slot)]
        assert len(all_held) == len(set(all_held)), "a message is held twice"
        for name in QUEUES:
            queue = self.dispatcher.queue(name)
            ready = queue.ready_count if queue else 0
            in_flight = queue.in_flight_count if queue else 0
            held = sum(1 for s in range(SLOTS) for m in self.held(s) if m.queue == name)
            assert in_flight == held
            dead = len(self.dispatcher.queue(f"{name}.dlq") or ())
            # Never lost: every message not acked is on its queue or its dead-letter queue.
            assert ready + in_flight + dead == self.published[name] - self.finished[name]

    @invariant()
    def no_consumer_gets_a_message_while_at_its_prefetch(self) -> None:
        for (slot, name), prefetch in self.prefetch.items():
            held = self.held_on(slot, name)
            assert held <= self.ceiling[slot, name]
            # Acks lower the ceiling back towards the prefetch, never below it.
            self.ceiling[slot, name] = max(prefetch, held)

    @invariant()
    def no_consumer_idles_while_messages_wait(self) -> None:
        for name in QUEUES:
            queue = self.dispatcher.queue(name)
            if queue is None or queue.ready_count == 0:
                continue
            for (slot, sub_queue), prefetch in self.prefetch.items():
                if sub_queue == name:
                    held = self.held_on(slot, name)
                    assert held >= prefetch, f"{name} has ready messages but slot {slot} has room"


TestDispatcherMachine = DispatcherMachine.TestCase
