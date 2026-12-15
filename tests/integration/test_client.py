"""The client library, against the real broker in-process and a scripted fake.

The real broker (a Server running a Broker, ADR 0007) covers normal use and the
errors it can produce. The fake (``fake_broker.py``) covers what the real one
will not do on cue: drop the connection with commands pending, send a fatal ERR
mid-session, never reply, or send garbage.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace

import pytest
from fake_broker import Peer, fake_broker
from helpers import TIMEOUT, wait_until

from pybroker.broker import Broker
from pybroker.client import (
    BrokerError,
    Client,
    CommandTimeoutError,
    ConnectionLostError,
    Message,
    OutcomeUnknownError,
    Subscription,
)
from pybroker.config import BrokerConfig
from pybroker.protocol import (
    Ack,
    Deliver,
    Err,
    Hello,
    Ok,
    Publish,
    Subscribe,
    encode_frame,
)
from pybroker.server import Server
from pybroker.storage import WriteAheadLog

Connect = Callable[[], Awaitable[Client]]


@pytest.fixture
async def broker(config: BrokerConfig, log: WriteAheadLog) -> AsyncIterator[tuple[Server, Broker]]:
    broker = Broker(replace(config, max_queues=2), log)
    server = Server(config, broker)
    await server.start()
    yield server, broker
    async with asyncio.timeout(TIMEOUT):
        await server.close()


@pytest.fixture
async def connect(broker: tuple[Server, Broker]) -> AsyncIterator[Connect]:
    server, _ = broker
    clients: list[Client] = []

    async def _connect() -> Client:
        client = await Client.connect("127.0.0.1", server.port, command_timeout=TIMEOUT)
        clients.append(client)
        return client

    yield _connect
    async with asyncio.timeout(TIMEOUT):
        for client in clients:
            await client.close()


def queued(broker: tuple[Server, Broker], name: str) -> int:
    queue = broker[1].dispatcher.queue(name)
    return 0 if queue is None else queue.ready_count


def in_flight(broker: tuple[Server, Broker], name: str) -> int:
    queue = broker[1].dispatcher.queue(name)
    return 0 if queue is None else queue.in_flight_count


async def receive(subscription: Subscription, count: int) -> list[Message]:
    messages = []
    async with asyncio.timeout(TIMEOUT):
        async for message in subscription:
            messages.append(message)
            if len(messages) == count:
                break
    return messages


# --- Against the real broker ----------------------------------------------------


async def test_publish_returns_the_id_the_broker_assigned(
    connect: Connect, broker: tuple[Server, Broker]
) -> None:
    client = await connect()
    message_id = await client.publish("emails", {"to": "asha"})
    queue = broker[1].dispatcher.queue("emails")
    assert queue is not None
    message = queue.take()
    assert message is not None
    assert (message.id, message.body) == (message_id, {"to": "asha"})


async def test_concurrent_publishes_each_get_their_own_reply(
    connect: Connect, broker: tuple[Server, Broker]
) -> None:
    client = await connect()
    ids = await asyncio.gather(*(client.publish("q", n) for n in range(50)))
    assert len(set(ids)) == 50
    queue = broker[1].dispatcher.queue("q")
    assert queue is not None
    # Each caller's id is the one for its own body: replies matched by rid.
    by_id = {}
    while (message := queue.take()) is not None:
        by_id[message.id] = message.body
    assert [by_id[i] for i in ids] == list(range(50))


async def test_queue_limit_is_an_error_and_the_connection_carries_on(connect: Connect) -> None:
    client = await connect()
    await client.publish("a", 1)
    await client.publish("b", 2)
    with pytest.raises(BrokerError) as caught:
        await client.publish("c", 3)
    assert (caught.value.code, caught.value.fatal) == ("QUEUE_LIMIT", False)
    assert await client.publish("a", 4)


async def test_bad_field_is_an_error_and_the_connection_carries_on(connect: Connect) -> None:
    client = await connect()
    with pytest.raises(BrokerError) as caught:
        await client.publish("bad/name", 1)
    assert (caught.value.code, caught.value.fatal) == ("BAD_FIELD", False)
    assert await client.publish("good", 1)


async def test_too_large_or_unencodable_bodies_are_refused_before_sending(
    connect: Connect, broker: tuple[Server, Broker]
) -> None:
    client = await connect()
    with pytest.raises(ValueError, match="exceeds the limit"):
        await client.publish("q", "x" * (1024 * 1024))
    with pytest.raises(ValueError):
        await client.publish("q", float("nan"))
    with pytest.raises(TypeError):
        await client.publish("q", {1, 2})  # type: ignore[arg-type]
    assert queued(broker, "q") == 0
    assert await client.publish("q", "fits")


async def test_commands_after_close_are_refused_as_not_sent(connect: Connect) -> None:
    client = await connect()
    await client.close()
    assert client.closed
    with pytest.raises(ConnectionLostError) as caught:
        await client.publish("q", 1)
    # Exactly this class: not sent, so a retry elsewhere cannot duplicate it.
    assert type(caught.value) is ConnectionLostError
    await client.close()  # a second close is harmless


async def test_connecting_to_nothing_raises_os_error() -> None:
    server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    server.close()
    await server.wait_closed()
    with pytest.raises(OSError):
        await Client.connect("127.0.0.1", port)


# --- Consuming, against the real broker -----------------------------------------


async def test_subscribe_receive_and_ack(connect: Connect, broker: tuple[Server, Broker]) -> None:
    producer, consumer = await connect(), await connect()
    ids = [await producer.publish("q", n) for n in range(3)]
    subscription = await consumer.subscribe("q", prefetch=10)
    messages = await receive(subscription, 3)
    assert [(m.id, m.body, m.attempt) for m in messages] == [(i, n, 1) for n, i in enumerate(ids)]
    for message in messages:
        assert await message.ack() is True
    assert (queued(broker, "q"), in_flight(broker, "q")) == (0, 0)


async def test_replies_are_matched_while_deliveries_arrive_in_between(connect: Connect) -> None:
    client = await connect()
    subscription = await client.subscribe("q", prefetch=100)
    # Every PUBLISH triggers a DELIVER on the same connection, interleaved with
    # the OKs for the other publishes.
    ids = await asyncio.gather(*(client.publish("q", n) for n in range(50)))
    messages = await receive(subscription, 50)
    assert {m.id: m.body for m in messages} == {i: n for n, i in enumerate(ids)}


async def test_nack_with_requeue_redelivers_and_without_dead_letters(
    connect: Connect, broker: tuple[Server, Broker]
) -> None:
    client = await connect()
    await client.publish("q", "x")
    subscription = await client.subscribe("q", prefetch=1)
    (first,) = await receive(subscription, 1)
    assert await first.nack(requeue=True) is True
    (again,) = await receive(subscription, 1)
    assert (again.id, again.attempt) == (first.id, 2)
    assert await again.nack(requeue=False) is True
    assert (queued(broker, "q"), in_flight(broker, "q")) == (0, 0)
    (dead,) = await receive(await client.subscribe("q.dlq"), 1)
    assert (dead.id, dead.body, dead.attempt) == (first.id, "x", 1)
    assert await dead.ack() is True


async def test_a_late_ack_returns_false_and_the_message_is_retried(
    config: BrokerConfig, log: WriteAheadLog
) -> None:
    config = replace(config, ack_timeout_seconds=0.1, max_delivery_attempts=1)
    server = Server(config, Broker(config, log))
    await server.start()
    async with await Client.connect("127.0.0.1", server.port) as client:
        await client.publish("q", "slow work")
        (message,) = await receive(await client.subscribe("q"), 1)
        # One attempt allowed, so the timeout sends it to the dead-letter queue.
        (dead,) = await receive(await client.subscribe("q.dlq"), 1)
        assert dead.id == message.id
        assert await dead.ack() is True
        assert await message.ack() is False  # too late, and the connection still works
        await client.publish("q", "next")
    await server.close()


async def test_settling_a_message_twice_is_refused_locally(connect: Connect) -> None:
    client = await connect()
    await client.publish("q", "x")
    (message,) = await receive(await client.subscribe("q"), 1)
    assert await message.ack()
    with pytest.raises(RuntimeError, match="already"):
        await message.ack()
    with pytest.raises(RuntimeError, match="already"):
        await message.nack()


async def test_subscribing_again_changes_the_prefetch(connect: Connect) -> None:
    producer, consumer = await connect(), await connect()
    first = await consumer.subscribe("q", prefetch=1)
    for n in range(3):
        await producer.publish("q", n)
    await wait_until(lambda: first.buffered == 1)
    second = await consumer.subscribe("q", prefetch=3)
    assert second is first and first.prefetch == 3
    await wait_until(lambda: first.buffered == 3)


async def test_a_refused_subscribe_raises_and_registers_nothing(connect: Connect) -> None:
    client = await connect()
    await client.publish("a", 1)
    await client.publish("b", 1)
    with pytest.raises(BrokerError) as caught:
        await client.subscribe("c")
    assert caught.value.code == "QUEUE_LIMIT"
    assert (await client.subscribe("a")).queue == "a"  # the connection carries on


async def test_messages_held_at_close_go_to_another_consumer(
    connect: Connect, broker: tuple[Server, Broker]
) -> None:
    producer, leaving, staying = await connect(), await connect(), await connect()
    held = await leaving.subscribe("q", prefetch=5)
    for n in range(3):
        await producer.publish("q", n)
    (in_hand,) = await receive(held, 1)  # one in the app's hands, two buffered
    await wait_until(lambda: held.buffered == 2)

    await leaving.close()
    # The subscription stops normally; buffered messages are not handed out.
    assert [m async for m in held] == []
    with pytest.raises(ConnectionLostError):
        await in_hand.ack()

    messages = await receive(await staying.subscribe("q", prefetch=5), 3)
    assert [(m.body, m.attempt) for m in messages] == [(0, 2), (1, 2), (2, 2)]


async def test_a_consumer_that_dies_has_its_messages_redelivered(connect: Connect) -> None:
    producer, dying, staying = await connect(), await connect(), await connect()
    subscription = await dying.subscribe("q", prefetch=5)
    await producer.publish("q", "work")
    (message,) = await receive(subscription, 1)
    dying._writer.transport.abort()  # as if the process were killed: no clean close

    (again,) = await receive(await staying.subscribe("q"), 1)
    assert (again.id, again.attempt) == (message.id, 2)
    assert await again.ack()


async def test_a_slow_application_does_not_block_the_connection(
    connect: Connect, broker: tuple[Server, Broker]
) -> None:
    producer, slow, fast = await connect(), await connect(), await connect()
    slow_subscription = await slow.subscribe("q", prefetch=2)  # never read from
    for n in range(10):
        await producer.publish("q", n)
    await wait_until(lambda: slow_subscription.buffered == 2)

    # The broker holds the rest back for other consumers: prefetch bounds the buffer.
    messages = await receive(await fast.subscribe("q", prefetch=10), 8)
    assert sorted(m.body for m in messages) == list(range(2, 10))  # type: ignore[type-var]
    assert slow_subscription.buffered == 2
    # The reader never waits for the application, so commands still get replies.
    assert await slow.publish("other", "x")
    assert in_flight(broker, "q") == 10


# --- Against a scripted fake broker ---------------------------------------------


async def test_dropped_connection_fails_every_pending_command_as_unknown() -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        for _ in range(3):
            assert isinstance(await peer.receive(), Publish)
        peer.close()  # three commands received, none answered

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        results = await asyncio.gather(
            *(client.publish("q", n) for n in range(3)), return_exceptions=True
        )
        assert all(isinstance(r, OutcomeUnknownError) for r in results)
        assert client.closed
        with pytest.raises(ConnectionLostError) as caught:
            await client.publish("q", 4)
        assert type(caught.value) is ConnectionLostError
        await client.close()


async def test_unsupported_version_fails_connect() -> None:
    async def script(peer: Peer) -> None:
        command = await peer.receive()
        assert isinstance(command, Hello)
        await peer.send(Err(command.rid, "UNSUPPORTED_VERSION", "no", fatal=True))
        assert await peer.receive() is None  # the client closed its end

    async with fake_broker(script) as port:
        with pytest.raises(BrokerError) as caught:
            await Client.connect("127.0.0.1", port)
        assert (caught.value.code, caught.value.fatal) == ("UNSUPPORTED_VERSION", True)


async def test_no_reply_to_hello_times_out_connect() -> None:
    async def script(peer: Peer) -> None:
        assert isinstance(await peer.receive(), Hello)
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        with pytest.raises(CommandTimeoutError):
            await Client.connect("127.0.0.1", port, command_timeout=0.1)


async def test_fatal_error_mid_session_ends_the_client() -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        first, second = await peer.receive(), await peer.receive()
        assert isinstance(first, Publish) and isinstance(second, Publish)
        await peer.send(Err(first.rid, "FRAME_TOO_LARGE", "too big", fatal=True))

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        first, second = await asyncio.gather(
            client.publish("q", 1), client.publish("q", 2), return_exceptions=True
        )
        assert isinstance(first, BrokerError) and first.fatal
        assert isinstance(second, OutcomeUnknownError)
        assert client.closed
        await client.close()


async def test_a_command_with_no_reply_times_out_and_closes_the_connection() -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        assert isinstance(await peer.receive(), Publish)
        # Never answer. The client must give up and close its end.
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=0.2)
        with pytest.raises(CommandTimeoutError):
            await client.publish("q", 1)
        assert client.closed
        with pytest.raises(ConnectionLostError):
            await client.publish("q", 2)
        await client.close()


async def test_error_without_rid_answers_the_oldest_waiting_command() -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        first, second = await peer.receive(), await peer.receive()
        assert isinstance(first, Publish) and isinstance(second, Publish)
        await peer.send(Err(None, "BAD_JSON", "unreadable", fatal=False))
        await peer.send(Ok(rid=second.rid, id="m2"))
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        first, second = await asyncio.gather(
            client.publish("q", 1), client.publish("q", 2), return_exceptions=True
        )
        assert isinstance(first, BrokerError) and first.code == "BAD_JSON"
        assert second == "m2"
        await client.close()


async def test_garbage_from_the_broker_ends_the_connection() -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        assert isinstance(await peer.receive(), Publish)
        await peer.send_raw(encode_frame(b"not json"))
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        with pytest.raises(OutcomeUnknownError, match="broke the protocol"):
            await client.publish("q", 1)
        assert client.closed
        await client.close()


async def test_a_cancelled_command_does_not_confuse_the_next_reply() -> None:
    first_received = asyncio.Event()

    async def script(peer: Peer) -> None:
        await peer.hello()
        first = await peer.receive()
        assert isinstance(first, Publish)
        first_received.set()
        second = await peer.receive()  # sent after the first was cancelled
        assert isinstance(second, Publish)
        await peer.send(Ok(rid=first.rid, id="late"))
        await peer.send(Ok(rid=second.rid, id="m2"))
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        task = asyncio.create_task(client.publish("q", 1))
        await first_received.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await client.publish("q", 2) == "m2"
        assert not client.closed
        await client.close()


async def test_a_reply_nobody_waits_for_is_logged_and_ignored(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        await peer.send(Ok(rid=999))
        command = await peer.receive()
        assert isinstance(command, Publish)
        await peer.send(Ok(rid=command.rid, id="m1"))
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        with caplog.at_level(logging.WARNING, logger="pybroker.client"):
            assert await client.publish("q", 1) == "m1"
        assert "rid 999" in caplog.text
        await client.close()


async def test_close_waits_for_commands_already_sent() -> None:
    release = asyncio.Event()

    async def script(peer: Peer) -> None:
        await peer.hello()
        command = await peer.receive()
        assert isinstance(command, Publish)
        await release.wait()
        await peer.send(Ok(rid=command.rid, id="m1"))
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        publishing = asyncio.create_task(client.publish("q", 1))
        await asyncio.sleep(0.05)  # let the PUBLISH reach the broker
        closing = asyncio.create_task(client.close())
        await asyncio.sleep(0.05)
        assert not closing.done()  # still waiting for the reply
        with pytest.raises(ConnectionLostError):
            await client.publish("q", 2)  # but no new commands
        release.set()
        assert await publishing == "m1"
        await closing
        assert client.closed


async def test_ack_of_a_message_the_broker_no_longer_holds_returns_false(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        subscribe = await peer.receive()
        assert isinstance(subscribe, Subscribe)
        await peer.send(Ok(rid=subscribe.rid))
        await peer.send(Deliver(queue="q", id="m1", body="x", attempt=1))
        ack = await peer.receive()
        assert isinstance(ack, Ack)
        await peer.send(Err(ack.rid, "UNKNOWN_MESSAGE", "not in flight", fatal=False))
        publish = await peer.receive()
        assert isinstance(publish, Publish)
        await peer.send(Ok(rid=publish.rid, id="m2"))
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        (message,) = await receive(await client.subscribe("q"), 1)
        with caplog.at_level(logging.WARNING, logger="pybroker.client"):
            assert await message.ack() is False  # it will be delivered again (ADR 0006)
        assert "m1" in caplog.text
        assert await client.publish("q", 2) == "m2"  # the connection carries on
        await client.close()


async def test_a_lost_connection_ends_subscriptions_with_an_error() -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        subscribe = await peer.receive()
        assert isinstance(subscribe, Subscribe)
        await peer.send(Ok(rid=subscribe.rid))
        await peer.send(Deliver(queue="q", id="m1", body="x", attempt=1))
        peer.close()

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        subscription = await client.subscribe("q")
        await wait_until(lambda: client.closed)
        # The buffered message is dropped: it can no longer be acked.
        with pytest.raises(ConnectionLostError):
            await receive(subscription, 1)
        await client.close()


async def test_a_deliver_for_a_queue_never_subscribed_ends_the_connection() -> None:
    async def script(peer: Peer) -> None:
        await peer.hello()
        await peer.send(Deliver(queue="other", id="m1", body="x", attempt=1))
        assert await peer.receive() is None

    async with fake_broker(script) as port:
        client = await Client.connect("127.0.0.1", port, command_timeout=TIMEOUT)
        await wait_until(lambda: client.closed)
        with pytest.raises(ConnectionLostError, match="broke the protocol"):
            await client.publish("q", 1)
        await client.close()
