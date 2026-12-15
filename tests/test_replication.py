"""Replication (ADR 0017): a primary and followers in one process, over real sockets."""

from __future__ import annotations

import asyncio
import functools
import json
import threading
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from pybroker import replication
from pybroker.cli import EXIT_OK, EXIT_REFUSED, follow, main, serve
from pybroker.client import BrokerError, Client, CommandTimeoutError
from pybroker.compaction import live_records
from pybroker.config import BrokerConfig
from pybroker.protocol import (
    Ok,
    ProtocolError,
    Replicate,
    encode_frame,
    encode_reply,
    read_frame,
)
from pybroker.replication import (
    Identity,
    ReplicationHub,
    ReplicationRefusedError,
    _chunks,
    _Follower,
    _records,
    become_primary,
    load_identity,
    save_identity,
)
from pybroker.security import client_tls
from pybroker.storage import (
    WAL_DIRECTORY,
    AckRecord,
    AddRecord,
    BindRecord,
    CorruptLogError,
    DeliveredRecord,
    LogState,
    WriteAheadLog,
    encode_record,
    recover,
)
from test_cli import Running

TIMEOUT = 15.0
CERTS = Path(__file__).parent / "certs"


async def until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(TIMEOUT):
        while not condition():
            await asyncio.sleep(0.01)


class Following:
    """A ``follow`` task."""

    def __init__(self, config: BrokerConfig, port: int, host: str = "127.0.0.1", **kw) -> None:  # type: ignore[no-untyped-def]
        self.stop = asyncio.Event()
        self.syncs = 0
        self.data_dir = config.data_dir
        self.task = asyncio.create_task(
            follow(config, host, port, stop=self.stop, on_sync=self._synced, **kw)
        )

    def _synced(self) -> None:
        self.syncs += 1

    async def synced(self, times: int = 1) -> None:
        await until(lambda: self.syncs >= times or self.task.done())
        assert not self.task.done(), self.task

    async def stopped(self) -> int:
        self.stop.set()
        async with asyncio.timeout(TIMEOUT):
            return await self.task


@pytest.fixture
async def started() -> AsyncIterator[list[Running | Following]]:
    """Whatever a test puts in here is stopped when the test ends."""
    running: list[Running | Following] = []
    yield running
    for item in running:
        if not item.task.done():
            await item.stopped()


@pytest.fixture
def primary(config: BrokerConfig) -> BrokerConfig:
    return replace(config, replicas=1)


@pytest.fixture
def copy(config: BrokerConfig, tmp_path: Path) -> BrokerConfig:
    return replace(config, data_dir=tmp_path / "copy")


async def published(port: int, *bodies: int) -> None:
    """Publish, trying again while the primary waits for its follower."""
    async with await Client.connect("127.0.0.1", port) as client:
        async with asyncio.timeout(TIMEOUT):
            for body in bodies:
                while True:
                    try:
                        await client.publish("q", body)
                        break
                    except BrokerError as exc:
                        assert exc.code == "NOT_ENOUGH_REPLICAS"
                        await asyncio.sleep(0.02)


def stored(config: BrokerConfig) -> list[object]:
    """What a broker started on this directory would recover. Only when it is stopped."""
    return [m.body for m in recover(config.data_dir / WAL_DIRECTORY).messages]


# --- both together --------------------------------------------------------------------


async def test_a_follower_gets_the_snapshot_and_then_the_log(
    config: BrokerConfig,
    primary: BrokerConfig,
    copy: BrokerConfig,
    started: list[Running | Following],
) -> None:
    alone = Running(config)  # a log from before replication was turned on
    await published(await alone.port(), 1, 2)
    await alone.stopped()

    broker = Running(primary)
    started.append(broker)
    port = await broker.port()
    follower = Following(copy, port)
    started.append(follower)
    await published(port, 3)
    async with await Client.connect("127.0.0.1", port) as client:
        await client.bind("bound", "x.*")
        assert await client.publish_topic("x.y", 4) == 1
        subscription = await client.subscribe("q")
        assert await (await anext(subscription)).ack()  # message 1
        assert (await client.stats())["replicas"] == 1
        await client.publish("q", 5)  # after the ack in the log, so the ack is there too
    await follower.stopped()
    await broker.stopped()

    recovery = recover(copy.data_dir / WAL_DIRECTORY)
    assert [m.body for m in recovery.messages] == [2, 3, 4, 5]
    assert recovery.bindings == (("bound", "x.*"),)
    assert recovery.messages[0].attempt == 1  # it was delivered, and that is copied too


async def test_without_a_follower_nothing_is_accepted_but_acks_are(
    config: BrokerConfig, primary: BrokerConfig, started: list[Running | Following]
) -> None:
    alone = Running(config)
    await published(await alone.port(), 1)
    await alone.stopped()
    broker = Running(primary)
    started.append(broker)
    async with await Client.connect("127.0.0.1", await broker.port()) as client:
        for refused in (
            client.publish("q", 2),
            client.publish_topic("x", 2),
            client.bind("q", "x"),
            client.unbind("q", "x"),
        ):
            with pytest.raises(BrokerError) as caught:
                await refused
            assert (caught.value.code, caught.value.fatal) == ("NOT_ENOUGH_REPLICAS", False)
        assert await (await anext(await client.subscribe("q"))).ack()
    await broker.stopped()
    assert stored(primary) == []


async def test_zero_replicas_do_not_hold_anything_back(
    primary: BrokerConfig, copy: BrokerConfig, started: list[Running | Following]
) -> None:
    broker = Running(replace(primary, replicas=0))
    started.append(broker)
    port = await broker.port()
    await published(port, 1)
    follower = Following(copy, port)
    started.append(follower)
    await follower.synced()
    await broker.stopped()
    await follower.stopped()
    assert stored(copy) == [1]


async def test_a_publish_waits_for_the_follower_s_disk(
    primary: BrokerConfig,
    copy: BrokerConfig,
    started: list[Running | Following],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = Running(primary)
    started.append(broker)
    port = await broker.port()
    follower = Following(copy, port)
    started.append(follower)
    await published(port, 1)

    held = asyncio.Event()
    original = replication.WriteAheadLog.wait

    async def slow_disk(log: replication.WriteAheadLog, seq: int) -> None:
        await original(log, seq)
        if log.directory == copy.data_dir / WAL_DIRECTORY:
            await held.wait()

    monkeypatch.setattr(replication.WriteAheadLog, "wait", slow_disk)
    async with await Client.connect("127.0.0.1", port) as client:
        publishing = asyncio.create_task(client.publish("q", 2))
        await asyncio.sleep(0.3)
        assert not publishing.done()  # it is on the primary's disk, and that is not enough
        held.set()
        await publishing


async def test_records_in_separate_frames_share_an_fsync(
    copy: BrokerConfig, started: list[Running | Following], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scripted primary sends 30 records in 30 frames. One fsync for each would hold a
    busy primary to the speed of the follower's disk."""
    fsyncs = 0
    acked = 0

    def slow_fsync(fd: int) -> None:
        nonlocal fsyncs
        fsyncs += 1
        time.sleep(0.02)

    async def primary(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal acked

        def send(body: bytes) -> None:
            writer.write(encode_frame(body))

        for rid in (0, 1):  # HELLO and REPLICATE
            await read_frame(reader)
            send(encode_reply(Ok(rid=rid)))
        send(b"H" + json.dumps({"cluster": "c", "term": 1}).encode())
        send(b"E" + (0).to_bytes(8, "big"))
        for n in range(1, 31):
            send(b"R" + n.to_bytes(8, "big") + encode_record(AddRecord(f"m{n}", "q", n)))
        while body := await read_frame(reader):
            assert acked <= int.from_bytes(body[1:], "big")
            acked = int.from_bytes(body[1:], "big")
        writer.close()

    monkeypatch.setattr(
        replication, "WriteAheadLog", functools.partial(WriteAheadLog, fsync=slow_fsync)
    )
    async with await asyncio.start_server(primary, "127.0.0.1", 0) as server:
        follower = Following(copy, server.sockets[0].getsockname()[1])
        started.append(follower)
        await until(lambda: acked == 30)
        assert fsyncs <= 8
        await follower.stopped()
    assert stored(copy) == list(range(1, 31))


async def test_stopping_while_the_log_is_being_closed_waits_for_it(
    primary: BrokerConfig,
    copy: BrokerConfig,
    started: list[Running | Following],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    logs: list[WriteAheadLog] = []
    closing = threading.Event()

    def slow_fsync(fd: int) -> None:
        if logs and logs[0]._closing:
            closing.set()
            time.sleep(0.3)

    def make_log(*args: Any, **options: Any) -> WriteAheadLog:
        logs.append(WriteAheadLog(*args, fsync=slow_fsync, **options))
        return logs[-1]

    monkeypatch.setattr(replication, "WriteAheadLog", make_log)
    broker = Running(replace(primary, replicas=0))
    started.append(broker)
    follower = Following(copy, await broker.port())
    started.append(follower)
    await follower.synced()
    await broker.stopped()  # so the follower closes its log by itself ...
    await until(closing.is_set)
    await follower.stopped()  # ... and is told to stop in the middle of that
    # The lock is free now, so another broker may use the directory.
    assert logs[0]._fd == -1, "the log file is still open"
    assert stored(copy) == []


async def test_a_publish_caught_by_a_lost_follower_waits_for_it_to_return(
    primary: BrokerConfig,
    copy: BrokerConfig,
    started: list[Running | Following],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = Running(primary)
    started.append(broker)
    port = await broker.port()
    follower = Following(copy, port)
    await published(port, 1)
    # The follower goes away between the check and the write.
    monkeypatch.setattr(ReplicationHub, "check_ready", lambda hub: None)
    await follower.stopped()
    async with await Client.connect("127.0.0.1", port, command_timeout=0.3) as client:
        with pytest.raises(CommandTimeoutError):  # never an OK it could not keep
            await client.publish("q", 2)
    async with await Client.connect("127.0.0.1", port) as client:
        publishing = asyncio.create_task(client.publish("q", 3))
        await asyncio.sleep(0.2)
        assert not publishing.done()
        started.append(Following(copy, port))
        await publishing


async def test_a_follower_comes_back_after_the_primary_restarts(
    primary: BrokerConfig, copy: BrokerConfig, started: list[Running | Following]
) -> None:
    broker = Running(primary)
    port = await broker.port()
    follower = Following(copy, port)
    started.append(follower)
    await published(port, 1)
    await broker.stopped()
    broker = Running(replace(primary, port=port))
    started.append(broker)
    await broker.port()
    await follower.synced(2)
    await published(port, 2)
    await follower.stopped()
    assert stored(copy) == [1, 2]


async def test_promotion_and_the_old_primary_as_a_follower(
    primary: BrokerConfig, copy: BrokerConfig, started: list[Running | Following]
) -> None:
    broker = Running(primary)
    port = await broker.port()
    follower = Following(copy, port)
    await published(port, 1)
    await follower.stopped()
    await broker.stopped()

    promoted = Running(replace(copy, replicas=1))
    started.append(promoted)
    port = await promoted.port()
    identity = load_identity(copy.data_dir)
    assert identity is not None and (identity.term, identity.primary) == (2, True)
    old = Following(primary, port)
    started.append(old)
    await published(port, 2)
    await old.stopped()
    assert stored(primary) == [1, 2]

    # The promoted broker may not be overwritten by a stale one: term 2 against term 1.
    await promoted.stopped()
    save_identity(primary.data_dir, Identity(identity.cluster, 1, primary=True))
    stale = Running(primary)
    started.append(stale)
    assert await Following(copy, await stale.port()).task == EXIT_REFUSED
    assert stored(copy) == [1, 2]


async def test_tls_and_a_token(
    primary: BrokerConfig, copy: BrokerConfig, started: list[Running | Following]
) -> None:
    token = "a-token-for-the-cluster"
    certificate = CERTS / "test-only-cert.pem"
    broker = Running(
        replace(
            primary,
            auth_token=token,
            tls_certificate=certificate,
            tls_key=CERTS / "test-only-key.pem",
        )
    )
    started.append(broker)
    port = await broker.port()
    tls = client_tls(certificate)
    assert await Following(copy, port, "localhost", tls=tls).task == EXIT_REFUSED
    follower = Following(replace(copy, auth_token=token), port, "localhost", tls=tls)
    started.append(follower)
    await follower.synced()


async def test_a_follower_whose_backlog_grows_too_big_starts_again(
    primary: BrokerConfig,
    copy: BrokerConfig,
    started: list[Running | Following],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = Running(replace(primary, replicas=0))
    started.append(broker)
    port = await broker.port()
    follower = Following(copy, port)
    started.append(follower)
    await follower.synced()
    monkeypatch.setattr(replication, "MAX_BACKLOG_BYTES", 10)
    await published(port, 1)  # one record is already more than that
    await follower.synced(2)
    await follower.stopped()
    assert stored(copy) == [1]


# --- refusing to destroy data ---------------------------------------------------------


async def test_an_unrelated_log_is_not_overwritten(
    primary: BrokerConfig, copy: BrokerConfig, started: list[Running | Following]
) -> None:
    other = Running(copy)
    await published(await other.port(), 7)
    await other.stopped()
    broker = Running(primary)
    started.append(broker)
    assert await Following(copy, await broker.port()).task == EXIT_REFUSED

    save_identity(copy.data_dir, Identity("another-cluster", 1, primary=False))
    assert await Following(copy, await broker.port()).task == EXIT_REFUSED
    assert stored(copy) == [7]


async def test_a_broker_without_replicas_refuses_followers(
    config: BrokerConfig, copy: BrokerConfig, started: list[Running | Following]
) -> None:
    broker = Running(config)
    started.append(broker)
    assert await Following(copy, await broker.port()).task == EXIT_REFUSED


async def test_a_follower_locks_its_directory(
    copy: BrokerConfig, started: list[Running | Following]
) -> None:
    follower = Following(copy, 1)  # nobody listens there, so it keeps trying
    started.append(follower)
    await asyncio.sleep(0.1)
    assert await serve(copy) == EXIT_REFUSED
    assert await follower.stopped() == EXIT_OK


def test_an_incomplete_copy_cannot_become_the_primary(tmp_path: Path) -> None:
    save_identity(tmp_path, Identity("c", 3, primary=False, synced=False))
    with pytest.raises(ReplicationRefusedError, match="no complete copy"):
        become_primary(tmp_path)
    save_identity(tmp_path, Identity("c", 3, primary=False, synced=True))
    assert become_primary(tmp_path) == Identity("c", 4, primary=True)
    assert become_primary(tmp_path) == Identity("c", 4, primary=True)  # no promotion


def test_a_damaged_identity_is_not_ignored(tmp_path: Path) -> None:
    (tmp_path / "replication.json").write_text(json.dumps({"cluster": "c"}))
    with pytest.raises(ReplicationRefusedError, match="damaged"):
        load_identity(tmp_path)


def test_the_primary_checks_who_wants_to_follow() -> None:
    hub = ReplicationHub(Identity("c", 2, primary=True), LogState(), 1)
    assert hub.accept(Replicate(rid=1)).rid == 1
    assert hub.accept(Replicate(rid=1, cluster="c", term=2)).rid == 1
    for command, code in (
        (Replicate(rid=1, cluster="d", term=1), "WRONG_CLUSTER"),
        (Replicate(rid=1, cluster="c", term=3), "STALE_PRIMARY"),
    ):
        with pytest.raises(ProtocolError) as caught:
            hub.accept(command)
        assert (caught.value.code, caught.value.fatal) == (code, True)


# --- the parts ------------------------------------------------------------------------


async def test_waiting_for_two_of_three() -> None:
    hub = ReplicationHub(Identity("c", 1, primary=True), LogState(), required=2)
    followers = [_Follower() for _ in range(3)]
    hub._followers.update(followers)
    waits = [asyncio.create_task(hub.wait(seq)) for seq in (5, 3)]
    await asyncio.sleep(0)

    async def done_after(index: int, seq: int) -> list[bool]:
        followers[index].acked = seq
        hub._release()
        await asyncio.sleep(0)
        return [wait.done() for wait in waits]

    assert await done_after(0, 9) == [False, False]
    assert await done_after(1, 4) == [False, True]
    assert await done_after(2, 5) == [True, True]


def test_the_snapshot_carries_the_whole_state(monkeypatch: pytest.MonkeyPatch) -> None:
    state = LogState()
    for n in range(50):
        state.apply(AddRecord(f"m{n}", "q", "x" * n), "t")
    state.apply(BindRecord("q", "#"), "t")
    state.apply(DeliveredRecord("m7"), "t")
    frozen = state.copy()
    state.apply(AckRecord("m7"), "t")  # must not change the copy

    monkeypatch.setattr(replication, "CHUNK_BYTES", 500)
    chunks = list(_chunks(frozen))
    assert len(chunks) > 3
    rebuilt = LogState()
    for chunk in chunks:
        for record in _records(chunk):
            rebuilt.apply(record, "t")
    assert list(live_records(rebuilt)) == list(live_records(frozen))
    assert "m7" in rebuilt.live and rebuilt.deliveries == {"m7": 1}


def test_a_damaged_stream_is_noticed() -> None:
    (chunk,) = _chunks(_one_message())
    damaged = chunk[:-2] + b"?" + chunk[-1:]
    with pytest.raises(CorruptLogError):
        _records(damaged)


def _one_message() -> LogState:
    state = LogState()
    state.apply(AddRecord("m", "q", "body"), "t")
    return state


@pytest.mark.parametrize(
    "arguments",
    [
        ("--follow", "no-port"),
        ("--follow", "host:1", "--replicas", "1"),
        ("--replicas", "-1"),
        ("--follow-tls-ca", str(CERTS / "test-only-cert.pem")),
    ],
)
def test_bad_options_are_refused(arguments: tuple[str, ...]) -> None:
    with pytest.raises(SystemExit) as caught:
        main(["serve", *arguments])
    assert caught.value.code == 2
