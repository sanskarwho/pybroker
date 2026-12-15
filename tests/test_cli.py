"""``pybroker serve``: start-up, recovery, refusal and stopping, in-process."""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable
from pathlib import Path

import pytest

from pybroker.cli import EXIT_LOG_FAILED, EXIT_OK, EXIT_REFUSED, main, serve
from pybroker.client import Client, OutcomeUnknownError
from pybroker.config import BrokerConfig
from pybroker.storage import (
    SEGMENT_HEADER,
    WAL_DIRECTORY,
    AddRecord,
    encode_record,
    open_log,
    segment_name,
)

TIMEOUT = 10.0


class Running:
    """A ``serve`` task and the port it listens on."""

    def __init__(self, config: BrokerConfig, fsync: Callable[[int], None] = os.fsync) -> None:
        self.stop = asyncio.Event()
        self._ready: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        self.task = asyncio.create_task(
            serve(config, stop=self.stop, on_ready=self._ready.set_result, fsync=fsync)
        )

    async def port(self) -> int:
        async with asyncio.timeout(TIMEOUT):
            return await self._ready

    async def stopped(self) -> int:
        self.stop.set()
        async with asyncio.timeout(TIMEOUT):
            return await self.task


def corrupt_log(data_dir: Path) -> None:
    directory = data_dir / WAL_DIRECTORY
    directory.mkdir(parents=True)
    record = encode_record(AddRecord("m", "q", 1))
    (directory / segment_name(1)).write_bytes(SEGMENT_HEADER + record + record)


async def test_a_message_survives_a_restart(config: BrokerConfig) -> None:
    broker = Running(config)
    async with await Client.connect("127.0.0.1", await broker.port()) as client:
        message_id = await client.publish("emails", {"to": "asha"})
    assert await broker.stopped() == EXIT_OK

    broker = Running(config)
    async with await Client.connect("127.0.0.1", await broker.port()) as client:
        subscription = await client.subscribe("emails")
        async with asyncio.timeout(TIMEOUT):
            message = await anext(subscription)
        assert (message.id, message.body) == (message_id, {"to": "asha"})
        assert await message.ack()
    assert await broker.stopped() == EXIT_OK


async def test_a_corrupt_log_refuses_to_start(config: BrokerConfig) -> None:
    corrupt_log(config.data_dir)
    async with asyncio.timeout(TIMEOUT):
        assert await serve(config) == EXIT_REFUSED


async def test_a_directory_in_use_refuses_to_start(config: BrokerConfig) -> None:
    log, _ = await open_log(config)
    try:
        async with asyncio.timeout(TIMEOUT):
            assert await serve(config) == EXIT_REFUSED
    finally:
        await log.close()


async def test_a_failed_log_stops_the_broker(config: BrokerConfig) -> None:
    failing = False

    def fsync(fd: int) -> None:
        if failing:
            raise OSError(28, "No space left on device")
        os.fsync(fd)

    broker = Running(config, fsync=fsync)
    client = await Client.connect("127.0.0.1", await broker.port())
    failing = True
    with pytest.raises(OutcomeUnknownError):  # no reply: the OK would be a lie
        await client.publish("q", 1)
    async with asyncio.timeout(TIMEOUT):
        assert await broker.task == EXIT_LOG_FAILED
    await client.close()


@pytest.mark.parametrize("flag", ["--max-attempts", "--max-queue-messages"])
def test_main_rejects_nonsense_settings(tmp_path: Path, flag: str) -> None:
    with pytest.raises(SystemExit) as info:
        main(["serve", "--data-dir", str(tmp_path), flag, "0"])
    assert info.value.code == 2


def test_main_serve_reports_refusal(tmp_path: Path) -> None:
    corrupt_log(tmp_path)
    assert main(["serve", "--port", "0", "--data-dir", str(tmp_path)]) == EXIT_REFUSED
