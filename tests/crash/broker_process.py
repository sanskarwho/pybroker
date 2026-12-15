"""Run the broker as a real subprocess that tests can kill.

Two ways to kill it, both reproducible on Windows and POSIX:

- Between commands, when the test itself knows the exact step ("the OK has
  arrived"): ``BrokerProcess.kill()``, which is SIGKILL on POSIX and
  TerminateProcess on Windows. Nothing in the broker runs after it.
- Inside a command: a failpoint (``pybroker._failpoints``) armed through an
  environment variable. The broker exits with ``_failpoints.EXIT_CODE`` at that
  step, and the test checks the exit code.

Either way the operating system survives, so data handed to it is kept. Only
the ``wal.powerloss`` failpoint simulates losing what was not fsynced.
"""

from __future__ import annotations

import asyncio
import os
import re
import subprocess
import sys
import threading
from collections.abc import Callable
from pathlib import Path

from pybroker._failpoints import ENVIRONMENT_VARIABLE, EXIT_CODE
from pybroker.client import Client, Message
from pybroker.protocol import JsonValue

START_TIMEOUT = 20.0
TIMEOUT = 10.0
MARKER = "marker"
_LISTENING = re.compile(r"listening on \S+:(\d+)")


class BrokerProcess:
    def __init__(self, data_dir: Path, failpoint: str | None, args: tuple[str, ...]) -> None:
        env = dict(os.environ)
        env.pop(ENVIRONMENT_VARIABLE, None)
        if failpoint is not None:
            env[ENVIRONMENT_VARIABLE] = failpoint
        command = [sys.executable, "-m", "pybroker", "serve", "--port", "0"]
        self.process = subprocess.Popen(
            [*command, "--data-dir", str(data_dir), *args],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=env,
            text=True,
        )
        self.data_dir = data_dir
        self.lines: list[str] = []
        self._port: int | None = None
        self._ready = threading.Event()
        # Keep reading stderr so the pipe never fills and blocks the broker.
        threading.Thread(target=self._read_stderr, daemon=True).start()

    def _read_stderr(self) -> None:
        assert self.process.stderr is not None
        for line in self.process.stderr:
            self.lines.append(line)
            match = _LISTENING.search(line)
            if match and self._port is None:
                self._port = int(match.group(1))
                self._ready.set()
        self._ready.set()  # ended without listening: let port() fail at once

    @property
    def output(self) -> str:
        return "".join(self.lines)

    def port(self) -> int:
        """Wait until the broker listens and return its port."""
        self._ready.wait(START_TIMEOUT)
        if self._port is None:
            raise AssertionError(f"the broker did not start:\n{self.output}")
        return self._port

    def kill(self) -> None:
        self.process.kill()
        self.process.wait(START_TIMEOUT)

    def exit_code(self) -> int:
        """Wait for the broker to end by itself and return its exit code."""
        return self.process.wait(START_TIMEOUT)


StartBroker = Callable[..., BrokerProcess]


# --- talking to it -----------------------------------------------------------------


async def connect(broker: BrokerProcess) -> Client:
    port = await asyncio.to_thread(broker.port)
    return await Client.connect("127.0.0.1", port)


async def recovered(broker: BrokerProcess, queue: str = "q") -> list[Message]:
    """Everything waiting on ``queue`` after a restart, acked as it is read."""
    messages = []
    async with await connect(broker) as client:
        await client.publish(queue, MARKER)
        subscription = await client.subscribe(queue)
        async with asyncio.timeout(TIMEOUT):
            async for message in subscription:
                await message.ack()
                if message.body == MARKER:
                    break
                messages.append(message)
    return messages


def bodies(messages: list[Message]) -> list[JsonValue]:
    return [m.body for m in messages]


async def died_at_failpoint(broker: BrokerProcess) -> None:
    assert await asyncio.to_thread(broker.exit_code) == EXIT_CODE, broker.output
