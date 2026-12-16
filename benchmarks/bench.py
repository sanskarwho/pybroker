"""Measure the broker and print the tables quoted in the README.

    python benchmarks/bench.py              # everything, several minutes
    python benchmarks/bench.py --quick      # one short run of each, to try it out

The broker runs as its own process, on a new data directory for every run, and is measured
from outside through the normal client. All clients share this one Python process, so above
some rate the clients are the limit and not the broker. Each number is the median of several
runs, with the lowest and highest next to it.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import platform
import re
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

from pybroker.client import Client

BODY = {"to": "asha", "text": "x" * 200}  # about 230 bytes of JSON
POLICIES = ("always", "batch", "never")


class BrokerProcess:
    def __init__(self, data_dir: Path, *arguments: str) -> None:
        self.started = time.perf_counter()
        self.ready_after = 0.0
        self.port = 0
        self.process = subprocess.Popen(
            [sys.executable, "-m", "pybroker", "serve", "--port", "0"]
            + ["--data-dir", str(data_dir), *arguments],
            stderr=subprocess.PIPE,
            text=True,
        )
        self._listening = threading.Event()
        threading.Thread(target=self._read_log, daemon=True).start()

    def _read_log(self) -> None:
        assert self.process.stderr is not None
        for line in self.process.stderr:  # to the end, or the pipe would fill up
            if match := re.search(r"listening on \S+:(\d+)", line):
                self.ready_after = time.perf_counter() - self.started
                self.port = int(match.group(1))
                self._listening.set()

    def wait(self) -> int:
        if not self._listening.wait(120):
            raise RuntimeError("the broker did not start")
        return self.port

    def stop(self) -> None:
        self.process.kill()
        self.process.wait()


@contextmanager
def broker(*arguments: str, follower: bool = False) -> Iterator[int]:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        processes = [BrokerProcess(Path(root, "a"), *arguments)]
        try:
            port = processes[0].wait()
            if follower:
                address = f"127.0.0.1:{port}"
                processes.append(BrokerProcess(Path(root, "b"), "--follow", address))
            yield port
        finally:
            for process in processes:
                process.stop()


async def connect(port: int, count: int) -> list[Client]:
    return [await Client.connect("127.0.0.1", port) for _ in range(count)]


async def publish_for(clients: list[Client], seconds: float) -> tuple[float, list[float]]:
    """Every client publishes one message after the other. Returns the rate and latencies."""
    latencies: list[float] = []
    start = time.perf_counter()

    async def produce(client: Client) -> None:
        while (before := time.perf_counter()) < start + seconds:
            await client.publish("bench", BODY)
            latencies.append(time.perf_counter() - before)

    await asyncio.gather(*(produce(client) for client in clients))
    return len(latencies) / (time.perf_counter() - start), latencies


async def publish_run(
    seconds: float, producers: int, *arguments: str, follower: bool = False
) -> tuple[float, float, float]:
    """Messages per second, and the median and 99th percentile latency in ms."""
    with broker(*arguments, "--max-queue-messages", "10000000", follower=follower) as port:
        clients = await connect(port, producers)
        while follower and not (await clients[0].stats())["replicas"]:
            await asyncio.sleep(0.05)
        await publish_for(clients, min(seconds, 0.5))  # warm up
        rate, latencies = await publish_for(clients, seconds)
        for client in clients:
            await client.close()
    cuts = statistics.quantiles(latencies, n=100)
    return rate, cuts[49] * 1000, cuts[98] * 1000


async def consume_run(messages: int, consumers: int, policy: str) -> float:
    """Messages per second delivered and acked, from a queue that is already full."""
    with broker("--fsync", policy) as port:
        clients = await connect(port, 50)
        share = messages // len(clients)

        async def fill(client: Client) -> None:
            for _ in range(share):
                await client.publish("bench", BODY)

        await asyncio.gather(*(fill(client) for client in clients))
        left = share * len(clients)
        done = asyncio.Event()

        async def consume(client: Client) -> None:
            nonlocal left
            async for message in await client.subscribe("bench", prefetch=100):
                await message.ack()
                left -= 1
                if left == 0:
                    done.set()

        start = time.perf_counter()
        tasks = [asyncio.create_task(consume(client)) for client in clients[:consumers]]
        finished = asyncio.create_task(done.wait())
        await asyncio.wait([finished, *tasks], return_when=asyncio.FIRST_COMPLETED)
        if not finished.done():  # a consumer ended early: fail, rather than wait for ever
            finished.cancel()
            for task in tasks:
                if task.done():
                    task.result()
            raise RuntimeError("a consumer stopped before the queue was empty")
        rate = share * len(clients) / (time.perf_counter() - start)
        for client in clients:
            await client.close()
        await asyncio.gather(*tasks)
    return rate


async def recovery_run(messages: int) -> float:
    """Seconds from starting the process until it listens, with ``messages`` in the log."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
        first = BrokerProcess(Path(root), "--fsync", "never")
        clients = await connect(await asyncio.to_thread(first.wait), 50)

        async def fill(client: Client) -> None:
            for _ in range(messages // len(clients)):
                await client.publish("bench", BODY)

        await asyncio.gather(*(fill(client) for client in clients))
        first.stop()
        for client in clients:
            await client.close()
        second = BrokerProcess(Path(root))
        try:
            await asyncio.to_thread(second.wait)
            return second.ready_after
        finally:
            second.stop()


def stay_awake() -> None:
    """Keep Windows from going to sleep in the middle of a run, until this process ends."""
    if sys.platform == "win32":
        import ctypes

        continuous, system_required = 0x80000000, 0x00000001
        ctypes.windll.kernel32.SetThreadExecutionState(continuous | system_required)


def fsync_milliseconds() -> float:
    """What one small write and fsync costs on this disk, without the broker."""
    times = []
    with tempfile.TemporaryFile() as file:
        for _ in range(200):
            before = time.perf_counter()
            file.write(b"x" * 300)
            file.flush()
            os.fsync(file.fileno())
            times.append(time.perf_counter() - before)
    return statistics.median(times) * 1000


async def repeat(runs: int, measure: Callable[[], Awaitable[float]]) -> str:
    return summary([await measure() for _ in range(runs)])


def summary(values: list[float]) -> str:
    digits = 0 if statistics.median(values) >= 20 else 2
    text = f"{statistics.median(values):,.{digits}f}"
    if len(values) > 1:
        text += f" ({min(values):,.{digits}f} to {max(values):,.{digits}f})"
    return text


def row(*cells: object) -> None:
    print("| " + " | ".join(str(cell) for cell in cells) + " |", flush=True)


def header(*cells: str) -> None:
    print()
    row(*cells)
    row(*("---" for _ in cells))


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--quick", action="store_true", help="one short run of each")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=4.0, help="length of a publish run")
    args = parser.parse_args()
    stay_awake()
    runs, seconds = (1, 0.5) if args.quick else (args.runs, args.seconds)
    messages = 2_000 if args.quick else 20_000

    print(f"{platform.platform()}, {platform.processor()}, {os.cpu_count()} logical CPUs")
    print(f"Python {platform.python_version()}, median of {runs} runs (lowest to highest)")
    print(f"One write and fsync on this disk, without the broker: {fsync_milliseconds():.2f} ms")

    async def publish_rows(label: str, *arguments: str, follower: bool = False) -> None:
        for producers in (1, 10, 100):
            results = [
                await publish_run(seconds, producers, *arguments, follower=follower)
                for _ in range(runs)
            ]
            rates, medians, worst = (list(column) for column in zip(*results, strict=True))
            row(
                label,
                producers,
                summary(rates),
                f"{statistics.median(medians):.2f}",
                f"{statistics.median(worst):.2f}",
            )

    header("Publish", "Producers", "Messages/s", "p50 ms", "p99 ms")
    for policy in POLICIES:
        await publish_rows(f"`{policy}`", "--fsync", policy)
    await publish_rows("`always`, 1 replica", "--replicas", "1", follower=True)

    header("Deliver and ack", "Consumers", "Messages/s")
    for policy in POLICIES:
        for consumers in (1, 10):
            rate = await repeat(
                runs,
                lambda c=consumers, p=policy: consume_run(messages, c, p),  # type: ignore[misc]
            )
            row(f"`{policy}`", consumers, rate)

    header("Messages in the log", "Seconds to start")
    for count in (0, messages, messages * 5):
        row(f"{count:,}", await repeat(runs, lambda n=count: recovery_run(n)))  # type: ignore[misc]


if __name__ == "__main__":
    asyncio.run(main())
