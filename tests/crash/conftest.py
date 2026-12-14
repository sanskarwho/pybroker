"""Fixtures for crash tests. The subprocess harness is in ``broker_process.py``."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from broker_process import BrokerProcess, StartBroker


@pytest.fixture
def start_broker(tmp_path: Path) -> Iterator[StartBroker]:
    """Start a broker on this test's data directory; every call reuses it, like a restart."""
    processes: list[BrokerProcess] = []

    def _start(*args: str, failpoint: str | None = None) -> BrokerProcess:
        broker = BrokerProcess(tmp_path / "data", failpoint, args)
        processes.append(broker)
        return broker

    yield _start
    for broker in processes:
        if broker.process.poll() is None:
            broker.kill()
