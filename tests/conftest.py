"""Shared test fixtures."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from pybroker.config import BrokerConfig
from pybroker.storage import WriteAheadLog, open_log


@pytest.fixture
def config(tmp_path: Path) -> BrokerConfig:
    """A config that is safe for tests: free port, private data directory."""
    return BrokerConfig(port=0, data_dir=tmp_path / "data", retry_base_seconds=0)


@pytest.fixture
async def log(config: BrokerConfig) -> AsyncIterator[WriteAheadLog]:
    """A real write-ahead log in the test's data directory, closed afterwards."""
    wal, _ = await open_log(config)
    yield wal
    await wal.close()
