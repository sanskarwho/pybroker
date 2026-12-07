"""Shared test fixtures."""

from __future__ import annotations

from pathlib import Path

import pytest

from pybroker.config import BrokerConfig


@pytest.fixture
def config(tmp_path: Path) -> BrokerConfig:
    """A config that is safe for tests: free port, private data directory."""
    return BrokerConfig(port=0, data_dir=tmp_path / "data")
