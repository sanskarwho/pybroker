"""Smoke tests: the skeleton is wired up correctly. Replaced by real tests as features land."""

from __future__ import annotations

import importlib

import pytest

import pybroker
from pybroker.cli import main
from pybroker.config import BrokerConfig

MODULES = [
    "backpressure",
    "broker",
    "cli",
    "client",
    "config",
    "dispatcher",
    "protocol",
    "retries",
    "queues",
    "router",
    "server",
    "storage",
]


@pytest.mark.parametrize("name", MODULES)
def test_module_imports(name: str) -> None:
    importlib.import_module(f"pybroker.{name}")


def test_version_is_set() -> None:
    assert pybroker.__version__


def test_default_config_is_the_safe_one() -> None:
    config = BrokerConfig()
    assert config.fsync == "always"
    assert config.max_delivery_attempts >= 1


def test_config_fixture_uses_private_directory(config: BrokerConfig) -> None:
    assert config.port == 0
    assert "data" in config.data_dir.parts


def test_cli_without_a_command_prints_help_and_succeeds(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 0
    assert "pybroker" in capsys.readouterr().out
