"""TLS, tokens, and limits on clients that have not been let in (ADR 0016)."""

from __future__ import annotations

import asyncio
import logging
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from pathlib import Path

import pytest
from helpers import TIMEOUT
from helpers import Client as RawClient

from pybroker.broker import Broker
from pybroker.cli import main, show_stats
from pybroker.client import BrokerError, Client, ConnectionLostError
from pybroker.config import BrokerConfig
from pybroker.protocol import Err, Hello, Ok
from pybroker.security import client_tls, read_token, token_matches
from pybroker.server import Server
from pybroker.storage import WriteAheadLog

CERTS = Path(__file__).parent.parent / "certs"
CERT, KEY = CERTS / "test-only-cert.pem", CERTS / "test-only-key.pem"
TOKEN = "correct-horse-battery-staple"

Start = Callable[[BrokerConfig], Awaitable[int]]


@pytest.fixture
async def start(log: WriteAheadLog) -> AsyncIterator[Start]:
    """Start a broker with the config given and return its port."""
    servers: list[Server] = []

    async def _start(config: BrokerConfig) -> int:
        server = Server(config, Broker(config, log))
        await server.start()
        servers.append(server)
        return server.port

    yield _start
    async with asyncio.timeout(TIMEOUT):
        for server in servers:
            await server.close()


async def raw(port: int) -> RawClient:
    return RawClient(*await asyncio.open_connection("127.0.0.1", port))


# --- tokens ---------------------------------------------------------------------------


async def test_only_the_right_token_gets_in(
    config: BrokerConfig, start: Start, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    port = await start(replace(config, auth_token=TOKEN))
    for token in (None, "", TOKEN[:-1], TOKEN + "x", "\u00e9"):
        with pytest.raises(BrokerError) as caught:
            await Client.connect("127.0.0.1", port, token=token)
        assert (caught.value.code, caught.value.fatal) == ("AUTH_FAILED", True)
    async with await Client.connect("127.0.0.1", port, token=TOKEN) as client:
        assert await client.publish("q", 1)
    assert "no valid token" in caplog.text
    assert TOKEN[:-1] not in caplog.text
    assert TOKEN not in repr(Hello(rid=1, token=TOKEN)) + repr(replace(config, auth_token=TOKEN))


async def test_a_token_nobody_asked_for_is_ignored(config: BrokerConfig, start: Start) -> None:
    async with await Client.connect("127.0.0.1", await start(config), token=TOKEN):
        pass


async def test_a_second_hello_with_a_bad_token_ends_the_connection(
    config: BrokerConfig, start: Start
) -> None:
    client = await raw(await start(replace(config, auth_token=TOKEN)))
    await client.send(Hello(rid=1, token=TOKEN))
    assert await client.receive() == Ok(rid=1, version=1)
    await client.send(Hello(rid=2))
    reply = await client.receive()
    assert isinstance(reply, Err) and (reply.code, reply.fatal) == ("AUTH_FAILED", True)
    assert await client.receive() is None
    client.writer.close()


def test_the_token_file_must_hold_a_long_enough_token(tmp_path: Path) -> None:
    path = tmp_path / "token"
    path.write_text(f"  {TOKEN}\n")
    assert read_token(path) == TOKEN
    path.write_text("short")
    with pytest.raises(ValueError, match="16 to 1024"):
        read_token(path)


def test_comparing_tokens() -> None:
    assert token_matches(TOKEN, TOKEN)
    assert not token_matches(TOKEN, None)


# --- clients that have not been let in ------------------------------------------------


async def test_bad_frames_do_not_extend_the_time_for_hello(
    config: BrokerConfig, start: Start
) -> None:
    client = await raw(await start(replace(config, hello_timeout_seconds=0.5)))
    codes = []
    async with asyncio.timeout(TIMEOUT):
        while True:
            await client.send_raw(b"\x00\x00\x00\x01x")  # a whole frame, but not JSON
            reply = await client.receive()
            assert isinstance(reply, Err)
            codes.append(reply.code)
            if reply.fatal:
                break
            await asyncio.sleep(0.1)
    assert codes[0] == "BAD_JSON" and codes[-1] == "HELLO_TIMEOUT"
    client.writer.close()


async def test_the_timeout_ends_once_hello_is_said(config: BrokerConfig, start: Start) -> None:
    client = await raw(await start(replace(config, hello_timeout_seconds=0.2)))
    await client.hello()
    await asyncio.sleep(0.5)
    await client.hello()
    client.writer.close()


async def test_a_stranger_cannot_make_the_broker_read_a_big_frame(
    config: BrokerConfig, start: Start
) -> None:
    client = await raw(await start(config))
    await client.send_raw((100_000).to_bytes(4, "big"))
    reply = await client.receive()
    assert isinstance(reply, Err) and reply.code == "FRAME_TOO_LARGE"
    client.writer.close()


async def test_too_many_connections_are_refused_until_one_leaves(
    config: BrokerConfig, start: Start
) -> None:
    port = await start(replace(config, max_connections=2))
    first = await Client.connect("127.0.0.1", port)
    second = await Client.connect("127.0.0.1", port)
    with pytest.raises((BrokerError, ConnectionLostError), match="TOO_MANY_CONNECTIONS"):
        await Client.connect("127.0.0.1", port)
    await first.close()
    async with asyncio.timeout(TIMEOUT):
        while True:
            try:
                await (await Client.connect("127.0.0.1", port)).close()
                break
            except BrokerError:
                await asyncio.sleep(0.05)
    assert await second.publish("q", 1)
    await second.close()


# --- TLS ------------------------------------------------------------------------------


@pytest.fixture
def tls_config(config: BrokerConfig) -> BrokerConfig:
    return replace(config, tls_certificate=CERT, tls_key=KEY, auth_token=TOKEN)


async def test_a_round_trip_over_tls(tls_config: BrokerConfig, start: Start) -> None:
    port = await start(tls_config)
    tls = client_tls(CERT)
    async with await Client.connect("localhost", port, token=TOKEN, tls=tls) as client:
        body = "x" * 500_000  # many TLS records, in both directions
        await client.publish("q", body)
        async with asyncio.timeout(TIMEOUT):
            message = await anext(await client.subscribe("q"))
        assert message.body == body
        assert await message.ack()
    with pytest.raises(BrokerError, match="AUTH_FAILED"):  # the ERR arrives over TLS too
        await Client.connect("localhost", port, tls=tls)


async def test_an_untrusted_certificate_is_refused(tls_config: BrokerConfig, start: Start) -> None:
    port = await start(tls_config)
    with pytest.raises(ssl.SSLCertVerificationError):
        await Client.connect("localhost", port, token=TOKEN, tls=client_tls())


async def test_plain_clients_cannot_talk_to_a_tls_port(
    tls_config: BrokerConfig, start: Start
) -> None:
    port = await start(replace(tls_config, hello_timeout_seconds=1))
    with pytest.raises(ConnectionLostError):
        await Client.connect("127.0.0.1", port, token=TOKEN)


async def test_stats_over_tls(
    tls_config: BrokerConfig, start: Start, capsys: pytest.CaptureFixture[str]
) -> None:
    port = await start(tls_config)
    assert await show_stats("localhost", port, token=TOKEN, tls=client_tls(CERT)) == 0
    assert await show_stats("localhost", port, tls=client_tls(CERT)) == 1
    assert "AUTH_FAILED" in capsys.readouterr().err


@pytest.mark.parametrize(
    "arguments",
    [
        ("--auth-token-file", "does-not-exist"),
        ("--tls-key", str(KEY)),
        ("--tls-cert", str(CERT)),  # it holds no key
        ("--tls-cert", "does-not-exist"),
    ],
)
def test_bad_security_settings_stop_the_start(
    arguments: tuple[str, ...], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as caught:
        main(["serve", *arguments])
    assert caught.value.code == 2
    assert "security settings" in capsys.readouterr().err


async def test_a_warning_for_a_token_without_tls_on_a_network(
    config: BrokerConfig,
    start: Start,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await start(replace(config, auth_token=TOKEN))
    assert "unencrypted" not in caplog.text
    # Not really listening on the network: that would bring up a firewall prompt.
    monkeypatch.setattr("pybroker.server.is_loopback", lambda host: False)
    await start(replace(config, auth_token=TOKEN))
    assert "unencrypted" in caplog.text
