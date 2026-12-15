"""Security: who may connect, and keeping the traffic private (ADR 0016).

Responsibility:
    - Read the shared token from a file, and compare tokens safely.
    - Build the TLS settings for the broker and for a client.

Holds no state, so a crash loses nothing here. Never logs a token, and the token
never appears on a command line, where every user of the machine could see it.
"""

from __future__ import annotations

import hmac
import ssl
from pathlib import Path

from pybroker.protocol import MAX_TOKEN_LENGTH

MIN_TOKEN_LENGTH = 16
_LOOPBACK = ("127.0.0.1", "::1", "localhost")


def read_token(path: Path) -> str:
    """The token in ``path``, without surrounding white space. Raises ValueError or OSError."""
    token = path.read_text(encoding="utf-8").strip()
    if not MIN_TOKEN_LENGTH <= len(token) <= MAX_TOKEN_LENGTH:
        # A short token could be guessed: nothing limits how often a client tries.
        raise ValueError(
            f"the token in {path} must have {MIN_TOKEN_LENGTH} to {MAX_TOKEN_LENGTH} characters"
        )
    return token


def token_matches(expected: str, given: str | None) -> bool:
    """Compare in constant time, so the answer's timing does not reveal a correct start."""
    return given is not None and hmac.compare_digest(expected.encode(), given.encode())


def server_tls(certificate: Path, key: Path | None) -> ssl.SSLContext:
    """TLS for the broker. ``key`` may be None if the certificate file holds it too."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certificate, key)
    return context


def client_tls(authority: Path | None = None) -> ssl.SSLContext:
    """TLS for a client, which checks the broker's certificate and host name.

    ``authority`` is the certificate to trust, for a broker with a private or
    self-signed one. Without it, the system's trusted authorities are used.
    """
    context = ssl.create_default_context(cafile=authority)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


def is_loopback(host: str) -> bool:
    return host in _LOOPBACK
