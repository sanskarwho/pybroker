# 0016. TLS from the standard library, and one shared token

- Status: Accepted
- Date: 2026-12-15

## Context

Anyone who could reach the port could read, publish and delete messages, and anyone on the network path
could read them. Broker and clients must be able to prove who they are and to encrypt, with the standard
library only.

## Decision

1. **TLS is the `ssl` module around the same protocol.** With `--tls-cert` the port speaks only TLS, 1.2 or
   newer. Clients pass an `ssl.SSLContext`, which checks the certificate and the host name.
2. **Authentication is one shared token in `HELLO`.** With `--auth-token-file` every client must send it, or it
   gets the fatal error `AUTH_FAILED`. Whoever has the token may do everything.
3. **Tokens come from a file**, never from the command line, where other users of the machine can see them.
   They have at least 16 characters, are compared in constant time, and are kept out of `repr` and logs.
4. **Clients that are not let in yet get little**: 10 seconds in total to say `HELLO`, and frames of at most
   16 KiB. All connections together are limited to `max_connections` (1000).
5. **Both are off by default**, and the default address is `127.0.0.1`. A token without TLS on any other
   address starts with a warning.

## Alternatives considered

- **Users with passwords and permissions per queue.** Real brokers need it. It means storing password
  hashes, a permission model and commands to manage both: a project of its own.
- **Client certificates.** Stronger, and TLS does the work. But issuing one to every client is a
  burden, and it can be added to the same `ssl` context later.
- **A challenge and response, so the token never crosses the network.** It protects the token without TLS
  but not the messages. With TLS it is not needed.
- **TLS and plain text on the same port.** An attacker on the path could talk a client into plain text.

## Consequences

- Without TLS the token can be read on the network. The warning says so.
- One token means no telling clients apart, and replacing it means restarting the broker and all clients.
- Wrong tokens are not slowed down or locked out. The minimum length is what makes guessing hopeless,
  so use a random token, such as `python -c "import secrets; print(secrets.token_urlsafe(32))"`.
- The log files are not encrypted. Protect the data directory with file permissions.
- A connection that has said `HELLO` may stay silent as long as it likes.
