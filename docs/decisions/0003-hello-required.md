# 0003. Reject commands sent before HELLO

- Status: Accepted
- Date: 2026-12-11

## Context

[ADR 0002](0002-wire-protocol-v1.md) says a connection starts with `HELLO`, but does not say what
happens when a client skips it. The server needs an answer, and the error codes and which of them
close the connection are part of the protocol.

## Decision

A valid command other than `HELLO`, sent before a successful `HELLO`, gets
`ERR` with code `HELLO_REQUIRED` and `fatal: true`, and the connection is closed. The command is
not carried out. This adds one fatal error to the list in ADR 0002.

## Alternatives considered

- **Non-fatal error.** The connection would stay usable, but a client that skips the handshake
  has a bug or speaks something else. Carrying on would let it run without agreeing on a version.
- **Reuse `BAD_FIELD`.** No field is wrong, and a client library could not tell this apart from
  a typo in a command.
- **Treat a missing `HELLO` as version 1.** That makes the handshake optional, so a future
  version 2 broker could not rely on it.

## Consequences

- The client library must send `HELLO` and read its `OK` before anything else. It may send more
  commands without waiting, since they are handled in order, but they are lost if `HELLO` fails.
- A frame with bad content before `HELLO` (`BAD_JSON`, `UNKNOWN_COMMAND`, `BAD_FIELD`) stays
  non-fatal, as at any other time. The connection is still not greeted.
- A second `HELLO` on a greeted connection is answered with `OK` again and changes nothing.
