# 0008. Client errors, timeouts and no automatic reconnect

- Status: Accepted
- Date: 2026-12-14

## Context

The client library sits between the protocol and application code. When a command does not
end with a plain `OK`, the application must learn what is known about it, because the right
reaction differs: a command that was never sent can be retried safely, while a `PUBLISH` whose
reply was lost may already be stored, and retrying it can create a duplicate (ADR 0001). The
library must also decide what to do about a broker that stops answering, about `UNKNOWN_MESSAGE`
on an ack (ADR 0006), and about lost connections: reconnect by itself, or leave it to the
application.

## Decision

1. **Exceptions say what is known.** `BrokerError` (the broker answered `ERR`, with `code` and
   `fatal`). `ConnectionLostError` raised as itself means the command was never sent. Its
   subclass `OutcomeUnknownError` means it was sent and the reply never came, and
   `CommandTimeoutError` is that same case caused by a timeout.
2. **A command timeout closes the connection.** The broker answers one command at a time, in
   order, so a missing reply means everything behind it is stuck too.
3. **`UNKNOWN_MESSAGE` on `ack` or `nack` is not an exception.** The call logs a warning and
   returns `False`: the message has been or will be delivered again, and an idempotent consumer
   needs to do nothing.
4. **No automatic reconnect.** When the connection ends, every pending command fails,
   subscriptions end, and the client is closed. The application decides whether to connect
   again, resubscribe and republish.
5. **Messages buffered in the client when the connection ends are dropped**, not handed to the
   application. They can no longer be acked, and the broker delivers them again.

## Alternatives considered

- **One exception for every connection problem.** Simpler, but a producer could not tell "safe
  to retry" from "retrying may duplicate", which is the one thing it needs to know.
- **On a timeout, keep the connection and drop the late reply.** Possible, but the commands
  queued behind the slow one would time out one by one, and the messages this client holds stay
  stuck with it. Closing ends the wait at once and lets the broker hand those messages to
  other consumers.
- **Raise on `UNKNOWN_MESSAGE`.** Every consumer loop would need a `try` around `ack` that does
  nothing, and one that forgets it crashes on a harmless event.
- **Reconnect and resubscribe automatically.** Resubscribing is safe, but retrying an unknown
  `PUBLISH` may duplicate it, old messages cannot be acked on a new connection (ADR 0006), and a
  hidden reconnect hides exactly the failures this project is meant to show. It can come later,
  together with producer de-duplication, as an opt-in layer on top of this client.
- **Hand buffered messages to the application after a disconnect.** It would do work it cannot
  ack, and the same message would also go to another consumer: a guaranteed duplicate.

## Consequences

- Applications write their own reconnect loop; `docs/architecture.md` shows the shape.
- A single slow command ends the client's subscriptions. The default timeout (10 s) is long
  compared with a healthy broker's reply time.
- Consumers must be idempotent. This is written in the README, the client module docstring,
  the `Message` docstring and `docs/architecture.md`.
- When the broker gets ack timeouts, a late ack will return `False`; nothing in the client needs
  to change for that.
