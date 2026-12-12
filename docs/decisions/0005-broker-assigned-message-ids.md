# 0005. The broker assigns message ids

- Status: Accepted
- Date: 2026-12-12

## Context

`ACK` and `NACK` name a message only by its `id`, with no queue. So an id must pick out exactly
one message across the whole broker, and must keep doing so after a crash and recovery. `PUBLISH`
already has an optional producer-chosen `id` ([ADR 0002](0002-wire-protocol-v1.md)), and the
`OK` for `PUBLISH` returns "the message id", but nothing says who chooses it.

## Decision

The broker gives every message its own id: `uuid.uuid4().hex`, 32 lowercase hex characters,
which passes the protocol's name rule. That id is the one returned in the `OK` for `PUBLISH`,
sent in `DELIVER`, and expected in `ACK` and `NACK`. The producer's `id` is not used as the
message id; it stays reserved for detecting duplicate publishes later.

## Alternatives considered

- **Use the producer's id.** Two producers can pick the same id, and an `ACK` for it would then
  be ambiguous. It is also optional, so the broker would need its own ids anyway.
- **A counter.** Short and in publish order, but a counter kept in memory restarts after a crash
  and can hand out the id of a message recovered from the log. Saving it would add a write to
  every publish, or a recovery step that finds the largest id in the log.
- **Queue name plus a per-queue counter.** Same restart problem, and longer than a counter.

## Consequences

- Ids need no state, so a crash cannot cause a clash: a repeat of a random 122-bit value is not a
  practical concern.
- 32 characters per message on the wire and, later, in the log.
- Ids say nothing about order; the queue's line keeps the order.
- A producer that retries a `PUBLISH` after a lost `OK` gets a second message with a new id.
  Telling the two apart is what the producer `id` is reserved for.
