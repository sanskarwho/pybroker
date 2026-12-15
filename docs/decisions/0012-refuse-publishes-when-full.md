# 0012. Refuse publishes when the broker is full

- Status: Accepted
- Date: 2026-12-15

## Context

The broker keeps every unacked message in memory. Prefetch limits what it sends each consumer,
but nothing limited what producers could pile up, so a producer faster than its consumers grew
the broker until the operating system killed it. The broker can refuse a publish, or slow the
producer down by not answering.

## Decision

1. **Refuse.** A `PUBLISH` past a limit gets a new non-fatal error, `QUEUE_FULL`. Nothing is
   written to the log or queued, so retrying it cannot create a duplicate.
2. **Two limits:**
   - `max_queue_messages` (100,000) per queue, so that a queue nobody reads cannot use up the
     whole broker;
   - `max_pending_bytes` (256 MiB) for all queues together, because a count alone says nothing
     about memory. A message counts as its body's JSON size plus 1 KiB.
3. **Everything not yet acked counts**: ready, in flight, waiting for a retry, and publishes still
   waiting for their fsync. Room is reserved before the log write, so many publishes waiting for
   the same fsync cannot all pass the check.
4. **Accepted messages are never refused.** Messages recovered from the log and moves to a
   dead-letter queue count, but ignore the limits.
5. **The client raises `QueueFullError`**, a kind of `BrokerError`. It does not retry by itself.

## Alternatives considered

- **Stop reading from the producer's connection** (what TCP and RabbitMQ do). The producer needs no
  new code. But commands on a connection are handled in order, so `ACK`s behind the waiting
  publish would not be read, and acks are what makes room. A client that produces and consumes on
  one connection would deadlock. The wait would also hit the client's command timeout, which
  closes the connection and leaves the outcome unknown. A refusal is a clear answer.
- **Drop the oldest messages.** Breaks the promise made by their `OK`.
- **Keep the overflow on disk only.** The real fix for long backlogs, and a much larger change:
  queues would have to read bodies back from the log.
- **Two error codes, one per limit.** The producer does the same thing in both cases. The message
  text says which limit it was.
- **Retry inside the client.** It would hide from the application that it is too fast. The loop is
  four lines, shown in `docs/architecture.md`.

## Consequences

- Producers must handle `QueueFullError`: wait and try again, slow their source, or drop.
- Memory is bounded, but not at `max_pending_bytes` exactly, because Python objects are larger than
  JSON text. Measured on CPython 3.12 as real memory against the counted size: 0.6 times for small
  objects and for long strings, 6 times for a list of small records, 21 times for a large list of
  empty lists. Set the limit with the shape of your messages in mind.
- A dead-letter queue nobody reads uses up the byte limit, and in the end every publish is refused.
  The broker logs a warning when it starts refusing.
- Each publish encodes its body once more to measure it.
- After a restart with lower limits the broker can hold more than they allow. It keeps all of it
  and refuses new messages until there is room.
- The number of connections is still unlimited, and each can hold one frame of `max_frame_bytes`.
