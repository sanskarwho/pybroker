# 0014. Topics are bindings from patterns to queues

- Status: Accepted
- Date: 2026-12-15

## Context

So far a producer names the queue, so it has to know who consumes. Often it should only say what
happened ("an order was created") and let any number of applications react. Each application
needs its own copy, shared among its own workers: a consumer group.

## Decision

1. **A consumer group is a queue.** `BIND queue pattern` copies every later message whose topic
   matches the pattern to that queue. Consumers subscribed to the same queue already share its
   messages, so acks, retries, dead letters, delays and limits work per group with no new code.
2. **Topics are words joined by dots**, at most 16. In a pattern, `*` is exactly one word and `#` is
   any number of words, also none. These are RabbitMQ's rules.
3. **`PUBLISH_TOPIC` is its own command**, so a topic and a queue with the same name cannot be
   confused. Its `OK` carries `queues`, the number of copies. With no match that is 0, and the message
   is not stored anywhere.
4. **All copies or none.** The copies are written as one `FANOUT` log record with an id for each queue
   and the body once. If one of the queues is full, the whole publish is refused with `QUEUE_FULL`.
5. **Bindings are durable.** `BIND` and `UNBIND` are log records, written before their `OK`.
   Compaction keeps the bindings that still exist.
6. **`UNBIND` leaves the queue and its messages.** At most `max_bindings` (1000) can exist;
   past that, `BINDING_LIMIT`.

## Alternatives considered

- **A Kafka-style log per topic with an offset per group.** Cheaper for many groups, and it allows
  replay. But acks here are per message and in any order, which one offset cannot express, and the
  broker has one log for everything.
- **One `ADD` record per copy.** No new record type. But a crash in the middle leaves the message on
  some queues, and the body is written once per queue.
- **Skip full queues and deliver to the rest.** One stuck group would not affect the others, but it
  would lose messages and the producer's `OK` would hide it.
- **Refuse a topic that nobody matches.** Producers would fail whenever they start before the first
  consumer. The count in the `OK` lets a producer that cares check it.
- **Wildcards in `SUBSCRIBE`.** The queue behind it would have to be temporary or named by the broker.
  An explicit queue keeps collecting messages while its consumers are away.

## Consequences

- A group that stops consuming fills its queue and then blocks every publish to its topics. That is the
  price of never dropping silently. Unbind a group that is gone for good.
- A group gets only messages published after its `BIND`.
- Every publish to a topic checks every binding. With 1000 bindings that is measurable, and fine for
  this broker; a trie of patterns would be the next step.
- After compaction the copies are separate `ADD` records, so the body is then stored once per copy.
- A broker older than this change refuses to start on a log with the new record types.
