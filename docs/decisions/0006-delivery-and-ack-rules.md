# 0006. Delivery and ack rules

- Status: Accepted
- Date: 2026-12-12
- Extended by: [ADR 0011](0011-retries-and-dead-letters.md) (rejected messages now go to a
  dead-letter queue)

## Context

The dispatcher must answer three questions the protocol leaves open:

1. `ACK` and `NACK` carry only a message id, and ids stay the same when a message is delivered
   again. What if a connection acks a message that is in flight to a *different* connection?
2. `NACK` with `requeue: false` asks the broker not to deliver the message again, but there is no
   dead-letter queue yet. Where does the message go?
3. What does a second `SUBSCRIBE` to the same queue on the same connection mean?

## Decision

1. **An ack belongs to the connection that received the delivery.** An `ACK` or `NACK` from any
   other connection gets the existing non-fatal `UNKNOWN_MESSAGE`, and the message stays in flight
   to its owner. The error does not say which queue the message is on.
2. **`NACK` with `requeue: false` drops the message**, and the broker logs a warning with its id,
   queue and attempt. When the dead-letter queue exists, it will go there instead.
3. **A second `SUBSCRIBE` to the same queue changes the prefetch** and is answered `OK`. It does
   not create a second subscription. Lowering the prefetch takes nothing back; delivery pauses
   until acks bring the count under the new limit.

## Alternatives considered

- **Accept an ack from any connection (the id is enough).** A wrong or stale ack would silently
  delete a message someone else is still working on, and the owner's prefetch count would be
  wrong. After a disconnect and redelivery, the same id names a new delivery to someone else.
  RabbitMQ scopes delivery tags to the channel for the same reason.
- **A new error code for "held by someone else".** It tells a client that a message it does not
  hold exists, and where, which is no business of that client. Nothing a client can do differs
  from the unknown case.
- **Requeue anyway on `requeue: false`.** That ignores what the consumer asked for, and a message
  that always fails would be delivered forever.
- **Refuse `requeue: false` until the DLQ exists.** The message would stay in flight to a consumer
  that has given up on it, stuck until that consumer disconnects.
- **Refuse a second `SUBSCRIBE`, or create a second subscription.** Refusing needs a new error
  code. Two subscriptions on one connection would only split one prefetch window into two.

## Consequences

- `UNKNOWN_MESSAGE` now means "not in flight to this connection": unknown, already acked, never
  delivered, or held by another connection.
- A consumer that reconnects cannot ack what it received before; those messages are redelivered
  instead. The client library should treat `UNKNOWN_MESSAGE` on an ack as "it will come back",
  not as a failure.
- Until the dead-letter queue lands, a rejected message is gone. The log line is its only trace.
- There is no `UNSUBSCRIBE`; disconnecting is the only way to end a subscription.
