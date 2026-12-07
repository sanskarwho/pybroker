# 0001. At-least-once delivery

- Status: Proposed
- Date: 2026-12-06

## Context

A broker can promise different things about delivery. The choice shapes the storage format, the
dispatcher and the client library, so it has to be made first.

## Decision

Deliver every message at least once. A message is removed only after the consumer acknowledges
it. If no ack arrives (consumer crash, disconnect, timeout), the message is delivered again.

## Alternatives considered

- At-most-once: delete on delivery. Simple and fast, but a consumer crash loses the message.
  Not acceptable for a broker whose selling point is durability.
- Exactly-once: needs coordination between broker and consumer that cannot be done in general
  over an unreliable network. Real systems approximate it with at-least-once plus de-duplication.

## Consequences

- Consumers can see the same message twice and must be idempotent. The documentation and the
  example consumer must say so clearly.
- The broker needs an in-flight table and ack timers.
- A retry limit and a dead-letter queue are required, or one bad message would loop forever.
- Optional later: producer-supplied ids and de-duplication to narrow the duplicate window.
