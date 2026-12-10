# Architecture

Status: **design draft.** Nothing described here is built yet. Update this file as each piece
lands, and record any changed decision as an ADR in `docs/decisions/`.

## Components

| Component | Job | Talks to |
|---|---|---|
| Network server | Accepts connections, reads frames, writes replies | protocol, router, dispatcher |
| Protocol | Frames and encodes commands | server |
| Router | Chooses the queue for a message | server, queues |
| Queues | Hold waiting and in-flight messages | router, storage, dispatcher |
| Storage | Write-ahead log, recovery, compaction | queues |
| Dispatcher | Delivers, tracks acks, retries, dead letters | queues, server |

## Life of a message

1. A producer sends `PUBLISH` for a queue.
2. The server reads the frame and decodes the command.
3. The router finds the target queue.
4. Storage appends an `ADD` record to the log (and fsyncs, depending on policy).
5. The queue enqueues the message.
6. The server replies `OK` to the producer. This reply is the promise that the message is safe,
   so it is sent only after step 4.
7. The dispatcher takes the message from the queue, marks it in-flight with a deadline, and
   delivers it to a consumer.
8. The consumer sends `ACK`. Storage appends an `ACK` record and the queue forgets the message.

## Delivery guarantee

At-least-once. A message is never lost once the producer has seen `OK`, but it can be delivered
more than once. Consumers must handle a repeat safely. See
[ADR 0001](decisions/0001-at-least-once-delivery.md).

## What happens if the broker crashes at each step

This table is the heart of the design. Every row needs a crash test in `tests/crash/`.

| Crash happens... | What the producer or consumer saw | What happens after restart |
|---|---|---|
| Before the `ADD` record is written | No `OK` | Nothing was stored. The producer retries. No loss. |
| During the `ADD` write (half-written record) | No `OK` | The checksum of the last record fails and recovery discards it. Same as above. |
| After `ADD` is written, before `OK` is sent | No `OK` | The message is replayed into the queue. If the producer retries, there is a duplicate. Producer-supplied message ids can let the broker drop it. |
| After `OK`, before delivery | `OK` | The log replay puts the message back in the queue. Delivered normally. |
| After delivery, before the consumer acks | Message received | No `ACK` record exists, so the message is queued again and delivered again. This is the at-least-once duplicate. |
| After the consumer finishes, before `ACK` reaches the broker | Work done, ack lost | Same as the row above. Consumers must be idempotent. |
| After the `ACK` record is written | Ack accepted | The message is gone for good. |

## The fsync trade-off

A write the operating system has accepted may still sit in a memory buffer, not yet on the disk.

- `always`: fsync before replying `OK`. Safe. Slowest. This is the default.
- `batch`: fsync every few milliseconds. Faster, but a crash can lose messages that were already
  acknowledged to producers, up to one batch.
- `never`: leave it to the operating system. For benchmarks only.

The benchmark numbers in the README must always state which policy was used.

## Open questions

- De-duplication window for producer-supplied message ids. The protocol already accepts an
  optional `id` on `PUBLISH` ([ADR 0002](decisions/0002-wire-protocol-v1.md)); the broker does
  not use it yet.
- One log file for all queues, or one per queue?
- Log segment size and when compaction runs.
- Whether consumers pull or the broker pushes (draft assumes push with a prefetch limit).
