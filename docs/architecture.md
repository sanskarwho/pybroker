# Architecture

Status: **in progress.** The wire protocol, the network server, the router and the in-memory
queues are built; everything else here is still a design draft. Update this file as each piece lands, and record any changed decision as
an ADR in `docs/decisions/`.

## Components

| Component | Job | Talks to |
|---|---|---|
| Network server | Accepts connections, reads frames, writes replies | protocol, router, dispatcher |
| Protocol | Frames and encodes commands | server |
| Router | Chooses the queue for a message | server, queues |
| Queues | Hold waiting and in-flight messages | router, storage, dispatcher |
| Storage | Write-ahead log, recovery, compaction | queues |
| Dispatcher | Delivers, tracks acks, retries, dead letters | queues, server |

## Network server

Built in `src/pybroker/server.py`. Each connection is one asyncio task that loops: read a frame,
decode it, handle it, write the reply. It answers `HELLO` itself and passes every other command to
a `CommandHandler`, which has two methods:

- `handle(connection, command)` returns the `OK` or `ERR` to send.
- `disconnected(connection)` is called once when a connection ends for any reason, so that its
  unacked messages can be returned.

`connection.send(...)` is how a message that answers no command (`DELIVER`) will be pushed.

| Choice | Why | Cost |
|---|---|---|
| One command at a time per connection | Keeps a producer's messages in order and stops one client piling up work | A slow command stalls that connection (not the others) |
| Wait for `drain()` after each write | A client that does not read its replies stops being read from | `send` can block, so a caller must not let one slow consumer hold up the rest |
| No reply when the handler raises | An `ERR` could claim failure for something that partly happened | The client only learns "unknown" |

The server stores nothing, so a broker crash loses nothing here: clients see their connections
drop, and treat any command without a reply as unknown.

Known gaps: there is no limit on the number of connections and no idle timeout, so a client that
sends half a frame and stalls keeps its connection open. `pybroker serve` does not start the
server yet, because there is no real handler to give it.

## Router

Built in `src/pybroker/router.py`, not yet wired into the server. It decides which queues a
message goes to and remembers which queue names exist. It holds no messages.

- `route(routing_key)` is for `PUBLISH`. With direct routing the key is the queue name, so it
  returns one name, `("emails",)`. It returns a tuple so that topic routing can later fan out to
  several queues without changing callers.
- `declare(name)` is for `SUBSCRIBE`, which always reads from exactly one queue.
- `restore(names)` is for start-up: the write-ahead log replay hands it every queue that still
  holds messages.

Unknown queues are created on first use, up to `BrokerConfig.max_queues`
([ADR 0004](decisions/0004-create-queues-on-first-use.md)). Past the cap, a new name raises
`QueueLimitError`, which the command handler will send as a non-fatal `QUEUE_LIMIT` error.

| Choice | Why | Cost |
|---|---|---|
| Create queues on first use | No setup step, no restart to add a queue | A typo creates a stray queue |
| Cap on the number of queues | A client cannot grow the broker without limit | Queues are not deleted yet, so the cap is permanent once reached |
| `restore` ignores the cap | Refusing a queue with stored messages would strand them | The count can exceed `max_queues` after a restart |
| Synchronous, no locks | No `await` between "is it new?" and "add it", so two tasks cannot both pass the cap | Must stay free of I/O; anything slow belongs elsewhere |
| Names not re-validated | `protocol.py` already checks them; storage checks again before using one as a file name | The router trusts its callers |

**If the broker crashes**, the router's set of names is lost, and that is fine because it is not
the source of truth. Queues that held messages are rebuilt from the log through `restore`. Empty
queues disappear and are recreated by the next command that names them. If the crash comes after
a new name was added but before its message was stored, the producer never saw `OK` and retries.

## Queues

Built in `src/pybroker/queues.py`, not yet wired in. One `MessageQueue` per queue name, holding
each message in exactly one of two places:

- **ready**: a first-in, first-out line of messages waiting for a consumer.
- **in flight**: messages handed to a consumer and not yet acked, looked up by id.

| Operation | Moves a message | Used for |
|---|---|---|
| `put` | new -> back of ready | `PUBLISH`, and replaying the log at start-up |
| `take` | front of ready -> in flight, `attempt` + 1 | delivering |
| `ack` | in flight -> gone | `ACK`, and `NACK` without requeue |
| `requeue` | in flight -> front of ready | `NACK` with requeue, disconnect, ack timeout |

`ack` and `requeue` refuse an id that is not in flight with `UnknownMessageError`, which the
handler will send as a non-fatal `UNKNOWN_MESSAGE` error. `put` refuses an id the queue already
holds, since that can only be a bug. Message ids are random and chosen by the broker
([ADR 0005](decisions/0005-broker-assigned-message-ids.md)).

| Choice | Why | Cost |
|---|---|---|
| `take` returns `None` when empty, never waits | Nothing blocks the event loop; the dispatcher calls again after a `put` | The dispatcher must remember to do so |
| Requeue to the front | Stays close to the original order | Several requeued messages come out last-requeued first |
| No knowledge of consumers or time | Tested alone, without a network or clock | The dispatcher tracks who holds what and deadlines |
| Synchronous, no locks | No `await` inside, so each operation runs whole | Must stay free of I/O |

**If the broker crashes**, everything in the queues is lost; they are not durable by themselves.
The write-ahead log will be: recovery replays each `ADD` record with `put` and leaves out every
message that has an `ACK` record. In-flight state is deliberately not saved, so after a restart
every unacked message is ready again (the "after delivery, before the consumer acks" row of the
crash table below).

Known gaps:

- **No durability yet.** Today no `OK` is sent, because nothing is wired in. The roadmap wires the
  dispatcher and client (layer 1) before the write-ahead log (layer 2); from then until the log
  exists, an `OK` for `PUBLISH` would not mean the message is safe. That must be stated clearly
  when wiring, or the log built first.
- **Attempt counts restart after a crash**, because deliveries are not logged. A message that
  keeps crashing the broker could dodge the dead-letter limit. The retries feature must decide
  whether to log deliveries.
- **No limit on queue length.** A producer faster than its consumers grows memory until the
  broker dies. This belongs to the producer backpressure feature, which will choose between
  refusing and slowing the producer.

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
