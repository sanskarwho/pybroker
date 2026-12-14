# Architecture

Status: **in progress.** The wire protocol, the network server, the router, the in-memory
queues and the dispatcher are built and wired together, and the client library talks to them;
storage is still a design draft. Update this file as each piece lands, and record any changed decision as an ADR
in `docs/decisions/`.

## Components

| Component | Job | Talks to |
|---|---|---|
| Network server | Accepts connections, reads frames, writes replies | protocol, command handler |
| Command handler | Turns each command into router and dispatcher calls, and errors into `ERR` | server, router, dispatcher |
| Protocol | Frames and encodes commands | server |
| Router | Chooses the queue for a message | server, queues |
| Queues | Hold waiting and in-flight messages | router, storage, dispatcher |
| Storage | Write-ahead log, recovery, compaction | queues |
| Dispatcher | Delivers, tracks acks (later: retries, dead letters) | queues, server |
| Client library | What applications import: publish, subscribe, ack | the broker, over the network |

## Network server

Built in `src/pybroker/server.py`. Each connection is one asyncio task that loops: read a frame,
decode it, handle it, write the reply. It answers `HELLO` itself and passes every other command to
a `CommandHandler`, which has two methods:

- `handle(connection, command)` returns the `OK` or `ERR` to send.
- `disconnected(connection)` is called once when a connection ends for any reason, so that its
  unacked messages can be returned.

`connection.send(...)` is how a message that answers no command (`DELIVER`) is pushed, and
`connection.close()` lets the broker end a connection itself; `disconnected` then runs as usual.

| Choice | Why | Cost |
|---|---|---|
| One command at a time per connection | Keeps a producer's messages in order and stops one client piling up work | A slow command stalls that connection (not the others) |
| Wait for `drain()` after each write | A client that does not read its replies stops being read from | `send` can block, so a caller must not let one slow consumer hold up the rest |
| No reply when the handler raises | An `ERR` could claim failure for something that partly happened | The client only learns "unknown" |

The server stores nothing, so a broker crash loses nothing here: clients see their connections
drop, and treat any command without a reply as unknown.

Known gaps: there is no limit on the number of connections and no idle timeout, so a client that
sends half a frame and stalls keeps its connection open. `pybroker serve` does not start the
server yet, on purpose: see the durability gap under the command handler.

## Router

Built in `src/pybroker/router.py`. It decides which queues a
message goes to and remembers which queue names exist. It holds no messages.

- `route(routing_key)` is for `PUBLISH`. With direct routing the key is the queue name, so it
  returns one name, `("emails",)`. It returns a tuple so that topic routing can later fan out to
  several queues without changing callers.
- `declare(name)` is for `SUBSCRIBE`, which always reads from exactly one queue.
- `restore(names)` is for start-up: the write-ahead log replay hands it every queue that still
  holds messages.

Unknown queues are created on first use, up to `BrokerConfig.max_queues`
([ADR 0004](decisions/0004-create-queues-on-first-use.md)). Past the cap, a new name raises
`QueueLimitError`, which the command handler sends as a non-fatal `QUEUE_LIMIT` error.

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

Built in `src/pybroker/queues.py`. One `MessageQueue` per queue name, owned by the dispatcher,
holding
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
handler sends as a non-fatal `UNKNOWN_MESSAGE` error. `put` refuses an id the queue already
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

- **No durability yet.** Everything is wired, so the broker can now send an `OK` for `PUBLISH`
  while the message is only in memory. That is why `pybroker serve` stays disabled until the
  write-ahead log exists ([ADR 0007](decisions/0007-no-runnable-broker-before-the-log.md)).
- **Attempt counts restart after a crash**, because deliveries are not logged. A message that
  keeps crashing the broker could dodge the dead-letter limit. The retries feature must decide
  whether to log deliveries.
- **No limit on queue length.** A producer faster than its consumers grows memory until the
  broker dies. This belongs to the producer backpressure feature, which will choose between
  refusing and slowing the producer.

## Command handler

Built in `src/pybroker/broker.py`: the `Broker` class is the `CommandHandler` the server runs
with. For each command it calls the router and then the dispatcher:

| Command | Does | Reply |
|---|---|---|
| `PUBLISH` | `router.route`, give the message a new id, `dispatcher.publish` | `OK` with the id |
| `SUBSCRIBE` | `router.declare`, `dispatcher.subscribe` | `OK` |
| `ACK` | `dispatcher.ack` | `OK` |
| `NACK` | `dispatcher.nack` | `OK` |

`QueueLimitError` and `UnknownMessageError` become a non-fatal `ERR` with the command's `rid`.
Both are raised before anything changes, so "failed" is the whole truth and the connection
carries on. Any other exception is a bug and propagates, so the server closes the connection
without a reply.

**The durability gap.** Until the write-ahead log exists, the `OK` for `PUBLISH` means "in
memory", not "safe". Rather than ship a broker that breaks the protocol's promise,
`pybroker serve` stays disabled; tests build a `Server` with a `Broker` directly
([ADR 0007](decisions/0007-no-runnable-broker-before-the-log.md)). The handler marks where the
`ADD` record will be written: after routing, before the queue, before the `OK`.

## Dispatcher

Built in `src/pybroker/dispatcher.py`. It owns the queues and decides which consumer gets each
message. Its state:

- **Subscriptions**: one per connection and queue, with a `prefetch` and the messages it holds
  unacked, in delivery order.
- **A round-robin line per queue** of the subscriptions reading from it.
- **An id -> subscription map** for every message in flight, because `ACK` and `NACK` carry only
  an id. One lookup gives both the queue and the owner.
- **Per connection, an outbox and one sender task** that writes its `DELIVER` frames.

Deciding who gets what (`_pump`) runs at the end of every publish, subscribe, ack, nack and
disconnect. It takes ready messages while some subscription has room (`unacked < prefetch`),
giving each to the next one in turn and skipping full ones. It only fills outboxes; it never
sends. Messages waiting in an outbox already count against the prefetch, so an outbox never
holds more than the prefetch.

The rules for acks are in [ADR 0006](decisions/0006-delivery-and-ack-rules.md): an ack from a
connection that does not hold the message gets `UNKNOWN_MESSAGE`; `NACK` with `requeue: false`
drops the message with a warning, since there is no dead-letter queue yet; and a second
`SUBSCRIBE` to the same queue only changes the prefetch.

When a connection ends, `disconnect` requeues everything it held (newest first, so the oldest
ends up at the front and the original order is kept), removes its subscriptions, hands the
messages to the remaining consumers with `attempt` + 1, and stops its sender task.

| Choice | Why | Cost |
|---|---|---|
| Commands never send; a sender task does | A `DELIVER` cannot overtake the `OK` for the `SUBSCRIBE` that caused it (see below) | One task per subscribed connection |
| One sender task per connection | A consumer that does not read blocks only its own task in `drain()` | Up to `prefetch` messages can wait behind a slow consumer while others are idle |
| Prefetch counts unsent outbox messages | Memory per consumer is bounded, and a slow consumer is skipped once full | None worth noting |
| Synchronous, no locks | Each operation runs whole; there is no `await` between the checks and the changes | Must stay free of I/O |
| Acks belong to the receiving connection | A wrong or stale ack cannot delete someone else's message | A consumer that reconnects cannot ack what it got before; it is redelivered |
| Skip an outbox entry whose message was already acked or requeued | A consumer knows an id from an earlier attempt and can answer before the new `DELIVER` is written | None worth noting |

**Why the `OK` always comes first.** `handle` returns, and the server calls `connection.send(ok)`
with no `await` in between that could let another task run. So the `OK` takes the connection's
send lock, or joins its queue, before the sender task even wakes up. `asyncio.Lock` serves
waiters in arrival order, so the `OK` is written first even if the sender task was mid-`drain()`
for an earlier delivery. `tests/integration/test_dispatch.py` pins this.

If a send fails because the connection closed, the sender task stops and the messages stay in
flight until `disconnect` requeues them; the server always calls it. Any other error is a bug:
the task logs it and closes the connection, so that `disconnect` still runs and nothing is stuck.

**If the broker crashes**, all of this is lost, and that is by design: who holds what only means
something while those connections exist, and a crash ends all of them. Once the write-ahead log
exists, every unacked message is simply ready again after a restart. A consumer that crashes is
handled live by `disconnect`.

| Crash happens... | Client saw | Today (no log) | With the log |
|---|---|---|---|
| During `PUBLISH`, before `OK` | No reply | Lost; the producer retries | Same, or a duplicate if the `ADD` was written |
| After `OK`, before delivery | `OK` | **Lost: the durability gap** | Replayed and delivered |
| In an outbox, not yet sent | Nothing | Lost | Replayed; the consumer never saw it, so no duplicate |
| `DELIVER` sent, not yet acked | The message | Lost | Replayed and delivered again (the at-least-once duplicate); an old ack gets `UNKNOWN_MESSAGE` |
| `ACK` received, before `OK` | No reply | Gone | Gone if the `ACK` record was written, else delivered again |

Known gaps:

- **No ack timeout.** A consumer that stays connected but never acks keeps its messages forever.
  Ack timeouts are layer 2.
- **A consumer that always requeues loops.** `NACK` with `requeue: true` puts the message straight
  back, so it bounces between broker and consumer as fast as the network allows. Retries with
  backoff and a delivery limit fix this.
- **No order across consumers.** Each consumer sees its messages in queue order; with several
  consumers, or after a requeue, there is no overall order.
- **No `UNSUBSCRIBE`.** A subscription ends only when its connection does.

## Client library

Built in `src/pybroker/client.py`. One `Client` is one connection, used for publishing,
consuming or both; it is safe to share between tasks.

```python
client = await Client.connect("127.0.0.1", 5555)
async with client:
    message_id = await client.publish("emails", {"to": "asha"})
    subscription = await client.subscribe("emails", prefetch=10)
    async for message in subscription:
        send_email(message.body)  # must be safe to do twice
        await message.ack()
```

**Consumers must be idempotent.** Delivery is at-least-once, so the same message can arrive
again after a crash, a disconnect or a lost ack, and doing its work twice must have the same
effect as doing it once (for example, record the message id with the result and skip ids already
done). `attempt > 1` means it was delivered before, but `attempt == 1` does not prove it was not,
because attempt counts restart with the broker.

How it works:

- `connect` sends `HELLO` and waits for its `OK`. Any `ERR`, such as `UNSUPPORTED_VERSION`,
  closes the socket and raises `BrokerError`.
- **One reader task** is the only code that reads the socket. Each command puts a future in a
  pending table under its `rid`, just before it is written, and the reader resolves it when the
  reply comes. `DELIVER` frames go to the subscription for their queue. An `ERR` with
  `rid: null` answers the oldest pending command, because replies come in the order commands
  were sent.
- **Prefetch is the client's buffer size.** Each subscription buffers `DELIVER`s until the
  application takes them. A buffered message is already unacked, and the broker never sends more
  than `prefetch` unacked, so the buffer needs no limit of its own. The reader must never wait
  for the application: if it did, the `OK` for the application's own `ack` would sit unread
  behind a `DELIVER` and both would wait forever.
- `ack()` and `nack()` go out on the connection that received the message (ADR 0006). A second
  settle of the same message is refused locally with `RuntimeError`.

What each outcome means to the caller ([ADR 0008](decisions/0008-client-errors-timeouts-and-no-auto-reconnect.md)):

| Outcome | Meaning | What the application does |
|---|---|---|
| Returns | The broker confirmed | Carry on |
| `BrokerError`, not fatal (`QUEUE_LIMIT`, `BAD_FIELD`) | Refused; nothing happened | Fix the input; the connection still works |
| `BrokerError`, fatal | The broker is closing the connection | Connect again, or give up (a version mismatch will not fix itself) |
| `ConnectionLostError` (exactly) | Never sent | Retry on a new connection; no duplicate possible |
| `OutcomeUnknownError` | Sent, no reply | A retried `PUBLISH` may duplicate; consumers cope |
| `CommandTimeoutError` | No reply in time; the client closed the connection | As above |
| `ack()` returns `False` | `UNKNOWN_MESSAGE`: the broker no longer held it for us | Nothing; it has been or will be delivered again |

When the connection ends, every pending command fails, every subscription ends, and messages
still buffered are dropped rather than handed out: they can no longer be acked, and the broker
delivers them again. `close()` is the clean version: it refuses new commands, waits (up to the
command timeout) for replies to commands already sent, then closes; subscriptions then end
normally instead of raising.

There is **no automatic reconnect** (ADR 0008). An application that wants one writes the loop,
which makes its choices visible:

```python
while True:
    try:
        async with await Client.connect(host, port) as client:
            async for message in await client.subscribe("emails"):
                handle(message.body)  # idempotent
                await message.ack()
    except (ConnectionLostError, OSError):
        await asyncio.sleep(1)  # the broker redelivers what we held
```

| Choice | Why | Cost |
|---|---|---|
| One `Client` for producing and consuming | The protocol has no roles, and a worker often does both | None worth noting |
| Async only | The broker and its tests are asyncio | Scripts need `asyncio.run`; a sync wrapper can come later |
| Async iterator, no callbacks | No hidden concurrency, error or auto-ack policy | A callback helper can be built on top |
| A timeout closes the connection | Replies are in order; everything behind a stuck command is stuck | One slow command ends the subscriptions |
| Frame size checked before sending | The broker's `FRAME_TOO_LARGE` is fatal | Must match the broker's `max_frame_bytes` |
| Queue names validated only by the broker | One source of truth for the rule | A bad name costs a round trip |

**If the broker crashes**, or the client's process does, the client loses nothing that matters:
its pending table and buffers only describe one connection, and the broker is the source of
truth.

| Crash happens... | The application sees | What happens |
|---|---|---|
| Broker, during `connect` | `connect` raises | Nothing happened |
| Broker, `PUBLISH` sent, no `OK` | `OutcomeUnknownError` | It may be stored; publishing again may duplicate it |
| Broker, after the `OK` for `PUBLISH` | The id | Lost today (ADR 0007); replayed once the log exists |
| Broker, consumer holding messages | Iteration raises; `ack` raises | Buffered ones are dropped. With the log, all of them are redelivered after a restart, including work already done |
| Broker, `ACK` sent, no `OK` | `OutcomeUnknownError` | Acked or redelivered; idempotency covers both |
| Client process, after `PUBLISH` was written | Nothing (dead) | It may be stored; a restarted application may publish it again |
| Client process, holding unacked messages | Nothing (dead) | The OS closes the socket; the broker requeues them for other consumers with `attempt` + 1 |
| Client machine or network dies | Nothing | No FIN reaches the broker, so it keeps the messages until TCP gives up |

Known gaps:

- **A vanished client machine holds its messages for a long time** (the last row above). Ack
  timeouts on the broker fix this.
- **No producer de-duplication.** A retried `PUBLISH` can store a message twice. The producer
  `id` on `PUBLISH` is reserved for this and not exposed by the client until the broker uses it.
- **No sync wrapper, no TLS, no automatic reconnect.**

## Life of a message

1. A producer sends `PUBLISH` for a queue.
2. The server reads the frame and decodes the command.
3. The router finds the target queue.
4. Storage appends an `ADD` record to the log (and fsyncs, depending on policy).
5. The queue enqueues the message.
6. The server replies `OK` to the producer. This reply is the promise that the message is safe,
   so it is sent only after step 4.
7. The dispatcher takes the message from the queue, marks it in flight (a deadline comes with
   ack timeouts), and delivers it to a consumer.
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
