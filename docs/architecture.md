# Architecture

Status: **in progress.** The wire protocol, the network server, the router, the queues, the
dispatcher, the write-ahead log with compaction and the client library are built, and
`pybroker serve` runs a durable broker that retries and dead-letters failed messages
and refuses publishes when it is full. Update this file as each piece
lands, and record any changed decision as an ADR in `docs/decisions/`.

## Components

| Component | Job | Talks to |
|---|---|---|
| Network server | Accepts connections, reads frames, writes replies | protocol, command handler |
| Command handler | Turns each command into router and dispatcher calls, and errors into `ERR` | server, router, dispatcher |
| Protocol | Frames and encodes commands | server |
| Router | Chooses the queue for a message | server, queues |
| Queues | Hold waiting and in-flight messages | router, storage, dispatcher |
| Storage | Write-ahead log, recovery, compaction | command handler, `serve` |
| Dispatcher | Delivers, tracks acks and ack timeouts, retries, dead letters | queues, server |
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

### Security

Decided in [ADR 0016](decisions/0016-tls-and-a-shared-token.md), with the helpers in
`src/pybroker/security.py`. With a certificate, asyncio wraps the port in TLS and nothing else changes. With
a token, `HELLO` must carry it. A client that has not been let in yet has 10 seconds and 16 KiB per frame,
and no command of its reaches the command handler.

Known gap: once let in, a client may stay silent or stall in the middle of a frame for ever. The number of
connections is limited, so this cannot grow without end.

## Router

Built in `src/pybroker/router.py`. It decides which queues a
message goes to and remembers which queue names exist. It holds no messages.

- `route(routing_key)` is for `PUBLISH`. The key is the queue name, so it returns one name,
  `("emails",)`.
- `match(topic)` is for `PUBLISH_TOPIC`. It returns every queue bound to a pattern that matches, each
  once. `bind` and `unbind` change the bindings. See [Topics](#topics-and-consumer-groups).
- `declare(name)` is for `SUBSCRIBE`, which always reads from exactly one queue.
- `restore(names, bindings)` is for start-up: the write-ahead log replay hands it every queue that
  still holds messages, and the bindings.

Unknown queues are created on first use, up to `BrokerConfig.max_queues`
([ADR 0004](decisions/0004-create-queues-on-first-use.md)). Past the cap, a new name raises
`QueueLimitError`, which the command handler sends as a non-fatal `QUEUE_LIMIT` error.

| Choice | Why | Cost |
|---|---|---|
| Create queues on first use | No setup step, no restart to add a queue | A typo creates a stray queue |
| Cap on the number of queues | A client cannot grow the broker without limit | Queues are not deleted yet, so the cap is permanent once reached |
| `restore` ignores the cap | Refusing a queue with stored messages would strand them | The count can exceed `max_queues` after a restart |
| Synchronous, no locks | No `await` between "is it new?" and "add it", so two tasks cannot both pass the cap | Must stay free of I/O; anything slow belongs elsewhere |
| Names not re-validated | `protocol.py` already checks them | The router trusts its callers |

**If the broker crashes**, the router's names and bindings are lost, and that is fine because it is
not the source of truth: the log is. Queues that held messages are rebuilt from the log through `restore`. Empty
queues disappear and are recreated by the next command that names them. If the crash comes after
a new name was added but before its message was stored, the producer never saw `OK` and retries.

### Topics and consumer groups

Decided in [ADR 0014](decisions/0014-topics-and-consumer-groups.md). `src/pybroker/topics.py` matches
a topic against a pattern.

```
                                  +-- orders.* --> queue "billing" --> worker 1 or worker 2
PUBLISH_TOPIC "orders.created" ---+
                                  +-- # ---------> queue "audit" ----> the audit log writer
```

A consumer group is a queue. Every group gets its own copy, with its own id, and the members of a
group share it. Retries, dead letters and limits then work for each group separately.

The copies are one `FANOUT` record in the log:

| Crash happens... | After a restart |
|---|---|
| Before or during the write of the `FANOUT` record | No queue has the message; the producer saw no `OK` |
| After it, before the `OK` | Every bound queue has it; a retry makes duplicates |
| After the `OK` for a `BIND` | The binding is still there |

`tests/crash/test_crash_topics.py` has a test for each row.

## Queues

Built in `src/pybroker/queues.py`. One `MessageQueue` per queue name, owned by the dispatcher,
holding
each message in exactly one of three places:

- **ready**: a first-in, first-out line of messages waiting for a consumer.
- **in flight**: messages handed to a consumer and not yet acked, looked up by id.
- **delayed**: messages waiting for a time: failed ones for their retry, and ones published with a
  delay for their due time.

| Operation | Moves a message | Used for |
|---|---|---|
| `put` | new -> back of ready | `PUBLISH`, and replaying the log at start-up |
| `take` | front of ready -> in flight, `attempt` + 1 | delivering |
| `ack` | in flight -> gone | `ACK`, and leaving for the dead-letter queue |
| `requeue` | in flight -> front of ready | disconnect |
| `delay` | in flight -> delayed | `NACK` with requeue, ack timeout |
| `put_delayed` | new -> delayed | `PUBLISH` with a delay |
| `release` | delayed -> front of ready (a retry) or back (never delivered) | the delay has passed |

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
The write-ahead log is: recovery puts back every message that has an `ADD` record and no `ACK`
record, in log order, with `attempt` set to the number of its `DELIVERED` records. In-flight
state is deliberately not saved, so after a restart every unacked message is ready again (the
"after delivery, before the consumer acks" row of the crash table below).

Limits on how much may wait are not enforced here but before a message is stored; see
[Backpressure](#backpressure).

## Command handler

Built in `src/pybroker/broker.py`: the `Broker` class is the `CommandHandler` the server runs
with. For each command it calls the router and then the dispatcher:

| Command | Does | Reply |
|---|---|---|
| `PUBLISH` | Reserve room (`limits.reserve`), `router.route`, give the message a new id, write `ADD` and wait, `dispatcher.publish` | `OK` with the id |
| `PUBLISH_TOPIC` | `router.match`, reserve room for every copy or none, write `FANOUT` and wait, `dispatcher.publish` each copy | `OK` with the number of copies |
| `BIND`, `UNBIND` | Change the router, write the record and wait | `OK` |
| `SUBSCRIBE` | `router.declare`, `dispatcher.subscribe` | `OK` |
| `ACK` | `dispatcher.ack`, write `ACK` and wait | `OK` |
| `NACK` | `dispatcher.nack`; without requeue, wait for the `MOVE` (or `ACK`) record | `OK` |

`QueueLimitError`, `BindingLimitError`, `QueueFullError` and `UnknownMessageError` become a non-fatal `ERR` with the command's `rid`.
They are raised before anything is stored, so "failed" is the whole truth and the connection
carries on. Any other exception, including a failed log (`StorageError`), propagates, so the
server closes the connection without a reply.

**Where the log is written** ([ADR 0009](decisions/0009-write-ahead-log.md)). The `ADD` record is
durable before the message is queued, so a consumer never works on a message a crash could still
erase, and before the `OK`, because that is what the `OK` promises. For `ACK`, the dispatcher
runs first: it refuses an ack from a connection that does not hold the message, and an `ACK`
record written for such an ack would delete someone else's message at the next recovery. The
dispatcher calls back for every message it sends, and the handler appends a `DELIVERED`
record without waiting.

The handler sees the log through a small `Log` protocol (`write`, `delivered`, `moved`, `flush`), so its unit
tests use a fake and need no disk.

## Stats

`src/pybroker/stats.py` holds the counters and formats them for `pybroker stats`. The command handler
counts each event and answers `STATS` with a snapshot
([ADR 0015](decisions/0015-stats-command.md)). The broker only counts; a reader who wants a rate asks
twice. A crash resets the totals to zero, which loses nothing anyone relies on. Queue lengths are read
from the queues themselves, so they are right again as soon as recovery is done.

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
moves the message to the dead-letter queue; and a second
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
something while those connections exist, and a crash ends all of them. After a restart every
unacked message is simply ready again, from the log. A consumer that crashes is handled live by
`disconnect`.

| Crash happens... | Client saw | After a restart |
|---|---|---|
| During `PUBLISH`, before `OK` | No reply | Not stored, or stored if the `ADD` was written; a retry may duplicate it |
| After `OK`, before delivery | `OK` | Replayed and delivered |
| In an outbox, not yet sent | Nothing | Replayed; the consumer never saw it, so no duplicate |
| `DELIVER` sent, not yet acked | The message | Delivered again with `attempt` + 1 (the at-least-once duplicate); an old ack gets `UNKNOWN_MESSAGE` |
| `ACK` received, before `OK` | No reply | Gone if the `ACK` record was written, else delivered again |

Known gaps:

- **No order across consumers.** Each consumer sees its messages in queue order; with several
  consumers, or after a requeue, there is no overall order.
- **No `UNSUBSCRIBE`.** A subscription ends only when its connection does.

### Retries and dead letters

The rules are in `src/pybroker/retries.py` (pure functions) and
[ADR 0011](decisions/0011-retries-and-dead-letters.md); the dispatcher applies them.

| What happened | Then | On the last attempt |
|---|---|---|
| `NACK` with requeue | Retry after 1, 2, 4, ... s (at most 60) | Dead-letter queue |
| No answer within the ack timeout (30 s) | Same; the connection stays open and a late `ACK` gets `UNKNOWN_MESSAGE` | Dead-letter queue |
| The connection ended | Requeued at once | Dead-letter queue |
| The connection ended before the message was sent | Requeued at once, attempt not counted | Requeued |
| `NACK` without requeue | Dead-letter queue at once | Dead-letter queue |
| A client reads nothing for the whole ack timeout | Its connection is closed | As for an ended connection |

The dead-letter queue of `orders` is `orders.dlq`. It is an ordinary queue to subscribe to, except
that its messages are retried without limit and `NACK` without requeue deletes them.

The ack timer starts when the `DELIVER` is written, not when the message joins the outbox, so a
message cannot use up its attempts without being sent.

| Crash happens... | After a restart |
|---|---|
| While a message waits for its retry | Ready at once; the attempt count carries on |
| Moved in memory, `MOVE` not yet written | Still on its own queue. If its attempts are used up, start-up moves it again |
| `MOVE` written, before `OK` | On the dead-letter queue only |
| On the last attempt, not yet acked | Start-up moves it to the dead-letter queue, so crashes cannot reset the limit |

`tests/crash/test_crash_retries.py` has a test for each row.

| Choice | Why | Cost |
|---|---|---|
| One `MOVE` record | A crash cannot leave the message on both queues or on neither | A new record type |
| Disconnects count as attempts | A message that crashes its consumers must stop somewhere | Messages that were only buffered count too |
| Delays kept in memory only | No extra record per retry | A restart retries early |
| One timer per sent message | Simple and exact; `asyncio` keeps them in a heap | A timer object per unacked message |

Known gap: the reason for a dead letter is only in the broker's log output.

### Delayed messages

`client.publish("emails", body, delay=600)` stores the message now and delivers it no earlier than
ten minutes later ([ADR 0013](decisions/0013-delayed-messages.md)). The broker turns the delay into
a due time and writes it into the `ADD` record. The message then waits in the queue's delayed
table with an event-loop timer, and joins the back of the line when it fires.

| Crash happens... | After a restart |
|---|---|
| Before the `ADD` is durable | Nothing was stored; the producer saw no `OK` |
| While the message waits | It waits for what is left: the due time is a moment, not a duration |
| And the broker is down past the due time | Ready at once |

`tests/crash/test_crash_delayed.py` covers the last two rows.

### Backpressure

Two limits keep the broker's memory bounded. **Prefetch** limits what the broker sends a consumer.
**`Limits`** in `src/pybroker/backpressure.py` limits what producers can pile up: messages per
queue (`max_queue_messages`) and bytes in total (`max_pending_bytes`). Past either, `PUBLISH` gets
the non-fatal error `QUEUE_FULL` and nothing is stored
([ADR 0012](decisions/0012-refuse-publishes-when-full.md)).

Refusing is better than pausing the connection. Commands on a connection are handled in order, so a
paused publish would hold up the `ACK`s behind it, and acks are what makes room.

Room is reserved before the log write and given back if the write fails. Recovered messages and
moves to a dead-letter queue always count and are never refused.

A refused publish is safe to repeat, because nothing happened:

```python
delay = 0.1
while True:
    try:
        await client.publish("emails", body)
        break
    except QueueFullError:
        await asyncio.sleep(delay)  # or slow down whatever produces the messages
        delay = min(delay * 2, 5)
```

**If the broker crashes**, the counts are lost and rebuilt from the recovered messages, so a full
broker comes back full. It never drops a stored message to get under a limit.

Known gaps: the byte limit counts JSON, and nested bodies use several times that in memory (measured
in ADR 0012); a dead-letter queue nobody reads uses up the limit.

## Storage: the write-ahead log

Built in `src/pybroker/storage.py`; the decisions are in
[ADR 0009](decisions/0009-write-ahead-log.md). Every change that must survive a crash is appended
to a log before it is acknowledged, and start-up replays the log to rebuild the queues.

```
data/
  LOCK                          held by the running broker
  wal/00000000000000000001-00000000000000000006.seg  compacted: what is still live from 1 to 6
  wal/00000000000000000007.seg  sealed: full, fsynced, never written again
  wal/00000000000000000008.seg  active: appended to
```

One log serves every queue, split into segments of about `segment_bytes`. A new segment starts
when one is full and on every start. Each record is:

```
| length 4B | type 1B | CRC32(length, type) 4B | CRC32(payload) 4B | payload: JSON |
```

| Record | Payload | Written when | Waits for the disk? |
|---|---|---|---|
| `ADD` | `id`, `queue`, `body`, and `due` if delayed | `PUBLISH`, before the message is queued and before `OK` | per the fsync policy |
| `ACK` | `id` | `ACK`, or `NACK` without requeue on a dead-letter queue, after the dispatcher accepted it, before `OK` | per the fsync policy |
| `DELIVERED` | `id` | each time the message is sent to a consumer | no: best effort |
| `FANOUT` | `topic`, `body`, `copies` (id to queue) | `PUBLISH_TOPIC`, before any copy is queued and before `OK` | per the fsync policy |
| `BIND`, `UNBIND` | `queue`, `pattern` | before their `OK` | per the fsync policy |
| `MOVE` | `id`, `queue` | the message goes to its dead-letter queue | only for `NACK` without requeue, before `OK` |

**How a record becomes durable.** `append` runs on the event loop: it encodes the record, adds it
to an in-memory batch and returns a sequence number, without blocking. One writer task hands the
whole batch to a worker thread, which writes it, fsyncs if the policy says so, and seals the
segment if it is full. Commands then wait for their sequence number. Records that arrive while a
batch is being written and fsynced go into the next batch and share its fsync: group commit, with
no added delay.

**Recovery**, before the server listens: take the lock; read every segment in order; keep each
`ADD` that has no `ACK`, in log order, with `attempt` = its `DELIVERED` count; delete segments
that hold no records; `Router.restore` the queue names and `Dispatcher.restore` the messages.

At the first bad record (incomplete, a wrong checksum, or a length past the end of the file),
recovery looks for a good record after it. JSON payloads never contain a raw byte below 0x20, and
a valid header always does, so a good record cannot hide inside a torn one.

| Where the bad record is | Good record after it? | Meaning | Recovery |
|---|---|---|---|
| Last segment | No | Torn tail: the broker died while writing | Cut it off, fsync, log a warning, carry on |
| Last segment | Yes | Corruption: a crash cannot cause this | Refuse to start (exit 2), change nothing |
| A sealed segment | Any | Corruption: it was fsynced before the next segment existed | Refuse to start (exit 2), change nothing |

A write or fsync that fails puts the log in a failed state: waiting commands get no reply, and the
broker stops (exit 1). The fsync is not retried, because the OS may already have dropped the
data, and a retry that "succeeds" would hide the loss.

| Choice | Why | Cost |
|---|---|---|
| One log for all queues | One fsync covers a batch from any number of queues | Compaction must copy live records rather than delete a queue's file |
| Segments | Compaction rewrites sealed files nobody writes to; Windows cannot replace an open file | More files; recovery must read them in order |
| Two checksums per record | The header checksum makes the length trustworthy, and makes scanning for a later good record cheap | 13 bytes per record |
| Refuse to start on corruption | Skipping could silently drop messages producers were told are safe | A human must look; there is no repair tool yet |
| `DELIVERED` best effort | Attempt counts survive restarts without an fsync per delivery | A crash can leave a count one or two low |
| `ACK` waits for the disk under `always` | Every `OK` means "on disk", so an acked message never comes back | One more fsync wait per message; group commit shares it |
| All file work in one worker thread | The event loop never waits on the disk; the files need no locks | A write can queue behind an fsync that is already running |
| `LOCK` file | Two brokers on one log would corrupt it | None worth noting; the OS releases it when the process dies |

**If the broker crashes**, the crash table below says what happens at each step. Every row has a
test in `tests/crash/`, which runs `pybroker serve` as a subprocess. A test kills it either from
outside (`kill()`, when the test knows the exact step) or from inside, with a failpoint:
`PYBROKER_FAILPOINT=publish.after_add` makes the broker call `os._exit(77)` at that exact step, on
any OS. The `wal.powerloss` failpoint also cuts the log back to its last fsync, to show what each
fsync policy keeps after a power cut.

Known gaps:

- **Compaction rewrites every live message each time** (see below).
- **No repair tool** for a corrupt log.
- **Recovery reads each segment whole** into memory (tens of MiB at most).
- **Under `always`, one producer's rate is bounded by fsync latency**, because each connection has
  one command in flight. Many producers share fsyncs.

### Compaction

Built in `src/pybroker/compaction.py`; the decisions are in
[ADR 0010](decisions/0010-log-compaction.md). Without it the log grows forever, even when every
queue is empty.

Once `compact_after_segments` (default 4) files are sealed, a `Compactor` rewrites all of them,
in a worker thread, into one file holding only what is still live: each `ADD` with no `ACK` in
those files, in log order, followed by its `DELIVERED` records so attempt counts survive. Every
`ACK` is dropped with the `ADD` it cancels. The active segment is never touched, so publishes
carry on while it runs.

An `ADD` is dropped only if its `ACK` is in one of the sealed files being compacted, which are
already fsynced. Compaction never looks at the queues in memory: an `ADD` can be on disk while
its publish is still waiting for the fsync and not yet queued, and dropping it would lose a
message whose `OK` is about to go out.

| Step | A crash after it leaves | Recovery |
|---|---|---|
| 1. Write `A-K.seg.tmp`, fsync it | A whole or torn `.tmp` file, inputs untouched | Deletes the `.tmp`; the inputs are the log |
| 2. Rename to `A-K.seg`, fsync the directory: **the commit** | Output and all inputs | The output's range covers the inputs, so they are deleted |
| 3. Delete the inputs, fsync the directory | Output and some inputs | Same |

A compaction that fails (a full disk, say) is logged and tried again at the next seal: before
the commit the inputs are untouched, after it recovery finishes the clean-up.

| Choice | Why | Cost |
|---|---|---|
| Only sealed files | They are never written again, so no lock with the writer is needed | An `ACK` in the active segment keeps its `ADD` until the next compaction |
| Liveness from the files, not memory | No race with a publish whose `ADD` is on disk but not yet queued | Acked messages linger one compaction longer |
| Output named for its range (`A-K.seg`) | After a crash, the names alone say which files are obsolete | Recovery must check ranges for overlaps |
| Rename as the commit point | `os.replace` is atomic on POSIX and Windows | The directory must be fsynced too (not possible on Windows, where NTFS journals it) |
| Rewrite everything sealed | Simple; one output file | Write amplification with a large backlog |

**If the broker crashes** during compaction, the table above says what recovery does.
`tests/crash/test_crash_compaction.py` kills the broker at each step (failpoints
`compact.torn_temporary`, `compact.before_commit`, `compact.after_commit`,
`compact.while_deleting`) while a workload publishes and acks, and checks that every message that
got an `OK` and was not acked is still there and no acked message came back.
`tests/test_compaction.py` checks that compacting never changes what recovery returns, for random
histories.

## Replication

Built in `src/pybroker/replication.py`; the decisions are in [ADR 0017](decisions/0017-replication.md).

```
producer --PUBLISH--> primary --R: log records--> follower
                        | fsync                      | fsync
producer <-----OK-----  +  <------A: sequence no.----+
```

The log calls the `ReplicationHub` for each record it appends, and the hub queues it for each follower. The
broker writes through a `ReplicatedLog`, whose `write` returns only when the record is on this disk and on those
of `--replicas N` followers. A follower goes on appending while its fsync runs, and acknowledges separately, so
one fsync there covers many publishes: group commit works across the network too.

A snapshot must match one exact position in the log. The hub keeps a `LogState` (the structure recovery and
compaction use) up to date with every record, and copies it between two events on the event loop.

To fail over:

1. Make sure the old primary is stopped. This is the step that only a person can do.
2. Start the follower without `--follow`. It recovers its log, adds one to the term and serves clients.
3. Point the clients at it.
4. Start the old primary with `--follow` and the new address. Whatever it had not replicated is discarded;
   with `--replicas 1` or more, no producer had an `OK` for any of it.

| Crash happens... | Result |
|---|---|
| Primary, before a follower has the record | No `OK` was sent. The message may be lost or stored, as with any crash |
| Primary, after the `OK` | Every confirmed message is on the follower |
| Primary, after the `OK` for an `ACK` that had not been sent yet | The message is delivered again after a failover |
| Follower, while following | The primary refuses publishes until one is in sync again |
| Follower, while receiving a snapshot | It still has its old log, whole, and starts again |
| Follower, between the rename and deleting the old files | It has the new log; recovery deletes the old files |

`tests/crash/test_crash_replication.py` kills a follower at both of the last two steps. It also kills a primary
under load, promotes its follower, and lets the old primary rejoin, over and over.

Known gaps: failover is manual; a reconnect copies everything again; two brokers promoted by mistake are not
detected.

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
done). `attempt > 1` means it was delivered before, but `attempt == 1` does not prove it was not:
the broker records deliveries best effort, so a crash can make a count come out low.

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
| `QueueFullError` | Refused: the broker is full; nothing happened | Wait and publish again; no duplicate possible |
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
| Broker, after the `OK` for `PUBLISH` | The id | Replayed from the log after a restart |
| Broker, consumer holding messages | Iteration raises; `ack` raises | Buffered ones are dropped. All of them are redelivered after a restart, including work already done |
| Broker, `ACK` sent, no `OK` | `OutcomeUnknownError` | Acked or redelivered; idempotency covers both |
| Client process, after `PUBLISH` was written | Nothing (dead) | It may be stored; a restarted application may publish it again |
| Client process, holding unacked messages | Nothing (dead) | The OS closes the socket; the broker requeues them for other consumers with `attempt` + 1 |
| Client machine or network dies | Nothing | No FIN reaches the broker, so it keeps the messages until their ack timeout |

Known gaps:

- **No producer de-duplication.** A retried `PUBLISH` can store a message twice. The producer
  `id` on `PUBLISH` is reserved for this and not exposed by the client until the broker uses it.
- **No sync wrapper, no automatic reconnect.**

## Life of a message

1. A producer sends `PUBLISH` for a queue.
2. The server reads the frame and decodes the command.
3. The router finds the target queue.
4. Storage appends an `ADD` record to the log, and the handler waits until it is durable
   (fsynced, under the default policy).
5. The queue enqueues the message.
6. The server replies `OK` to the producer. This reply is the promise that the message is safe,
   so it is sent only after step 4.
7. The dispatcher takes the message from the queue, marks it in flight, starts
   its ack timer, appends a `DELIVERED` record without waiting, and delivers it to a consumer.
8. The consumer sends `ACK`. The queue forgets the message, storage appends an `ACK` record, and
   the `OK` is sent once that is durable.

## Delivery guarantee

At-least-once. A message is never lost once the producer has seen `OK`, but it can be delivered
more than once. Consumers must handle a repeat safely. See
[ADR 0001](decisions/0001-at-least-once-delivery.md).

## What happens if the broker crashes at each step

This table is the heart of the design. Every row has a crash test in
`tests/crash/test_crash_recovery.py` (run them with `pytest -m crash`).

| Crash happens... | What the producer or consumer saw | What happens after restart | Test |
|---|---|---|---|
| Before the `ADD` record is written | No `OK` | Nothing was stored. The producer retries. No loss. | `test_crash_before_the_add_is_written` |
| During the `ADD` write (half-written record) | No `OK` | The last record is torn; recovery cuts it off. Same as above. | `test_crash_during_the_add_write` |
| After `ADD` is written, before `OK` is sent | No `OK` | The message is replayed into the queue. If the producer retries, there is a duplicate. Producer-supplied message ids can let the broker drop it. | `test_crash_after_the_add_is_durable_before_the_ok` |
| After `OK`, before delivery | `OK` | The log replay puts the message back in the queue. Delivered normally. | `test_crash_after_the_ok_before_delivery` |
| After delivery, before the consumer acks | Message received | No `ACK` record exists, so the message is queued again and delivered again, with `attempt` + 1. This is the at-least-once duplicate. | `test_crash_after_delivery_before_the_ack` |
| After the consumer finishes, before `ACK` reaches the broker | Work done, ack lost | Same as the row above. Consumers must be idempotent. | same test: the broker cannot tell the two apart |
| After the `ACK` record is written, before its `OK` | No reply to the ack | The message is gone for good. | `test_crash_after_the_ack_record_before_its_ok` |
| After the `OK` for `ACK` | Ack accepted | The message is gone for good. | `test_crash_after_the_ok_for_an_ack` |

These tests kill the broker at steps chosen by hand. `tests/crash/test_random_kills.py` covers the steps
nobody thought of: it kills a busy broker at random moments, over and over on the same data directory,
with random fsync policies and constant compaction. At the end, every message with an `OK` must have
been acked or still be there, and no message whose ack got an `OK` may have come back. It prints its
seed, and `PYBROKER_KILL_ROUNDS` makes it run longer.

## The fsync trade-off

A write the operating system has accepted may still sit in a memory buffer, not yet on the disk.
That buffer survives the broker's process dying, but not the machine losing power.

| Policy (`--fsync`) | `OK` sent after | Survives a broker crash | Survives a power cut |
|---|---|---|---|
| `always` (default) | fsync | yes | yes |
| `batch` | the write to the OS; fsync within `fsync_interval_seconds` (5 ms) | yes | may lose up to one interval of acknowledged messages |
| `never` | the write to the OS; fsync only when a segment is sealed or the broker stops | yes | may lose whatever the OS had not flushed. For benchmarks only |

`test_power_loss_with_fsync_always_loses_nothing_acknowledged` and
`test_power_loss_with_fsync_batch_can_lose_acknowledged_messages` show the difference.

The benchmark numbers in the README must always state which policy was used.

## Open questions

- De-duplication window for producer-supplied message ids. The protocol already accepts an
  optional `id` on `PUBLISH` ([ADR 0002](decisions/0002-wire-protocol-v1.md)); the broker does
  not use it yet.
- Whether consumers pull or the broker pushes (draft assumes push with a prefetch limit).
