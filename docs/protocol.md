# Wire protocol, version 1

Status: **v1.** Framing, encoding and validation are implemented in `src/pybroker/protocol.py`,
and the connection rules (handshake, errors, disconnects) in `src/pybroker/server.py`. Change
this protocol only through an ADR; the decisions behind it are in
[ADR 0002](decisions/0002-wire-protocol-v1.md) and [ADR 0003](decisions/0003-hello-required.md).

## Framing

TCP is a stream of bytes with no built-in message boundaries, so every message is a frame:

```
+----------------------+---------------------------+
| 4 bytes: body length | body: UTF-8 JSON object   |
| (big-endian)         |                           |
+----------------------+---------------------------+
```

- The receiver reads exactly 4 bytes, then exactly that many more, then decodes. A frame split
  across several TCP packets is reassembled; several frames in one packet are separated.
- Until `HELLO` has succeeded, the limit is 16 KiB.
- The length counts the body only. It must be at least 1 and at most `max_frame_bytes`
  (default 1 MiB, set in `BrokerConfig`). The limit is checked **before** the body is read, so a
  client cannot make the broker allocate a huge buffer by lying in the header.
- The stream ending between frames is a normal disconnect. The stream ending partway through a
  frame means the peer died mid-write: the partial frame is discarded, never half-used.

With TLS turned on, the same frames travel inside a TLS connection, and the port accepts nothing else.

## Message format

Every body is a JSON object with a `cmd` field naming the message. Encoding is compact UTF-8
(`{"cmd":"ACK","rid":7,"id":"m1"}`), and non-ASCII text is sent as UTF-8, not `\u` escapes.

### Request ids

Every command from a client carries `rid`, an integer from 0 to 2^63-1 chosen by the client.
The broker copies it into the `OK` or `ERR` that answers the command. This lets a client match
replies to commands even when several commands are in flight or `DELIVER` frames arrive in
between. The broker does not require rids to be unique; that is the client's business.

### Client to broker

| Command | Fields | Success reply |
|---|---|---|
| `HELLO` | `rid`, `version` (must be `1`), optional `token` | `OK` with `version` |
| `PUBLISH` | `rid`, `queue`, `body`, optional `id` and `delay_ms` (0 to 31536000000) | `OK` with the message `id` |
| `SUBSCRIBE` | `rid`, `queue`, `prefetch` (1 to 65535) | `OK`, then `DELIVER` frames arrive |
| `ACK` | `rid`, `id` | `OK` |
| `NACK` | `rid`, `id`, `requeue` (`true` or `false`) | `OK` |
| `PUBLISH_TOPIC` | `rid`, `topic`, `body`, optional `delay_ms` | `OK` with `queues`, the number of copies stored |
| `BIND` | `rid`, `queue`, `pattern` | `OK` |
| `UNBIND` | `rid`, `queue`, `pattern` | `OK` |
| `STATS` | `rid` | `OK` with `stats`, an object described below |
| `REPLICATE` | `rid`, `term`, optional `cluster` | `OK`, then the connection carries the log (see [Replication](#replication)) |

- `HELLO` must be the first command on a connection. It is how a future version 2 broker and a
  version 1 client find out they cannot talk, instead of misreading each other. Any other command
  sent first gets a fatal `HELLO_REQUIRED`. Repeating `HELLO` is harmless and gets `OK` again.
- The broker handles one command per connection at a time, so replies come back in the order the
  commands were sent.
- `body` can be any JSON value: object, array, string, number, boolean or `null`. Raw bytes are
  not supported in v1; a client can base64-encode them into a string.
- `id` on `PUBLISH` is an optional producer-chosen message id. It is validated and passed through
  but not yet used. It exists so the broker can later drop duplicates caused by producer retries
  (see the crash table in `architecture.md`) without a protocol change.
- `delay_ms` on `PUBLISH` holds the message back. The `OK` still comes as soon as it is stored, and it
  is delivered no earlier than that many milliseconds later, even if the broker restarts in
  between ([ADR 0013](decisions/0013-delayed-messages.md)).
- The `OK` for `PUBLISH` is the promise that the message is safely stored: its record is in the
  write-ahead log, fsynced under the default `--fsync always`. The `OK` for `ACK` (and for
  `NACK` without requeue) means the same for the ack: the message will not return to its queue,
  even after a crash. `--fsync batch` and `never` weaken both to "written to the operating
  system", which survives a crash of the broker but not a power cut
  ([ADR 0009](decisions/0009-write-ahead-log.md)).
- The `id` in the `OK` for `PUBLISH` is chosen by the broker, not the producer, and is unique
  across all queues. `DELIVER`, `ACK` and `NACK` use it
  ([ADR 0005](decisions/0005-broker-assigned-message-ids.md)).

- `SUBSCRIBE` delivers messages round-robin among the queue's subscribers, never more than
  `prefetch` unacked to one subscription at a time. Its `OK` always arrives before the first
  `DELIVER` for it. Sending `SUBSCRIBE` again for the same queue on the same connection only
  changes the prefetch. A subscription ends when its connection does; every message it held and
  had not acked is then delivered again, with `attempt` one higher.
- `ACK` and `NACK` are accepted only from the connection the message was delivered to
  ([ADR 0006](decisions/0006-delivery-and-ack-rules.md)).
- `NACK` with `requeue: true` delivers the message again after a delay that doubles with each
  attempt. With `requeue: false`, or when its attempts are used up, the message moves to the
  dead-letter queue `<queue>.dlq`, an ordinary queue. `requeue: false` on a dead-letter queue
  deletes the message ([ADR 0011](decisions/0011-retries-and-dead-letters.md)).
- `BIND` copies every later message whose topic matches `pattern` to `queue`. A topic is 1 to 16 words
  from `A-Z a-z 0-9 _ -`, joined by dots. In a pattern, the word `*` matches exactly one word and `#`
  any number, also none. `PUBLISH_TOPIC` stores all copies or none. With no matching binding it gets
  `OK` with `queues: 0`, and the message is dropped. Binding or unbinding twice is harmless
  ([ADR 0014](decisions/0014-topics-and-consumer-groups.md)).
- A message not answered within the broker's ack timeout is taken back and delivered again, perhaps
  to another connection. A late `ACK` or `NACK` then gets `UNKNOWN_MESSAGE`. A connection that
  reads nothing for that long is closed.

Example:

```json
{"cmd": "PUBLISH", "rid": 1, "queue": "emails", "body": {"to": "asha"}}
```

### Broker to client

| Message | Fields | Meaning |
|---|---|---|
| `OK` | `rid`, plus `id` (for `PUBLISH`), `version` (for `HELLO`) `queues` (for `PUBLISH_TOPIC`) or `stats` (for `STATS`) | The command succeeded. |
| `ERR` | `rid` (or `null`), `code`, `message`, `fatal` | The command failed. See below. |
| `DELIVER` | `queue`, `id`, `body`, `attempt` (starts at 1), and `topic` if it was published to one | A message for a subscriber. Answer with `ACK` or `NACK`. Has no `rid`: it answers no command. |

### The `stats` object

| Field | Meaning |
|---|---|
| `uptime_seconds` | Since the broker started. If it went down, the broker restarted and the totals began again at 0 |
| `pending_bytes`, `max_pending_bytes` | What the messages held count for, and the limit |
| `queue_count`, `binding_count` | How many exist |
| `replicas` | Followers in sync |
| `totals` | Since start-up: `published` (one per copy), `delivered`, `redelivered`, `acked`, `dead_lettered`, `refused` |
| `queues` | Up to 1000 objects, most messages first: `name`, `ready`, `in_flight`, `delayed`, `consumers` |

New fields may be added, so a reader should ignore ones it does not know
([ADR 0015](decisions/0015-stats-command.md)).

## Validation

Decoding is strict. A message that breaks any of these rules is rejected:

- The body must be valid UTF-8 and valid JSON, and must be an object.
- No duplicate keys, at any depth. Different parsers resolve duplicates differently, so
  `{"queue":"a","queue":"b"}` could mean different things to different components.
- No `NaN`, `Infinity` or numbers too large to be a finite float (for example `1e999`). Python's
  `json` module accepts these by default; standard JSON does not.
- No string holding half of a surrogate pair (`"\ud800"`): it is no character and has no UTF-8 form.
- Every required field is present and there are no unknown fields, so a typo like `"requeu"`
  is an error instead of being silently ignored.
- Integers must be real integers: `1.0` and `true` are refused where an integer is expected.
  (In Python `True` counts as an int, so this needs an explicit check.)
- Booleans must be `true` or `false`, not `0` or `1`.
- Queue names and message ids are 1 to 255 characters from `A-Z a-z 0-9 . _ -`, and cannot be
  made only of dots. Queue names may one day become file names, so `..` and `/` must never get
  through.

## Errors

`ERR` carries a machine-readable `code`, a human-readable `message`, and `fatal`.

| Code | Fatal | When |
|---|---|---|
| `BAD_FRAME` | yes | The frame length is 0. |
| `FRAME_TOO_LARGE` | yes | The frame length is over `max_frame_bytes`. |
| `UNSUPPORTED_VERSION` | yes | `HELLO` asked for a version the broker does not speak. |
| `AUTH_FAILED` | yes | The broker requires a token and `HELLO` had none or a wrong one ([ADR 0016](decisions/0016-tls-and-a-shared-token.md)). |
| `HELLO_TIMEOUT` | yes | The client did not complete a `HELLO` in time (10 s by default). |
| `TOO_MANY_CONNECTIONS` | yes | The broker already serves `max_connections` clients. |
| `HELLO_REQUIRED` | yes | A command other than `HELLO` came first. It was not carried out. |
| `BAD_JSON` | no | The body is not UTF-8, not JSON, not an object, or breaks a JSON rule above. |
| `UNKNOWN_COMMAND` | no | `cmd` names no known command. |
| `BAD_FIELD` | no | A field is missing, unknown, of the wrong type, or out of range. |
| `QUEUE_LIMIT` | no | `PUBLISH` or `SUBSCRIBE` named a new queue, but `max_queues` queues already exist. The command was not carried out ([ADR 0004](decisions/0004-create-queues-on-first-use.md)). |
| `BINDING_LIMIT` | no | `BIND` would pass `max_bindings`. Nothing was changed. |
| `NOT_ENOUGH_REPLICAS` | no | Too few followers are in sync to confirm a `PUBLISH`, `PUBLISH_TOPIC`, `BIND` or `UNBIND`. Nothing was stored ([ADR 0017](decisions/0017-replication.md)). |
| `REPLICATION_OFF` | yes | `REPLICATE` was sent to a broker started without `--replicas`. |
| `WRONG_CLUSTER`, `STALE_PRIMARY` | yes | The follower's data belongs to another cluster, or is newer than this broker's. |
| `QUEUE_FULL` | no | `PUBLISH` would take its queue past `max_queue_messages` or the broker past `max_pending_bytes`. Nothing was stored, so repeating it later is safe ([ADR 0012](decisions/0012-refuse-publishes-when-full.md)). |
| `UNKNOWN_MESSAGE` | no | `ACK` or `NACK` named a message that is not in flight to this connection: unknown, already acked, never delivered, or delivered to another connection ([ADR 0006](decisions/0006-delivery-and-ack-rules.md)). The command was not carried out. |

Later components will add their own codes.

**Fatal versus non-fatal.** A framing error means the broker can no longer tell where the next
frame starts, so the only safe move is to send `ERR` with `fatal: true` and close the
connection. After a fatal `ERR` the broker stops sending, discards incoming bytes for up to a
second, and then closes, because closing with unread input would reset the connection and could
destroy the `ERR` on its way. A content error means one frame was bad but the frame boundaries are intact, so the
broker replies `ERR` and the connection carries on. An unsupported version is fatal because
nothing else on the connection could be understood.

`rid` in `ERR` is the request id of the failed command when it could be read, and `null` when it
could not (for example, the body was not JSON).

## Replication

Only brokers use this. After the `OK` for `REPLICATE` the frames are no longer JSON: the first byte is the
kind of frame. Sequence numbers are 8 bytes, big-endian. Log records have the format described in
`architecture.md`.

| From | First byte | Then |
|---|---|---|
| Primary | `H` | JSON with `cluster` and `term`. Always first |
| Primary | `S` | Log records: a part of the snapshot |
| Primary | `E` | A sequence number: the snapshot is complete and holds everything up to it |
| Primary | `R` | The sequence number of the last record, then new log records |
| Primary | `P` | Nothing: a ping, after 3 s without other frames |
| Follower | `A` | A sequence number: everything up to it is on the follower's disk. Answers `E`, `R` and `P` |

A side that hears nothing for 15 s closes the connection.

## Disconnects and crashes

- If the connection drops before a client sees the reply to a command, the outcome of that
  command is unknown: it may or may not have been applied. The client retries it. For `PUBLISH`
  that can create a duplicate, which is allowed under at-least-once delivery
  ([ADR 0001](decisions/0001-at-least-once-delivery.md)); producer `id`s will later let the
  broker drop it.
- If something goes wrong inside the broker while it handles a command (a bug, or the disk
  failing under the write-ahead log), it logs the error and closes the connection **without a
  reply**. The command may have partly happened, so the outcome
  is unknown, exactly as in the case above. A broker shutting down does the same to commands it
  has not finished.
- A half-received frame from a client that died is discarded, so a half-sent `PUBLISH` is never
  stored.
- Request ids are what make this workable: after a disconnect, the client knows exactly which
  commands never got an `OK`.

## Not in v1

- Binary bodies (use base64 inside a JSON string for now).
- Using producer `id`s for de-duplication (accepted on the wire, not acted on yet).
