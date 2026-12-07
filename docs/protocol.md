# Wire protocol (draft)

Status: **draft.** Finalise when the network layer is built, and change it only through an ADR.

## Framing

TCP is a stream of bytes with no built-in message boundaries, so every message is a frame:

```
+----------------------+---------------------------+
| 4 bytes: body length | body: UTF-8 JSON object   |
| (big-endian)         |                           |
+----------------------+---------------------------+
```

- The receiver reads 4 bytes, then reads exactly that many more bytes, then decodes.
- A maximum frame size (proposed: 1 MiB) is enforced before reading the body, so a bad client
  cannot make the broker allocate huge buffers.
- A frame that is not valid JSON, or not an object, gets an `ERR` reply.

## Client to broker

| Command | Fields | Reply |
|---|---|---|
| `PUBLISH` | `queue`, `body`, optional `id` | `OK` with the message `id`, or `ERR` |
| `SUBSCRIBE` | `queue`, `prefetch` | `OK`, then `DELIVER` frames arrive |
| `ACK` | `id` | `OK` |
| `NACK` | `id`, `requeue` (true or false) | `OK` |

Example:

```json
{"cmd": "PUBLISH", "queue": "emails", "body": {"to": "asha"}}
```

## Broker to client

| Frame | Fields | Meaning |
|---|---|---|
| `OK` | command-specific | The command succeeded. For `PUBLISH`, the message is safely stored. |
| `ERR` | `code`, `message` | The command failed. The connection stays open unless the error is fatal. |
| `DELIVER` | `queue`, `id`, `body`, `attempt` | A message for a subscribed consumer. Must be answered with `ACK` or `NACK`. |

## Open questions

- Binary bodies: JSON cannot carry raw bytes. Options are base64 or a second frame type.
- Protocol version handshake on connect.
- Whether replies carry a request id so a client can have several commands in flight.
