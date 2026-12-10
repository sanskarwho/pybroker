# 0002. Wire protocol v1

- Status: Accepted
- Date: 2026-12-10

## Context

The draft protocol (length-prefixed JSON frames) left three questions open: how to carry binary
bodies, whether to have a version handshake, and whether replies carry a request id. These have
to be settled before the server and client library are built, because changing the wire format
afterwards breaks every existing client. Separately, Python's `json` module is lenient in ways
that matter for a protocol (it accepts `NaN`, keeps the last of two duplicate keys, and treats
`True` as an integer), so we also need a rule for how strictly input is checked.

The framing itself does not change: a 4-byte big-endian length followed by a UTF-8 JSON object.

## Decision

1. **Request ids.** Every client command carries `rid`, an integer chosen by the client, and the
   broker copies it into the `OK` or `ERR` that answers it. `DELIVER` has no `rid`.
2. **Version handshake.** A connection starts with `HELLO {"version": 1}`. An unsupported
   version is a fatal error.
3. **Bodies are any JSON value.** No raw bytes in v1.
4. **Strict validation.** Unknown fields, duplicate keys, non-finite numbers, booleans used as
   integers, and unsafe queue names are all rejected.
5. **Optional producer `id` on `PUBLISH`.** It follows the same rules as queue names. It is
   validated and passed through but not used yet.
6. **Fatal versus non-fatal errors.** Framing errors (`BAD_FRAME` for a zero length,
   `FRAME_TOO_LARGE` over 1 MiB) and `UNSUPPORTED_VERSION` close the connection. Content errors
   (`BAD_JSON`, `UNKNOWN_COMMAND`, `BAD_FIELD`) get an `ERR` and the connection stays open.

## Alternatives considered

- **No request ids; replies come back in order.** Simpler, but a subscribed connection receives
  `DELIVER` frames between replies, and after a disconnect the client cannot tell which commands
  were answered. Matching by position also breaks as soon as a client pipelines commands.
- **No handshake; add one later.** Adding a handshake later is itself a breaking change, because
  old clients will not send it. It costs one round trip per connection now.
- **A version number in every frame.** It works, but repeats the same information in every
  message, and the two sides still need a way to agree on a version before doing anything.
- **Binary bodies via base64 in the protocol, or a second frame type.** Base64 makes every body
  about a third larger and forces it on users who send JSON anyway. A second frame type doubles
  the framing code. Bodies as JSON values match how the client will be used (see the README
  quickstart), and a client helper can base64-encode bytes into a string without any protocol
  change.
- **Lenient parsing (ignore unknown fields).** Friendlier to future versions, but a typo like
  `"requeu": true` would be silently ignored and the message requeued wrongly. With a version
  handshake, a later version can relax the rules safely; going from lenient to strict would
  break clients that rely on the leniency.
- **Leave out the producer `id` until de-duplication is built.** Adding an optional field later
  would be backwards compatible, but under strict validation old brokers would reject it.
  Accepting it now means clients can start sending ids before the broker acts on them.

## Consequences

- Clients must pick request ids and keep a table of commands waiting for replies. The client
  library will hide this.
- The server must require `HELLO` first and close the connection after a fatal `ERR`.
- Binary payloads cost a base64 step on the client.
- Any new field, even an optional one, needs a protocol version bump or an ADR, because v1
  brokers reject unknown fields.
- Producer ids are limited to `[A-Za-z0-9._-]`, so an id like `order:42` is refused. This can be
  loosened later without breaking anyone; tightening it could not.
- An `ERR` for a frame that was not valid JSON has `"rid": null`, because the request id could
  not be read.
