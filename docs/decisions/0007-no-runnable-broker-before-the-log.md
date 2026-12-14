# 0007. No runnable broker before the write-ahead log

- Status: Superseded by [ADR 0009](0009-write-ahead-log.md)
- Date: 2026-12-12

## Context

The protocol promises that the `OK` for `PUBLISH` means the message is safely stored, and the
design says the broker fsyncs before sending it. The roadmap builds the dispatcher and the client
library (layer 1) before the write-ahead log (layer 2). Once the dispatcher is wired in, the
broker can send that `OK` while the message exists only in memory: a crash after the `OK` loses
it. The promise and the code disagree until the log exists.

## Decision

Wire the server, router, queues and dispatcher together and test them in-process, but keep
`pybroker serve` from starting a broker until the write-ahead log exists. The promise in the
protocol stays as written. The only code that cannot keep it yet is code a user cannot run. The
handler marks the place where the log's `ADD` record will be written, before the message is
queued and before the `OK`.

## Alternatives considered

- **Build the write-ahead log first.** The log records `ACK`s and recovery replays them, so it
  depends on the ack rules the dispatcher defines (ADR 0006). The client library can be built and
  tested against the in-memory broker in the meantime.
- **Make `serve` work and document the gap.** A warning in the docs is easy to miss, and anyone
  who tries the broker would be trusting an `OK` that means nothing after a crash. A project
  about not losing messages should not ship a runnable broker that loses them.
- **Change what `OK` means for now ("accepted", not "stored").** Clients written against the weak
  meaning would be right by accident later, and the protocol would change twice.

## Consequences

- `pybroker serve` stays disabled and says why. Tests build a `Server` with a `Broker` directly.
- Crash-recovery tests cannot be written yet: they would only show the known loss. They come with
  the write-ahead log.
- When the log lands, this ADR is superseded: `serve` is enabled and the `ADD` record is written
  where the handler marks it.
