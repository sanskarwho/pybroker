# 0009. Write-ahead log

- Status: Accepted
- Date: 2026-12-14
- Supersedes: [ADR 0007](0007-no-runnable-broker-before-the-log.md)

## Context

The protocol promises that the `OK` for `PUBLISH` means the message is safely stored, and until
now nothing stored it, so `pybroker serve` was disabled (ADR 0007). The log has to settle several
questions that architecture.md left open: one file or many, how a torn write is told apart from
corruption, whether deliveries are recorded (the retries feature needs attempt counts that survive
a restart), what each fsync policy promises, and whether an `ACK` waits for the disk.

## Decision

1. **One log for all queues, split into segment files** (`data/wal/00000000000000000001.seg`,
   ...). A segment is sealed at about `segment_bytes` (64 MiB) and on every start; a sealed
   segment is fsynced and closed before the next one is created, and is never written again.
2. **Record format:** length (4 bytes), type (1), CRC32 of length and type (4), CRC32 of the
   payload (4), payload (compact JSON). Types: `ADD {id, queue, body}`, `ACK {id}`,
   `DELIVERED {id}`. Each segment starts with `PYBWAL` and a format version.
3. **Torn tail versus corruption.** At the first bad record in the last segment, recovery looks
   for any good record after it. None: the broker died while writing it, so it is cut off and a
   warning logged. One found, or a bad record in a sealed segment: the log is corrupt and the
   broker **refuses to start** (exit code 2) without changing anything.
4. **Deliveries are logged, best effort.** Each time the dispatcher hands a message out, a
   `DELIVERED` record is appended without waiting. Recovery sets `attempt` to the number of them.
   A crash can lose the last one or two, so a count can come out low, never high.
5. **Fsync policies.** `always` (default): the `OK` waits for fsync. `batch`: the `OK` waits for
   the write to the OS, and fsync follows within `fsync_interval_seconds`. `never`: the `OK` waits
   for the write to the OS; fsync only when a segment is sealed or the broker stops. All three
   survive a crash of the broker's process; only `always` survives a power cut.
6. **Every `OK` means the same thing.** `PUBLISH`: the `ADD` is durable before the message is
   queued and before the `OK`. `ACK`, and `NACK` without requeue: the dispatcher checks the
   connection holds the message, then an `ACK` record is made durable, then the `OK`.
7. **All file work runs in one worker thread**, one batch at a time, so the event loop never waits
   on the disk. Records that arrive during an fsync share the next one (group commit).
8. **A failed write or fsync stops the broker** (exit code 1). It is never retried: after a failed
   fsync the OS may have dropped the data, so a later fsync that succeeds proves nothing.
9. **A `LOCK` file** in the data directory, held with an OS lock, stops a second broker from
   using the same log. The OS releases it when the process dies.
10. **Test-only failpoints** (`PYBROKER_FAILPOINT=name[:n]`) let crash tests end the process at an
    exact step on any OS.
11. **`pybroker serve` is enabled.** It locks, recovers, restores the queues, and only then
    listens.

## Alternatives considered

- **One log per queue.** A batch that touches many queues would need one fsync per file, and
  `ACK` records would need the queue name. It would make deleting a queue's data easy, which
  compaction can do instead.
- **One file, never split.** Compaction would have to rewrite the file being appended to, and on
  Windows a file that is open cannot be replaced.
- **Stop at the first bad record, wherever it is** (what many logs do). Simple, but one flipped
  bit in the middle would silently drop every message after it, including ones producers were
  told are safe. Refusing to start is loud and leaves the data for a human.
- **Skip a bad record and carry on.** Same loss, only smaller, and still silent.
- **Do not log deliveries.** No extra writes, but attempt counts restart with the broker, so a
  message could dodge `max_delivery_attempts` forever if the broker keeps crashing.
- **Make `DELIVERED` durable before sending.** An fsync per delivery, for a number that is a limit
  and not a promise.
- **Lazy `ACK` (reply before fsync).** Valid under at-least-once delivery, since a lost `ACK` only
  causes a redelivery, and faster. Rejected for now so that every `OK` means "on disk"; it can
  come back as an option with benchmarks.
- **Write from the event loop and fsync in a thread.** Two threads would touch the same file, and
  sealing a segment would race with appends.
- **Retry a failed fsync.** See decision 8.

## Consequences

- The promise in the protocol is now kept, and `pybroker serve` runs.
- Every delivery adds a small record, so the log grows faster and needs compaction (next feature).
  `ACK` records can refer to `ADD` records in older segments; recovery ignores an `ACK` whose
  `ADD` is gone.
- Recovery reads every segment at start-up and holds the live messages in memory, as the broker
  does while running.
- Under `always`, a single producer's throughput is bounded by fsync latency, because the server
  handles one command per connection at a time. Many producers share fsyncs.
- A corrupt log needs a human. There is no repair tool yet.
- Crash tests prove survival of a process crash. A power cut is simulated by cutting the file back
  to its last fsync; real disks that lie about fsync are out of scope.
- The failpoint check stays in production code. It costs one comparison when no failpoint is set.
