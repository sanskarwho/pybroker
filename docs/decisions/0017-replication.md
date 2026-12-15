# 0017. Copy the log to followers, and promote one by hand

- Status: Accepted
- Date: 2026-12-15

## Context

An fsync protects against a crash and a power cut, not against losing the machine or its disk. The only
protection against that is a second copy elsewhere, made before the producer gets its `OK`.

## Decision

1. **One primary serves clients. Followers only copy its log.** `pybroker serve --replicas N` accepts
   followers; `pybroker serve --follow HOST:PORT` is one. Records are sent as they are on disk, checksums
   included, and the follower appends them to its own log.
2. **The `OK` for a publish, `BIND` or `UNBIND` waits until N followers have it on disk** too. `--replicas 0` lets
   followers copy without waiting for them.
3. **With fewer than N followers in sync, those commands are refused** with the non-fatal error
   `NOT_ENOUGH_REPLICAS`. If a follower is lost just after that check, the command waits for one to
   return. It never gets an `OK` that is not true.
4. **An `ACK` does not wait for followers.** If one is lost with the primary, its message is delivered
   again, which at-least-once allows (ADR 0001).
5. **Each session starts with a full snapshot**, then the records after it. The follower installs the
   snapshot as compaction installs its output (ADR 0010): a rename to a name that covers the old files. A
   crash leaves the old log or the new one, never a mix.
6. **A person decides on failover.** Stop the old primary, then start the follower without `--follow`.
   Its directory is an ordinary one, so normal recovery runs. The old primary can come back with
   `--follow`.
7. **A cluster id and a term protect the data.** Both are in `replication.json`. Each promotion adds one to the
   term. A follower refuses a primary of another cluster or with a lower term, and one whose copy is
   not complete cannot be promoted.

## Alternatives considered

- **Consensus (Raft).** Automatic failover that is safe, with three nodes or more. It is the right answer for a
  product, and it would be larger than the rest of this broker. Failing over automatically with only
  two nodes is not safe: neither can tell a dead partner from a broken network.
- **Answer before the followers have it.** Faster, and losing the primary loses confirmed messages. It
  is still there as `--replicas 0`.
- **Continue a follower where it stopped**, instead of a new snapshot. Much cheaper after a short break. The
  two logs are compacted at different times, so the primary would have to keep a history of sequence
  numbers. A good next step.
- **Copy the segment files.** Simple, but a follower would always be up to one segment behind.

## Consequences

- With `--replicas 1`, losing either broker stops publishing, though consumers carry on. That is the choice of safety
  over availability. With two followers and `--replicas 1`, one follower may fail.
- **Two primaries at once are possible** if someone promotes a follower while the old primary still runs.
  With N of at least 1 the old one has lost its follower, so it refuses publishes, but it still
  delivers what it has, so consumers see duplicates. Promoting two followers of the same primary gives both
  the same term, and nothing detects that.
- With several followers and N smaller than their number, promote one that was in sync. The broker cannot know which of
  them had the latest record.
- Every publish takes one more round trip and one more fsync.
- Clients must be told the new address. They do not find it by themselves (ADR 0008).
- A reconnect copies everything again, which takes time and bandwidth with a large backlog.
