# 0010. Log compaction

- Status: Accepted
- Date: 2026-12-14
- Extends: [ADR 0009](0009-write-ahead-log.md)

## Context

The write-ahead log only grows: every publish, delivery and ack adds a record, and nothing is
removed, so disk use and recovery time grow without limit even when every queue is empty. The
log must be rewritten to keep only what still matters. That rewrite touches the files the
broker's promises depend on, so a crash at any moment during it must lose nothing, and it must
not stall publishes while it runs.

## Decision

1. **What is compacted:** all sealed segment files, oldest first, once there are
   `compact_after_segments` of them (default 4; 0 turns compaction off). The active segment is
   never touched, so the writer keeps appending while compaction runs in its own worker thread.
2. **What is kept:** each `ADD` with no `ACK` in the files being compacted, in log order, followed
   by as many `DELIVERED` records as it had, so attempt counts survive. Every `ACK` is dropped,
   because the `ADD` it cancels is either dropped too or was dropped by an earlier compaction.
3. **Only the files decide.** An `ADD` is dropped only if its `ACK` is in a sealed file, which is
   already fsynced. Compaction never asks the in-memory queues, so a publish whose `ADD` is on
   disk but not yet queued cannot be mistaken for an acked message.
4. **The output is named for the range it covers**, `A-K.seg` (segments A to K). It sorts by K,
   so it replays before segment K+1.
5. **The switch is a rename:** write `A-K.seg.tmp` and fsync it, `os.replace` it to `A-K.seg` and
   fsync the directory (the commit point), then delete the inputs and fsync the directory.
6. **Recovery finishes the job:** it deletes `.tmp` files, and any file whose range lies inside
   another file's range (an input whose compaction committed). Two ranges that overlap without
   one containing the other cannot come from compaction, so they are corruption and the broker
   refuses to start.
7. **A failed compaction is not fatal.** Before the commit, the inputs are still the log; after
   it, recovery cleans up. The error is logged and compaction is tried again at the next seal.

## Alternatives considered

- **Ask the queues what is live.** Precise and cheaper to compute, but racy: an `ADD` can be in a
  sealed segment before its message is on the queue (the handler is still waiting for the
  fsync), and dropping it would lose a message whose `OK` is about to be sent.
- **Replace the newest input in place** (`os.replace` onto `K.seg`). A crash after the rename but
  before the older inputs are deleted would leave them next to a file that repeats their live
  `ADD` records, and nothing would say which to trust. Naming the range makes that state
  readable.
- **A manifest file listing the live segments.** The usual answer in bigger systems (LevelDB,
  RocksDB). It is a second file to keep consistent with the first; the file names already carry
  the same information here.
- **Compact the active segment too.** It would race with the writer, and on Windows a file that
  is open for writing cannot be replaced.
- **Compact when a ratio of dead records is reached.** Less rewriting of live data, but needs
  counting per segment. Worth doing if benchmarks show the rewrites cost too much.

## Consequences

- The log stays roughly the size of the live messages plus a few segments.
- Each compaction rewrites every live message, so a large backlog is copied again and again (write
  amplification). Fine at this project's sizes; the ratio trigger above is the fix.
- An acked message's `ADD` survives until the compaction after its `ACK`'s segment is sealed.
- Compaction holds the live messages of the compacted files in memory while it runs, as recovery
  does.
- Closing the broker waits for a running compaction to finish, since a thread cannot be stopped.
- New failpoints: `compact.torn_temporary`, `compact.before_commit`, `compact.after_commit`,
  `compact.while_deleting`.
