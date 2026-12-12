# 0004. Create queues on first use, up to a cap

- Status: Accepted
- Date: 2026-12-12

## Context

A `PUBLISH` or `SUBSCRIBE` can name a queue the broker has never seen. The router needs a rule:
create the queue, or refuse the command. Whatever we choose decides how clients get started,
what an operator must configure, and what a buggy or hostile client can do to the broker.

## Decision

A queue is created the first time a `PUBLISH` or `SUBSCRIBE` names it. `BrokerConfig.max_queues`
(default 1000) caps how many queues exist. Once the cap is reached, a command naming a *new*
queue gets `ERR` with code `QUEUE_LIMIT` and `fatal: false`; commands to existing queues are
unaffected. Queues rebuilt from the write-ahead log at start-up are always accepted, even past
the cap. This adds one non-fatal error to the list in ADR 0002.

## Alternatives considered

- **List the queues in the config.** Unknown names are refused, so typos are caught. But adding a
  queue means editing the config and restarting the broker, and if the list is persisted it is
  a second source of truth next to the write-ahead log that can disagree with it.
- **Create on first use with no cap.** Simplest, but one client looping over random names grows
  the broker's memory, and later its files, without limit.
- **Make `QUEUE_LIMIT` fatal.** The frame was valid and the connection is healthy; only this
  command was refused. Closing would also cut off the client's other queues.
- **Apply the cap during recovery.** If `max_queues` were lowered between restarts, queues that
  still hold stored messages would be refused and those messages stranded. That breaks the rule
  that an acknowledged message is never lost.

## Consequences

- Producers and consumers need no setup step, and either can start first.
- A typo in a queue name silently creates a new queue. The cap limits the damage but does not
  prevent it; a stats endpoint listing queues (roadmap) will make strays visible.
- Queues are never deleted yet, so a broker that has met the cap stays there. Deleting empty,
  unused queues is future work.
- Empty queues are not in the write-ahead log, so they disappear after a restart. No message is
  lost, and the next command naming one recreates it.
- After recovery the number of queues can exceed `max_queues`. Existing queues work; new ones are
  refused until the count drops.
- The router raises `QueueLimitError` (not a `ProtocolError`, since the client broke no rule);
  the command handler turns it into the `ERR`.
