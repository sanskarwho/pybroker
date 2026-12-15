# 0015. Stats are a protocol command, and the broker only counts

- Status: Accepted
- Date: 2026-12-15

## Context

Nobody could see what a running broker was doing: how long each queue is, what is in flight, whether
consumers keep up, or whether a typo created a stray queue (ADR 0004).

## Decision

1. **A `STATS` command** on the normal port returns one JSON snapshot: totals since start-up, bytes held,
   and for each queue the ready, in-flight and delayed messages and the number of consumers.
2. **Totals are counters that only go up. The broker computes no rates.** Whoever wants a rate asks twice
   and divides the difference by the time between.
3. **`pybroker stats`** prints a snapshot. `--watch 2` repeats it with rates, and `--json` is for scripts.
4. **At most 1000 queues are listed**, those with the most messages first, so the reply always fits in a
   frame. `queue_count` gives the real number.

## Alternatives considered

- **An HTTP endpoint**, for a browser or Prometheus. A second port, a second protocol to parse, and later
  a second place for authentication and TLS. An exporter that calls `STATS` can be a separate program.
- **Rates computed in the broker.** It would have to pick a time window, and two readers with different
  needs could not both be right.
- **Save the totals across restarts.** Nothing depends on them, and `uptime_seconds` shows that they
  started again.

## Consequences

- Anyone who can connect can read queue names and lengths, until there is authentication.
- A snapshot walks over all queue names on the event loop. With 1000 queues that takes milliseconds, so
  polling every second is fine and polling in a tight loop is not.
- `published` counts copies, so a publish to a topic with three matching queues adds three.
