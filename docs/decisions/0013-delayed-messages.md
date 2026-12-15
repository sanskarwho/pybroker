# 0013. Delayed messages carry their due time in the log

- Status: Accepted
- Date: 2026-12-15

## Context

Applications want to say "deliver this in ten minutes": reminders, retrying an external service,
cancelling an unpaid order. A delay must survive a restart, or a reminder would come early or
start its wait again each time the broker does.

## Decision

1. **`PUBLISH` gets an optional field `delay_ms`**, 0 to one year. The message is stored and gets
   its `OK` at once; the delay only holds back delivery. The protocol stays at version 1: the field
   is optional, and an older broker refuses it with `BAD_FIELD` instead of ignoring it.
2. **The broker turns the delay into a due time**, in milliseconds since 1970, and stores that in the
   `ADD` record. Time spent down then counts towards the delay. After a restart an overdue
   message is ready at once, and the others wait only for what is left.
3. **While the broker runs, one event-loop timer per delayed message does the waiting.** It
   uses a clock that nobody can set, so changing the system clock does not affect a running timer.
4. **A message that falls due joins the back of the line**, as if published at that moment. A retry
   still goes to the front.
5. **Delayed messages count towards the limits of ADR 0012**: they are held in memory too.
6. **Moving to a dead-letter queue drops the due time.**

## Alternatives considered

- **Let the producer send the due time itself.** Producers' clocks disagree. Only the broker's clock
  is used this way.
- **Store the delay, not the due time.** Every restart would start the wait again.
- **One heap and one timer in the dispatcher.** `asyncio` already keeps its timers in a heap. A second
  one would be the same structure with more code to get wrong.
- **A separate "delayed" queue** that is moved to the real one. It needs a second log record per
  message, and a crash between the two would have to be handled.

## Consequences

- The delay is a minimum. A busy consumer, or a broker that is down, delivers later.
- The due time depends on the system clock across a restart. If the clock was changed in between,
  the message is early or late by that much.
- Messages that fell due while the broker was down are delivered in the order they were
  published, not in the order they were due.
- A delayed message cannot be cancelled.
- A broker older than this change refuses to start on a log that holds a delayed message, because the
  record has a field it does not know. Refusing is right: ignoring it would deliver too early.
