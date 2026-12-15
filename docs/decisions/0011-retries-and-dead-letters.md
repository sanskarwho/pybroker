# 0011. Ack timeouts, retries and dead-letter queues

- Status: Accepted
- Date: 2026-12-15
- Extends: [ADR 0006](0006-delivery-and-ack-rules.md), [ADR 0009](0009-write-ahead-log.md)

## Context

A consumer that stays connected but never acks keeps its messages forever. A consumer that
always sends `NACK` with requeue gets the same message back as fast as the network allows. A
message that crashes every consumer is delivered without end. At-least-once delivery needs a
way to take a message back, to wait before trying again, and to stop trying without losing it.

## Decision

1. **Ack timeout.** A timer of `ack_timeout_seconds` (30) starts when a `DELIVER` is sent. When it
   runs out the broker takes the message back and the connection stays open. A late `ACK` gets
   `UNKNOWN_MESSAGE`, which the client reports as `False` (ADR 0008).
2. **A client that does not read is disconnected.** If a `DELIVER` cannot even be written within
   the ack timeout, the connection is closed, and cut off if it will not close by itself.
3. **Backoff.** After a `NACK` with requeue or an ack timeout, the message waits 1, 2, 4, ...
   seconds (`retry_base_seconds`, at most `retry_max_seconds`), then returns to the front of its
   queue. Others are delivered meanwhile. After a disconnect it is requeued at once.
4. **What counts as an attempt:** a `DELIVER` that was sent. Messages still in the broker's outbox
   when a connection ends get their attempt back.
5. **Dead-letter queues.** After `max_delivery_attempts` (5), or on a `NACK` without requeue, the
   message moves to `<queue>.dlq`. It keeps its id and starts again at attempt 1. This replaces the
   drop in ADR 0006.
6. **A dead-letter queue is an ordinary queue**, read with `SUBSCRIBE`. It differs in two ways:
   messages on it have no attempt limit, and `NACK` without requeue deletes them. It does not
   count against the `max_queues` cap when the broker creates it.
7. **One new log record, `MOVE {id, queue}`.** The `OK` for a `NACK` without requeue waits until it
   is durable. Other moves have nobody waiting; if a crash loses the record, the message is still
   on its old queue with its attempts used up, and the next start moves it again.
8. **Timers are not stored.** After a restart a message waiting for its retry is ready at once, and
   its attempt count carries on.

The wire format does not change.

## Alternatives considered

- **Close the connection on every ack timeout** (RabbitMQ). Simple, but one slow message would take
  back everything else the consumer is working on.
- **Keep the prefetch slot taken until a late answer arrives.** Protects a stuck consumer from
  being fed more, but a consumer that forgot one ack would stop receiving for good, silently.
- **Start the timer when the message joins the outbox.** A message could time out, and use up its
  attempts, without ever being sent.
- **Not counting disconnects as attempts.** A message that crashes its consumer would then loop
  forever, which is the classic poison message.
- **Random jitter on the delay.** Jitter stops many clients from hitting a server together. Here
  the broker does the waiting and prefetch paces the deliveries.
- **`ADD` on the dead-letter queue, then `ACK` on the old one.** A crash between the two leaves the
  message on both. One record cannot be half done.
- **One dead-letter queue for the whole broker.** Failures from unrelated applications would mix,
  and `DELIVER` has no field for the queue a message came from.
- **Store the retry time in the log.** Exact delays after a restart, for one more record per retry.
  Retrying early is harmless.

## Consequences

- The ack timeout must cover the whole prefetch: the last of 10 buffered messages also waits for
  the other 9. Too short a timeout gives duplicates, and in the end dead letters.
- Messages a consumer had buffered but not started count an attempt when it disconnects. A
  consumer that crashes over and over can send innocent messages to the dead-letter queue. They
  are kept there, not lost.
- If the same connection is given a message again after a timeout, its late `ACK` for the first
  delivery is accepted for the second. The work was done, so that is the right outcome.
- A retried message loses its place in the order.
- Nothing empties a dead-letter queue by itself; someone must read it. The reason for a move is in
  the broker's log output, not in the message.
- A broker from before this ADR refuses to start on a log that contains a `MOVE`.
