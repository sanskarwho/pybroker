"""Dispatcher: delivers messages to consumers and tracks acknowledgements.

Responsibility:
    - Choose a consumer for each message (round-robin, respecting prefetch limits).
    - Record each delivery as in-flight, with a deadline.
    - On ACK: remove the message for good. On NACK or timeout: retry with backoff.
    - After ``max_delivery_attempts`` failures: move the message to a dead-letter queue.

Delivery guarantee is at-least-once; see docs/decisions/0001-at-least-once-delivery.md.

Status: not implemented.
"""
