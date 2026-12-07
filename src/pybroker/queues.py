"""Queues: the waiting lines inside the broker.

Responsibility:
    - First-in, first-out storage of messages that are ready for delivery.
    - Track in-flight messages (handed to a consumer, not yet acknowledged).
    - Put a message back at the front when it is nacked or its ack times out.
    - Enforce size limits so a queue cannot grow forever.

Named ``queues`` (not ``queue``) to avoid confusion with the standard library module.

Status: not implemented.
"""
