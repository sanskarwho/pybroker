"""Wire protocol: turning bytes into commands, and replies back into bytes.

Responsibility:
    - Framing: where one message ends and the next begins on a TCP stream.
    - Encoding and decoding commands (PUBLISH, SUBSCRIBE, ACK, NACK) and replies.
    - Rejecting malformed or oversized input with a clear error.

Knows nothing about queues or disk. See docs/protocol.md for the draft format.

Status: not implemented.
"""
