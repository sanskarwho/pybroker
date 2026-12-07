"""Network layer: the front door of the broker.

Responsibility:
    - Listen on a TCP port and accept many clients at once (asyncio).
    - Read frames from each connection, hand decoded commands to the router,
      and write replies back.
    - Detect disconnects and tell the dispatcher, so unacked messages are returned.

Does not decide where a message goes and does not store anything.

Status: not implemented.
"""
