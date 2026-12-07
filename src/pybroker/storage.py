"""Storage: makes messages survive crashes and restarts.

Responsibility:
    - Append-only write-ahead log: one record per event (ADD, ACK), each with a checksum.
    - fsync according to ``BrokerConfig.fsync``.
    - Recovery: replay the log at start-up to rebuild the queues; ignore a torn last record.
    - Compaction: rewrite the log so it only keeps messages that are still waiting.

Knows nothing about the network. Must be testable on its own with a temp directory.

Status: not implemented.
"""
