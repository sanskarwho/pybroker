"""Router: decides which queue(s) a message goes to.

Responsibility:
    - Direct routing: queue name -> queue.
    - Later: topic routing with wildcards (``orders.*``) and fan-out to several queues.
    - Create queues on demand, or reject unknown ones (a config choice).

Does not store messages; it only looks up and decides.

Status: not implemented.
"""
