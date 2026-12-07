"""Client library: what applications import to talk to the broker.

Planned API (target, not final):
    producer = await Producer.connect("127.0.0.1", 5555)
    await producer.publish("emails", {"to": "asha"})

    consumer = await Consumer.connect("127.0.0.1", 5555)
    async for message in consumer.subscribe("emails"):
        ...  # do the work
        await message.ack()

Also: automatic reconnect, and a small synchronous wrapper for scripts.

Status: not implemented.
"""
