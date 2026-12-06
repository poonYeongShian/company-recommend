"""Replays the registry feed (data/feed.jsonl) onto the `company-events` queue, one message per line, as received upstream."""

import argparse
import asyncio
import hashlib
import os
from collections.abc import Sequence
from pathlib import Path
from typing import Final

import aio_pika

QUEUE: Final = "company-events" #queue name in RabbitMQ.


async def publish(lines: Sequence[str], url: str) -> int:
    """Publish each line as one message, in order. Returns how many were published."""
    connection = await aio_pika.connect_robust(url) #Wait for the RabbitMQ connection to finish, while allowing other asynchronous tasks to run.
    async with connection:
        channel = await connection.channel(publisher_confirms=True) # 'publisher_confirms=True' means it waits for RabbitMQ to confirm that it accepted the message.
        await channel.declare_queue(QUEUE, durable=True) #durable use tgt with DeliveryMode.PERSISTENT
        for line in lines: 
            message = aio_pika.Message(
                line.encode(), #converts the text into bytes that can be transmitted over the network
                message_id=hashlib.sha256(line.encode()).hexdigest(), #hashlib.sha256(...) calculates a SHA-256 hash—a fingerprint of those bytes. .hexdigest() represents that fingerprint as a 64-character hexadecimal string.
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT, #restarting the same RabbitMQ container should keep the queued messages
            )
            await channel.default_exchange.publish(message, routing_key=QUEUE)
    return len(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path, default=Path("data/feed.jsonl")) # input file to injest to MQ rabbit
    port = os.environ.get("RABBITMQ_PORT", "5672")
    parser.add_argument("--url", default=os.environ.get("RABBITMQ_URL", f"amqp://guest:guest@localhost:{port}/"))
    args = parser.parse_args()
    feed: Path = args.file # data file path
    url: str = args.url #url to connect rabbitmq
    count = asyncio.run(publish(feed.read_text(encoding="utf-8").splitlines(), url)) #asyncio(running asynchronous code), `.splitlines()` splits text at newline characters such as \n
    print(f"published {count} messages to {QUEUE}")


if __name__ == "__main__":
    main()
