"""Consumes `company-events` and keeps the `companies` table (with embeddings) up to date.

    uv run python -m consumer                 # run until stopped
    uv run python -m consumer --idle-exit 5   # stop once the queue has been empty for 5 seconds

Messages are handled in batches. A batch is one database transaction, and its messages are acked only after
that transaction commits, so a crash redelivers them (safe, because applying an event twice changes nothing).
Messages that can never be applied go to the `dead_letters` table and are acked, so they cannot block the queue.
"""

import argparse
import asyncio
import hashlib
import logging
from dataclasses import dataclass, replace
from typing import Final

import aio_pika
import psycopg
from aio_pika.abc import AbstractIncomingMessage

from common import config, db
from consumer import store
from consumer.company import embedding_text, merge
from consumer.embedding import Embedder, FastEmbedder
from consumer.parsing import CompanyEvent, InvalidMessage, parse_message

QUEUE: Final = "company-events"
BATCH_SIZE: Final = 100
BATCH_LINGER_SECONDS: Final = 0.2  # how long to wait for a batch to fill once the first message has arrived
RETRY_DELAY_SECONDS: Final = 3.0

log = logging.getLogger("consumer")


@dataclass(frozen=True, slots=True)
class Incoming:
    message_id: str
    body: bytes


@dataclass(slots=True)
class BatchResult:
    applied: int = 0
    dead_lettered: int = 0

    def add(self, other: "BatchResult") -> None:
        self.applied += other.applied
        self.dead_lettered += other.dead_lettered


async def process_batch(connection: psycopg.AsyncConnection, embedder: Embedder, batch: list[Incoming]) -> BatchResult:
    """Apply a batch in one transaction. Raises if the database fails; bad messages are dead-lettered instead."""
    events: list[CompanyEvent] = []
    rejected: list[tuple[Incoming, str]] = []
    for incoming in batch:
        try:
            events.append(parse_message(incoming.body))
        except InvalidMessage as error:
            rejected.append((incoming, str(error)))

    async with connection.transaction():
        for incoming, reason in rejected:
            await store.save_dead_letter(connection, incoming.message_id, reason, incoming.body)
        if events: # If the list contains any valid events, process them: merge company updates, generate embeddings when needed, and save to PostgreSQL.
            await _apply_events(connection, embedder, events)
    return BatchResult(applied=len(events), dead_lettered=len(rejected))


async def _apply_events(connection: psycopg.AsyncConnection, embedder: Embedder, events: list[CompanyEvent]) -> None:
    current = await store.load_companies(connection, sorted({e.registration_number for e in events})) #It loads existing company records so incoming events can be merged with their current data.For example, an event might supply a new name but no description. Loading the current company lets the worker keep the existing description and check timestamps so older events don’t overwrite newer values.
    for event in events:  #The events list stays in its original arrival order.
        current[event.registration_number] = merge(current.get(event.registration_number), event) # Merge the event into the company's current in-memory record.

    touched = {e.registration_number for e in events}  # Collect unique company IDs affected by this batch.
    companies = [current[registration_number] for registration_number in touched]  # Get each affected company's merged record.
    stale = [(c, text) for c in companies if (text := embedding_text(c)) is not None and text != c.embedded_text]  # Keep companies with available text that differs from their last embedded text.
    if stale:
        vectors = await asyncio.to_thread(embedder.embed, [text for _, text in stale])  # Generate vectors in a separate thread so RabbitMQ heartbeats can continue.
        embedded = {c.registration_number: replace(c, embedded_text=text, embedding=vector) for (c, text), vector in zip(stale, vectors, strict=True)}  # Pair each company with its vector and create an updated record keyed by company ID.
        companies = [embedded.get(c.registration_number, c) for c in companies]  # Use updated records where available; keep the others unchanged.
    await store.save_companies(connection, companies)


async def process_with_isolation(connection: psycopg.AsyncConnection, embedder: Embedder, batch: list[Incoming]) -> BatchResult:
    """Like `process_batch`, but if something unexpected breaks the batch, retry one message at a time so a
    single poison message is dead-lettered instead of blocking the others. Database outages still raise."""
    try:
        return await process_batch(connection, embedder, batch) #Processes the batch using the database connection and embedder, waits for completion, then returns the counts of applied and dead-lettered messages.
    except psycopg.OperationalError:
        raise
    except Exception:
        log.exception("batch of %d failed; retrying one message at a time", len(batch))
    total = BatchResult()
    for incoming in batch:
        try:
            total.add(await process_batch(connection, embedder, [incoming]))
        except psycopg.OperationalError:
            raise
        except Exception as error:
            log.exception("message %s failed", incoming.message_id)
            async with connection.transaction():
                await store.save_dead_letter(connection, incoming.message_id, f"processing error: {error!r}", incoming.body)
            total.dead_lettered += 1
    return total


async def _next_batch(inbox: "asyncio.Queue[AbstractIncomingMessage]", idle_exit: float | None) -> list[AbstractIncomingMessage] | None:
    """Wait for a message, then gather up to BATCH_SIZE more that arrive within the linger window.
    Returns None if nothing arrived for `idle_exit` seconds."""
    try:
        batch = [await asyncio.wait_for(inbox.get(), timeout=idle_exit)]
    except TimeoutError:
        return None
    loop = asyncio.get_running_loop()
    deadline = loop.time() + BATCH_LINGER_SECONDS
    while len(batch) < BATCH_SIZE and (remaining := deadline - loop.time()) > 0:
        try:
            batch.append(await asyncio.wait_for(inbox.get(), timeout=remaining))
        except TimeoutError:
            break
    return batch


def _to_incoming(message: AbstractIncomingMessage) -> Incoming: #It converts a RabbitMQ message into a simpler Incoming object containing two fields: Incoming(message_id, body) 
    return Incoming(message.message_id or hashlib.sha256(message.body).hexdigest(), message.body)


async def run(idle_exit: float | None = None, embedder: Embedder | None = None) -> BatchResult:
    embedder = embedder or FastEmbedder() # embedding model is sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2
    if isinstance(embedder, FastEmbedder): #The check exists because run() can also receive a different embedder—for example, a fake one used in tests. That embedder might support embed() without having a warm_up() method.
        await asyncio.to_thread(embedder.warm_up)  # download and load the model before accepting messages

    amqp = await aio_pika.connect_robust(config.rabbitmq_url()) #connects your consumer to RabbitMQ
    async with amqp: #Keeps the connection open while this block runs, then closes it when the block exits
        channel = await amqp.channel() #Opens a channel inside the connectio
        await channel.set_qos(prefetch_count=BATCH_SIZE * 2) #deliver up to 200 messages to this consumer and keep them assigned to it until acknowledged. Receive up to 200, Process and acknowledge 100, RabbitMQ can send another 100, Continue processing…
        queue = await channel.declare_queue(QUEUE, durable=True) #Creates or accesses the RabbitMQ queue named company-events.
        inbox: asyncio.Queue[AbstractIncomingMessage] = asyncio.Queue() #Creates an empty queue in Python memory to hold incoming messages.
        await queue.consume(inbox.put) #Registers inbox.put as a callback. Each time RabbitMQ delivers one message, it calls inbox.put(message).

        total = BatchResult()
        connection = await db.connect(config.database_url()) #connects to PostgreSQL
        log.info("consuming %s", QUEUE)
        try:
            while (batch := await _next_batch(inbox, idle_exit)) is not None: #Keep getting and processing batches until _next_batch() returns None.
                try:
                    result = await process_with_isolation(connection, embedder, [_to_incoming(m) for m in batch]) #It processes a batch of messages: validates them, updates companies, generates embeddings when needed, and saves results to PostgreSQL. Failed messages are stored in dead_letters.
                except psycopg.OperationalError:
                    log.exception("database unavailable; requeueing %d messages and reconnecting", len(batch))
                    for message in batch:
                        await message.nack(requeue=True)
                    await _close_quietly(connection)
                    connection = await _reconnect()
                    continue
                for message in batch: #Acknowledges each message in the batch, telling RabbitMQ: “This message has been handled; you can remove it.”
                    await message.ack()
                total.add(result)
                log.info("batch of %d: %d applied, %d dead-lettered", len(batch), result.applied, result.dead_lettered)
        finally:
            await _close_quietly(connection) #Closes the PostgreSQL connection, while ignoring any psycopg.Error raised during closing.
    log.info("stopped: %d applied, %d dead-lettered", total.applied, total.dead_lettered)
    return total


async def _reconnect() -> psycopg.AsyncConnection:
    while True:
        await asyncio.sleep(RETRY_DELAY_SECONDS)
        try:
            return await db.connect(config.database_url())
        except psycopg.OperationalError:
            log.warning("database still unavailable; retrying")


async def _close_quietly(connection: psycopg.AsyncConnection) -> None:
    try:
        await connection.close()
    except psycopg.Error:
        pass


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--idle-exit", type=float, default=None, metavar="SECONDS", help="stop after the queue has been empty this long") #exits if it waits five seconds for the next message without receiving one, e.g uv run python -m consumer --idle-exit 5
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        # psycopg's async mode needs a selector event loop, which is not the default on Windows.
        asyncio.run(run(idle_exit=args.idle_exit), loop_factory=asyncio.SelectorEventLoop) #Run the consumer using an event loop compatible with our database library.
    except KeyboardInterrupt:
        log.info("interrupted")


if __name__ == "__main__":
    main()
