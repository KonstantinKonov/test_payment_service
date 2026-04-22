"""Outbox publisher worker.

Polls the ``outbox`` table, publishes unpublished events to RabbitMQ,
and marks them as published. Uses ``SELECT ... FOR UPDATE SKIP LOCKED``
so multiple publisher instances can run without conflict.
"""

from __future__ import annotations

import asyncio
import logging
import signal
from datetime import datetime, timezone

from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker.topology import PAYMENTS_EXCHANGE, PAYMENTS_NEW_QUEUE
from app.config import get_settings
from app.db.models import OutboxEvent
from app.db.session import AsyncSessionLocal
from app.logging_config import configure_logging

logger = logging.getLogger(__name__)

_EVENT_ROUTING = {
    "payment.created": PAYMENTS_NEW_QUEUE.routing_key,
}


async def _publish_batch(session: AsyncSession, broker: RabbitBroker, batch_size: int) -> int:
    result = await session.execute(
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.created_at)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    events = list(result.scalars().all())
    if not events:
        return 0

    for event in events:
        routing_key = _EVENT_ROUTING.get(event.event_type)
        if routing_key is None:
            logger.error(
                "Unknown event_type=%s in outbox (id=%s); skipping",
                event.event_type,
                event.id,
            )
            # mark as published to avoid infinite retries on unknown types
            event.published_at = datetime.now(timezone.utc)
            continue
        await broker.publish(
            event.payload,
            exchange=PAYMENTS_EXCHANGE,
            routing_key=routing_key,
            persist=True,
            headers={"event_type": event.event_type, "outbox_id": str(event.id)},
        )
        event.published_at = datetime.now(timezone.utc)
        logger.info(
            "Published outbox event id=%s type=%s aggregate_id=%s",
            event.id,
            event.event_type,
            event.aggregate_id,
        )

    return len(events)


async def run() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info("Outbox publisher starting")

    broker = RabbitBroker(settings.rabbitmq_url)
    await broker.connect()
    await broker.declare_exchange(PAYMENTS_EXCHANGE)
    await broker.declare_queue(PAYMENTS_NEW_QUEUE)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    try:
        while not stop_event.is_set():
            try:
                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        published = await _publish_batch(
                            session, broker, settings.outbox_batch_size
                        )
            except Exception:
                logger.exception("Outbox publish cycle failed")
                published = 0

            # If the batch was full, poll again immediately to drain backlog.
            if published >= settings.outbox_batch_size:
                continue

            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=settings.outbox_poll_interval_seconds,
                )
            except asyncio.TimeoutError:
                pass
    finally:
        await broker.close()
        logger.info("Outbox publisher stopped")


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
