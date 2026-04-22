"""Payment processor consumer.

Consumes ``payments.new``:
  * emulates payment processing (2–5s, 90% success / 10% failure)
  * updates the payment status in the database
  * delivers a webhook notification with exponential-backoff retries
  * records the message in ``dead_letter_messages`` if anything fails permanently
"""

from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime, timezone
from uuid import UUID

import httpx
from faststream import FastStream
from faststream.rabbit import RabbitBroker

from app.broker.topology import PAYMENTS_EXCHANGE, PAYMENTS_NEW_QUEUE
from app.config import Settings, get_settings
from app.db.models import DeadLetterMessage, Payment
from app.db.session import AsyncSessionLocal
from app.logging_config import configure_logging
from app.schemas.events import PaymentCreatedEvent

logger = logging.getLogger(__name__)

settings: Settings = get_settings()
configure_logging(settings.log_level)

broker = RabbitBroker(settings.rabbitmq_url)
app = FastStream(broker)


class WebhookDeliveryError(Exception):
    pass


async def _emulate_processing() -> str:
    delay = random.uniform(settings.processing_min_seconds, settings.processing_max_seconds)
    await asyncio.sleep(delay)
    if random.random() < settings.processing_success_rate:
        return "succeeded"
    return "failed"


async def _update_payment_status(payment_id: UUID, status: str) -> Payment | None:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            payment = await session.get(Payment, payment_id)
            if payment is None:
                logger.error("Payment not found id=%s", payment_id)
                return None
            payment.status = status
            payment.processed_at = datetime.now(timezone.utc)
        await session.refresh(payment)
        return payment


async def _send_webhook(url: str, payload: dict) -> None:
    async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as client:
        response = await client.post(url, json=payload)
    if response.status_code >= 300:
        raise WebhookDeliveryError(
            f"Webhook returned status {response.status_code}: {response.text[:200]}"
        )


async def _deliver_webhook_with_retries(
    webhook_url: str, payload: dict
) -> tuple[bool, int, str | None]:
    """Return (success, attempts_made, last_error)."""
    last_error: str | None = None
    for attempt in range(1, settings.webhook_max_attempts + 1):
        try:
            await _send_webhook(webhook_url, payload)
            logger.info(
                "Webhook delivered url=%s payment_id=%s attempt=%d",
                webhook_url,
                payload.get("payment_id"),
                attempt,
            )
            return True, attempt, None
        except Exception as exc:  # noqa: BLE001 — we want to catch anything and retry
            last_error = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "Webhook attempt %d/%d failed url=%s payment_id=%s error=%s",
                attempt,
                settings.webhook_max_attempts,
                webhook_url,
                payload.get("payment_id"),
                last_error,
            )
            if attempt < settings.webhook_max_attempts:
                backoff = settings.webhook_initial_backoff_seconds * (2 ** (attempt - 1))
                await asyncio.sleep(backoff)
    return False, settings.webhook_max_attempts, last_error


async def _record_dead_letter(
    payment_id: UUID | None, payload: dict, error: str, retry_count: int
) -> None:
    async with AsyncSessionLocal() as session:
        async with session.begin():
            session.add(
                DeadLetterMessage(
                    payment_id=payment_id,
                    payload=payload,
                    error=error[:4096],
                    retry_count=retry_count,
                )
            )
    logger.error(
        "Message sent to dead letter table payment_id=%s retry_count=%d error=%s",
        payment_id,
        retry_count,
        error,
    )


@broker.subscriber(PAYMENTS_NEW_QUEUE, PAYMENTS_EXCHANGE)
async def handle_payment_created(event: PaymentCreatedEvent) -> None:
    logger.info("Processing payment_id=%s", event.payment_id)

    try:
        new_status = await _emulate_processing()
        payment = await _update_payment_status(event.payment_id, new_status)
        if payment is None:
            # Payment record vanished — nothing we can do; ack and record DLQ.
            await _record_dead_letter(
                event.payment_id,
                event.model_dump(mode="json"),
                "Payment row not found in DB",
                retry_count=0,
            )
            return

        webhook_payload = {
            "payment_id": str(payment.id),
            "status": payment.status,
            "amount": str(payment.amount),
            "currency": payment.currency,
            "description": payment.description,
            "metadata": payment.extra,
            "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
        }
        delivered, attempts, last_error = await _deliver_webhook_with_retries(
            payment.webhook_url, webhook_payload
        )
        if not delivered:
            await _record_dead_letter(
                payment.id,
                event.model_dump(mode="json"),
                f"Webhook delivery failed after {attempts} attempts: {last_error}",
                retry_count=attempts,
            )
        logger.info(
            "Payment processed id=%s status=%s webhook_delivered=%s",
            payment.id,
            payment.status,
            delivered,
        )
    except Exception as exc:  # noqa: BLE001
        logger.exception("Unhandled error processing payment_id=%s", event.payment_id)
        await _record_dead_letter(
            event.payment_id,
            event.model_dump(mode="json"),
            f"{type(exc).__name__}: {exc}",
            retry_count=0,
        )


def main() -> None:
    import asyncio as _asyncio

    _asyncio.run(app.run())


if __name__ == "__main__":
    main()
