import logging

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import OutboxEvent, Payment
from app.schemas.payment import PaymentCreateRequest

logger = logging.getLogger(__name__)


class PaymentService:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_by_idempotency_key(self, key: str) -> Payment | None:
        result = await self.session.execute(
            select(Payment).where(Payment.idempotency_key == key)
        )
        return result.scalar_one_or_none()

    async def get_by_id(self, payment_id) -> Payment | None:
        result = await self.session.execute(
            select(Payment).where(Payment.id == payment_id)
        )
        return result.scalar_one_or_none()

    async def create_with_outbox(
        self, idempotency_key: str, data: PaymentCreateRequest
    ) -> Payment:
        """Create payment and outbox event atomically in a single transaction."""
        payment = Payment(
            idempotency_key=idempotency_key,
            amount=data.amount,
            currency=data.currency.value,
            description=data.description,
            extra=data.metadata,
            webhook_url=str(data.webhook_url),
            status="pending",
        )
        self.session.add(payment)
        await self.session.flush()  # populate payment.id

        event_payload = {
            "payment_id": str(payment.id),
            "idempotency_key": payment.idempotency_key,
            "amount": str(payment.amount),
            "currency": payment.currency,
            "description": payment.description,
            "metadata": payment.extra,
            "webhook_url": payment.webhook_url,
        }
        outbox = OutboxEvent(
            aggregate_id=payment.id,
            event_type="payment.created",
            payload=event_payload,
        )
        self.session.add(outbox)
        await self.session.commit()
        await self.session.refresh(payment)
        return payment
