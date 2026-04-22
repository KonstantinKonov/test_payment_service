from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel


class PaymentCreatedEvent(BaseModel):
    payment_id: UUID
    idempotency_key: str
    amount: Decimal
    currency: str
    description: str | None
    metadata: dict[str, Any]
    webhook_url: str
