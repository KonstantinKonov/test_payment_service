import logging
from uuid import UUID

from fastapi import APIRouter, HTTPException, Response, status
from sqlalchemy.exc import IntegrityError

from app.api.deps import ApiKeyDep, IdempotencyKeyDep, SessionDep
from app.schemas.payment import (
    PaymentAcceptedResponse,
    PaymentCreateRequest,
    PaymentResponse,
)
from app.services.payments import PaymentService

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/payments", tags=["payments"], dependencies=[ApiKeyDep])


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=PaymentAcceptedResponse,
)
async def create_payment(
    body: PaymentCreateRequest,
    idempotency_key: IdempotencyKeyDep,
    session: SessionDep,
    response: Response,
) -> PaymentAcceptedResponse:
    service = PaymentService(session)

    existing = await service.get_by_idempotency_key(idempotency_key)
    if existing is not None:
        response.status_code = status.HTTP_200_OK
        return PaymentAcceptedResponse.model_validate(existing)

    try:
        payment = await service.create_with_outbox(idempotency_key, body)
    except IntegrityError:
        # Race: concurrent request with same idempotency key inserted first.
        await session.rollback()
        existing = await service.get_by_idempotency_key(idempotency_key)
        if existing is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Idempotency key conflict",
            )
        response.status_code = status.HTTP_200_OK
        return PaymentAcceptedResponse.model_validate(existing)

    logger.info("Payment created id=%s idempotency_key=%s", payment.id, idempotency_key)
    return PaymentAcceptedResponse.model_validate(payment)


@router.get("/{payment_id}", response_model=PaymentResponse)
async def get_payment(payment_id: UUID, session: SessionDep) -> PaymentResponse:
    service = PaymentService(session)
    payment = await service.get_by_id(payment_id)
    if payment is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")
    return PaymentResponse.model_validate(payment)
