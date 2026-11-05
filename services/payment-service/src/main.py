import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import Column, DateTime, Float, Integer, String
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "payment-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "payment_db")
broker = EventBroker(SERVICE_NAME)


class PaymentTransaction(Base):
    __tablename__ = "payment_transactions"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, index=True, nullable=False)
    user_id = Column(Integer, index=True, nullable=False)
    amount = Column(Float, nullable=False)
    currency = Column(String(10), default="USD", nullable=False)
    payment_method = Column(String(50), default="card", nullable=False)
    idempotency_key = Column(String(120), unique=True, index=True, nullable=False)
    transaction_ref = Column(String(120), unique=True, nullable=False)
    status = Column(String(40), default="SUCCEEDED", nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _process_order_payment(
    db: Session,
    order_id: int,
    user_id: int,
    amount: float,
    payment_method: str,
    shipping_address: str = "Chisinau, bd. Stefan cel Mare 168",
    idempotency_key: Optional[str] = None,
) -> PaymentTransaction:
    idem_key = idempotency_key or f"order-pay-{order_id}"
    existing = (
        db.query(PaymentTransaction)
        .filter(PaymentTransaction.idempotency_key == idem_key)
        .first()
    )
    if existing:
        return existing

    # Simulate declined card if payment_method == "declined_card"
    tx_status = "FAILED" if payment_method == "declined_card" else "SUCCEEDED"
    tx = PaymentTransaction(
        order_id=order_id,
        user_id=user_id,
        amount=amount,
        payment_method=payment_method,
        idempotency_key=idem_key,
        transaction_ref=f"TXN-{uuid.uuid4().hex[:10].upper()}",
        status=tx_status,
    )
    db.add(tx)
    db.commit()
    db.refresh(tx)

    if tx_status == "SUCCEEDED":
        broker.publish(
            "payment.succeeded",
            {
                "payment_id": tx.id,
                "order_id": tx.order_id,
                "user_id": tx.user_id,
                "amount": tx.amount,
                "transaction_ref": tx.transaction_ref,
                "shipping_address": shipping_address,
            },
        )
        logger.info(f"Payment SUCCEEDED for order_id={order_id}, ref={tx.transaction_ref}")
    else:
        broker.publish(
            "payment.failed",
            {
                "payment_id": tx.id,
                "order_id": tx.order_id,
                "user_id": tx.user_id,
                "reason": "Card declined by issuer",
            },
        )
        logger.warning(f"Payment FAILED for order_id={order_id}")

    return tx


def on_order_created(data: Dict[str, Any]) -> None:
    """Async consumer: automatically processes payment when `order.created` arrives from RabbitMQ."""
    db = SessionLocal()
    try:
        _process_order_payment(
            db=db,
            order_id=int(data["order_id"]),
            user_id=int(data["user_id"]),
            amount=float(data["total_amount"]),
            payment_method=str(data.get("payment_method", "card")),
            shipping_address=str(data.get("shipping_address", "Chisinau")),
        )
    finally:
        db.close()


broker.subscribe("order.created", on_order_created)


class CreatePaymentRequest(BaseModel):
    order_id: int = Field(..., gt=0)
    user_id: int = Field(..., gt=0)
    amount: float = Field(..., gt=0)
    payment_method: str = Field(default="card")
    idempotency_key: Optional[str] = None


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Payment Service (Microservice #8)",
    description="Processes payments with idempotency keys, refunds, and asynchronous Saga events (`payment.succeeded` / `payment.failed`) in isolated `payment_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_tx(tx: PaymentTransaction) -> Dict[str, Any]:
    return {
        "id": tx.id,
        "order_id": tx.order_id,
        "user_id": tx.user_id,
        "amount": tx.amount,
        "currency": tx.currency,
        "payment_method": tx.payment_method,
        "idempotency_key": tx.idempotency_key,
        "transaction_ref": tx.transaction_ref,
        "status": tx.status,
        "created_at": tx.created_at.isoformat() if tx.created_at else None,
    }


@app.post("/api/payments", status_code=status.HTTP_201_CREATED, tags=["Payments"])
def process_payment(payload: CreatePaymentRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    tx = _process_order_payment(
        db=db,
        order_id=payload.order_id,
        user_id=payload.user_id,
        amount=payload.amount,
        payment_method=payload.payment_method,
        idempotency_key=payload.idempotency_key,
    )
    return _serialize_tx(tx)


@app.get("/api/payments", tags=["Payments"])
def list_payments(db: Session = Depends(get_db)) -> Dict[str, Any]:
    rows = db.query(PaymentTransaction).order_by(PaymentTransaction.id.desc()).all()
    return {"items": [_serialize_tx(r) for r in rows], "total": len(rows)}


@app.get("/api/payments/order/{order_id}", tags=["Payments"])
def get_payment_by_order(order_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    tx = (
        db.query(PaymentTransaction)
        .filter(PaymentTransaction.order_id == order_id)
        .order_by(PaymentTransaction.id.desc())
        .first()
    )
    if not tx:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No payment found for order_id={order_id}",
        )
    return _serialize_tx(tx)


@app.post("/api/payments/{payment_id}/refund", tags=["Payments"])
def refund_payment(payment_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    tx = db.query(PaymentTransaction).filter(PaymentTransaction.id == payment_id).first()
    if not tx:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Payment with id={payment_id} not found",
        )
    tx.status = "REFUNDED"
    db.commit()
    db.refresh(tx)
    logger.info(f"Refunded payment id={payment_id} for order_id={tx.order_id}")
    return _serialize_tx(tx)
