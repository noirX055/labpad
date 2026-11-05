from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Column, DateTime, Integer, String, Text
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "notification-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "notification_db")
broker = EventBroker(SERVICE_NAME)


class Notification(Base):
    __tablename__ = "notifications"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, index=True, nullable=False)
    event_type = Column(String(80), index=True, nullable=False)
    channel = Column(String(40), default="IN_APP", nullable=False)
    subject = Column(String(255), nullable=False)
    message = Column(Text, nullable=False)
    is_read = Column(Boolean, default=False, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _record_notification(
    user_id: int, event_type: str, subject: str, message: str, channel: str = "EMAIL+IN_APP"
) -> None:
    db = SessionLocal()
    try:
        notif = Notification(
            user_id=user_id,
            event_type=event_type,
            channel=channel,
            subject=subject,
            message=message,
        )
        db.add(notif)
        db.commit()
        logger.info(f"Notification stored for user_id={user_id}: [{event_type}] {subject}")
    finally:
        db.close()


# Subscribe to asynchronous domain events from RabbitMQ
broker.subscribe(
    "user.registered",
    lambda d: _record_notification(
        user_id=int(d.get("user_id", 0)),
        event_type="user.registered",
        subject="Добро пожаловать на AI E-Commerce Marketplace!",
        message=f"Здравствуйте, {d.get('full_name')}! Ваш аккаунт ({d.get('email')}) успешно активирован. Промокод на первый заказ: WELCOME10.",
    ),
)

broker.subscribe(
    "order.created",
    lambda d: _record_notification(
        user_id=int(d.get("user_id", 0)),
        event_type="order.created",
        subject=f"Заказ #{d.get('order_id')} создан",
        message=f"Ваш заказ #{d.get('order_id')} на сумму ${d.get('total_amount')} принят в обработку.",
    ),
)

broker.subscribe(
    "order.cancelled",
    lambda d: _record_notification(
        user_id=int(d.get("user_id", 0)),
        event_type="order.cancelled",
        subject=f"Заказ #{d.get('order_id')} отменён",
        message=f"Ваш заказ #{d.get('order_id')} был отменён, резерв товаров на складе снят.",
    ),
)

broker.subscribe(
    "payment.succeeded",
    lambda d: _record_notification(
        user_id=int(d.get("user_id", 0)),
        event_type="payment.succeeded",
        subject=f"Оплата заказа #{d.get('order_id')} прошла успешно",
        message=f"Платёж ${d.get('amount')} (транзакция {d.get('transaction_ref')}) успешно проведён.",
    ),
)

broker.subscribe(
    "payment.failed",
    lambda d: _record_notification(
        user_id=int(d.get("user_id", 0)),
        event_type="payment.failed",
        subject=f"Ошибка оплаты заказа #{d.get('order_id')}",
        message=f"Не удалось провести оплату заказа #{d.get('order_id')}: {d.get('reason')}.",
    ),
)

broker.subscribe(
    "delivery.scheduled",
    lambda d: _record_notification(
        user_id=int(d.get("user_id", 0)),
        event_type="delivery.scheduled",
        subject=f"Заказ #{d.get('order_id')} передан в доставку",
        message=f"Служба доставки {d.get('carrier')}. Трек-номер: {d.get('tracking_number')}. Ожидаемая дата: {d.get('estimated_delivery')}.",
    ),
)


class SendNotificationRequest(BaseModel):
    user_id: int = Field(..., gt=0)
    subject: str = Field(..., min_length=3, max_length=255)
    message: str = Field(..., min_length=3)
    channel: str = Field(default="IN_APP")


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Notification Service (Microservice #11)",
    description="Asynchronous event-driven notification microservice consuming RabbitMQ events (`user.registered`, `order.created`, `payment.succeeded`, `delivery.scheduled`) and storing notifications in isolated `notification_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_notif(n: Notification) -> Dict[str, Any]:
    return {
        "id": n.id,
        "user_id": n.user_id,
        "event_type": n.event_type,
        "channel": n.channel,
        "subject": n.subject,
        "message": n.message,
        "is_read": n.is_read,
        "created_at": n.created_at.isoformat() if n.created_at else None,
    }


@app.get("/api/notifications", tags=["Notifications"])
def list_notifications(
    user_id: Optional[int] = Query(None),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    query = db.query(Notification)
    if user_id is not None:
        query = query.filter(Notification.user_id == user_id)
    rows = query.order_by(Notification.id.desc()).all()
    return {"items": [_serialize_notif(r) for r in rows], "total": len(rows)}


@app.post("/api/notifications", status_code=status.HTTP_201_CREATED, tags=["Notifications"])
def send_notification(
    payload: SendNotificationRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    notif = Notification(
        user_id=payload.user_id,
        event_type="manual.notification",
        channel=payload.channel,
        subject=payload.subject,
        message=payload.message,
    )
    db.add(notif)
    db.commit()
    db.refresh(notif)
    return _serialize_notif(notif)


@app.patch("/api/notifications/{notification_id}/read", tags=["Notifications"])
def mark_notification_read(notification_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    notif = db.query(Notification).filter(Notification.id == notification_id).first()
    if not notif:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Notification with id={notification_id} not found",
        )
    notif.is_read = True
    db.commit()
    db.refresh(notif)
    return _serialize_notif(notif)
