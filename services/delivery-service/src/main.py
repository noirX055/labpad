import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from fastapi import Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import Column, DateTime, Integer, String
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "delivery-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "delivery_db")
broker = EventBroker(SERVICE_NAME)


class Shipment(Base):
    __tablename__ = "shipments"

    id = Column(Integer, primary_key=True, index=True)
    order_id = Column(Integer, unique=True, index=True, nullable=False)
    user_id = Column(Integer, index=True, nullable=False)
    tracking_number = Column(String(80), unique=True, index=True, nullable=False)
    carrier = Column(String(80), default="Nova Poshta Express", nullable=False)
    shipping_address = Column(String(500), nullable=False)
    status = Column(String(50), default="SCHEDULED", nullable=False)
    estimated_delivery = Column(String(64), nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _schedule_shipment(
    db: Session,
    order_id: int,
    user_id: int,
    shipping_address: str,
    carrier: str = "Nova Poshta Express",
) -> Shipment:
    existing = db.query(Shipment).filter(Shipment.order_id == order_id).first()
    if existing:
        return existing

    eta = (datetime.now(timezone.utc) + timedelta(days=2)).strftime("%Y-%m-%d")
    shipment = Shipment(
        order_id=order_id,
        user_id=user_id,
        tracking_number=f"TRK-MD-{uuid.uuid4().hex[:8].upper()}",
        carrier=carrier,
        shipping_address=shipping_address,
        status="SCHEDULED",
        estimated_delivery=eta,
    )
    db.add(shipment)
    db.commit()
    db.refresh(shipment)

    broker.publish(
        "delivery.scheduled",
        {
            "delivery_id": shipment.id,
            "order_id": shipment.order_id,
            "user_id": shipment.user_id,
            "tracking_number": shipment.tracking_number,
            "carrier": shipment.carrier,
            "estimated_delivery": shipment.estimated_delivery,
        },
    )
    logger.info(
        f"Scheduled shipment tracking={shipment.tracking_number} for order_id={order_id}"
    )
    return shipment


def on_payment_succeeded(data: Dict[str, Any]) -> None:
    """Async consumer: automatically schedules shipment when `payment.succeeded` arrives."""
    db = SessionLocal()
    try:
        _schedule_shipment(
            db=db,
            order_id=int(data["order_id"]),
            user_id=int(data["user_id"]),
            shipping_address=str(data.get("shipping_address", "Chisinau, bd. Stefan cel Mare 168")),
        )
    finally:
        db.close()


broker.subscribe("payment.succeeded", on_payment_succeeded)


class CreateShipmentRequest(BaseModel):
    order_id: int = Field(..., gt=0)
    user_id: int = Field(..., gt=0)
    shipping_address: str = Field(..., min_length=5)
    carrier: str = Field(default="Nova Poshta Express")


class UpdateShipmentStatusRequest(BaseModel):
    status: str = Field(..., pattern="^(SCHEDULED|IN_TRANSIT|OUT_FOR_DELIVERY|DELIVERED)$")


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Delivery Service (Microservice #9)",
    description="Manages order shipments, carrier assignment, and tracking numbers in isolated `delivery_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_shipment(s: Shipment) -> Dict[str, Any]:
    return {
        "id": s.id,
        "order_id": s.order_id,
        "user_id": s.user_id,
        "tracking_number": s.tracking_number,
        "carrier": s.carrier,
        "shipping_address": s.shipping_address,
        "status": s.status,
        "estimated_delivery": s.estimated_delivery,
        "created_at": s.created_at.isoformat() if s.created_at else None,
    }


@app.get("/api/deliveries", tags=["Deliveries"])
def list_deliveries(db: Session = Depends(get_db)) -> Dict[str, Any]:
    rows = db.query(Shipment).order_by(Shipment.id.desc()).all()
    return {"items": [_serialize_shipment(r) for r in rows], "total": len(rows)}


@app.get("/api/deliveries/order/{order_id}", tags=["Deliveries"])
def get_delivery_by_order(order_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    shipment = db.query(Shipment).filter(Shipment.order_id == order_id).first()
    if not shipment:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Shipment for order_id={order_id} not found",
        )
    return _serialize_shipment(shipment)


@app.post("/api/deliveries", status_code=status.HTTP_201_CREATED, tags=["Deliveries"])
def create_delivery(payload: CreateShipmentRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    shipment = _schedule_shipment(
        db=db,
        order_id=payload.order_id,
        user_id=payload.user_id,
        shipping_address=payload.shipping_address,
        carrier=payload.carrier,
    )
    return _serialize_shipment(shipment)


@app.patch("/api/deliveries/{delivery_id}/status", tags=["Deliveries"])
def update_delivery_status(
    delivery_id: int, payload: UpdateShipmentStatusRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    shipment = db.query(Shipment).filter(Shipment.id == delivery_id).first()
    if not shipment:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Shipment with id={delivery_id} not found",
        )
    shipment.status = payload.status
    db.commit()
    db.refresh(shipment)
    logger.info(f"Updated shipment id={delivery_id} status to {payload.status}")
    return _serialize_shipment(shipment)
