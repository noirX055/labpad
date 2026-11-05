import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import Column, DateTime, Float, Integer, String, Text
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.http_client import ServiceHttpClient
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "order-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "order_db")
broker = EventBroker(SERVICE_NAME)


class Order(Base):
    __tablename__ = "orders"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, index=True, nullable=False)
    status = Column(String(40), default="PENDING", index=True, nullable=False)
    items_json = Column(Text, nullable=False)
    subtotal = Column(Float, nullable=False)
    discount_amount = Column(Float, default=0.0, nullable=False)
    shipping_fee = Column(Float, default=0.0, nullable=False)
    total_amount = Column(Float, nullable=False)
    promo_code = Column(String(50), nullable=True)
    shipping_address = Column(String(500), nullable=False)
    payment_method = Column(String(50), default="card", nullable=False)
    tracking_number = Column(String(100), nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def on_payment_succeeded(data: Dict[str, Any]) -> None:
    db = SessionLocal()
    try:
        oid = int(data.get("order_id", 0))
        order = db.query(Order).filter(Order.id == oid).first()
        if order and order.status == "PENDING":
            order.status = "PAID"
            order.updated_at = datetime.now(timezone.utc)
            db.commit()
            logger.info(f"Order id={oid} transitioned to PAID via RabbitMQ `payment.succeeded`")
    finally:
        db.close()


def on_payment_failed(data: Dict[str, Any]) -> None:
    db = SessionLocal()
    try:
        oid = int(data.get("order_id", 0))
        order = db.query(Order).filter(Order.id == oid).first()
        if order:
            order.status = "PAYMENT_FAILED"
            order.updated_at = datetime.now(timezone.utc)
            db.commit()
            logger.warning(f"Order id={oid} marked as PAYMENT_FAILED")
    finally:
        db.close()


def on_delivery_scheduled(data: Dict[str, Any]) -> None:
    db = SessionLocal()
    try:
        oid = int(data.get("order_id", 0))
        order = db.query(Order).filter(Order.id == oid).first()
        if order:
            order.status = "SHIPPED"
            order.tracking_number = data.get("tracking_number")
            order.updated_at = datetime.now(timezone.utc)
            db.commit()
            logger.info(
                f"Order id={oid} transitioned to SHIPPED (tracking={order.tracking_number})"
            )
    finally:
        db.close()


broker.subscribe("payment.succeeded", on_payment_succeeded)
broker.subscribe("payment.failed", on_payment_failed)
broker.subscribe("delivery.scheduled", on_delivery_scheduled)


class OrderItemInput(BaseModel):
    product_id: int = Field(..., gt=0)
    quantity: int = Field(..., gt=0, le=50)


class CreateOrderRequest(BaseModel):
    user_id: int = Field(..., gt=0)
    items: List[OrderItemInput] = Field(..., min_length=1)
    promo_code: Optional[str] = None
    shipping_address: str = Field(default="Chisinau, bd. Stefan cel Mare 168", min_length=5)
    payment_method: str = Field(default="card")


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Order Service (Microservice #7)",
    description="Orchestrates order creation (Catalog -> Pricing -> Inventory reservation) and manages order lifecycle via RabbitMQ events in isolated `order_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_order(o: Order) -> Dict[str, Any]:
    try:
        items = json.loads(o.items_json or "[]")
    except Exception:
        items = []
    return {
        "id": o.id,
        "user_id": o.user_id,
        "status": o.status,
        "items": items,
        "subtotal": o.subtotal,
        "discount_amount": o.discount_amount,
        "shipping_fee": o.shipping_fee,
        "total_amount": o.total_amount,
        "promo_code": o.promo_code,
        "shipping_address": o.shipping_address,
        "payment_method": o.payment_method,
        "tracking_number": o.tracking_number,
        "created_at": o.created_at.isoformat() if o.created_at else None,
        "updated_at": o.updated_at.isoformat() if o.updated_at else None,
    }


@app.post("/api/orders", status_code=status.HTTP_201_CREATED, tags=["Orders"])
def create_order(payload: CreateOrderRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    # Step 1: Fetch product details synchronously from catalog-service
    enriched_items = []
    pricing_lines = []
    reserve_lines = []

    for line in payload.items:
        product = ServiceHttpClient.request(
            caller_service=SERVICE_NAME,
            target_service="catalog-service",
            method="GET",
            path=f"/api/products/{line.product_id}",
        )
        enriched_items.append(
            {
                "product_id": line.product_id,
                "sku": product["sku"],
                "name": product["name"],
                "unit_price": product["price"],
                "quantity": line.quantity,
                "line_total": round(float(product["price"]) * line.quantity, 2),
            }
        )
        pricing_lines.append(
            {
                "product_id": line.product_id,
                "unit_price": product["price"],
                "quantity": line.quantity,
            }
        )
        reserve_lines.append({"product_id": line.product_id, "quantity": line.quantity})

    # Step 2: Calculate discounts & shipping via pricing-service
    pricing_res = ServiceHttpClient.request(
        caller_service=SERVICE_NAME,
        target_service="pricing-service",
        method="POST",
        path="/api/pricing/calculate",
        json_body={"items": pricing_lines, "promo_code": payload.promo_code},
    )

    # Step 3: Reserve stock synchronously in inventory-service
    ServiceHttpClient.request(
        caller_service=SERVICE_NAME,
        target_service="inventory-service",
        method="POST",
        path="/api/inventory/reserve",
        json_body={"order_reference": f"user-{payload.user_id}", "items": reserve_lines},
    )

    # Step 4: Save Order in isolated `order_db`
    order = Order(
        user_id=payload.user_id,
        status="PENDING",
        items_json=json.dumps(enriched_items, ensure_ascii=False),
        subtotal=pricing_res["subtotal"],
        discount_amount=pricing_res["discount_amount"],
        shipping_fee=pricing_res["shipping_fee"],
        total_amount=pricing_res["final_total"],
        promo_code=pricing_res.get("applied_promo"),
        shipping_address=payload.shipping_address,
        payment_method=payload.payment_method,
    )
    db.add(order)
    db.commit()
    db.refresh(order)

    serialized = _serialize_order(order)

    # Step 5: Publish `order.created` to RabbitMQ -> triggers payment-service & notification-service
    broker.publish(
        "order.created",
        {
            "order_id": order.id,
            "user_id": order.user_id,
            "total_amount": order.total_amount,
            "payment_method": order.payment_method,
            "shipping_address": order.shipping_address,
            "items": enriched_items,
        },
    )
    db.refresh(order)
    logger.info(f"Order created: order_id={order.id}, total=${order.total_amount}")
    return _serialize_order(order)


@app.get("/api/orders", tags=["Orders"])
def list_orders(
    user_id: Optional[int] = Query(None),
    status_filter: Optional[str] = Query(None, alias="status"),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    query = db.query(Order)
    if user_id is not None:
        query = query.filter(Order.user_id == user_id)
    if status_filter:
        query = query.filter(Order.status == status_filter.upper())
    orders = query.order_by(Order.id.desc()).all()
    return {"items": [_serialize_order(o) for o in orders], "total": len(orders)}


@app.get("/api/orders/{order_id}", tags=["Orders"])
def get_order(order_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    order = db.query(Order).filter(Order.id == order_id).first()
    if not order:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Order with id={order_id} not found",
        )
    return _serialize_order(order)


@app.post("/api/orders/{order_id}/cancel", tags=["Orders"])
def cancel_order(order_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    order = db.query(Order).filter(Order.id == order_id).first()
    if not order:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Order with id={order_id} not found",
        )
    if order.status == "CANCELLED":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Order is already cancelled",
        )
    order.status = "CANCELLED"
    order.updated_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(order)

    serialized = _serialize_order(order)
    broker.publish(
        "order.cancelled",
        {
            "order_id": order.id,
            "user_id": order.user_id,
            "items": serialized["items"],
        },
    )
    logger.info(f"Order id={order.id} cancelled and stock release event published")
    return serialized
