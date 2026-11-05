from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Column, DateTime, Integer, String, Text
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.http_client import ServiceHttpClient
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "review-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "review_db")
broker = EventBroker(SERVICE_NAME)


class ProductReview(Base):
    __tablename__ = "product_reviews"

    id = Column(Integer, primary_key=True, index=True)
    product_id = Column(Integer, index=True, nullable=False)
    user_id = Column(Integer, index=True, nullable=False)
    author_name = Column(String(120), nullable=False)
    rating = Column(Integer, nullable=False)
    title = Column(String(255), nullable=False)
    comment = Column(Text, nullable=False)
    verified_purchase = Column(Boolean, default=False, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _seed_reviews() -> None:
    db = SessionLocal()
    try:
        if db.query(ProductReview).count() == 0:
            initial = [
                ProductReview(
                    product_id=1,
                    user_id=2,
                    author_name="Artem Voziyan",
                    rating=5,
                    title="Идеален для Docker и микросервисов",
                    comment="MacBook Pro 16 M3 Max поднимает 20 контейнеров и локальные модели вообще без шума кулеров.",
                    verified_purchase=True,
                ),
                ProductReview(
                    product_id=3,
                    user_id=2,
                    author_name="Alex Dev",
                    rating=5,
                    title="Отличный ноутбук с RTX 4070 под AI/ML",
                    comment="Брал для обучения нейросетей и RAG-систем, экран OLED 240 Гц просто супер.",
                    verified_purchase=True,
                ),
                ProductReview(
                    product_id=6,
                    user_id=2,
                    author_name="Elena K.",
                    rating=5,
                    title="Лучшее шумоподавление",
                    comment="Sony WH-1000XM5 полностью отсекают шум в офисе, заряд держат 30 часов.",
                    verified_purchase=True,
                ),
            ]
            db.add_all(initial)
            db.commit()
    finally:
        db.close()


_seed_reviews()


class CreateReviewRequest(BaseModel):
    product_id: int = Field(..., gt=0)
    user_id: int = Field(..., gt=0)
    author_name: str = Field(default="Customer", min_length=2, max_length=120)
    rating: int = Field(..., ge=1, le=5)
    title: str = Field(..., min_length=3, max_length=255)
    comment: str = Field(..., min_length=5)


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Review Service (Microservice #10)",
    description="Manages customer product reviews and ratings, verifies purchases against Order Service, and publishes `review.created` events in isolated `review_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_review(r: ProductReview) -> Dict[str, Any]:
    return {
        "id": r.id,
        "product_id": r.product_id,
        "user_id": r.user_id,
        "author_name": r.author_name,
        "rating": r.rating,
        "title": r.title,
        "comment": r.comment,
        "verified_purchase": r.verified_purchase,
        "created_at": r.created_at.isoformat() if r.created_at else None,
    }


@app.get("/api/reviews", tags=["Reviews"])
def list_reviews(
    product_id: Optional[int] = Query(None),
    user_id: Optional[int] = Query(None),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    query = db.query(ProductReview)
    if product_id is not None:
        query = query.filter(ProductReview.product_id == product_id)
    if user_id is not None:
        query = query.filter(ProductReview.user_id == user_id)
    rows = query.order_by(ProductReview.id.desc()).all()
    return {"items": [_serialize_review(r) for r in rows], "total": len(rows)}


@app.post("/api/reviews", status_code=status.HTTP_201_CREATED, tags=["Reviews"])
def create_review(payload: CreateReviewRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    # Verify if the user has bought this product via order-service (non-blocking fallback)
    verified = False
    try:
        orders_resp = ServiceHttpClient.request(
            caller_service=SERVICE_NAME,
            target_service="order-service",
            method="GET",
            path="/api/orders",
            params={"user_id": payload.user_id},
        )
        for o in orders_resp.get("items", []):
            if o.get("status") in ("PAID", "SHIPPED", "DELIVERED"):
                for item in o.get("items", []):
                    if int(item.get("product_id", 0)) == payload.product_id:
                        verified = True
                        break
    except Exception:
        verified = False

    review = ProductReview(
        product_id=payload.product_id,
        user_id=payload.user_id,
        author_name=payload.author_name,
        rating=payload.rating,
        title=payload.title,
        comment=payload.comment,
        verified_purchase=verified,
    )
    db.add(review)
    db.commit()
    db.refresh(review)

    serialized = _serialize_review(review)
    broker.publish("review.created", serialized)
    logger.info(
        f"Created review id={review.id} for product_id={review.product_id}, rating={review.rating}"
    )
    return serialized
