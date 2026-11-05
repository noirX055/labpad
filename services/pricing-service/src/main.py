from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Column, DateTime, Float, Integer, String
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger

SERVICE_NAME = "pricing-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "pricing_db")


class PromoCode(Base):
    __tablename__ = "promo_codes"

    id = Column(Integer, primary_key=True, index=True)
    code = Column(String(50), unique=True, index=True, nullable=False)
    discount_percent = Column(Float, nullable=False)
    min_order_amount = Column(Float, default=0.0, nullable=False)
    description = Column(String(255), nullable=False)
    is_active = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _seed_promos() -> None:
    db = SessionLocal()
    try:
        if db.query(PromoCode).count() == 0:
            promos = [
                PromoCode(
                    code="WELCOME10",
                    discount_percent=10.0,
                    min_order_amount=50.0,
                    description="Скидка 10% на первый заказ от $50",
                ),
                PromoCode(
                    code="STUDENT15",
                    discount_percent=15.0,
                    min_order_amount=100.0,
                    description="Студенческая скидка 15% на технику для учёбы и разработки",
                ),
                PromoCode(
                    code="VIP20",
                    discount_percent=20.0,
                    min_order_amount=1000.0,
                    description="Скидка 20% на крупные заказы от $1000",
                ),
                PromoCode(
                    code="AI2026",
                    discount_percent=12.0,
                    min_order_amount=200.0,
                    description="Специальный промокод от AI-консультанта (12%)",
                ),
            ]
            db.add_all(promos)
            db.commit()
    finally:
        db.close()


_seed_promos()


class PriceLineItem(BaseModel):
    product_id: int
    unit_price: float = Field(..., gt=0)
    quantity: int = Field(..., gt=0)


class CalculatePriceRequest(BaseModel):
    items: List[PriceLineItem]
    promo_code: Optional[str] = None


class CreatePromoRequest(BaseModel):
    code: str = Field(..., min_length=3, max_length=50)
    discount_percent: float = Field(..., gt=0, le=70)
    min_order_amount: float = Field(default=0.0, ge=0)
    description: str = Field(..., min_length=3, max_length=255)


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Pricing & Promo Service (Microservice #6)",
    description="Calculates dynamic cart totals, volume discounts, taxes, and validates promo codes in isolated `pricing_db`.",
    db_engine=engine,
)


@app.get("/api/pricing/promos", tags=["Pricing"])
def list_promos(db: Session = Depends(get_db)) -> Dict[str, Any]:
    rows = db.query(PromoCode).filter(PromoCode.is_active.is_(True)).all()
    return {
        "items": [
            {
                "id": r.id,
                "code": r.code,
                "discount_percent": r.discount_percent,
                "min_order_amount": r.min_order_amount,
                "description": r.description,
            }
            for r in rows
        ]
    }


@app.post("/api/pricing/promos", status_code=status.HTTP_201_CREATED, tags=["Pricing"])
def create_promo(payload: CreatePromoRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    code_up = payload.code.strip().upper()
    if db.query(PromoCode).filter(PromoCode.code == code_up).first():
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Promo code '{code_up}' already exists",
        )
    promo = PromoCode(
        code=code_up,
        discount_percent=payload.discount_percent,
        min_order_amount=payload.min_order_amount,
        description=payload.description,
    )
    db.add(promo)
    db.commit()
    db.refresh(promo)
    return {
        "id": promo.id,
        "code": promo.code,
        "discount_percent": promo.discount_percent,
        "min_order_amount": promo.min_order_amount,
        "description": promo.description,
    }


@app.post("/api/pricing/calculate", tags=["Pricing"])
def calculate_price(
    payload: CalculatePriceRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    subtotal = round(sum(item.unit_price * item.quantity for item in payload.items), 2)
    discount_percent = 0.0
    applied_promo = None

    if payload.promo_code:
        code_up = payload.promo_code.strip().upper()
        promo = (
            db.query(PromoCode)
            .filter(PromoCode.code == code_up, PromoCode.is_active.is_(True))
            .first()
        )
        if not promo:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Promo code '{code_up}' is invalid or expired",
            )
        if subtotal < promo.min_order_amount:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Promo code '{code_up}' requires a minimum subtotal of ${promo.min_order_amount}",
            )
        discount_percent = promo.discount_percent
        applied_promo = promo.code

    discount_amount = round(subtotal * (discount_percent / 100.0), 2)
    discounted_subtotal = round(subtotal - discount_amount, 2)
    shipping_fee = 0.0 if discounted_subtotal >= 500.0 or discounted_subtotal == 0 else 15.0
    final_total = round(discounted_subtotal + shipping_fee, 2)

    logger.info(
        f"Calculated pricing: subtotal=${subtotal}, promo={applied_promo}, final_total=${final_total}"
    )
    return {
        "subtotal": subtotal,
        "applied_promo": applied_promo,
        "discount_percent": discount_percent,
        "discount_amount": discount_amount,
        "shipping_fee": shipping_fee,
        "final_total": final_total,
        "currency": "USD",
    }
