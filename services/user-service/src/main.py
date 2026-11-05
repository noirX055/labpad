from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import Column, DateTime, ForeignKey, Integer, String
from sqlalchemy.orm import Session, relationship

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "user-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "user_db")
broker = EventBroker(SERVICE_NAME)


class UserProfile(Base):
    __tablename__ = "user_profiles"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, unique=True, index=True, nullable=False)
    email = Column(String(255), unique=True, index=True, nullable=False)
    full_name = Column(String(255), nullable=False)
    role = Column(String(50), default="buyer", nullable=False)
    phone = Column(String(50), default="", nullable=False)
    city = Column(String(120), default="Chisinau", nullable=False)
    default_address = Column(String(500), default="bd. Stefan cel Mare 168", nullable=False)
    loyalty_tier = Column(String(50), default="STANDARD", nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    addresses = relationship("ShippingAddress", back_populates="profile", cascade="all, delete-orphan")


class ShippingAddress(Base):
    __tablename__ = "shipping_addresses"

    id = Column(Integer, primary_key=True, index=True)
    profile_id = Column(Integer, ForeignKey("user_profiles.id"), nullable=False)
    label = Column(String(80), default="Home", nullable=False)
    city = Column(String(120), nullable=False)
    street_address = Column(String(500), nullable=False)
    postal_code = Column(String(40), default="MD-2004", nullable=False)

    profile = relationship("UserProfile", back_populates="addresses")


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _seed_profiles() -> None:
    db = SessionLocal()
    try:
        if db.query(UserProfile).count() == 0:
            p1 = UserProfile(
                user_id=1,
                email="admin@marketplace.local",
                full_name="Platform Administrator",
                role="admin",
                phone="+373-60-000-001",
                city="Chisinau",
                default_address="str. Studentilor 9/7, UTM",
                loyalty_tier="PLATINUM",
            )
            p2 = UserProfile(
                user_id=2,
                email="artem@marketplace.local",
                full_name="Artem Voziyan",
                role="buyer",
                phone="+373-69-123-456",
                city="Chisinau",
                default_address="bd. Stefan cel Mare 168",
                loyalty_tier="GOLD",
            )
            db.add_all([p1, p2])
            db.commit()
    finally:
        db.close()


_seed_profiles()


def on_user_registered(data: Dict[str, Any]) -> None:
    """Async event handler triggered when auth-service publishes `user.registered`."""
    db = SessionLocal()
    try:
        uid = int(data["user_id"])
        existing = db.query(UserProfile).filter(UserProfile.user_id == uid).first()
        if not existing:
            profile = UserProfile(
                user_id=uid,
                email=data["email"],
                full_name=data["full_name"],
                role=data.get("role", "buyer"),
            )
            db.add(profile)
            db.commit()
            logger.info(f"Auto-created UserProfile from RabbitMQ event for user_id={uid}")
    finally:
        db.close()


broker.subscribe("user.registered", on_user_registered)


class UpdateProfileRequest(BaseModel):
    full_name: Optional[str] = Field(None, min_length=2, max_length=255)
    phone: Optional[str] = Field(None, max_length=50)
    city: Optional[str] = Field(None, max_length=120)
    default_address: Optional[str] = Field(None, max_length=500)


class AddAddressRequest(BaseModel):
    label: str = Field(default="Home", max_length=80)
    city: str = Field(..., min_length=2, max_length=120)
    street_address: str = Field(..., min_length=5, max_length=500)
    postal_code: str = Field(default="MD-2004", max_length=40)


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="User Service (Microservice #2)",
    description="Manages user profiles, loyalty tiers, and shipping addresses in isolated `user_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_profile(profile: UserProfile) -> Dict[str, Any]:
    return {
        "id": profile.id,
        "user_id": profile.user_id,
        "email": profile.email,
        "full_name": profile.full_name,
        "role": profile.role,
        "phone": profile.phone,
        "city": profile.city,
        "default_address": profile.default_address,
        "loyalty_tier": profile.loyalty_tier,
        "addresses": [
            {
                "id": a.id,
                "label": a.label,
                "city": a.city,
                "street_address": a.street_address,
                "postal_code": a.postal_code,
            }
            for a in profile.addresses
        ],
    }


@app.get("/api/users", tags=["Users"])
def list_users(db: Session = Depends(get_db)) -> Dict[str, Any]:
    profiles = db.query(UserProfile).all()
    return {"items": [_serialize_profile(p) for p in profiles], "total": len(profiles)}


@app.get("/api/users/{user_id}", tags=["Users"])
def get_user_profile(user_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    profile = db.query(UserProfile).filter(UserProfile.user_id == user_id).first()
    if not profile:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"User profile with user_id={user_id} not found",
        )
    return _serialize_profile(profile)


@app.put("/api/users/{user_id}", tags=["Users"])
def update_user_profile(
    user_id: int, payload: UpdateProfileRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    profile = db.query(UserProfile).filter(UserProfile.user_id == user_id).first()
    if not profile:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"User profile with user_id={user_id} not found",
        )
    if payload.full_name is not None:
        profile.full_name = payload.full_name
    if payload.phone is not None:
        profile.phone = payload.phone
    if payload.city is not None:
        profile.city = payload.city
    if payload.default_address is not None:
        profile.default_address = payload.default_address

    db.commit()
    db.refresh(profile)
    logger.info(f"Updated profile for user_id={user_id}")
    return _serialize_profile(profile)


@app.post("/api/users/{user_id}/addresses", status_code=status.HTTP_201_CREATED, tags=["Users"])
def add_shipping_address(
    user_id: int, payload: AddAddressRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    profile = db.query(UserProfile).filter(UserProfile.user_id == user_id).first()
    if not profile:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"User profile with user_id={user_id} not found",
        )
    address = ShippingAddress(
        profile_id=profile.id,
        label=payload.label,
        city=payload.city,
        street_address=payload.street_address,
        postal_code=payload.postal_code,
    )
    db.add(address)
    db.commit()
    db.refresh(profile)
    return _serialize_profile(profile)
