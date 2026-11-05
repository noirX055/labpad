from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import Depends, HTTPException, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Column, DateTime, Integer, String
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger
from shared.messaging import EventBroker
from shared.redis_client import IsolatedRedisClient
from shared.security import (
    create_jwt_token,
    decode_jwt_token,
    get_current_user,
    hash_password,
    verify_password,
)

SERVICE_NAME = "auth-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "auth_db")
redis_auth = IsolatedRedisClient("REDIS_AUTH_URL", db_index=0)
broker = EventBroker(SERVICE_NAME)


class AuthUser(Base):
    __tablename__ = "auth_users"

    id = Column(Integer, primary_key=True, index=True)
    email = Column(String(255), unique=True, index=True, nullable=False)
    password_hash = Column(String(255), nullable=False)
    full_name = Column(String(255), nullable=False)
    role = Column(String(50), default="buyer", nullable=False)
    is_active = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _seed_default_accounts() -> None:
    db = SessionLocal()
    try:
        if db.query(AuthUser).count() == 0:
            admin = AuthUser(
                email="admin@marketplace.local",
                password_hash=hash_password("AdminPass123!"),
                full_name="Platform Administrator",
                role="admin",
            )
            demo = AuthUser(
                email="artem@marketplace.local",
                password_hash=hash_password("ArtemPass123!"),
                full_name="Artem Voziyan",
                role="buyer",
            )
            db.add_all([admin, demo])
            db.commit()
    finally:
        db.close()


_seed_default_accounts()


class RegisterRequest(BaseModel):
    email: str = Field(..., pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    password: str = Field(..., min_length=6, max_length=128)
    full_name: str = Field(..., min_length=2, max_length=120)
    role: str = Field(default="buyer", pattern="^(buyer|seller|admin)$")


class LoginRequest(BaseModel):
    email: str = Field(..., pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    password: str = Field(..., min_length=1)


class RefreshRequest(BaseModel):
    refresh_token: str


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Auth Service (Microservice #1)",
    description="Handles user registration, authentication, JWT issuance, refresh tokens, and token revocation via Redis DB 0.",
    db_engine=engine,
    redis_client=redis_auth,
    event_broker=broker,
)


@app.post("/api/auth/register", status_code=status.HTTP_201_CREATED, tags=["Auth"])
def register_user(payload: RegisterRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    existing = db.query(AuthUser).filter(AuthUser.email == payload.email.lower()).first()
    if existing:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"User with email '{payload.email}' is already registered",
        )

    user = AuthUser(
        email=payload.email.lower(),
        password_hash=hash_password(payload.password),
        full_name=payload.full_name,
        role=payload.role,
    )
    db.add(user)
    db.commit()
    db.refresh(user)

    access_token = create_jwt_token(user.id, user.email, user.role, token_type="access")
    refresh_token = create_jwt_token(
        user.id, user.email, user.role, token_type="refresh", expires_minutes=60 * 24 * 7
    )

    # Publish asynchronous event to RabbitMQ -> consumed by user-service and notification-service
    broker.publish(
        "user.registered",
        {
            "user_id": user.id,
            "email": user.email,
            "full_name": user.full_name,
            "role": user.role,
        },
    )

    logger.info(f"User registered successfully: user_id={user.id}, email={user.email}")
    return {
        "user": {
            "id": user.id,
            "email": user.email,
            "full_name": user.full_name,
            "role": user.role,
        },
        "access_token": access_token,
        "refresh_token": refresh_token,
        "token_type": "bearer",
    }


@app.post("/api/auth/login", tags=["Auth"])
def login_user(payload: LoginRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    user = db.query(AuthUser).filter(AuthUser.email == payload.email.lower()).first()
    if not user or not verify_password(payload.password, user.password_hash):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid email or password",
        )
    if not user.is_active:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="User account is deactivated",
        )

    access_token = create_jwt_token(user.id, user.email, user.role, token_type="access")
    refresh_token = create_jwt_token(
        user.id, user.email, user.role, token_type="refresh", expires_minutes=60 * 24 * 7
    )
    logger.info(f"User logged in: user_id={user.id}")
    return {
        "user": {
            "id": user.id,
            "email": user.email,
            "full_name": user.full_name,
            "role": user.role,
        },
        "access_token": access_token,
        "refresh_token": refresh_token,
        "token_type": "bearer",
    }


@app.post("/api/auth/refresh", tags=["Auth"])
def refresh_access_token(payload: RefreshRequest) -> Dict[str, Any]:
    claims = decode_jwt_token(payload.refresh_token)
    if claims.get("type") != "refresh":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Provided token is not a refresh token",
        )
    jti = claims.get("jti", "")
    if redis_auth.get(f"blacklist:{jti}"):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token has been revoked",
        )

    new_access = create_jwt_token(
        claims["user_id"], claims["email"], claims.get("role", "buyer"), token_type="access"
    )
    return {"access_token": new_access, "token_type": "bearer"}


@app.post("/api/auth/logout", tags=["Auth"])
def logout_user(claims: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
    jti = claims.get("jti", "")
    if jti:
        redis_auth.set(f"blacklist:{jti}", "revoked", ttl_seconds=7200)
    logger.info(f"Token revoked for user_id={claims.get('user_id')}")
    return {"status": "logged_out", "revoked_jti": jti}


@app.get("/api/auth/verify", tags=["Auth"])
def verify_token_endpoint(claims: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
    jti = claims.get("jti", "")
    if jti and redis_auth.get(f"blacklist:{jti}"):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token has been revoked",
        )
    return {"valid": True, "claims": claims}
