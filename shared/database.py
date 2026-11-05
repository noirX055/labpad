from typing import Generator, Tuple
from sqlalchemy import create_engine, text
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from shared.config import ServiceConfig


class Base(DeclarativeBase):
    pass


def create_service_db(service_name: str, db_name: str) -> Tuple[any, sessionmaker]:
    """
    Creates an isolated SQLAlchemy engine and session factory for a specific microservice.
    Supports PostgreSQL (`postgresql+psycopg2://...`) in Docker/K8s and isolated SQLite per service locally.
    """
    db_url = ServiceConfig.get_database_url(service_name, db_name)
    connect_args = {"check_same_thread": False} if db_url.startswith("sqlite") else {}
    engine = create_engine(
        db_url,
        connect_args=connect_args,
        pool_pre_ping=True,
    )
    SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    return engine, SessionLocal


def check_db_connection(engine) -> bool:
    """Used by GET /ready endpoint to verify database connectivity."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False
