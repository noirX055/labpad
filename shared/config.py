import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)

load_dotenv(BASE_DIR / ".env")


class ServiceConfig:
    """Centralized configuration management via environment variables."""

    ENVIRONMENT: str = os.getenv("ENVIRONMENT", "development")
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")
    JWT_SECRET: str = os.getenv("JWT_SECRET", "super-secret-jwt-key-for-lab2-microservices-2026")
    JWT_ALGORITHM: str = os.getenv("JWT_ALGORITHM", "HS256")
    JWT_EXPIRE_MINUTES: int = int(os.getenv("JWT_EXPIRE_MINUTES", "120"))

    RABBITMQ_URL: str = os.getenv("RABBITMQ_URL", "")

    # Service URLs (defaulting to localhost ports for local multi-process mode, overridden in Docker/K8s)
    SERVICE_PORTS = {
        "api-gateway": 8000,
        "auth-service": 8001,
        "user-service": 8002,
        "catalog-service": 8003,
        "inventory-service": 8004,
        "cart-service": 8005,
        "pricing-service": 8006,
        "order-service": 8007,
        "payment-service": 8008,
        "delivery-service": 8009,
        "review-service": 8010,
        "notification-service": 8011,
        "ai-assistant-service": 8012,
    }

    @classmethod
    def get_service_url(cls, service_name: str) -> str:
        env_key = service_name.upper().replace("-", "_") + "_URL"
        default_port = cls.SERVICE_PORTS.get(service_name, 8000)
        return os.getenv(env_key, f"http://127.0.0.1:{default_port}")

    @classmethod
    def get_database_url(cls, service_name: str, db_name: str) -> str:
        """
        Returns the isolated Database-per-Service URL.
        In Docker/K8s: uses PostgreSQL isolated logical DB (e.g., postgresql+psycopg2://postgres:postgres@postgres:5432/order_db).
        In local dev/test without Docker: uses isolated SQLite DB file in data/<db_name>.sqlite.
        """
        env_key = service_name.upper().replace("-SERVICE", "").replace("-", "_") + "_DATABASE_URL"
        configured_url = os.getenv(env_key)
        if configured_url:
            return configured_url
        sqlite_path = (DATA_DIR / f"{db_name}.sqlite").as_posix()
        return f"sqlite:///{sqlite_path}"

    @classmethod
    def get_redis_url(cls, env_key: str, db_index: int) -> str:
        return os.getenv(env_key, f"redis://localhost:6379/{db_index}")
