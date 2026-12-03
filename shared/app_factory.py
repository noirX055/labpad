import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from shared.database import check_db_connection
from shared.logger import get_request_id, get_service_logger, set_request_id
from shared.messaging import EventBroker


def create_microservice_app(
    service_name: str,
    title: str,
    description: str,
    version: str = "1.0.0",
    db_engine: Any = None,
    redis_client: Any = None,
    event_broker: Optional[EventBroker] = None,
) -> FastAPI:
    """
    Factory that builds a standardized FastAPI microservice meeting all Lab 2 & Lab 3 requirements:
    - OpenAPI / Swagger UI documentation (`/docs`, `/openapi.json`)
    - Structured JSON logging with Request-ID propagation (`X-Request-ID`)
    - Standardized error handling (no raw stack traces exposed to clients)
    - Health check (`GET /health`) and Readiness check (`GET /ready`) for Docker/Kubernetes probes
    - Internal asynchronous event consumer webhook (`POST /internal/events`)
    """
    logger = get_service_logger(service_name)

    app = FastAPI(
        title=title,
        description=description,
        version=version,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def request_logging_and_tracing_middleware(request: Request, call_next: Callable):
        req_id = request.headers.get("X-Request-ID") or f"req-{uuid.uuid4().hex[:12]}"
        set_request_id(req_id)
        start_time = time.perf_counter()

        logger.info(f"Incoming {request.method} {request.url.path}")
        response = await call_next(request)
        duration_ms = round((time.perf_counter() - start_time) * 1000, 2)

        response.headers["X-Request-ID"] = req_id
        response.headers["X-Service-Name"] = service_name
        logger.info(
            f"Completed {request.method} {request.url.path} -> HTTP {response.status_code} ({duration_ms} ms)"
        )
        return response

    # ========================================================================
    # Unified Error Handlers (Section 11: No raw stack traces to user)
    # ========================================================================

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException):
        logger.warning(f"HTTPException {exc.status_code} on {request.url.path}: {exc.detail}")
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": {
                    "code": exc.status_code,
                    "service": service_name,
                    "request_id": get_request_id(),
                    "message": exc.detail,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            },
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        errors = [
            {"field": ".".join(str(loc) for loc in err["loc"]), "issue": err["msg"]}
            for err in exc.errors()
        ]
        logger.warning(f"Validation error on {request.url.path}: {errors}")
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={
                "error": {
                    "code": 422,
                    "service": service_name,
                    "request_id": get_request_id(),
                    "message": "Invalid input parameters",
                    "validation_errors": errors,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            },
        )

    @app.exception_handler(SQLAlchemyError)
    async def database_exception_handler(request: Request, exc: SQLAlchemyError):
        logger.error(f"Database error on {request.url.path}: {exc.__class__.__name__}")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "error": {
                    "code": 503,
                    "service": service_name,
                    "request_id": get_request_id(),
                    "message": "Database operation failed. Please retry later.",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            },
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception):
        logger.error(f"Unhandled exception on {request.url.path}: {exc.__class__.__name__}: {exc}")
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={
                "error": {
                    "code": 500,
                    "service": service_name,
                    "request_id": get_request_id(),
                    "message": "Internal server error occurred.",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            },
        )

    # ========================================================================
    # Health & Readiness Probes (Section 9 of Lab 2 & Section 10 of Lab 3)
    # ========================================================================

    @app.get("/health", tags=["Health & Readiness"], summary="Liveness probe")
    def health_check() -> Dict[str, Any]:
        return {
            "status": "healthy",
            "service": service_name,
            "version": version,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @app.get("/ready", tags=["Health & Readiness"], summary="Readiness probe")
    def readiness_check() -> JSONResponse:
        checks: Dict[str, str] = {}
        is_ready = True

        if db_engine is not None:
            db_ok = check_db_connection(db_engine)
            checks["database"] = "connected" if db_ok else "disconnected"
            if not db_ok:
                is_ready = False

        if redis_client is not None:
            redis_ok = redis_client.ping()
            checks["redis"] = "connected" if redis_ok else "disconnected"
            if not redis_ok:
                is_ready = False

        status_code = status.HTTP_200_OK if is_ready else status.HTTP_503_SERVICE_UNAVAILABLE
        return JSONResponse(
            status_code=status_code,
            content={
                "status": "ready" if is_ready else "not_ready",
                "service": service_name,
                "dependencies": checks,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        )

    @app.post("/internal/events", include_in_schema=False)
    def receive_internal_event(envelope: Dict[str, Any]) -> Dict[str, Any]:
        routing_key = envelope.get("routing_key", "")
        data = envelope.get("data", {})
        handled = False
        if event_broker is not None and routing_key:
            handled = event_broker.handle_incoming_event(routing_key, data)
        return {"status": "processed" if handled else "ignored", "routing_key": routing_key}

    @app.on_event("startup")
    def start_event_broker_consumer() -> None:
        if event_broker is not None:
            event_broker.start_consumer()

    return app
