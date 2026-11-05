import contextvars
import json
import logging
import sys
from datetime import datetime, timezone
from typing import Optional

from shared.config import ServiceConfig

# Context variable to propagate Request-ID across async/sync calls within a service
request_id_ctx: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="system")


def get_request_id() -> str:
    return request_id_ctx.get()


def set_request_id(req_id: str) -> None:
    request_id_ctx.set(req_id)


class StructuredJsonFormatter(logging.Formatter):
    """
    Formats log records strictly as JSON according to Lab 2 Section 12 requirements:
    {
      "timestamp": "...",
      "service": "order-service",
      "level": "INFO",
      "request_id": "...",
      "message": "Order created"
    }
    """

    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        log_obj = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service": getattr(record, "service_name", self.service_name),
            "level": record.levelname,
            "request_id": getattr(record, "request_id", get_request_id()),
            "message": record.getMessage(),
        }
        if hasattr(record, "extra_data") and record.extra_data:
            log_obj["details"] = record.extra_data
        return json.dumps(log_obj, ensure_ascii=False)


def get_service_logger(service_name: str) -> logging.Logger:
    logger = logging.getLogger(service_name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(StructuredJsonFormatter(service_name))
        logger.addHandler(handler)
        level = getattr(logging, ServiceConfig.LOG_LEVEL.upper(), logging.INFO)
        logger.setLevel(level)
        logger.propagate = False
    return logger
