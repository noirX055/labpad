import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import httpx

from shared.config import DATA_DIR, ServiceConfig
from shared.logger import get_request_id, get_service_logger

EVENT_LOG_FILE: Path = DATA_DIR / "rabbitmq_events_log.json"


class EventBroker:
    """
    Asynchronous Message Broker abstraction (RabbitMQ Topic Exchange + Local Event Bus).
    - In Docker/K8s: publishes and consumes events over AMQP (`RabbitMQ` topic exchange `marketplace.events`)
      using `pika`.
    - In local multi-process or test environments without a RabbitMQ container:
      1) Persists every published event to `data/rabbitmq_events_log.json` (for full auditability),
      2) Dispatches events to in-process subscribers, and
      3) Asynchronously delivers events to `/internal/events` webhook endpoints of target microservices.
    """

    # Subscription routing table mapping routing_key -> list of consuming microservice names
    EVENT_SUBSCRIBERS: Dict[str, List[str]] = {
        "user.registered": ["user-service", "notification-service"],
        "product.created": ["inventory-service", "ai-assistant-service"],
        "product.updated": ["ai-assistant-service"],
        "order.created": ["payment-service", "notification-service"],
        "order.cancelled": ["inventory-service", "notification-service"],
        "payment.succeeded": ["order-service", "delivery-service", "notification-service"],
        "payment.failed": ["order-service", "notification-service"],
        "delivery.scheduled": ["order-service", "notification-service"],
        "review.created": ["catalog-service", "ai-assistant-service"],
    }

    _in_process_handlers: Dict[str, List[Callable[[str, Dict[str, Any]], None]]] = {}
    _lock = threading.Lock()

    def __init__(self, service_name: str):
        self.service_name = service_name
        self.logger = get_service_logger(service_name)
        self.rabbitmq_url = ServiceConfig.RABBITMQ_URL
        self._handlers: Dict[str, Callable[[Dict[str, Any]], None]] = {}

    def subscribe(self, routing_key: str, handler: Callable[[Dict[str, Any]], None]) -> None:
        """Registers an async/event handler for a specific routing key (e.g. 'order.created')."""
        self._handlers[routing_key] = handler

        def _wrapped(rk: str, payload: Dict[str, Any]) -> None:
            if rk == routing_key:
                try:
                    handler(payload)
                except Exception as exc:
                    self.logger.error(f"Error handling event {rk}: {exc}")

        with self._lock:
            self._in_process_handlers.setdefault(routing_key, []).append(_wrapped)

    def handle_incoming_event(self, routing_key: str, payload: Dict[str, Any]) -> bool:
        """Invoked by the service's `/internal/events` consumer endpoint or AMQP consumer."""
        handler = self._handlers.get(routing_key)
        if handler:
            self.logger.info(f"Consumed async event '{routing_key}' from broker")
            handler(payload)
            return True
        return False

    def publish(self, routing_key: str, data: Dict[str, Any]) -> str:
        """Publishes an asynchronous domain event to RabbitMQ and local subscribers."""
        event_id = f"evt-{uuid.uuid4().hex[:12]}"
        envelope = {
            "event_id": event_id,
            "routing_key": routing_key,
            "producer": self.service_name,
            "request_id": get_request_id(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "data": data,
        }

        self.logger.info(f"Published async event '{routing_key}' (event_id={event_id})")
        self._record_event_to_log(envelope)

        # 1. Try publishing to real RabbitMQ if configured and available
        if self.rabbitmq_url:
            self._publish_amqp(routing_key, envelope)

        # 2. Deliver to in-process subscribers (useful during unified test runs)
        in_proc = self._in_process_handlers.get(routing_key, [])
        if in_proc:
            for callback in in_proc:
                try:
                    callback(routing_key, data)
                except Exception as exc:
                    self.logger.error(f"In-process consumer error on {routing_key}: {exc}")
        else:
            # 3. Deliver asynchronously over HTTP `/internal/events` to subscribed microservices
            target_services = self.EVENT_SUBSCRIBERS.get(routing_key, [])
            for target in target_services:
                if target != self.service_name:
                    threading.Thread(
                        target=self._deliver_webhook,
                        args=(target, envelope),
                        daemon=True,
                    ).start()

        return event_id

    def _publish_amqp(self, routing_key: str, envelope: Dict[str, Any]) -> None:
        try:
            import pika  # type: ignore

            params = pika.URLParameters(self.rabbitmq_url)
            params.socket_timeout = 1.0
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.exchange_declare(
                exchange="marketplace.events", exchange_type="topic", durable=True
            )
            channel.basic_publish(
                exchange="marketplace.events",
                routing_key=routing_key,
                body=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,
                    correlation_id=envelope.get("request_id", "system"),
                ),
            )
            connection.close()
        except Exception:
            # Fallback is already handled by event bus
            pass

    def _deliver_webhook(self, target_service: str, envelope: Dict[str, Any]) -> None:
        base_url = ServiceConfig.get_service_url(target_service)
        try:
            with httpx.Client(timeout=3.0) as client:
                client.post(
                    f"{base_url}/internal/events",
                    json=envelope,
                    headers={"X-Request-ID": envelope.get("request_id", "system")},
                )
        except Exception:
            pass

    def _record_event_to_log(self, envelope: Dict[str, Any]) -> None:
        with self._lock:
            try:
                events = []
                if EVENT_LOG_FILE.exists():
                    events = json.loads(EVENT_LOG_FILE.read_text(encoding="utf-8"))
                events.append(envelope)
                if len(events) > 300:
                    events = events[-300:]
                EVENT_LOG_FILE.write_text(
                    json.dumps(events, ensure_ascii=False, indent=2), encoding="utf-8"
                )
            except Exception:
                pass
