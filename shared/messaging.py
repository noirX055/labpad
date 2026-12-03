import json
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import httpx

from shared.config import DATA_DIR, ServiceConfig
from shared.logger import get_request_id, get_service_logger, set_request_id

EVENT_LOG_FILE: Path = DATA_DIR / "rabbitmq_events_log.json"


class EventBroker:
    """
    Asynchronous Message Broker abstraction (RabbitMQ Topic Exchange + Local Event Bus).
    - In Docker/K8s: publishes and consumes events over AMQP (`RabbitMQ` topic exchange `marketplace.events`)
      using `pika`, creating a dedicated durable queue `<service_name>.events` per microservice.
    - In local multi-process or test environments without a RabbitMQ container:
      1) Persists every published event to `data/rabbitmq_events_log.json` (for full auditability),
      2) Dispatches events to in-process subscribers, and
      3) Asynchronously delivers events to `/internal/events` webhook endpoints of target microservices.
    """

    EXCHANGE_NAME = "marketplace.events"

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
        self._consumer_started = False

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

    def start_consumer(self) -> None:
        """Starts background AMQP consumer thread if RABBITMQ_URL and handlers are configured."""
        if self._consumer_started or not self.rabbitmq_url or not self._handlers:
            return
        self._consumer_started = True
        thread = threading.Thread(
            target=self._consume_amqp_loop,
            name=f"{self.service_name}-amqp-consumer",
            daemon=True,
        )
        thread.start()

    def _consume_amqp_loop(self) -> None:
        try:
            import pika  # type: ignore
        except ImportError:
            self.logger.warning("pika is not installed; AMQP consumer disabled, using HTTP fallback")
            return

        queue_name = f"{self.service_name}.events"
        while True:
            try:
                params = pika.URLParameters(self.rabbitmq_url)
                params.heartbeat = 30
                params.blocked_connection_timeout = 15
                connection = pika.BlockingConnection(params)
                channel = connection.channel()
                channel.exchange_declare(
                    exchange=self.EXCHANGE_NAME, exchange_type="topic", durable=True
                )
                channel.queue_declare(queue=queue_name, durable=True)
                for routing_key in self._handlers.keys():
                    channel.queue_bind(
                        exchange=self.EXCHANGE_NAME, queue=queue_name, routing_key=routing_key
                    )
                channel.basic_qos(prefetch_count=10)

                def _on_message(ch, method, properties, body):
                    try:
                        envelope = json.loads(body.decode("utf-8"))
                        rk = envelope.get("routing_key") or method.routing_key
                        data = envelope.get("data", {})
                        req_id = envelope.get("request_id")
                        if req_id:
                            set_request_id(req_id)
                        self.handle_incoming_event(rk, data)
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                    except Exception as exc:
                        self.logger.error(f"Failed to process AMQP message: {exc}")
                        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

                channel.basic_consume(queue=queue_name, on_message_callback=_on_message)
                self.logger.info(
                    f"AMQP consumer listening on queue '{queue_name}' for {list(self._handlers.keys())}"
                )
                channel.start_consuming()
            except Exception as exc:
                self.logger.warning(f"AMQP consumer disconnected ({exc}); reconnecting in 3s...")
                time.sleep(3)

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

        # 1. Deliver to in-process subscribers (used during unified pytest runs)
        in_proc = self._in_process_handlers.get(routing_key, [])
        if in_proc:
            for callback in in_proc:
                try:
                    callback(routing_key, data)
                except Exception as exc:
                    self.logger.error(f"In-process consumer error on {routing_key}: {exc}")
            return event_id

        # 2. Try publishing to real RabbitMQ if configured and available
        published_amqp = False
        if self.rabbitmq_url:
            published_amqp = self._publish_amqp(routing_key, envelope)

        # 3. Fallback: deliver asynchronously over HTTP `/internal/events` when AMQP is unavailable
        if not published_amqp:
            target_services = self.EVENT_SUBSCRIBERS.get(routing_key, [])
            for target in target_services:
                if target != self.service_name:
                    threading.Thread(
                        target=self._deliver_webhook,
                        args=(target, envelope),
                        daemon=True,
                    ).start()

        return event_id

    def _publish_amqp(self, routing_key: str, envelope: Dict[str, Any]) -> bool:
        try:
            import pika  # type: ignore

            params = pika.URLParameters(self.rabbitmq_url)
            params.socket_timeout = 1.5
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.exchange_declare(
                exchange=self.EXCHANGE_NAME, exchange_type="topic", durable=True
            )
            channel.basic_publish(
                exchange=self.EXCHANGE_NAME,
                routing_key=routing_key,
                body=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,
                    correlation_id=envelope.get("request_id", "system"),
                ),
            )
            connection.close()
            return True
        except Exception as exc:
            self.logger.warning(f"AMQP publish failed ({exc}); using HTTP webhook fallback")
            return False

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
