import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import Depends, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse

from shared.app_factory import create_microservice_app
from shared.config import ServiceConfig
from shared.http_client import ServiceHttpClient
from shared.logger import get_service_logger
from shared.messaging import EVENT_LOG_FILE
from shared.security import decode_jwt_token, get_current_user, require_roles

SERVICE_NAME = "api-gateway"
logger = get_service_logger(SERVICE_NAME)

# Sliding window Rate Limiter state: client_ip -> list of request timestamps
RATE_LIMIT_MAX_REQUESTS = 120
RATE_LIMIT_WINDOW_SECONDS = 60
_rate_buckets: Dict[str, List[float]] = defaultdict(list)

ALL_12_MICROSERVICES = [
    {"id": 1, "name": "auth-service", "port": 8001, "db": "PostgreSQL (auth_db) + Redis (DB 0)", "domain": "JWT Auth & RBAC"},
    {"id": 2, "name": "user-service", "port": 8002, "db": "PostgreSQL (user_db)", "domain": "Profiles & Addresses"},
    {"id": 3, "name": "catalog-service", "port": 8003, "db": "PostgreSQL (catalog_db)", "domain": "Products & Categories"},
    {"id": 4, "name": "inventory-service", "port": 8004, "db": "PostgreSQL (inventory_db)", "domain": "Warehouse Stock & Reservations"},
    {"id": 5, "name": "cart-service", "port": 8005, "db": "Redis (DB 1)", "domain": "Shopping Cart"},
    {"id": 6, "name": "pricing-service", "port": 8006, "db": "PostgreSQL (pricing_db)", "domain": "Promos, Discounts & Taxes"},
    {"id": 7, "name": "order-service", "port": 8007, "db": "PostgreSQL (order_db)", "domain": "Order Saga Orchestrator"},
    {"id": 8, "name": "payment-service", "port": 8008, "db": "PostgreSQL (payment_db)", "domain": "Idempotent Payments & Refunds"},
    {"id": 9, "name": "delivery-service", "port": 8009, "db": "PostgreSQL (delivery_db)", "domain": "Shipments & Carrier Tracking"},
    {"id": 10, "name": "review-service", "port": 8010, "db": "PostgreSQL (review_db)", "domain": "Verified Product Reviews"},
    {"id": 11, "name": "notification-service", "port": 8011, "db": "PostgreSQL (notification_db)", "domain": "Event-Driven Notifications"},
    {"id": 12, "name": "ai-assistant-service", "port": 8012, "db": "PostgreSQL (ai_assistant_db) + Redis (DB 2)", "domain": "Free AI RAG Assistant & Search"},
]

app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="API Gateway — AI E-Commerce Marketplace (12 Microservices)",
    description=(
        "Central API Gateway responsible for Routing, JWT Authentication/Authorization, "
        "Rate Limiting, Request Aggregation, and Structured Logging across all 12 backend microservices."
    ),
)


@app.middleware("http")
async def rate_limiting_middleware(request: Request, call_next):
    client_ip = request.client.host if request.client else "127.0.0.1"
    now = time.time()
    window_start = now - RATE_LIMIT_WINDOW_SECONDS

    timestamps = [t for t in _rate_buckets[client_ip] if t > window_start]
    if len(timestamps) >= RATE_LIMIT_MAX_REQUESTS:
        logger.warning(f"Rate limit exceeded for IP {client_ip}")
        from fastapi.responses import JSONResponse

        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content={
                "error": {
                    "code": 429,
                    "service": SERVICE_NAME,
                    "message": "Rate limit exceeded. Please slow down.",
                }
            },
        )

    timestamps.append(now)
    _rate_buckets[client_ip] = timestamps
    response = await call_next(request)
    response.headers["X-RateLimit-Limit"] = str(RATE_LIMIT_MAX_REQUESTS)
    response.headers["X-RateLimit-Remaining"] = str(max(0, RATE_LIMIT_MAX_REQUESTS - len(timestamps)))
    return response


# ============================================================================
# 1. Gateway Aggregation Endpoints
# ============================================================================

@app.get("/api/gateway/topology", tags=["Gateway Aggregation"])
def get_cluster_topology() -> Dict[str, Any]:
    """Checks live health of all 12 microservices and returns full database & event bus topology."""
    services_status = []
    healthy_count = 0
    for svc in ALL_12_MICROSERVICES:
        try:
            health = ServiceHttpClient.request(
                caller_service=SERVICE_NAME,
                target_service=svc["name"],
                method="GET",
                path="/health",
                timeout=1.5,
            )
            st = health.get("status", "healthy")
            healthy_count += 1
        except Exception:
            st = "unreachable"

        services_status.append(
            {
                **svc,
                "url": ServiceConfig.get_service_url(svc["name"]),
                "status": st,
            }
        )

    recent_events = []
    if EVENT_LOG_FILE.exists():
        try:
            recent_events = json.loads(EVENT_LOG_FILE.read_text(encoding="utf-8"))[-15:]
            recent_events.reverse()
        except Exception:
            recent_events = []

    return {
        "gateway": SERVICE_NAME,
        "total_business_microservices": len(ALL_12_MICROSERVICES),
        "healthy_microservices": healthy_count,
        "database_architecture": {
            "postgres_container": "postgres:16-alpine (11 isolated logical databases via init-databases.sql)",
            "redis_container": "redis:7-alpine (3 isolated logical DBs: /0 auth, /1 cart, /2 ai-cache)",
            "message_broker": "rabbitmq:3-management-alpine (topic exchange: marketplace.events)",
        },
        "services": services_status,
        "recent_async_events": recent_events,
    }


@app.get("/api/gateway/storefront/products/{product_id}", tags=["Gateway Aggregation"])
def get_aggregated_product_card(product_id: int) -> Dict[str, Any]:
    """
    Aggregates data from 4 microservices in a single API Gateway call:
    1. `catalog-service` (product details & specs)
    2. `inventory-service` (real-time warehouse stock)
    3. `review-service` (customer reviews)
    4. `pricing-service` (available promo codes)
    """
    product = ServiceHttpClient.request(
        SERVICE_NAME, "catalog-service", "GET", f"/api/products/{product_id}"
    )
    inventory = ServiceHttpClient.request(
        SERVICE_NAME, "inventory-service", "GET", f"/api/inventory/{product_id}"
    )
    reviews = ServiceHttpClient.request(
        SERVICE_NAME, "review-service", "GET", "/api/reviews", params={"product_id": product_id}
    )
    promos = ServiceHttpClient.request(
        SERVICE_NAME, "pricing-service", "GET", "/api/pricing/promos"
    )
    return {
        "product": product,
        "inventory": inventory,
        "reviews": reviews.get("items", []),
        "available_promos": promos.get("items", []),
        "aggregated_by": SERVICE_NAME,
    }


@app.get("/api/gateway/orders/{order_id}/full", tags=["Gateway Aggregation"])
def get_aggregated_order_details(order_id: int) -> Dict[str, Any]:
    """
    Aggregates complete order status across 4 microservices:
    1. `order-service`
    2. `payment-service`
    3. `delivery-service`
    4. `notification-service`
    """
    order = ServiceHttpClient.request(
        SERVICE_NAME, "order-service", "GET", f"/api/orders/{order_id}"
    )
    try:
        payment = ServiceHttpClient.request(
            SERVICE_NAME, "payment-service", "GET", f"/api/payments/order/{order_id}"
        )
    except Exception:
        payment = None

    try:
        delivery = ServiceHttpClient.request(
            SERVICE_NAME, "delivery-service", "GET", f"/api/deliveries/order/{order_id}"
        )
    except Exception:
        delivery = None

    try:
        notifs = ServiceHttpClient.request(
            SERVICE_NAME,
            "notification-service",
            "GET",
            "/api/notifications",
            params={"user_id": order["user_id"]},
        ).get("items", [])
    except Exception:
        notifs = []

    return {
        "order": order,
        "payment": payment,
        "delivery": delivery,
        "user_notifications": notifs[:10],
        "aggregated_by": SERVICE_NAME,
    }


# ============================================================================
# 2. Gateway Routing to All 12 Backend Microservices
# ============================================================================

@app.post("/api/auth/register", status_code=status.HTTP_201_CREATED, tags=["1. Auth Service"])
def gw_register(payload: Dict[str, Any]) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "auth-service", "POST", "/api/auth/register", json_body=payload
    )


@app.post("/api/auth/login", tags=["1. Auth Service"])
def gw_login(payload: Dict[str, Any]) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "auth-service", "POST", "/api/auth/login", json_body=payload
    )


@app.get("/api/users/{user_id}", tags=["2. User Service"])
def gw_get_user(user_id: int) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "user-service", "GET", f"/api/users/{user_id}"
    )


@app.put("/api/users/{user_id}", tags=["2. User Service"])
def gw_update_user(
    user_id: int,
    payload: Dict[str, Any],
    claims: Dict[str, Any] = Depends(get_current_user),
) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "user-service", "PUT", f"/api/users/{user_id}", json_body=payload
    )


@app.get("/api/products", tags=["3. Catalog Service"])
def gw_list_products(
    category: Optional[str] = Query(None),
    brand: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
) -> Dict[str, Any]:
    params = {k: v for k, v in {"category": category, "brand": brand, "q": q}.items() if v}
    return ServiceHttpClient.request(
        SERVICE_NAME, "catalog-service", "GET", "/api/products", params=params
    )


@app.get("/api/products/{product_id}", tags=["3. Catalog Service"])
def gw_get_product(product_id: int) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "catalog-service", "GET", f"/api/products/{product_id}"
    )


@app.post("/api/products", status_code=status.HTTP_201_CREATED, tags=["3. Catalog Service"])
def gw_create_product(
    payload: Dict[str, Any],
    claims: Dict[str, Any] = Depends(require_roles(["seller", "admin"])),
) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "catalog-service", "POST", "/api/products", json_body=payload
    )


@app.get("/api/inventory/{product_id}", tags=["4. Inventory Service"])
def gw_get_inventory(product_id: int) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "inventory-service", "GET", f"/api/inventory/{product_id}"
    )


@app.get("/api/cart/{user_id}", tags=["5. Cart Service"])
def gw_get_cart(user_id: int) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "cart-service", "GET", f"/api/cart/{user_id}"
    )


@app.post("/api/cart/{user_id}/items", tags=["5. Cart Service"])
def gw_add_to_cart(user_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "cart-service", "POST", f"/api/cart/{user_id}/items", json_body=payload
    )


@app.get("/api/pricing/promos", tags=["6. Pricing Service"])
def gw_list_promos() -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "pricing-service", "GET", "/api/pricing/promos"
    )


@app.post("/api/pricing/calculate", tags=["6. Pricing Service"])
def gw_calculate_price(payload: Dict[str, Any]) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "pricing-service", "POST", "/api/pricing/calculate", json_body=payload
    )


@app.post("/api/orders", status_code=status.HTTP_201_CREATED, tags=["7. Order Service"])
def gw_create_order(payload: Dict[str, Any]) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "order-service", "POST", "/api/orders", json_body=payload
    )


@app.get("/api/orders", tags=["7. Order Service"])
def gw_list_orders(user_id: Optional[int] = Query(None)) -> Dict[str, Any]:
    params = {"user_id": user_id} if user_id is not None else None
    return ServiceHttpClient.request(
        SERVICE_NAME, "order-service", "GET", "/api/orders", params=params
    )


@app.get("/api/orders/{order_id}", tags=["7. Order Service"])
def gw_get_order(order_id: int) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "order-service", "GET", f"/api/orders/{order_id}"
    )


@app.get("/api/payments/order/{order_id}", tags=["8. Payment Service"])
def gw_get_payment(order_id: int) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "payment-service", "GET", f"/api/payments/order/{order_id}"
    )


@app.get("/api/deliveries/order/{order_id}", tags=["9. Delivery Service"])
def gw_get_delivery(order_id: int) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "delivery-service", "GET", f"/api/deliveries/order/{order_id}"
    )


@app.get("/api/reviews", tags=["10. Review Service"])
def gw_list_reviews(product_id: Optional[int] = Query(None)) -> Dict[str, Any]:
    params = {"product_id": product_id} if product_id is not None else None
    return ServiceHttpClient.request(
        SERVICE_NAME, "review-service", "GET", "/api/reviews", params=params
    )


@app.post("/api/reviews", status_code=status.HTTP_201_CREATED, tags=["10. Review Service"])
def gw_create_review(payload: Dict[str, Any]) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "review-service", "POST", "/api/reviews", json_body=payload
    )


@app.get("/api/notifications", tags=["11. Notification Service"])
def gw_list_notifications(user_id: Optional[int] = Query(None)) -> Dict[str, Any]:
    params = {"user_id": user_id} if user_id is not None else None
    return ServiceHttpClient.request(
        SERVICE_NAME, "notification-service", "GET", "/api/notifications", params=params
    )


@app.post("/api/ai/ask", tags=["12. AI Assistant Service (Free RAG)"])
def gw_ask_ai(payload: Dict[str, Any]) -> Dict[str, Any]:
    return ServiceHttpClient.request(
        SERVICE_NAME, "ai-assistant-service", "POST", "/api/ai/ask", json_body=payload
    )


@app.get("/api/ai/search", tags=["12. AI Assistant Service (Free RAG)"])
def gw_ai_search(q: str = Query(...), max_budget: Optional[float] = Query(None)) -> Dict[str, Any]:
    params: Dict[str, Any] = {"q": q}
    if max_budget is not None:
        params["max_budget"] = max_budget
    return ServiceHttpClient.request(
        SERVICE_NAME, "ai-assistant-service", "GET", "/api/ai/search", params=params
    )


# ============================================================================
# 3. Interactive Web Dashboard for Live Defense Demonstration
# ============================================================================

@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def dashboard_ui() -> str:
    return """<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Лабораторная №2 — 12 Микросервисов + Free AI RAG</title>
  <style>
    :root {
      --bg: #0f172a; --card: #1e293b; --border: #334155;
      --text: #f8fafc; --muted: #94a3b8; --accent: #38bdf8; --ok: #22c55e;
    }
    * { box-sizing: border-box; font-family: system-ui, -apple-system, sans-serif; }
    body { margin: 0; background: var(--bg); color: var(--text); padding: 24px; }
    .container { max-width: 1280px; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 24px; }
    h1 { margin: 0; font-size: 22px; }
    .badge { background: #0284c7; color: #fff; padding: 6px 12px; border-radius: 999px; font-size: 13px; font-weight: 600; text-decoration: none; }
    .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(280px, 1fr)); gap: 14px; margin-bottom: 24px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px; }
    .card h3 { margin: 0 0 6px 0; font-size: 15px; display: flex; justify-content: space-between; }
    .dot { width: 10px; height: 10px; border-radius: 50%; display: inline-block; background: var(--ok); }
    .meta { font-size: 12px; color: var(--muted); line-height: 1.5; }
    .panel { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
    textarea, input { width: 100%; background: #0b1120; color: #fff; border: 1px solid var(--border); border-radius: 8px; padding: 10px; margin-bottom: 10px; }
    button { background: var(--accent); color: #0f172a; border: none; padding: 10px 16px; border-radius: 8px; font-weight: 700; cursor: pointer; }
    pre { background: #0b1120; padding: 12px; border-radius: 8px; overflow-x: auto; font-size: 12px; max-height: 320px; border: 1px solid var(--border); }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>AI E-Commerce Marketplace — 12 Backend Microservices</h1>
        <div class="meta">PostgreSQL (10 изолированных БД) • Redis (3 логические БД) • RabbitMQ Event Bus • Free RAG AI</div>
      </div>
      <div>
        <a class="badge" href="/docs" target="_blank">Открыть Swagger UI (/docs)</a>
      </div>
    </header>

    <div id="services-grid" class="grid"></div>

    <div class="panel">
      <div class="card">
        <h3>Бесплатный AI RAG-Консультант (Microservice #12)</h3>
        <input id="ai-query" value="Посоветуй мощный ноутбук для нейросетей и разработки до 2000 долларов" />
        <button onclick="askAi()">Спросить AI-ассистента</button>
        <pre id="ai-output">Нажмите кнопку для выполнения RAG-поиска и переранжирования по каталогу...</pre>
      </div>
      <div class="card">
        <h3>Сквозной тест: Создание заказа (Saga + RabbitMQ)</h3>
        <div class="meta" style="margin-bottom:8px;">Задействует: Order -> Catalog -> Pricing (STUDENT15) -> Inventory -> Payment -> Delivery -> Notification</div>
        <button onclick="createDemoOrder()">Оформить тестовый заказ (MacBook Pro + Промокод STUDENT15)</button>
        <pre id="order-output">Нажмите кнопку для запуска цепочки микросервисов...</pre>
      </div>
    </div>
  </div>

  <script>
    async function loadTopology() {
      const res = await fetch('/api/gateway/topology');
      const data = await res.json();
      const grid = document.getElementById('services-grid');
      grid.innerHTML = data.services.map(s => `
        <div class="card">
          <h3><span>#${s.id} ${s.name}</span><span class="dot" style="background:${s.status==='healthy'?'#22c55e':'#ef4444'}"></span></h3>
          <div class="meta">
            <b>Роль:</b> ${s.domain}<br/>
            <b>БД:</b> ${s.db}<br/>
            <b>Порт:</b> ${s.port} (<a href="http://127.0.0.1:${s.port}/docs" target="_blank" style="color:#38bdf8">Swagger</a>)
          </div>
        </div>
      `).join('');
    }
    async function askAi() {
      const q = document.getElementById('ai-query').value;
      document.getElementById('ai-output').textContent = 'Запрос к ai-assistant-service...';
      const res = await fetch('/api/ai/ask', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({user_id: 2, query: q, top_k: 3})
      });
      document.getElementById('ai-output').textContent = JSON.stringify(await res.json(), null, 2);
    }
    async function createDemoOrder() {
      document.getElementById('order-output').textContent = 'Выполняется оркестрация заказа...';
      const res = await fetch('/api/orders', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({
          user_id: 2,
          items: [{product_id: 2, quantity: 1}],
          promo_code: 'STUDENT15',
          shipping_address: 'Chisinau, str. Studentilor 9/7'
        })
      });
      const order = await res.json();
      const fullRes = await fetch('/api/gateway/orders/' + order.id + '/full');
      document.getElementById('order-output').textContent = JSON.stringify(await fullRes.json(), null, 2);
    }
    loadTopology();
  </script>
</body>
</html>"""
