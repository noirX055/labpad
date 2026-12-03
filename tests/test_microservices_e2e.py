import importlib.util
from pathlib import Path
from typing import Dict

import pytest
from fastapi.testclient import TestClient

from shared.http_client import ServiceHttpClient

BASE_DIR = Path(__file__).resolve().parent.parent

SERVICE_PATHS = {
    "auth-service": BASE_DIR / "services" / "auth-service" / "src" / "main.py",
    "user-service": BASE_DIR / "services" / "user-service" / "src" / "main.py",
    "catalog-service": BASE_DIR / "services" / "catalog-service" / "src" / "main.py",
    "inventory-service": BASE_DIR / "services" / "inventory-service" / "src" / "main.py",
    "cart-service": BASE_DIR / "services" / "cart-service" / "src" / "main.py",
    "pricing-service": BASE_DIR / "services" / "pricing-service" / "src" / "main.py",
    "order-service": BASE_DIR / "services" / "order-service" / "src" / "main.py",
    "payment-service": BASE_DIR / "services" / "payment-service" / "src" / "main.py",
    "delivery-service": BASE_DIR / "services" / "delivery-service" / "src" / "main.py",
    "review-service": BASE_DIR / "services" / "review-service" / "src" / "main.py",
    "notification-service": BASE_DIR / "services" / "notification-service" / "src" / "main.py",
    "ai-assistant-service": BASE_DIR / "services" / "ai-assistant-service" / "src" / "main.py",
    "api-gateway": BASE_DIR / "gateway" / "src" / "main.py",
}


def _load_app(service_name: str, file_path: Path):
    module_name = f"svc_{service_name.replace('-', '_')}"
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.app


@pytest.fixture(scope="session")
def cluster_clients() -> Dict[str, TestClient]:
    """Loads all 12 microservices + API Gateway and wires synchronous & asynchronous buses."""
    clients: Dict[str, TestClient] = {}
    for svc_name, path in SERVICE_PATHS.items():
        app = _load_app(svc_name, path)
        client = TestClient(app)
        clients[svc_name] = client
        ServiceHttpClient.register_test_client(svc_name, client)
    yield clients
    ServiceHttpClient.clear_test_clients()


def test_01_all_12_microservices_and_gateway_health_and_readiness(
    cluster_clients: Dict[str, TestClient]
):
    """Verifies /health and /ready endpoints across all 12 business microservices and API Gateway."""
    assert len(cluster_clients) == 13  # 12 business microservices + 1 API Gateway
    for svc_name, client in cluster_clients.items():
        h_resp = client.get("/health")
        assert h_resp.status_code == 200
        assert h_resp.json()["status"] == "healthy"
        assert h_resp.json()["service"] == svc_name
        assert "X-Request-ID" in h_resp.headers

        r_resp = client.get("/ready")
        assert r_resp.status_code == 200
        assert r_resp.json()["status"] == "ready"


def test_02_auth_registration_and_async_user_profile_provisioning(
    cluster_clients: Dict[str, TestClient]
):
    """
    Tests user registration via API Gateway -> auth-service -> RabbitMQ `user.registered`
    -> automatic profile creation in user-service and welcome notification in notification-service.
    """
    gw = cluster_clients["api-gateway"]
    unique_email = "student_lab2@marketplace.local"

    # If user already exists from previous local run, login; otherwise register
    reg_resp = gw.post(
        "/api/auth/register",
        json={
            "email": unique_email,
            "password": "StrongPassword123!",
            "full_name": "Student Lab2",
            "role": "buyer",
        },
    )
    if reg_resp.status_code == 409:
        login_resp = gw.post(
            "/api/auth/login",
            json={"email": unique_email, "password": "StrongPassword123!"},
        )
        assert login_resp.status_code == 200
        auth_data = login_resp.json()
    else:
        assert reg_resp.status_code == 201
        auth_data = reg_resp.json()

    user_id = auth_data["user"]["id"]
    token = auth_data["access_token"]
    assert token

    # Verify that user-service automatically created the profile via `user.registered` event
    profile_resp = gw.get(f"/api/users/{user_id}")
    assert profile_resp.status_code == 200
    assert profile_resp.json()["email"] == unique_email

    # Update profile with JWT authentication
    upd_resp = gw.put(
        f"/api/users/{user_id}",
        json={"city": "Balti", "phone": "+373-79-555-777"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert upd_resp.status_code == 200
    assert upd_resp.json()["city"] == "Balti"


def test_03_catalog_and_inventory_sync_and_async(cluster_clients: Dict[str, TestClient]):
    """Tests product catalog listing, creating a new product, and auto-initializing warehouse stock."""
    gw = cluster_clients["api-gateway"]

    prods = gw.get("/api/products").json()
    assert prods["total"] >= 8

    # Login as admin to create a new product
    login = gw.post(
        "/api/auth/login",
        json={"email": "admin@marketplace.local", "password": "AdminPass123!"},
    ).json()
    admin_token = login["access_token"]

    create_resp = gw.post(
        "/api/products",
        headers={"Authorization": f"Bearer {admin_token}"},
        json={
            "sku": "GPU-RTX-4080S",
            "name": "NVIDIA GeForce RTX 4080 Super 16GB",
            "category": "Components",
            "brand": "NVIDIA",
            "price": 999.0,
            "description": "Видеокарта 16 ГБ GDDR6X для локальных LLM, RAG-систем и 4K гейминга.",
            "specs": {"vram": "16GB GDDR6X", "tdp": "320W"},
            "initial_stock": 14,
        },
    )
    if create_resp.status_code == 201:
        new_pid = create_resp.json()["id"]
        inv_resp = gw.get(f"/api/inventory/{new_pid}")
        assert inv_resp.status_code == 200
        assert inv_resp.json()["available_qty"] == 14


def test_04_cart_and_pricing_services(cluster_clients: Dict[str, TestClient]):
    """Tests Redis-backed cart-service and dynamic promo calculation in pricing-service."""
    gw = cluster_clients["api-gateway"]

    cart_add = gw.post("/api/cart/2/items", json={"product_id": 1, "quantity": 1})
    assert cart_add.status_code == 200
    assert cart_add.json()["subtotal"] >= 2499.0

    calc_resp = gw.post(
        "/api/pricing/calculate",
        json={
            "items": [{"product_id": 1, "unit_price": 2499.0, "quantity": 1}],
            "promo_code": "VIP20",
        },
    )
    assert calc_resp.status_code == 200
    calc_data = calc_resp.json()
    assert calc_data["discount_percent"] == 20.0
    assert calc_data["final_total"] == round(2499.0 * 0.8, 2)


def test_05_full_order_saga_payment_delivery_and_notifications(
    cluster_clients: Dict[str, TestClient]
):
    """
    Tests end-to-end Order Saga across 7 microservices:
    Order -> Catalog -> Pricing -> Inventory -> RabbitMQ (`order.created`)
    -> Payment (`payment.succeeded`) -> Delivery (`delivery.scheduled`) -> Notification.
    """
    gw = cluster_clients["api-gateway"]

    order_resp = gw.post(
        "/api/orders",
        json={
            "user_id": 2,
            "items": [{"product_id": 2, "quantity": 1}],
            "promo_code": "STUDENT15",
            "shipping_address": "Chisinau, str. Studentilor 9/7",
            "payment_method": "card",
        },
    )
    assert order_resp.status_code == 201
    order_id = order_resp.json()["id"]

    # Fetch aggregated order view from API Gateway
    full_resp = gw.get(f"/api/gateway/orders/{order_id}/full")
    assert full_resp.status_code == 200
    full_data = full_resp.json()

    # Because EventBroker processes `order.created` -> `payment.succeeded` -> `delivery.scheduled`:
    assert full_data["order"]["status"] == "SHIPPED"
    assert full_data["order"]["tracking_number"].startswith("TRK-MD-")
    assert full_data["payment"]["status"] == "SUCCEEDED"
    assert full_data["delivery"]["status"] == "SCHEDULED"
    assert len(full_data["user_notifications"]) >= 3


def test_06_reviews_and_free_ai_rag_assistant(cluster_clients: Dict[str, TestClient]):
    """Tests verified purchase reviews and the Free AI RAG Assistant (Microservice #12)."""
    gw = cluster_clients["api-gateway"]

    rev_resp = gw.post(
        "/api/reviews",
        json={
            "product_id": 2,
            "user_id": 2,
            "author_name": "Artem Voziyan",
            "rating": 5,
            "title": "Супер лёгкий ThinkPad",
            "comment": "Весит всего 1 кг, батарея держит целый день на лекциях!",
        },
    )
    assert rev_resp.status_code == 201
    assert rev_resp.json()["verified_purchase"] is True

    # Test Free AI Assistant RAG query with budget constraint
    ai_resp = gw.post(
        "/api/ai/ask",
        json={
            "user_id": 2,
            "query": "Посоветуй ноутбук для нейросетей и разработки",
            "top_k": 3,
            "max_budget": 2000.0,
        },
    )
    assert ai_resp.status_code == 200
    ai_data = ai_resp.json()
    assert ai_data["has_sufficient_context"] is True
    assert len(ai_data["sources"]) >= 1
    assert all(s["price"] <= 2000.0 for s in ai_data["sources"])

    # Test Hallucination Protection on out-of-domain query
    no_ctx_resp = gw.post(
        "/api/ai/ask",
        json={
            "user_id": 2,
            "query": "холодильник газонокосилка бетономешалка",
            "top_k": 2,
            "category": "NonExistentCategoryXYZ",
        },
    )
    assert no_ctx_resp.status_code == 200
    assert no_ctx_resp.json()["has_sufficient_context"] is False


def test_07_gateway_topology_and_error_handling(cluster_clients: Dict[str, TestClient]):
    """Tests Gateway topology aggregation and ensures errors never leak stack traces."""
    gw = cluster_clients["api-gateway"]

    topo = gw.get("/api/gateway/topology")
    assert topo.status_code == 200
    topo_data = topo.json()
    assert topo_data["total_business_microservices"] == 12
    assert topo_data["healthy_microservices"] == 12

    # 404 Not Found structured JSON check
    not_found = gw.get("/api/products/999999")
    assert not_found.status_code == 404
    err = not_found.json()
    assert "error" in err
    assert "Traceback" not in str(err)


def test_08_jwt_and_rbac_authorization(cluster_clients: Dict[str, TestClient]):
    """Verifies 401 Unauthorized without token and 403 Forbidden for buyer role on admin/seller endpoints."""
    gw = cluster_clients["api-gateway"]
    sample_product = {
        "sku": "RBAC-TEST-001",
        "name": "RBAC Test Device",
        "category": "Accessories",
        "brand": "TestBrand",
        "price": 99.0,
        "description": "Test product for RBAC verification",
    }

    # 1. Missing JWT -> 401
    unauth = gw.post("/api/products", json=sample_product)
    assert unauth.status_code == 401

    # 2. Buyer role JWT -> 403 Forbidden
    buyer_login = gw.post(
        "/api/auth/login",
        json={"email": "artem@marketplace.local", "password": "ArtemPass123!"},
    )
    assert buyer_login.status_code == 200
    buyer_token = buyer_login.json()["access_token"]

    forbidden = gw.post(
        "/api/products",
        headers={"Authorization": f"Bearer {buyer_token}"},
        json=sample_product,
    )
    assert forbidden.status_code == 403
