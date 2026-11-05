from datetime import datetime, timezone
from typing import Any, Dict, List

from fastapi import HTTPException, status
from pydantic import BaseModel, Field

from shared.app_factory import create_microservice_app
from shared.http_client import ServiceHttpClient
from shared.logger import get_service_logger
from shared.redis_client import IsolatedRedisClient

SERVICE_NAME = "cart-service"
logger = get_service_logger(SERVICE_NAME)
redis_cart = IsolatedRedisClient("REDIS_CART_URL", db_index=1)


class CartItemRequest(BaseModel):
    product_id: int = Field(..., gt=0)
    quantity: int = Field(..., gt=0, le=50)


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Cart Service (Microservice #5)",
    description="Manages user shopping carts in isolated Redis DB 1 (`REDIS_CART_URL`) with synchronous validation against Catalog and Inventory services.",
    redis_client=redis_cart,
)


def _cart_key(user_id: int) -> str:
    return f"cart:user:{user_id}"


def _compute_cart_summary(user_id: int, items: List[Dict[str, Any]]) -> Dict[str, Any]:
    subtotal = round(sum(float(i["unit_price"]) * int(i["quantity"]) for i in items), 2)
    total_qty = sum(int(i["quantity"]) for i in items)
    return {
        "user_id": user_id,
        "items": items,
        "total_items": total_qty,
        "subtotal": subtotal,
        "currency": "USD",
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/cart/{user_id}", tags=["Cart"])
def get_cart(user_id: int) -> Dict[str, Any]:
    stored = redis_cart.get_json(_cart_key(user_id))
    items: List[Dict[str, Any]] = stored if isinstance(stored, list) else []
    return _compute_cart_summary(user_id, items)


@app.post("/api/cart/{user_id}/items", tags=["Cart"])
def add_item_to_cart(user_id: int, payload: CartItemRequest) -> Dict[str, Any]:
    # 1. Synchronous REST call to catalog-service to verify product & fetch current price
    product = ServiceHttpClient.request(
        caller_service=SERVICE_NAME,
        target_service="catalog-service",
        method="GET",
        path=f"/api/products/{payload.product_id}",
    )

    # 2. Synchronous REST call to inventory-service to verify warehouse stock
    stock = ServiceHttpClient.request(
        caller_service=SERVICE_NAME,
        target_service="inventory-service",
        method="GET",
        path=f"/api/inventory/{payload.product_id}",
    )

    if int(stock.get("available_qty", 0)) < payload.quantity:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Not enough stock for '{product['name']}': available {stock.get('available_qty', 0)}",
        )

    stored = redis_cart.get_json(_cart_key(user_id))
    items: List[Dict[str, Any]] = stored if isinstance(stored, list) else []

    updated = False
    for entry in items:
        if int(entry["product_id"]) == payload.product_id:
            entry["quantity"] = payload.quantity
            entry["unit_price"] = product["price"]
            entry["name"] = product["name"]
            entry["sku"] = product["sku"]
            updated = True
            break

    if not updated:
        items.append(
            {
                "product_id": payload.product_id,
                "sku": product["sku"],
                "name": product["name"],
                "category": product["category"],
                "unit_price": product["price"],
                "quantity": payload.quantity,
            }
        )

    redis_cart.set(_cart_key(user_id), items, ttl_seconds=60 * 60 * 24 * 7)
    logger.info(f"Updated cart in Redis DB 1 for user_id={user_id}, product_id={payload.product_id}")
    return _compute_cart_summary(user_id, items)


@app.delete("/api/cart/{user_id}/items/{product_id}", tags=["Cart"])
def remove_cart_item(user_id: int, product_id: int) -> Dict[str, Any]:
    stored = redis_cart.get_json(_cart_key(user_id))
    items: List[Dict[str, Any]] = stored if isinstance(stored, list) else []
    filtered = [i for i in items if int(i["product_id"]) != product_id]
    redis_cart.set(_cart_key(user_id), filtered, ttl_seconds=60 * 60 * 24 * 7)
    return _compute_cart_summary(user_id, filtered)


@app.delete("/api/cart/{user_id}", tags=["Cart"])
def clear_cart(user_id: int) -> Dict[str, Any]:
    redis_cart.delete(_cart_key(user_id))
    logger.info(f"Cleared cart for user_id={user_id}")
    return _compute_cart_summary(user_id, [])
