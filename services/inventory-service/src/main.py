from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import Column, DateTime, Integer, String
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "inventory-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "inventory_db")
broker = EventBroker(SERVICE_NAME)


class StockItem(Base):
    __tablename__ = "stock_items"

    id = Column(Integer, primary_key=True, index=True)
    product_id = Column(Integer, unique=True, index=True, nullable=False)
    sku = Column(String(64), index=True, nullable=False)
    available_qty = Column(Integer, default=30, nullable=False)
    reserved_qty = Column(Integer, default=0, nullable=False)
    warehouse_code = Column(String(64), default="WH-KIV-01", nullable=False)
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _seed_inventory() -> None:
    db = SessionLocal()
    try:
        if db.query(StockItem).count() == 0:
            initial_skus = [
                (1, "LAP-MBP16-M3", 15),
                (2, "LAP-THINK-X1", 22),
                (3, "LAP-ASUS-G16", 18),
                (4, "PHN-S24-ULTRA", 35),
                (5, "PHN-IP16-PRO", 40),
                (6, "AUD-SONY-XM5", 50),
                (7, "MON-DELL-U2723QE", 25),
                (8, "KBD-KEYCHRON-Q1", 30),
            ]
            for pid, sku, qty in initial_skus:
                db.add(StockItem(product_id=pid, sku=sku, available_qty=qty, reserved_qty=0))
            db.commit()
    finally:
        db.close()


_seed_inventory()


def on_product_created(data: Dict[str, Any]) -> None:
    db = SessionLocal()
    try:
        pid = int(data["id"])
        existing = db.query(StockItem).filter(StockItem.product_id == pid).first()
        if not existing:
            item = StockItem(
                product_id=pid,
                sku=data.get("sku", f"SKU-{pid}"),
                available_qty=int(data.get("initial_stock", 25)),
                reserved_qty=0,
            )
            db.add(item)
            db.commit()
            logger.info(f"Initialized stock for new product_id={pid}")
    finally:
        db.close()


def on_order_cancelled(data: Dict[str, Any]) -> None:
    db = SessionLocal()
    try:
        for line in data.get("items", []):
            pid = int(line["product_id"])
            qty = int(line["quantity"])
            stock = db.query(StockItem).filter(StockItem.product_id == pid).first()
            if stock:
                stock.available_qty += qty
                stock.reserved_qty = max(0, stock.reserved_qty - qty)
        db.commit()
        logger.info(f"Released reserved inventory for cancelled order_id={data.get('order_id')}")
    finally:
        db.close()


broker.subscribe("product.created", on_product_created)
broker.subscribe("order.cancelled", on_order_cancelled)


class ReserveItemLine(BaseModel):
    product_id: int
    quantity: int = Field(..., gt=0)


class ReserveStockRequest(BaseModel):
    order_reference: Optional[str] = "cart-check"
    items: List[ReserveItemLine]


class RestockRequest(BaseModel):
    available_qty: int = Field(..., ge=0)
    warehouse_code: Optional[str] = None


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Inventory Service (Microservice #4)",
    description="Manages warehouse stock levels, reservations, and stock releases in isolated `inventory_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_stock(s: StockItem) -> Dict[str, Any]:
    return {
        "product_id": s.product_id,
        "sku": s.sku,
        "available_qty": s.available_qty,
        "reserved_qty": s.reserved_qty,
        "in_stock": s.available_qty > 0,
        "warehouse_code": s.warehouse_code,
    }


@app.get("/api/inventory", tags=["Inventory"])
def list_inventory(db: Session = Depends(get_db)) -> Dict[str, Any]:
    rows = db.query(StockItem).order_by(StockItem.product_id.asc()).all()
    return {"items": [_serialize_stock(r) for r in rows], "total": len(rows)}


@app.get("/api/inventory/{product_id}", tags=["Inventory"])
def get_product_inventory(product_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    stock = db.query(StockItem).filter(StockItem.product_id == product_id).first()
    if not stock:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Inventory record for product_id={product_id} not found",
        )
    return _serialize_stock(stock)


@app.post("/api/inventory/reserve", tags=["Inventory"])
def reserve_stock(payload: ReserveStockRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    # First verify all requested items have enough stock
    stock_records = []
    for line in payload.items:
        stock = db.query(StockItem).filter(StockItem.product_id == line.product_id).first()
        if not stock:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Product id={line.product_id} not found in warehouse",
            )
        if stock.available_qty < line.quantity:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Insufficient stock for product_id={line.product_id}: requested {line.quantity}, available {stock.available_qty}",
            )
        stock_records.append((stock, line.quantity))

    for stock, qty in stock_records:
        stock.available_qty -= qty
        stock.reserved_qty += qty
        stock.updated_at = datetime.now(timezone.utc)

    db.commit()
    logger.info(f"Reserved stock for reference={payload.order_reference}")
    return {
        "status": "reserved",
        "order_reference": payload.order_reference,
        "reserved_items": [_serialize_stock(s) for s, _ in stock_records],
    }


@app.put("/api/inventory/{product_id}", tags=["Inventory"])
def update_stock_level(
    product_id: int, payload: RestockRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    stock = db.query(StockItem).filter(StockItem.product_id == product_id).first()
    if not stock:
        stock = StockItem(
            product_id=product_id,
            sku=f"SKU-{product_id}",
            available_qty=payload.available_qty,
            reserved_qty=0,
            warehouse_code=payload.warehouse_code or "WH-KIV-01",
        )
        db.add(stock)
    else:
        stock.available_qty = payload.available_qty
        if payload.warehouse_code:
            stock.warehouse_code = payload.warehouse_code
    db.commit()
    db.refresh(stock)
    return _serialize_stock(stock)
