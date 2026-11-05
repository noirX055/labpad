import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Column, DateTime, Float, Integer, String, Text
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.logger import get_service_logger
from shared.messaging import EventBroker

SERVICE_NAME = "catalog-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "catalog_db")
broker = EventBroker(SERVICE_NAME)


class Product(Base):
    __tablename__ = "products"

    id = Column(Integer, primary_key=True, index=True)
    sku = Column(String(64), unique=True, index=True, nullable=False)
    name = Column(String(255), index=True, nullable=False)
    category = Column(String(100), index=True, nullable=False)
    brand = Column(String(100), index=True, nullable=False)
    price = Column(Float, nullable=False)
    currency = Column(String(10), default="USD", nullable=False)
    description = Column(Text, nullable=False)
    specs_json = Column(Text, default="{}", nullable=False)
    rating_avg = Column(Float, default=4.8, nullable=False)
    review_count = Column(Integer, default=1, nullable=False)
    is_active = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


INITIAL_PRODUCTS = [
    {
        "sku": "LAP-MBP16-M3",
        "name": "MacBook Pro 16 M3 Max",
        "category": "Laptops",
        "brand": "Apple",
        "price": 2499.00,
        "description": "Флагманский ноутбук для разработки, AI/ML задач и работы с контейнерами Kubernetes. 36 ГБ объединенной памяти, дисплей Liquid Retina XDR 120 Гц, автономность до 22 часов.",
        "specs": {"cpu": "Apple M3 Max 14-core", "ram": "36GB", "storage": "1TB NVMe SSD", "weight_kg": 2.1},
        "rating_avg": 4.9,
        "review_count": 24,
    },
    {
        "sku": "LAP-THINK-X1",
        "name": "Lenovo ThinkPad X1 Carbon Gen 12",
        "category": "Laptops",
        "brand": "Lenovo",
        "price": 1790.00,
        "description": "Ультралёгкий бизнес-ноутбук в карбоновом корпусе с процессором Intel Core Ultra 7, поддержкой Linux из коробки, OLED-экраном 2.8K и легендарной клавиатурой ThinkPad.",
        "specs": {"cpu": "Intel Core Ultra 7 155H", "ram": "32GB LPDDR5X", "storage": "1TB SSD", "weight_kg": 1.09},
        "rating_avg": 4.8,
        "review_count": 18,
    },
    {
        "sku": "LAP-ASUS-G16",
        "name": "ASUS ROG Zephyrus G16 RTX 4070",
        "category": "Laptops",
        "brand": "ASUS",
        "price": 1950.00,
        "description": "Мощный игровой и инженерный ноутбук с видеокартой NVIDIA RTX 4070 8GB для локального запуска LLM, нейросетей, 3D-рендеринга и современных игр. OLED-экран 240 Гц.",
        "specs": {"cpu": "Intel Core Ultra 9", "gpu": "RTX 4070 8GB", "ram": "32GB", "storage": "1TB SSD"},
        "rating_avg": 4.7,
        "review_count": 31,
    },
    {
        "sku": "PHN-S24-ULTRA",
        "name": "Samsung Galaxy S24 Ultra 512GB",
        "category": "Smartphones",
        "brand": "Samsung",
        "price": 1199.00,
        "description": "Смартфон с титановым корпусом, встроенным стилусом S-Pen, функциями Galaxy AI, камерой 200 МП с 5-кратным оптическим зумом и антибликовым экраном Gorilla Armor.",
        "specs": {"chipset": "Snapdragon 8 Gen 3", "ram": "12GB", "storage": "512GB", "battery": "5000mAh"},
        "rating_avg": 4.9,
        "review_count": 42,
    },
    {
        "sku": "PHN-IP16-PRO",
        "name": "iPhone 16 Pro 256GB Natural Titanium",
        "category": "Smartphones",
        "brand": "Apple",
        "price": 1099.00,
        "description": "Смартфон с чипом A18 Pro, поддержкой Apple Intelligence, записью видео 4K 120 fps Dolby Vision и выделенной кнопкой Camera Control.",
        "specs": {"chipset": "Apple A18 Pro", "ram": "8GB", "storage": "256GB", "display": "6.3 OLED 120Hz"},
        "rating_avg": 4.8,
        "review_count": 37,
    },
    {
        "sku": "AUD-SONY-XM5",
        "name": "Sony WH-1000XM5 Wireless ANC",
        "category": "Audio",
        "brand": "Sony",
        "price": 349.00,
        "description": "Беспроводные полноразмерные наушники с лучшим в классе активным шумоподавлением (8 микрофонов), поддержкой кодека LDAC, Multipoint на 2 устройства и 30 часами работы.",
        "specs": {"type": "Over-Ear ANC", "battery_hours": 30, "codec": "LDAC / AAC / SBC", "weight_g": 250},
        "rating_avg": 4.9,
        "review_count": 56,
    },
    {
        "sku": "MON-DELL-U2723QE",
        "name": "Dell UltraSharp 27 4K USB-C Hub (U2723QE)",
        "category": "Monitors",
        "brand": "Dell",
        "price": 589.00,
        "description": "Профессиональный 27-дюймовый 4K монитор с матрицей IPS Black (контрастность 2000:1), док-станцией USB-C Power Delivery 90 Вт, RJ45 Ethernet и KVM-переключателем.",
        "specs": {"resolution": "3840x2160 4K", "panel": "IPS Black", "usb_c_pd": "90W", "srgb": "100%"},
        "rating_avg": 4.8,
        "review_count": 19,
    },
    {
        "sku": "KBD-KEYCHRON-Q1",
        "name": "Keychron Q1 Pro QMK/VIA Wireless Custom",
        "category": "Accessories",
        "brand": "Keychron",
        "price": 199.00,
        "description": "Кастомная механическая клавиатура в цельнометаллическом алюминиевом CNC-корпусе с Gasket Mount, поддержкой QMK/VIA, Hot-Swap свитчами и Bluetooth 5.1.",
        "specs": {"layout": "75%", "body": "CNC Aluminum", "switches": "Hot-Swap Tactile", "connectivity": "USB-C / BT"},
        "rating_avg": 4.9,
        "review_count": 15,
    },
]


def _seed_catalog() -> None:
    db = SessionLocal()
    try:
        if db.query(Product).count() == 0:
            for item in INITIAL_PRODUCTS:
                prod = Product(
                    sku=item["sku"],
                    name=item["name"],
                    category=item["category"],
                    brand=item["brand"],
                    price=item["price"],
                    description=item["description"],
                    specs_json=json.dumps(item["specs"], ensure_ascii=False),
                    rating_avg=item["rating_avg"],
                    review_count=item["review_count"],
                )
                db.add(prod)
            db.commit()
    finally:
        db.close()


_seed_catalog()


def on_review_created(data: Dict[str, Any]) -> None:
    """Async event consumer: updates product average rating when review-service emits `review.created`."""
    db = SessionLocal()
    try:
        pid = int(data.get("product_id", 0))
        new_rating = float(data.get("rating", 5.0))
        product = db.query(Product).filter(Product.id == pid).first()
        if product:
            total_score = product.rating_avg * product.review_count + new_rating
            product.review_count += 1
            product.rating_avg = round(total_score / product.review_count, 2)
            db.commit()
            logger.info(
                f"Updated product_id={pid} rating to {product.rating_avg} ({product.review_count} reviews)"
            )
    finally:
        db.close()


broker.subscribe("review.created", on_review_created)


class ProductCreateRequest(BaseModel):
    sku: str = Field(..., min_length=3, max_length=64)
    name: str = Field(..., min_length=3, max_length=255)
    category: str = Field(..., min_length=2, max_length=100)
    brand: str = Field(..., min_length=2, max_length=100)
    price: float = Field(..., gt=0)
    description: str = Field(..., min_length=10)
    specs: Dict[str, Any] = Field(default_factory=dict)
    initial_stock: int = Field(default=25, ge=0)


class ProductUpdateRequest(BaseModel):
    name: Optional[str] = None
    price: Optional[float] = Field(None, gt=0)
    description: Optional[str] = None
    specs: Optional[Dict[str, Any]] = None


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="Catalog Service (Microservice #3)",
    description="Manages product catalog, categories, brands, and specifications in isolated `catalog_db`.",
    db_engine=engine,
    event_broker=broker,
)


def _serialize_product(p: Product) -> Dict[str, Any]:
    try:
        specs = json.loads(p.specs_json or "{}")
    except Exception:
        specs = {}
    return {
        "id": p.id,
        "sku": p.sku,
        "name": p.name,
        "category": p.category,
        "brand": p.brand,
        "price": p.price,
        "currency": p.currency,
        "description": p.description,
        "specs": specs,
        "rating_avg": p.rating_avg,
        "review_count": p.review_count,
        "is_active": p.is_active,
    }


@app.get("/api/products", tags=["Catalog"])
def list_products(
    category: Optional[str] = Query(None),
    brand: Optional[str] = Query(None),
    min_price: Optional[float] = Query(None, ge=0),
    max_price: Optional[float] = Query(None, ge=0),
    q: Optional[str] = Query(None, description="Search keyword"),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    query = db.query(Product).filter(Product.is_active.is_(True))
    if category:
        query = query.filter(Product.category.ilike(f"%{category}%"))
    if brand:
        query = query.filter(Product.brand.ilike(f"%{brand}%"))
    if min_price is not None:
        query = query.filter(Product.price >= min_price)
    if max_price is not None:
        query = query.filter(Product.price <= max_price)
    if q:
        pattern = f"%{q}%"
        query = query.filter(
            (Product.name.ilike(pattern))
            | (Product.description.ilike(pattern))
            | (Product.category.ilike(pattern))
            | (Product.brand.ilike(pattern))
        )

    items = [_serialize_product(p) for p in query.order_by(Product.id.asc()).all()]
    return {"items": items, "total": len(items)}


@app.get("/api/products/{product_id}", tags=["Catalog"])
def get_product(product_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    product = db.query(Product).filter(Product.id == product_id).first()
    if not product:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product with id={product_id} not found",
        )
    return _serialize_product(product)


@app.post("/api/products", status_code=status.HTTP_201_CREATED, tags=["Catalog"])
def create_product(payload: ProductCreateRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    existing = db.query(Product).filter(Product.sku == payload.sku).first()
    if existing:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Product with SKU '{payload.sku}' already exists",
        )
    prod = Product(
        sku=payload.sku,
        name=payload.name,
        category=payload.category,
        brand=payload.brand,
        price=payload.price,
        description=payload.description,
        specs_json=json.dumps(payload.specs, ensure_ascii=False),
    )
    db.add(prod)
    db.commit()
    db.refresh(prod)

    serialized = _serialize_product(prod)
    broker.publish(
        "product.created",
        {**serialized, "initial_stock": payload.initial_stock},
    )
    logger.info(f"Created product id={prod.id}, sku={prod.sku}")
    return serialized


@app.put("/api/products/{product_id}", tags=["Catalog"])
def update_product(
    product_id: int, payload: ProductUpdateRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    prod = db.query(Product).filter(Product.id == product_id).first()
    if not prod:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Product with id={product_id} not found",
        )
    if payload.name is not None:
        prod.name = payload.name
    if payload.price is not None:
        prod.price = payload.price
    if payload.description is not None:
        prod.description = payload.description
    if payload.specs is not None:
        prod.specs_json = json.dumps(payload.specs, ensure_ascii=False)

    db.commit()
    db.refresh(prod)
    serialized = _serialize_product(prod)
    broker.publish("product.updated", serialized)
    return serialized


@app.get("/api/categories", tags=["Catalog"])
def list_categories(db: Session = Depends(get_db)) -> Dict[str, Any]:
    products = db.query(Product).filter(Product.is_active.is_(True)).all()
    counts: Dict[str, int] = {}
    for p in products:
        counts[p.category] = counts.get(p.category, 0) + 1
    return {
        "categories": [{"name": k, "product_count": v} for k, v in sorted(counts.items())]
    }
