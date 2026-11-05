import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import httpx
import numpy as np
from fastapi import Depends, Query
from pydantic import BaseModel, Field
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity
from sqlalchemy import Column, DateTime, Float, Integer, String, Text
from sqlalchemy.orm import Session

from shared.app_factory import create_microservice_app
from shared.database import Base, create_service_db
from shared.http_client import ServiceHttpClient
from shared.logger import get_service_logger
from shared.messaging import EventBroker
from shared.redis_client import IsolatedRedisClient

SERVICE_NAME = "ai-assistant-service"
logger = get_service_logger(SERVICE_NAME)
engine, SessionLocal = create_service_db(SERVICE_NAME, "ai_assistant_db")
redis_ai_cache = IsolatedRedisClient("REDIS_AI_CACHE_URL", db_index=2)
broker = EventBroker(SERVICE_NAME)


class AiChatLog(Base):
    __tablename__ = "ai_chat_logs"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, index=True, nullable=False)
    query = Column(Text, nullable=False)
    answer = Column(Text, nullable=False)
    provider = Column(String(64), nullable=False)
    sources_json = Column(Text, nullable=False)
    top_score = Column(Float, default=0.0, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# ============================================================================
# Free RAG Engine (Retriever + Reranker + Filter + Free LLM / Local Generator)
# ============================================================================

SYNONYM_EXPANSIONS = {
    "ноутбук": "laptops ноутбук macbook thinkpad asus rog разработка программирование",
    "лэптоп": "laptops ноутбук macbook thinkpad asus",
    "телефон": "smartphones смартфон телефон samsung galaxy iphone",
    "смартфон": "smartphones смартфон телефон samsung galaxy iphone",
    "наушники": "audio наушники звук шумоподавление sony anc",
    "монитор": "monitors монитор экран дисплей dell 4k",
    "клавиатура": "accessories клавиатура механика keychron",
    "игровой": "gaming игровой rtx 4070 нейросети llm видеокарта",
    "учеба": "студент учеба программирование легкий ноутбук",
    "дешевый": "бюджетный недорогой доступный скидка промокод",
}


def _expand_query(query: str) -> str:
    q_low = query.lower()
    extra = []
    for k, v in SYNONYM_EXPANSIONS.items():
        if k in q_low:
            extra.append(v)
    return f"{query} {' '.join(extra)}".strip()


def _fetch_catalog_documents() -> List[Dict[str, Any]]:
    try:
        resp = ServiceHttpClient.request(
            caller_service=SERVICE_NAME,
            target_service="catalog-service",
            method="GET",
            path="/api/products",
        )
        return resp.get("items", [])
    except Exception as exc:
        logger.warning(f"Failed to fetch live catalog, using empty list: {exc}")
        return []


def _retrieve_and_rerank(
    query: str,
    products: List[Dict[str, Any]],
    top_k: int = 3,
    max_budget: Optional[float] = None,
    category_filter: Optional[str] = None,
    similarity_threshold: float = 0.05,
) -> List[Dict[str, Any]]:
    """
    Implements the full RAG Retrieval + Filtering + Cross-Feature Reranking pipeline:
    1. Metadata filtering (`max_budget`, `category_filter`).
    2. Vector Embedding via Character & Word TF-IDF Cosine Similarity (`scikit-learn`).
    3. Reranking boosting exact keyword matches and product rating (`rating_avg`).
    4. Similarity threshold filtering to prevent hallucinations on out-of-domain queries.
    """
    if not products:
        return []

    filtered = products
    if max_budget is not None:
        filtered = [p for p in filtered if float(p["price"]) <= max_budget]
    if category_filter:
        filtered = [
            p for p in filtered if category_filter.lower() in str(p["category"]).lower()
        ]
    if not filtered:
        return []

    corpus = [
        f"{p['name']} {p['brand']} {p['category']} {p['description']} {json.dumps(p.get('specs', {}), ensure_ascii=False)}"
        for p in filtered
    ]
    expanded_q = _expand_query(query)

    vectorizer = TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5))
    tfidf_matrix = vectorizer.fit_transform(corpus + [expanded_q])
    doc_vectors = tfidf_matrix[:-1]
    query_vector = tfidf_matrix[-1]

    sims = cosine_similarity(query_vector, doc_vectors).flatten()

    query_tokens = [t for t in re.findall(r"\w+", expanded_q.lower()) if len(t) > 2]
    candidates = []
    for idx, prod in enumerate(filtered):
        base_sim = float(sims[idx])
        doc_text_low = corpus[idx].lower()
        keyword_hits = sum(1 for tok in query_tokens if tok in doc_text_low)
        keyword_boost = min(0.35, keyword_hits * 0.07)
        rating_boost = (float(prod.get("rating_avg", 4.5)) - 4.0) * 0.05
        rerank_score = round(base_sim + keyword_boost + rating_boost, 4)

        if rerank_score >= similarity_threshold:
            candidates.append(
                {
                    **prod,
                    "retrieval_score": round(base_sim, 4),
                    "rerank_score": rerank_score,
                }
            )

    candidates.sort(key=lambda x: x["rerank_score"], reverse=True)
    return candidates[:top_k]


def _generate_with_free_llm(query: str, context_products: List[Dict[str, Any]]) -> tuple[str, str]:
    """
    Uses Free Cloud LLM (Groq Llama-3.3-70B) or Local Ollama if configured,
    otherwise uses the built-in deterministic RAG synthesizer (100% free & offline).
    """
    if not context_products:
        return (
            "К сожалению, в каталоге магазина не найдено товаров, соответствующих вашему запросу. "
            "Пожалуйста, уточните категорию (например: ноутбуки, смартфоны, наушники, мониторы, клавиатуры) или бюджет.",
            "local_rag_guardrail",
        )

    groq_key = os.getenv("GROQ_API_KEY", "").strip()
    if groq_key:
        try:
            ctx_text = "\n".join(
                f"- [{p['sku']}] {p['name']} (${p['price']}, рейтинг {p['rating_avg']}★): {p['description']} | Характеристики: {json.dumps(p.get('specs', {}), ensure_ascii=False)}"
                for p in context_products
            )
            with httpx.Client(timeout=6.0) as client:
                resp = client.post(
                    "https://api.groq.com/openai/v1/chat/completions",
                    headers={"Authorization": f"Bearer {groq_key}"},
                    json={
                        "model": os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile"),
                        "messages": [
                            {
                                "role": "system",
                                "content": "Ты ИИ-консультант интернет-магазина электроники. Отвечай строго по предоставленному контексту товаров с указанием цен и SKU. Не выдумывай товары.",
                            },
                            {
                                "role": "user",
                                "content": f"Контекст каталога:\n{ctx_text}\n\nВопрос покупателя: {query}",
                            },
                        ],
                        "temperature": 0.2,
                    },
                )
                if resp.status_code == 200:
                    content = resp.json()["choices"][0]["message"]["content"]
                    return content, "groq_free_api"
        except Exception as exc:
            logger.warning(f"Groq API call failed, falling back to local RAG synthesizer: {exc}")

    # Built-in 100% Free Local RAG Answer Synthesizer
    top = context_products[0]
    lines = [
        f"На основе анализа каталога рекомендую обратить внимание на **{top['name']}** (SKU: `{top['sku']}`, цена: **${top['price']}**, рейтинг: **{top['rating_avg']}★**).",
        f"Описание: {top['description']}",
    ]
    if len(context_products) > 1:
        alts = ", ".join(
            f"**{p['name']}** (${p['price']}, SKU `{p['sku']}`)" for p in context_products[1:]
        )
        lines.append(f"Альтернативные варианты из нашей базы: {alts}.")
    lines.append(
        "Вы можете применить промокод `AI2026` (скидка 12% при заказе от $200) или `STUDENT15` (15%)."
    )
    return "\n\n".join(lines), "local_free_rag"


# Invalidate AI cache when catalog or reviews change via RabbitMQ
broker.subscribe("product.created", lambda d: redis_ai_cache.delete("ai:last_catalog_Version"))
broker.subscribe("product.updated", lambda d: redis_ai_cache.delete("ai:last_catalog_Version"))
broker.subscribe("review.created", lambda d: redis_ai_cache.delete("ai:last_catalog_Version"))


class AiAskRequest(BaseModel):
    user_id: int = Field(default=2, gt=0)
    query: str = Field(..., min_length=2, max_length=1000)
    top_k: int = Field(default=3, ge=1, le=8)
    max_budget: Optional[float] = Field(default=None, gt=0)
    category: Optional[str] = None


app = create_microservice_app(
    service_name=SERVICE_NAME,
    title="AI Assistant & Semantic Search Service (Microservice #12)",
    description="Free AI RAG Assistant & Semantic Product Search with Retriever, Reranker, Hallucination Protection, Redis DB 2 caching, and isolated `ai_assistant_db`.",
    db_engine=engine,
    redis_client=redis_ai_cache,
    event_broker=broker,
)


@app.post("/api/ai/ask", tags=["AI Assistant (Free RAG)"])
def ask_ai_assistant(payload: AiAskRequest, db: Session = Depends(get_db)) -> Dict[str, Any]:
    cache_key = f"ai:q:{payload.query.strip().lower()}:{payload.max_budget}:{payload.category}:{payload.top_k}"
    cached = redis_ai_cache.get_json(cache_key)
    if isinstance(cached, dict) and cached.get("answer"):
        logger.info(f"Served AI RAG response from Redis DB 2 cache for query='{payload.query}'")
        return {**cached, "cached": True}

    products = _fetch_catalog_documents()
    ranked = _retrieve_and_rerank(
        query=payload.query,
        products=products,
        top_k=payload.top_k,
        max_budget=payload.max_budget,
        category_filter=payload.category,
        similarity_threshold=0.08,
    )

    answer, provider = _generate_with_free_llm(payload.query, ranked)
    sources = [
        {
            "product_id": p["id"],
            "sku": p["sku"],
            "name": p["name"],
            "price": p["price"],
            "rating_avg": p["rating_avg"],
            "retrieval_score": p["retrieval_score"],
            "rerank_score": p["rerank_score"],
        }
        for p in ranked
    ]
    top_score = sources[0]["rerank_score"] if sources else 0.0

    chat_log = AiChatLog(
        user_id=payload.user_id,
        query=payload.query,
        answer=answer,
        provider=provider,
        sources_json=json.dumps(sources, ensure_ascii=False),
        top_score=top_score,
    )
    db.add(chat_log)
    db.commit()
    db.refresh(chat_log)

    result = {
        "interaction_id": chat_log.id,
        "query": payload.query,
        "answer": answer,
        "provider": provider,
        "sources": sources,
        "has_sufficient_context": len(sources) > 0,
        "cached": False,
    }
    redis_ai_cache.set(cache_key, result, ttl_seconds=300)
    logger.info(
        f"Generated AI RAG answer via {provider} with {len(sources)} sources (top_score={top_score})"
    )
    return result


@app.get("/api/ai/search", tags=["AI Assistant (Free RAG)"])
def semantic_product_search(
    q: str = Query(..., min_length=2, description="Natural language search query"),
    top_k: int = Query(default=5, ge=1, le=10),
    max_budget: Optional[float] = Query(default=None, gt=0),
    category: Optional[str] = Query(default=None),
) -> Dict[str, Any]:
    products = _fetch_catalog_documents()
    ranked = _retrieve_and_rerank(
        query=q,
        products=products,
        top_k=top_k,
        max_budget=max_budget,
        category_filter=category,
        similarity_threshold=0.05,
    )
    return {
        "query": q,
        "results": ranked,
        "total": len(ranked),
    }


@app.get("/api/ai/history", tags=["AI Assistant (Free RAG)"])
def get_ai_chat_history(
    user_id: Optional[int] = Query(None),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    query = db.query(AiChatLog)
    if user_id is not None:
        query = query.filter(AiChatLog.user_id == user_id)
    rows = query.order_by(AiChatLog.id.desc()).limit(50).all()
    return {
        "items": [
            {
                "id": r.id,
                "user_id": r.user_id,
                "query": r.query,
                "answer": r.answer,
                "provider": r.provider,
                "sources": json.loads(r.sources_json or "[]"),
                "top_score": r.top_score,
                "created_at": r.created_at.isoformat() if r.created_at else None,
            }
            for r in rows
        ],
        "total": len(rows),
    }
