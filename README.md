# Лабораторная работа №2: Микросервисное Backend-приложение (12 Микросервисов + Free AI RAG)

Полноценное распределённое backend-приложение **AI E-Commerce Marketplace**, построенное на основе микросервисной архитектуры и включающее **12 независимых бизнес-микросервисов**, **API Gateway**, **асинхронный брокер сообщений RabbitMQ**, **изолированные базы данных (Database-per-Service)** и **бесплатный AI RAG-движок**.

---

## 1. Описание проекта

Система реализует экосистему современного маркетплейса электроники со встроенным бесплатным **AI-ассистентом на базе Retrieval-Augmented Generation (RAG)**, объединяя результаты Лабораторной работы №1 и требования Лабораторной работы №2:

* **12 независимых бизнес-микросервисов** (не считая `API Gateway`, `PostgreSQL`, `Redis` и `RabbitMQ`, как того требует задание).
* **Синхронное взаимодействие (`REST / HTTP`)** со сквозной трассировкой запросов через заголовок `X-Request-ID`.
* **Асинхронное событийное взаимодействие (`RabbitMQ` Topic Exchange `marketplace.events`)** по паттерну **Event-Driven Saga**.
* **Бесплатный AI-консультант (`ai-assistant-service`)**: выполняет семантический поиск (`Retriever`), многофакторное переранжирование (`Reranker`), фильтрацию по бюджету/категории (`Filtering`), защиту от галлюцинаций (`Hallucination Guardrail`) и генерацию ответа с указанием источников (`SKU`, цен и рейтингов) через бесплатный локальный RAG-синтезатор или бесплатный API **Groq (`Llama-3.3-70B`) / Ollama**.

---

## 2. Архитектура и разделение ответственности (12 бизнес-микросервисов)

```text
                                 ┌──────────────────────────┐
                                 │     Client / Browser     │
                                 └─────────────┬────────────┘
                                               │ HTTP / REST
                                               ▼
                                 ┌──────────────────────────┐
                                 │       API Gateway        │
                                 │  Routing • JWT • RateLim │
                                 │  Aggregation • Port 8000 │
                                 └─────────────┬────────────┘
                                               │
     ┌───────────────────┬─────────────────────┼─────────────────────┬───────────────────┐
     ▼                   ▼                     ▼                     ▼                   ▼
┌──────────┐       ┌──────────┐          ┌──────────┐          ┌──────────┐        ┌──────────┐
│#1 Auth   │       │#2 User   │          │#3 Catalog│          │#4 Invent.│        │#5 Cart   │
│Service   │       │Service   │          │Service   │          │Service   │        │Service   │
│(:8001)   │       │(:8002)   │          │(:8003)   │          │(:8004)   │        │(:8005)   │
└────┬─────┘       └────┬─────┘          └────┬─────┘          └────┬─────┘        └────┬─────┘
     │                  │                     │                     │                   │
  auth_db            user_db              catalog_db           inventory_db         Redis DB 1
 +Redis DB 0
     │                  ▲                     │                     ▲
     └──────────────────┴─────────┬───────────┴─────────────────────┴─────────┐
                                  ▼                                           │
                    ┌───────────────────────────────────┐                     │
                    │     RabbitMQ Message Broker       │                     │
                    │  Exchange: marketplace.events     │                     │
                    └─────────────┬─────────────────────┘                     │
                                  │                                           │
     ┌────────────────┬───────────┼───────────┬───────────────┬───────────────┼──────────┐
     ▼                ▼           ▼           ▼               ▼               ▼          ▼
┌──────────┐    ┌──────────┐ ┌──────────┐ ┌──────────┐  ┌──────────┐    ┌──────────┐ ┌──────────┐
│#6 Pricing│    │#7 Order  │ │#8 Payment│ │#9 Deliv. │  │#10 Review│    │#11 Notif.│ │#12 AI RAG│
│Service   │    │Service   │ │Service   │ │Service   │  │Service   │    │Service   │ │Assistant │
│(:8006)   │    │(:8007)   │ │(:8008)   │ │(:8009)   │  │(:8010)   │    │(:8011)   │ │(:8012)   │
└────┬─────┘    └────┬─────┘ └────┬─────┘ └────┬─────┘  └────┬─────┘    └────┬─────┘ └────┬─────┘
     │               │            │            │             │               │            │
 pricing_db       order_db    payment_db   delivery_db    review_db    notification_db ai_assistant_db
                                                                                       +Redis DB 2
```

### Таблица всех 12 бизнес-микросервисов и их изолированных баз данных

| № | Микросервис | Порт | Изолированная БД (Database-per-Service) | Зона ответственности и взаимодействие |
| :- | :--- | :-: | :--- | :--- |
| 1 | **`auth-service`** | `8001` | PostgreSQL `auth_db` + Redis `DB 0` | Регистрация, логин, выпуск и валидация `JWT` (HS256), Refresh-токены, отзыв токенов в Redis. Публикует `user.registered` в RabbitMQ. |
| 2 | **`user-service`** | `8002` | PostgreSQL `user_db` | Профили пользователей, программа лояльности, адреса доставки. Слушает `user.registered` из RabbitMQ. |
| 3 | **`catalog-service`** | `8003` | PostgreSQL `catalog_db` | Каталог товаров, категории, бренды, технические характеристики. Публикует `product.created`, `product.updated`; слушает `review.created`. |
| 4 | **`inventory-service`** | `8004` | PostgreSQL `inventory_db` | Складской учёт, резервирование остатков при заказе. Слушает `product.created` (инициализация склада) и `order.cancelled` (возврат резерва). |
| 5 | **`cart-service`** | `8005` | Redis `DB 1` (`REDIS_CART_URL`) | Корзина покупателя с TTL. Синхронно проверяет цену в `catalog-service` и остаток в `inventory-service`. |
| 6 | **`pricing-service`** | `8006` | PostgreSQL `pricing_db` | Промокоды (`WELCOME10`, `STUDENT15`, `VIP20`, `AI2026`), расчёт скидок и стоимости доставки. |
| 7 | **`order-service`** | `8007` | PostgreSQL `order_db` | Оркестратор заказов (Saga): опрашивает `catalog`, `pricing`, резервирует товар в `inventory`, публикует `order.created`, слушает `payment.succeeded`, `payment.failed`, `delivery.scheduled`. |
| 8 | **`payment-service`** | `8008` | PostgreSQL `payment_db` | Проведение платежей с ключами идемпотентности (`idempotency_key`), возвраты (`refund`). Слушает `order.created`, публикует `payment.succeeded` / `payment.failed`. |
| 9 | **`delivery-service`** | `8009` | PostgreSQL `delivery_db` | Формирование отправлений, назначение курьерской службы и генерация трек-номера (`TRK-MD-...`). Слушает `payment.succeeded`, публикует `delivery.scheduled`. |
| 10 | **`review-service`** | `8010` | PostgreSQL `review_db` | Отзывы и оценки товаров (`1..5★`). Проверяет реальность покупки через `order-service` (`verified_purchase`), публикует `review.created`. |
| 11 | **`notification-service`** | `8011` | PostgreSQL `notification_db` | Центр уведомлений (`EMAIL+IN_APP`). Асинхронно слушает `user.registered`, `order.created`, `order.cancelled`, `payment.succeeded`, `payment.failed`, `delivery.scheduled`. |
| 12 | **`ai-assistant-service`** | `8012` | PostgreSQL `ai_assistant_db` + Redis `DB 2` | Бесплатный AI RAG-консультант и семантический поиск по магазину (`Retriever + Reranker + Filter + Free LLM`). Слушает события каталога для инвалидации кэша. |

---

## 3. Используемые технологии и обоснование выбора

1. **Python 3.10+ & FastAPI**: высокая скорость разработки, строгая валидация входных данных через `Pydantic v2`, автоматическая генерация документации `OpenAPI 3.1` и `Swagger UI` (`/docs`) для каждого из 12 сервисов.
2. **PostgreSQL (`postgres:16-alpine`) — 1 контейнер, 11 изолированных БД**:
   * При старте контейнера скрипт [`infrastructure/postgres/init-databases.sql`](infrastructure/postgres/init-databases.sql) автоматически создаёт 11 отдельных логических баз данных (`auth_db`, `user_db`, `catalog_db`, `inventory_db`, `pricing_db`, `order_db`, `payment_db`, `delivery_db`, `review_db`, `notification_db`, `ai_assistant_db`).
   * Это строго соблюдает паттерн **Database-per-Service** (сервисы полностью изолированы по данным), но экономит оперативную память хост-машины при запуске в Docker и Minikube.
3. **Redis (`redis:7-alpine`) — 1 контейнер, 3 логические БД (`/0`, `/1`, `/2`)**:
   * `DB 0` — отзыв JWT-токенов (`auth-service`);
   * `DB 1` — быстрые корзины покупателей (`cart-service`);
   * `DB 2` — кэширование ответов RAG AI-консультанта (`ai-assistant-service`).
4. **RabbitMQ (`rabbitmq:3-management-alpine`)**: надёжный AMQP-брокер с поддержкой Topic-маршрутизации (`user.*`, `order.*`, `payment.*`, `delivery.*`, `product.*`, `review.*`).
5. **Бесплатный AI стек (`scikit-learn` TF-IDF Vectorizer + Cross-Feature Reranker + Local Free RAG / Groq Free API)**: работает на 100% бесплатно на обычном CPU без платных ключей и без видеокарты.

---

## 4. Установка и запуск

### Вариант А: Запуск всей системы в Docker Compose (одной командой)

```bash
docker compose up --build
```

Docker автоматически поднимет `postgres` (создаст изолированные БД), `redis`, `rabbitmq`, все 12 бизнес-микросервисов и `api-gateway`.

### Вариант Б: Локальный запуск на Python (без Docker)

Если на компьютере не запущен Docker Desktop, проект поддерживает автономный многопроцессный запуск на локальных изолированных базах (`data/<service>_db.sqlite` и `data/redis_db*.json`):

```bash
# 1. Установка зависимостей
python -m pip install -r requirements.txt

# 2. Запуск всех 12 микросервисов + API Gateway одной командой
python run_all.py
```

После запуска откройте в браузере:
* **Интерактивная панель управления (Web Dashboard)**: `http://127.0.0.1:8000/`
* **Swagger UI API Gateway**: `http://127.0.0.1:8000/docs`
* **Swagger UI каждого из 12 микросервисов**: `http://127.0.0.1:8001/docs` ... `http://127.0.0.1:8012/docs`

---

## 5. Основные API Endpoints

### API Gateway & Агрегация (`:8000`)
* `GET /health` и `GET /ready` — проверка состояния сервиса (для `livenessProbe` и `readinessProbe` в Kubernetes)
* `GET /api/gateway/topology` — статус всех 12 микросервисов, их баз данных и журнал последних событий RabbitMQ
* `GET /api/gateway/storefront/products/{id}` — агрегированная карточка товара (Catalog + Inventory + Reviews + Promos)
* `GET /api/gateway/orders/{id}/full` — агрегированная сводка заказа (Order + Payment + Delivery + Notifications)

### Бизнес-микросервисы (`:8001` – `:8012`)
* `POST /api/auth/register`, `POST /api/auth/login`, `POST /api/auth/refresh`, `POST /api/auth/logout`, `GET /api/auth/verify`
* `GET /api/users/{id}`, `PUT /api/users/{id}`, `POST /api/users/{id}/addresses`
* `GET /api/products`, `GET /api/products/{id}`, `POST /api/products`, `PUT /api/products/{id}`, `GET /api/categories`
* `GET /api/inventory`, `GET /api/inventory/{product_id}`, `POST /api/inventory/reserve`, `PUT /api/inventory/{product_id}`
* `GET /api/cart/{user_id}`, `POST /api/cart/{user_id}/items`, `DELETE /api/cart/{user_id}`
* `GET /api/pricing/promos`, `POST /api/pricing/promos`, `POST /api/pricing/calculate`
* `POST /api/orders`, `GET /api/orders`, `GET /api/orders/{id}`, `POST /api/orders/{id}/cancel`
* `POST /api/payments`, `GET /api/payments/order/{order_id}`, `POST /api/payments/{id}/refund`
* `GET /api/deliveries/order/{order_id}`, `POST /api/deliveries`, `PATCH /api/deliveries/{id}/status`
* `GET /api/reviews`, `POST /api/reviews`
* `GET /api/notifications`, `POST /api/notifications`, `PATCH /api/notifications/{id}/read`
* `POST /api/ai/ask`, `GET /api/ai/search`, `GET /api/ai/history`

---

## 6. Структурированное логирование и обработка ошибок

Каждый из 12 микросервисов и `API Gateway` пишет логи строго в формате JSON (согласно Разделу 12 методички):

```json
{
  "timestamp": "2026-11-06T01:15:42.118000+00:00",
  "service": "order-service",
  "level": "INFO",
  "request_id": "req-9a8f12c4e5b1",
  "message": "Order created: order_id=1, total=$1521.5"
}
```

При возникновении ошибок (400, 401, 403, 404, 409, 422, 503, 504) клиенту возвращается стандартизированный JSON без утечки `stack trace`:

```json
{
  "error": {
    "code": 404,
    "service": "catalog-service",
    "request_id": "req-9a8f12c4e5b1",
    "message": "Product with id=999999 not found",
    "timestamp": "2026-11-06T01:16:00.000000+00:00"
  }
}
```

---

## 7. Configuration

Все параметры конфигурации вынесены в переменные окружения (шаблон находится в [`.env.example`](.env.example)):

| Переменная | Назначение | Значение по умолчанию |
| :--- | :--- | :--- |
| `ENVIRONMENT` | Среда запуска (`development` / `production`) | `development` |
| `LOG_LEVEL` | Уровень логирования (`INFO`, `WARNING`, `ERROR`) | `INFO` |
| `JWT_SECRET` | Секретный ключ подписи JWT (HS256) | `super-secret-jwt-key...` |
| `JWT_EXPIRE_MINUTES` | Время жизни access-токена в минутах | `120` |
| `*_DATABASE_URL` | Изолированная строка подключения к БД конкретного сервиса (`AUTH_DATABASE_URL`, `ORDER_DATABASE_URL` и др.) | SQLite в `data/` (локально) / PostgreSQL (в Docker) |
| `REDIS_AUTH_URL`, `REDIS_CART_URL`, `REDIS_AI_CACHE_URL` | Изолированные логические БД Redis (`/0`, `/1`, `/2`) | `redis://redis:6379/{0,1,2}` |
| `RABBITMQ_URL` | Строка подключения AMQP к брокеру RabbitMQ | `amqp://guest:guest@rabbitmq:5672/` |
| `FREE_LLM_PROVIDER` | Провайдер бесплатного AI (`local_rag` или `groq`) | `local_rag` |
| `GROQ_API_KEY` | Опциональный бесплатный API-ключ Groq (если пуст — используется локальный RAG) | *(пусто)* |

---

## 8. Примеры использования (curl)

1. **Авторизация и получение JWT-токена:**
   ```bash
   curl -X POST http://localhost:8000/api/auth/login \
     -H "Content-Type: application/json" \
     -d '{"email":"artem@marketplace.local","password":"ArtemPass123!"}'
   ```

2. **Запрос к бесплатному AI RAG-консультанту:**
   ```bash
   curl -X POST http://localhost:8000/api/ai/ask \
     -H "Content-Type: application/json" \
     -d '{"user_id":2,"query":"Посоветуй ноутбук для нейросетей и разработки до 2000 долларов","top_k":3}'
   ```

3. **Оформление заказа (запуск цепочки Saga через RabbitMQ):**
   ```bash
   curl -X POST http://localhost:8000/api/orders \
     -H "Content-Type: application/json" \
     -d '{"user_id":2,"items":[{"product_id":2,"quantity":1}],"promo_code":"STUDENT15","shipping_address":"Chisinau, str. Studentilor 9/7"}'
   ```

---

## 9. Тестирование

В проекте реализован автоматизированный набор E2E и интеграционных тестов [`tests/test_microservices_e2e.py`](tests/test_microservices_e2e.py), проверяющий все 12 микросервисов, `API Gateway`, RBAC/JWT-авторизацию, синхронные вызовы, асинхронную цепочку событий RabbitMQ и работу бесплатного AI RAG-ассистента:

```bash
python -m pytest -v
```

---

## 10. Шпаргалка для защиты (Ответы на вопросы преподавателя)

* **Почему приложение разделено именно на эти 12 микросервисов?**
  Декомпозиция проведена по принципу **Domain-Driven Design (Bounded Contexts)**: авторизация (`auth`), профили (`user`), каталог (`catalog`), склад (`inventory`), корзина (`cart`), ценообразование (`pricing`), заказы (`order`), платежи (`payment`), доставка (`delivery`), отзывы (`review`), уведомления (`notification`) и интеллектуальный поиск/консультант (`ai-assistant`). Каждый домен может масштабироваться независимо (например, при высокой нагрузке на поиск масштабируются только `catalog-service` и `ai-assistant-service`).
* **Как реализована независимость баз данных (Database-per-Service)?**
  У каждого микросервиса своя изолированная схема/логическая БД (`auth_db`, `user_db`, `order_db` и т.д. в PostgreSQL + раздельные логические БД `/0`, `/1`, `/2` в Redis). Прямые SQL `JOIN`-запросы между сервисами невозможны; данные синхронизируются через REST API и события RabbitMQ.
* **Как сервисы взаимодействуют при оформлении заказа?**
  Используется комбинация синхронного и асинхронного подходов (паттерн **Saga**):
  1. Синхронно (`REST`): `order-service` запрашивает актуальные данные товаров у `catalog-service`, считает скидку по промокоду в `pricing-service` и резервирует товар на складе в `inventory-service`.
  2. Асинхронно (`RabbitMQ`): `order-service` публикует событие `order.created` → `payment-service` проводит платёж и публикует `payment.succeeded` → `delivery-service` создаёт накладную с трек-номером и публикует `delivery.scheduled` → `order-service` переводит заказ в статус `SHIPPED`, а `notification-service` сохраняет уведомления на каждом шаге.
* **Что произойдёт при падении одного сервиса?**
  * Если упадёт `notification-service` или `review-service`, оформление заказов продолжит работать штатно, а сообщения в очереди RabbitMQ дождутся восстановления сервиса.
  * Если недоступен синхронный сервис, `ServiceHttpClient` перехватывает `TimeoutException` / `RequestError` за 5 секунд и возвращает клиенту аккуратную ошибку `503 Service Unavailable` / `504 Gateway Timeout` без падения остальных сервисов.

---

## 11. Выводы

В ходе выполнения Лабораторной работы №2 спроектирована и реализована масштабируемая микросервисная система из **12 независимых backend-сервисов** и **API Gateway** с изоляцией данных (**Database-per-Service**), синхронным (`REST`) и асинхронным (`RabbitMQ`) взаимодействием, сквозной трассировкой (`X-Request-ID`), структурированным JSON-логированием, JWT/RBAC-безопасностью и бесплатным AI RAG-консультантом. Система полностью готова к контейнеризации и оркестрации в Kubernetes в рамках Лабораторной работы №3.
