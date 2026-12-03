# Docker-конфигурация (Лабораторная работа №3)

Все 12 бизнес-микросервисов и `api-gateway` контейнеризированы с соблюдением best practices:

1. **Лёгкий базовый образ**: `python:3.11-slim`.
2. **Оптимизация кэширования слоёв**: сначала копируется только `requirements.txt` и выполняется `pip install --no-cache-dir`, а затем исходный код (`shared/` и `src/`).
3. **Использование `.dockerignore`**: исключаются `.venv/`, `__pycache__/`, `.git/`, `data/`, `tests/`, `.env`.
4. **Безопасность (non-root user)**: создаётся системный пользователь `appuser` (`groupadd -r appgroup && useradd -r -g appgroup appuser`), процесс `uvicorn` запускается не от `root`.
5. **Отсутствие секретов в образе**: пароли БД, `JWT_SECRET` и `RABBITMQ_URL` передаются исключительно через переменные окружения (`ConfigMap` / `Secret` в Kubernetes или `.env` в Docker Compose).

## Расположение Dockerfile'ов

* API Gateway: [`gateway/Dockerfile`](../../gateway/Dockerfile) (`:8000`)
* Микросервисы #1–#12: [`services/<service-name>/Dockerfile`](../../services/) (`:8001`–`:8012`)
* Локальная проверка через Docker Compose: [`docker-compose.yml`](../../docker-compose.yml)
