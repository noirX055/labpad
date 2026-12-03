# Лабораторная работа №3: Контейнеризация (Docker) и оркестрация (Kubernetes / Minikube)

В рамках Лабораторной работы №3 микросервисное приложение из **Лабораторной работы №2** (12 бизнес-микросервисов + API Gateway + PostgreSQL с 11 изолированными БД + Redis + RabbitMQ) контейнеризировано и подготовлено для развёртывания в кластере **Kubernetes (Minikube)**.

---

## 1. Структура Лабораторной работы №3

```text
lab3/
├── README.md                          # Документация, команды запуска и шпаргалка к защите
├── docker/
│   └── README.md                      # Описание оптимизации Dockerfile и безопасности образов
├── scripts/
│   └── deploy-minikube.sh             # Автоматическая сборка 13 образов и деплой в Minikube
└── k8s/
    ├── namespace.yaml                 # Namespace: lab3-marketplace
    ├── configmaps/
    │   ├── app-config.yaml            # Конфигурация (URL сервисов K8s DNS, LOG_LEVEL, AI)
    │   └── postgres-init.yaml         # SQL-скрипт автосоздания 11 изолированных БД
    ├── secrets/
    │   └── app-secrets.yaml           # Секреты (JWT_SECRET, пароли БД, строки подключения)
    ├── deployments/
    │   ├── infrastructure.yaml        # Deployment: postgres, redis, rabbitmq
    │   ├── auth-service.yaml          # Deployment для каждого из 12 микросервисов
    │   ├── ...
    │   └── api-gateway.yaml           # Deployment: api-gateway
    └── services/
        ├── infrastructure.yaml        # Services для БД/брокера + rabbitmq-ui (NodePort 31672)
        ├── auth-service.yaml          # ClusterIP Services для 12 микросервисов
        ├── ...
        └── api-gateway.yaml           # NodePort Service (30080) для внешнего доступа
```

---

## 2. Реализованные требования Kubernetes

1. **Namespace (`lab3-marketplace`)** — логическая изоляция всех ресурсов проекта в кластере.
2. **Deployments (`apps/v1`)** — описаны для всех 12 микросервисов, `api-gateway` и 3 инфраструктурных компонентов (`postgres`, `redis`, `rabbitmq`).
   * `order-service` изначально запускается с **`replicas: 2`** для демонстрации балансировки нагрузки.
3. **Kubernetes Services (`v1`)**:
   * Все 12 бизнес-микросервисов, `postgres`, `redis`, `rabbitmq` имеют внутренние DNS-имена типа `ClusterIP` (`http://catalog-service:8003`, `http://order-service:8007` — без использования `localhost`).
   * `api-gateway` открыт наружу через `NodePort` (`30080`), а панель RabbitMQ — через `NodePort` (`31672`).
4. **ConfigMap & Secret**:
   * Несекретные параметры вынесены в [`app-config.yaml`](k8s/configmaps/app-config.yaml) и [`postgres-init.yaml`](k8s/configmaps/postgres-init.yaml).
   * Пароли БД, `JWT_SECRET` и строки подключения вынесены в [`app-secrets.yaml`](k8s/secrets/app-secrets.yaml).
5. **Health Checks (`livenessProbe` и `readinessProbe`)**:
   * Каждый сервис проверяется Kubernetes через `GET /health` (жив ли процесс `uvicorn`) и `GET /ready` (подключен ли к своей БД / Redis).
6. **Resource Limits**:
   * Для каждого контейнера заданы `requests` (например, `cpu: 100m`, `memory: 128Mi`) и `limits` (`cpu: 500m`, `memory: 384Mi`–`768Mi`).

---

## 3. Установка Minikube и kubectl в WSL (если ещё не установлены)

Выполните в терминале WSL (Ubuntu):

```bash
# 1. Установка kubectl
curl -LO "https://dl.k8s.io/release/$(curl -L -s https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl"
sudo install -o root -g root -m 0755 kubectl /usr/local/bin/kubectl
rm kubectl

# 2. Установка Minikube
curl -LO https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64
sudo install minikube-linux-amd64 /usr/local/bin/minikube
rm minikube-linux-amd64
```

---

## 4. Запуск в Minikube (пошагово)

```bash
# 1. Перейдите в корень репозитория
cd /mnt/c/Users/Artem/Desktop/lab2pad

# 2. Запустите локальный кластер Kubernetes поверх Docker (выделяем 3 ГБ RAM)
minikube start --driver=docker --memory=3072mb --cpus=2

# 3. Запустите скрипт сборки всех 13 образов и деплоя манифестов
chmod +x lab3/scripts/deploy-minikube.sh
./lab3/scripts/deploy-minikube.sh
```

*(Если вы запускаете под `root` / с `sudo`, при необходимости добавьте текущего пользователя в группу docker: `sudo usermod -aG docker $USER && newgrp docker`.)*

---

## 5. Демонстрация работы на защите

### 1. Просмотр всех Pod'ов, Services и Deployments
```bash
kubectl get pods -n lab3-marketplace
kubectl get services -n lab3-marketplace
kubectl get deployments -n lab3-marketplace
```

### 2. Просмотр логов любого Pod'а (структурированный JSON)
```bash
kubectl logs -n lab3-marketplace -l app=order-service --tail=20
```

### 3. Доступ к API Gateway и проверка реальных запросов
```bash
# Получить URL для доступа с хоста
minikube service api-gateway -n lab3-marketplace --url

# Либо пробросить порт напрямую на localhost:8000
kubectl port-forward -n lab3-marketplace svc/api-gateway 8000:8000
```
После этого откройте `http://localhost:8000/` и `http://localhost:8000/docs` в браузере или выполните тестовые запросы:
```bash
curl http://localhost:8000/api/gateway/topology
curl -X POST http://localhost:8000/api/ai/ask \
  -H "Content-Type: application/json" \
  -d '{"user_id":2,"query":"Посоветуй ноутбук для нейросетей до 2000"}'
```

### 4. Горизонтальное масштабирование (Scaling)
```bash
# Увеличим количество реплик order-service с 2 до 4
kubectl scale deployment order-service -n lab3-marketplace --replicas=4
kubectl get pods -n lab3-marketplace -l app=order-service
```

### 5. Самовосстановление (Self-Healing)
```bash
# Удалим один из Pod'ов и убедимся, что Deployment автоматически создаст новый
kubectl delete pod -n lab3-marketplace -l app=catalog-service
kubectl get pods -n lab3-marketplace -w
```

---

## 6. Шпаргалка для защиты (Вопросы по Docker и Kubernetes)

* **Чем Docker-контейнер отличается от виртуальной машины (VM)?**
  Виртуальная машина эмулирует целое аппаратное обеспечение и запускает собственную гостевую ОС с ядром (гигабайты RAM и десятки секунд старта). Контейнер разделяет ядро хостовой ОС через изоляцию пространств имён (`namespaces`) и ограничение ресурсов (`cgroups`), поэтому стартует за доли секунды и занимает десятки мегабайт.
* **Зачем нужен Kubernetes поверх Docker?**
  `Docker Compose` управляет контейнерами на одном хосте. `Kubernetes` обеспечивает оркестрацию кластера: автоматический перезапуск упавших Pod'ов (self-healing), горизонтальное масштабирование (`replicas`), балансировку трафика (`Service`), rolling updates без простоя и централизованное управление конфигурацией (`ConfigMap`/`Secret`).
* **Что делает `Deployment` и что делает `Service`?**
  `Deployment` декларативно поддерживает заданное количество одинаковых реплик `Pod`'ов и управляет их обновлениями. `Service` предоставляет стабильную виртуальную точку входа (единый DNS-имя и IP) и балансирует трафик между меняющимися IP-адресами Pod'ов.
* **Зачем разделять `ConfigMap` и `Secret`?**
  `ConfigMap` хранит обычные несекретные настройки (порты, уровни логирования, DNS-имена сервисов). `Secret` предназначен для чувствительных данных (пароли БД, `JWT_SECRET`, API-ключи), которые в кластере хранятся отдельно и не попадают в открытые конфиги или Docker-образы.
* **Как Kubernetes понимает, что микросервис работает и готов принимать трафик?**
  Через пробы: `livenessProbe` опрашивает `GET /health` (если не отвечает — Kubernetes перезапускает контейнер), а `readinessProbe` опрашивает `GET /ready` (пока сервис не подключится к PostgreSQL/Redis, Kubernetes не направляет на него пользовательский трафик).

---

## 7. CI/CD (GitHub Actions)

В проекте настроен автоматический CI/CD пайплайн [`.github/workflows/ci-cd.yml`](../.github/workflows/ci-cd.yml), который запускается при каждом `push` / `pull_request` в ветку `main`:

1. **`test-microservices`** — устанавливает зависимости и прогоняет все 8 E2E-тестов (`pytest`).
2. **`validate-infra`** — проверяет синтаксис `docker-compose.yml` (`docker compose config --quiet`) и валидирует все 32 Kubernetes YAML-манифеста (37 ресурсов) в `lab3/k8s/`.
3. **`build-and-publish`** — параллельно собирает Docker-образы всех 13 сервисов (`api-gateway` + 12 микросервисов) и при `push` в `main` публикует их в **GitHub Container Registry (`ghcr.io`)** с тегами `:latest` и `:<commit_sha>`.
