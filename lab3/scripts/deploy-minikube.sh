#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

echo "=================================================================="
echo " Building and loading all 13 Docker images into Minikube"
echo "=================================================================="

SERVICES=(
  "api-gateway:gateway/Dockerfile"
  "auth-service:services/auth-service/Dockerfile"
  "user-service:services/user-service/Dockerfile"
  "catalog-service:services/catalog-service/Dockerfile"
  "inventory-service:services/inventory-service/Dockerfile"
  "cart-service:services/cart-service/Dockerfile"
  "pricing-service:services/pricing-service/Dockerfile"
  "order-service:services/order-service/Dockerfile"
  "payment-service:services/payment-service/Dockerfile"
  "delivery-service:services/delivery-service/Dockerfile"
  "review-service:services/review-service/Dockerfile"
  "notification-service:services/notification-service/Dockerfile"
  "ai-assistant-service:services/ai-assistant-service/Dockerfile"
)

for entry in "${SERVICES[@]}"; do
  name="${entry%%:*}"
  dockerfile="${entry##*:}"
  echo "[+] Building ${name}:latest on host Docker..."
  docker build -t "${name}:latest" -f "${dockerfile}" .
  echo "[+] Loading ${name}:latest into Minikube (containerd)..."
  minikube image load "${name}:latest"
done

echo "=================================================================="
echo " Applying Kubernetes manifests to namespace 'lab3-marketplace'"
echo "=================================================================="

kubectl apply -f lab3/k8s/namespace.yaml
kubectl apply -f lab3/k8s/configmaps/
kubectl apply -f lab3/k8s/secrets/
kubectl apply -f lab3/k8s/deployments/infrastructure.yaml
kubectl apply -f lab3/k8s/services/infrastructure.yaml

echo "[*] Waiting for PostgreSQL, Redis, and RabbitMQ to become ready..."
kubectl rollout status deployment/postgres -n lab3-marketplace --timeout=180s
kubectl rollout status deployment/redis -n lab3-marketplace --timeout=180s
kubectl rollout status deployment/rabbitmq -n lab3-marketplace --timeout=180s

kubectl apply -f lab3/k8s/deployments/
kubectl apply -f lab3/k8s/services/

echo "=================================================================="
echo " Deployment submitted! Check status with:"
echo "   kubectl get pods -n lab3-marketplace"
echo "   kubectl port-forward -n lab3-marketplace svc/api-gateway 8000:8000"
echo "=================================================================="
