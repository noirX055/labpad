#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

echo "=================================================================="
echo " Building all 13 Docker images inside Minikube Docker daemon"
echo "=================================================================="

eval "$(minikube docker-env)"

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
  echo "[+] Building image ${name}:latest ..."
  docker build -t "${name}:latest" -f "${dockerfile}" .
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
kubectl wait --namespace lab3-marketplace --for=condition=ready pod -l tier=infrastructure --timeout=180s

kubectl apply -f lab3/k8s/deployments/
kubectl apply -f lab3/k8s/services/

echo "=================================================================="
echo " Deployment submitted! Check status with:"
echo "   kubectl get pods -n lab3-marketplace"
echo "   minikube service api-gateway -n lab3-marketplace --url"
echo "=================================================================="
