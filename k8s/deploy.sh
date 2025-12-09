#!/bin/bash
set -e

NAMESPACE="ledger-platform"

echo "Building application JARs..."
mvn -pl payments-api,ledger-service,balance-projection -am package -DskipTests

echo "Building Docker images..."
docker build -t payments-api:latest ./payments-api
docker build -t ledger-service:latest ./ledger-service
docker build -t balance-projection:latest ./balance-projection

echo "Creating namespace..."
kubectl apply -f k8s/namespace.yaml

echo "Deploying PostgreSQL..."
kubectl apply -f k8s/postgres/

echo "Waiting for PostgreSQL..."
kubectl wait --for=condition=ready pod -l app=postgres -n $NAMESPACE --timeout=180s

echo "Deploying Kafka..."
kubectl apply -f k8s/kafka/

echo "Waiting for Kafka..."
kubectl wait --for=condition=ready pod -l app=kafka -n $NAMESPACE --timeout=180s

echo "Deploying services..."
kubectl apply -f k8s/services/

echo "Deploying monitoring..."
kubectl apply -f k8s/monitoring/

echo "Waiting for services..."
kubectl wait --for=condition=ready pod -l app=payments-api -n $NAMESPACE --timeout=180s
kubectl wait --for=condition=ready pod -l app=ledger-service -n $NAMESPACE --timeout=180s
kubectl wait --for=condition=ready pod -l app=balance-projection -n $NAMESPACE --timeout=180s

echo ""
echo "Deployment complete!"
echo ""
echo "Services:"
kubectl get svc -n $NAMESPACE
echo ""
echo "Pods:"
kubectl get pods -n $NAMESPACE
