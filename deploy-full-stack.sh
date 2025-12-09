#!/bin/bash

set -e

echo "========================================="
echo "Deploying Full Ledger Platform Stack"
echo "========================================="
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
NAMESPACE="ledger-platform"
BUILD_IMAGES=${BUILD_IMAGES:-true}
SKIP_TESTS=${SKIP_TESTS:-true}

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

wait_for_pods() {
    local label=$1
    local expected_count=$2
    log_info "Waiting for pods with label $label to be ready..."
    kubectl wait --for=condition=ready pod \
        -l "$label" \
        -n "$NAMESPACE" \
        --timeout=300s || true
}

wait_for_service() {
    local service=$1
    log_info "Waiting for service $service to be available..."
    until kubectl get svc "$service" -n "$NAMESPACE" &> /dev/null; do
        sleep 2
    done
}

# Step 1: Build applications
if [ "$BUILD_IMAGES" = true ]; then
    log_info "Building Maven projects..."
    if [ "$SKIP_TESTS" = true ]; then
        mvn clean package -Dmaven.test.skip=true
    else
        mvn clean package
    fi

    # Set minikube docker env
    log_info "Configuring Docker to use minikube..."
    eval $(minikube docker-env)

    # Build Docker images
    log_info "Building Docker images..."
    docker build -t payments-api:latest -f payments-api/Dockerfile payments-api/
    docker build -t ledger-service:latest -f ledger-service/Dockerfile ledger-service/
    docker build -t balance-projection:latest -f balance-projection/Dockerfile balance-projection/
    docker build -t flink-cdc-pipeline:latest -f flink-cdc-pipeline/Dockerfile flink-cdc-pipeline/
fi

# Step 2: Create namespace
log_info "Creating namespace $NAMESPACE..."
kubectl apply -f k8s/namespace.yaml

# Step 3: Deploy infrastructure components
log_info "Deploying infrastructure components..."

# PostgreSQL (write-side)
log_info "Deploying PostgreSQL..."
kubectl apply -f k8s/postgres/
wait_for_pods "app=postgres" 1

# CockroachDB (read-side)
log_info "Deploying CockroachDB..."
kubectl apply -f k8s/cockroachdb/crdb-statefulset.yaml
wait_for_pods "app=cockroachdb" 3

# Initialize CRDB cluster
log_info "Initializing CockroachDB cluster..."
sleep 10
kubectl apply -f k8s/cockroachdb/crdb-init-job.yaml || true

# Wait for CRDB to be ready and apply schema
log_info "Applying CockroachDB schema..."
sleep 20
kubectl apply -f k8s/cockroachdb/crdb-schema-init-job.yaml || true

# Redis
log_info "Deploying Redis..."
kubectl apply -f k8s/redis/
wait_for_pods "app=redis" 1

# Kafka + Zookeeper
log_info "Deploying Kafka and Zookeeper..."
kubectl apply -f k8s/kafka/
wait_for_pods "app=zookeeper" 1
sleep 10
wait_for_pods "app=kafka" 1

# Step 4: Deploy observability stack
log_info "Deploying observability stack..."

# Jaeger
log_info "Deploying Jaeger..."
kubectl apply -f k8s/jaeger/
wait_for_pods "app=jaeger" 1

# Prometheus
log_info "Deploying Prometheus..."
kubectl apply -f k8s/monitoring/prometheus.yaml
wait_for_pods "app=prometheus" 1

# Grafana
log_info "Deploying Grafana..."
kubectl apply -f k8s/monitoring/grafana.yaml
wait_for_pods "app=grafana" 1

# Step 5: Deploy Envoy mesh
log_info "Deploying Envoy Gateway..."
kubectl apply -f k8s/envoy/envoy-gateway.yaml
wait_for_pods "app=envoy-gateway" 2

# Step 6: Deploy application services
log_info "Deploying application services..."

# Ledger Service
log_info "Deploying Ledger Service..."
kubectl apply -f k8s/services/ledger-service.yaml
wait_for_pods "app=ledger-service" 2

# Payments API
log_info "Deploying Payments API..."
kubectl apply -f k8s/services/payments-api.yaml
wait_for_pods "app=payments-api" 2

# Balance Projection
log_info "Deploying Balance Projection..."
kubectl apply -f k8s/services/balance-projection.yaml
wait_for_pods "app=balance-projection" 2

# Step 7: Deploy Flink CDC Pipeline
log_info "Deploying Flink cluster..."

# Flink configuration
kubectl apply -f k8s/flink/flink-configuration-configmap.yaml

# JobManager
kubectl apply -f k8s/flink/flink-jobmanager.yaml
wait_for_pods "component=jobmanager" 1

# TaskManagers
kubectl apply -f k8s/flink/flink-taskmanager.yaml
wait_for_pods "component=taskmanager" 2

# Submit Flink job
log_info "Submitting Flink CDC job..."
sleep 15
kubectl delete job flink-job-submit -n "$NAMESPACE" --ignore-not-found=true
kubectl apply -f k8s/flink/flink-job-submit.yaml

# Step 8: Display service URLs
log_info "Deployment complete! Getting service URLs..."
echo ""
echo "========================================="
echo "Service URLs (minikube)"
echo "========================================="

MINIKUBE_IP=$(minikube ip)

echo ""
echo "API Endpoints:"
echo "  Envoy Gateway:      http://$MINIKUBE_IP:30080"
echo "  Payments API:       http://$MINIKUBE_IP:30611/api/v1/payments"
echo "  Balance API:        http://$MINIKUBE_IP:30611/api/v1/balance"
echo ""
echo "Observability:"
echo "  Jaeger UI:          http://$MINIKUBE_IP:30686"
echo "  Prometheus:         http://$MINIKUBE_IP:30114"
echo "  Grafana:            http://$MINIKUBE_IP:31126 (admin/admin)"
echo "  Flink UI:           http://$MINIKUBE_IP:30081"
echo ""
echo "Infrastructure:"
echo "  CockroachDB:        http://$MINIKUBE_IP:8080"
echo "  Envoy Admin:        http://$MINIKUBE_IP:30901"
echo ""

# Health check
log_info "Running health check..."
echo ""
echo "Service Health:"

for service in payments-api ledger-service balance-projection; do
    url="http://$MINIKUBE_IP:30611/actuator/health"
    status=$(curl -s -o /dev/null -w "%{http_code}" "$url" 2>/dev/null || echo "DOWN")
    if [ "$status" = "200" ]; then
        echo -e "  $service: ${GREEN}UP${NC}"
    else
        echo -e "  $service: ${RED}DOWN${NC} (status: $status)"
    fi
done

echo ""
echo "========================================="
log_info "Stack deployed successfully!"
echo "========================================="
echo ""
echo "Next steps:"
echo "  1. Test payment creation: curl -X POST http://$MINIKUBE_IP:30080/api/v1/payments \\"
echo "       -H 'Content-Type: application/json' \\"
echo "       -H 'X-Idempotency-Key: $(uuidgen)' \\"
echo "       -d '{\"sourceAccountId\":\"...\", \"destinationAccountId\":\"...\", \"amount\":100}'"
echo ""
echo "  2. Check Flink job status: http://$MINIKUBE_IP:30081"
echo "  3. View traces in Jaeger: http://$MINIKUBE_IP:30686"
echo "  4. Monitor metrics in Grafana: http://$MINIKUBE_IP:31126"
echo ""